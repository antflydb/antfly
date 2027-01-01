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

// HuggingFace Hub model download.
//
// Downloads model files from huggingface.co using the Hub API.
// Supports token authentication and variant selection.
// Uses pure Zig std.Io for cross-platform file I/O (matching antfly-zig patterns).

const std = @import("std");
const httpx = @import("httpx");
const builtin = @import("builtin");
const managed_receipt = @import("managed_receipt.zig");
const blob_store = @import("blob_store.zig");
const publication_lease = @import("publication_lease.zig");
const gliner_catalog = @import("gliner_catalog.zig");
const qwen3vl_catalog = @import("qwen3vl_catalog.zig");
const qwen3_embedding_catalog = @import("qwen3_embedding_catalog.zig");
const embedding_gemma2_catalog = @import("embedding_gemma2_catalog.zig");
const artifact_dependencies = @import("artifact_dependencies.zig");
const qwen3_reranker_catalog = @import("qwen3_reranker_catalog.zig");
const gguf_merge = @import("../gguf/merge.zig");

pub const default_max_artifact_bytes: u64 = 64 * 1024 * 1024 * 1024;
pub const default_max_model_bytes: u64 = 128 * 1024 * 1024 * 1024;

pub const HubConfig = struct {
    memory_module: bool = false,
    /// HuggingFace Hub API token (optional, for private/gated models).
    token: ?[]const u8 = null,
    /// Base URL for the Hub API.
    base_url: []const u8 = "https://huggingface.co",
    /// Requested Hub branch, tag or commit (main by default). Metadata resolves
    /// this once; all files in a pull then use the returned immutable commit.
    /// Reviewed GLiNER checkpoints default to catalog pins unless @revision
    /// is explicit in the variant or this field names a non-main revision.
    revision: []const u8 = "main",
    /// Maximum bytes accepted for one downloaded model artifact.
    ///
    /// Downloads stream directly to disk, so this is a disk-safety boundary
    /// rather than an in-memory response limit. Keep it high enough for large
    /// unsharded checkpoints while remaining finite for untrusted responses.
    max_artifact_bytes: u64 = default_max_artifact_bytes,
    /// Maximum aggregate bytes accepted for the selected model artifact set.
    ///
    /// This prevents a repository with many individually valid shards from
    /// exhausting the model volume.
    max_model_bytes: u64 = default_max_model_bytes,
    /// Shared wall-clock budget for one artifact's redirects, transfer and
    /// resumable retries. Zero is invalid: a stalled model pull must be finite.
    artifact_timeout_ms: u64 = 30 * 60 * 1000,
    /// Content-addressed store shared by every managed installation (see
    /// blob_store.zig). Registry pulls set `<models_dir>/.antfly-blobs`; null
    /// disables cross-installation reuse and deduplication.
    blob_store_dir: ?[]const u8 = null,
};

pub const managed_download_in_progress_filename = managed_receipt.in_progress_filename;
pub const managed_download_plan_filename = managed_receipt.plan_filename;
pub const managed_download_complete_filename = managed_receipt.complete_filename;
pub const managed_download_lock_filename = ".antfly-download.lock";
pub const managed_download_staging_suffix = ".antfly-download-staging";
pub const managed_download_backup_suffix = ".antfly-download-backup";
/// Prefix of a removed installation awaiting deletion: `.<leaf>.antfly-removed-<nonce>`.
/// It is never a publication backup, so crash recovery cannot restore it.
pub const managed_removed_marker = ".antfly-removed-";
const streamed_download_max_retries: u32 = 3;
const streamed_download_initial_retry_ms: u64 = 500;

const ManagedArtifactReceipt = managed_receipt.ArtifactReceipt;
const ManagedDownloadReceipt = managed_receipt.DownloadReceipt;

const VariantRevision = struct {
    variant: []const u8,
    revision: ?[]const u8,
};

pub fn hubRevisionIsSafe(revision: []const u8) bool {
    if (revision.len == 0 or revision.len > 256) return false;
    var parts = std.mem.splitScalar(u8, revision, '/');
    while (parts.next()) |part| {
        if (part.len == 0 or std.mem.eql(u8, part, ".") or std.mem.eql(u8, part, "..")) return false;
        for (part) |c| {
            if (!std.ascii.isAlphanumeric(c) and c != '-' and c != '_' and c != '.') return false;
        }
    }
    return true;
}

fn encodeHubPathAlloc(allocator: std.mem.Allocator, path: []const u8, preserve_slashes: bool) ![]u8 {
    var result: std.ArrayListUnmanaged(u8) = .empty;
    errdefer result.deinit(allocator);
    const hex = "0123456789ABCDEF";
    for (path) |c| {
        if (std.ascii.isAlphanumeric(c) or c == '-' or c == '_' or c == '.' or c == '~' or (preserve_slashes and c == '/')) {
            try result.append(allocator, c);
        } else {
            try result.appendSlice(allocator, &.{ '%', hex[c >> 4], hex[c & 15] });
        }
    }
    return result.toOwnedSlice(allocator);
}

/// Split the requested format and revision. Moving refs are resolved once by
/// the metadata request; all artifact requests then use its immutable commit.
pub fn parseVariantRevision(variant: []const u8) !VariantRevision {
    const at = std.mem.indexOfScalar(u8, variant, '@') orelse return .{
        .variant = variant,
        .revision = null,
    };
    if (at + 1 >= variant.len or
        std.mem.indexOfScalar(u8, variant[at + 1 ..], '@') != null)
    {
        return error.InvalidHubRevision;
    }
    const revision = variant[at + 1 ..];
    if (!hubRevisionIsSafe(revision)) return error.InvalidHubRevision;
    return .{
        .variant = if (at == 0) "auto" else variant[0..at],
        .revision = revision,
    };
}

fn downloadConfigForVariant(config: HubConfig, variant_revision: VariantRevision) !HubConfig {
    if (!hubRevisionIsSafe(config.revision)) return error.InvalidHubRevision;
    var effective = config;
    if (variant_revision.revision) |revision| {
        if (!std.mem.eql(u8, config.revision, "main") and
            !std.mem.eql(u8, config.revision, revision))
        {
            return error.InvalidHubRevision;
        }
        effective.revision = revision;
    }
    return effective;
}

const DetectorExport = struct {
    name: []const u8,
    revision: []const u8,
    digest: []const u8,
    threshold: f32,
    box_threshold: f32,
    unclip_ratio: f64,
};
const detector_exports = [_]DetectorExport{
    .{ .name = "PP-OCRv5_mobile_det_onnx", .revision = "e6f4fa85f00e168c862bc462aebca69eef9b3d3d", .digest = "a431985659dc921974177a95adcfbb90fd9e51989a5e04d70d0b75f597b6e61d", .threshold = 0.3, .box_threshold = 0.6, .unclip_ratio = 1.5 },
    .{ .name = "PP-OCRv6_tiny_det_onnx", .revision = "2ba1506c0380b8f0b03dd142459aac66d4421f6c", .digest = "193bab7a04fca699a6c82e6abb5b81bdb28177f0abd4062552b04908dafb19f8", .threshold = 0.2, .box_threshold = 0.4, .unclip_ratio = 1.4 },
    .{ .name = "PP-OCRv6_small_det_onnx", .revision = "28fe5895c24fd108c19eb3e8479f4ab385fbfc62", .digest = "d73e0058b7a8086bbd57f3d10b8bcd4ff95363f67e06e2762b5e814fe9c9410e", .threshold = 0.2, .box_threshold = 0.45, .unclip_ratio = 1.4 },
};
fn detectorExport(owner: []const u8, name: []const u8) ?DetectorExport {
    if (!std.mem.eql(u8, owner, "PaddlePaddle")) return null;
    for (detector_exports) |item| if (std.mem.eql(u8, name, item.name)) return item;
    return null;
}

fn downloadConfigForModel(config: HubConfig, owner: []const u8, name: []const u8, variant_revision: VariantRevision) !HubConfig {
    var effective = try downloadConfigForVariant(config, variant_revision);
    if (variant_revision.revision == null and std.mem.eql(u8, config.revision, "main")) {
        if (detectorExport(owner, name)) |item| effective.revision = item.revision;
        if (gliner_catalog.defaultRevision(owner, name)) |revision| effective.revision = revision;
    }
    return effective;
}

test "qualified GLiNER pulls default to immutable pins and honor explicit revisions" {
    const pin = gliner_catalog.defaultRevision("fastino", "GLiNER2.5-Decide-1B").?;
    const plain = try parseVariantRevision("auto");
    try std.testing.expectEqualStrings(pin, (try downloadConfigForModel(.{}, "fastino", "GLiNER2.5-Decide-1B", plain)).revision);
    const explicit = try parseVariantRevision("auto@main");
    try std.testing.expectEqualStrings("main", (try downloadConfigForModel(.{}, "fastino", "GLiNER2.5-Decide-1B", explicit)).revision);
    try std.testing.expectEqualStrings("review", (try downloadConfigForModel(.{ .revision = "review" }, "fastino", "GLiNER2.5-Decide-1B", plain)).revision);
    try std.testing.expectEqualStrings("main", (try downloadConfigForModel(.{}, "antflydb", "GLiNER2.5-Decide-1B", plain)).revision);
}

fn modelFileUrlAlloc(
    allocator: std.mem.Allocator,
    config: HubConfig,
    owner: []const u8,
    name: []const u8,
    filename: []const u8,
) ![]u8 {
    if (!hubRevisionIsSafe(config.revision)) return error.InvalidHubRevision;
    const revision = try encodeHubPathAlloc(allocator, config.revision, false);
    defer allocator.free(revision);
    const encoded_filename = try encodeHubPathAlloc(allocator, filename, true);
    defer allocator.free(encoded_filename);
    return std.fmt.allocPrint(allocator, "{s}/{s}/{s}/resolve/{s}/{s}", .{ config.base_url, owner, name, revision, encoded_filename });
}

pub const ManagedDownloadState = enum {
    unmanaged,
    incomplete,
    complete,
};

const ResolvedArtifact = struct {
    file: HubFile,
    total_bytes: ?u64,
};

fn addKnownModelBytes(current: u64, artifact_bytes: u64, limit: u64) !u64 {
    const next = std.math.add(u64, current, artifact_bytes) catch
        return error.ModelSizeLimitExceeded;
    if (next > limit) return error.ModelSizeLimitExceeded;
    return next;
}

fn consumeModelBudget(remaining: u64, artifact_bytes: u64) !u64 {
    if (artifact_bytes > remaining) return error.ModelSizeLimitExceeded;
    return remaining - artifact_bytes;
}

pub const ProjectorSelection = union(enum) {
    auto,
    none,
    match: []const u8,
};

pub fn parseProjectorSelection(value: []const u8) ?ProjectorSelection {
    if (std.mem.eql(u8, value, "auto") or std.mem.eql(u8, value, "default")) return .auto;
    if (std.mem.eql(u8, value, "none") or
        std.mem.eql(u8, value, "off") or
        std.mem.eql(u8, value, "false"))
    {
        return .none;
    }
    if (value.len == 0) return null;
    return .{ .match = value };
}

pub const HubFile = struct {
    name: []const u8,
    size: ?u64 = null,
    sha256: ?[]const u8 = null,
    git_blob_sha1: ?[]const u8 = null,
};

pub const PayloadSupportSummary = struct {
    has_gguf: bool = false,
    has_onnx: bool = false,
    has_safetensors: bool = false,
    has_framework_weights: bool = false,

    pub fn hasCompatiblePayload(self: PayloadSupportSummary) bool {
        return self.has_gguf or self.has_onnx or self.has_safetensors;
    }
};

const SyntheticMetadataPlan = union(enum) {
    detector: DetectorExport,
    none,
    paddleocr: struct {
        detection_model: []const u8,
        recognition_model: []const u8,
        char_dict_file: []const u8,
    },
};

/// Files needed per model type, in priority order.
/// We always download config + tokenizer; the model file depends on variant.
const always_files = [_][]const u8{
    "config.json",
    "clip_config.json",
    "generation_config.json",
    "processor_config.json",
    "preprocessor_config.json",
    "tokenizer.json",
    "tokenizer_config.json",
    "chat_template.jinja", // Processor-level templates may not be embedded in tokenizer config.
    "special_tokens_map.json",
    "tokenizer.model", // SentencePiece fallback
    "sentencepiece.bpe.model",
    "vocab.txt",
    "vocab.json",
    "merges.txt",
    "modules.json",
    "config_sentence_transformers.json",
    "1_SpladePooling/config.json",
    "1_Pooling/config.json",
    "1_LogitScore/config.json",
    "added_tokens.json",
    "gliner_config.json",
    "encoder_config/config.json", // GLiNER2.5 boundary encoder config
    "antfly_bundle.json",
    "antfly_inference_bundle.json",
    "spm.model",
    "model_manifest.json",
    "antfly_metadata.json",
    "antfly_inference_variants.json",
};

/// ONNX model file candidates, tried in order.
const onnx_candidates = [_][]const u8{
    "model.onnx",
    "onnx/model.onnx",
    "model_quantized.onnx",
    "onnx/model_quantized.onnx",
    "model_i8.onnx",
    "model_f16.onnx",
};

/// Multimodal ONNX payloads (CLIP, CLAP, CLIPCLAP).
const multimodal_onnx_candidates = [_][]const u8{
    "text_model.onnx",
    "onnx/text_model.onnx",
    "visual_model.onnx",
    "onnx/visual_model.onnx",
    "vision_model.onnx",
    "onnx/vision_model.onnx",
    "audio_model.onnx",
    "onnx/audio_model.onnx",
    "audio_projection.onnx",
    "onnx/audio_projection.onnx",
    "text_projection.onnx",
    "onnx/text_projection.onnx",
    "visual_projection.onnx",
    "onnx/visual_projection.onnx",
};

/// Split encoder/decoder ONNX payloads used by seq2seq readers such as TrOCR and Donut.
const seq2seq_onnx_candidates = [_][]const u8{
    "encoder_model.onnx",
    "onnx/encoder_model.onnx",
    "decoder_model.onnx",
    "onnx/decoder_model.onnx",
    "decoder_model_merged.onnx",
    "onnx/decoder_model_merged.onnx",
    "decoder_with_past_model.onnx",
    "onnx/decoder_with_past_model.onnx",
};

/// Decoder-only VLM ONNX payloads used by Moondream-style readers.
const decoder_only_vlm_decoder_candidates = [_][]const u8{
    "decoder_model_merged_q4f16.onnx",
    "onnx/decoder_model_merged_q4f16.onnx",
    "decoder_model_merged_q4.onnx",
    "onnx/decoder_model_merged_q4.onnx",
    "decoder_model_merged_quantized.onnx",
    "onnx/decoder_model_merged_quantized.onnx",
    "decoder_model_merged_fp16.onnx",
    "onnx/decoder_model_merged_fp16.onnx",
    "decoder_model_merged.onnx",
    "onnx/decoder_model_merged.onnx",
};

const decoder_only_vlm_embed_candidates = [_][]const u8{
    "embed_tokens_q4f16.onnx",
    "onnx/embed_tokens_q4f16.onnx",
    "embed_tokens_q4.onnx",
    "onnx/embed_tokens_q4.onnx",
    "embed_tokens_quantized.onnx",
    "onnx/embed_tokens_quantized.onnx",
    "embed_tokens_fp16.onnx",
    "onnx/embed_tokens_fp16.onnx",
    "embed_tokens.onnx",
    "onnx/embed_tokens.onnx",
};

const decoder_only_vlm_vision_candidates = [_][]const u8{
    "vision_encoder_q4f16.onnx",
    "onnx/vision_encoder_q4f16.onnx",
    "vision_encoder_q4.onnx",
    "onnx/vision_encoder_q4.onnx",
    "vision_encoder_quantized.onnx",
    "onnx/vision_encoder_quantized.onnx",
    "vision_encoder_fp16.onnx",
    "onnx/vision_encoder_fp16.onnx",
    "vision_encoder.onnx",
    "onnx/vision_encoder.onnx",
};

/// SafeTensors candidates for native backends.
const safetensors_index_candidates = [_][]const u8{
    "model.safetensors.index.json",
    "pytorch_model.safetensors.index.json",
};

const safetensors_candidates = [_][]const u8{
    "model.safetensors",
    "pytorch_model.safetensors",
};

/// Preferred GGUF quant suffixes for default pulls.
/// Bias toward smaller deployable artifacts first; larger quants should be
/// requested explicitly via `:gguf:Q...`.
const gguf_quant_preference = [_][]const u8{
    "Q4_K_S",
    "UD-Q4_K_S",
    "Q4_K",
    "Q4_K_M",
    "UD-Q4_K_M",
    "UD-Q4_K_XL",
    "Q4_0",
    "Q5_K_S",
    "Q5_K_M",
    "Q6_K",
    "Q8_0",
    "Q3_K_M",
    "Q2_K",
};

/// Preferred external multimodal projector GGUF payloads for automatic pulls.
/// Q8 is effectively lossless for projector inference while avoiding the
/// roughly 2x residency and download cost of F16/BF16. Users who need a dense
/// projector can still select it explicitly with `--projector BF16`.
const gguf_projector_preference = [_][]const u8{
    "Q8_0", "q8_0", "Q6_K", "q6_k", "Q5_K_M", "q5_k_m", "Q4_K_M", "q4_k_m", "f16", "bf16", "F16", "BF16",
};

fn basename(path: []const u8) []const u8 {
    if (std.mem.lastIndexOfScalar(u8, path, '/')) |slash| return path[slash + 1 ..];
    return path;
}

fn isGgufFile(path: []const u8) bool {
    return std.mem.endsWith(u8, path, ".gguf");
}

fn isOnnxFile(path: []const u8) bool {
    return std.mem.endsWith(u8, path, ".onnx");
}

fn isSafetensorsFile(path: []const u8) bool {
    return std.mem.endsWith(u8, path, ".safetensors") or std.mem.endsWith(u8, path, ".safetensors.index.json");
}

fn isFrameworkWeightFile(path: []const u8) bool {
    const base = basename(path);
    return std.mem.eql(u8, base, "pytorch_model.bin") or
        (std.mem.startsWith(u8, base, "pytorch_model-") and std.mem.endsWith(u8, base, ".bin")) or
        std.mem.eql(u8, base, "tf_model.h5") or
        std.mem.eql(u8, base, "flax_model.msgpack") or
        std.mem.endsWith(u8, base, ".ckpt");
}

pub fn summarizePayloadSupport(files: []const HubFile) PayloadSupportSummary {
    var summary: PayloadSupportSummary = .{};
    for (files) |file| {
        summary.has_gguf = summary.has_gguf or isGgufFile(file.name);
        summary.has_onnx = summary.has_onnx or isOnnxFile(file.name);
        summary.has_safetensors = summary.has_safetensors or isSafetensorsFile(file.name);
        summary.has_framework_weights = summary.has_framework_weights or isFrameworkWeightFile(file.name);
    }
    return summary;
}

fn appendModelRef(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    owner: []const u8,
    name: []const u8,
    variant: []const u8,
) !void {
    try out.appendSlice(alloc, owner);
    try out.append(alloc, '/');
    try out.appendSlice(alloc, name);
    if (variant.len > 0 and !std.mem.eql(u8, variant, "auto")) {
        try out.append(alloc, ':');
        try out.appendSlice(alloc, variant);
    }
}

fn isOpenAiClipRef(owner: []const u8, name: []const u8) bool {
    return std.mem.eql(u8, owner, "openai") and std.mem.startsWith(u8, name, "clip-");
}

pub fn noModelFilesAdviceAlloc(
    alloc: std.mem.Allocator,
    owner: []const u8,
    name: []const u8,
    variant: []const u8,
    files: []const HubFile,
) ![]u8 {
    const summary = summarizePayloadSupport(files);
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);

    try out.appendSlice(alloc, "No compatible model files found for ");
    try appendModelRef(alloc, &out, owner, name, variant);
    try out.appendSlice(alloc, ".\n");
    try out.appendSlice(alloc, "Antfly inference pull expects GGUF, ONNX, or safetensors payloads.");
    if (summary.has_framework_weights and !summary.hasCompatiblePayload()) {
        try out.appendSlice(alloc, " This repo appears to publish framework weights only, such as PyTorch, TensorFlow, or Flax files.");
    }
    try out.append(alloc, '\n');
    try out.appendSlice(alloc, "Available formats:");
    if (summary.has_gguf) try out.appendSlice(alloc, " gguf");
    if (summary.has_safetensors) try out.appendSlice(alloc, " safetensors");
    if (summary.has_onnx) try out.appendSlice(alloc, " onnx");
    if (summary.has_framework_weights) try out.appendSlice(alloc, " framework weights (explicit conversion required)");
    if (!summary.hasCompatiblePayload() and !summary.has_framework_weights) try out.appendSlice(alloc, " none recognized");
    try out.appendSlice(alloc, ". Format availability does not guarantee runtime architecture support.\n");

    if (isOpenAiClipRef(owner, name)) {
        try out.appendSlice(alloc, "For v0.2 CLIP/CLAP embeddings, use:\n");
        try out.appendSlice(alloc, "  antfly inference pull antflydb/clipclap:gguf:Q4_K\n");
        try out.appendSlice(alloc, "For an ONNX CLIP export, try:\n");
        try out.appendSlice(alloc, "  antfly inference pull Xenova/clip-vit-base-patch32:hybrid\n");
    } else {
        try out.appendSlice(alloc, "Use a repo or variant that includes GGUF, ONNX, or safetensors model files.\n");
    }

    return try out.toOwnedSlice(alloc);
}

fn isGgufProjectorFile(path: []const u8) bool {
    if (!isGgufFile(path)) return false;
    const base = basename(path);
    const ext = ".gguf";
    const stem = base[0 .. base.len - ext.len];
    // `mmproj` as any delimited token of the stem: `mmproj-model-f16`,
    // `gemma-4-mmproj`, and names such as `diffusion-mmproj-bf16-verified`,
    // which otherwise compete with the decoder for the model's GGUF.
    var tokens = std.mem.tokenizeAny(u8, stem, "-_.");
    while (tokens.next()) |token| if (std.mem.eql(u8, token, "mmproj")) return true;
    return false;
}

fn isGgufQuantBoundary(ch: u8) bool {
    return switch (ch) {
        '-', '_', '.' => true,
        else => false,
    };
}

fn ggufQuantSuffixMatches(path: []const u8, quant: []const u8) bool {
    if (!isGgufFile(path) or quant.len == 0) return false;
    const base = basename(path);
    const ext = ".gguf";
    if (base.len <= ext.len or !std.mem.endsWith(u8, base, ext)) return false;
    const stem = base[0 .. base.len - ext.len];
    if (stem.len < quant.len) return false;

    var start: usize = 0;
    while (start + quant.len <= stem.len) : (start += 1) {
        if (!std.ascii.eqlIgnoreCase(stem[start .. start + quant.len], quant)) continue;
        const has_left_boundary = start == 0 or isGgufQuantBoundary(stem[start - 1]);
        const end = start + quant.len;
        const has_right_boundary = end == stem.len or isGgufQuantBoundary(stem[end]);
        if (has_left_boundary and has_right_boundary) return true;
    }
    return false;
}

fn isClipclapClipGgufFile(path: []const u8) bool {
    return clipclapGgufSuffix(path, "clip") != null;
}

fn isClipclapClapGgufFile(path: []const u8) bool {
    return clipclapGgufSuffix(path, "clap") != null;
}

fn clipclapGgufSuffix(path: []const u8, component: []const u8) ?[]const u8 {
    if (!isGgufFile(path)) return null;
    const base = basename(path);
    var prefix_buf: [32]u8 = undefined;
    const prefix = std.fmt.bufPrint(&prefix_buf, "clipclap-{s}", .{component}) catch return null;
    if (!std.mem.startsWith(u8, base, prefix)) return null;
    const ext = ".gguf";
    const rest = base[prefix.len..];
    if (std.mem.eql(u8, rest, ext)) return "";
    if (rest.len <= 1 + ext.len or rest[0] != '.') return null;
    if (!std.mem.endsWith(u8, rest, ext)) return null;
    return rest[1 .. rest.len - ext.len];
}

fn clipclapGgufMatchesSuffix(path: []const u8, component: []const u8, suffix: []const u8) bool {
    const actual = clipclapGgufSuffix(path, component) orelse return false;
    return std.ascii.eqlIgnoreCase(actual, suffix);
}

fn appendClipclapGgufPairForQuant(
    allocator: std.mem.Allocator,
    to_download: *std.ArrayListUnmanaged(HubFile),
    files: []const HubFile,
    quant_suffix: []const u8,
) !bool {
    var clip: ?HubFile = null;
    var clap: ?HubFile = null;

    for (files) |f| {
        if (clip == null and clipclapGgufMatchesSuffix(f.name, "clip", quant_suffix)) {
            clip = f;
        } else if (clap == null and clipclapGgufMatchesSuffix(f.name, "clap", quant_suffix)) {
            clap = f;
        }
    }

    if (clip == null or clap == null) return false;
    try to_download.append(allocator, clip.?);
    try to_download.append(allocator, clap.?);
    return true;
}

fn appendFirstCompleteClipclapGgufPair(
    allocator: std.mem.Allocator,
    to_download: *std.ArrayListUnmanaged(HubFile),
    files: []const HubFile,
) !bool {
    for (files) |f| {
        const suffix = clipclapGgufSuffix(f.name, "clip") orelse continue;
        if (try appendClipclapGgufPairForQuant(allocator, to_download, files, suffix)) {
            return true;
        }
    }

    return false;
}

fn appendUnsuffixedClipclapGgufPair(
    allocator: std.mem.Allocator,
    to_download: *std.ArrayListUnmanaged(HubFile),
    files: []const HubFile,
) !bool {
    var clip: ?HubFile = null;
    var clap: ?HubFile = null;
    for (files) |f| {
        if (clip == null and isClipclapClipGgufFile(f.name)) {
            if (clipclapGgufSuffix(f.name, "clip")) |suffix| {
                if (suffix.len == 0) clip = f;
            }
        } else if (clap == null and isClipclapClapGgufFile(f.name)) {
            if (clipclapGgufSuffix(f.name, "clap")) |suffix| {
                if (suffix.len == 0) clap = f;
            }
        }
    }
    if (clip == null or clap == null) return false;
    try to_download.append(allocator, clip.?);
    try to_download.append(allocator, clap.?);
    return true;
}

/// Find the paired CLIP and CLAP GGUF files in a single-repo ClipClap layout.
fn appendBestClipclapGgufPair(
    allocator: std.mem.Allocator,
    to_download: *std.ArrayListUnmanaged(HubFile),
    files: []const HubFile,
    quant_filter: ?[]const u8,
) !bool {
    if (quant_filter != null) {
        return appendClipclapGgufPairForQuant(allocator, to_download, files, quant_filter.?);
    }
    for (&gguf_quant_preference) |quant| {
        if (try appendClipclapGgufPairForQuant(allocator, to_download, files, quant)) return true;
    }
    if (try appendUnsuffixedClipclapGgufPair(allocator, to_download, files)) return true;
    return appendFirstCompleteClipclapGgufPair(allocator, to_download, files);
}

fn isGlinerEncoderGgufFile(path: []const u8) bool {
    return glinerGgufSuffix(path, "encoder") != null;
}

fn isGlinerHeadGgufFile(path: []const u8) bool {
    return glinerGgufSuffix(path, "head") != null;
}

fn glinerGgufSuffix(path: []const u8, component: []const u8) ?[]const u8 {
    if (!isGgufFile(path)) return null;
    const base = basename(path);
    if (std.mem.eql(u8, component, "encoder") and std.mem.eql(u8, base, "encoder.gguf")) return "";
    if (std.mem.eql(u8, component, "head") and std.mem.eql(u8, base, "gliner_head.gguf")) return "";

    var prefix_buf: [48]u8 = undefined;
    const prefix = std.fmt.bufPrint(&prefix_buf, "gliner2-{s}", .{component}) catch return null;
    if (!std.mem.startsWith(u8, base, prefix)) return null;
    const ext = ".gguf";
    const rest = base[prefix.len..];
    if (std.mem.eql(u8, rest, ext)) return "";
    if (rest.len <= 1 + ext.len or rest[0] != '.') return null;
    if (!std.mem.endsWith(u8, rest, ext)) return null;
    return rest[1 .. rest.len - ext.len];
}

fn glinerGgufMatchesSuffix(path: []const u8, component: []const u8, suffix: []const u8) bool {
    const actual = glinerGgufSuffix(path, component) orelse return false;
    return std.ascii.eqlIgnoreCase(actual, suffix);
}

/// A split bundle declares component roles, independently of their precision.
/// In particular, Q8 encoders may retain an FP32 auxiliary head. Never infer
/// the head's precision or filename from the encoder's quantization suffix.
fn appendDeclaredGlinerBundle(
    allocator: std.mem.Allocator,
    selected: *std.ArrayListUnmanaged(HubFile),
    files: []const HubFile,
    bytes: []const u8,
    quant_filter: ?[]const u8,
) !?bool {
    const parsed = try std.json.parseFromSlice(std.json.Value, allocator, bytes, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidInferenceBundle;
    const object = parsed.value.object;
    const family = object.get("family") orelse return null;
    if (family != .string or !std.mem.eql(u8, family.string, "gliner2_split_bundle/v1")) return null;
    const encoder = object.get("encoder") orelse return error.InvalidInferenceBundle;
    const head = object.get("head") orelse return error.InvalidInferenceBundle;
    if (encoder != .string or head != .string or
        !managed_receipt.artifactPathIsSafe(encoder.string) or
        !managed_receipt.artifactPathIsSafe(head.string) or
        !isGgufFile(encoder.string) or !isGgufFile(head.string) or
        std.mem.eql(u8, encoder.string, head.string)) return error.InvalidInferenceBundle;
    if (quant_filter) |quant| {
        // The descriptor selects the default, not the only available variant.
        // Limit fallback to a complete GLiNER pair: a generic GGUF may belong
        // to an unrelated model in the same repository.
        if (!ggufQuantSuffixMatches(encoder.string, quant))
            return try appendGlinerSplitGgufBundleForQuant(allocator, selected, files, quant);
    }
    if (!hasFile(files, encoder.string) or !hasFile(files, head.string)) return error.MissingModelArtifact;
    _ = try appendMatchingFileIfMissing(allocator, selected, files, encoder.string);
    _ = try appendMatchingFileIfMissing(allocator, selected, files, head.string);
    return true;
}

fn appendGlinerSplitGgufBundleForQuant(
    allocator: std.mem.Allocator,
    to_download: *std.ArrayListUnmanaged(HubFile),
    files: []const HubFile,
    quant_suffix: []const u8,
) !bool {
    var encoder: ?HubFile = null;
    var head: ?HubFile = null;

    for (files) |f| {
        if (encoder == null and glinerGgufMatchesSuffix(f.name, "encoder", quant_suffix)) {
            encoder = f;
        } else if (head == null and glinerGgufMatchesSuffix(f.name, "head", quant_suffix)) {
            head = f;
        }
    }

    if (encoder == null or head == null) return false;
    try to_download.append(allocator, encoder.?);
    try to_download.append(allocator, head.?);
    return true;
}

fn appendGlinerSplitGgufBundle(
    allocator: std.mem.Allocator,
    to_download: *std.ArrayListUnmanaged(HubFile),
    files: []const HubFile,
    quant_filter: ?[]const u8,
) !bool {
    if (quant_filter) |quant| {
        return appendGlinerSplitGgufBundleForQuant(allocator, to_download, files, quant);
    }

    for (&gguf_quant_preference) |quant| {
        if (try appendGlinerSplitGgufBundleForQuant(allocator, to_download, files, quant)) return true;
    }
    if (try appendGlinerSplitGgufBundleForQuant(allocator, to_download, files, "")) return true;

    for (files) |f| {
        const suffix = glinerGgufSuffix(f.name, "encoder") orelse continue;
        if (try appendGlinerSplitGgufBundleForQuant(allocator, to_download, files, suffix)) return true;
    }
    return false;
}

fn hasGlinerSplitGgufCandidate(files: []const HubFile) bool {
    for (files) |file| {
        if (isGlinerEncoderGgufFile(file.name) or isGlinerHeadGgufFile(file.name)) return true;
    }
    return false;
}

fn hasClipclapGgufCandidate(files: []const HubFile) bool {
    for (files) |file| {
        if (isClipclapClipGgufFile(file.name) or isClipclapClapGgufFile(file.name)) return true;
    }
    return false;
}

fn appendBestRequestedGgufPayload(
    allocator: std.mem.Allocator,
    to_download: *std.ArrayListUnmanaged(HubFile),
    files: []const HubFile,
    quant_filter: ?[]const u8,
    projector_selection: ProjectorSelection,
) !bool {
    const has_clipclap_gguf = hasClipclapGgufCandidate(files);
    if (try appendBestClipclapGgufPair(allocator, to_download, files, quant_filter)) {
        return true;
    }
    if (has_clipclap_gguf) return false;
    const has_gliner_split_gguf = hasGlinerSplitGgufCandidate(files);
    if (try appendGlinerSplitGgufBundle(allocator, to_download, files, quant_filter)) {
        return true;
    }
    if (has_gliner_split_gguf) return false;
    if (try appendBestGgufFile(allocator, to_download, files, quant_filter)) {
        _ = try appendSelectedGgufProjectorFile(allocator, to_download, files, projector_selection);
        return true;
    }
    return false;
}

/// Find the best .gguf file in the repo. If quant_filter is set (e.g. "Q4_K_M"),
/// pick the file whose name contains that substring. Otherwise pick by preference order.
/// A candidate that is one shard of a split checkpoint (`<prefix>-00001-of-000NN.gguf`)
/// is only ever selected as its complete shard set -- see `appendGgufArtifactFiles`.
fn appendBestGgufFile(
    allocator: std.mem.Allocator,
    to_download: *std.ArrayListUnmanaged(HubFile),
    files: []const HubFile,
    quant_filter: ?[]const u8,
) !bool {
    // If a specific quant was requested, find the first .gguf matching it.
    if (quant_filter) |filter| {
        for (files) |f| {
            if (isGgufFile(f.name) and
                !isGgufProjectorFile(f.name) and
                ggufQuantSuffixMatches(f.name, filter))
            {
                if (try appendGgufArtifactFiles(allocator, to_download, files, f)) return true;
            }
        }
        return false;
    }
    // Auto-select: try preferred quants in order.
    for (&gguf_quant_preference) |quant| {
        for (files) |f| {
            if (isGgufFile(f.name) and
                !isGgufProjectorFile(f.name) and
                ggufQuantSuffixMatches(f.name, quant))
            {
                if (try appendGgufArtifactFiles(allocator, to_download, files, f)) return true;
            }
        }
    }
    // Fallback: any .gguf file.
    for (files) |f| {
        if (isGgufFile(f.name) and !isGgufProjectorFile(f.name)) {
            if (try appendGgufArtifactFiles(allocator, to_download, files, f)) return true;
        }
    }
    return false;
}

/// The basename's "-<index>-of-<count>.gguf" split-shard suffix, if any.
/// Shared with `gguf/merge.zig` so a shard name is recognized identically
/// here (selection) and there (the merge pull performs after download).
fn parseGgufSplitName(name: []const u8) ?gguf_merge.SplitName {
    return gguf_merge.parseSplitName(basename(name));
}

fn findHubFile(files: []const HubFile, name: []const u8) ?HubFile {
    for (files) |f| {
        if (std.mem.eql(u8, f.name, name)) return f;
    }
    return null;
}

/// Append the complete GGUF artifact `candidate` belongs to: just itself,
/// unless it is one shard of a split checkpoint, in which case every sibling
/// shard (in shard order) is resolved from `files` and appended together.
/// Returns false -- appending nothing -- when `candidate` is a split shard
/// but the repository does not list a complete set of its siblings, so a
/// caller never downloads a single shard as if it were the whole model.
fn appendGgufArtifactFiles(
    allocator: std.mem.Allocator,
    to_download: *std.ArrayListUnmanaged(HubFile),
    files: []const HubFile,
    candidate: HubFile,
) !bool {
    const split = parseGgufSplitName(candidate.name) orelse {
        try to_download.append(allocator, candidate);
        return true;
    };
    const dir = std.fs.path.dirname(candidate.name) orelse "";
    const shards = try allocator.alloc(HubFile, split.shard_count);
    defer allocator.free(shards);
    for (0..split.shard_count) |i| {
        const shard_index: u32 = @intCast(i + 1);
        if (shard_index == split.shard_index) {
            shards[i] = candidate;
            continue;
        }
        const shard_name = try split.pathFor(allocator, dir, shard_index);
        defer allocator.free(shard_name);
        shards[i] = findHubFile(files, shard_name) orelse return false;
    }
    try to_download.appendSlice(allocator, shards);
    return true;
}

/// Find the best external multimodal projector GGUF, if the repo provides one.
fn appendBestGgufProjectorFile(
    allocator: std.mem.Allocator,
    to_download: *std.ArrayListUnmanaged(HubFile),
    files: []const HubFile,
) !bool {
    for (&gguf_projector_preference) |preferred| {
        for (files) |f| {
            if (isGgufProjectorFile(f.name) and std.mem.indexOf(u8, f.name, preferred) != null) {
                try to_download.append(allocator, f);
                return true;
            }
        }
    }

    for (files) |f| {
        if (isGgufProjectorFile(f.name)) {
            try to_download.append(allocator, f);
            return true;
        }
    }

    return false;
}

fn appendSelectedGgufProjectorFile(
    allocator: std.mem.Allocator,
    to_download: *std.ArrayListUnmanaged(HubFile),
    files: []const HubFile,
    selection: ProjectorSelection,
) !bool {
    return switch (selection) {
        .auto => appendBestGgufProjectorFile(allocator, to_download, files),
        .none => false,
        .match => |value| appendMatchingGgufProjectorFile(allocator, to_download, files, value),
    };
}

fn appendMatchingGgufProjectorFile(
    allocator: std.mem.Allocator,
    to_download: *std.ArrayListUnmanaged(HubFile),
    files: []const HubFile,
    selector: []const u8,
) !bool {
    for (files) |f| {
        if (!isGgufProjectorFile(f.name)) continue;
        const base = basename(f.name);
        if (std.mem.eql(u8, f.name, selector) or
            std.mem.eql(u8, base, selector) or
            ggufQuantSuffixMatches(f.name, selector))
        {
            try to_download.append(allocator, f);
            return true;
        }
    }
    return false;
}

fn appendMatchingFile(
    allocator: std.mem.Allocator,
    to_download: *std.ArrayListUnmanaged(HubFile),
    files: []const HubFile,
    candidate: []const u8,
) !bool {
    for (files) |f| {
        if (std.mem.eql(u8, f.name, candidate)) {
            try to_download.append(allocator, f);
            return true;
        }
    }
    return false;
}

fn appendFirstMatchingFile(
    allocator: std.mem.Allocator,
    to_download: *std.ArrayListUnmanaged(HubFile),
    files: []const HubFile,
    candidates: []const []const u8,
) !bool {
    for (candidates) |candidate| {
        if (try appendMatchingFile(allocator, to_download, files, candidate)) {
            return true;
        }
    }
    return false;
}

fn appendMatchingFileIfMissing(
    allocator: std.mem.Allocator,
    to_download: *std.ArrayListUnmanaged(HubFile),
    files: []const HubFile,
    candidate: []const u8,
) !bool {
    for (to_download.items) |existing| {
        if (std.mem.eql(u8, existing.name, candidate)) return false;
    }
    return appendMatchingFile(allocator, to_download, files, candidate);
}

fn appendSidecarIfPresent(
    allocator: std.mem.Allocator,
    to_download: *std.ArrayListUnmanaged(HubFile),
    files: []const HubFile,
    filename: []const u8,
) !void {
    const dot_data = try std.fmt.allocPrint(allocator, "{s}.data", .{filename});
    defer allocator.free(dot_data);
    _ = try appendMatchingFileIfMissing(allocator, to_download, files, dot_data);

    if (std.mem.endsWith(u8, filename, ".onnx")) {
        const underscore_data = try std.fmt.allocPrint(allocator, "{s}_data", .{filename});
        defer allocator.free(underscore_data);
        _ = try appendMatchingFileIfMissing(allocator, to_download, files, underscore_data);
    }
}

fn appendAllMatchingFiles(
    allocator: std.mem.Allocator,
    to_download: *std.ArrayListUnmanaged(HubFile),
    files: []const HubFile,
    candidates: []const []const u8,
) !bool {
    var found = false;
    for (candidates) |candidate| {
        if (try appendMatchingFileIfMissing(allocator, to_download, files, candidate)) {
            found = true;
            try appendSidecarIfPresent(allocator, to_download, files, candidate);
        }
    }
    return found;
}

fn appendPreferredOnnxPayload(
    allocator: std.mem.Allocator,
    to_download: *std.ArrayListUnmanaged(HubFile),
    files: []const HubFile,
    candidates: []const []const u8,
) !bool {
    const found = try appendFirstMatchingFile(allocator, to_download, files, candidates);
    if (!found) return false;

    const payload = to_download.items[to_download.items.len - 1].name;
    try appendSidecarIfPresent(allocator, to_download, files, payload);
    return true;
}

fn splitDirAndBase(path: []const u8) struct { dir: []const u8, base: []const u8 } {
    if (std.mem.lastIndexOfScalar(u8, path, '/')) |slash| {
        return .{ .dir = path[0 .. slash + 1], .base = path[slash + 1 ..] };
    }
    return .{ .dir = "", .base = path };
}

fn appendSafetensorsIndexAndShards(
    allocator: std.mem.Allocator,
    to_download: *std.ArrayListUnmanaged(HubFile),
    files: []const HubFile,
    index_name: []const u8,
) !bool {
    // The index is authoritative, including nonstandard shard names. Expand
    // its weight_map only after fetching it from the resolved snapshot.
    return appendMatchingFileIfMissing(allocator, to_download, files, index_name);
}

fn appendPreferredSafetensorsPayload(
    allocator: std.mem.Allocator,
    to_download: *std.ArrayListUnmanaged(HubFile),
    files: []const HubFile,
) !bool {
    for (&safetensors_index_candidates) |candidate| {
        if (try appendSafetensorsIndexAndShards(allocator, to_download, files, candidate)) {
            return true;
        }
    }

    return appendFirstMatchingFile(allocator, to_download, files, &safetensors_candidates);
}

fn isAdapterArtifact(path: []const u8) bool {
    if (!std.mem.startsWith(u8, path, "adapters/")) return false;
    return std.mem.endsWith(u8, path, "/adapter_config.json") or
        std.mem.endsWith(u8, path, "/adapter_model.safetensors");
}

fn appendAdapterArtifacts(
    allocator: std.mem.Allocator,
    to_download: *std.ArrayListUnmanaged(HubFile),
    files: []const HubFile,
) !usize {
    var appended: usize = 0;
    for (files) |file| {
        if (!isAdapterArtifact(file.name)) continue;
        if (try appendMatchingFileIfMissing(allocator, to_download, files, file.name)) {
            appended += 1;
        }
    }
    return appended;
}

fn hasFile(files: []const HubFile, candidate: []const u8) bool {
    for (files) |file| {
        if (std.mem.eql(u8, file.name, candidate)) return true;
    }
    return false;
}

fn findPreferredFile(
    files: []const HubFile,
    suffixes: []const []const u8,
    preferred_substrings: []const []const u8,
) ?HubFile {
    for (preferred_substrings) |preferred| {
        for (files) |file| {
            for (suffixes) |suffix| {
                if (std.mem.endsWith(u8, file.name, suffix) and std.mem.indexOf(u8, file.name, preferred) != null) {
                    return file;
                }
            }
        }
    }

    for (files) |file| {
        for (suffixes) |suffix| {
            if (std.mem.endsWith(u8, file.name, suffix)) return file;
        }
    }

    return null;
}

fn appendMultiStageArtifacts(
    allocator: std.mem.Allocator,
    to_download: *std.ArrayListUnmanaged(HubFile),
    files: []const HubFile,
) !bool {
    if (!hasFile(files, "antfly_metadata.json")) return false;

    _ = try appendMatchingFileIfMissing(allocator, to_download, files, "antfly_metadata.json");

    var found_stage_payload = false;
    for (files) |file| {
        if (std.mem.endsWith(u8, file.name, ".onnx")) {
            if (try appendMatchingFileIfMissing(allocator, to_download, files, file.name)) {
                found_stage_payload = true;
                try appendSidecarIfPresent(allocator, to_download, files, file.name);
            }
            continue;
        }

        if (std.mem.endsWith(u8, file.name, ".json") or
            std.mem.endsWith(u8, file.name, ".txt") or
            std.mem.endsWith(u8, file.name, ".model"))
        {
            _ = try appendMatchingFileIfMissing(allocator, to_download, files, file.name);
        }
    }

    return found_stage_payload;
}

fn appendPreexportedPaddleOCRArtifacts(
    allocator: std.mem.Allocator,
    to_download: *std.ArrayListUnmanaged(HubFile),
    files: []const HubFile,
) !SyntheticMetadataPlan {
    if (hasFile(files, "antfly_metadata.json")) return .none;

    const det = findPreferredFile(files, &.{ "/det.onnx", "det.onnx" }, &.{ "/v3/", "/v5/" }) orelse return .none;
    const rec = findPreferredFile(files, &.{ "/rec.onnx", "rec.onnx" }, &.{ "/english/", "/latin/" }) orelse return .none;
    const dict = findPreferredFile(files, &.{ "/dict.txt", "ppocr_keys_v1.txt", "dict.txt" }, &.{ "/english/", "/latin/" }) orelse return .none;

    _ = try appendMatchingFileIfMissing(allocator, to_download, files, det.name);
    try appendSidecarIfPresent(allocator, to_download, files, det.name);
    _ = try appendMatchingFileIfMissing(allocator, to_download, files, rec.name);
    try appendSidecarIfPresent(allocator, to_download, files, rec.name);
    _ = try appendMatchingFileIfMissing(allocator, to_download, files, dict.name);

    const det_dir = std.fs.path.dirname(det.name);
    if (det_dir) |path| {
        const config = try std.fmt.allocPrint(allocator, "{s}/config.json", .{path});
        defer allocator.free(config);
        _ = try appendMatchingFileIfMissing(allocator, to_download, files, config);
    }
    const rec_dir = std.fs.path.dirname(rec.name);
    if (rec_dir) |path| {
        const config = try std.fmt.allocPrint(allocator, "{s}/config.json", .{path});
        defer allocator.free(config);
        _ = try appendMatchingFileIfMissing(allocator, to_download, files, config);
    }

    return .{ .paddleocr = .{
        .detection_model = det.name,
        .recognition_model = rec.name,
        .char_dict_file = dict.name,
    } };
}

fn writeSyntheticMetadata(
    allocator: std.mem.Allocator,
    io: std.Io,
    dest_dir: []const u8,
    plan: SyntheticMetadataPlan,
) !?ManagedArtifactReceipt {
    switch (plan) {
        .none => return null,
        .detector => |item| {
            const metadata = try std.json.Stringify.valueAlloc(allocator, .{
                .model_type = "paddleocr",
                .pipeline_type = "multistage_ocr",
                .reader_tasks = .{"detect"},
                .stages = .{ .detection = .{ .model_file = "inference.onnx", .post_processor = "db", .bgr = true, .threshold = item.threshold, .box_threshold = item.box_threshold, .unclip_ratio = item.unclip_ratio } },
            }, .{});
            defer allocator.free(metadata);
            const path = try std.fs.path.join(allocator, &.{ dest_dir, "antfly_metadata.json" });
            defer allocator.free(path);
            try writeFileAtomically(allocator, io, path, metadata);
            return .{ .path = "antfly_metadata.json", .size = metadata.len };
        },
        .paddleocr => |payload| {
            const metadata =
                try std.fmt.allocPrint(allocator,
                    \\{{
                    \\  "model_type": "paddleocr",
                    \\  "pipeline_type": "multistage_ocr",
                    \\  "stages": {{
                    \\    "detection": {{
                    \\      "model_file": "{s}",
                    \\      "post_processor": "db"
                    \\    }},
                    \\    "recognition": {{
                    \\      "type": "ctc",
                    \\      "model_file": "{s}",
                    \\      "char_dict_file": "{s}"
                    \\    }}
                    \\  }}
                    \\}}
                , .{ payload.detection_model, payload.recognition_model, payload.char_dict_file });
            defer allocator.free(metadata);

            const metadata_path = try std.fmt.allocPrint(allocator, "{s}/antfly_metadata.json", .{dest_dir});
            defer allocator.free(metadata_path);
            try writeFileAtomically(allocator, io, metadata_path, metadata);
            return .{
                .path = "antfly_metadata.json",
                .size = metadata.len,
            };
        },
    }
}

pub const DownloadProgress = struct {
    /// The model reference being pulled; set by `ModelRegistry.pullWithProgress`
    /// (a pull can include a companion model with its own reports).
    model: []const u8 = "",
    file: []const u8,
    bytes_downloaded: u64,
    total_bytes: ?u64,
    files_done: usize,
    files_total: usize,
    /// True when the artifact was verified locally and no response body was
    /// transferred. The byte counters describe completed artifact bytes, not
    /// necessarily network traffic.
    cached: bool = false,
};

pub const ProgressCallback = *const fn (progress: DownloadProgress, ctx: ?*anyopaque) void;

pub const ProgressSink = struct {
    callback: ?ProgressCallback = null,
    context: ?*anyopaque = null,
    /// Set by the consumer (typically from `callback`) to stop the download.
    /// Checked after each file's end report and before and after every
    /// artifact, so a cancel decided in a callback is always honored.
    cancelled: ?*const std.atomic.Value(bool) = null,

    pub fn checkCancelled(self: ProgressSink) error{Canceled}!void {
        const flag = self.cancelled orelse return;
        if (flag.load(.acquire)) return error.Canceled;
    }
};

const progress_report_bytes: u64 = 16 * 1024 * 1024;

const OffsetFileWriter = struct {
    file: std.Io.File,
    io: std.Io,
    offset: u64,
    max_offset: u64,

    pub fn writeAll(self: *OffsetFileWriter, data: []const u8) !void {
        const next_offset = std.math.add(u64, self.offset, data.len) catch
            return error.DownloadSizeLimitExceeded;
        if (next_offset > self.max_offset) return error.DownloadSizeLimitExceeded;
        try self.file.writePositionalAll(self.io, data, self.offset);
        self.offset = next_offset;
    }
};

const FileProgressCtx = struct {
    progress: ProgressSink,
    file: []const u8,
    total_bytes: ?u64,
    files_done: usize,
    files_total: usize,
    base_offset: u64 = 0,
    next_report_at: u64 = progress_report_bytes,

    fn onWriterProgress(progress: httpx.WriterProgress, raw_ctx: ?*anyopaque) void {
        const ctx = raw_ctx orelse return;
        var self: *FileProgressCtx = @ptrCast(@alignCast(ctx));
        const cb = self.progress.callback orelse return;
        const current = self.base_offset + progress.bytes_written;
        const done = if (self.total_bytes) |total| current >= total else false;
        if (done) return;
        if (current < self.next_report_at) return;

        cb(.{
            .file = self.file,
            .bytes_downloaded = current,
            .total_bytes = self.total_bytes,
            .files_done = self.files_done,
            .files_total = self.files_total,
        }, self.progress.context);

        self.next_report_at = current + progress_report_bytes;
    }
};

fn managedPath(
    allocator: std.mem.Allocator,
    dest_dir: []const u8,
    filename: []const u8,
) ![]u8 {
    return std.fs.path.join(allocator, &.{ dest_dir, filename });
}

pub fn managedSiblingPath(
    allocator: std.mem.Allocator,
    destination: []const u8,
    suffix: []const u8,
) ![]u8 {
    const leaf = try std.fmt.allocPrint(allocator, ".{s}{s}", .{ std.fs.path.basename(destination), suffix });
    defer allocator.free(leaf);
    return std.fs.path.join(allocator, &.{ std.fs.path.dirname(destination) orelse ".", leaf });
}

pub fn managedModelLockPathAlloc(
    allocator: std.mem.Allocator,
    destination: []const u8,
) ![]u8 {
    return managedSiblingPath(allocator, destination, managed_download_lock_filename);
}

pub fn pathExists(dir: std.Io.Dir, io: std.Io, path: []const u8) !bool {
    dir.access(io, path, .{}) catch |err| switch (err) {
        error.FileNotFound => return false,
        else => return err,
    };
    return true;
}

pub fn removeTreeIfExists(dir: std.Io.Dir, io: std.Io, path: []const u8) !void {
    if (!try pathExists(dir, io, path)) return;
    try dir.deleteTree(io, path);
}

/// One policy for selected artifacts, whether newly staged or already cached.
/// Synthetic descriptors and generated manifests count toward the same limits.
fn validateArtifactLimits(artifacts: anytype, extra_bytes: u64, config: HubConfig) !void {
    if (config.max_artifact_bytes == 0 or config.max_model_bytes == 0) return error.InvalidDownloadSizeLimit;
    var total: u64 = extra_bytes;
    for (artifacts) |artifact| total = std.math.add(u64, total, artifact.size) catch return error.ModelSizeLimitExceeded;
    if (total > config.max_model_bytes) return error.ModelSizeLimitExceeded;
    if (extra_bytes > config.max_artifact_bytes) return error.DownloadSizeLimitExceeded;
    for (artifacts) |artifact| if (artifact.size > config.max_artifact_bytes) return error.DownloadSizeLimitExceeded;
}

pub fn validateManagedDownloadLimits(allocator: std.mem.Allocator, io: std.Io, directory: []const u8, config: HubConfig) !void {
    var plan = try managed_receipt.loadValidatedPlan(allocator, io, directory);
    defer plan.deinit();
    try validateArtifactLimits(plan.artifacts, 0, config);
}

pub const bundle_descriptor_filename = "antfly_inference_bundle.json";

/// Generated descriptors are executable artifacts too. Their expected bytes
/// come from the catalog, so even legacy receipts without a digest can be
/// verified without changing the published installation.
pub const GeneratedArtifact = struct {
    path: []const u8,
    bytes: []const u8,

    fn sha256(self: GeneratedArtifact) [64]u8 {
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(self.bytes, &digest, .{});
        return std.fmt.bytesToHex(digest, .lower);
    }
};

pub const PinnedBundleContract = struct {
    artifacts: []const qwen3vl_catalog.Artifact,
    generated: []const GeneratedArtifact = &.{},
};

/// Reuse only a fully verified, immutable catalog bundle. Mutable Hub refs
/// still resolve metadata and go through the publication transaction.
/// Checking hashes here also repairs same-size local corruption on re-pull.
pub fn installedPinnedBundleMatches(
    allocator: std.mem.Allocator,
    io: std.Io,
    directory: []const u8,
    contract: PinnedBundleContract,
    config: HubConfig,
    progress: ProgressSink,
) !bool {
    var receipt = managed_receipt.loadValidated(allocator, io, directory) catch |err| switch (err) {
        error.OutOfMemory, error.Canceled => return err,
        else => return false,
    } orelse return false;
    defer receipt.deinit();
    // The task/capability manifest is receipt-verified separately because it
    // may contain caller overrides. Every catalog descriptor is pinned below.
    if (receipt.artifacts.len != contract.artifacts.len + contract.generated.len + 1 or receipt.find("model_manifest.json") == null) return false;
    try validateArtifactLimits(receipt.artifacts, 0, config);
    for (contract.artifacts) |expected| {
        const actual = receipt.find(expected.path) orelse return false;
        if (actual.size != expected.size) return false;
        try progress.checkCancelled();
        managed_receipt.verifyValidatedArtifactSha256(io, actual, expected.sha256) catch |err| switch (err) {
            error.Canceled => return err,
            else => return false,
        };
    }
    for (contract.generated) |expected| {
        const actual = receipt.find(expected.path) orelse return false;
        if (actual.size != expected.bytes.len) return false;
        const digest = expected.sha256();
        try progress.checkCancelled();
        managed_receipt.verifyValidatedArtifactSha256(io, actual, &digest) catch |err| switch (err) {
            error.Canceled => return err,
            else => return false,
        };
    }
    const manifest = receipt.find("model_manifest.json").?;
    const digest = manifest.sha256 orelse return false;
    try progress.checkCancelled();
    managed_receipt.verifyValidatedArtifactSha256(io, manifest, digest) catch |err| switch (err) {
        error.Canceled => return err,
        else => return false,
    };
    return true;
}

/// Finish recovery after the locked caller verified the published bundle.
/// An idempotent pull must not strand backups or interrupted private staging.
pub fn finishVerifiedManagedInstall(allocator: std.mem.Allocator, io: std.Io, destination: []const u8) !void {
    var removed = false;
    for ([_][]const u8{ managed_download_staging_suffix, managed_download_backup_suffix }) |suffix| {
        const path = try managedSiblingPath(allocator, destination, suffix);
        defer allocator.free(path);
        if (try pathExists(std.Io.Dir.cwd(), io, path)) {
            try removeTreeIfExists(std.Io.Dir.cwd(), io, path);
            removed = true;
        }
    }
    if (removed) try syncManagedDirectory(io, std.fs.path.dirname(destination) orelse ".");
}

fn seedManagedArtifactsWithHardLinks(
    allocator: std.mem.Allocator,
    io: std.Io,
    source_dir: []const u8,
    staging_dir: []const u8,
) !void {
    var receipt = managed_receipt.loadValidated(allocator, io, source_dir) catch |err| switch (err) {
        error.InvalidManagedDownload,
        error.IncompleteManagedDownload,
        error.ModelArtifactOutsideRoot,
        => return,
        else => return err,
    } orelse return;
    defer receipt.deinit();

    const cwd = std.Io.Dir.cwd();
    for (receipt.artifacts) |artifact| {
        const staging_path = try std.fs.path.join(allocator, &.{ staging_dir, artifact.path });
        defer allocator.free(staging_path);
        if (std.fs.path.dirname(staging_path)) |parent| try cwd.createDirPath(io, parent);

        // Hard links let a repair reuse verified multi-gigabyte weights without
        // copying them. Downloads install replacements with atomic rename, so
        // changing the staged file can never mutate the published inode.
        std.Io.Dir.hardLink(cwd, artifact.canonical_path, cwd, staging_path, io, .{ .follow_symlinks = false }) catch continue;
    }
}

fn sameDownloadSource(left: ?managed_receipt.DownloadSource, right: ?managed_receipt.DownloadSource) bool {
    const a = left orelse return right == null;
    const b = right orelse return false;
    inline for (@typeInfo(managed_receipt.DownloadSource).@"struct".field_names) |name| {
        const x = @field(a, name);
        const y = @field(b, name);
        if (@TypeOf(x) == ?[]const u8) {
            if (x) |value| {
                if (!std.mem.eql(u8, value, y orelse return false)) return false;
            } else if (y != null) return false;
        } else if (!std.mem.eql(u8, x, y)) return false;
    }
    return true;
}

fn unchangedPublishedInstall(allocator: std.mem.Allocator, io: std.Io, destination: []const u8, staging: []const u8) !bool {
    var published = managed_receipt.loadValidated(allocator, io, destination) catch |err| switch (err) {
        error.OutOfMemory, error.Canceled => return err,
        else => return false,
    } orelse return false;
    defer published.deinit();
    var candidate = try managed_receipt.loadValidated(allocator, io, staging) orelse return false;
    defer candidate.deinit();
    // Receipt formatting, artifact order, and adding a previously absent
    // checksum do not change executable bytes. Preserve source provenance and
    // the exact artifact set, then prove byte identity for replaced inodes.
    if (published.parsed.value.version != candidate.parsed.value.version or
        !sameDownloadSource(published.parsed.value.source, candidate.parsed.value.source) or
        published.artifacts.len != candidate.artifacts.len) return false;
    const cwd = std.Io.Dir.cwd();
    for (candidate.artifacts) |artifact| {
        const old = published.find(artifact.path) orelse return false;
        if (old.size != artifact.size) return false;
        // An absent legacy digest can be proven below. Conflicting declared
        // digests require publication so a re-pull repairs a bad old receipt.
        if (old.sha256) |old_digest| if (artifact.sha256) |new_digest| {
            if (!std.ascii.eqlIgnoreCase(old_digest, new_digest)) return false;
        };
        const old_stat = try cwd.statFile(io, old.canonical_path, .{});
        const new_stat = try cwd.statFile(io, artifact.canonical_path, .{});
        // Download validation already verified shared immutable inodes.
        if (old_stat.inode == new_stat.inode) continue;
        const digest = artifact.sha256 orelse return false;
        managed_receipt.verifyValidatedArtifactSha256(io, old, digest) catch |err| switch (err) {
            error.Canceled => return err,
            else => return false,
        };
    }
    return true;
}

/// Recover only published directory renames. The catalog lock owns this
/// operation; it never touches private staging. A parent-directory lease also
/// excludes pathname-based readers while recovery restores a prior generation.
/// This lets an unrelated pull repair a killed publisher without lock inversion.
pub fn recoverManagedPublication(allocator: std.mem.Allocator, io: std.Io, destination: []const u8) !void {
    return recoverManagedPublicationJournaled(allocator, io, destination, null);
}

pub fn recoverManagedPublicationJournaled(allocator: std.mem.Allocator, io: std.Io, destination: []const u8, journal: ?publication_lease.MutationJournal) !void {
    const backup = try managedSiblingPath(allocator, destination, managed_download_backup_suffix);
    defer allocator.free(backup);
    if (!try pathExists(std.Io.Dir.cwd(), io, backup)) return;
    var lease = try publication_lease.WriteLease.acquire(allocator, io, destination);
    defer lease.deinit(io);
    return recoverManagedPublicationWithLease(allocator, io, destination, &lease, journal);
}

pub fn recoverManagedPublicationWithLease(allocator: std.mem.Allocator, io: std.Io, destination: []const u8, lease: *const publication_lease.WriteLease, journal: ?publication_lease.MutationJournal) !void {
    try lease.requireDestination(io, destination);
    const backup = try managedSiblingPath(allocator, destination, managed_download_backup_suffix);
    defer allocator.free(backup);
    const cwd = std.Io.Dir.cwd();
    if (!try pathExists(cwd, io, backup)) return;
    const destination_exists = try pathExists(cwd, io, destination);
    var current = if (destination_exists) managed_receipt.loadValidated(allocator, io, destination) catch |err| switch (@as(anyerror, err)) {
        error.InvalidManagedDownload, error.IncompleteManagedDownload, error.InvalidModelArtifactPath, error.InvalidModelArtifactKind, error.ModelArtifactOutsideRoot, error.FileNotFound, error.NotDir, error.IsDir, error.SymLinkLoop, error.StreamTooLong => null,
        // Allocation/operational failure is not evidence to discard a directory.
        else => return err,
    } else null;
    defer if (current) |*receipt| receipt.deinit();
    if (current != null) {
        try removeTreeIfExists(cwd, io, backup);
    } else {
        // Validate managed backups before restoring; an unmanaged legacy
        // installation remains valid rollback state for its first managed pull.
        var receipt = try managed_receipt.loadValidated(allocator, io, backup);
        defer if (receipt) |*value| value.deinit();
        if (journal) |active| try active.beforeMutation();
        if (destination_exists) try removeTreeIfExists(cwd, io, destination);
        try std.Io.Dir.rename(cwd, backup, cwd, destination, io);
    }
    try syncManagedDirectory(io, std.fs.path.dirname(destination) orelse ".");
}

/// A pull transaction built beside the published model directory.
///
/// Downloads never mutate the active cache. Verified existing artifacts are
/// hard-linked into the staging tree for zero-copy reuse, and the completed
/// tree is published with same-filesystem renames. An interrupted publication
/// is recovered on the next pull from the retained backup directory.
pub const ManagedModelTransaction = struct {
    allocator: std.mem.Allocator,
    destination: []u8,
    staging: []u8,
    backup: []u8,
    committed: bool = false,

    pub fn begin(
        allocator: std.mem.Allocator,
        io: std.Io,
        destination: []const u8,
    ) !ManagedModelTransaction {
        return beginPrepared(allocator, io, destination, null);
    }

    pub fn beginWithLease(allocator: std.mem.Allocator, io: std.Io, destination: []const u8, lease: *const publication_lease.WriteLease) !ManagedModelTransaction {
        try lease.requireDestination(io, destination);
        return beginPrepared(allocator, io, destination, lease);
    }

    fn beginPrepared(allocator: std.mem.Allocator, io: std.Io, destination: []const u8, lease: ?*const publication_lease.WriteLease) !ManagedModelTransaction {
        try @import("publication_lease.zig").Lease.assertMutable(allocator, io, destination);
        const owned_destination = try allocator.dupe(u8, destination);
        errdefer allocator.free(owned_destination);
        const staging = try managedSiblingPath(allocator, destination, managed_download_staging_suffix);
        errdefer allocator.free(staging);
        const backup = try managedSiblingPath(allocator, destination, managed_download_backup_suffix);
        errdefer allocator.free(backup);
        const transaction = ManagedModelTransaction{
            .allocator = allocator,
            .destination = owned_destination,
            .staging = staging,
            .backup = backup,
        };

        const cwd = std.Io.Dir.cwd();
        if (lease) |active| {
            // A catalog publisher recovers under its journal before preparing
            // private staging. Do not permit a hidden namespace mutation here.
            if (try pathExists(cwd, io, transaction.backup)) return error.ModelArtifactsChanging;
            try active.requireDestination(io, destination);
        } else try recoverManagedPublication(allocator, io, destination);

        if (!try pathExists(cwd, io, transaction.staging)) {
            try cwd.createDirPath(io, transaction.staging);
        }
        try seedManagedArtifactsWithHardLinks(allocator, io, transaction.destination, transaction.staging);
        try beginManagedDownload(allocator, io, transaction.staging);
        return transaction;
    }

    pub fn commit(self: *ManagedModelTransaction, io: std.Io) !void {
        if (self.committed) return error.ManagedDownloadAlreadyCommitted;
        {
            var shared = try publication_lease.Lease.shared(self.allocator, io, self.destination);
            defer shared.deinit(io);
            if (try self.finishIfUnchanged(io)) return;
        }
        var lease = try publication_lease.WriteLease.acquire(self.allocator, io, self.destination);
        defer lease.deinit(io);
        return self.publishWithLease(io, &lease, null);
    }

    pub fn commitWithLease(self: *ManagedModelTransaction, io: std.Io, lease: *const publication_lease.WriteLease, journal: ?publication_lease.MutationJournal) !void {
        try lease.requireDestination(io, self.destination);
        if (try self.finishIfUnchanged(io)) return;
        return self.publishWithLease(io, lease, journal);
    }

    /// The catalog publisher holds its writer lock and a shared destination
    /// lease while comparing content. Readers may keep constructing from the
    /// unchanged installation throughout this potentially large hash pass.
    pub fn finishIfUnchanged(self: *ManagedModelTransaction, io: std.Io) !bool {
        if (self.committed) return error.ManagedDownloadAlreadyCommitted;
        if (managedDownloadState(self.allocator, io, self.staging) != .complete) {
            return error.IncompleteManagedDownload;
        }

        // Mutable refs still fetch and verify their selected revision. If its
        // complete executable contract is unchanged, preserve the published
        // directory and every hot runtime instead of swapping identical files.
        if (try unchangedPublishedInstall(self.allocator, io, self.destination, self.staging)) {
            try removeTreeIfExists(std.Io.Dir.cwd(), io, self.staging);
            self.committed = true;
            return true;
        }
        return false;
    }

    /// Publish a changed installation without repeating the unchanged-content
    /// hash pass under an exclusive lease. Staging is private to its publisher.
    pub fn publishWithLease(self: *ManagedModelTransaction, io: std.Io, lease: *const publication_lease.WriteLease, journal: ?publication_lease.MutationJournal) !void {
        try lease.requireDestination(io, self.destination);
        if (self.committed) return error.ManagedDownloadAlreadyCommitted;
        if (managedDownloadState(self.allocator, io, self.staging) != .complete) return error.IncompleteManagedDownload;
        const cwd = std.Io.Dir.cwd();
        if (journal) |active| try active.beforeMutation();
        try removeTreeIfExists(cwd, io, self.backup);
        const had_destination = try pathExists(cwd, io, self.destination);
        if (had_destination) {
            try std.Io.Dir.rename(cwd, self.destination, cwd, self.backup, io);
        }
        std.Io.Dir.rename(cwd, self.staging, cwd, self.destination, io) catch |err| {
            if (had_destination) {
                std.Io.Dir.rename(cwd, self.backup, cwd, self.destination, io) catch {};
            }
            return err;
        };

        const parent = std.fs.path.dirname(self.destination) orelse ".";
        syncManagedDirectory(io, parent) catch |err| {
            removeTreeIfExists(cwd, io, self.destination) catch {};
            if (had_destination) {
                std.Io.Dir.rename(cwd, self.backup, cwd, self.destination, io) catch {};
            }
            return err;
        };

        // Publication is durable at this point. Backup cleanup is best effort:
        // retaining it is safe, and the next transaction will remove it.
        self.committed = true;
        if (had_destination) {
            removeTreeIfExists(cwd, io, self.backup) catch return;
            syncManagedDirectory(io, parent) catch {};
        }
    }

    pub fn deinit(self: *ManagedModelTransaction, io: std.Io) void {
        _ = io;
        // Failed pulls intentionally retain the hidden staging tree. Verified
        // final artifacts and digest-bound .part files can then be reused by
        // the next locked attempt without exposing them through discovery.
        self.freePaths();
        self.* = undefined;
    }

    fn freePaths(self: *ManagedModelTransaction) void {
        self.allocator.free(self.destination);
        self.allocator.free(self.staging);
        self.allocator.free(self.backup);
    }
};

pub fn writeFileAtomically(
    allocator: std.mem.Allocator,
    io: std.Io,
    path: []const u8,
    data: []const u8,
) !void {
    const temp_path = try std.fmt.allocPrint(allocator, "{s}.tmp", .{path});
    defer allocator.free(temp_path);

    var cwd = std.Io.Dir.cwd();
    cwd.deleteFile(io, temp_path) catch {};
    errdefer cwd.deleteFile(io, temp_path) catch {};
    {
        var file = try cwd.createFile(io, temp_path, .{ .read = true });
        defer file.close(io);
        try file.writePositionalAll(io, data, 0);
        try file.sync(io);
    }
    try std.Io.Dir.rename(cwd, temp_path, cwd, path, io);
    try syncManagedDirectory(io, std.fs.path.dirname(path) orelse ".");
}

/// Atomically replace a private staging artifact and update its validated plan.
/// Callers must hold the model pull lock; published directories must never use
/// this API because the artifact and plan renames are intentionally separate.
pub fn writeManagedArtifactAndUpdatePlan(
    allocator: std.mem.Allocator,
    io: std.Io,
    dest_dir: []const u8,
    relative_path: []const u8,
    data: []const u8,
) !void {
    if (!managed_receipt.artifactPathIsSafe(relative_path)) return error.InvalidModelArtifactPath;

    var validated = try managed_receipt.loadValidatedPlan(allocator, io, dest_dir);
    defer validated.deinit();

    var artifacts = std.ArrayListUnmanaged(ManagedArtifactReceipt).empty;
    defer artifacts.deinit(allocator);
    var digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(data, &digest, .{});
    const digest_hex = std.fmt.bytesToHex(digest, .lower);
    try artifacts.ensureTotalCapacity(allocator, validated.artifacts.len + 1);
    var replaced = false;
    for (validated.artifacts) |artifact| {
        if (std.mem.eql(u8, artifact.path, relative_path)) {
            try artifacts.append(allocator, .{
                .path = relative_path,
                .size = data.len,
                .sha256 = &digest_hex,
            });
            replaced = true;
        } else {
            try artifacts.append(allocator, .{
                .path = artifact.path,
                .size = artifact.size,
                .sha256 = artifact.sha256,
            });
        }
    }
    if (!replaced) {
        if (validated.artifacts.len >= managed_receipt.max_artifact_count) {
            return error.InvalidManagedDownload;
        }
        try artifacts.append(allocator, .{
            .path = relative_path,
            .size = data.len,
            .sha256 = &digest_hex,
        });
    }

    const receipt_json = try std.json.Stringify.valueAlloc(
        allocator,
        ManagedDownloadReceipt{
            .version = validated.parsed.value.version,
            .source = validated.parsed.value.source,
            .artifacts = artifacts.items,
        },
        .{},
    );
    defer allocator.free(receipt_json);
    if (receipt_json.len > managed_receipt.max_receipt_bytes) return error.InvalidManagedDownload;
    const artifact_path = try managedPath(allocator, dest_dir, relative_path);
    defer allocator.free(artifact_path);
    const plan_path = try managedPath(allocator, dest_dir, managed_download_plan_filename);
    defer allocator.free(plan_path);

    try writeFileAtomically(allocator, io, artifact_path, data);
    try writeFileAtomically(allocator, io, plan_path, receipt_json);
}

pub fn syncManagedDirectory(io: std.Io, path: []const u8) !void {
    // Windows does not expose directory FlushFileBuffers through std.Io.
    // Atomic rename still provides fail-safe visibility there; POSIX targets
    // additionally persist directory-entry ordering across power loss.
    if (builtin.os.tag == .windows or
        builtin.os.tag == .wasi or
        builtin.os.tag == .freestanding)
    {
        return;
    }
    // On Linux, a non-iterable std.Io.Dir is opened with O_PATH. fsync(2)
    // rejects O_PATH descriptors with EBADF, so request a regular O_RDONLY
    // directory descriptor even though no iteration is performed.
    const open_options: std.Io.Dir.OpenOptions = .{ .iterate = true };
    var dir = if (std.fs.path.isAbsolute(path))
        try std.Io.Dir.openDirAbsolute(io, path, open_options)
    else
        try std.Io.Dir.cwd().openDir(io, path, open_options);
    defer dir.close(io);
    while (true) switch (std.posix.errno(std.posix.system.fsync(dir.handle))) {
        .SUCCESS => return,
        .INTR => continue,
        .INVAL => return,
        .BADF => return error.InvalidFileDescriptor,
        .IO => return error.InputOutput,
        .NOSPC => return error.NoSpaceLeft,
        .DQUOT => return error.DiskQuota,
        else => |err| return std.posix.unexpectedErrno(err),
    };
}

pub fn beginManagedDownload(
    allocator: std.mem.Allocator,
    io: std.Io,
    dest_dir: []const u8,
) !void {
    try std.Io.Dir.cwd().createDirPath(io, dest_dir);
    const in_progress_path = try managedPath(allocator, dest_dir, managed_download_in_progress_filename);
    defer allocator.free(in_progress_path);
    const plan_path = try managedPath(allocator, dest_dir, managed_download_plan_filename);
    defer allocator.free(plan_path);
    const complete_path = try managedPath(allocator, dest_dir, managed_download_complete_filename);
    defer allocator.free(complete_path);

    try writeFileAtomically(
        allocator,
        io,
        in_progress_path,
        "{\"version\":1,\"state\":\"in_progress\"}\n",
    );
    var cwd = std.Io.Dir.cwd();
    cwd.deleteFile(io, plan_path) catch {};
    cwd.deleteFile(io, complete_path) catch {};
    try syncManagedDirectory(io, dest_dir);
}

pub fn completeManagedDownload(
    allocator: std.mem.Allocator,
    io: std.Io,
    dest_dir: []const u8,
) !void {
    const in_progress_path = try managedPath(allocator, dest_dir, managed_download_in_progress_filename);
    defer allocator.free(in_progress_path);
    const plan_path = try managedPath(allocator, dest_dir, managed_download_plan_filename);
    defer allocator.free(plan_path);
    const complete_path = try managedPath(allocator, dest_dir, managed_download_complete_filename);
    defer allocator.free(complete_path);

    var cwd = std.Io.Dir.cwd();
    try std.Io.Dir.rename(cwd, plan_path, cwd, complete_path, io);
    // Persist the completion receipt before removing the fail-closed marker.
    try syncManagedDirectory(io, dest_dir);
    try cwd.deleteFile(io, in_progress_path);
    try syncManagedDirectory(io, dest_dir);
}

/// Return the publication state of a model directory managed by `pull`.
///
/// A completion receipt is accepted only when every recorded artifact still
/// exists at the recorded size. This is intentionally metadata-only: hashing
/// multi-gigabyte model files on every discovery would make startup
/// prohibitively expensive, while downloads are digest-verified before the
/// receipt is published.
pub fn managedDownloadState(
    allocator: std.mem.Allocator,
    io: std.Io,
    dest_dir: []const u8,
) ManagedDownloadState {
    var receipt = managed_receipt.loadValidated(allocator, io, dest_dir) catch return .incomplete;
    if (receipt) |*validated| {
        validated.deinit();
        return .complete;
    }
    return .unmanaged;
}

/// Verify that a completed managed directory was published for the exact Hub
/// reference being requested. Version-1 receipts predate source identity and
/// therefore cannot prove an explicit variant match.
pub fn managedDownloadMatchesSource(
    allocator: std.mem.Allocator,
    io: std.Io,
    dest_dir: []const u8,
    owner: []const u8,
    name: []const u8,
    variant: []const u8,
) bool {
    const receipt = managed_receipt.loadValidated(allocator, io, dest_dir) catch return false;
    var validated = receipt orelse return false;
    defer validated.deinit();
    const source = validated.parsed.value.source orelse return false;
    return validated.parsed.value.version == 2 and
        std.mem.eql(u8, source.owner, owner) and
        std.mem.eql(u8, source.name, name) and
        std.mem.eql(u8, source.variant, variant);
}

pub fn managedDownloadPublicationBlocked(
    allocator: std.mem.Allocator,
    io: std.Io,
    dest_dir: []const u8,
) bool {
    return managed_receipt.publicationBlocked(allocator, io, dest_dir);
}

fn downloadPinnedQwenBundleArtifacts(
    allocator: std.mem.Allocator,
    io: std.Io,
    source_owner: []const u8,
    source_name: []const u8,
    source_variant: []const u8,
    artifacts: []const qwen3vl_catalog.Artifact,
    generated_bundle_manifest: ?[]const u8,
    dest_dir: []const u8,
    config: HubConfig,
    progress: ProgressSink,
) !void {
    try validateArtifactLimits(artifacts, if (generated_bundle_manifest) |manifest| manifest.len else 0, config);

    try std.Io.Dir.cwd().createDirPath(io, dest_dir);
    var receipts = std.ArrayListUnmanaged(ManagedArtifactReceipt).empty;
    defer receipts.deinit(allocator);
    var remaining_model_bytes = config.max_model_bytes;

    var generated_digest: [64]u8 = undefined;
    for (artifacts, 0..) |artifact, i| {
        if (artifact.size > config.max_artifact_bytes or artifact.size > remaining_model_bytes) {
            return error.DownloadSizeLimitExceeded;
        }
        const slash = std.mem.indexOfScalar(u8, artifact.repo, '/') orelse return error.InvalidModelRef;
        const owner = artifact.repo[0..slash];
        const name = artifact.repo[slash + 1 ..];
        var artifact_config = config;
        artifact_config.max_artifact_bytes = @min(config.max_artifact_bytes, remaining_model_bytes);
        _ = try downloadFileAtRevision(
            allocator,
            io,
            owner,
            name,
            artifact.revision,
            artifact.path,
            dest_dir,
            artifact_config,
            progress,
            i,
            artifacts.len,
            artifact.size,
            artifact.sha256,
            null,
        );

        const dest_path = try std.fmt.allocPrint(allocator, "{s}/{s}", .{ dest_dir, artifact.path });
        defer allocator.free(dest_path);
        const actual_size = try requiredFileSize(std.Io.Dir.cwd(), io, dest_path);
        if (actual_size != artifact.size) return error.DownloadSizeMismatch;
        remaining_model_bytes = try consumeModelBudget(remaining_model_bytes, actual_size);
        try receipts.append(allocator, .{
            .path = artifact.path,
            .size = actual_size,
            .sha256 = artifact.sha256,
        });
    }

    if (generated_bundle_manifest) |manifest| {
        if (manifest.len > remaining_model_bytes or manifest.len > config.max_artifact_bytes) {
            return error.DownloadSizeLimitExceeded;
        }
        const relative_path = bundle_descriptor_filename;
        const manifest_path = try managedPath(allocator, dest_dir, relative_path);
        defer allocator.free(manifest_path);
        try writeFileAtomically(allocator, io, manifest_path, manifest);
        remaining_model_bytes = try consumeModelBudget(remaining_model_bytes, manifest.len);
        generated_digest = (GeneratedArtifact{ .path = relative_path, .bytes = manifest }).sha256();
        try receipts.append(allocator, .{ .path = relative_path, .size = manifest.len, .sha256 = &generated_digest });
    }

    const receipt_json = try std.json.Stringify.valueAlloc(
        allocator,
        ManagedDownloadReceipt{
            .version = 2,
            .source = .{ .owner = source_owner, .name = source_name, .variant = source_variant },
            .artifacts = receipts.items,
        },
        .{},
    );
    defer allocator.free(receipt_json);
    if (receipt_json.len > managed_receipt.max_receipt_bytes) return error.InvalidManagedDownload;
    const plan_path = try managedPath(allocator, dest_dir, managed_download_plan_filename);
    defer allocator.free(plan_path);
    try writeFileAtomically(allocator, io, plan_path, receipt_json);
}

/// Download an immutable, cross-repository Qwen3-VL generation bundle.
///
/// The decoder/projector and tokenizer/processor sidecars are intentionally
/// fetched from different official repositories at independent commit SHAs.
/// The ordinary Hub downloader cannot express that relationship, so this path
/// writes one receipt only after all eight catalog artifacts pass exact size and
/// SHA-256 verification.
pub fn downloadPinnedQwen3VlGenerationBundle(
    allocator: std.mem.Allocator,
    io: std.Io,
    source_owner: []const u8,
    source_name: []const u8,
    source_variant: []const u8,
    bundle: *const qwen3vl_catalog.GenerationBundle,
    dest_dir: []const u8,
    config: HubConfig,
    progress: ProgressSink,
) !void {
    try qwen3vl_catalog.validate();
    const artifacts = bundle.artifacts();
    const bundle_manifest = try qwen3vl_catalog.generationBundleManifestAlloc(allocator, bundle);
    defer allocator.free(bundle_manifest);
    return downloadPinnedQwenBundleArtifacts(
        allocator,
        io,
        source_owner,
        source_name,
        source_variant,
        &artifacts,
        bundle_manifest,
        dest_dir,
        config,
        progress,
    );
}

/// Download the immutable official Qwen3-VL generation checkpoint without
/// quantization. Decoder and vision weights remain BF16 on CUDA; the generated
/// bundle marker selects the integrated resident projector rather than a split
/// GGUF mmproj.
pub fn downloadPinnedQwen3VlGenerationSafetensorsBundle(
    allocator: std.mem.Allocator,
    io: std.Io,
    source_owner: []const u8,
    source_name: []const u8,
    source_variant: []const u8,
    bundle: *const qwen3vl_catalog.GenerationSafetensorsBundle,
    dest_dir: []const u8,
    config: HubConfig,
    progress: ProgressSink,
) !void {
    try qwen3vl_catalog.validate();
    const artifacts = bundle.artifacts();
    return downloadPinnedQwenBundleArtifacts(
        allocator,
        io,
        source_owner,
        source_name,
        source_variant,
        &artifacts,
        qwen3vl_catalog.generation_safetensors_bundle_manifest,
        dest_dir,
        config,
        progress,
    );
}

/// Download the immutable official Qwen3-VL-Reranker BF16 oracle bundle. The
/// generated bundle marker makes its generative yes/no semantics explicit and
/// prevents it from being discovered as an ordinary CLS cross-encoder.
pub fn downloadPinnedQwen3VlRerankerBundle(
    allocator: std.mem.Allocator,
    io: std.Io,
    source_owner: []const u8,
    source_name: []const u8,
    source_variant: []const u8,
    dest_dir: []const u8,
    config: HubConfig,
    progress: ProgressSink,
) !void {
    try qwen3vl_catalog.validate();
    const artifacts = qwen3vl_catalog.rerankerArtifacts();
    return downloadPinnedQwenBundleArtifacts(
        allocator,
        io,
        source_owner,
        source_name,
        source_variant,
        &artifacts,
        qwen3vl_catalog.reranker_bundle_manifest,
        dest_dir,
        config,
        progress,
    );
}

/// Download an immutable pinned Qwen3-Embedding bundle. GGUF bundles combine
/// the official GGUF weight artifact with tokenizer sidecars from the
/// original safetensors repository (the GGUF repo ships weights only) and
/// write a generated model_manifest.json declaring the last-token embedder
/// contract. Safetensors bundles retain their sentence-transformers sidecars
/// and receive the same pinned executable query/document profile.
pub fn downloadPinnedQwen3EmbeddingBundle(
    allocator: std.mem.Allocator,
    io: std.Io,
    source_owner: []const u8,
    source_name: []const u8,
    source_variant: []const u8,
    bundle: *const qwen3_embedding_catalog.EmbeddingBundle,
    dest_dir: []const u8,
    config: HubConfig,
    progress: ProgressSink,
) !void {
    try qwen3_embedding_catalog.validate();
    try downloadPinnedQwenBundleArtifacts(
        allocator,
        io,
        source_owner,
        source_name,
        source_variant,
        bundle.artifacts(),
        null,
        dest_dir,
        config,
        progress,
    );
    if (bundle.generated_model_manifest) |manifest| {
        try writeManagedArtifactAndUpdatePlan(
            allocator,
            io,
            dest_dir,
            "model_manifest.json",
            manifest,
        );
    }
}

/// Download the immutable official EmbeddingGemma 2 BF16 bundle. All
/// tokenizer, processor, prompt, pooling, and normalization sidecars are part
/// of the verified transaction because each affects observable embeddings.
pub fn downloadPinnedEmbeddingGemma2Bundle(
    allocator: std.mem.Allocator,
    io: std.Io,
    source_owner: []const u8,
    source_name: []const u8,
    source_variant: []const u8,
    bundle: *const embedding_gemma2_catalog.Bundle,
    dest_dir: []const u8,
    config: HubConfig,
    progress: ProgressSink,
) !void {
    try embedding_gemma2_catalog.validate();
    try downloadPinnedQwenBundleArtifacts(
        allocator,
        io,
        source_owner,
        source_name,
        source_variant,
        bundle.artifacts(),
        null,
        dest_dir,
        config,
        progress,
    );
}

/// Download an immutable pinned Qwen3 text-reranker bundle. The Q8 serving
/// bundle pairs llama.cpp's compact two-row scoring-head GGUF with official
/// Qwen tokenizer/config sidecars; the BF16 bundle remains an exact upstream
/// parity path. Both preserve the generative yes/no scoring contract.
pub fn downloadPinnedQwen3RerankerBundle(
    allocator: std.mem.Allocator,
    io: std.Io,
    source_owner: []const u8,
    source_name: []const u8,
    source_variant: []const u8,
    bundle: *const qwen3_reranker_catalog.RerankerBundle,
    dest_dir: []const u8,
    config: HubConfig,
    progress: ProgressSink,
) !void {
    try qwen3_reranker_catalog.validate();
    try downloadPinnedQwenBundleArtifacts(
        allocator,
        io,
        source_owner,
        source_name,
        source_variant,
        bundle.artifacts(),
        null,
        dest_dir,
        config,
        progress,
    );
    if (bundle.generated_model_manifest) |manifest| {
        try writeManagedArtifactAndUpdatePlan(
            allocator,
            io,
            dest_dir,
            "model_manifest.json",
            manifest,
        );
    }
}

/// A split GGUF checkpoint merged after download, replacing its shards in
/// the receipt. `name` and `sha256` are owned by the caller.
const MergedGgufArtifact = struct {
    name: []u8,
    sha256: []u8,
};

/// Merge every complete split GGUF checkpoint found in `to_download` into
/// one `<prefix>.gguf` file in `dest_dir`, replacing its shard entries in
/// both `to_download` and `receipts` (which stay index-aligned with it) with
/// a single entry for the merged file. Shards are deleted only once the
/// merged file has been independently re-parsed and validated -- see
/// `gguf.merge.verifyMergedOutput` -- so a merge that fails or is
/// interrupted (`mergeSplitGguf` writes through a temp file and renames only
/// on success) leaves every shard in place and no partial file under the
/// merged name; a retried pull resumes from exactly that state. Returns the
/// heap allocations backing the inserted entries' `name`/`sha256` fields, for
/// the caller to free once it is done serializing them.
fn mergeDownloadedSplitGgufShards(
    allocator: std.mem.Allocator,
    io: std.Io,
    dest_dir: []const u8,
    to_download: *std.ArrayListUnmanaged(HubFile),
    receipts: *std.ArrayListUnmanaged(ManagedArtifactReceipt),
) !std.ArrayListUnmanaged(MergedGgufArtifact) {
    var owned = std.ArrayListUnmanaged(MergedGgufArtifact).empty;
    errdefer {
        for (owned.items) |artifact| {
            allocator.free(artifact.name);
            allocator.free(artifact.sha256);
        }
        owned.deinit(allocator);
    }

    var index: usize = 0;
    while (index < to_download.items.len) {
        const split = parseGgufSplitName(to_download.items[index].name) orelse {
            index += 1;
            continue;
        };
        // Selection (`appendGgufArtifactFiles`) only ever appends a split
        // set as one complete, contiguous, shard-ordered run; nothing else
        // in `downloadModel` interleaves other files into that run.
        if (split.shard_index != 1 or index + split.shard_count > to_download.items.len)
            return error.IncompleteGgufSplitSet;
        const group = to_download.items[index .. index + split.shard_count];
        for (group, 0..) |shard, offset| {
            const shard_index: u32 = @intCast(offset + 1);
            const shard_split = parseGgufSplitName(shard.name) orelse return error.IncompleteGgufSplitSet;
            if (shard_split.shard_index != shard_index or
                shard_split.shard_count != split.shard_count or
                !std.mem.eql(u8, shard_split.prefix, split.prefix))
                return error.IncompleteGgufSplitSet;
        }

        const dir = std.fs.path.dirname(group[0].name) orelse "";
        const merged_name = if (dir.len == 0)
            try std.fmt.allocPrint(allocator, "{s}.gguf", .{split.prefix})
        else
            try std.fmt.allocPrint(allocator, "{s}/{s}.gguf", .{ dir, split.prefix });
        errdefer allocator.free(merged_name);

        const first_shard_path = try std.fmt.allocPrint(allocator, "{s}/{s}", .{ dest_dir, group[0].name });
        defer allocator.free(first_shard_path);
        const output_path = try std.fmt.allocPrint(allocator, "{s}/{s}", .{ dest_dir, merged_name });
        defer allocator.free(output_path);

        const stats = try gguf_merge.mergeSplitGguf(allocator, io, first_shard_path, output_path);
        const verified = gguf_merge.verifyMergedOutput(allocator, output_path, stats.tensor_count) catch |err| {
            // The merge itself reports success only once its atomic rename
            // lands, but a failure here means the bytes it produced did not
            // hold up to an independent re-parse. Remove them rather than
            // leave an unverified file sitting at the final name alongside
            // the shards it was supposed to replace.
            std.Io.Dir.cwd().deleteFile(io, output_path) catch {};
            allocator.free(merged_name);
            return err;
        };

        // Only now, with the merged replacement re-parsed and validated from
        // the bytes actually on disk, may the shards it replaces disappear.
        for (group) |shard| {
            const shard_path = try std.fmt.allocPrint(allocator, "{s}/{s}", .{ dest_dir, shard.name });
            defer allocator.free(shard_path);
            try std.Io.Dir.cwd().deleteFile(io, shard_path);
        }

        const sha256_hex = try allocator.dupe(u8, &verified.sha256);
        errdefer allocator.free(sha256_hex);
        try owned.append(allocator, .{ .name = merged_name, .sha256 = sha256_hex });

        var removed: usize = 0;
        while (removed < split.shard_count) : (removed += 1) {
            _ = to_download.orderedRemove(index);
            _ = receipts.orderedRemove(index);
        }
        try to_download.insert(allocator, index, .{ .name = merged_name, .size = verified.output_bytes, .sha256 = sha256_hex });
        try receipts.insert(allocator, index, .{ .path = merged_name, .size = verified.output_bytes, .sha256 = sha256_hex });
        index += 1;
    }
    return owned;
}

/// Download a model from HuggingFace Hub.
pub fn downloadModel(
    allocator: std.mem.Allocator,
    io: std.Io,
    owner: []const u8,
    name: []const u8,
    variant: []const u8,
    dest_dir: []const u8,
    config: HubConfig,
    projector_selection: ProjectorSelection,
    progress: ProgressSink,
) !void {
    if (config.max_artifact_bytes == 0 or config.max_model_bytes == 0) {
        return error.InvalidDownloadSizeLimit;
    }
    const variant_revision = try parseVariantRevision(variant);
    const payload_variant = variant_revision.variant;
    var effective_config = try downloadConfigForModel(config, owner, name, variant_revision);
    const requested_revision = effective_config.revision;

    // Create destination directory (pure Zig, cross-platform)
    try std.Io.Dir.cwd().createDirPath(io, dest_dir);

    // List model files from Hub API
    var snapshot = try resolveModelSnapshot(allocator, io, owner, name, effective_config);
    defer snapshot.deinit(allocator);
    const files = snapshot.files;
    effective_config.revision = snapshot.commit;
    std.debug.print("Resolved {s}/{s}@{s} to {s}\n", .{ owner, name, requested_revision, snapshot.commit });

    // Determine which files to download
    var to_download = std.ArrayListUnmanaged(HubFile).empty;
    defer to_download.deinit(allocator);
    var synthetic_metadata: SyntheticMetadataPlan = .none;

    const want_mmproj = std.mem.eql(u8, payload_variant, "mmproj") or
        std.mem.eql(u8, payload_variant, "projector") or
        std.mem.startsWith(u8, payload_variant, "mmproj:") or
        std.mem.startsWith(u8, payload_variant, "projector:");

    // Always-download files (config, tokenizer, etc.) unless explicitly only
    // fetching the external multimodal projector.
    if (!want_mmproj and !config.memory_module) {
        for (&always_files) |candidate| {
            for (files) |f| {
                if (std.mem.eql(u8, f.name, candidate)) {
                    try to_download.append(allocator, f);
                    break;
                }
            }
        }
        if (!hasFile(to_download.items, "tokenizer.json"))
            _ = try appendMatchingFile(allocator, &to_download, files, "tokenizer-compat/tokenizer.json");
        _ = try appendAdapterArtifacts(allocator, &to_download, files);
    }

    var found_model_payload = false;

    const want_gguf = std.mem.eql(u8, payload_variant, "gguf") or std.mem.startsWith(u8, payload_variant, "gguf:");
    const want_onnx = std.mem.eql(u8, payload_variant, "onnx") or std.mem.eql(u8, payload_variant, "f32") or std.mem.eql(u8, payload_variant, "i8");
    const want_safetensors = std.mem.eql(u8, payload_variant, "safetensors");
    const want_hybrid = std.mem.eql(u8, payload_variant, "hybrid") or
        std.mem.eql(u8, payload_variant, "onnx+native") or
        std.mem.eql(u8, payload_variant, "native+onnx");
    // An explicit `.onnx` file name (e.g. one export out of a repository
    // that ships several speaker models) is fetched verbatim.
    const want_named_onnx = std.mem.endsWith(u8, payload_variant, ".onnx") and
        std.mem.indexOfScalar(u8, payload_variant, '/') == null;
    // Prefer one complete native artifact set, then ONNX. Explicit hybrid is
    // the opt-in to fetching more than one format.
    // `native` predates format-specific selection and was accepted as auto.
    // Keep that exact compatibility alias; it is not an artifact format or
    // an execution-backend requirement. Unknown variants remain errors.
    const auto_detect = !config.memory_module and (std.mem.eql(u8, payload_variant, "auto") or
        std.mem.eql(u8, payload_variant, "native"));
    if (config.memory_module) {
        for (files) |file| {
            if (!@import("memory_module.zig").artifact(file.name)) continue;
            try to_download.append(allocator, file);
            if (std.mem.endsWith(u8, file.name, ".safetensors")) found_model_payload = true;
        }
    } else if (!auto_detect and !want_gguf and !want_onnx and !want_safetensors and !want_hybrid and !want_mmproj and !want_named_onnx)
        return error.InvalidModelVariant;

    if (want_named_onnx) {
        if (try appendMatchingFile(allocator, &to_download, files, payload_variant)) {
            try appendSidecarIfPresent(allocator, &to_download, files, payload_variant);
            found_model_payload = true;
        }
    }

    // GGUF
    if (want_gguf or auto_detect) {
        const quant_filter: ?[]const u8 = if (std.mem.startsWith(u8, payload_variant, "gguf:"))
            payload_variant["gguf:".len..]
        else
            null;
        var declared: ?bool = null;
        if (hasFile(files, "antfly_inference_bundle.json")) {
            const descriptor = try readModelFileAlloc(allocator, io, owner, name, "antfly_inference_bundle.json", effective_config, @intCast(@min(config.max_model_bytes, @min(config.max_artifact_bytes, 1024 * 1024))));
            defer allocator.free(descriptor);
            declared = try appendDeclaredGlinerBundle(allocator, &to_download, files, descriptor, quant_filter);
        }
        found_model_payload = declared orelse try appendBestRequestedGgufPayload(allocator, &to_download, files, quant_filter, projector_selection);
    }

    // External multimodal projector only.
    if (want_mmproj) {
        const mmproj_selection: ProjectorSelection = if (std.mem.startsWith(u8, payload_variant, "mmproj:"))
            .{ .match = payload_variant["mmproj:".len..] }
        else if (std.mem.startsWith(u8, payload_variant, "projector:"))
            .{ .match = payload_variant["projector:".len..] }
        else
            projector_selection;
        if (try appendSelectedGgufProjectorFile(allocator, &to_download, files, mmproj_selection))
            found_model_payload = true;
    }

    // SafeTensors
    if (want_safetensors or want_hybrid or (auto_detect and !found_model_payload)) {
        if (try appendPreferredSafetensorsPayload(allocator, &to_download, files))
            found_model_payload = true;
    }

    // ONNX
    if (want_onnx or want_hybrid or (auto_detect and !found_model_payload)) {
        if (std.mem.eql(u8, payload_variant, "i8")) {
            if (try appendFirstMatchingFile(allocator, &to_download, files, &[_][]const u8{ "model_i8.onnx", "model_quantized.onnx", "onnx/model_quantized.onnx" }))
                found_model_payload = true;
        } else {
            const found_primary = try appendPreferredOnnxPayload(allocator, &to_download, files, &onnx_candidates);
            const found_multimodal = try appendAllMatchingFiles(allocator, &to_download, files, &multimodal_onnx_candidates);
            const found_seq2seq = try appendAllMatchingFiles(allocator, &to_download, files, &seq2seq_onnx_candidates);
            const found_decoder_only_vlm_decoder = try appendPreferredOnnxPayload(allocator, &to_download, files, &decoder_only_vlm_decoder_candidates);
            const found_decoder_only_vlm_embed = try appendPreferredOnnxPayload(allocator, &to_download, files, &decoder_only_vlm_embed_candidates);
            const found_decoder_only_vlm_vision = try appendPreferredOnnxPayload(allocator, &to_download, files, &decoder_only_vlm_vision_candidates);
            const found_decoder_only_vlm = found_decoder_only_vlm_decoder or found_decoder_only_vlm_embed or found_decoder_only_vlm_vision;
            const found_multistage = try appendMultiStageArtifacts(allocator, &to_download, files);
            if (!found_multistage and synthetic_metadata == .none) {
                if (detectorExport(owner, name)) |item| {
                    if (!std.mem.eql(u8, snapshot.commit, item.revision)) return error.InvalidMetadata;
                    _ = try appendMatchingFileIfMissing(allocator, &to_download, files, "inference.onnx");
                    if (!hasFile(to_download.items, "inference.onnx")) return error.InvalidMetadata;
                    synthetic_metadata = .{ .detector = item };
                } else synthetic_metadata = try appendPreexportedPaddleOCRArtifacts(allocator, &to_download, files);
            }
            if (found_primary or found_multimodal or found_seq2seq or found_decoder_only_vlm or found_multistage or synthetic_metadata != .none)
                found_model_payload = true;
        }
    }

    if (!found_model_payload) {
        const advice = noModelFilesAdviceAlloc(allocator, owner, name, variant, files) catch null;
        if (advice) |message| {
            defer allocator.free(message);
            std.debug.print("{s}", .{message});
        }
        return error.NoModelFilesFound;
    }

    try expandArtifactDependencies(allocator, io, owner, name, files, &to_download, dest_dir, effective_config, progress);

    var resolved = std.ArrayListUnmanaged(ResolvedArtifact).empty;
    defer resolved.deinit(allocator);
    var known_model_bytes: u64 = 0;
    for (to_download.items) |file_meta| {
        const filename = file_meta.name;
        const total_bytes = if (file_meta.size) |declared_size| blk: {
            if (shouldProbeLinkedPayloadSize(filename, declared_size)) {
                // A small size for a binary artifact is normally the Git LFS
                // pointer size, not the payload size. If probing fails, leave
                // the size unknown rather than treating the pointer as a
                // trustworthy completion boundary.
                break :blk probeDownloadSize(allocator, io, owner, name, filename, effective_config) catch null;
            }
            break :blk declared_size;
        } else (probeDownloadSize(allocator, io, owner, name, filename, effective_config) catch null);
        if (total_bytes) |total| {
            if (total > effective_config.max_artifact_bytes) {
                return error.DownloadSizeLimitExceeded;
            }
            known_model_bytes = try addKnownModelBytes(
                known_model_bytes,
                total,
                effective_config.max_model_bytes,
            );
        }
        try resolved.append(allocator, .{
            .file = file_meta,
            .total_bytes = total_bytes,
        });
    }

    var receipts = std.ArrayListUnmanaged(ManagedArtifactReceipt).empty;
    defer receipts.deinit(allocator);
    var remaining_model_bytes = effective_config.max_model_bytes;

    // Download each file. Unknown-size artifacts receive the remaining model
    // budget as their tighter streaming ceiling.
    for (resolved.items, 0..) |artifact, i| {
        const file_meta = artifact.file;
        const filename = file_meta.name;
        const total_bytes = artifact.total_bytes;
        if (total_bytes) |total| {
            if (total > remaining_model_bytes) return error.ModelSizeLimitExceeded;
        }

        var artifact_config = effective_config;
        artifact_config.max_artifact_bytes = @min(
            effective_config.max_artifact_bytes,
            remaining_model_bytes,
        );
        if (artifact_config.max_artifact_bytes == 0) {
            return error.ModelSizeLimitExceeded;
        }

        const progress_total_bytes = existingFinalFileProgressSize(
            allocator,
            io,
            dest_dir,
            filename,
            total_bytes,
        ) catch total_bytes;
        if (progress.callback) |cb| {
            cb(.{
                .file = filename,
                .bytes_downloaded = 0,
                .total_bytes = progress_total_bytes,
                .files_done = i,
                .files_total = to_download.items.len,
            }, progress.context);
        }

        const digest = if (synthetic_metadata == .detector and std.mem.eql(u8, filename, "inference.onnx")) synthetic_metadata.detector.digest else file_meta.sha256;
        const cached = try downloadFile(allocator, io, owner, name, filename, dest_dir, artifact_config, progress, i, resolved.items.len, total_bytes, digest, file_meta.git_blob_sha1);

        const dest_path = try std.fmt.allocPrint(allocator, "{s}/{s}", .{ dest_dir, filename });
        defer allocator.free(dest_path);
        const artifact_size = try requiredFileSize(std.Io.Dir.cwd(), io, dest_path);
        remaining_model_bytes = try consumeModelBudget(
            remaining_model_bytes,
            artifact_size,
        );
        try receipts.append(allocator, .{
            .path = filename,
            .size = artifact_size,
            .sha256 = digest,
        });

        if (progress.callback) |cb| {
            cb(.{
                .file = filename,
                .bytes_downloaded = progress_total_bytes orelse 0,
                .total_bytes = progress_total_bytes,
                .files_done = i + 1,
                .files_total = to_download.items.len,
                .cached = cached,
            }, progress.context);
        }
        try progress.checkCancelled();
    }

    // Every shard of a selected split GGUF checkpoint is now on disk (see
    // `appendGgufArtifactFiles`: selection never downloads an incomplete
    // set). Merge it into one file before this pull's receipt or manifest
    // are ever written, so every later consumer sees exactly one `.gguf`.
    var merged_gguf_artifacts = try mergeDownloadedSplitGgufShards(allocator, io, dest_dir, &to_download, &receipts);
    defer {
        for (merged_gguf_artifacts.items) |artifact| {
            allocator.free(artifact.name);
            allocator.free(artifact.sha256);
        }
        merged_gguf_artifacts.deinit(allocator);
    }

    if (try writeSyntheticMetadata(allocator, io, dest_dir, synthetic_metadata)) |metadata_receipt| {
        var replaced = false;
        for (receipts.items) |*receipt| {
            if (!std.mem.eql(u8, receipt.path, metadata_receipt.path)) continue;
            receipt.* = metadata_receipt;
            replaced = true;
            break;
        }
        if (!replaced) try receipts.append(allocator, metadata_receipt);
    }

    const receipt_json = try std.json.Stringify.valueAlloc(
        allocator,
        ManagedDownloadReceipt{
            .version = 2,
            .source = .{ .owner = owner, .name = name, .variant = variant, .requested_revision = requested_revision, .resolved_revision = snapshot.commit, .selected_format = selectedFormat(to_download.items) },
            .artifacts = receipts.items,
        },
        .{},
    );
    defer allocator.free(receipt_json);
    if (receipts.items.len == 0 or
        receipts.items.len > managed_receipt.max_artifact_count or
        receipt_json.len > managed_receipt.max_receipt_bytes)
    {
        return error.InvalidManagedDownload;
    }
    const plan_path = try managedPath(allocator, dest_dir, managed_download_plan_filename);
    defer allocator.free(plan_path);
    try writeFileAtomically(allocator, io, plan_path, receipt_json);
    // The raw detector/recognizer export has no transformer architecture
    // from which to infer a public task. Preserve its known reader contract
    // when synthesizing metadata, unless the publisher supplied a manifest.
    if (synthetic_metadata != .none and !hasFile(to_download.items, "model_manifest.json")) {
        try writeManagedArtifactAndUpdatePlan(allocator, io, dest_dir, "model_manifest.json",
            \\{"type":"reader","tasks":["read"],"inputs":["image"]}
        );
    }
}

fn selectedFormat(files: []const HubFile) []const u8 {
    const summary = summarizePayloadSupport(files);
    if (summary.has_onnx and (summary.has_gguf or summary.has_safetensors)) return "hybrid";
    if (summary.has_gguf) return "gguf";
    if (summary.has_safetensors) return "safetensors";
    return "onnx";
}

fn expandArtifactDependencies(
    allocator: std.mem.Allocator,
    io: std.Io,
    owner: []const u8,
    name: []const u8,
    files: []const HubFile,
    selected: *std.ArrayListUnmanaged(HubFile),
    dest_dir: []const u8,
    config: HubConfig,
    progress: ProgressSink,
) !void {
    const Control = struct {
        io: std.Io,
        progress: ProgressSink,

        pub fn check(self: @This()) !void {
            try self.io.checkCancel();
            try self.progress.checkCancelled();
        }
    };
    const control: Control = .{ .io = io, .progress = progress };
    var descriptor_bytes: u64 = 0;
    var index: usize = 0;
    while (index < selected.items.len) : (index += 1) {
        try control.check();
        const file = selected.items[index];
        const is_index = std.mem.endsWith(u8, file.name, ".safetensors.index.json");
        const is_onnx = std.mem.endsWith(u8, file.name, ".onnx");
        if (!is_index and !is_onnx) continue;
        var descriptor_config = config;
        descriptor_config.max_artifact_bytes = @min(config.max_artifact_bytes, config.max_model_bytes - descriptor_bytes);
        if (descriptor_config.max_artifact_bytes == 0) return error.ModelSizeLimitExceeded;
        _ = try downloadFile(allocator, io, owner, name, file.name, dest_dir, descriptor_config, .{ .cancelled = progress.cancelled }, 0, 1, file.size, file.sha256, file.git_blob_sha1);
        const path = try std.fs.path.join(allocator, &.{ dest_dir, file.name });
        defer allocator.free(path);
        descriptor_bytes = try addKnownModelBytes(descriptor_bytes, try requiredFileSize(std.Io.Dir.cwd(), io, path), config.max_model_bytes);
        var mapped = try @import("../util/c_file.zig").MmapRegion.initLimited(allocator, path, @intCast(config.max_artifact_bytes));
        defer mapped.deinit();
        var dependencies = if (is_index)
            try artifact_dependencies.safetensorsWithControl(allocator, file.name, mapped.data, control)
        else
            try artifact_dependencies.onnxWithControl(allocator, file.name, mapped.data, control);
        defer dependencies.deinit();
        var paths = dependencies.items.keyIterator();
        while (paths.next()) |dependency| {
            try control.check();
            if (!hasFile(files, dependency.*)) {
                std.debug.print("Missing artifact {s}, referenced by {s}\n", .{ dependency.*, file.name });
                return error.MissingModelArtifact;
            }
            _ = try appendMatchingFileIfMissing(allocator, selected, files, dependency.*);
        }
        // Keep the export's own metadata and tokenizer alongside its graph.
        // Managed readers prefer these over repository-root metadata.
        if (is_onnx) {
            if (std.fs.path.dirname(file.name)) |directory| {
                for (always_files) |sidecar| {
                    const candidate = try std.fmt.allocPrint(allocator, "{s}/{s}", .{ directory, sidecar });
                    defer allocator.free(candidate);
                    _ = try appendMatchingFileIfMissing(allocator, selected, files, candidate);
                }
            }
        }
    }
}

fn probeDownloadSize(
    allocator: std.mem.Allocator,
    io: std.Io,
    owner: []const u8,
    name: []const u8,
    filename: []const u8,
    config: HubConfig,
) !?u64 {
    const url = try modelFileUrlAlloc(allocator, config, owner, name, filename);
    defer allocator.free(url);

    var client = httpx.Client.initWithConfig(allocator, io, .{
        .keep_alive = false,
        .retry_policy = httpx.RetryPolicy.aggressive(),
    });
    defer client.deinit();

    var headers_buf: [2][2][]const u8 = undefined;
    var n_headers: usize = 0;
    var auth_header: ?[]u8 = null;
    defer if (auth_header) |auth| allocator.free(auth);
    headers_buf[n_headers] = .{ "Connection", "close" };
    n_headers += 1;
    if (config.token) |token| {
        auth_header = try std.fmt.allocPrint(allocator, "Bearer {s}", .{token});
        headers_buf[n_headers] = .{ "Authorization", auth_header.? };
        n_headers += 1;
    }

    var resp = try client.request(.HEAD, url, .{
        .headers = if (n_headers > 0) headers_buf[0..n_headers] else null,
        .follow_redirects = false,
    });
    defer resp.deinit();

    return chooseProbedDownloadSize(
        resp.ok(),
        resp.isRedirect(),
        resp.header("x-linked-size"),
        resp.contentLength(),
    );
}

fn chooseProbedDownloadSize(
    response_ok: bool,
    response_is_redirect: bool,
    linked_size: ?[]const u8,
    content_length: ?u64,
) ?u64 {
    if (!response_ok and !response_is_redirect) return null;
    if (linked_size) |value| {
        return std.fmt.parseInt(u64, value, 10) catch null;
    }
    // Content-Length on a redirect describes the redirect response, not the
    // target artifact. Treat it as unknown unless the Hub supplies its
    // explicit linked-object size.
    if (!response_ok) return null;
    return content_length;
}

fn shouldProbeLinkedPayloadSize(filename: []const u8, declared_size: u64) bool {
    if (declared_size > 4096) return false;
    return isLargeBinaryModelArtifact(filename);
}

fn isLargeBinaryModelArtifact(filename: []const u8) bool {
    return std.mem.endsWith(u8, filename, ".gguf") or
        std.mem.endsWith(u8, filename, ".safetensors") or
        std.mem.endsWith(u8, filename, ".onnx") or
        std.mem.endsWith(u8, filename, ".onnx.data") or
        std.mem.endsWith(u8, filename, ".bin");
}

fn existingFinalFileProgressSize(
    allocator: std.mem.Allocator,
    io: std.Io,
    dest_dir: []const u8,
    filename: []const u8,
    total_bytes: ?u64,
) !?u64 {
    const total = total_bytes orelse return null;
    if (!shouldProbeLinkedPayloadSize(filename, total)) return total_bytes;
    const dest_path = try std.fmt.allocPrint(allocator, "{s}/{s}", .{ dest_dir, filename });
    defer allocator.free(dest_path);
    const size = existingFileSize(std.Io.Dir.cwd(), io, dest_path) catch |err| switch (err) {
        error.FileNotFound => return total_bytes,
        else => return err,
    };
    if (size > total) return size;
    return total_bytes;
}

pub const ModelSnapshot = struct {
    commit: []u8,
    files: []HubFile,

    pub fn deinit(self: *ModelSnapshot, allocator: std.mem.Allocator) void {
        allocator.free(self.commit);
        freeHubFiles(allocator, self.files);
    }
};

fn freeHubFiles(allocator: std.mem.Allocator, files: []HubFile) void {
    for (files) |file| {
        allocator.free(file.name);
        if (file.sha256) |sum| allocator.free(sum);
        if (file.git_blob_sha1) |sum| allocator.free(sum);
    }
    allocator.free(files);
}

/// For discovery only. Downloads must retain resolveModelSnapshot().commit
/// and use it for every artifact request from the returned file list.
pub fn listModelFiles(allocator: std.mem.Allocator, io: std.Io, owner: []const u8, name: []const u8, config: HubConfig) ![]HubFile {
    const snapshot = try resolveModelSnapshot(allocator, io, owner, name, config);
    allocator.free(snapshot.commit);
    return snapshot.files;
}

/// Resolve one metadata snapshot, including the immutable commit and files.
pub fn resolveModelSnapshot(
    allocator: std.mem.Allocator,
    io: std.Io,
    owner: []const u8,
    name: []const u8,
    config: HubConfig,
) !ModelSnapshot {
    if (!hubRevisionIsSafe(config.revision)) return error.InvalidHubRevision;
    // `blobs=true` is required for artifact sizes and content digests. Without it,
    // Hugging Face returns only filenames and every completed managed pull must be
    // downloaded again because the receipt cannot prove artifact identity.
    const url = try modelInfoUrlAlloc(allocator, config.base_url, owner, name, config.revision);
    defer allocator.free(url);

    var client = httpx.Client.initWithConfig(allocator, io, .{
        .keep_alive = false,
    });
    defer client.deinit();

    var headers_buf: [2][2][]const u8 = undefined;
    var n_headers: usize = 0;
    var auth_header: ?[]u8 = null;
    defer if (auth_header) |auth| allocator.free(auth);
    headers_buf[n_headers] = .{ "Connection", "close" };
    n_headers += 1;
    if (config.token) |token| {
        auth_header = try std.fmt.allocPrint(allocator, "Bearer {s}", .{token});
        headers_buf[n_headers] = .{ "Authorization", auth_header.? };
        n_headers += 1;
    }

    var resp = try client.get(url, .{
        .headers = if (n_headers > 0) headers_buf[0..n_headers] else null,
    });
    defer resp.deinit();

    if (!resp.ok()) {
        const body = resp.body orelse "";
        const snippet_len = @min(body.len, 256);
        const snippet = body[0..snippet_len];
        std.debug.print(
            "hub api failed for {s}/{s}: HTTP {d}\n{s}{s}\n",
            .{
                owner,
                name,
                resp.status.code,
                snippet,
                if (snippet_len < body.len) "..." else "",
            },
        );
        return switch (resp.status.code) {
            404 => error.HubModelNotFound,
            401, 403 => error.HubAccessDenied,
            else => error.HubApiError,
        };
    }

    const body = resp.body orelse return error.EmptyResponse;

    const parsed = try std.json.parseFromSlice(std.json.Value, allocator, body, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidResponse;
    const sha = parsed.value.object.get("sha") orelse return error.MissingHubCommit;
    if (sha != .string or !isSha1Hex(sha.string)) return error.InvalidHubRevision;
    if (isSha1Hex(config.revision) and !std.ascii.eqlIgnoreCase(config.revision, sha.string)) return error.HubRevisionMismatch;
    const commit = try allocator.dupe(u8, sha.string);
    errdefer allocator.free(commit);
    return .{ .commit = commit, .files = try parseHubFiles(allocator, body) };
}

fn modelInfoUrlAlloc(
    allocator: std.mem.Allocator,
    base_url: []const u8,
    owner: []const u8,
    name: []const u8,
    revision: []const u8,
) ![]u8 {
    if (!hubRevisionIsSafe(revision)) return error.InvalidHubRevision;
    if (std.mem.eql(u8, revision, "main")) {
        return std.fmt.allocPrint(allocator, "{s}/api/models/{s}/{s}?blobs=true", .{ base_url, owner, name });
    }
    const encoded_revision = try encodeHubPathAlloc(allocator, revision, false);
    defer allocator.free(encoded_revision);
    return std.fmt.allocPrint(
        allocator,
        "{s}/api/models/{s}/{s}/revision/{s}?blobs=true",
        .{ base_url, owner, name, encoded_revision },
    );
}

fn parseHubFiles(allocator: std.mem.Allocator, body: []const u8) ![]HubFile {
    const parsed = try std.json.parseFromSlice(std.json.Value, allocator, body, .{});
    defer parsed.deinit();

    if (parsed.value != .object) return error.InvalidResponse;
    const siblings_value = parsed.value.object.get("siblings") orelse return error.InvalidResponse;
    if (siblings_value != .array) return error.InvalidResponse;

    var files = std.ArrayListUnmanaged(HubFile).empty;
    errdefer {
        for (files.items) |file| {
            allocator.free(file.name);
            if (file.sha256) |sum| allocator.free(sum);
            if (file.git_blob_sha1) |sum| allocator.free(sum);
        }
        files.deinit(allocator);
    }
    for (siblings_value.array.items) |sibling| {
        if (sibling == .object) {
            if (sibling.object.get("rfilename")) |rf| {
                if (rf == .string) {
                    if (!managed_receipt.artifactPathIsSafe(rf.string)) {
                        return error.InvalidModelArtifactPath;
                    }
                    var file = HubFile{
                        .name = try allocator.dupe(u8, rf.string),
                    };
                    errdefer {
                        allocator.free(file.name);
                        if (file.sha256) |sum| allocator.free(sum);
                        if (file.git_blob_sha1) |sum| allocator.free(sum);
                    }

                    if (sibling.object.get("size")) |size_val| {
                        if (size_val == .integer and size_val.integer >= 0) {
                            file.size = @intCast(size_val.integer);
                        }
                    }

                    if (sibling.object.get("blobId")) |blob_id| {
                        if (blob_id == .string and isSha1Hex(blob_id.string)) {
                            // Git blob IDs provide revision identity for ordinary Hub
                            // files. They are a cache-consistency check, not a modern
                            // cryptographic trust boundary; LFS payloads use SHA-256.
                            file.git_blob_sha1 = try allocator.dupe(u8, blob_id.string);
                        }
                    }

                    if (sibling.object.get("lfs")) |lfs| {
                        if (lfs == .object) {
                            if (lfs.object.get("size")) |lfs_size| {
                                if (lfs_size == .integer and lfs_size.integer >= 0) {
                                    file.size = @intCast(lfs_size.integer);
                                }
                            }
                            const digest = lfs.object.get("sha256") orelse lfs.object.get("oid");
                            if (digest) |sha| {
                                if (sha == .string and isSha256Hex(sha.string)) {
                                    file.sha256 = try allocator.dupe(u8, sha.string);
                                }
                            }
                        }
                    }

                    try files.append(allocator, file);
                }
            }
        }
    }

    return try files.toOwnedSlice(allocator);
}

fn isSha256Hex(value: []const u8) bool {
    if (value.len != 64) return false;
    for (value) |byte| {
        if (!std.ascii.isHex(byte)) return false;
    }
    return true;
}

fn isSha1Hex(value: []const u8) bool {
    if (value.len != 40) return false;
    for (value) |byte| {
        if (!std.ascii.isHex(byte)) return false;
    }
    return true;
}

pub fn readModelFileAlloc(
    allocator: std.mem.Allocator,
    io: std.Io,
    owner: []const u8,
    name: []const u8,
    filename: []const u8,
    config: HubConfig,
    max_bytes: usize,
) ![]u8 {
    const deadline = try DownloadDeadline.init(io, 300_000);
    const url = try modelFileUrlAlloc(allocator, config, owner, name, filename);
    defer allocator.free(url);

    var client = httpx.Client.initWithConfig(allocator, io, .{
        .keep_alive = false,
        .max_response_size = max_bytes,
        .retry_policy = httpx.RetryPolicy.aggressive(),
    });
    defer client.deinit();

    var headers_buf: [3][2][]const u8 = undefined;
    var n_headers: usize = 0;
    var auth_header: ?[]u8 = null;
    defer if (auth_header) |auth| allocator.free(auth);
    headers_buf[n_headers] = .{ "Connection", "close" };
    n_headers += 1;
    headers_buf[n_headers] = .{ "Accept-Encoding", "identity" };
    n_headers += 1;
    if (config.token) |token| {
        auth_header = try std.fmt.allocPrint(allocator, "Bearer {s}", .{token});
        headers_buf[n_headers] = .{ "Authorization", auth_header.? };
        n_headers += 1;
    }

    const download_url = try resolveDownloadUrl(
        allocator,
        &client,
        url,
        headers_buf[0..n_headers],
        headers_buf[0..2],
        deadline,
    );
    defer allocator.free(download_url);
    const request_headers = if (sameHttpOrigin(url, download_url))
        headers_buf[0..n_headers]
    else
        headers_buf[0..2];
    var resp = try client.get(download_url, .{
        .headers = request_headers,
        .follow_redirects = false,
        .timeout_ms = try deadline.remainingMs(io),
    });
    defer resp.deinit();

    if (!resp.ok()) {
        std.debug.print("hub download failed for {s}/{s}/{s}: HTTP {d}\n", .{ owner, name, filename, resp.status.code });
        return error.DownloadFailed;
    }
    const body = resp.body orelse return error.EmptyResponse;
    return try allocator.dupe(u8, body);
}

fn resolveRedirectUrl(allocator: std.mem.Allocator, base_url: []const u8, location: []const u8) ![]u8 {
    if (std.mem.indexOf(u8, location, "://") != null) {
        const has_http = location.len >= 7 and std.ascii.eqlIgnoreCase(location[0..7], "http://");
        const has_https = location.len >= 8 and std.ascii.eqlIgnoreCase(location[0..8], "https://");
        if (!has_http and !has_https) return error.UnsafeRedirect;
        return allocator.dupe(u8, location);
    }

    const base = try httpx.Uri.parse(base_url);
    const scheme = base.scheme orelse "http";
    const host = base.host orelse return error.InvalidUri;
    const port = base.effectivePort();

    if (location.len > 0 and location[0] == '/') {
        return std.fmt.allocPrint(allocator, "{s}://{s}:{d}{s}", .{ scheme, host, port, location });
    }

    const slash = std.mem.lastIndexOfScalar(u8, base.path, '/') orelse 0;
    const prefix = base.path[0 .. slash + 1];
    return std.fmt.allocPrint(allocator, "{s}://{s}:{d}{s}{s}", .{ scheme, host, port, prefix, location });
}

fn sameHttpOrigin(left_url: []const u8, right_url: []const u8) bool {
    const left = httpx.Uri.parse(left_url) catch return false;
    const right = httpx.Uri.parse(right_url) catch return false;
    const left_scheme = left.scheme orelse return false;
    const right_scheme = right.scheme orelse return false;
    const left_host = left.host orelse return false;
    const right_host = right.host orelse return false;
    return std.ascii.eqlIgnoreCase(left_scheme, right_scheme) and
        std.ascii.eqlIgnoreCase(left_host, right_host) and
        left.effectivePort() == right.effectivePort();
}

fn redirectDowngradesTransport(current_url: []const u8, next_url: []const u8) bool {
    const current = httpx.Uri.parse(current_url) catch return true;
    const next = httpx.Uri.parse(next_url) catch return true;
    const current_scheme = current.scheme orelse return true;
    const next_scheme = next.scheme orelse return true;
    return std.ascii.eqlIgnoreCase(current_scheme, "https") and
        !std.ascii.eqlIgnoreCase(next_scheme, "https");
}

fn resolveDownloadUrl(
    allocator: std.mem.Allocator,
    client: *httpx.Client,
    start_url: []const u8,
    authenticated_headers: []const [2][]const u8,
    anonymous_headers: []const [2][]const u8,
    deadline: DownloadDeadline,
) ![]u8 {
    var current_url = try allocator.dupe(u8, start_url);
    errdefer allocator.free(current_url);

    var redirects: u32 = 0;
    while (true) {
        const headers = if (sameHttpOrigin(start_url, current_url))
            authenticated_headers
        else
            anonymous_headers;
        var resp = try client.request(.HEAD, current_url, .{
            .headers = headers,
            .follow_redirects = false,
            .timeout_ms = try deadline.remainingMs(client.io),
        });
        defer resp.deinit();

        if (!resp.isRedirect()) return current_url;
        if (redirects >= 10) return error.TooManyRedirects;

        const location = resp.header("Location") orelse return error.InvalidResponse;
        const next_url = try resolveRedirectUrl(allocator, current_url, location);
        if (redirectDowngradesTransport(current_url, next_url)) {
            allocator.free(next_url);
            return error.UnsafeRedirect;
        }
        allocator.free(current_url);
        current_url = next_url;
        redirects += 1;
    }
}

const DownloadDeadline = struct {
    expires_ns: i96,

    fn init(io: std.Io, timeout_ms: u64) !DownloadDeadline {
        if (timeout_ms == 0) return error.InvalidDownloadTimeout;
        return .{ .expires_ns = std.Io.Clock.awake.now(io).nanoseconds +| @as(i96, timeout_ms) * std.time.ns_per_ms };
    }

    fn remainingMs(self: DownloadDeadline, io: std.Io) !u64 {
        try io.checkCancel();
        const remaining = self.expires_ns - std.Io.Clock.awake.now(io).nanoseconds;
        if (remaining <= 0) return error.Timeout;
        // Never round down to zero: httpx interprets zero as no deadline.
        return @intCast(@divTrunc(remaining + std.time.ns_per_ms - 1, std.time.ns_per_ms));
    }

    fn backoff(self: DownloadDeadline, io: std.Io, attempt: u32) !void {
        const delay_ms = @min(streamedDownloadRetryDelayMs(attempt), try self.remainingMs(io));
        try io.sleep(std.Io.Duration.fromMilliseconds(@intCast(delay_ms)), .awake);
        _ = try self.remainingMs(io);
    }
};

fn downloadResponseLimit(config: HubConfig) !usize {
    if (config.max_artifact_bytes == 0) return error.InvalidDownloadSizeLimit;
    const artifact_limit = std.math.cast(usize, config.max_artifact_bytes) orelse
        return error.InvalidDownloadSizeLimit;
    // httpx counts the initial receive buffer, which can contain both response
    // headers and body bytes, against its client-wide limit. Reserve one full
    // receive buffer for framing; OffsetFileWriter remains the authoritative
    // artifact-size boundary.
    return std.math.add(usize, artifact_limit, 16 * 1024) catch
        return error.InvalidDownloadSizeLimit;
}

fn downloadClientConfig(max_response_size: usize) httpx.ClientConfig {
    return .{
        .keep_alive = false,
        // Model artifacts are streamed directly to disk. The client's
        // in-memory 100 MiB default is inappropriate, but the disk stream must
        // retain a finite response ceiling.
        .max_response_size = max_response_size,
    };
}

fn isRetryableStreamDownloadError(err: anyerror) bool {
    return switch (err) {
        error.NameServerFailure,
        error.ConnectionClosed,
        error.ConnectionRefused,
        error.Closed,
        error.NotConnected,
        error.EndOfStream,
        error.UnexpectedEof,
        error.ReadFailed,
        error.WriteFailed,
        error.RecvFailed,
        error.SendFailed,
        error.ConnectionFailed,
        error.ConnectionReset,
        error.ConnectionTimeout,
        error.InvalidResponse,
        error.TlsHandshakeFailed,
        error.TlsError,
        error.Timeout,
        error.HostUnreachable,
        error.DnsResolutionFailed,
        error.ProtocolError,
        error.StreamError,
        error.Http2Error,
        error.Http3Error,
        error.QuicError,
        => true,
        else => false,
    };
}

fn streamedDownloadRetryDelayMs(attempt: u32) u64 {
    if (attempt == 0) return 0;
    const shift: u6 = @intCast(@min(attempt - 1, 5));
    return @min(streamed_download_initial_retry_ms << shift, 10_000);
}

test "model download retries transient DNS but preserves terminal failures" {
    try std.testing.expect(isRetryableStreamDownloadError(error.NameServerFailure));
    inline for (.{ error.UnknownHostName, error.ResolvConfParseFailed, error.InvalidDnsARecord, error.ChecksumMismatch, error.UnsafeRedirect, error.DownloadSizeLimitExceeded, error.Canceled, error.Cancelled, error.TlsBadRecordMac, error.TlsCertificateNotVerified }) |err| {
        try std.testing.expect(!isRetryableStreamDownloadError(err));
    }
    try std.testing.expectEqual(@as(u64, 500), streamedDownloadRetryDelayMs(1));
    try std.testing.expectEqual(@as(u64, 2_000), streamedDownloadRetryDelayMs(streamed_download_max_retries));
}

test "model download deadline is finite shared and cancellation aware" {
    const io = std.testing.io;
    try std.testing.expectError(error.InvalidDownloadTimeout, DownloadDeadline.init(io, 0));
    const expired: DownloadDeadline = .{ .expires_ns = 0 };
    try std.testing.expectError(error.Timeout, expired.remainingMs(io));
    try std.testing.expectError(error.Timeout, expired.backoff(io, 1));
    const deadline = try DownloadDeadline.init(io, 60_000);
    const remaining = try deadline.remainingMs(io);
    try std.testing.expect(remaining > 0 and remaining <= 60_000);
    const CanceledIo = struct {
        fn checkCancel(_: ?*anyopaque) std.Io.Cancelable!void {
            return error.Canceled;
        }
    };
    var vtable = io.vtable.*;
    vtable.checkCancel = CanceledIo.checkCancel;
    const canceled_io: std.Io = .{ .userdata = io.userdata, .vtable = &vtable };
    try std.testing.expectError(error.Canceled, deadline.remainingMs(canceled_io));
    try std.testing.expectError(error.Canceled, deadline.backoff(canceled_io, 1));
}

test "model download recovers transient DNS during redirect lookup and artifact stream" {
    const allocator = std.testing.allocator;
    const fixture_io = std.testing.io;
    const Fixture = struct {
        var lookups = std.atomic.Value(usize).init(0);

        fn lookup(_: ?*anyopaque, _: std.Io.net.HostName, resolved: *std.Io.Queue(std.Io.net.HostName.LookupResult), options: std.Io.net.HostName.LookupOptions) std.Io.net.HostName.LookupError!void {
            const io = std.testing.io;
            defer resolved.close(io);
            const attempt = lookups.fetchAdd(1, .acq_rel);
            if (attempt == 0 or attempt == 2) return error.NameServerFailure;
            resolved.putOne(io, .{ .address = .{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = options.port } } }) catch |err| switch (err) {
                error.Canceled => return error.Canceled,
                error.Closed => unreachable,
            };
        }

        fn serve(server: *httpx.TestServer) !void {
            try server.handleOne(); // HEAD URL resolution, after DNS retry.
            try server.handleOne(); // GET artifact, after independent DNS retry.
        }
    };
    Fixture.lookups.store(0, .release);
    var vtable = fixture_io.vtable.*;
    vtable.netLookup = Fixture.lookup;
    const io: std.Io = .{ .userdata = fixture_io.userdata, .vtable = &vtable };
    const payload = "verified vocabulary";
    const path = "/owner/name/resolve/main/vocab.txt";
    var server = try httpx.TestServer.start(allocator, fixture_io, &.{
        .{ .method = .HEAD, .path = path, .respond = .{ .body = payload } },
        .{ .method = .GET, .path = path, .respond = .{ .body = payload } },
    });
    defer server.deinit();
    var serving = try fixture_io.concurrent(Fixture.serve, .{&server});
    defer serving.cancel(fixture_io) catch {};
    const base_url = try std.fmt.allocPrint(allocator, "http://model-download.test:{d}", .{server.port});
    defer allocator.free(base_url);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dest_dir = try testTmpPath(allocator, tmp, "downloads");
    defer allocator.free(dest_dir);
    try std.Io.Dir.cwd().createDirPath(io, dest_dir);
    var digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(payload, &digest, .{});
    const digest_hex = std.fmt.bytesToHex(digest, .lower);
    try std.testing.expect(!try downloadFile(allocator, io, "owner", "name", "vocab.txt", dest_dir, .{
        .base_url = base_url,
        .artifact_timeout_ms = 10_000,
    }, .{}, 0, 1, payload.len, &digest_hex, null));
    try serving.await(fixture_io);
    try std.testing.expectEqual(@as(usize, 4), Fixture.lookups.load(.acquire));
    const downloaded = try tmp.dir.readFileAlloc(io, "downloads/vocab.txt", allocator, .limited(1024));
    defer allocator.free(downloaded);
    try std.testing.expectEqualStrings(payload, downloaded);
    try std.testing.expectError(error.FileNotFound, tmp.dir.openFile(io, "downloads/vocab.txt.part", .{}));
}

const ParsedContentRange = struct {
    start: u64,
    end: u64,
    total: u64,
};

fn parseContentRange(value: []const u8) ?ParsedContentRange {
    const prefix = "bytes ";
    if (!std.mem.startsWith(u8, value, prefix)) return null;
    const range_and_total = value[prefix.len..];
    const slash = std.mem.indexOfScalar(u8, range_and_total, '/') orelse return null;
    const range = range_and_total[0..slash];
    const total_text = range_and_total[slash + 1 ..];
    if (std.mem.eql(u8, total_text, "*")) return null;
    const dash = std.mem.indexOfScalar(u8, range, '-') orelse return null;
    const start = std.fmt.parseInt(u64, range[0..dash], 10) catch return null;
    const end = std.fmt.parseInt(u64, range[dash + 1 ..], 10) catch return null;
    const total = std.fmt.parseInt(u64, total_text, 10) catch return null;
    if (end < start or total == 0 or end >= total) return null;
    return .{ .start = start, .end = end, .total = total };
}

fn contentRangeMatches(
    value: ?[]const u8,
    expected_start: u64,
    final_offset: u64,
    expected_total: ?u64,
) bool {
    const parsed = parseContentRange(value orelse return false) orelse return false;
    if (parsed.start != expected_start) return false;
    if (final_offset == 0 or parsed.end != final_offset - 1) return false;
    if (expected_total) |total| {
        if (parsed.total != total) return false;
    }
    // The client asks for an open-ended range (`bytes=N-`), so a valid
    // response must reach the representation's declared end.
    return final_offset == parsed.total;
}

/// Download a single file from HuggingFace Hub.
fn downloadFile(
    allocator: std.mem.Allocator,
    io: std.Io,
    owner: []const u8,
    name: []const u8,
    filename: []const u8,
    dest_dir: []const u8,
    config: HubConfig,
    progress: ProgressSink,
    file_index: usize,
    files_total: usize,
    total_bytes: ?u64,
    expected_sha256: ?[]const u8,
    expected_git_blob_sha1: ?[]const u8,
) !bool {
    return downloadFileAtRevision(
        allocator,
        io,
        owner,
        name,
        config.revision,
        filename,
        dest_dir,
        config,
        progress,
        file_index,
        files_total,
        total_bytes,
        expected_sha256,
        expected_git_blob_sha1,
    );
}

fn downloadFileAtRevision(
    allocator: std.mem.Allocator,
    io: std.Io,
    owner: []const u8,
    name: []const u8,
    revision: []const u8,
    filename: []const u8,
    dest_dir: []const u8,
    config: HubConfig,
    progress: ProgressSink,
    file_index: usize,
    files_total: usize,
    total_bytes: ?u64,
    expected_sha256: ?[]const u8,
    expected_git_blob_sha1: ?[]const u8,
) !bool {
    try progress.checkCancelled();
    const outcome = try downloadFileAtRevisionUnchecked(
        allocator,
        io,
        owner,
        name,
        revision,
        filename,
        dest_dir,
        config,
        progress,
        file_index,
        files_total,
        total_bytes,
        expected_sha256,
        expected_git_blob_sha1,
    );
    try progress.checkCancelled();
    if (outcome != .shared) {
        if (config.blob_store_dir) |store| if (expected_sha256) |digest| {
            const path = try std.fs.path.join(allocator, &.{ dest_dir, filename });
            defer allocator.free(path);
            try blob_store.adopt(allocator, io, store, digest, path);
        };
    }
    try progress.checkCancelled();
    return outcome != .downloaded;
}

const DownloadOutcome = enum { downloaded, cached, shared };

fn downloadFileAtRevisionUnchecked(
    allocator: std.mem.Allocator,
    io: std.Io,
    owner: []const u8,
    name: []const u8,
    revision: []const u8,
    filename: []const u8,
    dest_dir: []const u8,
    config: HubConfig,
    progress: ProgressSink,
    file_index: usize,
    files_total: usize,
    total_bytes: ?u64,
    expected_sha256: ?[]const u8,
    expected_git_blob_sha1: ?[]const u8,
) !DownloadOutcome {
    if (!managed_receipt.artifactPathIsSafe(filename)) return error.InvalidModelArtifactPath;
    if (!hubRevisionIsSafe(revision)) return error.InvalidHubRevision;
    const deadline = try DownloadDeadline.init(io, config.artifact_timeout_ms);
    const max_response_size = try downloadResponseLimit(config);
    if (total_bytes) |total| {
        if (total > config.max_artifact_bytes) return error.DownloadSizeLimitExceeded;
    }

    var dest = std.Io.Dir.cwd();
    const dest_path = try std.fmt.allocPrint(allocator, "{s}/{s}", .{ dest_dir, filename });
    defer allocator.free(dest_path);
    const hit: ?DownloadOutcome = if (try existingFinalFileSatisfies(dest, io, dest_path, expected_sha256, expected_git_blob_sha1, config.max_artifact_bytes))
        .cached
    else if (config.blob_store_dir != null and expected_sha256 != null and
        try blob_store.reuse(allocator, io, config.blob_store_dir.?, expected_sha256.?, dest_path, config.max_artifact_bytes))
        .shared
    else
        null;
    if (hit) |outcome| {
        const partial = try std.fmt.allocPrint(allocator, "{s}.part", .{dest_path});
        defer allocator.free(partial);
        const removed = if (dest.deleteFile(io, partial)) true else |err| switch (err) {
            error.FileNotFound => false,
            else => return err,
        };
        if (outcome == .shared or removed) try syncManagedDirectory(io, std.fs.path.dirname(dest_path) orelse ".");
        return outcome;
    }

    var headers_buf: [4][2][]const u8 = undefined;
    var n_headers: usize = 0;
    var auth_header: ?[]u8 = null;
    var range_header: ?[]u8 = null;
    defer if (auth_header) |auth| allocator.free(auth);
    defer if (range_header) |range| allocator.free(range);
    headers_buf[n_headers] = .{ "Connection", "close" };
    n_headers += 1;
    // Don't request gzip — binary model files (GGUF, ONNX, SafeTensors)
    // are incompressible and decompressing them on the fly tanks throughput.
    headers_buf[n_headers] = .{ "Accept-Encoding", "identity" };
    n_headers += 1;
    if (config.token) |token| {
        auth_header = try std.fmt.allocPrint(allocator, "Bearer {s}", .{token});
        headers_buf[n_headers] = .{ "Authorization", auth_header.? };
        n_headers += 1;
    }

    var revision_config = config;
    revision_config.revision = revision;
    const url = try modelFileUrlAlloc(allocator, revision_config, owner, name, filename);
    defer allocator.free(url);

    // Create parent dirs if filename has slashes (e.g., "onnx/model.onnx")
    if (std.mem.lastIndexOfScalar(u8, filename, '/')) |last_slash| {
        const parent = try std.fmt.allocPrint(allocator, "{s}/{s}", .{ dest_dir, filename[0..last_slash] });
        defer allocator.free(parent);
        try std.Io.Dir.cwd().createDirPath(io, parent);
    }

    const temp_path = try std.fmt.allocPrint(allocator, "{s}.part", .{dest_path});
    defer allocator.free(temp_path);

    var resume_from = existingFileSize(dest, io, temp_path) catch 0;
    if (resume_from > config.max_artifact_bytes) {
        dest.deleteFile(io, temp_path) catch {};
        return error.DownloadSizeLimitExceeded;
    }
    // Without a stable content digest, a partial cannot be proven to belong
    // to the current revision—even when its size happens to equal the
    // advertised size. Small non-LFS sidecars are restarted instead of
    // risking a mixed-version artifact.
    if (resume_from > 0 and expected_sha256 == null and expected_git_blob_sha1 == null) {
        dest.deleteFile(io, temp_path) catch {};
        resume_from = 0;
    }
    if (total_bytes) |total| {
        if (resume_from == total) {
            try finalizeDownloadedFile(dest, io, temp_path, dest_path, expected_sha256, expected_git_blob_sha1);
            return .cached;
        }
        if (resume_from > total) {
            dest.deleteFile(io, temp_path) catch {};
            resume_from = 0;
        }
    }

    var client = httpx.Client.initWithConfig(
        allocator,
        io,
        downloadClientConfig(max_response_size),
    );
    defer client.deinit();

    const download_url = try resolveDownloadUrl(
        allocator,
        &client,
        url,
        headers_buf[0..n_headers],
        headers_buf[0..2],
        deadline,
    );
    defer allocator.free(download_url);

    var download_attempt: u32 = 0;
    while (true) {
        const request_timeout_ms = try deadline.remainingMs(io);
        if (range_header) |range| {
            allocator.free(range);
            range_header = null;
        }
        n_headers = 0;
        headers_buf[n_headers] = .{ "Connection", "close" };
        n_headers += 1;
        headers_buf[n_headers] = .{ "Accept-Encoding", "identity" };
        n_headers += 1;
        if (auth_header) |auth| {
            if (sameHttpOrigin(url, download_url)) {
                headers_buf[n_headers] = .{ "Authorization", auth };
                n_headers += 1;
            }
        }
        if (resume_from > 0) {
            range_header = try std.fmt.allocPrint(allocator, "bytes={d}-", .{resume_from});
            headers_buf[n_headers] = .{ "Range", range_header.? };
            n_headers += 1;
        }

        var file = try dest.createFile(io, temp_path, .{ .truncate = resume_from == 0 });

        var resume_writer = OffsetFileWriter{
            .file = file,
            .io = io,
            .offset = resume_from,
            .max_offset = config.max_artifact_bytes,
        };

        var progress_ctx = FileProgressCtx{
            .progress = progress,
            .file = filename,
            .total_bytes = total_bytes,
            .files_done = file_index,
            .files_total = files_total,
            .base_offset = resume_from,
            .next_report_at = resume_from + progress_report_bytes,
        };

        if (resume_from > 0) {
            if (progress.callback) |cb| {
                cb(.{
                    .file = filename,
                    .bytes_downloaded = resume_from,
                    .total_bytes = total_bytes,
                    .files_done = file_index,
                    .files_total = files_total,
                }, progress.context);
            }
        }

        var streamed = client.getToWriter(download_url, .{
            .headers = headers_buf[0..n_headers],
            .follow_redirects = false,
            .timeout_ms = request_timeout_ms,
        }, &resume_writer, FileProgressCtx.onWriterProgress, &progress_ctx) catch |err| {
            file.close(io);
            // A server that ignores Range can send a complete response after
            // the existing prefix, making the temporary file exceed the
            // artifact limit before its HTTP 200 status is available here.
            // Retry once without the stale prefix; a genuinely oversized
            // response will then fail at the same finite limit.
            if (err == error.DownloadSizeLimitExceeded or err == error.ResponseTooLarge) {
                dest.deleteFile(io, temp_path) catch {};
                if (resume_from > 0) {
                    resume_from = 0;
                    continue;
                }
            }
            if (isRetryableStreamDownloadError(err) and
                download_attempt < streamed_download_max_retries)
            {
                download_attempt += 1;
                // A digest makes the resumable prefix independently
                // verifiable at publication. Without one, restart the
                // artifact so a malformed response can never splice two
                // unverified representations together.
                if (expected_sha256 == null and expected_git_blob_sha1 == null) {
                    dest.deleteFile(io, temp_path) catch {};
                    resume_from = 0;
                } else {
                    resume_from = existingFileSize(dest, io, temp_path) catch 0;
                    if (resume_from > config.max_artifact_bytes) {
                        dest.deleteFile(io, temp_path) catch {};
                        return error.DownloadSizeLimitExceeded;
                    }
                    if (total_bytes) |total| {
                        if (resume_from == total) {
                            try finalizeDownloadedFile(
                                dest,
                                io,
                                temp_path,
                                dest_path,
                                expected_sha256,
                                expected_git_blob_sha1,
                            );
                            return .downloaded;
                        }
                        if (resume_from > total) {
                            dest.deleteFile(io, temp_path) catch {};
                            resume_from = 0;
                        }
                    }
                }
                const delay_ms = streamedDownloadRetryDelayMs(download_attempt);
                std.log.warn(
                    "model artifact stream interrupted; retrying file={s} attempt={d}/{d} resume_bytes={d} delay_ms={d} err={s}",
                    .{ filename, download_attempt, streamed_download_max_retries, resume_from, delay_ms, @errorName(err) },
                );
                try deadline.backoff(io, download_attempt);
                continue;
            }
            return err;
        };

        if (!streamed.ok()) {
            const status_code = streamed.status.code;
            std.debug.print("download failed for {s}: HTTP {d}\n", .{ filename, status_code });
            streamed.deinit();
            file.close(io);
            // The streaming client may already have written the error body.
            // Never preserve it as a resumable artifact prefix.
            dest.deleteFile(io, temp_path) catch {};
            if (resume_from > 0) {
                resume_from = 0;
                continue;
            }
            if (download_attempt < streamed_download_max_retries and
                (status_code == 408 or
                    status_code == 429 or
                    status_code == 500 or
                    status_code == 502 or
                    status_code == 503 or
                    status_code == 504))
            {
                download_attempt += 1;
                const delay_ms = streamedDownloadRetryDelayMs(download_attempt);
                std.log.warn(
                    "model artifact server returned retryable status; retrying file={s} status={d} attempt={d}/{d} delay_ms={d}",
                    .{ filename, status_code, download_attempt, streamed_download_max_retries, delay_ms },
                );
                try deadline.backoff(io, download_attempt);
                continue;
            }
            return error.DownloadFailed;
        }

        if (resume_from > 0 and streamed.status.code != 206) {
            streamed.deinit();
            file.close(io);
            dest.deleteFile(io, temp_path) catch {};
            resume_from = 0;
            continue;
        }
        if (streamed.status.code == 206 and !contentRangeMatches(
            streamed.header("Content-Range"),
            resume_from,
            resume_writer.offset,
            total_bytes,
        )) {
            streamed.deinit();
            file.close(io);
            dest.deleteFile(io, temp_path) catch {};
            if (resume_from > 0) {
                resume_from = 0;
                continue;
            }
            return error.InvalidContentRange;
        }

        if (total_bytes) |total| {
            if (resume_writer.offset != total) {
                streamed.deinit();
                file.close(io);
                if (resume_writer.offset > total) {
                    dest.deleteFile(io, temp_path) catch {};
                }
                return error.DownloadSizeMismatch;
            }
        }

        streamed.deinit();
        file.close(io);
        break;
    }

    try finalizeDownloadedFile(dest, io, temp_path, dest_path, expected_sha256, expected_git_blob_sha1);
    return .downloaded;
}

fn finalizeDownloadedFile(
    dest: std.Io.Dir,
    io: std.Io,
    temp_path: []const u8,
    dest_path: []const u8,
    expected_sha256: ?[]const u8,
    expected_git_blob_sha1: ?[]const u8,
) !void {
    if (expected_sha256) |sum| {
        verifyFileSha256(dest, io, temp_path, sum) catch |err| {
            dest.deleteFile(io, temp_path) catch {};
            return err;
        };
    } else if (expected_git_blob_sha1) |sum| {
        verifyFileGitBlobSha1(dest, io, temp_path, sum) catch |err| {
            dest.deleteFile(io, temp_path) catch {};
            return err;
        };
    }
    {
        var file = try dest.openFile(io, temp_path, .{ .mode = .read_write });
        defer file.close(io);
        try file.sync(io);
    }
    // Dir.rename replaces an existing destination atomically. Do not unlink a
    // known-good model first: a failed rename must leave it intact.
    try std.Io.Dir.rename(dest, temp_path, dest, dest_path, io);
    try syncManagedDirectory(io, std.fs.path.dirname(dest_path) orelse ".");
}

fn existingFinalFileSatisfies(
    dir: std.Io.Dir,
    io: std.Io,
    path: []const u8,
    expected_sha256: ?[]const u8,
    expected_git_blob_sha1: ?[]const u8,
    max_bytes: u64,
) !bool {
    const stat = dir.statFile(io, path, .{}) catch |err| switch (err) {
        error.FileNotFound => return false,
        else => return err,
    };
    if (stat.size > max_bytes) return false;
    if (expected_sha256) |sum| {
        verifyFileSha256(dir, io, path, sum) catch return false;
        return true;
    }
    if (expected_git_blob_sha1) |sum| {
        verifyFileGitBlobSha1(dir, io, path, sum) catch return false;
        return true;
    }
    // A size match alone is not an identity check. Re-fetch artifacts without
    // a repository digest so repeated pulls cannot silently retain stale
    // same-size metadata from a newer Hub revision.
    return false;
}

fn existingFileSize(dir: std.Io.Dir, io: std.Io, path: []const u8) !u64 {
    var file = dir.openFile(io, path, .{}) catch |err| switch (err) {
        error.FileNotFound => return 0,
        else => return err,
    };
    defer file.close(io);
    const stat = try file.stat(io);
    return stat.size;
}

fn requiredFileSize(dir: std.Io.Dir, io: std.Io, path: []const u8) !u64 {
    var file = try dir.openFile(io, path, .{});
    defer file.close(io);
    return (try file.stat(io)).size;
}

fn verifyFileSha256(dir: std.Io.Dir, io: std.Io, path: []const u8, expected_hex: []const u8) !void {
    var file = try dir.openFile(io, path, .{});
    defer file.close(io);

    var hasher = std.crypto.hash.sha2.Sha256.init(.{});
    var buf: [64 * 1024]u8 = undefined;
    while (true) {
        const n = file.readStreaming(io, &.{buf[0..]}) catch |err| switch (err) {
            error.EndOfStream => 0,
            else => return err,
        };
        if (n == 0) break;
        hasher.update(buf[0..n]);
    }

    var digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
    hasher.final(&digest);

    const actual_hex = std.fmt.bytesToHex(digest, .lower);

    if (expected_hex.len != 64) return error.ChecksumMismatch;
    if (!std.mem.eql(u8, &actual_hex, expected_hex)) {
        return error.ChecksumMismatch;
    }
}

fn verifyFileGitBlobSha1(dir: std.Io.Dir, io: std.Io, path: []const u8, expected_hex: []const u8) !void {
    if (!isSha1Hex(expected_hex)) return error.ChecksumMismatch;

    var file = try dir.openFile(io, path, .{});
    defer file.close(io);
    const stat = try file.stat(io);

    var hasher = std.crypto.hash.Sha1.init(.{});
    var header_buffer: [64]u8 = undefined;
    const header = try std.fmt.bufPrint(&header_buffer, "blob {d}\x00", .{stat.size});
    hasher.update(header);

    var buf: [64 * 1024]u8 = undefined;
    while (true) {
        const n = file.readStreaming(io, &.{buf[0..]}) catch |err| switch (err) {
            error.EndOfStream => 0,
            else => return err,
        };
        if (n == 0) break;
        hasher.update(buf[0..n]);
    }

    var digest: [std.crypto.hash.Sha1.digest_length]u8 = undefined;
    hasher.final(&digest);
    const actual_hex = std.fmt.bytesToHex(digest, .lower);
    if (!std.mem.eql(u8, &actual_hex, expected_hex)) return error.ChecksumMismatch;
}

test "appendMultiStageArtifacts selects multistage OCR payloads and sidecars" {
    const allocator = std.testing.allocator;

    const files = [_]HubFile{
        .{ .name = "antfly_metadata.json" },
        .{ .name = "det.onnx" },
        .{ .name = "det.onnx.data" },
        .{ .name = "rec.onnx" },
        .{ .name = "ppocr_keys_v1.txt" },
        .{ .name = "nested/preprocessor_config.json" },
        .{ .name = "README.md" },
    };

    var to_download = std.ArrayListUnmanaged(HubFile).empty;
    defer to_download.deinit(allocator);

    try std.testing.expect(try appendMultiStageArtifacts(allocator, &to_download, &files));

    try std.testing.expectEqual(@as(usize, 6), to_download.items.len);
    try std.testing.expect(std.mem.eql(u8, "antfly_metadata.json", to_download.items[0].name));
    try std.testing.expect(std.mem.eql(u8, "det.onnx", to_download.items[1].name));
    try std.testing.expect(std.mem.eql(u8, "det.onnx.data", to_download.items[2].name));
    try std.testing.expect(std.mem.eql(u8, "rec.onnx", to_download.items[3].name));
    try std.testing.expect(std.mem.eql(u8, "ppocr_keys_v1.txt", to_download.items[4].name));
    try std.testing.expect(std.mem.eql(u8, "nested/preprocessor_config.json", to_download.items[5].name));
}

test "appendPreexportedPaddleOCRArtifacts selects nested raw PaddleOCR assets" {
    const allocator = std.testing.allocator;

    const files = [_]HubFile{
        .{ .name = "detection/v5/det.onnx" },
        .{ .name = "detection/v3/det.onnx" },
        .{ .name = "languages/latin/rec.onnx" },
        .{ .name = "languages/english/rec.onnx" },
        .{ .name = "languages/latin/dict.txt" },
        .{ .name = "languages/english/dict.txt" },
        .{ .name = "languages/english/config.json" },
        .{ .name = "detection/v3/config.json" },
    };

    var to_download = std.ArrayListUnmanaged(HubFile).empty;
    defer to_download.deinit(allocator);

    const plan = try appendPreexportedPaddleOCRArtifacts(allocator, &to_download, &files);
    try std.testing.expect(plan != .none);
    try std.testing.expectEqual(@as(usize, 5), to_download.items.len);
    try std.testing.expectEqualStrings("detection/v3/det.onnx", to_download.items[0].name);
    try std.testing.expectEqualStrings("languages/english/rec.onnx", to_download.items[1].name);
    try std.testing.expectEqualStrings("languages/english/dict.txt", to_download.items[2].name);
    try std.testing.expectEqualStrings("detection/v3/config.json", to_download.items[3].name);
    try std.testing.expectEqualStrings("languages/english/config.json", to_download.items[4].name);
}

test "gguf selection skips projector and appends it as companion artifact" {
    const allocator = std.testing.allocator;

    const files = [_]HubFile{
        .{ .name = "gemma-4-e2b-it-Q8_0.gguf" },
        .{ .name = "mmproj-gemma-4-e2b-it-f16.gguf" },
        .{ .name = "gemma-4-e2b-it-Q4_K_M.gguf" },
    };

    var to_download = std.ArrayListUnmanaged(HubFile).empty;
    defer to_download.deinit(allocator);

    try std.testing.expect(try appendBestGgufFile(allocator, &to_download, &files, null));
    _ = try appendBestGgufProjectorFile(allocator, &to_download, &files);

    try std.testing.expectEqual(@as(usize, 2), to_download.items.len);
    try std.testing.expectEqualStrings("gemma-4-e2b-it-Q4_K_M.gguf", to_download.items[0].name);
    try std.testing.expectEqualStrings("mmproj-gemma-4-e2b-it-f16.gguf", to_download.items[1].name);
}

test "gguf selection takes NVIDIA's Sortformer export and not the .nemo checkpoint" {
    const allocator = std.testing.allocator;

    const files = [_]HubFile{
        .{ .name = "README.md" },
        .{ .name = "diar_streaming_sortformer_4spk-v2.nemo" },
        .{ .name = "diar_streaming_sortformer_4spk-v2.q8_0.gguf" },
        .{ .name = "figures/fifo.png" },
    };

    var to_download = std.ArrayListUnmanaged(HubFile).empty;
    defer to_download.deinit(allocator);

    try std.testing.expect(try appendBestRequestedGgufPayload(allocator, &to_download, &files, null, .auto));
    try std.testing.expectEqual(@as(usize, 1), to_download.items.len);
    try std.testing.expectEqualStrings("diar_streaming_sortformer_4spk-v2.q8_0.gguf", to_download.items[0].name);
}

test "gguf selection handles google gemma4 e4b qat q4_0 layout" {
    const allocator = std.testing.allocator;

    const files = [_]HubFile{
        .{ .name = "gemma-4-E4B-it-mmproj.gguf" },
        .{ .name = "gemma-4-E4B-q4_0ish-it.gguf" },
        .{ .name = "gemma-4-E4B_q4_0-it.gguf" },
    };

    var to_download = std.ArrayListUnmanaged(HubFile).empty;
    defer to_download.deinit(allocator);

    try std.testing.expect(try appendBestRequestedGgufPayload(allocator, &to_download, &files, "Q4_0", .auto));

    try std.testing.expectEqual(@as(usize, 2), to_download.items.len);
    try std.testing.expectEqualStrings("gemma-4-E4B_q4_0-it.gguf", to_download.items[0].name);
    try std.testing.expectEqualStrings("gemma-4-E4B-it-mmproj.gguf", to_download.items[1].name);
}

test "gguf auto selection includes q4_0 qat model with trailing projector" {
    const allocator = std.testing.allocator;

    const files = [_]HubFile{
        .{ .name = "gemma-4-E4B-it-mmproj.gguf" },
        .{ .name = "gemma-4-E4B_q4_0-it.gguf" },
    };

    var to_download = std.ArrayListUnmanaged(HubFile).empty;
    defer to_download.deinit(allocator);

    try std.testing.expect(try appendBestRequestedGgufPayload(allocator, &to_download, &files, null, .auto));

    try std.testing.expectEqual(@as(usize, 2), to_download.items.len);
    try std.testing.expectEqualStrings("gemma-4-E4B_q4_0-it.gguf", to_download.items[0].name);
    try std.testing.expectEqualStrings("gemma-4-E4B-it-mmproj.gguf", to_download.items[1].name);
}

test "gguf selection prefers smaller q4_k variants by default" {
    const allocator = std.testing.allocator;

    const files = [_]HubFile{
        .{ .name = "gemma-4-26B-A4B-it-Q4_K_M.gguf" },
        .{ .name = "gemma-4-26B-A4B-it-UD-Q4_K_M.gguf" },
        .{ .name = "gemma-4-26B-A4B-it-UD-Q4_K_XL.gguf" },
        .{ .name = "mmproj-BF16.gguf" },
    };

    var to_download = std.ArrayListUnmanaged(HubFile).empty;
    defer to_download.deinit(allocator);

    try std.testing.expect(try appendBestGgufFile(allocator, &to_download, &files, null));

    try std.testing.expectEqual(@as(usize, 1), to_download.items.len);
    try std.testing.expectEqualStrings("gemma-4-26B-A4B-it-Q4_K_M.gguf", to_download.items[0].name);
}

test "gguf selection treats a complete split checkpoint as one artifact" {
    const allocator = std.testing.allocator;

    const files = [_]HubFile{
        .{ .name = "Qwen4-35B-A3B-Q4_K_M-00001-of-00003.gguf" },
        .{ .name = "Qwen4-35B-A3B-Q4_K_M-00002-of-00003.gguf" },
        .{ .name = "Qwen4-35B-A3B-Q4_K_M-00003-of-00003.gguf" },
        .{ .name = "Qwen4-35B-A3B-Q8_0-00001-of-00004.gguf" },
        .{ .name = "Qwen4-35B-A3B-Q8_0-00002-of-00004.gguf" },
        .{ .name = "Qwen4-35B-A3B-Q8_0-00003-of-00004.gguf" },
        .{ .name = "Qwen4-35B-A3B-Q8_0-00004-of-00004.gguf" },
    };

    var to_download = std.ArrayListUnmanaged(HubFile).empty;
    defer to_download.deinit(allocator);

    // Default selection prefers Q4_K_M (gguf_quant_preference) over Q8_0:
    // every one of its three shards is selected, not just the one whose
    // name first matched the preferred quant substring.
    try std.testing.expect(try appendBestGgufFile(allocator, &to_download, &files, null));
    try std.testing.expectEqual(@as(usize, 3), to_download.items.len);
    try std.testing.expectEqualStrings("Qwen4-35B-A3B-Q4_K_M-00001-of-00003.gguf", to_download.items[0].name);
    try std.testing.expectEqualStrings("Qwen4-35B-A3B-Q4_K_M-00002-of-00003.gguf", to_download.items[1].name);
    try std.testing.expectEqualStrings("Qwen4-35B-A3B-Q4_K_M-00003-of-00003.gguf", to_download.items[2].name);
}

test "gguf selection honors an explicit quant filter for a split checkpoint" {
    const allocator = std.testing.allocator;

    const files = [_]HubFile{
        .{ .name = "Qwen4-35B-A3B-Q4_K_M-00001-of-00003.gguf" },
        .{ .name = "Qwen4-35B-A3B-Q4_K_M-00002-of-00003.gguf" },
        .{ .name = "Qwen4-35B-A3B-Q4_K_M-00003-of-00003.gguf" },
        .{ .name = "Qwen4-35B-A3B-Q8_0-00001-of-00004.gguf" },
        .{ .name = "Qwen4-35B-A3B-Q8_0-00002-of-00004.gguf" },
        .{ .name = "Qwen4-35B-A3B-Q8_0-00003-of-00004.gguf" },
        .{ .name = "Qwen4-35B-A3B-Q8_0-00004-of-00004.gguf" },
    };

    var to_download = std.ArrayListUnmanaged(HubFile).empty;
    defer to_download.deinit(allocator);

    try std.testing.expect(try appendBestGgufFile(allocator, &to_download, &files, "Q8_0"));
    try std.testing.expectEqual(@as(usize, 4), to_download.items.len);
    for (to_download.items, 1..) |file, shard_index| {
        var name_buf: [64]u8 = undefined;
        const expected = std.fmt.bufPrint(&name_buf, "Qwen4-35B-A3B-Q8_0-{d:0>5}-of-00004.gguf", .{shard_index}) catch unreachable;
        try std.testing.expectEqualStrings(expected, file.name);
    }
}

test "gguf selection never downloads a single shard of an incomplete split checkpoint" {
    const allocator = std.testing.allocator;

    // Only two of the declared three shards are listed -- a truncated Hub
    // listing, or a quant whose shard set a publisher never finished
    // uploading. Selection must not treat shard 1 alone as the model.
    const files = [_]HubFile{
        .{ .name = "Qwen4-35B-A3B-Q4_K_M-00001-of-00003.gguf" },
        .{ .name = "Qwen4-35B-A3B-Q4_K_M-00002-of-00003.gguf" },
        .{ .name = "unrelated-Q8_0.gguf" },
    };

    var to_download = std.ArrayListUnmanaged(HubFile).empty;
    defer to_download.deinit(allocator);

    try std.testing.expect(try appendBestGgufFile(allocator, &to_download, &files, null));
    try std.testing.expectEqual(@as(usize, 1), to_download.items.len);
    try std.testing.expectEqualStrings("unrelated-Q8_0.gguf", to_download.items[0].name);
}

fn appendLeForTest(comptime T: type, allocator: std.mem.Allocator, data: *std.ArrayListUnmanaged(u8), value: T) !void {
    var buf: [@sizeOf(T)]u8 = undefined;
    std.mem.writeInt(T, &buf, value, .little);
    try data.appendSlice(allocator, &buf);
}

fn appendStringForTest(allocator: std.mem.Allocator, data: *std.ArrayListUnmanaged(u8), value: []const u8) !void {
    try appendLeForTest(u64, allocator, data, value.len);
    try data.appendSlice(allocator, value);
}

const SplitTestMetaValue = union(enum) { string: []const u8, u32: u32 };
const SplitTestMeta = struct { key: []const u8, value: SplitTestMetaValue };
const SplitTestTensor = struct { name: []const u8, data: []const f32 };

/// Build the raw bytes of a minimal GGUF shard (32-byte aligned, F32
/// tensors only), for exercising `mergeDownloadedSplitGgufShards` against
/// real files on disk without a real split checkpoint. Mirrors
/// `gguf/merge_test.zig`'s fixture builder; kept separate because it is
/// test-only and this file cannot import that one's private helpers.
fn buildGgufShardBytesForTest(allocator: std.mem.Allocator, metadata: []const SplitTestMeta, tensors: []const SplitTestTensor) ![]u8 {
    var data = std.ArrayListUnmanaged(u8).empty;
    errdefer data.deinit(allocator);

    try data.appendSlice(allocator, "GGUF");
    try appendLeForTest(u32, allocator, &data, 3);
    try appendLeForTest(u64, allocator, &data, tensors.len);
    try appendLeForTest(u64, allocator, &data, metadata.len);

    for (metadata) |entry| {
        try appendStringForTest(allocator, &data, entry.key);
        switch (entry.value) {
            .string => |s| {
                try appendLeForTest(u32, allocator, &data, 8); // MetadataValueType.string
                try appendStringForTest(allocator, &data, s);
            },
            .u32 => |v| {
                try appendLeForTest(u32, allocator, &data, 4); // MetadataValueType.u32
                try appendLeForTest(u32, allocator, &data, v);
            },
        }
    }

    const offsets = try allocator.alloc(u64, tensors.len);
    defer allocator.free(offsets);
    var cursor: u64 = 0;
    for (tensors, 0..) |tensor, i| {
        offsets[i] = cursor;
        cursor += tensor.data.len * @sizeOf(f32);
        if (cursor % 32 != 0) cursor += 32 - (cursor % 32);
    }

    for (tensors, offsets) |tensor, offset| {
        try appendStringForTest(allocator, &data, tensor.name);
        try appendLeForTest(u32, allocator, &data, 1); // n_dims
        try appendLeForTest(u64, allocator, &data, tensor.data.len);
        try appendLeForTest(u32, allocator, &data, 0); // KnownTensorType.F32
        try appendLeForTest(u64, allocator, &data, offset);
    }

    while (data.items.len % 32 != 0) try data.append(allocator, 0);
    const data_region_start = data.items.len;
    for (tensors, offsets) |tensor, offset| {
        while (data.items.len < data_region_start + offset) try data.append(allocator, 0);
        try data.appendSlice(allocator, std.mem.sliceAsBytes(tensor.data));
    }

    return data.toOwnedSlice(allocator);
}

test "pull merges a complete split GGUF checkpoint and replaces its shards in the receipt" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const dest_dir = path_buf[0..try tmp.dir.realPath(io, &path_buf)];

    const tensor_a = [_]f32{ 1.0, 2.0 };
    const tensor_b = [_]f32{ 3.0, 4.0, 5.0 };

    const shard1 = try buildGgufShardBytesForTest(allocator, &.{
        .{ .key = "general.architecture", .value = .{ .string = "qwen4exp" } },
        .{ .key = "split.count", .value = .{ .u32 = 2 } },
        .{ .key = "split.tensors.count", .value = .{ .u32 = 2 } },
    }, &.{});
    defer allocator.free(shard1);
    const shard2 = try buildGgufShardBytesForTest(allocator, &.{}, &.{
        .{ .name = "blk.0", .data = &tensor_a },
        .{ .name = "blk.1", .data = &tensor_b },
    });
    defer allocator.free(shard2);

    try tmp.dir.writeFile(io, .{ .sub_path = "model-Q4_K_M-00001-of-00002.gguf", .data = shard1 });
    try tmp.dir.writeFile(io, .{ .sub_path = "model-Q4_K_M-00002-of-00002.gguf", .data = shard2 });

    var to_download = std.ArrayListUnmanaged(HubFile).empty;
    defer to_download.deinit(allocator);
    try to_download.append(allocator, .{ .name = "model-Q4_K_M-00001-of-00002.gguf", .size = shard1.len });
    try to_download.append(allocator, .{ .name = "model-Q4_K_M-00002-of-00002.gguf", .size = shard2.len });

    var receipts = std.ArrayListUnmanaged(ManagedArtifactReceipt).empty;
    defer receipts.deinit(allocator);
    try receipts.append(allocator, .{ .path = "model-Q4_K_M-00001-of-00002.gguf", .size = shard1.len });
    try receipts.append(allocator, .{ .path = "model-Q4_K_M-00002-of-00002.gguf", .size = shard2.len });

    var merged = try mergeDownloadedSplitGgufShards(allocator, io, dest_dir, &to_download, &receipts);
    defer {
        for (merged.items) |artifact| {
            allocator.free(artifact.name);
            allocator.free(artifact.sha256);
        }
        merged.deinit(allocator);
    }

    try std.testing.expectEqual(@as(usize, 1), to_download.items.len);
    try std.testing.expectEqualStrings("model-Q4_K_M.gguf", to_download.items[0].name);
    try std.testing.expectEqual(@as(usize, 1), receipts.items.len);
    try std.testing.expectEqualStrings("model-Q4_K_M.gguf", receipts.items[0].path);

    // The shards are gone; only the merged file remains at the final name.
    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, "model-Q4_K_M-00001-of-00002.gguf", .{}));
    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, "model-Q4_K_M-00002-of-00002.gguf", .{}));
    try std.testing.expect((try tmp.dir.statFile(io, "model-Q4_K_M.gguf", .{})).kind == .file);
}

test "pull leaves every shard in place and the receipt untouched when a split GGUF checkpoint fails to merge" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const dest_dir = path_buf[0..try tmp.dir.realPath(io, &path_buf)];

    const tensor_a = [_]f32{1.0};
    const shard1 = try buildGgufShardBytesForTest(allocator, &.{
        .{ .key = "general.architecture", .value = .{ .string = "qwen4exp" } },
        .{ .key = "split.count", .value = .{ .u32 = 2 } },
        .{ .key = "split.tensors.count", .value = .{ .u32 = 99 } }, // disagrees with the shards
    }, &.{});
    defer allocator.free(shard1);
    const shard2 = try buildGgufShardBytesForTest(allocator, &.{}, &.{
        .{ .name = "blk.0", .data = &tensor_a },
    });
    defer allocator.free(shard2);

    try tmp.dir.writeFile(io, .{ .sub_path = "broken-00001-of-00002.gguf", .data = shard1 });
    try tmp.dir.writeFile(io, .{ .sub_path = "broken-00002-of-00002.gguf", .data = shard2 });

    var to_download = std.ArrayListUnmanaged(HubFile).empty;
    defer to_download.deinit(allocator);
    try to_download.append(allocator, .{ .name = "broken-00001-of-00002.gguf", .size = shard1.len });
    try to_download.append(allocator, .{ .name = "broken-00002-of-00002.gguf", .size = shard2.len });

    var receipts = std.ArrayListUnmanaged(ManagedArtifactReceipt).empty;
    defer receipts.deinit(allocator);
    try receipts.append(allocator, .{ .path = "broken-00001-of-00002.gguf", .size = shard1.len });
    try receipts.append(allocator, .{ .path = "broken-00002-of-00002.gguf", .size = shard2.len });

    try std.testing.expectError(
        error.TensorCountMismatch,
        mergeDownloadedSplitGgufShards(allocator, io, dest_dir, &to_download, &receipts),
    );

    try std.testing.expect((try tmp.dir.statFile(io, "broken-00001-of-00002.gguf", .{})).kind == .file);
    try std.testing.expect((try tmp.dir.statFile(io, "broken-00002-of-00002.gguf", .{})).kind == .file);
    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, "broken.gguf", .{}));
    try std.testing.expectEqual(@as(usize, 2), to_download.items.len);
    try std.testing.expectEqual(@as(usize, 2), receipts.items.len);
}

test "gguf selection keeps clipclap clip and clap pair together" {
    const allocator = std.testing.allocator;

    const files = [_]HubFile{
        .{ .name = "clipclap-clip.Q4_K_M.gguf" },
        .{ .name = "clipclap-clap.Q4_K_M.gguf" },
        .{ .name = "clipclap-clip.Q4_K.gguf" },
        .{ .name = "clipclap-clap.Q4_K.gguf" },
        .{ .name = "clipclap-clip.Q8_0.gguf" },
        .{ .name = "clipclap-clap.Q8_0.gguf" },
    };

    var to_download = std.ArrayListUnmanaged(HubFile).empty;
    defer to_download.deinit(allocator);

    try std.testing.expect(try appendBestClipclapGgufPair(allocator, &to_download, &files, "Q4_K"));

    try std.testing.expectEqual(@as(usize, 2), to_download.items.len);
    try std.testing.expectEqualStrings("clipclap-clip.Q4_K.gguf", to_download.items[0].name);
    try std.testing.expectEqualStrings("clipclap-clap.Q4_K.gguf", to_download.items[1].name);
}

test "payload support summary distinguishes framework-only repos" {
    const files = [_]HubFile{
        .{ .name = "config.json" },
        .{ .name = "pytorch_model.bin" },
        .{ .name = "tf_model.h5" },
        .{ .name = "flax_model.msgpack" },
    };

    const summary = summarizePayloadSupport(&files);
    try std.testing.expect(!summary.hasCompatiblePayload());
    try std.testing.expect(summary.has_framework_weights);
    try std.testing.expect(!summary.has_onnx);
    try std.testing.expect(!summary.has_safetensors);
    try std.testing.expect(!summary.has_gguf);
}

test "no model files advice recommends blessed clipclap ref for openai clip" {
    const files = [_]HubFile{
        .{ .name = "config.json" },
        .{ .name = "pytorch_model.bin" },
    };

    const advice = try noModelFilesAdviceAlloc(
        std.testing.allocator,
        "openai",
        "clip-vit-base-patch32",
        "hybrid",
        &files,
    );
    defer std.testing.allocator.free(advice);

    try std.testing.expect(std.mem.indexOf(u8, advice, "openai/clip-vit-base-patch32:hybrid") != null);
    try std.testing.expect(std.mem.indexOf(u8, advice, "framework weights only") != null);
    try std.testing.expect(std.mem.indexOf(u8, advice, "antflydb/clipclap:gguf:Q4_K") != null);
    try std.testing.expect(std.mem.indexOf(u8, advice, "Xenova/clip-vit-base-patch32:hybrid") != null);
}

test "gguf clipclap selection does not mix quantized pairs" {
    const allocator = std.testing.allocator;

    const files = [_]HubFile{
        .{ .name = "clipclap-clip.Q4_K.gguf" },
        .{ .name = "clipclap-clap.Q4_K_M.gguf" },
        .{ .name = "clipclap-clip.Q8_0.gguf" },
        .{ .name = "clipclap-clap.Q8_0.gguf" },
    };

    var to_download = std.ArrayListUnmanaged(HubFile).empty;
    defer to_download.deinit(allocator);

    try std.testing.expect(!try appendBestClipclapGgufPair(allocator, &to_download, &files, "Q4_K"));
    try std.testing.expectEqual(@as(usize, 0), to_download.items.len);
}

test "gguf clipclap partial pair does not fall back to generic single file" {
    const allocator = std.testing.allocator;

    const files = [_]HubFile{
        .{ .name = "clipclap-clip.Q4_K.gguf" },
        .{ .name = "unrelated.Q4_K.gguf" },
    };

    var to_download = std.ArrayListUnmanaged(HubFile).empty;
    defer to_download.deinit(allocator);

    try std.testing.expect(!try appendBestRequestedGgufPayload(allocator, &to_download, &files, "Q4_K", .auto));
    try std.testing.expectEqual(@as(usize, 0), to_download.items.len);
}

test "gguf selection keeps gliner encoder and head together" {
    const allocator = std.testing.allocator;

    const files = [_]HubFile{
        .{ .name = "encoder.gguf" },
        .{ .name = "gliner_head.gguf" },
        .{ .name = "unrelated-Q4_K_M.gguf" },
    };

    var to_download = std.ArrayListUnmanaged(HubFile).empty;
    defer to_download.deinit(allocator);

    try std.testing.expect(try appendBestRequestedGgufPayload(allocator, &to_download, &files, null, .auto));

    try std.testing.expectEqual(@as(usize, 2), to_download.items.len);
    try std.testing.expectEqualStrings("encoder.gguf", to_download.items[0].name);
    try std.testing.expectEqualStrings("gliner_head.gguf", to_download.items[1].name);
}

test "declared GLiNER split bundle selects mixed precision components" {
    const a = std.testing.allocator;
    const files = [_]HubFile{
        .{ .name = "gliner2-encoder.Q8_0.gguf" },
        .{ .name = "gliner_head.gguf" },
        .{ .name = "unrelated.Q4_K.gguf" },
    };
    const descriptor =
        \\{"family":"gliner2_split_bundle/v1","encoder":"gliner2-encoder.Q8_0.gguf","head":"gliner_head.gguf"}
    ;
    for ([_]?[]const u8{ null, "Q8_0" }) |quant| {
        var selected: std.ArrayListUnmanaged(HubFile) = .empty;
        defer selected.deinit(a);
        try std.testing.expect((try appendDeclaredGlinerBundle(a, &selected, &files, descriptor, quant)).?);
        try std.testing.expectEqual(@as(usize, 2), selected.items.len);
        try std.testing.expectEqualStrings(files[0].name, selected.items[0].name);
        try std.testing.expectEqualStrings(files[1].name, selected.items[1].name);
    }
    var selected: std.ArrayListUnmanaged(HubFile) = .empty;
    defer selected.deinit(a);
    try std.testing.expect(!(try appendDeclaredGlinerBundle(a, &selected, &files, descriptor, "Q4_K")).?);
    try std.testing.expectEqual(@as(usize, 0), selected.items.len);
    try std.testing.expectError(error.MissingModelArtifact, appendDeclaredGlinerBundle(a, &selected, files[0..1], descriptor, null));
    try std.testing.expectEqual(@as(usize, 0), selected.items.len);
    try std.testing.expect((try appendDeclaredGlinerBundle(a, &selected, &files, "{\"family\":\"other/v1\"}", null)) == null);
}

test "declared GLiNER split bundle rejects unsafe and malformed references" {
    const a = std.testing.allocator;
    var selected: std.ArrayListUnmanaged(HubFile) = .empty;
    defer selected.deinit(a);
    for ([_][]const u8{
        "{\"family\":\"gliner2_split_bundle/v1\"}",
        "{\"family\":\"gliner2_split_bundle/v1\",\"encoder\":\"../encoder.gguf\",\"head\":\"head.gguf\"}",
        "{\"family\":\"gliner2_split_bundle/v1\",\"encoder\":\"/encoder.gguf\",\"head\":\"head.gguf\"}",
        "{\"family\":\"gliner2_split_bundle/v1\",\"encoder\":\"encoder.gguf\",\"head\":\"encoder.gguf\"}",
    }) |descriptor| {
        try std.testing.expectError(error.InvalidInferenceBundle, appendDeclaredGlinerBundle(a, &selected, &.{}, descriptor, null));
        try std.testing.expectEqual(@as(usize, 0), selected.items.len);
    }
}

test "gguf gliner partial bundle does not fall back to generic single file" {
    const allocator = std.testing.allocator;

    const files = [_]HubFile{
        .{ .name = "encoder.gguf" },
        .{ .name = "unrelated-Q4_K_M.gguf" },
    };

    var to_download = std.ArrayListUnmanaged(HubFile).empty;
    defer to_download.deinit(allocator);

    try std.testing.expect(!try appendBestRequestedGgufPayload(allocator, &to_download, &files, null, .auto));
    try std.testing.expectEqual(@as(usize, 0), to_download.items.len);
}

test "gguf selection keeps canonical gliner quantized pairs together" {
    const allocator = std.testing.allocator;

    const files = [_]HubFile{
        .{ .name = "gliner2-encoder.Q8_0.gguf" },
        .{ .name = "gliner2-head.Q8_0.gguf" },
        .{ .name = "gliner2-encoder.Q4_K.gguf" },
        .{ .name = "gliner2-head.Q4_K.gguf" },
    };

    var to_download = std.ArrayListUnmanaged(HubFile).empty;
    defer to_download.deinit(allocator);

    try std.testing.expect(try appendBestRequestedGgufPayload(allocator, &to_download, &files, "Q4_K", .auto));

    try std.testing.expectEqual(@as(usize, 2), to_download.items.len);
    try std.testing.expectEqualStrings("gliner2-encoder.Q4_K.gguf", to_download.items[0].name);
    try std.testing.expectEqualStrings("gliner2-head.Q4_K.gguf", to_download.items[1].name);
}

test "always-download files pull the GLiNER2.5 boundary encoder config sidecar" {
    const allocator = std.testing.allocator;

    var found_in_table = false;
    for (&always_files) |candidate| {
        if (std.mem.eql(u8, candidate, "encoder_config/config.json")) found_in_table = true;
    }
    try std.testing.expect(found_in_table);

    // Mirror the always-download selection loop in downloadModel: a boundary
    // repo's nested encoder_config/config.json must be selected alongside the
    // top-level config.json, or manifest parsing later fails with
    // error.MissingGlinerBoundaryEncoderConfig.
    const files = [_]HubFile{
        .{ .name = "config.json" },
        .{ .name = "encoder_config/config.json" },
        .{ .name = "tokenizer.json" },
        .{ .name = "model.safetensors" },
    };

    var to_download = std.ArrayListUnmanaged(HubFile).empty;
    defer to_download.deinit(allocator);

    for (&always_files) |candidate| {
        for (files) |f| {
            if (std.mem.eql(u8, f.name, candidate)) {
                try to_download.append(allocator, f);
                break;
            }
        }
    }

    var selected = false;
    for (to_download.items) |f| {
        if (std.mem.eql(u8, f.name, "encoder_config/config.json")) selected = true;
    }
    try std.testing.expect(selected);
}

test "projector-only selection finds mmproj gguf" {
    const allocator = std.testing.allocator;

    const files = [_]HubFile{
        .{ .name = "gemma-4-e2b-it-Q4_K_M.gguf" },
        .{ .name = "nested/mmproj-gemma-4-e2b-it-q8_0.gguf" },
        .{ .name = "mmproj-gemma-4-e2b-it-f16.gguf" },
    };

    var to_download = std.ArrayListUnmanaged(HubFile).empty;
    defer to_download.deinit(allocator);

    try std.testing.expect(try appendBestGgufProjectorFile(allocator, &to_download, &files));

    try std.testing.expectEqual(@as(usize, 1), to_download.items.len);
    try std.testing.expectEqualStrings("nested/mmproj-gemma-4-e2b-it-q8_0.gguf", to_download.items[0].name);
}

test "automatic projector selection prefers q8 while dense remains explicit" {
    const allocator = std.testing.allocator;
    const files = [_]HubFile{
        .{ .name = "mmproj-gemma-4-E2B-it-BF16.gguf", .size = 928 * 1024 * 1024 },
        .{ .name = "mmproj-gemma-4-E2B-it-Q8_0.gguf", .size = 480 * 1024 * 1024 },
    };

    var automatic = std.ArrayListUnmanaged(HubFile).empty;
    defer automatic.deinit(allocator);
    try std.testing.expect(try appendSelectedGgufProjectorFile(allocator, &automatic, &files, .auto));
    try std.testing.expectEqualStrings("mmproj-gemma-4-E2B-it-Q8_0.gguf", automatic.items[0].name);

    var explicit = std.ArrayListUnmanaged(HubFile).empty;
    defer explicit.deinit(allocator);
    try std.testing.expect(try appendSelectedGgufProjectorFile(allocator, &explicit, &files, .{ .match = "BF16" }));
    try std.testing.expectEqualStrings("mmproj-gemma-4-E2B-it-BF16.gguf", explicit.items[0].name);
}

test "gguf selection honors requested projector suffix" {
    const allocator = std.testing.allocator;

    const files = [_]HubFile{
        .{ .name = "gemma-4-E4B-it-Q4_K_M.gguf" },
        .{ .name = "mmproj-gemma-4-E4B-it-bf16.gguf" },
        .{ .name = "mmproj-gemma-4-E4B-it-Q8_0.gguf" },
    };

    var to_download = std.ArrayListUnmanaged(HubFile).empty;
    defer to_download.deinit(allocator);

    try std.testing.expect(try appendBestRequestedGgufPayload(allocator, &to_download, &files, "Q4_K_M", .{ .match = "Q8_0" }));

    try std.testing.expectEqual(@as(usize, 2), to_download.items.len);
    try std.testing.expectEqualStrings("gemma-4-E4B-it-Q4_K_M.gguf", to_download.items[0].name);
    try std.testing.expectEqualStrings("mmproj-gemma-4-E4B-it-Q8_0.gguf", to_download.items[1].name);
}

test "gguf selection can skip projector sidecar" {
    const allocator = std.testing.allocator;

    const files = [_]HubFile{
        .{ .name = "gemma-4-E4B-it-Q4_K_M.gguf" },
        .{ .name = "mmproj-gemma-4-E4B-it-bf16.gguf" },
    };

    var to_download = std.ArrayListUnmanaged(HubFile).empty;
    defer to_download.deinit(allocator);

    try std.testing.expect(try appendBestRequestedGgufPayload(allocator, &to_download, &files, "Q4_K_M", .none));

    try std.testing.expectEqual(@as(usize, 1), to_download.items.len);
    try std.testing.expectEqualStrings("gemma-4-E4B-it-Q4_K_M.gguf", to_download.items[0].name);
}

test "safetensors selection defers shard names to the index" {
    const allocator = std.testing.allocator;
    const files = [_]HubFile{
        .{ .name = "model.safetensors" },
        .{ .name = "model.safetensors.index.json" },
        .{ .name = "custom.safetensors" },
        .{ .name = "model-00001-of-00001.safetensors" },
    };
    var selected: std.ArrayListUnmanaged(HubFile) = .empty;
    defer selected.deinit(allocator);
    try std.testing.expect(try appendPreferredSafetensorsPayload(allocator, &selected, &files));
    try std.testing.expectEqual(@as(usize, 1), selected.items.len);
    try std.testing.expectEqualStrings("model.safetensors.index.json", selected.items[0].name);
}

test "adapter artifact selection includes jina task adapter sidecars" {
    const allocator = std.testing.allocator;

    const files = [_]HubFile{
        .{ .name = "config.json" },
        .{ .name = "adapters/retrieval/adapter_config.json" },
        .{ .name = "adapters/retrieval/adapter_model.safetensors" },
        .{ .name = "adapters/retrieval/README.md" },
        .{ .name = "model.safetensors" },
    };

    var to_download = std.ArrayListUnmanaged(HubFile).empty;
    defer to_download.deinit(allocator);

    const count = try appendAdapterArtifacts(allocator, &to_download, &files);

    try std.testing.expectEqual(@as(usize, 2), count);
    try std.testing.expectEqual(@as(usize, 2), to_download.items.len);
    try std.testing.expectEqualStrings("adapters/retrieval/adapter_config.json", to_download.items[0].name);
    try std.testing.expectEqualStrings("adapters/retrieval/adapter_model.safetensors", to_download.items[1].name);
}

test "verify file sha256 matches expected digest" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.writeFile(std.testing.io, .{
        .sub_path = "payload.bin",
        .data = "hello world",
    });

    try verifyFileSha256(tmp.dir, std.testing.io, "payload.bin", "b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9");
}

test "completed artifact cache reuses only digest-verified files" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.writeFile(std.testing.io, .{
        .sub_path = "payload.bin",
        .data = "hello world",
    });

    const matching = "b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9";
    const mismatched = "0000000000000000000000000000000000000000000000000000000000000000";
    try std.testing.expect(try existingFinalFileSatisfies(tmp.dir, std.testing.io, "payload.bin", matching, null, 1024));
    try std.testing.expect(!(try existingFinalFileSatisfies(tmp.dir, std.testing.io, "payload.bin", mismatched, null, 1024)));
    try std.testing.expect(!(try existingFinalFileSatisfies(tmp.dir, std.testing.io, "payload.bin", null, null, 1024)));
}

test "completed artifact cache reuses Git blob verified files" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.writeFile(std.testing.io, .{
        .sub_path = "payload.bin",
        .data = "hello world",
    });

    const matching = "95d09f2b10159347eece71399a7e2e907ea3df4f";
    const mismatched = "0000000000000000000000000000000000000000";
    try std.testing.expect(try existingFinalFileSatisfies(tmp.dir, std.testing.io, "payload.bin", null, matching, 1024));
    try std.testing.expect(!(try existingFinalFileSatisfies(tmp.dir, std.testing.io, "payload.bin", null, mismatched, 1024)));
}

test "hub blob metadata records sha256 identities for cache reuse" {
    const allocator = std.testing.allocator;
    const digest = "b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9";
    const body =
        "{\"siblings\":[" ++
        "{\"rfilename\":\"model.safetensors\",\"size\":11,\"blobId\":\"0123456789abcdef0123456789abcdef01234567\",\"lfs\":{\"size\":795300000,\"sha256\":\"" ++ digest ++ "\"}}," ++
        "{\"rfilename\":\"legacy.bin\",\"lfs\":{\"oid\":\"" ++ digest ++ "\"}}," ++
        "{\"rfilename\":\"config.json\",\"size\":42,\"blobId\":\"abcdef0123456789abcdef0123456789abcdef01\"}]}";

    const files = try parseHubFiles(allocator, body);
    defer {
        for (files) |file| {
            allocator.free(file.name);
            if (file.sha256) |sum| allocator.free(sum);
            if (file.git_blob_sha1) |sum| allocator.free(sum);
        }
        allocator.free(files);
    }

    try std.testing.expectEqual(@as(usize, 3), files.len);
    try std.testing.expectEqual(@as(?u64, 795300000), files[0].size);
    try std.testing.expectEqualStrings(digest, files[0].sha256.?);
    try std.testing.expectEqualStrings(digest, files[1].sha256.?);
    try std.testing.expectEqualStrings("abcdef0123456789abcdef0123456789abcdef01", files[2].git_blob_sha1.?);
}

test "hub model metadata request opts into blob identities" {
    const url = try modelInfoUrlAlloc(std.testing.allocator, "https://huggingface.co", "antflydb", "gliner2-base-v1", "main");
    defer std.testing.allocator.free(url);
    try std.testing.expectEqualStrings(
        "https://huggingface.co/api/models/antflydb/gliner2-base-v1?blobs=true",
        url,
    );
}

test "immutable Hub revision qualifies metadata and artifact URLs" {
    const allocator = std.testing.allocator;
    const revision = "84790c1a606f60d06c6932e4ecdd174b466d84ac";
    const metadata_url = try modelInfoUrlAlloc(allocator, "https://huggingface.co", "BAAI", "bge-m3", revision);
    defer allocator.free(metadata_url);
    try std.testing.expectEqualStrings(
        "https://huggingface.co/api/models/BAAI/bge-m3/revision/84790c1a606f60d06c6932e4ecdd174b466d84ac?blobs=true",
        metadata_url,
    );

    const artifact_url = try modelFileUrlAlloc(allocator, .{ .revision = revision }, "BAAI", "bge-m3", "model.safetensors");
    defer allocator.free(artifact_url);
    try std.testing.expectEqualStrings(
        "https://huggingface.co/BAAI/bge-m3/resolve/84790c1a606f60d06c6932e4ecdd174b466d84ac/model.safetensors",
        artifact_url,
    );
}

test "revision-qualified variants accept branches tags and immutable commits" {
    const revision = "84790c1a606f60d06c6932e4ecdd174b466d84ac";
    const pinned = try parseVariantRevision("safetensors@" ++ revision);
    try std.testing.expectEqualStrings("safetensors", pinned.variant);
    try std.testing.expectEqualStrings(revision, pinned.revision.?);

    const unpinned = try parseVariantRevision("gguf:Q4_K_M");
    try std.testing.expectEqualStrings("gguf:Q4_K_M", unpinned.variant);
    try std.testing.expect(unpinned.revision == null);

    try std.testing.expectEqualStrings("main", (try parseVariantRevision("safetensors@main")).revision.?);
    try std.testing.expectEqualStrings("feature/export", (try parseVariantRevision("onnx@feature/export")).revision.?);
    try std.testing.expectEqualStrings("auto", (try parseVariantRevision("@v1.0")).variant);
    const url = try modelInfoUrlAlloc(std.testing.allocator, "https://huggingface.co", "owner", "name", "feature/export");
    defer std.testing.allocator.free(url);
    try std.testing.expect(std.mem.indexOf(u8, url, "feature%2Fexport") != null);
    try std.testing.expectError(error.InvalidHubRevision, parseVariantRevision("safetensors@../../main"));
    try std.testing.expectError(error.InvalidHubRevision, parseVariantRevision("safetensors@"));

    const effective = try downloadConfigForVariant(.{}, pinned);
    try std.testing.expectEqualStrings(revision, effective.revision);
    try std.testing.expectEqualStrings(revision, (try downloadConfigForVariant(.{ .revision = revision }, unpinned)).revision);
    try std.testing.expectError(
        error.InvalidHubRevision,
        downloadConfigForVariant(.{ .revision = "0123456789abcdef0123456789abcdef01234567" }, pinned),
    );
}

test "hub blob metadata rejects malformed digests without losing file metadata" {
    const allocator = std.testing.allocator;
    const body =
        "{\"siblings\":[{\"rfilename\":\"config.json\",\"size\":42," ++
        "\"lfs\":{\"sha256\":\"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx\"}}]}";

    const files = try parseHubFiles(allocator, body);
    defer {
        for (files) |file| {
            allocator.free(file.name);
            if (file.sha256) |sum| allocator.free(sum);
            if (file.git_blob_sha1) |sum| allocator.free(sum);
        }
        allocator.free(files);
    }

    try std.testing.expectEqual(@as(usize, 1), files.len);
    try std.testing.expectEqual(@as(?u64, 42), files[0].size);
    try std.testing.expect(files[0].sha256 == null);
}

const python_download_server_script =
    "import pathlib\n" ++
    "import socketserver\n" ++
    "import sys\n" ++
    "from http.server import BaseHTTPRequestHandler\n" ++
    "\n" ++
    "port = int(sys.argv[1])\n" ++
    "mode = sys.argv[2]\n" ++
    "payload = pathlib.Path(sys.argv[3]).read_bytes()\n" ++
    "log_path = pathlib.Path(sys.argv[4])\n" ++
    "\n" ++
    "class Handler(BaseHTTPRequestHandler):\n" ++
    "    protocol_version = 'HTTP/1.1'\n" ++
    "    def do_GET(self):\n" ++
    "        rng = self.headers.get('Range')\n" ++
    "        with log_path.open('ab') as f:\n" ++
    "            f.write(((rng or '-') + '\\n').encode())\n" ++
    "        if mode == 'drop-once' and not rng:\n" ++
    "            body = payload[:max(1, len(payload) // 2)]\n" ++
    "            self.send_response(200)\n" ++
    "            self.send_header('Content-Length', str(len(payload)))\n" ++
    "            self.send_header('Connection', 'close')\n" ++
    "            self.end_headers()\n" ++
    "            self.wfile.write(body)\n" ++
    "            self.wfile.flush()\n" ++
    "            self.connection.close()\n" ++
    "            return\n" ++
    "        if mode in ('resume', 'drop-once') and rng and rng.startswith('bytes='):\n" ++
    "            start = int(rng[6:].split('-', 1)[0])\n" ++
    "            body = payload[start:]\n" ++
    "            self.send_response(206)\n" ++
    "            self.send_header('Content-Length', str(len(body)))\n" ++
    "            self.send_header('Content-Range', f'bytes {start}-{len(payload)-1}/{len(payload)}')\n" ++
    "            self.send_header('Connection', 'close')\n" ++
    "            self.end_headers()\n" ++
    "            self.wfile.write(body)\n" ++
    "            return\n" ++
    "        if mode == 'range-error' and rng and rng.startswith('bytes='):\n" ++
    "            body = b'range rejected'\n" ++
    "            self.send_response(416)\n" ++
    "            self.send_header('Content-Length', str(len(body)))\n" ++
    "            self.send_header('Connection', 'close')\n" ++
    "            self.end_headers()\n" ++
    "            self.wfile.write(body)\n" ++
    "            return\n" ++
    "        if mode == 'wrong-range' and rng and rng.startswith('bytes='):\n" ++
    "            start = int(rng[6:].split('-', 1)[0])\n" ++
    "            body = payload[start:]\n" ++
    "            self.send_response(206)\n" ++
    "            self.send_header('Content-Length', str(len(body)))\n" ++
    "            self.send_header('Content-Range', f'bytes 0-{len(body)-1}/{len(payload)}')\n" ++
    "            self.send_header('Connection', 'close')\n" ++
    "            self.end_headers()\n" ++
    "            self.wfile.write(body)\n" ++
    "            return\n" ++
    "        self.send_response(200)\n" ++
    "        self.send_header('Content-Length', str(len(payload)))\n" ++
    "        self.send_header('Connection', 'close')\n" ++
    "        self.end_headers()\n" ++
    "        self.wfile.write(payload)\n" ++
    "    def log_message(self, fmt, *args):\n" ++
    "        pass\n" ++
    "\n" ++
    "class ReuseTCPServer(socketserver.TCPServer):\n" ++
    "    allow_reuse_address = True\n" ++
    "\n" ++
    "with ReuseTCPServer(('127.0.0.1', port), Handler) as httpd:\n" ++
    "    httpd.serve_forever()\n";

fn reserveEphemeralPort(io: std.Io) !u16 {
    const listen_addr = httpx.socket.Address{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = 0 } };
    var listener = try httpx.TcpListener.init(listen_addr, io);
    defer listener.deinit();
    return listener.getLocalAddress().ip4.port;
}

fn testTmpPath(allocator: std.mem.Allocator, tmp: anytype, tail: []const u8) ![]u8 {
    return std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], tail });
}

test "streaming model downloads use a finite disk-oriented response limit" {
    const response_limit = try downloadResponseLimit(.{ .max_artifact_bytes = 1024 });
    try std.testing.expectEqual(@as(usize, 17 * 1024), response_limit);
    try std.testing.expectEqual(
        response_limit,
        downloadClientConfig(response_limit).max_response_size,
    );
    try std.testing.expectError(
        error.InvalidDownloadSizeLimit,
        downloadResponseLimit(.{ .max_artifact_bytes = 0 }),
    );
    try std.testing.expectError(
        error.InvalidDownloadSizeLimit,
        downloadResponseLimit(.{ .max_artifact_bytes = std.math.maxInt(u64) }),
    );
}

test "aggregate model budget uses checked arithmetic" {
    try std.testing.expectEqual(
        @as(u64, 7),
        try addKnownModelBytes(3, 4, 7),
    );
    try std.testing.expectError(
        error.ModelSizeLimitExceeded,
        addKnownModelBytes(3, 5, 7),
    );
    try std.testing.expectError(
        error.ModelSizeLimitExceeded,
        addKnownModelBytes(std.math.maxInt(u64), 1, std.math.maxInt(u64)),
    );
    try std.testing.expectEqual(@as(u64, 3), try consumeModelBudget(7, 4));
    try std.testing.expectError(
        error.ModelSizeLimitExceeded,
        consumeModelBudget(7, 8),
    );
}

test "downloadFile rejects artifact paths outside the model root before network access" {
    try std.testing.expectError(
        error.InvalidModelArtifactPath,
        downloadFile(
            std.testing.allocator,
            std.testing.io,
            "owner",
            "model",
            "../escape.gguf",
            "unused",
            .{ .base_url = "http://127.0.0.1:1" },
            .{},
            0,
            1,
            null,
            null,
            null,
        ),
    );
}

test "downloadFile reuses a verified shared blob without network access" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const payload = "weights shared by two variants";
    var digest_bytes: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(payload, &digest_bytes, .{});
    const digest = std.fmt.bytesToHex(digest_bytes, .lower);

    const store = try testTmpPath(allocator, tmp, "models/.antfly-blobs");
    defer allocator.free(store);
    const seed = try testTmpPath(allocator, tmp, "models/acme/first/model.gguf");
    defer allocator.free(seed);
    try std.Io.Dir.cwd().createDirPath(io, std.fs.path.dirname(seed).?);
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = seed, .data = payload });
    try blob_store.adopt(allocator, io, store, &digest, seed);
    const blob = try blob_store.blobPathAlloc(allocator, store, &digest);
    defer allocator.free(blob);
    // Only cloning filesystems populate the store.
    std.Io.Dir.cwd().access(io, blob, .{}) catch return error.SkipZigTest;

    const staging = try testTmpPath(allocator, tmp, "models/acme/.second.antfly-download-staging");
    defer allocator.free(staging);
    try tmp.dir.createDirPath(io, "models/acme/.second.antfly-download-staging/nested");
    const partial = "models/acme/.second.antfly-download-staging/nested/model.gguf.part";
    try tmp.dir.writeFile(io, .{ .sub_path = partial, .data = "partial" });
    // The Hub URL is unreachable: success proves the bytes came from the store.
    try std.testing.expectError(error.DownloadSizeLimitExceeded, downloadFile(
        allocator,
        io,
        "acme",
        "second",
        "nested/model.gguf",
        staging,
        .{ .base_url = "http://127.0.0.1:1", .blob_store_dir = store, .max_artifact_bytes = payload.len - 1 },
        .{},
        0,
        1,
        payload.len,
        &digest,
        null,
    ));
    const cached = try downloadFile(
        allocator,
        io,
        "acme",
        "second",
        "nested/model.gguf",
        staging,
        .{ .base_url = "http://127.0.0.1:1", .blob_store_dir = store },
        .{},
        0,
        1,
        payload.len,
        &digest,
        null,
    );
    try std.testing.expect(cached);
    try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, partial, .{}));
    const staged = try testTmpPath(allocator, tmp, "models/acme/.second.antfly-download-staging/nested/model.gguf");
    defer allocator.free(staged);
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io, staged, allocator, .limited(1024));
    defer allocator.free(bytes);
    try std.testing.expectEqualStrings(payload, bytes);
    // An independent inode: the first installation's identity is untouched.
    const seed_stat = try std.Io.Dir.cwd().statFile(io, seed, .{});
    const staged_stat = try std.Io.Dir.cwd().statFile(io, staged, .{});
    try std.testing.expect(seed_stat.inode != staged_stat.inode);
}

test "managed download publication keeps incomplete state fail closed" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const dest_dir = try testTmpPath(allocator, tmp, "managed");
    defer allocator.free(dest_dir);
    try std.Io.Dir.cwd().createDirPath(io, dest_dir);
    const complete_path = try managedPath(allocator, dest_dir, managed_download_complete_filename);
    defer allocator.free(complete_path);
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = complete_path, .data = "old" });

    try beginManagedDownload(allocator, io, dest_dir);
    try std.testing.expectEqual(
        ManagedDownloadState.incomplete,
        managedDownloadState(allocator, io, dest_dir),
    );
    const in_progress_path = try managedPath(allocator, dest_dir, managed_download_in_progress_filename);
    defer allocator.free(in_progress_path);
    try std.Io.Dir.cwd().access(io, in_progress_path, .{});
    try std.testing.expectError(
        error.FileNotFound,
        std.Io.Dir.cwd().openFile(io, complete_path, .{}),
    );

    const plan_path = try managedPath(allocator, dest_dir, managed_download_plan_filename);
    defer allocator.free(plan_path);
    const artifact_path = try std.fs.path.join(allocator, &.{ dest_dir, "model.onnx" });
    defer allocator.free(artifact_path);
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = artifact_path, .data = "payload" });
    try writeFileAtomically(
        allocator,
        io,
        plan_path,
        "{\"version\":1,\"artifacts\":[{\"path\":\"model.onnx\",\"size\":7}]}",
    );
    try completeManagedDownload(allocator, io, dest_dir);
    try std.testing.expectEqual(
        ManagedDownloadState.complete,
        managedDownloadState(allocator, io, dest_dir),
    );
    try std.Io.Dir.cwd().access(io, complete_path, .{});
    try std.testing.expectError(
        error.FileNotFound,
        std.Io.Dir.cwd().openFile(io, in_progress_path, .{}),
    );

    try std.Io.Dir.cwd().writeFile(io, .{
        .sub_path = complete_path,
        .data = "{\"version\":1,\"artifacts\":[{\"path\":\"config.json\",\"size\":2}]}",
    });
    const config_path = try std.fs.path.join(allocator, &.{ dest_dir, "config.json" });
    defer allocator.free(config_path);
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = config_path, .data = "{}" });
    try std.testing.expectEqual(
        ManagedDownloadState.incomplete,
        managedDownloadState(allocator, io, dest_dir),
    );
}

test "managed download receipt source identity is exact" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const dest_dir = try testTmpPath(allocator, tmp, "managed-source");
    defer allocator.free(dest_dir);
    try std.Io.Dir.cwd().createDirPath(io, dest_dir);
    const artifact_path = try std.fs.path.join(allocator, &.{ dest_dir, "model.gguf" });
    defer allocator.free(artifact_path);
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = artifact_path, .data = "payload" });
    const complete_path = try managedPath(allocator, dest_dir, managed_download_complete_filename);
    defer allocator.free(complete_path);
    try std.Io.Dir.cwd().writeFile(io, .{
        .sub_path = complete_path,
        .data =
        \\{"version":2,"source":{"owner":"owner","name":"model","variant":"gguf:Q4_K_M"},"artifacts":[{"path":"model.gguf","size":7}]}
        ,
    });

    try std.testing.expect(managedDownloadMatchesSource(allocator, io, dest_dir, "owner", "model", "gguf:Q4_K_M"));
    try std.testing.expect(!managedDownloadMatchesSource(allocator, io, dest_dir, "owner", "model", "gguf:Q8_0"));
}

test "Qwen3-VL managed bundle descriptor is receipted with exact source identity" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const dest_dir = try testTmpPath(allocator, tmp, "qwen3vl-bundle-descriptor");
    defer allocator.free(dest_dir);
    try beginManagedDownload(allocator, io, dest_dir);
    const bundle = &qwen3vl_catalog.generation_bundles[0];
    const descriptor = try qwen3vl_catalog.generationBundleManifestAlloc(allocator, bundle);
    defer allocator.free(descriptor);
    const decoder_path = try managedPath(allocator, dest_dir, bundle.decoder.path);
    defer allocator.free(decoder_path);
    const projector_path = try managedPath(allocator, dest_dir, bundle.projector.path);
    defer allocator.free(projector_path);
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = decoder_path, .data = "payload" });
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = projector_path, .data = "payload" });
    const cached_artifacts = [_]qwen3vl_catalog.Artifact{
        .{
            .repo = bundle.decoder.repo,
            .revision = bundle.decoder.revision,
            .path = bundle.decoder.path,
            .size = 7,
            .sha256 = "239f59ed55e737c77147cf55ad0c1b030b6d7ee748a7426952f9b852d5a935e5",
        },
        .{
            .repo = bundle.projector.repo,
            .revision = bundle.projector.revision,
            .path = bundle.projector.path,
            .size = 7,
            .sha256 = "239f59ed55e737c77147cf55ad0c1b030b6d7ee748a7426952f9b852d5a935e5",
        },
    };
    try downloadPinnedQwenBundleArtifacts(
        allocator,
        io,
        "Qwen",
        "Qwen3-VL-2B-Instruct-GGUF",
        qwen3vl_catalog.generation_bundle_variant,
        &cached_artifacts,
        descriptor,
        dest_dir,
        .{},
        .{},
    );

    var plan = try managed_receipt.loadValidatedPlan(allocator, io, dest_dir);
    defer plan.deinit();
    const source = plan.parsed.value.source orelse return error.TestExpectedManagedSource;
    try std.testing.expectEqualStrings("Qwen", source.owner);
    try std.testing.expectEqualStrings("Qwen3-VL-2B-Instruct-GGUF", source.name);
    try std.testing.expectEqualStrings(qwen3vl_catalog.generation_bundle_variant, source.variant);
    const descriptor_receipt = plan.find("antfly_inference_bundle.json") orelse
        return error.TestExpectedBundleDescriptor;
    try std.testing.expectEqual(@as(u64, @intCast(descriptor.len)), descriptor_receipt.size);

    const descriptor_path = try managedPath(allocator, dest_dir, "antfly_inference_bundle.json");
    defer allocator.free(descriptor_path);
    const saved_descriptor = try std.Io.Dir.cwd().readFileAlloc(io, descriptor_path, allocator, .limited(4096));
    defer allocator.free(saved_descriptor);
    try std.testing.expectEqualStrings(descriptor, saved_descriptor);
}

test "managed staging artifact replacement updates the publication receipt" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const dest_dir = try testTmpPath(allocator, tmp, "managed-update");
    defer allocator.free(dest_dir);
    try beginManagedDownload(allocator, io, dest_dir);
    const decoder_path = try managedPath(allocator, dest_dir, "model.gguf");
    defer allocator.free(decoder_path);
    try writeFileAtomically(allocator, io, decoder_path, "decoder");
    const plan_path = try managedPath(allocator, dest_dir, managed_download_plan_filename);
    defer allocator.free(plan_path);
    try writeFileAtomically(
        allocator,
        io,
        plan_path,
        "{\"version\":2,\"source\":{\"owner\":\"owner\",\"name\":\"model\",\"variant\":\"gguf:Q4_K_M\"},\"artifacts\":[{\"path\":\"model.gguf\",\"size\":7}]}",
    );

    const manifest_json = "{\"type\":\"generator\"}";
    try writeManagedArtifactAndUpdatePlan(
        allocator,
        io,
        dest_dir,
        "model_manifest.json",
        manifest_json,
    );
    var plan = try managed_receipt.loadValidatedPlan(allocator, io, dest_dir);
    defer plan.deinit();
    const manifest_artifact = plan.find("model_manifest.json") orelse
        return error.TestExpectedManifestArtifact;
    try std.testing.expectEqual(@as(u64, manifest_json.len), manifest_artifact.size);
    try std.testing.expectEqual(@as(u32, 2), plan.parsed.value.version);
    try std.testing.expectEqualStrings("gguf:Q4_K_M", plan.parsed.value.source.?.variant);

    try completeManagedDownload(allocator, io, dest_dir);
    try std.testing.expectEqual(ManagedDownloadState.complete, managedDownloadState(allocator, io, dest_dir));
    try std.testing.expect(managedDownloadMatchesSource(allocator, io, dest_dir, "owner", "model", "gguf:Q4_K_M"));
}

// Make contention deterministic in publication tests: a writer that would
// block returns cancellation, allowing the test to inspect the untouched tree.
const NonblockingPublicationTestIo = struct {
    var original: @FieldType(std.Io.VTable, "fileTryLock") = undefined;
    fn lock(raw: ?*anyopaque, file: std.Io.File, mode: std.Io.File.Lock) std.Io.File.LockError!void {
        if (!try original(raw, file, mode)) return error.Canceled;
    }
    fn wrap(io: std.Io, table: *std.Io.VTable) std.Io {
        table.* = io.vtable.*;
        original = table.fileTryLock;
        table.fileLock = lock;
        return .{ .userdata = io.userdata, .vtable = table };
    }
};

test "managed model transaction reuses artifacts and publishes completed repair" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    const cwd = std.Io.Dir.cwd();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const dest_dir = try testTmpPath(allocator, tmp, "transactional-model");
    defer allocator.free(dest_dir);
    try cwd.createDirPath(io, dest_dir);
    const decoder_path = try std.fs.path.join(allocator, &.{ dest_dir, "model.gguf" });
    defer allocator.free(decoder_path);
    try cwd.writeFile(io, .{ .sub_path = decoder_path, .data = "decoder" });
    const complete_path = try managedPath(allocator, dest_dir, managed_download_complete_filename);
    defer allocator.free(complete_path);
    try cwd.writeFile(io, .{
        .sub_path = complete_path,
        .data = "{\"version\":1,\"artifacts\":[{\"path\":\"model.gguf\",\"size\":7}]}",
    });
    try std.testing.expectEqual(ManagedDownloadState.complete, managedDownloadState(allocator, io, dest_dir));

    var transaction = try ManagedModelTransaction.begin(allocator, io, dest_dir);
    defer transaction.deinit(io);
    const staged_decoder_path = try std.fs.path.join(allocator, &.{ transaction.staging, "model.gguf" });
    defer allocator.free(staged_decoder_path);
    var published_decoder = try cwd.openFile(io, decoder_path, .{});
    defer published_decoder.close(io);
    var staged_decoder = try cwd.openFile(io, staged_decoder_path, .{});
    defer staged_decoder.close(io);
    try std.testing.expectEqual((try published_decoder.stat(io)).inode, (try staged_decoder.stat(io)).inode);

    const projector_path = try std.fs.path.join(allocator, &.{ transaction.staging, "nested/mmproj-model-Q8_0.gguf" });
    defer allocator.free(projector_path);
    try cwd.createDirPath(io, std.fs.path.dirname(projector_path).?);
    try cwd.writeFile(io, .{ .sub_path = projector_path, .data = "projector" });
    const plan_path = try managedPath(allocator, transaction.staging, managed_download_plan_filename);
    defer allocator.free(plan_path);
    try writeFileAtomically(
        allocator,
        io,
        plan_path,
        "{\"version\":1,\"artifacts\":[{\"path\":\"model.gguf\",\"size\":7},{\"path\":\"nested/mmproj-model-Q8_0.gguf\",\"size\":9}]}",
    );
    try completeManagedDownload(allocator, io, transaction.staging);
    var reader_lease = try @import("publication_lease.zig").Lease.shared(allocator, io, dest_dir);
    defer reader_lease.deinit(io);
    var table: std.Io.VTable = undefined;
    const contended_io = NonblockingPublicationTestIo.wrap(io, &table);
    try std.testing.expectError(error.Canceled, transaction.commit(contended_io));
    // Construction still sees the old complete tree, not the staged projector.
    const published_projector = try std.fs.path.join(allocator, &.{ dest_dir, "nested/mmproj-model-Q8_0.gguf" });
    defer allocator.free(published_projector);
    try std.testing.expectError(error.FileNotFound, cwd.access(io, published_projector, .{}));
    try std.testing.expectEqual(ManagedDownloadState.complete, managedDownloadState(allocator, io, dest_dir));
    reader_lease.deinit(io);
    try transaction.commit(io);

    try std.testing.expectEqual(ManagedDownloadState.complete, managedDownloadState(allocator, io, dest_dir));
    const published_projector_path = try std.fs.path.join(allocator, &.{ dest_dir, "nested/mmproj-model-Q8_0.gguf" });
    defer allocator.free(published_projector_path);
    try cwd.access(io, published_projector_path, .{});
}

test "managed model transaction never reuses receipt symlinks outside model root" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    const cwd = std.Io.Dir.cwd();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const dest_dir = try testTmpPath(allocator, tmp, "symlink-model");
    defer allocator.free(dest_dir);
    try cwd.createDirPath(io, dest_dir);
    const outside_path = try testTmpPath(allocator, tmp, "outside.gguf");
    defer allocator.free(outside_path);
    try cwd.writeFile(io, .{ .sub_path = outside_path, .data = "outside" });
    const decoder_path = try std.fs.path.join(allocator, &.{ dest_dir, "model.gguf" });
    defer allocator.free(decoder_path);
    try cwd.symLink(io, "../outside.gguf", decoder_path, .{});
    const complete_path = try managedPath(allocator, dest_dir, managed_download_complete_filename);
    defer allocator.free(complete_path);
    try cwd.writeFile(io, .{
        .sub_path = complete_path,
        .data = "{\"version\":1,\"artifacts\":[{\"path\":\"model.gguf\",\"size\":7}]}",
    });

    try std.testing.expectEqual(ManagedDownloadState.incomplete, managedDownloadState(allocator, io, dest_dir));
    var transaction = try ManagedModelTransaction.begin(allocator, io, dest_dir);
    defer transaction.deinit(io);
    const staged_decoder_path = try std.fs.path.join(allocator, &.{ transaction.staging, "model.gguf" });
    defer allocator.free(staged_decoder_path);
    try std.testing.expectError(error.FileNotFound, cwd.openFile(io, staged_decoder_path, .{}));
}

test "managed model transaction failure preserves last known good cache" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    const cwd = std.Io.Dir.cwd();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const dest_dir = try testTmpPath(allocator, tmp, "failed-transactional-model");
    defer allocator.free(dest_dir);
    try cwd.createDirPath(io, dest_dir);
    const decoder_path = try std.fs.path.join(allocator, &.{ dest_dir, "model.gguf" });
    defer allocator.free(decoder_path);
    try cwd.writeFile(io, .{ .sub_path = decoder_path, .data = "known-good" });
    const complete_path = try managedPath(allocator, dest_dir, managed_download_complete_filename);
    defer allocator.free(complete_path);
    try cwd.writeFile(io, .{
        .sub_path = complete_path,
        .data = "{\"version\":1,\"artifacts\":[{\"path\":\"model.gguf\",\"size\":10}]}",
    });

    var transaction = try ManagedModelTransaction.begin(allocator, io, dest_dir);
    const staged_decoder_path = try std.fs.path.join(allocator, &.{ transaction.staging, "model.gguf" });
    defer allocator.free(staged_decoder_path);
    const staged_replacement_path = try std.fmt.allocPrint(allocator, "{s}.part", .{staged_decoder_path});
    defer allocator.free(staged_replacement_path);
    try cwd.writeFile(io, .{ .sub_path = staged_replacement_path, .data = "replacement" });
    try std.Io.Dir.rename(cwd, staged_replacement_path, cwd, staged_decoder_path, io);
    const retained_staging_path = try allocator.dupe(u8, transaction.staging);
    defer allocator.free(retained_staging_path);
    transaction.deinit(io);

    try std.testing.expectEqual(ManagedDownloadState.complete, managedDownloadState(allocator, io, dest_dir));
    const decoder = try cwd.readFileAlloc(io, decoder_path, allocator, .limited(64));
    defer allocator.free(decoder);
    try std.testing.expectEqualStrings("known-good", decoder);

    var resumed = try ManagedModelTransaction.begin(allocator, io, dest_dir);
    defer resumed.deinit(io);
    try std.testing.expectEqualStrings(retained_staging_path, resumed.staging);
    const resumed_decoder_path = try std.fs.path.join(allocator, &.{ resumed.staging, "model.gguf" });
    defer allocator.free(resumed_decoder_path);
    const resumed_decoder = try cwd.readFileAlloc(io, resumed_decoder_path, allocator, .limited(64));
    defer allocator.free(resumed_decoder);
    try std.testing.expectEqualStrings("replacement", resumed_decoder);
}

test "managed model transaction recovers interrupted directory publication" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    const cwd = std.Io.Dir.cwd();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const dest_dir = try testTmpPath(allocator, tmp, "interrupted-transactional-model");
    defer allocator.free(dest_dir);
    try cwd.createDirPath(io, dest_dir);
    const decoder_path = try std.fs.path.join(allocator, &.{ dest_dir, "model.gguf" });
    defer allocator.free(decoder_path);
    try cwd.writeFile(io, .{ .sub_path = decoder_path, .data = "known-good" });
    const complete_path = try managedPath(allocator, dest_dir, managed_download_complete_filename);
    defer allocator.free(complete_path);
    try cwd.writeFile(io, .{
        .sub_path = complete_path,
        .data = "{\"version\":1,\"artifacts\":[{\"path\":\"model.gguf\",\"size\":10}]}",
    });

    const backup_path = try managedSiblingPath(allocator, dest_dir, managed_download_backup_suffix);
    defer allocator.free(backup_path);
    const stale_staging_path = try managedSiblingPath(allocator, dest_dir, managed_download_staging_suffix);
    defer allocator.free(stale_staging_path);
    try std.Io.Dir.rename(cwd, dest_dir, cwd, backup_path, io);
    try cwd.createDirPath(io, stale_staging_path);
    const partial_path = try std.fs.path.join(allocator, &.{ stale_staging_path, "model.gguf.part" });
    defer allocator.free(partial_path);
    try cwd.writeFile(io, .{ .sub_path = partial_path, .data = "partial" });

    var reader_lease = try @import("publication_lease.zig").Lease.shared(allocator, io, dest_dir);
    defer reader_lease.deinit(io);
    var table: std.Io.VTable = undefined;
    const contended_io = NonblockingPublicationTestIo.wrap(io, &table);
    try std.testing.expectError(error.Canceled, recoverManagedPublication(allocator, contended_io, dest_dir));
    try cwd.access(io, backup_path, .{});
    try std.testing.expectError(error.FileNotFound, cwd.access(io, dest_dir, .{}));
    reader_lease.deinit(io);
    var transaction = try ManagedModelTransaction.begin(allocator, io, dest_dir);
    defer transaction.deinit(io);
    try std.testing.expectEqual(ManagedDownloadState.complete, managedDownloadState(allocator, io, dest_dir));
    try std.testing.expectError(error.FileNotFound, cwd.openDir(io, backup_path, .{}));
    try cwd.access(io, partial_path, .{});
    try std.testing.expectEqualStrings(stale_staging_path, transaction.staging);
    const staged_decoder_path = try std.fs.path.join(allocator, &.{ transaction.staging, "model.gguf" });
    defer allocator.free(staged_decoder_path);
    try cwd.access(io, staged_decoder_path, .{});
}

test "content range validation requires exact resume boundaries" {
    try std.testing.expect(contentRangeMatches("bytes 6-18/19", 6, 19, 19));
    try std.testing.expect(!contentRangeMatches("bytes 0-12/19", 6, 19, 19));
    try std.testing.expect(!contentRangeMatches("bytes 6-17/19", 6, 19, 19));
    try std.testing.expect(!contentRangeMatches("bytes 6-18/20", 6, 19, 19));
    try std.testing.expect(!contentRangeMatches("bytes 6-17/19", 6, 18, null));
    try std.testing.expect(!contentRangeMatches(null, 6, 19, 19));
}

test "download size probe ignores redirect response body length" {
    try std.testing.expectEqual(
        @as(?u64, 4096),
        chooseProbedDownloadSize(false, true, "4096", 128),
    );
    try std.testing.expectEqual(
        @as(?u64, null),
        chooseProbedDownloadSize(false, true, null, 128),
    );
    try std.testing.expectEqual(
        @as(?u64, 4096),
        chooseProbedDownloadSize(true, false, null, 4096),
    );
    try std.testing.expectEqual(
        @as(?u64, null),
        chooseProbedDownloadSize(false, false, "4096", 128),
    );
}

test "redirect origin policy protects authorization and transport" {
    try std.testing.expect(sameHttpOrigin(
        "https://huggingface.co/owner/model",
        "https://HUGGINGFACE.CO:443/redirected",
    ));
    try std.testing.expect(!sameHttpOrigin(
        "https://huggingface.co/owner/model",
        "https://cdn.example/model",
    ));
    try std.testing.expect(!sameHttpOrigin(
        "https://huggingface.co/owner/model",
        "https://huggingface.co:8443/model",
    ));
    try std.testing.expect(redirectDowngradesTransport(
        "https://huggingface.co/owner/model",
        "http://huggingface.co/model",
    ));
    try std.testing.expect(!redirectDowngradesTransport(
        "http://127.0.0.1:8080/model",
        "http://127.0.0.1:8081/model",
    ));
}

test "downloadFile rejects artifacts above the configured disk limit before network access" {
    try std.testing.expectError(
        error.DownloadSizeLimitExceeded,
        downloadFile(
            std.testing.allocator,
            std.testing.io,
            "owner",
            "name",
            "model.onnx",
            ".",
            .{
                .base_url = "http://127.0.0.1:1",
                .max_artifact_bytes = 128,
            },
            .{},
            0,
            1,
            129,
            null,
            null,
        ),
    );
}

test "downloadFile removes an oversized partial before network access" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const dest_dir = try testTmpPath(allocator, tmp, "downloads");
    defer allocator.free(dest_dir);
    try std.Io.Dir.cwd().createDirPath(io, dest_dir);
    const part_path = try std.fs.path.join(allocator, &.{ dest_dir, "model.onnx.part" });
    defer allocator.free(part_path);
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = part_path, .data = "oversized" });

    try std.testing.expectError(
        error.DownloadSizeLimitExceeded,
        downloadFile(
            allocator,
            io,
            "owner",
            "name",
            "model.onnx",
            dest_dir,
            .{
                .base_url = "http://127.0.0.1:1",
                .max_artifact_bytes = 4,
            },
            .{},
            0,
            1,
            null,
            null,
            null,
        ),
    );
    try std.testing.expectError(
        error.FileNotFound,
        std.Io.Dir.cwd().openFile(io, part_path, .{}),
    );
}

test "downloadFile removes a fresh partial after streamed size overflow" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.writeFile(io, .{ .sub_path = "payload.bin", .data = "oversized payload" });
    try tmp.dir.writeFile(io, .{ .sub_path = "server.py", .data = python_download_server_script });
    try tmp.dir.writeFile(io, .{ .sub_path = "requests.log", .data = "" });

    const port = try reserveEphemeralPort(io);
    var port_buf: [16]u8 = undefined;
    const port_arg = try std.fmt.bufPrint(&port_buf, "{d}", .{port});
    var child = try std.process.spawn(io, .{
        .argv = &.{ "python3", "server.py", port_arg, "ignore", "payload.bin", "requests.log" },
        .cwd = .{ .dir = tmp.dir },
        .stdin = .ignore,
        .stdout = .inherit,
        .stderr = .inherit,
    });
    defer child.kill(io);
    io.sleep(std.Io.Duration.fromMilliseconds(200), .awake) catch {};

    const dest_dir = try testTmpPath(allocator, tmp, "downloads");
    defer allocator.free(dest_dir);
    try std.Io.Dir.cwd().createDirPath(io, dest_dir);
    const base_url = try std.fmt.allocPrint(allocator, "http://127.0.0.1:{d}", .{port});
    defer allocator.free(base_url);

    try std.testing.expectError(
        error.DownloadSizeLimitExceeded,
        downloadFile(
            allocator,
            io,
            "owner",
            "name",
            "model.onnx",
            dest_dir,
            .{
                .base_url = base_url,
                .max_artifact_bytes = 4,
            },
            .{},
            0,
            1,
            null,
            null,
            null,
        ),
    );
    const part_path = try std.fs.path.join(allocator, &.{ dest_dir, "model.onnx.part" });
    defer allocator.free(part_path);
    try std.testing.expectError(
        error.FileNotFound,
        std.Io.Dir.cwd().openFile(io, part_path, .{}),
    );
}

test "downloadFile verifies a complete partial before installing it" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const dest_dir = try testTmpPath(allocator, tmp, "downloads");
    defer allocator.free(dest_dir);
    try std.Io.Dir.cwd().createDirPath(io, dest_dir);
    const part_path = try std.fs.path.join(allocator, &.{ dest_dir, "model.onnx.part" });
    defer allocator.free(part_path);
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = part_path, .data = "bad" });
    const final_path = try std.fs.path.join(allocator, &.{ dest_dir, "model.onnx" });
    defer allocator.free(final_path);
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = final_path, .data = "known-good" });

    try std.testing.expectError(
        error.ChecksumMismatch,
        downloadFile(
            allocator,
            io,
            "owner",
            "name",
            "model.onnx",
            dest_dir,
            .{ .base_url = "http://127.0.0.1:1" },
            .{},
            0,
            1,
            3,
            "0000000000000000000000000000000000000000000000000000000000000000",
            null,
        ),
    );
    try std.testing.expectError(
        error.FileNotFound,
        std.Io.Dir.cwd().openFile(io, part_path, .{}),
    );
    var final_file = try std.Io.Dir.cwd().openFile(io, final_path, .{});
    defer final_file.close(io);
    var final_buf: [16]u8 = undefined;
    const final_len = try final_file.readStreaming(io, &.{final_buf[0..]});
    try std.testing.expectEqualStrings("known-good", final_buf[0..final_len]);
}

test "offset file writer enforces the final artifact size across resumed writes" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var file = try tmp.dir.createFile(std.testing.io, "bounded.bin", .{ .read = true });
    defer file.close(std.testing.io);
    var writer = OffsetFileWriter{
        .file = file,
        .io = std.testing.io,
        .offset = 3,
        .max_offset = 5,
    };
    try writer.writeAll("ok");
    try std.testing.expectEqual(@as(u64, 5), writer.offset);
    try std.testing.expectError(error.DownloadSizeLimitExceeded, writer.writeAll("!"));
    try std.testing.expectEqual(@as(u64, 5), writer.offset);
}

test "downloadFile fetches bytes from the configured immutable revision" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const revision = "84790c1a606f60d06c6932e4ecdd174b466d84ac";
    const payload = "pinned tokenizer configuration";
    const script =
        \\import sys
        \\from http.server import BaseHTTPRequestHandler, HTTPServer
        \\class Handler(BaseHTTPRequestHandler):
        \\    def respond(self, send_body):
        \\        pinned = '/resolve/84790c1a606f60d06c6932e4ecdd174b466d84ac/' in self.path
        \\        body = b'pinned tokenizer configuration' if pinned else b'main'
        \\        self.send_response(200)
        \\        self.send_header('Content-Length', str(len(body)))
        \\        self.end_headers()
        \\        if send_body: self.wfile.write(body)
        \\    def do_HEAD(self): self.respond(False)
        \\    def do_GET(self): self.respond(True)
        \\    def log_message(self, *args): pass
        \\HTTPServer(('127.0.0.1', int(sys.argv[1])), Handler).serve_forever()
    ;
    try tmp.dir.writeFile(io, .{ .sub_path = "server.py", .data = script });
    const port = try reserveEphemeralPort(io);
    var port_buf: [16]u8 = undefined;
    const port_arg = try std.fmt.bufPrint(&port_buf, "{d}", .{port});
    var child = try std.process.spawn(io, .{
        .argv = &.{ "python3", "server.py", port_arg },
        .cwd = .{ .dir = tmp.dir },
        .stdin = .ignore,
        .stdout = .inherit,
        .stderr = .inherit,
    });
    defer child.kill(io);
    try io.sleep(std.Io.Duration.fromMilliseconds(200), .awake);
    const dest_dir = try testTmpPath(allocator, tmp, "downloads");
    defer allocator.free(dest_dir);
    try std.Io.Dir.cwd().createDirPath(io, dest_dir);
    const base_url = try std.fmt.allocPrint(allocator, "http://127.0.0.1:{d}", .{port});
    defer allocator.free(base_url);
    _ = try downloadFile(allocator, io, "BAAI", "bge-m3", "tokenizer_config.json", dest_dir, .{
        .base_url = base_url,
        .revision = revision,
    }, .{}, 0, 1, payload.len, null, null);
    const final_path = try std.fs.path.join(allocator, &.{ dest_dir, "tokenizer_config.json" });
    defer allocator.free(final_path);
    const actual = try std.Io.Dir.cwd().readFileAlloc(io, final_path, allocator, .limited(1024));
    defer allocator.free(actual);
    try std.testing.expectEqualStrings(payload, actual);
}

test "downloadFile resumes from partial file with 206 response" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const payload = "hello resumed world";
    try tmp.dir.writeFile(io, .{ .sub_path = "payload.bin", .data = payload });
    try tmp.dir.writeFile(io, .{ .sub_path = "server.py", .data = python_download_server_script });
    try tmp.dir.writeFile(io, .{ .sub_path = "requests.log", .data = "" });

    const port = try reserveEphemeralPort(io);
    var port_buf: [16]u8 = undefined;
    const port_arg = try std.fmt.bufPrint(&port_buf, "{d}", .{port});

    var child = std.process.spawn(io, .{
        .argv = &.{ "python3", "server.py", port_arg, "resume", "payload.bin", "requests.log" },
        .cwd = .{ .dir = tmp.dir },
        .stdin = .ignore,
        .stdout = .inherit,
        .stderr = .inherit,
    }) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    defer child.kill(io);
    io.sleep(std.Io.Duration.fromMilliseconds(200), .awake) catch {};

    const dest_dir = try testTmpPath(allocator, tmp, "downloads");
    defer allocator.free(dest_dir);
    try std.Io.Dir.cwd().createDirPath(io, dest_dir);
    const partial_path = try std.fs.path.join(allocator, &.{ dest_dir, "tokenizer.json.part" });
    defer allocator.free(partial_path);
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = partial_path, .data = payload[0..6] });

    const base_url = try std.fmt.allocPrint(allocator, "http://127.0.0.1:{d}", .{port});
    defer allocator.free(base_url);
    _ = try downloadFile(allocator, io, "owner", "name", "tokenizer.json", dest_dir, .{
        .base_url = base_url,
    }, .{}, 0, 1, payload.len, "f6b6d844d9e70a622a4b1f2eab9cd77aa2b09280930adc897fad746fdf2c6a1c", null);

    const final_path = try std.fs.path.join(allocator, &.{ dest_dir, "tokenizer.json" });
    defer allocator.free(final_path);
    var file = try std.Io.Dir.cwd().openFile(io, final_path, .{});
    defer file.close(io);
    var buf: [64]u8 = undefined;
    const n = try file.readStreaming(io, &.{buf[0..]});
    try std.testing.expectEqualStrings(payload, buf[0..n]);

    const log_path = try testTmpPath(allocator, tmp, "requests.log");
    defer allocator.free(log_path);
    var log_file = try std.Io.Dir.cwd().openFile(io, log_path, .{});
    defer log_file.close(io);
    var log_buf: [128]u8 = undefined;
    const log_n = try log_file.readStreaming(io, &.{log_buf[0..]});
    try std.testing.expect(std.mem.indexOf(u8, log_buf[0..log_n], "bytes=6-") != null);
}

test "downloadFile resumes a digest-verified artifact after a transient stream interruption" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const payload = "hello resumed world";
    try tmp.dir.writeFile(io, .{ .sub_path = "payload.bin", .data = payload });
    try tmp.dir.writeFile(io, .{ .sub_path = "server.py", .data = python_download_server_script });
    try tmp.dir.writeFile(io, .{ .sub_path = "requests.log", .data = "" });

    const port = try reserveEphemeralPort(io);
    var port_buf: [16]u8 = undefined;
    const port_arg = try std.fmt.bufPrint(&port_buf, "{d}", .{port});
    var child = std.process.spawn(io, .{
        .argv = &.{ "python3", "server.py", port_arg, "drop-once", "payload.bin", "requests.log" },
        .cwd = .{ .dir = tmp.dir },
        .stdin = .ignore,
        .stdout = .inherit,
        .stderr = .inherit,
    }) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    defer child.kill(io);
    io.sleep(std.Io.Duration.fromMilliseconds(200), .awake) catch {};

    const dest_dir = try testTmpPath(allocator, tmp, "downloads");
    defer allocator.free(dest_dir);
    try std.Io.Dir.cwd().createDirPath(io, dest_dir);
    const base_url = try std.fmt.allocPrint(allocator, "http://127.0.0.1:{d}", .{port});
    defer allocator.free(base_url);
    _ = try downloadFile(allocator, io, "owner", "name", "tokenizer.json", dest_dir, .{
        .base_url = base_url,
    }, .{}, 0, 1, payload.len, "f6b6d844d9e70a622a4b1f2eab9cd77aa2b09280930adc897fad746fdf2c6a1c", null);

    const final_path = try std.fs.path.join(allocator, &.{ dest_dir, "tokenizer.json" });
    defer allocator.free(final_path);
    var file = try std.Io.Dir.cwd().openFile(io, final_path, .{});
    defer file.close(io);
    var buf: [64]u8 = undefined;
    const n = try file.readStreaming(io, &.{buf[0..]});
    try std.testing.expectEqualStrings(payload, buf[0..n]);

    const log_path = try testTmpPath(allocator, tmp, "requests.log");
    defer allocator.free(log_path);
    var log_file = try std.Io.Dir.cwd().openFile(io, log_path, .{});
    defer log_file.close(io);
    var log_buf: [128]u8 = undefined;
    const log_n = try log_file.readStreaming(io, &.{log_buf[0..]});
    try std.testing.expect(std.mem.startsWith(u8, log_buf[0..log_n], "-\nbytes="));
}

test "downloadFile restarts when a 206 content range is inconsistent" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const payload = "hello resumed world";
    try tmp.dir.writeFile(io, .{ .sub_path = "payload.bin", .data = payload });
    try tmp.dir.writeFile(io, .{ .sub_path = "server.py", .data = python_download_server_script });
    try tmp.dir.writeFile(io, .{ .sub_path = "requests.log", .data = "" });

    const port = try reserveEphemeralPort(io);
    var port_buf: [16]u8 = undefined;
    const port_arg = try std.fmt.bufPrint(&port_buf, "{d}", .{port});

    var child = std.process.spawn(io, .{
        .argv = &.{ "python3", "server.py", port_arg, "wrong-range", "payload.bin", "requests.log" },
        .cwd = .{ .dir = tmp.dir },
        .stdin = .ignore,
        .stdout = .inherit,
        .stderr = .inherit,
    }) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    defer child.kill(io);
    io.sleep(std.Io.Duration.fromMilliseconds(200), .awake) catch {};

    const dest_dir = try testTmpPath(allocator, tmp, "downloads");
    defer allocator.free(dest_dir);
    try std.Io.Dir.cwd().createDirPath(io, dest_dir);
    const partial_path = try std.fs.path.join(allocator, &.{ dest_dir, "tokenizer.json.part" });
    defer allocator.free(partial_path);
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = partial_path, .data = payload[0..6] });

    const base_url = try std.fmt.allocPrint(allocator, "http://127.0.0.1:{d}", .{port});
    defer allocator.free(base_url);
    _ = try downloadFile(allocator, io, "owner", "name", "tokenizer.json", dest_dir, .{
        .base_url = base_url,
    }, .{}, 0, 1, payload.len, "f6b6d844d9e70a622a4b1f2eab9cd77aa2b09280930adc897fad746fdf2c6a1c", null);

    const final_path = try std.fs.path.join(allocator, &.{ dest_dir, "tokenizer.json" });
    defer allocator.free(final_path);
    var file = try std.Io.Dir.cwd().openFile(io, final_path, .{});
    defer file.close(io);
    var buf: [64]u8 = undefined;
    const n = try file.readStreaming(io, &.{buf[0..]});
    try std.testing.expectEqualStrings(payload, buf[0..n]);

    const log_path = try testTmpPath(allocator, tmp, "requests.log");
    defer allocator.free(log_path);
    var log_file = try std.Io.Dir.cwd().openFile(io, log_path, .{});
    defer log_file.close(io);
    var log_buf: [128]u8 = undefined;
    const log_n = try log_file.readStreaming(io, &.{log_buf[0..]});
    try std.testing.expect(std.mem.indexOf(u8, log_buf[0..log_n], "bytes=6-") != null);
    try std.testing.expect(std.mem.endsWith(u8, log_buf[0..log_n], "-\n"));
}

test "downloadFile discards a streamed range error before retrying fresh" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const payload = "hello resumed world";
    try tmp.dir.writeFile(io, .{ .sub_path = "payload.bin", .data = payload });
    try tmp.dir.writeFile(io, .{ .sub_path = "server.py", .data = python_download_server_script });
    try tmp.dir.writeFile(io, .{ .sub_path = "requests.log", .data = "" });

    const port = try reserveEphemeralPort(io);
    var port_buf: [16]u8 = undefined;
    const port_arg = try std.fmt.bufPrint(&port_buf, "{d}", .{port});
    var child = try std.process.spawn(io, .{
        .argv = &.{ "python3", "server.py", port_arg, "range-error", "payload.bin", "requests.log" },
        .cwd = .{ .dir = tmp.dir },
        .stdin = .ignore,
        .stdout = .inherit,
        .stderr = .inherit,
    });
    defer child.kill(io);
    io.sleep(std.Io.Duration.fromMilliseconds(200), .awake) catch {};

    const dest_dir = try testTmpPath(allocator, tmp, "downloads");
    defer allocator.free(dest_dir);
    try std.Io.Dir.cwd().createDirPath(io, dest_dir);
    const partial_path = try std.fs.path.join(allocator, &.{ dest_dir, "tokenizer.json.part" });
    defer allocator.free(partial_path);
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = partial_path, .data = payload[0..6] });

    const base_url = try std.fmt.allocPrint(allocator, "http://127.0.0.1:{d}", .{port});
    defer allocator.free(base_url);
    _ = try downloadFile(allocator, io, "owner", "name", "tokenizer.json", dest_dir, .{
        .base_url = base_url,
    }, .{}, 0, 1, payload.len, "f6b6d844d9e70a622a4b1f2eab9cd77aa2b09280930adc897fad746fdf2c6a1c", null);

    const final_path = try std.fs.path.join(allocator, &.{ dest_dir, "tokenizer.json" });
    defer allocator.free(final_path);
    var file = try std.Io.Dir.cwd().openFile(io, final_path, .{});
    defer file.close(io);
    var buf: [64]u8 = undefined;
    const n = try file.readStreaming(io, &.{buf[0..]});
    try std.testing.expectEqualStrings(payload, buf[0..n]);
}

test "downloadFile skips existing complete destination before network" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const payload = "already downloaded";
    const dest_dir = try testTmpPath(allocator, tmp, "downloads");
    defer allocator.free(dest_dir);
    try std.Io.Dir.cwd().createDirPath(io, dest_dir);
    const final_path = try std.fs.path.join(allocator, &.{ dest_dir, "model.gguf" });
    defer allocator.free(final_path);
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = final_path, .data = payload });

    const cached = try downloadFile(allocator, io, "owner", "name", "model.gguf", dest_dir, .{
        .base_url = "http://127.0.0.1:1",
    }, .{}, 0, 1, payload.len, "5d4601650452897026e60f1d6996d5b2941f3e3634ffebe6cc11458508c756f2", null);
    try std.testing.expect(cached);

    const part_path = try std.fs.path.join(allocator, &.{ dest_dir, "model.gguf.part" });
    defer allocator.free(part_path);
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().openFile(io, part_path, .{}));

    var file = try std.Io.Dir.cwd().openFile(io, final_path, .{});
    defer file.close(io);
    var buf: [64]u8 = undefined;
    const n = try file.readStreaming(io, &.{buf[0..]});
    try std.testing.expectEqualStrings(payload, buf[0..n]);
}

test "downloadFile skips existing large artifact with pointer-sized metadata" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const payload = @as([8192]u8, @splat('G'));
    const dest_dir = try testTmpPath(allocator, tmp, "downloads");
    defer allocator.free(dest_dir);
    try std.Io.Dir.cwd().createDirPath(io, dest_dir);
    const final_path = try std.fs.path.join(allocator, &.{ dest_dir, "model.gguf" });
    defer allocator.free(final_path);
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = final_path, .data = &payload });

    const cached = try downloadFile(allocator, io, "owner", "name", "model.gguf", dest_dir, .{
        .base_url = "http://127.0.0.1:1",
    }, .{}, 0, 1, 102, "8fc662ff2c1d2293998c59eff63476a828c715345d33d0219a1260be634422d1", null);
    try std.testing.expect(cached);

    const part_path = try std.fs.path.join(allocator, &.{ dest_dir, "model.gguf.part" });
    defer allocator.free(part_path);
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().openFile(io, part_path, .{}));

    var file = try std.Io.Dir.cwd().openFile(io, final_path, .{});
    defer file.close(io);
    const stat = try file.stat(io);
    try std.testing.expectEqual(@as(u64, payload.len), stat.size);
}

test "tiny declared sizes are reprobed for large binary model artifacts" {
    try std.testing.expect(shouldProbeLinkedPayloadSize("model.gguf", 102));
    try std.testing.expect(shouldProbeLinkedPayloadSize("model.safetensors", 102));
    try std.testing.expect(!shouldProbeLinkedPayloadSize("README.md", 102));
    try std.testing.expect(!shouldProbeLinkedPayloadSize("model.gguf", 10 * 1024));
}

test "existing final file progress uses real size for pointer-sized artifacts" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const payload = @as([8192]u8, @splat('G'));
    const dest_dir = try testTmpPath(allocator, tmp, "downloads");
    defer allocator.free(dest_dir);
    try std.Io.Dir.cwd().createDirPath(io, dest_dir);
    const final_path = try std.fs.path.join(allocator, &.{ dest_dir, "model.gguf" });
    defer allocator.free(final_path);
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = final_path, .data = &payload });

    try std.testing.expectEqual(
        @as(?u64, payload.len),
        try existingFinalFileProgressSize(allocator, io, dest_dir, "model.gguf", 102),
    );
    try std.testing.expectEqual(
        @as(?u64, 102),
        try existingFinalFileProgressSize(allocator, io, dest_dir, "README.md", 102),
    );
}

test "downloadFile restarts cleanly when range is ignored" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const payload = "range ignored payload";
    try tmp.dir.writeFile(io, .{ .sub_path = "payload.bin", .data = payload });
    try tmp.dir.writeFile(io, .{ .sub_path = "server.py", .data = python_download_server_script });
    try tmp.dir.writeFile(io, .{ .sub_path = "requests.log", .data = "" });

    const port = try reserveEphemeralPort(io);
    var port_buf: [16]u8 = undefined;
    const port_arg = try std.fmt.bufPrint(&port_buf, "{d}", .{port});

    var child = std.process.spawn(io, .{
        .argv = &.{ "python3", "server.py", port_arg, "ignore", "payload.bin", "requests.log" },
        .cwd = .{ .dir = tmp.dir },
        .stdin = .ignore,
        .stdout = .inherit,
        .stderr = .inherit,
    }) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    defer child.kill(io);
    io.sleep(std.Io.Duration.fromMilliseconds(200), .awake) catch {};

    const dest_dir = try testTmpPath(allocator, tmp, "downloads");
    defer allocator.free(dest_dir);
    try std.Io.Dir.cwd().createDirPath(io, dest_dir);
    const partial_path = try std.fs.path.join(allocator, &.{ dest_dir, "tokenizer.json.part" });
    defer allocator.free(partial_path);
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = partial_path, .data = payload[0..5] });

    const base_url = try std.fmt.allocPrint(allocator, "http://127.0.0.1:{d}", .{port});
    defer allocator.free(base_url);
    _ = try downloadFile(allocator, io, "owner", "name", "tokenizer.json", dest_dir, .{
        .base_url = base_url,
        // Force the bounded writer to detect the ignored Range response before
        // getToWriter can return its HTTP 200 status.
        .max_artifact_bytes = payload.len,
    }, .{}, 0, 1, payload.len, "b237163979797d22f20311e364eb817ae436427249a000f222051f65b6fcadc9", null);

    const final_path = try std.fs.path.join(allocator, &.{ dest_dir, "tokenizer.json" });
    defer allocator.free(final_path);
    var file = try std.Io.Dir.cwd().openFile(io, final_path, .{});
    defer file.close(io);
    var buf: [64]u8 = undefined;
    const n = try file.readStreaming(io, &.{buf[0..]});
    try std.testing.expectEqualStrings(payload, buf[0..n]);

    const log_path = try testTmpPath(allocator, tmp, "requests.log");
    defer allocator.free(log_path);
    var log_file = try std.Io.Dir.cwd().openFile(io, log_path, .{});
    defer log_file.close(io);
    var log_buf: [128]u8 = undefined;
    const log_n = try log_file.readStreaming(io, &.{log_buf[0..]});
    try std.testing.expect(std.mem.indexOf(u8, log_buf[0..log_n], "bytes=5-") != null);
    try std.testing.expect(std.mem.endsWith(u8, log_buf[0..log_n], "-\n"));
}

test "downloadFile deletes partial file on checksum mismatch" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const payload = "checksum payload";
    try tmp.dir.writeFile(io, .{ .sub_path = "payload.bin", .data = payload });
    try tmp.dir.writeFile(io, .{ .sub_path = "server.py", .data = python_download_server_script });
    try tmp.dir.writeFile(io, .{ .sub_path = "requests.log", .data = "" });

    const port = try reserveEphemeralPort(io);
    var port_buf: [16]u8 = undefined;
    const port_arg = try std.fmt.bufPrint(&port_buf, "{d}", .{port});

    var child = std.process.spawn(io, .{
        .argv = &.{ "python3", "server.py", port_arg, "ignore", "payload.bin", "requests.log" },
        .cwd = .{ .dir = tmp.dir },
        .stdin = .ignore,
        .stdout = .inherit,
        .stderr = .inherit,
    }) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    defer child.kill(io);
    io.sleep(std.Io.Duration.fromMilliseconds(200), .awake) catch {};

    const dest_dir = try testTmpPath(allocator, tmp, "downloads");
    defer allocator.free(dest_dir);
    try std.Io.Dir.cwd().createDirPath(io, dest_dir);

    const base_url = try std.fmt.allocPrint(allocator, "http://127.0.0.1:{d}", .{port});
    defer allocator.free(base_url);
    try std.testing.expectError(error.ChecksumMismatch, downloadFile(allocator, io, "owner", "name", "tokenizer.json", dest_dir, .{
        .base_url = base_url,
    }, .{}, 0, 1, payload.len, "0000000000000000000000000000000000000000000000000000000000000000", null));

    const final_path = try std.fs.path.join(allocator, &.{ dest_dir, "tokenizer.json" });
    defer allocator.free(final_path);
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().openFile(io, final_path, .{}));
    const part_path = try std.fs.path.join(allocator, &.{ dest_dir, "tokenizer.json.part" });
    defer allocator.free(part_path);
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().openFile(io, part_path, .{}));
}

fn exerciseHubSnapshot(mode: []const u8, variant: []const u8, expected_format: ?[]const u8, expected_error: ?anyerror) !void {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "server.py", .data = @embedFile("testdata/hub_snapshot_server.py") });
    const port = try reserveEphemeralPort(io);
    var port_buf: [16]u8 = undefined;
    var child = try std.process.spawn(io, .{
        .argv = &.{ "python3", "server.py", try std.fmt.bufPrint(&port_buf, "{d}", .{port}), mode },
        .cwd = .{ .dir = tmp.dir },
        .stdin = .ignore,
        .stdout = .inherit,
        .stderr = .inherit,
    });
    defer child.kill(io);
    try io.sleep(std.Io.Duration.fromMilliseconds(200), .awake);
    const dest = try testTmpPath(allocator, tmp, "downloads");
    defer allocator.free(dest);
    const base_url = try std.fmt.allocPrint(allocator, "http://127.0.0.1:{d}", .{port});
    defer allocator.free(base_url);
    try beginManagedDownload(allocator, io, dest);
    const result = downloadModel(allocator, io, "owner", "model", variant, dest, .{ .base_url = base_url }, .auto, .{});
    if (expected_error) |err| {
        try std.testing.expectError(err, result);
        try std.testing.expectEqual(ManagedDownloadState.incomplete, managedDownloadState(allocator, io, dest));
        return;
    }
    try result;
    try completeManagedDownload(allocator, io, dest);
    var receipt = (try managed_receipt.loadValidated(allocator, io, dest)).?;
    defer receipt.deinit();
    const source = receipt.parsed.value.source.?;
    try std.testing.expectEqualStrings("0123456789abcdef0123456789abcdef01234567", source.resolved_revision.?);
    try std.testing.expectEqualStrings((try parseVariantRevision(variant)).revision orelse "main", source.requested_revision.?);
    try std.testing.expectEqualStrings(expected_format.?, source.selected_format.?);
    try std.testing.expectEqualStrings(variant, source.variant);
    if (std.mem.eql(u8, expected_format.?, "gguf")) {
        try std.testing.expect(receipt.find("onnx/model.onnx") == null);
        try std.testing.expect(receipt.find("custom.safetensors") == null);
    } else if (std.mem.eql(u8, expected_format.?, "onnx")) {
        try std.testing.expect(receipt.find("onnx/weights.bin") != null);
        try std.testing.expect(receipt.find("onnx/Constant_7_attr__value") != null);
        try std.testing.expect(receipt.find("onnx/tokenizer.json") != null);
    } else if (std.mem.eql(u8, expected_format.?, "safetensors") and !std.mem.eql(u8, mode, "lighton-template")) {
        try std.testing.expect(receipt.find("custom.safetensors") != null);
        try std.testing.expect(receipt.find("model-00001-of-00001.safetensors") == null);
        try std.testing.expect(receipt.find("onnx/model.onnx") == null);
    }
    if (std.mem.eql(u8, mode, "gliner-split")) {
        try std.testing.expect(receipt.find("antfly_inference_bundle.json") != null);
        try std.testing.expect(receipt.find("gliner2-encoder.Q8_0.gguf") != null);
        try std.testing.expect(receipt.find("gliner_head.gguf") != null);
        try std.testing.expect(receipt.find("unrelated.Q4_K.gguf") == null);
    }
    if (std.mem.eql(u8, mode, "lighton-template")) {
        // A separate upstream template must survive the full download and
        // receipt path even when tokenizer_config.json has no embedded one.
        try std.testing.expect(receipt.find("chat_template.jinja") != null);
        var dir = try std.Io.Dir.cwd().openDir(io, dest, .{});
        defer dir.close(io);
        const template = try dir.readFileAlloc(io, "chat_template.jinja", allocator, .limited(4096));
        defer allocator.free(template);
        try std.testing.expectEqualStrings("{% for message in messages %}{{ message.content }}{% endfor %}", template);
    }
    if (std.mem.eql(u8, mode, "qwen4-tokenizer")) {
        const artifact = receipt.find("tokenizer-compat/tokenizer.json") orelse return error.MissingTokenizer;
        const bytes = try std.Io.Dir.cwd().readFileAlloc(io, artifact.canonical_path, allocator, .limited(4096));
        defer allocator.free(bytes);
        try std.testing.expect(std.mem.indexOf(u8, bytes, "\"WordPiece\"") != null);
    }
    const log = try tmp.dir.readFileAlloc(io, "requests.log", allocator, .limited(64 * 1024));
    defer allocator.free(log);
    try std.testing.expect(std.mem.indexOf(u8, log, "/resolve/main/") == null);
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, log, "GET /api/models/"));
}

test "Hub snapshot uses one resolved commit when main moves and auto selects only GGUF" {
    try exerciseHubSnapshot("all", "auto", "gguf", null);
}

test "Hub snapshot preserves the standalone LightOn chat template" {
    try exerciseHubSnapshot("lighton-template", "safetensors", "safetensors", null);
}

test "Hub snapshot publishes the Qwen4 compatibility tokenizer in a managed pull" {
    try exerciseHubSnapshot("qwen4-tokenizer", "safetensors", "safetensors", null);
}

test "Hub snapshot resolves slash branches and downloads every ONNX dependency" {
    try exerciseHubSnapshot("all", "onnx@feature/export", "onnx", null);
}

test "Hub snapshot follows exact safetensors index references" {
    try exerciseHubSnapshot("all", "safetensors@v1.0", "safetensors", null);
}

test "Hub snapshot enforces explicit formats and rejects missing or unsafe dependencies" {
    try exerciseHubSnapshot("onnx-only", "safetensors", null, error.NoModelFilesFound);
    try exerciseHubSnapshot("all", "typo", null, error.InvalidModelVariant);
    try exerciseHubSnapshot("missing-dependency", "onnx", null, error.MissingModelArtifact);
    try exerciseHubSnapshot("unsafe-dependency", "onnx", null, error.InvalidModelArtifactPath);
    try exerciseHubSnapshot("missing-commit", "auto", null, error.InvalidHubRevision);
}

test "Hub snapshot native compatibility alias selects one artifact format" {
    try exerciseHubSnapshot("all", "native", "gguf", null);
    try exerciseHubSnapshot("safetensors-only", "native@feature/export", "safetensors", null);
    try exerciseHubSnapshot("onnx-only", "native@v1.0", "onnx", null);
    try exerciseHubSnapshot("all", "nativ", null, error.InvalidModelVariant);
    try exerciseHubSnapshot("onnx-only", "gguf", null, error.NoModelFilesFound);
}

test "Hub snapshot downloads both declared GLiNER components at the resolved commit" {
    try exerciseHubSnapshot("gliner-split", "auto", "gguf", null);
    try exerciseHubSnapshot("gliner-split", "gguf", "gguf", null);
    try exerciseHubSnapshot("gliner-split", "gguf:Q8_0", "gguf", null);
    try exerciseHubSnapshot("gliner-split", "gguf:Q4_K", null, error.NoModelFilesFound);
}

test "declared GLiNER default preserves explicit nondefault quantization" {
    const a = std.testing.allocator;
    const files = [_]HubFile{
        .{ .name = "gliner2-encoder.Q8_0.gguf" },
        .{ .name = "gliner2-head.Q8_0.gguf" },
        .{ .name = "gliner2-encoder.Q4_K.gguf" },
        .{ .name = "gliner2-head.Q4_K.gguf" },
    };
    const descriptor = "{\"family\":\"gliner2_split_bundle/v1\",\"encoder\":\"gliner2-encoder.Q8_0.gguf\",\"head\":\"gliner2-head.Q8_0.gguf\"}";
    var baseline: std.ArrayListUnmanaged(HubFile) = .empty;
    defer baseline.deinit(a);
    try std.testing.expect(try appendBestRequestedGgufPayload(a, &baseline, &files, "Q4_K", .auto));
    var selected: std.ArrayListUnmanaged(HubFile) = .empty;
    defer selected.deinit(a);
    const declared = try appendDeclaredGlinerBundle(a, &selected, &files, descriptor, "Q4_K");
    const found = declared orelse try appendBestRequestedGgufPayload(a, &selected, &files, "Q4_K", .auto);
    try std.testing.expect(found);
}

test "pinned bundle re-pull verifies bytes without mutating the live installation" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const directory = try testTmpPath(a, tmp, "pinned");
    defer a.free(directory);
    try beginManagedDownload(a, io, directory);
    const initial_weights = try managedPath(a, directory, "model.gguf");
    defer a.free(initial_weights);
    try writeFileAtomically(a, io, initial_weights, "payload");
    const initial_plan = try managedPath(a, directory, managed_download_plan_filename);
    defer a.free(initial_plan);
    try writeFileAtomically(a, io, initial_plan,
        \\{"version":1,"artifacts":[{"path":"model.gguf","size":7,"sha256":"239f59ed55e737c77147cf55ad0c1b030b6d7ee748a7426952f9b852d5a935e5"}]}
    );
    try writeManagedArtifactAndUpdatePlan(a, io, directory, "model_manifest.json", "{}");
    try completeManagedDownload(a, io, directory);
    const path = try managedPath(a, directory, "model.gguf");
    defer a.free(path);
    const artifacts = [_]qwen3vl_catalog.Artifact{.{ .repo = "owner/model", .revision = "pinned", .path = "model.gguf", .size = 7, .sha256 = "239f59ed55e737c77147cf55ad0c1b030b6d7ee748a7426952f9b852d5a935e5" }};
    // Limits apply to the full selected set, including the generated manifest,
    // on both the staged and cached paths. Rejection must not hash or mutate.
    const exact = HubConfig{ .max_model_bytes = 9, .max_artifact_bytes = 7 };
    try std.testing.expect(try installedPinnedBundleMatches(a, io, directory, .{ .artifacts = &artifacts }, exact, .{}));
    try std.testing.expectError(error.ModelSizeLimitExceeded, installedPinnedBundleMatches(a, io, directory, .{ .artifacts = &artifacts }, .{ .max_model_bytes = 8 }, .{}));
    try std.testing.expectError(error.DownloadSizeLimitExceeded, installedPinnedBundleMatches(a, io, directory, .{ .artifacts = &artifacts }, .{ .max_artifact_bytes = 6 }, .{}));
    try std.testing.expectError(error.InvalidDownloadSizeLimit, installedPinnedBundleMatches(a, io, directory, .{ .artifacts = &artifacts }, .{ .max_model_bytes = 0 }, .{}));
    const before = try std.Io.Dir.cwd().statFile(io, path, .{});
    try std.testing.expect(try installedPinnedBundleMatches(a, io, directory, .{ .artifacts = &artifacts }, .{}, .{}));
    const after = try std.Io.Dir.cwd().statFile(io, path, .{});
    try std.testing.expectEqual(before.inode, after.inode);
    try std.testing.expectEqual(before.ctime.toNanoseconds(), after.ctime.toNanoseconds());
    var cancelled = std.atomic.Value(bool).init(true);
    try std.testing.expectError(error.Canceled, installedPinnedBundleMatches(a, io, directory, .{ .artifacts = &artifacts }, .{}, .{ .cancelled = &cancelled }));
    const interrupted = try managedSiblingPath(a, directory, managed_download_staging_suffix);
    defer a.free(interrupted);
    const backup = try managedSiblingPath(a, directory, managed_download_backup_suffix);
    defer a.free(backup);
    try std.Io.Dir.cwd().createDirPath(io, interrupted);
    try std.Io.Dir.cwd().createDirPath(io, backup);
    try finishVerifiedManagedInstall(a, io, directory);
    try std.testing.expect(!try pathExists(std.Io.Dir.cwd(), io, interrupted));
    try std.testing.expect(!try pathExists(std.Io.Dir.cwd(), io, backup));
    // A same-size local mutation must repair instead of trusting the receipt.
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = path, .data = "corrupt" });
    try std.testing.expect(!try installedPinnedBundleMatches(a, io, directory, .{ .artifacts = &artifacts }, .{}, .{}));
}

test "managed model transaction preserves unchanged publication and replaces changed content" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const directory = try testTmpPath(a, tmp, "unchanged");
    defer a.free(directory);
    try beginManagedDownload(a, io, directory);
    const initial_weights = try managedPath(a, directory, "model.gguf");
    defer a.free(initial_weights);
    try writeFileAtomically(a, io, initial_weights, "payload");
    const initial_plan = try managedPath(a, directory, managed_download_plan_filename);
    defer a.free(initial_plan);
    try writeFileAtomically(a, io, initial_plan,
        \\{"version":1,"artifacts":[{"path":"model.gguf","size":7,"sha256":"239f59ed55e737c77147cf55ad0c1b030b6d7ee748a7426952f9b852d5a935e5"}]}
    );
    try writeManagedArtifactAndUpdatePlan(a, io, directory, "model_manifest.json", "{}");
    try completeManagedDownload(a, io, directory);
    const receipt_path = try managedPath(a, directory, managed_download_complete_filename);
    defer a.free(receipt_path);
    const receipt = try std.Io.Dir.cwd().readFileAlloc(io, receipt_path, a, .limited(4096));
    defer a.free(receipt);
    const before = try std.Io.Dir.cwd().statFile(io, directory, .{});
    var transaction = try ManagedModelTransaction.begin(a, io, directory);
    defer transaction.deinit(io);
    const plan = try managedPath(a, transaction.staging, managed_download_plan_filename);
    defer a.free(plan);
    // Hex letter case changes neither digest identity nor executable bytes.
    const alternate_case = try a.dupe(u8, receipt);
    defer a.free(alternate_case);
    const digest_tag = "\"sha256\":\"";
    const digest_start = std.mem.indexOf(u8, alternate_case, digest_tag).? + digest_tag.len;
    for (alternate_case[digest_start..][0..64]) |*byte| byte.* = std.ascii.toUpper(byte.*);
    try writeFileAtomically(a, io, plan, alternate_case);
    try completeManagedDownload(a, io, transaction.staging);
    try transaction.commit(io);
    try std.testing.expectEqual(before.inode, (try std.Io.Dir.cwd().statFile(io, directory, .{})).inode);

    var changed = try ManagedModelTransaction.begin(a, io, directory);
    defer changed.deinit(io);
    const changed_plan = try managedPath(a, changed.staging, managed_download_plan_filename);
    defer a.free(changed_plan);
    try writeFileAtomically(a, io, changed_plan, receipt);
    try writeManagedArtifactAndUpdatePlan(a, io, changed.staging, "model.gguf", "updated");
    try completeManagedDownload(a, io, changed.staging);
    try changed.commit(io);
    try std.testing.expect(before.inode != (try std.Io.Dir.cwd().statFile(io, directory, .{})).inode);
    const weights = try managedPath(a, directory, "model.gguf");
    defer a.free(weights);
    const actual = try std.Io.Dir.cwd().readFileAlloc(io, weights, a, .limited(64));
    defer a.free(actual);
    try std.testing.expectEqualStrings("updated", actual);
}

test "managed pull limits include generated artifacts on staged and cached paths" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const directory = try testTmpPath(a, tmp, "limits");
    defer a.free(directory);
    try beginManagedDownload(a, io, directory);
    const path = try managedPath(a, directory, "model.gguf");
    defer a.free(path);
    try writeFileAtomically(a, io, path, "payload");
    const plan = try managedPath(a, directory, managed_download_plan_filename);
    defer a.free(plan);
    try writeFileAtomically(a, io, plan,
        \\{"version":1,"artifacts":[{"path":"model.gguf","size":7,"sha256":"239f59ed55e737c77147cf55ad0c1b030b6d7ee748a7426952f9b852d5a935e5"}]}
    );
    try writeManagedArtifactAndUpdatePlan(a, io, directory, "model_manifest.json", "{}");
    try validateManagedDownloadLimits(a, io, directory, .{ .max_model_bytes = 9, .max_artifact_bytes = 7 });
    try std.testing.expectError(error.ModelSizeLimitExceeded, validateManagedDownloadLimits(a, io, directory, .{ .max_model_bytes = 8 }));
    try std.testing.expectError(error.DownloadSizeLimitExceeded, validateManagedDownloadLimits(a, io, directory, .{ .max_artifact_bytes = 6 }));
    // A small weight does not exempt a larger generated descriptor.
    try writeManagedArtifactAndUpdatePlan(a, io, directory, "model_manifest.json", "{\"type\":\"embedder\"}");
    try std.testing.expectError(error.DownloadSizeLimitExceeded, validateManagedDownloadLimits(a, io, directory, .{ .max_artifact_bytes = 7 }));
    const sizes = [_]struct { size: u64 }{ .{ .size = std.math.maxInt(u64) }, .{ .size = 1 } };
    try std.testing.expectError(error.ModelSizeLimitExceeded, validateArtifactLimits(&sizes, 0, .{ .max_model_bytes = std.math.maxInt(u64), .max_artifact_bytes = std.math.maxInt(u64) }));
}

/// Exercise the real pinned downloader and publication transaction with tiny,
/// already-cached payloads and the production-generated descriptor bytes.
/// An unreachable Hub endpoint makes any accidental download fail this test.
fn testGeneratedBundlePublication(descriptor: []const u8, payload_name: []const u8) !void {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const cwd = std.Io.Dir.cwd();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const directory = try testTmpPath(a, tmp, "generated");
    defer a.free(directory);
    const artifacts = [_]qwen3vl_catalog.Artifact{.{ .repo = "fixture/bundle", .revision = "pinned", .path = payload_name, .size = 7, .sha256 = "239f59ed55e737c77147cf55ad0c1b030b6d7ee748a7426952f9b852d5a935e5" }};
    const generated = [_]GeneratedArtifact{.{ .path = bundle_descriptor_filename, .bytes = descriptor }};
    const contract = PinnedBundleContract{ .artifacts = &artifacts, .generated = &generated };
    const config = HubConfig{ .base_url = "http://127.0.0.1:1", .artifact_timeout_ms = 1000 };
    try beginManagedDownload(a, io, directory);
    const weights = try managedPath(a, directory, payload_name);
    defer a.free(weights);
    try writeFileAtomically(a, io, weights, "payload");
    try downloadPinnedQwenBundleArtifacts(a, io, "fixture", "bundle", "pinned", &artifacts, descriptor, directory, config, .{});
    try writeManagedArtifactAndUpdatePlan(a, io, directory, "model_manifest.json", "{}");
    try completeManagedDownload(a, io, directory);
    var receipt = (try managed_receipt.loadValidated(a, io, directory)).?;
    const digest = generated[0].sha256();
    try std.testing.expectEqualStrings(&digest, receipt.find(bundle_descriptor_filename).?.sha256.?);
    receipt.deinit();

    // Old releases omitted the descriptor checksum. Reformatting this receipt
    // also ensures staged equality is semantic rather than raw JSON equality.
    const complete = try managedPath(a, directory, managed_download_complete_filename);
    defer a.free(complete);
    const raw = try cwd.readFileAlloc(io, complete, a, .limited(4096));
    defer a.free(raw);
    var parsed = try std.json.parseFromSlice(ManagedDownloadReceipt, a, raw, .{ .allocate = .alloc_always });
    defer parsed.deinit();
    for (@constCast(parsed.value.artifacts)) |*artifact| {
        if (std.mem.eql(u8, artifact.path, bundle_descriptor_filename)) artifact.sha256 = null;
    }
    const legacy = try std.json.Stringify.valueAlloc(a, parsed.value, .{ .whitespace = .indent_2, .emit_null_optional_fields = false });
    defer a.free(legacy);
    try writeFileAtomically(a, io, complete, legacy);
    const marker = try managedPath(a, directory, bundle_descriptor_filename);
    defer a.free(marker);
    const manifest = try managedPath(a, directory, "model_manifest.json");
    defer a.free(manifest);
    const watched = [_][]const u8{ directory, weights, marker, manifest, complete };
    var before: [watched.len]std.Io.File.Stat = undefined;
    for (watched, &before) |path, *stat| stat.* = try cwd.statFile(io, path, .{});
    try std.testing.expect(try installedPinnedBundleMatches(a, io, directory, contract, config, .{}));
    for (watched, before) |path, stat| {
        const after = try cwd.statFile(io, path, .{});
        try std.testing.expectEqual(stat.inode, after.inode);
        try std.testing.expectEqual(stat.mtime.toNanoseconds(), after.mtime.toNanoseconds());
        try std.testing.expectEqual(stat.ctime.toNanoseconds(), after.ctime.toNanoseconds());
    }
    // Both aggregate and individual limits include generated descriptors.
    try std.testing.expectError(error.ModelSizeLimitExceeded, installedPinnedBundleMatches(a, io, directory, contract, .{ .max_model_bytes = 8 + descriptor.len }, .{}));
    try std.testing.expectError(error.DownloadSizeLimitExceeded, installedPinnedBundleMatches(a, io, directory, contract, .{ .max_artifact_bytes = descriptor.len - 1 }, .{}));
    var cancelled = std.atomic.Value(bool).init(true);
    try std.testing.expectError(error.Canceled, installedPinnedBundleMatches(a, io, directory, contract, config, .{ .cancelled = &cancelled }));

    // Content must match the catalog even when the legacy receipt has no hash.
    const changed = try a.dupe(u8, descriptor);
    defer a.free(changed);
    changed[2] = if (changed[2] == 'f') 'F' else 'f';
    try writeFileAtomically(a, io, marker, changed);
    try std.testing.expect(!try installedPinnedBundleMatches(a, io, directory, contract, config, .{}));
    try writeFileAtomically(a, io, marker, descriptor);

    // Explicit overrides still stage. Adding the descriptor hash must not
    // publish a new directory, even on repeated pulls of an old installation.
    for (0..2) |_| {
        var transaction = try ManagedModelTransaction.begin(a, io, directory);
        defer transaction.deinit(io);
        try downloadPinnedQwenBundleArtifacts(a, io, "fixture", "bundle", "pinned", &artifacts, descriptor, transaction.staging, config, .{});
        try writeManagedArtifactAndUpdatePlan(a, io, transaction.staging, "model_manifest.json", "{}");
        try completeManagedDownload(a, io, transaction.staging);
        try transaction.commit(io);
        try std.testing.expectEqual(before[0].inode, (try cwd.statFile(io, directory, .{})).inode);
        try std.testing.expect(!try pathExists(cwd, io, transaction.staging));
        try std.testing.expect(!try pathExists(cwd, io, transaction.backup));
    }
    // A changed descriptor is a changed executable contract, regardless of size.
    var update = try ManagedModelTransaction.begin(a, io, directory);
    defer update.deinit(io);
    try downloadPinnedQwenBundleArtifacts(a, io, "fixture", "bundle", "pinned", &artifacts, changed, update.staging, config, .{});
    try writeManagedArtifactAndUpdatePlan(a, io, update.staging, "model_manifest.json", "{}");
    try completeManagedDownload(a, io, update.staging);
    try update.commit(io);
    const updated_inode = (try cwd.statFile(io, directory, .{})).inode;
    try std.testing.expect(updated_inode != before[0].inode);
    try std.testing.expect(!try installedPinnedBundleMatches(a, io, directory, contract, config, .{}));
    const changed_contract = PinnedBundleContract{ .artifacts = &artifacts, .generated = &.{.{ .path = bundle_descriptor_filename, .bytes = changed }} };
    try std.testing.expect(try installedPinnedBundleMatches(a, io, directory, changed_contract, config, .{}));
    // Identical bytes under different source provenance still publish anew.
    var source_update = try ManagedModelTransaction.begin(a, io, directory);
    defer source_update.deinit(io);
    try downloadPinnedQwenBundleArtifacts(a, io, "different-owner", "bundle", "pinned", &artifacts, changed, source_update.staging, config, .{});
    try writeManagedArtifactAndUpdatePlan(a, io, source_update.staging, "model_manifest.json", "{}");
    try completeManagedDownload(a, io, source_update.staging);
    try source_update.commit(io);
    try std.testing.expect(updated_inode != (try cwd.statFile(io, directory, .{})).inode);
}

test "Qwen3-VL GGUF generated descriptor preserves legacy and staged re-pulls" {
    const bundle = &qwen3vl_catalog.generation_bundles[0];
    const descriptor = try qwen3vl_catalog.generationBundleManifestAlloc(std.testing.allocator, bundle);
    defer std.testing.allocator.free(descriptor);
    try testGeneratedBundlePublication(descriptor, bundle.decoder.path);
}

test "Qwen3-VL safetensors generated descriptor preserves legacy and staged re-pulls" {
    try testGeneratedBundlePublication(qwen3vl_catalog.generation_safetensors_bundle_manifest, "model.safetensors");
}

test "Qwen3-VL reranker generated descriptor preserves legacy and staged re-pulls" {
    try testGeneratedBundlePublication(qwen3vl_catalog.reranker_bundle_manifest, "model.safetensors");
}

test "managed model transaction recovers an unmanaged legacy backup" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDirPath(io, ".legacy.antfly-download-backup");
    try tmp.dir.writeFile(io, .{ .sub_path = ".legacy.antfly-download-backup/model.gguf", .data = "legacy" });
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const destination = try std.fs.path.join(a, &.{ root, "legacy" });
    defer a.free(destination);
    try recoverManagedPublication(a, io, destination);
    try tmp.dir.access(io, "legacy/model.gguf", .{});
}

test "native detector pull installs a pinned detection-only reader" {
    const a = std.testing.allocator;
    for (detector_exports) |item| {
        const config = try downloadConfigForModel(.{}, "PaddlePaddle", item.name, try parseVariantRevision("auto"));
        try std.testing.expectEqualStrings(item.revision, config.revision);
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const path = try testTmpPath(a, tmp, "");
        defer a.free(path);
        _ = try writeSyntheticMetadata(a, std.testing.io, path, .{ .detector = item });
        const raw = try tmp.dir.readFileAlloc(std.testing.io, "antfly_metadata.json", a, .limited(4096));
        defer a.free(raw);
        const parsed = try std.json.parseFromSlice(std.json.Value, a, raw, .{});
        defer parsed.deinit();
        try std.testing.expectEqualStrings("detect", parsed.value.object.get("reader_tasks").?.array.items[0].string);
        const stages = parsed.value.object.get("stages").?.object;
        try std.testing.expect(stages.get("recognition") == null);
        try std.testing.expect(stages.get("detection").?.object.get("bgr").?.bool);
        try std.testing.expectEqual(item.threshold, @as(f32, @floatCast(stages.get("detection").?.object.get("threshold").?.float)));
    }
}

// Optional local replay through the real pull metadata, session manager, PNG
// decoder, dynamic ONNX execution and typed detection response. Neither model
// bytes nor private images are bundled with the test.
test "native detector pinned image replay" {
    const platform = @import("antfly_platform");
    const manifest = platform.env.getenv("ANTFLY_TEST_DETECTION_IMAGES") orelse return error.SkipZigTest;
    const weights_path = platform.env.getenv("ANTFLY_PROFILE_DB_MODEL") orelse return error.MissingModel;
    const a = platform.allocator.processAllocator(std.heap.smp_allocator);
    var workers = std.Io.Threaded.init(a, .{});
    defer workers.deinit();
    const io = workers.io();
    const data = try std.Io.Dir.cwd().readFileAlloc(io, manifest, a, .limited(256 * 1024));
    defer a.free(data);
    const paths = try std.json.parseFromSlice([]const []const u8, a, data, .{});
    defer paths.deinit();
    if (paths.value.len == 0 or paths.value.len > 256) return error.InvalidImageCount;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try testTmpPath(a, tmp, "");
    defer a.free(root);
    {
        const bytes = try std.Io.Dir.cwd().readFileAlloc(io, weights_path, a, .limited(64 * 1024 * 1024));
        defer a.free(bytes);
        var hash: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(bytes, &hash, .{});
        const hex = std.fmt.bytesToHex(hash, .lower);
        const item = for (detector_exports) |candidate| {
            if (std.mem.eql(u8, candidate.digest, &hex)) break candidate;
        } else return error.UnknownDetector;
        try tmp.dir.writeFile(io, .{ .sub_path = "inference.onnx", .data = bytes });
        _ = try writeSyntheticMetadata(a, io, root, .{ .detector = item });
    }
    var sessions = @import("../backends/backends.zig").SessionManager.initWithIo(a, io);
    sessions.preferred_backends = &.{.native};
    var manager = @import("../server/model_manager.zig").ModelManager.init(a, sessions);
    defer manager.deinit();
    var reader = try @import("../readers/multistage_reader.zig").LoadedMultiStageReader.loadFromDir(a, root, &manager.session_manager, &manager);
    defer reader.deinit();
    for (paths.value, 0..) |path, index| {
        const bytes = try std.Io.Dir.cwd().readFileAlloc(io, path, a, .limited(32 * 1024 * 1024));
        defer a.free(bytes);
        const start = std.Io.Clock.awake.now(io);
        var result = try reader.read(bytes, .{ .task = .detect });
        defer result.deinit();
        const ns = start.durationTo(std.Io.Clock.awake.now(io)).toNanoseconds();
        try std.testing.expectEqual(0, result.text.len);
        for (result.regions) |region| {
            try std.testing.expectEqual(.image_pixels_top_left, region.coordinate_space);
            const score = region.confidence orelse return error.MissingConfidence;
            try std.testing.expect(score >= 0 and score <= 1);
            const b = region.bbox;
            try std.testing.expect(b[0] >= 0 and b[1] >= 0 and b[2] > b[0] and b[3] > b[1]);
        }
        const row = try std.json.Stringify.valueAlloc(a, .{ .index = index, .ns = ns, .regions = result.regions }, .{});
        defer a.free(row);
        std.debug.print("detector-image {s}\n", .{row});
    }
}
