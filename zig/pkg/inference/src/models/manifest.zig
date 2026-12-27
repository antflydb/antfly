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

// Model manifest and config loading.
//
// Auto-detects model layout from a directory: ONNX files, tokenizer type,
// config.json, tokenizer_config.json, and optional model_manifest.json.

const std = @import("std");
pub const inkling2_architecture = "inkling2_loop";
const Dir = std.Io.Dir;
const bert = @import("bert.zig");
const deberta = @import("deberta.zig");
const modern_bert = @import("../architectures/modern_bert_config.zig");
const gpt = @import("gpt.zig");
const embedding_gemma2 = @import("embedding_gemma2.zig");
const gliner_boundary = @import("gliner_boundary.zig");
const gliner_qualification = @import("gliner_boundary_qualification.zig");
const specialty_qualification = @import("gliner_specialty_qualification.zig");
const memorilla_qualification = @import("memorilla_qualification.zig");
const boundary_bundle = @import("gliner_boundary_receipt.zig");
const compat = @import("../io/compat.zig");
const c_file = @import("../util/c_file.zig");
const gguf_format = @import("../gguf/format.zig");
const gguf_metadata = @import("../gguf/metadata.zig");
const managed_receipt = @import("../registry/managed_receipt.zig");
const build_options = @import("build_options");
const jinja = @import("jinja");
const glide = @import("glide.zig");
const safetensors = @import("safetensors.zig");

pub const qwen3_vl_gguf_bundle_family = "qwen3_vl_gguf_bundle/v1";
pub const qwen3_vl_safetensors_bundle_family = "qwen3_vl_safetensors_bundle/v1";
pub const qwen3_vl_reranker_gguf_bundle_family = "qwen3_vl_reranker_gguf_bundle/v1";
pub const qwen3_vl_reranker_safetensors_bundle_family = "qwen3_vl_reranker_safetensors_bundle/v1";

/// Encoder implementation selected by a versioned GLiNER span wrapper. Keep
/// this separate from repository/model names: the nested encoder config is
/// the executable contract and may select a different family in future
/// releases.
pub const GlinerSpanEncoderFamily = enum {
    unknown,
    deberta,
    modern_bert,
};

/// Built-in chat template for Gemma 4 models (uses <|turn>/<turn|> tokens).
/// Applied only when tokenizer_config.json has sot_token=<|turn> but no
/// chat_template. Artifact-provided templates retain their tool protocol.
const gemma4_chat_template =
    "{{ bos_token }}" ++
    "{%- if enable_thinking is defined and enable_thinking -%}" ++
    "{{ '<|turn>system\\n<|think|>\\n' }}" ++
    "{%- elif messages[0]['role'] == 'system' -%}" ++
    "{{ '<|turn>system\\n' }}" ++
    "{%- endif -%}" ++
    "{%- if messages[0]['role'] == 'system' -%}" ++
    "{%- if messages[0]['content'] is string -%}" ++
    "{{ messages[0]['content'] }}" ++
    "{%- else -%}" ++
    "{{ messages[0]['content'][0]['text'] }}" ++
    "{%- endif -%}" ++
    "{%- set loop_messages = messages[1:] -%}" ++
    "{%- else -%}" ++
    "{%- set loop_messages = messages -%}" ++
    "{%- endif -%}" ++
    "{%- if (enable_thinking is defined and enable_thinking) or messages[0]['role'] == 'system' -%}" ++
    "{{ '<turn|>\\n' }}" ++
    "{%- endif -%}" ++
    "{%- for message in loop_messages -%}" ++
    "{%- if message['tool_calls'] or message['role'] == 'tool' -%}" ++
    "{{ raise_exception('Tool history requires an artifact-provided Gemma 4 chat template') }}" ++
    "{%- endif -%}" ++
    "{%- if (message['role'] == 'assistant') -%}" ++
    "{%- set role = \"model\" -%}" ++
    "{%- else -%}" ++
    "{%- set role = message['role'] -%}" ++
    "{%- endif -%}" ++
    "{{ '<|turn>' + role + '\\n' }}" ++
    "{%- if message['content'] is string -%}" ++
    "{{ message['content'] | trim }}" ++
    "{%- elif message['content'] is iterable -%}" ++
    "{%- for item in message['content'] -%}" ++
    "{%- if item['type'] == 'text' -%}" ++
    "{{ item['text'] | trim }}" ++
    "{%- elif item['type'] == 'image' -%}" ++
    "{{ '<|image|>' }}" ++
    "{%- elif item['type'] == 'audio' -%}" ++
    "{{ '<|audio|>' }}" ++
    "{%- endif -%}" ++
    "{%- endfor -%}" ++
    "{%- endif -%}" ++
    "{{ '<turn|>\\n' }}" ++
    "{%- endfor -%}" ++
    "{%- if add_generation_prompt -%}" ++
    "{{ '<|turn>model\\n' }}" ++
    "{%- endif -%}";

pub const ModelType = enum {
    embedder,
    reranker,
    chunker,
    generator,
    /// GLiNER-style entity/relation/classification extraction models. Named
    /// `extractor` (was `recognizer`); `parseManifestModelTypeJson` still
    /// accepts the legacy `"recognizer"` spelling from previously written
    /// `model_manifest.json` files and normalizes it to this value on load.
    extractor,
    rewriter,
    classifier,
    reader,
    transcriber,
};

/// Records why `model_type` was selected. The default enum value is a neutral
/// placeholder, not an explicit embedder declaration; compatibility policy
/// must be able to distinguish those cases before using artifact metadata to
/// infer a serving route.
pub const ModelTypeOrigin = enum {
    default,
    path,
    config,
    manifest,
    tasks,
    heuristic,
    bundle,
};

pub const GlinerClassificationHead = enum {
    none,
    label_marker_mlp,
};

pub const TokenizerType = enum {
    huggingface, // tokenizer.json (WordPiece, BPE, etc.)
    sentencepiece, // tokenizer.model (SentencePiece protobuf)
};

pub const PoolingStrategy = enum {
    mean,
    cls,
    max,
    last,
};

/// Qwen3-Embedding model-card default retrieval instruction, used for
/// query-side inputs when the checkpoint ships no sentence-transformers
/// prompts (matches sentence-transformers' `prompts.query` for the official
/// repo, so GGUF and safetensors deployments embed queries identically).
pub const qwen3_embedding_default_query_prefix =
    "Instruct: Given a web search query, retrieve relevant passages that answer the query\nQuery:";
pub const qwen3_embedding_instruction_template = "Instruct: {instruction}\nQuery:";

/// Whether retrieval roles are interchangeable, backed by a resolved profile,
/// or known to require a profile that could not be resolved. `required` is a
/// fail-closed intermediate state: model admission must reject it.
pub const EmbeddingTaskContract = enum {
    symmetric,
    profiled,
    required,
};

pub const EmbeddingTransform = struct {
    prefix: []const u8 = "",
    declared: bool = false,
};

/// Data-driven rendering contract for the text presented to an embedding
/// model. Execution details such as decoder pooling remain in EmbeddingStyle;
/// this profile owns only query/document semantics.
pub const EmbeddingProfile = struct {
    task_contract: EmbeddingTaskContract = .symmetric,
    query: EmbeddingTransform = .{},
    document: EmbeddingTransform = .{},
    /// Query prefix template containing exactly one `{instruction}` marker.
    /// It is used only when a request overrides the model's default task text.
    instruction_template: []const u8 = "",

    pub fn deinit(self: *EmbeddingProfile, allocator: std.mem.Allocator) void {
        if (self.query.prefix.len > 0) allocator.free(self.query.prefix);
        if (self.document.prefix.len > 0) allocator.free(self.document.prefix);
        if (self.instruction_template.len > 0) allocator.free(self.instruction_template);
        self.* = .{};
    }

    pub fn isResolved(self: EmbeddingProfile) bool {
        return self.task_contract == .profiled and self.query.declared and self.document.declared;
    }
};

/// Which decoder-embedder execution convention the manifest resolved to.
/// Styles select pooling/EOS/runtime behavior and suppress the generative-arch
/// model-type flip. Query/document text rendering belongs to EmbeddingProfile.
pub const EmbeddingStyle = enum {
    none,
    /// Jina embeddings v5 decoder execution and last-token pooling.
    jina_v5,
    /// Qwen3-Embedding trailing-EOS last-token pooling.
    qwen3_embedding,
    /// Bidirectional multimodal EmbeddingGemma 2 encoder with mean pooling.
    embedding_gemma2,
};

/// Tracks which executable fields were declared by Antfly-owned
/// model_manifest.json metadata. Upstream config, artifact metadata, and
/// SentenceTransformers sidecars may fill undeclared values, but must never
/// replace these fields.
pub const ModelManifestDeclarations = struct {
    model_type: bool = false,
    inputs: bool = false,
    pooling: bool = false,
    normalize: bool = false,
    embedding_profile: bool = false,
    embedding_task_contract: bool = false,
    embedding_query_prefix: bool = false,
    embedding_document_prefix: bool = false,
    embedding_style: bool = false,
    embedding_trailing_eos_id: bool = false,
    memorilla_profile: bool = false,
};

fn cloneManifestStrings(allocator: std.mem.Allocator, strings: []const []const u8) ![][]const u8 {
    const copy = try allocator.alloc([]const u8, strings.len);
    var initialized: usize = 0;
    errdefer {
        for (copy[0..initialized]) |bytes| allocator.free(bytes);
        allocator.free(copy);
    }
    for (strings, copy) |bytes, *owned| {
        owned.* = try allocator.dupe(u8, bytes);
        initialized += 1;
    }
    return copy;
}

pub const Sparse3DOutputLayout = enum {
    batch_seq,
    seq_batch,
};

pub const NativeArchHint = enum {
    none,
    whisper,
    parakeet,
    nemotron3_diarization,
    clip,
    clap,
    florence,
    layoutlmv3,
};

pub const VisionResample = enum {
    nearest,
    bilinear,
    bicubic,
};

/// Primary native weight source selected consistently by compatibility,
/// admission, export, and runtime loading. Explicit GGUF bundles retain their
/// declared route. Otherwise the canonical safetensors artifacts take
/// precedence over colocated GGUF exports, so writing `export.gguf` into a
/// model directory cannot silently change the model loaded on the next run.
pub const NativeWeightArtifactKind = enum {
    gguf,
    safetensors,
    sharded_safetensors,
};

/// SafeTensors file candidates in priority order.
pub const safetensors_candidates = [_][]const u8{
    "model.safetensors",
    "pytorch_model.safetensors",
};

pub const safetensors_index_candidates = [_][]const u8{
    "model.safetensors.index.json",
    "pytorch_model.safetensors.index.json",
};

/// Files read by `loadListingFromDir` whose paths are not necessarily retained
/// on ModelManifest. Compatibility caches must include every entry so their
/// decision describes the same metadata snapshot that listing parsed.
pub const listing_compatibility_sidecars = [_][]const u8{
    "encoder_config/config.json",
    "adapters/retrieval/adapter_config.json",
    "antfly_inference_bundle.json",
    "antfly_inference_variants.json",
    "gliner_config.json",
    "added_tokens.json",
    "clip_config.json",
    "special_tokens_map.json",
    "1_SpladePooling/config.json",
    "modules.json",
    "1_Pooling/config.json",
    "config_sentence_transformers.json",
    "processor_config.json",
    "tokenizer_config.json",
    // GLiDE detection: the readout's presence, the decision config, and the
    // NVFP4 marker that makes a checkpoint unsupported.
    glide.decision_config_file,
    glide.joint_config_file,
    glide.readout_file,
    "quant_config.json",
};

/// Resolved model configuration loaded from a model directory.
pub const ModelManifest = struct {
    managed_publication: ?[32]u8 = null,
    /// Physical directory from which this metadata snapshot was discovered.
    source_root: ?[]const u8 = null,
    source_root_inode: ?@FieldType(std.Io.File.Stat, "inode") = null,
    allocator: std.mem.Allocator,

    // Identity
    model_type: ModelType = .embedder,
    model_type_origin: ModelTypeOrigin = .default,

    // Files (allocated strings — absolute paths)
    onnx_path: ?[]const u8 = null,
    /// Selected graph name under the captured directory, before resolving its leaf symlink.
    onnx_logical_path: ?[]const u8 = null,
    safetensors_path: ?[]const u8 = null,
    safetensors_index_path: ?[]const u8 = null,
    // Borrowed from the native construction snapshot's authenticated paths.
    inkling2_shard_path: ?[]const u8 = null,
    inkling2_draft_path: ?[]const u8 = null,
    inkling2_adapter_config_path: ?[]const u8 = null,
    inkling2_adapter_weights_path: ?[]const u8 = null,
    gguf_path: ?[]const u8 = null,
    gguf_projector_path: ?[]const u8 = null,
    gliner_head_gguf_path: ?[]const u8 = null,
    gliner_head_safetensors_path: ?[]const u8 = null,
    config_path: ?[]const u8 = null,
    jina_adapter_config_path: ?[]const u8 = null,
    jina_adapter_weights_path: ?[]const u8 = null,
    /// Even an absent adapter is a captured selection, never a later default.
    jina_adapter_selection_captured: bool = false,
    model_manifest_path: ?[]const u8 = null,
    tokenizer_json_path: ?[]const u8 = null,
    vocab_txt_path: ?[]const u8 = null,
    tokenizer_config_path: ?[]const u8 = null,
    special_tokens_map_path: ?[]const u8 = null,
    preprocessor_config_path: ?[]const u8 = null,
    processor_config_path: ?[]const u8 = null,
    inference_bundle_family: []const u8 = "",
    qualified_limits_json: []const u8 = "",
    gliner_boundary_bundle: ?boundary_bundle.Parsed = null,
    gliner_boundary_config_digest: ?boundary_bundle.Digest = null,
    gliner_boundary_encoder_digest: ?boundary_bundle.Digest = null,
    gliner_boundary_tokenizer_digest: ?boundary_bundle.Digest = null,
    gliner_boundary_tokenizer_config_digest: ?boundary_bundle.Digest = null,
    tokenizer_type: ?TokenizerType = null,

    // Multimodal ONNX files (CLIP, CLAP, CLIPCLAP)
    visual_model_path: ?[]const u8 = null,
    audio_model_path: ?[]const u8 = null,
    text_projection_path: ?[]const u8 = null,
    visual_projection_path: ?[]const u8 = null,
    audio_projection_path: ?[]const u8 = null,

    // Architecture (from config.json)
    hidden_size: u32 = 768,
    /// True only after reading the selected artifact/config geometry. The
    /// compatibility default must never become an advertised vector width.
    hidden_size_resolved: bool = false,
    intermediate_size: u32 = 3072,
    max_position_embeddings: u32 = 512,
    num_hidden_layers: u32 = 12,
    num_attention_heads: u32 = 12,
    bert_vocab_size: u32 = 30522,
    bert_type_vocab_size: u32 = 2,
    bert_layer_norm_eps: f32 = 1e-12,
    bert_model_type: bert.ModelType = .bert,
    bert_pad_token_id: i64 = 0,
    bert_position_embedding_offset: u32 = 0,
    config_model_arch: []const u8 = "",
    /// Set by listing for GGUF generators with a projector, without a full parse.
    gguf_generator_gemma4: bool = false,

    // Pipeline config
    pooling: PoolingStrategy = .mean,
    normalize: bool = true,
    /// Final token projection width advertised by SentenceTransformers.
    embedding_dimension: u32 = 0,
    /// Whether prompt/task-prefix tokens participate in mean pooling.
    include_prompt: bool = true,
    embedding_profile: EmbeddingProfile = .{},
    /// Explicit EOS identity for a last-token embedding recipe. Null retains
    /// the historical tokenizer SEP fallback. Some upstream tokenizers append
    /// a different token in TemplateProcessing than tokenizer_config's EOS.
    embedding_trailing_eos_id: ?i32 = null,
    /// An explicit, content-pinned execution contract. Null preserves ordinary
    /// model precision and does not grant the Memorilla production capability.
    memorilla_profile: ?memorilla_qualification.Profile = null,
    embedding_style: EmbeddingStyle = .none,
    model_manifest_declarations: ModelManifestDeclarations = .{},
    sparse_3d_output_layout: ?Sparse3DOutputLayout = null,
    native_arch_hint: NativeArchHint = .none,
    diarization_slots: u8 = @import("nemotron3_diarization.zig").max_speakers,
    /// Fixed spatial input owned by the resolved vision preprocessor. These
    /// remain null for dynamic or unrecognized processors; callers must never
    /// infer a default merely from image modality.
    vision_target_width: ?u32 = null,
    vision_target_height: ?u32 = null,
    vision_resample: VisionResample = .bilinear,

    // Classification / NER
    media_classifier: ?@import("media_classifier_profile.zig").Profile = null,
    num_labels: u32 = 0,
    id2label: ?[][]const u8 = null,

    // Chat template (from chat_template.jinja or tokenizer_config.json)
    chat_template: ?[]const u8 = null,

    // GLiNER NER config (from gliner_config.json)
    gliner_max_width: u32 = 12,
    gliner_threshold: f32 = 0.5,
    gliner_flat_ner: bool = true,
    gliner_model_type: []const u8 = "", // "gliner2", "gliner2.5", "uniencoder", etc.
    gliner_architecture: gliner_boundary.Architecture = .unknown,
    gliner_boundary_config: ?gliner_boundary.Config = null,
    /// A span checkpoint with the supported gliner2 2.x marker contract
    /// (e.g. GLiNER2.5-Decide). Its classification runs the upstream
    /// `classifier` head on the schema_version:2 route.
    gliner_span_declared: bool = false,
    /// Exact legacy config recognition; full consumed identity still gates execution.
    gliner_specialty_profile: ?specialty_qualification.Profile = null,
    /// Shared small sidecars trigger a weight-bound rejection check at load;
    /// they never select an executor or reject an unrelated fine-tune.
    gliner_specialty_artifact_hint: ?specialty_qualification.Profile = null,
    gliner_span_encoder_family: GlinerSpanEncoderFamily = .unknown,
    gliner_span_config_digest: ?boundary_bundle.Digest = null,
    gliner_span_encoder_digest: ?boundary_bundle.Digest = null,
    gliner_span_tokenizer_digest: ?boundary_bundle.Digest = null,
    gliner_span_tokenizer_config_digest: ?boundary_bundle.Digest = null,
    gliner_span_special_tokens_digest: ?boundary_bundle.Digest = null,
    /// The config declares a valid ModernBERT Laya decision head.
    laya_declared: bool = false,
    /// Decision checkpoint with a separate 255-way readout. Format 1 is
    /// GLiDE. Format 2 additionally requires Decider's joint_config.json.
    glide_declared: bool = false,
    glide_backbone: glide.Backbone = .decoder,
    glide_vision: bool = false,
    glide_midloop: bool = false,
    decider_joint: bool = false,
    /// GLiDE sidecars are present but the variant is not servable (looped,
    /// NVFP4, unknown prompt format/pooling/attention mode, or a backbone that
    /// does not match the declaration). Such checkpoints stay decide-only and
    /// are reported incompatible rather than served as a plain backbone.
    glide_unsupported: bool = false,
    gliner_default_labels: [][]const u8 = &.{},
    gliner_relation_labels: [][]const u8 = &.{},
    gliner_relation_threshold: f32 = 0.0,
    /// Explicit document-classification contract. Legacy GLiNER checkpoints
    /// must not gain classification serving merely because they happen to
    /// contain tensors whose names start with `classifier`.
    gliner_classification_head: GlinerClassificationHead = .none,

    // GLiNER special token IDs (from added_tokens.json)
    gliner_token_p: i32 = 0, // [P] token ID
    gliner_token_c: i32 = 0, // [C] token ID
    gliner_token_l: i32 = 0, // [L] document-classification label token ID
    gliner_token_e: i32 = 0, // [E] token ID
    gliner_token_r: i32 = 0, // [R] token ID
    gliner_token_sep_struct: i32 = 0, // [SEP_STRUCT] schema separator token ID
    gliner_token_sep_text: i32 = 0, // [SEP_TEXT] token ID

    // Capabilities (from model_manifest.json)
    tasks: [][]const u8 = &.{},
    capabilities: [][]const u8 = &.{},
    inputs: [][]const u8 = &.{},

    // Special tokens (from tokenizer_config.json)
    bos_token: []const u8 = "",
    eos_token: []const u8 = "",
    unk_token: []const u8 = "",
    pad_token: []const u8 = "",
    add_bos_token: bool = false,
    add_eos_token: bool = false,

    /// Only publish geometry proved by resolved metadata. In particular,
    /// hidden_size's compatibility default is not evidence of output width.
    pub fn denseEmbeddingOutput(self: *const ModelManifest) ?struct { native_dimensions: u32, minimum_dimensions: u32 } {
        if (self.model_type != .embedder or !self.hidden_size_resolved) return null;
        const dimensions = switch (self.embedding_style) {
            // EmbeddingGemma's validated config stores the final projection
            // width in hidden_size; a pooling sidecar is not executor geometry.
            .embedding_gemma2, .qwen3_embedding, .jina_v5 => self.hidden_size,
            else => return null,
        };
        const minimum: u32 = if (self.embedding_style == .qwen3_embedding) 32 else 1;
        if (dimensions < minimum) return null;
        return .{ .native_dimensions = dimensions, .minimum_dimensions = minimum };
    }

    pub fn maxTextSequenceLength(self: *const ModelManifest) usize {
        if (self.memorilla_profile) |profile| if (memorilla_qualification.role(profile) == .encoder) return memorilla_qualification.max_text_tokens;
        if (self.embedding_style == .embedding_gemma2)
            return @min(@as(usize, self.max_position_embeddings), embedding_gemma2.official_max_input_tokens);
        if (self.gliner_boundary_config) |config| return config.max_len;
        const position_id_mode: bert.PositionIdMode = if (self.bert_model_type == .roberta)
            .roberta_padding
        else
            .absolute;
        const config = bert.Config{
            .max_position_embeddings = self.max_position_embeddings,
            .pad_token_id = self.bert_pad_token_id,
            .position_embedding_offset = self.bert_position_embedding_offset,
            .position_id_mode = position_id_mode,
        };
        return config.maxSequenceLength();
    }

    /// Copy resolved metadata without reopening artifacts or retaining the
    /// runtime publication. The copy owns every string, list, and receipt.
    pub fn clone(self: *const ModelManifest, allocator: std.mem.Allocator) !ModelManifest {
        var copy = self.*;
        copy.allocator = allocator;
        // Clear owned fields before installing any fallible copies, so an
        // allocation failure cannot free storage belonging to the source.
        const fields = @typeInfo(ModelManifest).@"struct";
        inline for (fields.field_names, fields.field_types) |field_name, field_type| {
            if (field_type == []const u8) {
                @field(copy, field_name) = "";
            } else if (field_type == ?[]const u8 or field_type == ?[][]const u8) {
                @field(copy, field_name) = null;
            } else if (field_type == [][]const u8) {
                @field(copy, field_name) = &.{};
            }
        }
        copy.embedding_profile = .{ .task_contract = self.embedding_profile.task_contract };
        copy.gliner_boundary_bundle = null;
        errdefer copy.deinit();
        inline for (fields.field_names, fields.field_types) |field_name, field_type| {
            const value = @field(self, field_name);
            if (field_type == []const u8) {
                if (value.len > 0) @field(copy, field_name) = try allocator.dupe(u8, value);
            } else if (field_type == ?[]const u8) {
                if (value) |bytes| @field(copy, field_name) = try allocator.dupe(u8, bytes);
            } else if (field_type == [][]const u8) {
                if (value.len > 0) @field(copy, field_name) = try cloneManifestStrings(allocator, value);
            } else if (field_type == ?[][]const u8) {
                if (value) |strings| @field(copy, field_name) = try cloneManifestStrings(allocator, strings);
            }
        }
        copy.embedding_profile.query = .{
            .declared = self.embedding_profile.query.declared,
            .prefix = try allocator.dupe(u8, self.embedding_profile.query.prefix),
        };
        copy.embedding_profile.document = .{
            .declared = self.embedding_profile.document.declared,
            .prefix = try allocator.dupe(u8, self.embedding_profile.document.prefix),
        };
        copy.embedding_profile.instruction_template = try allocator.dupe(u8, self.embedding_profile.instruction_template);
        if (self.gliner_boundary_bundle) |receipt| {
            const bytes = try std.json.Stringify.valueAlloc(allocator, receipt.value, .{});
            defer allocator.free(bytes);
            copy.gliner_boundary_bundle = try boundary_bundle.parse(allocator, bytes);
        }
        return copy;
    }

    /// Validate native snapshot provenance without reopening or parsing metadata.
    pub fn verifyBoundRoot(self: *const ModelManifest, io: std.Io, bound_root: []const u8) !void {
        const root = self.source_root orelse return;
        if (!std.mem.eql(u8, root, bound_root)) return error.ModelArtifactsChanging;
        if (self.source_root_inode) |inode| {
            const stat = try std.Io.Dir.cwd().statFile(io, bound_root, .{});
            if (stat.kind != .directory or inode != stat.inode) return error.ModelArtifactsChanging;
        }
    }

    fn verifySourceRoot(self: *const ModelManifest, requested: []const u8) !void {
        if (self.source_root == null) return;
        const current = try std.Io.Dir.cwd().realPathFileAlloc(std.Options.debug_io, requested, self.allocator);
        defer self.allocator.free(current);
        try self.verifyBoundRoot(std.Options.debug_io, current);
    }

    pub fn deinit(self: *ModelManifest) void {
        if (self.gliner_boundary_bundle) |*receipt| receipt.deinit();
        if (self.source_root) |p| self.allocator.free(p);
        if (self.onnx_path) |p| self.allocator.free(p);
        if (self.onnx_logical_path) |p| self.allocator.free(p);
        if (self.safetensors_path) |p| self.allocator.free(p);
        if (self.safetensors_index_path) |p| self.allocator.free(p);
        if (self.gguf_path) |p| self.allocator.free(p);
        if (self.gguf_projector_path) |p| self.allocator.free(p);
        if (self.gliner_head_gguf_path) |p| self.allocator.free(p);
        if (self.gliner_head_safetensors_path) |p| self.allocator.free(p);
        if (self.config_path) |p| self.allocator.free(p);
        if (self.jina_adapter_config_path) |p| self.allocator.free(p);
        if (self.jina_adapter_weights_path) |p| self.allocator.free(p);
        if (self.model_manifest_path) |p| self.allocator.free(p);
        if (self.tokenizer_json_path) |p| self.allocator.free(p);
        if (self.vocab_txt_path) |p| self.allocator.free(p);
        if (self.tokenizer_config_path) |p| self.allocator.free(p);
        if (self.special_tokens_map_path) |p| self.allocator.free(p);
        if (self.preprocessor_config_path) |p| self.allocator.free(p);
        if (self.processor_config_path) |p| self.allocator.free(p);
        if (self.inference_bundle_family.len > 0) self.allocator.free(self.inference_bundle_family);
        if (self.qualified_limits_json.len > 0) self.allocator.free(self.qualified_limits_json);
        if (self.visual_model_path) |p| self.allocator.free(p);
        if (self.audio_model_path) |p| self.allocator.free(p);
        if (self.text_projection_path) |p| self.allocator.free(p);
        if (self.visual_projection_path) |p| self.allocator.free(p);
        if (self.audio_projection_path) |p| self.allocator.free(p);
        if (self.id2label) |labels| {
            for (labels) |l| {
                if (l.len > 0) self.allocator.free(l);
            }
            self.allocator.free(labels);
        }
        if (self.chat_template) |t| self.allocator.free(t);
        self.embedding_profile.deinit(self.allocator);
        if (self.gliner_model_type.len > 0) self.allocator.free(self.gliner_model_type);
        if (self.config_model_arch.len > 0) self.allocator.free(self.config_model_arch);
        if (self.gliner_default_labels.len > 0) {
            for (self.gliner_default_labels) |l| self.allocator.free(l);
            self.allocator.free(self.gliner_default_labels);
        }
        if (self.gliner_relation_labels.len > 0) {
            for (self.gliner_relation_labels) |l| self.allocator.free(l);
            self.allocator.free(self.gliner_relation_labels);
        }
        if (self.tasks.len > 0) {
            for (self.tasks) |task| self.allocator.free(task);
            self.allocator.free(self.tasks);
        }
        if (self.capabilities.len > 0) {
            for (self.capabilities) |c| self.allocator.free(c);
            self.allocator.free(self.capabilities);
        }
        if (self.inputs.len > 0) {
            for (self.inputs) |input| self.allocator.free(input);
            self.allocator.free(self.inputs);
        }
        if (self.bos_token.len > 0) self.allocator.free(self.bos_token);
        if (self.eos_token.len > 0) self.allocator.free(self.eos_token);
        if (self.unk_token.len > 0) self.allocator.free(self.unk_token);
        if (self.pad_token.len > 0) self.allocator.free(self.pad_token);
    }

    /// True when this manifest resolves to a decoder-style last-token
    /// embedder (Qwen3-Embedding, Jina v5) eligible for the resident Qwen3
    /// embedding path and query/document prefix handling.
    pub fn isLastTokenDecoderEmbedder(self: *const ModelManifest) bool {
        if (self.embedding_style == .embedding_gemma2) return false;
        if (self.embedding_style != .none) return self.model_type == .embedder;
        // Legacy heuristic kept for manifests written before embedding_style
        // existed: Jina v5's last pooling + document prefix pairing.
        return self.pooling == .last and
            std.mem.eql(u8, self.embedding_profile.document.prefix, "Document: ");
    }

    pub fn embeddingTrailingEosId(self: *const ModelManifest, tokenizer_sep_id: i32) ?i32 {
        if (!self.isLastTokenDecoderEmbedder()) return null;
        return self.embedding_trailing_eos_id orelse if (tokenizer_sep_id >= 0) tokenizer_sep_id else null;
    }

    /// Query-side prefix for retrieval-query task types. Qwen3-Embedding
    /// manifests without sentence-transformers prompts (e.g. bare GGUF
    /// bundles) fall back to the model card's default retrieval instruction.
    pub fn queryPrefix(self: *const ModelManifest) []const u8 {
        return self.embedding_profile.query.prefix;
    }

    /// True when retrieval task roles alter the text presented to the model.
    /// Decoder execution style and task prefixing are deliberately separate:
    /// encoder models such as Nomic can require query/document prefixes too.
    pub fn hasEmbeddingTaskProfile(self: *const ModelManifest) bool {
        return self.embedding_profile.isResolved();
    }

    pub fn hasCapability(self: *const ModelManifest, cap: []const u8) bool {
        if (self.embedding_style == .embedding_gemma2 and std.mem.eql(u8, cap, "embedding_similarity")) return true;

        if (!self.hasSupportedGlinerRuntime()) return false;
        for (self.capabilities) |c| {
            if (std.mem.eql(u8, c, cap)) return true;
        }
        return false;
    }

    /// Explicit runtime profile, independent of enabled public tasks and the
    /// install directory's name. The integrated decoder remains a generator.
    pub fn isLightOnOcr3(self: *const ModelManifest) bool {
        return self.model_type == .generator and
            std.mem.eql(u8, self.config_model_arch, "qwen3_5") and
            self.hasCapability("lightonocr3");
    }

    pub fn hasLightOnOcr3GgufProjector(self: *const ModelManifest) bool {
        return self.isLightOnOcr3() and self.usesGgufWeights() and self.gguf_projector_path != null;
    }

    pub fn hasQwen3VlGgufProjector(self: *const ModelManifest) bool {
        return self.isQwen3VlGgufBundle() and self.usesGgufWeights() and self.gguf_projector_path != null;
    }

    /// Readers whose vision and text decoder execute through generation,
    /// shared by HTTP, embedded reads and the standalone reader command.
    /// Use the same input contract for generation discovery and media adapters.
    /// A manifest with explicit inputs owns that declaration. Legacy bundles
    /// with known artifact layouts can supply their missing input metadata.
    pub fn generationInputs(self: *const ModelManifest) []const []const u8 {
        if (self.isDiffusionGemmaGguf()) {
            return if (self.gguf_projector_path != null) &.{ "text", "image", "video" } else &.{"text"};
        }
        const gemma4 = self.gguf_generator_gemma4 or std.mem.eql(u8, self.config_model_arch, "gemma4");
        if (gemma4 and self.usesGgufWeights() and self.gguf_projector_path == null) return &.{"text"};
        if (self.inputs.len != 0) return self.inputs;
        if (gemma4 and self.gguf_projector_path != null) return &.{ "text", "image" };
        if (self.isQwen3VlGgufBundle() and !self.isQwen3VlReranker()) return &.{ "text", "image" };
        if (self.isInkling2()) {
            return if (self.usesGgufWeights() and self.gguf_projector_path == null) &.{"text"} else &.{ "text", "image" };
        }
        return &.{};
    }

    pub fn isGenerativeReader(self: *const ModelManifest) bool {
        if (self.isLightOnOcr3() and self.hasTask("read")) return true;
        if (self.model_type != .generator or self.isQwen3VlReranker()) return false;
        for (self.generationInputs()) |input| {
            if (std.mem.eql(u8, input, "image")) return true;
        }
        return false;
    }

    pub fn hasTask(self: *const ModelManifest, task: []const u8) bool {
        if (!self.hasSupportedGlinerRuntime()) return false;
        for (self.tasks) |candidate| {
            if (std.mem.eql(u8, candidate, task)) return true;
        }
        return false;
    }

    /// Declared routing only; boundary requests still require exact live-artifact
    /// qualification before any learned operation.
    pub fn isGlinerDecisionModel(self: *const ModelManifest) bool {
        if (self.gliner_architecture != .boundary and
            !(self.gliner_architecture == .span and self.gliner_span_declared)) return false;
        for (self.capabilities) |cap| if (std.mem.eql(u8, cap, "typed_decisions")) return true;
        return false;
    }

    /// Architecture recognition and runtime qualification are separate. Every
    /// serving entry point must check this before choosing a legacy GLiNER path.
    pub fn hasSupportedGlinerRuntime(self: *const ModelManifest) bool {
        const boundary = self.gliner_architecture == .boundary or std.mem.eql(u8, self.gliner_model_type, gliner_boundary.model_type);
        // A listing has neither consumed content identity nor an actual
        // backend. It cannot inherit qualification from a family-wide flag.
        return !boundary;
    }

    /// Coarse V2 load-candidate check ONLY. A true result is not advertisement
    /// or execution permission; the managed session still requires the exact
    /// closed policy and complete prepared request geometry after loading.
    /// It additionally consults only the cheap, already-parsed backbone and
    /// precision (never the weight or sidecar digests, which would require
    /// reading the artifact) so an obviously unreviewed backbone/precision
    /// combination -- e.g. small or multi while only base is reviewed --
    /// still fails fast here instead of reaching a real (and much noisier)
    /// model-load failure. A matching backbone/precision is still only a
    /// load candidate: hasQualifiedIdentity (pull-time) and require() (every
    /// request) independently gate the exact weight/sidecar bytes.
    pub fn mayLoadQualifiedGlinerBoundaryRuntime(self: *const ModelManifest) bool {
        const boundary = self.gliner_architecture == .boundary or std.mem.eql(u8, self.gliner_model_type, gliner_boundary.model_type);
        if (!boundary or !gliner_boundary.runtime_available or !gliner_qualification.hasPublishedProfiles()) return false;
        const config = self.gliner_boundary_config orelse return false;
        const precision = if (self.gliner_boundary_bundle) |receipt| receipt.value.precision else .fp32;
        return gliner_qualification.hasQualifiedBackbonePrecision(config.backbone, precision);
    }

    pub fn requireSupportedGlinerRuntime(self: *const ModelManifest) !void {
        if (!self.hasSupportedGlinerRuntime()) return error.UnsupportedGlinerBoundaryRuntime;
    }

    /// Internal architecture dispatch is distinct from public qualification.
    /// Recognizing a boundary family may select only its explicit typed loader;
    /// each loader must independently reject unavailable precision/backends.
    pub fn requireRecognizedGlinerArchitecture(self: *const ModelManifest) !void {
        if (self.gliner_architecture != .boundary and !std.mem.eql(u8, self.gliner_model_type, gliner_boundary.model_type)) return;
        if (self.gliner_architecture != .boundary) return error.InvalidGlinerBoundaryConfig;
        const config = self.gliner_boundary_config orelse return error.InvalidGlinerBoundaryConfig;
        if (config.version != gliner_boundary.config_version or config.architecture_version != gliner_boundary.architecture_version)
            return error.UnsupportedGlinerBoundaryVersion;
    }

    pub fn nativeWeightArtifactKind(self: *const ModelManifest) ?NativeWeightArtifactKind {
        if (self.gguf_path != null and self.hasExplicitGgufBundleRoute()) return .gguf;
        if (self.safetensors_path != null) return .safetensors;
        if (self.safetensors_index_path != null) return .sharded_safetensors;
        if (self.gguf_path != null) return .gguf;
        return null;
    }

    pub const JinaRetrievalAdapter = struct { config: []const u8, weights: []const u8 };

    pub fn jinaRetrievalAdapter(self: *const ModelManifest) !?JinaRetrievalAdapter {
        if (self.jina_adapter_config_path == null and self.jina_adapter_weights_path == null) return null;
        return .{ .config = self.jina_adapter_config_path orelse return error.IncompleteJinaV5Adapter, .weights = self.jina_adapter_weights_path orelse return error.IncompleteJinaV5Adapter };
    }

    pub const NativeCompanion = enum { none, gliner_gguf, gliner_safetensors, projector };

    /// The tensor store and its construction proof must select the same
    /// companion. Alternate exports never become dependencies implicitly.
    pub fn nativeCompanion(self: *const ModelManifest) NativeCompanion {
        if (!self.usesGgufWeights()) return .none;
        if (self.isSplitGlinerBundle()) return if (self.gliner_head_gguf_path != null) .gliner_gguf else .gliner_safetensors;
        if (self.gguf_projector_path != null) return .projector;
        return .none;
    }

    pub fn nativeCompanionPath(self: *const ModelManifest) ?[]const u8 {
        return switch (self.nativeCompanion()) {
            .none => null,
            .gliner_gguf => self.gliner_head_gguf_path,
            .gliner_safetensors => self.gliner_head_safetensors_path,
            .projector => self.gguf_projector_path,
        };
    }

    pub fn usesGgufWeights(self: *const ModelManifest) bool {
        const artifact = self.nativeWeightArtifactKind() orelse return false;
        return artifact == .gguf;
    }

    fn hasExplicitGgufBundleRoute(self: *const ModelManifest) bool {
        return self.isBoundaryBundle() or self.isSplitGlinerBundle() or
            std.mem.eql(u8, self.inference_bundle_family, "colqwen2_gguf_bundle/v1") or
            self.isClipclapGgufBundle() or
            self.isFlorence2GgufBundle() or
            self.isQwen3VlGgufBundle();
    }

    pub fn prefersGenerationEncodingForLateInteraction(self: *const ModelManifest) bool {
        if (self.config_model_arch.len == 0) return false;
        return gpt.isGenerativeModel(self.config_model_arch);
    }

    pub fn isSplitGlinerBundle(self: *const ModelManifest) bool {
        return self.gliner_model_type.len > 0 and self.gguf_path != null and (self.gliner_head_gguf_path != null or self.gliner_head_safetensors_path != null);
    }

    pub fn hasIncompleteGlinerBundle(self: *const ModelManifest) bool {
        if (self.isBoundaryBundle()) return self.gguf_path == null or self.gliner_boundary_bundle == null or
            self.gliner_head_gguf_path != null or self.gliner_head_safetensors_path != null;
        if (self.gliner_model_type.len == 0) return false;
        const has_encoder_gguf = self.gguf_path != null;
        const has_head = self.gliner_head_gguf_path != null or self.gliner_head_safetensors_path != null;
        return has_encoder_gguf != has_head;
    }

    pub fn isBoundaryBundle(self: *const ModelManifest) bool {
        return std.mem.eql(u8, self.inference_bundle_family, boundary_bundle.family);
    }

    pub fn verifyBoundarySidecar(self: *const ModelManifest, name: []const u8, bytes: []const u8) !void {
        if (self.gliner_boundary_bundle) |receipt| {
            const pin = try boundary_bundle.pinFor(receipt.value.files, name);
            if (bytes.len != pin.size_bytes or bytes.len > try boundary_bundle.fileLimit(name))
                return error.GlinerBoundaryArtifactMismatch;
            try boundary_bundle.Digest.of(bytes).verify(pin);
        }
        if (self.gliner_architecture == .boundary) {
            const expected = if (std.mem.eql(u8, name, "config.json")) self.gliner_boundary_config_digest else if (std.mem.eql(u8, name, "encoder_config/config.json")) self.gliner_boundary_encoder_digest else if (std.mem.eql(u8, name, "tokenizer.json")) self.gliner_boundary_tokenizer_digest else if (std.mem.eql(u8, name, "tokenizer_config.json")) self.gliner_boundary_tokenizer_config_digest else return error.InvalidGlinerBoundaryBundle;
            if (expected) |digest| try boundary_bundle.Digest.of(bytes).verify(.{ .path = name, .size_bytes = digest.size_bytes, .sha256 = &digest.sha256 });
        }
    }

    pub fn boundarySidecarDigests(self: *const ModelManifest) ![4]boundary_bundle.Digest {
        return .{
            self.gliner_boundary_config_digest orelse return error.InvalidGlinerBoundaryBundle,
            self.gliner_boundary_encoder_digest orelse return error.InvalidGlinerBoundaryBundle,
            self.gliner_boundary_tokenizer_digest orelse return error.InvalidGlinerBoundaryBundle,
            self.gliner_boundary_tokenizer_config_digest orelse return error.InvalidGlinerBoundaryBundle,
        };
    }

    pub fn glinerSpanSidecars(self: *const ModelManifest) !specialty_qualification.Sidecars {
        return .{
            .config = self.gliner_span_config_digest orelse return error.InvalidGlinerSpecialtySidecars,
            .encoder_config = self.gliner_span_encoder_digest orelse return error.InvalidGlinerSpecialtySidecars,
            .tokenizer = self.gliner_span_tokenizer_digest orelse return error.InvalidGlinerSpecialtySidecars,
            .tokenizer_config = self.gliner_span_tokenizer_config_digest orelse return error.InvalidGlinerSpecialtySidecars,
            .special_tokens_map = self.gliner_span_special_tokens_digest,
        };
    }

    pub fn isColqwenBundle(self: *const ModelManifest) bool {
        if (std.mem.eql(u8, self.inference_bundle_family, "colqwen2_gguf_bundle/v1")) return true;
        if (!self.hasCapability("colqwen") and !self.hasCapability("multimodal_late_interaction")) return false;
        if (self.config_model_arch.len == 0) return false;
        return std.mem.eql(u8, self.config_model_arch, "qwen2") or std.mem.eql(u8, self.config_model_arch, "qwen2_vl");
    }

    pub fn hasIncompleteColqwenBundle(self: *const ModelManifest) bool {
        if (!self.isColqwenBundle()) return false;
        return self.gguf_path == null or
            self.config_path == null or
            self.model_manifest_path == null or
            self.tokenizer_json_path == null or
            self.tokenizer_config_path == null or
            self.preprocessor_config_path == null or
            self.processor_config_path == null;
    }

    pub fn isClipclapGgufBundle(self: *const ModelManifest) bool {
        return std.mem.eql(u8, self.inference_bundle_family, "clipclap_gguf_bundle/v1");
    }

    pub fn hasIncompleteClipclapGgufBundle(self: *const ModelManifest) bool {
        if (!self.isClipclapGgufBundle()) return false;
        return self.gguf_path == null or
            self.audio_model_path == null or
            self.model_manifest_path == null or
            self.tokenizer_json_path == null or
            self.tokenizer_config_path == null or
            self.processor_config_path == null;
    }

    pub fn isFlorence2GgufBundle(self: *const ModelManifest) bool {
        return std.mem.eql(u8, self.inference_bundle_family, "florence2_gguf_bundle/v1");
    }

    pub fn hasIncompleteFlorence2GgufBundle(self: *const ModelManifest) bool {
        if (!self.isFlorence2GgufBundle()) return false;
        // The authenticated variant declares the reader contract. Execution
        // consumes the configuration, tokenizer and preprocessor below;
        // model_manifest.json is optional metadata, including for older
        // managed receipts that did not publish it as an artifact.
        return self.gguf_path == null or
            self.config_path == null or
            self.tokenizer_json_path == null or
            self.tokenizer_config_path == null or
            self.preprocessor_config_path == null;
    }

    pub fn isQwen3VlGgufBundle(self: *const ModelManifest) bool {
        return std.mem.eql(u8, self.inference_bundle_family, qwen3_vl_gguf_bundle_family) or
            self.isQwen3VlRerankerGgufBundle();
    }

    pub fn isQwen3VlRerankerGgufBundle(self: *const ModelManifest) bool {
        return std.mem.eql(u8, self.inference_bundle_family, qwen3_vl_reranker_gguf_bundle_family);
    }

    pub fn isQwen3VlRerankerSafetensorsBundle(self: *const ModelManifest) bool {
        return std.mem.eql(u8, self.inference_bundle_family, qwen3_vl_reranker_safetensors_bundle_family);
    }

    pub fn isDiffusionGemmaGguf(self: *const ModelManifest) bool {
        return self.usesGgufWeights() and (std.mem.eql(u8, self.config_model_arch, "diffusion_gemma") or
            std.mem.eql(u8, self.config_model_arch, "diffusion-gemma"));
    }

    pub fn isQwen4(self: *const ModelManifest) bool {
        return std.mem.eql(u8, self.config_model_arch, "qwen4_moe") or std.mem.eql(u8, self.config_model_arch, "qwen4exp");
    }

    pub fn hasQwen4CudaWeights(self: *const ModelManifest) bool {
        return self.usesGgufWeights() or self.nativeWeightArtifactKind() == .sharded_safetensors;
    }

    pub fn isInkling2(self: *const ModelManifest) bool {
        return std.mem.eql(u8, self.config_model_arch, inkling2_architecture);
    }

    pub fn isQwen3VlGenerationSafetensorsBundle(self: *const ModelManifest) bool {
        return std.mem.eql(u8, self.inference_bundle_family, qwen3_vl_safetensors_bundle_family);
    }

    pub fn isQwen3VlReranker(self: *const ModelManifest) bool {
        return self.isQwen3VlRerankerGgufBundle() or
            self.isQwen3VlRerankerSafetensorsBundle() or
            (self.model_type == .reranker and
                (std.mem.eql(u8, self.config_model_arch, "qwen3_vl") or
                    std.mem.eql(u8, self.config_model_arch, "qwen3vl")));
    }

    /// Text-only Qwen3 rerankers use the causal decoder with a generative
    /// yes/no score head. They must not inherit the last-token embedding or
    /// CLS cross-encoder contracts merely because the backbone is shared.
    pub fn isQwen3TextReranker(self: *const ModelManifest) bool {
        return self.model_type == .reranker and
            std.mem.eql(u8, self.config_model_arch, "qwen3");
    }

    pub fn isQwen3GenerativeReranker(self: *const ModelManifest) bool {
        return self.isQwen3TextReranker() or self.isQwen3VlReranker();
    }

    pub fn isQwen3VlBundle(self: *const ModelManifest) bool {
        return self.isQwen3VlGgufBundle() or
            self.isQwen3VlGenerationSafetensorsBundle() or
            self.isQwen3VlRerankerSafetensorsBundle();
    }

    pub fn hasIncompleteQwen3VlGgufBundle(self: *const ModelManifest) bool {
        if (self.isQwen3VlGenerationSafetensorsBundle()) {
            return self.safetensors_path == null or
                self.config_path == null or
                self.tokenizer_json_path == null or
                self.tokenizer_config_path == null or
                self.preprocessor_config_path == null;
        }
        if (self.isQwen3VlRerankerSafetensorsBundle()) {
            return self.safetensors_path == null or
                self.config_path == null or
                self.tokenizer_json_path == null or
                self.tokenizer_config_path == null or
                self.preprocessor_config_path == null;
        }
        if (!self.isQwen3VlGgufBundle()) return false;
        return self.gguf_path == null or
            self.gguf_projector_path == null or
            self.config_path == null or
            self.tokenizer_json_path == null or
            self.tokenizer_config_path == null or
            self.preprocessor_config_path == null;
    }

    pub fn hasInput(self: *const ModelManifest, input: []const u8) bool {
        for (self.inputs) |candidate| {
            if (std.mem.eql(u8, candidate, input)) return true;
        }
        return false;
    }
};

/// ONNX file candidates in priority order.
const onnx_candidates = [_][]const u8{
    "text_model.onnx",
    "text_model_f16.onnx",
    "text_model_i8.onnx",
    "model.onnx",
    "model_f16.onnx",
    "model_i8.onnx",
    "model_i8-st.onnx",
    "model_i4.onnx",
    "model_quantized.onnx",
    "decoder_model_merged.onnx",
    "decoder_model_merged_fp16.onnx",
    "decoder_model_merged_quantized.onnx",
    "decoder_model_merged_q4.onnx",
    "decoder_model_merged_q4f16.onnx",
    "encoder.onnx",
};

/// Visual model candidates for CLIP/SigLIP.
const visual_model_candidates = [_][]const u8{
    "visual_model.onnx",
    "visual_model_f16.onnx",
    "visual_model_i8.onnx",
    "visual_model_quantized.onnx",
    "vision_model.onnx",
    "vision_model_f16.onnx",
    "vision_model_i8.onnx",
    "vision_model_quantized.onnx",
    "vision_encoder.onnx",
    "vision_encoder_fp16.onnx",
    "vision_encoder_quantized.onnx",
    "vision_encoder_q4.onnx",
    "vision_encoder_q4f16.onnx",
};

/// Audio model candidates for CLAP.
const audio_model_candidates = [_][]const u8{
    "audio_model.onnx",
    "audio_model_quantized.onnx",
    "audio_model_fp16.onnx",
    "audio_encoder.onnx",
};

/// Audio projection candidates for CLIPCLAP.
const text_projection_candidates = [_][]const u8{
    "text_projection.onnx",
};

const visual_projection_candidates = [_][]const u8{
    "visual_projection.onnx",
};

const audio_projection_candidates = [_][]const u8{
    "audio_projection.onnx",
};

/// Subdirectories to search for ONNX files.
const onnx_subdirs = [_][]const u8{ "", "onnx" };

/// Optional metadata files may be malformed or use fields newer than this
/// binary understands. Keep those paths best-effort, but never reinterpret
/// resource exhaustion as absent metadata.
fn ignoreNonResourceMetadataError(result: anytype) !void {
    const metadata_result: anyerror!void = result;
    metadata_result catch |err| switch (err) {
        error.OutOfMemory, error.ChecksumMismatch, error.InvalidManagedDownload => return err,
        error.InvalidGlinerBoundaryConfig,
        error.UnsupportedGlinerArchitecture,
        error.UnsupportedGlinerBoundaryVersion,
        error.UnsupportedGlinerBoundaryEncoder,
        error.UnsupportedGlinerBoundaryConfiguration,
        error.UnsupportedGlinerBoundaryBundle,
        error.InvalidGlinerBoundaryBundle,
        error.GlinerBoundaryArtifactMismatch,
        error.GlinerBoundaryBundleLimitExceeded,
        error.MissingGlinerBoundaryEncoderConfig,
        => return err,
        else => return,
    };
}

/// Antfly contracts distinguish an unsupported family from a broken known family.
const BundleParseResult = enum { applied, unsupported_family };

fn parseBundleObject(allocator: std.mem.Allocator, bytes: []const u8) !std.json.Parsed(std.json.Value) {
    const parsed = std.json.parseFromSlice(std.json.Value, allocator, bytes, .{}) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidInferenceBundle,
    };
    if (parsed.value != .object) {
        parsed.deinit();
        return error.InvalidInferenceBundle;
    }
    return parsed;
}

const ArtifactCatalog = struct {
    allocator: std.mem.Allocator,
    model_dir_path: []const u8,
    receipt: ?managed_receipt.ValidatedReceipt = null,
    physical_root: ?[:0]const u8 = null,
    root_inode: ?@FieldType(std.Io.File.Stat, "inode") = null,

    fn storageRoot(self: *const ArtifactCatalog) []const u8 {
        return self.physical_root orelse self.model_dir_path;
    }

    fn initPublished(
        allocator: std.mem.Allocator,
        model_dir_path: []const u8,
    ) !ArtifactCatalog {
        const physical_root = try std.Io.Dir.cwd().realPathFileAlloc(std.Options.debug_io, model_dir_path, allocator);
        errdefer allocator.free(physical_root);
        return .{
            .allocator = allocator,
            .model_dir_path = model_dir_path,
            .physical_root = physical_root,
            .root_inode = (try std.Io.Dir.cwd().statFile(std.Options.debug_io, physical_root, .{})).inode,
            .receipt = try managed_receipt.loadValidated(
                allocator,
                std.Options.debug_io,
                physical_root,
            ),
        };
    }

    fn initPlan(
        allocator: std.mem.Allocator,
        model_dir_path: []const u8,
    ) !ArtifactCatalog {
        const physical_root = try std.Io.Dir.cwd().realPathFileAlloc(std.Options.debug_io, model_dir_path, allocator);
        errdefer allocator.free(physical_root);
        return .{
            .allocator = allocator,
            .model_dir_path = model_dir_path,
            .physical_root = physical_root,
            .root_inode = (try std.Io.Dir.cwd().statFile(std.Options.debug_io, physical_root, .{})).inode,
            .receipt = try managed_receipt.loadValidatedPlan(
                allocator,
                std.Options.debug_io,
                physical_root,
            ),
        };
    }

    pub fn deinit(self: *ArtifactCatalog) void {
        if (self.receipt) |*receipt| receipt.deinit();
        if (self.physical_root) |root| self.allocator.free(root);
        self.* = undefined;
    }

    fn find(self: *const ArtifactCatalog, relative_path: []const u8) ?*const managed_receipt.ValidatedArtifact {
        if (self.receipt) |*receipt| {
            if (receipt.parsed.value.source) |source| {
                if (source.selected_format != null and std.mem.eql(u8, source.selected_format.?, "onnx") and
                    std.mem.indexOfScalar(u8, relative_path, '/') == null and
                    !std.mem.eql(u8, relative_path, "model_manifest.json") and
                    !std.mem.endsWith(u8, relative_path, ".onnx"))
                {
                    // Export-local tokenizer/configuration takes precedence;
                    // resolve only files authenticated by the managed receipt.
                    for (receipt.artifacts) |artifact| {
                        if (!std.mem.endsWith(u8, artifact.path, ".onnx")) continue;
                        const directory = std.fs.path.dirname(artifact.path) orelse continue;
                        var path_buf: [4096]u8 = undefined;
                        const local = std.fmt.bufPrint(&path_buf, "{s}/{s}", .{ directory, relative_path }) catch continue;
                        if (receipt.find(local)) |found| return found;
                        // Select the export's tokenizer before falling back to
                        // a different format at the repository root. This also
                        // keeps metadata parsing and admission on that choice.
                        if (std.mem.eql(u8, relative_path, "tokenizer.json")) {
                            const vocab = std.fmt.bufPrint(&path_buf, "{s}/vocab.txt", .{directory}) catch continue;
                            if (receipt.find(vocab) != null) return null;
                        }
                    }
                }
            }
            return receipt.find(relative_path);
        }
        return null;
    }

    /// Managed origin is a rejection obligation, never execution permission.
    fn expectedSpecialtyProfile(self: *const ArtifactCatalog) !?specialty_qualification.Profile {
        if (self.receipt) |*receipt| if (receipt.parsed.value.source) |source| {
            const profile = specialty_qualification.profileForRepository(source.owner, source.name) orelse return null;
            try specialty_qualification.requireManagedSource(profile, source.resolved_revision, source.selected_format);
            return profile;
        };
        return null;
    }

    /// A shared sidecar pair only hints that load-time weight authentication
    /// may be needed. Unrelated modern wrappers and fine-tunes remain valid.
    fn specialtyArtifactHint(self: *const ArtifactCatalog) !?specialty_qualification.Profile {
        const encoder = try self.readOptionalUnchecked("encoder_config/config.json") orelse return null;
        defer self.allocator.free(encoder);
        const encoder_digest = boundary_bundle.Digest.of(encoder);
        var known_encoder = false;
        for (specialty_qualification.artifacts) |artifact| {
            encoder_digest.verify(artifact.encoder_config) catch continue;
            known_encoder = true;
            break;
        }
        if (!known_encoder) return null;
        const tokenizer_config = try self.readOptionalUnchecked("tokenizer_config.json") orelse return null;
        defer self.allocator.free(tokenizer_config);
        return specialty_qualification.profileForSmallSidecars(encoder_digest, boundary_bundle.Digest.of(tokenizer_config));
    }

    fn readOptional(self: *const ArtifactCatalog, name: []const u8) !?[]u8 {
        const bytes = try self.readOptionalUnchecked(name);
        errdefer if (bytes) |value| self.allocator.free(value);
        if (std.mem.eql(u8, name, "config.json")) {
            if (try self.expectedSpecialtyProfile()) |expected| {
                const config = bytes orelse return error.UnsupportedGlinerSpecialtyArtifact;
                if (specialty_qualification.profileForConfig(boundary_bundle.Digest.of(config)) != expected)
                    return error.UnsupportedGlinerSpecialtyArtifact;
            }
        }
        return bytes;
    }

    fn readOptionalUnchecked(self: *const ArtifactCatalog, name: []const u8) !?[]u8 {
        if (self.receipt != null) {
            const artifact = self.find(name) orelse return null;
            const bytes = try c_file.readFile(self.allocator, artifact.canonical_path);
            errdefer self.allocator.free(bytes);
            try managed_receipt.verifyArtifactBytes(artifact, bytes);
            return bytes;
        }
        return c_file.readFileFromDir(self.allocator, self.storageRoot(), name) catch |err| switch (err) {
            error.FileNotFound => return null,
            else => return err,
        };
    }

    fn exists(self: *const ArtifactCatalog, relative_path: []const u8) !bool {
        if (self.receipt != null) return self.find(relative_path) != null;
        return c_file.fileExistsInDirChecked(self.allocator, self.storageRoot(), relative_path);
    }

    /// Retain model format, logical name and external-data directory under a
    /// physical parent. Constructors bind the leaf independently; resolving the
    /// leaf here would discard context for extensionless content-addressed blobs.
    fn resolveSource(self: *const ArtifactCatalog, relative: []const u8) !?[]u8 {
        const canonical = (try self.resolve(relative)) orelse return null;
        if (!std.mem.endsWith(u8, relative, ".onnx") and !std.mem.endsWith(u8, relative, ".gguf")) return canonical;
        defer self.allocator.free(canonical);
        return try self.logicalModelPath(relative);
    }

    fn logicalModelPath(self: *const ArtifactCatalog, relative: []const u8) ![]u8 {
        const member = if (self.receipt != null) self.find(relative).?.path else relative;
        const parent = try std.fs.path.join(self.allocator, &.{ self.storageRoot(), std.fs.path.dirname(member) orelse "." });
        defer self.allocator.free(parent);
        const physical_parent = try std.Io.Dir.cwd().realPathFileAlloc(std.Options.debug_io, parent, self.allocator);
        defer self.allocator.free(physical_parent);
        return try std.fs.path.join(self.allocator, &.{ physical_parent, std.fs.path.basename(member) });
    }

    fn resolve(self: *const ArtifactCatalog, relative_path: []const u8) !?[]u8 {
        if (self.receipt != null) {
            const artifact = self.find(relative_path) orelse return null;
            return @as(?[]u8, try self.allocator.dupe(u8, artifact.canonical_path));
        }
        return managed_receipt.resolveContainedArtifactPath(
            self.allocator,
            std.Options.debug_io,
            self.storageRoot(),
            relative_path,
        ) catch |err| switch (err) {
            error.FileNotFound, error.NotDir => return null,
            else => return err,
        };
    }
};

/// A direct GGUF path still belongs to the nearest managed model ancestor, if
/// one exists. Preserve standalone-file support while preventing an absolute
/// path from bypassing an in-progress marker or selecting an unreceipted file
/// inside a managed publication.
const DirectGgufArtifact = struct {
    allocator: std.mem.Allocator,
    path: ?[]u8,
    requested_path: []u8,
    catalog: ArtifactCatalog,

    fn init(allocator: std.mem.Allocator, requested_path: []const u8) !DirectGgufArtifact {
        const resolved_requested_path = try managed_receipt.resolveRequestedFilePath(
            allocator,
            std.Options.debug_io,
            requested_path,
        );
        errdefer allocator.free(resolved_requested_path);
        const canonical_path = try managed_receipt.resolveRegularFilePath(
            allocator,
            std.Options.debug_io,
            resolved_requested_path,
        );
        errdefer allocator.free(canonical_path);

        var ancestor = std.fs.path.dirname(resolved_requested_path) orelse ".";
        while (true) {
            if (try managed_receipt.loadValidated(
                allocator,
                std.Options.debug_io,
                ancestor,
            )) |receipt| {
                var catalog = ArtifactCatalog{
                    .allocator = allocator,
                    .model_dir_path = ancestor,
                    .receipt = receipt,
                };
                errdefer catalog.deinit();

                var relative_start = ancestor.len;
                while (relative_start < resolved_requested_path.len and
                    std.fs.path.isSep(resolved_requested_path[relative_start]))
                {
                    relative_start += 1;
                }
                const relative_path = try allocator.dupe(u8, resolved_requested_path[relative_start..]);
                defer allocator.free(relative_path);
                for (relative_path) |*byte| {
                    if (std.fs.path.isSep(byte.*)) byte.* = '/';
                }
                const artifact = receipt.find(relative_path) orelse
                    return error.ModelArtifactNotPublished;
                if (!std.mem.eql(u8, artifact.canonical_path, canonical_path))
                    return error.ModelArtifactNotPublished;
                return .{
                    .allocator = allocator,
                    .path = canonical_path,
                    .requested_path = resolved_requested_path,
                    .catalog = catalog,
                };
            }

            const parent = std.fs.path.dirname(ancestor) orelse break;
            if (std.mem.eql(u8, parent, ancestor)) break;
            ancestor = parent;
        }

        // An alias outside the installation still inherits the target's
        // receipt. Check requested ancestors first so an unlisted/escaping
        // file inside a managed directory cannot become an unmanaged alias.
        if (!std.mem.eql(u8, resolved_requested_path, canonical_path)) {
            const target = try DirectGgufArtifact.init(allocator, canonical_path);
            allocator.free(canonical_path);
            allocator.free(resolved_requested_path);
            return target;
        }
        return .{
            .allocator = allocator,
            .path = canonical_path,
            .requested_path = resolved_requested_path,
            .catalog = .{
                .allocator = allocator,
                .model_dir_path = std.fs.path.dirname(resolved_requested_path) orelse ".",
            },
        };
    }

    fn takePath(self: *DirectGgufArtifact) []u8 {
        const path = self.path.?;
        self.path = null;
        return path;
    }

    pub fn deinit(self: *DirectGgufArtifact) void {
        self.catalog.deinit();
        if (self.path) |path| self.allocator.free(path);
        self.allocator.free(self.requested_path);
        self.* = undefined;
    }
};

fn readOptionalMetadataFile(
    allocator: std.mem.Allocator,
    model_dir_path: []const u8,
    name: []const u8,
) !?[]u8 {
    var catalog = try ArtifactCatalog.initPublished(allocator, model_dir_path);
    defer catalog.deinit();
    return catalog.readOptional(name);
}

test "optional metadata preserves non-missing open failures" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "not-a-directory", .data = "file" });

    const model_path = try std.fs.path.join(allocator, &.{
        ".zig-cache",
        "tmp",
        tmp.sub_path[0..],
        "not-a-directory",
    });
    defer allocator.free(model_path);

    try std.testing.expectError(
        error.NotDir,
        readOptionalMetadataFile(allocator, model_path, "model_manifest.json"),
    );
}

/// Load a model manifest by inspecting the directory contents and parsing configs.
pub fn loadFromDir(allocator: std.mem.Allocator, model_dir_path: []const u8) !ModelManifest {
    return loadDirectory(allocator, model_dir_path, .execution);
}

pub const MetadataPurpose = enum { execution, listing, reader_admission };

fn loadDirectory(allocator: std.mem.Allocator, model_dir_path: []const u8, purpose: MetadataPurpose) !ModelManifest {
    if (std.mem.endsWith(u8, model_dir_path, ".gguf")) {
        var direct = try DirectGgufArtifact.init(allocator, model_dir_path);
        defer direct.deinit();
        var manifest = ModelManifest{ .allocator = allocator, .managed_publication = if (direct.catalog.receipt) |receipt| receipt.publication_generation else null };
        errdefer manifest.deinit();
        manifest.gguf_path = direct.takePath();
        try ignoreNonResourceMetadataError(applyGgufTokenizerMetadata(
            &manifest,
            allocator,
            &direct.catalog,
            direct.catalog.model_dir_path,
            manifest.gguf_path.?,
        ));
        try applyImplicitModelTypeHints(&manifest, model_dir_path);
        try finalizeEmbeddingProfile(&manifest);
        return manifest;
    }

    var catalog = try ArtifactCatalog.initPublished(allocator, model_dir_path);
    defer catalog.deinit();
    return loadFromCatalog(allocator, &catalog, purpose);
}

/// Discover a directory source with physical IO and logical task hints kept
/// separate. The requested alias is checked before publishing the snapshot,
/// but is never reopened for metadata or weight discovery.
pub fn loadFromDirectorySource(allocator: std.mem.Allocator, physical_dir: []const u8, requested_dir: []const u8) !ModelManifest {
    var catalog = try ArtifactCatalog.initPublished(allocator, physical_dir);
    defer catalog.deinit();
    catalog.model_dir_path = requested_dir;
    return loadFromCatalog(allocator, &catalog, .execution);
}

/// Parse execution/admission metadata under the same construction fence as
/// weights. A receipt captured before a rename cannot authenticate sidecars
/// reopened from the replacement installation.
pub fn loadBoundFromDir(a: std.mem.Allocator, io: std.Io, path: []const u8, expected: ?[32]u8, comptime listing: bool) !ModelManifest {
    return loadBoundMetadata(a, io, path, expected, if (listing) .listing else .execution);
}

pub fn loadBoundMetadata(a: std.mem.Allocator, io: std.Io, path: []const u8, expected: ?[32]u8, purpose: MetadataPurpose) !ModelManifest {
    var lease = try @import("../registry/publication_lease.zig").Lease.shared(a, io, path);
    defer lease.deinit(io);
    if (!std.meta.eql(expected, try managed_receipt.publicationGeneration(a, io, path))) return error.ModelArtifactsChanging;
    var manifest = switch (purpose) {
        .listing => try loadListingFromDir(a, path),
        .execution => try loadDirectory(a, path, .execution),
        .reader_admission => try loadDirectory(a, path, .reader_admission),
    };
    errdefer manifest.deinit();
    if (!std.meta.eql(expected, manifest.managed_publication) or !std.meta.eql(expected, try managed_receipt.publicationGeneration(a, io, path))) return error.ModelArtifactsChanging;
    return manifest;
}

/// Probe an explicit Antfly capability without opening architecture or tokenizer
/// sidecars. Executor dispatch must leave unrelated models' preflight ordering
/// and bounded allocations to their own executor. Managed publication receipts
/// remain authoritative for the declaration file.
pub fn hasDeclaredCapability(allocator: std.mem.Allocator, model_dir_path: []const u8, capability: []const u8) !bool {
    if (std.mem.endsWith(u8, model_dir_path, ".gguf")) return false;
    const bytes = try readOptionalMetadataFile(allocator, model_dir_path, "model_manifest.json") orelse return false;
    defer allocator.free(bytes);
    var manifest = ModelManifest{ .allocator = allocator };
    defer manifest.deinit();
    try parseModelManifestDeclarations(&manifest, allocator, bytes, .capability_probe);
    return manifest.hasCapability(capability);
}

test "declared capability probe does not parse architecture or tokenizer sidecars" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(path);
    try tmp.dir.writeFile(io, .{ .sub_path = "config.json", .data = "not JSON" });
    try tmp.dir.writeFile(io, .{ .sub_path = "tokenizer.json", .data = "not JSON" });
    try std.testing.expect(!try hasDeclaredCapability(a, path, "typed_decisions"));
    try tmp.dir.writeFile(io, .{ .sub_path = "model_manifest.json", .data = "{\"type\":\"recognizer\",\"capabilities\":[\"classification\"]}" });
    try std.testing.expect(!try hasDeclaredCapability(a, path, "typed_decisions"));
    try tmp.dir.writeFile(io, .{ .sub_path = "model_manifest.json", .data = "{\"type\":\"classifier\",\"capabilities\":[\"typed_decisions\"]}" });
    try std.testing.expect(try hasDeclaredCapability(a, path, "typed_decisions"));
    try tmp.dir.writeFile(io, .{ .sub_path = "model_manifest.json", .data = "{\"capabilities\":false}" });
    try std.testing.expectError(error.InvalidModelManifest, hasDeclaredCapability(a, path, "typed_decisions"));
}

/// Load a private pull staging directory from its validated artifact plan.
/// This API must only be used while holding the corresponding pull lock.
pub fn loadFromManagedPlanDir(allocator: std.mem.Allocator, model_dir_path: []const u8) !ModelManifest {
    var catalog = try ArtifactCatalog.initPlan(allocator, model_dir_path);
    defer catalog.deinit();
    return loadFromCatalog(allocator, &catalog, .execution);
}

fn parseBoundaryConfigFromCatalog(
    manifest: *ModelManifest,
    allocator: std.mem.Allocator,
    catalog: *const ArtifactCatalog,
    config_bytes: []const u8,
) !bool {
    const architecture = try gliner_boundary.detectArchitecture(allocator, config_bytes);
    if (architecture != .boundary) {
        manifest.gliner_architecture = architecture;
        if (architecture == .span) {
            manifest.gliner_span_declared = try gliner_boundary.declaresSpanArchitecture(allocator, config_bytes);
            manifest.gliner_span_config_digest = boundary_bundle.Digest.of(config_bytes);
            manifest.gliner_specialty_profile = specialty_qualification.profileForConfig(manifest.gliner_span_config_digest.?);
        }
        return false;
    }
    const encoder_bytes = try catalog.readOptional("encoder_config/config.json") orelse
        return error.MissingGlinerBoundaryEncoderConfig;
    defer allocator.free(encoder_bytes);
    const config = try gliner_boundary.parseConfig(allocator, config_bytes, encoder_bytes);
    const owned_arch = try allocator.dupe(u8, "extractor");
    errdefer allocator.free(owned_arch);
    const owned_type = try allocator.dupe(u8, gliner_boundary.model_type);
    replaceOwnedString(allocator, &manifest.config_model_arch, owned_arch);
    replaceOwnedString(allocator, &manifest.gliner_model_type, owned_type);
    manifest.gliner_architecture = .boundary;
    manifest.gliner_boundary_config = config;
    manifest.gliner_boundary_config_digest = boundary_bundle.Digest.of(config_bytes);
    manifest.gliner_boundary_encoder_digest = boundary_bundle.Digest.of(encoder_bytes);
    manifest.hidden_size = config.encoder.hidden_size;
    manifest.intermediate_size = config.encoder.intermediate_size;
    manifest.num_hidden_layers = config.encoder.num_hidden_layers;
    manifest.num_attention_heads = config.encoder.num_attention_heads;
    manifest.bert_vocab_size = config.encoder.vocab_size;
    manifest.bert_type_vocab_size = 0;
    manifest.bert_layer_norm_eps = config.encoder.layer_norm_eps;
    manifest.bert_pad_token_id = config.encoder.pad_token_id;
    manifest.max_position_embeddings = config.encoder.max_position_embeddings;
    manifest.model_type = .extractor;
    manifest.model_type_origin = .config;
    return true;
}

/// Published span GLiNER checkpoints keep the DeBERTa geometry in a nested
/// encoder config. The wrapper config describes only the span head.
fn parseSpanEncoderConfigFromCatalog(
    manifest: *ModelManifest,
    allocator: std.mem.Allocator,
    catalog: *const ArtifactCatalog,
    wrapper_config: []const u8,
) !void {
    if (manifest.gliner_architecture != .span or
        !std.mem.eql(u8, manifest.config_model_arch, "extractor")) return;
    const bytes = try catalog.readOptional("encoder_config/config.json") orelse {
        // Older span bundles put complete encoder geometry in config.json.
        // Native bundles whose wrapper omits it need the nested sidecar.
        if (try catalog.exists("model.safetensors")) {
            const parsed = try std.json.parseFromSlice(std.json.Value, allocator, wrapper_config, .{});
            defer parsed.deinit();
            if (parsed.value != .object) return error.MissingGlinerSpanEncoderConfig;
            inline for (.{ "hidden_size", "intermediate_size", "num_hidden_layers", "num_attention_heads", "vocab_size", "max_position_embeddings" }) |field| {
                const value = parsed.value.object.get(field) orelse return error.MissingGlinerSpanEncoderConfig;
                if (jsonU32(value) == null) return error.MissingGlinerSpanEncoderConfig;
            }
        }
        return;
    };
    defer allocator.free(bytes);
    manifest.gliner_span_encoder_digest = boundary_bundle.Digest.of(bytes);
    const parsed = std.json.parseFromSlice(std.json.Value, allocator, bytes, .{}) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidGlinerSpanEncoderConfig,
    };
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidGlinerSpanEncoderConfig;
    const obj = parsed.value.object;
    const model_type = obj.get("model_type") orelse return error.InvalidGlinerSpanEncoderConfig;
    if (model_type != .string) return error.InvalidGlinerSpanEncoderConfig;

    // A declared native span wrapper is a complete executable contract:
    // never let architecture defaults fill missing geometry. Older wrappers
    // without the declared SpanExtractor contract may still carry only the
    // four historical DeBERTa dimensions for ONNX/catalog discovery.
    if (manifest.gliner_span_declared or manifest.gliner_specialty_profile != null) {
        inline for (.{ "hidden_size", "intermediate_size", "num_hidden_layers", "num_attention_heads", "vocab_size", "max_position_embeddings" }) |field| {
            const value = obj.get(field) orelse return error.InvalidGlinerSpanEncoderConfig;
            const number = jsonU32(value) orelse return error.InvalidGlinerSpanEncoderConfig;
            if (number == 0) return error.InvalidGlinerSpanEncoderConfig;
        }
    }

    if (deberta.isDebertaModel(model_type.string)) {
        const config = try deberta.parseConfig(allocator, bytes);
        const pad_token_id = if (obj.get("pad_token_id")) |value|
            jsonU32(value) orelse return error.InvalidGlinerSpanEncoderConfig
        else if (manifest.gliner_span_declared or manifest.gliner_specialty_profile != null)
            return error.InvalidGlinerSpanEncoderConfig
        else
            @as(u32, @intCast(@max(manifest.bert_pad_token_id, 0)));
        if (config.hidden_size % config.num_attention_heads != 0 or pad_token_id >= config.vocab_size)
            return error.InvalidGlinerSpanEncoderConfig;
        manifest.gliner_span_encoder_family = .deberta;
        manifest.hidden_size = config.hidden_size;
        manifest.intermediate_size = config.intermediate_size;
        manifest.num_hidden_layers = config.num_hidden_layers;
        manifest.num_attention_heads = config.num_attention_heads;
        manifest.bert_vocab_size = config.vocab_size;
        manifest.bert_type_vocab_size = 0;
        manifest.bert_layer_norm_eps = config.layer_norm_eps;
        manifest.bert_pad_token_id = pad_token_id;
        manifest.max_position_embeddings = config.max_position_embeddings;
        return;
    }
    if (modern_bert.isModernBertModel(model_type.string)) {
        inline for (.{ "attention_bias", "mlp_bias", "norm_bias" }) |field| {
            const value = obj.get(field) orelse return error.InvalidGlinerSpanEncoderConfig;
            if (value != .bool or value.bool) return error.UnsupportedGlinerSpanEncoder;
        }
        const tied = obj.get("tie_word_embeddings") orelse return error.InvalidGlinerSpanEncoderConfig;
        if (tied != .bool or !tied.bool) return error.UnsupportedGlinerSpanEncoder;
        const config = try modern_bert.parseConfig(allocator, bytes);
        if (config.hidden_size % config.num_attention_heads != 0 or
            config.global_attn_every_n_layers == 0 or config.local_attention_window == 0 or
            config.layer_norm_eps <= 0 or config.checkpoint_layout != .huggingface_fused_qkv_no_bias)
            return error.InvalidGlinerSpanEncoderConfig;
        const pad_token_id = jsonU32(obj.get("pad_token_id") orelse return error.InvalidGlinerSpanEncoderConfig) orelse
            return error.InvalidGlinerSpanEncoderConfig;
        if (pad_token_id >= config.vocab_size) return error.InvalidGlinerSpanEncoderConfig;
        manifest.gliner_span_encoder_family = .modern_bert;
        manifest.hidden_size = config.hidden_size;
        manifest.intermediate_size = config.intermediate_size;
        manifest.num_hidden_layers = config.num_hidden_layers;
        manifest.num_attention_heads = config.num_attention_heads;
        manifest.bert_vocab_size = config.vocab_size;
        manifest.bert_type_vocab_size = 0;
        manifest.bert_layer_norm_eps = config.layer_norm_eps;
        manifest.bert_pad_token_id = pad_token_id;
        manifest.max_position_embeddings = config.max_position_embeddings;
        return;
    }
    return error.UnsupportedGlinerSpanEncoder;
}

/// Full artifact loading authenticates all specialty sidecars before model
/// construction. Discovery remains config-only and never reads a large tokenizer.
fn validateGlinerSpecialtySidecars(manifest: *const ModelManifest) !void {
    const profile = manifest.gliner_specialty_profile orelse return;
    const sidecars = manifest.glinerSpanSidecars() catch return error.UnsupportedGlinerSpecialtyArtifact;
    if (specialty_qualification.profileForSidecars(sidecars) != profile)
        return error.UnsupportedGlinerSpecialtyArtifact;
}

fn loadFromCatalog(allocator: std.mem.Allocator, catalog: *const ArtifactCatalog, purpose: MetadataPurpose) !ModelManifest {
    const model_dir_path = catalog.model_dir_path;
    var manifest = ModelManifest{ .allocator = allocator, .managed_publication = if (catalog.receipt) |value| value.publication_generation else null };
    errdefer manifest.deinit();
    manifest.source_root = try allocator.dupe(u8, catalog.storageRoot());
    manifest.source_root_inode = catalog.root_inode;
    manifest.gliner_specialty_artifact_hint = try catalog.specialtyArtifactHint();

    if (inferModelTypeFromPath(model_dir_path)) |model_type| {
        manifest.model_type = model_type;
        manifest.model_type_origin = .path;
    }

    // Try to parse config.json, then clip_config.json for CLIPCLAP-style repos.
    if (try catalog.readOptional("config.json")) |config_bytes| {
        defer allocator.free(config_bytes);
        if (!try parseBoundaryConfigFromCatalog(&manifest, allocator, catalog, config_bytes)) {
            try ignoreNonResourceMetadataError(parseConfigJson(&manifest, allocator, config_bytes));
            try parseSpanEncoderConfigFromCatalog(&manifest, allocator, catalog, config_bytes);
        }
    }
    try detectGlideFromCatalog(&manifest, allocator, catalog);
    if (manifest.gliner_architecture != .boundary and manifest.native_arch_hint == .none and manifest.max_position_embeddings == 512 and manifest.hidden_size == 768) {
        if (try catalog.readOptional("clip_config.json")) |config_bytes| {
            defer allocator.free(config_bytes);
            try ignoreNonResourceMetadataError(parseConfigJson(&manifest, allocator, config_bytes));
        }
    }
    if (try catalog.readOptional("preprocessor_config.json")) |preprocessor_bytes| {
        defer allocator.free(preprocessor_bytes);
        try ignoreNonResourceMetadataError(parseVisionPreprocessorJson(&manifest, allocator, preprocessor_bytes));
    }

    // SentenceTransformers checkpoints carry their embedding reduction in a
    // numbered pooling module. Honor a single declared reduction before an
    // Antfly-specific model_manifest.json, which remains the explicit override.
    if (try catalog.readOptional("1_Pooling/config.json")) |pooling_bytes| {
        defer allocator.free(pooling_bytes);
        try ignoreNonResourceMetadataError(parseSentenceTransformersPoolingConfig(&manifest, allocator, pooling_bytes));
    }

    // model_manifest.json is Antfly-owned executable metadata, not an
    // opportunistic upstream hint. A present file must be valid so task-aware
    // embedders cannot silently fall back to symmetric raw-text behavior.
    if (try catalog.readOptional("model_manifest.json")) |manifest_bytes| {
        defer allocator.free(manifest_bytes);
        try parseDirectoryModelManifest(&manifest, allocator, manifest_bytes, if (catalog.receipt) |receipt| receipt.parsed.value.source else null);
    }

    if (try catalog.readOptional("antfly_inference_bundle.json")) |bundle_bytes| {
        defer allocator.free(bundle_bytes);
        try parseInferenceBundleJsonWithCatalog(&manifest, allocator, catalog, bundle_bytes);
    }
    if (manifest.gliner_architecture == .boundary or try shouldParseClipclapGgufVariant(catalog)) {
        try parseOptionalInferenceVariantsFile(&manifest, allocator, catalog);
    }

    // Try to parse gliner_config.json (for GLiNER NER models)
    if (try catalog.readOptional("gliner_config.json")) |gliner_bytes| {
        defer allocator.free(gliner_bytes);
        try ignoreNonResourceMetadataError(parseGlinerConfig(&manifest, allocator, gliner_bytes));
    }

    // Try to parse added_tokens.json (for GLiNER special token IDs)
    if (try catalog.readOptional("added_tokens.json")) |at_bytes| {
        defer allocator.free(at_bytes);
        try ignoreNonResourceMetadataError(parseAddedTokens(&manifest, at_bytes));
    }

    // Auto-detect ONNX files unless a mixed single-repo ClipClap checkout was
    // explicitly resolved to its GGUF pair. The GGUF pair embeds projection
    // weights, so falling through to the default ONNX files would mix variants.
    if (!manifest.isClipclapGgufBundle()) {
        if (manifest.onnx_path == null) try findPrimaryOnnx(&manifest, catalog);
        if (manifest.visual_model_path == null) manifest.visual_model_path = try findFileInSubdirs(allocator, catalog, &visual_model_candidates, &onnx_subdirs);
        if (manifest.audio_model_path == null) manifest.audio_model_path = try findFileInSubdirs(allocator, catalog, &audio_model_candidates, &onnx_subdirs);
        if (manifest.text_projection_path == null) manifest.text_projection_path = try findFileInSubdirs(allocator, catalog, &text_projection_candidates, &onnx_subdirs);
        if (manifest.visual_projection_path == null) manifest.visual_projection_path = try findFileInSubdirs(allocator, catalog, &visual_projection_candidates, &onnx_subdirs);
        if (manifest.audio_projection_path == null) manifest.audio_projection_path = try findFileInSubdirs(allocator, catalog, &audio_projection_candidates, &onnx_subdirs);
    }

    // Auto-detect SafeTensors file
    if (manifest.safetensors_path == null) manifest.safetensors_path = try findFileInSubdirs(allocator, catalog, &safetensors_candidates, &.{""});
    if (manifest.safetensors_index_path == null) manifest.safetensors_index_path = try findFileInSubdirs(allocator, catalog, &safetensors_index_candidates, &.{""});
    if (manifest.gliner_head_gguf_path == null) manifest.gliner_head_gguf_path = try findFileInSubdirs(allocator, catalog, &.{"gliner_head.gguf"}, &.{""});
    if (manifest.gliner_head_safetensors_path == null) manifest.gliner_head_safetensors_path = try findFileInSubdirs(allocator, catalog, &.{"gliner_head.safetensors"}, &.{""});
    try discoverJinaRetrievalAdapter(&manifest, catalog);
    if (manifest.config_path == null) manifest.config_path = try findFileInSubdirs(allocator, catalog, &.{"config.json"}, &.{""});
    if (manifest.model_manifest_path == null) manifest.model_manifest_path = try findFileInSubdirs(allocator, catalog, &.{"model_manifest.json"}, &.{""});
    if (manifest.tokenizer_json_path == null) manifest.tokenizer_json_path = try findFileInSubdirs(allocator, catalog, &.{"tokenizer.json"}, if (manifest.isQwen4()) &.{ "", "tokenizer-compat" } else &.{""});
    if (manifest.vocab_txt_path == null) manifest.vocab_txt_path = try findFileInSubdirs(allocator, catalog, &.{"vocab.txt"}, &.{""});
    if (manifest.tokenizer_config_path == null) manifest.tokenizer_config_path = try findFileInSubdirs(allocator, catalog, &.{"tokenizer_config.json"}, &.{""});
    if (manifest.special_tokens_map_path == null) manifest.special_tokens_map_path = try findFileInSubdirs(allocator, catalog, &.{"special_tokens_map.json"}, &.{""});
    if (manifest.preprocessor_config_path == null) manifest.preprocessor_config_path = try findFileInSubdirs(allocator, catalog, &.{"preprocessor_config.json"}, &.{""});
    if (manifest.processor_config_path == null) manifest.processor_config_path = try findFileInSubdirs(allocator, catalog, &.{"processor_config.json"}, &.{""});

    // Auto-detect GGUF files. External multimodal projectors are GGUFs too,
    // but they are not decoder weights and must not be opened as the main model.
    try fillAutoDetectedGgufPaths(&manifest, allocator, catalog);

    // Auto-detect tokenizer
    if (manifest.tokenizer_json_path != null or
        try catalog.exists("vocab.txt") or
        try catalog.exists("vocab.json"))
    {
        manifest.tokenizer_type = .huggingface;
    } else if (try catalog.exists("tokenizer.model")) {
        manifest.tokenizer_type = .sentencepiece;
    }

    // Load chat template (from chat_template.jinja file)
    if (try catalog.readOptional("chat_template.jinja")) |ct| {
        if (std.mem.trim(u8, ct, &.{ ' ', '\t', '\n', '\r' }).len > 0) {
            manifest.chat_template = ct;
        } else {
            allocator.free(ct);
        }
    }

    // The image reader consumes task, MIME and generation limits from fresh
    // sidecars. Its admission never consumes GLiNER token IDs. Construction
    // and any checkpoint with a GLiNER contract still inspect the vocabulary.
    const omit_reader_markers = purpose == .reader_admission and manifest.managed_publication == null and
        manifest.model_manifest_declarations.model_type and manifest.isGenerativeReader() and
        manifest.gliner_architecture == .unknown and manifest.gliner_model_type.len == 0 and
        manifest.gliner_specialty_artifact_hint == null and manifest.gliner_head_gguf_path == null and
        manifest.gliner_head_safetensors_path == null and !hasGlinerPathHint(model_dir_path);
    if (if (omit_reader_markers) null else try catalog.readOptional("tokenizer.json")) |tok_bytes| {
        defer allocator.free(tok_bytes);
        try manifest.verifyBoundarySidecar("tokenizer.json", tok_bytes);
        if (manifest.gliner_architecture == .boundary) manifest.gliner_boundary_tokenizer_digest = boundary_bundle.Digest.of(tok_bytes);
        if (manifest.gliner_architecture == .span) manifest.gliner_span_tokenizer_digest = boundary_bundle.Digest.of(tok_bytes);
        // This scan only discovers GLiNER markers. Keep the fresh file read
        // and its errors, but avoid building a vocabulary-sized JSON tree for
        // known embedders that cannot use those markers. EmbeddingGemma 2's
        // tokenizer contract is still validated during admitted construction.
        if (!canSkipEmbedderGlinerTokenScan(&manifest, model_dir_path, tok_bytes)) {
            try ignoreNonResourceMetadataError(parseTokenizerJsonSpecialTokens(&manifest, allocator, tok_bytes));
        }
    }
    if (try catalog.readOptional("tokenizer_config.json")) |tc_bytes| {
        defer allocator.free(tc_bytes);
        try manifest.verifyBoundarySidecar("tokenizer_config.json", tc_bytes);
        if (manifest.gliner_architecture == .boundary) manifest.gliner_boundary_tokenizer_config_digest = boundary_bundle.Digest.of(tc_bytes);
        if (manifest.gliner_architecture == .span) manifest.gliner_span_tokenizer_config_digest = boundary_bundle.Digest.of(tc_bytes);
        try ignoreNonResourceMetadataError(parseTokenizerConfig(&manifest, allocator, tc_bytes));
    }
    if (manifest.gliner_architecture == .span) {
        if (try catalog.readOptional("special_tokens_map.json")) |tokens_bytes| {
            defer allocator.free(tokens_bytes);
            manifest.gliner_span_special_tokens_digest = boundary_bundle.Digest.of(tokens_bytes);
        }
    }

    if (manifest.gguf_path) |gguf_path| {
        try ignoreNonResourceMetadataError(applyGgufTokenizerMetadata(&manifest, allocator, catalog, model_dir_path, gguf_path));
    }

    try applyImplicitSparseOutputLayout(&manifest, catalog);
    try applySentenceTransformersTaskSidecars(&manifest, allocator, catalog);
    try applyImplicitModelTypeHints(&manifest, model_dir_path);
    try finalizeEmbeddingProfile(&manifest);
    try manifest.verifySourceRoot(model_dir_path);
    try validateGlinerSpecialtySidecars(&manifest);

    return manifest;
}

/// Load only the metadata needed to list a model in server discovery results.
///
/// This reads a GGUF architecture hint without parsing its tokenizer or tensor inventory. It
/// still records enough artifact paths to hide obviously unloadable bundles and
/// to expose text/image/audio listing metadata.
pub fn loadListingFromDir(allocator: std.mem.Allocator, model_dir_path: []const u8) !ModelManifest {
    var manifest = ModelManifest{ .allocator = allocator };
    errdefer manifest.deinit();

    if (std.mem.endsWith(u8, model_dir_path, ".gguf")) {
        var direct = try DirectGgufArtifact.init(allocator, model_dir_path);
        defer direct.deinit();
        manifest.gguf_path = direct.takePath();
        manifest.managed_publication = if (direct.catalog.receipt) |receipt| receipt.publication_generation else null;
        try applyListingGgufArchitecture(&manifest);
        try applyImplicitModelTypeHints(&manifest, model_dir_path);
        return manifest;
    }

    var catalog = try ArtifactCatalog.initPublished(allocator, model_dir_path);
    defer catalog.deinit();
    manifest.managed_publication = if (catalog.receipt) |value| value.publication_generation else null;
    manifest.source_root = try allocator.dupe(u8, catalog.storageRoot());
    manifest.source_root_inode = catalog.root_inode;
    manifest.gliner_specialty_artifact_hint = try catalog.specialtyArtifactHint();

    if (inferModelTypeFromPath(model_dir_path)) |model_type| {
        manifest.model_type = model_type;
        manifest.model_type_origin = .path;
    }

    if (try catalog.readOptional("config.json")) |config_bytes| {
        defer allocator.free(config_bytes);
        if (!try parseBoundaryConfigFromCatalog(&manifest, allocator, &catalog, config_bytes)) {
            try ignoreNonResourceMetadataError(parseListingConfigJson(&manifest, allocator, config_bytes));
            // Route raw span checkpoints from their executable architecture
            // contract even when Antfly has not synthesized model_manifest.json.
            // This reads only the small nested config; exact weight, tokenizer,
            // backend, and request qualification remains a live-session gate.
            try parseSpanEncoderConfigFromCatalog(&manifest, allocator, &catalog, config_bytes);
        }
    }
    try detectGlideFromCatalog(&manifest, allocator, &catalog);
    if (manifest.native_arch_hint == .none and manifest.config_model_arch.len == 0) {
        if (try catalog.readOptional("clip_config.json")) |config_bytes| {
            defer allocator.free(config_bytes);
            try ignoreNonResourceMetadataError(parseListingConfigJson(&manifest, allocator, config_bytes));
        }
    }
    if (try catalog.readOptional("preprocessor_config.json")) |preprocessor_bytes| {
        defer allocator.free(preprocessor_bytes);
        try ignoreNonResourceMetadataError(parseVisionPreprocessorJson(&manifest, allocator, preprocessor_bytes));
    }

    if (try catalog.readOptional("model_manifest.json")) |manifest_bytes| {
        defer allocator.free(manifest_bytes);
        // Keep discovery and compatibility admission aligned with the full
        // loader. An invalid Antfly manifest must never be advertised as a
        // loadable model and then fail only when a session is created.
        try parseDirectoryModelManifest(&manifest, allocator, manifest_bytes, if (catalog.receipt) |receipt| receipt.parsed.value.source else null);
    }

    if (try catalog.readOptional("antfly_inference_bundle.json")) |bundle_bytes| {
        defer allocator.free(bundle_bytes);
        try parseInferenceBundleJsonWithCatalog(&manifest, allocator, &catalog, bundle_bytes);
    }
    try parseOptionalInferenceVariantsFile(&manifest, allocator, &catalog);

    if (try catalog.readOptional("gliner_config.json")) |gliner_bytes| {
        defer allocator.free(gliner_bytes);
        try ignoreNonResourceMetadataError(parseGlinerConfig(&manifest, allocator, gliner_bytes));
    }
    if (try catalog.readOptional("added_tokens.json")) |at_bytes| {
        defer allocator.free(at_bytes);
        try ignoreNonResourceMetadataError(parseAddedTokens(&manifest, at_bytes));
    }
    if (manifest.gliner_classification_head == .label_marker_mlp or manifest.gliner_specialty_profile != null) {
        // Preserve small-sidecar token metadata and its validation; only the
        // vocabulary-sized fallback is unnecessary for exact specialty profiles.
        if (try catalog.readOptional("tokenizer_config.json")) |tokenizer_config_bytes| {
            defer allocator.free(tokenizer_config_bytes);
            try parseTokenizerConfig(&manifest, allocator, tokenizer_config_bytes);
        }
        if (manifest.gliner_specialty_profile) |profile| {
            // Discovery uses tokenizer-derived markers sealed in the exact
            // config profile. Do not read a 16MB/8MB vocabulary merely to recover
            // seven IDs on each request. No consumed tokenizer digest is set:
            // full loading still reads actual bytes/markers and live admission
            // authenticates the complete identity before execution.
            const markers = specialty_qualification.artifacts[@backingInt(profile)].markers;
            manifest.gliner_token_p = markers.p;
            manifest.gliner_token_c = markers.c;
            manifest.gliner_token_e = markers.e;
            manifest.gliner_token_r = markers.r;
            manifest.gliner_token_l = markers.l;
            manifest.gliner_token_sep_struct = markers.sep_struct;
            manifest.gliner_token_sep_text = markers.sep_text;
        } else if (manifest.gliner_token_l == 0 or manifest.gliner_token_sep_struct == 0) {
            // Modern span checkpoints still derive discovery markers from
            // tokenizer metadata; they have no specialty compatibility profile.
            const tokenizer_bytes = try catalog.readOptional("tokenizer.json") orelse return error.InvalidModelManifest;
            defer allocator.free(tokenizer_bytes);
            try parseTokenizerJsonSpecialTokens(&manifest, allocator, tokenizer_bytes);
        }
    }
    try applyListingGlinerHint(&manifest, allocator, &catalog);

    if (!manifest.isClipclapGgufBundle()) {
        if (manifest.onnx_path == null) try findPrimaryOnnx(&manifest, &catalog);
        if (manifest.visual_model_path == null) manifest.visual_model_path = try findFileInSubdirs(allocator, &catalog, &visual_model_candidates, &onnx_subdirs);
        if (manifest.audio_model_path == null) manifest.audio_model_path = try findFileInSubdirs(allocator, &catalog, &audio_model_candidates, &onnx_subdirs);
        if (manifest.text_projection_path == null) manifest.text_projection_path = try findFileInSubdirs(allocator, &catalog, &text_projection_candidates, &onnx_subdirs);
        if (manifest.visual_projection_path == null) manifest.visual_projection_path = try findFileInSubdirs(allocator, &catalog, &visual_projection_candidates, &onnx_subdirs);
        if (manifest.audio_projection_path == null) manifest.audio_projection_path = try findFileInSubdirs(allocator, &catalog, &audio_projection_candidates, &onnx_subdirs);
    }

    if (manifest.safetensors_path == null) manifest.safetensors_path = try findFileInSubdirs(allocator, &catalog, &safetensors_candidates, &.{""});
    if (manifest.safetensors_index_path == null) manifest.safetensors_index_path = try findFileInSubdirs(allocator, &catalog, &safetensors_index_candidates, &.{""});
    if (manifest.gliner_head_gguf_path == null) manifest.gliner_head_gguf_path = try findFileInSubdirs(allocator, &catalog, &.{"gliner_head.gguf"}, &.{""});
    if (manifest.gliner_head_safetensors_path == null) manifest.gliner_head_safetensors_path = try findFileInSubdirs(allocator, &catalog, &.{"gliner_head.safetensors"}, &.{""});
    try discoverJinaRetrievalAdapter(&manifest, &catalog);
    if (manifest.config_path == null) manifest.config_path = try findFileInSubdirs(allocator, &catalog, &.{"config.json"}, &.{""});
    if (manifest.model_manifest_path == null) manifest.model_manifest_path = try findFileInSubdirs(allocator, &catalog, &.{"model_manifest.json"}, &.{""});
    if (manifest.tokenizer_json_path == null) manifest.tokenizer_json_path = try findFileInSubdirs(allocator, &catalog, &.{"tokenizer.json"}, if (manifest.isQwen4()) &.{ "", "tokenizer-compat" } else &.{""});
    if (manifest.vocab_txt_path == null) manifest.vocab_txt_path = try findFileInSubdirs(allocator, &catalog, &.{"vocab.txt"}, &.{""});
    if (manifest.tokenizer_config_path == null) manifest.tokenizer_config_path = try findFileInSubdirs(allocator, &catalog, &.{"tokenizer_config.json"}, &.{""});
    if (manifest.preprocessor_config_path == null) manifest.preprocessor_config_path = try findFileInSubdirs(allocator, &catalog, &.{"preprocessor_config.json"}, &.{""});
    if (manifest.processor_config_path == null) manifest.processor_config_path = try findFileInSubdirs(allocator, &catalog, &.{"processor_config.json"}, &.{""});
    try fillAutoDetectedGgufPaths(&manifest, allocator, &catalog);
    try applyListingGgufArchitecture(&manifest);

    try applyImplicitSparseOutputLayout(&manifest, &catalog);
    try applySentenceTransformersTaskSidecars(&manifest, allocator, &catalog);
    try applyImplicitModelTypeHints(&manifest, model_dir_path);
    try finalizeEmbeddingProfile(&manifest);
    try manifest.verifySourceRoot(model_dir_path);

    return manifest;
}

/// Load one candidate during registry-wide discovery. Candidate-local
/// publication, artifact, and metadata failures make that candidate
/// undiscoverable; process and I/O resource failures must still abort the scan
/// so callers do not publish an incomplete inventory under resource pressure.
pub fn loadListingCandidateFromDir(
    allocator: std.mem.Allocator,
    model_dir_path: []const u8,
) !?ModelManifest {
    return switch (try loadListingCandidateResult(allocator, model_dir_path)) {
        .manifest => |manifest| manifest,
        .rejected => null,
    };
}

/// Outcome of loading one discovery candidate. A rejection names why that
/// single candidate is unusable so listings can report it per entry.
pub const ListingCandidate = union(enum) {
    manifest: ModelManifest,
    rejected: anyerror,
};

/// Like `loadListingCandidateFromDir`, but keeps the rejection reason so a
/// listing can show the unusable model and its error instead of hiding it.
pub fn loadListingCandidateResult(
    allocator: std.mem.Allocator,
    model_dir_path: []const u8,
) !ListingCandidate {
    const manifest = loadListingFromDir(allocator, model_dir_path) catch |err| {
        if (isListingCandidateRejection(err)) return .{ .rejected = err };
        return err;
    };
    return .{ .manifest = manifest };
}

/// Only errors that conclusively describe one unusable candidate are safe to
/// suppress during a registry scan. Keeping this as a rejection allowlist
/// makes new filesystem, allocator, and runtime errors fail visible by default.
pub fn isListingCandidateRejection(err: anyerror) bool {
    return switch (err) {
        error.FileNotFound,
        error.NotDir,
        error.IsDir,
        error.SymLinkLoop,
        error.FileTooLarge,
        error.InvalidManagedDownload,
        error.IncompleteManagedDownload,
        error.InvalidModelArtifactKind,
        error.InvalidModelArtifactPath,
        error.ModelArtifactOutsideRoot,
        error.ModelArtifactNotPublished,
        error.InvalidModelManifest,
        error.InvalidInferenceBundle,
        error.InvalidEmbeddingTaskProfile,
        error.MissingEmbeddingTaskProfile,
        error.InvalidGlinerBoundaryConfig,
        error.UnsupportedGlinerArchitecture,
        error.UnsupportedGlinerBoundaryVersion,
        error.UnsupportedGlinerBoundaryEncoder,
        error.UnsupportedGlinerBoundaryConfiguration,
        error.UnsupportedGlinerBoundaryBundle,
        error.InvalidGlinerBoundaryBundle,
        error.GlinerBoundaryArtifactMismatch,
        error.GlinerBoundaryBundleLimitExceeded,
        error.MissingGlinerBoundaryEncoderConfig,
        error.MissingGlinerSpanEncoderConfig,
        error.InvalidGlinerSpanEncoderConfig,
        error.UnsupportedGlinerSpanEncoder,
        error.InvalidDebertaConfig,
        error.UnsupportedDebertaActivation,
        error.UnsupportedDebertaShareAttKey,
        error.InvalidModernBertConfig,
        error.UnsupportedModernBertActivation,
        error.UnsupportedModernBertConfig,
        error.UnsupportedModernBertLayerTypes,
        error.UnsupportedModernBertRope,
        error.InvalidLayaConfig,
        => true,
        else => false,
    };
}

fn applyListingGlinerHint(manifest: *ModelManifest, allocator: std.mem.Allocator, catalog: *const ArtifactCatalog) !void {
    if (manifest.gliner_model_type.len > 0) return;
    if (!std.mem.eql(u8, manifest.config_model_arch, "extractor") and !hasGlinerPathHint(catalog.model_dir_path)) return;

    // Ettin Decide declares its span architecture and label-marker head, but
    // publishes its marker IDs only in tokenizer.json. Discovery must not
    // require the legacy special_tokens_map sidecar; full loading still
    // validates every required marker and the consumed weight layout.
    if (((manifest.gliner_span_declared and manifest.gliner_classification_head == .label_marker_mlp) or manifest.gliner_specialty_profile != null) and
        std.mem.eql(u8, manifest.config_model_arch, "extractor"))
    {
        manifest.gliner_model_type = try allocator.dupe(u8, "gliner2");
        return;
    }

    if (try catalog.readOptional("special_tokens_map.json")) |tokens_bytes| {
        defer allocator.free(tokens_bytes);
        if (!listingSpecialTokensMapHasGlinerMarkers(tokens_bytes)) return;
    } else {
        return;
    }

    manifest.gliner_model_type = try allocator.dupe(u8, "gliner2");
}

fn listingSpecialTokensMapHasGlinerMarkers(json_bytes: []const u8) bool {
    return std.mem.indexOf(u8, json_bytes, "\"[P]\"") != null and
        std.mem.indexOf(u8, json_bytes, "\"[C]\"") != null and
        std.mem.indexOf(u8, json_bytes, "\"[E]\"") != null and
        std.mem.indexOf(u8, json_bytes, "\"[R]\"") != null and
        std.mem.indexOf(u8, json_bytes, "\"[SEP_TEXT]\"") != null;
}

fn applyImplicitSparseOutputLayout(manifest: *ModelManifest, catalog: *const ArtifactCatalog) !void {
    if (manifest.sparse_3d_output_layout != null) return;
    if (try catalog.exists("1_SpladePooling/config.json")) {
        manifest.sparse_3d_output_layout = .batch_seq;
    }
}

/// Detect sentence-transformers-format Qwen3 task models from unambiguous
/// sidecars. Qwen3-Embedding and Qwen3-Reranker both declare a causal-LM
/// architecture; Pooling identifies the former and LogitScore the latter.
/// BERT-family sentence-transformers repos keep their existing paths.
fn applySentenceTransformersTaskSidecars(
    manifest: *ModelManifest,
    allocator: std.mem.Allocator,
    catalog: *const ArtifactCatalog,
) !void {
    if (!std.mem.eql(u8, manifest.config_model_arch, "qwen3")) return;

    const modules_bytes = (try catalog.readOptional("modules.json")) orelse return;
    defer allocator.free(modules_bytes);
    const modules_parsed = std.json.parseFromSlice(std.json.Value, allocator, modules_bytes, .{}) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return,
    };
    defer modules_parsed.deinit();
    if (modules_parsed.value != .array) return;

    var pooling_dir: ?[]const u8 = null;
    var has_normalize_module = false;
    var has_logit_score_module = false;
    for (modules_parsed.value.array.items) |module| {
        if (module != .object) continue;
        const type_val = module.object.get("type") orelse continue;
        if (type_val != .string) continue;
        if (std.mem.eql(u8, type_val.string, "sentence_transformers.models.Pooling")) {
            if (module.object.get("path")) |path_val| {
                if (path_val == .string and path_val.string.len > 0) {
                    pooling_dir = path_val.string;
                }
            }
        } else if (std.mem.eql(u8, type_val.string, "sentence_transformers.models.Normalize")) {
            has_normalize_module = true;
        } else if (std.mem.endsWith(u8, type_val.string, ".LogitScore")) {
            has_logit_score_module = true;
        }
    }
    if (has_logit_score_module) {
        if (!manifest.model_manifest_declarations.model_type) {
            manifest.model_type = .reranker;
            manifest.model_type_origin = .config;
        }
        if (manifest.inputs.len == 0) try setManifestInputs(allocator, manifest, &.{"text"});
        return;
    }
    if (manifest.embedding_style != .none) return;
    const dir = pooling_dir orelse return;

    var pooling_path_buf: [256]u8 = undefined;
    const pooling_path = std.fmt.bufPrint(&pooling_path_buf, "{s}/config.json", .{dir}) catch return;
    const pooling_bytes = (try catalog.readOptional(pooling_path)) orelse return;
    defer allocator.free(pooling_bytes);
    const pooling_parsed = std.json.parseFromSlice(std.json.Value, allocator, pooling_bytes, .{}) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return,
    };
    defer pooling_parsed.deinit();
    if (pooling_parsed.value != .object) return;
    const pooling_obj = pooling_parsed.value.object;

    const pooling: PoolingStrategy = if (poolingModeEnabled(pooling_obj, "pooling_mode_lasttoken"))
        .last
    else if (poolingModeEnabled(pooling_obj, "pooling_mode_mean_tokens"))
        .mean
    else if (poolingModeEnabled(pooling_obj, "pooling_mode_cls_token"))
        .cls
    else if (poolingModeEnabled(pooling_obj, "pooling_mode_max_tokens"))
        .max
    else
        return;

    const declarations = manifest.model_manifest_declarations;
    if (!declarations.model_type) {
        manifest.model_type = .embedder;
        manifest.model_type_origin = .config;
    }
    if (!declarations.pooling) manifest.pooling = pooling;
    if (has_normalize_module and !declarations.normalize) manifest.normalize = true;
    if (!declarations.embedding_style and manifest.embedding_style == .none)
        manifest.embedding_style = .qwen3_embedding;

    if (!declarations.embedding_profile) {
        if (try catalog.readOptional("config_sentence_transformers.json")) |st_bytes| {
            defer allocator.free(st_bytes);
            applySentenceTransformersPrompts(manifest, allocator, st_bytes) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => {},
            };
        }
    }
}

fn poolingModeEnabled(obj: std.json.ObjectMap, key: []const u8) bool {
    const value = obj.get(key) orelse return false;
    return value == .bool and value.bool;
}

fn applySentenceTransformersPrompts(
    manifest: *ModelManifest,
    allocator: std.mem.Allocator,
    json_bytes: []const u8,
) !void {
    const parsed = try std.json.parseFromSlice(std.json.Value, allocator, json_bytes, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return;
    const prompts = parsed.value.object.get("prompts") orelse return;
    if (prompts != .object) return;
    if (prompts.object.get("query")) |q| {
        if (q == .string and !manifest.model_manifest_declarations.embedding_query_prefix) {
            try setEmbeddingProfilePrefix(manifest, .query, q.string);
        }
    }
    if (prompts.object.get("document")) |d| {
        if (d == .string and !manifest.model_manifest_declarations.embedding_document_prefix) {
            try setEmbeddingProfilePrefix(manifest, .document, d.string);
        }
    }
}

/// GLiDE is recognised from its decision sidecars alone; the backbone config
/// must agree with the declared backbone (ModernBERT encoder or Qwen3.5).
fn detectGlideFromCatalog(manifest: *ModelManifest, allocator: std.mem.Allocator, catalog: anytype) !void {
    if (!try catalog.exists(glide.readout_file)) return;
    const bytes = (try catalog.readOptional(glide.decision_config_file)) orelse return;
    defer allocator.free(bytes);
    // Both decision sidecars exist: this is a GLiDE checkpoint whether or not
    // this runtime can serve the variant.
    manifest.glide_declared = true;
    const joint = try catalog.readOptional(glide.joint_config_file);
    defer if (joint) |data| allocator.free(data);
    var config = glide.parseDecisionSidecars(allocator, bytes, joint) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => {
            manifest.glide_unsupported = true;
            return;
        },
    };
    defer config.deinit(allocator);
    manifest.glide_backbone = config.backbone;
    manifest.glide_midloop = config.midloop;
    manifest.decider_joint = config.joint;
    const arch = manifest.config_model_arch;
    const backbone_ok = switch (config.backbone) {
        .encoder => std.mem.eql(u8, arch, "modernbert"),
        .decoder => std.mem.eql(u8, arch, "qwen3_5") or std.mem.eql(u8, arch, "qwen3_5_text"),
    };
    // NVFP4 checkpoints: ModelOpt `quantization_config` in config.json, or the
    // earlier `quant_config.json` layout. Only bf16 weights are served.
    const quantized = blk: {
        if (try catalog.exists("quant_config.json")) break :blk true;
        const config_bytes = (try catalog.readOptional("config.json")) orelse break :blk false;
        defer allocator.free(config_bytes);
        var parsed = std.json.parseFromSlice(std.json.Value, allocator, config_bytes, .{}) catch break :blk false;
        defer parsed.deinit();
        break :blk switch (parsed.value) {
            .object => |obj| obj.get("quantization_config") != null,
            else => false,
        };
    };
    if (!backbone_ok or quantized) manifest.glide_unsupported = true;
    if (!manifest.glide_unsupported and (config.midloop or config.joint))
        manifest.glide_vision = try glideCatalogHasVision(allocator, catalog, config.joint);
}

fn glideCatalogHasVision(allocator: std.mem.Allocator, catalog: *const ArtifactCatalog, joint: bool) !bool {
    const patch_weight: []const u8 = if (joint) "visual.patch_embed.proj.weight" else "model.visual.patch_embed.proj.weight";
    // Match nativeWeightArtifactKind: a consolidated file takes precedence
    // over any index left in the same directory.
    if (try findFileInSubdirs(allocator, catalog, &safetensors_candidates, &.{""})) |path| {
        defer allocator.free(path);
        var budget = safetensors.MetadataBudget{ .bytes = glide.metadata_budget_bytes, .tensors = glide.metadata_budget_tensors };
        var reader = budget.openReader(allocator, path) catch |err| switch (err) {
            error.OutOfMemory => return err,
            error.MetadataBudgetExceeded => return error.ResourceLimitExceeded,
            else => return false,
        };
        defer reader.deinit();
        const bytes = reader.rawTensorBytes(patch_weight) catch return false;
        return bytes.len != 0;
    }
    for (safetensors_index_candidates) |name| {
        const path = (try catalog.resolve(name)) orelse continue;
        defer allocator.free(path);
        const bytes = c_file.readFileMax(allocator, path, glide.metadata_budget_bytes) catch |err| switch (err) {
            error.FileTooLarge => return error.ResourceLimitExceeded,
            else => return err,
        };
        defer allocator.free(bytes);
        if (catalog.find(name)) |artifact| try managed_receipt.verifyArtifactBytes(artifact, bytes);
        var index = safetensors.ShardedIndex.loadLimited(allocator, bytes, glide.metadata_budget_tensors) catch |err| switch (err) {
            error.OutOfMemory => return err,
            error.MetadataBudgetExceeded => return error.ResourceLimitExceeded,
            else => return false,
        };
        defer index.deinit();
        const shard = index.weight_map.get(patch_weight) orelse return false;
        return catalog.exists(shard);
    }
    return false;
}

test "GLiDE CUDA discovers image weights in the selected consolidated or indexed checkpoint" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    var catalog = try ArtifactCatalog.initPublished(a, root);
    defer catalog.deinit();
    const name = "model.safetensors";
    const index_name = "model.safetensors.index.json";
    const index = "{\"weight_map\":{\"model.visual.patch_embed.proj.weight\":\"shard.safetensors\"}}";
    try tmp.dir.writeFile(io, .{ .sub_path = index_name, .data = index });
    try std.testing.expect(!try glideCatalogHasVision(a, &catalog, false));
    try tmp.dir.writeFile(io, .{ .sub_path = "shard.safetensors", .data = "" });
    try std.testing.expect(try glideCatalogHasVision(a, &catalog, false));
    try std.testing.expect(!try glideCatalogHasVision(a, &catalog, true));
    const joint_index =
        \\{"weight_map":{"visual.patch_embed.proj.weight":"shard.safetensors"}}
    ;
    try tmp.dir.writeFile(io, .{ .sub_path = index_name, .data = joint_index });
    try std.testing.expect(try glideCatalogHasVision(a, &catalog, true));
    try std.testing.expect(!try glideCatalogHasVision(a, &catalog, false));
    const header = "{\"model.visual.patch_embed.proj.weight\":{\"dtype\":\"BF16\",\"shape\":[1],\"data_offsets\":[0,2]}}";
    const prefix = std.mem.toBytes(std.mem.nativeToLittle(u64, header.len));
    try tmp.dir.writeFile(io, .{ .sub_path = name, .data = &prefix ++ header ++ "\x01\x02" });
    try tmp.dir.deleteFile(io, index_name);
    try std.testing.expect(try glideCatalogHasVision(a, &catalog, false));
    try tmp.dir.writeFile(io, .{ .sub_path = index_name, .data = index });
    try tmp.dir.writeFile(io, .{ .sub_path = name, .data = &prefix ++ header });
    try std.testing.expect(!try glideCatalogHasVision(a, &catalog, false));
    try tmp.dir.writeFile(io, .{ .sub_path = name, .data = "\x02\x00\x00\x00\x00\x00\x00\x00{}" });
    try std.testing.expect(!try glideCatalogHasVision(a, &catalog, false));
    const overlong = std.mem.toBytes(std.mem.nativeToLittle(u64, glide.metadata_budget_bytes));
    try tmp.dir.writeFile(io, .{ .sub_path = name, .data = &overlong });
    try std.testing.expectError(error.ResourceLimitExceeded, glideCatalogHasVision(a, &catalog, false));
    try tmp.dir.deleteFile(io, name);
    const oversized = try a.alloc(u8, glide.metadata_budget_bytes + 1);
    defer a.free(oversized);
    @memset(oversized, ' ');
    @memcpy(oversized[0..index.len], index);
    try tmp.dir.writeFile(io, .{ .sub_path = index_name, .data = oversized });
    try std.testing.expectError(error.ResourceLimitExceeded, glideCatalogHasVision(a, &catalog, false));
}

fn applyImplicitModelTypeHints(manifest: *ModelManifest, model_dir_path: []const u8) !void {
    if (manifest.glide_declared) {
        // A GLiDE checkpoint only answers decisions: its backbone is never
        // served for generation, embedding, or extraction.
        try removeManifestStrings(manifest.allocator, &manifest.tasks, &.{ "generate", "chat", "embed", "extract", "classify", "rerank" });
        try removeManifestStrings(manifest.allocator, &manifest.capabilities, &.{ "classification", "extraction", "embedding_similarity", "vision" });
        try appendManifestStrings(manifest.allocator, &manifest.tasks, &.{"decide"});
        try appendManifestStrings(manifest.allocator, &manifest.capabilities, &.{"typed_decisions"});
        try setManifestInputs(manifest.allocator, manifest, if (manifest.glide_vision) &.{ "text", "image" } else &.{"text"});
        manifest.model_type = .classifier;
        manifest.model_type_origin = .config;
        return;
    }
    if (manifest.gliner_specialty_profile) |profile| {
        // Specialty contracts are independent of modern span and Decide grants.
        // Caller-provided manifests may narrow neither the architecture nor its
        // task type by claiming inherited count, relation, or decision heads.
        try validateSpecialtyManifestDeclarations(manifest, profile);
        const capability = if (profile == .pii) "named_entity_recognition" else "classification";
        try appendManifestStrings(manifest.allocator, &manifest.tasks, &.{"extract"});
        try appendManifestStrings(manifest.allocator, &manifest.capabilities, &.{capability});
        if (manifest.inputs.len == 0) try setManifestInputs(manifest.allocator, manifest, &.{"text"});
        manifest.model_type = .extractor;
        manifest.model_type_origin = .config;
        manifest.gliner_max_width = 8;
        if (manifest.gliner_model_type.len == 0) manifest.gliner_model_type = try manifest.allocator.dupe(u8, "gliner2");
        if (profile == .gliguard) manifest.gliner_classification_head = .label_marker_mlp;
        return;
    }
    // No non-empty extraction evaluation qualifies the current ModernBERT
    // span checkpoint. Apply to both live loading and discovery, including
    // manifests synthesized by older versions or supplied by the caller.
    if (manifest.gliner_span_declared and manifest.gliner_span_encoder_family == .modern_bert) {
        try removeManifestStrings(manifest.allocator, &manifest.capabilities, &.{ "named_entity_recognition", "relations", "extraction" });
    }
    if (@import("../architectures/embedding_gemma2_config.zig").isModel(manifest.config_model_arch)) {
        if (manifest.model_type != .embedder or manifest.embedding_style != .embedding_gemma2 or
            manifest.pooling != .mean or !manifest.normalize) return error.InvalidEmbeddingTaskProfile;
        // Architecture evidence fixes the primary role even when secondary
        // classification/decision tasks are declared by a bundle.
        manifest.model_type_origin = .config;
        if (manifest.inputs.len == 0) try setManifestInputs(manifest.allocator, manifest, &.{"text"});
        for (manifest.inputs) |input| if (!std.mem.eql(u8, input, "text") and !std.mem.eql(u8, input, "image") and !std.mem.eql(u8, input, "audio") and !std.mem.eql(u8, input, "video")) return error.InvalidModelManifest;
        try removeManifestStrings(manifest.allocator, &manifest.tasks, &.{ "extract", "classify" });
        try removeManifestStrings(manifest.allocator, &manifest.capabilities, &.{ "typed_decisions", "classification", "extraction" });
        try appendManifestStrings(manifest.allocator, &manifest.tasks, &.{ "embed", "decide" });
        try appendManifestStrings(manifest.allocator, &manifest.capabilities, &.{"embedding_similarity"});
        return;
    }
    if (manifest.laya_declared and manifest.hasCapability("typed_decisions")) {
        try removeManifestStrings(manifest.allocator, &manifest.tasks, &.{ "extract", "classify" });
        try removeManifestStrings(manifest.allocator, &manifest.capabilities, &.{ "classification", "extraction" });
        try appendManifestStrings(manifest.allocator, &manifest.tasks, &.{"decide"});
    }
    if (inferGlinerModelType(manifest, model_dir_path)) |gliner_type| {
        if (manifest.gliner_model_type.len > 0 and !std.mem.eql(u8, manifest.gliner_model_type, gliner_type)) {
            manifest.allocator.free(manifest.gliner_model_type);
            manifest.gliner_model_type = "";
        }
        if (manifest.gliner_model_type.len == 0) {
            manifest.gliner_model_type = try manifest.allocator.dupe(u8, gliner_type);
        }
    }

    if (manifest.gliner_classification_head == .label_marker_mlp) {
        if (!std.mem.eql(u8, manifest.gliner_model_type, "gliner2") or
            manifest.gliner_token_l == 0 or manifest.gliner_token_sep_struct == 0)
            return error.InvalidModelManifest;
        if (!manifest.hasCapability("classification") or !manifest.hasTask("extract") or
            manifest.capabilities.len > 2 or manifest.tasks.len > 2 or
            manifest.inputs.len != 1 or !std.mem.eql(u8, manifest.inputs[0], "text"))
            return error.InvalidModelManifest;
        for (manifest.capabilities) |capability|
            if (!std.mem.eql(u8, capability, "classification") and !std.mem.eql(u8, capability, "typed_decisions")) return error.InvalidModelManifest;
        for (manifest.tasks) |task|
            if (!std.mem.eql(u8, task, "extract") and !std.mem.eql(u8, task, "decide")) return error.InvalidModelManifest;
        if (manifest.model_manifest_declarations.model_type and manifest.model_type != .extractor)
            return error.InvalidModelManifest;
        manifest.model_type = .extractor;
        manifest.model_type_origin = .manifest;
    }

    // `type` is executable Antfly metadata. Path names, upstream architecture
    // hints, and inferred task families must not reclassify an explicitly
    // declared model after model_manifest.json has been parsed.
    if (manifest.model_manifest_declarations.model_type) return;

    if (hasRerankPathHint(model_dir_path) and
        (manifest.model_type == .embedder or manifest.model_type == .classifier or
            std.mem.eql(u8, manifest.config_model_arch, "qwen3") or
            std.mem.eql(u8, manifest.config_model_arch, "qwen3_vl") or
            std.mem.eql(u8, manifest.config_model_arch, "qwen3vl")))
    {
        manifest.model_type = .reranker;
        manifest.model_type_origin = .path;
        return;
    }

    if (inferModelTypeFromTasks(manifest.tasks)) |task_model_type| {
        manifest.model_type = task_model_type;
        manifest.model_type_origin = .tasks;
        return;
    }

    if (manifest.gliner_model_type.len > 0) {
        manifest.model_type = .extractor;
        if (manifest.inference_bundle_family.len > 0) {
            manifest.model_type_origin = .bundle;
        } else if (manifest.model_type_origin != .config) {
            manifest.model_type_origin = .heuristic;
        }
        return;
    }

    if (manifest.native_arch_hint == .whisper or manifest.native_arch_hint == .parakeet) {
        manifest.model_type = .transcriber;
        manifest.model_type_origin = .config;
        return;
    }
    // Speaker diarizers are frame classifiers over audio, like VAD models.
    if (manifest.native_arch_hint == .nemotron3_diarization) {
        manifest.model_type = .classifier;
        manifest.model_type_origin = .config;
        return;
    }
    if (manifest.model_type != .embedder) return;
    if (manifest.native_arch_hint == .florence or
        std.mem.eql(u8, manifest.config_model_arch, "vision-encoder-decoder") or
        std.mem.eql(u8, manifest.config_model_arch, "moondream1"))
    {
        manifest.model_type = .reader;
        manifest.model_type_origin = .config;
        return;
    }
    // A resolved embedding style pins the model as an embedder even when the
    // backbone arch is generative. Qwen3-Embedding's config.json declares
    // `Qwen3ForCausalLM`/`qwen3` — without this guard the generative-arch
    // flip below would reclassify it as a generator.
    if (manifest.embedding_style != .none) return;
    // Only reinterpret the neutral default (or a role derived from the
    // architecture config itself). Explicit directory, manifest, task, and
    // bundle roles must remain authoritative: decoder backbones are also
    // used by embedding checkpoints.
    const architecture_may_select_role = manifest.model_type_origin == .default or
        manifest.model_type_origin == .config;
    if (architecture_may_select_role and
        manifest.config_model_arch.len > 0 and
        (manifest.isDiffusionGemmaGguf() or manifest.isQwen4() or manifest.isInkling2() or gpt.isGenerativeModel(manifest.config_model_arch)))
    {
        manifest.model_type = .generator;
        manifest.model_type_origin = .config;
    }
}

fn inferModelTypeFromTasks(tasks: []const []const u8) ?ModelType {
    for (tasks) |task| {
        if (std.mem.eql(u8, task, "extract")) return .extractor;
    }
    for (tasks) |task| {
        if (std.mem.eql(u8, task, "rerank")) return .reranker;
    }
    for (tasks) |task| {
        if (std.mem.eql(u8, task, "classify") or std.mem.eql(u8, task, "vad")) return .classifier;
    }
    for (tasks) |task| {
        if (std.mem.eql(u8, task, "read")) return .reader;
    }
    for (tasks) |task| {
        if (std.mem.eql(u8, task, "transcribe")) return .transcriber;
    }
    for (tasks) |task| {
        if (std.mem.eql(u8, task, "rewrite")) return .rewriter;
    }
    for (tasks) |task| {
        if (std.mem.eql(u8, task, "chunk")) return .chunker;
    }
    for (tasks) |task| {
        if (std.mem.eql(u8, task, "generate")) return .generator;
    }
    for (tasks) |task| {
        if (std.mem.eql(u8, task, "embed")) return .embedder;
    }
    return null;
}

fn inferGlinerModelType(manifest: *const ModelManifest, model_dir_path: []const u8) ?[]const u8 {
    if (manifest.gliner_model_type.len > 0) return manifest.gliner_model_type;

    // A declared span wrapper fixes its primary role in both full loading and
    // discovery, independently of the directory name or optional vocabulary.
    // This is a load candidate only; it grants no qualified task/head identity.
    if (manifest.gliner_architecture == .span and manifest.gliner_span_declared and
        manifest.gliner_classification_head == .none and
        std.mem.eql(u8, manifest.config_model_arch, "extractor")) return "gliner2";

    const has_gliner_special_tokens = manifest.gliner_token_p != 0 and
        manifest.gliner_token_c != 0 and
        manifest.gliner_token_e != 0 and
        manifest.gliner_token_r != 0 and
        manifest.gliner_token_sep_text != 0;

    if (std.mem.eql(u8, manifest.config_model_arch, "extractor") and has_gliner_special_tokens) {
        return "gliner2";
    }
    if (hasGlinerPathHint(model_dir_path) and has_gliner_special_tokens) {
        return "gliner2";
    }
    return null;
}

fn hasGlinerPathHint(model_dir_path: []const u8) bool {
    var it = std.mem.tokenizeAny(u8, model_dir_path, "/\\");
    while (it.next()) |component| {
        if (containsAsciiIgnoreCase(component, "gliner")) return true;
    }
    return false;
}

fn hasRerankPathHint(model_dir_path: []const u8) bool {
    var it = std.mem.tokenizeAny(u8, model_dir_path, "/\\");
    while (it.next()) |component| {
        if (containsAsciiIgnoreCase(component, "rerank")) return true;
    }
    return false;
}

fn containsAsciiIgnoreCase(haystack: []const u8, needle: []const u8) bool {
    if (needle.len == 0) return true;
    if (haystack.len < needle.len) return false;

    var start: usize = 0;
    while (start + needle.len <= haystack.len) : (start += 1) {
        if (std.ascii.eqlIgnoreCase(haystack[start .. start + needle.len], needle)) return true;
    }
    return false;
}

fn inferModelTypeFromPath(model_dir_path: []const u8) ?ModelType {
    var it = std.mem.tokenizeAny(u8, model_dir_path, "/\\");
    while (it.next()) |component| {
        if (std.mem.eql(u8, component, "embedders")) return .embedder;
        if (std.mem.eql(u8, component, "rerankers")) return .reranker;
        if (std.mem.eql(u8, component, "chunkers")) return .chunker;
        if (std.mem.eql(u8, component, "generators")) return .generator;
        if (std.mem.eql(u8, component, "extractors")) return .extractor;
        if (std.mem.eql(u8, component, "classifiers")) return .classifier;
        if (std.mem.eql(u8, component, "rewriters")) return .rewriter;
        if (std.mem.eql(u8, component, "readers")) return .reader;
        if (std.mem.eql(u8, component, "transcribers")) return .transcriber;
    }
    return null;
}

fn applyGgufTokenizerMetadata(
    manifest: *ModelManifest,
    allocator: std.mem.Allocator,
    catalog: ?*const ArtifactCatalog,
    model_dir_path: []const u8,
    gguf_path: []const u8,
) !void {
    var region = try c_file.MmapRegion.init(allocator, gguf_path);
    defer region.deinit();
    // This mapping reads tokenizer/architecture metadata, not model payloads.
    // Do not issue a whole-file DONTNEED that defeats rolling-worker prefetch.
    region.preserveFileCacheOnDeinit();

    const has_external_tokenizer = try artifactExists(catalog, allocator, model_dir_path, "tokenizer.json") or
        try artifactExists(catalog, allocator, model_dir_path, "tokenizer.model") or
        try artifactExists(catalog, allocator, model_dir_path, "vocab.json") or
        try artifactExists(catalog, allocator, model_dir_path, "vocab.txt");
    var parsed = if (has_external_tokenizer)
        try gguf_format.parseWithExternalTokenizer(allocator, region.data)
    else
        try gguf_format.parse(allocator, region.data);
    defer parsed.deinit(allocator);

    const view = gguf_metadata.View.init(&parsed);

    // Architecture metadata belongs to the selected weight artifact. A
    // colocated GGUF export may still provide a tokenizer fallback, but it
    // must not overwrite the config for higher-precedence safetensors.
    if (manifest.usesGgufWeights()) {
        if (bert.parseGgufMetadata(view)) |config| {
            manifest.hidden_size = config.hidden_size;
            manifest.intermediate_size = config.intermediate_size;
            manifest.max_position_embeddings = config.max_position_embeddings;
            manifest.num_hidden_layers = config.num_hidden_layers;
            manifest.num_attention_heads = config.num_attention_heads;
            manifest.bert_vocab_size = config.vocab_size;
            manifest.bert_type_vocab_size = config.type_vocab_size;
            manifest.bert_layer_norm_eps = config.layer_norm_eps;
            manifest.bert_model_type = config.model_type;
            manifest.bert_pad_token_id = config.pad_token_id;
            manifest.bert_position_embedding_offset = config.position_embedding_offset;
        }
        if (!manifest.model_manifest_declarations.pooling) {
            if (view.getU64("bert.pooling_type")) |pooling_type| {
                manifest.pooling = switch (pooling_type) {
                    1 => .mean,
                    2 => .cls,
                    3 => .last,
                    else => manifest.pooling,
                };
            }
        }
        // Decoder-embedder GGUFs advertise their pooling under the model
        // architecture key (llama.cpp convention: 1=mean, 2=cls, 3=last).
        // The official Qwen3-Embedding GGUF carries `qwen3.pooling_type = 3`
        // — the only signal distinguishing it from a generative qwen3
        // checkpoint, so it also resolves the embedding style here.
        if (view.getString("general.architecture")) |arch| {
            // A standalone GGUF commonly has no config.json. Preserve its
            // architecture in the manifest so the ordinary model-type hints
            // can distinguish a decoder from the neutral embedder default.
            // An explicit config remains authoritative for mixed-artifact
            // directories.
            if (manifest.config_model_arch.len == 0) {
                manifest.config_model_arch = try allocator.dupe(u8, arch);
            }
            // NVIDIA's Sortformer GGUF export carries its whole configuration.
            if (std.mem.eql(u8, arch, "sortformer") and manifest.native_arch_hint == .none) {
                manifest.diarization_slots = try @import("nemotron3_diarization.zig").sortformerSlots(view);
                manifest.native_arch_hint = .nemotron3_diarization;
            }
            if (std.mem.eql(u8, arch, "inkling2_loop")) {
                inline for (.{ .{ "embedding_length", "hidden_size" }, .{ "context_length", "max_position_embeddings" }, .{ "block_count", "num_hidden_layers" }, .{ "expert_feed_forward_length", "intermediate_size" } }) |field| {
                    if (view.getU64("inkling2_loop." ++ field[0])) |value| {
                        if (std.math.cast(@TypeOf(@field(manifest, field[1])), value)) |geometry|
                            @field(manifest, field[1]) = geometry;
                    }
                }
            }
            if (std.mem.eql(u8, arch, "qwen3")) {
                var key_buf: [64]u8 = undefined;
                // Decoder GGUFs are not parsed by the BERT metadata reader.
                // Use the selected artifact's geometry for output dimensions
                // and run admission rather than retaining BERT-era defaults.
                inline for (.{
                    .{ "embedding_length", "hidden_size" },
                    .{ "feed_forward_length", "intermediate_size" },
                    .{ "block_count", "num_hidden_layers" },
                    .{ "attention.head_count", "num_attention_heads" },
                }) |field| {
                    const geometry_key = std.fmt.bufPrint(&key_buf, "{s}.{s}", .{ arch, field[0] }) catch unreachable;
                    if (view.getU64(geometry_key)) |value| {
                        if (value > 0 and value <= std.math.maxInt(u32)) {
                            @field(manifest.*, field[1]) = @intCast(value);
                            if (comptime std.mem.eql(u8, field[1], "hidden_size")) manifest.hidden_size_resolved = true;
                        }
                    }
                }
                // Without this the manifest keeps its BERT-era default of 512
                // and maxTextSequenceLength() silently truncates long
                // embedding inputs to 512 tokens.
                const ctx_key = std.fmt.bufPrint(&key_buf, "{s}.context_length", .{arch}) catch unreachable;
                if (view.getU64(ctx_key)) |context_length| {
                    if (context_length > 0 and context_length <= std.math.maxInt(u32)) {
                        manifest.max_position_embeddings = @intCast(context_length);
                    }
                }
                const key = std.fmt.bufPrint(&key_buf, "{s}.pooling_type", .{arch}) catch unreachable;
                if (view.getU64(key)) |pooling_type| {
                    const inferred_pooling: ?PoolingStrategy = switch (pooling_type) {
                        1 => .mean,
                        2 => .cls,
                        3 => .last,
                        else => null,
                    };
                    if (inferred_pooling) |pooling| {
                        const declarations = manifest.model_manifest_declarations;
                        if (!declarations.pooling) manifest.pooling = pooling;
                        if (!declarations.model_type) {
                            manifest.model_type = .embedder;
                            manifest.model_type_origin = .config;
                        }
                        if (!declarations.normalize) manifest.normalize = true;
                        if (!declarations.embedding_style and manifest.embedding_style == .none) {
                            manifest.embedding_style = .qwen3_embedding;
                        }
                    } else if (pooling_type == 4) {
                        // llama.cpp RANK pooling marks a generative reranker.
                        // Its classifier tensor represents yes/no output rows,
                        // not a CLS-position encoder head.
                        if (!manifest.model_manifest_declarations.model_type) {
                            manifest.model_type = .reranker;
                            manifest.model_type_origin = .config;
                        }
                    }
                }
            }
        }
    }

    const gguf_model_name = view.getString("tokenizer.ggml.model");
    if (gguf_model_name) |model_name| {
        if (try artifactExists(catalog, allocator, model_dir_path, "tokenizer.model")) {
            manifest.tokenizer_type = .sentencepiece;
        } else if (try artifactExists(catalog, allocator, model_dir_path, "tokenizer.json")) {
            manifest.tokenizer_type = .huggingface;
        } else if (supportsGgufHuggingFaceFallback(model_name) and hasGgufHuggingFaceMetadata(&parsed)) {
            manifest.tokenizer_type = .huggingface;
        } else if (supportsGgufSentencePieceFallback(model_name) and hasGgufSentencePieceMetadata(&parsed)) {
            manifest.tokenizer_type = .sentencepiece;
        } else {
            manifest.tokenizer_type = null;
        }
    } else if (try artifactExists(catalog, allocator, model_dir_path, "tokenizer.model")) {
        manifest.tokenizer_type = .sentencepiece;
    }

    if (view.getBool("tokenizer.ggml.add_bos_token")) |value| {
        manifest.add_bos_token = value;
    }
    if (view.getBool("tokenizer.ggml.add_eos_token")) |value| {
        manifest.add_eos_token = value;
    }
    if (view.getString("tokenizer.chat_template")) |value| {
        if (std.mem.trim(u8, value, &.{ ' ', '\t', '\n', '\r' }).len > 0) {
            if (manifest.chat_template) |old| allocator.free(old);
            manifest.chat_template = try allocator.dupe(u8, value);
        }
    }

    applyGgufSpecialTokenString(allocator, &parsed, "tokenizer.ggml.bos_token_id", &manifest.bos_token);
    applyGgufSpecialTokenString(allocator, &parsed, "tokenizer.ggml.eos_token_id", &manifest.eos_token);
    applyGgufSpecialTokenString(allocator, &parsed, "tokenizer.ggml.unknown_token_id", &manifest.unk_token);
    applyGgufSpecialTokenString(allocator, &parsed, "tokenizer.ggml.padding_token_id", &manifest.pad_token);
}

fn artifactExists(
    catalog: ?*const ArtifactCatalog,
    allocator: std.mem.Allocator,
    model_dir_path: []const u8,
    relative_path: []const u8,
) !bool {
    if (catalog) |value| return value.exists(relative_path);
    return c_file.fileExistsInDirChecked(allocator, model_dir_path, relative_path);
}

fn applyListingGgufArchitecture(manifest: *ModelManifest) !void {
    if (manifest.config_model_arch.len != 0 or !manifest.usesGgufWeights()) return;
    const path = manifest.gguf_path orelse return;
    // Inspect only the architecture key without materializing the tokenizer.
    var region = c_file.MmapRegion.init(manifest.allocator, path) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return,
    };
    region.preserveFileCacheOnDeinit();
    defer region.deinit();
    const arch = gguf_format.readArchitectureFromPrefix(region.data) orelse return;
    if (std.mem.eql(u8, arch, "diffusion-gemma") or std.mem.eql(u8, arch, "qwen4exp") or std.mem.eql(u8, arch, inkling2_architecture)) {
        manifest.config_model_arch = try manifest.allocator.dupe(u8, arch);
    } else if (manifest.gguf_projector_path != null and std.mem.eql(u8, arch, "gemma4")) {
        manifest.gguf_generator_gemma4 = true;
    }
}

fn supportsGgufSentencePieceFallback(model_name: []const u8) bool {
    return std.mem.eql(u8, model_name, "llama") or std.mem.startsWith(u8, model_name, "gemma");
}

fn supportsGgufHuggingFaceFallback(model_name: []const u8) bool {
    return std.mem.eql(u8, model_name, "gpt2") or
        std.mem.eql(u8, model_name, "gemma4") or
        std.mem.eql(u8, model_name, "t5");
}

fn hasGgufSentencePieceMetadata(parsed: *const gguf_format.File) bool {
    const tokens = findMetadataEntry(parsed, "tokenizer.ggml.tokens") orelse return false;
    const scores = findMetadataEntry(parsed, "tokenizer.ggml.scores") orelse return false;
    const token_types = findMetadataEntry(parsed, "tokenizer.ggml.token_type") orelse return false;

    return tokens.value == .array and
        scores.value == .array and
        token_types.value == .array and
        tokens.value.array.element_type == .string and
        (scores.value.array.element_type == .f32 or scores.value.array.element_type == .f64) and
        (token_types.value.array.element_type == .i32 or
            token_types.value.array.element_type == .i64 or
            token_types.value.array.element_type == .u32 or
            token_types.value.array.element_type == .u64);
}

fn hasGgufHuggingFaceMetadata(parsed: *const gguf_format.File) bool {
    const tokens = findMetadataEntry(parsed, "tokenizer.ggml.tokens") orelse return false;
    if (tokens.value != .array or tokens.value.array.element_type != .string) return false;
    if (findMetadataEntry(parsed, "tokenizer.ggml.merges")) |merges| {
        if (merges.value == .array and merges.value.array.element_type == .string) return true;
    }
    const scores = findMetadataEntry(parsed, "tokenizer.ggml.scores") orelse return false;
    const token_types = findMetadataEntry(parsed, "tokenizer.ggml.token_type") orelse return false;
    return scores.value == .array and
        token_types.value == .array and
        (scores.value.array.element_type == .f32 or scores.value.array.element_type == .f64) and
        (token_types.value.array.element_type == .i32 or
            token_types.value.array.element_type == .i64 or
            token_types.value.array.element_type == .u32 or
            token_types.value.array.element_type == .u64);
}

fn applyGgufSpecialTokenString(
    allocator: std.mem.Allocator,
    parsed: *const gguf_format.File,
    id_key: []const u8,
    target: *[]const u8,
) void {
    const view = gguf_metadata.View.init(parsed);
    const token_id_u64 = view.getU64(id_key) orelse return;
    const token_id: usize = @intCast(token_id_u64);

    const entry = findMetadataEntry(parsed, "tokenizer.ggml.tokens") orelse return;
    const arr = switch (entry.value) {
        .array => |value| value,
        else => return,
    };
    if (arr.element_type != .string or token_id >= arr.values.len) return;
    const token = switch (arr.values[token_id]) {
        .string => |value| value,
        else => return,
    };
    if (target.*.len > 0) allocator.free(target.*);
    target.* = allocator.dupe(u8, token) catch return;
}

fn findMetadataEntry(parsed: *const gguf_format.File, key: []const u8) ?*const gguf_format.MetadataEntry {
    for (parsed.metadata) |*entry| {
        if (std.mem.eql(u8, entry.key, key)) return entry;
    }
    return null;
}

fn discoverJinaRetrievalAdapter(manifest: *ModelManifest, catalog: *const ArtifactCatalog) !void {
    manifest.jina_adapter_selection_captured = true;
    if (!std.mem.eql(u8, manifest.config_model_arch, "jina_embeddings_v5")) return;
    manifest.jina_adapter_config_path = try catalog.resolve("adapters/retrieval/adapter_config.json");
    manifest.jina_adapter_weights_path = try catalog.resolve("adapters/retrieval/adapter_model.safetensors");
}

fn findPrimaryOnnx(manifest: *ModelManifest, catalog: *const ArtifactCatalog) !void {
    const a = manifest.allocator;
    for (onnx_subdirs) |subdir| for (onnx_candidates) |name| {
        const relative = try std.fs.path.join(a, &.{ subdir, name });
        defer a.free(relative);
        if (try catalog.resolve(relative)) |path| {
            errdefer a.free(path);
            // Use the same logical name/base contract as companion graphs.
            manifest.onnx_logical_path = try catalog.logicalModelPath(relative);
            manifest.onnx_path = path;
            return;
        }
    };
}

fn findFileInSubdirs(
    allocator: std.mem.Allocator,
    catalog: *const ArtifactCatalog,
    candidates: []const []const u8,
    subdirs: []const []const u8,
) !?[]const u8 {
    for (subdirs) |subdir| {
        for (candidates) |candidate| {
            const relative_path = if (subdir.len > 0)
                try std.fmt.allocPrint(allocator, "{s}/{s}", .{ subdir, candidate })
            else
                try allocator.dupe(u8, candidate);
            defer allocator.free(relative_path);

            if (try catalog.resolveSource(relative_path)) |path| {
                return path;
            }
        }
    }
    return null;
}

fn findFirstExtensionInDir(allocator: std.mem.Allocator, base_dir: []const u8, extension: []const u8) !?[]const u8 {
    if (!c_file.link_libc) {
        var dir = Dir.cwd().openDir(std.Options.debug_io, base_dir, .{ .iterate = true }) catch return null;
        defer dir.close(std.Options.debug_io);
        var iter = dir.iterate();
        while (iter.next(std.Options.debug_io) catch null) |entry| {
            if (entry.name.len == 0 or entry.name[0] == '.') continue;
            if (!std.mem.endsWith(u8, entry.name, extension)) continue;
            return try std.fmt.allocPrint(allocator, "{s}/{s}", .{ base_dir, entry.name });
        }
        return null;
    }

    const base_dir_z = try allocator.dupeSentinel(u8, base_dir, 0);
    defer allocator.free(base_dir_z);

    const dir = c_file.c.opendir(base_dir_z.ptr);
    if (dir == null) return null;
    defer _ = c_file.c.closedir(dir);

    while (c_file.c.readdir(dir)) |entry| {
        const name_z: [*:0]const u8 = @ptrCast(&entry.*.d_name);
        const name = std.mem.span(name_z);
        if (name.len == 0 or name[0] == '.') continue;
        if (!std.mem.endsWith(u8, name, extension)) continue;
        return try std.fmt.allocPrint(allocator, "{s}/{s}", .{ base_dir, name });
    }
    return null;
}

fn isGgufProjectorFileName(name: []const u8) bool {
    if (!std.mem.endsWith(u8, name, ".gguf")) return false;
    const ext = ".gguf";
    const stem = name[0 .. name.len - ext.len];
    // `mmproj` as any delimited token of the stem: `mmproj-model-f16`,
    // `gemma-4-mmproj`, and names such as `diffusion-mmproj-bf16-verified`,
    // which otherwise compete with the decoder for the model's GGUF.
    var tokens = std.mem.tokenizeAny(u8, stem, "-_.");
    while (tokens.next()) |token| if (std.mem.eql(u8, token, "mmproj")) return true;
    return false;
}

fn isGlinerHeadGgufFileName(name: []const u8) bool {
    return std.mem.eql(u8, name, "gliner_head.gguf") or
        std.mem.eql(u8, name, "gliner2-head.gguf") or
        (std.mem.startsWith(u8, name, "gliner2-head.") and std.mem.endsWith(u8, name, ".gguf"));
}

const projector_quant_preference = [_][]const u8{
    "Q8_0", "Q6_K", "Q5_K_M", "Q4_K_M", "F16", "BF16",
};

fn fileNameHasDelimitedTokenIgnoreCase(name: []const u8, token: []const u8) bool {
    if (token.len == 0 or name.len < token.len) return false;
    var start: usize = 0;
    while (start + token.len <= name.len) : (start += 1) {
        if (!std.ascii.eqlIgnoreCase(name[start .. start + token.len], token)) continue;
        const left_boundary = start == 0 or switch (name[start - 1]) {
            '-', '_', '.' => true,
            else => false,
        };
        const end = start + token.len;
        const right_boundary = end == name.len or switch (name[end]) {
            '-', '_', '.' => true,
            else => false,
        };
        if (left_boundary and right_boundary) return true;
    }
    return false;
}

fn projectorPreferenceRank(name: []const u8) u8 {
    for (projector_quant_preference, 0..) |quant, rank| {
        if (fileNameHasDelimitedTokenIgnoreCase(name, quant)) return @intCast(rank);
    }
    return std.math.maxInt(u8);
}

const DiscoveredGgufPaths = struct {
    decoder: ?[]u8 = null,
    projector: ?[]u8 = null,

    pub fn deinit(self: *DiscoveredGgufPaths, allocator: std.mem.Allocator) void {
        if (self.decoder) |path| allocator.free(path);
        if (self.projector) |path| allocator.free(path);
        self.* = undefined;
    }
};

const GgufSelection = struct {
    paths: DiscoveredGgufPaths = .{},
    decoder_key: ?[]u8 = null,
    projector_key: ?[]u8 = null,
    decoder_depth: usize = std.math.maxInt(usize),
    projector_rank: u8 = std.math.maxInt(u8),
    projector_depth: usize = std.math.maxInt(usize),

    pub fn deinit(self: *GgufSelection, allocator: std.mem.Allocator) void {
        if (self.decoder_key) |key| allocator.free(key);
        if (self.projector_key) |key| allocator.free(key);
        self.decoder_key = null;
        self.projector_key = null;
    }

    fn candidatePath(
        allocator: std.mem.Allocator,
        base_dir: ?[]const u8,
        path: []const u8,
    ) ![]u8 {
        if (base_dir) |root| return std.fs.path.join(allocator, &.{ root, path });
        return allocator.dupe(u8, path);
    }

    fn consider(
        self: *GgufSelection,
        allocator: std.mem.Allocator,
        name: []const u8,
        sort_key: []const u8,
        depth: usize,
        base_dir: ?[]const u8,
        resolved_path: []const u8,
    ) !void {
        if (!std.mem.endsWith(u8, name, ".gguf") or isGlinerHeadGgufFileName(name)) return;

        if (isGgufProjectorFileName(name)) {
            const rank = projectorPreferenceRank(name);
            const replace = self.paths.projector == null or rank < self.projector_rank or
                (rank == self.projector_rank and depth < self.projector_depth) or
                (rank == self.projector_rank and depth == self.projector_depth and
                    std.mem.lessThan(u8, sort_key, self.projector_key.?));
            if (!replace) return;

            const owned_path = try candidatePath(allocator, base_dir, resolved_path);
            errdefer allocator.free(owned_path);
            const owned_key = try allocator.dupe(u8, sort_key);
            if (self.paths.projector) |old_path| allocator.free(old_path);
            if (self.projector_key) |old_key| allocator.free(old_key);
            self.paths.projector = owned_path;
            self.projector_key = owned_key;
            self.projector_rank = rank;
            self.projector_depth = depth;
            return;
        }

        const replace = self.paths.decoder == null or depth < self.decoder_depth or
            (depth == self.decoder_depth and std.mem.lessThan(u8, sort_key, self.decoder_key.?));
        if (!replace) return;

        const owned_path = try candidatePath(allocator, base_dir, resolved_path);
        errdefer allocator.free(owned_path);
        const owned_key = try allocator.dupe(u8, sort_key);
        if (self.paths.decoder) |old_path| allocator.free(old_path);
        if (self.decoder_key) |old_key| allocator.free(old_key);
        self.paths.decoder = owned_path;
        self.decoder_key = owned_key;
        self.decoder_depth = depth;
    }
};

fn posixBasename(path: []const u8) []const u8 {
    const start = if (std.mem.lastIndexOfScalar(u8, path, '/')) |index| index + 1 else 0;
    return path[start..];
}

fn resolvedWalkerEntryKind(io: std.Io, entry: Dir.Walker.Entry) !?std.Io.File.Kind {
    if (entry.kind != .unknown) return entry.kind;
    const stat = entry.dir.statFile(io, entry.basename, .{ .follow_symlinks = false }) catch |err| switch (err) {
        // Directory iteration is only a snapshot. A concurrent cleanup may
        // remove an entry before filesystems that report DT_UNKNOWN can stat it.
        error.FileNotFound => return null,
        else => return err,
    };
    return stat.kind;
}

fn discoverGgufPathsWithCatalog(allocator: std.mem.Allocator, catalog: *const ArtifactCatalog) !DiscoveredGgufPaths {
    const io = std.Options.debug_io;
    const base_dir = catalog.storageRoot();
    var selection: GgufSelection = .{};
    defer selection.deinit(allocator);
    errdefer selection.paths.deinit(allocator);

    if (catalog.receipt) |*validated| {
        for (validated.artifacts) |artifact| {
            try selection.consider(
                allocator,
                posixBasename(artifact.path),
                artifact.path,
                std.mem.countScalar(u8, artifact.path, '/') + 1,
                null,
                artifact.canonical_path,
            );
        }
        return selection.paths;
    }

    var dir = Dir.cwd().openDir(io, base_dir, .{ .iterate = true }) catch |err| switch (err) {
        error.FileNotFound, error.NotDir => return .{},
        else => return err,
    };
    defer dir.close(io);

    var walker = try dir.walkSelectively(allocator);
    defer walker.deinit();

    while (try walker.next(io)) |entry| {
        const name = entry.basename;
        if (name.len == 0 or name[0] == '.') continue;
        const kind = (try resolvedWalkerEntryKind(io, entry)) orelse continue;
        if (kind == .directory) {
            var directory_entry = entry;
            directory_entry.kind = .directory;
            try walker.enter(io, directory_entry);
            continue;
        }
        if (kind != .file and kind != .sym_link) continue;
        try selection.consider(
            allocator,
            name,
            entry.path,
            entry.depth(),
            base_dir,
            entry.path,
        );
    }
    return selection.paths;
}

fn discoverGgufPaths(allocator: std.mem.Allocator, base_dir: []const u8) !DiscoveredGgufPaths {
    var catalog = try ArtifactCatalog.initPublished(allocator, base_dir);
    defer catalog.deinit();
    return discoverGgufPathsWithCatalog(allocator, &catalog);
}

fn fillAutoDetectedGgufPaths(manifest: *ModelManifest, allocator: std.mem.Allocator, catalog: *const ArtifactCatalog) !void {
    if (manifest.gguf_path != null and manifest.gguf_projector_path != null) return;
    var discovered = try discoverGgufPathsWithCatalog(allocator, catalog);
    defer discovered.deinit(allocator);
    if (manifest.gguf_path == null) {
        manifest.gguf_path = discovered.decoder;
        discovered.decoder = null;
    }
    if (manifest.gguf_projector_path == null) {
        manifest.gguf_projector_path = discovered.projector;
        discovered.projector = null;
    }
}

fn findFirstGgufInDir(allocator: std.mem.Allocator, base_dir: []const u8, want_projector: bool) !?[]const u8 {
    var discovered = try discoverGgufPaths(allocator, base_dir);
    defer discovered.deinit(allocator);
    const result = if (want_projector) discovered.projector else discovered.decoder;
    if (want_projector) {
        discovered.projector = null;
    } else {
        discovered.decoder = null;
    }
    return result;
}

fn configDeclaresLaya(obj: std.json.ObjectMap) bool {
    const model_type = obj.get("model_type") orelse return false;
    if (model_type != .string or
        (!std.mem.eql(u8, model_type.string, "modernbert") and !std.mem.eql(u8, model_type.string, "modern_bert"))) return false;
    const raw = obj.get("laya") orelse return false;
    _ = @import("laya_config.zig").Config.parse(raw) catch return false;
    return true;
}

test "decision architecture declaration requires a Laya ModernBERT config" {
    const a = std.testing.allocator;
    var good = try std.json.parseFromSlice(std.json.Value, a, "{\"model_type\":\"modernbert\",\"laya\":{}}", .{});
    defer good.deinit();
    try std.testing.expect(configDeclaresLaya(good.value.object));
    var bad = try std.json.parseFromSlice(std.json.Value, a, "{\"model_type\":\"bert\",\"laya\":{}}", .{});
    defer bad.deinit();
    try std.testing.expect(!configDeclaresLaya(bad.value.object));
}

fn applyInklingContext(manifest: *ModelManifest, obj: std.json.ObjectMap) void {
    const architecture = obj.get("model_type") orelse return;
    if (architecture != .string or !std.mem.eql(u8, architecture.string, inkling2_architecture)) return;
    const text = obj.get("text_config") orelse return;
    if (text != .object) return;
    const value = text.object.get("model_max_length") orelse return;
    const limit = jsonU32(value) orelse return;
    if (limit > 0) manifest.max_position_embeddings = limit;
}

fn parseConfigJson(manifest: *ModelManifest, allocator: std.mem.Allocator, json_bytes: []const u8) !void {
    const parsed = try std.json.parseFromSlice(std.json.Value, allocator, json_bytes, .{});
    defer parsed.deinit();

    if (parsed.value != .object) return error.InvalidModelConfig;
    const obj = parsed.value.object;
    applyInklingContext(manifest, obj);
    manifest.laya_declared = configDeclaresLaya(obj);
    const jina_v5_embedding_config = isJinaV5TextEmbeddingConfig(&obj);
    applyVisionTargetFromModelConfig(manifest, obj);

    if (obj.get("hidden_size")) |v| {
        if (jsonU32(v)) |val| {
            manifest.hidden_size = val;
            manifest.hidden_size_resolved = true;
        }
    }
    if (obj.get("intermediate_size")) |v| {
        if (jsonU32(v)) |val| manifest.intermediate_size = val;
    }
    if (obj.get("max_position_embeddings")) |v| {
        if (jsonU32(v)) |val| manifest.max_position_embeddings = val;
    }
    if (obj.get("pad_token_id")) |v| {
        if (v == .integer) manifest.bert_pad_token_id = v.integer;
    }
    if (obj.get("num_hidden_layers")) |v| {
        if (jsonU32(v)) |val| manifest.num_hidden_layers = val;
    }
    if (obj.get("num_attention_heads")) |v| {
        if (jsonU32(v)) |val| manifest.num_attention_heads = val;
    }
    if (obj.get("vocab_size")) |v| {
        if (jsonU32(v)) |val| manifest.bert_vocab_size = val;
    }
    if (obj.get("type_vocab_size")) |v| {
        if (jsonU32(v)) |val| manifest.bert_type_vocab_size = val;
    }
    if (obj.get("layer_norm_eps")) |v| {
        manifest.bert_layer_norm_eps = switch (v) {
            .float => |value| @floatCast(value),
            .integer => |value| @floatFromInt(value),
            else => manifest.bert_layer_norm_eps,
        };
    }

    if (obj.get("num_labels")) |v| {
        if (jsonU32(v)) |val| manifest.num_labels = val;
    }
    if (obj.get("max_width")) |v| {
        if (jsonU32(v)) |val| manifest.gliner_max_width = val;
    }

    // Parse id2label: {"0": "O", "1": "B-PER", ...}
    if (obj.get("id2label")) |v| {
        if (v == .object) {
            const map = v.object;
            if (map.count() > 0) {
                const count = map.count();
                const labels = try allocator.alloc([]const u8, count);
                // Initialize all to empty string literal (not heap-allocated)
                for (labels) |*l| l.* = "";

                var ok = true;
                errdefer {
                    for (labels) |l| {
                        if (l.len > 0) allocator.free(l);
                    }
                    allocator.free(labels);
                }

                var it = map.iterator();
                while (it.next()) |entry| {
                    const key = entry.key_ptr.*;
                    const idx = std.fmt.parseInt(usize, key, 10) catch continue;
                    if (idx < count) {
                        if (entry.value_ptr.* == .string) {
                            labels[idx] = allocator.dupe(u8, entry.value_ptr.string) catch {
                                ok = false;
                                break;
                            };
                        }
                    }
                }
                if (!ok) return error.OutOfMemory;
                manifest.id2label = labels;
                if (manifest.num_labels == 0) manifest.num_labels = @intCast(count);
            }
        }
    }

    if (obj.get("architectures")) |v| {
        if (v == .array) {
            for (v.array.items) |item| {
                if (item != .string) continue;
                if (inferModelTypeFromArchitectureName(item.string)) |inferred| {
                    manifest.model_type = inferred;
                    manifest.model_type_origin = .config;
                    break;
                }
            }
        }
    }

    if (obj.get("model_type")) |v| {
        if (v == .string) {
            const s = v.string;
            const config_model_arch = try allocator.dupe(u8, s);
            if (manifest.config_model_arch.len > 0) allocator.free(manifest.config_model_arch);
            manifest.config_model_arch = config_model_arch;
            // Even when `model_type` describes an encoder family and leaves the
            // enum at its embedder value, it is explicit role evidence rather
            // than the neutral ModelManifest default.
            manifest.model_type_origin = .config;
            if (std.mem.eql(u8, s, "roberta") or std.mem.eql(u8, s, "xlm-roberta")) {
                manifest.bert_model_type = .roberta;
            } else if (std.mem.eql(u8, s, "distilbert")) {
                manifest.bert_model_type = .distilbert;
            } else if (std.mem.eql(u8, s, "whisper")) {
                manifest.native_arch_hint = .whisper;
            } else if (@import("parakeet.zig").isParakeetModel(s)) {
                manifest.native_arch_hint = .parakeet;
            } else if (@import("nemotron3_diarization.zig").isNemotron3DiarizationModel(s)) {
                manifest.diarization_slots = try @import("nemotron3_diarization.zig").speakerSlots(obj);
                manifest.native_arch_hint = .nemotron3_diarization;
            } else if (std.mem.eql(u8, s, "florence2") or
                std.mem.eql(u8, s, "florence-2") or
                std.mem.startsWith(u8, s, "florence"))
            {
                manifest.native_arch_hint = .florence;
            } else if (std.mem.eql(u8, s, "clip") or
                std.mem.eql(u8, s, "clip_text_model") or
                std.mem.eql(u8, s, "clip_vision_model") or
                std.mem.eql(u8, s, "siglip") or
                std.mem.eql(u8, s, "siglip_text_model"))
            {
                manifest.native_arch_hint = .clip;
            } else if (std.mem.eql(u8, s, "clap")) {
                manifest.native_arch_hint = .clap;
            } else if (std.mem.eql(u8, s, "layoutlmv3")) {
                manifest.native_arch_hint = .layoutlmv3;
                if (manifest.model_type == .embedder) manifest.model_type = .classifier;
            } else if (std.mem.eql(u8, s, "jina_embeddings_v5")) {
                manifest.model_type = .embedder;
            } else if (std.mem.eql(u8, s, "embedding_gemma2")) {
                manifest.model_type = .embedder;
                manifest.model_type_origin = .config;
                manifest.embedding_style = .embedding_gemma2;
                manifest.pooling = .mean;
                manifest.normalize = true;
                var inferred_inputs = std.ArrayListUnmanaged([]const u8).empty;
                errdefer {
                    for (inferred_inputs.items) |input| allocator.free(input);
                    inferred_inputs.deinit(allocator);
                }
                try inferred_inputs.append(allocator, try allocator.dupe(u8, "text"));
                if (obj.get("vision_config")) |vision| if (vision == .object)
                    try inferred_inputs.append(allocator, try allocator.dupe(u8, "image"));
                if (obj.get("audio_config")) |audio| if (audio == .object)
                    try inferred_inputs.append(allocator, try allocator.dupe(u8, "audio"));
                replaceOwnedStringArray(allocator, &manifest.inputs, try inferred_inputs.toOwnedSlice(allocator));
            } else if (std.mem.eql(u8, s, "nomic_bert")) {
                // Nomic Embed v1/v1.5 checkpoints require asymmetric literal
                // task prefixes. Keep these in the manifest so HTTP and
                // embedded inference use one model-owned profile.
                markEmbeddingTaskProfileRequired(manifest);
                try setEmbeddingProfilePrefix(manifest, .query, "search_query: ");
                try setEmbeddingProfilePrefix(manifest, .document, "search_document: ");
            }
        }
    }

    if (jina_v5_embedding_config) {
        manifest.model_type = .embedder;
        manifest.model_type_origin = .config;
        manifest.pooling = .last;
        manifest.normalize = true;
        manifest.embedding_style = .jina_v5;
        markEmbeddingTaskProfileRequired(manifest);
        try setEmbeddingProfilePrefix(manifest, .document, "Document: ");
        try setEmbeddingProfilePrefix(manifest, .query, "Query: ");
    }

    // For CLIP/CLAP/multimodal models, text_config contains the text encoder's
    // max_position_embeddings which may differ from the top-level value.
    // If text_config exists, prefer its max_position_embeddings for text encoding.
    if (obj.get("text_config")) |tc| {
        if (tc == .object) {
            if (tc.object.get("max_position_embeddings")) |v| {
                if (jsonU32(v)) |val| manifest.max_position_embeddings = val;
            }
            if (tc.object.get("embedding_dim")) |v| {
                if (jsonU32(v)) |val| manifest.embedding_dimension = val;
            }
        }
    }
    if (obj.get("model_type")) |mt| {
        if (mt == .string and @import("../architectures/embedding_gemma2_config.zig").isModel(mt.string)) {
            const cfg = try @import("../architectures/embedding_gemma2_config.zig").parseConfig(allocator, json_bytes);
            if (manifest.model_manifest_declarations.embedding_style and manifest.embedding_style != .embedding_gemma2) return error.InvalidEmbeddingTaskProfile;
            manifest.embedding_style = .embedding_gemma2;
            manifest.model_type = .embedder;
            manifest.hidden_size = @intCast(cfg.embedding_dim);
            manifest.hidden_size_resolved = true;
            manifest.intermediate_size = @intCast(cfg.intermediate_size);
            manifest.num_hidden_layers = @intCast(cfg.num_hidden_layers);
            manifest.num_attention_heads = @intCast(cfg.num_attention_heads);
            manifest.bert_vocab_size = @intCast(cfg.vocab_size);
            manifest.max_position_embeddings = 8192;
            manifest.pooling = .mean;
            manifest.normalize = true;
            for (manifest.inputs) |input| {
                if (((std.mem.eql(u8, input, "image") or std.mem.eql(u8, input, "video")) and !cfg.vision) or (std.mem.eql(u8, input, "audio") and !cfg.audio)) return error.InvalidEmbeddingTaskProfile;
            }
            if (!manifest.model_manifest_declarations.inputs) {
                try setManifestInputs(allocator, manifest, if (cfg.vision and cfg.audio) &.{ "text", "image", "audio", "video" } else if (cfg.vision) &.{ "text", "image", "video" } else if (cfg.audio) &.{ "text", "audio" } else &.{"text"});
            }
        }
    }
}

fn parseSentenceTransformersPoolingConfig(manifest: *ModelManifest, allocator: std.mem.Allocator, json_bytes: []const u8) !void {
    const parsed = try std.json.parseFromSlice(std.json.Value, allocator, json_bytes, .{});
    defer parsed.deinit();

    if (parsed.value != .object) return;
    const obj = parsed.value.object;
    var selected: ?PoolingStrategy = null;
    if (obj.get("pooling_mode")) |mode| {
        if (mode == .string and std.mem.eql(u8, mode.string, "mean")) selected = .mean;
    }

    // SentenceTransformers 6 emits this compact shape for EmbeddingGemma 2.
    if (obj.get("pooling_mode")) |mode| {
        if (mode == .string) selected = std.meta.stringToEnum(PoolingStrategy, mode.string);
    }
    if (obj.get("embedding_dimension")) |dimension| {
        if (jsonU32(dimension)) |value| manifest.embedding_dimension = value;
    }
    if (obj.get("include_prompt")) |include_prompt| {
        if (include_prompt == .bool) manifest.include_prompt = include_prompt.bool;
    }

    if (jsonBool(obj.get("pooling_mode_cls_token"))) selected = .cls;
    if (jsonBool(obj.get("pooling_mode_mean_tokens"))) {
        if (selected != null) return;
        selected = .mean;
    }
    if (jsonBool(obj.get("pooling_mode_max_tokens"))) {
        if (selected != null) return;
        selected = .max;
    }
    if (jsonBool(obj.get("pooling_mode_lasttoken"))) {
        if (selected != null) return;
        selected = .last;
    }

    // Multiple enabled modes concatenate vectors in SentenceTransformers. Our
    // manifest represents one reduction, so leave its configured/default mode
    // intact rather than silently selecting an incompatible partial output.
    if (selected) |pooling| manifest.pooling = pooling;
}

fn parseListingConfigJson(manifest: *ModelManifest, allocator: std.mem.Allocator, json_bytes: []const u8) !void {
    const parsed = try std.json.parseFromSlice(std.json.Value, allocator, json_bytes, .{});
    defer parsed.deinit();

    if (parsed.value != .object) return error.InvalidModelConfig;
    const obj = parsed.value.object;
    applyInklingContext(manifest, obj);
    manifest.laya_declared = configDeclaresLaya(obj);
    applyVisionTargetFromModelConfig(manifest, obj);

    if (obj.get("architectures")) |v| {
        if (v == .array) {
            for (v.array.items) |item| {
                if (item != .string) continue;
                if (inferModelTypeFromArchitectureName(item.string)) |inferred| {
                    manifest.model_type = inferred;
                    manifest.model_type_origin = .config;
                    break;
                }
            }
        }
    }

    if (obj.get("model_type")) |v| {
        if (v == .string) {
            const s = v.string;
            const config_model_arch = try allocator.dupe(u8, s);
            if (manifest.config_model_arch.len > 0) allocator.free(manifest.config_model_arch);
            manifest.config_model_arch = config_model_arch;
            manifest.model_type_origin = .config;
            if (std.mem.eql(u8, s, "whisper")) {
                manifest.native_arch_hint = .whisper;
            } else if (@import("parakeet.zig").isParakeetModel(s)) {
                manifest.native_arch_hint = .parakeet;
            } else if (@import("nemotron3_diarization.zig").isNemotron3DiarizationModel(s)) {
                manifest.diarization_slots = try @import("nemotron3_diarization.zig").speakerSlots(obj);
                manifest.native_arch_hint = .nemotron3_diarization;
            } else if (std.mem.eql(u8, s, "florence2") or
                std.mem.eql(u8, s, "florence-2") or
                std.mem.startsWith(u8, s, "florence"))
            {
                manifest.native_arch_hint = .florence;
            } else if (std.mem.eql(u8, s, "clip") or
                std.mem.eql(u8, s, "clip_text_model") or
                std.mem.eql(u8, s, "clip_vision_model") or
                std.mem.eql(u8, s, "siglip") or
                std.mem.eql(u8, s, "siglip_text_model"))
            {
                manifest.native_arch_hint = .clip;
            } else if (std.mem.eql(u8, s, "clap")) {
                manifest.native_arch_hint = .clap;
            } else if (std.mem.eql(u8, s, "layoutlmv3")) {
                manifest.native_arch_hint = .layoutlmv3;
                if (manifest.model_type == .embedder) manifest.model_type = .classifier;
            } else if (std.mem.eql(u8, s, "jina_embeddings_v5")) {
                manifest.model_type = .embedder;
            }
        }
    }

    if (obj.get("model_type")) |mt| {
        if (mt == .string and @import("../architectures/embedding_gemma2_config.zig").isModel(mt.string)) {
            const cfg = try @import("../architectures/embedding_gemma2_config.zig").parseConfig(allocator, json_bytes);
            manifest.model_type = .embedder;
            manifest.embedding_style = .embedding_gemma2;
            manifest.hidden_size = 768;
            manifest.max_position_embeddings = 8192;
            manifest.pooling = .mean;
            manifest.normalize = true;
            if (!manifest.model_manifest_declarations.inputs) {
                try setManifestInputs(allocator, manifest, if (cfg.vision and cfg.audio) &.{ "text", "image", "audio", "video" } else if (cfg.vision) &.{ "text", "image", "video" } else if (cfg.audio) &.{ "text", "audio" } else &.{"text"});
            }
        }
    }

    if (isJinaV5TextEmbeddingConfig(&obj)) {
        manifest.model_type = .embedder;
        manifest.model_type_origin = .config;
        manifest.embedding_style = .jina_v5;
    }
}

fn positiveJsonU32(value: std.json.Value) ?u32 {
    if (value != .integer or value.integer <= 0) return null;
    return std.math.cast(u32, value.integer);
}

fn applySquareVisionTarget(manifest: *ModelManifest, value: std.json.Value, overwrite: bool) void {
    const size = positiveJsonU32(value) orelse return;
    if (overwrite or manifest.vision_target_width == null) manifest.vision_target_width = size;
    if (overwrite or manifest.vision_target_height == null) manifest.vision_target_height = size;
}

fn applyVisionTargetFromModelConfig(manifest: *ModelManifest, obj: std.json.ObjectMap) void {
    const vision = obj.get("vision_config") orelse return;
    if (vision != .object) return;
    if (vision.object.get("image_size")) |size| applySquareVisionTarget(manifest, size, true);
}

fn applyPreprocessorSize(manifest: *ModelManifest, value: std.json.Value) void {
    switch (value) {
        // The loaded encoder/session owns spatial geometry. A processor
        // sidecar may complete missing metadata but must not make discovery
        // advertise dimensions different from those the executor will use.
        .integer => applySquareVisionTarget(manifest, value, false),
        .object => |object| {
            if (object.get("width")) |width| {
                if (manifest.vision_target_width == null) {
                    if (positiveJsonU32(width)) |parsed| manifest.vision_target_width = parsed;
                }
            }
            if (object.get("height")) |height| {
                if (manifest.vision_target_height == null) {
                    if (positiveJsonU32(height)) |parsed| manifest.vision_target_height = parsed;
                }
            }
        },
        else => {},
    }
}

test "vision preprocessor geometry cannot override the model executor contract" {
    var manifest = ModelManifest{ .allocator = std.testing.allocator };
    defer manifest.deinit();
    try parseConfigJson(
        &manifest,
        std.testing.allocator,
        "{\"vision_config\":{\"image_size\":336}}",
    );
    try parseVisionPreprocessorJson(
        &manifest,
        std.testing.allocator,
        "{\"size\":{\"width\":224,\"height\":224},\"resample\":3}",
    );
    try std.testing.expectEqual(@as(?u32, 336), manifest.vision_target_width);
    try std.testing.expectEqual(@as(?u32, 336), manifest.vision_target_height);
    try std.testing.expectEqual(VisionResample.bicubic, manifest.vision_resample);
}

fn parseVisionPreprocessorJson(
    manifest: *ModelManifest,
    allocator: std.mem.Allocator,
    json_bytes: []const u8,
) !void {
    const parsed = try std.json.parseFromSlice(std.json.Value, allocator, json_bytes, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidPreprocessorConfig;
    const obj = parsed.value.object;
    if (obj.get("size")) |size| {
        applyPreprocessorSize(manifest, size);
    } else if (obj.get("crop_size")) |size| {
        applyPreprocessorSize(manifest, size);
    }
    if (obj.get("resample")) |resample| {
        if (resample == .integer) {
            manifest.vision_resample = switch (resample.integer) {
                0 => .nearest,
                2 => .bilinear,
                3 => .bicubic,
                else => manifest.vision_resample,
            };
        }
    }
}

fn jsonStringArrayContains(value: std.json.Value, needle: []const u8) bool {
    if (value != .array) return false;
    for (value.array.items) |item| {
        if (item == .string and std.mem.eql(u8, item.string, needle)) return true;
    }
    return false;
}

fn isJinaV5TextEmbeddingConfig(obj: *const std.json.ObjectMap) bool {
    if (obj.get("model_type")) |v| {
        if (v == .string and std.mem.eql(u8, v.string, "jina_embeddings_v5")) return true;
    }

    const task_names = obj.get("task_names") orelse return false;
    if (!jsonStringArrayContains(task_names, "retrieval") or
        !jsonStringArrayContains(task_names, "text-matching") or
        !jsonStringArrayContains(task_names, "clustering"))
    {
        return false;
    }

    const arch = obj.get("architectures") orelse return false;
    return jsonStringArrayContains(arch, "Qwen3Model") or
        jsonStringArrayContains(arch, "JinaEmbeddingsV5Model");
}

fn deinitOwnedStringArray(allocator: std.mem.Allocator, items: [][]const u8) void {
    if (items.len == 0) return;
    for (items) |item| allocator.free(item);
    allocator.free(items);
}

fn dupeJsonStringArray(allocator: std.mem.Allocator, value: std.json.Value) ![][]const u8 {
    if (value != .array) return &.{};

    var items = std.ArrayListUnmanaged([]const u8).empty;
    errdefer {
        for (items.items) |item| allocator.free(item);
        items.deinit(allocator);
    }

    for (value.array.items) |item| {
        if (item != .string) continue;
        const owned = try allocator.dupe(u8, item.string);
        items.append(allocator, owned) catch |err| {
            allocator.free(owned);
            return err;
        };
    }

    if (items.items.len == 0) return &.{};
    return try items.toOwnedSlice(allocator);
}

fn dupeManifestStringArray(allocator: std.mem.Allocator, value: std.json.Value) ![][]const u8 {
    if (value != .array) return error.InvalidModelManifest;

    var items = std.ArrayListUnmanaged([]const u8).empty;
    errdefer {
        for (items.items) |item| allocator.free(item);
        items.deinit(allocator);
    }
    try items.ensureTotalCapacity(allocator, value.array.items.len);
    for (value.array.items) |item| {
        if (item != .string) return error.InvalidModelManifest;
        items.appendAssumeCapacity(try allocator.dupe(u8, item.string));
    }
    if (items.items.len == 0) {
        items.deinit(allocator);
        return &.{};
    }
    return try items.toOwnedSlice(allocator);
}

fn replaceOwnedStringArray(
    allocator: std.mem.Allocator,
    target: *[][]const u8,
    replacement: [][]const u8,
) void {
    deinitOwnedStringArray(allocator, target.*);
    target.* = replacement;
}

fn parseEmbeddingTaskContractJson(value: std.json.Value) !EmbeddingTaskContract {
    if (value != .string) return error.InvalidEmbeddingTaskProfile;
    if (std.mem.eql(u8, value.string, "symmetric")) return .symmetric;
    // `required` is the legacy fail-closed spelling. `profiled` still starts in
    // the unresolved state and becomes profiled only after both roles have
    // actually been declared.
    if (std.mem.eql(u8, value.string, "profiled") or
        std.mem.eql(u8, value.string, "required")) return .required;
    return error.InvalidEmbeddingTaskProfile;
}

fn parseEmbeddingStyleJson(value: std.json.Value) !EmbeddingStyle {
    if (value != .string) return error.InvalidEmbeddingTaskProfile;
    inline for (.{ "none", "jina_v5", "qwen3_embedding", "embedding_gemma2" }) |name| {
        if (std.mem.eql(u8, value.string, name)) return @field(EmbeddingStyle, name);
    }
    return error.InvalidEmbeddingTaskProfile;
}

fn parseManifestModelTypeJson(value: std.json.Value) !ModelType {
    if (value != .string) return error.InvalidModelManifest;
    // "recognizer" is the pre-rename spelling of `.extractor`. Accept it from
    // previously pulled/written model_manifest.json files so they keep
    // working; every manifest written from here on uses "extractor".
    if (std.mem.eql(u8, value.string, "recognizer")) return .extractor;
    return std.meta.stringToEnum(ModelType, value.string) orelse error.InvalidModelManifest;
}

fn parseManifestPoolingJson(value: std.json.Value) !PoolingStrategy {
    if (value != .string) return error.InvalidModelManifest;
    return std.meta.stringToEnum(PoolingStrategy, value.string) orelse error.InvalidModelManifest;
}

fn parseManifestSparse3DOutputLayoutJson(value: std.json.Value) !Sparse3DOutputLayout {
    if (value != .string) return error.InvalidModelManifest;
    return parseSparse3DOutputLayout(value.string) orelse error.InvalidModelManifest;
}

fn parseEmbeddingProfileJson(manifest: *ModelManifest, value: std.json.Value) !void {
    // An explicit profile replaces inferred config.json defaults. Mark it
    // unresolved first so malformed or partial role mappings fail closed in
    // finalizeEmbeddingProfile instead of silently reverting to raw text.
    const inherited_contract = manifest.embedding_profile.task_contract;
    const inherited_contract_explicit = manifest.model_manifest_declarations.embedding_task_contract;
    manifest.embedding_profile.deinit(manifest.allocator);
    manifest.embedding_profile.task_contract = if (inherited_contract_explicit)
        inherited_contract
    else
        .required;
    manifest.model_manifest_declarations.embedding_profile = true;
    if (value != .object) return error.InvalidEmbeddingTaskProfile;

    var fields = value.object.iterator();
    while (fields.next()) |field| {
        if (!std.mem.eql(u8, field.key_ptr.*, "task_contract") and
            !std.mem.eql(u8, field.key_ptr.*, "query") and
            !std.mem.eql(u8, field.key_ptr.*, "document"))
        {
            return error.InvalidEmbeddingTaskProfile;
        }
    }

    if (value.object.get("task_contract")) |contract| {
        const parsed_contract = try parseEmbeddingTaskContractJson(contract);
        if (inherited_contract_explicit and parsed_contract != inherited_contract)
            return error.InvalidEmbeddingTaskProfile;
        manifest.embedding_profile.task_contract = parsed_contract;
        manifest.model_manifest_declarations.embedding_task_contract = true;
    }
    if (value.object.get("query")) |query| {
        if (query != .object) return error.InvalidEmbeddingTaskProfile;
        var query_fields = query.object.iterator();
        while (query_fields.next()) |field| {
            if (!std.mem.eql(u8, field.key_ptr.*, "prefix") and
                !std.mem.eql(u8, field.key_ptr.*, "instruction_template"))
            {
                return error.InvalidEmbeddingTaskProfile;
            }
        }
        if (query.object.get("prefix")) |prefix| {
            if (prefix != .string) return error.InvalidEmbeddingTaskProfile;
            try setEmbeddingProfilePrefix(manifest, .query, prefix.string);
            manifest.model_manifest_declarations.embedding_query_prefix = true;
        }
        if (query.object.get("instruction_template")) |template| {
            if (template != .string) return error.InvalidEmbeddingTaskProfile;
            try setEmbeddingInstructionTemplate(manifest, template.string);
        }
    }
    if (value.object.get("document")) |document| {
        if (document != .object) return error.InvalidEmbeddingTaskProfile;
        var document_fields = document.object.iterator();
        while (document_fields.next()) |field| {
            if (!std.mem.eql(u8, field.key_ptr.*, "prefix"))
                return error.InvalidEmbeddingTaskProfile;
        }
        if (document.object.get("prefix")) |prefix| {
            if (prefix != .string) return error.InvalidEmbeddingTaskProfile;
            try setEmbeddingProfilePrefix(manifest, .document, prefix.string);
            manifest.model_manifest_declarations.embedding_document_prefix = true;
        }
    }
}

fn validateSpecialtyManifestDeclarations(manifest: *const ModelManifest, profile: specialty_qualification.Profile) !void {
    for (manifest.tasks) |task| if (!std.mem.eql(u8, task, "extract")) return error.InvalidModelManifest;
    const capability = if (profile == .pii) "named_entity_recognition" else "classification";
    for (manifest.capabilities) |cap| if (!std.mem.eql(u8, cap, capability)) return error.InvalidModelManifest;
    if (manifest.model_manifest_declarations.model_type and manifest.model_type != .extractor) return error.InvalidModelManifest;
    if (manifest.inputs.len > 0 and (manifest.inputs.len != 1 or !std.mem.eql(u8, manifest.inputs[0], "text"))) return error.InvalidModelManifest;
}

const ManifestDeclarationContext = enum { artifact_load, capability_probe };

fn parseModelManifestJson(manifest: *ModelManifest, allocator: std.mem.Allocator, json_bytes: []const u8) !void {
    return parseModelManifestDeclarations(manifest, allocator, json_bytes, .artifact_load);
}

fn parseModelManifestDeclarations(manifest: *ModelManifest, allocator: std.mem.Allocator, json_bytes: []const u8, context: ManifestDeclarationContext) !void {
    const parsed = std.json.parseFromSlice(std.json.Value, allocator, json_bytes, .{}) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return if (manifest.gliner_specialty_profile != null) error.UnsupportedGlinerSpecialtyArtifact else error.InvalidModelManifest,
    };
    defer parsed.deinit();

    const obj = switch (parsed.value) {
        .object => |object| object,
        else => return if (manifest.gliner_specialty_profile != null) error.UnsupportedGlinerSpecialtyArtifact else error.InvalidModelManifest,
    };
    applyModelManifestDeclarationFields(manifest, allocator, obj, context) catch |err| {
        // A config-derived specialty profile or an explicit specialty assertion
        // makes malformed serving declarations an artifact rejection. Preserve
        // resource errors and every unrelated family's existing error contract.
        if (err == error.InvalidModelManifest and
            (manifest.gliner_specialty_profile != null or obj.get("gliner_specialty_profile") != null))
            return error.UnsupportedGlinerSpecialtyArtifact;
        return err;
    };
    if (manifest.gliner_specialty_profile) |profile| {
        // Exact original configs remain entity-only/classification-only even
        // when a manually supplied declaration omits the durable assertion.
        validateSpecialtyManifestDeclarations(manifest, profile) catch return error.UnsupportedGlinerSpecialtyArtifact;
    }
}

fn applyModelManifestDeclarationFields(manifest: *ModelManifest, allocator: std.mem.Allocator, obj: anytype, context: ManifestDeclarationContext) !void {
    if (obj.get("media_classifier")) |value| {
        var profile = std.json.parseFromValue(@import("media_classifier_profile.zig").Profile, allocator, value, .{}) catch return error.InvalidMediaClassifierProfile;
        defer profile.deinit();
        try profile.value.validate();
        manifest.media_classifier = profile.value;
    }

    // Discovery metadata only. Runtime admission always binds actual bytes.
    if (obj.get("qualified_limits")) |value| {
        if (value != .object) return error.InvalidModelManifest;
        const json = try std.json.Stringify.valueAlloc(allocator, value, .{});
        if (manifest.qualified_limits_json.len > 0) allocator.free(manifest.qualified_limits_json);
        manifest.qualified_limits_json = json;
    }

    if (obj.get("type")) |v| {
        manifest.model_type = try parseManifestModelTypeJson(v);
        manifest.model_type_origin = .manifest;
        manifest.model_manifest_declarations.model_type = true;
    }

    if (obj.get("tasks")) |v| {
        replaceOwnedStringArray(allocator, &manifest.tasks, try dupeManifestStringArray(allocator, v));
    }

    // Parse capabilities array
    if (obj.get("capabilities")) |v| {
        replaceOwnedStringArray(allocator, &manifest.capabilities, try dupeManifestStringArray(allocator, v));
    }

    if (obj.get("inputs")) |v| {
        replaceOwnedStringArray(allocator, &manifest.inputs, try dupeManifestStringArray(allocator, v));
        manifest.model_manifest_declarations.inputs = true;
    }

    if (obj.get("gliner_specialty_profile")) |value| {
        if (value != .string) return error.InvalidModelManifest;
        const expected = std.meta.stringToEnum(specialty_qualification.Profile, value.string) orelse return error.InvalidModelManifest;
        // A durable Antfly assertion prevents renamed installations from
        // falling back to generic span serving after their config changes.
        // Only the actual config digest supplies the execution candidate.
        switch (context) {
            .artifact_load => if (manifest.gliner_specialty_profile != expected) return error.UnsupportedGlinerSpecialtyArtifact,
            // The cheap dispatch probe has deliberately not read config.json.
            // Validate only declarations here, without supplying an execution
            // profile or granting inherited Decide capabilities. Actual listing
            // and session loading still require the config and full identity.
            .capability_probe => try validateSpecialtyManifestDeclarations(manifest, expected),
        }
    }
    if (obj.get("gliner_classification_head")) |v| {
        if (v != .string or !std.mem.eql(u8, v.string, "label_marker_mlp"))
            return error.InvalidModelManifest;
        manifest.gliner_classification_head = .label_marker_mlp;
    }

    if (obj.get("sparse_3d_output_layout")) |v| {
        manifest.sparse_3d_output_layout = try parseManifestSparse3DOutputLayoutJson(v);
        if (obj.get("sparse_output_layout")) |legacy| {
            if (try parseManifestSparse3DOutputLayoutJson(legacy) != manifest.sparse_3d_output_layout.?)
                return error.InvalidModelManifest;
        }
    } else if (obj.get("sparse_output_layout")) |v| {
        manifest.sparse_3d_output_layout = try parseManifestSparse3DOutputLayoutJson(v);
    }

    // Embedding-pipeline overrides. These are the escape hatch for bare GGUF
    // bundles (no sentence-transformers sidecars) and operator overrides.
    if (obj.get("pooling")) |v| {
        manifest.pooling = try parseManifestPoolingJson(v);
        manifest.model_manifest_declarations.pooling = true;
    }
    if (obj.get("normalize")) |v| {
        if (v != .bool) return error.InvalidModelManifest;
        manifest.normalize = v.bool;
        manifest.model_manifest_declarations.normalize = true;
    }
    if (obj.get("embedding_task_contract")) |v| {
        manifest.embedding_profile.task_contract = try parseEmbeddingTaskContractJson(v);
        manifest.model_manifest_declarations.embedding_task_contract = true;
    }
    if (obj.get("embedding_profile")) |v| try parseEmbeddingProfileJson(manifest, v);
    // Legacy flat fields remain read-compatible. New manifests should use
    // embedding_profile.query/document.prefix.
    if (obj.get("query_prefix")) |v| {
        try applyLegacyEmbeddingProfilePrefix(manifest, .query, v);
    }
    if (obj.get("document_prefix")) |v| {
        try applyLegacyEmbeddingProfilePrefix(manifest, .document, v);
    }
    if (obj.get("embedding_style")) |v| {
        manifest.embedding_style = try parseEmbeddingStyleJson(v);
        manifest.model_manifest_declarations.embedding_style = true;
    }
    if (obj.get("embedding_trailing_eos_id")) |v| {
        if (v != .integer) return error.InvalidEmbeddingTaskProfile;
        const token_id = std.math.cast(i32, v.integer) orelse return error.InvalidEmbeddingTaskProfile;
        if (token_id < 0) return error.InvalidEmbeddingTaskProfile;
        manifest.embedding_trailing_eos_id = token_id;
        manifest.model_manifest_declarations.embedding_trailing_eos_id = true;
    }
    if (obj.get("memorilla_profile")) |v| {
        if (v != .string) return error.UnsupportedMemorillaArtifact;
        manifest.memorilla_profile = std.meta.stringToEnum(memorilla_qualification.Profile, v.string) orelse
            return error.UnsupportedMemorillaArtifact;
        manifest.model_manifest_declarations.memorilla_profile = true;
    }
}

fn parseSparse3DOutputLayout(value: []const u8) ?Sparse3DOutputLayout {
    if (std.mem.eql(u8, value, "batch_seq")) return .batch_seq;
    if (std.mem.eql(u8, value, "seq_batch")) return .seq_batch;
    if (std.mem.eql(u8, value, "batch_sequence")) return .batch_seq;
    if (std.mem.eql(u8, value, "sequence_batch")) return .seq_batch;
    return null;
}

fn parseGlinerConfig(manifest: *ModelManifest, allocator: std.mem.Allocator, json_bytes: []const u8) !void {
    // Legacy sidecars encode span-grid widths and overwrite the encoder's
    // position limit. Boundary v3 owns those semantics in config.json.
    if (manifest.gliner_architecture == .boundary) return error.UnsupportedGlinerBoundaryConfiguration;
    const parsed = try std.json.parseFromSlice(std.json.Value, allocator, json_bytes, .{});
    defer parsed.deinit();

    const obj = parsed.value.object;

    if (obj.get("max_width")) |v| {
        if (jsonU32(v)) |val| manifest.gliner_max_width = val;
    }
    if (obj.get("max_len")) |v| {
        if (jsonU32(v)) |val| manifest.max_position_embeddings = val;
    }
    if (obj.get("threshold")) |v| {
        if (v == .float) manifest.gliner_threshold = @floatCast(v.float);
    }
    if (obj.get("flat_ner")) |v| {
        if (v == .bool) manifest.gliner_flat_ner = v.bool;
    }
    if (obj.get("model_type")) |v| {
        if (v == .string and v.string.len > 0) {
            if (std.mem.eql(u8, v.string, gliner_boundary.model_type)) return error.InvalidGlinerBoundaryConfig;
            const gliner_model_type = try allocator.dupe(u8, v.string);
            if (manifest.gliner_model_type.len > 0) allocator.free(manifest.gliner_model_type);
            manifest.gliner_model_type = gliner_model_type;
            if (manifest.gliner_architecture == .unknown) manifest.gliner_architecture = .span;
            // The GLiNER family name is useful even when the operator has
            // explicitly selected a public model type. Preserve that explicit
            // type's provenance instead of making a sidecar appear authoritative.
            if (!manifest.model_manifest_declarations.model_type)
                manifest.model_type_origin = .config;
        }
    }
    if (obj.get("default_labels")) |v| {
        const labels = try dupeJsonStringArray(allocator, v);
        if (labels.len > 0) {
            replaceOwnedStringArray(allocator, &manifest.gliner_default_labels, labels);
        }
    }
    if (obj.get("relation_labels")) |v| {
        const labels = try dupeJsonStringArray(allocator, v);
        if (labels.len > 0) {
            replaceOwnedStringArray(allocator, &manifest.gliner_relation_labels, labels);
        }
    }
    if (obj.get("relation_threshold")) |v| {
        if (v == .float) manifest.gliner_relation_threshold = @floatCast(v.float);
    }
    if (manifest.gliner_relation_labels.len == 0) {
        if (obj.get("tasks")) |tasks_v| {
            if (tasks_v == .object) {
                if (tasks_v.object.get("relations")) |relations_v| {
                    if (relations_v == .object) {
                        if (relations_v.object.get("default_relation_labels")) |labels_v| {
                            const labels = try dupeJsonStringArray(allocator, labels_v);
                            if (labels.len > 0) {
                                replaceOwnedStringArray(allocator, &manifest.gliner_relation_labels, labels);
                            }
                        }
                        if (manifest.gliner_relation_threshold == 0) {
                            if (relations_v.object.get("threshold")) |threshold_v| {
                                if (threshold_v == .float) manifest.gliner_relation_threshold = @floatCast(threshold_v.float);
                            }
                        }
                    }
                }
            }
        }
    }
}

fn parseInferenceBundleJson(manifest: *ModelManifest, allocator: std.mem.Allocator, model_dir_path: []const u8, json_bytes: []const u8) !void {
    _ = try parseInferenceBundleJsonInternal(manifest, allocator, null, model_dir_path, json_bytes);
}

fn parseInferenceBundleJsonWithCatalog(
    manifest: *ModelManifest,
    allocator: std.mem.Allocator,
    catalog: *const ArtifactCatalog,
    json_bytes: []const u8,
) !void {
    _ = try parseInferenceBundleJsonInternal(manifest, allocator, catalog, catalog.model_dir_path, json_bytes);
}

/// Reconcile the model family implied by Antfly bundle metadata with an
/// explicit model_manifest.json declaration. Both files are executable Antfly
/// contracts: agreement preserves the manifest's provenance, disagreement is
/// invalid rather than letting parse order choose the runtime implementation.
fn applyBundleContract(
    allocator: std.mem.Allocator,
    manifest: *ModelManifest,
    bundle_type: ModelType,
    bundle_inputs: []const []const u8,
) !void {
    // Validate the complete contract before mutating either field. This keeps a
    // rejected bundle from partially changing a manifest when, for example,
    // the declared type agrees but the declared input set does not.
    if (manifest.model_manifest_declarations.model_type and manifest.model_type != bundle_type)
        return error.InvalidModelManifest;
    if (manifest.model_manifest_declarations.inputs and !stringSetEql(manifest.inputs, bundle_inputs))
        return error.InvalidModelManifest;

    if (!manifest.model_manifest_declarations.inputs)
        try setManifestInputs(allocator, manifest, bundle_inputs);
    if (!manifest.model_manifest_declarations.model_type) {
        manifest.model_type = bundle_type;
        manifest.model_type_origin = .bundle;
    }
}

fn stringSetEql(lhs: []const []const u8, rhs: []const []const u8) bool {
    if (lhs.len != rhs.len) return false;
    for (lhs) |candidate| {
        var lhs_count: usize = 0;
        var rhs_count: usize = 0;
        for (lhs) |other| {
            if (std.mem.eql(u8, candidate, other)) lhs_count += 1;
        }
        for (rhs) |other| {
            if (std.mem.eql(u8, candidate, other)) rhs_count += 1;
        }
        if (lhs_count != rhs_count) return false;
    }
    return true;
}

fn parseInferenceBundleJsonInternal(
    manifest: *ModelManifest,
    allocator: std.mem.Allocator,
    catalog: ?*const ArtifactCatalog,
    model_dir_path: []const u8,
    json_bytes: []const u8,
) !BundleParseResult {
    const parsed = try parseBundleObject(allocator, json_bytes);
    defer parsed.deinit();

    const obj = parsed.value.object;
    const family_value = obj.get("family") orelse return error.InvalidInferenceBundle;
    if (family_value != .string or family_value.string.len == 0) return error.InvalidInferenceBundle;
    const bundle_family = family_value.string;
    if (std.mem.eql(u8, bundle_family, boundary_bundle.family)) {
        var receipt = try boundary_bundle.parse(allocator, json_bytes);
        errdefer receipt.deinit();
        try manifest.requireRecognizedGlinerArchitecture();
        const config = manifest.gliner_boundary_config orelse return error.InvalidGlinerBoundaryBundle;
        if (config.backbone != receipt.value.backbone) return error.GlinerBoundaryArtifactMismatch;
        try (manifest.gliner_boundary_config_digest orelse return error.InvalidGlinerBoundaryBundle).verify(try boundary_bundle.pinFor(receipt.value.files, "config.json"));
        try (manifest.gliner_boundary_encoder_digest orelse return error.InvalidGlinerBoundaryBundle).verify(try boundary_bundle.pinFor(receipt.value.files, "encoder_config/config.json"));
        for (boundary_bundle.sidecar_names) |name| {
            const sidecar_path = try resolveBundlePath(allocator, catalog, model_dir_path, name);
            allocator.free(sidecar_path);
        }
        const model_path = try resolveBundlePath(allocator, catalog, model_dir_path, boundary_bundle.model_name);
        errdefer allocator.free(model_path);
        const owned_family = try allocator.dupe(u8, bundle_family);
        errdefer allocator.free(owned_family);
        try applyBundleContract(allocator, manifest, .extractor, &.{"text"});
        replaceOwnedString(allocator, &manifest.inference_bundle_family, owned_family);
        setOptionalPath(allocator, &manifest.gguf_path, model_path);
        if (manifest.gliner_boundary_bundle) |*prior| prior.deinit();
        manifest.gliner_boundary_bundle = receipt;
        return .applied;
    }
    if (manifest.gliner_architecture == .boundary) return error.UnsupportedGlinerBoundaryBundle;

    if (std.mem.eql(u8, bundle_family, "gliner2_split_bundle/v1")) {
        if (obj.get("wrapper")) |wrapper| {
            if (wrapper == .string and std.mem.eql(u8, wrapper.string, gliner_boundary.model_type))
                return error.UnsupportedGlinerBoundaryBundle;
        }
        const encoder = obj.get("encoder");
        const head = obj.get("head");
        if (encoder == null or head == null or
            encoder.? != .string or encoder.?.string.len == 0 or
            head.? != .string or head.?.string.len == 0)
        {
            return error.InvalidInferenceBundle;
        }
        // A managed pull may contain only an explicitly selected variant,
        // while the immutable Hub descriptor still names the repo default.
        // Resolve a complete, published GLiNER variant before requiring the
        // absent default; never guess a different single GGUF.
        if (!managed_receipt.artifactPathIsSafe(encoder.?.string) or !managed_receipt.artifactPathIsSafe(head.?.string)) return error.InvalidModelArtifactPath;
        if (catalog) |published| {
            if (!try published.exists(encoder.?.string) or !try published.exists(head.?.string)) {
                if (try published.readOptional("antfly_inference_variants.json")) |variants_bytes| {
                    defer allocator.free(variants_bytes);
                    const variants = try parseBundleObject(allocator, variants_bytes);
                    defer variants.deinit();
                    const family = variants.value.object.get("family") orelse return error.InvalidInferenceBundle;
                    if (family != .string or !std.mem.eql(u8, family.string, "gliner2_variants/v1")) return error.InvalidInferenceBundle;
                    try parseGliner2InferenceVariantsJson(manifest, allocator, catalog, model_dir_path, variants.value.object);
                    if (manifest.isSplitGlinerBundle()) return .applied;
                }
            }
        }
        const encoder_path = try resolveBundlePath(allocator, catalog, model_dir_path, encoder.?.string);
        errdefer allocator.free(encoder_path);
        const head_path = try resolveBundlePath(allocator, catalog, model_dir_path, head.?.string);
        errdefer allocator.free(head_path);
        const owned_family = try allocator.dupe(u8, bundle_family);
        errdefer allocator.free(owned_family);
        const wrapper = obj.get("wrapper");
        const owned_wrapper = if (wrapper != null and wrapper.? == .string and wrapper.?.string.len > 0)
            try allocator.dupe(u8, wrapper.?.string)
        else
            null;
        errdefer if (owned_wrapper) |value| allocator.free(value);
        try applyBundleContract(allocator, manifest, .extractor, &.{"text"});

        replaceOwnedString(allocator, &manifest.inference_bundle_family, owned_family);
        if (owned_wrapper) |value| replaceOwnedString(allocator, &manifest.gliner_model_type, value);
        setOptionalPath(allocator, &manifest.gguf_path, encoder_path);
        if (std.mem.endsWith(u8, head.?.string, ".gguf")) {
            setOptionalPath(allocator, &manifest.gliner_head_gguf_path, head_path);
        } else {
            setOptionalPath(allocator, &manifest.gliner_head_safetensors_path, head_path);
        }
        return .applied;
    }
    if (std.mem.eql(u8, bundle_family, "clipclap_gguf_bundle/v1")) {
        const clip = obj.get("clip") orelse return error.InvalidInferenceBundle;
        const clap = obj.get("clap") orelse return error.InvalidInferenceBundle;
        if (clip != .string or clip.string.len == 0 or clap != .string or clap.string.len == 0) return error.InvalidInferenceBundle;
        const clip_path = try resolveBundlePath(allocator, catalog, model_dir_path, clip.string);
        errdefer allocator.free(clip_path);
        const clap_path = try resolveBundlePath(allocator, catalog, model_dir_path, clap.string);
        errdefer allocator.free(clap_path);
        const owned_family = try allocator.dupe(u8, bundle_family);
        errdefer allocator.free(owned_family);
        const config_model_arch = try allocator.dupe(u8, "clipclap");
        errdefer allocator.free(config_model_arch);
        try applyBundleContract(allocator, manifest, .embedder, &.{ "text", "image", "audio" });

        replaceOwnedString(allocator, &manifest.inference_bundle_family, owned_family);
        setOptionalPath(allocator, &manifest.gguf_path, clip_path);
        setOptionalPath(allocator, &manifest.audio_model_path, clap_path);
        manifest.native_arch_hint = .clip;
        replaceOwnedString(allocator, &manifest.config_model_arch, config_model_arch);
        return .applied;
    }
    if (std.mem.eql(u8, bundle_family, "florence2_gguf_bundle/v1")) {
        const model = obj.get("model") orelse obj.get("gguf") orelse return error.InvalidInferenceBundle;
        if (model != .string or model.string.len == 0) return error.InvalidInferenceBundle;
        {
            try applyFlorence2GgufBundle(
                manifest,
                allocator,
                try resolveBundlePath(allocator, catalog, model_dir_path, model.string),
            );
        }
        return .applied;
    }
    if (std.mem.eql(u8, bundle_family, qwen3_vl_safetensors_bundle_family) or
        std.mem.eql(u8, bundle_family, qwen3_vl_reranker_safetensors_bundle_family))
    {
        const model = obj.get("model") orelse obj.get("safetensors");
        const is_reranker = std.mem.eql(u8, bundle_family, qwen3_vl_reranker_safetensors_bundle_family);
        if (model == null or model.? != .string or model.?.string.len == 0) {
            return error.InvalidInferenceBundle;
        }
        const model_path = try resolveBundlePath(allocator, catalog, model_dir_path, model.?.string);
        errdefer allocator.free(model_path);
        const owned_family = try allocator.dupe(u8, bundle_family);
        errdefer allocator.free(owned_family);
        const owned_arch = try allocator.dupe(u8, "qwen3_vl");
        errdefer allocator.free(owned_arch);
        try applyBundleContract(allocator, manifest, if (is_reranker) .reranker else .generator, &.{ "text", "image" });
        replaceOwnedString(allocator, &manifest.inference_bundle_family, owned_family);
        replaceOwnedString(allocator, &manifest.config_model_arch, owned_arch);
        setOptionalPath(allocator, &manifest.safetensors_path, model_path);
        return .applied;
    }
    if (std.mem.eql(u8, bundle_family, qwen3_vl_gguf_bundle_family) or
        std.mem.eql(u8, bundle_family, qwen3_vl_reranker_gguf_bundle_family))
    {
        const decoder = obj.get("decoder") orelse obj.get("model");
        const projector = obj.get("projector") orelse obj.get("mmproj");
        const is_reranker = std.mem.eql(u8, bundle_family, qwen3_vl_reranker_gguf_bundle_family);
        if (decoder == null or projector == null or
            decoder.? != .string or decoder.?.string.len == 0 or
            projector.? != .string or projector.?.string.len == 0)
        {
            return error.InvalidInferenceBundle;
        }

        const decoder_path = try resolveBundlePath(allocator, catalog, model_dir_path, decoder.?.string);
        errdefer allocator.free(decoder_path);
        const projector_path = try resolveBundlePath(allocator, catalog, model_dir_path, projector.?.string);
        errdefer allocator.free(projector_path);
        const owned_family = try allocator.dupe(u8, bundle_family);
        errdefer allocator.free(owned_family);
        const owned_arch = try allocator.dupe(u8, "qwen3_vl");
        errdefer allocator.free(owned_arch);
        try applyBundleContract(allocator, manifest, if (is_reranker) .reranker else .generator, &.{ "text", "image" });

        replaceOwnedString(allocator, &manifest.inference_bundle_family, owned_family);
        replaceOwnedString(allocator, &manifest.config_model_arch, owned_arch);
        setOptionalPath(allocator, &manifest.gguf_path, decoder_path);
        setOptionalPath(allocator, &manifest.gguf_projector_path, projector_path);
        return .applied;
    }

    if (std.mem.eql(u8, bundle_family, "colqwen2_gguf_bundle/v1")) {
        const model = obj.get("model") orelse return error.InvalidInferenceBundle;
        if (model != .string or model.string.len == 0) return error.InvalidInferenceBundle;
        const model_path = try resolveBundlePath(allocator, catalog, model_dir_path, model.string);
        errdefer allocator.free(model_path);
        if (obj.get("required_sidecars")) |sidecars| {
            if (sidecars != .array) return error.InvalidInferenceBundle;
            for (sidecars.array.items) |sidecar| {
                if (sidecar != .string or sidecar.string.len == 0) return error.InvalidInferenceBundle;
                const path = try resolveBundlePath(allocator, catalog, model_dir_path, sidecar.string);
                allocator.free(path);
            }
        }
        const family = try allocator.dupe(u8, bundle_family);
        errdefer allocator.free(family);
        try applyBundleContract(allocator, manifest, .reranker, &.{ "text", "image" });
        replaceOwnedString(allocator, &manifest.inference_bundle_family, family);
        setOptionalPath(allocator, &manifest.gguf_path, model_path);
        return .applied;
    }
    return .unsupported_family;
}

fn completeClipclapDefaultOnnxPresent(catalog: *const ArtifactCatalog) !bool {
    const required = [_][]const u8{
        "text_model.onnx",
        "visual_model.onnx",
        "audio_model.onnx",
        "text_projection.onnx",
        "visual_projection.onnx",
        "audio_projection.onnx",
    };
    for (&required) |name| {
        if (!try catalog.exists(name)) return false;
    }
    return true;
}

fn shouldUseClipclapGgufVariant(catalog: *const ArtifactCatalog) !bool {
    return !try completeClipclapDefaultOnnxPresent(catalog);
}

fn shouldParseClipclapGgufVariant(catalog: *const ArtifactCatalog) !bool {
    if (try shouldUseClipclapGgufVariant(catalog)) return true;
    // Artifact selection must not depend on compiled accelerator support.
    // A GGUF pair includes its projections and cannot use ONNX sidecars.
    return try catalog.exists("antfly_inference_variants.json");
}

fn parseInferenceVariantsJson(manifest: *ModelManifest, allocator: std.mem.Allocator, model_dir_path: []const u8, json_bytes: []const u8) !void {
    return parseInferenceVariantsJsonInternal(manifest, allocator, null, model_dir_path, json_bytes);
}

fn parseInferenceVariantsJsonWithCatalog(
    manifest: *ModelManifest,
    allocator: std.mem.Allocator,
    catalog: *const ArtifactCatalog,
    json_bytes: []const u8,
) !void {
    return parseInferenceVariantsJsonInternal(manifest, allocator, catalog, catalog.model_dir_path, json_bytes);
}

fn parseInferenceVariantsJsonInternal(
    manifest: *ModelManifest,
    allocator: std.mem.Allocator,
    catalog: ?*const ArtifactCatalog,
    model_dir_path: []const u8,
    json_bytes: []const u8,
) !void {
    const parsed = try parseBundleObject(allocator, json_bytes);
    defer parsed.deinit();

    const obj = parsed.value.object;
    const variants_family = obj.get("family") orelse return error.InvalidInferenceBundle;
    if (variants_family != .string or variants_family.string.len == 0) return error.InvalidInferenceBundle;
    if (manifest.gliner_architecture == .boundary) return error.UnsupportedGlinerBoundaryBundle;
    if (std.mem.eql(u8, variants_family.string, "florence2_variants/v1")) {
        return parseFlorence2InferenceVariantsJson(manifest, allocator, catalog, model_dir_path, obj);
    }
    if (std.mem.eql(u8, variants_family.string, "gliner2_variants/v1")) {
        return parseGliner2InferenceVariantsJson(manifest, allocator, catalog, model_dir_path, obj);
    }
    if (std.mem.eql(u8, variants_family.string, "florence_variants/v1") or
        std.mem.eql(u8, variants_family.string, "florence2_variants/v1"))
    {
        return parseFlorence2InferenceVariantsJson(manifest, allocator, catalog, model_dir_path, obj);
    }
    if (!std.mem.eql(u8, variants_family.string, "clipclap_variants/v1")) return;
    const variants = obj.get("variants") orelse return error.InvalidInferenceBundle;
    if (variants != .array) return error.InvalidInferenceBundle;

    var selected: ?ResolvedClipclapGgufPair = null;
    errdefer if (selected) |*pair| pair.deinit(allocator);
    for (variants.array.items) |variant| {
        if (!try isClipclapGgufVariant(variant)) continue;
        var pair = (try resolveExistingClipclapGgufVariant(allocator, catalog, model_dir_path, variant)) orelse continue;
        if (variant.object.get("format")) |format| {
            if (format == .string and std.mem.eql(u8, format.string, "Q4_K")) {
                if (selected) |*old| old.deinit(allocator);
                selected = pair;
                break;
            }
        }
        if (selected == null) {
            selected = pair;
        } else {
            pair.deinit(allocator);
        }
    }

    var pair = selected orelse return;
    selected = null;
    errdefer pair.deinit(allocator);

    const family = try allocator.dupe(u8, "clipclap_gguf_bundle/v1");
    errdefer allocator.free(family);
    const arch = try allocator.dupe(u8, "clipclap");
    errdefer allocator.free(arch);
    try applyBundleContract(allocator, manifest, .embedder, &.{ "text", "image", "audio" });

    if (manifest.inference_bundle_family.len > 0) allocator.free(manifest.inference_bundle_family);
    manifest.inference_bundle_family = family;
    setOptionalPath(allocator, &manifest.gguf_path, pair.clip_path);
    pair.clip_path = "";
    setOptionalPath(allocator, &manifest.audio_model_path, pair.clap_path);
    pair.clap_path = "";
    manifest.native_arch_hint = .clip;
    if (manifest.config_model_arch.len > 0) allocator.free(manifest.config_model_arch);
    manifest.config_model_arch = arch;
}

fn parseOptionalInferenceVariantsFile(manifest: *ModelManifest, allocator: std.mem.Allocator, catalog: *const ArtifactCatalog) !void {
    const variants_bytes = (try catalog.readOptional("antfly_inference_variants.json")) orelse return;
    defer allocator.free(variants_bytes);
    try parseInferenceVariantsJsonWithCatalog(manifest, allocator, catalog, variants_bytes);
}

fn parseGliner2InferenceVariantsJson(
    manifest: *ModelManifest,
    allocator: std.mem.Allocator,
    catalog: ?*const ArtifactCatalog,
    model_dir_path: []const u8,
    obj: std.json.ObjectMap,
) !void {
    const variants = obj.get("variants") orelse return error.InvalidInferenceBundle;
    if (variants != .array) return error.InvalidInferenceBundle;

    var selected: ?ResolvedGliner2GgufPair = null;
    errdefer if (selected) |*pair| pair.deinit(allocator);
    for (variants.array.items) |variant| {
        if (!try isGliner2GgufVariant(variant)) continue;
        var pair = (try resolveExistingGliner2GgufVariant(allocator, catalog, model_dir_path, variant)) orelse continue;
        if (variant.object.get("format")) |format| {
            if (format == .string and std.mem.eql(u8, format.string, "Q4_K")) {
                if (selected) |*old| old.deinit(allocator);
                selected = pair;
                break;
            }
        }
        if (selected == null) {
            selected = pair;
        } else {
            pair.deinit(allocator);
        }
    }

    var pair = selected orelse return;
    selected = null;
    errdefer pair.deinit(allocator);

    const family = try allocator.dupe(u8, "gliner2_split_bundle/v1");
    errdefer allocator.free(family);
    const wrapper = try allocator.dupe(u8, "gliner2");
    errdefer allocator.free(wrapper);
    try applyBundleContract(allocator, manifest, .extractor, &.{"text"});

    if (manifest.inference_bundle_family.len > 0) allocator.free(manifest.inference_bundle_family);
    manifest.inference_bundle_family = family;
    if (manifest.gliner_model_type.len > 0) allocator.free(manifest.gliner_model_type);
    manifest.gliner_model_type = wrapper;
    setOptionalPath(allocator, &manifest.gguf_path, pair.encoder_path);
    pair.encoder_path = "";
    setOptionalPath(allocator, &manifest.gliner_head_gguf_path, pair.head_path);
    pair.head_path = "";
}

fn parseFlorence2InferenceVariantsJson(
    manifest: *ModelManifest,
    allocator: std.mem.Allocator,
    catalog: ?*const ArtifactCatalog,
    model_dir_path: []const u8,
    obj: std.json.ObjectMap,
) !void {
    const variants = obj.get("variants") orelse return error.InvalidInferenceBundle;
    if (variants != .array) return error.InvalidInferenceBundle;

    var selected: ?ResolvedFlorence2Gguf = null;
    errdefer if (selected) |*model| model.deinit(allocator);
    for (variants.array.items) |variant| {
        if (!try isFlorence2GgufVariant(variant)) continue;
        var model = (try resolveExistingFlorence2GgufVariant(allocator, catalog, model_dir_path, variant)) orelse continue;
        if (variant.object.get("format")) |format| {
            if (format == .string and std.mem.eql(u8, format.string, "Q4_K")) {
                if (selected) |*old| old.deinit(allocator);
                selected = model;
                break;
            }
        }
        if (selected == null) {
            selected = model;
        } else {
            model.deinit(allocator);
        }
    }

    var model = selected orelse return;
    selected = null;
    errdefer model.deinit(allocator);

    try applyFlorence2GgufBundle(manifest, allocator, model.model_path);
    model.model_path = "";
}

fn applyFlorence2GgufBundle(
    manifest: *ModelManifest,
    allocator: std.mem.Allocator,
    gguf_path: []const u8,
) !void {
    var path = gguf_path;
    errdefer if (path.len > 0) allocator.free(path);

    var family = try allocator.dupe(u8, "florence2_gguf_bundle/v1");
    errdefer if (family.len > 0) allocator.free(family);
    var arch = try allocator.dupe(u8, "florence2");
    errdefer if (arch.len > 0) allocator.free(arch);
    try applyBundleContract(allocator, manifest, .reader, &.{ "text", "image" });

    if (manifest.inference_bundle_family.len > 0) allocator.free(manifest.inference_bundle_family);
    manifest.inference_bundle_family = family;
    family = "";
    setOptionalPath(allocator, &manifest.gguf_path, path);
    path = "";
    manifest.native_arch_hint = .florence;
    if (manifest.config_model_arch.len > 0) allocator.free(manifest.config_model_arch);
    manifest.config_model_arch = arch;
    arch = "";
}

const legacy_inkling_pull_manifest = "{\"type\":\"generator\",\"tasks\":[\"generate\"],\"inputs\":[\"text\"]}";

fn parseDirectoryModelManifest(manifest: *ModelManifest, allocator: std.mem.Allocator, bytes: []const u8, source: ?@import("../registry/managed_receipt.zig").DownloadSource) !void {
    try parseModelManifestJson(manifest, allocator, bytes);
    // Early managed pulls omitted the vision tower from synthesized inputs.
    // Preserve the published receipt and any explicitly authored manifests.
    const origin = source orelse return;
    if (manifest.isInkling2() and std.mem.eql(u8, origin.owner, "thinkingmachines") and
        std.mem.eql(u8, origin.name, "Inkling-2-Mini") and
        std.mem.eql(u8, bytes, legacy_inkling_pull_manifest))
        try setManifestInputs(allocator, manifest, &.{ "text", "image" });
}

test "Inkling directory metadata repairs legacy managed pulls" {
    const a = std.testing.allocator;
    const architecture = inkling2_architecture;
    var local: ModelManifest = .{ .allocator = a };
    defer local.deinit();
    const config = try std.json.Stringify.valueAlloc(a, .{
        .model_type = architecture,
        .text_config = .{ .model_max_length = 1048576 },
    }, .{});
    defer a.free(config);
    try parseListingConfigJson(&local, a, config);
    try std.testing.expectEqual(@as(u32, 1048576), local.max_position_embeddings);
    try parseDirectoryModelManifest(&local, a, legacy_inkling_pull_manifest, null);
    try std.testing.expectEqual(@as(usize, 1), local.inputs.len);
    try parseDirectoryModelManifest(&local, a, legacy_inkling_pull_manifest, .{
        .owner = "thinkingmachines",
        .name = "Inkling-2-Mini",
        .variant = "safetensors",
    });
    try std.testing.expectEqual(@as(usize, 2), local.inputs.len);
    try std.testing.expectEqualStrings("image", local.inputs[1]);
}

fn setManifestInputs(allocator: std.mem.Allocator, manifest: *ModelManifest, inputs: []const []const u8) !void {
    if (manifest.inputs.len > 0) {
        for (manifest.inputs) |input| allocator.free(input);
        allocator.free(manifest.inputs);
        manifest.inputs = &.{};
    }

    const owned = try allocator.alloc([]const u8, inputs.len);
    errdefer allocator.free(owned);
    var initialized: usize = 0;
    errdefer {
        for (owned[0..initialized]) |input| allocator.free(input);
    }

    for (inputs, 0..) |input, i| {
        owned[i] = try allocator.dupe(u8, input);
        initialized += 1;
    }
    manifest.inputs = owned;
}

fn removeManifestStrings(allocator: std.mem.Allocator, field: *[][]const u8, removals: []const []const u8) !void {
    var count: usize = 0;
    for (field.*) |existing| {
        for (removals) |removal| {
            if (std.mem.eql(u8, existing, removal)) break;
        } else count += 1;
    }
    if (count == field.len) return;
    const next = try allocator.alloc([]const u8, count);
    var index: usize = 0;
    for (field.*) |existing| {
        for (removals) |removal| {
            if (std.mem.eql(u8, existing, removal)) {
                allocator.free(existing);
                break;
            }
        } else {
            next[index] = existing;
            index += 1;
        }
    }
    allocator.free(field.*);
    field.* = next;
}

fn appendManifestStrings(allocator: std.mem.Allocator, field: *[][]const u8, additions: []const []const u8) !void {
    for (additions) |addition| {
        for (field.*) |existing| {
            if (std.mem.eql(u8, existing, addition)) break;
        } else {
            const owned = try allocator.dupe(u8, addition);
            errdefer allocator.free(owned);
            const next = try allocator.alloc([]const u8, field.len + 1);
            @memcpy(next[0..field.len], field.*);
            next[field.len] = owned;
            if (field.len > 0) allocator.free(field.*);
            field.* = next;
        }
    }
}

const ResolvedClipclapGgufPair = struct {
    clip_path: []const u8,
    clap_path: []const u8,

    pub fn deinit(self: *ResolvedClipclapGgufPair, allocator: std.mem.Allocator) void {
        if (self.clip_path.len > 0) allocator.free(self.clip_path);
        if (self.clap_path.len > 0) allocator.free(self.clap_path);
        self.* = .{ .clip_path = "", .clap_path = "" };
    }
};

const ResolvedGliner2GgufPair = struct {
    encoder_path: []const u8,
    head_path: []const u8,

    pub fn deinit(self: *ResolvedGliner2GgufPair, allocator: std.mem.Allocator) void {
        if (self.encoder_path.len > 0) allocator.free(self.encoder_path);
        if (self.head_path.len > 0) allocator.free(self.head_path);
        self.* = .{ .encoder_path = "", .head_path = "" };
    }
};

const ResolvedFlorence2Gguf = struct {
    model_path: []const u8,

    pub fn deinit(self: *ResolvedFlorence2Gguf, allocator: std.mem.Allocator) void {
        if (self.model_path.len > 0) allocator.free(self.model_path);
        self.* = .{ .model_path = "" };
    }
};

fn resolveExistingClipclapGgufVariant(
    allocator: std.mem.Allocator,
    catalog: ?*const ArtifactCatalog,
    model_dir_path: []const u8,
    variant: std.json.Value,
) !?ResolvedClipclapGgufPair {
    const clip = variant.object.get("clip") orelse return null;
    const clap = variant.object.get("clap") orelse return null;
    if (clip != .string or clip.string.len == 0) return null;
    if (clap != .string or clap.string.len == 0) return null;

    const clip_path = (try resolveArtifact(allocator, catalog, model_dir_path, clip.string, .optional_variant)) orelse return null;
    defer allocator.free(clip_path);
    const clap_path = (try resolveArtifact(allocator, catalog, model_dir_path, clap.string, .optional_variant)) orelse return null;
    errdefer allocator.free(clap_path);
    return .{ .clip_path = try allocator.dupe(u8, clip_path), .clap_path = clap_path };
}

fn resolveExistingGliner2GgufVariant(
    allocator: std.mem.Allocator,
    catalog: ?*const ArtifactCatalog,
    model_dir_path: []const u8,
    variant: std.json.Value,
) !?ResolvedGliner2GgufPair {
    const encoder = variant.object.get("encoder") orelse return null;
    const head = variant.object.get("head") orelse return null;
    if (encoder != .string or encoder.string.len == 0) return null;
    if (head != .string or head.string.len == 0) return null;

    const encoder_path = (try resolveArtifact(allocator, catalog, model_dir_path, encoder.string, .optional_variant)) orelse return null;
    defer allocator.free(encoder_path);
    const head_path = (try resolveArtifact(allocator, catalog, model_dir_path, head.string, .optional_variant)) orelse return null;
    errdefer allocator.free(head_path);
    return .{ .encoder_path = try allocator.dupe(u8, encoder_path), .head_path = head_path };
}

fn resolveExistingFlorence2GgufVariant(
    allocator: std.mem.Allocator,
    catalog: ?*const ArtifactCatalog,
    model_dir_path: []const u8,
    variant: std.json.Value,
) !?ResolvedFlorence2Gguf {
    const model = variant.object.get("model") orelse variant.object.get("gguf") orelse return null;
    if (model != .string or model.string.len == 0) return null;

    const model_path = (try resolveArtifact(allocator, catalog, model_dir_path, model.string, .optional_variant)) orelse return null;
    errdefer allocator.free(model_path);
    return .{ .model_path = model_path };
}

fn isClipclapGgufVariant(variant: std.json.Value) !bool {
    if (variant != .object) return error.InvalidInferenceBundle;
    const target = variant.object.get("target") orelse return error.InvalidInferenceBundle;
    if (target != .string) return error.InvalidInferenceBundle;
    if (!std.mem.eql(u8, target.string, "gguf")) return false;
    const clip = variant.object.get("clip") orelse return error.InvalidInferenceBundle;
    const clap = variant.object.get("clap") orelse return error.InvalidInferenceBundle;
    if (!(clip == .string and clip.string.len > 0 and clap == .string and clap.string.len > 0)) return error.InvalidInferenceBundle;
    return true;
}

fn isGliner2GgufVariant(variant: std.json.Value) !bool {
    if (variant != .object) return error.InvalidInferenceBundle;
    const target = variant.object.get("target") orelse return error.InvalidInferenceBundle;
    if (target != .string) return error.InvalidInferenceBundle;
    if (!std.mem.eql(u8, target.string, "gguf")) return false;
    const encoder = variant.object.get("encoder") orelse return error.InvalidInferenceBundle;
    const head = variant.object.get("head") orelse return error.InvalidInferenceBundle;
    if (!(encoder == .string and encoder.string.len > 0 and head == .string and head.string.len > 0)) return error.InvalidInferenceBundle;
    return true;
}

fn isFlorence2GgufVariant(variant: std.json.Value) !bool {
    if (variant != .object) return error.InvalidInferenceBundle;
    const target = variant.object.get("target") orelse return error.InvalidInferenceBundle;
    if (target != .string) return error.InvalidInferenceBundle;
    if (!std.mem.eql(u8, target.string, "gguf")) return false;
    const model = variant.object.get("model") orelse variant.object.get("gguf") orelse return error.InvalidInferenceBundle;
    if (!(model == .string and model.string.len > 0)) return error.InvalidInferenceBundle;
    return true;
}

const ArtifactRequirement = enum { required, optional_variant };

fn resolveArtifact(
    allocator: std.mem.Allocator,
    catalog: ?*const ArtifactCatalog,
    model_dir_path: []const u8,
    path: []const u8,
    requirement: ArtifactRequirement,
) !?[]const u8 {
    // Validate owned metadata even when a managed receipt omits this variant.
    if (!managed_receipt.artifactPathIsSafe(path)) return error.InvalidModelArtifactPath;
    const resolved = if (catalog) |value|
        try value.resolveSource(path)
    else
        try (ArtifactCatalog{ .allocator = allocator, .model_dir_path = model_dir_path }).resolveSource(path);
    if (resolved) |value| return value;
    if (requirement == .optional_variant) return null;
    return if (catalog != null and catalog.?.receipt != null) error.ModelArtifactNotPublished else error.FileNotFound;
}

fn resolveBundlePath(
    allocator: std.mem.Allocator,
    catalog: ?*const ArtifactCatalog,
    model_dir_path: []const u8,
    path: []const u8,
) ![]const u8 {
    return (try resolveArtifact(allocator, catalog, model_dir_path, path, .required)).?;
}

fn setOptionalPath(allocator: std.mem.Allocator, slot: *?[]const u8, value: []const u8) void {
    if (slot.*) |old| allocator.free(old);
    slot.* = value;
}

fn replaceOwnedString(allocator: std.mem.Allocator, slot: *[]const u8, value: []const u8) void {
    if (slot.*.len > 0) allocator.free(slot.*);
    slot.* = value;
}

const EmbeddingProfileRole = enum { query, document };

fn setEmbeddingProfilePrefix(
    manifest: *ModelManifest,
    role: EmbeddingProfileRole,
    value: []const u8,
) !void {
    const transform = switch (role) {
        .query => &manifest.embedding_profile.query,
        .document => &manifest.embedding_profile.document,
    };
    const owned = if (value.len > 0) try manifest.allocator.dupe(u8, value) else "";
    replaceOwnedString(manifest.allocator, &transform.prefix, owned);
    transform.declared = true;
}

fn applyLegacyEmbeddingProfilePrefix(
    manifest: *ModelManifest,
    role: EmbeddingProfileRole,
    value: std.json.Value,
) !void {
    if (value != .string) return error.InvalidEmbeddingTaskProfile;
    const transform = switch (role) {
        .query => &manifest.embedding_profile.query,
        .document => &manifest.embedding_profile.document,
    };
    const declared = switch (role) {
        .query => manifest.model_manifest_declarations.embedding_query_prefix,
        .document => manifest.model_manifest_declarations.embedding_document_prefix,
    };
    // Legacy flat fields remain read-compatible, but a manifest cannot declare
    // two different execution contracts for the same role. Identical duplicate
    // declarations are accepted to support rolling manifest migrations.
    if (declared) {
        if (!std.mem.eql(u8, transform.prefix, value.string))
            return error.InvalidEmbeddingTaskProfile;
        return;
    }
    try setEmbeddingProfilePrefix(manifest, role, value.string);
    switch (role) {
        .query => manifest.model_manifest_declarations.embedding_query_prefix = true,
        .document => manifest.model_manifest_declarations.embedding_document_prefix = true,
    }
}

fn setEmbeddingInstructionTemplate(manifest: *ModelManifest, value: []const u8) !void {
    const owned = if (value.len > 0) try manifest.allocator.dupe(u8, value) else "";
    replaceOwnedString(manifest.allocator, &manifest.embedding_profile.instruction_template, owned);
}

fn markEmbeddingTaskProfileRequired(manifest: *ModelManifest) void {
    if (!manifest.embedding_profile.isResolved()) manifest.embedding_profile.task_contract = .required;
}

fn hasEmbeddingExecutionContract(manifest: *const ModelManifest) bool {
    const declarations = manifest.model_manifest_declarations;
    return declarations.embedding_profile or
        declarations.embedding_trailing_eos_id or
        declarations.embedding_task_contract or
        declarations.embedding_query_prefix or
        declarations.embedding_document_prefix or
        declarations.embedding_style or
        manifest.embedding_style != .none or
        manifest.embedding_profile.task_contract != .symmetric or
        manifest.embedding_profile.query.declared or
        manifest.embedding_profile.document.declared or
        manifest.embedding_profile.instruction_template.len > 0;
}

fn finalizeEmbeddingProfile(manifest: *ModelManifest) !void {
    if (manifest.embedding_trailing_eos_id != null and !manifest.isLastTokenDecoderEmbedder())
        return error.InvalidEmbeddingTaskProfile;
    if (manifest.embedding_style == .embedding_gemma2) {
        if ((manifest.embedding_profile.query.declared and !std.mem.eql(u8, manifest.embedding_profile.query.prefix, "task: search result | query: ")) or
            (manifest.embedding_profile.document.declared and !std.mem.eql(u8, manifest.embedding_profile.document.prefix, "title: none | text: ")) or
            manifest.embedding_profile.instruction_template.len != 0) return error.InvalidEmbeddingTaskProfile;
    }
    // Embedding transforms are an execution contract, not descriptive metadata.
    // Validate the final resolved type after all manifests, sidecars, and bundle
    // hints have been applied so contradictory sources cannot publish a model
    // whose task-sensitive input rendering would be silently ignored.
    if (manifest.model_type != .embedder and hasEmbeddingExecutionContract(manifest))
        return error.InvalidEmbeddingTaskProfile;

    // Known execution styles are trusted model-family evidence. Their default
    // rendering contracts fill any sidecar fields the checkpoint omitted.
    switch (if (manifest.model_manifest_declarations.embedding_profile) EmbeddingStyle.none else manifest.embedding_style) {
        .qwen3_embedding => {
            markEmbeddingTaskProfileRequired(manifest);
            if (!manifest.embedding_profile.query.declared)
                try setEmbeddingProfilePrefix(manifest, .query, qwen3_embedding_default_query_prefix);
            if (!manifest.embedding_profile.document.declared)
                try setEmbeddingProfilePrefix(manifest, .document, "");
            if (manifest.embedding_profile.instruction_template.len == 0)
                try setEmbeddingInstructionTemplate(manifest, qwen3_embedding_instruction_template);
        },
        .jina_v5 => {
            markEmbeddingTaskProfileRequired(manifest);
            if (!manifest.embedding_profile.query.declared)
                try setEmbeddingProfilePrefix(manifest, .query, "Query: ");
            if (!manifest.embedding_profile.document.declared)
                try setEmbeddingProfilePrefix(manifest, .document, "Document: ");
        },
        .embedding_gemma2 => {
            markEmbeddingTaskProfileRequired(manifest);
            if (!manifest.embedding_profile.query.declared)
                try setEmbeddingProfilePrefix(manifest, .query, try embedding_gemma2.taskPrefix("RETRIEVAL_QUERY"));
            if (!manifest.embedding_profile.document.declared)
                try setEmbeddingProfilePrefix(manifest, .document, try embedding_gemma2.taskPrefix("RETRIEVAL_DOCUMENT"));
        },
        .none => {},
    }

    // Validate an explicitly symmetric declaration before deriving the
    // resolved state. Prefix setters must never rewrite declared intent.
    const has_declared_transform = manifest.embedding_profile.query.declared or
        manifest.embedding_profile.document.declared or
        manifest.embedding_profile.instruction_template.len > 0;
    if (manifest.model_manifest_declarations.embedding_task_contract and
        manifest.embedding_profile.task_contract == .symmetric and
        has_declared_transform)
    {
        return error.InvalidEmbeddingTaskProfile;
    }
    if (manifest.embedding_profile.query.declared and manifest.embedding_profile.document.declared)
        manifest.embedding_profile.task_contract = .profiled;
    if (has_declared_transform and manifest.embedding_profile.task_contract == .symmetric)
        manifest.embedding_profile.task_contract = .required;
    switch (manifest.embedding_profile.task_contract) {
        .required => return error.MissingEmbeddingTaskProfile,
        .profiled => if (!manifest.embedding_profile.query.declared or
            !manifest.embedding_profile.document.declared)
            return error.MissingEmbeddingTaskProfile,
        .symmetric => {},
    }
    const template = manifest.embedding_profile.instruction_template;
    if (template.len > 0 and std.mem.count(u8, template, "{instruction}") != 1)
        return error.InvalidEmbeddingTaskProfile;
    if (manifest.memorilla_profile) |profile| try memorilla_qualification.requireRoleRecipe(profile, manifest.*);
}

fn parseAddedTokens(manifest: *ModelManifest, json_bytes: []const u8) !void {
    const parsed = try std.json.parseFromSlice(std.json.Value, manifest.allocator, json_bytes, .{});
    defer parsed.deinit();

    const obj = parsed.value.object;

    if (obj.get("[P]")) |v| {
        if (v == .integer) manifest.gliner_token_p = @intCast(v.integer);
    }
    if (obj.get("[C]")) |v| {
        if (v == .integer) manifest.gliner_token_c = @intCast(v.integer);
    }
    if (obj.get("[L]")) |v| {
        if (v == .integer) manifest.gliner_token_l = @intCast(v.integer);
    }
    if (obj.get("[E]")) |v| {
        if (v == .integer) manifest.gliner_token_e = @intCast(v.integer);
    }
    if (obj.get("[R]")) |v| {
        if (v == .integer) manifest.gliner_token_r = @intCast(v.integer);
    }
    if (obj.get("[SEP_STRUCT]")) |v| {
        if (v == .integer) manifest.gliner_token_sep_struct = @intCast(v.integer);
    }
    if (obj.get("[SEP_TEXT]")) |v| {
        if (v == .integer) manifest.gliner_token_sep_text = @intCast(v.integer);
    }
}

fn setGlinerSpecialToken(manifest: *ModelManifest, content: []const u8, token_id: i32) void {
    if (std.mem.eql(u8, content, "[P]")) manifest.gliner_token_p = token_id;
    if (std.mem.eql(u8, content, "[C]")) manifest.gliner_token_c = token_id;
    if (std.mem.eql(u8, content, "[L]")) manifest.gliner_token_l = token_id;
    if (std.mem.eql(u8, content, "[E]")) manifest.gliner_token_e = token_id;
    if (std.mem.eql(u8, content, "[R]")) manifest.gliner_token_r = token_id;
    if (std.mem.eql(u8, content, "[SEP_STRUCT]")) manifest.gliner_token_sep_struct = token_id;
    if (std.mem.eql(u8, content, "[SEP_TEXT]")) manifest.gliner_token_sep_text = token_id;
}

fn canSkipEmbedderGlinerTokenScan(manifest: *const ModelManifest, model_dir_path: []const u8, tokenizer_json: []const u8) bool {
    if (manifest.model_type != .embedder) return false;
    const gemma2 = manifest.embedding_style == .embedding_gemma2 and
        @import("../architectures/embedding_gemma2_config.zig").isModel(manifest.config_model_arch);
    const qwen3 = manifest.model_manifest_declarations.model_type and
        manifest.model_manifest_declarations.embedding_style and manifest.embedding_style == .qwen3_embedding;
    if (!gemma2 and !qwen3) return false;
    // Preserve wrapper and multitask models, including GLiNER inferred from
    // only a path/config hint plus the markers in tokenizer.json.
    if (manifest.gliner_model_type.len > 0 or hasGlinerPathHint(model_dir_path) or
        manifest.gliner_head_gguf_path != null or manifest.gliner_head_safetensors_path != null or
        manifest.tasks.len > 0 or manifest.capabilities.len > 0)
        return false;
    if (!gemma2 and manifest.config_model_arch.len > 0 and !std.mem.eql(u8, manifest.config_model_arch, "qwen3")) return false;
    // Keep a fresh conservative scan. EmbeddingGemma 2 checks both literal
    // brackets and Unicode escapes in one pass over its large vocabulary.
    if (gemma2) return embeddingGemma2GlinerMarkersAbsent(tokenizer_json);
    return glinerMarkersAbsentLegacy(tokenizer_json, false);
}

fn glinerMarkersAbsentLegacy(tokenizer_json: []const u8, gemma2: bool) bool {
    var remaining = tokenizer_json;
    while (std.mem.indexOfScalar(u8, remaining, '[')) |offset| {
        const candidate = remaining[offset..];
        inline for (.{ "[P]", "[C]", "[E]", "[R]", "[SEP_TEXT]" }) |marker| {
            if (std.mem.startsWith(u8, candidate, marker)) return false;
        }
        if (gemma2 and (std.mem.startsWith(u8, candidate, "[L]") or std.mem.startsWith(u8, candidate, "[SEP_STRUCT]"))) return false;
        remaining = candidate[1..];
    }
    remaining = tokenizer_json;
    while (std.mem.indexOfScalar(u8, remaining, '\\')) |offset| {
        remaining = remaining[offset + 1 ..];
        if (remaining.len >= 5 and remaining[0] == 'u' and
            std.ascii.isHex(remaining[1]) and std.ascii.isHex(remaining[2]) and
            std.ascii.isHex(remaining[3]) and std.ascii.isHex(remaining[4]))
        {
            if (!gemma2) return false;
            // Every GLiNER marker is ASCII. An unrelated escaped control
            // character (present in the official vocabulary) cannot become
            // part of a marker. Keep the full parser whenever an escape can
            // encode a marker byte, including mixed literal/escaped markers.
            const codepoint = std.fmt.parseInt(u16, remaining[1..5], 16) catch unreachable;
            if (codepoint <= 127 and std.mem.indexOfScalar(u8, "[]PCERLS_TXU", @intCast(codepoint)) != null) return false;
        }
    }
    return true;
}

fn embeddingGemma2GlinerMarkerAt(bytes: []const u8, index: usize) bool {
    const candidate = bytes[index..];
    if (candidate[0] == '[') {
        inline for (.{ "[P]", "[C]", "[E]", "[R]", "[L]", "[SEP_TEXT]", "[SEP_STRUCT]" }) |marker| {
            if (std.mem.startsWith(u8, candidate, marker)) return true;
        }
        return false;
    }
    if (candidate[0] != '\\') return false;
    const tail = candidate[1..];
    if (tail.len < 5 or tail[0] != 'u' or !std.ascii.isHex(tail[1]) or
        !std.ascii.isHex(tail[2]) or !std.ascii.isHex(tail[3]) or !std.ascii.isHex(tail[4])) return false;
    const codepoint = std.fmt.parseInt(u16, tail[1..5], 16) catch unreachable;
    // Any escaped ASCII marker byte conservatively takes the JSON parser,
    // including mixed literal/escaped markers and escaped backslashes.
    return codepoint <= 127 and std.mem.indexOfScalar(u8, "[]PCERLS_TXU", @intCast(codepoint)) != null;
}

fn embeddingGemma2GlinerMarkersAbsent(bytes: []const u8) bool {
    var index: usize = 0;
    while (index + 32 <= bytes.len) : (index += 32) {
        const value: @Vector(32, u8) = bytes[index..][0..32].*;
        var hits = @as(u32, @bitCast(value == @as(@Vector(32, u8), @splat('[')))) |
            @as(u32, @bitCast(value == @as(@Vector(32, u8), @splat('\\'))));
        while (hits != 0) {
            const lane = @ctz(hits);
            if (embeddingGemma2GlinerMarkerAt(bytes, index + lane)) return false;
            hits &= hits - 1;
        }
    }
    while (index < bytes.len) : (index += 1) {
        if (embeddingGemma2GlinerMarkerAt(bytes, index)) return false;
    }
    return true;
}

// Match the independent retained conservative scanner across vector boundaries
// and truncated escapes; actual fresh-file and wrapper tests remain below.
test "embeddinggemma2 tokenizer fused scan preserves every conservative marker boundary" {
    const fragments = [_][]const u8{
        "{}",        "[P]",       "[C]",        "[E]",              "[R]",     "[L]",     "[SEP_TEXT]",     "[SEP_STRUCT]",
        "\\u005bP]", "[\\u0050]", "[P\\u005D]", "[SEP_\\u0054EXT]", "\\u0000", "\\u00e9", "\\ud83d\\ude00", "\\u00G0",
        "\\u",       "[P",        "[SEP_",
    };
    var bytes: [192]u8 = undefined;
    for (0..96) |offset| {
        for (fragments) |fragment| {
            @memset(&bytes, 'a');
            @memcpy(bytes[offset..][0..fragment.len], fragment);
            try std.testing.expectEqual(glinerMarkersAbsentLegacy(&bytes, true), embeddingGemma2GlinerMarkersAbsent(&bytes));
            for (0..fragment.len + 1) |cut| {
                const partial = bytes[0 .. offset + cut];
                try std.testing.expectEqual(glinerMarkersAbsentLegacy(partial, true), embeddingGemma2GlinerMarkersAbsent(partial));
            }
        }
    }
    var generator = std.Random.DefaultPrng.init(17);
    const random = generator.random();
    for (0..10000) |_| {
        random.bytes(&bytes);
        const partial = bytes[0..random.intRangeAtMost(usize, 0, bytes.len)];
        try std.testing.expectEqual(glinerMarkersAbsentLegacy(partial, true), embeddingGemma2GlinerMarkersAbsent(partial));
    }
}

fn parseTokenizerJsonSpecialTokens(manifest: *ModelManifest, allocator: std.mem.Allocator, json_bytes: []const u8) !void {
    const parsed = try @import("tokenizer_special_tokens.zig").parse(allocator, json_bytes);
    defer parsed.deinit();

    if (parsed.value.added_tokens) |tokens| {
        if (tokens == .array) {
            for (tokens.array.items) |entry| {
                if (entry != .object) continue;
                const id_val = entry.object.get("id") orelse continue;
                const content_val = entry.object.get("content") orelse continue;
                if (id_val != .integer or content_val != .string) continue;
                setGlinerSpecialToken(manifest, content_val.string, @intCast(id_val.integer));
            }
        }
    }

    if (parsed.value.added_tokens_decoder) |decoder| {
        if (decoder == .object) {
            var it = decoder.object.iterator();
            while (it.next()) |entry| {
                const token_id = std.fmt.parseInt(i32, entry.key_ptr.*, 10) catch continue;
                if (entry.value_ptr.* != .object) continue;
                const content_val = entry.value_ptr.object.get("content") orelse continue;
                if (content_val != .string) continue;
                setGlinerSpecialToken(manifest, content_val.string, token_id);
            }
        }
    }
}

test "native weight artifact selection has one deterministic precedence" {
    const allocator = std.testing.allocator;
    var manifest = ModelManifest{ .allocator = allocator };
    defer manifest.deinit();

    manifest.gguf_path = try allocator.dupe(u8, "export.gguf");
    try std.testing.expectEqual(
        NativeWeightArtifactKind.gguf,
        manifest.nativeWeightArtifactKind().?,
    );
    try std.testing.expect(manifest.usesGgufWeights());

    manifest.safetensors_index_path = try allocator.dupe(u8, "model.safetensors.index.json");
    try std.testing.expectEqual(
        NativeWeightArtifactKind.sharded_safetensors,
        manifest.nativeWeightArtifactKind().?,
    );
    try std.testing.expect(!manifest.usesGgufWeights());

    manifest.safetensors_path = try allocator.dupe(u8, "model.safetensors");
    try std.testing.expectEqual(
        NativeWeightArtifactKind.safetensors,
        manifest.nativeWeightArtifactKind().?,
    );
}

test "explicit GGUF bundles retain their declared artifact route" {
    const allocator = std.testing.allocator;
    var manifest = ModelManifest{
        .allocator = allocator,
        .inference_bundle_family = try allocator.dupe(u8, "florence2_gguf_bundle/v1"),
        .gguf_path = try allocator.dupe(u8, "model.gguf"),
        .safetensors_path = try allocator.dupe(u8, "model.safetensors"),
    };
    defer manifest.deinit();

    try std.testing.expectEqual(
        NativeWeightArtifactKind.gguf,
        manifest.nativeWeightArtifactKind().?,
    );
    try std.testing.expect(manifest.usesGgufWeights());
}

test "inferModelTypeFromPath detects classifier directory" {
    try std.testing.expectEqual(@as(?ModelType, .classifier), inferModelTypeFromPath("/tmp/models/classifiers/cross-encoder/nli-distilroberta-base"));
}

test "rerank model name overrides sequence classifier config" {
    var manifest = ModelManifest{
        .allocator = std.testing.allocator,
        .model_type = .classifier,
        .model_type_origin = .config,
    };
    try applyImplicitModelTypeHints(&manifest, "/tmp/models/mixedbread-ai/mxbai-rerank-base-v1");
    try std.testing.expectEqual(ModelType.reranker, manifest.model_type);
    try std.testing.expectEqual(ModelTypeOrigin.path, manifest.model_type_origin);
}

test "Qwen3-VL reranker path overrides its conditional-generation base role" {
    const allocator = std.testing.allocator;
    var manifest = ModelManifest{ .allocator = allocator };
    defer manifest.deinit();
    try parseConfigJson(&manifest, allocator,
        \\{"architectures":["Qwen3VLForConditionalGeneration"],"model_type":"qwen3_vl"}
    );
    try std.testing.expectEqual(ModelType.generator, manifest.model_type);
    try applyImplicitModelTypeHints(&manifest, "/models/Qwen/Qwen3-VL-Reranker-2B");
    try std.testing.expectEqual(ModelType.reranker, manifest.model_type);
    try std.testing.expect(manifest.isQwen3VlReranker());
}

test "Qwen3 reranker path overrides its conditional-generation base role" {
    const allocator = std.testing.allocator;
    var manifest = ModelManifest{ .allocator = allocator };
    defer manifest.deinit();
    try parseConfigJson(&manifest, allocator,
        \\{"architectures":["Qwen3ForCausalLM"],"model_type":"qwen3"}
    );
    try std.testing.expectEqual(ModelType.generator, manifest.model_type);
    try applyImplicitModelTypeHints(&manifest, "/models/Qwen/Qwen3-Reranker-0.6B");
    try std.testing.expectEqual(ModelType.reranker, manifest.model_type);
    try std.testing.expect(manifest.isQwen3TextReranker());
    try std.testing.expect(manifest.isQwen3GenerativeReranker());
}

test "Qwen3 sentence-transformers LogitScore sidecar selects generative reranking" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.createDirPath(io, "model");
    try tmp.dir.writeFile(io, .{
        .sub_path = "model/config.json",
        .data =
        \\{"architectures":["Qwen3ForCausalLM"],"model_type":"qwen3","max_position_embeddings":40960}
        ,
    });
    try tmp.dir.writeFile(io, .{
        .sub_path = "model/modules.json",
        .data =
        \\[
        \\  {"idx":0,"name":"0","path":"","type":"sentence_transformers.base.modules.transformer.Transformer"},
        \\  {"idx":1,"name":"1","path":"1_LogitScore","type":"sentence_transformers.cross_encoder.modules.logit_score.LogitScore"}
        \\]
        ,
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "model/model.safetensors", .data = "" });

    const dir_path = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "model" });
    defer allocator.free(dir_path);
    var manifest = try loadFromDir(allocator, dir_path);
    defer manifest.deinit();

    try std.testing.expectEqual(ModelType.reranker, manifest.model_type);
    try std.testing.expectEqual(ModelTypeOrigin.config, manifest.model_type_origin);
    try std.testing.expect(manifest.isQwen3TextReranker());
    try std.testing.expect(manifest.hasInput("text"));
}

test "Qwen3 LogitScore sidecar preserves an explicit serving role in full and listing manifests" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(std.testing.io, .{
        .sub_path = "config.json",
        .data = "{\"architectures\":[\"Qwen3ForCausalLM\"],\"model_type\":\"qwen3\"}",
    });
    try tmp.dir.writeFile(std.testing.io, .{
        .sub_path = "modules.json",
        .data = "[{\"type\":\"sentence_transformers.cross_encoder.modules.logit_score.LogitScore\"}]",
    });
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "model.safetensors", .data = "" });
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "model_manifest.json", .data = "{\"type\":\"generator\"}" });
    const model_dir = try tmp.dir.realPathFileAlloc(std.testing.io, ".", allocator);
    defer allocator.free(model_dir);
    var full = try loadFromDir(allocator, model_dir);
    defer full.deinit();
    var listing = try loadListingFromDir(allocator, model_dir);
    defer listing.deinit();
    for ([_]*const ModelManifest{ &full, &listing }) |manifest| {
        try std.testing.expectEqual(ModelType.generator, manifest.model_type);
        try std.testing.expectEqual(ModelTypeOrigin.manifest, manifest.model_type_origin);
        try std.testing.expect(!manifest.isQwen3TextReranker());
    }
}

test "Whisper conditional generation config remains a transcriber" {
    const allocator = std.testing.allocator;
    var manifest = ModelManifest{ .allocator = allocator };
    defer manifest.deinit();

    try parseConfigJson(&manifest, allocator,
        \\{"architectures":["WhisperForConditionalGeneration"],"model_type":"whisper"}
    );
    try std.testing.expectEqual(ModelType.generator, manifest.model_type);
    try applyImplicitModelTypeHints(&manifest, "/tmp/models/openai/whisper-tiny");
    try std.testing.expectEqual(ModelType.transcriber, manifest.model_type);
}

test "inferModelTypeFromPath detects extractor directory" {
    try std.testing.expectEqual(@as(?ModelType, .extractor), inferModelTypeFromPath("C:\\models\\extractors\\fastino\\gliner2-base-v1"));
}

test "parseManifestModelTypeJson normalizes the legacy recognizer spelling to extractor" {
    try std.testing.expectEqual(ModelType.extractor, try parseManifestModelTypeJson(.{ .string = "recognizer" }));
    try std.testing.expectEqual(ModelType.extractor, try parseManifestModelTypeJson(.{ .string = "extractor" }));
    try std.testing.expectError(error.InvalidModelManifest, parseManifestModelTypeJson(.{ .string = "not_a_model_type" }));
}

test "parseModelManifestJson parses inputs array" {
    var manifest = ModelManifest{ .allocator = std.testing.allocator };
    defer manifest.deinit();

    try parseModelManifestJson(&manifest, std.testing.allocator,
        \\{"type":"extractor","tasks":["extract"],"capabilities":["extraction"],"inputs":["text","image"],"sparse_3d_output_layout":"seq_batch"}
    );

    try std.testing.expect(manifest.hasTask("extract"));
    try std.testing.expect(manifest.hasCapability("extraction"));
    try std.testing.expect(manifest.hasInput("text"));
    try std.testing.expect(manifest.hasInput("image"));
    try std.testing.expectEqual(Sparse3DOutputLayout.seq_batch, manifest.sparse_3d_output_layout.?);
    try std.testing.expectEqual(ModelTypeOrigin.manifest, manifest.model_type_origin);
}

test "decisions public discovery removes stale extraction roles from standalone deciders" {
    const a = std.testing.allocator;
    var laya = ModelManifest{ .allocator = a };
    defer laya.deinit();
    try parseModelManifestJson(&laya, a,
        \\{"type":"classifier","tasks":["extract","classify"],"capabilities":["classification","typed_decisions"],"inputs":["text"]}
    );
    laya.laya_declared = true;
    try applyImplicitModelTypeHints(&laya, "/models/local/laya");
    try std.testing.expect(laya.hasTask("decide"));
    try std.testing.expect(!laya.hasTask("extract") and !laya.hasTask("classify"));
    try std.testing.expect(laya.hasCapability("typed_decisions") and !laya.hasCapability("classification"));

    var embedding = ModelManifest{ .allocator = a };
    defer embedding.deinit();
    try parseModelManifestJson(&embedding, a,
        \\{"type":"embedder","tasks":["extract","decide"],"capabilities":["classification","typed_decisions"],"inputs":["text"]}
    );
    embedding.config_model_arch = try a.dupe(u8, "embedding_gemma2");
    embedding.embedding_style = .embedding_gemma2;
    embedding.pooling = .mean;
    embedding.normalize = true;
    try applyImplicitModelTypeHints(&embedding, "/models/local/embeddinggemma2");
    try std.testing.expect(embedding.hasTask("embed") and embedding.hasTask("decide"));
    try std.testing.expect(!embedding.hasTask("extract"));
    try std.testing.expect(embedding.hasCapability("embedding_similarity") and !embedding.hasCapability("typed_decisions"));
}

test "explicit GLiNER label-marker decision head is extraction-v2 classification only" {
    const a = std.testing.allocator;
    var manifest = ModelManifest{ .allocator = a };
    defer manifest.deinit();
    try parseModelManifestJson(&manifest, a,
        \\{"type":"extractor","tasks":["extract"],"capabilities":["classification"],"inputs":["text"],"gliner_classification_head":"label_marker_mlp"}
    );
    manifest.gliner_model_type = try a.dupe(u8, "gliner2");
    manifest.gliner_token_l = 128007;
    manifest.gliner_token_sep_struct = 128001;
    try applyImplicitModelTypeHints(&manifest, "/models/local/decide");
    try std.testing.expectEqual(GlinerClassificationHead.label_marker_mlp, manifest.gliner_classification_head);
    try std.testing.expectEqual(ModelType.extractor, manifest.model_type);

    var invalid = ModelManifest{ .allocator = a };
    defer invalid.deinit();
    try parseModelManifestJson(&invalid, a,
        \\{"type":"extractor","tasks":["extract"],"capabilities":["extraction"],"inputs":["text"],"gliner_classification_head":"label_marker_mlp"}
    );
    invalid.gliner_model_type = try a.dupe(u8, "gliner2");
    invalid.gliner_token_l = 128007;
    invalid.gliner_token_sep_struct = 128001;
    try std.testing.expectError(error.InvalidModelManifest, applyImplicitModelTypeHints(&invalid, "/models/local/decide"));
}

test "explicit GLiNER label-marker decision head supports typed decisions" {
    const a = std.testing.allocator;
    var manifest = ModelManifest{ .allocator = a };
    defer manifest.deinit();
    try parseModelManifestJson(&manifest, a,
        \\{"type":"extractor","tasks":["extract","decide"],"capabilities":["classification","typed_decisions"],"inputs":["text"],"gliner_classification_head":"label_marker_mlp"}
    );
    manifest.gliner_model_type = try a.dupe(u8, "gliner2");
    manifest.gliner_token_l = 128007;
    manifest.gliner_token_sep_struct = 128001;
    try applyImplicitModelTypeHints(&manifest, "/models/local/decide");
    try std.testing.expect(manifest.hasTask("decide"));
    try std.testing.expect(manifest.hasCapability("typed_decisions"));
    try std.testing.expectEqual(GlinerClassificationHead.label_marker_mlp, manifest.gliner_classification_head);
}

test "raw declared span listing preserves extractor role without granting a decision head" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "config.json", .data =
        \\{"model_type":"extractor","architecture":"span","architecture_version":1,"architectures":["SpanExtractor"],"config_version":3,"span_head":{"span_mode":"markerV0"},"counting_layer":"count_lstm","token_pooling":"first"}
    });
    try tmp.dir.createDirPath(io, "encoder_config");
    try tmp.dir.writeFile(io, .{ .sub_path = "encoder_config/config.json", .data =
        \\{"model_type":"modernbert","attention_bias":false,"mlp_bias":false,"norm_bias":false,"tie_word_embeddings":true,"hidden_size":1792,"intermediate_size":3840,"num_hidden_layers":28,"num_attention_heads":28,"vocab_size":50378,"max_position_embeddings":7999,"global_attn_every_n_layers":3,"local_attention":128,"norm_eps":0.00001,"pad_token_id":50283}
    });
    // This vocabulary must remain unread by candidate discovery. Its actual
    // contents and markers are the loaded session's qualification obligation.
    try tmp.dir.writeFile(io, .{ .sub_path = "tokenizer.json", .data = "not a loaded vocabulary" });
    const path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(path);
    var listing = try loadListingFromDir(a, path);
    defer listing.deinit();
    try std.testing.expectEqual(ModelType.extractor, listing.model_type);
    try std.testing.expectEqualStrings("gliner2", listing.gliner_model_type);
    try std.testing.expect(listing.gliner_span_declared);
    try std.testing.expectEqual(GlinerSpanEncoderFamily.modern_bert, listing.gliner_span_encoder_family);
    try std.testing.expectEqual(GlinerClassificationHead.none, listing.gliner_classification_head);
    try std.testing.expect(!listing.hasCapability("classification") and !listing.hasCapability("typed_decisions"));
    try std.testing.expect(!listing.hasTask("decide"));
    try std.testing.expectEqual(@as(i32, 0), listing.gliner_token_l);

    try tmp.dir.writeFile(io, .{ .sub_path = "tokenizer.json", .data = "{\"added_tokens\":[{\"id\":17,\"content\":\"[L]\"},{\"id\":18,\"content\":\"[SEP_STRUCT]\"}]}" });
    var loaded = try loadFromDir(a, path);
    defer loaded.deinit();
    try std.testing.expectEqual(listing.model_type, loaded.model_type);
    try std.testing.expectEqualStrings(listing.gliner_model_type, loaded.gliner_model_type);
    try std.testing.expectEqual(GlinerClassificationHead.none, loaded.gliner_classification_head);
    try std.testing.expect(!loaded.hasCapability("classification") and !loaded.hasTask("decide"));
}

test "Decide listing reads small marker sidecar for declared classification head" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "config.json", .data =
        \\{"model_type":"extractor","architecture":"span","architecture_version":1,"architectures":["SpanExtractor"],"config_version":3,"span_head":{"span_mode":"markerV0"},"counting_layer":"count_lstm","model_name":"jhu-clsp/ettin-enc-from-dec-1b","token_pooling":"first"}
    });
    try tmp.dir.createDirPath(io, "encoder_config");
    try tmp.dir.writeFile(io, .{ .sub_path = "encoder_config/config.json", .data =
        \\{"model_type":"modernbert","attention_bias":false,"mlp_bias":false,"norm_bias":false,"tie_word_embeddings":true,"hidden_size":1792,"intermediate_size":3840,"num_hidden_layers":28,"num_attention_heads":28,"vocab_size":50378,"max_position_embeddings":7999,"global_attn_every_n_layers":3,"local_attention":128,"norm_eps":0.00001,"pad_token_id":50283}
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "model_manifest.json", .data = "{\"type\":\"extractor\",\"tasks\":[\"extract\"],\"capabilities\":[\"classification\"],\"inputs\":[\"text\"],\"gliner_classification_head\":\"label_marker_mlp\"}" });
    try tmp.dir.writeFile(io, .{ .sub_path = "special_tokens_map.json", .data = "{\"[P]\":0,\"[C]\":0,\"[E]\":0,\"[R]\":0,\"[SEP_TEXT]\":0}" });
    try tmp.dir.writeFile(io, .{ .sub_path = "tokenizer_config.json", .data = "{\"added_tokens_decoder\":{\"128007\":{\"content\":\"[L]\"},\"128001\":{\"content\":\"[SEP_STRUCT]\"}}}" });
    const path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(path);
    var listing = try loadListingFromDir(a, path);
    defer listing.deinit();
    try std.testing.expectEqual(GlinerClassificationHead.label_marker_mlp, listing.gliner_classification_head);
    try std.testing.expectEqual(@as(i32, 128007), listing.gliner_token_l);
    try std.testing.expectEqual(@as(i32, 128001), listing.gliner_token_sep_struct);
    // Ettin's tokenizer_config lists token strings without numeric IDs.
    // Listing then validates the marker IDs from tokenizer.json.
    try tmp.dir.writeFile(io, .{ .sub_path = "tokenizer_config.json", .data = "{\"additional_special_tokens\":[\"[L]\",\"[SEP_STRUCT]\"]}" });
    try std.testing.expectError(error.InvalidModelManifest, loadListingFromDir(a, path));
    try tmp.dir.writeFile(io, .{ .sub_path = "tokenizer.json", .data = "{\"added_tokens\":[{\"id\":128007,\"content\":\"[L]\"},{\"id\":128001,\"content\":\"[SEP_STRUCT]\"}]}" });
    var without_ids = try loadListingFromDir(a, path);
    defer without_ids.deinit();
    try std.testing.expectEqual(GlinerClassificationHead.label_marker_mlp, without_ids.gliner_classification_head);
    try std.testing.expectEqual(@as(i32, 128007), without_ids.gliner_token_l);
    try std.testing.expectError(error.InvalidModelManifest, loadFromDir(a, path));
    try tmp.dir.writeFile(io, .{ .sub_path = "tokenizer_config.json", .data = "[]" });
    try std.testing.expectError(error.InvalidTokenizerConfig, loadListingFromDir(a, path));
}

test "Decide listing accepts explicit span head without legacy marker sidecars" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "config.json", .data =
        \\{"model_type":"extractor","architecture":"span","config_version":3,"architecture_version":1,"architectures":["SpanExtractor"],"span_head":{"span_mode":"markerV0"},"counting_layer":"count_lstm"}
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "model_manifest.json", .data =
        \\{"type":"extractor","tasks":["extract","decide"],"capabilities":["classification","typed_decisions"],"inputs":["text"],"gliner_classification_head":"label_marker_mlp"}
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "tokenizer_config.json", .data =
        \\{"additional_special_tokens":["[L]","[SEP_STRUCT]"]}
    });
    const path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(path);
    try std.testing.expectError(error.InvalidModelManifest, loadListingFromDir(a, path));
    try tmp.dir.writeFile(io, .{ .sub_path = "tokenizer.json", .data = "{\"added_tokens\":[]}" });
    try std.testing.expectError(error.InvalidModelManifest, loadListingFromDir(a, path));
    try tmp.dir.writeFile(io, .{ .sub_path = "tokenizer.json", .data = "{\"added_tokens\":[{\"id\":128007,\"content\":\"[L]\"},{\"id\":128001,\"content\":\"[SEP_STRUCT]\"}]}" });
    var listing = try loadListingFromDir(a, path);
    defer listing.deinit();
    try std.testing.expect(listing.isGlinerDecisionModel());
    try std.testing.expectEqualStrings("gliner2", listing.gliner_model_type);
    try std.testing.expectEqual(@as(i32, 128007), listing.gliner_token_l);
    try std.testing.expectError(error.InvalidModelManifest, loadFromDir(a, path));

    // A head declaration alone cannot turn an unrelated extractor into GLiNER.
    try tmp.dir.writeFile(io, .{ .sub_path = "config.json", .data = "{\"model_type\":\"extractor\"}" });
    try std.testing.expectError(error.InvalidModelManifest, loadListingFromDir(a, path));
}

test "GLiNER Decide listing falls back to tokenizer JSON marker IDs" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "config.json", .data = "{\"model_type\":\"extractor\"}" });
    try tmp.dir.writeFile(io, .{ .sub_path = "model_manifest.json", .data = "{\"type\":\"extractor\",\"tasks\":[\"extract\",\"decide\"],\"capabilities\":[\"classification\",\"typed_decisions\"],\"inputs\":[\"text\"],\"gliner_classification_head\":\"label_marker_mlp\"}" });
    try tmp.dir.writeFile(io, .{ .sub_path = "tokenizer_config.json", .data = "{\"extra_special_tokens\":[\"[SEP_STRUCT]\",\"[SEP_TEXT]\",\"[P]\",\"[C]\",\"[E]\",\"[R]\",\"[L]\"]}" });
    try tmp.dir.writeFile(io, .{ .sub_path = "tokenizer.json", .data = "{\"added_tokens\":[{\"id\":50368,\"content\":\"[SEP_STRUCT]\"},{\"id\":50369,\"content\":\"[SEP_TEXT]\"},{\"id\":50370,\"content\":\"[P]\"},{\"id\":50371,\"content\":\"[C]\"},{\"id\":50372,\"content\":\"[E]\"},{\"id\":50373,\"content\":\"[R]\"},{\"id\":50374,\"content\":\"[L]\"}]}" });
    const path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(path);
    // Parent checkout/worktree names may legitimately contain "gliner".
    try std.testing.expect(!hasGlinerPathHint(tmp.sub_path[0..]));
    var listing = try loadListingFromDir(a, path);
    defer listing.deinit();
    try std.testing.expectEqual(GlinerClassificationHead.label_marker_mlp, listing.gliner_classification_head);
    try std.testing.expect(listing.hasTask("decide"));
    try std.testing.expect(listing.hasCapability("typed_decisions"));
    try std.testing.expectEqual(@as(i32, 50374), listing.gliner_token_l);
    try std.testing.expectEqual(@as(i32, 50368), listing.gliner_token_sep_struct);
    var loaded = try loadFromDir(a, path);
    defer loaded.deinit();
    try std.testing.expectEqual(GlinerClassificationHead.label_marker_mlp, loaded.gliner_classification_head);
    try std.testing.expect(loaded.hasTask("decide"));
    try std.testing.expect(loaded.hasCapability("typed_decisions"));
}

test "GLiNER tokenizer metadata keeps classification and schema separator markers distinct" {
    var manifest = ModelManifest{ .allocator = std.testing.allocator };
    parseAddedTokens(&manifest,
        \\{"[C]":128004,"[L]":128007,"[SEP_STRUCT]":128001,"[SEP_TEXT]":128002}
    ) catch unreachable;
    try std.testing.expectEqual(@as(i32, 128004), manifest.gliner_token_c);
    try std.testing.expectEqual(@as(i32, 128007), manifest.gliner_token_l);
    try std.testing.expectEqual(@as(i32, 128001), manifest.gliner_token_sep_struct);
    try std.testing.expectEqual(@as(i32, 128002), manifest.gliner_token_sep_text);
}

fn parseTokenizerConfig(manifest: *ModelManifest, allocator: std.mem.Allocator, json_bytes: []const u8) !void {
    const parsed = try std.json.parseFromSlice(std.json.Value, allocator, json_bytes, .{});
    defer parsed.deinit();

    if (parsed.value != .object) return error.InvalidTokenizerConfig;
    const obj = parsed.value.object;

    if (obj.get("added_tokens_decoder")) |v| {
        if (v == .object) {
            var it = v.object.iterator();
            while (it.next()) |entry| {
                const token_id = std.fmt.parseInt(i32, entry.key_ptr.*, 10) catch continue;
                if (entry.value_ptr.* != .object) continue;
                const content_v = entry.value_ptr.object.get("content") orelse continue;
                if (content_v != .string) continue;
                setGlinerSpecialToken(manifest, content_v.string, token_id);
            }
        }
    }

    // Extract special tokens (can be string or {"content": "..."} object)
    manifest.bos_token = try extractToken(allocator, obj, "bos_token");
    manifest.eos_token = try extractToken(allocator, obj, "eos_token");
    manifest.unk_token = try extractToken(allocator, obj, "unk_token");
    manifest.pad_token = try extractToken(allocator, obj, "pad_token");
    if (obj.get("add_bos_token")) |v| {
        if (v == .bool) manifest.add_bos_token = v.bool;
    }
    if (obj.get("add_eos_token")) |v| {
        if (v == .bool) manifest.add_eos_token = v.bool;
    }

    // Chat template can also be in tokenizer_config.json
    if (manifest.chat_template == null) {
        if (obj.get("chat_template")) |v| {
            if (v == .string and v.string.len > 0) {
                manifest.chat_template = try allocator.dupe(u8, v.string);
            }
        }
    }

    // Never silently replace a supplied template: doing so can discard tool
    // history or change the model's thinking protocol.
    if (obj.get("sot_token")) |v| {
        if (v == .string and std.mem.eql(u8, v.string, "<|turn>")) {
            if (manifest.chat_template == null) {
                manifest.chat_template = try allocator.dupe(u8, gemma4_chat_template);
            }
        }
    }
}

fn extractToken(allocator: std.mem.Allocator, obj: std.json.ObjectMap, key: []const u8) ![]const u8 {
    if (obj.get(key)) |v| {
        switch (v) {
            .string => |s| if (s.len > 0) return try allocator.dupe(u8, s),
            .object => |o| {
                if (o.get("content")) |cv| {
                    if (cv == .string and cv.string.len > 0)
                        return try allocator.dupe(u8, cv.string);
                }
            },
            else => {},
        }
    }
    return "";
}

fn inferModelTypeFromArchitectureName(arch_name: []const u8) ?ModelType {
    if (std.mem.endsWith(u8, arch_name, "ForTokenClassification")) return .extractor;
    if (std.mem.endsWith(u8, arch_name, "ForSequenceClassification")) return .classifier;
    if (std.mem.eql(u8, arch_name, "VisionEncoderDecoderModel")) return .reader;
    if (std.mem.endsWith(u8, arch_name, "ForConditionalGeneration")) return .generator;
    if (std.mem.endsWith(u8, arch_name, "ForCausalLM")) return .generator;
    if (std.mem.endsWith(u8, arch_name, "LMHeadModel")) return .generator;
    return null;
}

fn jsonU32(val: std.json.Value) ?u32 {
    return switch (val) {
        .integer => |i| std.math.cast(u32, i),
        else => null,
    };
}

fn jsonBool(val: ?std.json.Value) bool {
    return if (val) |value| switch (value) {
        .bool => |enabled| enabled,
        else => false,
    } else false;
}

// -- Tests --

test "Memorilla production manifest profiles are explicit and role fenced" {
    const a = std.testing.allocator;
    var encoder = ModelManifest{ .allocator = a };
    defer encoder.deinit();
    try std.testing.expect(encoder.memorilla_profile == null);
    try parseModelManifestJson(&encoder, a, @import("../registry/memorilla_catalog.zig").encoder_manifest);
    try finalizeEmbeddingProfile(&encoder);
    try std.testing.expectEqual(memorilla_qualification.Profile.qwen3_encoder_f32_v1, encoder.memorilla_profile.?);
    var copied = try encoder.clone(a);
    defer copied.deinit();
    try std.testing.expectEqual(encoder.memorilla_profile, copied.memorilla_profile);
    encoder.embedding_profile.instruction_template = try a.dupe(u8, "Instruct: {instruction}");
    try std.testing.expectError(error.UnsupportedMemorillaArtifact, finalizeEmbeddingProfile(&encoder));
    var decoder = ModelManifest{ .allocator = a };
    defer decoder.deinit();
    try parseModelManifestJson(&decoder, a, @import("../registry/memorilla_catalog.zig").decoder_manifest);
    try finalizeEmbeddingProfile(&decoder);
    decoder.model_type = .embedder;
    try std.testing.expectError(error.UnsupportedMemorillaArtifact, finalizeEmbeddingProfile(&decoder));
    var unknown = ModelManifest{ .allocator = a };
    defer unknown.deinit();
    try std.testing.expectError(error.UnsupportedMemorillaArtifact, parseModelManifestJson(&unknown, a, "{\"memorilla_profile\":\"automatic\"}"));
}

test "embedding trailing EOS identity is explicit and retains legacy fallback" {
    const a = std.testing.allocator;
    var manifest = ModelManifest{ .allocator = a, .model_type = .embedder, .embedding_style = .qwen3_embedding };
    defer manifest.deinit();
    try std.testing.expectEqual(@as(?i32, 151645), manifest.embeddingTrailingEosId(151645));
    try std.testing.expect(manifest.embeddingTrailingEosId(-1) == null);
    try parseModelManifestJson(&manifest, a,
        \\{"type":"embedder","embedding_style":"qwen3_embedding","embedding_trailing_eos_id":151643}
    );
    try finalizeEmbeddingProfile(&manifest);
    try std.testing.expectEqual(@as(?i32, 151643), manifest.embeddingTrailingEosId(151645));
    try std.testing.expectEqual(@as(?i32, 151643), manifest.embeddingTrailingEosId(-1));
    var copied = try manifest.clone(a);
    defer copied.deinit();
    try std.testing.expectEqual(@as(?i32, 151643), copied.embeddingTrailingEosId(151645));

    var encoder = ModelManifest{ .allocator = a, .model_type = .embedder };
    defer encoder.deinit();
    try std.testing.expect(encoder.embeddingTrailingEosId(151645) == null);
}

test "embedding trailing EOS declarations reject invalid token identities and model roles" {
    const a = std.testing.allocator;
    inline for (.{ "null", "true", "\"151643\"", "-1", "2147483648", "1.5" }) |invalid| {
        var manifest = ModelManifest{ .allocator = a };
        defer manifest.deinit();
        try std.testing.expectError(error.InvalidEmbeddingTaskProfile, parseModelManifestJson(&manifest, a, "{\"type\":\"embedder\",\"embedding_style\":\"qwen3_embedding\",\"embedding_trailing_eos_id\":" ++ invalid ++ "}"));
    }
    var generator = ModelManifest{ .allocator = a };
    defer generator.deinit();
    try parseModelManifestJson(&generator, a,
        \\{"type":"generator","embedding_trailing_eos_id":151643}
    );
    try std.testing.expectError(error.InvalidEmbeddingTaskProfile, finalizeEmbeddingProfile(&generator));
}

test "manifest from config.json" {
    const allocator = std.testing.allocator;
    var manifest = ModelManifest{ .allocator = allocator };
    defer manifest.deinit();

    const config_json =
        \\{"model_type": "bert", "hidden_size": 384, "max_position_embeddings": 256, "num_hidden_layers": 6, "vocab_size": 250002, "type_vocab_size": 1, "layer_norm_eps": 0.00001}
    ;
    try parseConfigJson(&manifest, allocator, config_json);

    try std.testing.expectEqual(@as(u32, 384), manifest.hidden_size);
    try std.testing.expectEqual(@as(u32, 256), manifest.max_position_embeddings);
    try std.testing.expectEqual(@as(u32, 6), manifest.num_hidden_layers);
    try std.testing.expectEqual(@as(u32, 250002), manifest.bert_vocab_size);
    try std.testing.expectEqual(@as(u32, 1), manifest.bert_type_vocab_size);
    try std.testing.expectApproxEqAbs(@as(f32, 0.00001), manifest.bert_layer_norm_eps, 0.0000001);
    try std.testing.expectEqual(bert.ModelType.bert, manifest.bert_model_type);
    try std.testing.expectEqualStrings("bert", manifest.config_model_arch);
    try std.testing.expectEqual(ModelTypeOrigin.config, manifest.model_type_origin);
}

test "EmbeddingGemma2 manifest advertises unified inputs and serving dimensions" {
    const allocator = std.testing.allocator;
    var manifest = ModelManifest{ .allocator = allocator };
    defer manifest.deinit();

    const config_json = @embedFile("../architectures/embedding_gemma2_config.json");
    try parseConfigJson(&manifest, allocator, config_json);

    try std.testing.expectEqual(ModelType.embedder, manifest.model_type);
    try std.testing.expectEqual(EmbeddingStyle.embedding_gemma2, manifest.embedding_style);
    try std.testing.expectEqual(PoolingStrategy.mean, manifest.pooling);
    try std.testing.expect(manifest.normalize);
    try std.testing.expectEqual(@as(u32, 768), manifest.embedding_dimension);
    try std.testing.expectEqual(@as(usize, 8192), manifest.maxTextSequenceLength());
    try std.testing.expectEqual(@as(usize, 4), manifest.inputs.len);
    try std.testing.expectEqualStrings("text", manifest.inputs[0]);
    try std.testing.expectEqualStrings("image", manifest.inputs[1]);
    try std.testing.expectEqualStrings("audio", manifest.inputs[2]);
    try std.testing.expectEqualStrings("video", manifest.inputs[3]);
    try std.testing.expect(!manifest.isLastTokenDecoderEmbedder());
}

test "RoBERTa manifest reserves padding position indices" {
    const allocator = std.testing.allocator;
    var manifest = ModelManifest{ .allocator = allocator };
    defer manifest.deinit();

    const config_json =
        \\{"model_type": "roberta", "max_position_embeddings": 514, "pad_token_id": 1}
    ;
    try parseConfigJson(&manifest, allocator, config_json);

    try std.testing.expectEqual(bert.ModelType.roberta, manifest.bert_model_type);
    try std.testing.expectEqual(@as(i64, 1), manifest.bert_pad_token_id);
    try std.testing.expectEqual(@as(usize, 512), manifest.maxTextSequenceLength());
}

test "manifest treats jina embeddings v5 as qwen3 embedder with last pooling" {
    const allocator = std.testing.allocator;
    var manifest = ModelManifest{ .allocator = allocator };
    defer manifest.deinit();

    const config_json =
        \\{
        \\  "architectures": ["JinaEmbeddingsV5Model"],
        \\  "task_names": ["retrieval", "text-matching", "clustering", "classification"],
        \\  "model_type": "jina_embeddings_v5",
        \\  "hidden_size": 1024,
        \\  "max_position_embeddings": 32768,
        \\  "num_hidden_layers": 28,
        \\  "num_attention_heads": 16
        \\}
    ;
    try parseConfigJson(&manifest, allocator, config_json);

    try std.testing.expectEqual(ModelType.embedder, manifest.model_type);
    try std.testing.expectEqual(PoolingStrategy.last, manifest.pooling);
    try std.testing.expect(manifest.normalize);
    try std.testing.expectEqualStrings("Document: ", manifest.embedding_profile.document.prefix);
    try std.testing.expectEqualStrings("jina_embeddings_v5", manifest.config_model_arch);
    try std.testing.expectEqual(@as(u32, 32768), manifest.max_position_embeddings);
}

test "manifest treats merged jina qwen3 task repo as embedder" {
    const allocator = std.testing.allocator;
    var manifest = ModelManifest{ .allocator = allocator };
    defer manifest.deinit();

    const config_json =
        \\{
        \\  "architectures": ["Qwen3Model"],
        \\  "task_names": ["retrieval", "text-matching", "clustering", "classification"],
        \\  "model_type": "qwen3",
        \\  "hidden_size": 1024
        \\}
    ;
    try parseConfigJson(&manifest, allocator, config_json);

    try std.testing.expectEqual(ModelType.embedder, manifest.model_type);
    try std.testing.expectEqual(PoolingStrategy.last, manifest.pooling);
    try std.testing.expectEqualStrings("Document: ", manifest.embedding_profile.document.prefix);
}

test "NomicBERT config installs its asymmetric retrieval task profile" {
    const allocator = std.testing.allocator;
    var manifest = ModelManifest{ .allocator = allocator };
    defer manifest.deinit();

    try parseConfigJson(&manifest, allocator, "{\"model_type\":\"nomic_bert\"}");
    try finalizeEmbeddingProfile(&manifest);
    try std.testing.expect(manifest.hasEmbeddingTaskProfile());
    try std.testing.expectEqualStrings("search_query: ", manifest.embedding_profile.query.prefix);
    try std.testing.expectEqualStrings("search_document: ", manifest.embedding_profile.document.prefix);
    try std.testing.expect(!manifest.isLastTokenDecoderEmbedder());
}

test "model manifest accepts a declarative embedding profile" {
    const allocator = std.testing.allocator;
    var manifest = ModelManifest{ .allocator = allocator };
    defer manifest.deinit();

    try parseModelManifestJson(&manifest, allocator,
        \\{
        \\  "type":"embedder",
        \\  "embedding_profile":{
        \\    "task_contract":"profiled",
        \\    "query":{"prefix":"query: ","instruction_template":"task={instruction}\nquery: "},
        \\    "document":{"prefix":"passage: "}
        \\  }
        \\}
    );
    try finalizeEmbeddingProfile(&manifest);
    try std.testing.expectEqual(EmbeddingTaskContract.profiled, manifest.embedding_profile.task_contract);
    try std.testing.expectEqualStrings("query: ", manifest.embedding_profile.query.prefix);
    try std.testing.expectEqualStrings("passage: ", manifest.embedding_profile.document.prefix);
    try std.testing.expectEqualStrings("task={instruction}\nquery: ", manifest.embedding_profile.instruction_template);
}

test "task-required embedding manifests fail without a complete profile" {
    const allocator = std.testing.allocator;

    var missing = ModelManifest{ .allocator = allocator };
    defer missing.deinit();
    try parseModelManifestJson(&missing, allocator,
        \\{"type":"embedder","embedding_task_contract":"required"}
    );
    try std.testing.expectError(error.MissingEmbeddingTaskProfile, finalizeEmbeddingProfile(&missing));

    var partial = ModelManifest{ .allocator = allocator };
    defer partial.deinit();
    try parseModelManifestJson(&partial, allocator,
        \\{"type":"embedder","embedding_profile":{"task_contract":"profiled","query":{"prefix":"query: "}}}
    );
    try std.testing.expectError(error.MissingEmbeddingTaskProfile, finalizeEmbeddingProfile(&partial));
}

test "embedding execution contracts require an embedder model type" {
    const allocator = std.testing.allocator;

    inline for (.{
        \\{"type":"generator","embedding_style":"qwen3_embedding"}
        ,
        \\{"type":"reranker","embedding_task_contract":"symmetric"}
        ,
        \\{"type":"generator","embedding_profile":{"task_contract":"profiled","query":{"prefix":"query: "},"document":{"prefix":"document: "}}}
        ,
    }) |manifest_json| {
        var manifest = ModelManifest{ .allocator = allocator };
        defer manifest.deinit();
        try parseModelManifestJson(&manifest, allocator, manifest_json);
        try std.testing.expectError(error.InvalidEmbeddingTaskProfile, finalizeEmbeddingProfile(&manifest));
    }
}

test "explicit symmetric embedding contracts reject role transforms" {
    const allocator = std.testing.allocator;

    inline for (.{
        \\{"type":"embedder","embedding_profile":{"task_contract":"symmetric","query":{"prefix":"query: "},"document":{"prefix":"document: "}}}
        ,
        \\{"type":"embedder","embedding_task_contract":"symmetric","embedding_profile":{"query":{"prefix":"query: "},"document":{"prefix":"document: "}}}
        ,
        \\{"type":"embedder","embedding_task_contract":"symmetric","query_prefix":"query: ","document_prefix":"document: "}
        ,
    }) |manifest_json| {
        var manifest = ModelManifest{ .allocator = allocator };
        defer manifest.deinit();
        try parseModelManifestJson(&manifest, allocator, manifest_json);
        try std.testing.expectError(error.InvalidEmbeddingTaskProfile, finalizeEmbeddingProfile(&manifest));
    }
}

test "duplicate embedding contract declarations must agree" {
    const allocator = std.testing.allocator;
    var manifest = ModelManifest{ .allocator = allocator };
    defer manifest.deinit();

    try std.testing.expectError(
        error.InvalidEmbeddingTaskProfile,
        parseModelManifestJson(&manifest, allocator,
            \\{"type":"embedder","embedding_task_contract":"symmetric","embedding_profile":{"task_contract":"profiled","query":{"prefix":"query: "},"document":{"prefix":"document: "}}}
        ),
    );
}

test "canonical and legacy embedding prefixes must agree" {
    const allocator = std.testing.allocator;

    inline for (.{
        \\{"type":"embedder","embedding_profile":{"query":{"prefix":"query: "},"document":{"prefix":"document: "}},"query_prefix":"other: "}
        ,
        \\{"type":"embedder","embedding_profile":{"query":{"prefix":"query: "},"document":{"prefix":"document: "}},"document_prefix":"other: "}
        ,
    }) |manifest_json| {
        var manifest = ModelManifest{ .allocator = allocator };
        defer manifest.deinit();
        try std.testing.expectError(
            error.InvalidEmbeddingTaskProfile,
            parseModelManifestJson(&manifest, allocator, manifest_json),
        );
    }

    var matching = ModelManifest{ .allocator = allocator };
    defer matching.deinit();
    try parseModelManifestJson(&matching, allocator,
        \\{"type":"embedder","embedding_profile":{"query":{"prefix":"query: "},"document":{"prefix":"document: "}},"query_prefix":"query: ","document_prefix":"document: "}
    );
    try finalizeEmbeddingProfile(&matching);
    try std.testing.expectEqualStrings("query: ", matching.embedding_profile.query.prefix);
    try std.testing.expectEqualStrings("document: ", matching.embedding_profile.document.prefix);
}

test "sentence-transformers prompts only fill undeclared manifest roles" {
    const allocator = std.testing.allocator;
    var manifest = ModelManifest{ .allocator = allocator };
    defer manifest.deinit();

    try parseModelManifestJson(&manifest, allocator,
        \\{"type":"embedder","query_prefix":"operator query: "}
    );
    try applySentenceTransformersPrompts(&manifest, allocator,
        \\{"prompts":{"query":"upstream query: ","document":"upstream document: "}}
    );

    try std.testing.expectEqualStrings("operator query: ", manifest.embedding_profile.query.prefix);
    try std.testing.expectEqualStrings("upstream document: ", manifest.embedding_profile.document.prefix);

    var inferred = ModelManifest{ .allocator = allocator };
    defer inferred.deinit();
    try parseConfigJson(&inferred, allocator, "{\"model_type\":\"nomic_bert\"}");
    try parseModelManifestJson(&inferred, allocator, "{\"query_prefix\":\"operator override: \"}");
    try std.testing.expectEqualStrings("operator override: ", inferred.embedding_profile.query.prefix);
}

test "embedding task contract declarations reject unknown values and types" {
    const allocator = std.testing.allocator;

    inline for (.{
        \\{"type":"embedder","embedding_task_contract":"requred"}
        ,
        \\{"type":"embedder","embedding_task_contract":true}
        ,
        \\{"type":"embedder","embedding_profile":{"task_contract":"profile"}}
        ,
        \\{"type":"embedder","embedding_profile":{"task_contract":1}}
        ,
    }) |manifest_json| {
        var manifest = ModelManifest{ .allocator = allocator };
        defer manifest.deinit();
        try std.testing.expectError(
            error.InvalidEmbeddingTaskProfile,
            parseModelManifestJson(&manifest, allocator, manifest_json),
        );
    }
}

test "embedding execution-style declarations reject unknown values and types" {
    const allocator = std.testing.allocator;

    inline for (.{
        \\{"type":"embedder","embedding_style":"qwen3_embeding"}
        ,
        \\{"type":"embedder","embedding_style":true}
        ,
        \\{"type":"embedder","query_prefix":42,"document_prefix":""}
        ,
        \\{"type":"embedder","query_prefix":"query: ","document_prefix":42}
        ,
    }) |manifest_json| {
        var manifest = ModelManifest{ .allocator = allocator };
        defer manifest.deinit();
        try std.testing.expectError(
            error.InvalidEmbeddingTaskProfile,
            parseModelManifestJson(&manifest, allocator, manifest_json),
        );
    }
}

test "model manifest recognized execution fields reject invalid values" {
    const allocator = std.testing.allocator;

    inline for (.{
        \\{"type":"embeder"}
        ,
        \\{"type":42}
        ,
        \\{"tasks":["embed",42]}
        ,
        \\{"capabilities":{}}
        ,
        \\{"inputs":true}
        ,
        \\{"sparse_3d_output_layout":"batch_sequnce"}
        ,
        \\{"sparse_output_layout":false}
        ,
        \\{"sparse_3d_output_layout":"batch_seq","sparse_output_layout":"seq_batch"}
        ,
        \\{"pooling":"lasst"}
        ,
        \\{"pooling":42}
        ,
        \\{"normalize":"true"}
        ,
    }) |manifest_json| {
        var manifest = ModelManifest{ .allocator = allocator };
        defer manifest.deinit();
        try std.testing.expectError(
            error.InvalidModelManifest,
            parseModelManifestJson(&manifest, allocator, manifest_json),
        );
    }

    var malformed = ModelManifest{ .allocator = allocator };
    defer malformed.deinit();
    try std.testing.expectError(
        error.InvalidModelManifest,
        parseModelManifestJson(&malformed, allocator, "{"),
    );
}

test "loadFromDir fails closed on invalid explicit embedding metadata" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    inline for (.{
        \\{"type":"embedder","embedding_task_contract":"requred"}
        ,
        \\{"type":"embedder","embedding_style":"qwen3_embeding"}
        ,
        \\{"type":"embedder","embedding_profile":{"task_contract":"profiled","query":{"prefix":"query: "}}}
        ,
        \\{"type":"embedder","pooling":"lasst"}
        ,
        \\{"type":"generator","embedding_profile":{"task_contract":"profiled","query":{"prefix":"query: "},"document":{"prefix":"document: "}}}
        ,
    }, .{
        error.InvalidEmbeddingTaskProfile,
        error.InvalidEmbeddingTaskProfile,
        error.MissingEmbeddingTaskProfile,
        error.InvalidModelManifest,
        error.InvalidEmbeddingTaskProfile,
    }) |manifest_json, expected_error| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();

        try tmp.dir.createDirPath(io, "model");
        try tmp.dir.writeFile(io, .{
            .sub_path = "model/model_manifest.json",
            .data = manifest_json,
        });
        const model_dir = try std.fs.path.join(
            allocator,
            &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "model" },
        );
        defer allocator.free(model_dir);

        try std.testing.expectError(expected_error, loadFromDir(allocator, model_dir));
    }
}

test "loadListingFromDir fails closed on invalid explicit model manifests" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    inline for (.{
        \\{"type":"embedder","embedding_task_contract":"requred"}
        ,
        \\{"type":"embedder","embedding_style":"qwen3_embeding"}
        ,
        \\{"type":"embedder","pooling":"lasst"}
        ,
        \\{"type":"embedder","embedding_profile":{"task_contract":"profiled","query":{"prefix":"query: "}}}
        ,
        \\{"type":"generator","embedding_profile":{"task_contract":"profiled","query":{"prefix":"query: "},"document":{"prefix":"document: "}}}
        ,
    }, .{
        error.InvalidEmbeddingTaskProfile,
        error.InvalidEmbeddingTaskProfile,
        error.InvalidModelManifest,
        error.MissingEmbeddingTaskProfile,
        error.InvalidEmbeddingTaskProfile,
    }) |manifest_json, expected_error| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();

        try tmp.dir.createDirPath(io, "model");
        try tmp.dir.writeFile(io, .{
            .sub_path = "model/model_manifest.json",
            .data = manifest_json,
        });
        const model_dir = try std.fs.path.join(
            allocator,
            &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "model" },
        );
        defer allocator.free(model_dir);

        try std.testing.expectError(expected_error, loadListingFromDir(allocator, model_dir));
    }
}

test "loaders reject conflicting Antfly manifest and bundle contracts" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    inline for (.{
        "{\"type\":\"generator\"}",
        "{\"type\":\"embedder\",\"inputs\":[\"text\"]}",
    }) |manifest_json| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();

        try tmp.dir.createDirPath(io, "model");
        try tmp.dir.writeFile(io, .{
            .sub_path = "model/model_manifest.json",
            .data = manifest_json,
        });
        try tmp.dir.writeFile(io, .{
            .sub_path = "model/antfly_inference_bundle.json",
            .data = "{\"family\":\"clipclap_gguf_bundle/v1\",\"clip\":\"clip.gguf\",\"clap\":\"clap.gguf\"}",
        });
        try tmp.dir.writeFile(io, .{ .sub_path = "model/clip.gguf", .data = "clip" });
        try tmp.dir.writeFile(io, .{ .sub_path = "model/clap.gguf", .data = "clap" });

        const model_dir = try std.fs.path.join(
            allocator,
            &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "model" },
        );
        defer allocator.free(model_dir);

        try std.testing.expectError(error.InvalidModelManifest, loadFromDir(allocator, model_dir));
        try std.testing.expectError(error.InvalidModelManifest, loadListingFromDir(allocator, model_dir));
        try std.testing.expectEqual(null, try loadListingCandidateFromDir(allocator, model_dir));
    }
}

test "explicit embedding profiles reject malformed fields without family fallback" {
    const allocator = std.testing.allocator;

    inline for (.{
        \\{"type":"embedder","embedding_style":"qwen3_embedding","embedding_profile":42}
        ,
        \\{"type":"embedder","embedding_style":"qwen3_embedding","embedding_profile":{"query":{"prefix":42},"document":{"prefix":""}}}
        ,
        \\{"type":"embedder","embedding_style":"qwen3_embedding","embedding_profile":{"query":"query: ","document":{"prefix":""}}}
        ,
        \\{"type":"embedder","embedding_style":"qwen3_embedding","embedding_profile":{"query":{"prefix":"query: ","unknown":true},"document":{"prefix":""}}}
        ,
    }) |manifest_json| {
        var manifest = ModelManifest{ .allocator = allocator };
        defer manifest.deinit();
        try std.testing.expectError(
            error.InvalidEmbeddingTaskProfile,
            parseModelManifestJson(&manifest, allocator, manifest_json),
        );
    }

    var partial = ModelManifest{ .allocator = allocator };
    defer partial.deinit();
    try parseModelManifestJson(&partial, allocator,
        \\{"type":"embedder","embedding_style":"qwen3_embedding","embedding_profile":{"query":{"prefix":"query: "}}}
    );
    try std.testing.expectError(error.MissingEmbeddingTaskProfile, finalizeEmbeddingProfile(&partial));
}

test "loadFromDir detects qwen3-embedding sentence-transformers sidecars" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.createDirPath(io, "model/1_Pooling");
    try tmp.dir.writeFile(io, .{
        .sub_path = "model/config.json",
        .data =
        \\{
        \\  "architectures": ["Qwen3ForCausalLM"],
        \\  "model_type": "qwen3",
        \\  "hidden_size": 1024,
        \\  "num_hidden_layers": 28,
        \\  "num_attention_heads": 16,
        \\  "max_position_embeddings": 32768,
        \\  "tie_word_embeddings": true
        \\}
        ,
    });
    try tmp.dir.writeFile(io, .{
        .sub_path = "model/modules.json",
        .data =
        \\[
        \\  {"idx": 0, "name": "0", "path": "", "type": "sentence_transformers.models.Transformer"},
        \\  {"idx": 1, "name": "1", "path": "1_Pooling", "type": "sentence_transformers.models.Pooling"},
        \\  {"idx": 2, "name": "2", "path": "2_Normalize", "type": "sentence_transformers.models.Normalize"}
        \\]
        ,
    });
    try tmp.dir.writeFile(io, .{
        .sub_path = "model/1_Pooling/config.json",
        .data =
        \\{"word_embedding_dimension": 1024, "pooling_mode_cls_token": false,
        \\ "pooling_mode_mean_tokens": false, "pooling_mode_lasttoken": true,
        \\ "include_prompt": true}
        ,
    });
    try tmp.dir.writeFile(io, .{
        .sub_path = "model/config_sentence_transformers.json",
        .data =
        \\{"prompts": {"query": "Instruct: Given a web search query, retrieve relevant passages that answer the query\nQuery:", "document": ""},
        \\ "default_prompt_name": null, "similarity_fn_name": "cosine"}
        ,
    });

    const dir_path = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "model" });
    defer allocator.free(dir_path);

    var manifest = try loadFromDir(allocator, dir_path);
    defer manifest.deinit();

    try std.testing.expectEqual(ModelType.embedder, manifest.model_type);
    try std.testing.expectEqual(EmbeddingStyle.qwen3_embedding, manifest.embedding_style);
    try std.testing.expectEqual(PoolingStrategy.last, manifest.pooling);
    try std.testing.expect(manifest.normalize);
    try std.testing.expectEqualStrings("", manifest.embedding_profile.document.prefix);
    try std.testing.expectEqualStrings(
        "Instruct: Given a web search query, retrieve relevant passages that answer the query\nQuery:",
        manifest.embedding_profile.query.prefix,
    );
    try std.testing.expect(manifest.isLastTokenDecoderEmbedder());
    try std.testing.expectEqual(@as(u32, 32768), manifest.max_position_embeddings);
}

test "model manifest execution fields override qwen sentence-transformers sidecars" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.createDirPath(io, "model/1_Pooling");
    try tmp.dir.writeFile(io, .{
        .sub_path = "model/config.json",
        .data =
        \\{"architectures":["Qwen3ForCausalLM"],"model_type":"qwen3","hidden_size":1024}
        ,
    });
    try tmp.dir.writeFile(io, .{
        .sub_path = "model/modules.json",
        .data =
        \\[
        \\  {"idx":1,"path":"1_Pooling","type":"sentence_transformers.models.Pooling"},
        \\  {"idx":2,"path":"2_Normalize","type":"sentence_transformers.models.Normalize"}
        \\]
        ,
    });
    try tmp.dir.writeFile(io, .{
        .sub_path = "model/1_Pooling/config.json",
        .data =
        \\{"pooling_mode_lasttoken":true}
        ,
    });
    try tmp.dir.writeFile(io, .{
        .sub_path = "model/config_sentence_transformers.json",
        .data =
        \\{"prompts":{"query":"upstream query: ","document":"upstream document: "}}
        ,
    });
    try tmp.dir.writeFile(io, .{
        .sub_path = "model/model_manifest.json",
        .data =
        \\{
        \\  "type":"embedder",
        \\  "pooling":"mean",
        \\  "normalize":false,
        \\  "embedding_style":"none",
        \\  "embedding_profile":{
        \\    "task_contract":"profiled",
        \\    "query":{"prefix":"operator query: "},
        \\    "document":{"prefix":"operator document: "}
        \\  }
        \\}
        ,
    });

    const dir_path = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "model" });
    defer allocator.free(dir_path);

    var full = try loadFromDir(allocator, dir_path);
    defer full.deinit();
    var listing = try loadListingFromDir(allocator, dir_path);
    defer listing.deinit();

    for ([_]*const ModelManifest{ &full, &listing }) |manifest| {
        try std.testing.expectEqual(ModelType.embedder, manifest.model_type);
        try std.testing.expectEqual(ModelTypeOrigin.manifest, manifest.model_type_origin);
        try std.testing.expectEqual(PoolingStrategy.mean, manifest.pooling);
        try std.testing.expect(!manifest.normalize);
        try std.testing.expectEqual(EmbeddingStyle.none, manifest.embedding_style);
        try std.testing.expectEqualStrings("operator query: ", manifest.embedding_profile.query.prefix);
        try std.testing.expectEqualStrings("operator document: ", manifest.embedding_profile.document.prefix);
    }
}

test "GLiNER sidecars preserve explicit model type provenance and accept the legacy recognizer alias" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.createDirPath(io, "model");
    // "recognizer" is the pre-rename spelling of `.extractor`, still written
    // by model_manifest.json files pulled before the rename. This must keep
    // loading and normalize to `.extractor`, not fail or stay unrecognized.
    try tmp.dir.writeFile(io, .{
        .sub_path = "model/model_manifest.json",
        .data = "{\"type\":\"recognizer\"}",
    });
    try tmp.dir.writeFile(io, .{
        .sub_path = "model/gliner_config.json",
        .data = "{\"model_type\":\"gliner2\"}",
    });

    const dir_path = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "model" });
    defer allocator.free(dir_path);

    var full = try loadFromDir(allocator, dir_path);
    defer full.deinit();
    var listing = try loadListingFromDir(allocator, dir_path);
    defer listing.deinit();

    for ([_]*const ModelManifest{ &full, &listing }) |manifest| {
        try std.testing.expectEqual(ModelType.extractor, manifest.model_type);
        try std.testing.expectEqual(ModelTypeOrigin.manifest, manifest.model_type_origin);
        try std.testing.expectEqualStrings("gliner2", manifest.gliner_model_type);
    }
}

test "span GLiNER native config uses nested encoder geometry without breaking ONNX-only bundles" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDirPath(io, "model");
    try tmp.dir.writeFile(io, .{ .sub_path = "model/config.json", .data = "{\"model_type\":\"extractor\",\"max_width\":8}" });
    try tmp.dir.writeFile(io, .{ .sub_path = "model/model.onnx", .data = "" });
    const path = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "model" });
    defer allocator.free(path);
    var onnx = try loadFromDir(allocator, path);
    onnx.deinit();

    try tmp.dir.writeFile(io, .{ .sub_path = "model/model.safetensors", .data = "" });
    try std.testing.expectError(error.MissingGlinerSpanEncoderConfig, loadFromDir(allocator, path));
    try tmp.dir.createDirPath(io, "model/encoder_config");
    try tmp.dir.writeFile(io, .{ .sub_path = "model/encoder_config/config.json", .data = "{\"model_type\":\"deberta-v2\",\"hidden_size\":1024,\"intermediate_size\":4096,\"num_hidden_layers\":24,\"num_attention_heads\":16}" });
    var native = try loadFromDir(allocator, path);
    defer native.deinit();
    try std.testing.expectEqual(@as(u32, 1024), native.hidden_size);
    try std.testing.expectEqual(@as(u32, 24), native.num_hidden_layers);
}

test "listing candidate rejection classification fails operational errors visible" {
    inline for (.{
        error.FileNotFound,
        error.InvalidManagedDownload,
        error.IncompleteManagedDownload,
        error.InvalidModelManifest,
        error.InvalidEmbeddingTaskProfile,
        error.MissingEmbeddingTaskProfile,
        error.MissingGlinerSpanEncoderConfig,
        error.InvalidGlinerSpanEncoderConfig,
        error.UnsupportedGlinerSpanEncoder,
        error.InvalidModernBertConfig,
        error.UnsupportedModernBertRope,
        error.InvalidLayaConfig,
    }) |err| {
        try std.testing.expect(isListingCandidateRejection(err));
    }

    inline for (.{
        error.OutOfMemory,
        error.AccessDenied,
        error.ReadFailed,
        error.IncompleteRead,
        error.StatFailed,
        error.Unexpected,
    }) |err| {
        try std.testing.expect(!isListingCandidateRejection(err));
    }
}

test "bare qwen3 config without sidecars stays generative" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.createDirPath(io, "model");
    try tmp.dir.writeFile(io, .{
        .sub_path = "model/config.json",
        .data =
        \\{"architectures": ["Qwen3ForCausalLM"], "model_type": "qwen3", "hidden_size": 1024}
        ,
    });

    const dir_path = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "model" });
    defer allocator.free(dir_path);

    var manifest = try loadFromDir(allocator, dir_path);
    defer manifest.deinit();

    try std.testing.expectEqual(ModelType.generator, manifest.model_type);
    try std.testing.expectEqual(EmbeddingStyle.none, manifest.embedding_style);
    try std.testing.expect(!manifest.isLastTokenDecoderEmbedder());
}

test "model_manifest.json embedding overrides configure a gguf qwen3 embedder" {
    const allocator = std.testing.allocator;
    var manifest = ModelManifest{ .allocator = allocator };
    defer manifest.deinit();

    const manifest_json =
        \\{
        \\  "type": "embedder",
        \\  "pooling": "last",
        \\  "normalize": true,
        \\  "document_prefix": "",
        \\  "embedding_style": "qwen3_embedding"
        \\}
    ;
    try parseModelManifestJson(&manifest, allocator, manifest_json);
    try finalizeEmbeddingProfile(&manifest);

    try std.testing.expectEqual(ModelType.embedder, manifest.model_type);
    try std.testing.expectEqual(PoolingStrategy.last, manifest.pooling);
    try std.testing.expectEqual(EmbeddingStyle.qwen3_embedding, manifest.embedding_style);
    try std.testing.expect(manifest.isLastTokenDecoderEmbedder());
    // No explicit query prefix: falls back to the model-card default
    // instruction so GGUF bundles match sentence-transformers queries.
    try std.testing.expectEqualStrings(
        qwen3_embedding_default_query_prefix,
        manifest.queryPrefix(),
    );
}

test "load sparse fixture preserves max position embeddings" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    const models_dir = if (std.c.getenv("ANTFLY_INFERENCE_MODELS_DIR")) |value|
        std.mem.span(value)
    else blk: {
        const home = std.c.getenv("HOME") orelse return error.SkipZigTest;
        break :blk try std.fs.path.join(allocator, &.{ std.mem.span(home), ".antfly", "inference", "models" });
    };
    defer if (std.c.getenv("ANTFLY_INFERENCE_MODELS_DIR") == null) allocator.free(models_dir);
    const model_dir = try std.fs.path.join(allocator, &.{ models_dir, "sparse-encoder-testing", "splade-bert-tiny-nq-onnx" });
    defer allocator.free(model_dir);

    Dir.cwd().access(io, model_dir, .{}) catch |err| switch (err) {
        error.FileNotFound => return error.SkipZigTest,
        else => return err,
    };
    var manifest = try loadFromDir(allocator, model_dir);
    defer manifest.deinit();

    try std.testing.expectEqual(@as(u32, 512), manifest.max_position_embeddings);
}

test "loadFromDir infers SPLADE sparse output layout from pooling sidecar" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.createDirPath(io, "model/1_SpladePooling");
    try tmp.dir.writeFile(io, .{ .sub_path = "model/config.json", .data = "{\"model_type\":\"bert\"}" });
    try tmp.dir.writeFile(io, .{ .sub_path = "model/1_SpladePooling/config.json", .data = "{}" });

    const dir_path = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "model" });
    defer allocator.free(dir_path);

    var manifest = try loadFromDir(allocator, dir_path);
    defer manifest.deinit();

    try std.testing.expectEqual(Sparse3DOutputLayout.batch_seq, manifest.sparse_3d_output_layout.?);
}

test "loadFromDir honors SentenceTransformers pooling metadata" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.createDirPath(io, "model/1_Pooling");
    try tmp.dir.writeFile(io, .{ .sub_path = "model/config.json", .data = "{\"model_type\":\"modernbert\"}" });
    try tmp.dir.writeFile(io, .{ .sub_path = "model/1_Pooling/config.json", .data = "{\"pooling_mode_cls_token\":true,\"pooling_mode_mean_tokens\":false}" });

    const dir_path = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "model" });
    defer allocator.free(dir_path);

    var manifest = try loadFromDir(allocator, dir_path);
    defer manifest.deinit();

    try std.testing.expectEqual(PoolingStrategy.cls, manifest.pooling);
}

test "manifest from model_manifest.json" {
    const allocator = std.testing.allocator;
    var manifest = ModelManifest{ .allocator = allocator };
    defer manifest.deinit();

    const manifest_json =
        \\{"type": "reranker", "name": "test-model"}
    ;
    try parseModelManifestJson(&manifest, allocator, manifest_json);

    try std.testing.expectEqual(ModelType.reranker, manifest.model_type);
}

test "manifest detects gliner gguf head sidecar" {
    const allocator = std.testing.allocator;
    const dir_path = try testScratchDir(allocator, "manifest-gliner-head");
    defer allocator.free(dir_path);
    defer std.Io.Dir.cwd().deleteTree(compat.testingIo(), dir_path) catch {};

    const head_path = try std.fs.path.join(allocator, &.{ dir_path, "gliner_head.gguf" });
    defer allocator.free(head_path);
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = head_path, .data = "" });

    var manifest = try loadFromDir(allocator, dir_path);
    defer manifest.deinit();
    try std.testing.expect(manifest.gliner_head_gguf_path != null);
    try std.testing.expect(std.mem.endsWith(u8, manifest.gliner_head_gguf_path.?, "gliner_head.gguf"));
}

test "embeddinggemma2 unused tokenizer scan preserves wrappers fresh reads and file errors" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    const base = ModelManifest{ .allocator = allocator, .model_type = .embedder, .embedding_style = .embedding_gemma2, .config_model_arch = "embedding_gemma2" };
    try std.testing.expect(canSkipEmbedderGlinerTokenScan(&base, "/models/embeddinggemma2", "{}"));
    inline for (.{ "[P]", "[L]", "[SEP_STRUCT]", "\\u005bP]", "[\\u0050]", "[P\\u005D]", "[SEP_\\u0054EXT]" }) |marker| {
        try std.testing.expect(!canSkipEmbedderGlinerTokenScan(&base, "/models/embeddinggemma2", marker));
    }
    inline for (.{ "\\u001b[", "\\u0000", "\\u00e9", "\\ud83d\\ude00" }) |fragment| {
        try std.testing.expect(canSkipEmbedderGlinerTokenScan(&base, "/models/embeddinggemma2", fragment));
    }
    try std.testing.expect(!canSkipEmbedderGlinerTokenScan(&base, "/models/gliner/embeddinggemma2", "{}"));
    var unknown = base;
    unknown.config_model_arch = "future_embedding_gemma";
    try std.testing.expect(!canSkipEmbedderGlinerTokenScan(&unknown, "/models/embeddinggemma2", "{}"));
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "config.json", .data = @embedFile("../architectures/embedding_gemma2_config.json") });
    try tmp.dir.writeFile(io, .{ .sub_path = "tokenizer.json", .data = "{\"added_tokens\":[]}" });
    const model_dir = try tmp.dir.realPathFileAlloc(io, ".", allocator);
    defer allocator.free(model_dir);
    {
        var manifest = try loadFromDir(allocator, model_dir);
        defer manifest.deinit();
        try std.testing.expectEqual(EmbeddingStyle.embedding_gemma2, manifest.embedding_style);
        try std.testing.expectEqual(@as(i32, 0), manifest.gliner_token_p);
    }
    // Fresh files containing wrapper markers must take the original parser.
    try tmp.dir.writeFile(io, .{ .sub_path = "tokenizer.json", .data = "{\"added_tokens\":[{\"id\":42,\"content\":\"[P]\"}]}" });
    {
        var manifest = try loadFromDir(allocator, model_dir);
        defer manifest.deinit();
        try std.testing.expectEqual(@as(i32, 42), manifest.gliner_token_p);
    }
    const oversized = try tmp.dir.createFile(io, "tokenizer.json", .{});
    defer oversized.close(io);
    try oversized.setLength(io, 100 * 1024 * 1024 + 1);
    try std.testing.expectError(error.FileTooLarge, loadFromDir(allocator, model_dir));
}

test "Qwen3 embedder tokenizer scan policy preserves wrappers and undeclared models" {
    const base = ModelManifest{
        .allocator = std.testing.allocator,
        .model_type = .embedder,
        .embedding_style = .qwen3_embedding,
        .model_manifest_declarations = .{ .model_type = true, .embedding_style = true },
    };
    try std.testing.expect(canSkipEmbedderGlinerTokenScan(&base, "/models/qwen", "{}"));
    try std.testing.expect(canSkipEmbedderGlinerTokenScan(&base, "/models/qwen", "{\"vocab\":{\"\\\\u\":10}}"));
    inline for (.{ "[", "[[P", "[SEP_TEXT", "\\", "\\u", "\\u123", "\\u12g4", "[X][p]\\n" }) |fragment| {
        try std.testing.expect(canSkipEmbedderGlinerTokenScan(&base, "/models/qwen", fragment));
    }
    inline for (.{ "[P]", "[C]", "[E]", "[R]", "[SEP_TEXT]", "\\u005bP]", "[\\u0050]", "[P\\u005D" }) |marker| {
        try std.testing.expect(!canSkipEmbedderGlinerTokenScan(&base, "/models/qwen", marker));
    }
    try std.testing.expect(!canSkipEmbedderGlinerTokenScan(&base, "/models/qwen", "[[X][SEP_TEXT]"));
    try std.testing.expect(!canSkipEmbedderGlinerTokenScan(&base, "/models/qwen", "\\\\u005B"));
    try std.testing.expect(!canSkipEmbedderGlinerTokenScan(&base, "/models/GLiNER-wrapper/qwen", "{}"));
    var variants = @as([9]ModelManifest, @splat(base));
    variants[0].model_manifest_declarations.model_type = false;
    variants[1].model_manifest_declarations.embedding_style = false;
    variants[2].model_type = .reranker;
    variants[3].embedding_style = .none;
    variants[4].config_model_arch = "extractor";
    variants[5].gliner_model_type = "gliner2";
    variants[6].gliner_head_gguf_path = "head.gguf";
    variants[7].gliner_head_safetensors_path = "head.safetensors";
    var extra_tasks = [_][]const u8{"extract"};
    variants[8].tasks = &extra_tasks;
    for (&variants) |*manifest| try std.testing.expect(!canSkipEmbedderGlinerTokenScan(manifest, "/models/qwen", "{}"));
    var extra_capabilities = [_][]const u8{"extraction"};
    var multitask = base;
    multitask.capabilities = &extra_capabilities;
    try std.testing.expect(!canSkipEmbedderGlinerTokenScan(&multitask, "/models/qwen", "{}"));
}

test "Qwen3 embedder unused tokenizer scan preserves fresh manifests GGUF and file errors" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const declaration = "{\"type\":\"embedder\",\"embedding_style\":\"qwen3_embedding\",\"pooling\":\"mean\",\"normalize\":false,\"inputs\":[\"text\"]}";
    try tmp.dir.writeFile(io, .{ .sub_path = "model_manifest.json", .data = declaration });
    try tmp.dir.writeFile(io, .{
        .sub_path = "tokenizer.json",
        .data = "{\"added_tokens\":[{\"id\":10,\"content\":\"ordinary\"}]}",
    });
    try tmp.dir.writeFile(io, .{
        .sub_path = "tokenizer_config.json",
        .data = "{\"eos_token\":\"end\",\"add_eos_token\":false}",
    });
    const gguf = try buildTestGgufWithQwen3Pooling(allocator, 3);
    defer allocator.free(gguf);
    try tmp.dir.writeFile(io, .{ .sub_path = "model.gguf", .data = gguf });
    const model_dir = try tmp.dir.realPathFileAlloc(io, ".", allocator);
    defer allocator.free(model_dir);
    {
        var manifest = try loadFromDir(allocator, model_dir);
        defer manifest.deinit();
        try std.testing.expectEqual(@as(i32, 0), manifest.gliner_token_p);
        try std.testing.expectEqual(ModelType.embedder, manifest.model_type);
        try std.testing.expectEqual(ModelTypeOrigin.manifest, manifest.model_type_origin);
        try std.testing.expectEqualStrings("qwen3", manifest.config_model_arch);
        try std.testing.expectEqual(@as(u32, 32768), manifest.max_position_embeddings);
        try std.testing.expectEqual(PoolingStrategy.mean, manifest.pooling);
        try std.testing.expect(!manifest.normalize);
        try std.testing.expect(manifest.hasInput("text") and !manifest.hasInput("image"));
        try std.testing.expectEqual(TokenizerType.huggingface, manifest.tokenizer_type.?);
        try std.testing.expectEqualStrings("end", manifest.eos_token);
        try std.testing.expect(manifest.add_eos_token);
        try std.testing.expect(manifest.hasEmbeddingTaskProfile());
        try std.testing.expectEqualStrings(qwen3_embedding_default_query_prefix, manifest.queryPrefix());
    }
    // Markers must survive even when a contradictory wrapper architecture is
    // discovered only later in GGUF metadata, after the scan decision.
    try tmp.dir.writeFile(io, .{
        .sub_path = "tokenizer.json",
        .data = "{\"added_tokens\":[{\"id\":10,\"content\":\"\\u005bP]\"},{\"id\":11,\"content\":\"[C]\"},{\"id\":12,\"content\":\"[E]\"},{\"id\":13,\"content\":\"[R]\"},{\"id\":14,\"content\":\"[SEP_TEXT]\"}]}",
    });
    var wrapper_gguf = std.ArrayListUnmanaged(u8).empty;
    defer wrapper_gguf.deinit(allocator);
    try wrapper_gguf.appendSlice(allocator, gguf_format.magic);
    try appendTestLe(u32, allocator, &wrapper_gguf, 3);
    try appendTestLe(u64, allocator, &wrapper_gguf, 0);
    try appendTestLe(u64, allocator, &wrapper_gguf, 1);
    try appendTestMetadataString(allocator, &wrapper_gguf, "general.architecture", "extractor");
    try tmp.dir.writeFile(io, .{ .sub_path = "model.gguf", .data = wrapper_gguf.items });
    {
        var manifest = try loadFromDir(allocator, model_dir);
        defer manifest.deinit();
        try std.testing.expectEqualStrings("extractor", manifest.config_model_arch);
        try std.testing.expectEqualStrings("gliner2", manifest.gliner_model_type);
        try std.testing.expectEqual(@as(i32, 10), manifest.gliner_token_p);
        try std.testing.expectEqual(@as(i32, 14), manifest.gliner_token_sep_text);
    }
    // A newly added wrapper sidecar must also preserve all marker IDs.
    try tmp.dir.writeFile(io, .{ .sub_path = "model.gguf", .data = gguf });
    try tmp.dir.writeFile(io, .{ .sub_path = "gliner_config.json", .data = "{\"model_type\":\"gliner2\"}" });
    {
        var manifest = try loadFromDir(allocator, model_dir);
        defer manifest.deinit();
        try std.testing.expectEqualStrings("gliner2", manifest.gliner_model_type);
        try std.testing.expectEqual(@as(i32, 10), manifest.gliner_token_p);
        try std.testing.expectEqual(@as(i32, 11), manifest.gliner_token_c);
        try std.testing.expectEqual(@as(i32, 12), manifest.gliner_token_e);
        try std.testing.expectEqual(@as(i32, 13), manifest.gliner_token_r);
        try std.testing.expectEqual(@as(i32, 14), manifest.gliner_token_sep_text);
    }
    try tmp.dir.deleteFile(io, "gliner_config.json");
    try tmp.dir.writeFile(io, .{
        .sub_path = "model_manifest.json",
        .data = "{\"type\":\"embedder\",\"embedding_style\":\"qwen3_embedding\",\"pooling\":\"lasst\"}",
    });
    try std.testing.expectError(error.InvalidModelManifest, loadFromDir(allocator, model_dir));
    try tmp.dir.writeFile(io, .{ .sub_path = "model_manifest.json", .data = declaration });
    // A sparse oversized file proves the fresh read still fails before any
    // JSON scan, without allocating or writing a vocabulary-sized fixture.
    const oversized = try tmp.dir.createFile(io, "tokenizer.json", .{});
    defer oversized.close(io);
    try oversized.setLength(io, 100 * 1024 * 1024 + 1);
    try std.testing.expectError(error.FileTooLarge, loadFromDir(allocator, model_dir));
}

test "manifest reads gliner special tokens from tokenizer json" {
    const allocator = std.testing.allocator;
    const dir_path = try testScratchDir(allocator, "manifest-gliner-tokenizer-json");
    defer {
        std.Io.Dir.cwd().deleteTree(compat.testingIo(), dir_path) catch {};
        allocator.free(dir_path);
    }

    const gliner_config_path = try std.fs.path.join(allocator, &.{ dir_path, "gliner_config.json" });
    defer allocator.free(gliner_config_path);
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = gliner_config_path, .data = "{\"model_type\":\"gliner2\"}" });

    const tokenizer_path = try std.fs.path.join(allocator, &.{ dir_path, "tokenizer.json" });
    defer allocator.free(tokenizer_path);
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{
        .sub_path = tokenizer_path,
        .data =
        \\{"version":"1.0","added_tokens":[
        \\{"id":32000,"content":"[P]"},
        \\{"id":32001,"content":"[E]"},
        \\{"id":32002,"content":"[SEP_TEXT]"},
        \\{"id":32003,"content":"[C]"},
        \\{"id":32004,"content":"[R]"}],
        \\"model":{"type":"BPE","vocab":{},"merges":[]}}
        ,
    });

    var manifest = try loadFromDir(allocator, dir_path);
    defer manifest.deinit();
    try std.testing.expectEqual(@as(i32, 32000), manifest.gliner_token_p);
    try std.testing.expectEqual(@as(i32, 32001), manifest.gliner_token_e);
    try std.testing.expectEqual(@as(i32, 32002), manifest.gliner_token_sep_text);
    try std.testing.expectEqual(@as(i32, 32003), manifest.gliner_token_c);
    try std.testing.expectEqual(@as(i32, 32004), manifest.gliner_token_r);
    try std.testing.expectEqualStrings("gliner2", manifest.gliner_model_type);
}

test "manifest detects incomplete colqwen bundle" {
    const allocator = std.testing.allocator;
    const dir_path = try testScratchDir(allocator, "manifest-colqwen-incomplete");
    defer {
        std.Io.Dir.cwd().deleteTree(compat.testingIo(), dir_path) catch {};
        allocator.free(dir_path);
    }

    const config_path = try std.fs.path.join(allocator, &.{ dir_path, "config.json" });
    defer allocator.free(config_path);
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = config_path, .data = "{\"model_type\":\"qwen2\"}" });

    const model_manifest_path = try std.fs.path.join(allocator, &.{ dir_path, "model_manifest.json" });
    defer allocator.free(model_manifest_path);
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{
        .sub_path = model_manifest_path,
        .data = "{\"type\":\"reranker\",\"capabilities\":[\"colqwen\",\"multimodal_late_interaction\"],\"inputs\":[\"text\",\"image\"]}",
    });

    const bundle_path = try std.fs.path.join(allocator, &.{ dir_path, "antfly_inference_bundle.json" });
    defer allocator.free(bundle_path);
    try compat.cwd().writeFile(compat.io(), .{ .sub_path = bundle_path, .data = "{\"family\":\"colqwen2_gguf_bundle/v1\",\"model\":\"model.gguf\"}" });

    const tokenizer_path = try std.fs.path.join(allocator, &.{ dir_path, "tokenizer.json" });
    defer allocator.free(tokenizer_path);
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{
        .sub_path = tokenizer_path,
        .data = "{\"version\":\"1.0\",\"model\":{\"type\":\"BPE\",\"vocab\":{},\"merges\":[]}}",
    });

    const tokenizer_config_path = try std.fs.path.join(allocator, &.{ dir_path, "tokenizer_config.json" });
    defer allocator.free(tokenizer_config_path);
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = tokenizer_config_path, .data = "{\"model_max_length\":16}" });

    const preprocessor_path = try std.fs.path.join(allocator, &.{ dir_path, "preprocessor_config.json" });
    defer allocator.free(preprocessor_path);
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = preprocessor_path, .data = "{\"patch_size\":14}" });

    const gguf_path = try std.fs.path.join(allocator, &.{ dir_path, "model.gguf" });
    defer allocator.free(gguf_path);
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = gguf_path, .data = "GGUFstub" });

    var manifest = try loadFromDir(allocator, dir_path);
    defer manifest.deinit();
    try std.testing.expect(manifest.isColqwenBundle());
    try std.testing.expect(manifest.hasIncompleteColqwenBundle());
}

test "manifest parses Antfly inference bundle marker" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "encoder.gguf", .data = "encoder" });
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "head.gguf", .data = "head" });
    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer allocator.free(model_dir);
    var manifest = ModelManifest{ .allocator = allocator };
    defer manifest.deinit();

    try parseInferenceBundleJson(&manifest, allocator, model_dir,
        \\{"family":"gliner2_split_bundle/v1","wrapper":"gliner2","encoder":"encoder.gguf","head":"head.gguf"}
    );

    try std.testing.expectEqualStrings("gliner2_split_bundle/v1", manifest.inference_bundle_family);
    try std.testing.expectEqualStrings("gliner2", manifest.gliner_model_type);
}

test "Antfly bundles must agree with explicit manifest contracts" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "encoder.gguf", .data = "encoder" });
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "head.gguf", .data = "head" });
    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer allocator.free(model_dir);
    const gliner_bundle =
        \\{"family":"gliner2_split_bundle/v1","wrapper":"gliner2","encoder":"encoder.gguf","head":"head.gguf"}
    ;

    var matching = ModelManifest{ .allocator = allocator };
    defer matching.deinit();
    try parseModelManifestJson(&matching, allocator, "{\"type\":\"extractor\",\"inputs\":[\"text\"]}");
    try parseInferenceBundleJson(&matching, allocator, model_dir, gliner_bundle);
    try std.testing.expectEqual(ModelType.extractor, matching.model_type);
    try std.testing.expectEqual(ModelTypeOrigin.manifest, matching.model_type_origin);
    try std.testing.expect(matching.model_manifest_declarations.inputs);
    try std.testing.expectEqualStrings("text", matching.inputs[0]);

    var conflicting = ModelManifest{ .allocator = allocator };
    defer conflicting.deinit();
    try parseModelManifestJson(&conflicting, allocator, "{\"type\":\"embedder\"}");
    try std.testing.expectError(
        error.InvalidModelManifest,
        parseInferenceBundleJson(&conflicting, allocator, model_dir, gliner_bundle),
    );
    try std.testing.expectEqual(ModelType.embedder, conflicting.model_type);
    try std.testing.expectEqual(ModelTypeOrigin.manifest, conflicting.model_type_origin);
    try std.testing.expectEqualStrings("", conflicting.inference_bundle_family);

    var conflicting_inputs = ModelManifest{ .allocator = allocator };
    defer conflicting_inputs.deinit();
    try parseModelManifestJson(
        &conflicting_inputs,
        allocator,
        "{\"inputs\":[\"image\"]}",
    );
    try std.testing.expectError(
        error.InvalidModelManifest,
        parseInferenceBundleJson(&conflicting_inputs, allocator, model_dir, gliner_bundle),
    );
    try std.testing.expectEqual(ModelType.embedder, conflicting_inputs.model_type);
    try std.testing.expectEqual(ModelTypeOrigin.default, conflicting_inputs.model_type_origin);
    try std.testing.expectEqualStrings("image", conflicting_inputs.inputs[0]);
    try std.testing.expectEqualStrings("", conflicting_inputs.inference_bundle_family);

    var duplicate_inputs = ModelManifest{ .allocator = allocator };
    defer duplicate_inputs.deinit();
    try parseModelManifestJson(&duplicate_inputs, allocator, "{\"inputs\":[\"text\",\"text\"]}");
    try std.testing.expectError(
        error.InvalidModelManifest,
        parseInferenceBundleJson(&duplicate_inputs, allocator, model_dir,
            \\{"family":"qwen3_vl_safetensors_bundle/v1","model":"encoder.gguf"}
        ),
    );
    try std.testing.expectEqual(ModelType.embedder, duplicate_inputs.model_type);
    try std.testing.expectEqual(ModelTypeOrigin.default, duplicate_inputs.model_type_origin);
}

test "manifest parses clipclap gguf bundle marker" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDirPath(io, "clipclap-q4_k");
    try tmp.dir.writeFile(io, .{ .sub_path = "clipclap-q4_k/clip.gguf", .data = "clip" });
    try tmp.dir.writeFile(io, .{ .sub_path = "clipclap-q4_k/clap.gguf", .data = "clap" });
    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "clipclap-q4_k" });
    defer allocator.free(model_dir);
    var manifest = ModelManifest{ .allocator = allocator };
    defer manifest.deinit();

    try parseInferenceBundleJson(&manifest, allocator, model_dir,
        \\{"family":"clipclap_gguf_bundle/v1","clip":"clip.gguf","clap":"clap.gguf","inputs":["text","image","audio"],"projections_embedded":true}
    );

    try std.testing.expect(manifest.isClipclapGgufBundle());
    try std.testing.expectEqual(ModelTypeOrigin.bundle, manifest.model_type_origin);
    try std.testing.expectEqual(NativeArchHint.clip, manifest.native_arch_hint);
    try std.testing.expectEqualStrings("clipclap", manifest.config_model_arch);
    try std.testing.expect(manifest.gguf_path != null);
    try std.testing.expect(manifest.audio_model_path != null);
    try std.testing.expect(std.mem.endsWith(u8, manifest.gguf_path.?, "/clipclap-q4_k/clip.gguf"));
    try std.testing.expect(std.mem.endsWith(u8, manifest.audio_model_path.?, "/clipclap-q4_k/clap.gguf"));
    try std.testing.expect(manifest.hasInput("text"));
    try std.testing.expect(manifest.hasInput("image"));
    try std.testing.expect(manifest.hasInput("audio"));
}

test "manifest parses florence2 gguf bundle marker" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDirPath(io, "florence2-q4_k");
    try tmp.dir.writeFile(io, .{ .sub_path = "florence2-q4_k/florence-2-base.Q4_K.gguf", .data = "model" });
    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "florence2-q4_k" });
    defer allocator.free(model_dir);
    var manifest = ModelManifest{ .allocator = allocator };
    defer manifest.deinit();

    try parseInferenceBundleJson(&manifest, allocator, model_dir,
        \\{"family":"florence2_gguf_bundle/v1","model":"florence-2-base.Q4_K.gguf","inputs":["text","image"]}
    );

    try std.testing.expect(manifest.isFlorence2GgufBundle());
    try std.testing.expect(manifest.hasIncompleteFlorence2GgufBundle());
    try std.testing.expectEqual(ModelType.reader, manifest.model_type);
    try std.testing.expectEqual(NativeArchHint.florence, manifest.native_arch_hint);
    // A bundle marker selects the executor but does not invent preprocessing
    // metadata. Exact producer transforms are published only after config or
    // preprocessor sidecars establish the model-owned spatial contract.
    try std.testing.expectEqual(@as(?u32, null), manifest.vision_target_width);
    try std.testing.expectEqual(@as(?u32, null), manifest.vision_target_height);
    try std.testing.expectEqualStrings("florence2", manifest.config_model_arch);
    try std.testing.expect(manifest.gguf_path != null);
    try std.testing.expect(std.mem.endsWith(u8, manifest.gguf_path.?, "/florence2-q4_k/florence-2-base.Q4_K.gguf"));
    try std.testing.expect(manifest.hasInput("text"));
    try std.testing.expect(manifest.hasInput("image"));
}

test "manifest parses fail-closed Qwen3-VL decoder projector bundles" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDirPath(io, "qwen3-vl");
    try tmp.dir.writeFile(io, .{ .sub_path = "qwen3-vl/decoder.gguf", .data = "decoder" });
    try tmp.dir.writeFile(io, .{ .sub_path = "qwen3-vl/mmproj-Q8_0.gguf", .data = "projector" });
    try tmp.dir.writeFile(io, .{ .sub_path = "qwen3-vl/model.safetensors", .data = "weights" });
    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "qwen3-vl" });
    defer allocator.free(model_dir);

    var generation = ModelManifest{ .allocator = allocator };
    defer generation.deinit();
    try parseInferenceBundleJson(&generation, allocator, model_dir,
        \\{"family":"qwen3_vl_gguf_bundle/v1","decoder":"decoder.gguf","projector":"mmproj-Q8_0.gguf"}
    );
    try std.testing.expect(generation.isQwen3VlGgufBundle());
    try std.testing.expect(!generation.isQwen3VlRerankerGgufBundle());
    try std.testing.expectEqual(ModelType.generator, generation.model_type);
    try std.testing.expectEqual(ModelTypeOrigin.bundle, generation.model_type_origin);
    try std.testing.expectEqualStrings("qwen3_vl", generation.config_model_arch);
    try std.testing.expect(generation.hasInput("text"));
    try std.testing.expect(generation.hasInput("image"));
    try std.testing.expect(generation.gguf_path != null);
    try std.testing.expect(generation.gguf_projector_path != null);
    try std.testing.expect(generation.hasIncompleteQwen3VlGgufBundle());
    try std.testing.expectEqual(NativeWeightArtifactKind.gguf, generation.nativeWeightArtifactKind().?);

    generation.config_path = try allocator.dupe(u8, "config.json");
    generation.tokenizer_json_path = try allocator.dupe(u8, "tokenizer.json");
    generation.tokenizer_config_path = try allocator.dupe(u8, "tokenizer_config.json");
    generation.preprocessor_config_path = try allocator.dupe(u8, "preprocessor_config.json");
    try std.testing.expect(!generation.hasIncompleteQwen3VlGgufBundle());

    var safetensors_generation = ModelManifest{ .allocator = allocator };
    defer safetensors_generation.deinit();
    try parseInferenceBundleJson(&safetensors_generation, allocator, model_dir,
        \\{"family":"qwen3_vl_safetensors_bundle/v1","model":"model.safetensors"}
    );
    try std.testing.expect(safetensors_generation.isQwen3VlGenerationSafetensorsBundle());
    try std.testing.expect(!safetensors_generation.isQwen3VlReranker());
    try std.testing.expect(safetensors_generation.isQwen3VlBundle());
    try std.testing.expectEqual(ModelType.generator, safetensors_generation.model_type);
    try std.testing.expectEqual(ModelTypeOrigin.bundle, safetensors_generation.model_type_origin);
    try std.testing.expectEqualStrings("qwen3_vl", safetensors_generation.config_model_arch);
    try std.testing.expectEqual(NativeWeightArtifactKind.safetensors, safetensors_generation.nativeWeightArtifactKind().?);
    try std.testing.expect(safetensors_generation.hasIncompleteQwen3VlGgufBundle());

    safetensors_generation.config_path = try allocator.dupe(u8, "config.json");
    safetensors_generation.tokenizer_json_path = try allocator.dupe(u8, "tokenizer.json");
    safetensors_generation.tokenizer_config_path = try allocator.dupe(u8, "tokenizer_config.json");
    safetensors_generation.preprocessor_config_path = try allocator.dupe(u8, "preprocessor_config.json");
    try std.testing.expect(!safetensors_generation.hasIncompleteQwen3VlGgufBundle());

    var reranker = ModelManifest{ .allocator = allocator };
    defer reranker.deinit();
    try parseInferenceBundleJson(&reranker, allocator, model_dir,
        \\{"family":"qwen3_vl_reranker_gguf_bundle/v1","model":"decoder.gguf","mmproj":"mmproj-Q8_0.gguf"}
    );
    try std.testing.expect(reranker.isQwen3VlGgufBundle());
    try std.testing.expect(reranker.isQwen3VlRerankerGgufBundle());
    try std.testing.expect(reranker.isQwen3VlReranker());
    try std.testing.expectEqual(ModelType.reranker, reranker.model_type);

    var safetensors_reranker = ModelManifest{ .allocator = allocator };
    defer safetensors_reranker.deinit();
    try parseInferenceBundleJson(&safetensors_reranker, allocator, model_dir,
        \\{"family":"qwen3_vl_reranker_safetensors_bundle/v1","model":"model.safetensors"}
    );
    try std.testing.expect(safetensors_reranker.isQwen3VlRerankerSafetensorsBundle());
    try std.testing.expect(safetensors_reranker.isQwen3VlReranker());
    try std.testing.expect(safetensors_reranker.isQwen3VlBundle());
    try std.testing.expectEqual(ModelType.reranker, safetensors_reranker.model_type);
    try std.testing.expectEqual(NativeWeightArtifactKind.safetensors, safetensors_reranker.nativeWeightArtifactKind().?);
    try std.testing.expect(safetensors_reranker.hasIncompleteQwen3VlGgufBundle());

    var declared_generation = ModelManifest{ .allocator = allocator };
    defer declared_generation.deinit();
    try parseModelManifestJson(&declared_generation, allocator, "{\"type\":\"generator\",\"inputs\":[\"image\",\"text\"]}");
    try parseInferenceBundleJson(&declared_generation, allocator, model_dir,
        \\{"family":"qwen3_vl_safetensors_bundle/v1","model":"model.safetensors"}
    );
    try std.testing.expectEqual(ModelType.generator, declared_generation.model_type);
    try std.testing.expectEqual(ModelTypeOrigin.manifest, declared_generation.model_type_origin);
    try std.testing.expect(declared_generation.model_manifest_declarations.inputs);

    var declared_reranker = ModelManifest{ .allocator = allocator };
    defer declared_reranker.deinit();
    try parseModelManifestJson(&declared_reranker, allocator, "{\"type\":\"reranker\",\"inputs\":[\"image\",\"text\"]}");
    try parseInferenceBundleJson(&declared_reranker, allocator, model_dir,
        \\{"family":"qwen3_vl_reranker_safetensors_bundle/v1","model":"model.safetensors"}
    );
    try std.testing.expectEqual(ModelType.reranker, declared_reranker.model_type);
    try std.testing.expectEqual(ModelTypeOrigin.manifest, declared_reranker.model_type_origin);
    try std.testing.expect(declared_reranker.model_manifest_declarations.inputs);

    var conflicting_generation = ModelManifest{ .allocator = allocator };
    defer conflicting_generation.deinit();
    try parseModelManifestJson(&conflicting_generation, allocator, "{\"type\":\"reranker\",\"inputs\":[\"text\",\"image\"]}");
    try std.testing.expectError(
        error.InvalidModelManifest,
        parseInferenceBundleJson(&conflicting_generation, allocator, model_dir,
            \\{"family":"qwen3_vl_safetensors_bundle/v1","model":"model.safetensors"}
        ),
    );
    try std.testing.expectEqual(ModelType.reranker, conflicting_generation.model_type);
    try std.testing.expectEqual(ModelTypeOrigin.manifest, conflicting_generation.model_type_origin);
    try std.testing.expectEqualStrings("", conflicting_generation.inference_bundle_family);
}

test "manifest discovers clip onnx variants and prefers f16 over i8" {
    const allocator = std.testing.allocator;
    const model_dir = try testScratchDir(allocator, "manifest-clip-onnx-f16-preferred");
    defer {
        std.Io.Dir.cwd().deleteTree(compat.testingIo(), model_dir) catch {};
        allocator.free(model_dir);
    }

    const files = [_][]const u8{
        "text_model_i8.onnx",
        "text_model_f16.onnx",
        "visual_model_i8.onnx",
        "visual_model_f16.onnx",
        "text_projection.onnx",
        "visual_projection.onnx",
    };
    for (files) |file_name| {
        const path = try std.fs.path.join(allocator, &.{ model_dir, file_name });
        defer allocator.free(path);
        try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = path, .data = "" });
    }

    var manifest = try loadFromDir(allocator, model_dir);
    defer manifest.deinit();
    try std.testing.expect(manifest.onnx_path != null);
    try std.testing.expect(manifest.visual_model_path != null);
    try std.testing.expect(std.mem.endsWith(u8, manifest.onnx_path.?, "/text_model_f16.onnx"));
    try std.testing.expect(std.mem.endsWith(u8, manifest.visual_model_path.?, "/visual_model_f16.onnx"));
    try std.testing.expect(std.mem.endsWith(u8, manifest.text_projection_path.?, "/text_projection.onnx"));
    try std.testing.expect(std.mem.endsWith(u8, manifest.visual_projection_path.?, "/visual_projection.onnx"));
}

test "manifest prefers split clip text model over combined model" {
    const allocator = std.testing.allocator;
    const model_dir = try testScratchDir(allocator, "manifest-clip-text-model-before-combined");
    defer {
        std.Io.Dir.cwd().deleteTree(compat.testingIo(), model_dir) catch {};
        allocator.free(model_dir);
    }

    const files = [_][]const u8{
        "model.onnx",
        "text_model.onnx",
        "vision_model.onnx",
    };
    for (files) |file_name| {
        const path = try std.fs.path.join(allocator, &.{ model_dir, file_name });
        defer allocator.free(path);
        try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = path, .data = "" });
    }

    var manifest = try loadFromDir(allocator, model_dir);
    defer manifest.deinit();
    try std.testing.expect(manifest.onnx_path != null);
    try std.testing.expect(manifest.visual_model_path != null);
    try std.testing.expect(std.mem.endsWith(u8, manifest.onnx_path.?, "/text_model.onnx"));
    try std.testing.expect(std.mem.endsWith(u8, manifest.visual_model_path.?, "/vision_model.onnx"));
}

test "manifest discovers clip i8 onnx fallback variants" {
    const allocator = std.testing.allocator;
    const model_dir = try testScratchDir(allocator, "manifest-clip-onnx-i8-fallback");
    defer {
        std.Io.Dir.cwd().deleteTree(compat.testingIo(), model_dir) catch {};
        allocator.free(model_dir);
    }

    const files = [_][]const u8{
        "text_model_i8.onnx",
        "visual_model_i8.onnx",
    };
    for (files) |file_name| {
        const path = try std.fs.path.join(allocator, &.{ model_dir, file_name });
        defer allocator.free(path);
        try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = path, .data = "" });
    }

    var manifest = try loadFromDir(allocator, model_dir);
    defer manifest.deinit();
    try std.testing.expect(manifest.onnx_path != null);
    try std.testing.expect(manifest.visual_model_path != null);
    try std.testing.expect(std.mem.endsWith(u8, manifest.onnx_path.?, "/text_model_i8.onnx"));
    try std.testing.expect(std.mem.endsWith(u8, manifest.visual_model_path.?, "/visual_model_i8.onnx"));
}

test "manifest parses clipclap variants gguf pair" {
    const allocator = std.testing.allocator;
    const dir_path = try testScratchDir(allocator, "manifest-clipclap-variants-gguf");
    defer {
        std.Io.Dir.cwd().deleteTree(compat.testingIo(), dir_path) catch {};
        allocator.free(dir_path);
    }
    const clip_path = try std.fs.path.join(allocator, &.{ dir_path, "clipclap-clip.Q4_K.gguf" });
    defer allocator.free(clip_path);
    const clap_path = try std.fs.path.join(allocator, &.{ dir_path, "clipclap-clap.Q4_K.gguf" });
    defer allocator.free(clap_path);
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = clip_path, .data = "clip" });
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = clap_path, .data = "clap" });

    var manifest = ModelManifest{ .allocator = allocator };
    defer manifest.deinit();

    try parseInferenceVariantsJson(&manifest, allocator, dir_path,
        \\{
        \\  "family": "clipclap_variants/v1",
        \\  "variants": [
        \\    {
        \\      "id": "gguf-Q4_K",
        \\      "target": "gguf",
        \\      "format": "Q4_K",
        \\      "clip": "clipclap-clip.Q4_K.gguf",
        \\      "clap": "clipclap-clap.Q4_K.gguf"
        \\    }
        \\  ]
        \\}
    );

    try std.testing.expect(manifest.isClipclapGgufBundle());
    try std.testing.expectEqual(NativeArchHint.clip, manifest.native_arch_hint);
    try std.testing.expectEqualStrings("clipclap", manifest.config_model_arch);
    try expectCanonicalPath(allocator, clip_path, manifest.gguf_path.?);
    try expectCanonicalPath(allocator, clap_path, manifest.audio_model_path.?);
    try std.testing.expect(manifest.hasInput("text"));
    try std.testing.expect(manifest.hasInput("image"));
    try std.testing.expect(manifest.hasInput("audio"));
}

test "manifest loads canonical antfly clipclap variants before first gguf fallback" {
    const allocator = std.testing.allocator;
    const dir_path = try testScratchDir(allocator, "manifest-clipclap-canonical-variants");
    defer {
        std.Io.Dir.cwd().deleteTree(compat.testingIo(), dir_path) catch {};
        allocator.free(dir_path);
    }
    const clip_path = try std.fs.path.join(allocator, &.{ dir_path, "clipclap-clip.Q4_K.gguf" });
    defer allocator.free(clip_path);
    const clap_path = try std.fs.path.join(allocator, &.{ dir_path, "clipclap-clap.Q4_K.gguf" });
    defer allocator.free(clap_path);
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = clip_path, .data = "GGUFstub" });
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = clap_path, .data = "GGUFstub" });

    const model_manifest_path = try std.fs.path.join(allocator, &.{ dir_path, "model_manifest.json" });
    defer allocator.free(model_manifest_path);
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{
        .sub_path = model_manifest_path,
        .data = "{\"type\":\"embedder\",\"tasks\":[\"embed\"],\"inputs\":[\"text\",\"image\",\"audio\"]}",
    });

    const clip_config_path = try std.fs.path.join(allocator, &.{ dir_path, "clip_config.json" });
    defer allocator.free(clip_config_path);
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{
        .sub_path = clip_config_path,
        .data = "{\"model_type\":\"clipclap\",\"text_config\":{\"max_position_embeddings\":77}}",
    });

    const variants_path = try std.fs.path.join(allocator, &.{ dir_path, "antfly_inference_variants.json" });
    defer allocator.free(variants_path);
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{
        .sub_path = variants_path,
        .data =
        \\{
        \\  "family": "clipclap_variants/v1",
        \\  "variants": [
        \\    {
        \\      "id": "gguf-Q4_K",
        \\      "target": "gguf",
        \\      "format": "Q4_K",
        \\      "clip": "clipclap-clip.Q4_K.gguf",
        \\      "clap": "clipclap-clap.Q4_K.gguf"
        \\    }
        \\  ]
        \\}
        ,
    });

    var manifest = try loadFromDir(allocator, dir_path);
    defer manifest.deinit();

    try std.testing.expect(manifest.isClipclapGgufBundle());
    try std.testing.expectEqual(NativeArchHint.clip, manifest.native_arch_hint);
    try std.testing.expectEqualStrings("clipclap", manifest.config_model_arch);
    try expectCanonicalPath(allocator, clip_path, manifest.gguf_path.?);
    try expectCanonicalPath(allocator, clap_path, manifest.audio_model_path.?);
}

test "manifest mixed clipclap install selects a complete GGUF pair independently of CUDA" {
    const allocator = std.testing.allocator;
    const dir_path = try testScratchDir(allocator, "manifest-clipclap-mixed-variants");
    defer {
        std.Io.Dir.cwd().deleteTree(compat.testingIo(), dir_path) catch {};
        allocator.free(dir_path);
    }
    const clip_path = try std.fs.path.join(allocator, &.{ dir_path, "clipclap-clip.Q4_K.gguf" });
    defer allocator.free(clip_path);
    const clap_path = try std.fs.path.join(allocator, &.{ dir_path, "clipclap-clap.Q4_K.gguf" });
    defer allocator.free(clap_path);
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = clip_path, .data = "GGUFstub" });
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = clap_path, .data = "GGUFstub" });

    const model_manifest_path = try std.fs.path.join(allocator, &.{ dir_path, "model_manifest.json" });
    defer allocator.free(model_manifest_path);
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{
        .sub_path = model_manifest_path,
        .data = "{\"type\":\"embedder\",\"tasks\":[\"embed\"],\"inputs\":[\"text\",\"image\",\"audio\"]}",
    });

    const clip_config_path = try std.fs.path.join(allocator, &.{ dir_path, "clip_config.json" });
    defer allocator.free(clip_config_path);
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{
        .sub_path = clip_config_path,
        .data = "{\"model_type\":\"clipclap\",\"text_config\":{\"max_position_embeddings\":77}}",
    });

    const variants_path = try std.fs.path.join(allocator, &.{ dir_path, "antfly_inference_variants.json" });
    defer allocator.free(variants_path);
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{
        .sub_path = variants_path,
        .data =
        \\{
        \\  "family": "clipclap_variants/v1",
        \\  "variants": [
        \\    {
        \\      "id": "gguf-Q4_K",
        \\      "target": "gguf",
        \\      "format": "Q4_K",
        \\      "clip": "clipclap-clip.Q4_K.gguf",
        \\      "clap": "clipclap-clap.Q4_K.gguf"
        \\    }
        \\  ]
        \\}
        ,
    });

    const onnx_files = [_][]const u8{ "text_model.onnx", "visual_model.onnx", "audio_model.onnx", "text_projection.onnx", "visual_projection.onnx", "audio_projection.onnx" };
    for (onnx_files) |name| {
        const path = try std.fs.path.join(allocator, &.{ dir_path, name });
        defer allocator.free(path);
        try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = path, .data = "" });
    }
    var manifest = try loadFromDir(allocator, dir_path);
    defer manifest.deinit();

    try std.testing.expect(manifest.isClipclapGgufBundle());
    try std.testing.expectEqual(NativeArchHint.clip, manifest.native_arch_hint);
    try std.testing.expectEqualStrings("clipclap", manifest.config_model_arch);
    try expectCanonicalPath(allocator, clip_path, manifest.gguf_path.?);
    try expectCanonicalPath(allocator, clap_path, manifest.audio_model_path.?);
    try std.testing.expect(manifest.onnx_path == null);
    try std.testing.expect(manifest.visual_model_path == null);
    try std.testing.expect(manifest.text_projection_path == null);
    try std.testing.expect(manifest.visual_projection_path == null);
    try std.testing.expect(manifest.audio_projection_path == null);
    var listing = try loadListingFromDir(allocator, dir_path);
    defer listing.deinit();
    try std.testing.expect(listing.isClipclapGgufBundle());
    try std.testing.expectEqualStrings(manifest.gguf_path.?, listing.gguf_path.?);
    try std.testing.expectEqualStrings(manifest.audio_model_path.?, listing.audio_model_path.?);
    try std.testing.expect(listing.onnx_path == null);
    try std.testing.expect(listing.text_projection_path == null);

    // An ONNX-only pull retains the variants sidecar but has no GGUF pair.
    try std.Io.Dir.cwd().deleteFile(compat.testingIo(), clip_path);
    try std.Io.Dir.cwd().deleteFile(compat.testingIo(), clap_path);
    var onnx_only = try loadFromDir(allocator, dir_path);
    defer onnx_only.deinit();
    try std.testing.expect(!onnx_only.isClipclapGgufBundle());
    try std.testing.expect(onnx_only.gguf_path == null);
    try std.testing.expect(std.mem.endsWith(u8, onnx_only.onnx_path.?, "/text_model.onnx"));
    try std.testing.expect(std.mem.endsWith(u8, onnx_only.text_projection_path.?, "/text_projection.onnx"));
}

test "manifest ignores stale clipclap variants with missing gguf files" {
    const allocator = std.testing.allocator;
    const dir_path = try testScratchDir(allocator, "manifest-clipclap-stale-variants");
    defer {
        std.Io.Dir.cwd().deleteTree(compat.testingIo(), dir_path) catch {};
        allocator.free(dir_path);
    }

    var manifest = ModelManifest{ .allocator = allocator };
    defer manifest.deinit();

    try parseInferenceVariantsJson(&manifest, allocator, dir_path,
        \\{
        \\  "family": "clipclap_variants/v1",
        \\  "variants": [
        \\    {
        \\      "id": "gguf-Q4_K",
        \\      "target": "gguf",
        \\      "format": "Q4_K",
        \\      "clip": "clipclap-clip.Q4_K.gguf",
        \\      "clap": "clipclap-clap.Q4_K.gguf"
        \\    }
        \\  ]
        \\}
    );

    try std.testing.expect(!manifest.isClipclapGgufBundle());
    try std.testing.expectEqual(@as(?[]const u8, null), manifest.gguf_path);
    try std.testing.expectEqual(@as(?[]const u8, null), manifest.audio_model_path);
}

test "manifest falls back to first existing clipclap variant when preferred pair is stale" {
    const allocator = std.testing.allocator;
    const dir_path = try testScratchDir(allocator, "manifest-clipclap-variants-fallback");
    defer {
        std.Io.Dir.cwd().deleteTree(compat.testingIo(), dir_path) catch {};
        allocator.free(dir_path);
    }
    const clip_path = try std.fs.path.join(allocator, &.{ dir_path, "clipclap-clip.Q8_0.gguf" });
    defer allocator.free(clip_path);
    const clap_path = try std.fs.path.join(allocator, &.{ dir_path, "clipclap-clap.Q8_0.gguf" });
    defer allocator.free(clap_path);
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = clip_path, .data = "clip" });
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = clap_path, .data = "clap" });

    var manifest = ModelManifest{ .allocator = allocator };
    defer manifest.deinit();

    try parseInferenceVariantsJson(&manifest, allocator, dir_path,
        \\{
        \\  "family": "clipclap_variants/v1",
        \\  "variants": [
        \\    {
        \\      "id": "gguf-Q8_0",
        \\      "target": "gguf",
        \\      "format": "Q8_0",
        \\      "clip": "clipclap-clip.Q8_0.gguf",
        \\      "clap": "clipclap-clap.Q8_0.gguf"
        \\    },
        \\    {
        \\      "id": "gguf-Q4_K",
        \\      "target": "gguf",
        \\      "format": "Q4_K",
        \\      "clip": "clipclap-clip.Q4_K.gguf",
        \\      "clap": "clipclap-clap.Q4_K.gguf"
        \\    }
        \\  ]
        \\}
    );

    try std.testing.expect(manifest.isClipclapGgufBundle());
    try expectCanonicalPath(allocator, clip_path, manifest.gguf_path.?);
    try expectCanonicalPath(allocator, clap_path, manifest.audio_model_path.?);
}

test "manifest parses gliner2 variants gguf pair" {
    const allocator = std.testing.allocator;
    const dir_path = try testScratchDir(allocator, "manifest-gliner2-variants-gguf");
    defer {
        std.Io.Dir.cwd().deleteTree(compat.testingIo(), dir_path) catch {};
        allocator.free(dir_path);
    }
    const encoder_path = try std.fs.path.join(allocator, &.{ dir_path, "gliner2-encoder.Q4_K.gguf" });
    defer allocator.free(encoder_path);
    const head_path = try std.fs.path.join(allocator, &.{ dir_path, "gliner2-head.Q4_K.gguf" });
    defer allocator.free(head_path);
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = encoder_path, .data = "GGUFstub" });
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = head_path, .data = "GGUFstub" });

    var manifest = ModelManifest{ .allocator = allocator };
    defer manifest.deinit();

    try parseInferenceVariantsJson(&manifest, allocator, dir_path,
        \\{
        \\  "family": "gliner2_variants/v1",
        \\  "variants": [
        \\    {
        \\      "id": "gguf-Q4_K",
        \\      "target": "gguf",
        \\      "format": "Q4_K",
        \\      "encoder": "gliner2-encoder.Q4_K.gguf",
        \\      "head": "gliner2-head.Q4_K.gguf"
        \\    }
        \\  ]
        \\}
    );

    try std.testing.expect(manifest.isSplitGlinerBundle());
    try std.testing.expectEqualStrings("gliner2_split_bundle/v1", manifest.inference_bundle_family);
    try std.testing.expectEqualStrings("gliner2", manifest.gliner_model_type);
    try expectCanonicalPath(allocator, encoder_path, manifest.gguf_path.?);
    try expectCanonicalPath(allocator, head_path, manifest.gliner_head_gguf_path.?);
    try std.testing.expect(manifest.hasInput("text"));
}

test "manifest resolves pulled GLiNER variant when repository default is absent" {
    const a = std.testing.allocator;
    const io = compat.testingIo();
    const dir = try testScratchDir(a, "manifest-gliner-selected-variant");
    defer {
        std.Io.Dir.cwd().deleteTree(io, dir) catch {};
        a.free(dir);
    }
    const variants = "{\"family\":\"gliner2_variants/v1\",\"variants\":[{\"target\":\"gguf\",\"format\":\"Q4_K\",\"encoder\":\"gliner2-encoder.Q4_K.gguf\",\"head\":\"gliner2-head.Q4_K.gguf\"}]}";
    for ([_][]const u8{ "gliner2-encoder.Q4_K.gguf", "gliner2-head.Q4_K.gguf", "antfly_inference_variants.json" }) |name| {
        const full = try std.fs.path.join(a, &.{ dir, name });
        defer a.free(full);
        try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = full, .data = if (std.mem.endsWith(u8, name, ".json")) variants else "GGUFstub" });
    }
    var catalog = try ArtifactCatalog.initPublished(a, dir);
    defer catalog.deinit();
    var manifest = ModelManifest{ .allocator = a };
    defer manifest.deinit();
    try parseInferenceBundleJsonWithCatalog(
        &manifest,
        a,
        &catalog,
        "{\"family\":\"gliner2_split_bundle/v1\",\"wrapper\":\"gliner2\",\"encoder\":\"gliner2-encoder.Q8_0.gguf\",\"head\":\"gliner2-head.Q8_0.gguf\"}",
    );
    try std.testing.expect(manifest.isSplitGlinerBundle());
    try std.testing.expect(std.mem.endsWith(u8, manifest.gguf_path.?, "gliner2-encoder.Q4_K.gguf"));
    try std.testing.expect(std.mem.endsWith(u8, manifest.gliner_head_gguf_path.?, "gliner2-head.Q4_K.gguf"));
}

test "manifest parses florence2 variants gguf model" {
    const allocator = std.testing.allocator;
    const dir_path = try testScratchDir(allocator, "manifest-florence2-variants-gguf");
    defer {
        std.Io.Dir.cwd().deleteTree(compat.testingIo(), dir_path) catch {};
        allocator.free(dir_path);
    }
    const q4_path = try std.fs.path.join(allocator, &.{ dir_path, "florence-2-base.Q4_K.gguf" });
    defer allocator.free(q4_path);
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = q4_path, .data = "GGUFstub" });

    var manifest = ModelManifest{ .allocator = allocator };
    defer manifest.deinit();

    try parseInferenceVariantsJson(&manifest, allocator, dir_path,
        \\{
        \\  "family": "florence2_variants/v1",
        \\  "variants": [
        \\    {
        \\      "id": "gguf-Q4_K",
        \\      "target": "gguf",
        \\      "format": "Q4_K",
        \\      "model": "florence-2-base.Q4_K.gguf"
        \\    }
        \\  ]
        \\}
    );

    try std.testing.expect(manifest.isFlorence2GgufBundle());
    try std.testing.expectEqual(ModelType.reader, manifest.model_type);
    try std.testing.expectEqual(NativeArchHint.florence, manifest.native_arch_hint);
    try std.testing.expectEqualStrings("florence2", manifest.config_model_arch);
    try expectCanonicalPath(allocator, q4_path, manifest.gguf_path.?);
    try std.testing.expect(manifest.hasInput("text"));
    try std.testing.expect(manifest.hasInput("image"));
}

test "manifest parses lowercase florence variants gguf model" {
    const allocator = std.testing.allocator;
    const dir_path = try testScratchDir(allocator, "manifest-florence-lowercase-variants-gguf");
    defer {
        std.Io.Dir.cwd().deleteTree(compat.testingIo(), dir_path) catch {};
        allocator.free(dir_path);
    }
    const q8_path = try std.fs.path.join(allocator, &.{ dir_path, "florence2.Q8_0.gguf" });
    defer allocator.free(q8_path);
    const q4_path = try std.fs.path.join(allocator, &.{ dir_path, "florence2.Q4_K.gguf" });
    defer allocator.free(q4_path);
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = q8_path, .data = "GGUFstub" });
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = q4_path, .data = "GGUFstub" });

    var manifest = ModelManifest{ .allocator = allocator };
    defer manifest.deinit();

    try parseInferenceVariantsJson(&manifest, allocator, dir_path,
        \\{
        \\  "family": "florence_variants/v1",
        \\  "variants": [
        \\    {
        \\      "id": "gguf-Q8_0",
        \\      "target": "gguf",
        \\      "format": "Q8_0",
        \\      "model": "florence2.Q8_0.gguf"
        \\    },
        \\    {
        \\      "id": "gguf-Q4_K",
        \\      "target": "gguf",
        \\      "format": "Q4_K",
        \\      "model": "florence2.Q4_K.gguf"
        \\    }
        \\  ]
        \\}
    );

    try std.testing.expect(manifest.isFlorence2GgufBundle());
    try std.testing.expectEqual(ModelType.reader, manifest.model_type);
    try std.testing.expectEqual(NativeArchHint.florence, manifest.native_arch_hint);
    try std.testing.expectEqualStrings("florence2", manifest.config_model_arch);
    try expectCanonicalPath(allocator, q4_path, manifest.gguf_path.?);
    try std.testing.expect(manifest.hasInput("text"));
    try std.testing.expect(manifest.hasInput("image"));
}

test "manifest loads canonical antfly florence2 variants before first gguf fallback" {
    const allocator = std.testing.allocator;
    const dir_path = try testScratchDir(allocator, "manifest-florence2-canonical-variants");
    defer {
        std.Io.Dir.cwd().deleteTree(compat.testingIo(), dir_path) catch {};
        allocator.free(dir_path);
    }
    const q8_path = try std.fs.path.join(allocator, &.{ dir_path, "florence-2-base.Q8_0.gguf" });
    defer allocator.free(q8_path);
    const q4_path = try std.fs.path.join(allocator, &.{ dir_path, "florence-2-base.Q4_K.gguf" });
    defer allocator.free(q4_path);
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = q8_path, .data = "GGUFstub" });
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = q4_path, .data = "GGUFstub" });

    const config_path = try std.fs.path.join(allocator, &.{ dir_path, "config.json" });
    defer allocator.free(config_path);
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{
        .sub_path = config_path,
        .data = "{\"model_type\":\"florence2\",\"text_config\":{\"d_model\":768},\"vision_config\":{\"image_size\":768}}",
    });
    const model_manifest_path = try std.fs.path.join(allocator, &.{ dir_path, "model_manifest.json" });
    defer allocator.free(model_manifest_path);
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{
        .sub_path = model_manifest_path,
        .data = "{\"type\":\"reader\",\"tasks\":[\"read\"],\"inputs\":[\"text\",\"image\"]}",
    });
    const tokenizer_path = try std.fs.path.join(allocator, &.{ dir_path, "tokenizer.json" });
    defer allocator.free(tokenizer_path);
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = tokenizer_path, .data = "{}" });
    const tokenizer_config_path = try std.fs.path.join(allocator, &.{ dir_path, "tokenizer_config.json" });
    defer allocator.free(tokenizer_config_path);
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = tokenizer_config_path, .data = "{}" });
    const preprocessor_path = try std.fs.path.join(allocator, &.{ dir_path, "preprocessor_config.json" });
    defer allocator.free(preprocessor_path);
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = preprocessor_path, .data = "{\"size\":{\"height\":768,\"width\":768}}" });

    const variants_path = try std.fs.path.join(allocator, &.{ dir_path, "antfly_inference_variants.json" });
    defer allocator.free(variants_path);
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{
        .sub_path = variants_path,
        .data =
        \\{
        \\  "family": "florence2_variants/v1",
        \\  "variants": [
        \\    {
        \\      "id": "gguf-Q8_0",
        \\      "target": "gguf",
        \\      "format": "Q8_0",
        \\      "model": "florence-2-base.Q8_0.gguf"
        \\    },
        \\    {
        \\      "id": "gguf-Q4_K",
        \\      "target": "gguf",
        \\      "format": "Q4_K",
        \\      "model": "florence-2-base.Q4_K.gguf"
        \\    }
        \\  ]
        \\}
        ,
    });

    var manifest = try loadFromDir(allocator, dir_path);
    defer manifest.deinit();

    try std.testing.expect(manifest.isFlorence2GgufBundle());
    try std.testing.expect(!manifest.hasIncompleteFlorence2GgufBundle());
    try std.testing.expectEqual(ModelType.reader, manifest.model_type);
    try std.testing.expectEqual(NativeArchHint.florence, manifest.native_arch_hint);
    try std.testing.expectEqual(@as(?u32, 768), manifest.vision_target_width);
    try std.testing.expectEqual(@as(?u32, 768), manifest.vision_target_height);
    try std.testing.expectEqual(VisionResample.bilinear, manifest.vision_resample);
    try std.testing.expectEqualStrings("florence2", manifest.config_model_arch);
    try expectCanonicalPath(allocator, q4_path, manifest.gguf_path.?);
    try std.testing.expect(manifest.hasInput("text"));
    try std.testing.expect(manifest.hasInput("image"));
}

test "managed Florence variants do not require unreceipted declaration metadata" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const files = .{
        .{ "config.json", "{\"model_type\":\"florence2\"}" },
        .{ "tokenizer.json", "{}" },
        .{ "tokenizer_config.json", "{}" },
        .{ "preprocessor_config.json", "{}" },
        .{ "model.gguf", "GGUFstub" },
        .{ "antfly_inference_variants.json", "{\"family\":\"florence_variants/v1\",\"variants\":[{\"target\":\"gguf\",\"format\":\"Q4_K\",\"model\":\"model.gguf\"}]}" },
    };
    var artifacts: [files.len]managed_receipt.ArtifactReceipt = undefined;
    inline for (files, 0..) |file, index| {
        try tmp.dir.writeFile(io, .{ .sub_path = file[0], .data = file[1] });
        artifacts[index] = .{ .path = file[0], .size = file[1].len };
    }
    // An unrelated, uncommitted declaration must neither be required nor
    // alter the reader role authenticated by the variant publication.
    try tmp.dir.writeFile(io, .{ .sub_path = "model_manifest.json", .data = "invalid unreceipted metadata" });
    const receipt = try std.json.Stringify.valueAlloc(a, managed_receipt.DownloadReceipt{ .version = 1, .artifacts = &artifacts }, .{});
    defer a.free(receipt);
    try tmp.dir.writeFile(io, .{ .sub_path = managed_receipt.complete_filename, .data = receipt });
    const path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(path);
    var manifest = try loadFromDir(a, path);
    defer manifest.deinit();
    try std.testing.expect(manifest.isFlorence2GgufBundle());
    try std.testing.expect(!manifest.hasIncompleteFlorence2GgufBundle());
    try std.testing.expect(manifest.model_manifest_path == null);
    try std.testing.expectEqual(ModelType.reader, manifest.model_type);
    var listing = try loadListingFromDir(a, path);
    defer listing.deinit();
    try std.testing.expect(!listing.hasIncompleteFlorence2GgufBundle());
    // The consumed preprocessing sidecar remains required.
    const preprocessor = manifest.preprocessor_config_path;
    manifest.preprocessor_config_path = null;
    try std.testing.expect(manifest.hasIncompleteFlorence2GgufBundle());
    manifest.preprocessor_config_path = preprocessor;
}

test "manifest ignores stale florence2 variants with missing gguf files" {
    const allocator = std.testing.allocator;
    const dir_path = try testScratchDir(allocator, "manifest-florence2-stale-variants");
    defer {
        std.Io.Dir.cwd().deleteTree(compat.testingIo(), dir_path) catch {};
        allocator.free(dir_path);
    }

    var manifest = ModelManifest{ .allocator = allocator };
    defer manifest.deinit();

    try parseInferenceVariantsJson(&manifest, allocator, dir_path,
        \\{
        \\  "family": "florence2_variants/v1",
        \\  "variants": [
        \\    {
        \\      "id": "gguf-Q4_K",
        \\      "target": "gguf",
        \\      "format": "Q4_K",
        \\      "model": "florence-2-base.Q4_K.gguf"
        \\    }
        \\  ]
        \\}
    );

    try std.testing.expect(!manifest.isFlorence2GgufBundle());
    try std.testing.expectEqual(@as(?[]const u8, null), manifest.gguf_path);
}

test "manifest uses clipclap variants when default ONNX bundle is partial" {
    const allocator = std.testing.allocator;
    const dir_path = try testScratchDir(allocator, "manifest-clipclap-partial-onnx");
    defer {
        std.Io.Dir.cwd().deleteTree(compat.testingIo(), dir_path) catch {};
        allocator.free(dir_path);
    }

    const onnx_path = try std.fs.path.join(allocator, &.{ dir_path, "text_model.onnx" });
    defer allocator.free(onnx_path);
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = onnx_path, .data = "" });

    var catalog = try ArtifactCatalog.initPublished(allocator, dir_path);
    defer catalog.deinit();
    try std.testing.expect(try shouldUseClipclapGgufVariant(&catalog));
}

test "manifest keeps default clipclap ONNX when six model files are present" {
    const allocator = std.testing.allocator;
    const dir_path = try testScratchDir(allocator, "manifest-clipclap-complete-onnx");
    defer {
        std.Io.Dir.cwd().deleteTree(compat.testingIo(), dir_path) catch {};
        allocator.free(dir_path);
    }

    const onnx_files = [_][]const u8{
        "text_model.onnx",
        "visual_model.onnx",
        "audio_model.onnx",
        "text_projection.onnx",
        "visual_projection.onnx",
        "audio_projection.onnx",
    };
    for (onnx_files) |file_name| {
        const file_path = try std.fs.path.join(allocator, &.{ dir_path, file_name });
        defer allocator.free(file_path);
        try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = file_path, .data = "" });
    }

    var catalog = try ArtifactCatalog.initPublished(allocator, dir_path);
    defer catalog.deinit();
    try std.testing.expect(!try shouldUseClipclapGgufVariant(&catalog));
}

test "manifest distilbert detection" {
    const allocator = std.testing.allocator;
    var manifest = ModelManifest{ .allocator = allocator };
    defer manifest.deinit();

    const config_json =
        \\{"model_type": "distilbert", "hidden_size": 768}
    ;
    try parseConfigJson(&manifest, allocator, config_json);

    try std.testing.expectEqual(bert.ModelType.distilbert, manifest.bert_model_type);
    try std.testing.expectEqualStrings("distilbert", manifest.config_model_arch);
}

test "manifest late interaction generation preference detects qwen2" {
    const allocator = std.testing.allocator;
    var manifest_inst = ModelManifest{ .allocator = allocator };
    defer manifest_inst.deinit();

    const config_json =
        \\{"model_type": "qwen2", "hidden_size": 896}
    ;
    try parseConfigJson(&manifest_inst, allocator, config_json);

    try std.testing.expect(manifest_inst.prefersGenerationEncodingForLateInteraction());
}

test "manifest detects layoutlmv3 as classifier-native bundle" {
    const allocator = std.testing.allocator;
    var manifest_inst = ModelManifest{ .allocator = allocator };
    defer manifest_inst.deinit();

    const config_json =
        \\{"model_type":"layoutlmv3","hidden_size":768,"num_hidden_layers":12,"num_attention_heads":12}
    ;
    try parseConfigJson(&manifest_inst, allocator, config_json);

    try std.testing.expectEqual(NativeArchHint.layoutlmv3, manifest_inst.native_arch_hint);
    try std.testing.expectEqual(ModelType.classifier, manifest_inst.model_type);
    try std.testing.expectEqualStrings("layoutlmv3", manifest_inst.config_model_arch);
}

test "manifest detects layoutlmv3 token classification architecture as extractor" {
    const allocator = std.testing.allocator;
    const model_dir = try testScratchDir(allocator, "manifest-layoutlmv3-token-extractor");
    defer {
        std.Io.Dir.cwd().deleteTree(compat.testingIo(), model_dir) catch {};
        allocator.free(model_dir);
    }
    const config_path = try std.fs.path.join(allocator, &.{ model_dir, "config.json" });
    defer allocator.free(config_path);
    const tokenizer_path = try std.fs.path.join(allocator, &.{ model_dir, "tokenizer.json" });
    defer allocator.free(tokenizer_path);
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{
        .sub_path = config_path,
        .data =
        \\{"model_type":"layoutlmv3","architectures":["LayoutLMv3ForTokenClassification"],"hidden_size":768,"num_hidden_layers":12,"num_attention_heads":12,"num_labels":2}
        ,
    });
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{
        .sub_path = tokenizer_path,
        .data = "{}",
    });

    var manifest_inst = try loadFromDir(allocator, model_dir);
    defer manifest_inst.deinit();
    try std.testing.expectEqual(ModelType.extractor, manifest_inst.model_type);
    try std.testing.expectEqual(NativeArchHint.layoutlmv3, manifest_inst.native_arch_hint);
}

fn testScratchDir(allocator: std.mem.Allocator, name: []const u8) ![]u8 {
    const root = try std.fmt.allocPrint(allocator, "antfly-inference-model-tests-{d}", .{std.posix.system.getpid()});
    defer allocator.free(root);
    const dir_path = try std.fs.path.join(allocator, &.{ "/tmp", root, name });
    errdefer allocator.free(dir_path);
    std.Io.Dir.cwd().deleteTree(compat.testingIo(), dir_path) catch {};
    try std.Io.Dir.cwd().createDirPath(compat.testingIo(), dir_path);
    return dir_path;
}

fn expectCanonicalPath(
    allocator: std.mem.Allocator,
    expected_path: []const u8,
    actual_path: []const u8,
) !void {
    const expected_canonical = try Dir.cwd().realPathFileAlloc(std.testing.io, expected_path, allocator);
    defer allocator.free(expected_canonical);
    try std.testing.expectEqualStrings(expected_canonical, actual_path);
}

test "manifest gguf discovery treats a delimited mmproj token as the projector" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    // DiffusionGemma's store directory: the projector sorts before the
    // decoder and once resolved as the model's GGUF (architecture `clip`).
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "goal-diffusion-mmproj-bf16-verified.gguf", .data = "projector" });
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "text-bf16.gguf", .data = "decoder" });

    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer allocator.free(model_dir);

    var discovered = try discoverGgufPaths(allocator, model_dir);
    defer discovered.deinit(allocator);
    try std.testing.expect(std.mem.endsWith(u8, discovered.decoder.?, "text-bf16.gguf"));
    try std.testing.expect(std.mem.endsWith(u8, discovered.projector.?, "goal-diffusion-mmproj-bf16-verified.gguf"));
    try std.testing.expect(!isGgufProjectorFileName("mmprojector.gguf"));
    try std.testing.expect(!isGgufProjectorFileName("text-mmproj2.gguf"));
    try std.testing.expect(isGgufProjectorFileName("gemma-4-E4B-it-mmproj-BF16.gguf"));
}

test "manifest gguf discovery separates decoder and projector files" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "mmproj-gemma-4-e2b-it-f16.gguf", .data = "projector" });
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "gemma-4-e2b-it-Q8_0.gguf", .data = "decoder" });

    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer allocator.free(model_dir);

    const decoder = try findFirstGgufInDir(allocator, model_dir, false) orelse return error.TestExpectedDecoderGguf;
    defer allocator.free(decoder);
    const projector = try findFirstGgufInDir(allocator, model_dir, true) orelse return error.TestExpectedProjectorGguf;
    defer allocator.free(projector);

    try std.testing.expect(std.mem.endsWith(u8, decoder, "gemma-4-e2b-it-Q8_0.gguf"));
    try std.testing.expect(std.mem.endsWith(u8, projector, "mmproj-gemma-4-e2b-it-f16.gguf"));
}

test "manifest gguf discovery prefers q8 projector over stale dense sidecars" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    // Write dense projectors first to ensure filesystem iteration order cannot
    // override the bounded-residency preference used by managed downloads.
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "mmproj-gemma-4-e2b-it-BF16.gguf", .data = "bf16" });
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "mmproj-gemma-4-e2b-it-F16.gguf", .data = "f16" });
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "mmproj-gemma-4-e2b-it-Q8_0.gguf", .data = "q8" });
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "gemma-4-e2b-it-Q4_0.gguf", .data = "decoder" });

    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer allocator.free(model_dir);

    const projector = try findFirstGgufInDir(allocator, model_dir, true) orelse return error.TestExpectedProjectorGguf;
    defer allocator.free(projector);
    try std.testing.expect(std.mem.endsWith(u8, projector, "mmproj-gemma-4-e2b-it-Q8_0.gguf"));
}

test "manifest gguf discovery loads nested managed projector layouts" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.createDirPath(io, "artifacts/projectors");
    try tmp.dir.writeFile(io, .{ .sub_path = "gemma-4-e2b-it-Q4_0.gguf", .data = "decoder" });
    try tmp.dir.writeFile(io, .{ .sub_path = "artifacts/projectors/mmproj-gemma-4-e2b-it-Q8_0.gguf", .data = "projector" });

    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer allocator.free(model_dir);

    const decoder = try findFirstGgufInDir(allocator, model_dir, false) orelse return error.TestExpectedDecoderGguf;
    defer allocator.free(decoder);
    const projector = try findFirstGgufInDir(allocator, model_dir, true) orelse return error.TestExpectedProjectorGguf;
    defer allocator.free(projector);

    try std.testing.expect(std.mem.endsWith(u8, decoder, "gemma-4-e2b-it-Q4_0.gguf"));
    try std.testing.expect(std.mem.endsWith(u8, projector, "artifacts/projectors/mmproj-gemma-4-e2b-it-Q8_0.gguf"));
}

test "bundle artifact paths stay within the canonical model root" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDirPath(io, "model/artifacts");
    try tmp.dir.writeFile(io, .{ .sub_path = "model/artifacts/model.gguf", .data = "inside" });
    try tmp.dir.writeFile(io, .{ .sub_path = "outside.gguf", .data = "outside" });
    try tmp.dir.symLink(io, "../outside.gguf", "model/escape.gguf", .{});
    try tmp.dir.symLink(io, "artifacts/model.gguf", "model/alias.gguf", .{});

    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "model" });
    defer allocator.free(model_dir);
    try std.testing.expectError(
        error.InvalidModelArtifactPath,
        resolveBundlePath(allocator, null, model_dir, "../outside.gguf"),
    );
    const outside_relative = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "outside.gguf" });
    defer allocator.free(outside_relative);
    const outside_path = try Dir.cwd().realPathFileAlloc(io, outside_relative, allocator);
    defer allocator.free(outside_path);
    try std.testing.expectError(
        error.InvalidModelArtifactPath,
        resolveBundlePath(allocator, null, model_dir, outside_path),
    );
    try std.testing.expectError(
        error.ModelArtifactOutsideRoot,
        resolveBundlePath(allocator, null, model_dir, "escape.gguf"),
    );
    const resolved = try resolveBundlePath(allocator, null, model_dir, "alias.gguf");
    defer allocator.free(resolved);
    try std.testing.expect(std.mem.endsWith(u8, resolved, "model/alias.gguf"));
    const physical = try Dir.cwd().realPathFileAlloc(io, resolved, allocator);
    defer allocator.free(physical);
    try std.testing.expect(std.mem.endsWith(u8, physical, "model/artifacts/model.gguf"));
}

test "managed receipt is authoritative for gguf discovery" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.createDirPath(io, "artifacts/current");
    try tmp.dir.writeFile(io, .{ .sub_path = "artifacts/current/z-decoder.gguf", .data = "managed-decoder" });
    try tmp.dir.writeFile(io, .{ .sub_path = "artifacts/current/mmproj-z-Q8_0.gguf", .data = "managed-projector" });
    // These shallower, lexically earlier files would win an unrestricted
    // directory scan but are not part of the committed publication.
    try tmp.dir.writeFile(io, .{ .sub_path = "a-decoder.gguf", .data = "stale" });
    try tmp.dir.writeFile(io, .{ .sub_path = "mmproj-a-Q8_0.gguf", .data = "stale" });
    try tmp.dir.writeFile(io, .{
        .sub_path = managed_receipt.complete_filename,
        .data =
        \\{"version":1,"artifacts":[{"path":"artifacts/current/z-decoder.gguf","size":15},{"path":"artifacts/current/mmproj-z-Q8_0.gguf","size":17}]}
        ,
    });

    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer allocator.free(model_dir);

    var discovered = try discoverGgufPaths(allocator, model_dir);
    defer discovered.deinit(allocator);
    try std.testing.expect(discovered.decoder != null);
    try std.testing.expect(discovered.projector != null);
    try std.testing.expect(std.mem.endsWith(u8, discovered.decoder.?, "artifacts/current/z-decoder.gguf"));
    try std.testing.expect(std.mem.endsWith(u8, discovered.projector.?, "artifacts/current/mmproj-z-Q8_0.gguf"));
}

test "managed manifest loading ignores unreceipted metadata and payloads" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.createDirPath(io, "artifacts/current");
    try tmp.dir.createDirPath(io, "onnx");
    try tmp.dir.writeFile(io, .{ .sub_path = "artifacts/current/z-decoder.gguf", .data = "managed-decoder" });
    try tmp.dir.writeFile(io, .{ .sub_path = "onnx/model.onnx", .data = "managed-onnx" });
    try tmp.dir.writeFile(io, .{ .sub_path = "model.onnx", .data = "stale-onnx" });
    try tmp.dir.writeFile(io, .{ .sub_path = "config.json", .data = "{\"hidden_size\":1234}" });
    try tmp.dir.writeFile(io, .{ .sub_path = "antfly_inference_bundle.json", .data = "{\"family\":\"clipclap_gguf_bundle/v1\",\"clip\":\"stale.gguf\",\"clap\":\"stale-clap.gguf\"}" });
    try tmp.dir.writeFile(io, .{
        .sub_path = managed_receipt.complete_filename,
        .data =
        \\{"version":1,"artifacts":[{"path":"artifacts/current/z-decoder.gguf","size":15},{"path":"onnx/model.onnx","size":12}]}
        ,
    });

    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer allocator.free(model_dir);
    var manifest = try loadFromDir(allocator, model_dir);
    defer manifest.deinit();

    try std.testing.expectEqual(@as(u32, 768), manifest.hidden_size);
    try std.testing.expect(manifest.gguf_path != null);
    try std.testing.expect(std.mem.endsWith(u8, manifest.gguf_path.?, "artifacts/current/z-decoder.gguf"));
    try std.testing.expect(manifest.onnx_path != null);
    try std.testing.expect(std.mem.endsWith(u8, manifest.onnx_path.?, "onnx/model.onnx"));
    try std.testing.expectEqualStrings("", manifest.inference_bundle_family);
}

test "managed bundle metadata cannot reference unreceipted artifacts" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    const bundle_json = "{\"family\":\"clipclap_gguf_bundle/v1\",\"clip\":\"stale.gguf\",\"clap\":\"stale-clap.gguf\"}";

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "model.gguf", .data = "decoder" });
    try tmp.dir.writeFile(io, .{ .sub_path = "antfly_inference_bundle.json", .data = bundle_json });
    const receipt_json = try std.fmt.allocPrint(
        allocator,
        "{{\"version\":1,\"artifacts\":[{{\"path\":\"model.gguf\",\"size\":7}},{{\"path\":\"antfly_inference_bundle.json\",\"size\":{d}}}]}}",
        .{bundle_json.len},
    );
    defer allocator.free(receipt_json);
    try tmp.dir.writeFile(io, .{ .sub_path = managed_receipt.complete_filename, .data = receipt_json });

    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer allocator.free(model_dir);
    try std.testing.expectError(error.ModelArtifactNotPublished, loadFromDir(allocator, model_dir));
    try std.testing.expectEqual(@as(?ModelManifest, null), try loadListingCandidateFromDir(allocator, model_dir));
}

test "managed explicit bundles retain their receipted artifact route" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    const bundle_json = "{\"family\":\"clipclap_gguf_bundle/v1\",\"clip\":\"clip.gguf\",\"clap\":\"clap.gguf\"}";

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "clip.gguf", .data = "clip" });
    try tmp.dir.writeFile(io, .{ .sub_path = "clap.gguf", .data = "clap" });
    try tmp.dir.writeFile(io, .{ .sub_path = "antfly_inference_bundle.json", .data = bundle_json });
    const receipt_json = try std.fmt.allocPrint(
        allocator,
        "{{\"version\":1,\"artifacts\":[{{\"path\":\"clip.gguf\",\"size\":4}},{{\"path\":\"clap.gguf\",\"size\":4}},{{\"path\":\"antfly_inference_bundle.json\",\"size\":{d}}}]}}",
        .{bundle_json.len},
    );
    defer allocator.free(receipt_json);
    try tmp.dir.writeFile(io, .{ .sub_path = managed_receipt.complete_filename, .data = receipt_json });

    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer allocator.free(model_dir);
    var manifest = try loadFromDir(allocator, model_dir);
    defer manifest.deinit();
    try std.testing.expect(manifest.isClipclapGgufBundle());
    try std.testing.expect(std.mem.endsWith(u8, manifest.gguf_path.?, "clip.gguf"));
    try std.testing.expect(std.mem.endsWith(u8, manifest.audio_model_path.?, "clap.gguf"));
}

test "private staging manifests load only through the validated plan API" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "model.gguf", .data = "decoder" });
    try tmp.dir.writeFile(io, .{ .sub_path = "config.json", .data = "{\"hidden_size\":42}" });
    try tmp.dir.writeFile(io, .{
        .sub_path = managed_receipt.in_progress_filename,
        .data = "{\"version\":1,\"state\":\"in_progress\"}",
    });
    try tmp.dir.writeFile(io, .{
        .sub_path = managed_receipt.plan_filename,
        .data = "{\"version\":1,\"artifacts\":[{\"path\":\"model.gguf\",\"size\":7},{\"path\":\"config.json\",\"size\":18}]}",
    });

    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer allocator.free(model_dir);
    try std.testing.expectError(error.IncompleteManagedDownload, loadFromDir(allocator, model_dir));
    var manifest = try loadFromManagedPlanDir(allocator, model_dir);
    defer manifest.deinit();
    try std.testing.expectEqual(@as(u32, 42), manifest.hidden_size);
    try std.testing.expect(manifest.gguf_path != null);
}

test "direct gguf paths honor the nearest managed publication receipt" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDirPath(io, "model/aliases");
    try tmp.dir.createDirPath(io, "model/artifacts");
    try tmp.dir.writeFile(io, .{ .sub_path = "model/artifacts/published.gguf", .data = "published" });
    try tmp.dir.writeFile(io, .{ .sub_path = "model/artifacts/stale.gguf", .data = "stale" });
    try tmp.dir.symLink(io, "../artifacts/published.gguf", "model/aliases/published.gguf", .{});
    try tmp.dir.writeFile(io, .{
        .sub_path = "model/.antfly-download-complete.json",
        .data = "{\"version\":1,\"artifacts\":[{\"path\":\"artifacts/published.gguf\",\"size\":9}]}",
    });

    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "model" });
    defer allocator.free(model_dir);
    const published_path = try std.fs.path.join(allocator, &.{ model_dir, "artifacts", "published.gguf" });
    defer allocator.free(published_path);
    const stale_path = try std.fs.path.join(allocator, &.{ model_dir, "artifacts", "stale.gguf" });
    defer allocator.free(stale_path);
    const alias_path = try std.fs.path.join(allocator, &.{ model_dir, "aliases", "published.gguf" });
    defer allocator.free(alias_path);

    var manifest = try loadFromDir(allocator, published_path);
    defer manifest.deinit();
    try std.testing.expect(manifest.gguf_path != null);
    try std.testing.expectError(error.ModelArtifactNotPublished, loadFromDir(allocator, stale_path));
    try std.testing.expectError(error.ModelArtifactNotPublished, loadListingFromDir(allocator, stale_path));
    try std.testing.expectError(error.ModelArtifactNotPublished, loadFromDir(allocator, alias_path));
    try std.testing.expectError(error.ModelArtifactNotPublished, loadListingFromDir(allocator, alias_path));

    try tmp.dir.writeFile(io, .{
        .sub_path = "model/.antfly-download-complete.json",
        .data = "{\"version\":1,\"artifacts\":[{\"path\":\"artifacts/published.gguf\",\"size\":9},{\"path\":\"aliases/published.gguf\",\"size\":9}]}",
    });
    var alias_manifest = try loadFromDir(allocator, alias_path);
    defer alias_manifest.deinit();
    try std.testing.expect(alias_manifest.gguf_path != null);

    try tmp.dir.writeFile(io, .{
        .sub_path = "model/.antfly-download-in-progress",
        .data = "{\"version\":1,\"state\":\"in_progress\"}",
    });
    try std.testing.expectError(error.IncompleteManagedDownload, loadFromDir(allocator, published_path));
    try std.testing.expectError(error.IncompleteManagedDownload, loadListingFromDir(allocator, published_path));
}

test "direct unmanaged gguf paths must resolve to regular files" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const missing_path = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "missing.gguf" });
    defer allocator.free(missing_path);
    try std.testing.expectError(error.FileNotFound, loadFromDir(allocator, missing_path));
    try std.testing.expectError(error.FileNotFound, loadListingFromDir(allocator, missing_path));

    try tmp.dir.createDir(io, "directory.gguf", .default_dir);
    const directory_path = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "directory.gguf" });
    defer allocator.free(directory_path);
    try std.testing.expectError(error.InvalidModelArtifactKind, loadFromDir(allocator, directory_path));
    try std.testing.expectError(error.InvalidModelArtifactKind, loadListingFromDir(allocator, directory_path));
}

test "direct managed gguf loading cleans up every allocation failure" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.createDirPath(io, "model/artifacts");
    try tmp.dir.writeFile(io, .{ .sub_path = "model/artifacts/model.gguf", .data = "published" });
    try tmp.dir.writeFile(io, .{
        .sub_path = "model/.antfly-download-complete.json",
        .data = "{\"version\":1,\"artifacts\":[{\"path\":\"artifacts/model.gguf\",\"size\":9}]}",
    });
    const model_path = try std.fs.path.join(allocator, &.{
        ".zig-cache",
        "tmp",
        tmp.sub_path[0..],
        "model",
        "artifacts",
        "model.gguf",
    });
    defer allocator.free(model_path);

    const Runner = struct {
        fn run(alloc: std.mem.Allocator, path: []const u8) !void {
            var manifest = try loadFromDir(alloc, path);
            defer manifest.deinit();
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(allocator, Runner.run, .{model_path});
}

test "gguf discovery resolves unknown filesystem entry kinds" {
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.createDirPath(io, "nested");
    try tmp.dir.writeFile(io, .{ .sub_path = "model.gguf", .data = "model" });

    const file_entry: Dir.Walker.Entry = .{
        .dir = tmp.dir,
        .basename = "model.gguf",
        .path = "model.gguf",
        .kind = .unknown,
    };
    const directory_entry: Dir.Walker.Entry = .{
        .dir = tmp.dir,
        .basename = "nested",
        .path = "nested",
        .kind = .unknown,
    };
    try std.testing.expectEqual(std.Io.File.Kind.file, (try resolvedWalkerEntryKind(io, file_entry)).?);
    try std.testing.expectEqual(std.Io.File.Kind.directory, (try resolvedWalkerEntryKind(io, directory_entry)).?);

    const vanished_entry: Dir.Walker.Entry = .{
        .dir = tmp.dir,
        .basename = "vanished.gguf",
        .path = "vanished.gguf",
        .kind = .unknown,
    };
    try std.testing.expectEqual(@as(?std.Io.File.Kind, null), try resolvedWalkerEntryKind(io, vanished_entry));
}

test "manifest gguf discovery skips hidden artifact trees" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.createDirPath(io, ".stale");
    try tmp.dir.writeFile(io, .{ .sub_path = ".stale/mmproj-gemma-4-e2b-it-Q8_0.gguf", .data = "stale" });
    try tmp.dir.writeFile(io, .{ .sub_path = "mmproj-gemma-4-e2b-it-BF16.gguf", .data = "active" });

    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer allocator.free(model_dir);

    const projector = try findFirstGgufInDir(allocator, model_dir, true) orelse return error.TestExpectedProjectorGguf;
    defer allocator.free(projector);
    try std.testing.expect(std.mem.endsWith(u8, projector, "mmproj-gemma-4-e2b-it-BF16.gguf"));
}

test "manifest gguf discovery handles google gemma4 e4b qat layout" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "gemma-4-E4B-it-mmproj.gguf", .data = "projector" });
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "gemma-4-E4B_q4_0-it.gguf", .data = "decoder" });

    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer allocator.free(model_dir);

    const decoder = try findFirstGgufInDir(allocator, model_dir, false) orelse return error.TestExpectedDecoderGguf;
    defer allocator.free(decoder);
    const projector = try findFirstGgufInDir(allocator, model_dir, true) orelse return error.TestExpectedProjectorGguf;
    defer allocator.free(projector);

    try std.testing.expect(std.mem.endsWith(u8, decoder, "gemma-4-E4B_q4_0-it.gguf"));
    try std.testing.expect(std.mem.endsWith(u8, projector, "gemma-4-E4B-it-mmproj.gguf"));
}

test "manifest does not treat projector-only gguf as decoder weights" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "mmproj.gguf", .data = "projector" });

    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer allocator.free(model_dir);

    var manifest = try loadFromDir(allocator, model_dir);
    defer manifest.deinit();

    try std.testing.expect(manifest.gguf_path == null);
    try std.testing.expect(manifest.gguf_projector_path != null);
    try std.testing.expect(std.mem.endsWith(u8, manifest.gguf_projector_path.?, "mmproj.gguf"));
}

test "manifest does not treat trailing mmproj gguf as decoder weights" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "gemma-4-E4B-it-mmproj.gguf", .data = "projector" });

    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer allocator.free(model_dir);

    var manifest = try loadFromDir(allocator, model_dir);
    defer manifest.deinit();

    try std.testing.expect(manifest.gguf_path == null);
    try std.testing.expect(manifest.gguf_projector_path != null);
    try std.testing.expect(std.mem.endsWith(u8, manifest.gguf_projector_path.?, "gemma-4-E4B-it-mmproj.gguf"));
}

test "listing manifest detects gguf assets without gguf metadata parse" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.writeFile(io, .{
        .sub_path = "model_manifest.json",
        .data =
        \\{"type":"generator","tasks":["generate"],"inputs":["text","image"]}
        ,
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "gemma-4-e2b-it-Q8_0.gguf", .data = "" });
    try tmp.dir.writeFile(io, .{ .sub_path = "mmproj-gemma-4-e2b-it-bf16.gguf", .data = "" });

    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer allocator.free(model_dir);

    var manifest = try loadListingFromDir(allocator, model_dir);
    defer manifest.deinit();

    try std.testing.expectEqual(ModelType.generator, manifest.model_type);
    try std.testing.expect(manifest.hasTask("generate"));
    try std.testing.expect(manifest.hasInput("image"));
    try std.testing.expect(manifest.gguf_path != null);
    try std.testing.expect(manifest.gguf_projector_path != null);
}

test "listing manifest separates google gemma4 e4b qat decoder and projector" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.writeFile(io, .{
        .sub_path = "model_manifest.json",
        .data =
        \\{"type":"generator","tasks":["generate"],"inputs":["text","image","audio"]}
        ,
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "gemma-4-E4B-it-mmproj.gguf", .data = "" });
    try tmp.dir.writeFile(io, .{ .sub_path = "gemma-4-E4B_q4_0-it.gguf", .data = "" });

    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer allocator.free(model_dir);

    var manifest = try loadListingFromDir(allocator, model_dir);
    defer manifest.deinit();

    try std.testing.expectEqual(ModelType.generator, manifest.model_type);
    try std.testing.expect(manifest.hasTask("generate"));
    try std.testing.expect(manifest.hasInput("image"));
    try std.testing.expect(manifest.hasInput("audio"));
    try std.testing.expect(manifest.gguf_path != null);
    try std.testing.expect(manifest.gguf_projector_path != null);
    try std.testing.expect(std.mem.endsWith(u8, manifest.gguf_path.?, "gemma-4-E4B_q4_0-it.gguf"));
    try std.testing.expect(std.mem.endsWith(u8, manifest.gguf_projector_path.?, "gemma-4-E4B-it-mmproj.gguf"));
}

test "manifest treats gemma4 unified config as generator" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.writeFile(io, .{
        .sub_path = "config.json",
        .data =
        \\{"model_type":"gemma4_unified","text_config":{"model_type":"gemma4_unified_text"}}
        ,
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "gemma-4-12B-it-Q4_K_M.gguf", .data = "" });
    try tmp.dir.writeFile(io, .{ .sub_path = "mmproj-gemma-4-12B-it-bf16.gguf", .data = "" });

    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer allocator.free(model_dir);

    var manifest = try loadFromDir(allocator, model_dir);
    defer manifest.deinit();

    try std.testing.expectEqual(ModelType.generator, manifest.model_type);
    try std.testing.expectEqualStrings("gemma4_unified", manifest.config_model_arch);
    try std.testing.expect(manifest.gguf_path != null);
    try std.testing.expect(manifest.gguf_projector_path != null);
}

test "gemma4 tokenizer config preserves upstream chat template" {
    const allocator = std.testing.allocator;
    var manifest = ModelManifest{ .allocator = allocator };
    manifest.chat_template = try allocator.dupe(u8, "{%- macro format_parameters(properties, required) -%}{%- endmacro -%}");
    defer manifest.deinit();

    try parseTokenizerConfig(&manifest, allocator,
        \\{"sot_token":"<|turn>","bos_token":"<bos>","eos_token":"<eos>","pad_token":"<pad>","unk_token":"<unk>"}
    );

    try std.testing.expect(manifest.chat_template != null);
    try std.testing.expectEqualStrings("{%- macro format_parameters(properties, required) -%}{%- endmacro -%}", manifest.chat_template.?);
}

test "built-in gemma4 chat template renders explicit thinking modes" {
    var template = try jinja.Template.init(std.testing.allocator, gemma4_chat_template);
    defer template.deinit();

    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const messages = [_]jinja.ChatMessage{.{ .role = "user", .content = "hello" }};

    var default_context = try jinja.chatTemplateContext(arena, &messages, .{ .bos_token = "<bos>" });
    const default_prompt = try template.render(arena, &default_context);
    try std.testing.expectEqualStrings("<bos><|turn>user\nhello<turn|>\n<|turn>model\n", default_prompt);

    var enabled_context = try jinja.chatTemplateContext(arena, &messages, .{
        .bos_token = "<bos>",
        .enable_thinking = true,
    });
    const enabled_prompt = try template.render(arena, &enabled_context);
    try std.testing.expectEqualStrings("<bos><|turn>system\n<|think|>\n<turn|>\n<|turn>user\nhello<turn|>\n<|turn>model\n", enabled_prompt);

    var disabled_context = try jinja.chatTemplateContext(arena, &messages, .{
        .bos_token = "<bos>",
        .enable_thinking = false,
    });
    const disabled_prompt = try template.render(arena, &disabled_context);
    try std.testing.expectEqualStrings(default_prompt, disabled_prompt);
}

test "manifest infers huggingface tokenizer from gguf gpt2 metadata" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const gguf_bytes = try buildTestGgufWithGpt2Tokenizer(allocator);
    defer allocator.free(gguf_bytes);
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "ggml-model-i2_s.gguf", .data = gguf_bytes });

    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer allocator.free(model_dir);

    var manifest = try loadFromDir(allocator, model_dir);
    defer manifest.deinit();

    try std.testing.expect(manifest.gguf_path != null);
    try std.testing.expectEqual(TokenizerType.huggingface, manifest.tokenizer_type.?);
    try std.testing.expectEqualStrings("<|begin_of_text|>", manifest.bos_token);
    try std.testing.expectEqualStrings("<|end_of_text|>", manifest.eos_token);
}

test "manifest prefers huggingface tokenizer from gemma4 gguf bpe metadata" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const gguf_bytes = try buildTestGgufWithGemma4Tokenizer(allocator, "gemma4");
    defer allocator.free(gguf_bytes);
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "gemma4-q4_0.gguf", .data = gguf_bytes });

    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer allocator.free(model_dir);

    var manifest = try loadFromDir(allocator, model_dir);
    defer manifest.deinit();

    try std.testing.expect(manifest.gguf_path != null);
    try std.testing.expectEqualStrings("gemma4", manifest.config_model_arch);
    try std.testing.expectEqual(ModelType.generator, manifest.model_type);
    try std.testing.expectEqual(TokenizerType.huggingface, manifest.tokenizer_type.?);
    try std.testing.expectEqualStrings("<bos>", manifest.bos_token);
    try std.testing.expectEqualStrings("<eos>", manifest.eos_token);
}

test "manifest applies BERT and T5 tokenizer metadata from GGUF" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const gguf_bytes = try buildTestGgufWithBertT5Tokenizer(allocator);
    defer allocator.free(gguf_bytes);
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "bge-m3-q4_k_m.gguf", .data = gguf_bytes });

    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer allocator.free(model_dir);

    var manifest = try loadFromDir(allocator, model_dir);
    defer manifest.deinit();

    try std.testing.expectEqual(TokenizerType.huggingface, manifest.tokenizer_type.?);
    try std.testing.expectEqual(PoolingStrategy.cls, manifest.pooling);
    try std.testing.expectEqual(@as(u32, 1024), manifest.hidden_size);
    try std.testing.expectEqual(@as(u32, 4096), manifest.intermediate_size);
    try std.testing.expectEqual(@as(u32, 8192), manifest.max_position_embeddings);
    try std.testing.expectEqual(@as(u32, 24), manifest.num_hidden_layers);
    try std.testing.expectEqual(@as(u32, 16), manifest.num_attention_heads);
    try std.testing.expectEqual(bert.ModelType.roberta, manifest.bert_model_type);
}

test "qwen3 embedding GGUF metadata configures last pooling and full context" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const gguf_bytes = try buildTestGgufWithQwen3Pooling(allocator, 3);
    defer allocator.free(gguf_bytes);
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "qwen3-embedding-q8_0.gguf", .data = gguf_bytes });

    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer allocator.free(model_dir);

    var manifest = try loadFromDir(allocator, model_dir);
    defer manifest.deinit();

    try std.testing.expectEqual(PoolingStrategy.last, manifest.pooling);
    try std.testing.expectEqualStrings("qwen3", manifest.config_model_arch);
    try std.testing.expectEqual(ModelType.embedder, manifest.model_type);
    try std.testing.expectEqual(EmbeddingStyle.qwen3_embedding, manifest.embedding_style);
    try std.testing.expectEqual(@as(u32, 1024), manifest.hidden_size);
    try std.testing.expectEqual(@as(u32, 3072), manifest.intermediate_size);
    try std.testing.expectEqual(@as(u32, 28), manifest.num_hidden_layers);
    try std.testing.expectEqual(@as(u32, 16), manifest.num_attention_heads);
    try std.testing.expect(manifest.normalize);
    // qwen3.context_length must reach maxTextSequenceLength(); the BERT-era
    // 512 default would silently truncate long embedding inputs.
    try std.testing.expectEqual(@as(u32, 32768), manifest.max_position_embeddings);
    try std.testing.expectEqual(@as(usize, 32768), manifest.maxTextSequenceLength());
}

test "model manifest execution fields override qwen GGUF metadata" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const gguf_bytes = try buildTestGgufWithQwen3Pooling(allocator, 3);
    defer allocator.free(gguf_bytes);
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "qwen3-embedding-q8_0.gguf", .data = gguf_bytes });
    try tmp.dir.writeFile(std.testing.io, .{
        .sub_path = "model_manifest.json",
        .data =
        \\{"type":"embedder","pooling":"mean","normalize":false,"embedding_style":"none"}
        ,
    });

    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer allocator.free(model_dir);

    var manifest = try loadFromDir(allocator, model_dir);
    defer manifest.deinit();

    try std.testing.expectEqual(ModelType.embedder, manifest.model_type);
    try std.testing.expectEqual(ModelTypeOrigin.manifest, manifest.model_type_origin);
    try std.testing.expectEqual(PoolingStrategy.mean, manifest.pooling);
    try std.testing.expect(!manifest.normalize);
    try std.testing.expectEqual(EmbeddingStyle.none, manifest.embedding_style);
    try std.testing.expectEqual(@as(u32, 32768), manifest.max_position_embeddings);
}

test "qwen3 rank pooling GGUF metadata configures generative reranking" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const gguf_bytes = try buildTestGgufWithQwen3Pooling(allocator, 4);
    defer allocator.free(gguf_bytes);
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "qwen3-reranker-q8_0.gguf", .data = gguf_bytes });

    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer allocator.free(model_dir);
    var manifest = try loadFromDir(allocator, model_dir);
    defer manifest.deinit();

    try std.testing.expectEqualStrings("qwen3", manifest.config_model_arch);
    try std.testing.expectEqual(ModelType.reranker, manifest.model_type);
    try std.testing.expectEqual(ModelTypeOrigin.config, manifest.model_type_origin);
    try std.testing.expect(manifest.isQwen3TextReranker());
}

test "qwen3 rank pooling preserves an explicit model manifest serving role" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const gguf_bytes = try buildTestGgufWithQwen3Pooling(allocator, 4);
    defer allocator.free(gguf_bytes);
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "qwen3-reranker-q8_0.gguf", .data = gguf_bytes });
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "model_manifest.json", .data = "{\"type\":\"generator\"}" });
    const model_dir = try tmp.dir.realPathFileAlloc(std.testing.io, ".", allocator);
    defer allocator.free(model_dir);
    var manifest = try loadFromDir(allocator, model_dir);
    defer manifest.deinit();
    try std.testing.expectEqual(ModelType.generator, manifest.model_type);
    try std.testing.expectEqual(ModelTypeOrigin.manifest, manifest.model_type_origin);
    try std.testing.expect(!manifest.isQwen3TextReranker());
}

test "colocated GGUF does not overwrite selected safetensors BERT config" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const config_json =
        \\{"model_type":"xlm-roberta","hidden_size":777,"intermediate_size":1554,"max_position_embeddings":8194,"num_hidden_layers":7,"num_attention_heads":7,"vocab_size":250002,"type_vocab_size":1,"pad_token_id":1}
    ;
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "config.json", .data = config_json });
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "model.safetensors", .data = "" });
    const gguf_bytes = try buildTestGgufWithBertT5Tokenizer(allocator);
    defer allocator.free(gguf_bytes);
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "quantized.gguf", .data = gguf_bytes });

    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer allocator.free(model_dir);
    var manifest = try loadFromDir(allocator, model_dir);
    defer manifest.deinit();

    try std.testing.expectEqual(NativeWeightArtifactKind.safetensors, manifest.nativeWeightArtifactKind().?);
    try std.testing.expectEqual(@as(u32, 777), manifest.hidden_size);
    try std.testing.expectEqual(@as(u32, 1554), manifest.intermediate_size);
    try std.testing.expectEqual(@as(u32, 8194), manifest.max_position_embeddings);
    try std.testing.expectEqual(@as(u32, 7), manifest.num_hidden_layers);
    try std.testing.expectEqual(@as(u32, 7), manifest.num_attention_heads);
    try std.testing.expectEqual(@as(u32, 250002), manifest.bert_vocab_size);
    try std.testing.expectEqual(@as(u32, 1), manifest.bert_type_vocab_size);
    try std.testing.expectEqual(bert.ModelType.roberta, manifest.bert_model_type);
    try std.testing.expectEqual(PoolingStrategy.mean, manifest.pooling);
}

fn buildTestGgufWithGpt2Tokenizer(allocator: std.mem.Allocator) ![]u8 {
    var data = std.ArrayListUnmanaged(u8).empty;
    defer data.deinit(allocator);

    try data.appendSlice(allocator, gguf_format.magic);
    try appendTestLe(u32, allocator, &data, 3);
    try appendTestLe(u64, allocator, &data, 0);
    try appendTestLe(u64, allocator, &data, 8);

    try appendTestMetadataString(allocator, &data, "general.architecture", "bitnet-b1.58");
    try appendTestMetadataString(allocator, &data, "tokenizer.ggml.model", "gpt2");
    try appendTestMetadataStringArray(allocator, &data, "tokenizer.ggml.tokens", &.{
        "<|begin_of_text|>",
        "hello",
        "<|end_of_text|>",
    });
    try appendTestMetadataStringArray(allocator, &data, "tokenizer.ggml.merges", &.{});
    try appendTestMetadataI32Array(allocator, &data, "tokenizer.ggml.token_type", &.{ 3, 1, 3 });
    try appendTestMetadataU32(allocator, &data, "tokenizer.ggml.bos_token_id", 0);
    try appendTestMetadataU32(allocator, &data, "tokenizer.ggml.eos_token_id", 2);
    try appendTestMetadataBool(allocator, &data, "tokenizer.ggml.add_bos_token", true);

    return data.toOwnedSlice(allocator);
}

fn buildTestGgufWithGemma4Tokenizer(allocator: std.mem.Allocator, architecture: []const u8) ![]u8 {
    var data = std.ArrayListUnmanaged(u8).empty;
    defer data.deinit(allocator);

    try data.appendSlice(allocator, gguf_format.magic);
    try appendTestLe(u32, allocator, &data, 3);
    try appendTestLe(u64, allocator, &data, 0);
    try appendTestLe(u64, allocator, &data, 11);

    try appendTestMetadataString(allocator, &data, "general.architecture", architecture);
    try appendTestMetadataString(allocator, &data, "tokenizer.ggml.model", "gemma4");
    try appendTestMetadataStringArray(allocator, &data, "tokenizer.ggml.tokens", &.{
        "<pad>",
        "<eos>",
        "<bos>",
        "<unk>",
        "hello",
        "▁world",
        "<|turn>",
    });
    try appendTestMetadataStringArray(allocator, &data, "tokenizer.ggml.merges", &.{});
    try appendTestMetadataF32Array(allocator, &data, "tokenizer.ggml.scores", &.{ 0, 0, 0, 0, 0, 0, 0 });
    try appendTestMetadataI32Array(allocator, &data, "tokenizer.ggml.token_type", &.{ 3, 3, 3, 2, 1, 1, 3 });
    try appendTestMetadataU32(allocator, &data, "tokenizer.ggml.bos_token_id", 2);
    try appendTestMetadataU32(allocator, &data, "tokenizer.ggml.eos_token_id", 1);
    try appendTestMetadataU32(allocator, &data, "tokenizer.ggml.padding_token_id", 0);
    try appendTestMetadataU32(allocator, &data, "tokenizer.ggml.unknown_token_id", 3);
    try appendTestMetadataBool(allocator, &data, "tokenizer.ggml.add_bos_token", true);

    return data.toOwnedSlice(allocator);
}

test "listing recognizes Gemma 4 GGUF generators from a header prefix" {
    const allocator = std.testing.allocator;
    const gguf = try buildTestGgufWithGemma4Tokenizer(allocator, "gemma4");
    defer allocator.free(gguf);
    try std.testing.expectEqualStrings("gemma4", gguf_format.readArchitectureFromPrefix(gguf).?);
    try std.testing.expect(gguf_format.readArchitectureFromPrefix(gguf[0..12]) == null);
    try std.testing.expect(gguf_format.readArchitectureFromPrefix("not a gguf file at all!") == null);

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "model.gguf", .data = gguf });
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "mmproj-model.gguf", .data = gguf });
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "model_manifest.json", .data = "{\"type\":\"generator\",\"inputs\":[\"text\",\"image\"]}" });
    const dir = try tmp.dir.realPathFileAlloc(std.testing.io, ".", allocator);
    defer allocator.free(dir);
    var manifest = try loadListingFromDir(allocator, dir);
    defer manifest.deinit();
    try std.testing.expect(manifest.gguf_projector_path != null);
    try std.testing.expect(manifest.gguf_generator_gemma4);
}

test "DiffusionGemma GGUF discovery and execution infer the generator role without sidecars" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const gguf = try buildTestGgufWithGemma4Tokenizer(a, "diffusion-gemma");
    defer a.free(gguf);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "model.gguf", .data = gguf });
    const dir = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir);
    const file = try tmp.dir.realPathFileAlloc(io, "model.gguf", a);
    defer a.free(file);

    for ([_][]const u8{ dir, file }) |path| {
        inline for (.{ loadListingFromDir, loadFromDir }) |load| {
            var manifest = try load(a, path);
            defer manifest.deinit();
            try std.testing.expect(manifest.isDiffusionGemmaGguf());
            try std.testing.expectEqual(ModelType.generator, manifest.model_type);
        }
    }
}

test "listing recognizes Gemma 4 architecture after large unrelated GGUF metadata" {
    const a = std.testing.allocator;
    var data: std.ArrayListUnmanaged(u8) = .empty;
    defer data.deinit(a);
    try data.appendSlice(a, gguf_format.magic);
    try appendTestLe(u32, a, &data, 3);
    try appendTestLe(u64, a, &data, 0);
    try appendTestLe(u64, a, &data, 2);
    const description = try a.alloc(u8, 70 * 1024);
    defer a.free(description);
    @memset(description, 'x');
    try appendTestMetadataString(a, &data, "general.description", description);
    try appendTestMetadataString(a, &data, "general.architecture", "gemma4");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "model.gguf", .data = data.items });
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "mmproj-model.gguf", .data = data.items });
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "model_manifest.json", .data = "{\"type\":\"generator\",\"inputs\":[\"text\",\"image\"]}" });
    const dir = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(dir);
    var manifest = try loadListingFromDir(a, dir);
    defer manifest.deinit();
    try std.testing.expect(manifest.gguf_generator_gemma4);
}

fn buildTestGgufWithBertT5Tokenizer(allocator: std.mem.Allocator) ![]u8 {
    var data = std.ArrayListUnmanaged(u8).empty;
    defer data.deinit(allocator);

    try data.appendSlice(allocator, gguf_format.magic);
    try appendTestLe(u32, allocator, &data, 3);
    try appendTestLe(u64, allocator, &data, 0);
    try appendTestLe(u64, allocator, &data, 16);

    try appendTestMetadataString(allocator, &data, "general.architecture", "bert");
    try appendTestMetadataU32(allocator, &data, "bert.block_count", 24);
    try appendTestMetadataU32(allocator, &data, "bert.context_length", 8192);
    try appendTestMetadataU32(allocator, &data, "bert.embedding_length", 1024);
    try appendTestMetadataU32(allocator, &data, "bert.feed_forward_length", 4096);
    try appendTestMetadataU32(allocator, &data, "bert.attention.head_count", 16);
    try appendTestMetadataF32(allocator, &data, "bert.attention.layer_norm_epsilon", 1e-5);
    try appendTestMetadataU32(allocator, &data, "bert.pooling_type", 2);
    try appendTestMetadataString(allocator, &data, "tokenizer.ggml.model", "t5");
    try appendTestMetadataStringArray(allocator, &data, "tokenizer.ggml.tokens", &.{ "<s>", "<pad>", "</s>", "<unk>", "\u{2581}hello" });
    try appendTestMetadataF32Array(allocator, &data, "tokenizer.ggml.scores", &.{ 0, 0, 0, 0, -1 });
    try appendTestMetadataI32Array(allocator, &data, "tokenizer.ggml.token_type", &.{ 3, 3, 3, 2, 1 });
    try appendTestMetadataU32(allocator, &data, "tokenizer.ggml.bos_token_id", 0);
    try appendTestMetadataU32(allocator, &data, "tokenizer.ggml.eos_token_id", 2);
    try appendTestMetadataU32(allocator, &data, "tokenizer.ggml.padding_token_id", 1);
    try appendTestMetadataU32(allocator, &data, "tokenizer.ggml.unknown_token_id", 3);

    return data.toOwnedSlice(allocator);
}

fn buildTestGgufWithQwen3Pooling(allocator: std.mem.Allocator, pooling_type: u32) ![]u8 {
    var data = std.ArrayListUnmanaged(u8).empty;
    defer data.deinit(allocator);

    try data.appendSlice(allocator, gguf_format.magic);
    try appendTestLe(u32, allocator, &data, 3);
    try appendTestLe(u64, allocator, &data, 0);
    try appendTestLe(u64, allocator, &data, 13);

    try appendTestMetadataString(allocator, &data, "general.architecture", "qwen3");
    try appendTestMetadataU32(allocator, &data, "qwen3.embedding_length", 1024);
    try appendTestMetadataU32(allocator, &data, "qwen3.feed_forward_length", 3072);
    try appendTestMetadataU32(allocator, &data, "qwen3.block_count", 28);
    try appendTestMetadataU32(allocator, &data, "qwen3.attention.head_count", 16);
    try appendTestMetadataU32(allocator, &data, "qwen3.context_length", 32768);
    try appendTestMetadataU32(allocator, &data, "qwen3.pooling_type", pooling_type);
    try appendTestMetadataString(allocator, &data, "tokenizer.ggml.model", "gpt2");
    try appendTestMetadataStringArray(allocator, &data, "tokenizer.ggml.tokens", &.{
        "<|endoftext|>",
        "hello",
        "world",
    });
    try appendTestMetadataStringArray(allocator, &data, "tokenizer.ggml.merges", &.{});
    try appendTestMetadataI32Array(allocator, &data, "tokenizer.ggml.token_type", &.{ 3, 1, 1 });
    try appendTestMetadataU32(allocator, &data, "tokenizer.ggml.eos_token_id", 0);
    try appendTestMetadataBool(allocator, &data, "tokenizer.ggml.add_eos_token", true);

    return data.toOwnedSlice(allocator);
}

fn appendTestLe(comptime T: type, allocator: std.mem.Allocator, data: *std.ArrayListUnmanaged(u8), value: T) !void {
    const bytes = std.mem.asBytes(&std.mem.nativeToLittle(T, value));
    try data.appendSlice(allocator, bytes);
}

fn appendTestString(allocator: std.mem.Allocator, data: *std.ArrayListUnmanaged(u8), value: []const u8) !void {
    try appendTestLe(u64, allocator, data, value.len);
    try data.appendSlice(allocator, value);
}

fn appendTestMetadataString(allocator: std.mem.Allocator, data: *std.ArrayListUnmanaged(u8), key: []const u8, value: []const u8) !void {
    try appendTestString(allocator, data, key);
    try appendTestLe(u32, allocator, data, @backingInt(gguf_format.MetadataValueType.string));
    try appendTestString(allocator, data, value);
}

fn appendTestMetadataU32(allocator: std.mem.Allocator, data: *std.ArrayListUnmanaged(u8), key: []const u8, value: u32) !void {
    try appendTestString(allocator, data, key);
    try appendTestLe(u32, allocator, data, @backingInt(gguf_format.MetadataValueType.u32));
    try appendTestLe(u32, allocator, data, value);
}

fn appendTestMetadataBool(allocator: std.mem.Allocator, data: *std.ArrayListUnmanaged(u8), key: []const u8, value: bool) !void {
    try appendTestString(allocator, data, key);
    try appendTestLe(u32, allocator, data, @backingInt(gguf_format.MetadataValueType.bool_));
    try appendTestLe(u8, allocator, data, @intFromBool(value));
}

fn appendTestMetadataF32(allocator: std.mem.Allocator, data: *std.ArrayListUnmanaged(u8), key: []const u8, value: f32) !void {
    try appendTestString(allocator, data, key);
    try appendTestLe(u32, allocator, data, @backingInt(gguf_format.MetadataValueType.f32));
    try appendTestLe(u32, allocator, data, @bitCast(value));
}

fn appendTestMetadataStringArray(allocator: std.mem.Allocator, data: *std.ArrayListUnmanaged(u8), key: []const u8, values: []const []const u8) !void {
    try appendTestString(allocator, data, key);
    try appendTestLe(u32, allocator, data, @backingInt(gguf_format.MetadataValueType.array));
    try appendTestLe(u32, allocator, data, @backingInt(gguf_format.MetadataValueType.string));
    try appendTestLe(u64, allocator, data, values.len);
    for (values) |value| try appendTestString(allocator, data, value);
}

fn appendTestMetadataI32Array(allocator: std.mem.Allocator, data: *std.ArrayListUnmanaged(u8), key: []const u8, values: []const i32) !void {
    try appendTestString(allocator, data, key);
    try appendTestLe(u32, allocator, data, @backingInt(gguf_format.MetadataValueType.array));
    try appendTestLe(u32, allocator, data, @backingInt(gguf_format.MetadataValueType.i32));
    try appendTestLe(u64, allocator, data, values.len);
    for (values) |value| try appendTestLe(i32, allocator, data, value);
}

fn appendTestMetadataF32Array(allocator: std.mem.Allocator, data: *std.ArrayListUnmanaged(u8), key: []const u8, values: []const f32) !void {
    try appendTestString(allocator, data, key);
    try appendTestLe(u32, allocator, data, @backingInt(gguf_format.MetadataValueType.array));
    try appendTestLe(u32, allocator, data, @backingInt(gguf_format.MetadataValueType.f32));
    try appendTestLe(u64, allocator, data, values.len);
    for (values) |value| try appendTestLe(u32, allocator, data, @bitCast(value));
}

fn loadGlinerBoundaryTestFixture(allocator: std.mem.Allocator, name: []const u8) ![]u8 {
    for ([_][]const u8{ "", "pkg/inference/", "zig/pkg/inference/" }) |prefix| {
        const path = try std.fmt.allocPrint(allocator, "{s}testdata/gliner25/models/base/{s}", .{ prefix, name });
        defer allocator.free(path);
        return c_file.readFile(allocator, path) catch |err| switch (err) {
            error.FileNotFound => continue,
            else => return err,
        };
    }
    return error.FileNotFound;
}

test "gliner boundary manifest loading and listing preserve versioned architecture" {
    // Keep exhaustive failure coverage; allocation backtraces are opt-in.
    var allocator_state: std.heap.SafeAllocator = .init(std.heap.page_allocator, .{ .stack_trace_frames = 0 });
    defer std.debug.assert(allocator_state.deinit() == 0);
    const allocator = if (@import("antfly_platform").env.getenvBool("ANTFLY_TEST_ALLOCATOR_TRACES")) std.testing.allocator else allocator_state.allocator();
    const config = try loadGlinerBoundaryTestFixture(allocator, "config.json");
    defer allocator.free(config);
    const encoder = try loadGlinerBoundaryTestFixture(allocator, "encoder_config.json");
    defer allocator.free(encoder);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDirPath(std.testing.io, "encoder_config");
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "config.json", .data = config });
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "encoder_config/config.json", .data = encoder });
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "model_manifest.json", .data = "{\"type\":\"extractor\",\"tasks\":[\"extract\"],\"capabilities\":[\"extraction\",\"classification\",\"relations\"]}" });
    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer allocator.free(model_dir);
    const Check = struct {
        fn run(a: std.mem.Allocator, path: []const u8, listing: bool) !void {
            var manifest = if (listing) try loadListingFromDir(a, path) else try loadFromDir(a, path);
            defer manifest.deinit();
            try std.testing.expectEqual(gliner_boundary.Architecture.boundary, manifest.gliner_architecture);
            try std.testing.expectEqualStrings("gliner2.5", manifest.gliner_model_type);
            try std.testing.expectEqual(@as(u32, 128011), manifest.bert_vocab_size);
            try std.testing.expectEqual(@as(u32, 512), manifest.max_position_embeddings);
            try std.testing.expectEqual(@as(usize, 4096), manifest.maxTextSequenceLength());
            try std.testing.expect(!manifest.hasTask("extract"));
            try std.testing.expect(!manifest.hasCapability("extraction"));
            try std.testing.expectError(error.UnsupportedGlinerBoundaryRuntime, manifest.requireSupportedGlinerRuntime());
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(allocator, Check.run, .{ model_dir, false });
    try @import("antfly_platform").allocator.checkAllAllocationFailures(allocator, Check.run, .{ model_dir, true });
}

test "gliner boundary Transformers wrapper loads and lists as a boundary extractor" {
    const a = std.testing.allocator;
    const config = try loadGlinerBoundaryTestFixture(a, "config_transformers.json");
    defer a.free(config);
    const encoder = try loadGlinerBoundaryTestFixture(a, "encoder_config.json");
    defer a.free(encoder);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDirPath(std.testing.io, "encoder_config");
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "config.json", .data = config });
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "encoder_config/config.json", .data = encoder });
    const directory = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer a.free(directory);
    for ([_]bool{ false, true }) |listing| {
        var manifest = if (listing) try loadListingFromDir(a, directory) else try loadFromDir(a, directory);
        defer manifest.deinit();
        try std.testing.expectEqual(gliner_boundary.Architecture.boundary, manifest.gliner_architecture);
        try std.testing.expectEqual(ModelType.extractor, manifest.model_type);
        try std.testing.expectEqual(gliner_boundary.Backbone.base, manifest.gliner_boundary_config.?.backbone);
        // Metadata recognition alone never authorizes an extraction request.
        try std.testing.expect(!manifest.hasTask("extract"));
    }
}

test "gliner boundary manifests reject missing invalid and legacy conflicting metadata" {
    const allocator = std.testing.allocator;
    const config = try loadGlinerBoundaryTestFixture(allocator, "config.json");
    defer allocator.free(config);
    const encoder = try loadGlinerBoundaryTestFixture(allocator, "encoder_config.json");
    defer allocator.free(encoder);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer allocator.free(model_dir);
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "config.json", .data = config });
    try std.testing.expectError(error.MissingGlinerBoundaryEncoderConfig, loadFromDir(allocator, model_dir));
    try std.testing.expectError(error.MissingGlinerBoundaryEncoderConfig, loadListingFromDir(allocator, model_dir));
    try std.testing.expect((try loadListingCandidateFromDir(allocator, model_dir)) == null);
    try tmp.dir.createDirPath(std.testing.io, "encoder_config");
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "encoder_config/config.json", .data = encoder });

    const future = try std.mem.replaceOwned(u8, allocator, config, "\"architecture_version\": 1", "\"architecture_version\": 2");
    defer allocator.free(future);
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "config.json", .data = future });
    try std.testing.expectError(error.UnsupportedGlinerBoundaryVersion, loadFromDir(allocator, model_dir));
    try std.testing.expectError(error.UnsupportedGlinerBoundaryVersion, loadListingFromDir(allocator, model_dir));
    try std.testing.expect((try loadListingCandidateFromDir(allocator, model_dir)) == null);

    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "config.json", .data = config });
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "gliner_config.json", .data = "{\"model_type\":\"gliner2\",\"max_width\":12}" });
    try std.testing.expectError(error.UnsupportedGlinerBoundaryConfiguration, loadFromDir(allocator, model_dir));
    try std.testing.expectError(error.UnsupportedGlinerBoundaryConfiguration, loadListingFromDir(allocator, model_dir));
    try tmp.dir.deleteFile(std.testing.io, "gliner_config.json");
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "antfly_inference_bundle.json", .data = "{\"family\":\"gliner2_split_bundle/v1\",\"encoder\":\"model.gguf\",\"head\":\"gliner_head.gguf\"}" });
    try std.testing.expectError(error.UnsupportedGlinerBoundaryBundle, loadFromDir(allocator, model_dir));
    try std.testing.expectError(error.UnsupportedGlinerBoundaryBundle, loadListingFromDir(allocator, model_dir));
}

test "gliner boundary detection keeps legacy extractor manifest behavior" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "config.json", .data = "{\"model_type\":\"extractor\"}" });
    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer allocator.free(model_dir);
    var manifest = try loadFromDir(allocator, model_dir);
    defer manifest.deinit();
    try std.testing.expectEqual(gliner_boundary.Architecture.span, manifest.gliner_architecture);
    try std.testing.expect(manifest.gliner_boundary_config == null);
    try std.testing.expect(manifest.hasSupportedGlinerRuntime());
    try std.testing.expectEqual(@as(usize, 512), manifest.maxTextSequenceLength());
}

test "bundle contracts reject malformed known metadata but ignore unknown families atomically" {
    const allocator = std.testing.allocator;
    var manifest = ModelManifest{ .allocator = allocator };
    defer manifest.deinit();
    const invalid = [_][]const u8{
        "[]",                                                              "null",                                                      "{", "{}", "{\"family\":12}",
        "{\"family\":\"clipclap_gguf_bundle/v1\",\"clip\":\"clip.gguf\"}", "{\"family\":\"florence2_gguf_bundle/v1\",\"model\":false}",
    };
    for (invalid) |bytes| try std.testing.expectError(error.InvalidInferenceBundle, parseInferenceBundleJson(&manifest, allocator, ".", bytes));
    try std.testing.expectEqual(BundleParseResult.unsupported_family, try parseInferenceBundleJsonInternal(
        &manifest,
        allocator,
        null,
        ".",
        "{\"family\":\"future/v99\",\"model\":\"absent.gguf\"}",
    ));
    try std.testing.expectEqualStrings("", manifest.inference_bundle_family);
    try std.testing.expectEqual(ModelTypeOrigin.default, manifest.model_type_origin);
}

test "optional bundle variants preserve failures and clean up partially resolved pairs" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "clip.gguf", .data = "clip" });
    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer allocator.free(model_dir);
    const Check = struct {
        fn run(a: std.mem.Allocator, path: []const u8, complete: bool) !void {
            var man = ModelManifest{ .allocator = a };
            defer man.deinit();
            try parseInferenceVariantsJson(&man, a, path, "{\"family\":\"clipclap_variants/v1\",\"variants\":[{\"target\":\"gguf\",\"clip\":\"clip.gguf\",\"clap\":\"clap.gguf\"}]}");
            try std.testing.expectEqual(complete, man.isClipclapGgufBundle());
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(allocator, Check.run, .{ model_dir, false });
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "clap.gguf", .data = "clap" });
    try @import("antfly_platform").allocator.checkAllAllocationFailures(allocator, Check.run, .{ model_dir, true });
    var manifest = ModelManifest{ .allocator = allocator };
    defer manifest.deinit();
    try std.testing.expectError(error.InvalidInferenceBundle, parseInferenceVariantsJson(&manifest, allocator, model_dir, "{\"family\":\"clipclap_variants/v1\",\"variants\":[{\"target\":\"gguf\",\"clip\":\"clip.gguf\"}]}"));
    try std.testing.expectError(error.InvalidModelArtifactPath, parseInferenceVariantsJson(&manifest, allocator, model_dir, "{\"family\":\"clipclap_variants/v1\",\"variants\":[{\"target\":\"gguf\",\"clip\":\"../escape.gguf\",\"clap\":\"clap.gguf\"}]}"));
}

test "boundary qualification listings cannot substitute for consumed identity and backend" {
    var tasks = [_][]const u8{"extract"};
    var caps = [_][]const u8{ "extraction", "classification", "relations" };
    var manifest = ModelManifest{ .allocator = std.testing.allocator, .tasks = &tasks, .capabilities = &caps, .gliner_architecture = .boundary };
    // hasSupportedGlinerRuntime/hasTask/hasCapability/requireSupportedGlinerRuntime
    // never inherit qualification from the family-wide flag, even after a
    // real production row is reviewed and published: a bare listing built
    // from a manifest's own declared strings has no consumed content
    // identity to check against that row, so it must stay closed. Pull-time
    // manifest synthesis (registry.zig) is the one place permitted to
    // advertise a boundary task, and only after independently hashing the
    // actual downloaded artifact and matching it against a production row.
    try std.testing.expect(!manifest.hasSupportedGlinerRuntime());
    try std.testing.expect(!manifest.hasTask("extract"));
    for (caps) |cap| try std.testing.expect(!manifest.hasCapability(cap));
    try std.testing.expectError(error.UnsupportedGlinerBoundaryRuntime, manifest.requireSupportedGlinerRuntime());
    // mayLoadQualifiedGlinerBoundaryRuntime is a coarse load-CANDIDATE check
    // only (server.zig's pre-load gate before the real per-request
    // Gate.init/require() runs against the live session's exact consumed
    // bytes). It still cannot substitute for even the cheap, already-parsed
    // backbone/precision: with no gliner_boundary_config at all, it stays
    // false even though a reviewed row is published.
    try std.testing.expect(!manifest.mayLoadQualifiedGlinerBoundaryRuntime());
    // An unreviewed backbone (small; only base is reviewed) still fails
    // fast without reading any weight bytes.
    manifest.gliner_boundary_config = .{ .version = gliner_boundary.config_version, .architecture_version = gliner_boundary.architecture_version, .max_len = 4096, .backbone = .small, .head = .{}, .encoder = undefined };
    try std.testing.expect(!manifest.mayLoadQualifiedGlinerBoundaryRuntime());
    // The reviewed backbone/precision is a load candidate -- still not
    // advertisement or an execution permit; require() independently checks
    // the exact weight/sidecar bytes once a session actually loads.
    manifest.gliner_boundary_config.?.backbone = .base;
    try std.testing.expect(manifest.mayLoadQualifiedGlinerBoundaryRuntime());
    manifest.gliner_architecture = .span;
    try std.testing.expect(manifest.hasSupportedGlinerRuntime());
    try std.testing.expect(manifest.hasTask("extract"));
    try std.testing.expect(!manifest.mayLoadQualifiedGlinerBoundaryRuntime());
}

test "managed ONNX export uses its own configuration and tokenizer" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDirPath(io, "onnx");
    const paths = [_][]const u8{ "config.json", "tokenizer.json", "onnx/model.onnx", "onnx/config.json", "onnx/tokenizer.json", "onnx/tokenizer_config.json" };
    const bodies = [_][]const u8{ "{\"hidden_size\":4}", "{}", "onnx", "{\"model_type\":\"xlm-roberta\",\"hidden_size\":8}", "{}", "{}" };
    var artifacts: [paths.len]managed_receipt.ArtifactReceipt = undefined;
    for (paths, bodies, 0..) |path, body, i| {
        try tmp.dir.writeFile(io, .{ .sub_path = path, .data = body });
        artifacts[i] = .{ .path = path, .size = body.len };
    }
    const receipt = try std.json.Stringify.valueAlloc(allocator, managed_receipt.DownloadReceipt{
        .version = 2,
        .source = .{ .owner = "BAAI", .name = "bge-m3", .variant = "onnx", .selected_format = "onnx" },
        .artifacts = &artifacts,
    }, .{});
    defer allocator.free(receipt);
    try tmp.dir.writeFile(io, .{ .sub_path = managed_receipt.complete_filename, .data = receipt });
    const model_dir = try tmp.dir.realPathFileAlloc(io, ".", allocator);
    defer allocator.free(model_dir);
    var manifest = try loadFromDir(allocator, model_dir);
    defer manifest.deinit();
    try std.testing.expectEqual(@as(u32, 8), manifest.hidden_size);
    try std.testing.expect(std.mem.endsWith(u8, manifest.config_path.?, "onnx/config.json"));
    try std.testing.expect(std.mem.endsWith(u8, manifest.tokenizer_json_path.?, "onnx/tokenizer.json"));
    var listing = try loadListingFromDir(allocator, model_dir);
    defer listing.deinit();
    try std.testing.expect(std.mem.endsWith(u8, listing.config_path.?, "onnx/config.json"));
}

test "span wrapper manifest takes encoder geometry from encoder_config" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const io = std.testing.io;
    try tmp.dir.writeFile(io, .{ .sub_path = "config.json", .data =
        \\{"model_type":"extractor","architecture":"span","architecture_version":1,"architectures":["SpanExtractor"],"config_version":3,"span_head":{"span_mode":"markerV0"},"counting_layer":"count_lstm","model_name":"microsoft/deberta-v3-large","token_pooling":"first"}
    });
    try tmp.dir.createDirPath(io, "encoder_config");
    try tmp.dir.writeFile(io, .{ .sub_path = "encoder_config/config.json", .data =
        \\{"model_type":"deberta-v2","hidden_size":1024,"intermediate_size":4096,"num_hidden_layers":24,"num_attention_heads":16,"vocab_size":128011,"max_position_embeddings":512,"pad_token_id":0}
    });
    const model_path = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer allocator.free(model_path);
    var manifest = try loadFromDir(allocator, model_path);
    defer manifest.deinit();
    try std.testing.expectEqual(gliner_boundary.Architecture.span, manifest.gliner_architecture);
    try std.testing.expect(manifest.gliner_span_declared);
    try std.testing.expectEqual(GlinerSpanEncoderFamily.deberta, manifest.gliner_span_encoder_family);
    try std.testing.expectEqual(@as(u32, 1024), manifest.hidden_size);
    try std.testing.expectEqual(@as(u32, 24), manifest.num_hidden_layers);
    try std.testing.expectEqual(@as(u32, 16), manifest.num_attention_heads);
    try std.testing.expectEqual(@as(u32, 4096), manifest.intermediate_size);
}

test "manifest clone owns metadata and unwinds every allocation failure" {
    const allocator = std.testing.allocator;
    var strings = [_][]const u8{ "text", "" };
    const zero = &@as([64]u8, @splat('0'));
    const pins = [_]boundary_bundle.FilePin{
        .{ .path = "model.safetensors", .size_bytes = 32, .sha256 = zero },
        .{ .path = "config.json", .size_bytes = 1, .sha256 = zero },
        .{ .path = "encoder_config/config.json", .size_bytes = 1, .sha256 = zero },
        .{ .path = "tokenizer.json", .size_bytes = 1, .sha256 = zero },
        .{ .path = "tokenizer_config.json", .size_bytes = 1, .sha256 = zero },
    };
    var output_pins = pins;
    output_pins[0].path = boundary_bundle.model_name;
    const receipt = boundary_bundle.Receipt{
        .family = boundary_bundle.family,
        .version = 1,
        .architecture_version = 1,
        .config_version = 3,
        .tensor_policy_version = 1,
        .backbone = .small,
        .precision = .q4_0,
        .source_files = &pins,
        .files = &output_pins,
    };
    const bytes = try std.json.Stringify.valueAlloc(allocator, receipt, .{});
    defer allocator.free(bytes);
    var parsed = try boundary_bundle.parse(allocator, bytes);
    defer parsed.deinit();
    const source = ModelManifest{
        .allocator = allocator,
        .gguf_path = "model.gguf",
        .onnx_logical_path = "/captured/onnx/model.onnx",
        .jina_adapter_config_path = "/captured/adapters/retrieval/adapter_config.json",
        .jina_adapter_weights_path = "/captured/adapters/retrieval/adapter_model.safetensors",
        .jina_adapter_selection_captured = true,
        .config_model_arch = "qwen3",
        .embedding_style = .qwen3_embedding,
        .hidden_size = 1024,
        .max_position_embeddings = 32768,
        .normalize = false,
        .embedding_profile = .{
            .task_contract = .profiled,
            .query = .{ .prefix = "Instruct: retrieve\nQuery: ", .declared = true },
            .document = .{ .prefix = "Document: ", .declared = true },
            .instruction_template = "Instruct: {instruction}\nQuery: ",
        },
        .inputs = &strings,
        .capabilities = &strings,
        .tasks = &strings,
        .id2label = &strings,
        .gliner_default_labels = &strings,
        .gliner_relation_labels = &strings,
        .qualified_limits_json = "{\"runtime_revalidates_artifact\":true}",
        .chat_template = "{{ message }}",
        .eos_token = "<eos>",
        .gliner_boundary_bundle = parsed,
    };
    const Check = struct {
        fn run(a: std.mem.Allocator, original: *const ModelManifest) !void {
            var copy = try original.clone(a);
            defer copy.deinit();
            const fields = @typeInfo(ModelManifest).@"struct";
            inline for (fields.field_names, fields.field_types) |field_name, field_type| {
                const expected = @field(original, field_name);
                const actual = @field(copy, field_name);
                if (field_type == []const u8) {
                    try std.testing.expectEqualStrings(expected, actual);
                    if (expected.len > 0) try std.testing.expect(expected.ptr != actual.ptr);
                } else if (field_type == ?[]const u8) {
                    try std.testing.expectEqual(expected != null, actual != null);
                    if (expected) |value| {
                        try std.testing.expectEqualStrings(value, actual.?);
                        if (value.len > 0) try std.testing.expect(value.ptr != actual.?.ptr);
                    }
                } else if (field_type == [][]const u8 or field_type == ?[][]const u8) {
                    const expected_list = if (field_type == ?[][]const u8) expected orelse &.{} else expected;
                    const actual_list = if (field_type == ?[][]const u8) actual orelse &.{} else actual;
                    try std.testing.expectEqual(expected_list.len, actual_list.len);
                    for (expected_list, actual_list) |value, owned| {
                        try std.testing.expectEqualStrings(value, owned);
                        if (value.len > 0) try std.testing.expect(value.ptr != owned.ptr);
                    }
                }
            }
            try std.testing.expectEqual(original.hidden_size, copy.hidden_size);
            try std.testing.expectEqual(original.max_position_embeddings, copy.max_position_embeddings);
            try std.testing.expectEqual(original.normalize, copy.normalize);
            try std.testing.expectEqualDeep(original.embedding_profile, copy.embedding_profile);
            try std.testing.expect(original.queryPrefix().ptr != copy.queryPrefix().ptr);
            try std.testing.expectEqualDeep(original.gliner_boundary_bundle.?.value, copy.gliner_boundary_bundle.?.value);
            try std.testing.expect(original.gliner_boundary_bundle.?.value.files.ptr != copy.gliner_boundary_bundle.?.value.files.ptr);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(allocator, Check.run, .{&source});
    try std.testing.expectEqualStrings("text", source.inputs[0]);
    try std.testing.expectEqualStrings("Instruct: retrieve\nQuery: ", source.queryPrefix());
}

test "span wrapper manifest selects ModernBERT from nested encoder contract" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const io = std.testing.io;
    try tmp.dir.writeFile(io, .{ .sub_path = "config.json", .data =
        \\{"model_type":"extractor","architecture":"span","architecture_version":1,"architectures":["SpanExtractor"],"config_version":3,"span_head":{"span_mode":"markerV0"},"counting_layer":"count_lstm","model_name":"jhu-clsp/ettin-enc-from-dec-1b","token_pooling":"first"}
    });
    try tmp.dir.createDirPath(io, "encoder_config");
    try tmp.dir.writeFile(io, .{ .sub_path = "encoder_config/config.json", .data =
        \\{"model_type":"modernbert","attention_bias":false,"mlp_bias":false,"norm_bias":false,"tie_word_embeddings":true,"hidden_size":1792,"intermediate_size":3840,"num_hidden_layers":28,"num_attention_heads":28,"vocab_size":50378,"max_position_embeddings":7999,"global_attn_every_n_layers":3,"local_attention":128,"norm_eps":0.00001,"pad_token_id":50283}
    });
    const model_path = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer allocator.free(model_path);
    var manifest = try loadFromDir(allocator, model_path);
    defer manifest.deinit();
    try std.testing.expectEqual(gliner_boundary.Architecture.span, manifest.gliner_architecture);
    try std.testing.expect(manifest.gliner_span_declared);
    try std.testing.expectEqual(GlinerSpanEncoderFamily.modern_bert, manifest.gliner_span_encoder_family);
    try std.testing.expectEqual(@as(u32, 1792), manifest.hidden_size);
    try std.testing.expectEqual(@as(u32, 3840), manifest.intermediate_size);
    try std.testing.expectEqual(@as(u32, 28), manifest.num_hidden_layers);
    try std.testing.expectEqual(@as(u32, 28), manifest.num_attention_heads);
    try std.testing.expectEqual(@as(u32, 50378), manifest.bert_vocab_size);
    try std.testing.expectEqual(@as(i64, 50283), manifest.bert_pad_token_id);
    try std.testing.expectEqual(@as(u32, 7999), manifest.max_position_embeddings);

    var listing = try loadListingFromDir(allocator, model_path);
    defer listing.deinit();
    try std.testing.expectEqual(gliner_boundary.Architecture.span, listing.gliner_architecture);
    try std.testing.expect(listing.gliner_span_declared);
    try std.testing.expectEqual(GlinerSpanEncoderFamily.modern_bert, listing.gliner_span_encoder_family);
    try std.testing.expectEqual(@as(usize, 0), listing.tasks.len);
    try std.testing.expectEqual(@as(usize, 0), listing.capabilities.len);
}

test "span wrapper manifest rejects unknown and malformed nested encoder contracts" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const io = std.testing.io;
    try tmp.dir.writeFile(io, .{ .sub_path = "config.json", .data =
        \\{"model_type":"extractor","architecture":"span","architecture_version":1,"architectures":["SpanExtractor"],"config_version":3,"span_head":{"span_mode":"markerV0"},"counting_layer":"count_lstm"}
    });
    try tmp.dir.createDirPath(io, "encoder_config");
    const model_path = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer allocator.free(model_path);

    try tmp.dir.writeFile(io, .{ .sub_path = "encoder_config/config.json", .data =
        \\{"model_type":"future-encoder","hidden_size":1792,"intermediate_size":3840,"num_hidden_layers":28,"num_attention_heads":28,"vocab_size":50378,"max_position_embeddings":7999}
    });
    try std.testing.expectError(error.UnsupportedGlinerSpanEncoder, loadFromDir(allocator, model_path));

    try tmp.dir.writeFile(io, .{ .sub_path = "encoder_config/config.json", .data =
        \\{"model_type":"deberta-v2","hidden_size":1024,"intermediate_size":4096,"num_hidden_layers":24,"num_attention_heads":16}
    });
    try std.testing.expectError(error.InvalidGlinerSpanEncoderConfig, loadFromDir(allocator, model_path));

    try tmp.dir.writeFile(io, .{ .sub_path = "encoder_config/config.json", .data =
        \\{"model_type":"modernbert","attention_bias":false,"mlp_bias":false,"norm_bias":false,"tie_word_embeddings":true,"hidden_size":-1,"intermediate_size":3840,"num_hidden_layers":28,"num_attention_heads":28,"vocab_size":50378,"max_position_embeddings":7999,"global_attn_every_n_layers":3,"local_attention":128,"pad_token_id":50283}
    });
    try std.testing.expectError(error.InvalidGlinerSpanEncoderConfig, loadFromDir(allocator, model_path));
}

test "reader admission reads current task metadata and leaves tokenizer markers to execution" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    const path = try dir.dir.realPathFileAlloc(io, ".", a);
    defer a.free(path);
    try dir.dir.writeFile(io, .{ .sub_path = "config.json", .data = @embedFile("testdata/lightonocr3/config.json") });
    try dir.dir.writeFile(io, .{ .sub_path = "model_manifest.json", .data = @import("../readers/lightonocr3.zig").manifest_json });
    try dir.dir.writeFile(io, .{ .sub_path = "tokenizer.json", .data =
        \\{"added_tokens":[{"id":17,"content":"[L]"}]}
    });
    var admission = try loadBoundMetadata(a, io, path, null, .reader_admission);
    defer admission.deinit();
    var loaded = try loadBoundMetadata(a, io, path, null, .execution);
    defer loaded.deinit();
    try std.testing.expect(admission.isGenerativeReader() and loaded.isGenerativeReader());
    try std.testing.expect(admission.hasInput("image") and admission.hasCapability("ocr"));
    try std.testing.expectEqual(@as(i32, 0), admission.gliner_token_l);
    try std.testing.expectEqual(@as(i32, 17), loaded.gliner_token_l);

    try dir.dir.writeFile(io, .{ .sub_path = "model_manifest.json", .data =
        \\{"type":"generator","tasks":["generate"],"inputs":["text"]}
    });
    var changed = try loadBoundMetadata(a, io, path, null, .reader_admission);
    defer changed.deinit();
    try std.testing.expect(!changed.isGenerativeReader());
    try std.testing.expectEqual(@as(i32, 17), changed.gliner_token_l);
}

test "LightOnOCR3 reader identity requires explicit metadata and the Qwen3.5 architecture" {
    const allocator = std.testing.allocator;
    var manifest = ModelManifest{ .allocator = allocator };
    defer manifest.deinit();
    try parseConfigJson(&manifest, allocator, @embedFile("testdata/lightonocr3/config.json"));
    try std.testing.expect(!manifest.isLightOnOcr3());
    try parseModelManifestJson(&manifest, allocator, @import("../readers/lightonocr3.zig").manifest_json);
    try std.testing.expect(manifest.isLightOnOcr3());
    try std.testing.expect(manifest.hasInput("image"));
    for (manifest.tasks) |task| allocator.free(task);
    allocator.free(manifest.tasks);
    manifest.tasks = &.{};
    try std.testing.expect(manifest.isLightOnOcr3());
    manifest.model_type = .reranker;
    try std.testing.expect(!manifest.isLightOnOcr3());
}

test "ModernBERT span discovery withholds unevaluated extraction capabilities" {
    const a = std.testing.allocator;
    var manifest = ModelManifest{ .allocator = a, .gliner_span_declared = true, .gliner_span_encoder_family = .modern_bert };
    defer manifest.deinit();
    try appendManifestStrings(a, &manifest.capabilities, &.{ "named_entity_recognition", "relations", "extraction", "classification", "typed_decisions" });
    try applyImplicitModelTypeHints(&manifest, "decide-1b");
    try std.testing.expect(!manifest.hasCapability("named_entity_recognition"));
    try std.testing.expect(!manifest.hasCapability("relations"));
    try std.testing.expect(!manifest.hasCapability("extraction"));
    try std.testing.expect(manifest.hasCapability("classification"));
    try std.testing.expect(manifest.hasCapability("typed_decisions"));
}

test "dense embedding output geometry requires resolved metadata" {
    var manifest: ModelManifest = undefined;
    manifest.model_type = .generator;
    manifest.embedding_dimension = 0;
    manifest.embedding_style = .none;
    manifest.hidden_size = 768;
    manifest.hidden_size_resolved = false;
    try std.testing.expect(manifest.denseEmbeddingOutput() == null);
    manifest.model_type = .embedder;
    // The default hidden size is never advertised as a proved output.
    try std.testing.expect(manifest.denseEmbeddingOutput() == null);
    manifest.embedding_style = .embedding_gemma2;
    manifest.embedding_dimension = 512;
    try std.testing.expect(manifest.denseEmbeddingOutput() == null);
    manifest.hidden_size_resolved = true;
    const gemma = manifest.denseEmbeddingOutput().?;
    try std.testing.expectEqual(@as(u32, 768), gemma.native_dimensions);
    try std.testing.expectEqual(@as(u32, 1), gemma.minimum_dimensions);
    manifest.embedding_style = .qwen3_embedding;
    manifest.embedding_dimension = 0;
    manifest.hidden_size = 1024;
    const qwen = manifest.denseEmbeddingOutput().?;
    try std.testing.expectEqual(@as(u32, 1024), qwen.native_dimensions);
    try std.testing.expectEqual(@as(u32, 32), qwen.minimum_dimensions);
}

test "specialty manifests expose only their extraction task and never Decide" {
    const a = std.testing.allocator;
    inline for (.{ specialty_qualification.Profile.pii, specialty_qualification.Profile.gliguard }) |profile| {
        var manifest = ModelManifest{ .allocator = a, .gliner_specialty_profile = profile };
        defer manifest.deinit();
        try applyImplicitModelTypeHints(&manifest, "local-copy");
        try std.testing.expect(!manifest.gliner_span_declared);
        try std.testing.expect(!manifest.isGlinerDecisionModel());
        try std.testing.expect(manifest.hasTask("extract"));
        try std.testing.expect(!manifest.hasTask("decide"));
        try std.testing.expectEqual(@as(usize, 1), manifest.capabilities.len);
        try std.testing.expectEqualStrings(if (profile == .pii) "named_entity_recognition" else "classification", manifest.capabilities[0]);
        if (profile == .gliguard) try std.testing.expect(manifest.gliner_classification_head == .label_marker_mlp);
    }
}

test "specialty manifests reject inherited and caller-added capabilities" {
    const a = std.testing.allocator;
    inline for (.{ specialty_qualification.Profile.pii, specialty_qualification.Profile.gliguard }) |profile| {
        var manifest = ModelManifest{ .allocator = a, .gliner_specialty_profile = profile };
        defer manifest.deinit();
        try appendManifestStrings(a, &manifest.capabilities, &.{"typed_decisions"});
        try std.testing.expectError(error.InvalidModelManifest, applyImplicitModelTypeHints(&manifest, "local-copy"));
    }
}

test "specialty canonical managed declarations pass extraction dispatch without Decide grants" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    inline for (.{ specialty_qualification.Profile.pii, specialty_qualification.Profile.gliguard }) |profile| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const path = try tmp.dir.realPathFileAlloc(io, ".", a);
        defer a.free(path);
        const capability = if (profile == .pii) "named_entity_recognition" else "classification";
        const declaration = try std.json.Stringify.valueAlloc(a, .{
            .type = "extractor",
            .tasks = .{"extract"},
            .inputs = .{"text"},
            .capabilities = .{capability},
            .gliner_specialty_profile = @tagName(profile),
            .qualified_limits = .{ .specialty = .{ .sequence_tokens = 512, .physical_batch_items = if (profile == .pii) @as(usize, 1) else 8 } },
        }, .{});
        defer a.free(declaration);
        try tmp.dir.writeFile(io, .{ .sub_path = "model_manifest.json", .data = declaration });
        try tmp.dir.writeFile(io, .{ .sub_path = "config.json", .data = "not JSON" });
        try tmp.dir.writeFile(io, .{ .sub_path = "tokenizer.json", .data = "not JSON" });
        try std.testing.expect(!try hasDeclaredCapability(a, path, "typed_decisions"));
        try std.testing.expect(try hasDeclaredCapability(a, path, capability));
        var probe = ModelManifest{ .allocator = a };
        defer probe.deinit();
        try parseModelManifestDeclarations(&probe, a, declaration, .capability_probe);
        try std.testing.expect(probe.gliner_specialty_profile == null);
        try std.testing.expect(!probe.isGlinerDecisionModel());
        // Reading actual artifacts remains strict even after a cheap probe.
        try std.testing.expectError(error.UnsupportedGlinerSpecialtyArtifact, parseModelManifestJson(&probe, a, declaration));
        const forged = try std.fmt.allocPrint(a, "{{\"type\":\"extractor\",\"gliner_specialty_profile\":\"{s}\",\"capabilities\":[\"typed_decisions\"]}}", .{@tagName(profile)});
        defer a.free(forged);
        try tmp.dir.writeFile(io, .{ .sub_path = "model_manifest.json", .data = forged });
        try std.testing.expectError(error.UnsupportedGlinerSpecialtyArtifact, hasDeclaredCapability(a, path, "typed_decisions"));

        // The same synthesized declaration must survive listing and the next
        // extraction dispatch probe with config-derived specialty identity.
        const fixtures = @import("../architectures/gliner/fixture_bytes.zig");
        try tmp.dir.writeFile(io, .{ .sub_path = "model_manifest.json", .data = declaration });
        try tmp.dir.deleteFile(io, "tokenizer.json");
        try tmp.dir.createDirPath(io, "encoder_config");
        inline for (.{ "config.json", "encoder_config/config.json", "tokenizer_config.json" }) |name| {
            const bytes = try fixtures.fixtureBytes(a, "specialty/" ++ @tagName(profile) ++ "/" ++ name);
            defer a.free(bytes);
            try tmp.dir.writeFile(io, .{ .sub_path = name, .data = bytes });
        }
        const marker_ids = specialty_qualification.artifacts[@backingInt(profile)].markers;
        const tokenizer = try std.json.Stringify.valueAlloc(a, .{ .added_tokens = .{
            .{ .id = marker_ids.p, .content = "[P]" },
            .{ .id = marker_ids.c, .content = "[C]" },
            .{ .id = marker_ids.e, .content = "[E]" },
            .{ .id = marker_ids.r, .content = "[R]" },
            .{ .id = marker_ids.l, .content = "[L]" },
            .{ .id = marker_ids.sep_struct, .content = "[SEP_STRUCT]" },
            .{ .id = marker_ids.sep_text, .content = "[SEP_TEXT]" },
        } }, .{});
        defer a.free(tokenizer);
        try tmp.dir.writeFile(io, .{ .sub_path = "tokenizer.json", .data = tokenizer });
        try tmp.dir.writeFile(io, .{ .sub_path = "model.safetensors", .data = "" });
        var listing = try loadListingFromDir(a, path);
        defer listing.deinit();
        try std.testing.expectEqual(profile, listing.gliner_specialty_profile.?);
        try std.testing.expect(listing.hasCapability(capability));
        try std.testing.expect(!try hasDeclaredCapability(a, path, "typed_decisions"));
        // These small fixtures grant listing/dispatch only. Full loading
        // rejects the synthetic tokenizer before session construction.
        try std.testing.expectError(error.UnsupportedGlinerSpecialtyArtifact, loadFromDir(a, path));
    }
}

test "specialty listing avoids full tokenizer reads without authenticating execution" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const fixtures = @import("../architectures/gliner/fixture_bytes.zig");
    inline for (.{ specialty_qualification.Profile.pii, specialty_qualification.Profile.gliguard }) |profile| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        try tmp.dir.createDirPath(io, "encoder_config");
        inline for (.{ "config.json", "encoder_config/config.json", "tokenizer_config.json" }) |name| {
            const bytes = try fixtures.fixtureBytes(a, "specialty/" ++ @tagName(profile) ++ "/" ++ name);
            defer a.free(bytes);
            try tmp.dir.writeFile(io, .{ .sub_path = name, .data = bytes });
        }
        try tmp.dir.writeFile(io, .{ .sub_path = "model.safetensors", .data = "" });
        const artifact = specialty_qualification.artifacts[@backingInt(profile)];
        // A sparse, non-JSON vocabulary at the original artifact size makes
        // accidental vocabulary reading/parsing observable without allocating
        // or writing a real model-sized fixture. All listing allocations must
        // fit well below either tokenizer's size.
        const tokenizer_file = try tmp.dir.createFile(io, "tokenizer.json", .{});
        try tokenizer_file.setLength(io, artifact.tokenizer.size_bytes);
        tokenizer_file.close(io);
        const path = try tmp.dir.realPathFileAlloc(io, ".", a);
        defer a.free(path);
        var storage: [512 * 1024]u8 = undefined;
        var bounded = std.heap.FixedBufferAllocator.init(&storage);
        var listing = try loadListingFromDir(bounded.allocator(), path);
        defer listing.deinit();
        try std.testing.expectEqual(profile, listing.gliner_specialty_profile.?);
        inline for (.{ "p", "c", "e", "r", "l", "sep_struct", "sep_text" }) |name| {
            try std.testing.expectEqual(@field(artifact.markers, name), @field(listing, "gliner_token_" ++ name));
        }
        try std.testing.expect(listing.gliner_span_tokenizer_digest == null);
        try std.testing.expect(!listing.gliner_span_declared);
        try std.testing.expect(!listing.isGlinerDecisionModel());

        // Listing constants must never replace the actual consumed tokenizer
        // in the full loader or live artifact-identity gate.
        const changed_tokenizer = "{\"added_tokens\":[{\"id\":17,\"content\":\"[L]\"}]}";
        try tmp.dir.writeFile(io, .{ .sub_path = "tokenizer.json", .data = changed_tokenizer });
        try std.testing.expectError(error.UnsupportedGlinerSpecialtyArtifact, loadFromDir(a, path));
        var identity = specialty_qualification.pinnedIdentity(profile);
        identity.sidecars.tokenizer = boundary_bundle.Digest.of(changed_tokenizer);
        try std.testing.expectError(error.UnsupportedGlinerSpecialtyArtifact, specialty_qualification.require(identity));

        // Recognition is content-based on every listing, never a pathname
        // cache that survives changing the config under the same directory.
        const changed_config = try fixtures.fixtureBytes(a, "specialty/" ++ @tagName(profile) ++ "/config.json");
        defer a.free(changed_config);
        changed_config[std.mem.indexOf(u8, changed_config, "5.").?] = '6';
        try tmp.dir.writeFile(io, .{ .sub_path = "config.json", .data = changed_config });
        var drifted = try loadListingFromDir(a, path);
        defer drifted.deinit();
        try std.testing.expect(drifted.gliner_specialty_profile == null);
        try std.testing.expectEqual(@as(i32, 0), drifted.gliner_token_l);
    }
}

test "specialty malformed serving declarations reject as artifacts without granting profiles" {
    const a = std.testing.allocator;
    inline for (.{ specialty_qualification.Profile.pii, specialty_qualification.Profile.gliguard }) |profile| {
        inline for (.{
            "\"capabilities\":false",
            "\"tasks\":false",
            "\"capabilities\":[\"relations\"]",
            "\"capabilities\":[\"typed_decisions\"],\"tasks\":[\"decide\"]",
            "\"type\":\"classifier\"",
            "\"inputs\":[\"image\"]",
        }) |fields| {
            const asserted_json = try std.fmt.allocPrint(a, "{{\"gliner_specialty_profile\":\"{s}\",{s}}}", .{ @tagName(profile), fields });
            defer a.free(asserted_json);
            var probe = ModelManifest{ .allocator = a };
            defer probe.deinit();
            try std.testing.expectError(error.UnsupportedGlinerSpecialtyArtifact, parseModelManifestDeclarations(&probe, a, asserted_json, .capability_probe));
            try std.testing.expect(probe.gliner_specialty_profile == null);
            try std.testing.expect(!probe.isGlinerDecisionModel());
            var actual = ModelManifest{ .allocator = a, .gliner_specialty_profile = profile };
            defer actual.deinit();
            try std.testing.expectError(error.UnsupportedGlinerSpecialtyArtifact, parseModelManifestJson(&actual, a, asserted_json));
            // A known original config cannot opt into a broader contract by
            // omitting the generated profile assertion from a manual manifest.
            const unasserted_json = try std.fmt.allocPrint(a, "{{{s}}}", .{fields});
            defer a.free(unasserted_json);
            var unasserted = ModelManifest{ .allocator = a, .gliner_specialty_profile = profile };
            defer unasserted.deinit();
            try std.testing.expectError(error.UnsupportedGlinerSpecialtyArtifact, parseModelManifestJson(&unasserted, a, unasserted_json));
        }
    }
    // Generic-family declarations retain their existing parser errors.
    var generic = ModelManifest{ .allocator = a };
    defer generic.deinit();
    try std.testing.expectError(error.InvalidModelManifest, parseModelManifestJson(&generic, a, "{\"capabilities\":false}"));
    try std.testing.expectError(error.InvalidModelManifest, parseModelManifestDeclarations(&generic, a, "{\"tasks\":false}", .capability_probe));
}

test "specialty assertion rejects config drift and never grants a profile" {
    const a = std.testing.allocator;
    var manifest = ModelManifest{ .allocator = a };
    defer manifest.deinit();
    try std.testing.expectError(error.UnsupportedGlinerSpecialtyArtifact, parseModelManifestJson(&manifest, a, "{\"gliner_specialty_profile\":\"pii\"}"));
    try std.testing.expect(manifest.gliner_specialty_profile == null);
    manifest.gliner_specialty_profile = .pii;
    try parseModelManifestJson(&manifest, a, "{\"gliner_specialty_profile\":\"pii\"}");
    try std.testing.expectError(error.UnsupportedGlinerSpecialtyArtifact, parseModelManifestJson(&manifest, a, "{\"gliner_specialty_profile\":\"gliguard\"}"));
}

test "specialty same-size config drift rejects managed origin and only hints for renamed raw copies" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const fixtures = @import("../architectures/gliner/fixture_bytes.zig");
    inline for (.{ specialty_qualification.Profile.pii, specialty_qualification.Profile.gliguard }) |profile| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const config = try fixtures.fixtureBytes(a, "specialty/" ++ @tagName(profile) ++ "/config.json");
        defer a.free(config);
        const artifact = specialty_qualification.artifacts[@backingInt(profile)];
        try boundary_bundle.Digest.of(config).verify(artifact.config);
        config[std.mem.indexOf(u8, config, "5.").?] = '6';
        try std.testing.expectEqual(artifact.config.size_bytes, config.len);
        try tmp.dir.writeFile(io, .{ .sub_path = "config.json", .data = config });
        try tmp.dir.writeFile(io, .{ .sub_path = "model.safetensors", .data = "" });
        const receipt = try std.json.Stringify.valueAlloc(a, managed_receipt.DownloadReceipt{
            .source = .{ .owner = "fastino", .name = artifact.repository["fastino/".len..], .variant = "safetensors", .resolved_revision = artifact.revision, .selected_format = "safetensors" },
            .artifacts = &.{ .{ .path = "config.json", .size = config.len }, .{ .path = "model.safetensors", .size = 0 } },
        }, .{});
        defer a.free(receipt);
        try tmp.dir.writeFile(io, .{ .sub_path = managed_receipt.complete_filename, .data = receipt });
        const path = try tmp.dir.realPathFileAlloc(io, ".", a);
        defer a.free(path);
        try std.testing.expectError(error.UnsupportedGlinerSpecialtyArtifact, loadFromDir(a, path));
        try std.testing.expectError(error.UnsupportedGlinerSpecialtyArtifact, loadListingFromDir(a, path));

        // A renamed, unmanaged snapshot has neither a path nor a receipt hint.
        // Shared small sidecars cannot reject a potentially unrelated model.
        // Only matching original weights impose rejection during session load.
        try tmp.dir.deleteFile(io, managed_receipt.complete_filename);
        try tmp.dir.createDirPath(io, "encoder_config");
        inline for (.{ "encoder_config/config.json", "tokenizer_config.json" }) |name| {
            const bytes = try fixtures.fixtureBytes(a, "specialty/" ++ @tagName(profile) ++ "/" ++ name);
            defer a.free(bytes);
            try tmp.dir.writeFile(io, .{ .sub_path = name, .data = bytes });
        }
        var raw = try loadFromDir(a, path);
        defer raw.deinit();
        try std.testing.expect(raw.gliner_specialty_profile == null);
        try std.testing.expectEqual(profile, raw.gliner_specialty_artifact_hint.?);
        var listing = try loadListingFromDir(a, path);
        defer listing.deinit();
        try std.testing.expect(listing.gliner_specialty_profile == null);
        try std.testing.expectEqual(profile, listing.gliner_specialty_artifact_hint.?);
    }
}

test "model selection catalog pins metadata and graph names before an alias switch" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_][]const u8{ "first", "second" }) |name| {
        try tmp.dir.createDirPath(io, name);
        const file = try std.fs.path.join(a, &.{ name, "config.json" });
        defer a.free(file);
        try tmp.dir.writeFile(io, .{ .sub_path = file, .data = name });
    }
    try tmp.dir.symLink(io, "first", "current", .{ .is_directory = true });
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const alias = try std.fs.path.join(a, &.{ root, "current" });
    defer a.free(alias);
    var catalog = try ArtifactCatalog.initPublished(a, alias);
    defer catalog.deinit();
    try tmp.dir.deleteFile(io, "current");
    try tmp.dir.symLink(io, "second", "current", .{ .is_directory = true });
    const bytes = (try catalog.readOptional("config.json")).?;
    defer a.free(bytes);
    try std.testing.expectEqualStrings("first", bytes);
    // A switched alias is not allowed to publish the old snapshot as current.
    try std.testing.expectError(error.ModelArtifactsChanging, loadFromCatalog(a, &catalog, .execution));
}

test "diarization manifest keeps the model speaker limit in both lookup paths" {
    const a = std.testing.allocator;
    inline for (.{ parseConfigJson, parseListingConfigJson }) |parse| {
        var manifest = ModelManifest{ .allocator = a };
        defer manifest.deinit();
        try parse(&manifest, a,
            \\{"model_type":"nemotron3_diarization","head_config":{"num_speakers":4}}
        );
        try std.testing.expectEqual(4, manifest.diarization_slots);
    }
}
