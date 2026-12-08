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
const manifest_mod = @import("manifest.zig");
const compatibility_mod = @import("compatibility.zig");
const gliner_boundary = @import("gliner_boundary.zig");

pub fn hasCapability(capabilities: []const []const u8, capability: []const u8) bool {
    for (capabilities) |cap| {
        if (std.mem.eql(u8, cap, capability)) return true;
    }
    return false;
}

pub fn modelSupportsCapability(
    model_kind: []const u8,
    gliner_model_type: []const u8,
    capabilities: []const []const u8,
    capability: []const u8,
) bool {
    // String-only listings do not carry a consumed artifact identity or an
    // actual backend, so while the family has no reviewed production row at
    // all, withhold every gliner2.5 capability outright regardless of what
    // strings are passed in. Once a row exists, a declared capability is
    // trusted here exactly like any other model's: registry.zig's pull-time
    // boundaryIdentityIsQualified check is the only place that ever writes a
    // non-empty capabilities list for a specific gliner2.5 artifact, and the
    // live session still independently re-checks the exact weight/sidecar
    // identity, backend, feature set, and geometry via
    // gliner_boundary_qualification.require() before any request executes.
    if (std.mem.eql(u8, gliner_model_type, gliner_boundary.model_type) and !gliner_boundary.runtime_available) return false;
    if (hasCapability(capabilities, capability)) return true;
    // Entity-only profiles use the public NER name. Treat it as extraction
    // without inheriting the legacy family's classifier or relation heads.
    if (std.mem.eql(u8, capability, "extraction") and hasCapability(capabilities, "named_entity_recognition")) return true;
    // A recognized serving capability list is authoritative. This lets a
    // GLiNER span artifact expose only its reviewed decision head without
    // inheriting the legacy family's entity and relation capabilities.
    for (capabilities) |declared| {
        if (std.mem.eql(u8, declared, "classification") or
            std.mem.eql(u8, declared, "relations") or
            std.mem.eql(u8, declared, "extraction") or
            std.mem.eql(u8, declared, "named_entity_recognition")) return false;
    }
    if (std.mem.eql(u8, model_kind, "classifier")) {
        return std.mem.eql(u8, capability, "classification");
    }
    if (!std.mem.eql(u8, model_kind, "extractor")) return false;
    if (!std.mem.eql(u8, gliner_model_type, "gliner2")) return false;
    return std.mem.eql(u8, capability, "classification") or
        std.mem.eql(u8, capability, "relations") or
        std.mem.eql(u8, capability, "extraction");
}

/// Gemma 4 generators project sampled video frames through their image tower.
/// Older manifests omit video from `inputs`, so the checkpoint architecture and
/// its projector decide. Other multimodal generators reject video.
pub fn generatorAcceptsVideo(manifest: *const manifest_mod.ModelManifest) bool {
    return manifest.model_type == .generator and manifest.gguf_projector_path != null and
        (manifest.gguf_generator_gemma4 or manifest.isDiffusionGemmaGguf() or std.mem.eql(u8, manifest.config_model_arch, "gemma4"));
}

pub fn modelInputs(manifest: *const manifest_mod.ModelManifest) []const []const u8 {
    if (manifest.model_type == .generator and manifest.isDiffusionGemmaGguf()) {
        return if (manifest.gguf_projector_path != null) &.{ "text", "image", "video" } else &.{"text"};
    }
    if (manifest.inputs.len == 0 and manifest.isInkling2() and manifest.model_type == .generator) {
        if (manifest.usesGgufWeights() and manifest.gguf_projector_path == null) return &.{"text"};
        return &.{ "text", "image" };
    }
    return manifest.inputs;
}

pub fn modelAcceptsInput(manifest: *const manifest_mod.ModelManifest, input: []const u8) bool {
    if (std.mem.eql(u8, input, "video")) return generatorAcceptsVideo(manifest) or manifest.embedding_style == .embedding_gemma2 and modelAcceptsInput(manifest, "image");
    return modelKindAcceptsInput(
        @tagName(manifest.model_type),
        manifest.gliner_model_type,
        modelInputs(manifest),
        manifest.visual_model_path != null or manifest.visual_projection_path != null,
        manifest.audio_model_path != null or manifest.audio_projection_path != null,
        input,
    );
}

pub fn modelKindAcceptsInput(
    model_kind: []const u8,
    gliner_model_type: []const u8,
    inputs: []const []const u8,
    has_visual: bool,
    has_audio: bool,
    input: []const u8,
) bool {
    if (inputs.len > 0) {
        for (inputs) |candidate| {
            if (std.mem.eql(u8, candidate, input)) return true;
        }
        return false;
    }

    if (std.mem.eql(u8, input, "image")) {
        return std.mem.eql(u8, model_kind, "reader") or
            (std.mem.eql(u8, model_kind, "embedder") and has_visual);
    }
    if (std.mem.eql(u8, input, "audio")) {
        return std.mem.eql(u8, model_kind, "transcriber") or
            (std.mem.eql(u8, model_kind, "embedder") and has_audio);
    }
    if (!std.mem.eql(u8, input, "text")) return false;

    return std.mem.eql(u8, model_kind, "chunker") or
        std.mem.eql(u8, model_kind, "reranker") or
        std.mem.eql(u8, model_kind, "generator") or
        std.mem.eql(u8, model_kind, "classifier") or
        std.mem.eql(u8, model_kind, "rewriter") or
        std.mem.eql(u8, model_kind, "extractor") or
        std.mem.eql(u8, model_kind, "embedder") or
        std.mem.eql(u8, gliner_model_type, "gliner2");
}

test "modelSupportsCapability infers gliner2 extraction and classification" {
    try std.testing.expect(modelSupportsCapability("classifier", "", &.{}, "classification"));
    try std.testing.expect(!modelSupportsCapability("classifier", "", &.{}, "extraction"));
    try std.testing.expect(modelSupportsCapability("extractor", "gliner2", &.{"labels"}, "classification"));
    try std.testing.expect(modelSupportsCapability("extractor", "gliner2", &.{"labels"}, "relations"));
    try std.testing.expect(modelSupportsCapability("extractor", "gliner2", &.{"labels"}, "extraction"));
    try std.testing.expect(!modelSupportsCapability("extractor", "", &.{"labels"}, "extraction"));
}

test "explicit GLiNER serving capabilities do not gain family capabilities" {
    const decision_capabilities = &.{"classification"};
    try std.testing.expect(modelSupportsCapability("extractor", "gliner2", decision_capabilities, "classification"));
    try std.testing.expect(!modelSupportsCapability("extractor", "gliner2", decision_capabilities, "relations"));
    try std.testing.expect(!modelSupportsCapability("extractor", "gliner2", decision_capabilities, "extraction"));
}

test "specialty capability declarations expose only their reviewed task" {
    const pii = &.{"named_entity_recognition"};
    try std.testing.expect(modelSupportsCapability("extractor", "gliner2", pii, "named_entity_recognition"));
    try std.testing.expect(modelSupportsCapability("extractor", "gliner2", pii, "extraction"));
    for ([_][]const u8{ "classification", "relations", "zero_shot", "multi_label", "typed_decisions" }) |capability| {
        try std.testing.expect(!modelSupportsCapability("extractor", "gliner2", pii, capability));
    }
    const gliguard = &.{"classification"};
    try std.testing.expect(modelSupportsCapability("extractor", "gliner2", gliguard, "classification"));
    for ([_][]const u8{ "named_entity_recognition", "extraction", "relations", "typed_decisions" }) |capability| {
        try std.testing.expect(!modelSupportsCapability("extractor", "gliner2", gliguard, capability));
    }
}

test "modelKindAcceptsInput infers text and image modalities" {
    try std.testing.expect(modelKindAcceptsInput("extractor", "gliner2", &.{}, false, false, "text"));
    try std.testing.expect(!modelKindAcceptsInput("extractor", "gliner2", &.{}, false, false, "image"));
    try std.testing.expect(modelKindAcceptsInput("reader", "", &.{}, false, false, "image"));
    try std.testing.expect(!modelKindAcceptsInput("reader", "", &.{}, false, false, "text"));
    try std.testing.expect(modelKindAcceptsInput("embedder", "", &.{}, true, false, "image"));
    try std.testing.expect(modelKindAcceptsInput("transcriber", "", &.{}, false, false, "audio"));
    try std.testing.expect(modelKindAcceptsInput("extractor", "", &.{"image"}, false, false, "image"));
    try std.testing.expect(!modelKindAcceptsInput("extractor", "", &.{"image"}, false, false, "text"));
}

/// Artifact compatibility for a non-decoder model class.
///
/// Decoder and encoder paths use the manifest contract here; deeper artifact checks
/// (tensor encodings, required names, and bundle sidecars) run before loading.
pub const CompatibilityLevel = compatibility_mod.Level;

/// Compatibility for a model class other than generation.
///
/// `incompatible` is not merely "unverified". The known safety blocks below were
/// measured, and can crash the process rather than returning an error, so they must
/// not be reachable from a request:
///
///   standalone CLIP  image embedding allocates without bound (~31 GB for one 64x64 PNG)
///                    until the OS kills the process. ClipClap embeds the same image in
///                    seconds, so the multimodal path itself is fine.
///   TrOCR-style      ONNX encoder/decoder readers OOM the same way. Florence-2 reads
///                    correctly and is the supported reader.
///   ONNX seq2seq     the rewrite path panics on a rank assertion while importing the
///                    graph (lib/ml/src/graph/shape.zig `axis < self.rank_`).
pub fn modelClassCompatibility(man: *const manifest_mod.ModelManifest) CompatibilityLevel {
    if (!man.hasSupportedGlinerRuntime()) return .incompatible;
    return compatibility_mod.assess(man, man.config_model_arch).level;
}

test "gliner boundary capability trust follows the reviewed family runtime, never model-class dispatch" {
    // modelClassCompatibility is a separate, still-permanently-closed gate
    // (ModelManifest.hasSupportedGlinerRuntime never inherits qualification
    // from the family-wide flag; see its doc comment) from
    // modelSupportsCapability's declared-capability trust below.
    var boundary = manifest_mod.ModelManifest{ .allocator = std.testing.allocator };
    boundary.gliner_architecture = .boundary;
    try std.testing.expectEqual(CompatibilityLevel.incompatible, modelClassCompatibility(&boundary));

    try std.testing.expect(gliner_boundary.runtime_available);
    // A reviewed family trusts a gliner2.5 model's own declared capabilities
    // exactly like any other model kind's -- registry.zig's pull-time
    // boundaryIdentityIsQualified check is what limits which specific
    // artifacts ever get a non-empty capabilities list in the first place.
    for ([_][]const u8{ "classification", "relations", "extraction" }) |capability| {
        try std.testing.expect(modelSupportsCapability("extractor", "gliner2.5", &.{capability}, capability));
    }
    // An undeclared capability, or an artifact with none declared (the
    // correct on-disk state for an unqualified digest/variant), is still
    // denied -- there is no inference bonus for gliner2.5 the way there is
    // for the legacy "gliner2" span family below.
    try std.testing.expect(!modelSupportsCapability("extractor", "gliner2.5", &.{}, "extraction"));
    try std.testing.expect(!modelSupportsCapability("extractor", "gliner2.5", &.{"extraction"}, "relations"));
}

test "clipclap stays compatible while standalone clip and clap do not" {
    var bundle = manifest_mod.ModelManifest{ .allocator = std.testing.allocator };
    bundle.model_type = .embedder;
    bundle.native_arch_hint = .clip;
    bundle.inference_bundle_family = "clipclap_gguf_bundle/v1";
    bundle.gguf_path = "clip.gguf";
    bundle.audio_model_path = "audio.onnx";
    bundle.model_manifest_path = "model_manifest.json";
    bundle.tokenizer_json_path = "tokenizer.json";
    bundle.tokenizer_config_path = "tokenizer_config.json";
    bundle.processor_config_path = "processor_config.json";
    try std.testing.expectEqual(CompatibilityLevel.compatible, modelClassCompatibility(&bundle));

    var standalone = manifest_mod.ModelManifest{ .allocator = std.testing.allocator };
    standalone.model_type = .embedder;
    standalone.native_arch_hint = .clip;
    try std.testing.expectEqual(CompatibilityLevel.incompatible, modelClassCompatibility(&standalone));

    var plain = manifest_mod.ModelManifest{ .allocator = std.testing.allocator };
    plain.model_type = .embedder;
    try std.testing.expectEqual(CompatibilityLevel.unknown, modelClassCompatibility(&plain));
}

test "florence reads but other encoder-decoder readers are blocked" {
    var florence = manifest_mod.ModelManifest{ .allocator = std.testing.allocator };
    florence.model_type = .reader;
    florence.native_arch_hint = .florence;
    try std.testing.expectEqual(CompatibilityLevel.compatible, modelClassCompatibility(&florence));

    var trocr = manifest_mod.ModelManifest{ .allocator = std.testing.allocator };
    trocr.model_type = .reader;
    try std.testing.expectEqual(CompatibilityLevel.incompatible, modelClassCompatibility(&trocr));
}

test "rewriters are blocked because the onnx seq2seq import panics" {
    var rewriter = manifest_mod.ModelManifest{ .allocator = std.testing.allocator };
    rewriter.model_type = .rewriter;
    try std.testing.expectEqual(CompatibilityLevel.incompatible, modelClassCompatibility(&rewriter));
}

test "only Gemma 4 generators with a projector accept video generation" {
    const allocator = std.testing.allocator;
    var manifest = manifest_mod.ModelManifest{ .allocator = allocator, .model_type = .generator, .config_model_arch = "gemma4", .gguf_projector_path = "mmproj.gguf" };
    try std.testing.expect(generatorAcceptsVideo(&manifest));
    try std.testing.expect(modelAcceptsInput(&manifest, "video"));
    manifest.gguf_projector_path = null;
    try std.testing.expect(!generatorAcceptsVideo(&manifest));
    manifest.gguf_projector_path = "mmproj.gguf";
    manifest.config_model_arch = "qwen3vl";
    try std.testing.expect(!generatorAcceptsVideo(&manifest));
    manifest.config_model_arch = "gemma4";
    manifest.model_type = .embedder;
    try std.testing.expect(!generatorAcceptsVideo(&manifest));
}

test "DiffusionGemma serving inputs follow the loaded projector" {
    var manifest = manifest_mod.ModelManifest{ .allocator = std.testing.allocator, .model_type = .generator, .config_model_arch = "diffusion-gemma", .gguf_path = "model.gguf" };
    try std.testing.expect(modelAcceptsInput(&manifest, "text"));
    try std.testing.expect(!modelAcceptsInput(&manifest, "image"));
    try std.testing.expect(!modelAcceptsInput(&manifest, "video"));
    manifest.gguf_projector_path = "mmproj.gguf";
    try std.testing.expect(modelAcceptsInput(&manifest, "image"));
    try std.testing.expect(modelAcceptsInput(&manifest, "video"));
    try std.testing.expect(!modelAcceptsInput(&manifest, "audio"));
}
