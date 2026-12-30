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
const record_reader = @import("antfly-json").records;
const types = @import("../types.zig");
const asset_producer = @import("asset_producer.zig");
const document_extraction = @import("document_extraction.zig");
const json_helpers = @import("../../../api/json_helpers.zig");
const neighbor_context = @import("neighbor_context.zig");

const Allocator = std.mem.Allocator;

/// Producer documents are JSON values, not opaque byte strings. Keep this
/// comparison at the enrichment boundary so API admission, reconciliation,
/// and index installation all use the same equivalence relation.
pub fn producerJsonValuesEqual(alloc: Allocator, lhs: []const u8, rhs: []const u8) !bool {
    if (std.mem.eql(u8, lhs, rhs)) return true;
    if (lhs.len == 0 or rhs.len == 0) return false;
    var lhs_parsed = std.json.parseFromSlice(std.json.Value, alloc, lhs, .{}) catch
        return error.InvalidEnrichmentConfig;
    defer lhs_parsed.deinit();
    var rhs_parsed = std.json.parseFromSlice(std.json.Value, alloc, rhs, .{}) catch
        return error.InvalidEnrichmentConfig;
    defer rhs_parsed.deinit();
    return json_helpers.jsonValuesEqual(lhs_parsed.value, rhs_parsed.value);
}

/// PDF input consumes a URI selected from the source document. Both literal
/// fields and rendered URI templates are supported; text chunking is not.
/// Share this check with storage admission to avoid accepting definitions that
/// cannot be installed after metadata publication.
pub fn validateEmbeddingInput(kind: types.EnrichmentKind, input: @import("enrichment_types.zig").EmbeddingInput, source_artifact_name: []const u8, chunk_size: u32, chunker_json: []const u8) !void {
    if (input == .text) return;
    if (kind != .embedding) return error.InvalidEnrichmentConfig;
    try @import("enrichment_types.zig").validateEmbeddingInputShape(input, source_artifact_name.len == 0, chunk_size != 0 or chunker_json.len != 0);
}

/// Validates the context-free portion of a public enrichment definition.
/// Dependency edges are validated by the catalog-aware caller, while this
/// function is intentionally shared by API admission and local provisioning.
pub fn validatePublicConfig(alloc: Allocator, cfg: types.EnrichmentConfig) !void {
    if (cfg.name.len == 0) return error.InvalidEnrichmentConfig;
    try validateEmbeddingInput(cfg.kind, cfg.embedding_input, cfg.source_artifact_name, cfg.chunk_size, cfg.chunker_json);
    if (cfg.kind == .group) {
        const source = cfg.source orelse return error.InvalidEnrichmentConfig;
        try source.validate();
        if (cfg.field.len != 0 or cfg.template.len != 0 or cfg.source_artifact_name.len != 0 or cfg.producer_json.len != 0 or cfg.prior_context != null or cfg.neighbor_context != null or cfg.context_sources_json.len != 0 or cfg.expected_dims != 0 or cfg.chunk_size != 0 or cfg.chunker_json.len != 0) return error.InvalidEnrichmentConfig;
        if (source.filter != .null) {
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            const normalized = try @import("../group_sources.zig").normalizedFilter(arena.allocator(), source.filter);
            var filter = try @import("../query/graph_exec.zig").PreparedPatternFilter.initValue(alloc, normalized);
            filter.deinit();
        }
        return;
    }
    if (cfg.source != null) return error.InvalidEnrichmentConfig;
    if (cfg.prior_context) |context| {
        try context.validate();
        if (cfg.kind != .asset or cfg.source_artifact_name.len == 0) return error.InvalidEnrichmentConfig;
        var producer = try asset_producer.parseProducerConfig(alloc, cfg.producer_json);
        defer producer.deinit(alloc);
        if (!producerConsumesPromptText(producer.type)) return error.InvalidEnrichmentConfig;
    }
    // An asset with no producer and no input is externally maintained:
    // only seeds write it (`enrichment_catalog.externallyMaintained`).
    if (cfg.kind == .asset and cfg.field.len == 0 and cfg.template.len == 0 and cfg.source_artifact_name.len == 0 and
        cfg.producer_json.len == 0 and cfg.prior_context == null and cfg.neighbor_context == null and cfg.context_sources_json.len == 0)
    {
        if (cfg.execution != null or cfg.full_text_index) return error.InvalidEnrichmentConfig;
        return;
    }
    const consumes_asset_artifact = cfg.source_artifact_name.len > 0;
    if (cfg.field.len == 0 and cfg.template.len == 0 and !consumes_asset_artifact)
        return error.InvalidEnrichmentConfig;
    if (cfg.execution) |execution| {
        if (execution.model_generation) |generation| {
            if (cfg.kind != .asset or generation == 0 or generation > std.math.maxInt(i64)) return error.InvalidEnrichmentExecutionConfig;
        }
        if (execution.ocr_reader_model != null or execution.ocr_recovery_model != null or execution.ocr_detector_model != null or execution.invocation_model != null) {
            if (cfg.kind != .asset) return error.InvalidEnrichmentExecutionConfig;
            const raw = try std.json.Stringify.valueAlloc(alloc, execution, .{});
            defer alloc.free(raw);
            var recipe = try asset_producer.parseInvocation(alloc, cfg.producer_json, raw);
            defer recipe.deinit(alloc);
            if (recipe.type == .document_extraction) {
                var config = try document_extraction.parseConfig(alloc, recipe.config_json);
                defer config.deinit(alloc);
                try document_extraction.applyExecutionPolicy(alloc, &config, raw);
            } else {
                if (recipe.type == .copy or execution.ocr_reader_model != null or execution.ocr_recovery_model != null or execution.ocr_detector_model != null or
                    @import("../../../privacy/document.zig").isArtifactName(cfg.name)) return error.InvalidEnrichmentExecutionConfig;
                // Provider capability errors in the effective recipe are
                // invalid bindings. Preserve allocation failures as such.
                validateParsedAssetProducer(alloc, recipe) catch |err| switch (err) {
                    error.OutOfMemory => return err,
                    else => return error.InvalidEnrichmentExecutionConfig,
                };
            }
        }
        if (execution.max_encoded_bytes_per_attachment == 0) return error.InvalidEnrichmentExecutionConfig;
        if (execution.batch_items) |items| if (items == 0)
            return error.InvalidEnrichmentExecutionConfig;
        if (execution.batch_bytes) |bytes| if (bytes == 0)
            return error.InvalidEnrichmentExecutionConfig;
        if (execution.max_ocr_recovery_regions) |limit| _ = try @import("execution_policy.zig").validateOcrRecoveryLimit(limit);
        if (execution.max_document_pages) |pages| if (pages == 0)
            return error.InvalidEnrichmentExecutionConfig;
    }
    if (cfg.full_text_index and cfg.kind == .embedding)
        return error.InvalidEnrichmentConfig;
    if (cfg.vector_space.len > 0 and cfg.kind != .embedding)
        return error.InvalidEnrichmentConfig;
    if (cfg.neighbor_context != null and cfg.kind != .asset)
        return error.InvalidEnrichmentConfig;
    if (cfg.context_sources_json.len != 0 and cfg.kind != .asset)
        return error.InvalidEnrichmentConfig;
    switch (cfg.kind) {
        .group => unreachable,
        .chunk => if (cfg.chunk_size == 0 and cfg.chunker_json.len == 0)
            return error.InvalidEnrichmentConfig,
        .embedding => {},
        .asset => {
            try validateAssetProducerConfig(alloc, cfg.producer_json);
            var source_producer = try asset_producer.parseProducerConfig(alloc, cfg.producer_json);
            defer source_producer.deinit(alloc);
            if ((source_producer.type == .vector_labels or source_producer.type == .media_output) and cfg.source_artifact_name.len == 0) return error.InvalidEnrichmentConfig;
            if (cfg.neighbor_context) |context| try validateNeighborContextConfig(alloc, context, cfg.producer_json);
            if (cfg.context_sources_json.len != 0) {
                var context = @import("context_sources.zig").parseStoredJson(alloc, cfg.context_sources_json) catch |err| switch (err) {
                    error.OutOfMemory => return err,
                    else => return error.InvalidEnrichmentConfig,
                };
                context.deinit();
                // Context renders into prompt text; media-locator producers
                // (copy, reader, transcriber, document extraction) reject it.
                if (!producerConsumesPromptText(source_producer.type)) return error.InvalidEnrichmentConfig;
            }
            if (cfg.source_artifact_name.len > 0) {
                try validateUpstreamAssetProducer(alloc, cfg.producer_json);
            }
        },
    }
}

/// An asset that names `source_artifact_name` consumes another asset's
/// produced bytes instead of a document field. Media-locator producers
/// (`document_extraction`, `reader`, `transcriber`) treat the source as a
/// URL and would dereference artifact bytes as a location, so the option is
/// closed to them at admission. Shared by the API config walk and the
/// catalog validator.
pub fn validateUpstreamAssetProducer(alloc: Allocator, producer_json: []const u8) !void {
    var producer = asset_producer.parseProducerConfig(alloc, producer_json) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidAssetProducerConfig,
    };
    defer producer.deinit(alloc);
    switch (producer.type) {
        .copy, .generator, .extractor, .decision, .vector_labels, .media_output => {},
        .document_extraction, .reader, .transcriber => return error.InvalidEnrichmentConfig,
    }
}

/// Neighbor context is a producer-input option: only producers whose source
/// text is a rendered prompt can carry it. `copy` republishes the source
/// verbatim, while `document_extraction`, `reader`, and `transcriber` treat
/// the source as a media locator, so they reject the option at admission
/// rather than corrupting a URL at runtime. The runtime samples same-shard
/// graph state only; the graph-index reference itself is validated against
/// the table's index catalog by API admission.
fn validateNeighborContextConfig(
    alloc: Allocator,
    context: types.EnrichmentNeighborContextConfig,
    producer_json: []const u8,
) !void {
    if (context.graph_index.len == 0) return error.InvalidEnrichmentConfig;
    if (context.limit < 1 or context.limit > neighbor_context.max_limit)
        return error.InvalidEnrichmentConfig;
    for (context.edge_types) |edge_type| {
        if (edge_type.len == 0) return error.InvalidEnrichmentConfig;
    }
    var producer = asset_producer.parseProducerConfig(alloc, producer_json) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidAssetProducerConfig,
    };
    defer producer.deinit(alloc);
    if (!producerConsumesPromptText(producer.type)) return error.InvalidEnrichmentConfig;
}

/// Producers whose `source_text` is a rendered prompt rather than a media
/// locator. Shared by admission and the runtime injection guard.
pub fn producerConsumesPromptText(producer_type: asset_producer.ProducerType) bool {
    return switch (producer_type) {
        .generator, .extractor, .decision => true,
        .copy, .document_extraction, .reader, .transcriber, .vector_labels, .media_output => false,
    };
}

/// Parses every producer at admission time and applies the same deep
/// document-extraction validation used when a local index catalog is opened.
pub fn validateAssetProducerConfig(alloc: Allocator, raw: []const u8) !void {
    var producer = asset_producer.parseProducerConfig(alloc, raw) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidAssetProducerConfig,
    };
    defer producer.deinit(alloc);
    try validateParsedAssetProducer(alloc, producer);
}

fn validateParsedAssetProducer(alloc: Allocator, producer: asset_producer.ProducerConfig) !void {
    if (producer.type == .media_output) {
        var config = try @import("media_output.zig").parse(alloc, producer.config_json);
        defer config.deinit();
        return;
    }
    if (producer.type == .vector_labels) {
        var config = try @import("vector_labels.zig").parse(alloc, producer.config_json);
        defer config.deinit();
        return;
    }
    if (producer.type == .decision) {
        const specification = try @import("../../../functions/materialization.zig").parse(alloc, producer.config_json);
        defer specification.deinit();
        return;
    }
    if (producer.type == .generator) {
        var config = try @import("../../../generating/producer_config.zig").parse(alloc, producer.config_json);
        defer config.deinit(alloc);
        if (config.output_schema != null and config.generator.provider != .antfly) _ = try @import("antfly_structured").hostedCapabilities(config.generator).select(config.output, null);
        return;
    }
    if (producer.type == .extractor and try @import("antfly_structured").extraction.isGenerated(alloc, producer.config_json)) {
        var config = try @import("antfly_structured").extraction.parse(alloc, producer.config_json);
        defer config.deinit();
        if (config.value.generator.provider != .antfly) _ = try @import("antfly_structured").hostedCapabilities(config.value.generator).select(config.value.output, config.value.probabilities);
        return;
    }
    if (producer.type != .document_extraction) return;

    var extraction = try document_extraction.parseConfig(alloc, producer.config_json);
    defer extraction.deinit(alloc);
}

/// Expands the public `transcriber` enrichment shorthand into the
/// document-extraction producer it stands for: every recording the source
/// field points at takes the audio route and is transcribed with the given
/// speech-to-text provider. The provider object is passed through as-is so
/// the same validation that guards `producer_json` applies to it.
pub fn transcriberShorthandProducerJsonAlloc(alloc: Allocator, transcriber: std.json.Value) ![]u8 {
    if (transcriber != .object) return error.InvalidAssetProducerConfig;
    const provider = transcriber.object.get("provider") orelse return error.InvalidAssetProducerConfig;
    if (provider != .string or provider.string.len == 0) return error.InvalidAssetProducerConfig;
    return try std.json.Stringify.valueAlloc(alloc, .{
        .type = "document_extraction",
        .config = .{
            .transcription = .{ .transcriber = transcriber },
        },
    }, .{});
}

test "transcriber shorthand expands to a document extraction producer" {
    const alloc = std.testing.allocator;
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"provider":"antfly","model":"openai/whisper-base","language_code":"en","timestamps":true}
    , .{});
    defer parsed.deinit();
    const producer_json = try transcriberShorthandProducerJsonAlloc(alloc, parsed.value);
    defer alloc.free(producer_json);
    try std.testing.expectEqualStrings(
        "{\"type\":\"document_extraction\",\"config\":{\"transcription\":{\"transcriber\":{\"provider\":\"antfly\",\"model\":\"openai/whisper-base\",\"language_code\":\"en\",\"timestamps\":true}}}}",
        producer_json,
    );
    // The expansion is accepted by the same admission check as a hand-written producer.
    try validateAssetProducerConfig(alloc, producer_json);

    var missing_provider = try std.json.parseFromSlice(std.json.Value, alloc, "{\"model\":\"whisper-1\"}", .{});
    defer missing_provider.deinit();
    try std.testing.expectError(error.InvalidAssetProducerConfig, transcriberShorthandProducerJsonAlloc(alloc, missing_provider.value));
    try std.testing.expectError(error.InvalidAssetProducerConfig, transcriberShorthandProducerJsonAlloc(alloc, .{ .string = "antfly" }));
}

test "public enrichment validation rejects invalid execution and producer config" {
    for ([_]u8{ 0, 9 }) |limit| try std.testing.expectError(error.InvalidEnrichmentExecutionConfig, validatePublicConfig(std.testing.allocator, .{
        .name = "units",
        .kind = .asset,
        .field = "url",
        .execution = .{ .max_ocr_recovery_regions = limit },
    }));
    try std.testing.expectError(error.InvalidEnrichmentExecutionConfig, validatePublicConfig(std.testing.allocator, .{
        .name = "chunks",
        .kind = .chunk,
        .field = "body",
        .chunk_size = 256,
        .execution = .{ .batch_items = 0 },
    }));
    try std.testing.expectError(error.InvalidAssetProducerConfig, validatePublicConfig(std.testing.allocator, .{
        .name = "units",
        .kind = .asset,
        .field = "url",
        .producer_json = "{",
    }));
    try std.testing.expectError(error.InvalidDocumentExtractionConfig, validatePublicConfig(std.testing.allocator, .{
        .name = "units",
        .kind = .asset,
        .field = "url",
        .producer_json = "{\"type\":\"document_extraction\",\"config\":{\"ocr\":{\"render\":{\"dpi\":20},\"reader\":{\"provider\":\"antfly\",\"model\":\"test-reader\"}}}}",
    }));
    try std.testing.expectError(error.InvalidEnrichmentConfig, validatePublicConfig(std.testing.allocator, .{
        .name = "chunks",
        .kind = .chunk,
        .field = "body",
        .chunk_size = 256,
        .vector_space = "dense-v1",
    }));
}

test "public enrichment validation bounds neighbor context to text-consuming asset producers" {
    const generator_producer = "{\"type\":\"generator\",\"config\":{\"provider\":\"antfly\",\"model\":\"test-generator\"}}";
    // A well-formed neighbor context on a generator producer is admitted.
    try validatePublicConfig(std.testing.allocator, .{
        .name = "conceptualize_v1",
        .kind = .asset,
        .field = "name",
        .producer_json = generator_producer,
        .neighbor_context = .{ .graph_index = "taxonomy", .direction = .out, .limit = 8 },
    });
    // Only asset enrichments can sample adjacency.
    try std.testing.expectError(error.InvalidEnrichmentConfig, validatePublicConfig(std.testing.allocator, .{
        .name = "chunks",
        .kind = .chunk,
        .field = "body",
        .chunk_size = 256,
        .neighbor_context = .{ .graph_index = "taxonomy" },
    }));
    // Bounds: the graph index is required and the limit is 1..64.
    try std.testing.expectError(error.InvalidEnrichmentConfig, validatePublicConfig(std.testing.allocator, .{
        .name = "conceptualize_v1",
        .kind = .asset,
        .field = "name",
        .producer_json = generator_producer,
        .neighbor_context = .{ .graph_index = "" },
    }));
    try std.testing.expectError(error.InvalidEnrichmentConfig, validatePublicConfig(std.testing.allocator, .{
        .name = "conceptualize_v1",
        .kind = .asset,
        .field = "name",
        .producer_json = generator_producer,
        .neighbor_context = .{ .graph_index = "taxonomy", .limit = 0 },
    }));
    try std.testing.expectError(error.InvalidEnrichmentConfig, validatePublicConfig(std.testing.allocator, .{
        .name = "conceptualize_v1",
        .kind = .asset,
        .field = "name",
        .producer_json = generator_producer,
        .neighbor_context = .{ .graph_index = "taxonomy", .limit = 65 },
    }));
    // Producers whose source text is a media locator, not a prompt, reject
    // the option instead of corrupting the URL at runtime.
    try std.testing.expectError(error.InvalidEnrichmentConfig, validatePublicConfig(std.testing.allocator, .{
        .name = "copied",
        .kind = .asset,
        .field = "body",
        .neighbor_context = .{ .graph_index = "taxonomy" },
    }));
    inline for (.{ "reader", "transcriber" }) |producer_type| {
        try std.testing.expectError(error.InvalidEnrichmentConfig, validatePublicConfig(std.testing.allocator, .{
            .name = "media",
            .kind = .asset,
            .field = "url",
            .producer_json = "{\"type\":\"" ++ producer_type ++ "\",\"config\":{\"provider\":\"antfly\"}}",
            .neighbor_context = .{ .graph_index = "taxonomy" },
        }));
    }
    // Extractors consume rendered content text and are admitted.
    try validatePublicConfig(std.testing.allocator, .{
        .name = "relations_v1",
        .kind = .asset,
        .field = "body",
        .producer_json = "{\"type\":\"extractor\",\"config\":{\"provider\":\"antfly\"}}",
        .neighbor_context = .{ .graph_index = "taxonomy", .edge_types = &.{"mentions"} },
    });
}

test "producer JSON equality ignores object key order" {
    try std.testing.expect(try producerJsonValuesEqual(
        std.testing.allocator,
        "{\"provider\":\"antfly\",\"model\":\"embed-v1\"}",
        "{ \"model\" : \"embed-v1\", \"provider\" : \"antfly\" }",
    ));
    try std.testing.expect(!try producerJsonValuesEqual(
        std.testing.allocator,
        "{\"provider\":\"antfly\",\"model\":\"embed-v1\"}",
        "{\"provider\":\"antfly\",\"model\":\"embed-v2\"}",
    ));
}

/// A reader that ignores the constraint/context contract could publish valid
/// looking artifacts with weaker semantics. Fence it before storing the catalog.
pub fn requiredReaderVersion(alloc: Allocator, cfg: @import("../catalog/enrichment_catalog.zig").EnrichmentConfig) !u32 {
    const catalog = @import("../catalog/resolver_catalog.zig");
    const baseline: u32 = if (cfg.group_source_json.len > 0 or cfg.prior_context_json.len > 0) catalog.grouped_sources_reader_version else 1;
    if (cfg.kind != .asset or cfg.producer_json.len == 0) return baseline;
    var producer = try asset_producer.parseProducerConfig(alloc, cfg.producer_json);
    defer producer.deinit(alloc);
    if (producer.type == .generator) {
        var config = try @import("../../../generating/producer_config.zig").parse(alloc, producer.config_json);
        defer config.deinit(alloc);
        if (config.output_schema != null) return @max(baseline, catalog.generated_producers_reader_version);
    } else if (producer.type == .extractor) {
        if (try @import("antfly_structured").extraction.isGenerated(alloc, producer.config_json)) return @max(baseline, catalog.generated_producers_reader_version);
    } else if (producer.type == .decision) {
        const spec = try @import("../../../functions/materialization.zig").parse(alloc, producer.config_json);
        defer spec.deinit();
        if (spec.value.decider.decision_method == .cascade) return @max(baseline, if (@import("antfly_decisions").cascade.requiresAgreement(spec.value.decider.cascade.?)) catalog.cascade_agreement_reader_version else catalog.decider_cascade_reader_version);
        if (spec.value.decider.decision_method == .generated) return @max(baseline, catalog.generated_producers_reader_version);
    }
    return baseline;
}

pub fn priorSharesGroup(configs: anytype, name: []const u8, prior: []const u8) bool {
    const current_root = @import("enrichment_types.zig").groupRoot(configs, name) orelse return false;
    const prior_root = @import("enrichment_types.zig").groupRoot(configs, prior) orelse return false;
    return std.mem.eql(u8, current_root, prior_root);
}

/// Shared admission for a media-output projection's edge into a model pass.
/// API normalization and local installation must accept the same recipes.
pub fn validateMediaOutputSource(alloc: Allocator, producer_json: []const u8, chunker_json: []const u8, upstream_source: []const u8) !void {
    if (upstream_source.len != 0 or chunker_json.len == 0) return error.InvalidEnrichmentConfig;
    var chunker = try @import("../../../chunking/types.zig").parseConfigFromSlice(alloc, chunker_json);
    defer chunker.deinit(alloc);
    if (!chunker.isModelAware() or chunker.outputs_json.len == 0) return error.InvalidEnrichmentConfig;
    var outputs = try record_reader.parseFromSlice(@import("inference_chunker").outputs.Config, alloc, chunker.outputs_json, .{});
    defer outputs.deinit();
    var producer = try asset_producer.parseProducerConfig(alloc, producer_json);
    defer producer.deinit(alloc);
    if (producer.type != .media_output) return error.InvalidEnrichmentConfig;
    var consumer = try @import("media_output.zig").parse(alloc, producer.config_json);
    defer consumer.deinit();
    for (outputs.value.targets) |target| {
        if (std.mem.eql(u8, target.name, consumer.value.output_name)) return;
    }
    return error.InvalidEnrichmentConfig;
}

/// A media-output asset is the root of an ordinary asset-bytes chain. Its
/// separate edge into the model pass is validated by validateMediaOutputSource;
/// consumers must not reinterpret that chunk name as another asset name.
pub fn assetSourceChainEndsHere(alloc: Allocator, producer_json: []const u8) !bool {
    var producer = try asset_producer.parseProducerConfig(alloc, producer_json);
    defer producer.deinit(alloc);
    return producer.type == .media_output;
}

test "public enrichment validation admits externally maintained assets" {
    try validatePublicConfig(std.testing.allocator, .{ .name = "notes", .kind = .asset, .content_type = "text/plain" });
    try std.testing.expectError(error.InvalidEnrichmentConfig, validatePublicConfig(std.testing.allocator, .{ .name = "notes", .kind = .asset, .full_text_index = true }));
    // Other kinds still need an input.
    try std.testing.expectError(error.InvalidEnrichmentConfig, validatePublicConfig(std.testing.allocator, .{ .name = "chunks", .kind = .chunk, .chunk_size = 8 }));
}
