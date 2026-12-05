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

pub const max_artifact_sources = 64;

/// Public index kinds shared by request admission and response projection.
/// Keeping the field contract here prevents a field accepted on write from
/// being accidentally omitted on read, or an engine-owned field from leaking.
pub const Kind = enum {
    full_text,
    embeddings,
    graph,
    algebraic,
    relational,
};

/// Closed object shapes used by CreatedIndex responses. Public response
/// projection must be driven by these positive contracts: stored catalog
/// documents can outlive request validation and may contain fields from older
/// or provider-specific representations.
pub const CreatedObjectShape = enum {
    unrestricted,
    algebraic_aggregates,
    algebraic_aggregate,
    provider,
    enrichments,
    enrichment,
    artifact_sources,
    artifact_source,
    full_text_sources,
    full_text_source,
    graph_sources,
    graph_source,
    graph_artifact,
    graph_artifact_producer_source,
    graph_nodes,
    graph_edge,
    graph_context,
    graph_algebraic_planning,
    graph_bounded_traversal,
    graph_ttl,
    graph_metrics,
    graph_metric,
    graph_metric_filter,
    edge_types,
    edge_type,
    graph_resolvers,
    graph_resolver,
    graph_scorer,
    graph_scorer_comparisons,
    graph_scorer_comparison,
    graph_scorer_levels,
    graph_scorer_level,
    graph_scorer_combine,
    graph_scorer_decision,
    chunker,
    chunker_text,
    chunker_audio,
    chunker_embedding,
    chunker_policy,
    chunker_outputs,
    chunker_output_targets,
    chunker_output_target,
    chunker_diarization,
    chunker_output_windows,
    chunker_output_window,
    index_execution,
    execution_policy,
    enrichment_neighbor_context,
    enrichment_seed_mapping,
    relational_keys,
    relational_key,
    relational_predicates,
    relational_predicate,
    relational_expression,
    relational_expression_args,
};

pub fn parseKind(value: []const u8) ?Kind {
    if (std.mem.eql(u8, value, "full_text")) return .full_text;
    if (std.mem.eql(u8, value, "embeddings")) return .embeddings;
    if (std.mem.eql(u8, value, "graph")) return .graph;
    if (std.mem.eql(u8, value, "algebraic")) return .algebraic;
    if (std.mem.eql(u8, value, "relational")) return .relational;
    return null;
}

pub fn isAllowedConfigField(kind: Kind, field: []const u8) bool {
    if (kind == .relational and std.mem.eql(u8, field, "enrichments")) return false;
    if (isCommonField(field)) return true;
    return switch (kind) {
        .full_text => std.mem.eql(u8, field, "mem_only") or
            std.mem.eql(u8, field, "store_source") or
            std.mem.eql(u8, field, "field") or
            std.mem.eql(u8, field, "artifact_name") or
            std.mem.eql(u8, field, "sources"),
        .embeddings => std.mem.eql(u8, field, "publication_policy") or
            std.mem.eql(u8, field, "coverage_policy") or
            std.mem.eql(u8, field, "external") or
            std.mem.eql(u8, field, "external_vector_space") or
            std.mem.eql(u8, field, "sparse") or
            std.mem.eql(u8, field, "dimension") or
            std.mem.eql(u8, field, "field") or
            std.mem.eql(u8, field, "embedding_name") or
            std.mem.eql(u8, field, "source_artifact_name") or
            std.mem.eql(u8, field, "template") or
            std.mem.eql(u8, field, "distance_metric") or
            std.mem.eql(u8, field, "algorithm") or
            std.mem.eql(u8, field, "leann") or
            std.mem.eql(u8, field, "mem_only") or
            std.mem.eql(u8, field, "quantization_bits") or
            std.mem.eql(u8, field, "quantization_refine") or
            std.mem.eql(u8, field, "embedder") or
            std.mem.eql(u8, field, "summarizer") or
            std.mem.eql(u8, field, "chunker") or
            std.mem.eql(u8, field, "top_k") or
            std.mem.eql(u8, field, "min_weight") or
            std.mem.eql(u8, field, "chunk_size") or
            std.mem.eql(u8, field, "execution") or
            std.mem.eql(u8, field, "sources"),
        .graph => std.mem.eql(u8, field, "ttl") or std.mem.eql(u8, field, "summarizer") or
            std.mem.eql(u8, field, "metrics") or
            std.mem.eql(u8, field, "template") or
            std.mem.eql(u8, field, "edge_types") or
            std.mem.eql(u8, field, "max_edges_per_document") or
            std.mem.eql(u8, field, "source") or
            std.mem.eql(u8, field, "sources") or
            std.mem.eql(u8, field, "artifact") or
            std.mem.eql(u8, field, "algebraic_planning") or
            std.mem.eql(u8, field, "resolvers"),
        .algebraic => std.mem.eql(u8, field, "derive_from_schema") or std.mem.eql(u8, field, "aggregates"),
        .relational => std.mem.eql(u8, field, "keys") or std.mem.eql(u8, field, "include_columns") or std.mem.eql(u8, field, "where"),
    };
}

pub fn isWriteOnlyConfigField(field: []const u8) bool {
    return std.ascii.eqlIgnoreCase(field, "producer_json") or std.ascii.eqlIgnoreCase(field, "producer");
}

/// Fields intentionally exposed by CreatedProviderConfig. Provider request
/// objects are extensible and may acquire new credentials without this API
/// layer knowing their names, so public responses must use a positive contract
/// rather than reflecting every field that does not look secret.
pub fn isAllowedCreatedProviderField(field: []const u8) bool {
    return std.mem.eql(u8, field, "provider") or
        std.mem.eql(u8, field, "model") or
        std.mem.eql(u8, field, "model_identity") or
        std.mem.eql(u8, field, "request_format") or
        std.mem.eql(u8, field, "task_encoding") or
        std.mem.eql(u8, field, "models") or
        std.mem.eql(u8, field, "project_id") or
        std.mem.eql(u8, field, "location") or
        std.mem.eql(u8, field, "region") or
        std.mem.eql(u8, field, "url") or
        std.mem.eql(u8, field, "api_url") or
        std.mem.eql(u8, field, "dimension") or
        std.mem.eql(u8, field, "dimensions") or
        std.mem.eql(u8, field, "input_type") or
        std.mem.eql(u8, field, "truncate") or
        std.mem.eql(u8, field, "strip_new_lines") or
        std.mem.eql(u8, field, "batch_size") or
        std.mem.eql(u8, field, "temperature") or
        std.mem.eql(u8, field, "max_tokens") or
        std.mem.eql(u8, field, "top_p") or
        std.mem.eql(u8, field, "top_k") or
        std.mem.eql(u8, field, "frequency_penalty") or
        std.mem.eql(u8, field, "presence_penalty") or
        std.mem.eql(u8, field, "timeout");
}

pub fn createdObjectShapeForRootField(kind: Kind, field: []const u8) CreatedObjectShape {
    if (kind == .graph and std.mem.eql(u8, field, "ttl")) return .graph_ttl;
    if (kind == .algebraic and std.mem.eql(u8, field, "aggregates")) return .algebraic_aggregates;
    if (kind == .relational and std.mem.eql(u8, field, "keys")) return .relational_keys;
    if (kind == .relational and std.mem.eql(u8, field, "where")) return .relational_predicates;
    if (std.mem.eql(u8, field, "enrichments")) return .enrichments;
    if (std.mem.eql(u8, field, "sources")) return switch (kind) {
        .graph => .graph_sources,
        .full_text => .full_text_sources,
        else => .artifact_sources,
    };
    if (std.mem.eql(u8, field, "summarizer")) return .provider;
    return switch (kind) {
        .embeddings => if (std.mem.eql(u8, field, "embedder"))
            .provider
        else if (std.mem.eql(u8, field, "chunker"))
            .chunker
        else if (std.mem.eql(u8, field, "execution"))
            .index_execution
        else
            .unrestricted,
        .graph => if (std.mem.eql(u8, field, "source"))
            .graph_source
        else if (std.mem.eql(u8, field, "artifact"))
            .graph_artifact
        else if (std.mem.eql(u8, field, "algebraic_planning"))
            .graph_algebraic_planning
        else if (std.mem.eql(u8, field, "metrics"))
            .graph_metrics
        else if (std.mem.eql(u8, field, "edge_types"))
            .edge_types
        else if (std.mem.eql(u8, field, "resolvers"))
            .graph_resolvers
        else
            .unrestricted,
        else => .unrestricted,
    };
}

pub fn createdObjectShapeForArrayItem(parent: CreatedObjectShape) CreatedObjectShape {
    return switch (parent) {
        .algebraic_aggregates => .algebraic_aggregate,
        .enrichments => .enrichment,
        .artifact_sources => .artifact_source,
        .full_text_sources => .full_text_source,
        .graph_sources => .graph_source,
        .edge_types => .edge_type,
        .graph_resolvers => .graph_resolver,
        .graph_scorer_comparisons => .graph_scorer_comparison,
        .graph_scorer_levels => .graph_scorer_level,
        .chunker_output_targets => .chunker_output_target,
        .chunker_output_windows => .chunker_output_window,
        .relational_keys => .relational_key,
        .relational_predicates => .relational_predicate,
        .relational_expression_args => .relational_expression,
        else => parent,
    };
}

pub fn createdValueMatchesShape(shape: CreatedObjectShape, value: std.json.Value) bool {
    return switch (shape) {
        .algebraic_aggregates => value == .array and value.array.items.len <= 64,
        .chunker_output_targets => createdArrayMatchesShape(value, 1, 16, .chunker_output_target),
        .chunker_output_windows => createdArrayMatchesShape(value, 0, 4096, .chunker_output_window),
        .unrestricted => true,
        .enrichments, .artifact_sources, .full_text_sources, .graph_sources, .edge_types, .graph_resolvers, .graph_scorer_comparisons, .graph_scorer_levels => value == .array,
        .relational_keys => value == .array and value.array.items.len > 0 and value.array.items.len <= 32,
        .relational_predicates => value == .array and value.array.items.len <= 256,
        .relational_expression => @import("relational_expression_contract.zig").valid(value),
        .relational_expression_args => value == .array and value.array.items.len > 0 and value.array.items.len <= 32,
        else => value == .object and createdObjectHasRequiredFields(shape, value.object),
    };
}

fn createdObjectHasRequiredFields(shape: CreatedObjectShape, object: std.json.ObjectMap) bool {
    if (shape == .relational_key) {
        const column = object.get("column");
        const expression = object.get("expression");
        if ((column != null) == (expression != null)) return false;
        if (column) |name| {
            if (!isNonEmptyString(name) or object.contains("result_type")) return false;
        } else {
            if (!@import("relational_expression_contract.zig").valid(expression.?)) return false;
            if (!@import("relational_expression_contract.zig").validType(object.get("result_type") orelse return false)) return false;
        }
    }
    const required_fields: []const []const u8 = switch (shape) {
        .algebraic_aggregates => &.{},
        .algebraic_aggregate => &.{ "name", "op" },
        .provider, .chunker => &.{"provider"},
        .chunker_embedding => &.{"model"},
        .chunker_outputs => &.{ "boundary_model", "targets" },
        .chunker_output_target => &.{ "name", "kind", "model" },
        .chunker_output_window => &.{ "ordinal", "sub_index" },
        .chunker_output_targets, .chunker_output_windows => &.{},
        .enrichment => &.{ "name", "kind" },
        .artifact_source => &.{"artifact"},
        .full_text_source => &.{"artifact"},
        .graph_artifact => &.{ "name", "kind", "source" },
        .graph_artifact_producer_source => &.{ "type", "value" },
        .graph_source => &.{"artifact"},
        .edge_type => &.{"name"},
        .graph_resolver => &.{ "name", "table", "source_artifact", "resolution_artifact", "key_template" },
        .graph_scorer => &.{"comparisons"},
        .graph_scorer_comparison => &.{ "name", "left", "right", "levels" },
        .graph_scorer_level => &.{"weight"},
        .graph_bounded_traversal => &.{"law"},
        .relational_key, .relational_expression, .relational_expression_args => &.{},
        .relational_predicate => &.{ "column", "op" },
        .relational_keys, .relational_predicates => &.{},
        .graph_ttl => &.{"duration"},
        .graph_metrics, .graph_metric, .graph_metric_filter => &.{},
        .enrichment_neighbor_context => &.{"graph_index"},
        .enrichment_seed_mapping => &.{"field"},
        .unrestricted, .enrichments, .artifact_sources, .full_text_sources, .graph_sources, .edge_types, .graph_resolvers, .graph_scorer_comparisons, .graph_scorer_levels, .graph_scorer_combine, .graph_scorer_decision, .graph_nodes, .graph_edge, .graph_context, .graph_algebraic_planning, .chunker_text, .chunker_audio, .chunker_policy, .chunker_diarization, .index_execution, .execution_policy => &.{},
    };
    for (required_fields) |field| {
        const value = object.get(field) orelse return false;
        if (value == .null or !createdFieldValueMatches(shape, field, value)) return false;
    }
    return true;
}

pub fn createdObjectShapeForChild(parent: CreatedObjectShape, field: []const u8) CreatedObjectShape {
    return switch (parent) {
        .relational_key => if (std.mem.eql(u8, field, "expression")) .relational_expression else .unrestricted,
        .relational_expression => if (std.mem.eql(u8, field, "args")) .relational_expression_args else .unrestricted,
        .graph_metrics => .graph_metric,
        .graph_metric => if (std.mem.eql(u8, field, "edge_filter")) .graph_metric_filter else .unrestricted,
        .enrichment => if (std.mem.eql(u8, field, "execution"))
            .execution_policy
        else if (std.mem.eql(u8, field, "neighbor_context"))
            .enrichment_neighbor_context
        else if (std.mem.eql(u8, field, "seed"))
            .enrichment_seed_mapping
        else if (std.mem.eql(u8, field, "chunker"))
            .chunker
        else
            .unrestricted,
        .chunker => if (std.mem.eql(u8, field, "text"))
            .chunker_text
        else if (std.mem.eql(u8, field, "audio"))
            .chunker_audio
        else if (std.mem.eql(u8, field, "embedding"))
            .chunker_embedding
        else if (std.mem.eql(u8, field, "policy"))
            .chunker_policy
        else if (std.mem.eql(u8, field, "outputs"))
            .chunker_outputs
        else
            .unrestricted,
        .chunker_outputs => if (std.mem.eql(u8, field, "targets")) .chunker_output_targets else .unrestricted,
        .chunker_output_target => if (std.mem.eql(u8, field, "skip_windows")) .chunker_output_windows else if (std.mem.eql(u8, field, "diarization")) .chunker_diarization else .unrestricted,
        .index_execution => if (isAllowedIndexExecutionField(field)) .execution_policy else .unrestricted,
        .graph_artifact => if (std.mem.eql(u8, field, "source"))
            .graph_artifact_producer_source
        else if (std.mem.eql(u8, field, "execution"))
            .execution_policy
        else
            .unrestricted,
        .graph_source => if (std.mem.eql(u8, field, "nodes"))
            .graph_nodes
        else if (std.mem.eql(u8, field, "edge"))
            .graph_edge
        else if (std.mem.eql(u8, field, "context"))
            .graph_context
        else
            .unrestricted,
        .graph_algebraic_planning => if (std.mem.eql(u8, field, "bounded_traversal")) .graph_bounded_traversal else .unrestricted,
        .graph_resolver => if (std.mem.eql(u8, field, "scorer")) .graph_scorer else .unrestricted,
        .graph_scorer => if (std.mem.eql(u8, field, "comparisons"))
            .graph_scorer_comparisons
        else if (std.mem.eql(u8, field, "combine"))
            .graph_scorer_combine
        else if (std.mem.eql(u8, field, "decision"))
            .graph_scorer_decision
        else
            .unrestricted,
        .graph_scorer_comparison => if (std.mem.eql(u8, field, "levels")) .graph_scorer_levels else .unrestricted,
        else => .unrestricted,
    };
}

pub fn isAllowedCreatedObjectField(shape: CreatedObjectShape, field: []const u8) bool {
    return switch (shape) {
        .algebraic_aggregates => false,
        .algebraic_aggregate => std.mem.eql(u8, field, "name") or std.mem.eql(u8, field, "op") or std.mem.eql(u8, field, "group_by") or std.mem.eql(u8, field, "measure") or std.mem.eql(u8, field, "time") or std.mem.eql(u8, field, "bucket"),
        .relational_keys, .relational_predicates, .relational_expression_args => false,
        .relational_key => std.mem.eql(u8, field, "column") or std.mem.eql(u8, field, "expression") or std.mem.eql(u8, field, "result_type") or std.mem.eql(u8, field, "direction") or std.mem.eql(u8, field, "nulls") or std.mem.eql(u8, field, "collation"),
        .relational_expression => std.mem.eql(u8, field, "op") or std.mem.eql(u8, field, "type") or std.mem.eql(u8, field, "column") or std.mem.eql(u8, field, "value") or std.mem.eql(u8, field, "args") or std.mem.eql(u8, field, "collation"),
        .relational_predicate => std.mem.eql(u8, field, "column") or std.mem.eql(u8, field, "op") or std.mem.eql(u8, field, "value") or std.mem.eql(u8, field, "collation"),
        .graph_ttl => std.mem.eql(u8, field, "duration"),
        .graph_metrics => field.len > 0 and std.mem.indexOfScalar(u8, field, 0) == null,
        .graph_metric => std.mem.eql(u8, field, "enabled") or std.mem.eql(u8, field, "kind") or
            std.mem.eql(u8, field, "refresh") or std.mem.eql(u8, field, "damping") or
            std.mem.eql(u8, field, "tolerance") or std.mem.eql(u8, field, "max_iterations") or
            std.mem.eql(u8, field, "edge_filter"),
        .graph_metric_filter => std.mem.eql(u8, field, "mode") or std.mem.eql(u8, field, "types"),
        .unrestricted => true,
        .enrichments, .artifact_sources, .full_text_sources, .graph_sources, .edge_types, .graph_resolvers, .graph_scorer_comparisons, .graph_scorer_levels => false,
        .provider => isAllowedCreatedProviderField(field),
        .enrichment => isAllowedCreatedEnrichmentField(field),
        .artifact_source => std.mem.eql(u8, field, "artifact"),
        .full_text_source => std.mem.eql(u8, field, "artifact") or std.mem.eql(u8, field, "field"),
        .graph_source => isAllowedGraphArtifactSourceField(field),
        .graph_artifact => isAllowedCreatedGraphArtifactField(field),
        .graph_artifact_producer_source => std.mem.eql(u8, field, "type") or std.mem.eql(u8, field, "value"),
        .graph_nodes => isAllowedGraphNodeMappingField(field),
        .graph_edge => isAllowedGraphEdgeMappingField(field),
        .graph_context => isAllowedGraphContextField(field),
        .graph_algebraic_planning => std.mem.eql(u8, field, "bounded_traversal"),
        .graph_bounded_traversal => std.mem.eql(u8, field, "law"),
        .edge_type => isAllowedEdgeTypeField(field),
        .graph_resolver => isAllowedGraphResolverField(field),
        .graph_scorer => std.mem.eql(u8, field, "comparisons") or std.mem.eql(u8, field, "combine") or std.mem.eql(u8, field, "decision"),
        .graph_scorer_comparison => std.mem.eql(u8, field, "name") or std.mem.eql(u8, field, "left") or std.mem.eql(u8, field, "right") or std.mem.eql(u8, field, "levels"),
        .graph_scorer_level => std.mem.eql(u8, field, "when") or std.mem.eql(u8, field, "else") or std.mem.eql(u8, field, "weight"),
        .graph_scorer_combine => std.mem.eql(u8, field, "bias"),
        .graph_scorer_decision => std.mem.eql(u8, field, "match") or std.mem.eql(u8, field, "review"),
        .chunker => isAllowedChunkerField(field),
        .chunker_text => isAllowedChunkerTextField(field),
        .chunker_audio => isAllowedChunkerAudioField(field),
        .chunker_embedding => isAllowedChunkEmbeddingField(field),
        .chunker_policy => isAllowedMediaChunkPolicyField(field),
        .chunker_outputs => std.mem.eql(u8, field, "boundary_model") or std.mem.eql(u8, field, "targets"),
        .chunker_output_targets, .chunker_output_windows => false,
        .chunker_output_target => blk: {
            inline for (.{ "name", "kind", "model", "execute", "skip_windows", "required", "model_identity", "task_type", "dimensions", "language", "diarize", "diarization", "top_k" }) |allowed|
                if (std.mem.eql(u8, field, allowed)) break :blk true;
            break :blk false;
        },
        .chunker_diarization => blk: {
            inline for (.{ "model", "model_identity", "similarity_threshold", "ambiguity_margin", "min_rms", "max_speakers" }) |allowed|
                if (std.mem.eql(u8, field, allowed)) break :blk true;
            break :blk false;
        },
        .chunker_output_window => std.mem.eql(u8, field, "ordinal") or std.mem.eql(u8, field, "sub_index"),
        .index_execution => isAllowedIndexExecutionField(field),
        .execution_policy => isAllowedExecutionPolicyField(field),
        .enrichment_neighbor_context => isAllowedEnrichmentNeighborContextField(field),
        .enrichment_seed_mapping => isAllowedEnrichmentSeedMappingField(field),
    };
}

/// Verify the JSON representation of a public root field. This is used both
/// when admitting a request and when projecting catalog metadata, so corrupt
/// or legacy documents cannot turn a scalar field into an arbitrary object.
pub fn rootFieldValueMatches(kind: Kind, field: []const u8, value: std.json.Value) bool {
    if (std.mem.eql(u8, field, "name") or
        std.mem.eql(u8, field, "type") or
        std.mem.eql(u8, field, "description")) return isString(value);
    if (std.mem.eql(u8, field, "version")) return isInteger(value) or
        (kind == .relational and value == .number_string and std.mem.eql(u8, value.number_string, "0"));
    if (std.mem.eql(u8, field, "enrichments")) return value == .array;
    if (std.mem.eql(u8, field, "sources")) return value == .array;

    return switch (kind) {
        .full_text => if (std.mem.eql(u8, field, "mem_only") or std.mem.eql(u8, field, "store_source"))
            isBool(value)
        else if (std.mem.eql(u8, field, "field") or std.mem.eql(u8, field, "artifact_name"))
            isNonEmptyString(value)
        else
            isString(value),
        .embeddings => if (std.mem.eql(u8, field, "external") or
            std.mem.eql(u8, field, "sparse") or
            std.mem.eql(u8, field, "mem_only"))
            isBool(value)
        else if (std.mem.eql(u8, field, "dimension") or
            std.mem.eql(u8, field, "top_k") or
            std.mem.eql(u8, field, "chunk_size"))
            isInteger(value)
        else if (std.mem.eql(u8, field, "quantization_bits"))
            value == .integer and value.integer >= 1 and value.integer <= 8
        else if (std.mem.eql(u8, field, "min_weight"))
            isNumber(value)
        else if (std.mem.eql(u8, field, "embedder") or
            std.mem.eql(u8, field, "summarizer") or
            std.mem.eql(u8, field, "chunker") or
            std.mem.eql(u8, field, "execution") or
            std.mem.eql(u8, field, "leann"))
            value == .object
        else if (std.mem.eql(u8, field, "algorithm"))
            value == .string and (std.mem.eql(u8, value.string, "hbc") or std.mem.eql(u8, value.string, "leann"))
        else
            isString(value),
        .graph => if (std.mem.eql(u8, field, "max_edges_per_document"))
            value == .integer and value.integer >= 0 and value.integer <= 1_000_000
        else if (std.mem.eql(u8, field, "edge_types") or std.mem.eql(u8, field, "resolvers"))
            value == .array
        else if (std.mem.eql(u8, field, "summarizer") or
            std.mem.eql(u8, field, "source") or
            std.mem.eql(u8, field, "metrics") or std.mem.eql(u8, field, "ttl") or
            std.mem.eql(u8, field, "artifact") or
            std.mem.eql(u8, field, "algebraic_planning"))
            value == .object
        else
            isString(value),
        .algebraic => if (std.mem.eql(u8, field, "aggregates")) blk: {
            @import("antfly_local_sources").api_local_tables.validatePublicAggregateRecipes(value) catch break :blk false;
            break :blk true;
        } else isBool(value),
        .relational => if (std.mem.eql(u8, field, "include_columns")) includesValid(value) else if (std.mem.eql(u8, field, "where")) createdValueMatchesShape(.relational_predicates, value) else createdValueMatchesShape(.relational_keys, value),
    };
}

fn includesValid(value: std.json.Value) bool {
    if (value != .array or value.array.items.len > 256) return false;
    for (value.array.items) |column| if (column != .string or column.string.len == 0) return false;
    return true;
}

/// Verify the JSON representation of a member in a closed CreatedIndex
/// object. `full_text_index` is the sole intentionally dynamic subtree.
pub fn createdFieldValueMatches(shape: CreatedObjectShape, field: []const u8, value: std.json.Value) bool {
    return switch (shape) {
        .algebraic_aggregates => false,
        .algebraic_aggregate => if (std.mem.eql(u8, field, "group_by")) isNonEmptyStringArray(value) and value.array.items.len <= 32 else isNonEmptyString(value),
        .relational_keys, .relational_predicates, .relational_expression_args => false,
        .relational_expression => blk: {
            if (std.mem.eql(u8, field, "value")) break :blk value != .array and value != .object;
            if (std.mem.eql(u8, field, "args")) break :blk createdValueMatchesShape(.relational_expression_args, value);
            if (std.mem.eql(u8, field, "type")) break :blk @import("relational_expression_contract.zig").validType(value);
            if (!isNonEmptyString(value)) break :blk false;
            if (std.mem.eql(u8, field, "op")) break :blk std.meta.stringToEnum(@import("antfly_schema_openapi").RelationalExpressionOp, value.string) != null;
            break :blk true;
        },
        .relational_predicate => blk: {
            if (std.mem.eql(u8, field, "value")) break :blk value != .array and value != .object;
            if (!isNonEmptyString(value)) break :blk false;
            if (std.mem.eql(u8, field, "op")) break :blk std.meta.stringToEnum(@import("antfly_schema_openapi").RelationalComparisonOp, value.string) != null;
            break :blk true;
        },
        .relational_key => blk: {
            if (std.mem.eql(u8, field, "expression")) break :blk @import("relational_expression_contract.zig").valid(value);
            if (std.mem.eql(u8, field, "result_type")) break :blk @import("relational_expression_contract.zig").validType(value);
            if (!isNonEmptyString(value)) break :blk false;
            if (std.mem.eql(u8, field, "direction")) break :blk std.mem.eql(u8, value.string, "asc") or std.mem.eql(u8, value.string, "desc");
            if (std.mem.eql(u8, field, "nulls")) break :blk std.mem.eql(u8, value.string, "default") or std.mem.eql(u8, value.string, "first") or std.mem.eql(u8, value.string, "last");
            break :blk true;
        },
        .graph_ttl => isNonEmptyString(value),
        .graph_metrics => value == .object,
        .graph_metric => graphMetricFieldValueMatches(field, value),
        .graph_metric_filter => if (std.mem.eql(u8, field, "types"))
            isNonEmptyStringArray(value) and value.array.items.len > 0
        else
            isString(value) and std.mem.eql(u8, value.string, "all"),
        .unrestricted => true,
        .enrichments, .artifact_sources, .full_text_sources, .graph_sources, .edge_types, .graph_resolvers, .graph_scorer_comparisons, .graph_scorer_levels => false,
        .provider => providerFieldValueMatches(field, value),
        .enrichment => enrichmentFieldValueMatches(field, value),
        .artifact_source => isNonEmptyString(value),
        .full_text_source => isNonEmptyString(value),
        .graph_source => graphArtifactSourceFieldValueMatches(field, value),
        .graph_artifact => graphArtifactFieldValueMatches(field, value),
        .graph_artifact_producer_source => graphArtifactProducerSourceFieldValueMatches(field, value),
        .graph_nodes => graphNodeMappingFieldValueMatches(field, value),
        .graph_edge => graphEdgeMappingFieldValueMatches(field, value),
        .graph_context => isNonEmptyStringArray(value),
        .graph_algebraic_planning => value == .object,
        .graph_bounded_traversal => value == .string and std.mem.eql(u8, value.string, "provenance_semiring"),
        .edge_type => edgeTypeFieldValueMatches(field, value),
        .graph_resolver => graphResolverFieldValueMatches(field, value),
        .graph_scorer => if (std.mem.eql(u8, field, "comparisons")) value == .array else value == .object,
        .graph_scorer_comparison => if (std.mem.eql(u8, field, "levels")) value == .array else isString(value),
        .graph_scorer_level => if (std.mem.eql(u8, field, "weight")) isNumber(value) else if (std.mem.eql(u8, field, "else")) isBool(value) else isString(value),
        .graph_scorer_combine, .graph_scorer_decision => isNumber(value),
        .chunker => chunkerFieldValueMatches(field, value),
        .chunker_text => if (std.mem.eql(u8, field, "separator")) isString(value) else isInteger(value),
        .chunker_audio => isInteger(value),
        .chunker_policy => if (std.mem.eql(u8, field, "audio_speaker_turns")) isBool(value) else isInteger(value),
        .chunker_outputs => if (std.mem.eql(u8, field, "targets")) createdValueMatchesShape(.chunker_output_targets, value) else isNonEmptyString(value),
        .chunker_output_targets, .chunker_output_windows => false,
        .chunker_output_target => chunkOutputTargetFieldValueMatches(field, value),
        .chunker_diarization => chunkDiarizationFieldValueMatches(field, value),
        .chunker_output_window => unsignedIntegerMatches(value, if (std.mem.eql(u8, field, "ordinal")) std.math.maxInt(u64) else std.math.maxInt(u32)),
        .chunker_embedding => if (std.mem.eql(u8, field, "dimensions")) isInteger(value) else if (std.mem.eql(u8, field, "execute") or std.mem.eql(u8, field, "allow_partial")) isBool(value) else isString(value),
        .index_execution => value == .object,
        .execution_policy => isInteger(value),
        .enrichment_neighbor_context => enrichmentNeighborContextFieldValueMatches(field, value),
        .enrichment_seed_mapping => enrichmentSeedMappingFieldValueMatches(field, value),
    };
}

fn enrichmentNeighborContextFieldValueMatches(field: []const u8, value: std.json.Value) bool {
    if (std.mem.eql(u8, field, "graph_index")) return isNonEmptyString(value);
    if (std.mem.eql(u8, field, "edge_types")) return isNonEmptyStringArray(value);
    if (std.mem.eql(u8, field, "direction"))
        return value == .string and
            (std.mem.eql(u8, value.string, "out") or
                std.mem.eql(u8, value.string, "in") or
                std.mem.eql(u8, value.string, "both"));
    if (std.mem.eql(u8, field, "limit")) return value == .integer and value.integer >= 1 and value.integer <= 64;
    return false;
}

/// `EnrichmentSeedMapping`: `artifact_seeds.canonicalMappingAlloc` owns which
/// formats fit which enrichment kind.
fn enrichmentSeedMappingFieldValueMatches(field: []const u8, value: std.json.Value) bool {
    if (std.mem.eql(u8, field, "field")) return isNonEmptyString(value);
    const allowed: []const []const u8 = if (std.mem.eql(u8, field, "format"))
        &.{ "auto", "text", "json", "vector", "chunk_vectors", "chunks" }
    else if (std.mem.eql(u8, field, "on_missing"))
        &.{ "generate", "fail", "pending" }
    else
        return false;
    if (value != .string) return false;
    for (allowed) |name| if (std.mem.eql(u8, value.string, name)) return true;
    return false;
}

fn graphMetricFieldValueMatches(field: []const u8, value: std.json.Value) bool {
    if (std.mem.eql(u8, field, "enabled")) return isBool(value);
    if (std.mem.eql(u8, field, "edge_filter")) return value == .object;
    if (std.mem.eql(u8, field, "max_iterations")) return value == .integer and value.integer > 0 and value.integer <= 1000;
    if (std.mem.eql(u8, field, "damping") or std.mem.eql(u8, field, "tolerance")) {
        const number: f64 = switch (value) {
            .integer => |v| @floatFromInt(v),
            .float => |v| v,
            else => return false,
        };
        return std.math.isFinite(number) and number > 0 and
            (!std.mem.eql(u8, field, "damping") or number < 1);
    }
    if (!isString(value)) return false;
    const allowed: []const []const u8 = if (std.mem.eql(u8, field, "refresh"))
        &.{ "background", "manual" }
    else
        &.{ "pagerank", "degree", "eigenvector", "hits_authority", "hits_hub" };
    for (allowed) |name| if (std.mem.eql(u8, value.string, name)) return true;
    return false;
}

fn providerFieldValueMatches(field: []const u8, value: std.json.Value) bool {
    if (std.mem.eql(u8, field, "models")) return isStringArray(value);
    if (std.mem.eql(u8, field, "dimension") or
        std.mem.eql(u8, field, "dimensions") or
        std.mem.eql(u8, field, "batch_size") or
        std.mem.eql(u8, field, "max_tokens") or
        std.mem.eql(u8, field, "top_k") or
        std.mem.eql(u8, field, "timeout")) return isInteger(value);
    if (std.mem.eql(u8, field, "strip_new_lines")) return isBool(value);
    if (std.mem.eql(u8, field, "temperature") or
        std.mem.eql(u8, field, "top_p") or
        std.mem.eql(u8, field, "frequency_penalty") or
        std.mem.eql(u8, field, "presence_penalty")) return isNumber(value);
    return isString(value);
}

fn enrichmentFieldValueMatches(field: []const u8, value: std.json.Value) bool {
    if (std.mem.eql(u8, field, "embedding_input")) return value == .string and
        (std.mem.eql(u8, value.string, "text") or std.mem.eql(u8, value.string, "pdf_page_images"));
    if (std.mem.eql(u8, field, "source")) return groupedSourceMatches(value);
    if (std.mem.eql(u8, field, "prior_context")) return priorContextMatches(value);
    if (std.mem.eql(u8, field, "expected_dims") or
        std.mem.eql(u8, field, "chunk_size") or
        std.mem.eql(u8, field, "chunk_overlap")) return isInteger(value);
    if (std.mem.eql(u8, field, "full_text_index")) return isBool(value);
    if (std.mem.eql(u8, field, "execution") or
        std.mem.eql(u8, field, "transcriber") or
        std.mem.eql(u8, field, "neighbor_context") or
        std.mem.eql(u8, field, "seed") or
        std.mem.eql(u8, field, "chunker")) return value == .object;
    if (std.mem.eql(u8, field, "vector_space")) return isNonEmptyString(value);
    return isString(value);
}

fn edgeTypeFieldValueMatches(field: []const u8, value: std.json.Value) bool {
    if (std.mem.eql(u8, field, "max_weight") or std.mem.eql(u8, field, "min_weight")) return isNumber(value);
    if (std.mem.eql(u8, field, "allow_self_loops")) return isBool(value);
    if (std.mem.eql(u8, field, "required_metadata")) return isStringArray(value);
    return isString(value);
}

fn graphResolverFieldValueMatches(field: []const u8, value: std.json.Value) bool {
    if (std.mem.eql(u8, field, "aliases")) {
        if (value != .array) return false;
        for (value.array.items) |alias| {
            if (alias != .object or alias.object.count() != 2) return false;
            if (!isNonEmptyString(alias.object.get("key") orelse return false) or
                !isNonEmptyString(alias.object.get("target") orelse return false)) return false;
        }
        return true;
    }
    if (std.mem.eql(u8, field, "scorer") or std.mem.eql(u8, field, "adjudicate") or std.mem.eql(u8, field, "suppress")) return value == .object;
    if (std.mem.eql(u8, field, "labels")) {
        if (value != .array) return false;
        for (value.array.items) |item| if (!isNonEmptyString(item)) return false;
        return true;
    }
    if (std.mem.eql(u8, field, "type_must_match") or std.mem.eql(u8, field, "promote")) return isBool(value);
    if (std.mem.eql(u8, field, "candidate_limit") or
        std.mem.eql(u8, field, "name_embedding_dims") or
        std.mem.eql(u8, field, "config_generation")) return isInteger(value);
    if (std.mem.eql(u8, field, "fusion_trust") or
        std.mem.eql(u8, field, "fusion_prior") or
        std.mem.eql(u8, field, "fusion_prior_weight") or
        std.mem.eql(u8, field, "min_confidence")) return isNumber(value);
    return isString(value);
}

fn graphNodeMappingFieldValueMatches(field: []const u8, value: std.json.Value) bool {
    // Sources identify stored documents; numeric constants are only valid
    // for targets, which can also identify external entities.
    if (std.mem.eql(u8, field, "source")) return isString(value);
    if (std.mem.eql(u8, field, "model")) {
        return value == .string and
            (std.mem.eql(u8, value.string, "document") or std.mem.eql(u8, value.string, "external"));
    }
    return isString(value) or isNumber(value);
}

fn graphEdgeMappingFieldValueMatches(field: []const u8, value: std.json.Value) bool {
    if (std.mem.eql(u8, field, "metadata")) return value == .object;
    return isString(value) or isNumber(value);
}

fn graphArtifactSourceFieldValueMatches(field: []const u8, value: std.json.Value) bool {
    if (std.mem.eql(u8, field, "format"))
        return value == .string and
            (std.mem.eql(u8, value.string, "extraction_relation") or
                std.mem.eql(u8, value.string, "extraction_graph"));
    if (std.mem.eql(u8, field, "artifact")) return isNonEmptyString(value);
    if (std.mem.eql(u8, field, "nodes") or
        std.mem.eql(u8, field, "edge") or
        std.mem.eql(u8, field, "context")) return value == .object;
    return isString(value);
}

fn graphArtifactFieldValueMatches(field: []const u8, value: std.json.Value) bool {
    if (std.mem.eql(u8, field, "kind"))
        return value == .string and std.mem.eql(u8, value.string, "asset");
    if (std.mem.eql(u8, field, "name")) return isNonEmptyString(value);
    if (std.mem.eql(u8, field, "source")) return value == .object;
    if (std.mem.eql(u8, field, "execution")) return value == .object;
    return isString(value);
}

fn graphArtifactProducerSourceFieldValueMatches(field: []const u8, value: std.json.Value) bool {
    if (std.mem.eql(u8, field, "type"))
        return value == .string and
            (std.mem.eql(u8, value.string, "field") or std.mem.eql(u8, value.string, "template"));
    return isNonEmptyString(value);
}

fn createdArrayMatchesShape(value: std.json.Value, min: usize, max: usize, item_shape: CreatedObjectShape) bool {
    if (value != .array or value.array.items.len < min or value.array.items.len > max) return false;
    for (value.array.items) |item| if (!createdValueMatchesShape(item_shape, item)) return false;
    return true;
}

fn unsignedIntegerMatches(value: std.json.Value, max: u64) bool {
    const number: u64 = switch (value) {
        .integer => |number| std.math.cast(u64, number) orelse return false,
        .number_string => |number| std.fmt.parseUnsigned(u64, number, 10) catch return false,
        else => return false,
    };
    return number <= max;
}

fn chunkOutputTargetFieldValueMatches(field: []const u8, value: std.json.Value) bool {
    if (std.mem.eql(u8, field, "kind")) return isString(value) and
        (std.mem.eql(u8, value.string, "embedding") or std.mem.eql(u8, value.string, "transcribe") or std.mem.eql(u8, value.string, "classify") or std.mem.eql(u8, value.string, "diarize"));
    if (std.mem.eql(u8, field, "name") or std.mem.eql(u8, field, "model")) return isNonEmptyString(value);
    if (std.mem.eql(u8, field, "execute") or std.mem.eql(u8, field, "required") or std.mem.eql(u8, field, "diarize")) return isBool(value);
    if (std.mem.eql(u8, field, "dimensions") or std.mem.eql(u8, field, "top_k")) return isInteger(value);
    if (std.mem.eql(u8, field, "skip_windows")) return createdValueMatchesShape(.chunker_output_windows, value);
    if (std.mem.eql(u8, field, "diarization")) return createdValueMatchesShape(.chunker_diarization, value);
    return isString(value);
}

fn chunkDiarizationFieldValueMatches(field: []const u8, value: std.json.Value) bool {
    if (std.mem.eql(u8, field, "model")) return isString(value);
    if (std.mem.eql(u8, field, "model_identity")) return isNonEmptyString(value);
    if (std.mem.eql(u8, field, "max_speakers")) return isInteger(value) and value.integer >= 1 and value.integer <= 64;
    const number: f64 = switch (value) {
        .integer => |v| @floatFromInt(v),
        .float => |v| v,
        else => return false,
    };
    return std.math.isFinite(number) and number >= 0 and number <= 1;
}

fn chunkerFieldValueMatches(field: []const u8, value: std.json.Value) bool {
    if (std.mem.eql(u8, field, "store_chunks")) return isBool(value);
    if (std.mem.eql(u8, field, "full_text_index") or
        std.mem.eql(u8, field, "text") or
        std.mem.eql(u8, field, "audio") or
        std.mem.eql(u8, field, "embedding") or
        std.mem.eql(u8, field, "outputs") or
        std.mem.eql(u8, field, "policy")) return value == .object;
    if (std.mem.eql(u8, field, "max_chunks")) return isInteger(value);
    if (std.mem.eql(u8, field, "threshold")) return isNumber(value);
    return isString(value);
}

fn isString(value: std.json.Value) bool {
    return value == .string;
}

fn isNonEmptyString(value: std.json.Value) bool {
    return value == .string and value.string.len > 0;
}

fn isInteger(value: std.json.Value) bool {
    return value == .integer;
}

fn isNumber(value: std.json.Value) bool {
    return value == .integer or value == .float;
}

fn isBool(value: std.json.Value) bool {
    return value == .bool;
}

fn isStringArray(value: std.json.Value) bool {
    if (value != .array) return false;
    for (value.array.items) |item| {
        if (item != .string) return false;
    }
    return true;
}

fn isNonEmptyStringArray(value: std.json.Value) bool {
    if (value != .array) return false;
    for (value.array.items) |item| {
        if (item != .string or item.string.len == 0) return false;
    }
    return true;
}

pub fn isAllowedChunkerField(field: []const u8) bool {
    return std.mem.eql(u8, field, "api_url") or
        std.mem.eql(u8, field, "model") or
        std.mem.eql(u8, field, "provider") or
        std.mem.eql(u8, field, "store_chunks") or
        std.mem.eql(u8, field, "full_text_index") or
        std.mem.eql(u8, field, "max_chunks") or
        std.mem.eql(u8, field, "threshold") or
        std.mem.eql(u8, field, "text") or
        std.mem.eql(u8, field, "audio") or
        std.mem.eql(u8, field, "embedding") or
        std.mem.eql(u8, field, "outputs") or
        std.mem.eql(u8, field, "policy");
}

pub fn isAllowedChunkEmbeddingField(field: []const u8) bool {
    inline for (.{ "model", "model_identity", "task_type", "dimensions", "execute", "allow_partial" }) |allowed|
        if (std.mem.eql(u8, field, allowed)) return true;
    return false;
}

pub fn isAllowedMediaChunkPolicyField(field: []const u8) bool {
    inline for (.{ "max_text_bytes", "target_tokens", "overlap_tokens", "window_ns", "overlap_ns", "step_ns", "video_hold", "max_frames", "tile_width", "tile_height", "tile_overlap", "audio_speaker_turns", "audio_pause_ns", "audio_pause_search_ns", "audio_silence_milli" }) |allowed|
        if (std.mem.eql(u8, field, allowed)) return true;
    return false;
}

pub fn isAllowedChunkerTextField(field: []const u8) bool {
    return std.mem.eql(u8, field, "target_tokens") or
        std.mem.eql(u8, field, "overlap_tokens") or
        std.mem.eql(u8, field, "min_chars") or
        std.mem.eql(u8, field, "separator");
}

pub fn isAllowedChunkerAudioField(field: []const u8) bool {
    return std.mem.eql(u8, field, "window_duration_ms") or
        std.mem.eql(u8, field, "overlap_duration_ms");
}

pub fn isAllowedEdgeTypeField(field: []const u8) bool {
    return std.mem.eql(u8, field, "name") or
        std.mem.eql(u8, field, "field") or
        std.mem.eql(u8, field, "topology") or
        std.mem.eql(u8, field, "max_weight") or
        std.mem.eql(u8, field, "min_weight") or
        std.mem.eql(u8, field, "allow_self_loops") or
        std.mem.eql(u8, field, "required_metadata");
}

pub fn isAllowedGraphArtifactSourceField(field: []const u8) bool {
    return std.mem.eql(u8, field, "artifact") or
        std.mem.eql(u8, field, "path") or
        std.mem.eql(u8, field, "format") or
        std.mem.eql(u8, field, "mention_edge_type") or
        std.mem.eql(u8, field, "nodes") or
        std.mem.eql(u8, field, "edge") or
        std.mem.eql(u8, field, "context");
}

pub fn isAllowedGraphNodeMappingField(field: []const u8) bool {
    return std.mem.eql(u8, field, "model") or
        std.mem.eql(u8, field, "source") or
        std.mem.eql(u8, field, "target");
}

pub fn isAllowedGraphEdgeMappingField(field: []const u8) bool {
    if (std.mem.eql(u8, field, "edge_id")) return true;
    return std.mem.eql(u8, field, "type") or
        std.mem.eql(u8, field, "weight") or
        std.mem.eql(u8, field, "metadata");
}

pub fn isAllowedGraphContextField(field: []const u8) bool {
    return std.mem.eql(u8, field, "doc_fields");
}

pub fn isAllowedGraphArtifactRequestField(field: []const u8) bool {
    return isAllowedCreatedGraphArtifactField(field) or std.mem.eql(u8, field, "producer_json") or std.mem.eql(u8, field, "producer");
}

pub fn isAllowedCreatedGraphArtifactField(field: []const u8) bool {
    return std.mem.eql(u8, field, "name") or
        std.mem.eql(u8, field, "kind") or
        std.mem.eql(u8, field, "source") or
        std.mem.eql(u8, field, "content_type") or
        std.mem.eql(u8, field, "execution");
}

pub fn isAllowedGraphResolverField(field: []const u8) bool {
    return std.mem.eql(u8, field, "name") or
        std.mem.eql(u8, field, "table") or
        std.mem.eql(u8, field, "source_artifact") or
        std.mem.eql(u8, field, "source_artifact_kind") or
        std.mem.eql(u8, field, "resolution_artifact") or
        std.mem.eql(u8, field, "key_template") or
        std.mem.eql(u8, field, "aliases") or
        std.mem.eql(u8, field, "promote") or
        std.mem.eql(u8, field, "labels") or
        std.mem.eql(u8, field, "type_must_match") or
        std.mem.eql(u8, field, "adjudicate") or
        std.mem.eql(u8, field, "suppress") or
        std.mem.eql(u8, field, "scorer") or
        std.mem.eql(u8, field, "scorer_json") or
        std.mem.eql(u8, field, "candidate_search") or
        std.mem.eql(u8, field, "candidate_key_prefix") or
        std.mem.eql(u8, field, "candidate_ann_index") or
        std.mem.eql(u8, field, "candidate_limit") or
        std.mem.eql(u8, field, "name_embedding") or
        std.mem.eql(u8, field, "name_embedding_dims") or
        std.mem.eql(u8, field, "fusion_combine") or
        std.mem.eql(u8, field, "fusion_trust") or
        std.mem.eql(u8, field, "fusion_prior") or
        std.mem.eql(u8, field, "fusion_prior_weight") or
        std.mem.eql(u8, field, "min_confidence") or
        std.mem.eql(u8, field, "config_generation");
}

pub fn isAllowedCreatedEnrichmentField(field: []const u8) bool {
    return std.mem.eql(u8, field, "name") or
        std.mem.eql(u8, field, "kind") or
        std.mem.eql(u8, field, "field") or
        std.mem.eql(u8, field, "template") or
        std.mem.eql(u8, field, "source_artifact_name") or
        std.mem.eql(u8, field, "source") or
        std.mem.eql(u8, field, "prior_context") or
        std.mem.eql(u8, field, "embedding_input") or
        std.mem.eql(u8, field, "expected_dims") or
        std.mem.eql(u8, field, "vector_space") or
        std.mem.eql(u8, field, "chunk_size") or
        std.mem.eql(u8, field, "chunk_overlap") or
        std.mem.eql(u8, field, "chunker") or
        std.mem.eql(u8, field, "chunker_json") or
        std.mem.eql(u8, field, "full_text_index") or
        std.mem.eql(u8, field, "content_type") or
        std.mem.eql(u8, field, "neighbor_context") or
        std.mem.eql(u8, field, "seed") or
        std.mem.eql(u8, field, "execution");
}

pub fn isAllowedEnrichmentSeedMappingField(field: []const u8) bool {
    return std.mem.eql(u8, field, "field") or
        std.mem.eql(u8, field, "format") or
        std.mem.eql(u8, field, "on_missing");
}

pub fn isAllowedEnrichmentNeighborContextField(field: []const u8) bool {
    return std.mem.eql(u8, field, "graph_index") or
        std.mem.eql(u8, field, "edge_types") or
        std.mem.eql(u8, field, "direction") or
        std.mem.eql(u8, field, "limit");
}

/// Request-only enrichment fields: `producer_json` is write-only, and the
/// `transcriber` shorthand is expanded into it at admission, so neither
/// appears on a created enrichment.
pub fn isAllowedEnrichmentRequestField(field: []const u8) bool {
    return isAllowedCreatedEnrichmentField(field) or
        std.mem.eql(u8, field, "producer") or
        std.mem.eql(u8, field, "producer_json") or
        std.mem.eql(u8, field, "transcriber");
}

pub fn isAllowedIndexExecutionField(field: []const u8) bool {
    return std.mem.eql(u8, field, "chunking") or std.mem.eql(u8, field, "embedding");
}

pub fn isAllowedExecutionPolicyField(field: []const u8) bool {
    return std.mem.eql(u8, field, "max_output_tokens_per_item") or
        std.mem.eql(u8, field, "max_encoded_bytes_per_attachment") or
        std.mem.eql(u8, field, "max_ocr_recovery_regions") or
        std.mem.eql(u8, field, "batch_items") or
        std.mem.eql(u8, field, "batch_bytes") or
        std.mem.eql(u8, field, "max_document_pages");
}

fn isCommonField(field: []const u8) bool {
    return std.mem.eql(u8, field, "name") or
        std.mem.eql(u8, field, "type") or
        std.mem.eql(u8, field, "description") or
        std.mem.eql(u8, field, "version") or
        std.mem.eql(u8, field, "enrichments");
}

fn groupedSourceMatches(value: std.json.Value) bool {
    if (value != .object) return false;
    inline for (.{ "group_by", "order_by", "field" }) |name| {
        const field = value.object.get(name) orelse return false;
        if (!isNonEmptyString(field) or field.string.len > 1024) return false;
    }
    var it = value.object.iterator();
    while (it.next()) |entry| {
        const name = entry.key_ptr.*;
        const field = entry.value_ptr.*;
        if (std.mem.eql(u8, name, "group_by") or std.mem.eql(u8, name, "order_by") or std.mem.eql(u8, name, "field")) continue;
        if (std.mem.eql(u8, name, "segment_by")) {
            if (field != .null and (!isNonEmptyString(field) or field.string.len > 1024)) return false;
            continue;
        }
        if (std.mem.eql(u8, name, "filter")) {
            if (field != .null and field != .object) return false;
            continue;
        }
        if (std.mem.eql(u8, name, "max_bytes") or std.mem.eql(u8, name, "max_members") or std.mem.eql(u8, name, "window_ordinals")) {
            const max: i64 = if (std.mem.eql(u8, name, "max_bytes")) 4 * 1024 * 1024 else 4096;
            if (field != .integer or field.integer <= 0 or field.integer > max) return false;
            continue;
        }
        return false;
    }
    return true;
}
fn priorContextMatches(value: std.json.Value) bool {
    if (value != .object or !isNonEmptyString(value.object.get("artifact") orelse return false) or !isNonEmptyString(value.object.get("render") orelse return false)) return false;
    var it = value.object.iterator();
    while (it.next()) |entry| {
        const name = entry.key_ptr.*;
        const field = entry.value_ptr.*;
        if (std.mem.eql(u8, name, "artifact") or std.mem.eql(u8, name, "render")) {
            if (!isNonEmptyString(field) or field.string.len > (if (std.mem.eql(u8, name, "artifact")) @as(usize, 256) else 65536)) return false;
            continue;
        }
        const max: i64 = if (std.mem.eql(u8, name, "max_items")) 256 else if (std.mem.eql(u8, name, "max_bytes")) 1024 * 1024 else if (std.mem.eql(u8, name, "horizon_segments")) 128 else return false;
        if (field != .integer or field.integer <= 0 or field.integer > max) return false;
    }
    return true;
}
