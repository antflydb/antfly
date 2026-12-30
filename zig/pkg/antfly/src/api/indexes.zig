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
const ant_json = @import("antfly-json");
const metadata_api = @import("../metadata/api.zig");
const metadata_table_manager = @import("../metadata/table_manager.zig");
const metadata_transition_state = @import("../metadata/transition_state.zig");
const raft_reconciler = @import("../raft/reconciler.zig");
const db_mod = @import("antfly_local_sources").storage_db_selected_root.db;
const tables_api = @import("tables.zig");
const runtime_status = @import("antfly_local_sources").api_runtime_status;
const coverage_policy_mod = @import("antfly_local_sources").api_coverage_policy;
const json_helpers = @import("antfly_local_sources").api_json_helpers;
const managed_embedder = @import("antfly_local_sources").inference_managed_embedder;
const internal_keys = @import("antfly_local_sources").storage_internal_keys;
const document_content_hash = @import("antfly_local_sources").storage_db_document_content_hash;
const indexes_openapi = @import("antfly_indexes_openapi");
const chunking_openapi = @import("antfly_chunking_openapi");
const chunking_api_openapi = @import("antfly_chunking_api_openapi");
const enrichment_config_validation = @import("antfly_local_sources").storage_db_enrichment_config_validation;
const query_contract = @import("antfly_local_sources").api_query_contract;
const public_index_contract = @import("public_index_contract.zig");
const index_repair_status = @import("antfly_local_sources").common_index_repair_status;
const credential_safety = @import("antfly_local_sources").common_credential_safety;
const table_index_config = @import("antfly_local_sources").api_table_index_config;

pub fn encodeGraphMetricStatusResponse(
    alloc: std.mem.Allocator,
    status: db_mod.types.GraphMetricStatus,
) ![]u8 {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const public_status = try query_contract.toOpenApiGraphMetricStatus(arena.allocator(), status);
    return try std.json.Stringify.valueAlloc(alloc, .{ .status = public_status }, .{ .emit_null_optional_fields = false });
}

pub fn parseCreateIndexRequest(alloc: std.mem.Allocator, body: []const u8) ![]u8 {
    if (body.len == 0) return error.InvalidCreateIndexRequest;
    var parsed = try ant_json.parseFromSlice(ant_json.Value, alloc, body, .{});
    defer parsed.deinit();
    switch (parsed.value) {
        .object => {},
        else => return error.InvalidCreateIndexRequest,
    }
    try coverage_policy_mod.validateIndexRecipeFields(parsed.value);
    coverage_policy_mod.validateIndexConfig(parsed.value) catch return error.InvalidCreateIndexRequest;
    return try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(parsed.value, .{})});
}

pub fn addIndexToTableIndexesJson(
    alloc: std.mem.Allocator,
    current_indexes_json: []const u8,
    index_name: []const u8,
    index_json: []const u8,
) ![]u8 {
    return try addIndexToTableIndexesJsonWithIo(
        alloc,
        std.Io.Threaded.global_single_threaded.io(),
        current_indexes_json,
        index_name,
        index_json,
    );
}

pub fn addIndexToTableIndexesJsonWithIo(
    alloc: std.mem.Allocator,
    io: std.Io,
    current_indexes_json: []const u8,
    index_name: []const u8,
    index_json: []const u8,
) ![]u8 {
    // Compose new physical consumers with the current privacy graph in the
    // same table CAS. Existing protected consumers are immutable through this
    // endpoint; migration creates B, waits for completeness, then swaps A's alias.
    const privacy = @import("antfly_local_sources").privacy_catalog;
    try privacy.validateUserConfiguration(alloc, index_json);
    if (@import("antfly_local_sources").api_index_metadata.isOpaqueEntry(index_name) or
        !@import("antfly_local_sources").api_index_metadata.isValidIndexName(index_name)) return error.InvalidCreateIndexRequest;
    var current = try ant_json.parseFromSlice(ant_json.Value, alloc, current_indexes_json, .{});
    defer current.deinit();
    if (current.value != .object) return error.InvalidTableIndexMetadata;
    var config = try ant_json.parseFromSlice(ant_json.Value, alloc, index_json, .{});
    defer config.deinit();
    if (config.value != .object) return error.InvalidCreateIndexRequest;
    if (try privacy.current(alloc, current.value)) |owned| {
        var resource = owned;
        defer resource.deinit();
        if (resource.value.policy.mode == .redact_for_search_and_ai) {
            if (std.mem.startsWith(u8, index_name, "_privacy_") or
                @import("antfly_local_sources").api_index_metadata.isOpaqueEntry(index_name)) return error.PrivacyManagedGraph;
            if (current.value.object.contains(index_name)) {
                var logical_root = try ant_json.parseFromSlice(ant_json.Value, alloc, resource.value.unprotected_indexes_json, .{});
                defer logical_root.deinit();
                const existing = logical_root.value.object.get(index_name) orelse return error.PrivacyManagedGraph;
                if (!try equivalentIndexConfigValues(alloc, index_name, existing, config.value)) return error.PrivacyManagedGraph;
                return alloc.dupe(u8, current_indexes_json);
            }
            if (current.value.object.get(@import("antfly_local_sources").api_index_metadata.aliases.key)) |bindings| {
                if (bindings != .object) return error.InvalidTableIndexMetadata;
                if (bindings.object.contains(index_name)) return error.IndexAliasNameConflict;
            }
            const logical = try addIndexToTableIndexesJsonWithIo(alloc, io, resource.value.unprotected_indexes_json, index_name, index_json);
            defer alloc.free(logical);
            var replacement = resource.value;
            replacement.unprotected_indexes_json = logical;
            return try privacy.install(alloc, current_indexes_json, replacement);
        }
    }
    try @import("antfly_local_sources").privacy_catalog.ensureUserMutation(alloc, current_indexes_json, index_name);
    if (@import("antfly_local_sources").api_index_metadata.isOpaqueEntry(index_name)) return error.InvalidCreateIndexRequest;

    const root = switch (current.value) {
        .object => |object| object,
        else => return error.InvalidTableIndexMetadata,
    };
    if (config.value != .object) return error.InvalidCreateIndexRequest;
    if (root.get(index_name)) |existing| {
        if (!try equivalentIndexConfigValues(alloc, index_name, existing, config.value))
            try @import("antfly_local_sources").api_index_metadata.aliases.ensureUnreferenced(alloc, current_indexes_json, index_name);
    }
    if (root.get(@import("antfly_local_sources").api_index_metadata.aliases.key)) |aliases| {
        if (aliases != .object) return error.InvalidTableIndexMetadata;
        if (aliases.object.contains(index_name)) return error.IndexAliasNameConflict;
    }

    const stored_config = storedIndexConfigForMutationAlloc(
        alloc,
        io,
        index_name,
        root.get(index_name),
        config.value,
    ) catch return error.InvalidCreateIndexRequest;
    defer alloc.free(stored_config);

    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    try out.append(alloc, '{');

    var first = true;
    var it = root.iterator();
    while (it.next()) |entry| {
        if (std.mem.eql(u8, entry.key_ptr.*, index_name)) continue;
        if (!first) try out.append(alloc, ',');
        first = false;
        try appendJsonString(alloc, &out, entry.key_ptr.*);
        try out.append(alloc, ':');
        const encoded = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(entry.value_ptr.*, .{})});
        defer alloc.free(encoded);
        try out.appendSlice(alloc, encoded);
    }

    if (!first) try out.append(alloc, ',');
    try appendJsonString(alloc, &out, index_name);
    try out.append(alloc, ':');
    try out.appendSlice(alloc, stored_config);
    try out.append(alloc, '}');
    return try @import("antfly_local_sources").storage_db_resolver_curation.retainRetiredMetadata(alloc, current_indexes_json, out.items);
}

/// Compute a replacement catalog definition from a single snapshot. Callers
/// must compare and swap the original definition before sending the control.
pub fn prepareGraphMetricControl(
    a: std.mem.Allocator,
    indexes_json: []const u8,
    index_name: []const u8,
    metric_name: []const u8,
    paused: bool,
) !struct { indexes_json: []u8, decision: db_mod.types.GraphMetricControl } {
    var root = try ant_json.parseFromSliceLeaky(ant_json.Value, a, indexes_json, .{});
    if (root != .object) return error.InvalidTableIndexMetadata;
    const index = root.object.getPtr(index_name) orelse return error.IndexNotFound;
    if (index.* != .object) return error.IndexNotFound;
    const kind = index.object.get("type") orelse return error.IndexNotFound;
    if (kind != .string or !std.mem.eql(u8, kind.string, "graph")) return error.IndexNotFound;
    const metrics = index.object.get("metrics") orelse return error.MetricNotReady;
    if (metrics != .object) return error.InvalidTableIndexMetadata;
    const metric = metrics.object.get(metric_name) orelse return error.MetricNotReady;
    if (metric != .object) return error.MetricNotReady;
    if (metric.object.get("enabled")) |enabled| if (enabled != .bool or !enabled.bool) return error.MetricNotReady;
    const generation = (try indexRuntimeIdentity(a, index_name, index.*) orelse return error.TableGenerationChanged).incarnation;
    const field = coverage_policy_mod.metric_controls_field;
    var controls = index.object.get(field) orelse std.json.Value{ .object = .empty };
    if (controls != .object) return error.InvalidTableIndexMetadata;
    var latest: u64 = 0;
    for (controls.object.values()) |value| {
        const previous = try record_reader.parseFromValueLeaky(db_mod.types.GraphMetricControl, a, value, .{});
        latest = @max(latest, previous.revision);
    }
    const decision: db_mod.types.GraphMetricControl = .{ .incarnation = generation, .revision = try std.math.add(u64, latest, 1), .paused = paused };
    const encoded = try std.json.Stringify.valueAlloc(a, decision, .{});
    try controls.object.put(a, metric_name, try ant_json.parseFromSliceLeaky(ant_json.Value, a, encoded, .{}));
    try index.object.put(a, field, controls);
    return .{ .indexes_json = try std.json.Stringify.valueAlloc(a, root, .{}), .decision = decision };
}

// A same-generation DDL retry cannot reset maintenance state or reuse its
// revision for a different decision. Replacements get a new incarnation.
fn reuseIndexIncarnation(alloc: std.mem.Allocator, current: std.json.Value, requested: std.json.Value, generation: u64) ![]u8 {
    const field = coverage_policy_mod.metric_controls_field;
    const controls = current.object.get(field) orelse return coverage_policy_mod.withIncarnationAlloc(alloc, requested, generation);
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    // Validate the caller's public fields before attaching trusted state.
    const encoded = try coverage_policy_mod.withIncarnationAlloc(a, requested, generation);
    var retained = try ant_json.parseFromSliceLeaky(ant_json.Value, a, encoded, .{});
    try retained.object.put(a, field, controls);
    return std.json.Stringify.valueAlloc(alloc, retained, .{});
}

fn storedIndexConfigForMutationAlloc(
    alloc: std.mem.Allocator,
    io: std.Io,
    index_name: []const u8,
    existing: ?std.json.Value,
    requested: std.json.Value,
) ![]u8 {
    try coverage_policy_mod.validateStoredIndexConfig(requested);
    if (coverage_policy_mod.incarnation(requested) != null) {
        return try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(requested, .{})});
    }
    if (existing) |current| {
        if (@import("antfly_local_sources").api_index_metadata.declaresDag(requested)) {
            const old = try table_index_config.extractIndexConfigJson(alloc, index_name, current);
            defer alloc.free(old);
            const next = try table_index_config.extractIndexConfigJson(alloc, index_name, requested);
            defer alloc.free(next);
            if (try @import("antfly_local_sources").api_index_metadata.isDagPromotion(alloc, old, next)) {
                const generation = coverage_policy_mod.incarnation(current) orelse internal_keys.derivedCoverageGeneration(old);
                return reuseIndexIncarnation(alloc, current, requested, generation);
            }
        }
        if (coverage_policy_mod.incarnation(current)) |current_incarnation| {
            const exact_match = try equivalentIndexConfigValues(alloc, index_name, current, requested);
            const output_match = if (exact_match)
                true
            else
                equivalentDerivedOutputConfig(alloc, index_name, current, requested);
            if (output_match) {
                return try reuseIndexIncarnation(alloc, current, requested, current_incarnation);
            }
        }
    }
    return try coverage_policy_mod.withFreshIncarnationAllocWithIo(alloc, io, requested);
}

fn equivalentDerivedOutputConfig(
    alloc: std.mem.Allocator,
    index_name: []const u8,
    lhs: std.json.Value,
    rhs: std.json.Value,
) bool {
    const lhs_fingerprint = expectedCoverageConfigHash(alloc, index_name, lhs) catch return false;
    const rhs_fingerprint = expectedCoverageConfigHash(alloc, index_name, rhs) catch return false;
    return lhs_fingerprint == rhs_fingerprint;
}

fn equivalentIndexConfigValues(
    alloc: std.mem.Allocator,
    index_name: []const u8,
    lhs: std.json.Value,
    rhs: std.json.Value,
) !bool {
    const lhs_json = try canonicalIndexConfigJson(alloc, index_name, lhs);
    defer alloc.free(lhs_json);
    const rhs_json = try canonicalIndexConfigJson(alloc, index_name, rhs);
    defer alloc.free(rhs_json);
    var lhs_parsed = try ant_json.parseFromSlice(ant_json.Value, alloc, lhs_json, .{});
    defer lhs_parsed.deinit();
    var rhs_parsed = try ant_json.parseFromSlice(ant_json.Value, alloc, rhs_json, .{});
    defer rhs_parsed.deinit();
    return json_helpers.jsonValuesEqual(lhs_parsed.value, rhs_parsed.value);
}

pub fn storedIndexConfigJsonAlloc(
    alloc: std.mem.Allocator,
    indexes_json: []const u8,
    index_name: []const u8,
) !?[]u8 {
    var lookup = (try lookupSingleIndexConfig(alloc, indexes_json, index_name)) orelse return null;
    defer lookup.deinit();
    return try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(lookup.config, .{})});
}

pub fn removeIndexFromTableIndexesJson(
    alloc: std.mem.Allocator,
    current_indexes_json: []const u8,
    index_name: []const u8,
) !?[]u8 {
    try @import("antfly_local_sources").api_index_metadata.aliases.ensureUnreferenced(alloc, current_indexes_json, index_name);
    const privacy = @import("antfly_local_sources").privacy_catalog;
    var live = try ant_json.parseFromSlice(ant_json.Value, alloc, current_indexes_json, .{});
    defer live.deinit();
    if (try privacy.current(alloc, live.value)) |owned| {
        var resource = owned;
        defer resource.deinit();
        if (resource.value.policy.mode == .redact_for_search_and_ai) {
            if (std.mem.startsWith(u8, index_name, "_privacy_") or
                @import("antfly_local_sources").api_index_metadata.isOpaqueEntry(index_name)) return error.PrivacyManagedGraph;
            if (!live.value.object.contains(index_name)) return null;
            var declarations = try ant_json.parseFromSlice(ant_json.Value, alloc, resource.value.unprotected_indexes_json, .{});
            defer declarations.deinit();
            // Synthesized serving guards are owned by privacy, not by index DDL.
            if (!declarations.value.object.contains(index_name)) return error.PrivacyManagedGraph;
            const logical = (try removeIndexFromTableIndexesJson(alloc, resource.value.unprotected_indexes_json, index_name)) orelse return null;
            defer alloc.free(logical);
            var replacement = resource.value;
            replacement.unprotected_indexes_json = logical;
            const updated = try privacy.install(alloc, current_indexes_json, replacement);
            errdefer alloc.free(updated);
            var result = try ant_json.parseFromSlice(ant_json.Value, alloc, updated, .{});
            defer result.deinit();
            if (result.value.object.contains(index_name)) return error.PrivacyManagedGraph;
            try validateArtifactEnrichmentsForTableIndexesJson(alloc, updated);
            try @import("antfly_local_sources").api_index_metadata.aliases.validateDependencyMutation(alloc, current_indexes_json, updated);
            return updated;
        }
    }
    try @import("antfly_local_sources").privacy_catalog.ensureUserMutation(alloc, current_indexes_json, index_name);
    if (@import("antfly_local_sources").api_index_metadata.isOpaqueEntry(index_name)) return error.ExtensionOwnedObject;
    var current = try ant_json.parseFromSlice(ant_json.Value, alloc, current_indexes_json, .{});
    defer current.deinit();

    const root = switch (current.value) {
        .object => |object| object,
        else => return error.InvalidTableIndexMetadata,
    };
    if (!root.contains(index_name)) return null;

    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    try out.append(alloc, '{');

    var first = true;
    var it = root.iterator();
    while (it.next()) |entry| {
        if (std.mem.eql(u8, entry.key_ptr.*, index_name)) continue;
        if (!first) try out.append(alloc, ',');
        first = false;
        try appendJsonString(alloc, &out, entry.key_ptr.*);
        try out.append(alloc, ':');
        const encoded = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(entry.value_ptr.*, .{})});
        defer alloc.free(encoded);
        try out.appendSlice(alloc, encoded);
    }

    try out.append(alloc, '}');
    return try @import("antfly_local_sources").storage_db_resolver_curation.retainRetiredMetadata(alloc, current_indexes_json, out.items);
}

/// Resolve the same admitted, credential-free producer that inline collection
/// inherits from an owning index. A table-wide declaration must retain that
/// provenance instead of becoming a producer-less copy of an executable artifact.
fn inheritedInlineEmbeddingProducerAlloc(alloc: std.mem.Allocator, root: std.json.ObjectMap, name: []const u8, replacement: std.json.Value) !?[]u8 {
    const kind = replacement.object.get("kind") orelse return null;
    if (kind != .string or !std.mem.eql(u8, kind.string, "embedding")) return null;
    if (replacement.object.get("producer") != null) return null;
    if (replacement.object.get("producer_json")) |producer| {
        if (producer != .string or producer.string.len != 0) return null;
    }
    var inherited: ?[]u8 = null;
    errdefer if (inherited) |value| alloc.free(value);
    var entries = root.iterator();
    while (entries.next()) |entry| {
        const index = entry.value_ptr.*;
        if (index != .object or index.object.get("embedder") == null) continue;
        const index_type = index.object.get("type") orelse continue;
        if (index_type != .string or !std.mem.eql(u8, index_type.string, "embeddings")) continue;
        const definitions = index.object.get("enrichments") orelse continue;
        if (definitions != .array) continue;
        for (definitions.array.items) |definition| {
            if (!enrichmentValueNameEquals(definition, name)) continue;
            const candidate = try managed_embedder.embeddingCatalogSemanticProducerJsonAllocWithOptions(alloc, index, .{});
            defer alloc.free(candidate);
            if (inherited) |prior| {
                if (!try enrichment_config_validation.producerJsonValuesEqual(alloc, prior, candidate)) return error.ConflictingEnrichmentConfig;
            } else inherited = try alloc.dupe(u8, candidate);
        }
    }
    return inherited;
}

fn isPdfPageProducer(config: std.json.Value) bool {
    if (config != .object) return false;
    const input = config.object.get("embedding_input") orelse return false;
    return input == .string and std.mem.eql(u8, input.string, "pdf_page_images");
}

// The table definition CAS must reject a change that its existing shard
// indexes cannot apply. Include declarations installed inline with an index.
fn validateEmbeddingCardinality(root: std.json.ObjectMap, name: []const u8, replacement: std.json.Value) !void {
    const kind = replacement.object.get("kind") orelse return;
    if (kind != .string or !std.mem.eql(u8, kind.string, "embedding")) return;
    var consumed = false;
    var previous_pdf = false;
    var entries = root.iterator();
    while (entries.next()) |entry| {
        const value = entry.value_ptr.*;
        const definitions = if (value == .object) value.object.get("enrichments") else if (std.mem.eql(u8, entry.key_ptr.*, "enrichments")) value else null;
        if (definitions) |items| if (items == .array) {
            for (items.array.items) |config| if (enrichmentValueNameEquals(config, name)) {
                previous_pdf = previous_pdf or isPdfPageProducer(config);
            };
        };
        if (value != .object or inferIndexType(entry.key_ptr.*, value) != .embeddings or embeddingsIsSparse(value)) continue;
        var sources: [64][]const u8 = undefined;
        for (configuredArtifactSourceNames(entry.key_ptr.*, value, .embeddings, &sources)) |source| {
            if (std.mem.eql(u8, source, name)) consumed = true;
        }
    }
    if (consumed and previous_pdf != isPdfPageProducer(replacement)) return error.EnrichmentInUse;
}

pub fn addEnrichmentToTableIndexesJson(
    alloc: std.mem.Allocator,
    current_indexes_json: []const u8,
    enrichment_name: []const u8,
    enrichment_json: []const u8,
) ![]u8 {
    const admitted = try addEnrichmentWithProviderBinding(alloc, current_indexes_json, enrichment_name, enrichment_json, null, false);
    alloc.free(admitted.enrichment_json);
    return admitted.indexes_json;
}

pub const AdmittedEnrichment = struct {
    indexes_json: []u8,
    enrichment_json: []u8,
    replaces_existing: bool,
};

pub fn addEnrichmentWithProviderBinding(
    alloc: std.mem.Allocator,
    current_indexes_json: []const u8,
    enrichment_name: []const u8,
    enrichment_json: []const u8,
    binding: ?@import("httpx").EquivalentRoute,
    create_only: bool,
) !AdmittedEnrichment {
    try @import("antfly_local_sources").privacy_catalog.ensureUserMutation(alloc, current_indexes_json, enrichment_name);
    try @import("antfly_local_sources").privacy_catalog.validateUserConfiguration(alloc, enrichment_json);
    try validateEnrichmentConfigName(alloc, enrichment_name, enrichment_json);
    var current = try ant_json.parseFromSlice(ant_json.Value, alloc, current_indexes_json, .{});
    defer current.deinit();
    var config = ant_json.parseFromSlice(ant_json.Value, alloc, enrichment_json, .{}) catch return error.InvalidExtensionEnrichment;
    defer config.deinit();

    const root = switch (current.value) {
        .object => |object| object,
        else => return error.InvalidTableIndexMetadata,
    };
    if (config.value != .object) return error.InvalidExtensionEnrichment;
    // Check the exact snapshot used as the expected value for catalog CAS.
    // Inline declarations and table-level declarations share a namespace.
    const replaces_existing = existing: {
        var entries = root.iterator();
        while (entries.next()) |entry| {
            const value = entry.value_ptr.*;
            const definitions = if (value == .object) value.object.get("enrichments") else if (std.mem.eql(u8, entry.key_ptr.*, "enrichments")) value else null;
            if (definitions) |items| if (items == .array) {
                for (items.array.items) |item| if (enrichmentValueNameEquals(item, enrichment_name)) break :existing true;
            };
        }
        break :existing false;
    };
    if (create_only and replaces_existing) return error.ArtifactAlreadyExists;
    try validateEmbeddingCardinality(root, enrichment_name, config.value);
    try @import("enrichment_catalog_update.zig").inheritProducer(config.arena.allocator(), root, enrichment_name, &config.value);
    const inherited_producer = try inheritedInlineEmbeddingProducerAlloc(alloc, root, enrichment_name, config.value);
    defer if (inherited_producer) |value| alloc.free(value);
    if (inherited_producer) |value| try config.value.object.put(config.arena.allocator(), "producer_json", .{ .string = value });
    if (binding) |b| try @import("enrichment_catalog_update.zig").reuseProducer(config.arena.allocator(), root, enrichment_name, &config.value, .{ .logical = b.logical, .transport = b.transport });
    _ = @import("enrichment_catalog_update.zig").replaceInline(root, enrichment_name, config.value);

    const admitted_json = try std.json.Stringify.valueAlloc(alloc, config.value, .{});
    errdefer alloc.free(admitted_json);
    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    try out.append(alloc, '{');

    var first = true;
    var wrote_enrichments = false;
    var it = root.iterator();
    while (it.next()) |entry| {
        if (!first) try out.append(alloc, ',');
        first = false;

        if (std.mem.eql(u8, entry.key_ptr.*, "enrichments")) {
            wrote_enrichments = true;
            try appendJsonString(alloc, &out, "enrichments");
            try out.append(alloc, ':');
            try appendEnrichmentArrayWithReplacement(alloc, &out, entry.value_ptr.*, enrichment_name, admitted_json);
            continue;
        }

        try appendJsonString(alloc, &out, entry.key_ptr.*);
        try out.append(alloc, ':');
        try appendJsonValue(alloc, &out, entry.value_ptr.*);
    }

    if (!wrote_enrichments) {
        if (!first) try out.append(alloc, ',');
        try appendJsonString(alloc, &out, "enrichments");
        try out.appendSlice(alloc, ":[");
        try out.appendSlice(alloc, admitted_json);
        try out.append(alloc, ']');
    }

    try out.append(alloc, '}');
    return .{ .indexes_json = try out.toOwnedSlice(alloc), .enrichment_json = admitted_json, .replaces_existing = replaces_existing };
}

pub fn removeEnrichmentFromTableIndexesJson(
    alloc: std.mem.Allocator,
    current_indexes_json: []const u8,
    enrichment_name: []const u8,
) !?[]u8 {
    try @import("antfly_local_sources").privacy_catalog.ensureUserMutation(alloc, current_indexes_json, enrichment_name);
    var current = try ant_json.parseFromSlice(ant_json.Value, alloc, current_indexes_json, .{});
    defer current.deinit();

    const root = switch (current.value) {
        .object => |object| object,
        else => return error.InvalidTableIndexMetadata,
    };
    const current_enrichments = root.get("enrichments");
    if (current_enrichments != null and current_enrichments.? != .array) return error.InvalidTableIndexMetadata;

    var removed = @import("enrichment_catalog_update.zig").removeInline(root, enrichment_name) != 0;
    var remaining: usize = 0;
    for (if (current_enrichments) |value| value.array.items else &.{}) |item| {
        if (enrichmentValueNameEquals(item, enrichment_name)) {
            removed = true;
        } else {
            remaining += 1;
        }
    }
    if (!removed) return null;

    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    try out.append(alloc, '{');

    var first = true;
    var it = root.iterator();
    while (it.next()) |entry| {
        if (std.mem.eql(u8, entry.key_ptr.*, "enrichments") and remaining == 0) continue;
        if (!first) try out.append(alloc, ',');
        first = false;
        try appendJsonString(alloc, &out, entry.key_ptr.*);
        try out.append(alloc, ':');
        if (std.mem.eql(u8, entry.key_ptr.*, "enrichments")) {
            try appendEnrichmentArrayWithoutName(alloc, &out, entry.value_ptr.*, enrichment_name);
        } else {
            try appendJsonValue(alloc, &out, entry.value_ptr.*);
        }
    }

    try out.append(alloc, '}');
    return try out.toOwnedSlice(alloc);
}

pub fn collectArtifactEnrichmentsFromTableIndexesJson(
    alloc: std.mem.Allocator,
    indexes_json: []const u8,
) ![]db_mod.types.EnrichmentConfig {
    return try collectArtifactEnrichmentsFromTableIndexesJsonWithOptions(alloc, indexes_json, .{});
}

pub const collectArtifactEnrichmentsFromTableIndexesJsonWithOptions = @import("antfly_local_sources").api_local_indexes.collectArtifactEnrichmentsFromTableIndexesJsonWithOptions;

pub fn encodeArtifactEnrichmentList(
    alloc: std.mem.Allocator,
    table_name: []const u8,
    indexes_json: []const u8,
) ![]u8 {
    var enrichments = try collectArtifactEnrichmentsFromTableIndexesJson(alloc, indexes_json);
    // Retain ownership of every collected config through fallible sorting.
    // Compaction below has no fallible operations and then narrows this span.
    var unique_len: usize = enrichments.len;
    defer {
        for (enrichments[0..unique_len]) |*cfg| cfg.deinit(alloc);
        alloc.free(enrichments);
    }

    try sortArtifactEnrichmentsByDependency(alloc, enrichments);
    unique_len = 0;
    for (enrichments, 0..) |*cfg, i| {
        var duplicate = false;
        for (enrichments[0..unique_len]) |prior| {
            if (std.mem.eql(u8, prior.name, cfg.name)) {
                duplicate = true;
                break;
            }
        }
        if (duplicate) {
            cfg.deinit(alloc);
            continue;
        }
        if (unique_len != i) {
            enrichments[unique_len] = cfg.*;
            cfg.* = undefined;
        }
        unique_len += 1;
    }

    const response = struct {
        table_name: []const u8,
        artifacts: []const db_mod.types.EnrichmentConfig,
    }{
        .table_name = table_name,
        .artifacts = enrichments[0..unique_len],
    };
    const encoded = try std.json.Stringify.valueAlloc(alloc, response, .{});
    defer alloc.free(encoded);
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const scratch = arena.allocator();
    const parsed = try ant_json.parseFromSlice(ant_json.Value, scratch, encoded, .{});
    const artifacts = parsed.value.object.getPtr("artifacts").?;
    for (artifacts.array.items, enrichments[0..unique_len]) |*artifact, config| {
        if (artifact.object.get("chunker_json")) |legacy| {
            if (legacy == .string and legacy.string.len > 0) {
                const chunker = ant_json.parseFromSlice(ant_json.Value, scratch, legacy.string, .{}) catch null;
                if (chunker) |parsed_chunker| {
                    if (parsed_chunker.value == .object) try artifact.object.put(scratch, "chunker", parsed_chunker.value);
                }
            }
        }
        // Internal configs carry opaque write-only producer documents. Project
        // every list item through the same positive contract as index reads.
        var public = std.ArrayListUnmanaged(u8).empty;
        try appendPublicConfigValue(scratch, &public, artifact.*, null, .enrichment);
        var projected = try ant_json.parseFromSlice(ant_json.Value, scratch, public.items, .{});
        _ = projected.value.object.orderedRemove("chunker_json");
        if (try @import("ocr_policy.zig").describe(scratch, config.producer_json)) |policy|
            try projected.value.object.put(scratch, "ocr_policy", policy);
        artifact.* = projected.value;
    }
    return try std.json.Stringify.valueAlloc(alloc, parsed.value, .{});
}

pub fn validateArtifactEnrichmentsForTableIndexesJson(
    alloc: std.mem.Allocator,
    indexes_json: []const u8,
) !void {
    return validateArtifactEnrichmentsForTableIndexesJsonWithOptions(alloc, indexes_json, .{});
}

pub fn validateArtifactEnrichmentsForTableIndexesJsonWithOptions(
    alloc: std.mem.Allocator,
    indexes_json: []const u8,
    options: managed_embedder.InitOptions,
) !void {
    const enrichments = try collectArtifactEnrichmentsFromTableIndexesJsonWithOptions(alloc, indexes_json, options);
    defer db_mod.types.freeEnrichmentConfigs(alloc, enrichments);
    try validateArtifactEnrichmentConfigs(alloc, enrichments);

    var parsed = try ant_json.parseFromSlice(ant_json.Value, alloc, indexesJsonSource(indexes_json), .{});
    defer parsed.deinit();
    try validateArtifactIndexReferences(alloc, parsed.value, enrichments);
    try @import("antfly_local_sources").api_index_metadata.aliases.validateReferences(parsed.value);
}

/// Validate only properties that can be decided from one create-index request.
/// Upstream artifacts and source references are intentionally checked against
/// the merged table catalog by `validateArtifactEnrichmentsForTableIndexesJson`.
pub fn validateArtifactEnrichmentsForIndexRequestJson(
    alloc: std.mem.Allocator,
    index_json: []const u8,
) !void {
    const enrichments = try collectArtifactEnrichmentsFromTableIndexesJson(alloc, index_json);
    defer db_mod.types.freeEnrichmentConfigs(alloc, enrichments);
    try validateArtifactEnrichmentConfigDefinitions(alloc, enrichments);
}

pub const validateArtifactEnrichmentConfigs = @import("antfly_local_sources").api_local_indexes.validateArtifactEnrichmentConfigs;

const validateArtifactEnrichmentConfigDefinitions = @import("antfly_local_sources").api_local_indexes.validateArtifactEnrichmentConfigDefinitions;

fn validateArtifactIndexReferences(
    alloc: std.mem.Allocator,
    root: std.json.Value,
    configs: []const db_mod.types.EnrichmentConfig,
) !void {
    if (root != .object) return error.InvalidEnrichmentConfig;
    // Neighbor context references a graph index by name and must be closed at
    // admission: the runtime intentionally fails open with empty neighbors, so
    // an unresolved reference would silently sample nothing forever.
    for (configs) |cfg| {
        const context = cfg.neighbor_context orelse continue;
        if (!graphIndexExists(root.object, context.graph_index)) return error.InvalidEnrichmentConfig;
    }
    try validateGraphResolverLabelRouting(alloc, root.object);
    var it = root.object.iterator();
    while (it.next()) |entry| {
        if (std.mem.eql(u8, entry.key_ptr.*, "enrichments")) continue;
        if (entry.value_ptr.* != .object) continue;
        const object = entry.value_ptr.object;
        const type_value = object.get("type");
        const index_type = if (type_value) |value|
            if (value == .string) value.string else continue
        else
            continue;

        if (std.mem.eql(u8, index_type, "embeddings")) {
            const external = if (object.get("external")) |value| value == .bool and value.bool else false;
            if (object.get("external_vector_space")) |space| {
                if (!external or space != .string or space.string.len == 0 or space.string.len > 4096)
                    return error.InvalidEnrichmentConfig;
                if (object.get("sparse")) |sparse| if (sparse == .bool and sparse.bool) return error.InvalidEnrichmentConfig;
            }
            if (!external) {
                try validateEmbeddingArtifactReferences(alloc, object, configs);
            }
        } else if (std.mem.eql(u8, index_type, "full_text")) {
            if (object.get("artifact_name")) |value| {
                if (value != .string or !artifactConfigExistsForKinds(configs, value.string, &.{ .asset, .chunk }))
                    return error.InvalidEnrichmentConfig;
            }
            if (object.get("chunk_name")) |value| {
                if (value != .string or findArtifactEnrichmentConfig(configs, .chunk, value.string) == null)
                    return error.InvalidEnrichmentConfig;
            }
            try validateArtifactSourceArrayForKinds(configs, object.get("sources"), &.{ .asset, .chunk });
        } else if (std.mem.eql(u8, index_type, "graph")) {
            if (object.get("source")) |value| {
                if (value != .object) return error.InvalidEnrichmentConfig;
                const artifact = value.object.get("artifact") orelse return error.InvalidEnrichmentConfig;
                if (artifact != .string or !graphArtifactConfigExists(object, configs, artifact.string))
                    return error.InvalidEnrichmentConfig;
            }
            if (object.get("sources")) |sources| {
                if (sources != .array) return error.InvalidEnrichmentConfig;
                for (sources.array.items) |source| {
                    if (source != .object) return error.InvalidEnrichmentConfig;
                    const artifact = source.object.get("artifact") orelse return error.InvalidEnrichmentConfig;
                    if (artifact != .string or !graphArtifactConfigExists(object, configs, artifact.string))
                        return error.InvalidEnrichmentConfig;
                }
            }
        }
    }
}

/// Labeled resolvers sharing a source artifact must claim disjoint label
/// sets, or the mention partition is ambiguous. The durable catalog enforces
/// this at registration too, but registration runs during asynchronous shard
/// provisioning; closing it here keeps the failure a synchronous 4xx on
/// create/update instead of a provisioning stall. Checked across every graph
/// index in the request because resolvers are table-scoped, not index-scoped.
fn validateGraphResolverLabelRouting(alloc: std.mem.Allocator, indexes: std.json.ObjectMap) !void {
    var seen = std.ArrayListUnmanaged(struct { source_artifact: []const u8, label: []const u8 }).empty;
    defer seen.deinit(alloc);

    var it = indexes.iterator();
    while (it.next()) |entry| {
        if (entry.value_ptr.* != .object) continue;
        const object = entry.value_ptr.object;
        const type_value = object.get("type") orelse continue;
        if (type_value != .string or !std.mem.eql(u8, type_value.string, "graph")) continue;
        const resolvers = object.get("resolvers") orelse continue;
        if (resolvers != .array) continue;
        for (resolvers.array.items) |resolver| {
            if (resolver != .object) continue;
            const source_artifact = resolver.object.get("source_artifact") orelse continue;
            if (source_artifact != .string) continue;
            const labels = resolver.object.get("labels") orelse continue;
            if (labels != .array) continue;
            for (labels.array.items) |label| {
                if (label != .string) continue;
                for (seen.items) |claimed| {
                    if (std.mem.eql(u8, claimed.source_artifact, source_artifact.string) and
                        std.mem.eql(u8, claimed.label, label.string))
                        return error.InvalidEnrichmentConfig;
                }
                try seen.append(alloc, .{
                    .source_artifact = source_artifact.string,
                    .label = label.string,
                });
            }
        }
    }
}

fn graphIndexExists(indexes: std.json.ObjectMap, name: []const u8) bool {
    const index = indexes.get(name) orelse return false;
    if (index != .object) return false;
    const type_value = index.object.get("type") orelse return false;
    return type_value == .string and std.mem.eql(u8, type_value.string, "graph");
}

fn graphArtifactConfigExists(
    object: anytype,
    configs: []const db_mod.types.EnrichmentConfig,
    name: []const u8,
) bool {
    if (artifactConfigExistsForKinds(configs, name, &.{ .asset, .chunk })) return true;
    const producer = object.get("artifact") orelse return false;
    if (producer != .object) return false;
    const producer_name = producer.object.get("name") orelse return false;
    if (producer_name != .string or !std.mem.eql(u8, producer_name.string, name)) return false;
    const producer_kind = producer.object.get("kind") orelse return true;
    return producer_kind == .string and
        (std.mem.eql(u8, producer_kind.string, "asset") or std.mem.eql(u8, producer_kind.string, "chunk"));
}

fn validateEmbeddingArtifactReferences(
    alloc: std.mem.Allocator,
    object: anytype,
    configs: []const db_mod.types.EnrichmentConfig,
) !void {
    const sparse = if (object.get("sparse")) |value| value == .bool and value.bool else false;
    const dims: u32 = if (object.get("dimension") orelse object.get("dims")) |value|
        if (value == .integer) std.math.cast(u32, value.integer) orelse return error.InvalidEnrichmentConfig else return error.InvalidEnrichmentConfig
    else
        0;
    if (object.get("embedding_name")) |value| {
        if (value != .string or value.string.len == 0) return error.InvalidEnrichmentConfig;
        const cfg = findArtifactEnrichmentConfig(configs, .embedding, value.string) orelse return error.InvalidEnrichmentConfig;
        try validateEmbeddingArtifactShape(cfg, sparse, dims);
        if (object.get("source_artifact_name")) |source| {
            if (source != .string or source.string.len == 0 or
                !std.mem.eql(u8, source.string, cfg.source_artifact_name))
            {
                return error.InvalidEnrichmentConfig;
            }
        }
    } else if (object.get("source_artifact_name") != null) {
        return error.InvalidEnrichmentConfig;
    }

    const sources = object.get("sources") orelse return;
    if (sources != .array) return error.InvalidEnrichmentConfig;
    var explicit_vector_space: ?[]const u8 = null;
    var implicit_producer: ?[]const u8 = null;
    var saw_explicit = false;
    var saw_implicit = false;
    for (sources.array.items) |source| {
        if (source != .object) return error.InvalidEnrichmentConfig;
        const artifact = source.object.get("artifact") orelse return error.InvalidEnrichmentConfig;
        if (artifact != .string) return error.InvalidEnrichmentConfig;
        const cfg = findArtifactEnrichmentConfig(configs, .embedding, artifact.string) orelse return error.InvalidEnrichmentConfig;
        try validateEmbeddingArtifactShape(cfg, sparse, dims);
        if (sources.array.items.len <= 1) continue;
        if (cfg.vector_space.len > 0) {
            saw_explicit = true;
            if (explicit_vector_space) |expected| {
                if (!std.mem.eql(u8, expected, cfg.vector_space)) return error.InvalidEnrichmentConfig;
            } else {
                explicit_vector_space = cfg.vector_space;
            }
        } else {
            saw_implicit = true;
            if (cfg.producer_json.len == 0) return error.InvalidEnrichmentConfig;
            if (implicit_producer) |expected| {
                if (!try enrichment_config_validation.producerJsonValuesEqual(alloc, expected, cfg.producer_json))
                    return error.InvalidEnrichmentConfig;
            } else {
                implicit_producer = cfg.producer_json;
            }
        }
    }
    if (saw_explicit and saw_implicit) return error.InvalidEnrichmentConfig;
}

fn validateEmbeddingArtifactShape(
    cfg: db_mod.types.EnrichmentConfig,
    sparse: bool,
    dims: u32,
) !void {
    if (sparse) {
        if (cfg.expected_dims != 0 or cfg.embedding_input != .text) return error.InvalidEnrichmentConfig;
    } else if (dims > 0 and cfg.expected_dims > 0 and cfg.expected_dims != dims) {
        return error.InvalidEnrichmentConfig;
    }
}

fn validateArtifactSourceArrayForKinds(
    configs: []const db_mod.types.EnrichmentConfig,
    maybe_sources: ?std.json.Value,
    kinds: []const db_mod.types.EnrichmentKind,
) !void {
    const sources = maybe_sources orelse return;
    if (sources != .array) return error.InvalidEnrichmentConfig;
    for (sources.array.items) |source| {
        if (source != .object) return error.InvalidEnrichmentConfig;
        const artifact = source.object.get("artifact") orelse return error.InvalidEnrichmentConfig;
        if (artifact != .string or !artifactConfigExistsForKinds(configs, artifact.string, kinds))
            return error.InvalidEnrichmentConfig;
    }
}

fn artifactConfigExistsForKinds(
    configs: []const db_mod.types.EnrichmentConfig,
    name: []const u8,
    kinds: []const db_mod.types.EnrichmentKind,
) bool {
    for (kinds) |kind| {
        if (findArtifactEnrichmentConfig(configs, kind, name) != null) return true;
    }
    return false;
}

pub const sortArtifactEnrichmentsByDependency = @import("antfly_local_sources").api_local_indexes.sortArtifactEnrichmentsByDependency;

pub fn collectArtifactEnrichmentsFromValue(
    alloc: std.mem.Allocator,
    value: std.json.Value,
    out: *std.ArrayListUnmanaged(db_mod.types.EnrichmentConfig),
) !void {
    return try collectArtifactEnrichmentsFromValueWithOptions(alloc, value, .{}, out);
}

pub const collectArtifactEnrichmentsFromValueWithOptions = @import("antfly_local_sources").api_local_indexes.collectArtifactEnrichmentsFromValueWithOptions;

const findArtifactEnrichmentConfig = @import("antfly_local_sources").api_local_indexes.findArtifactEnrichmentConfig;

const artifactEnrichmentConfigsEqual = @import("antfly_local_sources").api_local_indexes.artifactEnrichmentConfigsEqual;

const neighborContextConfigsEqual = @import("antfly_local_sources").api_local_indexes.neighborContextConfigsEqual;

const artifactEnrichmentLessThan = @import("antfly_local_sources").api_local_indexes.artifactEnrichmentLessThan;

const artifactEnrichmentKindRank = @import("antfly_local_sources").api_local_indexes.artifactEnrichmentKindRank;

pub fn encodeIndexList(
    alloc: std.mem.Allocator,
    snapshot: *const metadata_api.AdminSnapshot,
    table_name: []const u8,
    local_statuses: ?*const runtime_status.LocalTableRuntimeStatuses,
) !?[]u8 {
    return encodeIndexListWithDagStatus(alloc, snapshot, table_name, local_statuses, null);
}

/// Capture the same metadata generation used to render each index. The
/// request arena owns these copies after the parsed catalog is released.
pub const DagStatusQueries = struct {
    arena: std.mem.Allocator,
    bytes: usize = 0,
    items: std.ArrayList(@import("antfly_local_sources").storage_db_dag_activation_contract.IndexStatusRequest) = .empty,

    fn collect(self: *DagStatusQueries, table_id: u64, name: []const u8, config: std.json.Value, identity: IndexRuntimeIdentity) !void {
        const contract = @import("antfly_local_sources").storage_db_dag_activation_contract;
        if (self.items.items.len >= contract.max_status_indexes) return error.GraphConstraintCapacity;
        const stored = try table_index_config.extractIndexConfigJson(self.arena, name, config);
        self.bytes +|= stored.len +| name.len;
        if (self.bytes > contract.max_lookup_control_bytes) return error.GraphConstraintCapacity;
        try self.items.append(self.arena, .{ .table_id = table_id, .name = try self.arena.dupe(u8, name), .generation = identity.incarnation, .config = stored });
    }
};

pub fn encodeIndexListWithDagStatus(
    alloc: std.mem.Allocator,
    snapshot: *const metadata_api.AdminSnapshot,
    table_name: []const u8,
    local_statuses: ?*const runtime_status.LocalTableRuntimeStatuses,
    dag: ?*DagStatusQueries,
) !?[]u8 {
    const table = tables_api.findTableByName(snapshot, table_name) orelse return null;
    var parsed = try ant_json.parseFromSlice(ant_json.Value, alloc, indexesJsonSource(table.indexes_json), .{});
    defer parsed.deinit();
    const object = switch (parsed.value) {
        .object => |object| object,
        else => return error.InvalidTableIndexMetadata,
    };
    const expected_group_ids = try expectedTableGroupIds(alloc, snapshot, table.table_id);
    defer if (expected_group_ids.len > 0) alloc.free(expected_group_ids);
    var status_lookup = try RuntimeStatusLookup.init(alloc, expected_group_ids, local_statuses);
    defer status_lookup.deinit();

    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    try out.append(alloc, '[');
    var first = true;
    var it = object.iterator();
    while (it.next()) |entry| {
        if (isReservedIndexMetadataEntry(entry.key_ptr.*)) continue;
        if (!first) try out.append(alloc, ',');
        first = false;
        const name = entry.key_ptr.*;
        const config = entry.value_ptr.*;
        const identity = try indexRuntimeIdentity(alloc, name, config);
        if (dag) |queries| if (@import("antfly_local_sources").api_index_metadata.declaresDag(config))
            try queries.collect(table.table_id, name, config, identity.?);
        try appendIndexStatusWithIdentity(alloc, &out, name, config, identity, expected_group_ids, local_statuses, &status_lookup);
    }
    try out.append(alloc, ']');
    return try out.toOwnedSlice(alloc);
}

fn isRetryableLakeBuildFailure(reason: []const u8) bool {
    // This controls coordinator readiness, not HTTP replay. The coordinator
    // reacquires its fence and resumes verified checkpoints after backoff.
    // In particular, an ambiguous TLS write must not be blindly replayed.
    if (@import("httpx").isRetryableTransportErrorName(reason)) return true;
    inline for (.{ "Canceled", "Cancelled", "DeadlineExceeded", "Timeout", "TlsTransportReadFailed", "RateLimited", "RemoteUnavailable", "StorageReadTemporarilyUnavailable", "ConcurrencyUnavailable", "ResourceTemporarilyUnavailable", "SystemResources", "ProcessFdQuotaExceeded", "SystemFdQuotaExceeded" }) |name| {
        if (std.mem.eql(u8, reason, name)) return true;
    }
    return false;
}

/// Remote readiness is catalog owned. Empty native shard indexes cannot prove
/// external coverage. Queryability is supplied only by a serving proof.
pub fn encodeLakeIndexResource(alloc: std.mem.Allocator, table: metadata_table_manager.TableRecord, index_name: []const u8, config: std.json.Value, queryable: bool) ![]u8 {
    const lake = @import("antfly_local_sources").metadata_lake_index_catalog;
    var state = try lake.parse(alloc, table.lake_index_catalog_json);
    defer state.deinit();
    const desired = try lake.desiredFingerprint(alloc, table);
    const failure = if (state.value.failure) |value| if (std.mem.eql(u8, &value.desired, &desired)) value else null else null;
    const published: ?u64 = if (state.value.published) |value| published: {
        if (!std.mem.eql(u8, &value.signature.desired, &desired)) break :published null;
        if (value.directory != null) break :published value.generation;
        const algebraic = if (config == .object) if (config.object.get("type")) |kind| kind == .string and std.mem.eql(u8, kind.string, "algebraic") else false else false;
        if (!algebraic) for (value.declarations) |declaration| {
            if (std.mem.eql(u8, declaration.name, index_name)) break :published value.generation;
        };
        if (config == .object) if (config.object.get("materializations")) |mats| {
            if (mats == .array and mats.array.items.len != 0) {
                for (mats.array.items) |mat| {
                    if (mat != .object) break :published null;
                    const name = mat.object.get("name") orelse break :published null;
                    if (name != .string) break :published null;
                    const found = for (value.declarations) |declaration| {
                        if (declaration.artifact.kind == .algebraic_segment and try @import("lake_index_names.zig").matches(alloc, declaration.name, index_name, name.string)) break true;
                    } else false;
                    if (!found) break :published null;
                }
                break :published value.generation;
            }
        };
        break :published null;
    } else null;
    const serving_ready = queryable and published != null;
    // Reconciliation retries interruptions and transient transport failures
    // after durable backoff. Queryability still requires the independent proof.
    const terminal_failure = if (failure) |value| !isRetryableLakeBuildFailure(value.reason) else false;
    const milestone: indexes_openapi.IndexMilestoneStatus = .{
        .reached = serving_ready,
        .blockers = if (serving_ready) &.{} else if (terminal_failure) &.{"failure"} else &.{"publication"},
    };
    const status = try std.json.Stringify.valueAlloc(alloc, .{
        .index_type = indexTypeName(inferIndexType(index_name, config) orelse return error.InvalidTableIndexMetadata),
        .milestones = indexes_openapi.IndexMilestones{ .queryable = milestone, .complete = milestone },
        .readiness_state = @as(indexes_openapi.IndexReadinessState, if (serving_ready) .ready else if (terminal_failure) .failed else .pending),
        .pending_reasons = @as([]const indexes_openapi.IndexReadinessReason, if (serving_ready) &.{} else if (terminal_failure) &.{.load_failure} else &.{.publication}),
        .target_revision = if (state.value.generation > 0) @as(?u64, state.value.generation) else null,
        .published_revision = published,
        .@"error" = if (failure) |value| @as(?[]const u8, value.reason) else null,
    }, .{ .emit_null_optional_fields = false });
    defer alloc.free(status);
    var out: std.ArrayListUnmanaged(u8) = .empty;
    defer out.deinit(alloc);
    try out.appendSlice(alloc, "{\"config\":");
    try appendIndexConfig(alloc, &out, index_name, config);
    try out.appendSlice(alloc, ",\"status\":");
    try out.appendSlice(alloc, status);
    try out.appendSlice(alloc, ",\"shard_status\":[]}");
    return out.toOwnedSlice(alloc);
}

pub fn encodeLakeIndexList(alloc: std.mem.Allocator, table: metadata_table_manager.TableRecord) ![]u8 {
    return encodeLakeIndexListWithProof(alloc, table, &.{});
}
pub fn encodeLakeIndexListWithProof(alloc: std.mem.Allocator, table: metadata_table_manager.TableRecord, queryable_names: []const []const u8) ![]u8 {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var configs = try ant_json.parseFromSliceLeaky(ant_json.Value, a, indexesJsonSource(table.indexes_json), .{});
    if (configs != .object) return error.InvalidTableIndexMetadata;
    if (table.schema_json.len != 0) {
        var schema = try @import("antfly_local_sources").schema_mod.parseValidatedTableSchema(a, table.schema_json);
        defer schema.deinit(a);
        var columns: @import("relational_expression_contract.zig").ColumnTypes = .{ .alloc = a, .source = .{ .parsed = &schema } };
        defer columns.deinit();
        if (schema.relational_indexes) |definitions| for (definitions.value) |definition| {
            if (configs.object.contains(definition.name)) return error.InvalidTableIndexMetadata;
            const json = try @import("relational_index/mutation.zig").configForDefinition(a, definition, &columns);
            try configs.object.put(a, definition.name, try ant_json.parseFromSliceLeaky(ant_json.Value, a, json, .{}));
        };
    }
    var out: std.ArrayListUnmanaged(u8) = .empty;
    defer out.deinit(alloc);
    try out.append(alloc, '[');
    var it = configs.object.iterator();
    var first = true;
    while (it.next()) |entry| {
        if (isReservedIndexMetadataEntry(entry.key_ptr.*)) continue;
        const queryable = for (queryable_names) |name| {
            if (std.mem.eql(u8, name, entry.key_ptr.*)) break true;
        } else false;
        const resource = try encodeLakeIndexResource(alloc, table, entry.key_ptr.*, entry.value_ptr.*, queryable);
        defer alloc.free(resource);
        if (!first) try out.append(alloc, ',');
        first = false;
        try out.appendSlice(alloc, resource);
    }
    try out.append(alloc, ']');
    return out.toOwnedSlice(alloc);
}

pub fn encodeSingleIndex(
    alloc: std.mem.Allocator,
    snapshot: *const metadata_api.AdminSnapshot,
    table_name: []const u8,
    index_name: []const u8,
    local_statuses: ?*const runtime_status.LocalTableRuntimeStatuses,
) !?[]u8 {
    const table = tables_api.findTableByName(snapshot, table_name) orelse return null;
    const expected_group_ids = try expectedTableGroupIds(alloc, snapshot, table.table_id);
    defer if (expected_group_ids.len > 0) alloc.free(expected_group_ids);
    return try encodeSingleIndexForTableWithTopology(alloc, table, index_name, expected_group_ids, local_statuses);
}

pub const IndexRuntimeIdentity = struct {
    incarnation: u64,
    config_hash: u64,
};

/// Returns the durable identity for the desired index incarnation. New catalog
/// mutations persist a random identity for every index kind; v0.2 metadata that
/// predates the generalized field uses the same deterministic config-derived
/// fallback as the storage parser.
pub fn indexRuntimeIdentity(
    alloc: std.mem.Allocator,
    index_name: []const u8,
    config: std.json.Value,
) !?IndexRuntimeIdentity {
    const storage_config = try table_index_config.extractIndexConfigJson(alloc, index_name, config);
    defer alloc.free(storage_config);
    const incarnation = coverage_policy_mod.incarnation(config) orelse
        internal_keys.derivedCoverageGeneration(storage_config);
    return .{
        .incarnation = incarnation,
        .config_hash = try internal_keys.derivedCoverageConfigFingerprint(alloc, storage_config),
    };
}

/// Encodes an already-resolved index lookup while retaining the table's shard
/// topology. The public GET path uses this to reject missing indexes before
/// consulting runtime owners and to avoid parsing the catalog config twice.
pub fn encodeSingleIndexLookupForTable(
    alloc: std.mem.Allocator,
    snapshot: *const metadata_api.AdminSnapshot,
    table: *const metadata_table_manager.TableRecord,
    index_name: []const u8,
    config: std.json.Value,
    runtime_identity: ?IndexRuntimeIdentity,
    local_statuses: ?*const runtime_status.LocalTableRuntimeStatuses,
) ![]u8 {
    const expected_group_ids = try expectedTableGroupIds(alloc, snapshot, table.table_id);
    defer if (expected_group_ids.len > 0) alloc.free(expected_group_ids);
    return try encodeSingleIndexLookupWithTopology(alloc, index_name, config, runtime_identity, expected_group_ids, local_statuses);
}

pub fn encodeSingleIndexForTable(
    alloc: std.mem.Allocator,
    table: *const metadata_table_manager.TableRecord,
    index_name: []const u8,
    local_statuses: ?*const runtime_status.LocalTableRuntimeStatuses,
) !?[]u8 {
    return try encodeSingleIndexForTableWithTopology(alloc, table, index_name, &.{}, local_statuses);
}

fn encodeSingleIndexForTableWithTopology(
    alloc: std.mem.Allocator,
    table: *const metadata_table_manager.TableRecord,
    index_name: []const u8,
    expected_group_ids: []const u64,
    local_statuses: ?*const runtime_status.LocalTableRuntimeStatuses,
) !?[]u8 {
    var lookup = (try lookupSingleIndexConfig(alloc, table.indexes_json, index_name)) orelse return null;
    defer lookup.deinit();
    const runtime_identity = try indexRuntimeIdentity(alloc, index_name, lookup.config);
    return try encodeSingleIndexLookupWithTopology(alloc, index_name, lookup.config, runtime_identity, expected_group_ids, local_statuses);
}

pub fn encodeSingleIndexLookup(
    alloc: std.mem.Allocator,
    index_name: []const u8,
    config: std.json.Value,
    local_statuses: ?*const runtime_status.LocalTableRuntimeStatuses,
) ![]u8 {
    const runtime_identity = try indexRuntimeIdentity(alloc, index_name, config);
    return try encodeSingleIndexLookupWithTopology(alloc, index_name, config, runtime_identity, &.{}, local_statuses);
}

fn encodeSingleIndexLookupWithTopology(
    alloc: std.mem.Allocator,
    index_name: []const u8,
    config: std.json.Value,
    runtime_identity: ?IndexRuntimeIdentity,
    expected_group_ids: []const u64,
    local_statuses: ?*const runtime_status.LocalTableRuntimeStatuses,
) ![]u8 {
    if (config != .object) return error.InvalidTableIndexMetadata;
    var status_lookup = try RuntimeStatusLookup.init(alloc, expected_group_ids, local_statuses);
    defer status_lookup.deinit();

    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    try appendIndexStatusWithIdentity(alloc, &out, index_name, config, runtime_identity, expected_group_ids, local_statuses, &status_lookup);
    return try out.toOwnedSlice(alloc);
}

pub fn encodeIndexConfigMap(
    alloc: std.mem.Allocator,
    indexes_json: []const u8,
) ![]u8 {
    var parsed = try ant_json.parseFromSlice(ant_json.Value, alloc, indexesJsonSource(indexes_json), .{});
    defer parsed.deinit();
    const object = switch (parsed.value) {
        .object => |object| object,
        else => return error.InvalidTableIndexMetadata,
    };

    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    try out.append(alloc, '{');
    var first = true;
    var it = object.iterator();
    while (it.next()) |entry| {
        if (isReservedIndexMetadataEntry(entry.key_ptr.*)) continue;
        if (!first) try out.append(alloc, ',');
        first = false;
        try appendJsonString(alloc, &out, entry.key_ptr.*);
        try out.append(alloc, ':');
        try appendIndexConfig(alloc, &out, entry.key_ptr.*, entry.value_ptr.*);
    }
    try out.append(alloc, '}');
    return try out.toOwnedSlice(alloc);
}

pub fn encodeSingleIndexConfig(
    alloc: std.mem.Allocator,
    indexes_json: []const u8,
    index_name: []const u8,
) !?[]u8 {
    var lookup = (try lookupSingleIndexConfig(alloc, indexes_json, index_name)) orelse return null;
    defer lookup.deinit();

    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    try appendIndexConfig(alloc, &out, index_name, lookup.config);
    return try out.toOwnedSlice(alloc);
}

/// Encode the effective index configuration returned by create. The index
/// identity is path-owned and public responses must never reflect inline
/// provider credentials from the stored catalog document.
pub fn encodeCreatedIndexConfig(
    alloc: std.mem.Allocator,
    index_name: []const u8,
    index_json: []const u8,
) ![]u8 {
    var parsed = try ant_json.parseFromSlice(ant_json.Value, alloc, index_json, .{});
    defer parsed.deinit();

    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    try appendPublicIndexConfig(alloc, &out, index_name, parsed.value, false);
    return try out.toOwnedSlice(alloc);
}

pub fn hasIndexConfig(
    alloc: std.mem.Allocator,
    indexes_json: []const u8,
    index_name: []const u8,
) !bool {
    var lookup = (try lookupSingleIndexConfig(alloc, indexes_json, index_name)) orelse return false;
    defer lookup.deinit();
    return true;
}

pub const SingleIndexConfigLookup = struct {
    parsed: std.json.Parsed(std.json.Value),
    config: std.json.Value,

    pub fn deinit(self: *SingleIndexConfigLookup) void {
        self.parsed.deinit();
        self.* = undefined;
    }
};

pub fn lookupSingleIndexConfig(
    alloc: std.mem.Allocator,
    indexes_json: []const u8,
    index_name: []const u8,
) !?SingleIndexConfigLookup {
    var parsed = try ant_json.parseFromSlice(ant_json.Value, alloc, indexesJsonSource(indexes_json), .{});
    errdefer parsed.deinit();

    const object = switch (parsed.value) {
        .object => |object| object,
        else => return error.InvalidTableIndexMetadata,
    };
    const config = object.get(index_name) orelse {
        parsed.deinit();
        return null;
    };
    return .{
        .parsed = parsed,
        .config = config,
    };
}

pub fn equivalentIndexConfigJson(
    alloc: std.mem.Allocator,
    lhs_json: []const u8,
    rhs_json: []const u8,
) !bool {
    if (std.mem.eql(u8, lhs_json, rhs_json)) return true;

    var lhs = try ant_json.parseFromSlice(ant_json.Value, alloc, lhs_json, .{});
    defer lhs.deinit();
    var rhs = try ant_json.parseFromSlice(ant_json.Value, alloc, rhs_json, .{});
    defer rhs.deinit();

    const lhs_object = switch (lhs.value) {
        .object => |object| object,
        else => return error.InvalidTableIndexMetadata,
    };
    const rhs_object = switch (rhs.value) {
        .object => |object| object,
        else => return error.InvalidTableIndexMetadata,
    };
    if (lhs_object.count() != rhs_object.count()) return false;

    var it = lhs_object.iterator();
    while (it.next()) |entry| {
        const rhs_value = rhs_object.get(entry.key_ptr.*) orelse return false;
        if (!try equivalentIndexConfigValues(alloc, entry.key_ptr.*, entry.value_ptr.*, rhs_value)) return false;
    }
    return true;
}

const ApiIndexType = public_index_contract.Kind;

const indexesJsonSource = @import("antfly_local_sources").api_local_indexes.indexesJsonSource;

pub const isReservedIndexMetadataEntry = @import("antfly_local_sources").api_local_indexes.isReservedIndexMetadataEntry;

pub fn expectedTableGroupIds(
    alloc: std.mem.Allocator,
    snapshot: *const metadata_api.AdminSnapshot,
    table_id: u64,
) ![]u64 {
    var count: usize = 0;
    for (snapshot.ranges) |range| {
        if (range.table_id == table_id) count += 1;
    }
    if (count == 0) return &.{};

    const group_ids = try alloc.alloc(u64, count);
    var i: usize = 0;
    for (snapshot.ranges) |range| {
        if (range.table_id != table_id) continue;
        group_ids[i] = range.group_id;
        i += 1;
    }
    return group_ids;
}

test "query joins cold owner recovery and reads status without inheriting cached queryability" {
    const a = std.testing.allocator;
    const table = metadata_table_manager.TableRecord{ .table_id = 1, .name = "docs", .schema_json = "{}", .indexes_json = "{\"dense\":{\"type\":\"embeddings\",\"external\":true,\"dimension\":2}}" };
    var indexes = [_]db_mod.types.DBIndexStats{.{ .name = "dense", .kind = .dense_vector }};
    var reports = [_]runtime_status.LocalTableRuntimeStatus{.{
        .group_id = 2,
        .metadata = .{ .source = .live_writer_publish, .freshness = .fresh },
        .stats = .{ .indexes = &indexes },
    }};
    const statuses = runtime_status.LocalTableRuntimeStatuses{
        .items = &reports,
        .opening = .{ .slots = .{
            .{ .id = 2, .primary_readable = false },
            .{ .id = 4, .primary_readable = true },
        } },
    };
    const Response = struct {
        status: struct {
            reported_groups: usize,
            recovering_groups: usize,
            primary_readable_recovering_groups: usize,
            missing_groups: usize,
            milestones: struct { queryable: struct { reached: bool } },
        },
    };
    // Group 6 is genuinely missing. A topology change removing 4 must
    // immediately stop counting its primary even if its lease has not drained.
    for ([_][]const u64{ &.{ 2, 6 }, &.{ 2, 4, 6 } }, 0..) |ids, i| {
        const encoded = (try encodeSingleIndexForTableWithTopology(a, &table, "dense", ids, &statuses)).?;
        defer a.free(encoded);
        var parsed = try std.json.parseFromSlice(Response, a, encoded, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        const status = parsed.value.status;
        try std.testing.expectEqual(0, status.reported_groups);
        try std.testing.expectEqual(1 + i, status.recovering_groups);
        try std.testing.expectEqual(i, status.primary_readable_recovering_groups);
        try std.testing.expectEqual(1, status.missing_groups);
        try std.testing.expect(!status.milestones.queryable.reached);
    }
}

const RuntimeStatusLookup = struct {
    const IndexMap = std.StringHashMapUnmanaged(*const db_mod.types.DBIndexStats);

    alloc: std.mem.Allocator,
    expected_group_indexes: std.AutoHashMapUnmanaged(u64, usize) = .empty,
    runtime_indexes: []IndexMap = &.{},
    opening: runtime_status.OpeningGroups = .{},

    fn init(
        alloc: std.mem.Allocator,
        expected_group_ids: []const u64,
        local_statuses: ?*const runtime_status.LocalTableRuntimeStatuses,
    ) !RuntimeStatusLookup {
        var lookup = RuntimeStatusLookup{ .alloc = alloc };
        errdefer lookup.deinit();
        try lookup.expected_group_indexes.ensureTotalCapacity(alloc, @intCast(expected_group_ids.len));
        for (expected_group_ids, 0..) |group_id, i| {
            lookup.expected_group_indexes.putAssumeCapacity(group_id, i);
        }

        if (local_statuses) |runtime| lookup.opening = runtime.opening;
        const statuses = if (local_statuses) |runtime| runtime.items else &.{};
        if (statuses.len == 0) return lookup;
        lookup.runtime_indexes = try alloc.alloc(IndexMap, statuses.len);
        @memset(lookup.runtime_indexes, .empty);
        for (statuses, 0..) |*status, runtime_index| {
            // A recovering local owner cannot inherit the previous owner's
            // cached queryability. A currently reporting remote owner still
            // supplies its own independent runtime facts.
            if (lookup.opening.find(status.group_id) != null and status.metadata.source != .remote_store) continue;
            const map = &lookup.runtime_indexes[runtime_index];
            try map.ensureTotalCapacity(alloc, @intCast(status.stats.indexes.len));
            for (status.stats.indexes) |*item| map.putAssumeCapacity(item.name, item);
        }
        return lookup;
    }

    pub fn deinit(self: *RuntimeStatusLookup) void {
        for (self.runtime_indexes) |*map| map.deinit(self.alloc);
        if (self.runtime_indexes.len > 0) self.alloc.free(self.runtime_indexes);
        self.expected_group_indexes.deinit(self.alloc);
        self.* = undefined;
    }

    fn expectedGroupIndex(self: *const RuntimeStatusLookup, expected_group_ids: []const u64, group_id: u64) ?usize {
        if (expected_group_ids.len == 0) return null;
        return self.expected_group_indexes.get(group_id);
    }

    fn findIndex(self: *const RuntimeStatusLookup, runtime_index: usize, index_name: []const u8) ?db_mod.types.DBIndexStats {
        if (runtime_index >= self.runtime_indexes.len) return null;
        return (self.runtime_indexes[runtime_index].get(index_name) orelse return null).*;
    }
};

fn appendIndexStatusWithIdentity(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    index_name: []const u8,
    config: std.json.Value,
    runtime_identity: ?IndexRuntimeIdentity,
    expected_group_ids: []const u64,
    local_statuses: ?*const runtime_status.LocalTableRuntimeStatuses,
    status_lookup: *const RuntimeStatusLookup,
) !void {
    const index_type = inferIndexType(index_name, config) orelse return error.InvalidTableIndexMetadata;
    const embeddings_coverage_policy = if (index_type == .embeddings)
        embeddingsCoveragePolicy(config)
    else
        .strict;
    const embeddings_sparse = if (index_type == .embeddings)
        embeddingsIsSparse(config)
    else
        false;
    const coverage_generation = if (runtime_identity) |identity| identity.incarnation else 0;
    const coverage_config_hash = if (runtime_identity) |identity| identity.config_hash else 0;
    var source_name_buffer: [64][]const u8 = undefined;
    const configured_sources = configuredArtifactSourceNames(index_name, config, index_type, &source_name_buffer);
    try out.appendSlice(alloc, "{\"config\":");
    try appendIndexConfig(alloc, out, index_name, config);
    try out.appendSlice(alloc, ",\"status\":");
    try appendIndexRuntimeStatus(alloc, out, index_name, index_type, configured_sources, embeddings_coverage_policy, embeddings_sparse, coverage_generation, coverage_config_hash, expected_group_ids, local_statuses, status_lookup, false);
    try out.appendSlice(alloc, ",\"shard_status\":");
    try appendIndexRuntimeStatus(alloc, out, index_name, index_type, configured_sources, embeddings_coverage_policy, embeddings_sparse, coverage_generation, coverage_config_hash, expected_group_ids, local_statuses, status_lookup, true);
    try out.append(alloc, '}');
}

pub fn configuredArtifactSourceNames(index_name: []const u8, config: std.json.Value, index_type: ApiIndexType, buffer: *[64][]const u8) []const []const u8 {
    if (config != .object) return &.{};
    var count: usize = 0;
    if (config.object.get("sources")) |sources| if (sources == .array) {
        for (sources.array.items) |source| {
            if (count == buffer.len or source != .object) break;
            const artifact = source.object.get("artifact") orelse continue;
            if (artifact != .string or artifact.string.len == 0) continue;
            buffer[count] = artifact.string;
            count += 1;
        }
    };
    if (count != 0) return buffer[0..count];

    const singular = switch (index_type) {
        .full_text => config.object.get("artifact_name"),
        .embeddings => config.object.get("embedding_name"),
        .graph => blk: {
            const source = config.object.get("source") orelse break :blk null;
            if (source != .object) break :blk null;
            break :blk source.object.get("artifact");
        },
        .algebraic, .relational => null,
    };
    if (singular) |artifact| {
        if (artifact == .string and artifact.string.len > 0) {
            buffer[0] = artifact.string;
            return buffer[0..1];
        }
    }
    // Inline embedders produce an implicit same-name artifact. Its replay and
    // producer closure are real completion fences, including on empty tables.
    // External/direct-field indexes have no such producer dependency.
    if (index_type == .embeddings and embeddingsCoveragePolicy(config) != .external) {
        if (config.object.get("embedder")) |embedder| if (embedder == .object) {
            buffer[0] = index_name;
            return buffer[0..1];
        };
    }
    return &.{};
}

/// Returns whether a validated public index configuration consumes an artifact
/// stream. Admission uses this syntax-only check before the catalog mutation;
/// producer resolution and semantic validation remain authoritative elsewhere.
pub fn indexConfigUsesArtifactSources(alloc: std.mem.Allocator, config_json: []const u8) !bool {
    var parsed = try ant_json.parseFromSlice(ant_json.Value, alloc, config_json, .{});
    defer parsed.deinit();
    return indexConfigValueUsesArtifactSources(parsed.value);
}

fn indexConfigValueUsesArtifactSources(value: std.json.Value) !bool {
    if (value != .object) return error.InvalidCreateIndexRequest;
    const object = value.object;
    const type_value = object.get("type") orelse return error.InvalidCreateIndexRequest;
    if (type_value != .string) return error.InvalidCreateIndexRequest;

    if (object.get("sources") != null) return true;
    if (std.mem.eql(u8, type_value.string, "full_text")) return object.get("artifact_name") != null;
    if (std.mem.eql(u8, type_value.string, "embeddings")) return object.get("embedding_name") != null;
    if (std.mem.eql(u8, type_value.string, "graph")) return object.get("source") != null;
    return false;
}

/// Detects artifact consumers in a normalized create-table index map so every
/// catalog mutation path can share the same rolling-upgrade admission rule.
pub fn indexesConfigUsesArtifactSources(alloc: std.mem.Allocator, indexes_json: []const u8) !bool {
    var parsed = try ant_json.parseFromSlice(ant_json.Value, alloc, indexes_json, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidCreateTableRequest;
    var it = parsed.value.object.iterator();
    while (it.next()) |entry| {
        if (std.mem.eql(u8, entry.key_ptr.*, "enrichments") or std.mem.eql(u8, entry.key_ptr.*, "resolvers") or
            @import("antfly_local_sources").api_index_metadata.isOpaqueEntry(entry.key_ptr.*)) continue;
        if (try indexConfigValueUsesArtifactSources(entry.value_ptr.*)) return true;
    }
    return false;
}

test "privacy restore artifact admission skips opaque state and declarations in any order" {
    const a = std.testing.allocator;
    try std.testing.expect(!try indexesConfigUsesArtifactSources(a, "{\"enrichments\":[],\"_privacy\":{\"coverage\":{}},\"resolvers\":[],\"full_text_index_v0\":{\"type\":\"full_text\"}}"));
    try std.testing.expect(try indexesConfigUsesArtifactSources(a, "{\"_privacy\":{},\"enrichments\":[],\"full_text_index_v0\":{\"type\":\"full_text\",\"sources\":[{\"artifact\":\"safe\"}]}}"));
}

fn appendIndexConfig(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    index_name: []const u8,
    config: std.json.Value,
) !void {
    // GET/list use the same CreatedIndex contract as create: inline
    // enrichments are credential-free definitions, not catalog names.
    return appendPublicIndexConfig(alloc, out, index_name, config, false);
}

fn appendPublicIndexConfig(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    index_name: []const u8,
    config: std.json.Value,
    canonicalize_enrichments: bool,
) !void {
    if (config != .object) return error.InvalidTableIndexMetadata;
    const index_type = inferIndexType(index_name, config) orelse return error.InvalidTableIndexMetadata;

    try out.append(alloc, '{');
    try appendJsonString(alloc, out, "name");
    try out.append(alloc, ':');
    try appendJsonString(alloc, out, index_name);
    if (config.object.get("type") == null) {
        try out.append(alloc, ',');
        try appendJsonString(alloc, out, "type");
        try out.append(alloc, ':');
        try appendJsonString(alloc, out, switch (index_type) {
            .full_text => "full_text",
            .embeddings => "embeddings",
            .graph => "graph",
            .algebraic => "algebraic",
            .relational => "relational",
        });
    }
    // Public configuration is an effective contract, not a byte-for-byte
    // reflection of stored metadata. Older managed embeddings configs omit the
    // v0.2 publication field but use progressive behavior at runtime; expose
    // that effective default consistently on create/get/list without rewriting
    // catalog identity. External indexes do not own a managed publication
    // lifecycle and therefore continue to omit the field.
    if (index_type == .embeddings and
        config.object.get("publication_policy") == null and
        embeddingsCoveragePolicy(config) != .external)
    {
        try out.append(alloc, ',');
        try appendJsonString(alloc, out, "publication_policy");
        try out.appendSlice(alloc, ":\"progressive\"");
    }

    const has_sources = config.object.get("sources") != null;
    const single_full_text_artifact = if (!has_sources and index_type == .full_text)
        config.object.get("artifact_name")
    else
        null;
    const single_graph_source = if (!has_sources and index_type == .graph) blk: {
        const source = config.object.get("source") orelse break :blk null;
        if (source != .object) break :blk null;
        const artifact = source.object.get("artifact") orelse break :blk null;
        if (artifact != .string or artifact.string.len == 0) break :blk null;
        break :blk source;
    } else null;
    const single_embedding_artifact = if (!has_sources and index_type == .embeddings) blk: {
        const artifact = config.object.get("embedding_name") orelse break :blk null;
        if (artifact != .string or artifact.string.len == 0) break :blk null;
        break :blk artifact;
    } else null;
    if (single_full_text_artifact) |artifact| {
        if (artifact == .string and artifact.string.len > 0) {
            try out.appendSlice(alloc, ",\"sources\":[{\"artifact\":");
            try appendJsonString(alloc, out, artifact.string);
            try out.appendSlice(alloc, "}]");
        }
    } else if (single_graph_source) |source| {
        try out.appendSlice(alloc, ",\"sources\":");
        try appendCanonicalSingleGraphSource(alloc, out, source);
    } else if (single_embedding_artifact) |artifact| {
        try out.appendSlice(alloc, ",\"sources\":[{\"artifact\":");
        try appendJsonString(alloc, out, artifact.string);
        try out.appendSlice(alloc, "}]");
    }

    // v0.3 stored a graph's duration directly on the index.
    if (index_type == .graph and !config.object.contains("ttl")) {
        if (config.object.get("ttl_duration")) |duration| {
            if (duration == .string and duration.string.len > 0) {
                try out.appendSlice(alloc, ",\"ttl\":{\"duration\":");
                try appendJsonString(alloc, out, duration.string);
                try out.append(alloc, '}');
            }
        }
    }
    // Some stored v0.3 embeddings recipes still carry the original artifact names.
    var it = config.object.iterator();
    while (it.next()) |entry| {
        if (std.mem.eql(u8, entry.key_ptr.*, "name") or
            std.mem.eql(u8, entry.key_ptr.*, coverage_policy_mod.metric_controls_field) or
            std.mem.eql(u8, entry.key_ptr.*, coverage_policy_mod.incarnation_field) or
            std.mem.eql(u8, entry.key_ptr.*, coverage_policy_mod.legacy_coverage_incarnation_field)) continue;
        if (single_full_text_artifact != null and std.mem.eql(u8, entry.key_ptr.*, "artifact_name")) continue;
        if (single_graph_source != null and std.mem.eql(u8, entry.key_ptr.*, "source")) continue;
        if (!public_index_contract.isAllowedConfigField(index_type, entry.key_ptr.*)) continue;
        if (public_index_contract.isWriteOnlyConfigField(entry.key_ptr.*)) continue;
        if (isSensitivePublicConfigField(entry.key_ptr.*)) continue;
        if (isSensitivePublicConfigValue(entry.key_ptr.*, entry.value_ptr.*)) continue;
        if (!public_index_contract.rootFieldValueMatches(index_type, entry.key_ptr.*, entry.value_ptr.*)) continue;
        const object_shape = public_index_contract.createdObjectShapeForRootField(index_type, entry.key_ptr.*);
        if (!public_index_contract.createdValueMatchesShape(object_shape, entry.value_ptr.*)) continue;
        try out.append(alloc, ',');
        try appendJsonString(alloc, out, entry.key_ptr.*);
        try out.append(alloc, ':');
        if (canonicalize_enrichments and std.mem.eql(u8, entry.key_ptr.*, "enrichments")) {
            try appendCanonicalIndexEnrichments(alloc, out, entry.value_ptr.*);
        } else {
            try appendPublicConfigValue(
                alloc,
                out,
                entry.value_ptr.*,
                entry.key_ptr.*,
                object_shape,
            );
        }
    }
    try out.append(alloc, '}');
}

fn appendCanonicalSingleGraphSource(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    source: std.json.Value,
) !void {
    try out.appendSlice(alloc, "[{");
    var first = true;
    var it = source.object.iterator();
    while (it.next()) |entry| {
        if (!public_index_contract.isAllowedGraphArtifactSourceField(entry.key_ptr.*)) continue;
        if (!public_index_contract.createdFieldValueMatches(.graph_source, entry.key_ptr.*, entry.value_ptr.*)) continue;
        const child_shape = public_index_contract.createdObjectShapeForChild(.graph_source, entry.key_ptr.*);
        if (!public_index_contract.createdValueMatchesShape(child_shape, entry.value_ptr.*)) continue;
        if (!first) try out.append(alloc, ',');
        first = false;
        try appendJsonString(alloc, out, entry.key_ptr.*);
        try out.append(alloc, ':');
        try appendPublicConfigValue(alloc, out, entry.value_ptr.*, entry.key_ptr.*, child_shape);
    }
    try out.appendSlice(alloc, "}]");
}

fn isSensitivePublicConfigField(field: []const u8) bool {
    return credential_safety.fieldNameIsSensitive(field);
}

fn isSensitivePublicConfigValue(field: []const u8, value: std.json.Value) bool {
    if (value != .string) return false;
    // Secret-store references are implementation details and can disclose
    // credential inventory even when they do not contain the secret value.
    if (credential_safety.containsSecretReference(value.string)) return true;
    if (!isPublicProviderUrlField(field)) return false;
    return credential_safety.urlContainsCredentials(value.string);
}

fn isPublicProviderUrlField(field: []const u8) bool {
    return std.ascii.eqlIgnoreCase(field, "url") or
        std.ascii.eqlIgnoreCase(field, "api_url") or
        std.ascii.eqlIgnoreCase(field, "base_url") or
        std.ascii.eqlIgnoreCase(field, "endpoint") or
        std.ascii.eqlIgnoreCase(field, "endpoint_url");
}

fn appendPublicConfigValue(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    value: std.json.Value,
    field_name: ?[]const u8,
    object_shape: public_index_contract.CreatedObjectShape,
) !void {
    if (field_name) |name| {
        if (std.ascii.endsWithIgnoreCase(name, "_json") and value == .string) {
            var parsed = ant_json.parseFromSlice(ant_json.Value, alloc, value.string, .{}) catch {
                // Opaque producer documents can contain provider credentials.
                // An invalid document should already have failed validation;
                // fail closed here instead of reflecting it to a client.
                return appendJsonString(alloc, out, "[redacted]");
            };
            defer parsed.deinit();
            var nested = std.ArrayListUnmanaged(u8).empty;
            defer nested.deinit(alloc);
            try appendPublicConfigValue(alloc, &nested, parsed.value, null, .unrestricted);
            return appendJsonString(alloc, out, nested.items);
        }
    }

    switch (value) {
        .object => |object| {
            try out.append(alloc, '{');
            var first = true;
            var it = object.iterator();
            while (it.next()) |entry| {
                if (object_shape == .graph_resolver and std.mem.eql(u8, entry.key_ptr.*, "scorer_json")) {
                    if (object.get("scorer") != null) continue;
                    if (entry.value_ptr.* != .string or entry.value_ptr.string.len == 0) continue;
                    var scorer = ant_json.parseFromSlice(ant_json.Value, alloc, entry.value_ptr.string, .{}) catch continue;
                    defer scorer.deinit();
                    if (!public_index_contract.createdValueMatchesShape(.graph_scorer, scorer.value)) continue;
                    if (!first) try out.append(alloc, ',');
                    first = false;
                    try appendJsonString(alloc, out, "scorer");
                    try out.append(alloc, ':');
                    try appendPublicConfigValue(alloc, out, scorer.value, null, .graph_scorer);
                    continue;
                }
                if (!public_index_contract.isAllowedCreatedObjectField(object_shape, entry.key_ptr.*)) continue;
                // Asset producers are intentionally opaque and may gain new
                // provider-specific credential fields at any time. A
                // deny-list cannot safely project them into a public response,
                // so preserve the table-status invariant and omit the entire
                // write-only document.
                // Metric names and typed predicate literals are user data,
                // not credential references. Both have closed public schemas.
                if (object_shape != .graph_metrics and object_shape != .relational_predicate and object_shape != .relational_expression) {
                    if (public_index_contract.isWriteOnlyConfigField(entry.key_ptr.*)) continue;
                    if (isSensitivePublicConfigField(entry.key_ptr.*)) continue;
                    if (isSensitivePublicConfigValue(entry.key_ptr.*, entry.value_ptr.*)) continue;
                }
                if (!public_index_contract.createdFieldValueMatches(object_shape, entry.key_ptr.*, entry.value_ptr.*)) continue;
                const child_shape = public_index_contract.createdObjectShapeForChild(object_shape, entry.key_ptr.*);
                if (!public_index_contract.createdValueMatchesShape(child_shape, entry.value_ptr.*)) continue;
                if (!first) try out.append(alloc, ',');
                first = false;
                try appendJsonString(alloc, out, entry.key_ptr.*);
                try out.append(alloc, ':');
                try appendPublicConfigValue(
                    alloc,
                    out,
                    entry.value_ptr.*,
                    entry.key_ptr.*,
                    child_shape,
                );
            }
            try out.append(alloc, '}');
        },
        .array => |array| {
            try out.append(alloc, '[');
            const item_shape = public_index_contract.createdObjectShapeForArrayItem(object_shape);
            var first = true;
            for (array.items) |item| {
                if (!public_index_contract.createdValueMatchesShape(item_shape, item)) continue;
                if (!first) try out.append(alloc, ',');
                first = false;
                try appendPublicConfigValue(alloc, out, item, null, item_shape);
            }
            try out.append(alloc, ']');
        },
        else => try appendJsonValue(alloc, out, value),
    }
}

fn appendCanonicalIndexEnrichments(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    value: std.json.Value,
) !void {
    if (value != .array) {
        const encoded = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(value, .{})});
        defer alloc.free(encoded);
        try out.appendSlice(alloc, encoded);
        return;
    }
    try out.append(alloc, '[');
    for (value.array.items, 0..) |item, i| {
        if (i > 0) try out.append(alloc, ',');
        switch (item) {
            .string => |name| try appendJsonString(alloc, out, name),
            .object => |object| {
                const name = object.get("name") orelse return error.InvalidTableIndexMetadata;
                if (name != .string) return error.InvalidTableIndexMetadata;
                try appendJsonString(alloc, out, name.string);
            },
            else => return error.InvalidTableIndexMetadata,
        }
    }
    try out.append(alloc, ']');
}

fn canonicalIndexConfigJson(
    alloc: std.mem.Allocator,
    index_name: []const u8,
    config: std.json.Value,
) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    // Internal mutation comparison deliberately compares enrichment identity.
    // This name-only representation must never be used for public responses.
    try appendPublicIndexConfig(alloc, &out, index_name, config, true);
    return try out.toOwnedSlice(alloc);
}

const EmbeddingsCoveragePolicy = coverage_policy_mod.Policy;

fn expectedCoverageConfigHash(alloc: std.mem.Allocator, index_name: []const u8, config: std.json.Value) !u64 {
    const stored = try table_index_config.extractIndexConfigJson(alloc, index_name, config);
    defer alloc.free(stored);
    return try internal_keys.derivedCoverageConfigFingerprint(alloc, stored);
}

fn embeddingsCoveragePolicyName(policy: EmbeddingsCoveragePolicy) []const u8 {
    return switch (policy) {
        .strict => "strict",
        .partial => "partial",
        .best_effort => "best_effort",
        .external => "external",
    };
}

fn embeddingsCoveragePolicyAllowsSkips(policy: EmbeddingsCoveragePolicy) bool {
    return policy == .partial or policy == .best_effort or policy == .external;
}

fn embeddingsCoveragePolicyRequiresTableCoverage(policy: EmbeddingsCoveragePolicy) bool {
    return policy == .strict;
}

fn embeddingsCoveragePolicy(config: std.json.Value) EmbeddingsCoveragePolicy {
    return coverage_policy_mod.embeddingsPolicy(config, .public_index) catch .strict;
}

fn embeddingsIsSparse(config: std.json.Value) bool {
    if (config != .object) return false;
    const sparse = config.object.get("sparse") orelse return false;
    return switch (sparse) {
        .bool => |value| value,
        else => false,
    };
}

fn indexTypeName(index_type: ApiIndexType) []const u8 {
    return switch (index_type) {
        .full_text => "full_text",
        .embeddings => "embeddings",
        .graph => "graph",
        .algebraic => "algebraic",
        .relational => "relational",
    };
}

fn appendJsonString(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), value: []const u8) !void {
    const escaped = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(value, .{})});
    defer alloc.free(escaped);
    try out.appendSlice(alloc, escaped);
}

fn appendJsonValue(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), value: std.json.Value) !void {
    const encoded = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(value, .{})});
    defer alloc.free(encoded);
    try out.appendSlice(alloc, encoded);
}

fn validateEnrichmentConfigName(alloc: std.mem.Allocator, enrichment_name: []const u8, enrichment_json: []const u8) !void {
    var parsed = record_reader.parseFromSlice(db_mod.types.EnrichmentConfig, alloc, enrichment_json, .{
        .allocate = .alloc_always,
        .ignore_unknown_fields = true,
    }) catch return error.InvalidExtensionEnrichment;
    defer parsed.deinit();
    if (!std.mem.eql(u8, parsed.value.name, enrichment_name)) return error.InvalidExtensionEnrichment;
}

fn enrichmentValueNameEquals(value: std.json.Value, enrichment_name: []const u8) bool {
    if (value != .object) return false;
    const name_value = value.object.get("name") orelse return false;
    return name_value == .string and std.mem.eql(u8, name_value.string, enrichment_name);
}

fn appendEnrichmentArrayWithReplacement(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    value: std.json.Value,
    enrichment_name: []const u8,
    replacement_json: []const u8,
) !void {
    if (value != .array) return error.InvalidTableIndexMetadata;
    try out.append(alloc, '[');
    var first = true;
    for (value.array.items) |item| {
        if (enrichmentValueNameEquals(item, enrichment_name)) continue;
        if (!first) try out.append(alloc, ',');
        first = false;
        try appendJsonValue(alloc, out, item);
    }
    if (!first) try out.append(alloc, ',');
    try out.appendSlice(alloc, replacement_json);
    try out.append(alloc, ']');
}

fn appendEnrichmentArrayWithoutName(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    value: std.json.Value,
    enrichment_name: []const u8,
) !void {
    if (value != .array) return error.InvalidTableIndexMetadata;
    try out.append(alloc, '[');
    var first = true;
    for (value.array.items) |item| {
        if (enrichmentValueNameEquals(item, enrichment_name)) continue;
        if (!first) try out.append(alloc, ',');
        first = false;
        try appendJsonValue(alloc, out, item);
    }
    try out.append(alloc, ']');
}

fn appendAlgebraicIndexStatsFields(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    item: anytype,
) !void {
    var stats = indexes_openapi.AlgebraicIndexStats{
        .index_type = .algebraic,
        .healthy = item.algebraic_parse_error_count == 0,
        .parse_error_count = item.algebraic_parse_error_count,
        .schema_version = item.algebraic_schema_version,
        .capability_lifecycle_status = item.algebraic_capability_lifecycle_status orelse "current",
        .planner_selected = item.algebraic_planner_selected,
        .planner_fallback_count = item.algebraic_planner_fallback_count,
        .planner_last_decision = item.algebraic_planner_last_decision,
        .planner_last_fallback_reason = item.algebraic_planner_last_fallback_reason,
        .planner_last_estimated_scan_rows = item.algebraic_planner_last_estimated_scan_rows,
        .planner_last_estimated_result_buckets = item.algebraic_planner_last_estimated_result_buckets,
        .planner_lifecycle_ready = item.algebraic_planner_lifecycle_ready,
        .planner_lifecycle_blocking_reason = item.algebraic_planner_lifecycle_blocking_reason,
        .adaptive_progress_count = item.algebraic_adaptive_progress_count,
        .recommendation_count = item.algebraic_recommendation_count,
        .adaptive_backfilling_count = item.algebraic_adaptive_backfilling_count,
        .adaptive_ready_count = item.algebraic_adaptive_ready_count,
        .adaptive_stale_count = item.algebraic_adaptive_stale_count,
        .adaptive_cleanup_recommended_count = item.algebraic_adaptive_dematerialize_recommended_count,
        .last_error_reason = item.algebraic_last_error_reason,
    };
    if (item.algebraic_active_progress) |progress_status| {
        stats.active_progress_lifecycle = progress_status.lifecycle;
        stats.active_progress_rows_processed = progress_status.rows_processed;
        stats.active_progress_target_rows = progress_status.target_rows;
    }

    const encoded = try std.json.Stringify.valueAlloc(alloc, stats, .{ .emit_null_optional_fields = false });
    defer alloc.free(encoded);
    if (encoded.len <= 2) return;
    try out.append(alloc, ',');
    try out.appendSlice(alloc, encoded[1 .. encoded.len - 1]);
}

fn appendIndexRuntimeStatus(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    index_name: []const u8,
    index_type: ApiIndexType,
    configured_sources: []const []const u8,
    embeddings_coverage_policy: EmbeddingsCoveragePolicy,
    embeddings_sparse: bool,
    coverage_generation: u64,
    coverage_config_hash: u64,
    expected_group_ids: []const u64,
    local_statuses: ?*const runtime_status.LocalTableRuntimeStatuses,
    status_lookup: *const RuntimeStatusLookup,
    shard_view: bool,
) !void {
    if (shard_view) {
        try out.append(alloc, '{');
        var emitted = false;
        var emitted_expected: []bool = &.{};
        if (expected_group_ids.len > 0) {
            emitted_expected = try alloc.alloc(bool, expected_group_ids.len);
            @memset(emitted_expected, false);
        }
        defer if (emitted_expected.len > 0) alloc.free(emitted_expected);

        if (local_statuses) |runtime| {
            for (runtime.items, 0..) |item_runtime, runtime_index| {
                const expected_index = if (expected_group_ids.len > 0)
                    status_lookup.expectedGroupIndex(expected_group_ids, item_runtime.group_id) orelse continue
                else
                    null;
                const item = status_lookup.findIndex(runtime_index, index_name) orelse continue;
                if (expected_index) |i| emitted_expected[i] = true;
                if (emitted) try out.append(alloc, ',');
                emitted = true;
                const key = if (item_runtime.group_id != 0)
                    try std.fmt.allocPrint(alloc, "{d}", .{item_runtime.group_id})
                else
                    try alloc.dupe(u8, "local");
                defer alloc.free(key);
                try appendJsonString(alloc, out, key);
                try out.append(alloc, ':');
                try appendSingleIndexRuntimeStatusWithGraphMetricRuntime(alloc, out, index_type, item, item_runtime.stats.source_doc_count, embeddings_coverage_policy, embeddings_sparse, coverage_generation, coverage_config_hash, item_runtime.stats.async_indexing, if (index_type == .embeddings) item_runtime.stats.enrichment else null, item_runtime.stats.graph_metric_runtime, item_runtime.stats.resolution, item_runtime.stats.promotion, item_runtime.stats.resolver_replay, item_runtime.metadata, runtime_status.statusHasRuntimeFacts(item_runtime));
            }
        }
        if (expected_group_ids.len > 0) {
            for (expected_group_ids, 0..) |group_id, i| {
                if (emitted_expected[i]) continue;
                var missing = missingAggregateIndexStatus(1);
                canonicalizeConfiguredSourceReplay(&missing, configured_sources);
                if (status_lookup.opening.find(group_id)) |opening| recordOpening(&missing, opening);
                if (emitted) try out.append(alloc, ',');
                emitted = true;
                const key = try std.fmt.allocPrint(alloc, "{d}", .{group_id});
                defer alloc.free(key);
                try appendJsonString(alloc, out, key);
                try out.append(alloc, ':');
                try appendSingleIndexRuntimeStatus(alloc, out, index_type, missing, 0, embeddings_coverage_policy, embeddings_sparse, coverage_generation, coverage_config_hash, .{}, null, null, null, .{}, .{
                    .source = .synthetic_config,
                    .freshness = .missing,
                }, false);
            }
        }
        try out.append(alloc, '}');
        return;
    }

    const aggregate = if (local_statuses) |runtime|
        aggregateIndexStatusIndexed(runtime.items, index_name, expected_group_ids, coverage_generation, coverage_config_hash, status_lookup) orelse
            if (expected_group_ids.len > 0) missingAggregateIndexStatus(expected_group_ids.len) else null
    else if (expected_group_ids.len > 0)
        missingAggregateIndexStatus(expected_group_ids.len)
    else
        null;
    var item = aggregate orelse {
        try appendMinimalIndexRuntimeStatus(alloc, out, index_type, configured_sources);
        return;
    };
    for (status_lookup.opening.slots) |slot| {
        const opening = slot orelse continue;
        if (status_lookup.expectedGroupIndex(expected_group_ids, opening.id) == null) continue;
        if (local_statuses) |runtime| {
            const reported = for (runtime.items, 0..) |entry, i| {
                if (entry.group_id == opening.id and status_lookup.findIndex(i, index_name) != null and runtime_status.statusHasRuntimeFacts(entry)) break true;
            } else false;
            if (reported) continue;
        }
        recordOpening(&item, opening);
    }
    canonicalizeConfiguredSourceReplay(&item, configured_sources);
    try appendSingleIndexRuntimeStatusWithGraphMetricRuntime(alloc, out, index_type, item, item.table_doc_count, embeddings_coverage_policy, embeddings_sparse, coverage_generation, coverage_config_hash, item.async_indexing, if (index_type == .embeddings) item.enrichment else null, item.graph_metric_runtime, item.resolution, item.promotion, item.resolver_replay, null, item.runtime_present);
}

fn appendMinimalIndexRuntimeStatus(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    index_type: ApiIndexType,
    configured_sources: []const []const u8,
) !void {
    try out.appendSlice(alloc, "{\"index_type\":");
    try appendJsonString(alloc, out, indexTypeName(index_type));
    try out.appendSlice(alloc, ",\"milestones\":{\"queryable\":{\"reached\":false,\"blockers\":[\"runtime_observation\"]},\"complete\":{\"reached\":false,\"blockers\":[\"runtime_observation\"]}},\"readiness_state\":\"pending\",\"pending_reasons\":[\"runtime_unavailable\"]");
    try appendConfiguredSourceReadinessStatuses(alloc, out, configured_sources, false, false, false);
    try out.append(alloc, '}');
}

/// Collapse the durable repair state machine into the small vocabulary that is
/// useful to an application or an operator scanning ordinary index status.
/// Detailed phases, identities, retry deadlines, and sequence counters remain
/// available through internal diagnostics.
fn publicIndexRepairState(item: anytype) ?[]const u8 {
    const T = @TypeOf(item);
    // Current observations carry an explicit lifecycle class. Treat it as the
    // authority: a stale or independently sampled status enum cannot invent
    // repair debt for normal backfill. Folded/legacy aggregate types without
    // this field have already applied that classification at their boundary.
    if (@hasField(T, "index_lifecycle_work_class") and
        item.index_lifecycle_work_class != .repair) return null;
    if (@hasField(T, "repair_state")) return item.repair_state;
    if (@hasField(T, "index_repair_status")) {
        if (item.index_repair_status) |status| return @tagName(status);
    }
    if (!@hasField(T, "index_repair_id")) return null;
    const status = index_repair_status.summarize(
        item.index_repair_id != null,
        item.index_repair_automation,
        item.index_repair_phase,
        item.index_repair_wait_reason,
        publicIndexRepairActionRequired(item),
    ) orelse return null;
    return @tagName(status);
}

fn publicIndexRepairActionRequired(item: anytype) bool {
    const T = @TypeOf(item);
    if (@hasField(T, "index_lifecycle_work_class") and
        item.index_lifecycle_work_class != .repair) return false;
    if (@hasField(T, "repair_action_required")) return item.repair_action_required;
    if (@hasField(T, "index_repair_action_required")) return item.index_repair_action_required;
    if (@hasField(T, "index_repair_automation") and
        std.mem.eql(u8, item.index_repair_automation, "paused")) return true;
    if (@hasField(T, "index_repair_phase")) {
        return std.mem.eql(u8, item.index_repair_phase, "terminal");
    }
    if (@hasField(T, "repair_state")) {
        const state = item.repair_state orelse return false;
        return std.mem.eql(u8, state, "paused") or std.mem.eql(u8, state, "failed");
    }
    if (@hasField(T, "index_repair_status")) {
        const status = item.index_repair_status orelse return false;
        return status == .paused or status == .failed;
    }
    return false;
}

fn publicIndexRepairReason(item: anytype) ?[]const u8 {
    const T = @TypeOf(item);
    if (@hasField(T, "index_lifecycle_work_class") and
        item.index_lifecycle_work_class != .repair) return null;
    if (@hasField(T, "repair_reason")) return item.repair_reason;
    if (@hasField(T, "index_repair_last_error")) {
        if (item.index_repair_last_error) |reason| return reason;
    }
    // Corrupt durable state may not have a readable intent/last_error. Its
    // synthetic trigger is still a stable, useful operator diagnosis.
    if (@hasField(T, "index_repair_trigger") and
        !std.mem.eql(u8, item.index_repair_trigger, "none")) return item.index_repair_trigger;
    return null;
}

fn repairActiveGenerationServiceable(item: anytype) bool {
    const T = @TypeOf(item);
    if (@hasField(T, "index_repair_active_generation_serviceable")) {
        return item.index_repair_active_generation_serviceable;
    }
    if (@hasField(T, "repair_active_generation_serviceable")) {
        return item.repair_active_generation_serviceable;
    }
    return false;
}

fn publicIndexRepairLifecycle(item: anytype) index_repair_status.LifecycleProjection {
    const state = publicIndexRepairState(item);
    const status = if (state) |value|
        std.meta.stringToEnum(index_repair_status.IndexRepairStatus, value)
    else
        null;
    return index_repair_status.projectLifecycle(
        status,
        publicIndexRepairActionRequired(item),
        state != null and repairActiveGenerationServiceable(item),
    );
}

fn publicIndexRuntimeView(item: anytype) @TypeOf(item) {
    var view = item;
    // Aggregation projects each shard independently so a serviceable repair
    // generation cannot erase replay debt owned by a sibling shard. Do not
    // project that already-folded view a second time during serialization.
    if (@hasField(@TypeOf(item), "public_runtime_view_projected") and
        item.public_runtime_view_projected) return view;
    if (!repairActiveGenerationServiceable(item) or publicIndexRepairState(item) == null) return view;

    // Candidate generation construction has its own replay session. The
    // active generation remains the query authority until activation, so do
    // not project candidate watermarks onto its public readiness. A durable
    // clean checkpoint is the active generation's publication boundary; an
    // aggregate has already folded each shard's boundary into replay_applied.
    const active_applied = if (@hasField(@TypeOf(item), "projection_checkpoint_applied_sequence") and
        item.projection_checkpoint_applied_sequence > 0)
        item.projection_checkpoint_applied_sequence
    else
        item.replay_applied_sequence;
    view.replay_applied_sequence = active_applied;
    view.replay_target_sequence = active_applied;
    view.replay_catch_up_required = false;
    view.catch_up_active = false;
    view.catch_up_phase = .idle;
    view.catch_up_applied_sequence = active_applied;
    view.catch_up_target_sequence = active_applied;
    return view;
}

fn publicShardIndexRuntimeView(
    item: db_mod.types.DBIndexStats,
    async_indexing: db_mod.types.AsyncIndexingStats,
) db_mod.types.DBIndexStats {
    var view = publicIndexRuntimeView(item);
    if (item.kind != .dense_vector and item.kind != .sparse_vector) return view;
    // A serviceable repair's DB-wide dense worker describes the candidate
    // generation, which is deliberately absent from the public view until
    // activation. Filter it while shard ownership is still available; doing
    // this after aggregation can erase unrelated live catch-up on a sibling.
    if (publicIndexRepairState(item) != null and repairActiveGenerationServiceable(item)) return view;

    // Worker progress has no index identity. It may annotate an already
    // active consumer's phase, but cannot create debt or rewrite watermarks.
    const dense_catch_up = async_indexing.dense_catch_up;
    if (view.catch_up_active and view.catch_up_phase == .idle and dense_catch_up.active)
        view.catch_up_phase = dense_catch_up.phase;

    return view;
}

fn repairStateRank(state: []const u8) u8 {
    // Aggregate toward the least-progressing shard so a partially stalled
    // distributed index is not presented as uniformly rebuilding.
    if (std.mem.eql(u8, state, "failed")) return 5;
    if (std.mem.eql(u8, state, "paused")) return 4;
    if (std.mem.eql(u8, state, "waiting")) return 3;
    if (std.mem.eql(u8, state, "rebuilding")) return 1;
    return 0;
}

fn embeddingActivityPhaseRank(phase: db_mod.types.EmbeddingActivityPhase) u8 {
    return switch (phase) {
        .idle => 0,
        .preparing => 1,
        .publishing => 2,
        .embedding => 3,
        .waiting_retry => 4,
    };
}

/// Public aggregation consumes already-derived owner observations. Keep its
/// selected phase separate from summed counters so an active batch on one
/// shard cannot mask a higher-priority retry owned by another shard.
const AggregatedEmbeddingActivity = struct {
    epoch: u64 = 0,
    phase: db_mod.types.EmbeddingActivityPhase = .idle,
    chunks_created: u64 = 0,
    embedding_batches_completed: u64 = 0,
    embeddings_computed: u64 = 0,
    active_batch_size: u64 = 0,
    last_progress_at_ms: u64 = 0,

    fn merge(
        self: *@This(),
        group_id: u64,
        observation: db_mod.types.EmbeddingActivityStats,
    ) void {
        std.debug.assert(observation.epoch != 0);
        var activity_hasher = std.hash.Wyhash.init(group_id);
        activity_hasher.update(std.mem.asBytes(&observation.epoch));
        self.epoch ^= activity_hasher.final();
        self.chunks_created +|= observation.chunks_created;
        self.embedding_batches_completed +|= observation.embedding_batches_completed;
        self.embeddings_computed +|= observation.embeddings_computed;
        self.active_batch_size +|= observation.active_batch_size;
        const candidate_phase = observation.effectivePhase();
        if (embeddingActivityPhaseRank(candidate_phase) > embeddingActivityPhaseRank(self.phase))
            self.phase = candidate_phase;
        self.last_progress_at_ms = @max(self.last_progress_at_ms, observation.last_progress_at_ms);
    }

    fn effectivePhase(self: @This()) db_mod.types.EmbeddingActivityPhase {
        return self.phase;
    }
};

const PublicEmbeddingActivity = struct {
    epoch: u64 = 0,
    phase: db_mod.types.EmbeddingActivityPhase = .idle,
    chunks_created: u64 = 0,
    embedding_batches_completed: u64 = 0,
    embeddings_computed: u64 = 0,
    active_batch_size: u64 = 0,
    last_progress_at_ms: u64 = 0,

    fn from(observation: anytype) @This() {
        return .{
            .epoch = observation.epoch,
            .phase = observation.effectivePhase(),
            .chunks_created = observation.chunks_created,
            .embedding_batches_completed = observation.embedding_batches_completed,
            .embeddings_computed = observation.embeddings_computed,
            .active_batch_size = observation.active_batch_size,
            .last_progress_at_ms = observation.last_progress_at_ms,
        };
    }

    fn effectivePhase(self: @This()) db_mod.types.EmbeddingActivityPhase {
        return self.phase;
    }
};

const AggregatedIndexStatus = struct {
    // Internal encoder state; never emitted. Aggregate replay fields already
    // contain the per-shard public views and must remain authoritative.
    public_runtime_view_projected: bool = false,
    kind: ?db_mod.types.IndexKind = null,
    load_error: ?[]const u8 = null,
    load_error_matches_desired_incarnation: bool = false,
    load_error_action_required: bool = false,
    // Failure provenance must survive aggregation. A serviceability proof on
    // one shard may hide only that shard's candidate/load failure; it cannot
    // make a different shard queryable.
    load_error_blocks_queryable: bool = false,
    query_blocking_group_count: u64 = 0,
    repair_state: ?[]const u8 = null,
    repair_action_required: bool = false,
    repair_reason: ?[]const u8 = null,
    // This is proof about an observed repair, not the neutral element for an
    // AND reduction. A repair-free aggregate must not suppress live catch-up
    // telemetry merely because every observed repair (there are none) is
    // serviceable.
    repair_active_generation_serviceable: bool = false,
    repair_observation_count: u64 = 0,
    backfill_active: bool = false,
    backfill_progress: f64 = 0.0,
    dense_vector_projection_pending: bool = false,
    dense_posting_frontier: @FieldType(db_mod.types.DBIndexStats, "dense_posting_frontier") = null,
    dense_native_storage_phase: db_mod.types.DenseNativeStoragePhase = .legacy,
    enrichment_failed: bool = false,
    repair_degraded: bool = false,
    repair_issue_count: u64 = 0,
    repair_summary_ready: bool = true,
    repair_issue_count_estimated: bool = false,
    table_doc_count: u64 = 0,
    doc_count: u64 = 0,
    term_count: u64 = 0,
    edge_count: u64 = 0,
    node_count: u64 = 0,
    graph_counts_pending: bool = false,
    graph_relation_drops: index_repair_status.GraphRelationDrops = .{},
    root_node: u64 = 0,
    publication_target_count: u64 = 0,
    publication_target_ready: bool = false,
    publication_target_observation_count: u64 = 0,
    // AND-reduced, exact-incarnation query-admission proof. Count is separate
    // so a missing V15 observation cannot become the boolean identity value.
    serving_snapshot_ready: bool = false,
    serving_snapshot_observation_count: u64 = 0,
    coverage_produced_count: u64 = 0,
    coverage_skipped_count: u64 = 0,
    coverage_terminal_failed_count: u64 = 0,
    embedding_activity: AggregatedEmbeddingActivity = .{},
    coverage_generation: u64 = 0,
    coverage_config_hash: u64 = 0,
    coverage_identity_ready: bool = false,
    coverage_summary_ready: bool = true,
    coverage_config_mismatch_count: u64 = 0,
    replay_applied_sequence: u64 = 0,
    replay_target_sequence: u64 = 0,
    source_replay: [64]db_mod.types.IndexSourceReplayStatus = @as([64]db_mod.types.IndexSourceReplayStatus, @splat(.{ .artifact_name = "" })),
    source_replay_count: usize = 0,
    capacity_blocked: bool = false,
    floor_shortfall_bytes: ?u64 = null,
    replay_catch_up_required: bool = false,
    // All observed physical consumers retain their own checkpoint fence;
    // shard-wide producer telemetry cannot establish this proof.
    scoped_checkpoint_complete: bool = true,
    full_text_admission_blocked: bool = false,
    catch_up_active: bool = false,
    catch_up_phase: db_mod.types.DenseCatchUpStats.Phase = .idle,
    catch_up_applied_sequence: u64 = 0,
    catch_up_target_sequence: u64 = 0,
    text_merge: db_mod.types.TextMergeStats = .{},
    hbc_cache: db_mod.types.HbcCacheStats = .{},
    hbc_posting: db_mod.types.HbcPostingStats = .{ .refresh_pending = false },
    async_indexing: db_mod.types.AsyncIndexingStats = .{},
    enrichment: db_mod.types.EnrichmentStats = .{},
    enrichment_observation_count: u64 = 0,
    graph_metric_runtime: db_mod.types.GraphMetricRuntimeStats = .{},
    resolution: db_mod.types.ReplayStageStats = .{},
    promotion: db_mod.types.ReplayStageStats = .{},
    resolver_replay: db_mod.types.ResolverReplayDiagnostics = .{},
    expected_group_count: u64 = 0,
    reported_group_count: u64 = 0,
    fresh_group_count: u64 = 0,
    fact_group_count: u64 = 0,
    target_observation_group_count: u64 = 0,
    stale_group_count: u64 = 0,
    missing_group_count: u64 = 0,
    recovering_group_count: u64 = 0,
    primary_readable_recovering_group_count: u64 = 0,
    remote_unknown_group_count: u64 = 0,
    unknown_group_count: u64 = 0,
    runtime_present: bool = false,
    runtime_fresh: bool = false,
    algebraic_parse_error_count: u64 = 0,
    algebraic_planner_selected: u64 = 0,
    algebraic_planner_fallback_count: u64 = 0,
    algebraic_planner_last_decision: ?[]const u8 = null,
    algebraic_planner_last_fallback_reason: ?[]const u8 = null,
    algebraic_planner_last_estimated_scan_rows: ?u64 = null,
    algebraic_planner_last_estimated_result_buckets: ?u64 = null,
    algebraic_planner_lifecycle_ready: bool = true,
    algebraic_planner_lifecycle_blocking_reason: ?[]const u8 = null,
    algebraic_graph_traversal_attempt_count: u64 = 0,
    algebraic_graph_traversal_proven_count: u64 = 0,
    algebraic_graph_traversal_rejected_count: u64 = 0,
    algebraic_graph_traversal_fallback_count: u64 = 0,
    algebraic_graph_traversal_result_node_count: u64 = 0,
    algebraic_recommendation_count: u64 = 0,
    algebraic_adaptive_progress_count: u64 = 0,
    algebraic_adaptive_backfilling_count: u64 = 0,
    algebraic_adaptive_ready_count: u64 = 0,
    algebraic_adaptive_stale_count: u64 = 0,
    algebraic_adaptive_dematerialize_recommended_count: u64 = 0,
    algebraic_last_error_reason: ?[]const u8 = null,
    algebraic_schema_version: u32 = 0,
    algebraic_capability_lifecycle_status: ?[]const u8 = null,
    algebraic_active_progress: ?db_mod.types.AlgebraicProgressStatus = null,
};

fn canonicalizeConfiguredSourceReplay(aggregate: *AggregatedIndexStatus, configured_sources: []const []const u8) void {
    var ordered = @as([64]db_mod.types.IndexSourceReplayStatus, @splat(.{ .artifact_name = "" }));
    var ordered_count: usize = 0;
    for (configured_sources) |artifact_name| {
        if (ordered_count == ordered.len) break;
        var status: db_mod.types.IndexSourceReplayStatus = .{ .artifact_name = artifact_name, .observation_count = 0 };
        for (aggregate.source_replay[0..aggregate.source_replay_count]) |existing| {
            if (!std.mem.eql(u8, existing.artifact_name, artifact_name)) continue;
            status = existing;
            break;
        }
        ordered[ordered_count] = status;
        ordered_count += 1;
    }
    // Runtime observations from a replaced configuration are useful to
    // internal diagnostics, but the public readiness contract contains exactly
    // the configured sources in configuration order. Never append stale or
    // unexpected source identities here.
    aggregate.source_replay = ordered;
    aggregate.source_replay_count = ordered_count;
}

fn accumulateSourceReplayStatus(aggregate: *AggregatedIndexStatus, source: db_mod.types.IndexSourceReplayStatus) void {
    for (aggregate.source_replay[0..aggregate.source_replay_count]) |*existing| {
        if (!std.mem.eql(u8, existing.artifact_name, source.artifact_name)) continue;
        existing.published_sequence +|= source.published_sequence;
        existing.target_sequence +|= source.target_sequence;
        existing.failed = existing.failed or source.failed;
        existing.repair_issue_count +|= source.repair_issue_count;
        existing.repair_summary_ready = existing.repair_summary_ready and source.repair_summary_ready;
        existing.producer_complete = existing.producer_complete and source.producer_complete;
        existing.observation_count +|= source.observation_count;
        return;
    }
    if (aggregate.source_replay_count == aggregate.source_replay.len) return;
    aggregate.source_replay[aggregate.source_replay_count] = source;
    aggregate.source_replay_count += 1;
}

fn expectedGroupIndex(expected_group_ids: []const u64, group_id: u64) ?usize {
    for (expected_group_ids, 0..) |expected, i| {
        if (expected == group_id) return i;
    }
    return null;
}

fn expectedGroupAllowsStatus(expected_group_ids: []const u64, group_id: u64) bool {
    if (expected_group_ids.len == 0) return true;
    return expectedGroupIndex(expected_group_ids, group_id) != null;
}

// Keep missing_group_count as the conservative internal coverage deficit.
// Splitting its public explanation must never upgrade readiness.
fn recordOpening(item: *AggregatedIndexStatus, opening: runtime_status.OpeningGroups.Group) void {
    if (item.recovering_group_count >= item.missing_group_count) return;
    item.recovering_group_count += 1;
    if (opening.primary_readable) item.primary_readable_recovering_group_count += 1;
}

fn missingAggregateIndexStatus(expected_group_count: usize) AggregatedIndexStatus {
    return .{
        .backfill_active = true,
        .replay_catch_up_required = true,
        .expected_group_count = @intCast(expected_group_count),
        .missing_group_count = @intCast(expected_group_count),
    };
}

fn statusFreshnessCountsAsFresh(metadata: runtime_status.RuntimeStatusMetadata) bool {
    return metadata.freshness == .fresh;
}

fn statusFreshnessName(freshness: runtime_status.RuntimeStatusFreshness) []const u8 {
    return @tagName(freshness);
}

fn statusSourceName(source: runtime_status.RuntimeStatusSource) []const u8 {
    return @tagName(source);
}

fn statusFreshnessCountsAsRemoteUnknown(metadata: runtime_status.RuntimeStatusMetadata) bool {
    return metadata.freshness == .remote_unknown;
}

const IndexObservationAuthority = struct {
    runtime_present: bool,
    incarnation_current: bool,
    facts_authoritative: bool,
    freshness_authoritative: bool,
    readiness_authoritative: bool,
    convergence_authoritative: bool,
    coverage_authoritative: bool,
};

const IndexReadinessObservation = struct {
    expected_source_observations: u64,
    observation_available: bool,
    observation_fresh: bool,
    target_observation_complete: bool,
    topology_complete: bool,
    incarnation_current: bool,
    sources_complete: bool,

    fn completionFencesClear(self: @This()) bool {
        return self.observation_fresh and
            self.target_observation_complete and
            self.topology_complete and
            self.incarnation_current and
            self.sources_complete;
    }
};

const IndexCompletionFences = struct {
    observation: IndexReadinessObservation,
    backfill_active: bool,
    repair_blocks_complete: bool,
    replay_catch_up_required: bool,
    catch_up_active: bool,
    publication_pending: bool,
    coverage_pending: bool,

    fn blocked(self: @This()) bool {
        if (!self.observation.completionFencesClear()) return true;
        if (self.backfill_active) return true;
        if (self.repair_blocks_complete) return true;
        if (self.replay_catch_up_required) return true;
        if (self.catch_up_active) return true;
        if (self.publication_pending) return true;
        return self.coverage_pending;
    }
};

const IndexReadinessState = enum {
    failed,
    queryable_partial,
    pending,
    ready,
};

const IndexReadinessEvaluation = struct {
    completion_blocked: bool,
    pending: bool,
    queryable_partial: bool,
    queryable: bool,
    complete: bool,
    state: IndexReadinessState,

    pub fn evaluate(input: struct {
        completion_fences: IndexCompletionFences,
        failed: bool,
        serving_failed: bool,
        partial_generation_serviceable: bool,
        stale_generation_serviceable: bool,
    }) @This() {
        const completion_blocked = input.completion_fences.blocked();
        const pending = !input.failed and completion_blocked;
        const complete = !input.failed and !completion_blocked;
        const observation = input.completion_fences.observation;
        const queryable_partial = !input.serving_failed and (completion_blocked or input.failed) and
            input.partial_generation_serviceable and
            ((observation.observation_fresh and observation.topology_complete and observation.incarnation_current) or
                input.stale_generation_serviceable);
        const state: IndexReadinessState = if (input.failed)
            .failed
        else if (queryable_partial)
            .queryable_partial
        else if (pending)
            .pending
        else
            .ready;
        return .{
            .completion_blocked = completion_blocked,
            .pending = pending,
            .queryable_partial = queryable_partial,
            .queryable = queryable_partial or complete,
            .complete = complete,
            .state = state,
        };
    }
};

/// Produce the observation/topology portion of readiness once. Progress,
/// readiness state, milestones, and pending reasons must not reconstruct this
/// independently or a partial cluster observation can look 100% complete.
fn indexReadinessObservation(
    item: anytype,
    authority: IndexObservationAuthority,
    coverage_generation: u64,
) IndexReadinessObservation {
    const Item = @TypeOf(item);
    const expected_source_observations: u64 = if (@hasField(Item, "fresh_group_count"))
        @max(1, item.fresh_group_count)
    else
        1;
    const topology_complete = if (@hasField(Item, "expected_group_count") and @hasField(Item, "fresh_group_count"))
        item.expected_group_count == item.fresh_group_count
    else
        true;
    const observation_fresh = authority.freshness_authoritative;
    const sources_complete = if (@hasField(Item, "source_replay")) blk: {
        const sources = if (@hasField(Item, "source_replay_count"))
            item.source_replay[0..item.source_replay_count]
        else
            item.source_replay;
        break :blk indexSourcesComplete(sources, observation_fresh, topology_complete, expected_source_observations);
    } else true;
    return .{
        .expected_source_observations = expected_source_observations,
        .observation_available = authority.facts_authoritative,
        .observation_fresh = observation_fresh,
        .target_observation_complete = authority.convergence_authoritative,
        .topology_complete = topology_complete,
        .incarnation_current = coverage_generation != 0 and authority.incarnation_current,
        .sources_complete = sources_complete,
    };
}

fn indexObservationIsDerived(item: anytype) bool {
    const Item = @TypeOf(item);
    if (!@hasField(Item, "kind")) return false;
    const kind = if (@typeInfo(@TypeOf(item.kind)) == .optional)
        item.kind orelse return false
    else
        item.kind;
    return kind == .dense_vector or kind == .sparse_vector;
}

/// Classifies one index observation at the only boundary where table-level
/// freshness, index-local fencing, and derived-incarnation identity meet.
/// Both shard serialization and table aggregation consume this result so a
/// serviceable catching-up generation cannot be queryable in one view and
/// stale in the other.
fn classifyIndexObservation(
    item: anytype,
    metadata: ?runtime_status.RuntimeStatusMetadata,
    runtime_present: bool,
    expected_generation: u64,
    expected_config_hash: u64,
) IndexObservationAuthority {
    const Item = @TypeOf(item);
    const incarnation_current = coverageIdentityMatches(item, expected_generation, expected_config_hash);
    if (!runtime_present) return .{
        .runtime_present = false,
        .incarnation_current = incarnation_current,
        .facts_authoritative = false,
        .freshness_authoritative = false,
        .readiness_authoritative = false,
        .convergence_authoritative = false,
        .coverage_authoritative = false,
    };

    const explicitly_stale = if (@hasField(Item, "runtime_observation_stale"))
        item.runtime_observation_stale
    else
        false;
    const cache_proves_serviceability = if (@hasField(Item, "runtime_observation_serviceable"))
        item.runtime_observation_serviceable
    else
        false;
    const targeted_sibling_proves_authority = if (@hasField(Item, "runtime_observation_targeted_sibling"))
        item.runtime_observation_targeted_sibling
    else
        false;
    const coverage_identity_ready = if (@hasField(Item, "coverage_identity_ready"))
        item.coverage_identity_ready
    else
        expected_generation == 0;
    const coverage_summary_ready = if (@hasField(Item, "coverage_summary_ready"))
        item.coverage_summary_ready
    else
        true;
    const index_target_observation_complete = if (@hasField(Item, "runtime_target_observation_complete"))
        item.runtime_target_observation_complete
    else
        true;
    const target_observation_complete = if (metadata) |value|
        value.target_observation_complete and index_target_observation_complete
    else if (@hasField(Item, "target_observation_group_count") and @hasField(Item, "expected_group_count"))
        item.expected_group_count == 0 or item.target_observation_group_count == item.expected_group_count
    else
        true;
    const repair_proves_serviceability = publicIndexRepairState(item) != null and
        repairActiveGenerationServiceable(item);
    const published_snapshot_proves_serviceability = indexObservationIsDerived(item) and
        @hasField(Item, "serving_snapshot_ready") and item.serving_snapshot_ready;
    const transition_serviceable = if (metadata) |value|
        incarnation_current and
            ((targeted_sibling_proves_authority and
                (value.freshness == .opening or value.freshness == .catching_up) and
                (!indexObservationIsDerived(item) or
                    (coverage_identity_ready and coverage_summary_ready))) or
                (value.freshness == .catching_up and
                    indexObservationIsDerived(item) and
                    coverage_identity_ready and
                    coverage_summary_ready and
                    (cache_proves_serviceability or repair_proves_serviceability)))
    else
        false;
    // Runtime facts are immutable and incarnation-scoped. A missed owner
    // heartbeat may make activity and convergence stale, but it cannot erase
    // the last accepted identity or counters. Exact structural fences still
    // revoke this authority through `runtime_observation_stale`.
    const facts_authoritative = !explicitly_stale and incarnation_current and
        (if (metadata != null)
            true
        else if (@hasField(Item, "fact_group_count") and @hasField(Item, "expected_group_count"))
            item.expected_group_count > 0 and item.fact_group_count == item.expected_group_count
        else
            true);
    // Aggregates have already reduced the per-shard freshness decision and do
    // not carry one table-level metadata label. Their stale/missing counters
    // remain an independent completeness fence during serialization.
    const metadata_authoritative = if (metadata) |value|
        statusFreshnessCountsAsFresh(value) or transition_serviceable or
            (incarnation_current and
                (cache_proves_serviceability or published_snapshot_proves_serviceability))
    else if (@hasField(Item, "runtime_fresh"))
        item.runtime_fresh
    else
        true;
    const freshness_authoritative = !explicitly_stale and metadata_authoritative;
    const readiness_authoritative = freshness_authoritative and incarnation_current;
    return .{
        .runtime_present = true,
        .incarnation_current = incarnation_current,
        .facts_authoritative = facts_authoritative,
        .freshness_authoritative = freshness_authoritative,
        .readiness_authoritative = readiness_authoritative,
        .convergence_authoritative = target_observation_complete,
        // Coverage may be incomplete, but its counters are authoritative once
        // the observation is fresh and bound to the requested incarnation.
        .coverage_authoritative = readiness_authoritative and target_observation_complete,
    };
}

fn aggregateIndexStatus(
    runtimes: []const runtime_status.LocalTableRuntimeStatus,
    index_name: []const u8,
    expected_group_ids: []const u64,
    coverage_config_hash: u64,
) ?AggregatedIndexStatus {
    return aggregateIndexStatusIndexed(runtimes, index_name, expected_group_ids, 0, coverage_config_hash, null);
}

fn aggregateIndexStatusIndexed(
    runtimes: []const runtime_status.LocalTableRuntimeStatus,
    index_name: []const u8,
    expected_group_ids: []const u64,
    coverage_generation: u64,
    coverage_config_hash: u64,
    status_lookup: ?*const RuntimeStatusLookup,
) ?AggregatedIndexStatus {
    var aggregate: AggregatedIndexStatus = .{
        .public_runtime_view_projected = true,
        .coverage_config_hash = coverage_config_hash,
    };
    var found = false;
    var materialization_count: usize = 0;
    var active_count: usize = 0;
    var active_progress_sum: f64 = 0.0;

    for (runtimes, 0..) |runtime, runtime_index| {
        const expected = if (status_lookup) |lookup|
            expected_group_ids.len == 0 or lookup.expectedGroupIndex(expected_group_ids, runtime.group_id) != null
        else
            expectedGroupAllowsStatus(expected_group_ids, runtime.group_id);
        if (!expected) continue;
        const item = if (status_lookup) |lookup|
            lookup.findIndex(runtime_index, index_name) orelse continue
        else
            findIndexStatus(runtime.stats.indexes, index_name) orelse continue;
        found = true;
        if (aggregate.kind == null) aggregate.kind = item.kind;
        const runtime_present = runtime_status.statusHasRuntimeFacts(runtime);
        if (!runtime_present) continue;
        aggregate.reported_group_count += 1;
        aggregate.runtime_present = true;
        // Source cardinality belongs to the table observation, not the index
        // incarnation. Retain it even when this index is fenced or its owner
        // heartbeat is stale; convergence authority independently decides
        // whether the count can satisfy completion.
        aggregate.table_doc_count +|= runtime.stats.source_doc_count;
        const matches_desired_incarnation = coverageIdentityMatches(item, coverage_generation, coverage_config_hash);
        const shard_repair_lifecycle = publicIndexRepairLifecycle(item);
        // A runnable repair owns the quarantined candidate and its load error.
        // That error is recovery input, not a second terminal serving failure:
        // the repair lifecycle already carries the correct query/complete
        // fences. Preserve fail-closed aggregation for an ordinary failed
        // sibling and for a repair that has stopped and needs operator action.
        const shard_load_error_is_terminal = item.load_error != null and
            (publicIndexRepairState(item) == null or shard_repair_lifecycle.action_required);
        const shard_load_failure_blocks = matches_desired_incarnation and shard_load_error_is_terminal and
            !shard_repair_lifecycle.active_generation_serviceable;
        // This counter is the cross-shard terminal-failure reduction. Repair
        // admission is reduced independently below, retaining its recoverable
        // lifecycle instead of relabelling a blocked rebuild as a failure.
        // `enrichment_failed` records isolated source outcomes. The physical
        // index remains safe to query (including as an empty published shard),
        // so only generation/load failures belong in query admission.
        if (shard_load_failure_blocks) {
            aggregate.query_blocking_group_count +|= 1;
        }
        // Integrity failures are current index-scoped facts even when the
        // surrounding runtime snapshot is stale or failed. Preserve an old
        // incarnation's diagnostic, but prefer and separately identify a
        // failure that belongs to the desired incarnation so readiness never
        // conflates the two.
        if (item.load_error) |load_error| {
            if (matches_desired_incarnation) {
                const actionable = publicIndexRepairState(item) != null and
                    publicIndexRepairActionRequired(item);
                const prefer_blocking = shard_load_failure_blocks and !aggregate.load_error_blocks_queryable;
                const same_blocking = shard_load_failure_blocks == aggregate.load_error_blocks_queryable;
                const prefer_actionable = same_blocking and actionable and !aggregate.load_error_action_required;
                const same_actionability = same_blocking and actionable == aggregate.load_error_action_required;
                const prefer_deterministic = aggregate.load_error == null or
                    std.mem.order(u8, load_error, aggregate.load_error.?) == .lt;
                if (!aggregate.load_error_matches_desired_incarnation or prefer_blocking or prefer_actionable or
                    (same_actionability and prefer_deterministic))
                {
                    aggregate.load_error = load_error;
                    aggregate.load_error_action_required = actionable;
                    aggregate.load_error_blocks_queryable = shard_load_failure_blocks;
                }
                aggregate.load_error_matches_desired_incarnation = true;
            } else if (aggregate.load_error == null) {
                aggregate.load_error = load_error;
            }
        }
        const authority = classifyIndexObservation(
            item,
            runtime.metadata,
            runtime_present,
            coverage_generation,
            coverage_config_hash,
        );
        // Target observation is a group-level convergence watermark, separate
        // from this index's incarnation match. A stale incarnation should
        // report config_mismatch without fabricating a second target gap.
        if (authority.convergence_authoritative)
            aggregate.target_observation_group_count += 1;
        const index_observation_fresh = authority.freshness_authoritative;
        if (index_observation_fresh) {
            aggregate.fresh_group_count += 1;
            aggregate.runtime_fresh = true;
        } else if (statusFreshnessCountsAsRemoteUnknown(runtime.metadata)) {
            aggregate.remote_unknown_group_count += 1;
        } else if (runtime.metadata.freshness == .unknown) {
            aggregate.unknown_group_count += 1;
        } else {
            aggregate.stale_group_count += 1;
        }
        const observation_current = authority.facts_authoritative;
        if (observation_current) aggregate.fact_group_count += 1;
        if (index_observation_fresh and !authority.incarnation_current)
            aggregate.coverage_config_mismatch_count += 1;
        // A serviceability proof is scoped to the dense incarnation itself,
        // not to the table-status publication epoch. Preserve it across a
        // transiently stale in-place observation so sibling index DDL cannot
        // revoke a generation that the query gate still serves.
        if (coverageIdentityMatches(item, coverage_generation, coverage_config_hash)) {
            if (item.kind == .dense_vector or item.kind == .sparse_vector) {
                aggregate.serving_snapshot_ready = if (aggregate.serving_snapshot_observation_count == 0)
                    item.serving_snapshot_ready
                else
                    aggregate.serving_snapshot_ready and item.serving_snapshot_ready;
                aggregate.serving_snapshot_observation_count +|= 1;
            }
            if (publicIndexRepairState(item)) |state| {
                aggregate.repair_active_generation_serviceable = if (aggregate.repair_observation_count == 0)
                    item.index_repair_active_generation_serviceable
                else
                    aggregate.repair_active_generation_serviceable and
                        item.index_repair_active_generation_serviceable;
                aggregate.repair_observation_count += 1;
                const action_required = publicIndexRepairActionRequired(item);
                const reason = publicIndexRepairReason(item);
                const replace_state = aggregate.repair_state == null or
                    repairStateRank(state) > repairStateRank(aggregate.repair_state.?);
                if (replace_state) {
                    aggregate.repair_state = state;
                    aggregate.repair_action_required = action_required;
                    aggregate.repair_reason = reason;
                } else if (std.mem.eql(u8, state, aggregate.repair_state.?)) {
                    // Any shard requiring intervention makes the distributed
                    // index actionable. Prefer a reason from that class, then
                    // use lexical order to make aggregation deterministic.
                    const prefer_actionable = action_required and !aggregate.repair_action_required;
                    const same_actionability = action_required == aggregate.repair_action_required;
                    const prefer_reason = reason != null and
                        (aggregate.repair_reason == null or
                            std.mem.order(u8, reason.?, aggregate.repair_reason.?) == .lt);
                    if (prefer_actionable or (same_actionability and prefer_reason)) {
                        aggregate.repair_reason = reason;
                    }
                    aggregate.repair_action_required = aggregate.repair_action_required or action_required;
                }
            }
        }
        if (index_observation_fresh) {
            // Graph-metric maintenance is a runtime-wide observation, not an
            // index-incarnation artifact. Preserve fresh ownership and worker
            // progress even while this index's replacement materialization is
            // still converging; shard status exposes the same live fact.
            aggregateGraphMetricRuntimeStats(&aggregate.graph_metric_runtime, runtime.stats.graph_metric_runtime);
        }
        // Preserve immutable counters from an exact-incarnation cached
        // observation even when its owner heartbeat is stale. Convergence is
        // fenced independently below, so these remain progress facts rather
        // than a claim that coverage is complete for the latest target.
        if (observation_current) {
            if (!item.coverage_summary_ready) {
                aggregate.coverage_summary_ready = false;
            } else {
                aggregate.coverage_produced_count +|= item.coverage_produced_count;
                aggregate.coverage_skipped_count +|= item.coverage_skipped_count;
                aggregate.coverage_terminal_failed_count +|= item.coverage_terminal_failed_count;
            }
        }
        // Materialization and replay facts are scoped to the index
        // incarnation. Retaining an old runtime observation is useful for
        // diagnostics, but publishing its counts as the new index would make
        // delete/recreate and schema replacement appear query-ready before
        // repair has produced the replacement artifact.
        if (!observation_current) {
            aggregate.backfill_active = true;
            aggregate.replay_catch_up_required = true;
            continue;
        }
        materialization_count += 1;
        // Source sequences are shard-local. Do not add unrelated clocks.
        aggregate.dense_posting_frontier = if (materialization_count == 1) item.dense_posting_frontier else null;
        aggregate.dense_native_storage_phase = if (materialization_count == 1)
            item.dense_native_storage_phase
        else
            @fromBackingInt(@min(
                @backingInt(aggregate.dense_native_storage_phase),
                @backingInt(item.dense_native_storage_phase),
            ));
        const public_item = publicShardIndexRuntimeView(item, runtime.stats.async_indexing);
        if (public_item.dense_vector_projection_pending) aggregate.dense_vector_projection_pending = true;
        aggregate.doc_count += item.doc_count;
        aggregate.term_count += item.term_count;
        aggregate.edge_count += item.edge_count;
        aggregate.graph_relation_drops.add(item.graph_relation_drops);
        aggregate.graph_counts_pending = aggregate.graph_counts_pending or item.graph_counts_pending;
        aggregate.node_count += item.node_count;
        aggregate.root_node = if (materialization_count == 1) item.root_node else 0;
        if (item.kind == .dense_vector) {
            aggregate.publication_target_count +|= item.publication_target_count;
            aggregate.publication_target_ready = if (aggregate.publication_target_observation_count == 0)
                item.publication_target_ready
            else
                aggregate.publication_target_ready and item.publication_target_ready;
            aggregate.publication_target_observation_count +|= 1;
        }
        if (item.kind == .dense_vector or item.kind == .sparse_vector) {
            if (item.embedding_activity.epoch != 0) {
                aggregate.embedding_activity.merge(runtime.group_id, item.embedding_activity);
            }
        }
        aggregate.full_text_admission_blocked = aggregate.full_text_admission_blocked or fullTextAdmissionBlocked(public_item);
        aggregate.scoped_checkpoint_complete = aggregate.scoped_checkpoint_complete and
            consumerCheckpointComplete(public_item);
        aggregate.replay_applied_sequence += public_item.replay_applied_sequence;
        aggregate.replay_target_sequence += public_item.replay_target_sequence;
        for (public_item.source_replay) |source| accumulateSourceReplayStatus(&aggregate, source);
        if (item.capacity_blocked) {
            aggregate.capacity_blocked = true;
            if (item.floor_shortfall_bytes) |n| aggregate.floor_shortfall_bytes = @max(aggregate.floor_shortfall_bytes orelse 0, n);
        }
        if (public_item.replay_catch_up_required) aggregate.replay_catch_up_required = true;
        if (item.enrichment_failed) aggregate.enrichment_failed = true;
        if (item.repair_degraded) aggregate.repair_degraded = true;
        aggregate.repair_issue_count += item.repair_issue_count;
        if (!item.repair_summary_ready) aggregate.repair_summary_ready = false;
        if (item.repair_issue_count_estimated) aggregate.repair_issue_count_estimated = true;
        aggregate.catch_up_applied_sequence += public_item.catch_up_applied_sequence;
        aggregate.catch_up_target_sequence += public_item.catch_up_target_sequence;
        if (public_item.catch_up_active) aggregate.catch_up_active = true;
        if (@backingInt(public_item.catch_up_phase) > @backingInt(aggregate.catch_up_phase)) aggregate.catch_up_phase = public_item.catch_up_phase;
        aggregateTextMergeStats(&aggregate.text_merge, item.text_merge);
        aggregateHbcCacheStats(&aggregate.hbc_cache, item.hbc_cache);
        aggregateHbcPostingStats(&aggregate.hbc_posting, item.hbc_posting);
        aggregate.algebraic_parse_error_count += item.algebraic_parse_error_count;
        aggregate.algebraic_planner_selected += item.algebraic_planner_selected;
        aggregate.algebraic_planner_fallback_count += item.algebraic_planner_fallback_count;
        if (item.algebraic_planner_last_decision != null) aggregate.algebraic_planner_last_decision = item.algebraic_planner_last_decision;
        if (item.algebraic_planner_last_fallback_reason != null) aggregate.algebraic_planner_last_fallback_reason = item.algebraic_planner_last_fallback_reason;
        if (item.algebraic_planner_last_estimated_scan_rows != null) aggregate.algebraic_planner_last_estimated_scan_rows = item.algebraic_planner_last_estimated_scan_rows;
        if (item.algebraic_planner_last_estimated_result_buckets != null) aggregate.algebraic_planner_last_estimated_result_buckets = item.algebraic_planner_last_estimated_result_buckets;
        if (!item.algebraic_planner_lifecycle_ready) aggregate.algebraic_planner_lifecycle_ready = false;
        if (item.algebraic_planner_lifecycle_blocking_reason != null) aggregate.algebraic_planner_lifecycle_blocking_reason = item.algebraic_planner_lifecycle_blocking_reason;
        aggregate.algebraic_graph_traversal_attempt_count += item.algebraic_graph_traversal_attempt_count;
        aggregate.algebraic_graph_traversal_proven_count += item.algebraic_graph_traversal_proven_count;
        aggregate.algebraic_graph_traversal_rejected_count += item.algebraic_graph_traversal_rejected_count;
        aggregate.algebraic_graph_traversal_fallback_count += item.algebraic_graph_traversal_fallback_count;
        aggregate.algebraic_graph_traversal_result_node_count += item.algebraic_graph_traversal_result_node_count;
        aggregate.algebraic_recommendation_count += item.algebraic_recommendation_count;
        aggregate.algebraic_adaptive_progress_count += item.algebraic_adaptive_progress_count;
        aggregate.algebraic_adaptive_backfilling_count += item.algebraic_adaptive_backfilling_count;
        aggregate.algebraic_adaptive_ready_count += item.algebraic_adaptive_ready_count;
        aggregate.algebraic_adaptive_stale_count += item.algebraic_adaptive_stale_count;
        aggregate.algebraic_adaptive_dematerialize_recommended_count += item.algebraic_adaptive_dematerialize_recommended_count;
        if (item.algebraic_last_error_reason != null) aggregate.algebraic_last_error_reason = item.algebraic_last_error_reason;
        aggregate.algebraic_schema_version = @max(aggregate.algebraic_schema_version, item.algebraic_schema_version);
        if (item.algebraic_capability_lifecycle_status) |status| {
            if (aggregate.algebraic_capability_lifecycle_status == null or algebraicCapabilityLifecycleRanksHigher(status, aggregate.algebraic_capability_lifecycle_status.?)) {
                aggregate.algebraic_capability_lifecycle_status = status;
            }
        }
        if (item.algebraic_active_progress) |progress| {
            if (aggregate.algebraic_active_progress == null or algebraicProgressSummaryRanksHigher(progress, aggregate.algebraic_active_progress.?)) {
                aggregate.algebraic_active_progress = progress;
            }
        }
        db_mod.types.accumulateAsyncIndexingStats(&aggregate.async_indexing, runtime.stats.async_indexing);
        aggregateEnrichmentStats(
            &aggregate.enrichment,
            runtime.stats.enrichment,
            aggregate.enrichment_observation_count == 0,
        );
        aggregate.enrichment_observation_count +|= 1;
        aggregateReplayStageStats(&aggregate.resolution, runtime.stats.resolution);
        aggregateReplayStageStats(&aggregate.promotion, runtime.stats.promotion);
        aggregateResolverReplayDiagnostics(&aggregate.resolver_replay, runtime.stats.resolver_replay);
        if (public_item.backfill_active) {
            aggregate.backfill_active = true;
            active_count += 1;
            active_progress_sum += public_item.backfill_progress;
        }
    }

    aggregate.expected_group_count = if (expected_group_ids.len > 0)
        @intCast(expected_group_ids.len)
    else
        aggregate.reported_group_count;
    if ((aggregate.fact_group_count > 0 or
        aggregate.repair_active_generation_serviceable) and
        aggregate.coverage_config_mismatch_count == 0 and
        aggregate.fact_group_count == aggregate.expected_group_count)
    {
        aggregate.coverage_generation = coverage_generation;
        aggregate.coverage_config_hash = coverage_config_hash;
        aggregate.coverage_identity_ready = coverage_generation != 0;
    }
    aggregate.missing_group_count = aggregate.expected_group_count -| aggregate.reported_group_count;
    // Authority is a whole-index claim. A missing, stale, or wrong-incarnation
    // shard has no phase proof, so the distributed view must not inherit a
    // more advanced phase from the shards that happened to answer.
    if (@as(u64, @intCast(materialization_count)) != aggregate.expected_group_count) {
        aggregate.dense_posting_frontier = null;
        aggregate.dense_native_storage_phase = .legacy;
    }
    // The public publication target is a whole-index proof. A sum over only
    // the currently observed shards is useful internally, but it must not be
    // exposed as exact when topology or incarnation authority is incomplete.
    // Readiness already fails closed on those conditions; keep the specialized
    // publication object under the same proof boundary.
    if (aggregate.kind == .dense_vector and
        (aggregate.publication_target_observation_count != aggregate.expected_group_count or
            aggregate.expected_group_count != aggregate.fresh_group_count))
    {
        aggregate.publication_target_ready = false;
    }
    if ((aggregate.kind == .dense_vector or aggregate.kind == .sparse_vector) and
        aggregate.serving_snapshot_observation_count != aggregate.expected_group_count)
    {
        aggregate.serving_snapshot_ready = false;
    }
    if (aggregate.expected_group_count != aggregate.fresh_group_count) {
        aggregate.enrichment.projection_checkpoint_identity_consistent = false;
        aggregate.enrichment.projection_checkpoint_generation = 0;
        aggregate.enrichment.projection_checkpoint_config_hash = 0;
    }
    if (aggregate.missing_group_count > 0 or aggregate.stale_group_count > 0 or aggregate.remote_unknown_group_count > 0) {
        aggregate.backfill_active = true;
        aggregate.replay_catch_up_required = true;
        if (active_count == 0) aggregate.backfill_progress = 0.0;
    }
    if (!found and expected_group_ids.len == 0) return null;
    if (active_count > 0) aggregate.backfill_progress = active_progress_sum / @as(f64, @floatFromInt(active_count));
    normalizeReadyEmbeddingsAggregate(&aggregate);
    return aggregate;
}

fn coverageIdentityMatches(item: anytype, expected_generation: u64, expected_config_hash: u64) bool {
    if (@hasField(@TypeOf(item), "coverage_config_hash") and item.coverage_config_hash != expected_config_hash) return false;
    if (expected_generation != 0) {
        if (!@hasField(@TypeOf(item), "coverage_identity_ready") or !item.coverage_identity_ready) return false;
        if (!@hasField(@TypeOf(item), "coverage_generation") or item.coverage_generation != expected_generation) return false;
    }
    return true;
}

fn fullTextAdmissionBlocked(item: anytype) bool {
    const Item = @TypeOf(item);
    if (@hasField(Item, "full_text_admission_blocked")) return item.full_text_admission_blocked;
    return @hasField(Item, "index_lifecycle_work_class") and item.kind == .full_text and
        item.index_lifecycle_work_class == .initial_build and !item.serving_snapshot_ready;
}

/// Physical checkpoint completion is independent of materialization counts
/// and producer telemetry. Aggregates carry the conjunction of their shards.
fn consumerCheckpointComplete(item: anytype) bool {
    const Item = @TypeOf(item);
    if (@hasField(Item, "projection_checkpoint_status") and !std.mem.eql(u8, item.projection_checkpoint_status, "clean")) return false;
    // Initial materialization deliberately has no public repair status.
    // Only the resident admission bit can distinguish a published checkpoint
    // retained during receipt replay from a gated catalog generation.
    if (fullTextAdmissionBlocked(item)) return false;
    if (@hasField(Item, "scoped_checkpoint_complete") and !item.scoped_checkpoint_complete) return false;
    return true;
}

fn normalizeReadyEmbeddingsAggregate(aggregate: *AggregatedIndexStatus) void {
    const kind = aggregate.kind orelse return;
    if (kind != .dense_vector and kind != .sparse_vector) return;
    if (aggregate.reported_group_count == 0 or
        aggregate.missing_group_count > 0 or
        aggregate.stale_group_count > 0 or
        aggregate.unknown_group_count > 0 or
        aggregate.remote_unknown_group_count > 0 or
        aggregate.expected_group_count != aggregate.fresh_group_count) return;
    if (aggregate.load_error != null or aggregate.repair_degraded or aggregate.enrichment_failed) return;
    if (!consumerCheckpointComplete(aggregate.*)) {
        aggregate.backfill_active = true;
        aggregate.backfill_progress = @min(aggregate.backfill_progress, 0.999);
        return;
    }
    if (aggregate.dense_vector_projection_pending) return;
    const enrichment_blocked = aggregate.enrichment.enabled and (aggregate.enrichment.retrying or aggregate.enrichment.worker_failed);
    if (enrichment_blocked) return;
    const complete_materialization = aggregate.coverage_identity_ready and
        aggregate.coverage_summary_ready and
        aggregate.coverage_config_mismatch_count == 0 and
        aggregate.coverage_terminal_failed_count == 0 and
        coverageAllSourcesTerminal(
            aggregate.table_doc_count,
            aggregate.coverage_produced_count,
            aggregate.coverage_skipped_count,
            aggregate.coverage_terminal_failed_count,
        );
    // A dense session can remain active while flushing an already-published
    // applied watermark. Once every source has a terminal outcome and the
    // corresponding artifacts are query-visible, that internal finalization
    // is not public readiness debt. A session still blocks when materialized
    // coverage is incomplete.
    if (aggregate.replay_target_sequence == 0 or
        aggregate.replay_applied_sequence < aggregate.replay_target_sequence) return;
    if (aggregate.catch_up_target_sequence > aggregate.catch_up_applied_sequence) return;
    if (!complete_materialization) return;
    if (!embeddingsArtifactPublishComplete(aggregate.*, kind == .sparse_vector, aggregate.coverage_produced_count)) return;

    aggregate.replay_catch_up_required = false;
    aggregate.catch_up_active = false;
    aggregate.catch_up_phase = .idle;
    aggregate.backfill_active = false;
    aggregate.backfill_progress = 1.0;
}

fn algebraicProgressSummaryRanksHigher(
    progress: db_mod.types.AlgebraicProgressStatus,
    selected: db_mod.types.AlgebraicProgressStatus,
) bool {
    if (std.mem.eql(u8, progress.lifecycle, "backfilling") and !std.mem.eql(u8, selected.lifecycle, "backfilling")) return true;
    if (!std.mem.eql(u8, progress.lifecycle, selected.lifecycle)) return false;
    if (progress.target_sequence != selected.target_sequence) return progress.target_sequence > selected.target_sequence;
    return progress.rows_processed > selected.rows_processed;
}

fn algebraicCapabilityLifecycleRanksHigher(status: []const u8, selected: []const u8) bool {
    return algebraicCapabilityLifecycleRank(status) > algebraicCapabilityLifecycleRank(selected);
}

fn algebraicCapabilityLifecycleRank(status: []const u8) u8 {
    if (std.mem.eql(u8, status, "rebuild_required")) return 30;
    if (std.mem.eql(u8, status, "stale")) return 20;
    if (std.mem.eql(u8, status, "backfilling")) return 10;
    if (std.mem.eql(u8, status, "current")) return 0;
    return 5;
}

fn aggregateResolverReplayDiagnostics(dst: *db_mod.types.ResolverReplayDiagnostics, src: db_mod.types.ResolverReplayDiagnostics) void {
    dst.resolver_count += src.resolver_count;
    dst.resolution_runtime_present = dst.resolution_runtime_present or src.resolution_runtime_present;
    dst.resolution_worker_started = dst.resolution_worker_started or src.resolution_worker_started;
    dst.promotion_runtime_present = dst.promotion_runtime_present or src.promotion_runtime_present;
    dst.promotion_worker_started = dst.promotion_worker_started or src.promotion_worker_started;
    if (dst.resolvers.len == 0 and src.resolvers.len > 0) dst.resolvers = src.resolvers;
}

fn aggregateReplayStageStats(dst: *db_mod.types.ReplayStageStats, src: db_mod.types.ReplayStageStats) void {
    dst.enabled = dst.enabled or src.enabled;
    dst.target_sequence += src.target_sequence;
    dst.applied_sequence += src.applied_sequence;
    dst.catch_up_required = dst.catch_up_required or src.catch_up_required;
    dst.blocked = dst.blocked or src.blocked;
    if (dst.blocked_reason.len == 0 and src.blocked_reason.len > 0) dst.blocked_reason = src.blocked_reason;
    dst.error_count += src.error_count;
}

fn aggregateEnrichmentStats(
    dst: *db_mod.types.EnrichmentStats,
    src: db_mod.types.EnrichmentStats,
    first_observation: bool,
) void {
    dst.enabled = dst.enabled or src.enabled;
    dst.lease_owned = dst.lease_owned and src.lease_owned;
    dst.has_lease = dst.has_lease or src.has_lease;
    dst.acquisition_count +|= src.acquisition_count;
    dst.lease_acquire_failures +|= src.lease_acquire_failures;
    dst.lost_leases +|= src.lost_leases;
    dst.last_acquired_ms = @max(dst.last_acquired_ms, src.last_acquired_ms);
    dst.target_sequence +|= src.target_sequence;
    dst.applied_sequence +|= src.applied_sequence;
    if (first_observation) {
        dst.projection_checkpoint_status = src.projection_checkpoint_status;
        dst.projection_checkpoint_generation = src.projection_checkpoint_generation;
        dst.projection_checkpoint_config_hash = src.projection_checkpoint_config_hash;
        dst.projection_checkpoint_identity_consistent = src.projection_checkpoint_identity_consistent;
        if (!dst.projection_checkpoint_identity_consistent) {
            dst.projection_checkpoint_generation = 0;
            dst.projection_checkpoint_config_hash = 0;
        }
    } else {
        if (projectionCheckpointStatusRank(src.projection_checkpoint_status) >
            projectionCheckpointStatusRank(dst.projection_checkpoint_status))
        {
            dst.projection_checkpoint_status = src.projection_checkpoint_status;
        }
        if (dst.projection_checkpoint_generation != src.projection_checkpoint_generation or
            dst.projection_checkpoint_config_hash != src.projection_checkpoint_config_hash or
            !src.projection_checkpoint_identity_consistent)
        {
            dst.projection_checkpoint_identity_consistent = false;
            dst.projection_checkpoint_generation = 0;
            dst.projection_checkpoint_config_hash = 0;
        }
    }
    dst.projection_checkpoint_applied_sequence +|= src.projection_checkpoint_applied_sequence;
    dst.checkpoint_replay_tail_sequence_count +|= src.checkpoint_replay_tail_sequence_count;
    dst.processed_requests +|= src.processed_requests;
    dst.error_count +|= src.error_count;
    dst.retryable_error_count +|= src.retryable_error_count;
    dst.fatal_error_count +|= src.fatal_error_count;
    dst.output_counts = dst.output_counts.add(src.output_counts);
    dst.output_counts_available = if (first_observation) src.output_counts_available else dst.output_counts_available and src.output_counts_available;
    dst.consecutive_retry_count = @max(dst.consecutive_retry_count, src.consecutive_retry_count);
    // This field answers when the next shard becomes eligible, so aggregate
    // the earliest retrying observation. A later "all shards eligible" time is
    // a different gauge and must not delay the operator-visible next action.
    if (src.retrying and (!dst.retrying or src.next_retry_at_ms < dst.next_retry_at_ms)) {
        dst.next_retry_at_ms = src.next_retry_at_ms;
    }
    dst.retrying = dst.retrying or src.retrying;
    dst.worker_failed = dst.worker_failed or src.worker_failed;
    dst.worker_started = dst.worker_started or src.worker_started;
    dst.stalled = dst.stalled or src.stalled;
    if (dst.stall_reason.len == 0 and src.stall_reason.len > 0) dst.stall_reason = src.stall_reason;
    if (std.mem.eql(u8, dst.active_phase, "idle") and !std.mem.eql(u8, src.active_phase, "idle")) {
        dst.active_phase = src.active_phase;
        dst.active_model = src.active_model;
        dst.active_backend = src.active_backend;
        dst.active_deadline_ms = src.active_deadline_ms;
        dst.active_progress_completed = src.active_progress_completed;
        dst.active_progress_total = src.active_progress_total;
    }
    dst.last_progress_ms = @max(dst.last_progress_ms, src.last_progress_ms);
    dst.inference_timeout_count +|= src.inference_timeout_count;
    dst.inference_cancel_count +|= src.inference_cancel_count;
    dst.skip_by_hash_count +|= src.skip_by_hash_count;
    dst.skipped_source_count +|= src.skipped_source_count;
    dst.codec_decode_failures +|= src.codec_decode_failures;
    dst.embed_batches_started +|= src.embed_batches_started;
    dst.embed_batches_completed +|= src.embed_batches_completed;
    dst.embed_items_started +|= src.embed_items_started;
    dst.embed_items_completed +|= src.embed_items_completed;
    dst.active_embed_batch_items +|= src.active_embed_batch_items;
    dst.active_embed_batch_bytes +|= src.active_embed_batch_bytes;
    dst.active_embed_batch_max_bytes = @max(dst.active_embed_batch_max_bytes, src.active_embed_batch_max_bytes);
    if (src.active_embed_batch_started_ms != 0 and
        (dst.active_embed_batch_started_ms == 0 or src.active_embed_batch_started_ms < dst.active_embed_batch_started_ms))
    {
        dst.active_embed_batch_started_ms = src.active_embed_batch_started_ms;
    }
    if (src.last_embed_batch_completed_ms > dst.last_embed_batch_completed_ms or
        (src.last_embed_batch_completed_ms == dst.last_embed_batch_completed_ms and
            (src.last_embed_batch_ns > dst.last_embed_batch_ns or
                (src.last_embed_batch_ns == dst.last_embed_batch_ns and
                    (src.last_embed_batch_bytes > dst.last_embed_batch_bytes or
                        (src.last_embed_batch_bytes == dst.last_embed_batch_bytes and
                            src.last_embed_batch_items > dst.last_embed_batch_items))))))
    {
        dst.last_embed_batch_items = src.last_embed_batch_items;
        dst.last_embed_batch_bytes = src.last_embed_batch_bytes;
        dst.last_embed_batch_max_bytes = src.last_embed_batch_max_bytes;
        dst.last_embed_batch_completed_ms = src.last_embed_batch_completed_ms;
        dst.last_embed_batch_ns = src.last_embed_batch_ns;
    }
    dst.total_embed_ns +|= src.total_embed_ns;
    dst.dense_artifact_bytes_written +|= src.dense_artifact_bytes_written;
    dst.sparse_artifact_bytes_written +|= src.sparse_artifact_bytes_written;
    dst.chunk_artifact_bytes_written +|= src.chunk_artifact_bytes_written;
    dst.artifact_bytes_written +|= src.artifact_bytes_written;
}

fn projectionCheckpointStatusRank(status: []const u8) u8 {
    if (std.mem.eql(u8, status, "repair_required") or std.mem.eql(u8, status, "failed")) return 50;
    if (std.mem.eql(u8, status, "degraded")) return 40;
    if (std.mem.eql(u8, status, "retrying")) return 30;
    if (std.mem.eql(u8, status, "rebuilding")) return 20;
    if (std.mem.eql(u8, status, "clean")) return 0;
    return 10;
}

fn aggregateGraphMetricRuntimeStats(dst: *db_mod.types.GraphMetricRuntimeStats, src: db_mod.types.GraphMetricRuntimeStats) void {
    const had_facts = dst.hasRuntimeFacts();
    dst.enabled = dst.enabled or src.enabled;
    if (src.role) |role| {
        if (!had_facts) {
            dst.role = role;
        } else if (dst.role) |current| {
            if (current != role) dst.role = null;
        }
    }
    dst.runtime_id_hash ^= src.runtime_id_hash;
    dst.owner_id_hash ^= src.owner_id_hash;
    dst.lease_key_hash ^= src.lease_key_hash;
    dst.worker_id_hash ^= src.worker_id_hash;
    dst.worker_count +|= src.worker_count;
    dst.lease_owned = dst.lease_owned or src.lease_owned;
    dst.has_lease = dst.has_lease or src.has_lease;
    dst.acquisition_count +|= src.acquisition_count;
    dst.takeover_count +|= src.takeover_count;
    dst.lease_acquire_failures +|= src.lease_acquire_failures;
    dst.lost_leases +|= src.lost_leases;
    dst.last_acquired_ms = @max(dst.last_acquired_ms, src.last_acquired_ms);
    dst.lease_expires_at_ms = @max(dst.lease_expires_at_ms, src.lease_expires_at_ms);
    dst.lease_renew_after_ms = @max(dst.lease_renew_after_ms, src.lease_renew_after_ms);
    dst.renewal_count +|= src.renewal_count;
    dst.started = dst.started or src.started;
    dst.shutdown = dst.shutdown or src.shutdown;
    dst.notified = dst.notified or src.notified;
    inline for (.{
        "ticks_started",               "ticks_completed",            "durable_progress_ticks", "idle_ticks",            "error_ticks",
        "total_retired_input_records", "last_retired_input_records", "total_metrics_scanned",  "total_active_builds",   "total_builds_started",
        "total_worker_steps",          "total_coordinator_steps",    "total_pages_claimed",    "total_pages_completed", "total_phases_advanced",
        "total_published",             "total_failed_builds",        "last_metrics_scanned",   "last_active_builds",    "last_builds_started",
        "last_worker_steps",           "last_coordinator_steps",     "last_pages_claimed",     "last_pages_completed",  "last_phases_advanced",
        "last_published",              "last_failed_builds",
    }) |field_name| {
        @field(dst, field_name) +|= @field(src, field_name);
    }
    if (dst.last_error_name == null and src.last_error_name != null) dst.last_error_name = src.last_error_name;
    dst.last_budget_exhausted = dst.last_budget_exhausted or src.last_budget_exhausted;
}

fn aggregateTextMergeStats(dst: *db_mod.types.TextMergeStats, src: db_mod.types.TextMergeStats) void {
    dst.active_indexes += src.active_indexes;
    dst.active_segments += src.active_segments;
    dst.max_active_segments_per_index = @max(dst.max_active_segments_per_index, src.max_active_segments_per_index);
    dst.pending_indexes += src.pending_indexes;
    dst.pending_segments += src.pending_segments;
    dst.pending_bytes += src.pending_bytes;
    dst.pending_heap_bytes += src.pending_heap_bytes;
    dst.pending_mmap_bytes += src.pending_mmap_bytes;
    dst.in_flight_merges += src.in_flight_merges;
    dst.in_flight_segments += src.in_flight_segments;
    dst.completed_merges += src.completed_merges;
    dst.skipped_stale_merges += src.skipped_stale_merges;
    dst.failed_merges += src.failed_merges;
    dst.merge_input_segments_total += src.merge_input_segments_total;
    dst.merge_input_bytes_total += src.merge_input_bytes_total;
    dst.merge_output_segments_total += src.merge_output_segments_total;
    dst.merge_output_bytes_total += src.merge_output_bytes_total;
    dst.last_merge_input_segments = @max(dst.last_merge_input_segments, src.last_merge_input_segments);
    dst.last_merge_input_bytes = @max(dst.last_merge_input_bytes, src.last_merge_input_bytes);
    dst.last_merge_output_segments = @max(dst.last_merge_output_segments, src.last_merge_output_segments);
    dst.last_merge_output_bytes = @max(dst.last_merge_output_bytes, src.last_merge_output_bytes);
    dst.quarantined_merges += src.quarantined_merges;
    dst.quarantined_segments += src.quarantined_segments;
    dst.deferred_for_pressure += src.deferred_for_pressure;
    dst.forced_drains += src.forced_drains;
    if (dst.last_merge_error.len == 0 and src.last_merge_error.len > 0) dst.last_merge_error = src.last_merge_error;
    if (src.retry_after_ns > 0 and (dst.retry_after_ns == 0 or src.retry_after_ns < dst.retry_after_ns)) dst.retry_after_ns = src.retry_after_ns;
}

fn aggregateHbcCacheKindStats(dst: *db_mod.types.HbcCacheKindStats, src: db_mod.types.HbcCacheKindStats) void {
    dst.used_bytes += src.used_bytes;
    dst.peak_bytes += src.peak_bytes;
    dst.hits += src.hits;
    dst.misses += src.misses;
    dst.insertions += src.insertions;
    dst.replacements += src.replacements;
    dst.sampled_admissions += src.sampled_admissions;
    dst.admission_skips += src.admission_skips;
    dst.evictions += src.evictions;
}

fn aggregateHbcCacheStats(dst: *db_mod.types.HbcCacheStats, src: db_mod.types.HbcCacheStats) void {
    dst.total_bytes += src.total_bytes;
    dst.accounted_bytes += src.accounted_bytes;
    dst.pinned_bytes += src.pinned_bytes;
    aggregateHbcCacheKindStats(&dst.node, src.node);
    aggregateHbcCacheKindStats(&dst.quantized, src.quantized);
    aggregateHbcCacheKindStats(&dst.vector, src.vector);
    aggregateHbcCacheKindStats(&dst.metadata, src.metadata);
}

fn aggregateHbcPostingStats(dst: *db_mod.types.HbcPostingStats, src: db_mod.types.HbcPostingStats) void {
    dst.refresh_pending = dst.refresh_pending or src.refresh_pending;
    dst.scanned_nodes += src.scanned_nodes;
    dst.scanned_postings += src.scanned_postings;
    dst.dirty_postings += src.dirty_postings;
    dst.centroid_dirty_postings += src.centroid_dirty_postings;
    dst.payload_dirty_postings += src.payload_dirty_postings;
    dst.max_centroid_version_lag = @max(dst.max_centroid_version_lag, src.max_centroid_version_lag);
    dst.max_payload_version_lag = @max(dst.max_payload_version_lag, src.max_payload_version_lag);
    dst.max_mutation_version = @max(dst.max_mutation_version, src.max_mutation_version);
    dst.skipped_missing += src.skipped_missing;
    dst.maintenance_scanned_nodes += src.maintenance_scanned_nodes;
    dst.maintenance_scanned_postings += src.maintenance_scanned_postings;
    dst.maintenance_dirty_postings += src.maintenance_dirty_postings;
    dst.maintenance_repaired_postings += src.maintenance_repaired_postings;
    dst.maintenance_centroid_refreshed += src.maintenance_centroid_refreshed;
    dst.maintenance_payload_refreshed += src.maintenance_payload_refreshed;
    dst.maintenance_ancestor_refresh_roots += src.maintenance_ancestor_refresh_roots;
    dst.maintenance_split_postings += src.maintenance_split_postings;
    dst.maintenance_merged_postings += src.maintenance_merged_postings;
    dst.maintenance_boundary_reassigned_vectors += src.maintenance_boundary_reassigned_vectors;
    dst.lazy_centroid_deferrals += src.lazy_centroid_deferrals;
    dst.lazy_payload_deferrals += src.lazy_payload_deferrals;
    dst.lazy_ancestor_deferrals += src.lazy_ancestor_deferrals;
}

const EmbeddingsRuntimeView = struct {
    backfill_active: bool,
    backfill_progress: f64,
    coverage_pending: bool,
    coverage_degraded: bool,
    replay_applied_sequence: u64,
    replay_target_sequence: u64,
    replay_catch_up_required: bool,
};

const CoverageEvaluation = struct {
    covered: u64,
    settled: u64,
    uncovered: ?u64,
    pending: ?u64,
    complete: bool,
    healthy: bool,
    degraded: bool,
    source_visible: bool,
    counters_valid: bool,
};

const CoverageIncompleteReason = enum {
    runtime_unavailable,
    target_observation,
    missing_group,
    unknown_group,
    remote_unknown_group,
    stale_group,
    summary_unavailable,
    config_mismatch,
    counter_mismatch,
};

fn coverageOutcomeTotal(produced: u64, skipped: u64, terminal_failed: u64) ?u64 {
    const produced_and_skipped = std.math.add(u64, produced, skipped) catch return null;
    return std.math.add(u64, produced_and_skipped, terminal_failed) catch null;
}

fn coverageCountersValid(source_total: u64, produced: u64, skipped: u64, terminal_failed: u64) bool {
    return db_mod.types.evaluateDerivedCoverageHealth(source_total, produced, skipped, terminal_failed, true, true).counters_valid;
}

fn coverageAllSourcesTerminal(source_total: u64, produced: u64, skipped: u64, terminal_failed: u64) bool {
    return db_mod.types.evaluateDerivedCoverageHealth(source_total, produced, skipped, terminal_failed, true, true).all_sources_terminal;
}

fn coverageReplayCurrent(applied_sequence: u64, target_sequence: u64, catch_up_required: bool) bool {
    return !catch_up_required and applied_sequence >= target_sequence;
}

fn evaluateCoverage(
    policy: EmbeddingsCoveragePolicy,
    source_total: u64,
    produced: u64,
    skipped: u64,
    terminal_failed: u64,
    observation_complete: bool,
    replay_current: bool,
) CoverageEvaluation {
    const assessment = db_mod.types.evaluateDerivedCoverageAssessment(
        switch (policy) {
            .strict, .external => .strict,
            .partial => .partial,
            .best_effort => .best_effort,
        },
        source_total,
        produced,
        skipped,
        terminal_failed,
        observation_complete,
        replay_current,
    );
    return .{
        .covered = assessment.covered,
        .settled = assessment.health.settled,
        .uncovered = if (observation_complete and assessment.health.counters_valid) source_total -| assessment.covered else null,
        .pending = assessment.health.pending,
        .complete = assessment.complete,
        .healthy = assessment.healthy,
        .degraded = assessment.degraded,
        .source_visible = source_total == 0 or assessment.covered > 0,
        .counters_valid = assessment.health.counters_valid,
    };
}

fn embeddingsRuntimeView(item: anytype, table_doc_count: u64, coverage_policy: EmbeddingsCoveragePolicy, sparse: bool, coverage_generation: u64, coverage_config_hash: u64, enrichment: ?db_mod.types.EnrichmentStats, runtime_present: bool) EmbeddingsRuntimeView {
    const observation_current = runtime_present and
        coverageIdentityMatches(item, coverage_generation, coverage_config_hash);
    var view: EmbeddingsRuntimeView = .{
        .backfill_active = if (observation_current) item.backfill_active else true,
        .backfill_progress = if (observation_current) item.backfill_progress else 0.0,
        .coverage_pending = false,
        .coverage_degraded = false,
        .replay_applied_sequence = if (observation_current) item.replay_applied_sequence else 0,
        .replay_target_sequence = if (observation_current) item.replay_target_sequence else 0,
        .replay_catch_up_required = if (observation_current) item.replay_catch_up_required else true,
    };
    const produced_count = if (observation_current and @hasField(@TypeOf(item), "coverage_produced_count")) item.coverage_produced_count else 0;
    const skipped_count = if (observation_current and @hasField(@TypeOf(item), "coverage_skipped_count")) item.coverage_skipped_count else 0;
    const terminal_failed_count = if (observation_current and @hasField(@TypeOf(item), "coverage_terminal_failed_count")) item.coverage_terminal_failed_count else 0;
    const replay_current = coverageReplayCurrent(view.replay_applied_sequence, view.replay_target_sequence, view.replay_catch_up_required);
    const coverage_incomplete = !observation_current or
        aggregateRuntimeCoverageIncomplete(item, coverage_generation, coverage_config_hash) or
        !coverageCountersValid(table_doc_count, produced_count, skipped_count, terminal_failed_count);
    const coverage = evaluateCoverage(
        coverage_policy,
        table_doc_count,
        produced_count,
        skipped_count,
        terminal_failed_count,
        !coverage_incomplete,
        replay_current,
    );
    view.coverage_pending = if (coverage.pending) |pending| pending != 0 else false;
    view.coverage_degraded = coverage.degraded;
    const require_table_coverage = embeddingsCoveragePolicyRequiresTableCoverage(coverage_policy);
    const source_coverage_visible = coverage.source_visible;
    const dense_coverage_complete = coverage.complete;
    const materialization_complete = !coverage_incomplete and
        replay_current and
        terminal_failed_count == 0 and
        coverageAllSourcesTerminal(table_doc_count, produced_count, skipped_count, terminal_failed_count) and
        embeddingsArtifactPublishComplete(item, sparse, produced_count);
    const artifact_publication_complete = embeddingsArtifactPublishComplete(item, sparse, produced_count);
    // External indexes are query-ready once their published artifacts and
    // replay are current. Their coverage remains independently observable and
    // may be incomplete because callers are not required to supply a vector
    // for every source document.
    const readiness_complete = if (coverage_policy == .external)
        !coverage_incomplete and replay_current and (sparse or artifact_publication_complete)
    else
        materialization_complete;
    const all_sources_settled = !coverage_incomplete and replay_current and
        (coverage_policy != .external or sparse or artifact_publication_complete) and
        coverageAllSourcesTerminal(table_doc_count, produced_count, skipped_count, terminal_failed_count);
    const vector_projection_pending = @hasField(@TypeOf(item), "dense_vector_projection_pending") and
        item.dense_vector_projection_pending;
    if (if (observation_current) enrichment else null) |stats| {
        const index_applied_sequence = view.replay_applied_sequence;
        const index_target_sequence = view.replay_target_sequence;
        // Artifact commits advance the index ledger independently from the
        // source producer ledger. Compare each owner with its own target;
        // combining their watermarks invents debt after both have settled.
        if (index_target_sequence == 0 and index_applied_sequence == 0) {
            view.replay_target_sequence = stats.target_sequence;
            view.replay_applied_sequence = stats.applied_sequence;
        }
        if (view.replay_applied_sequence < view.replay_target_sequence) {
            view.replay_catch_up_required = true;
            view.backfill_active = true;
            view.backfill_progress = @min(
                1.0,
                @as(f64, @floatFromInt(view.replay_applied_sequence)) /
                    @as(f64, @floatFromInt(view.replay_target_sequence)),
            );
        } else if (stats.applied_sequence < stats.target_sequence) {
            view.backfill_active = true;
            view.backfill_progress = @min(1.0, @as(f64, @floatFromInt(stats.applied_sequence)) /
                @as(f64, @floatFromInt(stats.target_sequence)));
        } else if (stats.retrying) {
            view.backfill_active = true;
            if (view.backfill_progress >= 1.0) view.backfill_progress = 0.999;
        }
    }
    const enrichment_pending = if (if (observation_current) enrichment else null) |stats|
        stats.enabled and (stats.worker_failed or stats.retrying or stats.applied_sequence < stats.target_sequence)
    else
        false;
    const merged_replay_current = view.replay_applied_sequence >= view.replay_target_sequence and
        !view.replay_catch_up_required;
    if (readiness_complete and merged_replay_current and !enrichment_pending and !vector_projection_pending) {
        view.replay_catch_up_required = false;
        view.backfill_active = false;
        view.backfill_progress = 1.0;
        return view;
    }
    if (all_sources_settled and merged_replay_current and !enrichment_pending and !vector_projection_pending) {
        view.replay_catch_up_required = false;
        view.backfill_active = false;
        view.backfill_progress = 1.0;
        return view;
    }
    const replay_ready = view.replay_target_sequence > 0 and
        view.replay_target_sequence <= view.replay_applied_sequence and
        !(if (enrichment) |stats| stats.retrying or stats.worker_failed else false);
    const artifact_visible = observation_current and artifact_publication_complete;
    if ((replay_ready or (coverage_policy == .external and !sparse)) and !artifact_visible) {
        view.backfill_active = true;
        view.backfill_progress = 0.0;
        return view;
    }
    if (readiness_complete and !enrichment_pending and !vector_projection_pending) {
        view.backfill_active = false;
        view.backfill_progress = 1.0;
    } else if (!coverage_incomplete and replay_ready and source_coverage_visible and (!require_table_coverage or table_doc_count == 0) and !enrichment_pending) {
        view.backfill_active = false;
        view.backfill_progress = 1.0;
    } else if (table_doc_count > 0 and !dense_coverage_complete) {
        view.backfill_active = true;
        const terminal_outcomes = coverageOutcomeTotal(produced_count, skipped_count, terminal_failed_count) orelse 0;
        view.backfill_progress = @min(
            1.0,
            @as(f64, @floatFromInt(terminal_outcomes)) /
                @as(f64, @floatFromInt(table_doc_count)),
        );
    }
    if (vector_projection_pending) {
        view.backfill_active = true;
        view.backfill_progress = @min(view.backfill_progress, 0.999);
    }
    return view;
}

fn aggregateRuntimeCoverageIncomplete(item: anytype, expected_generation: u64, expected_config_hash: u64) bool {
    const Item = @TypeOf(item);
    if (@hasField(Item, "missing_group_count") and item.missing_group_count > 0) return true;
    if (@hasField(Item, "remote_unknown_group_count") and item.remote_unknown_group_count > 0) return true;
    if (@hasField(Item, "unknown_group_count") and item.unknown_group_count > 0) return true;
    if (@hasField(Item, "stale_group_count") and item.stale_group_count > 0) return true;
    if (@hasField(Item, "expected_group_count") and @hasField(Item, "fresh_group_count") and
        item.expected_group_count != item.fresh_group_count) return true;
    if (@hasField(Item, "coverage_summary_ready") and !item.coverage_summary_ready) return true;
    if (@hasField(Item, "coverage_config_mismatch_count") and item.coverage_config_mismatch_count > 0) return true;
    if (!coverageIdentityMatches(item, expected_generation, expected_config_hash)) return true;
    return false;
}

fn appendCoverageIncompleteReasons(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    item: anytype,
    expected_generation: u64,
    expected_config_hash: u64,
    runtime_present: bool,
    metadata: ?runtime_status.RuntimeStatusMetadata,
    source_total: u64,
) !void {
    const Item = @TypeOf(item);
    const authority = classifyIndexObservation(
        item,
        metadata,
        runtime_present,
        expected_generation,
        expected_config_hash,
    );
    const observation_current = authority.coverage_authoritative;
    var reasons = std.EnumSet(CoverageIncompleteReason).empty;

    if (!runtime_present) reasons.insert(.runtime_unavailable);
    if (runtime_present and !authority.convergence_authoritative)
        reasons.insert(.target_observation);
    if (@hasField(Item, "missing_group_count")) {
        if (item.missing_group_count > item.recovering_group_count) reasons.insert(.missing_group);
        if (item.recovering_group_count != 0) reasons.insert(.runtime_unavailable);
    }
    if ((@hasField(Item, "unknown_group_count") and item.unknown_group_count > 0) or
        (metadata != null and metadata.?.freshness == .unknown))
        reasons.insert(.unknown_group);
    if (@hasField(Item, "remote_unknown_group_count") and item.remote_unknown_group_count > 0)
        reasons.insert(.remote_unknown_group);
    if (metadata != null and metadata.?.freshness == .remote_unknown)
        reasons.insert(.remote_unknown_group);
    if (@hasField(Item, "stale_group_count") and item.stale_group_count > 0)
        reasons.insert(.stale_group);
    if (metadata != null and !authority.freshness_authoritative and
        metadata.?.freshness != .unknown and metadata.?.freshness != .remote_unknown)
        reasons.insert(.stale_group);
    if (@hasField(Item, "coverage_summary_ready") and !item.coverage_summary_ready)
        reasons.insert(.summary_unavailable);
    const config_mismatch = (@hasField(Item, "coverage_config_mismatch_count") and item.coverage_config_mismatch_count > 0) or
        (authority.freshness_authoritative and !authority.incarnation_current);
    if (config_mismatch) reasons.insert(.config_mismatch);
    const summary_ready = if (@hasField(Item, "coverage_summary_ready")) item.coverage_summary_ready else false;
    const produced = if (@hasField(Item, "coverage_produced_count")) item.coverage_produced_count else 0;
    const skipped = if (@hasField(Item, "coverage_skipped_count")) item.coverage_skipped_count else 0;
    const terminal_failed = if (@hasField(Item, "coverage_terminal_failed_count")) item.coverage_terminal_failed_count else 0;
    if (observation_current and !config_mismatch and summary_ready and !coverageCountersValid(source_total, produced, skipped, terminal_failed))
        reasons.insert(.counter_mismatch);

    try out.append(alloc, '[');
    var emitted = false;
    for (std.meta.tags(CoverageIncompleteReason)) |reason| {
        if (!reasons.contains(reason)) continue;
        if (emitted) try out.append(alloc, ',');
        emitted = true;
        try appendJsonString(alloc, out, @tagName(reason));
    }
    try out.append(alloc, ']');
}

fn appendCoverageFingerprint(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), fingerprint: u64) !void {
    var buf: [16]u8 = undefined;
    const encoded = std.fmt.bufPrint(&buf, "{x:0>16}", .{fingerprint}) catch unreachable;
    try appendJsonString(alloc, out, encoded);
}

fn embeddingsArtifactVisible(item: anytype, sparse: bool) bool {
    if (sparse) return item.doc_count > 0;
    // Current owners explicitly certify their serving snapshot. LEANN can
    // serve an exact pending buffer before it has graph nodes; HBC root/node
    // counts are only a compatibility fallback for older observations.
    if (@hasField(@TypeOf(item), "serving_snapshot_ready"))
        return item.doc_count > 0 and item.serving_snapshot_ready;
    return item.doc_count > 0 and (item.node_count > 0 or item.root_node > 0);
}

test "certified dense exact buffers are visible without HBC roots" {
    const Observation = struct { doc_count: u64 = 3, node_count: u64 = 0, root_node: u64 = 0, serving_snapshot_ready: bool };
    try std.testing.expect(embeddingsArtifactVisible(Observation{ .serving_snapshot_ready = true }, false));
    try std.testing.expect(!embeddingsArtifactVisible(Observation{ .serving_snapshot_ready = false, .node_count = 1, .root_node = 1 }, false));
    try std.testing.expect(embeddingsArtifactVisible(.{ .doc_count = @as(u64, 3), .node_count = @as(u64, 1), .root_node = @as(u64, 1) }, false));
}

fn embeddingsArtifactPublishComplete(item: anytype, sparse: bool, expected_doc_count: u64) bool {
    if (!sparse and @hasField(@TypeOf(item), "publication_target_ready")) {
        if (!item.publication_target_ready) return false;
        if (item.publication_target_count == 0) return item.doc_count == 0;
        return item.doc_count == item.publication_target_count and embeddingsArtifactVisible(item, false);
    }
    if (expected_doc_count == 0) return item.doc_count == 0;
    return item.doc_count >= expected_doc_count and embeddingsArtifactVisible(item, sparse);
}

fn backfillState(index_type: ApiIndexType, active: bool, enrichment_degraded: bool, replay_applied_sequence: u64, replay_target_sequence: u64, enrichment: ?db_mod.types.EnrichmentStats) []const u8 {
    if (index_type == .embeddings) {
        _ = replay_applied_sequence;
        _ = replay_target_sequence;
        if (enrichment) |stats| {
            if (stats.worker_failed) return "failed";
        }
        if (enrichment_degraded) return "degraded";
        if (active) {
            if (enrichment) |stats| {
                if (stats.retrying) return "retrying";
            }
            return "running";
        }
        return "ready";
    }
    return if (active) "running" else "ready";
}

fn appendEnrichmentRuntimeStatus(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), stats: db_mod.types.EnrichmentStats) !void {
    try out.append(alloc, '{');
    try out.appendSlice(alloc, "\"enabled\":");
    try out.appendSlice(alloc, if (stats.enabled) "true" else "false");
    try out.appendSlice(alloc, ",\"target_sequence\":");
    try appendIntValue(alloc, out, stats.target_sequence);
    try out.appendSlice(alloc, ",\"applied_sequence\":");
    try appendIntValue(alloc, out, stats.applied_sequence);
    try out.appendSlice(alloc, ",\"pending_sequence_count\":");
    try appendIntValue(alloc, out, stats.target_sequence -| stats.applied_sequence);
    try out.appendSlice(alloc, ",\"projection_checkpoint_status\":");
    try appendJsonString(alloc, out, stats.projection_checkpoint_status);
    try out.appendSlice(alloc, ",\"projection_checkpoint_applied_sequence\":");
    try appendIntValue(alloc, out, stats.projection_checkpoint_applied_sequence);
    try out.appendSlice(alloc, ",\"projection_checkpoint_generation\":");
    try appendIntValue(alloc, out, stats.projection_checkpoint_generation);
    try out.appendSlice(alloc, ",\"projection_checkpoint_config_fingerprint\":");
    try appendCoverageFingerprint(alloc, out, stats.projection_checkpoint_config_hash);
    try out.appendSlice(alloc, ",\"projection_checkpoint_identity_consistent\":");
    try out.appendSlice(alloc, if (stats.projection_checkpoint_identity_consistent) "true" else "false");
    try out.appendSlice(alloc, ",\"checkpoint_replay_tail_sequence_count\":");
    try appendIntValue(alloc, out, stats.checkpoint_replay_tail_sequence_count);
    try out.appendSlice(alloc, ",\"processed_requests\":");
    try appendIntValue(alloc, out, stats.processed_requests);
    try out.appendSlice(alloc, ",\"error_count\":");
    try appendIntValue(alloc, out, stats.error_count);
    try out.appendSlice(alloc, ",\"retryable_error_count\":");
    try appendIntValue(alloc, out, stats.retryable_error_count);
    try out.appendSlice(alloc, ",\"fatal_error_count\":");
    try appendIntValue(alloc, out, stats.fatal_error_count);
    if (stats.output_counts_available) {
        try out.appendSlice(alloc, ",\"output_counts\":");
        const counts_json = try std.json.Stringify.valueAlloc(alloc, stats.output_counts, .{});
        defer alloc.free(counts_json);
        try out.appendSlice(alloc, counts_json);
    }
    try out.appendSlice(alloc, ",\"consecutive_retry_count\":");
    try appendIntValue(alloc, out, stats.consecutive_retry_count);
    try out.appendSlice(alloc, ",\"next_retry_at_ms\":");
    try appendIntValue(alloc, out, stats.next_retry_at_ms);
    try out.appendSlice(alloc, ",\"retrying\":");
    try out.appendSlice(alloc, if (stats.retrying) "true" else "false");
    try out.appendSlice(alloc, ",\"worker_failed\":");
    try out.appendSlice(alloc, if (stats.worker_failed) "true" else "false");
    try out.appendSlice(alloc, ",\"worker_started\":");
    try out.appendSlice(alloc, if (stats.worker_started) "true" else "false");
    try out.appendSlice(alloc, ",\"stalled\":");
    try out.appendSlice(alloc, if (stats.stalled) "true" else "false");
    try out.appendSlice(alloc, ",\"stall_reason\":");
    try appendJsonString(alloc, out, stats.stall_reason);
    try out.appendSlice(alloc, ",\"active_phase\":");
    try appendJsonString(alloc, out, stats.active_phase);
    try out.appendSlice(alloc, ",\"active_model\":");
    try appendJsonString(alloc, out, stats.active_model.slice());
    try out.appendSlice(alloc, ",\"active_backend\":");
    try appendJsonString(alloc, out, stats.active_backend.slice());
    try out.appendSlice(alloc, ",\"active_deadline_ms\":");
    try appendIntValue(alloc, out, stats.active_deadline_ms);
    try out.appendSlice(alloc, ",\"last_progress_ms\":");
    try appendIntValue(alloc, out, stats.last_progress_ms);
    try out.appendSlice(alloc, ",\"active_progress_completed\":");
    try appendIntValue(alloc, out, stats.active_progress_completed);
    try out.appendSlice(alloc, ",\"active_progress_total\":");
    try appendIntValue(alloc, out, stats.active_progress_total);
    try out.appendSlice(alloc, ",\"inference_timeout_count\":");
    try appendIntValue(alloc, out, stats.inference_timeout_count);
    try out.appendSlice(alloc, ",\"inference_cancel_count\":");
    try appendIntValue(alloc, out, stats.inference_cancel_count);
    try out.appendSlice(alloc, ",\"skip_by_hash_count\":");
    try appendIntValue(alloc, out, stats.skip_by_hash_count);
    try out.appendSlice(alloc, ",\"skipped_source_count\":");
    try appendIntValue(alloc, out, stats.skipped_source_count);
    try out.appendSlice(alloc, ",\"codec_decode_failures\":");
    try appendIntValue(alloc, out, stats.codec_decode_failures);
    try out.appendSlice(alloc, ",\"embed_batches_started\":");
    try appendIntValue(alloc, out, stats.embed_batches_started);
    try out.appendSlice(alloc, ",\"embed_batches_completed\":");
    try appendIntValue(alloc, out, stats.embed_batches_completed);
    try out.appendSlice(alloc, ",\"embed_items_started\":");
    try appendIntValue(alloc, out, stats.embed_items_started);
    try out.appendSlice(alloc, ",\"embed_items_completed\":");
    try appendIntValue(alloc, out, stats.embed_items_completed);
    try out.appendSlice(alloc, ",\"active_embed_batch_items\":");
    try appendIntValue(alloc, out, stats.active_embed_batch_items);
    try out.appendSlice(alloc, ",\"active_embed_batch_bytes\":");
    try appendIntValue(alloc, out, stats.active_embed_batch_bytes);
    try out.appendSlice(alloc, ",\"active_embed_batch_max_bytes\":");
    try appendIntValue(alloc, out, stats.active_embed_batch_max_bytes);
    try out.appendSlice(alloc, ",\"active_embed_batch_started_ms\":");
    try appendIntValue(alloc, out, stats.active_embed_batch_started_ms);
    try out.appendSlice(alloc, ",\"last_embed_batch_items\":");
    try appendIntValue(alloc, out, stats.last_embed_batch_items);
    try out.appendSlice(alloc, ",\"last_embed_batch_bytes\":");
    try appendIntValue(alloc, out, stats.last_embed_batch_bytes);
    try out.appendSlice(alloc, ",\"last_embed_batch_max_bytes\":");
    try appendIntValue(alloc, out, stats.last_embed_batch_max_bytes);
    try out.appendSlice(alloc, ",\"last_embed_batch_completed_ms\":");
    try appendIntValue(alloc, out, stats.last_embed_batch_completed_ms);
    try out.appendSlice(alloc, ",\"last_embed_batch_ns\":");
    try appendIntValue(alloc, out, stats.last_embed_batch_ns);
    try out.appendSlice(alloc, ",\"total_embed_ns\":");
    try appendIntValue(alloc, out, stats.total_embed_ns);
    try out.append(alloc, '}');
}

/// A fresh, complete physical consumer proof supersedes shard-wide producer
/// telemetry for readiness. Missing/stale topology, source debt and publication
/// debt keep the conservative producer fence; diagnostics remain unmodified.
fn independentConsumerComplete(item: anytype, observation: IndexReadinessObservation, table_doc_count: u64, coverage_policy: EmbeddingsCoveragePolicy, sparse: bool, generation: u64, config_hash: u64) bool {
    const Item = @TypeOf(item);
    if (!@hasField(Item, "coverage_produced_count") or !@hasField(Item, "coverage_skipped_count") or !@hasField(Item, "coverage_terminal_failed_count")) return false;
    if (!observation.completionFencesClear()) return false;
    if (!consumerCheckpointComplete(item)) return false;
    if (@hasField(Item, "dense_vector_projection_pending") and item.dense_vector_projection_pending) return false;
    if (aggregateRuntimeCoverageIncomplete(item, generation, config_hash)) return false;
    if (!coverageReplayCurrent(item.replay_applied_sequence, item.replay_target_sequence, item.replay_catch_up_required)) return false;
    if (item.coverage_terminal_failed_count != 0) return false;
    if (!coverageCountersValid(table_doc_count, item.coverage_produced_count, item.coverage_skipped_count, item.coverage_terminal_failed_count)) return false;
    if (coverage_policy != .external and !coverageAllSourcesTerminal(table_doc_count, item.coverage_produced_count, item.coverage_skipped_count, item.coverage_terminal_failed_count)) return false;
    return embeddingsArtifactPublishComplete(item, sparse, item.coverage_produced_count);
}

fn appendSingleIndexRuntimeStatus(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    index_type: ApiIndexType,
    item: anytype,
    table_doc_count: u64,
    embeddings_coverage_policy: EmbeddingsCoveragePolicy,
    embeddings_sparse: bool,
    coverage_generation: u64,
    coverage_config_hash: u64,
    async_indexing: db_mod.types.AsyncIndexingStats,
    enrichment: ?db_mod.types.EnrichmentStats,
    resolution: ?db_mod.types.ReplayStageStats,
    promotion: ?db_mod.types.ReplayStageStats,
    resolver_replay: db_mod.types.ResolverReplayDiagnostics,
    metadata: ?runtime_status.RuntimeStatusMetadata,
    runtime_present: bool,
) !void {
    return appendSingleIndexRuntimeStatusWithGraphMetricRuntime(
        alloc,
        out,
        index_type,
        item,
        table_doc_count,
        embeddings_coverage_policy,
        embeddings_sparse,
        coverage_generation,
        coverage_config_hash,
        async_indexing,
        enrichment,
        .{},
        resolution,
        promotion,
        resolver_replay,
        metadata,
        runtime_present,
    );
}

fn appendSingleIndexRuntimeStatusWithGraphMetricRuntime(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    index_type: ApiIndexType,
    item: anytype,
    table_doc_count: u64,
    embeddings_coverage_policy: EmbeddingsCoveragePolicy,
    embeddings_sparse: bool,
    coverage_generation: u64,
    coverage_config_hash: u64,
    async_indexing: db_mod.types.AsyncIndexingStats,
    enrichment: ?db_mod.types.EnrichmentStats,
    graph_metric_runtime: db_mod.types.GraphMetricRuntimeStats,
    resolution: ?db_mod.types.ReplayStageStats,
    promotion: ?db_mod.types.ReplayStageStats,
    resolver_replay: db_mod.types.ResolverReplayDiagnostics,
    metadata: ?runtime_status.RuntimeStatusMetadata,
    runtime_present: bool,
) !void {
    const authority = classifyIndexObservation(
        item,
        metadata,
        runtime_present,
        coverage_generation,
        coverage_config_hash,
    );
    const coverage_runtime_present = authority.coverage_authoritative;
    const embeddings_materialization_current = index_type != .embeddings or
        authority.readiness_authoritative;
    const public_item = publicIndexRuntimeView(item);
    const observed_repair_state = publicIndexRepairState(item);
    // Aggregates use a boolean reduction for serviceability. Require the
    // corresponding repair fact as well so its accumulator cannot hide
    // ordinary dense catch-up on a repair-free index.
    const active_generation_serviceable = observed_repair_state != null and
        repairActiveGenerationServiceable(item);
    const visible_doc_count = if (embeddings_materialization_current) item.doc_count else 0;
    const visible_term_count = if (embeddings_materialization_current) item.term_count else 0;
    const visible_edge_count = if (embeddings_materialization_current) item.edge_count else 0;
    const visible_node_count = if (embeddings_materialization_current) item.node_count else 0;
    const visible_root_node = if (embeddings_materialization_current) item.root_node else 0;
    const readiness_observation = indexReadinessObservation(item, authority, coverage_generation);
    const visible_enrichment = if (embeddings_materialization_current) enrichment else null;
    const readiness_enrichment = if (index_type == .embeddings and independentConsumerComplete(public_item, readiness_observation, table_doc_count, embeddings_coverage_policy, embeddings_sparse, coverage_generation, coverage_config_hash)) null else visible_enrichment;
    const embeddings_view = if (index_type == .embeddings)
        embeddingsRuntimeView(public_item, table_doc_count, embeddings_coverage_policy, embeddings_sparse, coverage_generation, coverage_config_hash, readiness_enrichment, coverage_runtime_present)
    else
        null;
    var backfill_active = if (embeddings_view) |view| view.backfill_active else item.backfill_active;
    var backfill_progress = if (embeddings_view) |view| view.backfill_progress else item.backfill_progress;
    if (!consumerCheckpointComplete(public_item)) {
        backfill_active = true;
        backfill_progress = @min(backfill_progress, 0.999);
    }
    // Coverage can be authoritative before the serving incarnation is. Keep
    // that useful coverage visible, but never project the lifecycle as ready
    // while the exact incarnation still lacks a readiness proof.
    if (index_type == .embeddings and
        (coverage_generation == 0 or !authority.readiness_authoritative))
    {
        backfill_active = true;
        backfill_progress = 0.0;
    }
    // Replay watermarks describe the managed index worker's real ledger.
    // Coverage and enrichment are separate stages with separate sequence
    // domains; they may keep readiness/backfill active, but must not rewrite a
    // converged index watermark into synthetic replay debt. Older snapshots
    // that contain no index replay facts can still derive a compatibility
    // view from enrichment status.
    const visible_item_replay_applied_sequence = if (embeddings_materialization_current) public_item.replay_applied_sequence else 0;
    const visible_item_replay_target_sequence = if (embeddings_materialization_current) public_item.replay_target_sequence else 0;
    const visible_item_replay_catch_up_required = if (embeddings_materialization_current) public_item.replay_catch_up_required else index_type == .embeddings;
    const index_replay_present = visible_item_replay_applied_sequence != 0 or
        visible_item_replay_target_sequence != 0 or visible_item_replay_catch_up_required;
    var replay_applied_sequence = if (index_replay_present or embeddings_view == null)
        visible_item_replay_applied_sequence
    else
        embeddings_view.?.replay_applied_sequence;
    var replay_target_sequence = if (index_replay_present or embeddings_view == null)
        visible_item_replay_target_sequence
    else
        embeddings_view.?.replay_target_sequence;
    var replay_catch_up_required = if (index_replay_present or embeddings_view == null)
        visible_item_replay_catch_up_required
    else
        embeddings_view.?.replay_catch_up_required;
    const dense_catch_up = async_indexing.dense_catch_up;
    var catch_up_active = if (embeddings_materialization_current) public_item.catch_up_active else false;
    var catch_up_phase = if (embeddings_materialization_current) public_item.catch_up_phase else .idle;
    var catch_up_applied_sequence = if (embeddings_materialization_current) public_item.catch_up_applied_sequence else 0;
    const catch_up_target_sequence = if (embeddings_materialization_current) public_item.catch_up_target_sequence else 0;
    if (index_type == .embeddings and catch_up_active and catch_up_phase == .idle and dense_catch_up.active)
        catch_up_phase = dense_catch_up.phase;
    if (index_type == .embeddings) if (embeddings_view) |view| {
        if (!view.backfill_active) {
            catch_up_active = false;
            catch_up_phase = .idle;
            catch_up_applied_sequence = @max(catch_up_applied_sequence, catch_up_target_sequence);
        }
    };
    const catch_up_pending = catch_up_active or catch_up_target_sequence > catch_up_applied_sequence;
    if (catch_up_pending) {
        replay_catch_up_required = true;
        backfill_active = true;
        // Generation-native replay watermarks remain authoritative when they
        // exist. Only legacy observations without that ledger project the
        // generic catch-up stage into replay compatibility fields.
        if (!index_replay_present) {
            replay_target_sequence = @max(replay_target_sequence, catch_up_target_sequence);
            if (catch_up_applied_sequence != 0) {
                replay_applied_sequence = if (replay_applied_sequence == 0)
                    catch_up_applied_sequence
                else
                    @min(replay_applied_sequence, catch_up_applied_sequence);
            }
            if (replay_target_sequence > 0) {
                backfill_progress = @min(
                    0.999,
                    @as(f64, @floatFromInt(replay_applied_sequence)) /
                        @as(f64, @floatFromInt(replay_target_sequence)),
                );
            }
        }
    }
    if (catch_up_active and catch_up_phase == .idle and replay_catch_up_required) catch_up_phase = .replay;

    // Repair health and serving-generation availability are orthogonal. Keep
    // the repair visible even when an incarnation-scoped proof allows the
    // active generation to continue serving queries.
    const repair_state = if (embeddings_materialization_current)
        observed_repair_state
    else
        null;
    const repair_status = if (repair_state) |state|
        std.meta.stringToEnum(index_repair_status.IndexRepairStatus, state)
    else
        null;
    const repair_lifecycle = index_repair_status.projectLifecycle(
        repair_status,
        publicIndexRepairActionRequired(item),
        active_generation_serviceable,
    );
    const repair_action_required = repair_lifecycle.action_required;
    const repair_reason = if (repair_action_required) publicIndexRepairReason(item) else null;
    // Runnable repair owns a quarantined root, so its raw load error is stale
    // implementation noise. Once repair genuinely requires operator action,
    // expose an exact load failure only when it belongs to the requested
    // incarnation; the repair reason independently explains why automation
    // stopped.
    const raw_load_error: ?[]const u8 = if (@hasField(@TypeOf(item), "load_error")) item.load_error else null;
    const raw_load_error_matches_desired_incarnation = if (@hasField(@TypeOf(item), "load_error_matches_desired_incarnation"))
        item.load_error_matches_desired_incarnation
    else
        index_type != .embeddings or coverageIdentityMatches(item, coverage_generation, coverage_config_hash);
    const raw_load_error_blocks_queryable = if (@hasField(@TypeOf(item), "load_error_blocks_queryable"))
        item.load_error_blocks_queryable
    else
        false;
    const load_error: ?[]const u8 = if (raw_load_error_blocks_queryable or repair_state == null or
        (repair_action_required and raw_load_error_matches_desired_incarnation))
        raw_load_error
    else
        null;
    const repair_blocks_readiness = repair_lifecycle.blocks_complete;
    if (load_error != null) {
        backfill_active = false;
        catch_up_active = false;
        replay_catch_up_required = false;
        catch_up_phase = .idle;
    } else if (repair_blocks_readiness) {
        const state = repair_state.?;
        backfill_active = std.mem.eql(u8, state, "rebuilding") or std.mem.eql(u8, state, "waiting");
    }
    // Enrichment and coverage failures are terminal only for the desired
    // incarnation. The visible projections above already enforce freshness
    // and identity, so keep readiness aligned with the legacy terminal state
    // without allowing a retained replacement snapshot to poison its
    // successor.
    // Coverage, replay, and activity are incarnation- and index-scoped. A
    // healthy supervisor plus exact pending coverage is durable ownership
    // evidence even between activity samples; heartbeat cadence must not make
    // an actively progressing generation flicker to failed. Group telemetry
    // contributes only the supervisor's terminal worker state, never a
    // sibling's transient phase.
    const index_activity_pending = index_type == .embeddings and
        item.embedding_activity.epoch != 0 and
        item.embedding_activity.effectivePhase() != .idle;
    const supervised_coverage_pending = if (readiness_enrichment) |stats|
        stats.enabled and !stats.worker_failed and
            (if (embeddings_view) |view| view.coverage_pending else false)
    else
        false;
    const enrichment_work_pending = supervised_coverage_pending or index_activity_pending or
        replay_catch_up_required or replay_applied_sequence < replay_target_sequence or
        catch_up_pending;
    const coverage_degraded = (if (embeddings_view) |view| view.coverage_degraded else false) and
        !enrichment_work_pending;
    // An isolated request failure is a durable per-source outcome, not a
    // generation-wide worker failure. While the supervised owner still has
    // sequence debt, keep the incarnation pending so later sources can
    // publish useful artifacts and threshold waits do not fail on the first
    // bad document. Once the owner settles, the isolated failure remains an
    // honest terminal degraded result for an otherwise empty generation.
    const enrichment_degraded = index_type == .embeddings and
        ((embeddings_materialization_current and item.enrichment_failed and !enrichment_work_pending) or coverage_degraded);
    const terminal_enrichment_failure = enrichment_degraded or
        (if (readiness_enrichment) |stats| stats.worker_failed else false);
    const terminal_load_failure = load_error != null and raw_load_error_matches_desired_incarnation;
    // Progress is a completion fraction, not merely a pulse from an active
    // worker. Graph and full-text snapshots can retain their last
    // cursor value after the worker settles; once the exact incarnation is
    // authoritative and every lifecycle fence is clear, expose the completed
    // state as 1.0. This keeps `ready`, indexed cardinality, and progress
    // mutually consistent for CLI/UI consumers.
    if ((index_type == .full_text or (index_type == .graph and !item.graph_counts_pending)) and
        readiness_observation.completionFencesClear() and
        !backfill_active and
        !replay_catch_up_required and
        replay_applied_sequence >= replay_target_sequence and
        !catch_up_active and
        catch_up_applied_sequence >= catch_up_target_sequence and
        load_error == null and
        !repair_blocks_readiness)
    {
        backfill_progress = 1.0;
    }
    var source_coverage_complete_for_readiness = index_type != .embeddings;
    var artifact_publish_pending = false;

    try out.append(alloc, '{');
    if (index_type != .algebraic) {
        try appendJsonString(alloc, out, "index_type");
        try out.append(alloc, ':');
        try appendJsonString(alloc, out, indexTypeName(index_type));
        try out.append(alloc, ',');
    }
    try out.appendSlice(alloc, "\"rebuilding\":");
    try out.appendSlice(alloc, if (backfill_active) "true" else "false");
    switch (index_type) {
        .full_text, .embeddings, .algebraic, .relational => {
            try out.appendSlice(alloc, ",\"total_indexed\":");
            try appendIntValue(alloc, out, visible_doc_count);
        },
        .graph => {
            try out.appendSlice(alloc, ",\"counts_pending\":");
            try out.appendSlice(alloc, if (item.graph_counts_pending) "true" else "false");
            try out.appendSlice(alloc, ",\"total_edges\":");
            try appendIntValue(alloc, out, visible_edge_count);
            try out.appendSlice(alloc, ",\"dropped_relations\":{\"unmatched\":");
            try appendIntValue(alloc, out, item.graph_relation_drops.unmatched);
            try out.appendSlice(alloc, ",\"ambiguous\":");
            try appendIntValue(alloc, out, item.graph_relation_drops.ambiguous);
            try out.appendSlice(alloc, ",\"unresolved\":");
            try appendIntValue(alloc, out, item.graph_relation_drops.unresolved);
            try out.append(alloc, '}');
        },
    }
    if (index_type == .embeddings) {
        try out.appendSlice(alloc, ",\"total_terms\":");
        try appendIntValue(alloc, out, visible_term_count);
        try out.appendSlice(alloc, ",\"total_nodes\":");
        try appendIntValue(alloc, out, visible_node_count);
    }
    try out.append(alloc, ',');
    try appendJsonString(alloc, out, "backfill_active");
    try out.appendSlice(alloc, if (backfill_active) ":true" else ":false");
    if (@hasField(@TypeOf(item), "capacity_blocked") and item.capacity_blocked) {
        try out.appendSlice(alloc, ",\"blocked_reason\":\"CapacityUnavailable\"");
        if (item.floor_shortfall_bytes) |n| {
            const amount = try std.fmt.allocPrint(alloc, ",\"floor_shortfall_bytes\":{d}", .{n});
            defer alloc.free(amount);
            try out.appendSlice(alloc, amount);
        }
    }
    try out.appendSlice(alloc, ",\"backfill_progress\":");
    const progress = try std.fmt.allocPrint(alloc, "{d:.3}", .{backfill_progress});
    defer alloc.free(progress);
    try out.appendSlice(alloc, progress);
    try out.appendSlice(alloc, ",\"backfill_state\":");
    if (load_error != null or (repair_state != null and
        (std.mem.eql(u8, repair_state.?, "paused") or std.mem.eql(u8, repair_state.?, "failed"))))
    {
        try appendJsonString(alloc, out, "failed");
    } else if (repair_blocks_readiness and repair_state != null and std.mem.eql(u8, repair_state.?, "waiting")) {
        try appendJsonString(alloc, out, "retrying");
    } else {
        try appendJsonString(alloc, out, backfillState(index_type, backfill_active, enrichment_degraded, replay_applied_sequence, replay_target_sequence, readiness_enrichment));
    }
    if (load_error) |err_name| {
        const msg = try std.fmt.allocPrint(alloc, "load failed: {s}", .{err_name});
        defer alloc.free(msg);
        try out.appendSlice(alloc, ",\"error\":");
        try appendJsonString(alloc, out, msg);
    }
    if (repair_state) |state| {
        try out.appendSlice(alloc, ",\"repair\":{\"state\":");
        try appendJsonString(alloc, out, state);
        try out.appendSlice(alloc, ",\"action_required\":");
        try out.appendSlice(alloc, if (repair_action_required) "true" else "false");
        try out.appendSlice(alloc, ",\"blocks_queryable\":");
        try out.appendSlice(alloc, if (repair_lifecycle.blocks_queryable) "true" else "false");
        try out.appendSlice(alloc, ",\"blocks_complete\":");
        try out.appendSlice(alloc, if (repair_lifecycle.blocks_complete) "true" else "false");
        if (repair_reason) |reason| {
            try out.appendSlice(alloc, ",\"reason\":");
            try appendJsonString(alloc, out, reason);
        }
        try out.append(alloc, '}');
    }
    try out.appendSlice(alloc, ",\"doc_count\":");
    try appendIntValue(alloc, out, visible_doc_count);
    try out.appendSlice(alloc, ",\"term_count\":");
    try appendIntValue(alloc, out, visible_term_count);
    try out.appendSlice(alloc, ",\"edge_count\":");
    try appendIntValue(alloc, out, visible_edge_count);
    try out.appendSlice(alloc, ",\"node_count\":");
    try appendIntValue(alloc, out, visible_node_count);
    if (index_type == .embeddings) {
        const skipped_count = if (embeddings_materialization_current and @hasField(@TypeOf(item), "coverage_skipped_count")) item.coverage_skipped_count else 0;
        const terminal_failed_count = if (embeddings_materialization_current and @hasField(@TypeOf(item), "coverage_terminal_failed_count")) item.coverage_terminal_failed_count else 0;
        const produced_count = if (embeddings_materialization_current and @hasField(@TypeOf(item), "coverage_produced_count")) item.coverage_produced_count else 0;
        const counters_valid = coverageCountersValid(table_doc_count, produced_count, skipped_count, terminal_failed_count);
        const replay_current = coverageReplayCurrent(replay_applied_sequence, replay_target_sequence, replay_catch_up_required);
        const observation_complete = coverage_runtime_present and
            !aggregateRuntimeCoverageIncomplete(item, coverage_generation, coverage_config_hash) and
            counters_valid;
        const coverage = evaluateCoverage(
            embeddings_coverage_policy,
            table_doc_count,
            produced_count,
            skipped_count,
            terminal_failed_count,
            observation_complete,
            replay_current,
        );
        // Canonical source coverage describes source decisions only. Replay
        // and publication have their own revision fields and milestone
        // blockers; folding them into this dimension makes a settled corpus
        // look like it still has source generation work.
        const source_coverage = evaluateCoverage(
            embeddings_coverage_policy,
            table_doc_count,
            produced_count,
            skipped_count,
            terminal_failed_count,
            observation_complete,
            true,
        );
        const coverage_complete = coverage.complete;
        const vector_projection_pending = @hasField(@TypeOf(item), "dense_vector_projection_pending") and
            item.dense_vector_projection_pending;
        const source_coverage_complete = source_coverage.complete;
        source_coverage_complete_for_readiness = embeddings_coverage_policy == .external or source_coverage_complete;
        // Publication is not complete until the exact resident generation is
        // admitted by search. Cardinality/target equality alone cannot prove
        // this for an empty index or while startup is still fencing access.
        const serving_snapshot_ready = embeddings_materialization_current and
            (if (@hasField(@TypeOf(item), "serving_snapshot_ready")) item.serving_snapshot_ready else false);
        const publication_complete = serving_snapshot_ready and
            embeddingsArtifactPublishComplete(item, embeddings_sparse, produced_count);
        artifact_publish_pending = !publication_complete;
        const embedding_activity = if (embeddings_materialization_current and @hasField(@TypeOf(item), "embedding_activity"))
            PublicEmbeddingActivity.from(item.embedding_activity)
        else
            PublicEmbeddingActivity{};
        const activity_present = embedding_activity.epoch != 0;
        const activity_phase = @tagName(embedding_activity.effectivePhase());
        try out.appendSlice(alloc, ",\"searchable_vectors\":");
        try appendIntValue(alloc, out, visible_doc_count);
        if (!embeddings_sparse and @hasField(@TypeOf(item), "publication_target_ready") and item.publication_target_ready) {
            try out.appendSlice(alloc, ",\"publication\":{\"target_vectors\":");
            try appendIntValue(alloc, out, item.publication_target_count);
            try out.appendSlice(alloc, ",\"searchable_vectors\":");
            try appendIntValue(alloc, out, visible_doc_count);
            try out.appendSlice(alloc, ",\"complete\":");
            try out.appendSlice(alloc, if (publication_complete) "true" else "false");
            try out.append(alloc, '}');
        }
        try out.appendSlice(alloc, ",\"source_coverage\":{");
        try appendJsonString(alloc, out, "policy");
        try out.append(alloc, ':');
        try appendJsonString(alloc, out, embeddingsCoveragePolicyName(embeddings_coverage_policy));
        try out.appendSlice(alloc, ",\"observation_complete\":");
        try out.appendSlice(alloc, if (observation_complete) "true" else "false");
        try out.appendSlice(alloc, ",\"observation_incomplete_reasons\":");
        try appendCoverageIncompleteReasons(alloc, out, item, coverage_generation, coverage_config_hash, runtime_present, metadata, table_doc_count);
        try out.appendSlice(alloc, ",\"config_fingerprint\":");
        try appendCoverageFingerprint(alloc, out, coverage_config_hash);
        try out.appendSlice(alloc, ",\"total\":");
        try appendIntValue(alloc, out, table_doc_count);
        try out.appendSlice(alloc, ",\"pending\":");
        if (coverage.pending) |pending| {
            try appendIntValue(alloc, out, pending);
        } else {
            try out.appendSlice(alloc, "null");
        }
        try out.appendSlice(alloc, ",\"covered\":");
        try appendIntValue(alloc, out, produced_count);
        try out.appendSlice(alloc, ",\"skipped\":");
        try appendIntValue(alloc, out, skipped_count);
        try out.appendSlice(alloc, ",\"failed\":");
        try appendIntValue(alloc, out, terminal_failed_count);
        try out.appendSlice(alloc, ",\"complete\":");
        try out.appendSlice(alloc, if (source_coverage_complete) "true" else "false");
        try out.appendSlice(alloc, ",\"healthy\":");
        try out.appendSlice(alloc, if (source_coverage.healthy) "true" else "false");
        try out.appendSlice(alloc, ",\"degraded\":");
        try out.appendSlice(alloc, if (source_coverage.degraded) "true" else "false");
        try out.appendSlice(alloc, "}");
        try out.appendSlice(alloc, ",\"activity\":");
        if (!activity_present) {
            try out.appendSlice(alloc, "null");
        } else {
            const activity_epoch = try std.fmt.allocPrint(alloc, "a-{x:0>16}", .{embedding_activity.epoch});
            defer alloc.free(activity_epoch);
            try out.appendSlice(alloc, "{\"epoch\":");
            try appendJsonString(alloc, out, activity_epoch);
            try out.appendSlice(alloc, ",\"phase\":");
            try appendJsonString(alloc, out, activity_phase);
            try out.appendSlice(alloc, ",\"chunks_created\":");
            try appendIntValue(alloc, out, embedding_activity.chunks_created);
            try out.appendSlice(alloc, ",\"embedding_batches_completed\":");
            try appendIntValue(alloc, out, embedding_activity.embedding_batches_completed);
            try out.appendSlice(alloc, ",\"embeddings_computed\":");
            try appendIntValue(alloc, out, embedding_activity.embeddings_computed);
            try out.appendSlice(alloc, ",\"active_batch_size\":");
            try appendIntValue(alloc, out, embedding_activity.active_batch_size);
            try out.appendSlice(alloc, ",\"last_progress_at\":");
            if (embedding_activity.last_progress_at_ms == 0) {
                try out.appendSlice(alloc, "null");
            } else {
                const last_progress_at = try formatUnixMillisTimestampOwned(alloc, embedding_activity.last_progress_at_ms);
                defer alloc.free(last_progress_at);
                try appendJsonString(alloc, out, last_progress_at);
            }
            try out.append(alloc, '}');
        }
        try out.appendSlice(alloc, ",\"query_visible_doc_count\":");
        try appendIntValue(alloc, out, visible_doc_count);
        try out.appendSlice(alloc, ",\"published_doc_count\":");
        try appendIntValue(alloc, out, visible_doc_count);
        try out.appendSlice(alloc, ",\"published_node_count\":");
        try appendIntValue(alloc, out, visible_node_count);
        try out.appendSlice(alloc, ",\"root_node\":");
        try appendIntValue(alloc, out, visible_root_node);
        try out.appendSlice(alloc, ",\"published_root_node\":");
        try appendIntValue(alloc, out, visible_root_node);
        try out.appendSlice(alloc, ",\"dense_replay_applied_sequence\":");
        try appendIntValue(alloc, out, replay_applied_sequence);
        try out.appendSlice(alloc, ",\"dense_replay_target_sequence\":");
        try appendIntValue(alloc, out, replay_target_sequence);
        if (item.dense_posting_frontier) |frontier| {
            try out.appendSlice(alloc, ",\"dense_posting_frontier\":{\"durable\":");
            try appendIntValue(alloc, out, frontier.durable);
            try out.appendSlice(alloc, ",\"applied\":");
            try appendIntValue(alloc, out, frontier.applied);
            try out.appendSlice(alloc, ",\"searchable\":");
            if (frontier.searchable) |seq| try appendIntValue(alloc, out, seq) else try out.appendSlice(alloc, "null");
            try out.appendSlice(alloc, ",\"consolidated\":");
            if (frontier.consolidated) |seq| try appendIntValue(alloc, out, seq) else try out.appendSlice(alloc, "null");
            if (frontier.layout) |layout| {
                try out.appendSlice(alloc, ",\"layout\":");
                try out.print(alloc, "{{\"segments\":{},\"overlay_depth\":{},\"debt_leaves\":{},\"debt_chunks\":{},\"debt_runs\":{}", .{ layout.segments, layout.overlay_depth, layout.debt_leaves, layout.debt_chunks, layout.debt_runs });
                if (layout.checkpoint_generation) |generation| {
                    if (layout.scan_verified) |verified| {
                        try out.print(alloc, ",\"checkpoint_generation\":{},\"scan_verified\":{}", .{ generation, verified });
                    }
                }
                try out.append(alloc, '}');
            }
            try out.appendSlice(alloc, "}");
        }
        try out.appendSlice(alloc, ",\"dense_publish_pending\":");
        try out.appendSlice(alloc, if (catch_up_active or replay_catch_up_required or artifact_publish_pending or vector_projection_pending) "true" else "false");
        try out.appendSlice(alloc, ",\"dense_vector_projection_pending\":");
        try out.appendSlice(alloc, if (vector_projection_pending) "true" else "false");
        try out.appendSlice(alloc, ",\"dense_native_storage_phase\":");
        try appendJsonString(alloc, out, @tagName(item.dense_native_storage_phase));
        try out.appendSlice(alloc, ",\"coverage\":{");
        try appendJsonString(alloc, out, "policy");
        try out.append(alloc, ':');
        try appendJsonString(alloc, out, embeddingsCoveragePolicyName(embeddings_coverage_policy));
        try out.appendSlice(alloc, ",\"observation_complete\":");
        try out.appendSlice(alloc, if (observation_complete) "true" else "false");
        try out.appendSlice(alloc, ",\"observation_incomplete_reasons\":");
        try appendCoverageIncompleteReasons(alloc, out, item, coverage_generation, coverage_config_hash, runtime_present, metadata, table_doc_count);
        try out.appendSlice(alloc, ",\"config_fingerprint\":");
        try appendCoverageFingerprint(alloc, out, coverage_config_hash);
        try out.appendSlice(alloc, ",\"summary_ready\":");
        const coverage_summary_ready = embeddings_materialization_current and if (@hasField(@TypeOf(item), "coverage_summary_ready")) item.coverage_summary_ready else false;
        try out.appendSlice(alloc, if (coverage_summary_ready) "true" else "false");
        try out.appendSlice(alloc, ",\"config_mismatch_group_count\":");
        const config_mismatch_group_count = if (@hasField(@TypeOf(item), "coverage_config_mismatch_count"))
            item.coverage_config_mismatch_count
        else
            @intFromBool(authority.freshness_authoritative and !authority.incarnation_current);
        try appendIntValue(alloc, out, config_mismatch_group_count);
        try out.appendSlice(alloc, ",\"source_total\":");
        try appendIntValue(alloc, out, table_doc_count);
        try out.appendSlice(alloc, ",\"produced\":");
        try appendIntValue(alloc, out, produced_count);
        try out.appendSlice(alloc, ",\"skipped\":");
        try appendIntValue(alloc, out, skipped_count);
        try out.appendSlice(alloc, ",\"terminal_failed\":");
        try appendIntValue(alloc, out, terminal_failed_count);
        try out.appendSlice(alloc, ",\"covered\":");
        try appendIntValue(alloc, out, coverage.covered);
        try out.appendSlice(alloc, ",\"settled\":");
        try appendIntValue(alloc, out, coverage.settled);
        try out.appendSlice(alloc, ",\"uncovered\":");
        if (coverage.uncovered) |uncovered| {
            try appendIntValue(alloc, out, uncovered);
        } else {
            try out.appendSlice(alloc, "null");
        }
        try out.appendSlice(alloc, ",\"pending\":");
        if (coverage.pending) |pending| {
            try appendIntValue(alloc, out, pending);
        } else {
            try out.appendSlice(alloc, "null");
        }
        try out.appendSlice(alloc, ",\"complete\":");
        try out.appendSlice(alloc, if (coverage_complete) "true" else "false");
        try out.appendSlice(alloc, ",\"healthy\":");
        try out.appendSlice(alloc, if (coverage.healthy) "true" else "false");
        try out.appendSlice(alloc, ",\"degraded\":");
        try out.appendSlice(alloc, if (coverage.degraded) "true" else "false");
        try out.append(alloc, '}');
    }

    if (index_type == .graph) {
        try out.appendSlice(alloc, ",\"algebraic_graph\":{\"traversal\":{\"attempted\":");
        try appendIntValue(alloc, out, item.algebraic_graph_traversal_attempt_count);
        try out.appendSlice(alloc, ",\"proven\":");
        try appendIntValue(alloc, out, item.algebraic_graph_traversal_proven_count);
        try out.appendSlice(alloc, ",\"rejected\":");
        try appendIntValue(alloc, out, item.algebraic_graph_traversal_rejected_count);
        try out.appendSlice(alloc, ",\"fallback\":");
        try appendIntValue(alloc, out, item.algebraic_graph_traversal_fallback_count);
        try out.appendSlice(alloc, ",\"result_nodes\":");
        try appendIntValue(alloc, out, item.algebraic_graph_traversal_result_node_count);
        try out.appendSlice(alloc, "}}");
        if (graph_metric_runtime.hasRuntimeFacts()) {
            const encoded_runtime = try std.json.Stringify.valueAlloc(alloc, graph_metric_runtime, .{ .emit_null_optional_fields = false });
            defer alloc.free(encoded_runtime);
            try out.appendSlice(alloc, ",\"graph_metric_runtime\":");
            try out.appendSlice(alloc, encoded_runtime);
        }
    }
    if (index_type == .algebraic) try appendAlgebraicIndexStatsFields(alloc, out, item);
    try out.appendSlice(alloc, ",\"replay_applied_sequence\":");
    try appendIntValue(alloc, out, replay_applied_sequence);
    try out.appendSlice(alloc, ",\"replay_target_sequence\":");
    try appendIntValue(alloc, out, replay_target_sequence);
    try out.appendSlice(alloc, ",\"replay_catch_up_required\":");
    try out.appendSlice(alloc, if (replay_catch_up_required) "true" else "false");
    if (@hasField(@TypeOf(item), "projection_checkpoint_status")) {
        try out.appendSlice(alloc, ",\"projection_checkpoint_status\":");
        try appendJsonString(alloc, out, if (embeddings_materialization_current) item.projection_checkpoint_status else "rebuilding");
        try out.appendSlice(alloc, ",\"projection_checkpoint_applied_sequence\":");
        try appendIntValue(alloc, out, if (embeddings_materialization_current) item.projection_checkpoint_applied_sequence else 0);
        try out.appendSlice(alloc, ",\"projection_checkpoint_generation\":");
        try appendIntValue(alloc, out, if (embeddings_materialization_current) item.projection_checkpoint_generation else 0);
        try out.appendSlice(alloc, ",\"projection_checkpoint_config_fingerprint\":");
        try appendCoverageFingerprint(alloc, out, if (embeddings_materialization_current) item.projection_checkpoint_config_hash else 0);
        try out.appendSlice(alloc, ",\"checkpoint_replay_tail_sequence_count\":");
        try appendIntValue(alloc, out, if (embeddings_materialization_current) item.checkpoint_replay_tail_sequence_count else 0);
    }
    if (@hasField(@TypeOf(item), "repair_degraded")) {
        try out.appendSlice(alloc, ",\"repair_degraded\":");
        try out.appendSlice(alloc, if (!embeddings_materialization_current or item.repair_degraded) "true" else "false");
    }
    if (@hasField(@TypeOf(item), "repair_issue_count")) {
        try out.appendSlice(alloc, ",\"repair_issue_count\":");
        try appendIntValue(alloc, out, if (embeddings_materialization_current) item.repair_issue_count else 0);
    }
    if (@hasField(@TypeOf(item), "repair_summary_ready")) {
        try out.appendSlice(alloc, ",\"repair_summary_ready\":");
        try out.appendSlice(alloc, if (embeddings_materialization_current and item.repair_summary_ready) "true" else "false");
    }
    if (@hasField(@TypeOf(item), "repair_issue_count_estimated")) {
        try out.appendSlice(alloc, ",\"repair_issue_count_estimated\":");
        try out.appendSlice(alloc, if (!embeddings_materialization_current or item.repair_issue_count_estimated) "true" else "false");
    }
    if (@hasField(@TypeOf(item), "repair_scan_issue_count")) {
        try out.appendSlice(alloc, ",\"repair_scan_issue_count\":");
        try appendIntValue(alloc, out, if (embeddings_materialization_current) item.repair_scan_issue_count else 0);
    }
    try out.appendSlice(alloc, ",\"runtime_present\":");
    try out.appendSlice(alloc, if (runtime_present) "true" else "false");
    const runtime_fresh = if (@hasField(@TypeOf(item), "runtime_fresh"))
        item.runtime_fresh
    else if (metadata) |md|
        runtime_present and md.freshness == .fresh
    else
        false;
    try out.appendSlice(alloc, ",\"runtime_fresh\":");
    try out.appendSlice(alloc, if (runtime_fresh) "true" else "false");
    if (resolution) |stats| try appendReplayStageStatus(alloc, out, "resolution", stats);
    if (promotion) |stats| try appendReplayStageStatus(alloc, out, "promotion", stats);
    if (index_type == .graph) try appendResolverReplayDiagnosticsStatus(alloc, out, resolver_replay);
    if (metadata) |md| {
        try out.appendSlice(alloc, ",\"runtime_source\":");
        try appendJsonString(alloc, out, statusSourceName(md.source));
        try out.appendSlice(alloc, ",\"runtime_freshness\":");
        try appendJsonString(alloc, out, statusFreshnessName(md.freshness));
    }
    try out.appendSlice(alloc, ",\"catch_up_active\":");
    try out.appendSlice(alloc, if (catch_up_active) "true" else "false");
    try out.appendSlice(alloc, ",\"catch_up_phase\":\"");
    try out.appendSlice(alloc, @tagName(catch_up_phase));
    try out.append(alloc, '"');
    try out.appendSlice(alloc, ",\"catch_up_applied_sequence\":");
    try appendIntValue(alloc, out, catch_up_applied_sequence);
    try out.appendSlice(alloc, ",\"catch_up_target_sequence\":");
    try appendIntValue(alloc, out, catch_up_target_sequence);
    if (@hasField(@TypeOf(item), "expected_group_count")) {
        try out.appendSlice(alloc, ",\"expected_groups\":");
        try appendIntValue(alloc, out, item.expected_group_count);
        try out.appendSlice(alloc, ",\"reported_groups\":");
        try appendIntValue(alloc, out, item.reported_group_count);
        try out.appendSlice(alloc, ",\"fresh_groups\":");
        try appendIntValue(alloc, out, item.fresh_group_count);
        try out.appendSlice(alloc, ",\"stale_groups\":");
        try appendIntValue(alloc, out, item.stale_group_count);
        try out.appendSlice(alloc, ",\"missing_groups\":");
        try appendIntValue(alloc, out, item.missing_group_count - item.recovering_group_count);
        try out.appendSlice(alloc, ",\"recovering_groups\":");
        try appendIntValue(alloc, out, item.recovering_group_count);
        try out.appendSlice(alloc, ",\"primary_readable_recovering_groups\":");
        try appendIntValue(alloc, out, item.primary_readable_recovering_group_count);
        try out.appendSlice(alloc, ",\"unknown_remote_groups\":");
        try appendIntValue(alloc, out, item.remote_unknown_group_count);
    }
    if (index_type == .full_text) {
        try out.appendSlice(alloc, ",\"text_merge\":");
        try appendTextMergeStatus(alloc, out, item.text_merge);
    }
    if (index_type == .embeddings) {
        try out.appendSlice(alloc, ",\"hbc_cache\":");
        try appendHbcCacheStatus(alloc, out, if (embeddings_materialization_current) item.hbc_cache else .{});
        try out.appendSlice(alloc, ",\"hbc_posting\":");
        try appendHbcPostingStatus(alloc, out, if (embeddings_materialization_current) item.hbc_posting else .{});
        try out.appendSlice(alloc, ",\"enrichment_runtime\":");
        try appendEnrichmentRuntimeStatus(alloc, out, visible_enrichment orelse .{});
    }
    try appendIndexReadinessStatus(
        alloc,
        out,
        index_type,
        item,
        embeddings_coverage_policy,
        coverage_generation,
        authority,
        backfill_active,
        terminal_load_failure,
        terminal_enrichment_failure,
        (if (readiness_enrichment) |stats| stats.worker_failed else false),
        repair_state,
        repair_action_required,
        repair_lifecycle.blocks_queryable,
        repair_lifecycle.blocks_complete,
        replay_applied_sequence,
        replay_target_sequence,
        replay_catch_up_required,
        catch_up_active,
        active_generation_serviceable,
        source_coverage_complete_for_readiness,
        artifact_publish_pending,
    );
    try out.appendSlice(alloc, ",\"async_indexing\":");
    try appendAsyncIndexingStatus(alloc, out, async_indexing);
    try out.append(alloc, '}');
}

fn appendIndexReadinessStatus(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    index_type: ApiIndexType,
    item: anytype,
    embeddings_coverage_policy: EmbeddingsCoveragePolicy,
    coverage_generation: u64,
    authority: IndexObservationAuthority,
    backfill_active: bool,
    terminal_load_failure: bool,
    terminal_enrichment_failure: bool,
    terminal_enrichment_global_failure: bool,
    repair_state: ?[]const u8,
    repair_action_required: bool,
    repair_blocks_queryable: bool,
    repair_blocks_complete: bool,
    replay_applied_sequence: u64,
    replay_target_sequence: u64,
    replay_catch_up_required: bool,
    catch_up_active: bool,
    active_generation_serviceable: bool,
    source_coverage_complete: bool,
    artifact_publish_pending: bool,
) !void {
    const Item = @TypeOf(item);
    const observation = indexReadinessObservation(item, authority, coverage_generation);
    const expected_source_observations = observation.expected_source_observations;
    const observation_available = observation.observation_available;
    const observation_fresh = observation.observation_fresh;
    const target_observation_complete = observation.target_observation_complete;
    const topology_complete = observation.topology_complete;
    // Incarnation fencing is common to every public index kind. The catalog
    // assigns one identity per semantic definition and storage reports the
    // exact identity it installed; accepting a same-name observation without
    // comparing both would let a replaced full-text, graph, or algebraic index
    // satisfy a wait with stale cardinality.
    const incarnation_current = observation.incarnation_current;
    const repair_failed = repair_state != null and repair_action_required;
    const failed = terminal_load_failure or repair_failed or terminal_enrichment_failure;
    const globally_failed = terminal_load_failure or repair_failed or terminal_enrichment_global_failure;
    // Search admission owns this exact-incarnation proof. It is deliberately
    // independent of cardinality: zero is a valid published result set, while
    // a newly installed but still gated empty generation remains false.
    const serving_snapshot_ready = index_type == .embeddings and
        (if (@hasField(Item, "serving_snapshot_ready")) item.serving_snapshot_ready else false);
    const aggregate_query_blocked = if (@hasField(Item, "query_blocking_group_count"))
        item.query_blocking_group_count != 0
    else
        false;
    // A per-source terminal outcome makes completion degraded, but cannot
    // revoke an already admitted immutable snapshot. Load/repair failures have
    // their own active-generation fence; enrichment uses the exact serving
    // snapshot proof so threshold waits can still consume published results.
    const full_text_serviceable = index_type == .full_text and !fullTextAdmissionBlocked(item) and
        (active_generation_serviceable or
            (observation.observation_available and consumerCheckpointComplete(item) and
                !repair_blocks_queryable));
    const serving_failed = aggregate_query_blocked or
        ((terminal_load_failure or repair_failed) and
            (!active_generation_serviceable or repair_blocks_queryable)) or
        // A producer supervisor failure still leaves a valid full-text
        // checkpoint readable. Storage/load and repair admission above own
        // serving failures; producer failures own extraction completeness.
        (terminal_enrichment_failure and !serving_snapshot_ready and !full_text_serviceable);
    const publication_pending = incarnation_current and
        (!consumerCheckpointComplete(item) or (index_type == .embeddings and
            (replay_target_sequence > replay_applied_sequence or artifact_publish_pending or !serving_snapshot_ready)));
    const coverage_pending = index_type == .embeddings and embeddings_coverage_policy != .external and
        !source_coverage_complete;
    const sources_complete = observation.sources_complete;
    const stale_generation_serviceable = active_generation_serviceable and incarnation_current and !fullTextAdmissionBlocked(item) and
        if (@hasField(Item, "repair_observation_count") and @hasField(Item, "expected_group_count"))
            item.expected_group_count > 0 and item.repair_observation_count == item.expected_group_count
        else
            true;
    // The exact resident gate already incorporates repair admission, physical
    // installation, and load quarantine. Do not independently reconstruct it
    // from repair lifecycle or result count here.
    const partial_generation_serviceable = if (index_type == .embeddings)
        serving_snapshot_ready
    else if (index_type == .full_text)
        // Full-text reads the existing checkpoint while producers and replay
        // advance. Source coverage gates completion, not that read path. The
        // common evaluator still requires a fresh, matching shard observation.
        full_text_serviceable
    else
        active_generation_serviceable;
    const completion_fences = IndexCompletionFences{
        .observation = observation,
        .backfill_active = backfill_active,
        .repair_blocks_complete = repair_blocks_complete,
        .replay_catch_up_required = replay_catch_up_required,
        .catch_up_active = catch_up_active,
        .publication_pending = publication_pending,
        .coverage_pending = coverage_pending,
    };
    const readiness = IndexReadinessEvaluation.evaluate(.{
        .completion_fences = completion_fences,
        .failed = failed,
        .serving_failed = serving_failed,
        .partial_generation_serviceable = partial_generation_serviceable,
        .stale_generation_serviceable = stale_generation_serviceable,
    });

    if (coverage_generation != 0) {
        const incarnation = try std.fmt.allocPrint(alloc, "g-{x:0>16}", .{coverage_generation});
        defer alloc.free(incarnation);
        try out.appendSlice(alloc, ",\"incarnation\":");
        try appendJsonString(alloc, out, incarnation);
    }
    try out.appendSlice(alloc, ",\"target_revision\":");
    try appendIntValue(alloc, out, replay_target_sequence);
    try out.appendSlice(alloc, ",\"published_revision\":");
    try appendIntValue(alloc, out, replay_applied_sequence);

    const appendBlocker = struct {
        fn run(
            blocker_alloc: std.mem.Allocator,
            blocker_out: *std.ArrayListUnmanaged(u8),
            blocker: []const u8,
            did_emit: *bool,
        ) !void {
            if (did_emit.*) try blocker_out.append(blocker_alloc, ',');
            did_emit.* = true;
            try appendJsonString(blocker_alloc, blocker_out, blocker);
        }
    }.run;
    try out.appendSlice(alloc, ",\"milestones\":{\"queryable\":{\"reached\":");
    try out.appendSlice(alloc, if (readiness.queryable) "true" else "false");
    try out.appendSlice(alloc, ",\"blockers\":[");
    var queryable_blocker_emitted = false;
    if (!readiness.queryable) {
        if (serving_failed) try appendBlocker(alloc, out, "failure", &queryable_blocker_emitted);
        if (!observation_available) try appendBlocker(alloc, out, "runtime_observation", &queryable_blocker_emitted);
        if (!topology_complete) try appendBlocker(alloc, out, "shard_observation", &queryable_blocker_emitted);
        if (!incarnation_current) try appendBlocker(alloc, out, "incarnation", &queryable_blocker_emitted);
        if (repair_blocks_queryable) try appendBlocker(alloc, out, "repair", &queryable_blocker_emitted);
        if (!partial_generation_serviceable) {
            if (coverage_pending) try appendBlocker(alloc, out, "source_coverage", &queryable_blocker_emitted);
            if (!sources_complete or publication_pending or replay_catch_up_required or catch_up_active or backfill_active)
                try appendBlocker(alloc, out, "publication", &queryable_blocker_emitted);
        }
    }
    try out.appendSlice(alloc, "]},\"complete\":{\"reached\":");
    try out.appendSlice(alloc, if (readiness.complete) "true" else "false");
    try out.appendSlice(alloc, ",\"blockers\":[");
    var complete_blocker_emitted = false;
    if (!readiness.complete) {
        if (failed) try appendBlocker(alloc, out, "failure", &complete_blocker_emitted);
        if (!observation_available) try appendBlocker(alloc, out, "runtime_observation", &complete_blocker_emitted);
        if (!target_observation_complete) try appendBlocker(alloc, out, "target_observation", &complete_blocker_emitted);
        if (!topology_complete) try appendBlocker(alloc, out, "shard_observation", &complete_blocker_emitted);
        if (!incarnation_current) try appendBlocker(alloc, out, "incarnation", &complete_blocker_emitted);
        if (repair_blocks_complete) try appendBlocker(alloc, out, "repair", &complete_blocker_emitted);
        if (coverage_pending) try appendBlocker(alloc, out, "source_coverage", &complete_blocker_emitted);
        if (replay_catch_up_required or catch_up_active) try appendBlocker(alloc, out, "replay", &complete_blocker_emitted);
        if (!sources_complete or publication_pending or backfill_active) try appendBlocker(alloc, out, "publication", &complete_blocker_emitted);
    }
    try out.appendSlice(alloc, "]}}");

    try out.appendSlice(alloc, ",\"readiness_state\":");
    try appendJsonString(alloc, out, @tagName(readiness.state));
    try out.appendSlice(alloc, ",\"pending_reasons\":[");
    var emitted = false;
    const appendReason = struct {
        fn run(
            reason_alloc: std.mem.Allocator,
            reason_out: *std.ArrayListUnmanaged(u8),
            reason: []const u8,
            did_emit: *bool,
        ) !void {
            if (did_emit.*) try reason_out.append(reason_alloc, ',');
            did_emit.* = true;
            try appendJsonString(reason_alloc, reason_out, reason);
        }
    }.run;
    if (terminal_load_failure) try appendReason(alloc, out, "load_failure", &emitted);
    if (terminal_enrichment_failure) try appendReason(alloc, out, "enrichment_failure", &emitted);
    if (!observation_available) try appendReason(alloc, out, "runtime_unavailable", &emitted);
    if (!target_observation_complete) try appendReason(alloc, out, "target_observation", &emitted);
    if (!topology_complete) try appendReason(alloc, out, "shard_observation_incomplete", &emitted);
    if (!incarnation_current) try appendReason(alloc, out, "incarnation_pending", &emitted);
    if (!sources_complete) try appendReason(alloc, out, "source_publication", &emitted);
    if (repair_blocks_complete) try appendReason(alloc, out, "repair", &emitted);
    if (backfill_active) try appendReason(alloc, out, "backfill", &emitted);
    if (coverage_pending) try appendReason(alloc, out, "coverage", &emitted);
    if (replay_catch_up_required or catch_up_active) try appendReason(alloc, out, "replay", &emitted);
    if (publication_pending) try appendReason(alloc, out, "publication", &emitted);
    try out.append(alloc, ']');
    if (@hasField(Item, "source_replay")) {
        if (@hasField(Item, "source_replay_count")) {
            try appendIndexSourceReadinessStatuses(
                alloc,
                out,
                item.source_replay[0..item.source_replay_count],
                observation_fresh,
                topology_complete,
                globally_failed,
                expected_source_observations,
            );
        } else {
            try appendIndexSourceReadinessStatuses(
                alloc,
                out,
                item.source_replay,
                observation_fresh,
                topology_complete,
                globally_failed,
                expected_source_observations,
            );
        }
    }
}

fn indexSourcesComplete(
    sources: []const db_mod.types.IndexSourceReplayStatus,
    observation_fresh: bool,
    topology_complete: bool,
    expected_observation_count: u64,
) bool {
    // An empty replay set is a real zero-source identity, not an incomplete
    // observation. Freshness/topology already carry the absence signal for a
    // missing runtime; emitting source_publication as well would invent source
    // debt for ordinary document-only indexes.
    if (sources.len == 0) return true;
    if (!observation_fresh or !topology_complete) return false;
    for (sources) |source| {
        if (source.failed or !source.producer_complete or !source.repair_summary_ready or source.observation_count < expected_observation_count or
            source.published_sequence < source.target_sequence) return false;
    }
    return true;
}

fn appendIndexSourceReadinessStatuses(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    sources: []const db_mod.types.IndexSourceReplayStatus,
    observation_fresh: bool,
    topology_complete: bool,
    index_failed: bool,
    expected_observation_count: u64,
) !void {
    if (sources.len == 0) return;
    try out.appendSlice(alloc, ",\"sources\":[");
    for (sources, 0..) |source, i| {
        if (i != 0) try out.append(alloc, ',');
        const replay_pending = source.published_sequence < source.target_sequence;
        const source_observation_complete = source.observation_count >= expected_observation_count;
        const source_failed = index_failed or source.failed;
        const pending = !source_failed and (!source.producer_complete or !source.repair_summary_ready or !observation_fresh or !topology_complete or !source_observation_complete or replay_pending);
        const state = if (source_failed) "failed" else if (pending) "pending" else "ready";
        try out.appendSlice(alloc, "{\"artifact\":");
        try appendJsonString(alloc, out, source.artifact_name);
        try out.appendSlice(alloc, ",\"state\":");
        try appendJsonString(alloc, out, state);
        try out.appendSlice(alloc, ",\"complete\":");
        try out.appendSlice(alloc, if (!source_failed and !pending) "true" else "false");
        try out.appendSlice(alloc, ",\"pending_reasons\":[");
        var emitted = false;
        if (index_failed) {
            try appendJsonString(alloc, out, "index_failed");
            emitted = true;
        }
        if (source.failed) {
            if (emitted) try out.append(alloc, ',');
            try appendJsonString(alloc, out, if (source.repair_issue_count != 0) "repair" else "enrichment_failure");
            emitted = true;
        }
        if (!source.repair_summary_ready) {
            if (emitted) try out.append(alloc, ',');
            try appendJsonString(alloc, out, "repair");
            emitted = true;
        }
        if (!observation_fresh) {
            if (emitted) try out.append(alloc, ',');
            try appendJsonString(alloc, out, "runtime_unavailable");
            emitted = true;
        }
        if (!topology_complete) {
            if (emitted) try out.append(alloc, ',');
            try appendJsonString(alloc, out, "shard_observation_incomplete");
            emitted = true;
        }
        if (!source_observation_complete) {
            if (emitted) try out.append(alloc, ',');
            try appendJsonString(alloc, out, "source_observation_incomplete");
            emitted = true;
        }
        if (replay_pending or !source.producer_complete) {
            if (emitted) try out.append(alloc, ',');
            try appendJsonString(alloc, out, "publication");
        }
        try out.appendSlice(alloc, "]}");
    }
    try out.append(alloc, ']');
}

fn appendConfiguredSourceReadinessStatuses(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    configured_sources: []const []const u8,
    observation_fresh: bool,
    topology_complete: bool,
    index_failed: bool,
) !void {
    var statuses: [64]db_mod.types.IndexSourceReplayStatus = undefined;
    const count = @min(configured_sources.len, statuses.len);
    for (configured_sources[0..count], 0..) |artifact_name, i| statuses[i] = .{ .artifact_name = artifact_name, .observation_count = 0 };
    try appendIndexSourceReadinessStatuses(alloc, out, statuses[0..count], observation_fresh, topology_complete, index_failed, 1);
}

fn appendResolverReplayDiagnosticsStatus(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), stats: db_mod.types.ResolverReplayDiagnostics) !void {
    try out.appendSlice(alloc, ",\"resolver_replay\":{");
    try out.appendSlice(alloc, "\"resolver_count\":");
    try appendIntValue(alloc, out, stats.resolver_count);
    try out.appendSlice(alloc, ",\"resolution_runtime_present\":");
    try out.appendSlice(alloc, if (stats.resolution_runtime_present) "true" else "false");
    try out.appendSlice(alloc, ",\"resolution_worker_started\":");
    try out.appendSlice(alloc, if (stats.resolution_worker_started) "true" else "false");
    try out.appendSlice(alloc, ",\"promotion_runtime_present\":");
    try out.appendSlice(alloc, if (stats.promotion_runtime_present) "true" else "false");
    try out.appendSlice(alloc, ",\"promotion_worker_started\":");
    try out.appendSlice(alloc, if (stats.promotion_worker_started) "true" else "false");
    try out.appendSlice(alloc, ",\"resolvers\":[");
    for (stats.resolvers, 0..) |resolver, i| {
        if (i > 0) try out.appendSlice(alloc, ",");
        try out.appendSlice(alloc, "{");
        try appendJsonString(alloc, out, "name");
        try out.appendSlice(alloc, ":");
        try appendJsonString(alloc, out, resolver.name);
        try out.appendSlice(alloc, ",");
        try appendJsonString(alloc, out, "table");
        try out.appendSlice(alloc, ":");
        try appendJsonString(alloc, out, resolver.table);
        try out.appendSlice(alloc, ",");
        try appendJsonString(alloc, out, "source_artifact");
        try out.appendSlice(alloc, ":");
        try appendJsonString(alloc, out, resolver.source_artifact);
        try out.appendSlice(alloc, ",");
        try appendJsonString(alloc, out, "resolution_artifact");
        try out.appendSlice(alloc, ":");
        try appendJsonString(alloc, out, resolver.resolution_artifact);
        try out.appendSlice(alloc, ",\"candidate_key_prefix\":");
        try appendJsonString(alloc, out, resolver.candidate_key_prefix);
        try out.appendSlice(alloc, "}");
    }
    try out.appendSlice(alloc, "]}");
}

fn appendReplayStageStatus(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), name: []const u8, stats: db_mod.types.ReplayStageStats) !void {
    try out.append(alloc, ',');
    try appendJsonString(alloc, out, name);
    try out.appendSlice(alloc, ":{");
    try out.appendSlice(alloc, "\"enabled\":");
    try out.appendSlice(alloc, if (stats.enabled) "true" else "false");
    try out.appendSlice(alloc, ",\"target_sequence\":");
    try appendIntValue(alloc, out, stats.target_sequence);
    try out.appendSlice(alloc, ",\"applied_sequence\":");
    try appendIntValue(alloc, out, stats.applied_sequence);
    try out.appendSlice(alloc, ",\"catch_up_required\":");
    try out.appendSlice(alloc, if (stats.catch_up_required) "true" else "false");
    try out.appendSlice(alloc, ",\"blocked\":");
    try out.appendSlice(alloc, if (stats.blocked) "true" else "false");
    try out.appendSlice(alloc, ",\"blocked_reason\":");
    try appendJsonString(alloc, out, stats.blocked_reason);
    try out.appendSlice(alloc, ",\"error_count\":");
    try appendIntValue(alloc, out, stats.error_count);
    try out.append(alloc, '}');
}

fn appendDbMutexStatus(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), stats: db_mod.types.DBMutexStats) !void {
    try out.append(alloc, '{');
    try out.appendSlice(alloc, "\"lock_calls\":");
    try appendIntValue(alloc, out, stats.lock_calls);
    try out.appendSlice(alloc, ",\"contended_calls\":");
    try appendIntValue(alloc, out, stats.contended_calls);
    try out.appendSlice(alloc, ",\"max_waiters\":");
    try appendIntValue(alloc, out, stats.max_waiters);
    try out.appendSlice(alloc, ",\"spin_loops\":");
    try appendIntValue(alloc, out, stats.spin_loops);
    try out.appendSlice(alloc, ",\"yield_loops\":");
    try appendIntValue(alloc, out, stats.yield_loops);
    try out.appendSlice(alloc, ",\"sleep_loops\":");
    try appendIntValue(alloc, out, stats.sleep_loops);
    try out.appendSlice(alloc, ",\"wait_ns\":");
    try appendIntValue(alloc, out, stats.wait_ns);
    try out.appendSlice(alloc, ",\"max_wait_ns\":");
    try appendIntValue(alloc, out, stats.max_wait_ns);
    try out.appendSlice(alloc, ",\"hold_ns\":");
    try appendIntValue(alloc, out, stats.hold_ns);
    try out.appendSlice(alloc, ",\"max_hold_ns\":");
    try appendIntValue(alloc, out, stats.max_hold_ns);
    try out.append(alloc, '}');
}

fn appendAppliedSequenceStatus(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), stats: db_mod.types.AppliedSequenceStats) !void {
    try out.append(alloc, '{');
    try out.appendSlice(alloc, "\"note_calls\":");
    try appendIntValue(alloc, out, stats.note_calls);
    try out.appendSlice(alloc, ",\"forced_flush_calls\":");
    try appendIntValue(alloc, out, stats.forced_flush_calls);
    try out.appendSlice(alloc, ",\"skipped_flush_calls\":");
    try appendIntValue(alloc, out, stats.skipped_flush_calls);
    try out.appendSlice(alloc, ",\"flush_calls\":");
    try appendIntValue(alloc, out, stats.flush_calls);
    try out.appendSlice(alloc, ",\"flushed_indexes\":");
    try appendIntValue(alloc, out, stats.flushed_indexes);
    try out.appendSlice(alloc, ",\"sync_ns\":");
    try appendIntValue(alloc, out, stats.sync_ns);
    try out.appendSlice(alloc, ",\"posting_publish_ns\":");
    try appendIntValue(alloc, out, stats.posting_publish_ns);
    try out.appendSlice(alloc, ",\"projection_metadata_ns\":");
    try appendIntValue(alloc, out, stats.projection_metadata_ns);
    try out.appendSlice(alloc, ",\"checkpoint_file_ns\":");
    try appendIntValue(alloc, out, stats.checkpoint_file_ns);
    try out.appendSlice(alloc, ",\"status_snapshot_ns\":");
    try appendIntValue(alloc, out, stats.status_snapshot_ns);
    try out.appendSlice(alloc, ",\"save_ns\":");
    try appendIntValue(alloc, out, stats.save_ns);
    try out.appendSlice(alloc, ",\"flush_ns\":");
    try appendIntValue(alloc, out, stats.flush_ns);
    try out.appendSlice(alloc, ",\"max_flush_ns\":");
    try appendIntValue(alloc, out, stats.max_flush_ns);
    try out.append(alloc, '}');
}

fn appendDenseCatchUpStatus(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), stats: db_mod.types.DenseCatchUpStats) !void {
    try out.append(alloc, '{');
    try out.appendSlice(alloc, "\"begin_calls\":");
    try appendIntValue(alloc, out, stats.begin_calls);
    try out.appendSlice(alloc, ",\"finish_calls\":");
    try appendIntValue(alloc, out, stats.finish_calls);
    try out.appendSlice(alloc, ",\"abort_calls\":");
    try appendIntValue(alloc, out, stats.abort_calls);
    try out.appendSlice(alloc, ",\"active\":");
    try out.appendSlice(alloc, if (stats.active) "true" else "false");
    try out.appendSlice(alloc, ",\"phase\":\"");
    try out.appendSlice(alloc, @tagName(stats.phase));
    try out.append(alloc, '"');
    try out.appendSlice(alloc, ",\"current_sequence\":");
    try appendIntValue(alloc, out, stats.current_sequence);
    try out.appendSlice(alloc, ",\"current_target_sequence\":");
    try appendIntValue(alloc, out, stats.current_target_sequence);
    try out.appendSlice(alloc, ",\"current_scanned_entries\":");
    try appendIntValue(alloc, out, stats.current_scanned_entries);
    try out.appendSlice(alloc, ",\"current_applied_entries\":");
    try appendIntValue(alloc, out, stats.current_applied_entries);
    try out.appendSlice(alloc, ",\"replay_scan_batches\":");
    try appendIntValue(alloc, out, stats.replay_scan_batches);
    try out.appendSlice(alloc, ",\"replay_hint_filter_skips\":");
    try appendIntValue(alloc, out, stats.replay_hint_filter_skips);
    try out.appendSlice(alloc, ",\"progress_updates\":");
    try appendIntValue(alloc, out, stats.progress_updates);
    try out.appendSlice(alloc, ",\"bulk_finish_windows\":");
    try appendIntValue(alloc, out, stats.bulk_finish_windows);
    try out.appendSlice(alloc, ",\"bulk_finish_split_steps\":");
    try appendIntValue(alloc, out, stats.bulk_finish_split_steps);
    try out.appendSlice(alloc, ",\"bulk_finish_deferred_leaf_splits\":");
    try appendIntValue(alloc, out, stats.bulk_finish_deferred_leaf_splits);
    try out.appendSlice(alloc, ",\"bulk_finish_current_window\":");
    try appendIntValue(alloc, out, stats.bulk_finish_current_window);
    try out.appendSlice(alloc, ",\"bulk_finish_current_window_split_steps\":");
    try appendIntValue(alloc, out, stats.bulk_finish_current_window_split_steps);
    try out.appendSlice(alloc, ",\"bulk_finish_current_window_ns\":");
    try appendIntValue(alloc, out, stats.bulk_finish_current_window_ns);
    try out.appendSlice(alloc, ",\"bulk_finish_max_window_ns\":");
    try appendIntValue(alloc, out, stats.bulk_finish_max_window_ns);
    try out.appendSlice(alloc, ",\"finish_ns\":");
    try appendIntValue(alloc, out, stats.finish_ns);
    try out.appendSlice(alloc, ",\"max_finish_ns\":");
    try appendIntValue(alloc, out, stats.max_finish_ns);
    try out.appendSlice(alloc, ",\"finalize_ns\":");
    try appendIntValue(alloc, out, stats.finalize_ns);
    try out.appendSlice(alloc, ",\"max_finalize_ns\":");
    try appendIntValue(alloc, out, stats.max_finalize_ns);
    try out.appendSlice(alloc, ",\"maintenance_calls\":");
    try appendIntValue(alloc, out, stats.maintenance_calls);
    try out.appendSlice(alloc, ",\"maintenance_steps\":");
    try appendIntValue(alloc, out, stats.maintenance_steps);
    try out.appendSlice(alloc, ",\"maintenance_ns\":");
    try appendIntValue(alloc, out, stats.maintenance_ns);
    try out.appendSlice(alloc, ",\"max_maintenance_ns\":");
    try appendIntValue(alloc, out, stats.max_maintenance_ns);
    try out.appendSlice(alloc, ",\"manifest_writes\":");
    try appendIntValue(alloc, out, stats.manifest_writes);
    try out.appendSlice(alloc, ",\"manifest_ns\":");
    try appendIntValue(alloc, out, stats.manifest_ns);
    try out.appendSlice(alloc, ",\"write_pressure_compactions\":");
    try appendIntValue(alloc, out, stats.write_pressure_compactions);
    try out.appendSlice(alloc, ",\"write_pressure_ns\":");
    try appendIntValue(alloc, out, stats.write_pressure_ns);
    try out.append(alloc, '}');
}

fn appendAsyncIndexingStatus(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), stats: db_mod.types.AsyncIndexingStats) !void {
    try out.append(alloc, '{');
    try out.appendSlice(alloc, "\"apply_mutex\":");
    try appendDbMutexStatus(alloc, out, stats.apply_mutex);
    try out.appendSlice(alloc, ",\"applied_sequence_mutex\":");
    try appendDbMutexStatus(alloc, out, stats.applied_sequence_mutex);
    try out.appendSlice(alloc, ",\"dense_finish_mutex\":");
    try appendDbMutexStatus(alloc, out, stats.dense_finish_mutex);
    try out.appendSlice(alloc, ",\"applied_sequence\":");
    try appendAppliedSequenceStatus(alloc, out, stats.applied_sequence);
    try out.appendSlice(alloc, ",\"startup\":");
    try appendStartupCatchUpStatus(alloc, out, stats.startup);
    try out.appendSlice(alloc, ",\"dense_catch_up\":");
    try appendDenseCatchUpStatus(alloc, out, stats.dense_catch_up);
    try out.appendSlice(alloc, ",\"dense_projection_finalizing\":");
    try out.appendSlice(alloc, if (stats.dense_projection_finalizing) "true" else "false");
    try out.append(alloc, '}');
}

fn appendStartupCatchUpStatus(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), stats: db_mod.types.StartupCatchUpStats) !void {
    try out.append(alloc, '{');
    try out.appendSlice(alloc, "\"active\":");
    try out.appendSlice(alloc, if (stats.active) "true" else "false");
    try out.appendSlice(alloc, ",\"phase\":");
    try appendJsonString(alloc, out, switch (stats.phase) {
        .idle => "idle",
        .opening_db => "opening_db",
        .artifact_rebuild => "artifact_rebuild",
        .startup_catch_up => "startup_catch_up",
    });
    try out.appendSlice(alloc, ",\"wal_retained_segments\":");
    try appendIntValue(alloc, out, stats.wal_retained_segments);
    try out.appendSlice(alloc, ",\"wal_retained_bytes\":");
    try appendIntValue(alloc, out, stats.wal_retained_bytes);
    try out.appendSlice(alloc, ",\"wal_checkpoint_oldest_retained_segment\":");
    try appendIntValue(alloc, out, stats.wal_checkpoint_oldest_retained_segment);
    try out.appendSlice(alloc, ",\"wal_checkpoint_covered_through_segment\":");
    try appendIntValue(alloc, out, stats.wal_checkpoint_covered_through_segment);
    try out.appendSlice(alloc, ",\"wal_checkpoint_current_segment\":");
    try appendIntValue(alloc, out, stats.wal_checkpoint_current_segment);
    try out.appendSlice(alloc, ",\"wal_checkpoint_lag_segments\":");
    try appendIntValue(alloc, out, stats.wal_checkpoint_lag_segments);
    try out.appendSlice(alloc, ",\"wal_replay_retained_segments\":");
    try appendIntValue(alloc, out, stats.wal_replay_retained_segments);
    try out.appendSlice(alloc, ",\"wal_replay_retained_bytes\":");
    try appendIntValue(alloc, out, stats.wal_replay_retained_bytes);
    try out.appendSlice(alloc, ",\"wal_replay_current_segment\":");
    try appendIntValue(alloc, out, stats.wal_replay_current_segment);
    try out.appendSlice(alloc, ",\"configured_indexes\":");
    try appendIntValue(alloc, out, stats.configured_indexes);
    try out.appendSlice(alloc, ",\"configured_dense_indexes\":");
    try appendIntValue(alloc, out, stats.configured_dense_indexes);
    try out.appendSlice(alloc, ",\"configured_sparse_indexes\":");
    try appendIntValue(alloc, out, stats.configured_sparse_indexes);
    try out.appendSlice(alloc, ",\"configured_full_text_indexes\":");
    try appendIntValue(alloc, out, stats.configured_full_text_indexes);
    try out.appendSlice(alloc, ",\"configured_graph_indexes\":");
    try appendIntValue(alloc, out, stats.configured_graph_indexes);
    try out.appendSlice(alloc, ",\"opened_indexes\":");
    try appendIntValue(alloc, out, stats.opened_indexes);
    try out.appendSlice(alloc, ",\"db_open_ns\":");
    try appendIntValue(alloc, out, stats.db_open_ns);
    try out.appendSlice(alloc, ",\"load_indexes_ns\":");
    try appendIntValue(alloc, out, stats.load_indexes_ns);
    try out.appendSlice(alloc, ",\"lsm_open_stores\":");
    try appendIntValue(alloc, out, stats.lsm_open_stores);
    try out.appendSlice(alloc, ",\"lsm_open_completed\":");
    try appendIntValue(alloc, out, stats.lsm_open_completed);
    try out.appendSlice(alloc, ",\"lsm_open_failed\":");
    try appendIntValue(alloc, out, stats.lsm_open_failed);
    try out.appendSlice(alloc, ",\"lsm_open_total_ns\":");
    try appendIntValue(alloc, out, stats.lsm_open_total_ns);
    try out.appendSlice(alloc, ",\"lsm_open_initializing_storage_ns\":");
    try appendIntValue(alloc, out, stats.lsm_open_initializing_storage_ns);
    try out.appendSlice(alloc, ",\"lsm_open_recovered_temp_cleanup_ns\":");
    try appendIntValue(alloc, out, stats.lsm_open_recovered_temp_cleanup_ns);
    try out.appendSlice(alloc, ",\"lsm_open_manifest_ns\":");
    try appendIntValue(alloc, out, stats.lsm_open_manifest_ns);
    try out.appendSlice(alloc, ",\"lsm_open_ensuring_dirs_ns\":");
    try appendIntValue(alloc, out, stats.lsm_open_ensuring_dirs_ns);
    try out.appendSlice(alloc, ",\"lsm_open_wal_replay_ns\":");
    try appendIntValue(alloc, out, stats.lsm_open_wal_replay_ns);
    try out.appendSlice(alloc, ",\"lsm_open_mounting_runs_ns\":");
    try appendIntValue(alloc, out, stats.lsm_open_mounting_runs_ns);
    try out.appendSlice(alloc, ",\"lsm_open_loaded_runs\":");
    try appendIntValue(alloc, out, stats.lsm_open_loaded_runs);
    try out.appendSlice(alloc, ",\"lsm_open_obsolete_paths\":");
    try appendIntValue(alloc, out, stats.lsm_open_obsolete_paths);
    try out.appendSlice(alloc, ",\"lsm_open_mutable_entries_after_replay\":");
    try appendIntValue(alloc, out, stats.lsm_open_mutable_entries_after_replay);
    try out.appendSlice(alloc, ",\"lsm_open_immutable_memtables_after_replay\":");
    try appendIntValue(alloc, out, stats.lsm_open_immutable_memtables_after_replay);
    try out.appendSlice(alloc, ",\"lsm_open_recovered_temp_files_deleted\":");
    try appendIntValue(alloc, out, stats.lsm_open_recovered_temp_files_deleted);
    try out.appendSlice(alloc, ",\"lsm_open_recovered_temp_bytes_deleted\":");
    try appendIntValue(alloc, out, stats.lsm_open_recovered_temp_bytes_deleted);
    try out.appendSlice(alloc, ",\"wal_replay_records\":");
    try appendIntValue(alloc, out, stats.wal_replay_records);
    try out.appendSlice(alloc, ",\"wal_replay_entries\":");
    try appendIntValue(alloc, out, stats.wal_replay_entries);
    try out.appendSlice(alloc, ",\"wal_replay_bytes\":");
    try appendIntValue(alloc, out, stats.wal_replay_bytes);
    try out.appendSlice(alloc, ",\"wal_replay_ns\":");
    try appendIntValue(alloc, out, stats.wal_replay_ns);
    try out.appendSlice(alloc, ",\"wal_replay_truncated_tail_bytes\":");
    try appendIntValue(alloc, out, stats.wal_replay_truncated_tail_bytes);
    try out.append(alloc, '}');
}

fn appendHbcCacheKindStatus(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), stats: db_mod.types.HbcCacheKindStats) !void {
    try out.append(alloc, '{');
    try out.appendSlice(alloc, "\"used_bytes\":");
    try appendIntValue(alloc, out, stats.used_bytes);
    try out.appendSlice(alloc, ",\"peak_bytes\":");
    try appendIntValue(alloc, out, stats.peak_bytes);
    try out.appendSlice(alloc, ",\"hits\":");
    try appendIntValue(alloc, out, stats.hits);
    try out.appendSlice(alloc, ",\"misses\":");
    try appendIntValue(alloc, out, stats.misses);
    try out.appendSlice(alloc, ",\"insertions\":");
    try appendIntValue(alloc, out, stats.insertions);
    try out.appendSlice(alloc, ",\"replacements\":");
    try appendIntValue(alloc, out, stats.replacements);
    try out.appendSlice(alloc, ",\"sampled_admissions\":");
    try appendIntValue(alloc, out, stats.sampled_admissions);
    try out.appendSlice(alloc, ",\"admission_skips\":");
    try appendIntValue(alloc, out, stats.admission_skips);
    try out.appendSlice(alloc, ",\"evictions\":");
    try appendIntValue(alloc, out, stats.evictions);
    try out.append(alloc, '}');
}

fn appendHbcCacheStatus(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), stats: db_mod.types.HbcCacheStats) !void {
    try out.append(alloc, '{');
    try out.appendSlice(alloc, "\"total_bytes\":");
    try appendIntValue(alloc, out, stats.total_bytes);
    try out.appendSlice(alloc, ",\"accounted_bytes\":");
    try appendIntValue(alloc, out, stats.accounted_bytes);
    try out.appendSlice(alloc, ",\"pinned_bytes\":");
    try appendIntValue(alloc, out, stats.pinned_bytes);
    try out.appendSlice(alloc, ",\"node\":");
    try appendHbcCacheKindStatus(alloc, out, stats.node);
    try out.appendSlice(alloc, ",\"quantized\":");
    try appendHbcCacheKindStatus(alloc, out, stats.quantized);
    try out.appendSlice(alloc, ",\"vector\":");
    try appendHbcCacheKindStatus(alloc, out, stats.vector);
    try out.appendSlice(alloc, ",\"metadata\":");
    try appendHbcCacheKindStatus(alloc, out, stats.metadata);
    try out.append(alloc, '}');
}

fn appendHbcPostingStatus(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), stats: db_mod.types.HbcPostingStats) !void {
    try out.append(alloc, '{');
    try out.appendSlice(alloc, "\"scanned_nodes\":");
    try appendIntValue(alloc, out, stats.scanned_nodes);
    try out.appendSlice(alloc, ",\"scanned_postings\":");
    try appendIntValue(alloc, out, stats.scanned_postings);
    try out.appendSlice(alloc, ",\"dirty_postings\":");
    try appendIntValue(alloc, out, stats.dirty_postings);
    try out.appendSlice(alloc, ",\"centroid_dirty_postings\":");
    try appendIntValue(alloc, out, stats.centroid_dirty_postings);
    try out.appendSlice(alloc, ",\"payload_dirty_postings\":");
    try appendIntValue(alloc, out, stats.payload_dirty_postings);
    try out.appendSlice(alloc, ",\"max_centroid_version_lag\":");
    try appendIntValue(alloc, out, stats.max_centroid_version_lag);
    try out.appendSlice(alloc, ",\"max_payload_version_lag\":");
    try appendIntValue(alloc, out, stats.max_payload_version_lag);
    try out.appendSlice(alloc, ",\"max_mutation_version\":");
    try appendIntValue(alloc, out, stats.max_mutation_version);
    try out.appendSlice(alloc, ",\"skipped_missing\":");
    try appendIntValue(alloc, out, stats.skipped_missing);
    try out.appendSlice(alloc, ",\"maintenance_scanned_nodes\":");
    try appendIntValue(alloc, out, stats.maintenance_scanned_nodes);
    try out.appendSlice(alloc, ",\"maintenance_scanned_postings\":");
    try appendIntValue(alloc, out, stats.maintenance_scanned_postings);
    try out.appendSlice(alloc, ",\"maintenance_dirty_postings\":");
    try appendIntValue(alloc, out, stats.maintenance_dirty_postings);
    try out.appendSlice(alloc, ",\"maintenance_repaired_postings\":");
    try appendIntValue(alloc, out, stats.maintenance_repaired_postings);
    try out.appendSlice(alloc, ",\"maintenance_centroid_refreshed\":");
    try appendIntValue(alloc, out, stats.maintenance_centroid_refreshed);
    try out.appendSlice(alloc, ",\"maintenance_payload_refreshed\":");
    try appendIntValue(alloc, out, stats.maintenance_payload_refreshed);
    try out.appendSlice(alloc, ",\"maintenance_ancestor_refresh_roots\":");
    try appendIntValue(alloc, out, stats.maintenance_ancestor_refresh_roots);
    try out.appendSlice(alloc, ",\"maintenance_split_postings\":");
    try appendIntValue(alloc, out, stats.maintenance_split_postings);
    try out.appendSlice(alloc, ",\"maintenance_merged_postings\":");
    try appendIntValue(alloc, out, stats.maintenance_merged_postings);
    try out.appendSlice(alloc, ",\"maintenance_boundary_reassigned_vectors\":");
    try appendIntValue(alloc, out, stats.maintenance_boundary_reassigned_vectors);
    try out.appendSlice(alloc, ",\"lazy_centroid_deferrals\":");
    try appendIntValue(alloc, out, stats.lazy_centroid_deferrals);
    try out.appendSlice(alloc, ",\"lazy_payload_deferrals\":");
    try appendIntValue(alloc, out, stats.lazy_payload_deferrals);
    try out.appendSlice(alloc, ",\"lazy_ancestor_deferrals\":");
    try appendIntValue(alloc, out, stats.lazy_ancestor_deferrals);
    try out.appendSlice(alloc, ",\"refresh_pending\":");
    try out.appendSlice(alloc, if (stats.refresh_pending) "true" else "false");
    try out.append(alloc, '}');
}

fn appendTextMergeStatus(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), stats: db_mod.types.TextMergeStats) !void {
    try out.append(alloc, '{');
    try out.appendSlice(alloc, "\"active_segments\":");
    try appendIntValue(alloc, out, stats.active_segments);
    try out.appendSlice(alloc, ",\"max_active_segments_per_index\":");
    try appendIntValue(alloc, out, stats.max_active_segments_per_index);
    try out.appendSlice(alloc, ",\"pending_segments\":");
    try appendIntValue(alloc, out, stats.pending_segments);
    try out.appendSlice(alloc, ",\"pending_bytes\":");
    try appendIntValue(alloc, out, stats.pending_bytes);
    try out.appendSlice(alloc, ",\"pending_heap_bytes\":");
    try appendIntValue(alloc, out, stats.pending_heap_bytes);
    try out.appendSlice(alloc, ",\"pending_mmap_bytes\":");
    try appendIntValue(alloc, out, stats.pending_mmap_bytes);
    try out.appendSlice(alloc, ",\"in_flight_merges\":");
    try appendIntValue(alloc, out, stats.in_flight_merges);
    try out.appendSlice(alloc, ",\"failed_merges\":");
    try appendIntValue(alloc, out, stats.failed_merges);
    try out.appendSlice(alloc, ",\"merge_input_segments_total\":");
    try appendIntValue(alloc, out, stats.merge_input_segments_total);
    try out.appendSlice(alloc, ",\"merge_input_bytes_total\":");
    try appendIntValue(alloc, out, stats.merge_input_bytes_total);
    try out.appendSlice(alloc, ",\"merge_output_segments_total\":");
    try appendIntValue(alloc, out, stats.merge_output_segments_total);
    try out.appendSlice(alloc, ",\"merge_output_bytes_total\":");
    try appendIntValue(alloc, out, stats.merge_output_bytes_total);
    try out.appendSlice(alloc, ",\"last_merge_input_segments\":");
    try appendIntValue(alloc, out, stats.last_merge_input_segments);
    try out.appendSlice(alloc, ",\"last_merge_input_bytes\":");
    try appendIntValue(alloc, out, stats.last_merge_input_bytes);
    try out.appendSlice(alloc, ",\"last_merge_output_segments\":");
    try appendIntValue(alloc, out, stats.last_merge_output_segments);
    try out.appendSlice(alloc, ",\"last_merge_output_bytes\":");
    try appendIntValue(alloc, out, stats.last_merge_output_bytes);
    try out.appendSlice(alloc, ",\"quarantined_merges\":");
    try appendIntValue(alloc, out, stats.quarantined_merges);
    try out.appendSlice(alloc, ",\"quarantined_segments\":");
    try appendIntValue(alloc, out, stats.quarantined_segments);
    try out.appendSlice(alloc, ",\"retry_after_ns\":");
    try appendIntValue(alloc, out, stats.retry_after_ns);
    try out.appendSlice(alloc, ",\"deferred_for_pressure\":");
    try appendIntValue(alloc, out, stats.deferred_for_pressure);
    try out.appendSlice(alloc, ",\"last_merge_error\":");
    try appendJsonString(alloc, out, stats.last_merge_error.slice());
    try out.append(alloc, '}');
}

pub fn inferIndexType(index_name: []const u8, config: std.json.Value) ?ApiIndexType {
    if (config != .object) return null;
    if (config.object.get("type")) |type_value| {
        if (type_value != .string) return null;
        if (std.mem.eql(u8, type_value.string, "full_text")) return .full_text;
        if (std.mem.eql(u8, type_value.string, "embeddings")) return .embeddings;
        if (std.mem.eql(u8, type_value.string, "graph")) return .graph;
        if (std.mem.eql(u8, type_value.string, "algebraic")) return .algebraic;
        if (std.mem.eql(u8, type_value.string, "relational")) return .relational;
        return null;
    }
    if (config.object.get("dimension") != null or
        config.object.get("sparse") != null or
        config.object.get("chunker") != null or
        config.object.get("embedder") != null or
        config.object.get("generator") != null)
    {
        return .embeddings;
    }
    if (config.object.get("edge_type_configs") != null or
        config.object.get("store_reverse_edges") != null)
    {
        return .graph;
    }
    if (std.mem.eql(u8, index_name, tables_api.default_full_text_index_name)) return .full_text;
    if (std.mem.startsWith(u8, index_name, "full_text_index_v")) return .full_text;
    if (std.mem.eql(u8, index_name, "default")) return .full_text;
    return null;
}

fn formatUnixMillisTimestampOwned(alloc: std.mem.Allocator, ms: u64) ![]u8 {
    const epoch_seconds = std.time.epoch.EpochSeconds{ .secs = ms / std.time.ms_per_s };
    const year_day = epoch_seconds.getEpochDay().calculateYearDay();
    const month_day = year_day.calculateMonthDay();
    const day_seconds = epoch_seconds.getDaySeconds();
    return std.fmt.allocPrint(alloc, "{d:0>4}-{d:0>2}-{d:0>2}T{d:0>2}:{d:0>2}:{d:0>2}Z", .{
        year_day.year,
        month_day.month.numeric(),
        month_day.day_index + 1,
        day_seconds.getHoursIntoDay(),
        day_seconds.getMinutesIntoHour(),
        day_seconds.getSecondsIntoMinute(),
    });
}

fn appendIntValue(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), value: u64) !void {
    const encoded = try std.fmt.allocPrint(alloc, "{d}", .{value});
    defer alloc.free(encoded);
    try out.appendSlice(alloc, encoded);
}

fn findIndexStatus(indexes: []const db_mod.types.DBIndexStats, index_name: []const u8) ?db_mod.types.DBIndexStats {
    for (indexes) |item| {
        if (std.mem.eql(u8, item.name, index_name)) return item;
    }
    return null;
}

fn expectCreatedObjectAllowlistCovers(
    comptime T: type,
    shape: public_index_contract.CreatedObjectShape,
) !void {
    inline for (comptime std.meta.fieldNames(T)) |reflected_name| {
        if (!public_index_contract.isAllowedCreatedObjectField(shape, reflected_name)) {
            std.debug.print("CreatedIndex response shape {s} omits generated field {s}\n", .{ @tagName(shape), reflected_name });
            return error.TestUnexpectedResult;
        }
    }
}

pub const consumer_tests = consumerTests();
fn consumerTests() type {
    if (!@import("builtin").is_test) return struct {};
    const test_owner_root = @import("antfly_source_root");
    if (@hasDecl(test_owner_root, "implementation_tests_only") and test_owner_root.implementation_tests_only) return struct {};
    const Suite = struct {
        test "full-text queryability is independent of source extraction coverage" {
            const a = std.testing.allocator;
            const metadata: runtime_status.RuntimeStatusMetadata = .{ .source = .live_writer_publish, .freshness = .fresh };
            var sources = [_]db_mod.types.IndexSourceReplayStatus{.{ .artifact_name = "pages", .published_sequence = 9, .target_sequence = 9, .producer_complete = false, .repair_summary_ready = true, .observation_count = 1 }};
            var item: db_mod.types.DBIndexStats = .{
                .name = "text",
                .kind = .full_text,
                .coverage_generation = 7,
                .coverage_config_hash = 41,
                .coverage_identity_ready = true,
                .replay_applied_sequence = 9,
                .replay_target_sequence = 9,
                .projection_checkpoint_status = "clean",
                .source_replay = &sources,
            };
            var encoded: std.ArrayListUnmanaged(u8) = .empty;
            defer encoded.deinit(a);
            // Empty and nonempty full-text snapshots are both valid. Neither
            // cardinality nor a producer's terminal failure is read admission.
            for ([_]u64{ 0, 25 }) |count| {
                item.doc_count = count;
                for ([_]bool{ false, true }) |failed| {
                    sources[0].failed = failed;
                    encoded.clearRetainingCapacity();
                    try appendSingleIndexRuntimeStatus(a, &encoded, .full_text, item, 1, .strict, false, 7, 41, .{}, null, null, null, .{}, metadata, true);
                    try ant_json.testing.expectSubsetJsonText(a, "{\"milestones\":{\"queryable\":{\"reached\":true},\"complete\":{\"reached\":false}},\"sources\":[{\"artifact\":\"pages\",\"complete\":false}]}", encoded.items);
                }
            }
            // Receipt replay and the first catalog build share the scheduler.
            // Only the resident search gate can distinguish their serving states.
            var replay = item;
            replay.backfill_active = true;
            replay.index_lifecycle_work_class = .initial_build;
            replay.source_replay = &.{};
            for ([_]bool{ false, true }) |admitted| {
                replay.serving_snapshot_ready = admitted;
                encoded.clearRetainingCapacity();
                try appendSingleIndexRuntimeStatus(a, &encoded, .full_text, replay, 1, .strict, false, 7, 41, .{}, null, null, null, .{}, metadata, true);
                try ant_json.testing.expectSubsetJsonText(a, if (admitted)
                    \\{"milestones":{"queryable":{"reached":true},"complete":{"reached":false}}}
                else
                    \\{"milestones":{"queryable":{"reached":false,"blockers":["publication"]},"complete":{"reached":false}}}
                , encoded.items);
                var left = [_]db_mod.types.DBIndexStats{replay};
                var right = [_]db_mod.types.DBIndexStats{item};
                const runtimes = [_]runtime_status.LocalTableRuntimeStatus{
                    .{ .group_id = 1, .metadata = metadata, .stats = .{ .index_count = 1, .indexes = &left } },
                    .{ .group_id = 2, .metadata = metadata, .stats = .{ .index_count = 1, .indexes = &right } },
                };
                const aggregate = aggregateIndexStatusIndexed(&runtimes, "text", &.{ 1, 2 }, 7, 41, null) orelse return error.TestUnexpectedResult;
                try std.testing.expectEqual(admitted, consumerCheckpointComplete(aggregate));

                // A serviceable shadow repair on another shard cannot
                // override an initial generation still closed here.
                right[0].index_lifecycle_work_class = .repair;
                right[0].index_repair_status = .rebuilding;
                right[0].index_repair_active_generation_serviceable = true;
                const mixed = aggregateIndexStatusIndexed(&runtimes, "text", &.{ 1, 2 }, 7, 41, null) orelse return error.TestUnexpectedResult;
                encoded.clearRetainingCapacity();
                try appendSingleIndexRuntimeStatus(a, &encoded, .full_text, mixed, 2, .strict, false, 7, 41, .{}, null, null, null, .{}, null, true);
                try ant_json.testing.expectSubsetJsonText(a, if (admitted)
                    \\{"milestones":{"queryable":{"reached":true}}}
                else
                    \\{"milestones":{"queryable":{"reached":false}}}
                , encoded.items);
            }
            // Even a failed producer supervisor cannot revoke a readable
            // full-text checkpoint. It does keep source completion failed.
            encoded.clearRetainingCapacity();
            try appendSingleIndexRuntimeStatus(a, &encoded, .full_text, item, 1, .strict, false, 7, 41, .{}, .{ .enabled = true, .worker_failed = true }, null, null, .{}, metadata, true);
            try ant_json.testing.expectSubsetJsonText(a, "{\"milestones\":{\"queryable\":{\"reached\":true},\"complete\":{\"reached\":false}}}", encoded.items);
            // Preserve the existing serving proof for a repair retaining its
            // old checkpoint while the candidate checkpoint is rebuilding.
            var repairing = item;
            repairing.index_lifecycle_work_class = .repair;
            repairing.index_repair_status = .rebuilding;
            repairing.index_repair_active_generation_serviceable = true;
            repairing.projection_checkpoint_status = "rebuilding";
            encoded.clearRetainingCapacity();
            try appendSingleIndexRuntimeStatus(a, &encoded, .full_text, repairing, 1, .strict, false, 7, 41, .{}, null, null, null, .{}, metadata, true);
            try ant_json.testing.expectSubsetJsonText(a, "{\"milestones\":{\"queryable\":{\"reached\":true},\"complete\":{\"reached\":false}}}", encoded.items);
            // New replay work changes the desired cut, not the readability of
            // the existing full-text checkpoint.
            item.replay_target_sequence = 10;
            item.replay_catch_up_required = true;
            encoded.clearRetainingCapacity();
            try appendSingleIndexRuntimeStatus(a, &encoded, .full_text, item, 1, .strict, false, 7, 41, .{}, null, null, null, .{}, metadata, true);
            try ant_json.testing.expectSubsetJsonText(a, "{\"milestones\":{\"queryable\":{\"reached\":true},\"complete\":{\"reached\":false}}}", encoded.items);
            // Serviceability does not override physical publication, stale
            // observations, a missing runtime, or a different definition.
            for (0..4) |fault| {
                var unavailable = item;
                if (fault == 0) unavailable.runtime_observation_stale = true;
                if (fault == 1) unavailable.coverage_generation = 6;
                if (fault == 2) unavailable.projection_checkpoint_status = "rebuilding";
                encoded.clearRetainingCapacity();
                try appendSingleIndexRuntimeStatus(a, &encoded, .full_text, unavailable, 1, .strict, false, 7, 41, .{}, null, null, null, .{}, metadata, fault != 3);
                try ant_json.testing.expectSubsetJsonText(a, "{\"milestones\":{\"queryable\":{\"reached\":false},\"complete\":{\"reached\":false}}}", encoded.items);
            }
        }

        test "public media pass admits named outputs from model chunks (#1210)" {
            const a = std.testing.allocator;
            const recipe =
                \\{"enrichments":[{"name":"windows","kind":"chunk","field":"recording","chunker":{"provider":"antfly","embedding":{"model":"model","dimensions":2},"outputs":{"boundary_model":"embedding","targets":[{"name":"embedding","kind":"embedding","model":"model","dimensions":2},{"name":"speech","kind":"transcribe","model":"whisper"}]}}},{"name":"transcript","kind":"asset","source_artifact_name":"windows","producer":{"type":"media_output","config":{"output_name":"speech"}}},{"name":"transcript_chunks","kind":"chunk","field":"text","source_artifact_name":"transcript","chunk_size":512},{"name":"media_vectors","kind":"embedding","source_artifact_name":"windows","expected_dims":2}]}
            ;
            const body = try std.fmt.allocPrint(a, "{{\"type\":\"full_text\",\"field\":\"body\",{s}", .{recipe[1..]});
            defer a.free(body);
            const normalized = try parseCreateIndexRequest(a, body);
            defer a.free(normalized);
            try validateArtifactEnrichmentsForIndexRequestJson(a, normalized);
            try validateArtifactEnrichmentsForTableIndexesJson(a, normalized);
            try validateArtifactEnrichmentsForTableIndexesJson(a, recipe);
            const configs = try collectArtifactEnrichmentsFromTableIndexesJson(a, recipe);
            defer db_mod.types.freeEnrichmentConfigs(a, configs);
            try sortArtifactEnrichmentsByDependency(a, configs);
            try std.testing.expectEqualStrings("windows", configs[0].name);
            try std.testing.expectEqualStrings("transcript", configs[1].name);
            try std.testing.expectEqualStrings("transcript_chunks", configs[2].name);
            try std.testing.expectEqualStrings("media_vectors", configs[3].name);
            // A model output is also a valid root for ordinary asset chains.
            var chained = [_]db_mod.types.EnrichmentConfig{ configs[0], configs[1], .{ .name = "transcript_copy", .kind = .asset, .source_artifact_name = "transcript", .producer_json = "{\"type\":\"copy\"}" } };
            try validateArtifactEnrichmentConfigs(a, &chained);
            try sortArtifactEnrichmentsByDependency(a, &chained);
            try std.testing.expectEqualStrings("transcript_copy", chained[2].name);

            const Sort = struct {
                fn qualify(allocator: std.mem.Allocator) !void {
                    var entries = [_]db_mod.types.EnrichmentConfig{
                        .{ .name = "result", .kind = .asset, .source_artifact_name = "chunks" },
                        .{ .name = "chunks", .kind = .chunk, .field = "body", .chunk_size = 10 },
                    };
                    try sortArtifactEnrichmentsByDependency(allocator, &entries);
                    try std.testing.expectEqualStrings("chunks", entries[0].name);
                }
            };
            try std.testing.checkAllAllocationFailures(a, Sort.qualify, .{});
            var cyclic = [_]db_mod.types.EnrichmentConfig{
                .{ .name = "a", .kind = .asset, .source_artifact_name = "b" },
                .{ .name = "b", .kind = .chunk, .source_artifact_name = "a", .chunk_size = 10 },
            };
            try std.testing.expectError(error.InvalidEnrichmentConfig, sortArtifactEnrichmentsByDependency(a, &cyclic));

            for (configs) |*config| if (config.kind == .asset) {
                const original = config.producer_json;
                config.producer_json = @constCast("{\"type\":\"media_output\",\"config\":{\"output_name\":\"missing\"}}");
                defer config.producer_json = original;
                try std.testing.expectError(error.InvalidEnrichmentConfig, validateArtifactEnrichmentConfigs(a, configs));
            };
        }

        test "artifact source admission recognizes canonical and v0.2 request forms" {
            const alloc = std.testing.allocator;
            try std.testing.expect(try indexConfigUsesArtifactSources(alloc, "{\"type\":\"full_text\",\"sources\":[{\"artifact\":\"chunks\"}]}"));
            try std.testing.expect(try indexConfigUsesArtifactSources(alloc, "{\"type\":\"full_text\",\"artifact_name\":\"chunks\"}"));
            try std.testing.expect(try indexConfigUsesArtifactSources(alloc, "{\"type\":\"embeddings\",\"embedding_name\":\"chunk_vectors\"}"));
            try std.testing.expect(try indexConfigUsesArtifactSources(alloc, "{\"type\":\"graph\",\"source\":{\"artifact\":\"relations\"}}"));
            try std.testing.expect(!try indexConfigUsesArtifactSources(alloc, "{\"type\":\"full_text\",\"field\":\"body\"}"));
            try std.testing.expect(!try indexConfigUsesArtifactSources(alloc, "{\"type\":\"embeddings\",\"field\":\"body\"}"));
            try std.testing.expect(!try indexConfigUsesArtifactSources(alloc, "{\"type\":\"graph\",\"edge_types\":[]}"));
            try std.testing.expect(try indexesConfigUsesArtifactSources(
                alloc,
                "{\"default\":{\"type\":\"full_text\"},\"vectors\":{\"type\":\"embeddings\",\"sources\":[{\"artifact\":\"chunk_vectors\"}]}}",
            ));
            try std.testing.expect(!try indexesConfigUsesArtifactSources(
                alloc,
                "{\"default\":{\"type\":\"full_text\"},\"vectors\":{\"type\":\"embeddings\",\"field\":\"body\"}}",
            ));
        }

        test "derived coverage embedding activity aggregation is order independent and phase authoritative" {
            const retrying = db_mod.types.EmbeddingActivityStats{
                .epoch = 11,
                .chunks_created = 3,
                .reported_phase = .waiting_retry,
                .last_progress_at_ms = 100,
            };
            const embedding = db_mod.types.EmbeddingActivityStats{
                .epoch = 12,
                .embedding_batches_completed = 2,
                .embeddings_computed = 8,
                .active_batch_size = 4,
                .last_progress_at_ms = 200,
            };
            var forward = AggregatedEmbeddingActivity{};
            forward.merge(7, retrying);
            forward.merge(8, embedding);
            var reverse = AggregatedEmbeddingActivity{};
            reverse.merge(8, embedding);
            reverse.merge(7, retrying);

            try std.testing.expectEqual(db_mod.types.EmbeddingActivityPhase.waiting_retry, forward.effectivePhase());
            try std.testing.expectEqual(forward.effectivePhase(), reverse.effectivePhase());
            try std.testing.expectEqual(forward.epoch, reverse.epoch);
            try std.testing.expectEqual(@as(u64, 3), forward.chunks_created);
            try std.testing.expectEqual(@as(u64, 2), forward.embedding_batches_completed);
            try std.testing.expectEqual(@as(u64, 8), forward.embeddings_computed);
            try std.testing.expectEqual(@as(u64, 4), forward.active_batch_size);
            try std.testing.expectEqual(@as(u64, 200), forward.last_progress_at_ms);
        }

        test "index repair aggregation exposes a waiting shard over rebuilding shards" {
            try std.testing.expect(repairStateRank("waiting") > repairStateRank("rebuilding"));
            try std.testing.expect(repairStateRank("failed") > repairStateRank("waiting"));
        }

        test "source replay aggregation preserves identity across shards" {
            var aggregate: AggregatedIndexStatus = .{};
            accumulateSourceReplayStatus(&aggregate, .{ .artifact_name = "document_vectors", .published_sequence = 8, .target_sequence = 8 });
            accumulateSourceReplayStatus(&aggregate, .{ .artifact_name = "chunk_vectors", .published_sequence = 8, .target_sequence = 13 });
            accumulateSourceReplayStatus(&aggregate, .{ .artifact_name = "document_vectors", .published_sequence = 5, .target_sequence = 5 });
            accumulateSourceReplayStatus(&aggregate, .{ .artifact_name = "chunk_vectors", .published_sequence = 5, .target_sequence = 9 });
            try std.testing.expectEqual(@as(usize, 2), aggregate.source_replay_count);
            try std.testing.expectEqual(@as(u64, 13), aggregate.source_replay[0].published_sequence);
            try std.testing.expectEqual(@as(u64, 13), aggregate.source_replay[0].target_sequence);
            try std.testing.expectEqual(@as(u64, 13), aggregate.source_replay[1].published_sequence);
            try std.testing.expectEqual(@as(u64, 22), aggregate.source_replay[1].target_sequence);
        }

        test "readiness observation completion requires convergence and full topology" {
            const authority = IndexObservationAuthority{
                .runtime_present = true,
                .incarnation_current = true,
                .facts_authoritative = true,
                .freshness_authoritative = true,
                .readiness_authoritative = true,
                .convergence_authoritative = true,
                .coverage_authoritative = true,
            };
            const partial = AggregatedIndexStatus{
                .expected_group_count = 2,
                .fresh_group_count = 1,
            };
            try std.testing.expect(!indexReadinessObservation(partial, authority, 42).completionFencesClear());

            var unconverged = authority;
            unconverged.convergence_authoritative = false;
            const complete_topology = AggregatedIndexStatus{
                .expected_group_count = 2,
                .fresh_group_count = 2,
            };
            try std.testing.expect(!indexReadinessObservation(complete_topology, unconverged, 42).completionFencesClear());
            try std.testing.expect(indexReadinessObservation(complete_topology, authority, 42).completionFencesClear());
        }

        test "readiness evaluation cannot complete while convergence work remains" {
            var completion_fences = IndexCompletionFences{
                .observation = .{
                    .expected_source_observations = 1,
                    .observation_available = true,
                    .observation_fresh = true,
                    .target_observation_complete = false,
                    .topology_complete = true,
                    .incarnation_current = true,
                    .sources_complete = true,
                },
                .backfill_active = true,
                .repair_blocks_complete = false,
                .replay_catch_up_required = false,
                .catch_up_active = false,
                .publication_pending = true,
                .coverage_pending = true,
            };
            const partial = IndexReadinessEvaluation.evaluate(.{
                .completion_fences = completion_fences,
                .failed = false,
                .serving_failed = false,
                .partial_generation_serviceable = true,
                .stale_generation_serviceable = true,
            });

            try std.testing.expect(partial.completion_blocked);
            try std.testing.expect(partial.pending);
            try std.testing.expect(partial.queryable_partial);
            try std.testing.expect(partial.queryable);
            try std.testing.expect(!partial.complete);
            try std.testing.expectEqual(IndexReadinessState.queryable_partial, partial.state);

            completion_fences.observation.target_observation_complete = true;
            completion_fences.backfill_active = false;
            completion_fences.publication_pending = false;
            completion_fences.coverage_pending = false;
            const ready = IndexReadinessEvaluation.evaluate(.{
                .completion_fences = completion_fences,
                .failed = false,
                .serving_failed = false,
                .partial_generation_serviceable = true,
                .stale_generation_serviceable = true,
            });

            try std.testing.expect(!ready.completion_blocked);
            try std.testing.expect(!ready.pending);
            try std.testing.expect(!ready.queryable_partial);
            try std.testing.expect(ready.queryable);
            try std.testing.expect(ready.complete);
            try std.testing.expectEqual(IndexReadinessState.ready, ready.state);
        }

        test "readiness completion fences include every observation dimension" {
            const clear = IndexReadinessObservation{
                .expected_source_observations = 1,
                .observation_available = true,
                .observation_fresh = true,
                .target_observation_complete = true,
                .topology_complete = true,
                .incarnation_current = true,
                .sources_complete = true,
            };
            var stale = clear;
            stale.observation_fresh = false;
            var unconverged = clear;
            unconverged.target_observation_complete = false;
            var partial_topology = clear;
            partial_topology.topology_complete = false;
            var stale_incarnation = clear;
            stale_incarnation.incarnation_current = false;
            var incomplete_sources = clear;
            incomplete_sources.sources_complete = false;

            for ([_]IndexReadinessObservation{ stale, unconverged, partial_topology, stale_incarnation, incomplete_sources }) |observation| {
                const evaluation = IndexReadinessEvaluation.evaluate(.{
                    .completion_fences = .{
                        .observation = observation,
                        .backfill_active = false,
                        .repair_blocks_complete = false,
                        .replay_catch_up_required = false,
                        .catch_up_active = false,
                        .publication_pending = false,
                        .coverage_pending = false,
                    },
                    .failed = false,
                    .serving_failed = false,
                    .partial_generation_serviceable = false,
                    .stale_generation_serviceable = false,
                });

                try std.testing.expect(evaluation.completion_blocked);
                try std.testing.expect(evaluation.pending);
                try std.testing.expect(!evaluation.queryable_partial);
                try std.testing.expect(!evaluation.queryable);
                try std.testing.expect(!evaluation.complete);
                try std.testing.expectEqual(IndexReadinessState.pending, evaluation.state);
            }
        }

        test "derived coverage evaluation is policy exact and observation gated" {
            const strict = evaluateCoverage(.strict, 3, 1, 1, 1, true, true);
            try std.testing.expectEqual(@as(u64, 1), strict.covered);
            try std.testing.expectEqual(@as(u64, 3), strict.settled);
            try std.testing.expectEqual(@as(?u64, 2), strict.uncovered);
            try std.testing.expectEqual(@as(?u64, 0), strict.pending);
            try std.testing.expect(!strict.complete);
            try std.testing.expect(strict.degraded);

            const partial = evaluateCoverage(.partial, 3, 1, 2, 0, true, true);
            try std.testing.expectEqual(@as(u64, 3), partial.covered);
            try std.testing.expect(partial.complete);
            try std.testing.expect(partial.healthy);

            const replay_pending = evaluateCoverage(.partial, 3, 1, 2, 0, true, false);
            try std.testing.expect(!replay_pending.complete);
            try std.testing.expect(!replay_pending.healthy);

            const best_effort = evaluateCoverage(.best_effort, 3, 1, 1, 1, true, true);
            try std.testing.expect(best_effort.complete);
            try std.testing.expect(!best_effort.healthy);
            try std.testing.expect(best_effort.degraded);

            const incomplete_observation = evaluateCoverage(.partial, 3, 1, 2, 0, false, true);
            try std.testing.expectEqual(@as(?u64, null), incomplete_observation.pending);
            try std.testing.expect(!incomplete_observation.complete);
            try std.testing.expect(!incomplete_observation.healthy);

            const excess_outcomes = evaluateCoverage(.partial, 2, 2, 1, 0, true, true);
            try std.testing.expectEqual(@as(u64, 3), excess_outcomes.covered);
            try std.testing.expectEqual(@as(?u64, null), excess_outcomes.pending);
            try std.testing.expect(!excess_outcomes.counters_valid);
            try std.testing.expect(!excess_outcomes.complete);

            const external_partial = evaluateCoverage(.external, 3, 1, 0, 0, true, true);
            try std.testing.expectEqual(@as(u64, 1), external_partial.covered);
            try std.testing.expectEqual(@as(?u64, 2), external_partial.pending);
            try std.testing.expect(!external_partial.complete);

            const external_complete = evaluateCoverage(.external, 3, 3, 0, 0, true, true);
            try std.testing.expect(external_complete.complete);
            try std.testing.expect(external_complete.healthy);
        }

        test "settled terminal enrichment debt is degraded rather than rebuilding" {
            const item = AggregatedIndexStatus{
                .coverage_produced_count = 2,
                .coverage_terminal_failed_count = 1,
                .coverage_generation = 42,
                .coverage_config_hash = 99,
                .coverage_identity_ready = true,
                .coverage_summary_ready = true,
                .backfill_active = true,
                .replay_applied_sequence = 5,
                .replay_target_sequence = 5,
            };
            const view = embeddingsRuntimeView(item, 3, .strict, false, 42, 99, .{
                .enabled = true,
                .applied_sequence = 5,
                .target_sequence = 5,
            }, true);
            try std.testing.expect(!view.backfill_active);
            try std.testing.expectEqual(@as(f64, 1.0), view.backfill_progress);
            // Both owners are settled, but generated artifact commits have
            // advanced the index beyond the source-only producer watermark.
            const separate_ledgers = embeddingsRuntimeView(item, 3, .strict, false, 42, 99, .{
                .enabled = true,
                .applied_sequence = 1,
                .target_sequence = 1,
            }, true);
            try std.testing.expect(!separate_ledgers.backfill_active);
            try std.testing.expectEqual(@as(u64, 5), separate_ledgers.replay_applied_sequence);
            try std.testing.expectEqual(@as(u64, 5), separate_ledgers.replay_target_sequence);
            const pending_producer = embeddingsRuntimeView(item, 3, .strict, false, 42, 99, .{
                .enabled = true,
                .applied_sequence = 1,
                .target_sequence = 2,
            }, true);
            try std.testing.expect(pending_producer.backfill_active);
        }

        test "derived coverage source totals ignore derived index fan out" {
            var indexes = [_]db_mod.types.DBIndexStats{
                .{
                    .name = "visual",
                    .kind = .dense_vector,
                    .coverage_generation = 42,
                    .coverage_config_hash = 99,
                    .coverage_identity_ready = true,
                    .coverage_summary_ready = true,
                    .coverage_produced_count = 2,
                },
                .{
                    .name = "relationships",
                    .kind = .graph,
                    .doc_count = 50,
                    .node_count = 50,
                },
            };
            const runtimes = [_]runtime_status.LocalTableRuntimeStatus{.{
                .group_id = 1,
                .metadata = .{ .source = .live_writer_publish, .freshness = .fresh },
                .stats = .{
                    .source_doc_count = 2,
                    .doc_count = 50,
                    .index_count = indexes.len,
                    .indexes = indexes[0..],
                },
            }};

            const aggregate = aggregateIndexStatusIndexed(&runtimes, "visual", &.{1}, 42, 99, null) orelse
                return error.TestUnexpectedResult;
            try std.testing.expectEqual(@as(u64, 2), aggregate.table_doc_count);
            try std.testing.expectEqual(@as(u64, 2), aggregate.coverage_produced_count);
            try std.testing.expect(!aggregateRuntimeCoverageIncomplete(aggregate, 42, 99));

            const view = embeddingsRuntimeView(aggregate, aggregate.table_doc_count, .partial, false, 42, 99, null, true);
            try std.testing.expect(!view.backfill_active);
            try std.testing.expectEqual(@as(f64, 1.0), view.backfill_progress);
        }

        test "dense native storage status aggregates conservatively and is public" {
            var indexes_a = [_]db_mod.types.DBIndexStats{.{
                .name = "visual",
                .kind = .dense_vector,
                .dense_native_storage_phase = .native_authoritative,
                .dense_posting_frontier = .{ .durable = 8, .applied = 8, .searchable = 8, .consolidated = 5, .layout = .{ .segments = 3, .overlay_depth = 1, .debt_leaves = 7, .debt_chunks = 23, .debt_runs = 25, .checkpoint_generation = 19, .scan_verified = false } },
            }};
            var indexes_b = [_]db_mod.types.DBIndexStats{.{
                .name = "visual",
                .kind = .dense_vector,
                .dense_native_storage_phase = .native_building,
            }};
            const runtimes = [_]runtime_status.LocalTableRuntimeStatus{
                .{ .group_id = 1, .metadata = .{ .source = .remote_store, .freshness = .fresh }, .stats = .{ .index_count = 1, .indexes = indexes_a[0..] } },
                .{ .group_id = 2, .metadata = .{ .source = .remote_store, .freshness = .fresh }, .stats = .{ .index_count = 1, .indexes = indexes_b[0..] } },
            };

            const single = aggregateIndexStatus(runtimes[0..1], "visual", &.{1}, 0) orelse return error.TestUnexpectedResult;
            try std.testing.expectEqual(5, single.dense_posting_frontier.?.consolidated.?);
            const aggregate = aggregateIndexStatus(&runtimes, "visual", &.{ 1, 2 }, 0) orelse
                return error.TestUnexpectedResult;
            try std.testing.expectEqual(
                db_mod.types.DenseNativeStoragePhase.native_building,
                aggregate.dense_native_storage_phase,
            );
            try std.testing.expect(aggregate.dense_posting_frontier == null);
            const missing_shard = aggregateIndexStatus(&runtimes, "visual", &.{ 1, 2, 3 }, 0) orelse
                return error.TestUnexpectedResult;
            try std.testing.expectEqual(
                db_mod.types.DenseNativeStoragePhase.legacy,
                missing_shard.dense_native_storage_phase,
            );

            var encoded = std.ArrayListUnmanaged(u8).empty;
            defer encoded.deinit(std.testing.allocator);
            try appendSingleIndexRuntimeStatus(
                std.testing.allocator,
                &encoded,
                .embeddings,
                single,
                0,
                .external,
                false,
                0,
                0,
                .{},
                null,
                null,
                null,
                .{},
                null,
                true,
            );
            try std.testing.expect(std.mem.indexOf(u8, encoded.items, "\"debt_chunks\":23") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded.items, "\"checkpoint_generation\":19,\"scan_verified\":false}") != null);
            encoded.clearRetainingCapacity();
            try appendSingleIndexRuntimeStatus(
                std.testing.allocator,
                &encoded,
                .embeddings,
                aggregate,
                0,
                .external,
                false,
                0,
                0,
                .{},
                null,
                null,
                null,
                .{},
                null,
                true,
            );
            try std.testing.expect(std.mem.indexOf(u8, encoded.items, "\"dense_posting_frontier\"") == null);
            try std.testing.expect(std.mem.indexOf(
                u8,
                encoded.items,
                "\"dense_native_storage_phase\":\"native_building\"",
            ) != null);
        }

        test "dense publication target requires every expected shard observation" {
            var indexes = [_]db_mod.types.DBIndexStats{.{
                .name = "visual",
                .kind = .dense_vector,
                .doc_count = 5,
                .node_count = 1,
                .root_node = 1,
                .serving_snapshot_ready = true,
                .publication_target_count = 5,
                .publication_target_ready = true,
                .coverage_generation = 42,
                .coverage_config_hash = 99,
                .coverage_identity_ready = true,
                .coverage_summary_ready = true,
                .coverage_produced_count = 5,
            }};
            const runtimes = [_]runtime_status.LocalTableRuntimeStatus{.{
                .group_id = 1,
                .metadata = .{ .source = .live_writer_publish, .freshness = .fresh },
                .stats = .{
                    .source_doc_count = 5,
                    .index_count = indexes.len,
                    .indexes = indexes[0..],
                },
            }};

            const aggregate = aggregateIndexStatusIndexed(&runtimes, "visual", &.{ 1, 2 }, 42, 99, null) orelse
                return error.TestUnexpectedResult;
            try std.testing.expectEqual(@as(u64, 2), aggregate.expected_group_count);
            try std.testing.expectEqual(@as(u64, 1), aggregate.publication_target_observation_count);
            try std.testing.expectEqual(@as(u64, 5), aggregate.publication_target_count);
            try std.testing.expect(!aggregate.publication_target_ready);
            try std.testing.expect(!embeddingsArtifactPublishComplete(aggregate, false, aggregate.coverage_produced_count));
        }

        test "derived coverage aggregation rejects mixed config observations" {
            var indexes_a = [_]db_mod.types.DBIndexStats{.{
                .name = "visual",
                .kind = .dense_vector,
                .load_error = "IncompleteBulkPublish",
                .coverage_produced_count = 1,
                .coverage_config_hash = 41,
            }};
            var indexes_b = [_]db_mod.types.DBIndexStats{.{
                .name = "visual",
                .kind = .dense_vector,
                .coverage_produced_count = 99,
                .coverage_config_hash = 42,
            }};
            const runtimes = [_]runtime_status.LocalTableRuntimeStatus{
                .{ .group_id = 1, .metadata = .{ .source = .remote_store, .freshness = .fresh }, .stats = .{ .source_doc_count = 1, .index_count = 1, .indexes = indexes_a[0..] } },
                .{ .group_id = 2, .metadata = .{ .source = .remote_store, .freshness = .fresh }, .stats = .{ .source_doc_count = 1, .index_count = 1, .indexes = indexes_b[0..] } },
            };

            const aggregate = aggregateIndexStatus(&runtimes, "visual", &.{ 1, 2 }, 41) orelse return error.TestUnexpectedResult;
            try std.testing.expectEqual(@as(u64, 2), aggregate.table_doc_count);
            try std.testing.expectEqual(@as(u64, 1), aggregate.coverage_produced_count);
            try std.testing.expectEqual(@as(u64, 1), aggregate.coverage_config_mismatch_count);
            try std.testing.expect(aggregate.load_error_matches_desired_incarnation);
            try std.testing.expect(aggregateRuntimeCoverageIncomplete(aggregate, 0, 41));

            var aggregate_status = std.ArrayListUnmanaged(u8).empty;
            defer aggregate_status.deinit(std.testing.allocator);
            try appendSingleIndexRuntimeStatus(
                std.testing.allocator,
                &aggregate_status,
                .embeddings,
                aggregate,
                aggregate.table_doc_count,
                .partial,
                false,
                0,
                41,
                aggregate.async_indexing,
                aggregate.enrichment,
                aggregate.resolution,
                aggregate.promotion,
                aggregate.resolver_replay,
                null,
                aggregate.runtime_present,
            );
            try ant_json.testing.expectSubsetJsonText(std.testing.allocator, "{\"readiness_state\":\"failed\"}", aggregate_status.items);

            var reasons = std.ArrayListUnmanaged(u8).empty;
            defer reasons.deinit(std.testing.allocator);
            try appendCoverageIncompleteReasons(std.testing.allocator, &reasons, aggregate, 0, 41, true, null, 2);
            try std.testing.expectEqualStrings("[\"config_mismatch\"]", reasons.items);

            var missing_status = std.ArrayListUnmanaged(u8).empty;
            defer missing_status.deinit(std.testing.allocator);
            try appendSingleIndexRuntimeStatus(
                std.testing.allocator,
                &missing_status,
                .embeddings,
                missingAggregateIndexStatus(1),
                0,
                .partial,
                false,
                0,
                41,
                .{},
                null,
                null,
                null,
                .{},
                null,
                false,
            );
            try std.testing.expect(std.mem.indexOf(u8, missing_status.items, "\"observation_incomplete_reasons\":[\"runtime_unavailable\",\"missing_group\"]") != null);
            try std.testing.expect(std.mem.indexOf(u8, missing_status.items, "\"pending\":null") != null);
        }

        test "rebuild quarantine remains an explicit failed public index status" {
            const item = db_mod.types.DBIndexStats{
                .name = "search_idx",
                .kind = .full_text,
                .load_error = "InvalidRebuildState",
            };
            const runtimes = [_]runtime_status.LocalTableRuntimeStatus{.{
                .group_id = 1,
                .metadata = .{ .source = .rebuild_state_quarantine, .freshness = .failed },
                .stats = .{ .index_count = 1, .indexes = @constCast((&[_]db_mod.types.DBIndexStats{item})[0..]) },
            }};
            const aggregate = aggregateIndexStatus(&runtimes, "search_idx", &.{1}, 0) orelse return error.TestUnexpectedResult;
            try std.testing.expectEqualStrings("InvalidRebuildState", aggregate.load_error.?);

            var encoded = std.ArrayListUnmanaged(u8).empty;
            defer encoded.deinit(std.testing.allocator);
            try appendSingleIndexRuntimeStatus(
                std.testing.allocator,
                &encoded,
                .full_text,
                item,
                0,
                .strict,
                false,
                0,
                0,
                .{},
                null,
                null,
                null,
                .{},
                runtimes[0].metadata,
                true,
            );
            try std.testing.expect(std.mem.indexOf(u8, encoded.items, "\"backfill_state\":\"failed\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded.items, "\"error\":\"load failed: InvalidRebuildState\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded.items, "\"runtime_source\":\"rebuild_state_quarantine\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded.items, "\"runtime_freshness\":\"failed\"") != null);
        }

        test "index status exposes compact repair state without internal diagnostics" {
            const item = db_mod.types.DBIndexStats{
                .name = "visual",
                .kind = .dense_vector,
                .load_error = "TransientCandidateOpenFailure",
                .index_repair_id = 1,
                .index_lifecycle_work_class = .repair,
                .index_repair_phase = "building",
                .index_repair_automation = "enabled",
                .index_repair_wait_reason = "none",
                .index_repair_attempts = 7,
                .index_repair_applied_sequence = 41,
                .index_repair_target_sequence = 99,
            };
            try std.testing.expectEqualStrings("rebuilding", publicIndexRepairState(item).?);

            var encoded = std.ArrayListUnmanaged(u8).empty;
            defer encoded.deinit(std.testing.allocator);
            try appendSingleIndexRuntimeStatus(
                std.testing.allocator,
                &encoded,
                .embeddings,
                item,
                0,
                .external,
                false,
                0,
                0,
                .{},
                null,
                null,
                null,
                .{},
                null,
                true,
            );
            try std.testing.expect(std.mem.indexOf(u8, encoded.items, "\"repair\":{\"state\":\"rebuilding\",\"action_required\":false,\"blocks_queryable\":true,\"blocks_complete\":true}") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded.items, "\"rebuilding\":true") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded.items, "\"backfill_state\":\"running\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded.items, "load failed") == null);
            try std.testing.expect(std.mem.indexOf(u8, encoded.items, "index_repair_id") == null);
            try std.testing.expect(std.mem.indexOf(u8, encoded.items, "index_repair_phase") == null);

            var paused = item;
            paused.index_repair_automation = "paused";
            try std.testing.expectEqualStrings("paused", publicIndexRepairState(paused).?);

            var failed = item;
            failed.index_repair_phase = "terminal";
            failed.index_repair_status = .failed;
            failed.index_repair_action_required = true;
            failed.index_repair_last_error = "activation_manifest_missing";
            failed.load_error = "InvalidIndexConfig";
            failed.coverage_generation = 42;
            failed.coverage_config_hash = 99;
            failed.coverage_identity_ready = true;
            try std.testing.expectEqualStrings("failed", publicIndexRepairState(failed).?);

            encoded.clearRetainingCapacity();
            try appendSingleIndexRuntimeStatus(
                std.testing.allocator,
                &encoded,
                .embeddings,
                failed,
                0,
                .external,
                false,
                42,
                99,
                .{},
                null,
                null,
                null,
                .{},
                null,
                true,
            );
            try std.testing.expect(std.mem.indexOf(u8, encoded.items, "\"error\":\"load failed: InvalidIndexConfig\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded.items, "\"repair\":{\"state\":\"failed\",\"action_required\":true,\"blocks_queryable\":true,\"blocks_complete\":true,\"reason\":\"activation_manifest_missing\"}") != null);
            try ant_json.testing.expectSubsetJsonText(std.testing.allocator, "{\"readiness_state\":\"failed\"}", encoded.items);

            var corrupt = failed;
            corrupt.index_repair_id = null;
            try std.testing.expectEqualStrings("failed", publicIndexRepairState(corrupt).?);

            var waiting = item;
            waiting.index_repair_wait_reason = "backoff";
            try std.testing.expectEqualStrings("waiting", publicIndexRepairState(waiting).?);

            var admission = item;
            admission.load_error = null;
            admission.index_lifecycle_work_class = .initial_build;
            admission.index_repair_trigger = "catalog_admission";
            admission.backfill_active = true;
            try std.testing.expect(publicIndexRepairState(admission) == null);
            try std.testing.expect(!publicIndexRepairActionRequired(admission));
            try std.testing.expect(publicIndexRepairReason(admission) == null);

            encoded.clearRetainingCapacity();
            try appendSingleIndexRuntimeStatus(
                std.testing.allocator,
                &encoded,
                .embeddings,
                admission,
                1,
                .external,
                false,
                0,
                0,
                .{},
                null,
                null,
                null,
                .{},
                null,
                true,
            );
            var parsed_admission = try ant_json.parseFromSlice(ant_json.Value, std.testing.allocator, encoded.items, .{});
            defer parsed_admission.deinit();
            try std.testing.expect(parsed_admission.value.object.get("repair") == null);
            try ant_json.testing.expectSubsetJsonText(
                std.testing.allocator,
                "{\"backfill_state\":\"running\"}",
                encoded.items,
            );
        }

        test "runnable repair owns its load error without becoming a terminal aggregate failure" {
            var indexes = [_]db_mod.types.DBIndexStats{.{
                .name = "thumbnail",
                .kind = .dense_vector,
                .load_error = "TransientCandidateOpenFailure",
                .coverage_generation = 42,
                .coverage_config_hash = 99,
                .coverage_identity_ready = true,
                .coverage_summary_ready = true,
                .publication_target_ready = true,
                .index_lifecycle_work_class = .repair,
                .index_repair_status = .rebuilding,
            }};
            const runtimes = [_]runtime_status.LocalTableRuntimeStatus{.{
                .group_id = 7,
                .metadata = .{ .source = .live_writer_publish, .freshness = .fresh },
                .stats = .{ .index_count = 1, .indexes = indexes[0..] },
            }};
            const aggregate = aggregateIndexStatusIndexed(
                &runtimes,
                "thumbnail",
                &.{7},
                42,
                99,
                null,
            ) orelse return error.TestUnexpectedResult;
            try std.testing.expectEqual(@as(u64, 0), aggregate.query_blocking_group_count);
            try std.testing.expectEqualStrings("rebuilding", aggregate.repair_state.?);
            try std.testing.expect(!aggregate.repair_action_required);
            try std.testing.expect(!aggregate.load_error_blocks_queryable);

            var encoded = std.ArrayListUnmanaged(u8).empty;
            defer encoded.deinit(std.testing.allocator);
            try appendSingleIndexRuntimeStatus(
                std.testing.allocator,
                &encoded,
                .embeddings,
                aggregate,
                aggregate.table_doc_count,
                .external,
                false,
                42,
                99,
                aggregate.async_indexing,
                aggregate.enrichment,
                aggregate.resolution,
                aggregate.promotion,
                aggregate.resolver_replay,
                null,
                true,
            );
            try ant_json.testing.expectSubsetJsonText(
                std.testing.allocator,
                "{\"milestones\":{\"queryable\":{\"reached\":false,\"blockers\":[\"repair\",\"publication\"]},\"complete\":{\"reached\":false,\"blockers\":[\"repair\",\"publication\"]}},\"readiness_state\":\"pending\",\"pending_reasons\":[\"repair\",\"backfill\",\"publication\"]}",
                encoded.items,
            );
        }

        test "index status aggregation preserves actionable repair diagnostics for the requested incarnation" {
            var rebuilding_indexes = [_]db_mod.types.DBIndexStats{.{
                .name = "visual",
                .kind = .dense_vector,
                .load_error = "TransientCandidateOpenFailure",
                .coverage_generation = 42,
                .coverage_config_hash = 99,
                .coverage_identity_ready = true,
                .index_lifecycle_work_class = .repair,
                .index_repair_status = .rebuilding,
                .index_repair_last_error = "candidate_retry_pending",
            }};
            var failed_indexes = [_]db_mod.types.DBIndexStats{.{
                .name = "visual",
                .kind = .dense_vector,
                .load_error = "InvalidIndexConfig",
                .coverage_generation = 42,
                .coverage_config_hash = 99,
                .coverage_identity_ready = true,
                .projection_checkpoint_status = "clean",
                .projection_checkpoint_generation = 42,
                .projection_checkpoint_config_hash = 99,
                .index_lifecycle_work_class = .repair,
                .index_repair_status = .failed,
                .index_repair_action_required = true,
                .index_repair_last_error = "activation_manifest_missing",
            }};
            const runtimes = [_]runtime_status.LocalTableRuntimeStatus{
                .{
                    .group_id = 1,
                    .metadata = .{ .source = .live_writer_publish, .freshness = .fresh },
                    .stats = .{ .index_count = 1, .indexes = rebuilding_indexes[0..] },
                },
                .{
                    .group_id = 2,
                    .metadata = .{ .source = .live_writer_publish, .freshness = .fresh },
                    .stats = .{ .index_count = 1, .indexes = failed_indexes[0..] },
                },
            };
            const aggregate = aggregateIndexStatusIndexed(&runtimes, "visual", &.{ 1, 2 }, 42, 99, null) orelse
                return error.TestUnexpectedResult;
            try std.testing.expectEqualStrings("failed", aggregate.repair_state.?);
            try std.testing.expect(aggregate.repair_action_required);
            try std.testing.expectEqualStrings("activation_manifest_missing", aggregate.repair_reason.?);
            try std.testing.expectEqualStrings("InvalidIndexConfig", aggregate.load_error.?);
            try std.testing.expect(aggregate.load_error_matches_desired_incarnation);
            try std.testing.expect(aggregate.load_error_action_required);

            var encoded = std.ArrayListUnmanaged(u8).empty;
            defer encoded.deinit(std.testing.allocator);
            try appendSingleIndexRuntimeStatus(
                std.testing.allocator,
                &encoded,
                .embeddings,
                aggregate,
                aggregate.table_doc_count,
                .external,
                false,
                42,
                99,
                aggregate.async_indexing,
                aggregate.enrichment,
                aggregate.resolution,
                aggregate.promotion,
                aggregate.resolver_replay,
                null,
                true,
            );
            try std.testing.expect(std.mem.indexOf(u8, encoded.items, "\"error\":\"load failed: InvalidIndexConfig\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded.items, "\"repair\":{\"state\":\"failed\",\"action_required\":true,\"blocks_queryable\":true,\"blocks_complete\":true,\"reason\":\"activation_manifest_missing\"}") != null);
        }

        test "complete partial embeddings coverage is ready after active generation proof" {
            const item = db_mod.types.DBIndexStats{
                .name = "thumbnail",
                .kind = .dense_vector,
                .doc_count = 1,
                .node_count = 1,
                .root_node = 1,
                .serving_snapshot_ready = true,
                .coverage_produced_count = 1,
                .coverage_skipped_count = 1,
                .coverage_generation = 42,
                .coverage_config_hash = 99,
                .coverage_identity_ready = true,
                .replay_applied_sequence = 7,
                .replay_target_sequence = 11,
                .replay_catch_up_required = true,
                .catch_up_active = true,
                .catch_up_phase = .replay,
                .catch_up_applied_sequence = 7,
                .catch_up_target_sequence = 11,
                .projection_checkpoint_status = "clean",
                .projection_checkpoint_applied_sequence = 7,
                .projection_checkpoint_generation = 42,
                .projection_checkpoint_config_hash = 99,
                .backfill_active = true,
                .backfill_progress = 1.0,
                .repair_degraded = true,
                .index_lifecycle_work_class = .repair,
                .index_repair_status = .rebuilding,
                .index_repair_active_generation_serviceable = true,
            };
            var encoded = std.ArrayListUnmanaged(u8).empty;
            defer encoded.deinit(std.testing.allocator);
            try appendSingleIndexRuntimeStatus(
                std.testing.allocator,
                &encoded,
                .embeddings,
                item,
                2,
                .partial,
                false,
                42,
                99,
                .{ .dense_catch_up = .{
                    .active = true,
                    .phase = .replay,
                    .current_sequence = 7,
                    .current_target_sequence = 11,
                } },
                .{
                    .enabled = true,
                    .target_sequence = 7,
                    .applied_sequence = 7,
                    .skipped_source_count = 1,
                },
                null,
                null,
                .{},
                null,
                true,
            );
            try ant_json.testing.expectSubsetJsonText(
                std.testing.allocator,
                "{\"rebuilding\":false,\"backfill_active\":false,\"backfill_state\":\"ready\",\"coverage\":{\"policy\":\"partial\",\"complete\":true,\"healthy\":true,\"pending\":0},\"dense_replay_applied_sequence\":7,\"dense_replay_target_sequence\":7,\"replay_catch_up_required\":false}",
                encoded.items,
            );
            try std.testing.expect(std.mem.indexOf(u8, encoded.items, "\"repair\":{\"state\":\"rebuilding\",\"action_required\":false,\"blocks_queryable\":false,\"blocks_complete\":false}") != null);
        }

        test "actionable repair remains visible while retained generation stays queryable" {
            const item = db_mod.types.DBIndexStats{
                .name = "thumbnail",
                .kind = .dense_vector,
                .load_error = "CandidateManifestInvalid",
                .doc_count = 1,
                .node_count = 1,
                .root_node = 1,
                .serving_snapshot_ready = true,
                .publication_target_count = 1,
                .publication_target_ready = true,
                .coverage_generation = 42,
                .coverage_config_hash = 99,
                .coverage_identity_ready = true,
                .projection_checkpoint_status = "clean",
                .projection_checkpoint_generation = 42,
                .projection_checkpoint_config_hash = 99,
                .index_lifecycle_work_class = .repair,
                .index_repair_status = .failed,
                .index_repair_action_required = true,
                .index_repair_last_error = "activation_manifest_missing",
                .index_repair_active_generation_serviceable = true,
            };
            var encoded = std.ArrayListUnmanaged(u8).empty;
            defer encoded.deinit(std.testing.allocator);
            try appendSingleIndexRuntimeStatus(
                std.testing.allocator,
                &encoded,
                .embeddings,
                item,
                0,
                .external,
                false,
                42,
                99,
                .{},
                null,
                null,
                null,
                .{},
                null,
                true,
            );
            try std.testing.expect(std.mem.indexOf(u8, encoded.items, "\"error\":\"load failed: CandidateManifestInvalid\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded.items, "\"repair\":{\"state\":\"failed\",\"action_required\":true,\"blocks_queryable\":false,\"blocks_complete\":true,\"reason\":\"activation_manifest_missing\"}") != null);
            try ant_json.testing.expectSubsetJsonText(std.testing.allocator, "{\"readiness_state\":\"failed\",\"milestones\":{\"queryable\":{\"reached\":true},\"complete\":{\"reached\":false}}}", encoded.items);
            try std.testing.expect(std.mem.indexOf(u8, encoded.items, "\"pending_reasons\":[\"load_failure\",\"repair\"]") != null);
        }

        test "serviceable full text replacement remains queryable while rebuilding" {
            const item = db_mod.types.DBIndexStats{
                .name = "search_idx",
                .kind = .full_text,
                .doc_count = 10,
                .term_count = 40,
                .coverage_generation = 42,
                .coverage_config_hash = 99,
                .coverage_identity_ready = true,
                .backfill_active = true,
                .backfill_progress = 0.3,
                .index_lifecycle_work_class = .repair,
                .index_repair_status = .rebuilding,
                .index_repair_active_generation_serviceable = true,
            };
            var encoded = std.ArrayListUnmanaged(u8).empty;
            defer encoded.deinit(std.testing.allocator);
            try appendSingleIndexRuntimeStatus(
                std.testing.allocator,
                &encoded,
                .full_text,
                item,
                10,
                .external,
                false,
                42,
                99,
                .{},
                null,
                null,
                null,
                .{},
                null,
                true,
            );
            try std.testing.expect(std.mem.indexOf(u8, encoded.items, "\"repair\":{\"state\":\"rebuilding\",\"action_required\":false,\"blocks_queryable\":false,\"blocks_complete\":false}") != null);
            try ant_json.testing.expectSubsetJsonText(std.testing.allocator, "{\"readiness_state\":\"queryable_partial\",\"milestones\":{\"queryable\":{\"reached\":true},\"complete\":{\"reached\":false}}}", encoded.items);
            try std.testing.expect(std.mem.indexOf(u8, encoded.items, "\"pending_reasons\":[\"backfill\"]") != null);
        }

        test "progressive embeddings readiness exposes a queryable partial generation" {
            const item = db_mod.types.DBIndexStats{
                .name = "semantic_idx",
                .kind = .dense_vector,
                .doc_count = 1,
                .node_count = 1,
                .root_node = 1,
                .serving_snapshot_ready = true,
                // Publication remains independently useful when a crash loses the
                // source-outcome ledger before it records this published member.
                .coverage_produced_count = 0,
                .coverage_generation = 42,
                .coverage_config_hash = 99,
                .coverage_identity_ready = true,
                .coverage_summary_ready = true,
                .replay_applied_sequence = 7,
                .replay_target_sequence = 11,
                .replay_catch_up_required = true,
                .projection_checkpoint_status = "clean",
                .projection_checkpoint_applied_sequence = 7,
                .projection_checkpoint_generation = 42,
                .projection_checkpoint_config_hash = 99,
                .backfill_active = true,
                .backfill_progress = 0.5,
                .index_lifecycle_work_class = .repair,
                .index_repair_status = .rebuilding,
                .index_repair_active_generation_serviceable = true,
            };
            var encoded = std.ArrayListUnmanaged(u8).empty;
            defer encoded.deinit(std.testing.allocator);
            try appendSingleIndexRuntimeStatus(
                std.testing.allocator,
                &encoded,
                .embeddings,
                item,
                2,
                .strict,
                false,
                42,
                99,
                .{},
                .{
                    .enabled = true,
                    .target_sequence = 11,
                    .applied_sequence = 7,
                },
                null,
                null,
                .{},
                .{ .source = .live_writer_publish, .freshness = .fresh },
                true,
            );
            try ant_json.testing.expectSubsetJsonText(
                std.testing.allocator,
                "{\"coverage\":{\"source_total\":2,\"covered\":0,\"complete\":false},\"readiness_state\":\"queryable_partial\",\"milestones\":{\"queryable\":{\"reached\":true},\"complete\":{\"reached\":false}},\"incarnation\":\"g-000000000000002a\"}",
                encoded.items,
            );
        }

        test "missing target observation preserves serving snapshot and blocks only completion" {
            const alloc = std.testing.allocator;
            const item = db_mod.types.DBIndexStats{
                .name = "semantic_idx",
                .kind = .dense_vector,
                .doc_count = 266,
                .serving_snapshot_ready = true,
                .publication_target_count = 266,
                .publication_target_ready = true,
                .coverage_produced_count = 64,
                .coverage_generation = 42,
                .coverage_config_hash = 99,
                .coverage_identity_ready = true,
                .coverage_summary_ready = true,
                .replay_applied_sequence = 266,
                .replay_target_sequence = 266,
            };
            var encoded = std.ArrayListUnmanaged(u8).empty;
            defer encoded.deinit(alloc);
            try appendSingleIndexRuntimeStatus(
                alloc,
                &encoded,
                .embeddings,
                item,
                10_000,
                .strict,
                false,
                42,
                99,
                .{},
                null,
                null,
                null,
                .{},
                .{
                    .source = .live_writer_publish,
                    .freshness = .stale,
                    .target_observation_complete = false,
                },
                true,
            );
            try ant_json.testing.expectSubsetJsonText(
                alloc,
                "{\"incarnation\":\"g-000000000000002a\",\"searchable_vectors\":266,\"activity\":null,\"source_coverage\":{\"covered\":64,\"observation_complete\":false,\"observation_incomplete_reasons\":[\"target_observation\"]},\"milestones\":{\"queryable\":{\"reached\":true},\"complete\":{\"reached\":false,\"blockers\":[\"target_observation\",\"source_coverage\",\"publication\"]}},\"readiness_state\":\"queryable_partial\",\"pending_reasons\":[\"target_observation\",\"backfill\",\"coverage\"]}",
                encoded.items,
            );
        }

        test "empty embeddings readiness distinguishes gated installation from a published snapshot" {
            var item = db_mod.types.DBIndexStats{
                .name = "semantic_idx",
                .kind = .dense_vector,
                .coverage_generation = 42,
                .coverage_config_hash = 99,
                .coverage_identity_ready = true,
                .replay_applied_sequence = 7,
                .replay_target_sequence = 11,
                .replay_catch_up_required = true,
                .projection_checkpoint_status = "clean",
                .projection_checkpoint_applied_sequence = 7,
                .projection_checkpoint_generation = 42,
                .projection_checkpoint_config_hash = 99,
                .backfill_active = true,
                .index_lifecycle_work_class = .repair,
                .index_repair_status = .rebuilding,
                .index_repair_active_generation_serviceable = true,
            };
            var encoded = std.ArrayListUnmanaged(u8).empty;
            defer encoded.deinit(std.testing.allocator);
            try appendSingleIndexRuntimeStatus(
                std.testing.allocator,
                &encoded,
                .embeddings,
                item,
                2,
                .strict,
                false,
                42,
                99,
                .{},
                .{
                    .enabled = true,
                    .target_sequence = 11,
                    .applied_sequence = 7,
                },
                null,
                null,
                .{},
                .{ .source = .live_writer_publish, .freshness = .fresh },
                true,
            );
            try ant_json.testing.expectSubsetJsonText(
                std.testing.allocator,
                "{\"coverage\":{\"source_total\":2,\"covered\":0,\"complete\":false},\"readiness_state\":\"pending\",\"milestones\":{\"queryable\":{\"reached\":false},\"complete\":{\"reached\":false}},\"incarnation\":\"g-000000000000002a\"}",
                encoded.items,
            );

            encoded.clearRetainingCapacity();
            item.serving_snapshot_ready = true;
            try appendSingleIndexRuntimeStatus(
                std.testing.allocator,
                &encoded,
                .embeddings,
                item,
                2,
                .strict,
                false,
                42,
                99,
                .{},
                .{
                    .enabled = true,
                    .target_sequence = 11,
                    .applied_sequence = 7,
                },
                null,
                null,
                .{},
                .{ .source = .live_writer_publish, .freshness = .fresh },
                true,
            );
            try ant_json.testing.expectSubsetJsonText(
                std.testing.allocator,
                "{\"searchable_vectors\":0,\"readiness_state\":\"queryable_partial\",\"milestones\":{\"queryable\":{\"reached\":true},\"complete\":{\"reached\":false}},\"incarnation\":\"g-000000000000002a\"}",
                encoded.items,
            );
        }

        test "published embeddings snapshot remains queryable while completion checkpoint rebuilds" {
            const item = db_mod.types.DBIndexStats{
                .name = "semantic_idx",
                .kind = .dense_vector,
                // HBC exposes only its atomically published search snapshot here. The
                // projection completion checkpoint may remain rebuilding while source
                // generation continues, without revoking that last safe snapshot.
                .doc_count = 440,
                .node_count = 10,
                .root_node = 8,
                .serving_snapshot_ready = true,
                .coverage_generation = 42,
                .coverage_config_hash = 99,
                .coverage_identity_ready = true,
                .coverage_summary_ready = true,
                .replay_applied_sequence = 125,
                .replay_target_sequence = 125,
                .projection_checkpoint_status = "rebuilding",
                .projection_checkpoint_applied_sequence = 125,
                .projection_checkpoint_generation = 42,
                .projection_checkpoint_config_hash = 99,
                .backfill_active = true,
                .index_lifecycle_work_class = .repair,
                .index_repair_status = .rebuilding,
                .index_repair_active_generation_serviceable = true,
            };
            var encoded = std.ArrayListUnmanaged(u8).empty;
            defer encoded.deinit(std.testing.allocator);
            try appendSingleIndexRuntimeStatus(
                std.testing.allocator,
                &encoded,
                .embeddings,
                item,
                10_000,
                .strict,
                false,
                42,
                99,
                .{},
                .{ .enabled = true },
                null,
                null,
                .{},
                .{ .source = .live_writer_publish, .freshness = .fresh },
                true,
            );
            try ant_json.testing.expectSubsetJsonText(
                std.testing.allocator,
                "{\"searchable_vectors\":440,\"milestones\":{\"queryable\":{\"reached\":true,\"blockers\":[]},\"complete\":{\"reached\":false}},\"readiness_state\":\"queryable_partial\"}",
                encoded.items,
            );
        }

        test "stale in-place status preserves an incarnation-scoped serviceability proof" {
            var indexes = [_]db_mod.types.DBIndexStats{.{
                .name = "semantic_idx",
                .kind = .dense_vector,
                .doc_count = 2,
                .node_count = 1,
                .root_node = 1,
                .serving_snapshot_ready = true,
                .coverage_generation = 42,
                .coverage_config_hash = 99,
                .coverage_identity_ready = true,
                .projection_checkpoint_status = "clean",
                .projection_checkpoint_generation = 42,
                .projection_checkpoint_config_hash = 99,
                .publication_target_count = 2,
                .publication_target_ready = true,
                .index_lifecycle_work_class = .repair,
                .index_repair_status = .rebuilding,
                .index_repair_active_generation_serviceable = true,
            }};
            const runtimes = [_]runtime_status.LocalTableRuntimeStatus{.{
                .group_id = 7,
                .metadata = .{ .source = .startup_catch_up, .freshness = .catching_up },
                .stats = .{
                    .source_doc_count = 2,
                    .index_count = 1,
                    .indexes = indexes[0..],
                },
            }};
            const aggregate = aggregateIndexStatusIndexed(
                &runtimes,
                "semantic_idx",
                &.{7},
                42,
                99,
                null,
            ) orelse return error.TestUnexpectedResult;
            try std.testing.expect(aggregate.repair_active_generation_serviceable);
            try std.testing.expectEqual(@as(u64, 1), aggregate.repair_observation_count);

            var encoded = std.ArrayListUnmanaged(u8).empty;
            defer encoded.deinit(std.testing.allocator);
            try appendSingleIndexRuntimeStatus(
                std.testing.allocator,
                &encoded,
                .embeddings,
                aggregate,
                aggregate.table_doc_count,
                .strict,
                false,
                42,
                99,
                aggregate.async_indexing,
                aggregate.enrichment,
                aggregate.resolution,
                aggregate.promotion,
                aggregate.resolver_replay,
                null,
                true,
            );
            try ant_json.testing.expectSubsetJsonText(
                std.testing.allocator,
                "{\"readiness_state\":\"queryable_partial\",\"milestones\":{\"queryable\":{\"reached\":true},\"complete\":{\"reached\":false}},\"pending_reasons\":[\"backfill\",\"coverage\"]}",
                encoded.items,
            );
        }

        test "identity-proven embeddings stay current during sibling startup catch-up" {
            var indexes = [_]db_mod.types.DBIndexStats{.{
                .name = "semantic_idx",
                .kind = .dense_vector,
                .runtime_observation_serviceable = true,
                .serving_snapshot_ready = true,
                .doc_count = 2,
                .node_count = 1,
                .publication_target_count = 2,
                .publication_target_ready = true,
                .coverage_produced_count = 2,
                .coverage_generation = 42,
                .coverage_config_hash = 99,
                .coverage_identity_ready = true,
                .coverage_summary_ready = true,
                .projection_checkpoint_status = "clean",
                .projection_checkpoint_applied_sequence = 7,
                .projection_checkpoint_generation = 42,
                .projection_checkpoint_config_hash = 99,
            }};
            const runtimes = [_]runtime_status.LocalTableRuntimeStatus{.{
                .group_id = 7,
                .metadata = .{ .source = .startup_catch_up, .freshness = .catching_up },
                .stats = .{
                    .source_doc_count = 2,
                    .doc_count = 2,
                    .index_count = 1,
                    .indexes = indexes[0..],
                },
            }};
            const aggregate = aggregateIndexStatusIndexed(
                &runtimes,
                "semantic_idx",
                &.{7},
                42,
                99,
                null,
            ) orelse return error.TestUnexpectedResult;

            try std.testing.expectEqual(@as(u64, 1), aggregate.fresh_group_count);
            try std.testing.expectEqual(@as(u64, 0), aggregate.stale_group_count);
            try std.testing.expectEqual(@as(u64, 2), aggregate.doc_count);
            try std.testing.expectEqual(@as(u64, 2), aggregate.coverage_produced_count);

            var shard_status = std.ArrayListUnmanaged(u8).empty;
            defer shard_status.deinit(std.testing.allocator);
            try appendSingleIndexRuntimeStatus(
                std.testing.allocator,
                &shard_status,
                .embeddings,
                indexes[0],
                runtimes[0].stats.source_doc_count,
                .strict,
                false,
                42,
                99,
                runtimes[0].stats.async_indexing,
                runtimes[0].stats.enrichment,
                runtimes[0].stats.resolution,
                runtimes[0].stats.promotion,
                runtimes[0].stats.resolver_replay,
                runtimes[0].metadata,
                true,
            );
            try ant_json.testing.expectSubsetJsonText(
                std.testing.allocator,
                "{\"total_indexed\":2,\"coverage\":{\"observation_complete\":true,\"produced\":2,\"complete\":true},\"runtime_freshness\":\"catching_up\",\"readiness_state\":\"ready\",\"milestones\":{\"queryable\":{\"reached\":true},\"complete\":{\"reached\":true}}}",
                shard_status.items,
            );

            // The target-local fence always outranks the same cache-continuity proof.
            // This is the delete/recreate boundary that prevents a same-name index
            // from inheriting its predecessor's readiness.
            indexes[0].runtime_observation_stale = true;
            var fenced_shard_status = std.ArrayListUnmanaged(u8).empty;
            defer fenced_shard_status.deinit(std.testing.allocator);
            try appendSingleIndexRuntimeStatus(
                std.testing.allocator,
                &fenced_shard_status,
                .embeddings,
                indexes[0],
                runtimes[0].stats.source_doc_count,
                .strict,
                false,
                42,
                99,
                runtimes[0].stats.async_indexing,
                runtimes[0].stats.enrichment,
                runtimes[0].stats.resolution,
                runtimes[0].stats.promotion,
                runtimes[0].stats.resolver_replay,
                runtimes[0].metadata,
                true,
            );
            try ant_json.testing.expectSubsetJsonText(
                std.testing.allocator,
                "{\"total_indexed\":0,\"coverage\":{\"observation_complete\":false,\"observation_incomplete_reasons\":[\"stale_group\"]},\"readiness_state\":\"pending\",\"milestones\":{\"queryable\":{\"reached\":false},\"complete\":{\"reached\":false}}}",
                fenced_shard_status.items,
            );
        }

        test "opening embeddings observation requires explicit serviceability authority" {
            var indexes = [_]db_mod.types.DBIndexStats{.{
                .name = "semantic_idx",
                .kind = .dense_vector,
                .doc_count = 2,
                .node_count = 1,
                .coverage_produced_count = 2,
                .coverage_generation = 42,
                .coverage_config_hash = 99,
                .coverage_identity_ready = true,
                .coverage_summary_ready = true,
                .projection_checkpoint_status = "clean",
                .projection_checkpoint_applied_sequence = 7,
                .projection_checkpoint_generation = 42,
                .projection_checkpoint_config_hash = 99,
            }};
            const runtimes = [_]runtime_status.LocalTableRuntimeStatus{.{
                .group_id = 7,
                .metadata = .{ .source = .startup_catch_up, .freshness = .opening },
                .stats = .{
                    .source_doc_count = 2,
                    .doc_count = 2,
                    .index_count = 1,
                    .indexes = indexes[0..],
                },
            }};
            const aggregate = aggregateIndexStatusIndexed(
                &runtimes,
                "semantic_idx",
                &.{7},
                42,
                99,
                null,
            ) orelse return error.TestUnexpectedResult;

            try std.testing.expectEqual(@as(u64, 0), aggregate.fresh_group_count);
            try std.testing.expectEqual(@as(u64, 1), aggregate.stale_group_count);
            try std.testing.expectEqual(@as(u64, 1), aggregate.fact_group_count);
            try std.testing.expectEqual(@as(u64, 2), aggregate.doc_count);
            try std.testing.expectEqual(@as(u64, 2), aggregate.coverage_produced_count);

            indexes[0].runtime_observation_serviceable = true;
            const cached_owner = aggregateIndexStatusIndexed(
                &runtimes,
                "semantic_idx",
                &.{7},
                42,
                99,
                null,
            ) orelse return error.TestUnexpectedResult;
            try std.testing.expectEqual(@as(u64, 1), cached_owner.fresh_group_count);
            try std.testing.expectEqual(@as(u64, 2), cached_owner.doc_count);
            try std.testing.expectEqual(@as(u64, 2), cached_owner.coverage_produced_count);

            indexes[0].runtime_observation_serviceable = false;
            indexes[0].runtime_observation_targeted_sibling = true;
            const targeted_sibling = aggregateIndexStatusIndexed(
                &runtimes,
                "semantic_idx",
                &.{7},
                42,
                99,
                null,
            ) orelse return error.TestUnexpectedResult;
            try std.testing.expectEqual(@as(u64, 1), targeted_sibling.fresh_group_count);
            try std.testing.expectEqual(@as(u64, 2), targeted_sibling.doc_count);
            try std.testing.expectEqual(@as(u64, 2), targeted_sibling.coverage_produced_count);
        }

        test "cached owner observation preserves serving authority without convergence authority" {
            var indexes = [_]db_mod.types.DBIndexStats{.{
                .name = "semantic_idx",
                .kind = .dense_vector,
                .runtime_observation_serviceable = true,
                .doc_count = 2,
                .node_count = 1,
                .coverage_produced_count = 2,
                .coverage_generation = 42,
                .coverage_config_hash = 99,
                .coverage_identity_ready = true,
                .coverage_summary_ready = true,
            }};
            const runtimes = [_]runtime_status.LocalTableRuntimeStatus{.{
                .group_id = 7,
                .metadata = .{
                    .source = .cached_snapshot,
                    .freshness = .stale,
                    .target_observation_complete = false,
                },
                .stats = .{
                    .source_doc_count = 2,
                    .doc_count = 2,
                    .index_count = 1,
                    .indexes = indexes[0..],
                },
            }};
            const aggregate = aggregateIndexStatusIndexed(
                &runtimes,
                "semantic_idx",
                &.{7},
                42,
                99,
                null,
            ) orelse return error.TestUnexpectedResult;

            try std.testing.expectEqual(@as(u64, 1), aggregate.fresh_group_count);
            try std.testing.expectEqual(@as(u64, 1), aggregate.fact_group_count);
            try std.testing.expectEqual(@as(u64, 0), aggregate.stale_group_count);
            try std.testing.expectEqual(@as(u64, 2), aggregate.doc_count);
            try std.testing.expectEqual(@as(u64, 2), aggregate.coverage_produced_count);
            try std.testing.expectEqual(@as(u64, 0), aggregate.target_observation_group_count);

            // Losing the owner heartbeat removes serving/convergence freshness, not
            // the immutable facts from the exact incarnation. This is the window a
            // newly activated index occupies before its first published artifact.
            indexes[0].runtime_observation_serviceable = false;
            const retained_facts = aggregateIndexStatusIndexed(
                &runtimes,
                "semantic_idx",
                &.{7},
                42,
                99,
                null,
            ) orelse return error.TestUnexpectedResult;
            try std.testing.expectEqual(@as(u64, 0), retained_facts.fresh_group_count);
            try std.testing.expectEqual(@as(u64, 1), retained_facts.stale_group_count);
            try std.testing.expectEqual(@as(u64, 1), retained_facts.fact_group_count);
            try std.testing.expectEqual(@as(u64, 2), retained_facts.doc_count);
            try std.testing.expectEqual(@as(u64, 2), retained_facts.coverage_produced_count);
            const retained_authority = classifyIndexObservation(retained_facts, null, true, 42, 99);
            try std.testing.expect(retained_authority.facts_authoritative);
            try std.testing.expect(!retained_authority.freshness_authoritative);
            try std.testing.expect(!retained_authority.convergence_authoritative);

            indexes[0].runtime_observation_stale = true;
            const fenced = aggregateIndexStatusIndexed(
                &runtimes,
                "semantic_idx",
                &.{7},
                42,
                99,
                null,
            ) orelse return error.TestUnexpectedResult;
            try std.testing.expectEqual(@as(u64, 0), fenced.fresh_group_count);
            try std.testing.expectEqual(@as(u64, 0), fenced.fact_group_count);
            try std.testing.expectEqual(@as(u64, 1), fenced.stale_group_count);
            try std.testing.expectEqual(@as(u64, 0), fenced.doc_count);
        }

        test "index-local convergence fence does not revoke a completed sibling" {
            var indexes = [_]db_mod.types.DBIndexStats{
                .{
                    .name = "title_body",
                    .kind = .dense_vector,
                    .runtime_target_observation_complete = false,
                    .serving_snapshot_ready = true,
                    .doc_count = 5,
                    .coverage_produced_count = 5,
                    .coverage_generation = 10,
                    .coverage_config_hash = 100,
                    .coverage_identity_ready = true,
                    .coverage_summary_ready = true,
                },
                .{
                    .name = "thumbnail",
                    .kind = .dense_vector,
                    .runtime_target_observation_complete = true,
                    .serving_snapshot_ready = true,
                    .doc_count = 3,
                    .coverage_produced_count = 3,
                    .coverage_generation = 20,
                    .coverage_config_hash = 200,
                    .coverage_identity_ready = true,
                    .coverage_summary_ready = true,
                },
            };
            const runtimes = [_]runtime_status.LocalTableRuntimeStatus{.{
                .group_id = 7,
                .metadata = .{
                    .source = .live_writer_publish,
                    .freshness = .fresh,
                    .target_observation_complete = true,
                },
                .stats = .{ .source_doc_count = 5, .index_count = 2, .indexes = indexes[0..] },
            }};
            const title = aggregateIndexStatusIndexed(&runtimes, "title_body", &.{7}, 10, 100, null).?;
            const thumbnail = aggregateIndexStatusIndexed(&runtimes, "thumbnail", &.{7}, 20, 200, null).?;
            try std.testing.expectEqual(@as(u64, 0), title.target_observation_group_count);
            try std.testing.expectEqual(@as(u64, 1), thumbnail.target_observation_group_count);
            try std.testing.expectEqual(@as(u64, 3), thumbnail.doc_count);
        }

        test "target-scoped stale full text observation cannot publish old readiness" {
            var indexes = [_]db_mod.types.DBIndexStats{.{
                .name = "search_idx",
                .kind = .full_text,
                .runtime_observation_stale = true,
                .doc_count = 8,
                .term_count = 24,
                .coverage_generation = 42,
                .coverage_config_hash = 99,
                .coverage_identity_ready = true,
            }};
            const runtimes = [_]runtime_status.LocalTableRuntimeStatus{.{
                .group_id = 7,
                .metadata = .{ .source = .cached_snapshot, .freshness = .fresh },
                .stats = .{ .source_doc_count = 8, .index_count = 1, .indexes = &indexes },
            }};
            const aggregate = aggregateIndexStatusIndexed(
                &runtimes,
                "search_idx",
                &.{7},
                42,
                99,
                null,
            ) orelse return error.TestUnexpectedResult;
            try std.testing.expectEqual(@as(u64, 0), aggregate.fresh_group_count);
            try std.testing.expectEqual(@as(u64, 1), aggregate.stale_group_count);
            try std.testing.expectEqual(@as(u64, 0), aggregate.doc_count);

            var encoded = std.ArrayListUnmanaged(u8).empty;
            defer encoded.deinit(std.testing.allocator);
            try appendSingleIndexRuntimeStatus(
                std.testing.allocator,
                &encoded,
                .full_text,
                aggregate,
                aggregate.table_doc_count,
                .strict,
                false,
                42,
                99,
                aggregate.async_indexing,
                aggregate.enrichment,
                aggregate.resolution,
                aggregate.promotion,
                aggregate.resolver_replay,
                null,
                true,
            );
            try ant_json.testing.expectSubsetJsonText(
                std.testing.allocator,
                "{\"readiness_state\":\"pending\",\"milestones\":{\"queryable\":{\"reached\":false},\"complete\":{\"reached\":false}},\"pending_reasons\":[\"runtime_unavailable\",\"shard_observation_incomplete\",\"incarnation_pending\",\"backfill\",\"replay\"]}",
                encoded.items,
            );
        }

        test "targeted full text sibling remains authoritative during table catch up" {
            var indexes = [_]db_mod.types.DBIndexStats{.{
                .name = "search_idx",
                .kind = .full_text,
                .runtime_observation_serviceable = true,
                .runtime_observation_targeted_sibling = true,
                .doc_count = 8,
                .term_count = 24,
            }};
            const runtimes = [_]runtime_status.LocalTableRuntimeStatus{.{
                .group_id = 7,
                .metadata = .{ .source = .startup_catch_up, .freshness = .catching_up },
                .stats = .{ .source_doc_count = 8, .index_count = 1, .indexes = &indexes },
            }};
            const aggregate = aggregateIndexStatusIndexed(
                &runtimes,
                "search_idx",
                &.{7},
                0,
                0,
                null,
            ) orelse return error.TestUnexpectedResult;
            try std.testing.expectEqual(@as(u64, 1), aggregate.fresh_group_count);
            try std.testing.expectEqual(@as(u64, 8), aggregate.doc_count);

            indexes[0].runtime_observation_stale = true;
            const fenced = aggregateIndexStatusIndexed(
                &runtimes,
                "search_idx",
                &.{7},
                0,
                0,
                null,
            ) orelse return error.TestUnexpectedResult;
            try std.testing.expectEqual(@as(u64, 0), fenced.fresh_group_count);
            try std.testing.expectEqual(@as(u64, 0), fenced.doc_count);
        }

        test "repair-free embeddings aggregate retains live dense catch-up" {
            var indexes = [_]db_mod.types.DBIndexStats{.{
                .name = "thumbnail",
                .kind = .dense_vector,
                .doc_count = 1,
                .node_count = 1,
                .root_node = 1,
                .serving_snapshot_ready = true,
                .coverage_produced_count = 1,
                .coverage_generation = 42,
                .coverage_config_hash = 99,
                .coverage_identity_ready = true,
                .coverage_summary_ready = true,
                .replay_applied_sequence = 7,
                .replay_target_sequence = 11,
                .replay_catch_up_required = true,
                .catch_up_active = true,
                .catch_up_applied_sequence = 7,
                .catch_up_target_sequence = 11,
                .projection_checkpoint_status = "clean",
                .projection_checkpoint_applied_sequence = 7,
                .projection_checkpoint_generation = 42,
                .projection_checkpoint_config_hash = 99,
            }};
            const runtimes = [_]runtime_status.LocalTableRuntimeStatus{.{
                .group_id = 7,
                .metadata = .{ .source = .live_writer_publish, .freshness = .fresh },
                .stats = .{
                    .source_doc_count = 1,
                    .doc_count = 1,
                    .index_count = 1,
                    .indexes = indexes[0..],
                    // This index owns replay debt; the published prefix remains
                    // queryable while its later revision catches up.
                    .async_indexing = .{ .dense_catch_up = .{
                        .active = true,
                        .phase = .replay,
                        .current_sequence = 7,
                        .current_target_sequence = 11,
                    } },
                },
            }};
            const aggregate = aggregateIndexStatusIndexed(
                &runtimes,
                "thumbnail",
                &.{7},
                42,
                99,
                null,
            ) orelse return error.TestUnexpectedResult;
            try std.testing.expect(aggregate.repair_state == null);
            try std.testing.expect(!aggregate.repair_active_generation_serviceable);

            var encoded = std.ArrayListUnmanaged(u8).empty;
            defer encoded.deinit(std.testing.allocator);
            try appendSingleIndexRuntimeStatus(
                std.testing.allocator,
                &encoded,
                .embeddings,
                aggregate,
                aggregate.table_doc_count,
                .partial,
                false,
                42,
                99,
                aggregate.async_indexing,
                aggregate.enrichment,
                aggregate.resolution,
                aggregate.promotion,
                aggregate.resolver_replay,
                null,
                true,
            );
            try ant_json.testing.expectSubsetJsonText(
                std.testing.allocator,
                "{\"rebuilding\":true,\"backfill_active\":true,\"dense_replay_applied_sequence\":7,\"dense_replay_target_sequence\":11,\"replay_catch_up_required\":true,\"catch_up_phase\":\"replay\",\"readiness_state\":\"queryable_partial\",\"milestones\":{\"queryable\":{\"reached\":true},\"complete\":{\"reached\":false}}}",
                encoded.items,
            );
        }

        test "serviceable repair preserves sibling shard dense catch-up" {
            var repair_indexes = [_]db_mod.types.DBIndexStats{.{
                .name = "thumbnail",
                .kind = .dense_vector,
                .doc_count = 1,
                .node_count = 1,
                .root_node = 1,
                .serving_snapshot_ready = true,
                .coverage_produced_count = 1,
                .coverage_generation = 42,
                .coverage_config_hash = 99,
                .coverage_identity_ready = true,
                .coverage_summary_ready = true,
                .replay_applied_sequence = 2,
                .replay_target_sequence = 5,
                .replay_catch_up_required = true,
                .projection_checkpoint_status = "clean",
                .projection_checkpoint_applied_sequence = 2,
                .index_lifecycle_work_class = .repair,
                .index_repair_status = .rebuilding,
                .index_repair_active_generation_serviceable = true,
            }};
            var live_indexes = [_]db_mod.types.DBIndexStats{.{
                .name = "thumbnail",
                .kind = .dense_vector,
                .doc_count = 1,
                .node_count = 1,
                .root_node = 1,
                .serving_snapshot_ready = true,
                .coverage_produced_count = 1,
                .coverage_generation = 42,
                .coverage_config_hash = 99,
                .coverage_identity_ready = true,
                .coverage_summary_ready = true,
                .replay_applied_sequence = 7,
                .replay_target_sequence = 11,
                .replay_catch_up_required = true,
                .catch_up_active = true,
                .catch_up_applied_sequence = 7,
                .catch_up_target_sequence = 11,
            }};
            const runtimes = [_]runtime_status.LocalTableRuntimeStatus{
                .{
                    .group_id = 7,
                    .metadata = .{ .source = .live_writer_publish, .freshness = .fresh },
                    .stats = .{
                        .source_doc_count = 1,
                        .doc_count = 1,
                        .index_count = 1,
                        .indexes = repair_indexes[0..],
                        // Candidate-only worker state must stay hidden while the old
                        // generation remains serviceable.
                        .async_indexing = .{ .dense_catch_up = .{
                            .active = true,
                            .phase = .replay,
                            .current_sequence = 2,
                            .current_target_sequence = 5,
                        } },
                    },
                },
                .{
                    .group_id = 8,
                    .metadata = .{ .source = .live_writer_publish, .freshness = .fresh },
                    .stats = .{
                        .source_doc_count = 1,
                        .doc_count = 1,
                        .index_count = 1,
                        .indexes = live_indexes[0..],
                        // This shard owns explicit per-index replay debt.
                        .async_indexing = .{ .dense_catch_up = .{
                            .active = true,
                            .phase = .replay,
                            .current_sequence = 7,
                            .current_target_sequence = 11,
                        } },
                    },
                },
            };
            const aggregate = aggregateIndexStatusIndexed(
                &runtimes,
                "thumbnail",
                &.{ 7, 8 },
                42,
                99,
                null,
            ) orelse return error.TestUnexpectedResult;
            try std.testing.expectEqualStrings("rebuilding", aggregate.repair_state.?);
            try std.testing.expect(aggregate.repair_active_generation_serviceable);
            // The repair shard contributes its active-generation 2 -> 2 boundary;
            // the sibling contributes the live 7 -> 11 index ledger.
            try std.testing.expectEqual(@as(u64, 9), aggregate.replay_applied_sequence);
            try std.testing.expectEqual(@as(u64, 13), aggregate.replay_target_sequence);
            try std.testing.expect(aggregate.replay_catch_up_required);
            try std.testing.expect(aggregate.catch_up_active);

            var encoded = std.ArrayListUnmanaged(u8).empty;
            defer encoded.deinit(std.testing.allocator);
            try appendSingleIndexRuntimeStatus(
                std.testing.allocator,
                &encoded,
                .embeddings,
                aggregate,
                aggregate.table_doc_count,
                .partial,
                false,
                42,
                99,
                aggregate.async_indexing,
                aggregate.enrichment,
                aggregate.resolution,
                aggregate.promotion,
                aggregate.resolver_replay,
                null,
                true,
            );
            try ant_json.testing.expectSubsetJsonText(
                std.testing.allocator,
                "{\"rebuilding\":true,\"backfill_active\":true,\"dense_replay_applied_sequence\":9,\"dense_replay_target_sequence\":13,\"dense_publish_pending\":true,\"replay_catch_up_required\":true,\"catch_up_phase\":\"replay\"}",
                encoded.items,
            );
            try std.testing.expect(std.mem.indexOf(u8, encoded.items, "\"repair\":{\"state\":\"rebuilding\",\"action_required\":false,\"blocks_queryable\":false,\"blocks_complete\":false}") != null);
        }

        test "serviceable repair cannot mask sibling shard load failure" {
            var repair_indexes = [_]db_mod.types.DBIndexStats{.{
                .name = "thumbnail",
                .kind = .dense_vector,
                .doc_count = 1,
                .node_count = 1,
                .root_node = 1,
                .serving_snapshot_ready = true,
                .coverage_produced_count = 1,
                .coverage_generation = 42,
                .coverage_config_hash = 99,
                .coverage_identity_ready = true,
                .coverage_summary_ready = true,
                .backfill_active = true,
                .backfill_progress = 0.5,
                .index_lifecycle_work_class = .repair,
                .index_repair_status = .rebuilding,
                .index_repair_active_generation_serviceable = true,
            }};
            var failed_indexes = [_]db_mod.types.DBIndexStats{.{
                .name = "thumbnail",
                .kind = .dense_vector,
                .load_error = "CorruptMetadata",
                .coverage_generation = 42,
                .coverage_config_hash = 99,
                .coverage_identity_ready = true,
                .coverage_summary_ready = true,
            }};
            var runtimes = [_]runtime_status.LocalTableRuntimeStatus{
                .{
                    .group_id = 7,
                    .metadata = .{ .source = .live_writer_publish, .freshness = .fresh },
                    .stats = .{
                        .source_doc_count = 1,
                        .doc_count = 1,
                        .index_count = 1,
                        .indexes = repair_indexes[0..],
                        .enrichment = .{ .enabled = true },
                    },
                },
                .{
                    .group_id = 8,
                    .metadata = .{ .source = .live_writer_publish, .freshness = .fresh },
                    .stats = .{
                        .source_doc_count = 1,
                        .doc_count = 1,
                        .index_count = 1,
                        .indexes = failed_indexes[0..],
                        .enrichment = .{ .enabled = true },
                    },
                },
            };

            const load_failed = aggregateIndexStatusIndexed(
                &runtimes,
                "thumbnail",
                &.{ 7, 8 },
                42,
                99,
                null,
            ) orelse return error.TestUnexpectedResult;
            try std.testing.expect(load_failed.repair_active_generation_serviceable);
            try std.testing.expectEqual(@as(u64, 1), load_failed.query_blocking_group_count);
            try std.testing.expect(load_failed.load_error_blocks_queryable);

            var encoded = std.ArrayListUnmanaged(u8).empty;
            defer encoded.deinit(std.testing.allocator);
            try appendSingleIndexRuntimeStatus(
                std.testing.allocator,
                &encoded,
                .embeddings,
                load_failed,
                load_failed.table_doc_count,
                .partial,
                false,
                42,
                99,
                load_failed.async_indexing,
                load_failed.enrichment,
                load_failed.resolution,
                load_failed.promotion,
                load_failed.resolver_replay,
                null,
                true,
            );
            try std.testing.expect(std.mem.indexOf(u8, encoded.items, "\"error\":\"load failed: CorruptMetadata\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded.items, "\"repair\":{\"state\":\"rebuilding\",\"action_required\":false,\"blocks_queryable\":false") != null);
            try ant_json.testing.expectSubsetJsonText(std.testing.allocator, "{\"readiness_state\":\"failed\",\"milestones\":{\"queryable\":{\"reached\":false},\"complete\":{\"reached\":false}}}", encoded.items);

            failed_indexes[0].load_error = null;
            failed_indexes[0].enrichment_failed = true;
            const enrichment_failed = aggregateIndexStatusIndexed(
                &runtimes,
                "thumbnail",
                &.{ 7, 8 },
                42,
                99,
                null,
            ) orelse return error.TestUnexpectedResult;
            try std.testing.expect(enrichment_failed.repair_active_generation_serviceable);
            // An isolated source outcome is completion debt, not a shard-wide query
            // failure. The sibling can keep serving while supervised source coverage
            // continues on this shard.
            try std.testing.expectEqual(@as(u64, 0), enrichment_failed.query_blocking_group_count);
            try std.testing.expect(enrichment_failed.load_error == null);
            encoded.clearRetainingCapacity();
            try appendSingleIndexRuntimeStatus(
                std.testing.allocator,
                &encoded,
                .embeddings,
                enrichment_failed,
                enrichment_failed.table_doc_count,
                .partial,
                false,
                42,
                99,
                enrichment_failed.async_indexing,
                enrichment_failed.enrichment,
                enrichment_failed.resolution,
                enrichment_failed.promotion,
                enrichment_failed.resolver_replay,
                null,
                true,
            );
            try ant_json.testing.expectSubsetJsonText(
                std.testing.allocator,
                "{\"milestones\":{\"queryable\":{\"blockers\":[\"source_coverage\",\"publication\"],\"reached\":false},\"complete\":{\"reached\":false}},\"readiness_state\":\"pending\"}",
                encoded.items,
            );
        }

        test "derived coverage aggregation rejects stale index incarnations" {
            var indexes = [_]db_mod.types.DBIndexStats{.{
                .name = "visual",
                .kind = .dense_vector,
                .load_error = "OldIncarnationLoadFailure",
                .doc_count = 7,
                .term_count = 11,
                .node_count = 9,
                .root_node = 3,
                .coverage_produced_count = 1,
                .coverage_generation = 41,
                .coverage_config_hash = 99,
                .coverage_identity_ready = true,
                .replay_applied_sequence = 8,
                .replay_target_sequence = 8,
                .projection_checkpoint_status = "clean",
                .projection_checkpoint_applied_sequence = 8,
                .projection_checkpoint_generation = 41,
                .projection_checkpoint_config_hash = 99,
                .checkpoint_replay_tail_sequence_count = 3,
                .repair_degraded = true,
                .repair_issue_count = 5,
                .repair_summary_ready = true,
                .repair_scan_issue_count = 4,
                .hbc_cache = .{
                    .total_bytes = 1024,
                    .accounted_bytes = 768,
                    .node = .{ .used_bytes = 256, .insertions = 9 },
                },
                .hbc_posting = .{
                    .scanned_nodes = 7,
                    .dirty_postings = 2,
                    .maintenance_repaired_postings = 1,
                },
            }};
            const runtimes = [_]runtime_status.LocalTableRuntimeStatus{.{
                .group_id = 1,
                .metadata = .{ .source = .remote_store, .freshness = .fresh },
                .stats = .{ .source_doc_count = 1, .index_count = 1, .indexes = indexes[0..] },
            }};

            const aggregate = aggregateIndexStatusIndexed(&runtimes, "visual", &.{1}, 42, 99, null) orelse return error.TestUnexpectedResult;
            try std.testing.expectEqual(@as(u64, 1), aggregate.table_doc_count);
            try std.testing.expectEqual(@as(u64, 0), aggregate.doc_count);
            try std.testing.expectEqual(@as(u64, 0), aggregate.node_count);
            try std.testing.expectEqual(@as(u64, 0), aggregate.root_node);
            try std.testing.expectEqual(@as(u64, 0), aggregate.coverage_produced_count);
            try std.testing.expectEqual(@as(u64, 1), aggregate.coverage_config_mismatch_count);
            try std.testing.expectEqual(@as(u64, 0), aggregate.replay_applied_sequence);
            try std.testing.expect(aggregate.replay_catch_up_required);
            try std.testing.expect(aggregate.backfill_active);
            try std.testing.expect(!aggregate.load_error_matches_desired_incarnation);
            try std.testing.expect(aggregateRuntimeCoverageIncomplete(aggregate, 42, 99));

            var aggregate_status = std.ArrayListUnmanaged(u8).empty;
            defer aggregate_status.deinit(std.testing.allocator);
            try appendSingleIndexRuntimeStatus(
                std.testing.allocator,
                &aggregate_status,
                .embeddings,
                aggregate,
                aggregate.table_doc_count,
                .strict,
                false,
                42,
                99,
                aggregate.async_indexing,
                aggregate.enrichment,
                aggregate.resolution,
                aggregate.promotion,
                aggregate.resolver_replay,
                null,
                aggregate.runtime_present,
            );
            try std.testing.expect(std.mem.indexOf(u8, aggregate_status.items, "\"error\":\"load failed: OldIncarnationLoadFailure\"") != null);
            try ant_json.testing.expectSubsetJsonText(std.testing.allocator, "{\"readiness_state\":\"pending\"}", aggregate_status.items);
            try std.testing.expect(std.mem.indexOf(u8, aggregate_status.items, "\"incarnation_pending\"") != null);

            var shard_status = std.ArrayListUnmanaged(u8).empty;
            defer shard_status.deinit(std.testing.allocator);
            try appendSingleIndexRuntimeStatus(
                std.testing.allocator,
                &shard_status,
                .embeddings,
                indexes[0],
                1,
                .strict,
                false,
                42,
                99,
                .{},
                .{
                    .enabled = true,
                    .target_sequence = 8,
                    .applied_sequence = 7,
                    .processed_requests = 6,
                    .worker_failed = true,
                },
                null,
                null,
                .{},
                runtimes[0].metadata,
                true,
            );
            try std.testing.expect(std.mem.indexOf(u8, shard_status.items, "\"total_indexed\":0") != null);
            try std.testing.expect(std.mem.indexOf(u8, shard_status.items, "\"query_visible_doc_count\":0") != null);
            try std.testing.expect(std.mem.indexOf(u8, shard_status.items, "\"published_node_count\":0") != null);
            try std.testing.expect(std.mem.indexOf(u8, shard_status.items, "\"dense_replay_applied_sequence\":0") != null);
            try std.testing.expect(std.mem.indexOf(u8, shard_status.items, "\"dense_publish_pending\":true") != null);
            try std.testing.expect(std.mem.indexOf(u8, shard_status.items, "\"observation_incomplete_reasons\":[\"config_mismatch\"]") != null);
            try std.testing.expect(std.mem.indexOf(u8, shard_status.items, "\"config_mismatch_group_count\":1") != null);
            try std.testing.expect(std.mem.indexOf(u8, shard_status.items, "\"produced\":0") != null);
            try std.testing.expect(std.mem.indexOf(u8, shard_status.items, "\"projection_checkpoint_status\":\"rebuilding\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, shard_status.items, "\"projection_checkpoint_applied_sequence\":0") != null);
            try std.testing.expect(std.mem.indexOf(u8, shard_status.items, "\"projection_checkpoint_generation\":0") != null);
            try std.testing.expect(std.mem.indexOf(u8, shard_status.items, "\"projection_checkpoint_config_fingerprint\":\"0000000000000000\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, shard_status.items, "\"checkpoint_replay_tail_sequence_count\":0") != null);
            try std.testing.expect(std.mem.indexOf(u8, shard_status.items, "\"repair_degraded\":true") != null);
            try std.testing.expect(std.mem.indexOf(u8, shard_status.items, "\"repair_issue_count\":0") != null);
            try std.testing.expect(std.mem.indexOf(u8, shard_status.items, "\"repair_summary_ready\":false") != null);
            try std.testing.expect(std.mem.indexOf(u8, shard_status.items, "\"repair_issue_count_estimated\":true") != null);
            try std.testing.expect(std.mem.indexOf(u8, shard_status.items, "\"repair_scan_issue_count\":0") != null);
            try std.testing.expect(std.mem.indexOf(u8, shard_status.items, "\"hbc_cache\":{\"total_bytes\":0,\"accounted_bytes\":0") != null);
            try std.testing.expect(std.mem.indexOf(u8, shard_status.items, "\"hbc_posting\":{\"scanned_nodes\":0,\"scanned_postings\":0,\"dirty_postings\":0") != null);
            try std.testing.expect(std.mem.indexOf(u8, shard_status.items, "\"enrichment_runtime\":{\"enabled\":false,\"target_sequence\":0,\"applied_sequence\":0") != null);
            try std.testing.expect(std.mem.indexOf(u8, shard_status.items, "\"error\":\"load failed: OldIncarnationLoadFailure\"") != null);
            try ant_json.testing.expectSubsetJsonText(std.testing.allocator, "{\"readiness_state\":\"pending\"}", shard_status.items);
            try std.testing.expect(std.mem.indexOf(u8, shard_status.items, "\"incarnation_pending\"") != null);
        }

        test "derived coverage rejects unknown freshness for aggregate and shard views" {
            var indexes = [_]db_mod.types.DBIndexStats{.{
                .name = "visual",
                .kind = .dense_vector,
                .coverage_produced_count = 1,
                .coverage_config_hash = 41,
            }};
            const runtimes = [_]runtime_status.LocalTableRuntimeStatus{.{
                .group_id = 1,
                .metadata = .{ .source = .remote_store, .freshness = .unknown },
                .stats = .{ .source_doc_count = 1, .index_count = 1, .indexes = indexes[0..] },
            }};

            const aggregate = aggregateIndexStatus(&runtimes, "visual", &.{1}, 41) orelse return error.TestUnexpectedResult;
            try std.testing.expectEqual(@as(u64, 0), aggregate.fresh_group_count);
            try std.testing.expectEqual(@as(u64, 1), aggregate.unknown_group_count);
            try std.testing.expectEqual(@as(u64, 1), aggregate.table_doc_count);
            try std.testing.expect(aggregateRuntimeCoverageIncomplete(aggregate, 0, 41));

            var shard_status = std.ArrayListUnmanaged(u8).empty;
            defer shard_status.deinit(std.testing.allocator);
            try appendSingleIndexRuntimeStatus(
                std.testing.allocator,
                &shard_status,
                .embeddings,
                indexes[0],
                1,
                .partial,
                false,
                0,
                41,
                .{},
                null,
                null,
                null,
                .{},
                runtimes[0].metadata,
                true,
            );
            try std.testing.expect(std.mem.indexOf(u8, shard_status.items, "\"observation_complete\":false") != null);
            try std.testing.expect(std.mem.indexOf(u8, shard_status.items, "\"observation_incomplete_reasons\":[\"unknown_group\"]") != null);
            try std.testing.expect(std.mem.indexOf(u8, shard_status.items, "\"pending\":null") != null);
        }

        test "derived coverage semantic fingerprint ignores execution policy" {
            var first = try std.json.parseFromSlice(
                std.json.Value,
                std.testing.allocator,
                "{\"type\":\"embeddings\",\"external\":true,\"dimension\":3,\"execution\":{\"embedding\":{\"batch_items\":16}}}",
                .{},
            );
            defer first.deinit();
            var second = try std.json.parseFromSlice(
                std.json.Value,
                std.testing.allocator,
                "{\"execution\":{\"embedding\":{\"batch_items\":1024}},\"dimension\":3,\"external\":true,\"type\":\"embeddings\"}",
                .{},
            );
            defer second.deinit();

            try std.testing.expectEqual(
                try expectedCoverageConfigHash(std.testing.allocator, "external_idx", first.value),
                try expectedCoverageConfigHash(std.testing.allocator, "external_idx", second.value),
            );
        }

        test "external dense readiness requires complete artifact publication (#1210)" {
            var item: db_mod.types.DBIndexStats = .{
                .name = "vec",
                .kind = .dense_vector,
                .doc_count = 0,
                .coverage_produced_count = 0,
                .publication_target_count = 50,
                .publication_target_ready = true,
                .coverage_generation = 7,
                .coverage_config_hash = 41,
                .coverage_identity_ready = true,
                .backfill_active = false,
                .backfill_progress = 1.0,
                .replay_applied_sequence = 9,
                .replay_target_sequence = 9,
            };
            const pending = embeddingsRuntimeView(item, 200, .external, false, 7, 41, null, true);
            try std.testing.expect(pending.backfill_active);
            item.doc_count = 50;
            item.node_count = 1;
            const uncertified = embeddingsRuntimeView(item, 200, .external, false, 7, 41, null, true);
            try std.testing.expect(uncertified.backfill_active);
            item.serving_snapshot_ready = true;
            const ready = embeddingsRuntimeView(item, 200, .external, false, 7, 41, null, true);
            try std.testing.expect(!ready.backfill_active);
            try std.testing.expectEqual(@as(f64, 1.0), ready.backfill_progress);
        }

        test "native dense vector projection remains public readiness debt after external coverage converges" {
            const item: db_mod.types.DBIndexStats = .{
                .name = "vec",
                .kind = .dense_vector,
                .doc_count = 1,
                .serving_snapshot_ready = true,
                .node_count = 1,
                .coverage_produced_count = 1,
                .publication_target_count = 1,
                .publication_target_ready = true,
                .coverage_generation = 7,
                .coverage_config_hash = 41,
                .coverage_identity_ready = true,
                .backfill_active = true,
                .backfill_progress = 0.999,
                .dense_vector_projection_pending = true,
                .replay_applied_sequence = 9,
                .replay_target_sequence = 9,
            };
            const view = embeddingsRuntimeView(item, 1, .external, false, 7, 41, null, true);
            try std.testing.expect(view.backfill_active);
            try std.testing.expectEqual(@as(f64, 0.999), view.backfill_progress);

            var aggregate: AggregatedIndexStatus = .{
                .kind = .dense_vector,
                .backfill_active = true,
                .backfill_progress = 0.999,
                .dense_vector_projection_pending = true,
                .reported_group_count = 1,
                .expected_group_count = 1,
                .fresh_group_count = 1,
                .runtime_present = true,
                .runtime_fresh = true,
                .table_doc_count = 1,
                .doc_count = 1,
                .coverage_produced_count = 1,
                .coverage_generation = 7,
                .coverage_config_hash = 41,
                .coverage_identity_ready = true,
                .replay_applied_sequence = 9,
                .replay_target_sequence = 9,
                .catch_up_applied_sequence = 9,
                .catch_up_target_sequence = 9,
            };
            normalizeReadyEmbeddingsAggregate(&aggregate);
            try std.testing.expect(aggregate.backfill_active);
            try std.testing.expect(aggregate.dense_vector_projection_pending);
        }

        test "protected consumer public status ignores unrelated worker debt and preserves source fences" {
            const a = std.testing.allocator;
            var sources = [_]db_mod.types.IndexSourceReplayStatus{.{ .artifact_name = "A", .published_sequence = 9, .target_sequence = 9, .producer_complete = true, .repair_summary_ready = true, .observation_count = 1 }};
            var item: db_mod.types.DBIndexStats = .{
                .name = "A",
                .kind = .dense_vector,
                .doc_count = 1,
                .node_count = 1,
                .root_node = 1,
                .serving_snapshot_ready = true,
                .publication_target_ready = true,
                .publication_target_count = 1,
                .coverage_produced_count = 1,
                .coverage_generation = 7,
                .coverage_config_hash = 41,
                .coverage_identity_ready = true,
                .coverage_summary_ready = true,
                .backfill_progress = 1,
                .replay_applied_sequence = 9,
                .replay_target_sequence = 9,
                .catch_up_applied_sequence = 9,
                .catch_up_target_sequence = 9,
                .projection_checkpoint_status = "clean",
                .projection_checkpoint_applied_sequence = 9,
                .projection_checkpoint_generation = 7,
                .projection_checkpoint_config_hash = 41,
                .source_replay = &sources,
            };
            const worker: db_mod.types.AsyncIndexingStats = .{ .dense_catch_up = .{ .active = true, .phase = .replay, .current_sequence = 2, .current_target_sequence = 100 } };
            const metadata: runtime_status.RuntimeStatusMetadata = .{ .source = .live_writer_publish, .freshness = .fresh };
            const view = publicShardIndexRuntimeView(item, worker);
            try std.testing.expect(!view.catch_up_active);
            try std.testing.expectEqual(@as(u64, 9), view.catch_up_target_sequence);
            var encoded: std.ArrayListUnmanaged(u8) = .empty;
            defer encoded.deinit(a);
            for ([_]bool{ false, true }) |failed| {
                encoded.clearRetainingCapacity();
                try appendSingleIndexRuntimeStatus(a, &encoded, .embeddings, view, 1, .strict, false, 7, 41, worker, .{ .enabled = true, .applied_sequence = 2, .target_sequence = 100, .retrying = !failed, .worker_failed = failed }, null, null, .{}, metadata, true);
                try ant_json.testing.expectSubsetJsonText(a, "{\"rebuilding\":false,\"backfill_active\":false,\"dense_replay_applied_sequence\":9,\"dense_replay_target_sequence\":9,\"readiness_state\":\"ready\",\"milestones\":{\"queryable\":{\"reached\":true},\"complete\":{\"reached\":true}}}", encoded.items);
            }
            // External coverage may intentionally omit vectors, while its
            // own physical publication and zero-producer identity are complete.
            var external = item;
            external.source_replay = &.{};
            encoded.clearRetainingCapacity();
            try appendSingleIndexRuntimeStatus(a, &encoded, .embeddings, external, 10, .external, false, 7, 41, worker, .{ .enabled = true, .applied_sequence = 2, .target_sequence = 100, .retrying = true }, null, null, .{}, metadata, true);
            try ant_json.testing.expectSubsetJsonText(a, "{\"rebuilding\":false,\"milestones\":{\"complete\":{\"reached\":true}}}", encoded.items);
            // The same worker diagnostics cannot discharge A's own source debt.
            sources[0].producer_complete = false;
            item.source_replay = &sources;
            encoded.clearRetainingCapacity();
            try appendSingleIndexRuntimeStatus(a, &encoded, .embeddings, item, 1, .strict, false, 7, 41, worker, .{ .enabled = true, .applied_sequence = 2, .target_sequence = 100, .retrying = true }, null, null, .{}, metadata, true);
            try ant_json.testing.expectSubsetJsonText(a, "{\"milestones\":{\"complete\":{\"reached\":false}}}", encoded.items);
            sources[0].producer_complete = true;
            item.runtime_observation_stale = true;
            encoded.clearRetainingCapacity();
            try appendSingleIndexRuntimeStatus(a, &encoded, .embeddings, item, 1, .strict, false, 7, 41, worker, .{ .enabled = true, .applied_sequence = 2, .target_sequence = 100, .retrying = true }, null, null, .{}, metadata, true);
            try ant_json.testing.expectSubsetJsonText(a, "{\"milestones\":{\"complete\":{\"reached\":false}}}", encoded.items);
            item.runtime_observation_stale = false;
            item.runtime_target_observation_complete = false;
            encoded.clearRetainingCapacity();
            try appendSingleIndexRuntimeStatus(a, &encoded, .embeddings, item, 1, .strict, false, 7, 41, worker, .{ .enabled = true, .applied_sequence = 2, .target_sequence = 100, .retrying = true }, null, null, .{}, metadata, true);
            try ant_json.testing.expectSubsetJsonText(a, "{\"milestones\":{\"complete\":{\"reached\":false}}}", encoded.items);
            item.runtime_target_observation_complete = true;
            item.projection_checkpoint_status = "rebuilding";
            const producer_states = [_]?db_mod.types.EnrichmentStats{
                .{ .enabled = true, .applied_sequence = 2, .target_sequence = 100, .retrying = true },
                .{ .enabled = true, .applied_sequence = 100, .target_sequence = 100 },
                null,
            };
            for (producer_states) |producer| {
                for ([_]ApiIndexType{ .full_text, .graph }) |kind| {
                    var projection = item;
                    projection.kind = if (kind == .full_text) .full_text else .graph;
                    encoded.clearRetainingCapacity();
                    try appendSingleIndexRuntimeStatus(a, &encoded, kind, projection, 1, .strict, false, 7, 41, worker, producer, null, null, .{}, metadata, true);
                    try ant_json.testing.expectSubsetJsonText(a, "{\"rebuilding\":true,\"backfill_active\":true,\"milestones\":{\"complete\":{\"reached\":false}}}", encoded.items);
                }
                for ([_]EmbeddingsCoveragePolicy{ .strict, .external }) |coverage_policy| {
                    encoded.clearRetainingCapacity();
                    try appendSingleIndexRuntimeStatus(a, &encoded, .embeddings, item, 1, coverage_policy, false, 7, 41, worker, producer, null, null, .{}, metadata, true);
                    try ant_json.testing.expectSubsetJsonText(a, "{\"rebuilding\":true,\"backfill_active\":true,\"milestones\":{\"queryable\":{\"reached\":true},\"complete\":{\"reached\":false}}}", encoded.items);
                    var dirty_indexes = [_]db_mod.types.DBIndexStats{item};
                    const dirty_runtimes = [_]runtime_status.LocalTableRuntimeStatus{.{ .group_id = 7, .metadata = metadata, .stats = .{ .source_doc_count = 1, .doc_count = 1, .index_count = 1, .indexes = &dirty_indexes, .async_indexing = worker, .enrichment = producer orelse .{} } }};
                    const dirty_aggregate = aggregateIndexStatusIndexed(&dirty_runtimes, "A", &.{7}, 7, 41, null).?;
                    try std.testing.expect(!dirty_aggregate.scoped_checkpoint_complete);
                    encoded.clearRetainingCapacity();
                    try appendSingleIndexRuntimeStatus(a, &encoded, .embeddings, dirty_aggregate, 1, coverage_policy, false, 7, 41, worker, producer, null, null, .{}, null, true);
                    try ant_json.testing.expectSubsetJsonText(a, "{\"rebuilding\":true,\"backfill_active\":true,\"milestones\":{\"queryable\":{\"reached\":true},\"complete\":{\"reached\":false}}}", encoded.items);
                }
            }
        }

        test "table-wide native vector work does not block an independently ready index" {
            const cached: db_mod.types.DBIndexStats = .{
                .name = "vec",
                .kind = .dense_vector,
                .backfill_active = false,
                .backfill_progress = 1.0,
                .replay_applied_sequence = 501,
                .replay_target_sequence = 501,
            };
            const view = publicShardIndexRuntimeView(cached, .{
                .dense_projection_finalizing = true,
            });
            try std.testing.expect(!view.dense_vector_projection_pending);
            try std.testing.expect(!view.backfill_active);
            try std.testing.expectEqual(@as(f64, 1.0), view.backfill_progress);
        }

        test "derived coverage reasons expose counter mismatch" {
            const aggregate = AggregatedIndexStatus{
                .coverage_config_hash = 41,
                .coverage_produced_count = 2,
                .coverage_skipped_count = 1,
                .coverage_summary_ready = true,
                .runtime_fresh = true,
            };
            var reasons = std.ArrayListUnmanaged(u8).empty;
            defer reasons.deinit(std.testing.allocator);
            try appendCoverageIncompleteReasons(std.testing.allocator, &reasons, aggregate, 0, 41, true, null, 2);
            try std.testing.expectEqualStrings("[\"counter_mismatch\"]", reasons.items);
        }

        test "derived coverage reasons deduplicate overlapping freshness signals" {
            const aggregate = AggregatedIndexStatus{
                .coverage_config_hash = 41,
                .coverage_summary_ready = true,
                .remote_unknown_group_count = 1,
            };
            var reasons = std.ArrayListUnmanaged(u8).empty;
            defer reasons.deinit(std.testing.allocator);
            try appendCoverageIncompleteReasons(std.testing.allocator, &reasons, aggregate, 0, 41, true, .{
                .freshness = .remote_unknown,
            }, 0);
            try std.testing.expectEqualStrings("[\"remote_unknown_group\"]", reasons.items);
        }

        test "chunked dense completion follows the physical publication target" {
            var item = db_mod.types.DBIndexStats{
                .name = "semantic_chunked_idx",
                .kind = .dense_vector,
                .doc_count = 2176,
                .node_count = 1,
                .root_node = 1,
                .publication_target_count = 2500,
                .publication_target_ready = true,
                .serving_snapshot_ready = true,
                .coverage_produced_count = 500,
                .coverage_generation = 42,
                .coverage_config_hash = 99,
                .coverage_identity_ready = true,
                .coverage_summary_ready = true,
                .replay_applied_sequence = 500,
                .replay_target_sequence = 500,
                .projection_checkpoint_status = "clean",
                .projection_checkpoint_applied_sequence = 500,
                .projection_checkpoint_generation = 42,
                .projection_checkpoint_config_hash = 99,
            };
            var pending = std.ArrayListUnmanaged(u8).empty;
            defer pending.deinit(std.testing.allocator);
            try appendSingleIndexRuntimeStatus(
                std.testing.allocator,
                &pending,
                .embeddings,
                item,
                500,
                .external,
                false,
                42,
                99,
                .{},
                null,
                null,
                null,
                .{},
                null,
                true,
            );
            try ant_json.testing.expectSubsetJsonText(
                std.testing.allocator,
                "{\"searchable_vectors\":2176,\"publication\":{\"target_vectors\":2500,\"searchable_vectors\":2176,\"complete\":false},\"milestones\":{\"complete\":{\"reached\":false,\"blockers\":[\"publication\"]},\"queryable\":{\"reached\":true}},\"pending_reasons\":[\"backfill\",\"publication\"]}",
                pending.items,
            );

            item.doc_count = 2500;
            var complete = std.ArrayListUnmanaged(u8).empty;
            defer complete.deinit(std.testing.allocator);
            try appendSingleIndexRuntimeStatus(
                std.testing.allocator,
                &complete,
                .embeddings,
                item,
                500,
                .external,
                false,
                42,
                99,
                .{},
                null,
                null,
                null,
                .{},
                null,
                true,
            );
            try ant_json.testing.expectSubsetJsonText(
                std.testing.allocator,
                "{\"publication\":{\"target_vectors\":2500,\"searchable_vectors\":2500,\"complete\":true},\"milestones\":{\"complete\":{\"reached\":true,\"blockers\":[]},\"queryable\":{\"reached\":true}},\"readiness_state\":\"ready\",\"pending_reasons\":[]}",
                complete.items,
            );
        }

        test "enrichment index status encodes worker lifecycle diagnostics" {
            var encoded = std.ArrayListUnmanaged(u8).empty;
            defer encoded.deinit(std.testing.allocator);

            try appendEnrichmentRuntimeStatus(std.testing.allocator, &encoded, .{
                .enabled = true,
                .target_sequence = 5,
                .applied_sequence = 1,
                .worker_started = false,
                .stalled = true,
            });

            try std.testing.expect(std.mem.indexOf(u8, encoded.items, "\"worker_started\":false") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded.items, "\"stalled\":true") != null);
            var parsed = try std.json.parseFromSlice(indexes_openapi.EnrichmentRuntimeStatus, std.testing.allocator, encoded.items, .{});
            defer parsed.deinit();
            try std.testing.expectEqual(false, parsed.value.worker_started);
            try std.testing.expectEqual(true, parsed.value.stalled);
        }

        test "enrichment aggregation preserves telemetry and fences mixed checkpoint identity" {
            var aggregate: db_mod.types.EnrichmentStats = .{};
            aggregateEnrichmentStats(&aggregate, .{
                .enabled = true,
                .target_sequence = 11,
                .applied_sequence = 7,
                .projection_checkpoint_status = "clean",
                .projection_checkpoint_applied_sequence = 7,
                .projection_checkpoint_generation = 41,
                .projection_checkpoint_config_hash = std.math.maxInt(u64) - 7,
                .processed_requests = std.math.maxInt(u64) - 1,
                .consecutive_retry_count = 2,
                .next_retry_at_ms = 5000,
                .retrying = true,
                .active_embed_batch_items = 3,
                .active_embed_batch_started_ms = 200,
                .last_embed_batch_items = 4,
                .last_embed_batch_bytes = 100,
                .last_embed_batch_completed_ms = 2000,
                .last_embed_batch_ns = 900,
            }, true);
            aggregateEnrichmentStats(&aggregate, .{
                .enabled = true,
                .target_sequence = 13,
                .applied_sequence = 9,
                .projection_checkpoint_status = "repair_required",
                .projection_checkpoint_applied_sequence = 9,
                .projection_checkpoint_generation = 42,
                .projection_checkpoint_config_hash = 99,
                .processed_requests = 10,
                .consecutive_retry_count = 4,
                .next_retry_at_ms = 2000,
                .retrying = true,
                .active_embed_batch_items = 5,
                .active_embed_batch_started_ms = 100,
                .last_embed_batch_items = 8,
                .last_embed_batch_bytes = 200,
                .last_embed_batch_completed_ms = 1000,
                .last_embed_batch_ns = 9010,
            }, false);

            try std.testing.expectEqual(std.math.maxInt(u64), aggregate.processed_requests);
            try std.testing.expectEqual(@as(u64, 24), aggregate.target_sequence);
            try std.testing.expectEqual(@as(u64, 16), aggregate.applied_sequence);
            try std.testing.expectEqual(@as(u32, 4), aggregate.consecutive_retry_count);
            try std.testing.expectEqual(@as(u64, 2000), aggregate.next_retry_at_ms);
            try std.testing.expect(aggregate.retrying);
            try std.testing.expectEqual(@as(u64, 16), aggregate.projection_checkpoint_applied_sequence);
            try std.testing.expectEqualStrings("repair_required", aggregate.projection_checkpoint_status);
            try std.testing.expect(!aggregate.projection_checkpoint_identity_consistent);
            try std.testing.expectEqual(@as(u64, 0), aggregate.projection_checkpoint_generation);
            try std.testing.expectEqual(@as(u64, 0), aggregate.projection_checkpoint_config_hash);
            try std.testing.expectEqual(@as(u64, 8), aggregate.active_embed_batch_items);
            try std.testing.expectEqual(@as(u64, 100), aggregate.active_embed_batch_started_ms);
            try std.testing.expectEqual(@as(u64, 4), aggregate.last_embed_batch_items);
            try std.testing.expectEqual(@as(u64, 2000), aggregate.last_embed_batch_completed_ms);
            try std.testing.expectEqual(@as(u64, 900), aggregate.last_embed_batch_ns);

            var encoded = std.ArrayListUnmanaged(u8).empty;
            defer encoded.deinit(std.testing.allocator);
            try appendEnrichmentRuntimeStatus(std.testing.allocator, &encoded, .{
                .projection_checkpoint_config_hash = std.math.maxInt(u64) - 7,
            });
            var parsed = try std.json.parseFromSlice(indexes_openapi.EnrichmentRuntimeStatus, std.testing.allocator, encoded.items, .{});
            defer parsed.deinit();
            try std.testing.expectEqualStrings("fffffffffffffff8", parsed.value.projection_checkpoint_config_fingerprint);
            try std.testing.expect(parsed.value.projection_checkpoint_identity_consistent);
        }

        test "published embeddings snapshot remains queryable after isolated source failure" {
            const alloc = std.testing.allocator;
            const item = db_mod.types.DBIndexStats{
                .name = "thumbnail",
                .kind = .dense_vector,
                .serving_snapshot_ready = true,
            };
            var encoded = std.ArrayListUnmanaged(u8).empty;
            defer encoded.deinit(alloc);
            try encoded.appendSlice(alloc, "{\"index_type\":\"embeddings\"");
            try appendIndexReadinessStatus(
                alloc,
                &encoded,
                .embeddings,
                item,
                .partial,
                42,
                .{
                    .runtime_present = true,
                    .incarnation_current = true,
                    .facts_authoritative = true,
                    .freshness_authoritative = true,
                    .readiness_authoritative = true,
                    .convergence_authoritative = true,
                    .coverage_authoritative = true,
                },
                false,
                false,
                true,
                false,
                null,
                false,
                false,
                false,
                2,
                2,
                false,
                false,
                false,
                false,
                false,
            );
            try encoded.append(alloc, '}');
            try ant_json.testing.expectSubsetJsonText(alloc,
                \\{"milestones":{"queryable":{"reached":true,"blockers":[]},"complete":{"reached":false,"blockers":["failure","source_coverage"]}},"readiness_state":"failed","incarnation":"g-000000000000002a","pending_reasons":["enrichment_failure","coverage"]}
            , encoded.items);
        }

        test "source readiness distinguishes lagging artifact streams" {
            var out = std.ArrayListUnmanaged(u8).empty;
            defer out.deinit(std.testing.allocator);
            const sources = [_]db_mod.types.IndexSourceReplayStatus{
                .{ .artifact_name = "document_vectors", .published_sequence = 41, .target_sequence = 41 },
                .{ .artifact_name = "chunk_vectors", .published_sequence = 41, .target_sequence = 52 },
            };
            try appendIndexSourceReadinessStatuses(std.testing.allocator, &out, &sources, true, true, false, 1);
            try std.testing.expectEqualStrings(
                ",\"sources\":[{\"artifact\":\"document_vectors\",\"state\":\"ready\",\"complete\":true,\"pending_reasons\":[]},{\"artifact\":\"chunk_vectors\",\"state\":\"pending\",\"complete\":false,\"pending_reasons\":[\"publication\"]}]",
                out.items,
            );
        }

        test "source readiness waits for producers before their first publication" {
            var out = std.ArrayListUnmanaged(u8).empty;
            defer out.deinit(std.testing.allocator);
            const sources = [_]db_mod.types.IndexSourceReplayStatus{
                .{ .artifact_name = "text", .published_sequence = 41, .target_sequence = 41 },
                .{ .artifact_name = "relations", .published_sequence = 41, .target_sequence = 41, .producer_complete = false },
            };
            try std.testing.expect(!indexSourcesComplete(&sources, true, true, 1));
            try std.testing.expect(indexSourcesComplete(sources[0..1], true, true, 1));
            try appendIndexSourceReadinessStatuses(std.testing.allocator, &out, &sources, true, true, false, 1);
            try std.testing.expectEqualStrings(
                ",\"sources\":[{\"artifact\":\"text\",\"state\":\"ready\",\"complete\":true,\"pending_reasons\":[]},{\"artifact\":\"relations\",\"state\":\"pending\",\"complete\":false,\"pending_reasons\":[\"publication\"]}]",
                out.items,
            );
        }

        test "source readiness isolates terminal enrichment failures" {
            var out = std.ArrayListUnmanaged(u8).empty;
            defer out.deinit(std.testing.allocator);
            const sources = [_]db_mod.types.IndexSourceReplayStatus{
                .{ .artifact_name = "document_vectors", .published_sequence = 41, .target_sequence = 41 },
                .{ .artifact_name = "chunk_vectors", .published_sequence = 41, .target_sequence = 41, .failed = true },
            };
            try appendIndexSourceReadinessStatuses(std.testing.allocator, &out, &sources, true, true, false, 1);
            try std.testing.expectEqualStrings(
                ",\"sources\":[{\"artifact\":\"document_vectors\",\"state\":\"ready\",\"complete\":true,\"pending_reasons\":[]},{\"artifact\":\"chunk_vectors\",\"state\":\"failed\",\"complete\":false,\"pending_reasons\":[\"enrichment_failure\"]}]",
                out.items,
            );
        }

        test "source readiness distinguishes durable repair debt from runtime enrichment failure" {
            var out = std.ArrayListUnmanaged(u8).empty;
            defer out.deinit(std.testing.allocator);
            const sources = [_]db_mod.types.IndexSourceReplayStatus{.{
                .artifact_name = "chunk_vectors",
                .published_sequence = 9,
                .target_sequence = 9,
                .failed = true,
                .repair_issue_count = 2,
            }};
            try appendIndexSourceReadinessStatuses(std.testing.allocator, &out, &sources, true, true, false, 1);
            try std.testing.expectEqualStrings(
                ",\"sources\":[{\"artifact\":\"chunk_vectors\",\"state\":\"failed\",\"complete\":false,\"pending_reasons\":[\"repair\"]}]",
                out.items,
            );
        }

        test "runtime unavailable readiness preserves canonical configured sources" {
            var parsed = try std.json.parseFromSlice(
                std.json.Value,
                std.testing.allocator,
                "{\"type\":\"embeddings\",\"sources\":[{\"artifact\":\"document_vectors\"},{\"artifact\":\"chunk_vectors\"}]}",
                .{},
            );
            defer parsed.deinit();
            var names_buffer: [64][]const u8 = undefined;
            const names = configuredArtifactSourceNames("vectors", parsed.value, .embeddings, &names_buffer);
            var out = std.ArrayListUnmanaged(u8).empty;
            defer out.deinit(std.testing.allocator);
            try appendMinimalIndexRuntimeStatus(std.testing.allocator, &out, .embeddings, names);
            try std.testing.expect(std.mem.indexOf(u8, out.items, "\"artifact\":\"document_vectors\",\"state\":\"pending\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, out.items, "\"artifact\":\"chunk_vectors\",\"state\":\"pending\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, out.items, "\"source_observation_incomplete\"") != null);
        }

        test "api index status preserves inline embedding source publication debt" {
            const a = std.testing.allocator;
            var config = try ant_json.parseFromSlice(ant_json.Value, a,
                \\{"type":"embeddings","field":"body","dimension":3,"embedder":{"provider":"openai","model":"test"}}
            , .{});
            defer config.deinit();
            var sources = [_]db_mod.types.IndexSourceReplayStatus{.{ .artifact_name = "semantic_idx", .target_sequence = 1 }};
            var indexes = [_]db_mod.types.DBIndexStats{.{
                .name = "semantic_idx",
                .kind = .dense_vector,
                .serving_snapshot_ready = true,
                .publication_target_ready = true,
                .coverage_generation = 42,
                .coverage_config_hash = 99,
                .coverage_identity_ready = true,
                .coverage_summary_ready = true,
                .source_replay = &sources,
            }};
            var items = [_]runtime_status.LocalTableRuntimeStatus{
                .{ .group_id = 1, .metadata = .{ .source = .live_writer_publish, .freshness = .fresh }, .stats = .{ .index_count = 1, .indexes = &indexes } },
                .{ .group_id = 2, .metadata = .{ .source = .live_writer_publish, .freshness = .fresh }, .stats = .{ .index_count = 1, .indexes = &indexes } },
            };
            var statuses: runtime_status.LocalTableRuntimeStatuses = .{ .items = &items };
            var lookup = try RuntimeStatusLookup.init(a, &.{ 1, 2 }, &statuses);
            defer lookup.deinit();
            // Empty cardinality must not erase either replay or producer debt.
            for (0..3) |phase| {
                sources[0].published_sequence = if (phase == 0) 0 else 1;
                sources[0].producer_complete = phase != 1;
                var out: std.ArrayListUnmanaged(u8) = .empty;
                defer out.deinit(a);
                try appendIndexStatusWithIdentity(a, &out, "semantic_idx", config.value, .{ .incarnation = 42, .config_hash = 99 }, &.{ 1, 2 }, &statuses, &lookup);
                var parsed = try ant_json.parseFromSlice(ant_json.Value, a, out.items, .{});
                defer parsed.deinit();
                const aggregate = parsed.value.object.get("status").?.object;
                try std.testing.expect(aggregate.get("readiness") == null);
                try std.testing.expectEqual(phase == 2, aggregate.get("milestones").?.object.get("complete").?.object.get("reached").?.bool);
                try std.testing.expectEqual(@as(usize, 1), aggregate.get("sources").?.array.items.len);
                try std.testing.expectEqual(phase == 2, aggregate.get("milestones").?.object.get("complete").?.object.get("reached").?.bool);
                for ([_][]const u8{ "1", "2" }) |group| {
                    const shard = parsed.value.object.get("shard_status").?.object.get(group).?.object;
                    try std.testing.expectEqual(phase == 2, shard.get("milestones").?.object.get("complete").?.object.get("reached").?.bool);
                }
            }
        }

        test "index encoders expose metadata-backed configs" {
            const snapshot: metadata_api.AdminSnapshot = .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "docs",
                    .indexes_json = "{\"search_idx\":{\"type\":\"full_text\"},\"embed_idx\":{\"type\":\"embeddings\",\"dimension\":384,\"external\":true}}",
                    .placement_role = "data",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };

            const encoded_list = (try encodeIndexList(std.testing.allocator, &snapshot, "docs", null)).?;
            defer std.testing.allocator.free(encoded_list);
            try std.testing.expect(std.mem.indexOf(u8, encoded_list, "\"type\":\"full_text\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded_list, "\"dimension\":384") != null);

            const encoded_single = (try encodeSingleIndex(std.testing.allocator, &snapshot, "docs", "embed_idx", null)).?;
            defer std.testing.allocator.free(encoded_single);
            try std.testing.expect(std.mem.indexOf(u8, encoded_single, "\"name\":\"embed_idx\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded_single, "\"type\":\"embeddings\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded_single, "\"status\":{\"index_type\":\"embeddings\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded_single, "\"pending_reasons\":[\"runtime_unavailable\"]") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded_single, "\"shard_status\":{}") != null);
        }

        test "index config map encoder injects canonical name and type" {
            const encoded = try encodeIndexConfigMap(std.testing.allocator, "{\"full_text_index_v0\":{},\"embed_idx\":{\"type\":\"embeddings\",\"dimension\":384}}");
            defer std.testing.allocator.free(encoded);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"full_text_index_v0\":{\"name\":\"full_text_index_v0\",\"type\":\"full_text\"}") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"embed_idx\":{\"name\":\"embed_idx\",\"publication_policy\":\"progressive\",\"type\":\"embeddings\",\"dimension\":384}") != null);
        }

        test "created index configs normalize single-source input forms" {
            const full_text = try encodeCreatedIndexConfig(std.testing.allocator, "chunks", "{\"type\":\"full_text\",\"artifact_name\":\"document_chunks_v1\"}");
            defer std.testing.allocator.free(full_text);
            try ant_json.testing.expectEqualJsonText(
                std.testing.allocator,
                "{\"name\":\"chunks\",\"type\":\"full_text\",\"sources\":[{\"artifact\":\"document_chunks_v1\"}]}",
                full_text,
            );

            const graph = try encodeCreatedIndexConfig(std.testing.allocator, "relations", "{\"type\":\"graph\",\"source\":{\"artifact\":\"relations_v1\",\"nodes\":{\"model\":\"external\",\"target\":\"{{ _item.id }}\"}}}");
            defer std.testing.allocator.free(graph);
            try ant_json.testing.expectEqualJsonText(
                std.testing.allocator,
                "{\"name\":\"relations\",\"type\":\"graph\",\"sources\":[{\"artifact\":\"relations_v1\",\"nodes\":{\"model\":\"external\",\"target\":\"{{ _item.id }}\"}}]}",
                graph,
            );

            const embeddings = try encodeCreatedIndexConfig(std.testing.allocator, "vectors", "{\"type\":\"embeddings\",\"dimension\":3,\"embedding_name\":\"body_dense_v1\",\"source_artifact_name\":\"body_chunks_v1\"}");
            defer std.testing.allocator.free(embeddings);
            try ant_json.testing.expectEqualJsonText(
                std.testing.allocator,
                "{\"name\":\"vectors\",\"type\":\"embeddings\",\"publication_policy\":\"progressive\",\"sources\":[{\"artifact\":\"body_dense_v1\"}],\"dimension\":3,\"embedding_name\":\"body_dense_v1\",\"source_artifact_name\":\"body_chunks_v1\"}",
                embeddings,
            );
        }

        test "public index config encoders redact coverage incarnation" {
            const indexes_json =
                \\{"embed_idx":{"type":"embeddings","dimension":384,"_coverage_incarnation":42}}
            ;
            const encoded_map = try encodeIndexConfigMap(std.testing.allocator, indexes_json);
            defer std.testing.allocator.free(encoded_map);
            try ant_json.testing.expectEqualJsonText(
                std.testing.allocator,
                "{\"embed_idx\":{\"name\":\"embed_idx\",\"type\":\"embeddings\",\"publication_policy\":\"progressive\",\"dimension\":384}}",
                encoded_map,
            );

            const encoded_single = (try encodeSingleIndexConfig(std.testing.allocator, indexes_json, "embed_idx")).?;
            defer std.testing.allocator.free(encoded_single);
            try ant_json.testing.expectEqualJsonText(
                std.testing.allocator,
                "{\"name\":\"embed_idx\",\"type\":\"embeddings\",\"publication_policy\":\"progressive\",\"dimension\":384}",
                encoded_single,
            );
        }

        test "created nested response allowlists cover generated schemas" {
            try expectCreatedObjectAllowlistCovers(indexes_openapi.CreatedProviderConfig, .provider);
            try expectCreatedObjectAllowlistCovers(indexes_openapi.CreatedEnrichmentConfig, .enrichment);
            try expectCreatedObjectAllowlistCovers(indexes_openapi.GraphTtlConfig, .graph_ttl);
            try expectCreatedObjectAllowlistCovers(indexes_openapi.CreatedGraphArtifactSourceConfig, .graph_source);
            try expectCreatedObjectAllowlistCovers(indexes_openapi.CreatedGraphArtifactProducerConfig, .graph_artifact);
            try expectCreatedObjectAllowlistCovers(indexes_openapi.GraphArtifactProducerSourceConfig, .graph_artifact_producer_source);
            try expectCreatedObjectAllowlistCovers(indexes_openapi.GraphArtifactNodeMappingConfig, .graph_nodes);
            try expectCreatedObjectAllowlistCovers(indexes_openapi.GraphArtifactEdgeMappingConfig, .graph_edge);
            try expectCreatedObjectAllowlistCovers(indexes_openapi.GraphArtifactContextConfig, .graph_context);
            try expectCreatedObjectAllowlistCovers(indexes_openapi.GraphAlgebraicPlanningConfig, .graph_algebraic_planning);
            try expectCreatedObjectAllowlistCovers(indexes_openapi.GraphBoundedTraversalConfig, .graph_bounded_traversal);
            try expectCreatedObjectAllowlistCovers(indexes_openapi.EdgeTypeConfig, .edge_type);
            try expectCreatedObjectAllowlistCovers(indexes_openapi.GraphResolverConfig, .graph_resolver);
            try expectCreatedObjectAllowlistCovers(indexes_openapi.GraphResolverScorerConfig, .graph_scorer);
            try expectCreatedObjectAllowlistCovers(indexes_openapi.GraphResolverScorerComparison, .graph_scorer_comparison);
            try expectCreatedObjectAllowlistCovers(indexes_openapi.GraphResolverScorerLevel, .graph_scorer_level);
            try expectCreatedObjectAllowlistCovers(chunking_openapi.ChunkerConfig, .chunker);
            try expectCreatedObjectAllowlistCovers(chunking_api_openapi.TextChunkOptions, .chunker_text);
            try expectCreatedObjectAllowlistCovers(chunking_api_openapi.AudioChunkOptions, .chunker_audio);
            try expectCreatedObjectAllowlistCovers(chunking_api_openapi.ChunkEmbeddingTarget, .chunker_embedding);
            try expectCreatedObjectAllowlistCovers(chunking_api_openapi.MediaChunkPolicy, .chunker_policy);
            try expectCreatedObjectAllowlistCovers(chunking_api_openapi.ChunkOutputs, .chunker_outputs);
            try expectCreatedObjectAllowlistCovers(chunking_api_openapi.ChunkOutputTarget, .chunker_output_target);
            try expectCreatedObjectAllowlistCovers(chunking_api_openapi.DiarizationConfig, .chunker_diarization);
            // Inline skip-window items are generated as std.json.Value. Their
            // closed projection is exercised through the response encoder below.
            try expectCreatedObjectAllowlistCovers(indexes_openapi.IndexExecutionConfig, .index_execution);
            try expectCreatedObjectAllowlistCovers(indexes_openapi.ExecutionPolicy, .execution_policy);

            inline for (comptime std.meta.fieldNames(indexes_openapi.GraphArtifactProducerConfig)) |reflected_name| {
                try std.testing.expect(public_index_contract.isAllowedGraphArtifactRequestField(reflected_name));
            }
            inline for (comptime std.meta.fieldNames(indexes_openapi.EnrichmentConfig)) |reflected_name| {
                // Context dependencies and refresh policy require the artifact endpoint.
                const endpoint_only = std.mem.eql(u8, reflected_name, "context_sources") or std.mem.eql(u8, reflected_name, "refresh");
                try std.testing.expectEqual(!endpoint_only, public_index_contract.isAllowedEnrichmentRequestField(reflected_name));
            }

            inline for (.{
                public_index_contract.CreatedObjectShape.provider,
                .enrichment,
                .graph_source,
                .graph_artifact,
                .graph_artifact_producer_source,
                .graph_nodes,
                .graph_edge,
                .graph_context,
                .graph_algebraic_planning,
                .graph_bounded_traversal,
                .edge_type,
                .graph_resolver,
                .chunker,
                .chunker_text,
                .chunker_audio,
                .chunker_embedding,
                .chunker_policy,
                .chunker_outputs,
                .chunker_output_targets,
                .chunker_output_target,
                .chunker_diarization,
                .chunker_output_windows,
                .chunker_output_window,
                .index_execution,
                .execution_policy,
            }) |shape| {
                try std.testing.expect(!public_index_contract.isAllowedCreatedObjectField(shape, "client_value"));
                try std.testing.expect(!public_index_contract.isAllowedCreatedObjectField(shape, "settings"));
            }
            const config =
                \\{"type":"embeddings","dimension":2,"chunker":{"provider":"antfly","model":"model-aware","embedding":{"model":"encoder","dimensions":2,"execute":false,"allow_partial":true,"client_value":"private"},"text":{"target_tokens":64,"min_chars":32,"client_value":"private"},"policy":{"max_frames":8,"target_tokens":"invalid","settings":"private"}}}
            ;
            const created = try encodeCreatedIndexConfig(std.testing.allocator, "media", config);
            defer std.testing.allocator.free(created);
            var decoded = try ant_json.parseFromSlice(ant_json.Value, std.testing.allocator, created, .{});
            defer decoded.deinit();
            const chunker = decoded.value.object.get("chunker").?.object;
            const embedding = chunker.get("embedding").?.object;
            try std.testing.expectEqualStrings("encoder", embedding.get("model").?.string);
            try std.testing.expectEqual(@as(i64, 2), embedding.get("dimensions").?.integer);
            try std.testing.expect(!embedding.get("execute").?.bool);
            try std.testing.expect(embedding.get("allow_partial").?.bool);
            try std.testing.expect(!embedding.contains("client_value"));
            const text = chunker.get("text").?.object;
            try std.testing.expectEqual(@as(i64, 32), text.get("min_chars").?.integer);
            try std.testing.expectEqual(@as(i64, 64), text.get("target_tokens").?.integer);
            try std.testing.expect(!text.contains("client_value"));
            try std.testing.expect(!public_index_contract.createdFieldValueMatches(.chunker_text, "min_chars", .{ .string = "32" }));
            const policy = chunker.get("policy").?.object;
            try std.testing.expectEqual(@as(i64, 8), policy.get("max_frames").?.integer);
            try std.testing.expect(!policy.contains("target_tokens"));
            try std.testing.expect(!policy.contains("settings"));
        }

        test "public index config encoders preserve named media outputs with closed nested schemas" {
            const a = std.testing.allocator;
            const config =
                \\{"type":"embeddings","dimension":2,"chunker":{"provider":"antfly","model":"model-aware","outputs":{"boundary_model":"embedding","api_key":"private-root","targets":[{"name":"embedding","kind":"embedding","model":"encoder","dimensions":2,"execute":false,"required":true,"task_type":"RETRIEVAL_DOCUMENT","settings":{"token":"private-settings"}},{"name":"transcript","kind":"transcribe","model":"asr","language":"en","diarization":{},"api_key":"private-target"},{"name":"labels","kind":"classify","model":"classifier","top_k":3,"skip_windows":[{"ordinal":18446744073709551615,"sub_index":4294967295,"client_value":"private-window"}]},{"name":"speakers","kind":"diarize","model":"speaker","diarization":{"model":"speaker","model_identity":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","max_speakers":4,"api_key":"private-key","settings":{"secret":"private-setting"}}}]}}}
            ;
            const encoded = try encodeCreatedIndexConfig(a, "media", config);
            defer a.free(encoded);
            var decoded = try ant_json.parseFromSlice(ant_json.Value, a, encoded, .{});
            defer decoded.deinit();
            const outputs = decoded.value.object.get("chunker").?.object.get("outputs").?;
            const actual = try std.json.Stringify.valueAlloc(a, outputs, .{});
            defer a.free(actual);
            try ant_json.testing.expectEqualJsonText(a,
                \\{"boundary_model":"embedding","targets":[{"name":"embedding","kind":"embedding","model":"encoder","dimensions":2,"execute":false,"required":true,"task_type":"RETRIEVAL_DOCUMENT"},{"name":"transcript","kind":"transcribe","model":"asr","language":"en","diarization":{}},{"name":"labels","kind":"classify","model":"classifier","top_k":3,"skip_windows":[{"ordinal":18446744073709551615,"sub_index":4294967295}]},{"name":"speakers","kind":"diarize","model":"speaker","diarization":{"model":"speaker","model_identity":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","max_speakers":4}}]}
            , actual);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "private-") == null);
            // The optional nested model has no minLength in the public schema.
            try std.testing.expect(public_index_contract.createdFieldValueMatches(.chunker_diarization, "model", .{ .string = "" }));
            try std.testing.expect(!public_index_contract.createdFieldValueMatches(.chunker_diarization, "max_speakers", .{ .integer = 0 }));
            try std.testing.expect(!public_index_contract.createdFieldValueMatches(.chunker_diarization, "max_speakers", .{ .integer = 9 }));
            // The `diarize: bool` shorthand and the CAM++ fields are gone.
            try std.testing.expect(!public_index_contract.createdFieldValueMatches(.chunker_output_target, "diarize", .{ .bool = true }));
            try std.testing.expect(!public_index_contract.createdFieldValueMatches(.chunker_diarization, "similarity_threshold", .{ .float = 1.1 }));

            // A persisted malformed required target cannot become a partial
            // public output recipe. Keep the surrounding valid chunker config.
            for ([_][]const u8{
                \\{"boundary_model":"embedding","targets":[]}
                ,
                \\{"boundary_model":"embedding","targets":[{"name":"bad","kind":"unknown","model":"encoder"}]}
                ,
                \\{"boundary_model":"embedding","targets":[{"name":"bad","kind":"embedding"}]}
                ,
            }) |invalid| {
                const bad = try std.fmt.allocPrint(a, "{{\"type\":\"embeddings\",\"dimension\":2,\"chunker\":{{\"provider\":\"antfly\",\"outputs\":{s}}}}}", .{invalid});
                defer a.free(bad);
                const response = try encodeCreatedIndexConfig(a, "media", bad);
                defer a.free(response);
                var parsed = try ant_json.parseFromSlice(ant_json.Value, a, response, .{});
                defer parsed.deinit();
                try std.testing.expect(!parsed.value.object.get("chunker").?.object.contains("outputs"));
            }
        }

        test "public index config encoders redact nested credentials" {
            const indexes_json =
                \\{"embed_idx":{"type":"embeddings","dimension":384,"source_artifact_name":{"client_value":"private-root-value"},"embedder":{"provider":"openai","model":"text-embedding-3-small","models":{"client_value":"private-models-value"},"api_key":"sk-private","secret_key":"private-secret-key","url":"https://alice:private-password@example.com/v1","endpoint":"https://example.com/v1?auth=private-endpoint-auth","base_url":"https://example.com/oauth/callback#access_token=private-fragment-token","client_value":"private-unknown-field","settings":{"opaque":"private-nested-value"}},"summarizer":{"provider":"gemini","model":"gemini-2.5-flash","api_key":"${secret:gemini_key}","api_url":"https://example.com/v1?access%5Fkey%5Fid=private-url-key"},"chunker":{"provider":"antfly","model":"fixed","api_url":"https://chunker.example.com","store_chunks":true,"max_chunks":50,"threshold":0.75,"client_value":"private-chunker-value","text":{"target_tokens":500,"overlap_tokens":50,"separator":"---","client_value":"private-text-value"},"audio":{"window_duration_ms":30000,"overlap_duration_ms":500,"client_value":"private-audio-value"},"full_text_index":{"analyzer":"standard"}},"execution":{"embedding":{"batch_items":32,"batch_bytes":{"client_value":"private-batch-value"},"client_value":"private-execution-value"},"chunking":"private-malformed-policy","settings":{"opaque":"private-execution-settings"}},"enrichments":[{"name":"asset_v1","kind":"asset","content_type":{"client_value":"private-content-type"},"client_value":"private-enrichment-value","producer_json":"{\"provider\":\"s3\",\"secret_access_key\":\"unknown-provider-secret\",\"access_token\":\"private-token\",\"headers\":{\"Authorization\":\"Bearer private-auth\",\"X-Auth\":\"future-private-header\",\"Accept\":\"text/html\"},\"format\":\"html\"}","execution":{"batch_items":4,"settings":{"opaque":"private-policy-settings"}}}]}}
            ;

            const encoded_single = (try encodeSingleIndexConfig(std.testing.allocator, indexes_json, "embed_idx")).?;
            defer std.testing.allocator.free(encoded_single);
            try ant_json.testing.expectEqualJsonText(
                std.testing.allocator,
                "{\"name\":\"embed_idx\",\"type\":\"embeddings\",\"publication_policy\":\"progressive\",\"dimension\":384,\"embedder\":{\"provider\":\"openai\",\"model\":\"text-embedding-3-small\"},\"summarizer\":{\"provider\":\"gemini\",\"model\":\"gemini-2.5-flash\"},\"chunker\":{\"provider\":\"antfly\",\"model\":\"fixed\",\"api_url\":\"https://chunker.example.com\",\"store_chunks\":true,\"max_chunks\":50,\"threshold\":0.75,\"text\":{\"target_tokens\":500,\"overlap_tokens\":50,\"separator\":\"---\"},\"audio\":{\"window_duration_ms\":30000,\"overlap_duration_ms\":500},\"full_text_index\":{\"analyzer\":\"standard\"}},\"execution\":{\"embedding\":{\"batch_items\":32}},\"enrichments\":[{\"name\":\"asset_v1\",\"kind\":\"asset\",\"execution\":{\"batch_items\":4}}]}",
                encoded_single,
            );

            const created = try encodeCreatedIndexConfig(std.testing.allocator, "embed_idx", indexes_json[13 .. indexes_json.len - 1]);
            defer std.testing.allocator.free(created);
            try ant_json.testing.expectEqualJsonText(
                std.testing.allocator,
                "{\"name\":\"embed_idx\",\"type\":\"embeddings\",\"publication_policy\":\"progressive\",\"dimension\":384,\"embedder\":{\"provider\":\"openai\",\"model\":\"text-embedding-3-small\"},\"summarizer\":{\"provider\":\"gemini\",\"model\":\"gemini-2.5-flash\"},\"chunker\":{\"provider\":\"antfly\",\"model\":\"fixed\",\"api_url\":\"https://chunker.example.com\",\"store_chunks\":true,\"max_chunks\":50,\"threshold\":0.75,\"text\":{\"target_tokens\":500,\"overlap_tokens\":50,\"separator\":\"---\"},\"audio\":{\"window_duration_ms\":30000,\"overlap_duration_ms\":500},\"full_text_index\":{\"analyzer\":\"standard\"}},\"execution\":{\"embedding\":{\"batch_items\":32}},\"enrichments\":[{\"name\":\"asset_v1\",\"kind\":\"asset\",\"execution\":{\"batch_items\":4}}]}",
                created,
            );
        }

        test "public index config encoders retain credential-free provider urls" {
            const config =
                \\{"type":"embeddings","dimension":384,"embedder":{"provider":"openai","model":"text-embedding-3-small","url":"https://api.example.com/v1?api-version=2026-08-01#documentation","endpoint":"https://gateway.example.com/v1?region=us-west-2"}}
            ;
            const created = try encodeCreatedIndexConfig(std.testing.allocator, "embed_idx", config);
            defer std.testing.allocator.free(created);
            try ant_json.testing.expectEqualJsonText(
                std.testing.allocator,
                "{\"name\":\"embed_idx\",\"type\":\"embeddings\",\"publication_policy\":\"progressive\",\"dimension\":384,\"embedder\":{\"provider\":\"openai\",\"model\":\"text-embedding-3-small\",\"url\":\"https://api.example.com/v1?api-version=2026-08-01#documentation\"}}",
                created,
            );
        }

        test "public index config encoders omit root write-only producer documents" {
            const config =
                \\{"type":"embeddings","external":true,"dimension":384,"producer_json":"{\"secret_access_key\":\"private\"}","future_provider_secret":"private-too"}
            ;
            const created = try encodeCreatedIndexConfig(std.testing.allocator, "embed_idx", config);
            defer std.testing.allocator.free(created);
            try ant_json.testing.expectEqualJsonText(
                std.testing.allocator,
                "{\"name\":\"embed_idx\",\"type\":\"embeddings\",\"external\":true,\"dimension\":384}",
                created,
            );
        }

        test "created graph index response projects closed nested schemas" {
            const config =
                \\{"type":"graph","template":{"client_value":"private-root-value"},"source":{"artifact":"relations_v1","path":"$.relations[*]","format":{"client_value":"private-format-value"},"client_value":"private-source-value","settings":{"opaque":"private-source-settings"},"nodes":{"model":"document","target":"{{ _item.target.text }}","client_value":"private-node-value"},"edge":{"type":"{{ _item.predicate }}","weight":0.75,"metadata":{"source":"extractor","api_key":"private-metadata-key","nested":{"label":"public","authorization":"private-authorization"}},"client_value":"private-edge-mapping-value"},"context":{"doc_fields":["title","body"],"client_value":"private-context-value"}},"artifact":{"name":"relations_v1","kind":"asset","source":{"type":"template","value":"{{ body }}","client_value":"private-source-value"},"content_type":{"client_value":"private-content-type"},"producer_json":{"provider":"private","api_key":"private-key"},"execution":{"batch_items":8,"settings":{"opaque":"private-execution-settings"}},"client_value":"private-artifact-value","settings":{"opaque":"private-artifact-settings"}},"algebraic_planning":{"bounded_traversal":{"law":"provenance_semiring","enabled":true,"client_value":"private-bounded-value"},"client_value":"private-planning-value"},"edge_types":[{"name":"mentions","field":"relations","topology":"graph","max_weight":0.9,"min_weight":0,"allow_self_loops":false,"required_metadata":["source","confidence"],"client_value":"private-edge-value"},{"name":"malformed","required_metadata":{"client_value":"private-metadata-value"}},{"name":{"client_value":"private-required-value"}}],"resolvers":["private-malformed-resolver",{"name":"kg","table":"entities","source_artifact":"relations_v1","resolution_artifact":"resolution_v1","key_template":"{{label}}","candidate_search":"prefix","candidate_limit":{"client_value":"private-limit-value"},"client_value":"private-resolver-value","settings":{"opaque":"private-resolver-settings"}}]}
            ;
            const expected =
                \\{"name":"relations_graph","type":"graph","sources":[{"artifact":"relations_v1","path":"$.relations[*]","nodes":{"model":"document","target":"{{ _item.target.text }}"},"edge":{"type":"{{ _item.predicate }}","weight":0.75,"metadata":{"source":"extractor","nested":{"label":"public"}}},"context":{"doc_fields":["title","body"]}}],"artifact":{"name":"relations_v1","kind":"asset","source":{"type":"template","value":"{{ body }}"},"execution":{"batch_items":8}},"algebraic_planning":{"bounded_traversal":{"law":"provenance_semiring"}},"edge_types":[{"name":"mentions","field":"relations","topology":"graph","max_weight":0.9,"min_weight":0,"allow_self_loops":false,"required_metadata":["source","confidence"]},{"name":"malformed"}],"resolvers":[{"name":"kg","table":"entities","source_artifact":"relations_v1","resolution_artifact":"resolution_v1","key_template":"{{label}}","candidate_search":"prefix"}]}
            ;
            const created = try encodeCreatedIndexConfig(std.testing.allocator, "relations_graph", config);
            defer std.testing.allocator.free(created);
            try ant_json.testing.expectEqualJsonText(std.testing.allocator, expected, created);

            const indexes_json = "{\"relations_graph\":" ++ config ++ "}";
            const stored = (try encodeSingleIndexConfig(std.testing.allocator, indexes_json, "relations_graph")).?;
            defer std.testing.allocator.free(stored);
            try ant_json.testing.expectEqualJsonText(std.testing.allocator, expected, stored);
        }

        test "graph topology promotion keeps accepted edge incarnation until a producer changes" {
            var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
            defer arena.deinit();
            const a = arena.allocator();
            const old = try addIndexToTableIndexesJson(a, "{}", "g",
                \\{"type":"graph","edge_types":[{"name":"r","field":"parents"}]}
            );
            const promoted = try addIndexToTableIndexesJson(a, old, "g",
                \\{"type":"graph","edge_types":[{"name":"r","field":"parents","topology":"dag"}]}
            );
            const replaced = try addIndexToTableIndexesJson(a, old, "g",
                \\{"type":"graph","edge_types":[{"name":"r","field":"new_parents","topology":"dag"}]}
            );
            const original = coverage_policy_mod.incarnation((try lookupSingleIndexConfig(a, old, "g")).?.config).?;
            try std.testing.expectEqual(original, coverage_policy_mod.incarnation((try lookupSingleIndexConfig(a, promoted, "g")).?.config).?);
            try std.testing.expect(original != coverage_policy_mod.incarnation((try lookupSingleIndexConfig(a, replaced, "g")).?.config).?);
        }

        test "identical index mutation retries preserve coverage incarnation" {
            const alloc = std.testing.allocator;
            const requested = "{\"type\":\"embeddings\",\"external\":true,\"dimension\":384}";
            const first = try addIndexToTableIndexesJson(alloc, tables_api.default_indexes_json, "embed_idx", requested);
            defer alloc.free(first);
            const retried = try addIndexToTableIndexesJson(
                alloc,
                first,
                "embed_idx",
                "{\"dimension\":384,\"external\":true,\"type\":\"embeddings\"}",
            );
            defer alloc.free(retried);

            var first_lookup = (try lookupSingleIndexConfig(alloc, first, "embed_idx")).?;
            defer first_lookup.deinit();
            var retried_lookup = (try lookupSingleIndexConfig(alloc, retried, "embed_idx")).?;
            defer retried_lookup.deinit();
            const first_incarnation = coverage_policy_mod.incarnation(first_lookup.config) orelse return error.TestUnexpectedResult;
            try std.testing.expectEqual(first_incarnation, coverage_policy_mod.incarnation(retried_lookup.config).?);

            const tuned = try addIndexToTableIndexesJson(
                alloc,
                retried,
                "embed_idx",
                "{\"type\":\"embeddings\",\"external\":true,\"dimension\":384,\"execution\":{\"embedding\":{\"batch_items\":64}}}",
            );
            defer alloc.free(tuned);
            var tuned_lookup = (try lookupSingleIndexConfig(alloc, tuned, "embed_idx")).?;
            defer tuned_lookup.deinit();
            try std.testing.expectEqual(first_incarnation, coverage_policy_mod.incarnation(tuned_lookup.config).?);
            try std.testing.expect(tuned_lookup.config.object.get("execution") != null);

            const changed = try addIndexToTableIndexesJson(
                alloc,
                tuned,
                "embed_idx",
                "{\"type\":\"embeddings\",\"external\":true,\"dimension\":768}",
            );
            defer alloc.free(changed);
            var changed_lookup = (try lookupSingleIndexConfig(alloc, changed, "embed_idx")).?;
            defer changed_lookup.deinit();
            try std.testing.expect(first_incarnation != coverage_policy_mod.incarnation(changed_lookup.config).?);
        }

        test "public index config encoders preserve enrichment objects on read" {
            // Based on the document import GET /indexes response that failed the v0.2
            // SDK decoder: document_vectors and document_text returned enrichment
            // names instead of CreatedEnrichmentConfig objects. Reconstruct the stored
            // inline definitions and use synthetic producer credentials for redaction.
            const indexes_json =
                \\{"full_text_index_v0":{"type":"full_text"},"document_text":{"type":"full_text","field":"text","sources":[{"artifact":"document_chunks_v1"}],"enrichments":[{"name":"document_units_v1","kind":"asset","field":"url","producer_json":"{\"api_key\":\"do-not-return\"}"},{"name":"document_chunks_v1","kind":"chunk","field":"text","source_artifact_name":"document_units_v1","chunk_size":512,"chunk_overlap":50}]},"document_vectors":{"type":"embeddings","dimension":512,"distance_metric":"cosine","embedder":{"provider":"antfly","model":"antflydb/clipclap","api_url":"http://inference.example:8080","api_key":"do-not-return"},"sources":[{"artifact":"document_vectors"}],"enrichments":[{"name":"document_vectors","kind":"embedding","field":"text","source_artifact_name":"document_chunks_v1","expected_dims":512,"producer_json":"{\"api_key\":\"do-not-return\"}"}]}}
            ;
            const snapshot: metadata_api.AdminSnapshot = .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "docs",
                    .indexes_json = indexes_json,
                    .placement_role = "data",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };

            const encoded_list = (try encodeIndexList(std.testing.allocator, &snapshot, "docs", null)).?;
            defer std.testing.allocator.free(encoded_list);
            const PublicIndexStatus = struct { config: indexes_openapi.CreatedIndex };
            var listed = try std.json.parseFromSlice([]const PublicIndexStatus, std.testing.allocator, encoded_list, .{ .ignore_unknown_fields = true });
            defer listed.deinit();
            try std.testing.expectEqual(@as(usize, 3), listed.value.len);
            try std.testing.expect(listed.value[0].config.created_full_text_index.enrichments == null);
            const text_config = listed.value[1].config.created_full_text_index;
            try std.testing.expectEqual(@as(usize, 2), text_config.enrichments.?.len);
            try std.testing.expectEqualStrings("document_units_v1", text_config.enrichments.?[0].name);
            try std.testing.expectEqual(indexes_openapi.EnrichmentKind.asset, text_config.enrichments.?[0].kind);
            try std.testing.expectEqualStrings("document_chunks_v1", text_config.enrichments.?[1].name);
            try std.testing.expectEqual(indexes_openapi.EnrichmentKind.chunk, text_config.enrichments.?[1].kind);
            try std.testing.expectEqualStrings("document_units_v1", text_config.enrichments.?[1].source_artifact_name.?);
            try std.testing.expectEqualStrings("document_chunks_v1", text_config.sources.?[0].artifact);
            const vector_config = listed.value[2].config.created_embeddings_index;
            try std.testing.expectEqual(@as(usize, 1), vector_config.enrichments.?.len);
            try std.testing.expectEqualStrings("document_vectors", vector_config.enrichments.?[0].name);
            try std.testing.expectEqual(indexes_openapi.EnrichmentKind.embedding, vector_config.enrichments.?[0].kind);
            try std.testing.expectEqualStrings("document_chunks_v1", vector_config.enrichments.?[0].source_artifact_name.?);
            try std.testing.expectEqual(@as(?i64, 512), vector_config.enrichments.?[0].expected_dims);
            try std.testing.expectEqualStrings("document_vectors", vector_config.sources.?[0].artifact);
            try std.testing.expect(std.mem.indexOf(u8, encoded_list, "producer_json") == null);
            try std.testing.expect(std.mem.indexOf(u8, encoded_list, "do-not-return") == null);

            const encoded_map = try encodeIndexConfigMap(std.testing.allocator, indexes_json);
            defer std.testing.allocator.free(encoded_map);
            var configs = try std.json.parseFromSlice(std.json.ArrayHashMap(indexes_openapi.CreatedIndex), std.testing.allocator, encoded_map, .{});
            defer configs.deinit();
            for (listed.value) |listed_index| {
                const expected = try std.json.Stringify.valueAlloc(std.testing.allocator, listed_index.config, .{ .emit_null_optional_fields = false });
                defer std.testing.allocator.free(expected);
                var value = try ant_json.parseFromSlice(ant_json.Value, std.testing.allocator, expected, .{});
                defer value.deinit();
                const name = value.value.object.get("name").?.string;

                const encoded_single = (try encodeSingleIndex(std.testing.allocator, &snapshot, "docs", name, null)).?;
                defer std.testing.allocator.free(encoded_single);
                var single = try std.json.parseFromSlice(PublicIndexStatus, std.testing.allocator, encoded_single, .{ .ignore_unknown_fields = true });
                defer single.deinit();
                try std.testing.expectEqualDeep(listed_index.config, single.value.config);
                try std.testing.expectEqualDeep(listed_index.config, configs.value.map.get(name).?);

                const stored = (try storedIndexConfigJsonAlloc(std.testing.allocator, indexes_json, name)).?;
                defer std.testing.allocator.free(stored);
                const created = try encodeCreatedIndexConfig(std.testing.allocator, name, stored);
                defer std.testing.allocator.free(created);
                try ant_json.testing.expectEqualJsonText(std.testing.allocator, expected, created);
            }
        }

        test "single index config encoder isolates requested index" {
            const encoded = (try encodeSingleIndexConfig(
                std.testing.allocator,
                "{\"full_text_index_v0\":{},\"semantic_chunked_idx\":{\"field\":\"body\",\"dimension\":3}}",
                "full_text_index_v0",
            )).?;
            defer std.testing.allocator.free(encoded);
            try std.testing.expectEqualStrings(
                "{\"name\":\"full_text_index_v0\",\"type\":\"full_text\"}",
                encoded,
            );
        }

        test "single index config encoder infers shorthand embeddings type" {
            const encoded = (try encodeSingleIndexConfig(
                std.testing.allocator,
                "{\"semantic_chunked_idx\":{\"field\":\"body\",\"dimension\":3,\"chunker\":{\"provider\":\"antfly\"}}}",
                "semantic_chunked_idx",
            )).?;
            defer std.testing.allocator.free(encoded);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"name\":\"semantic_chunked_idx\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"type\":\"embeddings\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"dimension\":3") != null);
        }

        test "single index helpers use default index metadata when indexes_json is empty" {
            const snapshot = metadata_api.AdminSnapshot{
                .status = .{ .metadata_group_id = 0, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "docs",
                    .indexes_json = "",
                    .placement_role = "data",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };

            const encoded_status = (try encodeSingleIndex(
                std.testing.allocator,
                &snapshot,
                "docs",
                "full_text_index_v0",
                null,
            )).?;
            defer std.testing.allocator.free(encoded_status);
            try std.testing.expect(std.mem.indexOf(u8, encoded_status, "\"name\":\"full_text_index_v0\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded_status, "\"type\":\"full_text\"") != null);

            const encoded_list = (try encodeIndexList(std.testing.allocator, &snapshot, "docs", null)).?;
            defer std.testing.allocator.free(encoded_list);
            try std.testing.expect(std.mem.indexOf(u8, encoded_list, "\"name\":\"full_text_index_v0\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded_list, "\"type\":\"full_text\"") != null);

            const encoded_config = (try encodeSingleIndexConfig(
                std.testing.allocator,
                "",
                "full_text_index_v0",
            )).?;
            defer std.testing.allocator.free(encoded_config);
            try std.testing.expectEqualStrings(
                "{\"name\":\"full_text_index_v0\",\"type\":\"full_text\"}",
                encoded_config,
            );
        }

        test "index metadata helpers add and remove entries" {
            const added = try addIndexToTableIndexesJson(std.testing.allocator, "{\"default\":{\"type\":\"full_text\"}}", "embed_idx", "{\"type\":\"embeddings\",\"dimension\":384}");
            defer std.testing.allocator.free(added);
            try std.testing.expect(std.mem.indexOf(u8, added, "\"embed_idx\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, added, "\"dimension\":384") != null);

            const removed = (try removeIndexFromTableIndexesJson(std.testing.allocator, added, "default")).?;
            defer std.testing.allocator.free(removed);
            try std.testing.expect(std.mem.indexOf(u8, removed, "\"default\"") == null);
            try std.testing.expect(std.mem.indexOf(u8, removed, "\"embed_idx\"") != null);
        }

        test "index metadata helpers add replace and remove enrichments" {
            const added = try addEnrichmentToTableIndexesJson(
                std.testing.allocator,
                "{\"default\":{\"type\":\"full_text\"}}",
                "memory_embed",
                "{\"name\":\"memory_embed\",\"kind\":\"embedding\",\"field\":\"body\",\"expected_dims\":384}",
            );
            defer std.testing.allocator.free(added);
            try std.testing.expect(std.mem.indexOf(u8, added, "\"enrichments\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, added, "\"memory_embed\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, added, "\"default\"") != null);

            const replaced = try addEnrichmentToTableIndexesJson(
                std.testing.allocator,
                added,
                "memory_embed",
                "{\"name\":\"memory_embed\",\"kind\":\"embedding\",\"field\":\"summary\",\"expected_dims\":384}",
            );
            defer std.testing.allocator.free(replaced);
            try std.testing.expect(std.mem.indexOf(u8, replaced, "\"summary\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, replaced, "\"body\"") == null);

            const removed = (try removeEnrichmentFromTableIndexesJson(std.testing.allocator, replaced, "memory_embed")).?;
            defer std.testing.allocator.free(removed);
            try std.testing.expect(std.mem.indexOf(u8, removed, "\"memory_embed\"") == null);
            try std.testing.expect(std.mem.indexOf(u8, removed, "\"default\"") != null);
        }

        test "artifact replacement retains exact legacy producer bytes in the persisted catalog" {
            const a = std.testing.allocator;
            const pinned = "reader@bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
            const old = "{ \"type\":\"document_extraction\", \"config\":{\"ocr\":{\"reader\":{\"model\":\"" ++ pinned ++ "\",\"provider\":\"antfly\",\"url\":\"https://public.test/ai/v1\"}}}}";
            const declaration = .{ .name = "units", .kind = "asset", .field = "url", .producer_json = old };
            const catalog = try std.json.Stringify.valueAlloc(a, .{ .text = .{ .type = "full_text", .enrichments = .{declaration} } }, .{});
            defer a.free(catalog);
            const new = "{\"type\":\"document_extraction\",\"config\":{\"ocr\":{\"reader\":{\"provider\":\"antfly\",\"model\":\"" ++ pinned ++ "\"}}}}";
            const replacement = try std.json.Stringify.valueAlloc(a, .{ .name = "units", .kind = "asset", .field = "url", .producer_json = new }, .{});
            defer a.free(replacement);
            const result = try addEnrichmentWithProviderBinding(a, catalog, "units", replacement, try @import("httpx").EquivalentRoute.init("https://public.test/ai/v1", "https://private.test/ai/v1"), false);
            defer a.free(result.indexes_json);
            defer a.free(result.enrichment_json);
            var local = try ant_json.parseFromSlice(ant_json.Value, a, result.enrichment_json, .{});
            defer local.deinit();
            try std.testing.expectEqualStrings(old, local.value.object.get("producer_json").?.string);
            var reopened = try ant_json.parseFromSlice(ant_json.Value, a, result.indexes_json, .{});
            defer reopened.deinit();
            const inline_defs = reopened.value.object.get("text").?.object.get("enrichments").?;
            for ([_]std.json.Value{ inline_defs, reopened.value.object.get("enrichments").? }) |defs| {
                try std.testing.expectEqualStrings(old, defs.array.items[0].object.get("producer_json").?.string);
            }
        }

        test "artifact replacement repairs obsolete inline extraction without dropping its index" {
            const alloc = std.testing.allocator;
            const original =
                \\{"document_text":{"type":"full_text","sources":[{"artifact":"chunks"}],"enrichments":[{"name":"units","kind":"asset","field":"url","producer_json":"{\"type\":\"document_extraction\",\"config\":{\"ocr_fallback\":true}}"},{"name":"chunks","kind":"chunk","field":"text","source_artifact_name":"units","chunk_size":512}]}}
            ;
            const repaired = try addEnrichmentToTableIndexesJson(alloc, original, "units",
                \\{"name":"units","kind":"asset","field":"url","content_type":"application/json","producer_json":"{\"type\":\"document_extraction\",\"config\":{}}"}
            );
            defer alloc.free(repaired);
            try validateArtifactEnrichmentsForTableIndexesJson(alloc, repaired);
            try std.testing.expect(std.mem.indexOf(u8, repaired, "ocr_fallback") == null);
            try std.testing.expect(std.mem.indexOf(u8, repaired, "chunks") != null);
            try std.testing.expect(std.mem.indexOf(u8, repaired, "document_text") != null);
            var parsed = try ant_json.parseFromSlice(ant_json.Value, alloc, repaired, .{});
            defer parsed.deinit();
            try std.testing.expectEqual(@as(usize, 1), parsed.value.object.get("enrichments").?.array.items.len);
            const policy_only = try addEnrichmentToTableIndexesJson(alloc, repaired, "units",
                \\{"name":"units","kind":"asset","field":"url","content_type":"application/json","execution":{"max_output_tokens_per_item":8192}}
            );
            defer alloc.free(policy_only);
            try validateArtifactEnrichmentsForTableIndexesJson(alloc, policy_only);
            var policy_parsed = try ant_json.parseFromSlice(ant_json.Value, alloc, policy_only, .{});
            defer policy_parsed.deinit();
            const declaration = policy_parsed.value.object.get("enrichments").?.array.items[0];
            try std.testing.expectEqualStrings("{\"type\":\"document_extraction\",\"config\":{}}", declaration.object.get("producer_json").?.string);
            try std.testing.expectEqual(@as(i64, 8192), declaration.object.get("execution").?.object.get("max_output_tokens_per_item").?.integer);
            const dropped = (try removeIndexFromTableIndexesJson(alloc, repaired, "document_text")).?;
            defer alloc.free(dropped);
            try validateArtifactEnrichmentsForTableIndexesJson(alloc, dropped);
            try std.testing.expect(std.mem.indexOf(u8, dropped, "units") != null);
            const deleted = (try removeEnrichmentFromTableIndexesJson(alloc, dropped, "units")).?;
            defer alloc.free(deleted);
            try validateArtifactEnrichmentsForTableIndexesJson(alloc, deleted);
            try std.testing.expect(std.mem.indexOf(u8, deleted, "units") == null);
            // Inline copies must not silently resurrect a deleted producer.
            const dependent = (try removeEnrichmentFromTableIndexesJson(alloc, repaired, "units")).?;
            defer alloc.free(dependent);
            try std.testing.expectError(error.InvalidEnrichmentConfig, validateArtifactEnrichmentsForTableIndexesJson(alloc, dependent));
        }

        test "artifact replacement preserves inherited inline embedding producers" {
            const alloc = std.testing.allocator;
            const original =
                \\{"vectors":{"type":"embeddings","dimension":1536,"embedder":{"provider":"openai","model":"text-embedding-3-small","api_url":"https://embedding.example/v1","api_key":"${secret:embedding_key}"},"sources":[{"artifact":"vectors"}],"enrichments":[{"name":"vectors","kind":"embedding","field":"body","expected_dims":1536}]}}
            ;
            try validateArtifactEnrichmentsForTableIndexesJson(alloc, original);
            for ([_][]const u8{
                \\{"name":"vectors","kind":"embedding","field":"updated_body","expected_dims":1536}
                ,
                \\{"name":"vectors","kind":"embedding","field":"updated_body","expected_dims":1536,"producer_json":""}
            }) |replacement| {
                const updated = try addEnrichmentToTableIndexesJson(alloc, original, "vectors", replacement);
                defer alloc.free(updated);
                try validateArtifactEnrichmentsForTableIndexesJson(alloc, updated);
                var parsed = try ant_json.parseFromSlice(ant_json.Value, alloc, updated, .{});
                defer parsed.deinit();
                const producer = parsed.value.object.get("enrichments").?.array.items[0].object.get("producer_json").?;
                try std.testing.expect(producer == .string and producer.string.len > 0);
                try std.testing.expect(std.mem.indexOf(u8, producer.string, "embedding_key") == null);
                const configs = try collectArtifactEnrichmentsFromTableIndexesJson(alloc, updated);
                defer db_mod.types.freeEnrichmentConfigs(alloc, configs);
                try validateArtifactEnrichmentConfigDefinitions(alloc, configs);
                for (configs) |cfg| {
                    try std.testing.expectEqualStrings("updated_body", cfg.field);
                    try std.testing.expectEqualStrings(producer.string, cfg.producer_json);
                }
            }
        }

        test "index metadata validates artifact enrichment graph" {
            try std.testing.expectError(
                error.InvalidEnrichmentConfig,
                validateArtifactEnrichmentsForTableIndexesJson(
                    std.testing.allocator,
                    "{\"enrichments\":[{\"name\":\"chunks\",\"kind\":\"chunk\",\"chunk_size\":512}]}",
                ),
            );
            try std.testing.expectError(
                error.InvalidEnrichmentConfig,
                validateArtifactEnrichmentsForTableIndexesJson(
                    std.testing.allocator,
                    "{\"enrichments\":[{\"name\":\"chunks\",\"kind\":\"chunk\",\"field\":\"text\",\"source_artifact_name\":\"units\",\"chunk_size\":512}]}",
                ),
            );
            try validateArtifactEnrichmentsForTableIndexesJson(
                std.testing.allocator,
                "{\"enrichments\":[{\"name\":\"chunks\",\"kind\":\"chunk\",\"field\":\"text\",\"source_artifact_name\":\"units\",\"chunk_size\":512},{\"name\":\"units\",\"kind\":\"asset\",\"field\":\"url\"}]}",
            );
        }

        test "index metadata closes neighbor context graph index references at admission" {
            const conceptualizer =
                \\{"name":"conceptualize_v1","kind":"asset","field":"name","producer_json":"{\"type\":\"generator\",\"config\":{\"provider\":\"antfly\",\"model\":\"fixture\"}}","neighbor_context":{"graph_index":"taxonomy","edge_types":["started_by"],"direction":"out","limit":8}}
            ;
            // The referenced graph index exists on the same table: admitted.
            const valid = try std.fmt.allocPrint(
                std.testing.allocator,
                "{{\"taxonomy\":{{\"type\":\"graph\"}},\"enrichments\":[{s}]}}",
                .{conceptualizer},
            );
            defer std.testing.allocator.free(valid);
            try validateArtifactEnrichmentsForTableIndexesJson(std.testing.allocator, valid);
            // An unknown graph index is rejected at admission because the
            // runtime fails open with empty neighbors.
            const dangling = try std.fmt.allocPrint(
                std.testing.allocator,
                "{{\"enrichments\":[{s}]}}",
                .{conceptualizer},
            );
            defer std.testing.allocator.free(dangling);
            try std.testing.expectError(
                error.InvalidEnrichmentConfig,
                validateArtifactEnrichmentsForTableIndexesJson(std.testing.allocator, dangling),
            );
            // A same-named index of another kind does not satisfy the reference.
            const wrong_kind = try std.fmt.allocPrint(
                std.testing.allocator,
                "{{\"taxonomy\":{{\"type\":\"full_text\"}},\"enrichments\":[{s}]}}",
                .{conceptualizer},
            );
            defer std.testing.allocator.free(wrong_kind);
            try std.testing.expectError(
                error.InvalidEnrichmentConfig,
                validateArtifactEnrichmentsForTableIndexesJson(std.testing.allocator, wrong_kind),
            );
        }

        test "merged index metadata validates artifact consumer references" {
            const existing =
                \\{"enrichments":[{"name":"document_units_v1","kind":"asset","field":"url"},{"name":"document_chunks_v1","kind":"chunk","field":"text","source_artifact_name":"document_units_v1","chunk_size":512}]}
            ;
            const valid = try addIndexToTableIndexesJson(
                std.testing.allocator,
                existing,
                "document_vectors",
                "{\"type\":\"embeddings\",\"dimension\":3,\"sources\":[{\"artifact\":\"document_chunk_dense_v1\"}],\"enrichments\":[{\"name\":\"document_chunk_dense_v1\",\"kind\":\"embedding\",\"field\":\"text\",\"source_artifact_name\":\"document_chunks_v1\",\"expected_dims\":3}]}",
            );
            defer std.testing.allocator.free(valid);
            try validateArtifactEnrichmentsForTableIndexesJson(std.testing.allocator, valid);

            const singular_catalog =
                \\{"enrichments":[{"name":"document_units_v1","kind":"asset","field":"url"},{"name":"document_chunks_v1","kind":"chunk","field":"text","source_artifact_name":"document_units_v1","chunk_size":512},{"name":"document_chunk_dense_v1","kind":"embedding","field":"text","source_artifact_name":"document_chunks_v1","expected_dims":3}]}
            ;
            const valid_singular = try addIndexToTableIndexesJson(
                std.testing.allocator,
                singular_catalog,
                "document_vectors",
                "{\"type\":\"embeddings\",\"dimension\":3,\"embedding_name\":\"document_chunk_dense_v1\",\"source_artifact_name\":\"document_chunks_v1\"}",
            );
            defer std.testing.allocator.free(valid_singular);
            try validateArtifactEnrichmentsForTableIndexesJson(std.testing.allocator, valid_singular);

            const mismatched_singular = try addIndexToTableIndexesJson(
                std.testing.allocator,
                singular_catalog,
                "document_vectors",
                "{\"type\":\"embeddings\",\"dimension\":3,\"embedding_name\":\"document_chunk_dense_v1\",\"source_artifact_name\":\"wrong_chunks_v1\"}",
            );
            defer std.testing.allocator.free(mismatched_singular);
            try std.testing.expectError(
                error.InvalidEnrichmentConfig,
                validateArtifactEnrichmentsForTableIndexesJson(std.testing.allocator, mismatched_singular),
            );

            const missing_embedding = try addIndexToTableIndexesJson(
                std.testing.allocator,
                existing,
                "document_vectors",
                "{\"type\":\"embeddings\",\"dimension\":3,\"sources\":[{\"artifact\":\"missing_dense_v1\"}]}",
            );
            defer std.testing.allocator.free(missing_embedding);
            try std.testing.expectError(
                error.InvalidEnrichmentConfig,
                validateArtifactEnrichmentsForTableIndexesJson(std.testing.allocator, missing_embedding),
            );

            const missing_text = try addIndexToTableIndexesJson(
                std.testing.allocator,
                existing,
                "document_text",
                "{\"type\":\"full_text\",\"sources\":[{\"artifact\":\"missing_chunks_v1\"}]}",
            );
            defer std.testing.allocator.free(missing_text);
            try std.testing.expectError(
                error.InvalidEnrichmentConfig,
                validateArtifactEnrichmentsForTableIndexesJson(std.testing.allocator, missing_text),
            );

            const missing_graph = try addIndexToTableIndexesJson(
                std.testing.allocator,
                existing,
                "document_graph",
                "{\"type\":\"graph\",\"sources\":[{\"artifact\":\"missing_relations_v1\",\"nodes\":{\"model\":\"external\",\"target\":\"{{ _item.id }}\"}}]}",
            );
            defer std.testing.allocator.free(missing_graph);
            try std.testing.expectError(
                error.InvalidEnrichmentConfig,
                validateArtifactEnrichmentsForTableIndexesJson(std.testing.allocator, missing_graph),
            );

            const incompatible_vectors = try addIndexToTableIndexesJson(
                std.testing.allocator,
                "{\"enrichments\":[{\"name\":\"title_dense_v1\",\"kind\":\"embedding\",\"field\":\"title\",\"expected_dims\":3,\"vector_space\":\"search:v1\"},{\"name\":\"body_dense_v2\",\"kind\":\"embedding\",\"field\":\"body\",\"expected_dims\":3,\"vector_space\":\"search:v2\"}]}",
                "document_vectors",
                "{\"type\":\"embeddings\",\"dimension\":3,\"sources\":[{\"artifact\":\"title_dense_v1\"},{\"artifact\":\"body_dense_v2\"}]}",
            );
            defer std.testing.allocator.free(incompatible_vectors);
            try std.testing.expectError(
                error.InvalidEnrichmentConfig,
                validateArtifactEnrichmentsForTableIndexesJson(std.testing.allocator, incompatible_vectors),
            );

            try validateArtifactEnrichmentsForTableIndexesJson(std.testing.allocator,
                \\{
                \\  "enrichments":[
                \\    {"name":"title_dense_v1","kind":"embedding","field":"title","expected_dims":3,"producer_json":"{\"provider\":\"antfly\",\"model\":\"embed-v1\"}"},
                \\    {"name":"body_dense_v1","kind":"embedding","field":"body","expected_dims":3,"producer_json":"{ \"model\" : \"embed-v1\", \"provider\" : \"antfly\" }"}
                \\  ],
                \\  "document_vectors":{"type":"embeddings","dimension":3,"sources":[{"artifact":"title_dense_v1"},{"artifact":"body_dense_v1"}]}
                \\}
            );

            const dense_sparse_mismatch = try addIndexToTableIndexesJson(
                std.testing.allocator,
                "{\"enrichments\":[{\"name\":\"document_dense_v1\",\"kind\":\"embedding\",\"field\":\"body\",\"expected_dims\":3}]}",
                "document_sparse",
                "{\"type\":\"embeddings\",\"sparse\":true,\"embedding_name\":\"document_dense_v1\"}",
            );
            defer std.testing.allocator.free(dense_sparse_mismatch);
            try std.testing.expectError(
                error.InvalidEnrichmentConfig,
                validateArtifactEnrichmentsForTableIndexesJson(std.testing.allocator, dense_sparse_mismatch),
            );
        }

        test "embedding enrichment replacement retains ownership through allocation failures" {
            const Run = struct {
                fn run(alloc: std.mem.Allocator, item: std.json.Value) !void {
                    var config = try @import("antfly_local_sources").api_local_indexes.parseArtifactEnrichment(alloc, item, "effective");
                    defer config.deinit(alloc);
                    try std.testing.expectEqualStrings("effective", config.producer_json);
                }
            };
            const parsed = try ant_json.parseFromSlice(ant_json.Value, std.testing.allocator,
                \\{"name":"vectors","kind":"embedding","producer_json":"stored"}
            , .{});
            defer parsed.deinit();
            try std.testing.checkAllAllocationFailures(std.testing.allocator, Run.run, .{parsed.value});
        }

        test "multi-source embedding enrichments receive a shared semantic producer identity" {
            const configs = try collectArtifactEnrichmentsFromTableIndexesJson(std.testing.allocator,
                \\{"vectors":{"type":"embeddings","dimension":3,"embedder":{"provider":"openai","model":"embed-v1","url":"https://models.example/v1","api_key":"secret"},"sources":[{"artifact":"title_dense_v1"},{"artifact":"body_dense_v1"}],"enrichments":[{"name":"title_dense_v1","kind":"embedding","field":"title"},{"name":"body_dense_v1","kind":"embedding","field":"body"}]}}
            );
            defer db_mod.types.freeEnrichmentConfigs(std.testing.allocator, configs);

            try std.testing.expectEqual(@as(usize, 2), configs.len);
            try std.testing.expect(configs[0].producer_json.len > 0);
            try std.testing.expectEqualStrings(configs[0].producer_json, configs[1].producer_json);
            try std.testing.expect(std.mem.indexOf(u8, configs[0].producer_json, "embed-v1") != null);
            try std.testing.expect(std.mem.indexOf(u8, configs[0].producer_json, "secret") == null);

            const effective = try collectArtifactEnrichmentsFromTableIndexesJsonWithOptions(std.testing.allocator,
                \\{"vectors":{"type":"embeddings","dimension":3,"embedder":{"provider":"antfly","model":"embed-v1"},"sources":[{"artifact":"dense_v1"}],"enrichments":[{"name":"dense_v1","kind":"embedding","field":"body"}]}}
            , .{ .inference_api_url = "https://inference.example" });
            defer db_mod.types.freeEnrichmentConfigs(std.testing.allocator, effective);
            try std.testing.expectEqual(@as(usize, 1), effective.len);
            try std.testing.expect(std.mem.indexOf(u8, effective[0].producer_json, "https://inference.example/ai/v1") != null);
        }

        test "transcriber enrichment shorthand expands into a document extraction producer" {
            const configs = try collectArtifactEnrichmentsFromTableIndexesJson(std.testing.allocator,
                \\{"enrichments":[{"name":"call_transcripts","kind":"asset","field":"recording_url","transcriber":{"provider":"antfly","model":"openai/whisper-base","language_code":"en","timestamps":true}},{"name":"call_chunks","kind":"chunk","field":"text","source_artifact_name":"call_transcripts","chunk_size":256}]}
            );
            defer db_mod.types.freeEnrichmentConfigs(std.testing.allocator, configs);
            try std.testing.expectEqual(@as(usize, 2), configs.len);
            try std.testing.expectEqualStrings("application/json", configs[0].content_type);
            try std.testing.expectEqualStrings(
                "{\"type\":\"document_extraction\",\"config\":{\"transcription\":{\"transcriber\":{\"provider\":\"antfly\",\"model\":\"openai/whisper-base\",\"language_code\":\"en\",\"timestamps\":true}}}}",
                configs[0].producer_json,
            );
            try validateArtifactEnrichmentConfigs(std.testing.allocator, configs);

            // A chunk stream cannot hold transcripts, and the shorthand does
            // not combine with a hand-written producer.
            try std.testing.expectError(error.InvalidEnrichmentConfig, collectArtifactEnrichmentsFromTableIndexesJson(std.testing.allocator,
                \\{"enrichments":[{"name":"t","kind":"chunk","field":"url","chunk_size":8,"transcriber":{"provider":"antfly","model":"m"}}]}
            ));
            try std.testing.expectError(error.InvalidEnrichmentConfig, collectArtifactEnrichmentsFromTableIndexesJson(std.testing.allocator,
                \\{"enrichments":[{"name":"t","kind":"asset","field":"url","producer_json":"{\"type\":\"reader\",\"config\":{}}","transcriber":{"provider":"antfly","model":"m"}}]}
            ));
            try std.testing.expectError(error.InvalidEnrichmentConfig, collectArtifactEnrichmentsFromTableIndexesJson(std.testing.allocator,
                \\{"enrichments":[{"name":"t","kind":"asset","field":"url","transcriber":{"model":"m"}}]}
            ));
        }

        test "asset enrichment may consume another asset artifact" {
            // A valid producer-consumer chain admits.
            try validateArtifactEnrichmentsForTableIndexesJson(std.testing.allocator,
                \\{"enrichments":[{"name":"summary_text","kind":"asset","field":"summary"},{"name":"summary_echo","kind":"asset","source_artifact_name":"summary_text"}]}
            );
            // Self-reference is the one-hop cycle.
            try std.testing.expectError(error.InvalidEnrichmentConfig, validateArtifactEnrichmentsForTableIndexesJson(std.testing.allocator,
                \\{"enrichments":[{"name":"loop","kind":"asset","source_artifact_name":"loop"}]}
            ));
            // A two-hop cycle never terminates and is rejected.
            try std.testing.expectError(error.InvalidEnrichmentConfig, validateArtifactEnrichmentsForTableIndexesJson(std.testing.allocator,
                \\{"enrichments":[{"name":"a","kind":"asset","source_artifact_name":"b"},{"name":"b","kind":"asset","source_artifact_name":"a"}]}
            ));
            // The upstream must be an admitted asset.
            try std.testing.expectError(error.InvalidEnrichmentConfig, validateArtifactEnrichmentsForTableIndexesJson(std.testing.allocator,
                \\{"enrichments":[{"name":"echo","kind":"asset","source_artifact_name":"missing"}]}
            ));
            // A field selects structured produced bytes; retain both parts of
            // that lineage rather than mistaking it for a primary-row field.
            const selected =
                \\{"enrichments":[{"name":"summary_text","kind":"asset","field":"summary"},{"name":"echo","kind":"asset","field":"summary","source_artifact_name":"summary_text"}]}
            ;
            try validateArtifactEnrichmentsForTableIndexesJson(std.testing.allocator, selected);
            const configs = try collectArtifactEnrichmentsFromTableIndexesJson(std.testing.allocator, selected);
            defer db_mod.types.freeEnrichmentConfigs(std.testing.allocator, configs);
            try std.testing.expectEqualStrings("summary", configs[1].field);
            try std.testing.expectEqualStrings("summary_text", configs[1].source_artifact_name);
            // Media-locator producers dereference the source as a URL and
            // stay closed to artifact consumption.
            try std.testing.expectError(error.InvalidEnrichmentConfig, validateArtifactEnrichmentsForTableIndexesJson(std.testing.allocator,
                \\{"enrichments":[{"name":"summary_text","kind":"asset","field":"summary"},{"name":"echo","kind":"asset","source_artifact_name":"summary_text","producer_json":"{\"type\":\"reader\",\"config\":{}}"}]}
            ));
        }

        test "index metadata rejects artifact enrichment deletion with dependents" {
            const indexes_json = "{\"enrichments\":[{\"name\":\"units\",\"kind\":\"asset\",\"field\":\"url\"},{\"name\":\"chunks\",\"kind\":\"chunk\",\"field\":\"text\",\"source_artifact_name\":\"units\",\"chunk_size\":512}]}";
            const removed = (try removeEnrichmentFromTableIndexesJson(std.testing.allocator, indexes_json, "units")).?;
            defer std.testing.allocator.free(removed);
            try std.testing.expectError(
                error.InvalidEnrichmentConfig,
                validateArtifactEnrichmentsForTableIndexesJson(std.testing.allocator, removed),
            );
        }

        test "runtime status media output counters aggregate saturating and omit unavailable rolling upgrade observations" {
            const alloc = std.testing.allocator;
            var aggregate = db_mod.types.EnrichmentStats{};
            aggregateEnrichmentStats(&aggregate, .{ .output_counts = .{ .embedding = .{ .complete = 4 } } }, true);
            aggregateEnrichmentStats(&aggregate, .{ .output_counts = .{ .embedding = .{ .complete = 3 }, .transcribe = .{ .terminal = 1 } } }, false);
            try std.testing.expectEqual(@as(u64, 7), aggregate.output_counts.embedding.complete);
            var out = std.ArrayListUnmanaged(u8).empty;
            defer out.deinit(alloc);
            try appendEnrichmentRuntimeStatus(alloc, &out, aggregate);
            var parsed = try ant_json.parseFromSlice(ant_json.Value, alloc, out.items, .{});
            defer parsed.deinit();
            try std.testing.expect(parsed.value.object.contains("output_counts"));
            aggregateEnrichmentStats(&aggregate, .{ .output_counts_available = false }, false);
            out.clearRetainingCapacity();
            try appendEnrichmentRuntimeStatus(alloc, &out, aggregate);
            var unavailable = try ant_json.parseFromSlice(ant_json.Value, alloc, out.items, .{});
            defer unavailable.deinit();
            try std.testing.expect(!unavailable.value.object.contains("output_counts"));
        }

        test "index encoders expose local shard runtime status" {
            const indexes = try std.testing.allocator.alloc(db_mod.types.DBIndexStats, 1);
            defer std.testing.allocator.free(indexes);
            indexes[0] = .{
                .name = try std.testing.allocator.dupe(u8, "search_idx"),
                .kind = .full_text,
                .doc_count = 12,
                .term_count = 34,
                .backfill_active = true,
                .backfill_progress = 0.5,
                .replay_applied_sequence = 3,
                .replay_target_sequence = 5,
                .replay_catch_up_required = true,
                .catch_up_active = true,
                .catch_up_applied_sequence = 3,
                .catch_up_target_sequence = 5,
                .text_merge = .{
                    .pending_segments = 3,
                    .quarantined_segments = 2,
                    .last_merge_error = .init("InvalidChunk"),
                    .deferred_for_pressure = 1,
                },
            };
            defer std.testing.allocator.free(indexes[0].name);

            const local_items = try std.testing.allocator.alloc(runtime_status.LocalTableRuntimeStatus, 1);
            defer std.testing.allocator.free(local_items);
            local_items[0] = .{
                .group_id = 7,
                .stats = .{
                    .doc_count = 12,
                    .index_count = 1,
                    .indexes = indexes,
                    .async_indexing = .{
                        .apply_mutex = .{
                            .lock_calls = 11,
                            .contended_calls = 3,
                        },
                        .applied_sequence = .{
                            .flush_calls = 5,
                        },
                        .startup = .{
                            .active = true,
                            .phase = .opening_db,
                            .wal_retained_segments = 4,
                            .wal_retained_bytes = 99,
                            .wal_checkpoint_oldest_retained_segment = 2,
                            .wal_checkpoint_covered_through_segment = 3,
                            .wal_checkpoint_current_segment = 5,
                            .wal_checkpoint_lag_segments = 2,
                            .wal_replay_retained_segments = 1,
                            .wal_replay_retained_bytes = 44,
                            .wal_replay_current_segment = 6,
                            .lsm_open_stores = 2,
                            .lsm_open_recovered_temp_cleanup_ns = 77,
                            .lsm_open_wal_replay_ns = 123,
                            .lsm_open_loaded_runs = 6,
                            .lsm_open_recovered_temp_files_deleted = 4,
                            .lsm_open_recovered_temp_bytes_deleted = 2048,
                            .wal_replay_bytes = 456,
                            .wal_replay_truncated_tail_bytes = 7,
                        },
                        .dense_catch_up = .{
                            .active = true,
                            .current_sequence = 41,
                            .current_target_sequence = 77,
                            .current_scanned_entries = 1024,
                            .current_applied_entries = 768,
                            .progress_updates = 9,
                        },
                    },
                },
            };
            var local_status = runtime_status.LocalTableRuntimeStatuses{ .items = local_items };

            const snapshot: metadata_api.AdminSnapshot = .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "docs",
                    .indexes_json = "{\"search_idx\":{\"type\":\"full_text\"}}",
                    .placement_role = "data",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };

            const encoded = (try encodeSingleIndex(std.testing.allocator, &snapshot, "docs", "search_idx", &local_status)).?;
            defer std.testing.allocator.free(encoded);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"rebuilding\":true") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"total_indexed\":12") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"backfill_active\":true") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"backfill_progress\":0.500") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"replay_applied_sequence\":3") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"replay_target_sequence\":5") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"replay_catch_up_required\":true") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"catch_up_active\":true") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"catch_up_applied_sequence\":3") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"catch_up_target_sequence\":5") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"text_merge\":{") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"quarantined_segments\":2") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"last_merge_error\":\"InvalidChunk\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"async_indexing\":{") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"lock_calls\":11") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"flush_calls\":5") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"startup\":{\"active\":true") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"phase\":\"opening_db\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"wal_retained_segments\":4") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"wal_retained_bytes\":99") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"wal_checkpoint_oldest_retained_segment\":2") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"wal_checkpoint_covered_through_segment\":3") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"wal_checkpoint_current_segment\":5") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"wal_checkpoint_lag_segments\":2") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"wal_replay_retained_segments\":1") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"wal_replay_retained_bytes\":44") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"wal_replay_current_segment\":6") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"lsm_open_stores\":2") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"lsm_open_recovered_temp_cleanup_ns\":77") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"lsm_open_wal_replay_ns\":123") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"lsm_open_loaded_runs\":6") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"lsm_open_recovered_temp_files_deleted\":4") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"lsm_open_recovered_temp_bytes_deleted\":2048") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"wal_replay_bytes\":456") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"wal_replay_truncated_tail_bytes\":7") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"active\":true") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"current_sequence\":41") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"current_target_sequence\":77") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"current_scanned_entries\":1024") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"current_applied_entries\":768") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"progress_updates\":9") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"shard_status\":{\"7\":{") != null);
        }

        test "index encoders expose algebraic graph traversal health" {
            const alloc = std.testing.allocator;
            const indexes = try alloc.alloc(db_mod.types.DBIndexStats, 1);
            defer alloc.free(indexes);
            indexes[0] = .{
                .name = try alloc.dupe(u8, "graph_idx"),
                .kind = .graph,
                .edge_count = 12,
                .graph_relation_drops = .{ .unmatched = 1, .ambiguous = 2, .unresolved = 3 },
                .node_count = 7,
                .doc_count = 7,
                .algebraic_graph_traversal_attempt_count = 3,
                .algebraic_graph_traversal_proven_count = 2,
                .algebraic_graph_traversal_rejected_count = 1,
                .algebraic_graph_traversal_fallback_count = 4,
                .algebraic_graph_traversal_result_node_count = 9,
            };
            defer alloc.free(indexes[0].name);

            const local_items = try alloc.alloc(runtime_status.LocalTableRuntimeStatus, 1);
            defer alloc.free(local_items);
            local_items[0] = .{
                .group_id = 7,
                .stats = .{
                    .doc_count = 7,
                    .index_count = 1,
                    .indexes = indexes,
                },
            };
            var local_status = runtime_status.LocalTableRuntimeStatuses{ .items = local_items };

            const snapshot: metadata_api.AdminSnapshot = .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "docs",
                    .indexes_json = "{\"graph_idx\":{\"type\":\"graph\",\"algebraic_planning\":{\"bounded_traversal\":{\"law\":\"provenance_semiring\"}}}}",
                    .placement_role = "data",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };

            const encoded = (try encodeSingleIndex(alloc, &snapshot, "docs", "graph_idx", &local_status)).?;
            defer alloc.free(encoded);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"total_edges\":12") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"dropped_relations\":{\"unmatched\":1,\"ambiguous\":2,\"unresolved\":3}") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"algebraic_graph\":{\"traversal\":{\"attempted\":3,\"proven\":2,\"rejected\":1,\"fallback\":4,\"result_nodes\":9}}") != null);
        }

        test "index encoders expose graph sources once in normalized config" {
            const alloc = std.testing.allocator;
            const indexes = try alloc.alloc(db_mod.types.DBIndexStats, 1);
            defer alloc.free(indexes);
            indexes[0] = .{
                .name = try alloc.dupe(u8, "relations_graph"),
                .kind = .graph,
                .edge_count = 4,
                .replay_applied_sequence = 3,
                .replay_target_sequence = 5,
                .replay_catch_up_required = true,
            };
            defer alloc.free(indexes[0].name);

            const local_items = try alloc.alloc(runtime_status.LocalTableRuntimeStatus, 1);
            defer alloc.free(local_items);
            local_items[0] = .{
                .group_id = 7,
                .stats = .{
                    .doc_count = 2,
                    .index_count = 1,
                    .indexes = indexes,
                },
            };
            var local_status = runtime_status.LocalTableRuntimeStatuses{ .items = local_items };

            const snapshot: metadata_api.AdminSnapshot = .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "docs",
                    .indexes_json = "{\"relations_graph\":{\"type\":\"graph\",\"sources\":[{\"artifact\":\"relations_v1\",\"path\":\"$.relations[*]\",\"format\":\"extraction_relation\"},{\"artifact\":\"graph_v1\",\"path\":\"$.graph\",\"format\":\"extraction_graph\"}]}}",
                    .placement_role = "data",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };

            const encoded = (try encodeSingleIndex(alloc, &snapshot, "docs", "relations_graph", &local_status)).?;
            defer alloc.free(encoded);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"config\":{\"name\":\"relations_graph\",\"type\":\"graph\",\"sources\":[{\"artifact\":\"relations_v1\",\"path\":\"$.relations[*]\",\"format\":\"extraction_relation\"},{\"artifact\":\"graph_v1\",\"path\":\"$.graph\",\"format\":\"extraction_graph\"}]") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"source_artifacts\"") == null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"shard_status\":{\"7\":{") != null);
        }

        test "index encoders expose compact algebraic public status" {
            const alloc = std.testing.allocator;
            const indexes = try alloc.alloc(db_mod.types.DBIndexStats, 1);
            defer alloc.free(indexes);
            indexes[0] = .{
                .name = try alloc.dupe(u8, "alg"),
                .kind = .algebraic,
                .algebraic_parse_error_count = 2,
                .algebraic_last_error_reason = try alloc.dupe(u8, "invalid_json"),
                .algebraic_schema_version = 42,
                .algebraic_capability_lifecycle_status = try alloc.dupe(u8, "stale"),
                .algebraic_planner_selected = 3,
                .algebraic_planner_fallback_count = 1,
                .algebraic_planner_last_decision = try alloc.dupe(u8, "fallback"),
                .algebraic_planner_last_fallback_reason = try alloc.dupe(u8, "schema_lifecycle_not_ready"),
                .algebraic_planner_last_estimated_scan_rows = 61,
                .algebraic_planner_last_estimated_result_buckets = 8,
                .algebraic_planner_lifecycle_ready = false,
                .algebraic_planner_lifecycle_blocking_reason = try alloc.dupe(u8, "capability_lifecycle_not_ready"),
                .algebraic_recommendation_count = 4,
                .algebraic_adaptive_progress_count = 2,
                .algebraic_adaptive_backfilling_count = 1,
                .algebraic_adaptive_ready_count = 1,
                .algebraic_adaptive_stale_count = 0,
                .algebraic_adaptive_dematerialize_recommended_count = 1,
                .algebraic_active_progress = .{
                    .recommendation = try alloc.dupe(u8, "recommendation:v2"),
                    .materialization_id = try alloc.dupe(u8, "adaptive:v2"),
                    .lifecycle = try alloc.dupe(u8, "backfilling"),
                    .target_sequence = 50,
                    .applied_sequence = 25,
                    .rows_processed = 30,
                    .target_rows = 60,
                },
            };
            defer {
                alloc.free(indexes[0].name);
                alloc.free(indexes[0].algebraic_last_error_reason.?);
                alloc.free(indexes[0].algebraic_capability_lifecycle_status.?);
                alloc.free(indexes[0].algebraic_planner_last_decision.?);
                alloc.free(indexes[0].algebraic_planner_last_fallback_reason.?);
                alloc.free(indexes[0].algebraic_planner_lifecycle_blocking_reason.?);
                alloc.free(indexes[0].algebraic_active_progress.?.recommendation);
                alloc.free(indexes[0].algebraic_active_progress.?.materialization_id);
                alloc.free(indexes[0].algebraic_active_progress.?.lifecycle);
            }

            const local_items = try alloc.alloc(runtime_status.LocalTableRuntimeStatus, 1);
            defer alloc.free(local_items);
            local_items[0] = .{
                .group_id = 7,
                .stats = .{
                    .index_count = 1,
                    .indexes = indexes,
                },
            };
            var local_status = runtime_status.LocalTableRuntimeStatuses{ .items = local_items };

            const snapshot: metadata_api.AdminSnapshot = .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "docs",
                    .indexes_json = "{\"alg\":{\"type\":\"algebraic\"}}",
                    .placement_role = "data",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };

            const encoded = (try encodeSingleIndex(alloc, &snapshot, "docs", "alg", &local_status)).?;
            defer alloc.free(encoded);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"index_type\":\"algebraic\"") != null);
            // `index_type` is emitted once in the aggregate `status` and once per group
            // in `shard_status`, consistent with how every other index kind reports its
            // type in both views. This fixture has a single group, so it appears twice.
            try std.testing.expectEqual(@as(usize, 2), std.mem.count(u8, encoded, "\"index_type\""));
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"healthy\":false") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"parse_error_count\":2") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"schema_version\":42") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"capability_lifecycle_status\":\"stale\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"planner_selected\":3") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"planner_fallback_count\":1") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"planner_last_decision\":\"fallback\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"planner_last_fallback_reason\":\"schema_lifecycle_not_ready\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"planner_last_estimated_scan_rows\":61") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"planner_last_estimated_result_buckets\":8") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"planner_lifecycle_ready\":false") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"planner_lifecycle_blocking_reason\":\"capability_lifecycle_not_ready\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"recommendation_count\":4") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"adaptive_progress_count\":2") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"adaptive_backfilling_count\":1") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"adaptive_ready_count\":1") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"adaptive_cleanup_recommended_count\":1") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"last_error_reason\":\"invalid_json\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"active_progress_lifecycle\":\"backfilling\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"active_progress_rows_processed\":30") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"active_progress_target_rows\":60") != null);
        }

        test "index status aggregation preserves most severe algebraic capability lifecycle" {
            var rebuild_indexes = [_]db_mod.types.DBIndexStats{.{
                .name = "alg",
                .kind = .algebraic,
                .doc_count = 1,
                .algebraic_capability_lifecycle_status = "rebuild_required",
            }};
            var current_indexes = [_]db_mod.types.DBIndexStats{.{
                .name = "alg",
                .kind = .algebraic,
                .doc_count = 1,
                .algebraic_capability_lifecycle_status = "current",
            }};
            var stale_indexes = [_]db_mod.types.DBIndexStats{.{
                .name = "alg",
                .kind = .algebraic,
                .doc_count = 1,
                .algebraic_capability_lifecycle_status = "stale",
            }};
            const runtimes = [_]runtime_status.LocalTableRuntimeStatus{
                .{
                    .group_id = 1,
                    .metadata = .{ .source = .live_writer_publish, .freshness = .fresh },
                    .stats = .{ .index_count = 1, .indexes = rebuild_indexes[0..] },
                },
                .{
                    .group_id = 2,
                    .metadata = .{ .source = .live_writer_publish, .freshness = .fresh },
                    .stats = .{ .index_count = 1, .indexes = current_indexes[0..] },
                },
                .{
                    .group_id = 3,
                    .metadata = .{ .source = .live_writer_publish, .freshness = .fresh },
                    .stats = .{ .index_count = 1, .indexes = stale_indexes[0..] },
                },
            };

            const aggregate = aggregateIndexStatus(runtimes[0..], "alg", &.{}, 0) orelse return error.TestUnexpectedResult;
            try std.testing.expectEqualStrings("rebuild_required", aggregate.algebraic_capability_lifecycle_status.?);
        }

        test "index status aggregation reports selected algebraic progress summary shard" {
            const low_progress = [_]db_mod.types.AlgebraicProgressStatus{.{
                .recommendation = "recommendation:low-progress",
                .materialization_id = "adaptive:low-progress",
                .lifecycle = "backfilling",
                .target_sequence = 10,
                .applied_sequence = 2,
                .rows_processed = 4,
                .target_rows = 20,
            }};
            const high_progress = [_]db_mod.types.AlgebraicProgressStatus{.{
                .recommendation = "recommendation:high-progress",
                .materialization_id = "adaptive:high-progress",
                .lifecycle = "backfilling",
                .target_sequence = 50,
                .applied_sequence = 10,
                .rows_processed = 30,
                .target_rows = 60,
            }};
            var low_indexes = [_]db_mod.types.DBIndexStats{.{
                .name = "alg",
                .kind = .algebraic,
                .doc_count = 1,
                .algebraic_active_progress = low_progress[0],
            }};
            var high_indexes = [_]db_mod.types.DBIndexStats{.{
                .name = "alg",
                .kind = .algebraic,
                .doc_count = 1,
                .algebraic_active_progress = high_progress[0],
            }};
            const runtimes = [_]runtime_status.LocalTableRuntimeStatus{
                .{
                    .group_id = 1,
                    .metadata = .{ .source = .live_writer_publish, .freshness = .fresh },
                    .stats = .{ .index_count = 1, .indexes = low_indexes[0..] },
                },
                .{
                    .group_id = 2,
                    .metadata = .{ .source = .live_writer_publish, .freshness = .fresh },
                    .stats = .{ .index_count = 1, .indexes = high_indexes[0..] },
                },
            };

            const aggregate = aggregateIndexStatus(runtimes[0..], "alg", &.{}, 0) orelse return error.TestUnexpectedResult;
            try std.testing.expectEqualStrings("recommendation:high-progress", aggregate.algebraic_active_progress.?.recommendation);
        }

        test "index encoders preserve sibling replay debt during serviceable repair" {
            const config_json = "{\"type\":\"full_text\"}";
            var parsed_config = try ant_json.parseFromSlice(ant_json.Value, std.testing.allocator, config_json, .{});
            defer parsed_config.deinit();
            const identity = (try indexRuntimeIdentity(std.testing.allocator, "search_idx", parsed_config.value)).?;

            const shard_a_indexes = try std.testing.allocator.alloc(db_mod.types.DBIndexStats, 1);
            defer std.testing.allocator.free(shard_a_indexes);
            shard_a_indexes[0] = .{
                .name = try std.testing.allocator.dupe(u8, "search_idx"),
                .kind = .full_text,
                .doc_count = 4,
                .term_count = 10,
                .replay_applied_sequence = 2,
                .replay_target_sequence = 5,
                .replay_catch_up_required = true,
                .projection_checkpoint_status = "clean",
                .projection_checkpoint_applied_sequence = 2,
                .index_lifecycle_work_class = .repair,
                .index_repair_status = .rebuilding,
                .index_repair_active_generation_serviceable = true,
                .coverage_generation = identity.incarnation,
                .coverage_config_hash = identity.config_hash,
                .coverage_identity_ready = true,
            };
            defer std.testing.allocator.free(shard_a_indexes[0].name);

            const shard_b_indexes = try std.testing.allocator.alloc(db_mod.types.DBIndexStats, 1);
            defer std.testing.allocator.free(shard_b_indexes);
            shard_b_indexes[0] = .{
                .name = try std.testing.allocator.dupe(u8, "search_idx"),
                .kind = .full_text,
                .doc_count = 6,
                .term_count = 14,
                .backfill_active = true,
                .backfill_progress = 0.4,
                .replay_applied_sequence = 5,
                .replay_target_sequence = 8,
                .replay_catch_up_required = true,
                .coverage_generation = identity.incarnation,
                .coverage_config_hash = identity.config_hash,
                .coverage_identity_ready = true,
            };
            defer std.testing.allocator.free(shard_b_indexes[0].name);

            const local_items = try std.testing.allocator.alloc(runtime_status.LocalTableRuntimeStatus, 2);
            defer std.testing.allocator.free(local_items);
            local_items[0] = .{
                .group_id = 7,
                .metadata = .{ .source = .live_writer_publish, .freshness = .fresh },
                .stats = .{
                    .doc_count = 4,
                    .index_count = 1,
                    .indexes = shard_a_indexes,
                },
            };
            local_items[1] = .{
                .group_id = 8,
                .metadata = .{ .source = .live_writer_publish, .freshness = .fresh },
                .stats = .{
                    .doc_count = 6,
                    .index_count = 1,
                    .indexes = shard_b_indexes,
                },
            };
            var local_status = runtime_status.LocalTableRuntimeStatuses{ .items = local_items };

            const snapshot: metadata_api.AdminSnapshot = .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "docs",
                    .indexes_json = "{\"search_idx\":" ++ config_json ++ "}",
                    .placement_role = "data",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };

            const encoded = (try encodeSingleIndex(std.testing.allocator, &snapshot, "docs", "search_idx", &local_status)).?;
            defer std.testing.allocator.free(encoded);
            const incarnation = try std.fmt.allocPrint(std.testing.allocator, "g-{x:0>16}", .{identity.incarnation});
            defer std.testing.allocator.free(incarnation);
            const expected_identity = try std.fmt.allocPrint(
                std.testing.allocator,
                "{{\"status\":{{\"incarnation\":\"{s}\"}}}}",
                .{incarnation},
            );
            defer std.testing.allocator.free(expected_identity);
            try ant_json.testing.expectSubsetJsonText(std.testing.allocator, expected_identity, encoded);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"replay_applied_sequence\":7") != null);
            // Shard 7's candidate-only 2 -> 5 debt is hidden by its serviceable
            // active generation. Shard 8's independent 5 -> 8 debt must survive both
            // aggregation and final serialization: 2 + 5 -> 2 + 8.
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"replay_target_sequence\":10") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"replay_catch_up_required\":true") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"backfill_progress\":0.400") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"shard_status\":{\"7\":{") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"8\":{") != null);
        }

        test "full text status rejects a stale same-name runtime incarnation" {
            const alloc = std.testing.allocator;
            const config_json = "{\"type\":\"full_text\",\"_index_incarnation\":42}";
            var parsed_config = try ant_json.parseFromSlice(ant_json.Value, alloc, config_json, .{});
            defer parsed_config.deinit();
            const identity = (try indexRuntimeIdentity(alloc, "search_idx", parsed_config.value)).?;

            var indexes = [_]db_mod.types.DBIndexStats{.{
                .name = "search_idx",
                .kind = .full_text,
                .doc_count = 12,
                .term_count = 24,
                .coverage_generation = identity.incarnation - 1,
                .coverage_config_hash = identity.config_hash,
                .coverage_identity_ready = true,
            }};
            var local_items = [_]runtime_status.LocalTableRuntimeStatus{.{
                .group_id = 7,
                .metadata = .{ .source = .live_writer_publish, .freshness = .fresh },
                .stats = .{ .doc_count = 12, .index_count = 1, .indexes = indexes[0..] },
            }};
            var local_status = runtime_status.LocalTableRuntimeStatuses{ .items = local_items[0..] };
            const snapshot: metadata_api.AdminSnapshot = .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "docs",
                    .indexes_json = "{\"search_idx\":" ++ config_json ++ "}",
                    .placement_role = "data",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };

            const encoded = (try encodeSingleIndex(alloc, &snapshot, "docs", "search_idx", &local_status)).?;
            defer alloc.free(encoded);
            try ant_json.testing.expectSubsetJsonText(alloc,
                \\{"status":{"incarnation":"g-000000000000002a","total_indexed":0,"milestones":{"queryable":{"reached":false}},"readiness_state":"pending"},"shard_status":{"7":{"incarnation":"g-000000000000002a","milestones":{"queryable":{"reached":false,"blockers":["runtime_observation","incarnation"]}},"readiness_state":"pending","pending_reasons":["runtime_unavailable","incarnation_pending"]}}}
            , encoded);
        }

        test "full text aggregate preserves explicit current backfill state" {
            var indexes = [_]db_mod.types.DBIndexStats{.{
                .name = try std.testing.allocator.dupe(u8, "full_text_index_v1"),
                .kind = .full_text,
                .doc_count = 1000,
                .term_count = 0,
                .backfill_active = true,
                .backfill_progress = 0.0,
                .replay_applied_sequence = 1,
                .replay_target_sequence = 1,
                .replay_catch_up_required = true,
                .catch_up_applied_sequence = 1,
                .catch_up_target_sequence = 1,
            }};
            defer std.testing.allocator.free(indexes[0].name);

            const runtimes = [_]runtime_status.LocalTableRuntimeStatus{.{
                .group_id = 7,
                .metadata = .{ .source = .cached_snapshot, .freshness = .fresh },
                .stats = .{
                    .doc_count = 1000,
                    .index_count = 1,
                    .indexes = indexes[0..],
                },
            }};

            const aggregate = aggregateIndexStatus(runtimes[0..], "full_text_index_v1", &.{7}, 0) orelse return error.TestUnexpectedResult;
            try std.testing.expectEqual(@as(u64, 0), aggregate.stale_group_count);
            try std.testing.expectEqual(@as(u64, 1), aggregate.replay_applied_sequence);
            try std.testing.expectEqual(@as(u64, 1), aggregate.replay_target_sequence);
            try std.testing.expect(aggregate.replay_catch_up_required);
            try std.testing.expect(aggregate.backfill_active);
            try std.testing.expectEqual(@as(f64, 0.0), aggregate.backfill_progress);
        }

        test "derived coverage artifact projections use source readiness without vector counters" {
            const alloc = std.testing.allocator;
            var sources = [_]db_mod.types.IndexSourceReplayStatus{.{ .artifact_name = "asset", .published_sequence = 2, .target_sequence = 2 }};
            for ([_]ApiIndexType{ .full_text, .graph }) |kind| {
                var item: db_mod.types.DBIndexStats = .{
                    .name = "artifact_index",
                    .kind = if (kind == .graph) .graph else .full_text,
                    .coverage_generation = 42,
                    .coverage_config_hash = 99,
                    .coverage_identity_ready = true,
                    .replay_applied_sequence = 2,
                    .replay_target_sequence = 2,
                    .source_replay = &sources,
                };
                for (0..3) |scenario| {
                    sources[0].failed = scenario == 1;
                    if (scenario == 2) item.source_replay = &.{};
                    var out = std.ArrayListUnmanaged(u8).empty;
                    defer out.deinit(alloc);
                    try appendSingleIndexRuntimeStatus(alloc, &out, kind, item, 2, .strict, false, 42, 99, .{}, null, null, null, .{}, .{ .source = .live_writer_publish, .freshness = .fresh }, true);
                    var parsed = try ant_json.parseFromSlice(ant_json.Value, alloc, out.items, .{});
                    defer parsed.deinit();
                    try std.testing.expect(parsed.value.object.get("coverage") == null);
                    if (scenario != 2) {
                        const source = parsed.value.object.get("sources").?.array.items[0].object;
                        try std.testing.expectEqualStrings(if (scenario == 1) "failed" else "ready", source.get("state").?.string);
                        try std.testing.expectEqual(scenario == 0, source.get("complete").?.bool);
                    }
                }
            }
        }

        test "derived coverage ready full text status reports complete progress" {
            const alloc = std.testing.allocator;
            const config_json = "{\"type\":\"full_text\"}";
            var parsed_config = try ant_json.parseFromSlice(ant_json.Value, alloc, config_json, .{});
            defer parsed_config.deinit();
            const identity = (try indexRuntimeIdentity(alloc, "search_idx", parsed_config.value)).?;

            var indexes = [_]db_mod.types.DBIndexStats{.{
                .name = "search_idx",
                .kind = .full_text,
                .doc_count = 10_000,
                .term_count = 42_000,
                .backfill_active = false,
                // A settled worker may retain an old/default cursor estimate. The
                // public lifecycle must normalize this when readiness is complete.
                .backfill_progress = 0.0,
                .replay_applied_sequence = 10_000,
                .replay_target_sequence = 10_000,
                .coverage_generation = identity.incarnation,
                .coverage_config_hash = identity.config_hash,
                .coverage_identity_ready = true,
            }};
            var local_items = [_]runtime_status.LocalTableRuntimeStatus{.{
                .group_id = 7,
                .metadata = .{ .source = .live_writer_publish, .freshness = .fresh },
                .stats = .{ .source_doc_count = 10_000, .doc_count = 10_000, .index_count = 1, .indexes = indexes[0..] },
            }};
            var local_status = runtime_status.LocalTableRuntimeStatuses{ .items = local_items[0..] };
            const snapshot: metadata_api.AdminSnapshot = .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "docs",
                    .indexes_json = "{\"search_idx\":" ++ config_json ++ "}",
                    .placement_role = "data",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };

            const encoded = (try encodeSingleIndex(alloc, &snapshot, "docs", "search_idx", &local_status)).?;
            defer alloc.free(encoded);
            try ant_json.testing.expectSubsetJsonText(
                alloc,
                "{\"status\":{\"total_indexed\":10000,\"backfill_progress\":1.0,\"readiness_state\":\"ready\",\"milestones\":{\"queryable\":{\"reached\":true},\"complete\":{\"reached\":true}}}}",
                encoded,
            );
        }

        test "index status keeps generic catch-up lag pending when replay sequence is equal" {
            const config_json = "{\"type\":\"full_text\"}";
            var parsed_config = try ant_json.parseFromSlice(ant_json.Value, std.testing.allocator, config_json, .{});
            defer parsed_config.deinit();
            const identity = (try indexRuntimeIdentity(std.testing.allocator, "search_idx", parsed_config.value)).?;

            const indexes = try std.testing.allocator.alloc(db_mod.types.DBIndexStats, 1);
            defer std.testing.allocator.free(indexes);
            indexes[0] = .{
                .name = try std.testing.allocator.dupe(u8, "search_idx"),
                .kind = .full_text,
                .doc_count = 42,
                .term_count = 128,
                .replay_applied_sequence = 100,
                .replay_target_sequence = 100,
                .replay_catch_up_required = false,
                .catch_up_active = false,
                .catch_up_applied_sequence = 40,
                .catch_up_target_sequence = 100,
                .backfill_active = false,
                .backfill_progress = 1.0,
                .coverage_generation = identity.incarnation,
                .coverage_config_hash = identity.config_hash,
                .coverage_identity_ready = true,
            };
            defer std.testing.allocator.free(indexes[0].name);

            const local_items = try std.testing.allocator.alloc(runtime_status.LocalTableRuntimeStatus, 1);
            defer std.testing.allocator.free(local_items);
            local_items[0] = .{
                .group_id = 7,
                .metadata = .{ .source = .live_writer_publish, .freshness = .fresh },
                .stats = .{ .doc_count = 42, .index_count = 1, .indexes = indexes },
            };
            var local_status = runtime_status.LocalTableRuntimeStatuses{ .items = local_items };

            const snapshot: metadata_api.AdminSnapshot = .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "docs",
                    .indexes_json = "{\"search_idx\":" ++ config_json ++ "}",
                    .placement_role = "data",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };

            const encoded = (try encodeSingleIndex(std.testing.allocator, &snapshot, "docs", "search_idx", &local_status)).?;
            defer std.testing.allocator.free(encoded);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"rebuilding\":true") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"backfill_active\":true") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"replay_applied_sequence\":100") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"replay_target_sequence\":100") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"replay_catch_up_required\":true") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"catch_up_applied_sequence\":40") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"catch_up_target_sequence\":100") != null);
        }

        test "index encoders fence preserved synthetic shard counters" {
            const indexes = try std.testing.allocator.alloc(db_mod.types.DBIndexStats, 1);
            defer std.testing.allocator.free(indexes);
            indexes[0] = .{
                .name = try std.testing.allocator.dupe(u8, "dense_idx"),
                .kind = .dense_vector,
                .doc_count = 1_000_000,
                .node_count = 8_837,
                .root_node = 1,
                .replay_applied_sequence = 10_002,
                .replay_target_sequence = 10_002,
                .catch_up_applied_sequence = 10_002,
                .catch_up_target_sequence = 10_002,
                .backfill_progress = 1.0,
            };
            defer std.testing.allocator.free(indexes[0].name);

            const local_items = try std.testing.allocator.alloc(runtime_status.LocalTableRuntimeStatus, 1);
            defer std.testing.allocator.free(local_items);
            local_items[0] = .{
                .group_id = 7,
                .metadata = .{
                    .source = .synthetic_config,
                    .freshness = .stale,
                },
                .stats = .{
                    .doc_count = 1_000_000,
                    .index_count = 1,
                    .indexes = indexes,
                },
            };
            var local_status = runtime_status.LocalTableRuntimeStatuses{ .items = local_items };

            const snapshot: metadata_api.AdminSnapshot = .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "docs",
                    .indexes_json = "{\"dense_idx\":{\"type\":\"embeddings\",\"dimension\":1024,\"external\":true}}",
                    .placement_role = "data",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };

            const encoded = (try encodeSingleIndex(std.testing.allocator, &snapshot, "docs", "dense_idx", &local_status)).?;
            defer std.testing.allocator.free(encoded);
            try ant_json.testing.expectSubsetJsonText(std.testing.allocator, "{\"status\":{\"rebuilding\":true}}", encoded);
            try ant_json.testing.expectSubsetJsonText(
                std.testing.allocator,
                "{\"status\":{\"total_indexed\":0,\"query_visible_doc_count\":0,\"published_node_count\":0,\"runtime_present\":true},\"shard_status\":{\"7\":{\"total_indexed\":0}}}",
                encoded,
            );
        }

        test "single embeddings index encoder fences stale runtime materialization" {
            const indexes = try std.testing.allocator.alloc(db_mod.types.DBIndexStats, 1);
            defer std.testing.allocator.free(indexes);
            indexes[0] = .{
                .name = try std.testing.allocator.dupe(u8, "semantic_idx"),
                .kind = .dense_vector,
                .doc_count = 3,
                .node_count = 1,
                .root_node = 1,
                .backfill_active = true,
                .backfill_progress = 0.667,
                .replay_applied_sequence = 2,
                .replay_target_sequence = 3,
                .replay_catch_up_required = true,
                .catch_up_applied_sequence = 2,
                .catch_up_target_sequence = 3,
            };
            defer std.testing.allocator.free(indexes[0].name);

            const local_items = try std.testing.allocator.alloc(runtime_status.LocalTableRuntimeStatus, 1);
            defer std.testing.allocator.free(local_items);
            local_items[0] = .{
                .group_id = 7,
                .metadata = .{
                    .source = .synthetic_config,
                    .freshness = .stale,
                },
                .stats = .{
                    .doc_count = 3,
                    .index_count = 1,
                    .indexes = indexes,
                    .enrichment = .{
                        .enabled = true,
                        .target_sequence = 3,
                        .applied_sequence = 2,
                        .retryable_error_count = 8,
                    },
                },
            };
            var local_status = runtime_status.LocalTableRuntimeStatuses{ .items = local_items };

            const snapshot: metadata_api.AdminSnapshot = .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "docs",
                    .indexes_json = "{\"semantic_idx\":{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":3,\"embedder\":{\"provider\":\"antfly\",\"model\":\"antflydb/clipclap\"}}}",
                    .placement_role = "data",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };

            const encoded = (try encodeSingleIndex(std.testing.allocator, &snapshot, "docs", "semantic_idx", &local_status)).?;
            defer std.testing.allocator.free(encoded);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"rebuilding\":true") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"backfill_active\":true") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"backfill_progress\":0.000") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"backfill_state\":\"running\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"query_visible_doc_count\":0") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"runtime_fresh\":false") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"stale_groups\":1") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"pending_sequence_count\":0") != null);
        }

        test "index encoders report missing and stale topology groups without probing databases" {
            const indexes = try std.testing.allocator.alloc(db_mod.types.DBIndexStats, 1);
            defer std.testing.allocator.free(indexes);
            indexes[0] = .{
                .name = try std.testing.allocator.dupe(u8, "search_idx"),
                .kind = .full_text,
                .doc_count = 4,
                .term_count = 10,
                .replay_applied_sequence = 5,
                .replay_target_sequence = 5,
            };
            defer std.testing.allocator.free(indexes[0].name);

            const local_items = try std.testing.allocator.alloc(runtime_status.LocalTableRuntimeStatus, 1);
            defer std.testing.allocator.free(local_items);
            local_items[0] = .{
                .group_id = 7,
                .metadata = .{ .freshness = .stale },
                .stats = .{
                    .doc_count = 4,
                    .index_count = 1,
                    .indexes = indexes,
                },
            };
            var local_status = runtime_status.LocalTableRuntimeStatuses{ .items = local_items };

            const snapshot: metadata_api.AdminSnapshot = .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "docs",
                    .indexes_json = "{\"search_idx\":{\"type\":\"full_text\"}}",
                    .placement_role = "data",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{
                    .{ .table_id = 7, .group_id = 7, .start_key = "" },
                    .{ .table_id = 7, .group_id = 8, .start_key = "m" },
                })[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };

            const encoded = (try encodeSingleIndex(std.testing.allocator, &snapshot, "docs", "search_idx", &local_status)).?;
            defer std.testing.allocator.free(encoded);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"expected_groups\":2") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"reported_groups\":1") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"fresh_groups\":0") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"stale_groups\":1") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"missing_groups\":1") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"unknown_remote_groups\":0") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"rebuilding\":true") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"replay_catch_up_required\":true") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"shard_status\":{\"7\":{") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"8\":{") != null);
        }

        test "single embeddings index encoder exposes replay and enrichment runtime state" {
            const config_json = "{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":3,\"embedder\":{\"provider\":\"antfly\",\"model\":\"antflydb/clipclap\"},\"_coverage_incarnation\":42}";
            var parsed_config = try ant_json.parseFromSlice(ant_json.Value, std.testing.allocator, config_json, .{});
            defer parsed_config.deinit();
            const config_hash = try expectedCoverageConfigHash(std.testing.allocator, "semantic_idx", parsed_config.value);

            const indexes = try std.testing.allocator.alloc(db_mod.types.DBIndexStats, 1);
            defer std.testing.allocator.free(indexes);
            indexes[0] = .{
                .name = try std.testing.allocator.dupe(u8, "semantic_idx"),
                .kind = .dense_vector,
                .doc_count = 1,
                .node_count = 1,
                .serving_snapshot_ready = true,
                .backfill_active = true,
                .backfill_progress = 0.2,
                .coverage_produced_count = 1,
                .coverage_generation = 42,
                .coverage_config_hash = config_hash,
                .coverage_identity_ready = true,
                .embedding_activity = .{
                    .epoch = 7,
                    .index_generation = 42,
                    .chunks_created = 9,
                    .embedding_batches_completed = 2,
                    .embeddings_computed = 8,
                    .active_batch_size = 4,
                    .retrying = true,
                    .last_progress_at_ms = 1_787_990_400_000,
                },
                .replay_applied_sequence = 1,
                .replay_target_sequence = 5,
                .replay_catch_up_required = true,
            };
            defer std.testing.allocator.free(indexes[0].name);

            const local_items = try std.testing.allocator.alloc(runtime_status.LocalTableRuntimeStatus, 1);
            defer std.testing.allocator.free(local_items);
            local_items[0] = .{
                .group_id = 7,
                .metadata = .{ .source = .live_writer_publish, .freshness = .fresh },
                .stats = .{
                    .doc_count = 1,
                    .source_doc_count = 1,
                    .index_count = 1,
                    .indexes = indexes,
                    .enrichment = .{
                        .enabled = true,
                        .target_sequence = 5,
                        .applied_sequence = 1,
                        .processed_requests = 1,
                        .error_count = 2,
                        .retryable_error_count = 2,
                        .retrying = true,
                        .skip_by_hash_count = 1,
                    },
                },
            };
            var local_status = runtime_status.LocalTableRuntimeStatuses{ .items = local_items };

            const snapshot: metadata_api.AdminSnapshot = .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "docs",
                    .indexes_json = "{\"semantic_idx\":{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":3,\"embedder\":{\"provider\":\"antfly\",\"model\":\"antflydb/clipclap\"},\"_coverage_incarnation\":42}}",
                    .placement_role = "data",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };

            const encoded = (try encodeSingleIndex(std.testing.allocator, &snapshot, "docs", "semantic_idx", &local_status)).?;
            defer std.testing.allocator.free(encoded);
            // Coverage is complete even though replay is retrying. Keep those two
            // dimensions separate instead of presenting replay lag as missing rows.
            try ant_json.testing.expectSubsetJsonText(
                std.testing.allocator,
                \\{
                \\  "status": {
                \\  "backfill_active": true,
                \\  "backfill_progress": 1.0,
                \\  "backfill_state": "retrying",
                \\  "replay_applied_sequence": 1,
                \\  "replay_target_sequence": 5,
                \\  "incarnation": "g-000000000000002a",
                \\  "milestones": {
                \\    "queryable": { "reached": true, "blockers": [] },
                \\    "complete": { "reached": false, "blockers": ["replay", "publication"] }
                \\  },
                \\  "source_coverage": {
                \\    "policy": "partial",
                \\    "total": 1,
                \\    "pending": 0,
                \\    "covered": 1,
                \\    "skipped": 0,
                \\    "failed": 0,
                \\    "complete": true,
                \\    "healthy": true,
                \\    "degraded": false
                \\  },
                \\  "searchable_vectors": 1,
                \\  "activity": {
                \\    "phase": "waiting_retry",
                \\    "chunks_created": 9,
                \\    "embedding_batches_completed": 2,
                \\    "embeddings_computed": 8,
                \\    "active_batch_size": 4,
                \\    "last_progress_at": "2026-08-29T08:00:00Z"
                \\  },
                \\  "enrichment_runtime": {
                \\    "target_sequence": 5,
                \\    "applied_sequence": 1,
                \\    "pending_sequence_count": 4,
                \\    "retryable_error_count": 2,
                \\    "retrying": true
                \\  }
                \\  }
                \\}
            ,
                encoded,
            );
        }

        test "single embeddings index encoder synthesizes replay state from enrichment runtime" {
            const config_json = "{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":3,\"embedder\":{\"provider\":\"antfly\",\"model\":\"antflydb/clipclap\"},\"_coverage_incarnation\":42}";
            var parsed_config = try ant_json.parseFromSlice(ant_json.Value, std.testing.allocator, config_json, .{});
            defer parsed_config.deinit();
            const config_hash = try expectedCoverageConfigHash(std.testing.allocator, "semantic_idx", parsed_config.value);

            const indexes = try std.testing.allocator.alloc(db_mod.types.DBIndexStats, 1);
            defer std.testing.allocator.free(indexes);
            indexes[0] = .{
                .name = try std.testing.allocator.dupe(u8, "semantic_idx"),
                .kind = .dense_vector,
                .doc_count = 1,
                .node_count = 1,
                .serving_snapshot_ready = true,
                .coverage_produced_count = 1,
                .coverage_generation = 42,
                .coverage_config_hash = config_hash,
                .coverage_identity_ready = true,
            };
            defer std.testing.allocator.free(indexes[0].name);

            const local_items = try std.testing.allocator.alloc(runtime_status.LocalTableRuntimeStatus, 1);
            defer std.testing.allocator.free(local_items);
            local_items[0] = .{
                .group_id = 7,
                .metadata = .{ .source = .live_writer_publish, .freshness = .fresh },
                .stats = .{
                    .doc_count = 1,
                    .source_doc_count = 1,
                    .index_count = 1,
                    .indexes = indexes,
                    .enrichment = .{
                        .enabled = true,
                        .target_sequence = 5,
                        .applied_sequence = 1,
                        .processed_requests = 1,
                        .error_count = 2,
                        .retryable_error_count = 2,
                        .retrying = true,
                        .skip_by_hash_count = 1,
                    },
                },
            };
            var local_status = runtime_status.LocalTableRuntimeStatuses{ .items = local_items };

            const snapshot: metadata_api.AdminSnapshot = .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "docs",
                    .indexes_json = "{\"semantic_idx\":{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":3,\"embedder\":{\"provider\":\"antfly\",\"model\":\"antflydb/clipclap\"},\"_coverage_incarnation\":42}}",
                    .placement_role = "data",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };

            const encoded = (try encodeSingleIndex(std.testing.allocator, &snapshot, "docs", "semantic_idx", &local_status)).?;
            defer std.testing.allocator.free(encoded);
            try ant_json.testing.expectSubsetJsonText(
                std.testing.allocator,
                \\{
                \\  "status": {
                \\  "backfill_active": true,
                \\  "backfill_progress": 0.2,
                \\  "backfill_state": "retrying",
                \\  "replay_applied_sequence": 1,
                \\  "replay_target_sequence": 5,
                \\  "replay_catch_up_required": true,
                \\  "enrichment_runtime": {
                \\    "target_sequence": 5,
                \\    "applied_sequence": 1,
                \\    "pending_sequence_count": 4,
                \\    "retryable_error_count": 2
                \\  }
                \\  }
                \\}
            ,
                encoded,
            );
        }

        test "single embeddings index encoder scopes isolated enrichment failure to one index" {
            const alloc = std.testing.allocator;
            const visual_config_json = "{\"type\":\"embeddings\",\"field\":\"image\",\"dimension\":3,\"embedder\":{\"provider\":\"antfly\",\"model\":\"antflydb/clipclap\"},\"_coverage_incarnation\":42}";
            var parsed_visual_config = try ant_json.parseFromSlice(ant_json.Value, alloc, visual_config_json, .{});
            defer parsed_visual_config.deinit();
            const visual_config_hash = try expectedCoverageConfigHash(alloc, "visual_idx", parsed_visual_config.value);
            const semantic_config_json = "{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":3,\"embedder\":{\"provider\":\"antfly\",\"model\":\"antflydb/clipclap\"},\"_coverage_incarnation\":42}";
            var parsed_semantic_config = try ant_json.parseFromSlice(ant_json.Value, alloc, semantic_config_json, .{});
            defer parsed_semantic_config.deinit();
            const semantic_config_hash = try expectedCoverageConfigHash(alloc, "semantic_idx", parsed_semantic_config.value);

            const indexes = try alloc.alloc(db_mod.types.DBIndexStats, 2);
            defer alloc.free(indexes);
            indexes[0] = .{
                .name = try alloc.dupe(u8, "visual_idx"),
                .kind = .dense_vector,
                .doc_count = 0,
                .node_count = 0,
                .coverage_generation = 42,
                .coverage_config_hash = visual_config_hash,
                .coverage_identity_ready = true,
                .enrichment_failed = true,
                .embedding_activity = .{
                    .epoch = 1,
                    .reported_phase = .waiting_retry,
                },
            };
            indexes[1] = .{
                .name = try alloc.dupe(u8, "semantic_idx"),
                .kind = .dense_vector,
                .doc_count = 1,
                .node_count = 1,
                .coverage_produced_count = 1,
                .coverage_generation = 42,
                .coverage_config_hash = semantic_config_hash,
                .coverage_identity_ready = true,
            };
            defer alloc.free(indexes[0].name);
            defer alloc.free(indexes[1].name);

            const local_items = try alloc.alloc(runtime_status.LocalTableRuntimeStatus, 1);
            defer alloc.free(local_items);
            local_items[0] = .{
                .group_id = 7,
                .metadata = .{ .source = .live_writer_publish, .freshness = .fresh },
                .stats = .{
                    .doc_count = 1,
                    .source_doc_count = 1,
                    .index_count = 2,
                    .indexes = indexes,
                    .enrichment = .{
                        .enabled = true,
                        .target_sequence = 1,
                        .applied_sequence = 1,
                        .processed_requests = 1,
                        .error_count = 1,
                        .retryable_error_count = 0,
                        .worker_failed = false,
                    },
                },
            };
            var local_status = runtime_status.LocalTableRuntimeStatuses{ .items = local_items };

            const snapshot: metadata_api.AdminSnapshot = .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "docs",
                    .indexes_json =
                    \\{"visual_idx":{"type":"embeddings","field":"image","dimension":3,"embedder":{"provider":"antfly","model":"antflydb/clipclap"},"_coverage_incarnation":42},"semantic_idx":{"type":"embeddings","field":"body","dimension":3,"embedder":{"provider":"antfly","model":"antflydb/clipclap"},"_coverage_incarnation":42}}
                    ,
                    .placement_role = "data",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };

            local_items[0].stats.enrichment.target_sequence = 2;
            local_items[0].stats.enrichment.applied_sequence = 1;
            local_items[0].stats.enrichment.retrying = true;
            const progressing_encoded = (try encodeSingleIndex(alloc, &snapshot, "docs", "visual_idx", &local_status)).?;
            defer alloc.free(progressing_encoded);
            try ant_json.testing.expectSubsetJsonText(
                alloc,
                "{\"status\":{\"backfill_state\":\"retrying\",\"enrichment_runtime\":{\"retrying\":true,\"worker_failed\":false},\"readiness_state\":\"pending\"}}",
                progressing_encoded,
            );

            // Activity is sampled and may be idle between batches. Exact pending
            // coverage under a healthy supervisor remains the durable lifecycle fact.
            indexes[0].embedding_activity = .{};
            local_items[0].stats.enrichment.target_sequence = 1;
            local_items[0].stats.enrichment.applied_sequence = 1;
            local_items[0].stats.enrichment.retrying = false;
            const between_batches_encoded = (try encodeSingleIndex(alloc, &snapshot, "docs", "visual_idx", &local_status)).?;
            defer alloc.free(between_batches_encoded);
            try ant_json.testing.expectSubsetJsonText(
                alloc,
                "{\"status\":{\"backfill_state\":\"running\",\"source_coverage\":{\"pending\":1,\"failed\":0},\"readiness_state\":\"pending\"}}",
                between_batches_encoded,
            );

            indexes[0].coverage_terminal_failed_count = 1;

            const failed_encoded = (try encodeSingleIndex(alloc, &snapshot, "docs", "visual_idx", &local_status)).?;
            defer alloc.free(failed_encoded);
            try ant_json.testing.expectSubsetJsonText(
                alloc,
                "{\"status\":{\"backfill_state\":\"degraded\",\"enrichment_runtime\":{\"worker_failed\":false},\"readiness_state\":\"failed\"}}",
                failed_encoded,
            );

            const healthy_encoded = (try encodeSingleIndex(alloc, &snapshot, "docs", "semantic_idx", &local_status)).?;
            defer alloc.free(healthy_encoded);
            try ant_json.testing.expectSubsetJsonText(alloc, "{\"status\":{\"backfill_state\":\"ready\"}}", healthy_encoded);

            indexes[0].enrichment_failed = false;
            indexes[0].coverage_terminal_failed_count = 0;
            indexes[0].coverage_skipped_count = 1;
            local_items[0].stats.enrichment.target_sequence = 2;
            local_items[0].stats.enrichment.applied_sequence = 1;
            const recovering_encoded = (try encodeSingleIndex(alloc, &snapshot, "docs", "visual_idx", &local_status)).?;
            defer alloc.free(recovering_encoded);
            try ant_json.testing.expectSubsetJsonText(
                alloc,
                "{\"status\":{\"backfill_state\":\"running\",\"readiness_state\":\"pending\"}}",
                recovering_encoded,
            );

            local_items[0].stats.enrichment.worker_failed = true;
            const worker_failed_encoded = (try encodeSingleIndex(alloc, &snapshot, "docs", "visual_idx", &local_status)).?;
            defer alloc.free(worker_failed_encoded);
            try ant_json.testing.expectSubsetJsonText(
                alloc,
                "{\"status\":{\"backfill_state\":\"failed\",\"enrichment_runtime\":{\"worker_failed\":true},\"readiness_state\":\"failed\"}}",
                worker_failed_encoded,
            );
        }

        test "single embeddings index encoder keeps published visibility separate from replay debt" {
            const config_json = "{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":3,\"embedder\":{\"provider\":\"antfly\",\"model\":\"antflydb/clipclap\"},\"_coverage_incarnation\":42}";
            var parsed_config = try ant_json.parseFromSlice(ant_json.Value, std.testing.allocator, config_json, .{});
            defer parsed_config.deinit();
            const config_hash = try expectedCoverageConfigHash(std.testing.allocator, "semantic_idx", parsed_config.value);

            const indexes = try std.testing.allocator.alloc(db_mod.types.DBIndexStats, 1);
            defer std.testing.allocator.free(indexes);
            indexes[0] = .{
                .name = try std.testing.allocator.dupe(u8, "semantic_idx"),
                .kind = .dense_vector,
                .doc_count = 3,
                .node_count = 1,
                .coverage_produced_count = 3,
                .coverage_generation = 42,
                .coverage_config_hash = config_hash,
                .coverage_identity_ready = true,
                .replay_applied_sequence = 0,
                .replay_target_sequence = 3,
                .replay_catch_up_required = true,
            };
            defer std.testing.allocator.free(indexes[0].name);

            const local_items = try std.testing.allocator.alloc(runtime_status.LocalTableRuntimeStatus, 1);
            defer std.testing.allocator.free(local_items);
            local_items[0] = .{
                .group_id = 7,
                .metadata = .{ .source = .live_writer_publish, .freshness = .fresh },
                .stats = .{
                    .doc_count = 3,
                    .source_doc_count = 3,
                    .index_count = 1,
                    .indexes = indexes,
                },
            };
            var local_status = runtime_status.LocalTableRuntimeStatuses{ .items = local_items };

            const snapshot: metadata_api.AdminSnapshot = .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "docs",
                    .indexes_json = "{\"semantic_idx\":{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":3,\"embedder\":{\"provider\":\"antfly\",\"model\":\"antflydb/clipclap\"},\"_coverage_incarnation\":42}}",
                    .placement_role = "data",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };

            const encoded = (try encodeSingleIndex(std.testing.allocator, &snapshot, "docs", "semantic_idx", &local_status)).?;
            defer std.testing.allocator.free(encoded);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"rebuilding\":true") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"backfill_active\":true") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"backfill_progress\":1.000") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"backfill_state\":\"running\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"query_visible_doc_count\":3") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"replay_applied_sequence\":0") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"replay_target_sequence\":3") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"replay_catch_up_required\":true") != null);
        }

        test "single embeddings index encoder keeps backfill active while enrichment replay lags" {
            const config_json = "{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":3,\"embedder\":{\"provider\":\"antfly\",\"model\":\"antflydb/clipclap\"},\"_coverage_incarnation\":42}";
            var parsed_config = try ant_json.parseFromSlice(ant_json.Value, std.testing.allocator, config_json, .{});
            defer parsed_config.deinit();
            const config_hash = try expectedCoverageConfigHash(std.testing.allocator, "semantic_idx", parsed_config.value);

            const indexes = try std.testing.allocator.alloc(db_mod.types.DBIndexStats, 1);
            defer std.testing.allocator.free(indexes);
            indexes[0] = .{
                .name = try std.testing.allocator.dupe(u8, "semantic_idx"),
                .kind = .dense_vector,
                .doc_count = 3,
                .node_count = 1,
                .coverage_produced_count = 3,
                .coverage_generation = 42,
                .coverage_config_hash = config_hash,
                .coverage_identity_ready = true,
                .replay_applied_sequence = 3,
                .replay_target_sequence = 3,
                .replay_catch_up_required = false,
            };
            defer std.testing.allocator.free(indexes[0].name);

            const local_items = try std.testing.allocator.alloc(runtime_status.LocalTableRuntimeStatus, 1);
            defer std.testing.allocator.free(local_items);
            local_items[0] = .{
                .group_id = 7,
                .metadata = .{ .source = .live_writer_publish, .freshness = .fresh },
                .stats = .{
                    .doc_count = 3,
                    .source_doc_count = 3,
                    .index_count = 1,
                    .indexes = indexes,
                    .enrichment = .{
                        .enabled = true,
                        .target_sequence = 5,
                        .applied_sequence = 3,
                        .retrying = true,
                    },
                },
            };
            var local_status = runtime_status.LocalTableRuntimeStatuses{ .items = local_items };

            const snapshot: metadata_api.AdminSnapshot = .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "docs",
                    .indexes_json = "{\"semantic_idx\":{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":3,\"embedder\":{\"provider\":\"antfly\",\"model\":\"antflydb/clipclap\"},\"_coverage_incarnation\":42}}",
                    .placement_role = "data",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };

            const encoded = (try encodeSingleIndex(std.testing.allocator, &snapshot, "docs", "semantic_idx", &local_status)).?;
            defer std.testing.allocator.free(encoded);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"rebuilding\":true") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"backfill_active\":true") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"backfill_progress\":0.600") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"replay_applied_sequence\":3") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"replay_target_sequence\":3") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"replay_catch_up_required\":false") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"backfill_state\":\"retrying\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"retrying\":true") != null);
        }

        test "single embeddings index encoder keeps retrying coverage gaps catch-up coherent" {
            const config_json = "{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":3,\"embedder\":{\"provider\":\"antfly\",\"model\":\"antflydb/clipclap\"},\"_coverage_incarnation\":42}";
            var parsed_config = try ant_json.parseFromSlice(ant_json.Value, std.testing.allocator, config_json, .{});
            defer parsed_config.deinit();
            const config_hash = try expectedCoverageConfigHash(std.testing.allocator, "semantic_idx", parsed_config.value);

            const indexes = try std.testing.allocator.alloc(db_mod.types.DBIndexStats, 1);
            defer std.testing.allocator.free(indexes);
            indexes[0] = .{
                .name = try std.testing.allocator.dupe(u8, "semantic_idx"),
                .kind = .dense_vector,
                .doc_count = 1,
                .node_count = 1,
                .coverage_produced_count = 1,
                .coverage_generation = 42,
                .coverage_config_hash = config_hash,
                .coverage_identity_ready = true,
                .replay_applied_sequence = 34,
                .replay_target_sequence = 34,
                .replay_catch_up_required = false,
            };
            defer std.testing.allocator.free(indexes[0].name);

            const local_items = try std.testing.allocator.alloc(runtime_status.LocalTableRuntimeStatus, 1);
            defer std.testing.allocator.free(local_items);
            local_items[0] = .{
                .group_id = 7,
                .metadata = .{ .source = .live_writer_publish, .freshness = .fresh },
                .stats = .{
                    .source_doc_count = 3,
                    .doc_count = 3,
                    .index_count = 1,
                    .indexes = indexes,
                    .enrichment = .{
                        .enabled = true,
                        .target_sequence = 34,
                        .applied_sequence = 34,
                        .retrying = true,
                        .retryable_error_count = 1,
                    },
                },
            };
            var local_status = runtime_status.LocalTableRuntimeStatuses{ .items = local_items };

            const snapshot: metadata_api.AdminSnapshot = .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "docs",
                    .indexes_json = "{\"semantic_idx\":" ++ config_json ++ "}",
                    .placement_role = "data",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };

            const encoded = (try encodeSingleIndex(std.testing.allocator, &snapshot, "docs", "semantic_idx", &local_status)).?;
            defer std.testing.allocator.free(encoded);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"backfill_active\":true") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"backfill_progress\":0.333") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"replay_applied_sequence\":34") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"replay_target_sequence\":34") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"replay_catch_up_required\":false") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"backfill_state\":\"retrying\"") != null);
        }

        test "managed embeddings skipped terminal sources complete backfill without fabricating replay debt" {
            const config_json = "{\"type\":\"embeddings\",\"coverage_policy\":\"strict\",\"field\":\"semantic_content\",\"dimension\":3,\"embedder\":{\"provider\":\"antfly\",\"model\":\"antflydb/clipclap\"},\"_coverage_incarnation\":42}";
            var parsed_config = try ant_json.parseFromSlice(ant_json.Value, std.testing.allocator, config_json, .{});
            defer parsed_config.deinit();
            const config_hash = try expectedCoverageConfigHash(std.testing.allocator, "semantic_idx", parsed_config.value);

            var indexes = [_]db_mod.types.DBIndexStats{.{
                .name = "semantic_idx",
                .kind = .dense_vector,
                .doc_count = 12,
                .node_count = 1,
                .root_node = 1,
                .coverage_produced_count = 12,
                .coverage_skipped_count = 4,
                .coverage_generation = 42,
                .coverage_config_hash = config_hash,
                .coverage_identity_ready = true,
                .replay_applied_sequence = 20,
                .replay_target_sequence = 20,
                .replay_catch_up_required = false,
                .catch_up_active = false,
                .catch_up_phase = .idle,
                .catch_up_applied_sequence = 20,
                .catch_up_target_sequence = 20,
            }};
            var items = [_]runtime_status.LocalTableRuntimeStatus{.{
                .group_id = 7,
                .metadata = .{ .source = .live_writer_publish, .freshness = .fresh },
                .stats = .{
                    .source_doc_count = 16,
                    .doc_count = 16,
                    .index_count = 1,
                    .indexes = indexes[0..],
                    .enrichment = .{
                        .enabled = true,
                        .target_sequence = 20,
                        .applied_sequence = 20,
                        .processed_requests = 16,
                        .skipped_source_count = 4,
                    },
                },
            }};
            var local_status = runtime_status.LocalTableRuntimeStatuses{ .items = items[0..] };
            const snapshot: metadata_api.AdminSnapshot = .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "docs",
                    .indexes_json = "{\"semantic_idx\":" ++ config_json ++ "}",
                    .placement_role = "data",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };

            const encoded = (try encodeSingleIndex(std.testing.allocator, &snapshot, "docs", "semantic_idx", &local_status)).?;
            defer std.testing.allocator.free(encoded);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"rebuilding\":false") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"backfill_active\":false") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"backfill_progress\":1.000") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"backfill_state\":\"degraded\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"replay_applied_sequence\":20") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"replay_target_sequence\":20") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"replay_catch_up_required\":false") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"policy\":\"strict\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"source_total\":16,\"produced\":12,\"skipped\":4") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"settled\":16,\"uncovered\":4,\"pending\":0") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"complete\":false") != null);
        }

        test "external embeddings index readiness does not require table doc coverage" {
            const config_json = "{\"type\":\"embeddings\",\"dimension\":1536,\"external\":true,\"_coverage_incarnation\":42}";
            var parsed_config = try ant_json.parseFromSlice(ant_json.Value, std.testing.allocator, config_json, .{});
            defer parsed_config.deinit();
            const config_hash = try expectedCoverageConfigHash(std.testing.allocator, "vec", parsed_config.value);
            const indexes = try std.testing.allocator.alloc(db_mod.types.DBIndexStats, 1);
            defer std.testing.allocator.free(indexes);
            indexes[0] = .{
                .name = try std.testing.allocator.dupe(u8, "vec"),
                .kind = .dense_vector,
                .doc_count = 50_000,
                .serving_snapshot_ready = true,
                .publication_target_ready = true,
                .publication_target_count = 50_000,
                .node_count = 24,
                .coverage_produced_count = 50_000,
                .coverage_generation = 42,
                .coverage_config_hash = config_hash,
                .coverage_identity_ready = true,
                .replay_applied_sequence = 502,
                .replay_target_sequence = 502,
                .replay_catch_up_required = false,
                .backfill_active = true,
                .backfill_progress = 1.0,
            };
            defer std.testing.allocator.free(indexes[0].name);

            const local_items = try std.testing.allocator.alloc(runtime_status.LocalTableRuntimeStatus, 1);
            defer std.testing.allocator.free(local_items);
            local_items[0] = .{
                .group_id = 7,
                .metadata = .{ .source = .live_writer_publish, .freshness = .fresh },
                .stats = .{
                    .source_doc_count = 50_001,
                    .doc_count = 50_001,
                    .index_count = 1,
                    .indexes = indexes,
                },
            };
            var local_status = runtime_status.LocalTableRuntimeStatuses{ .items = local_items };

            const snapshot: metadata_api.AdminSnapshot = .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "docs",
                    .indexes_json = "{\"vec\":" ++ config_json ++ "}",
                    .placement_role = "data",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };

            const encoded = (try encodeSingleIndex(std.testing.allocator, &snapshot, "docs", "vec", &local_status)).?;
            defer std.testing.allocator.free(encoded);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"rebuilding\":false") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"backfill_active\":false") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"backfill_state\":\"ready\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"total_indexed\":50000") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"query_visible_doc_count\":50000") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"published_doc_count\":50000") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"coverage\":{\"policy\":\"external\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"pending\":1") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"complete\":false") != null);
        }

        test "embeddings index status reports dense catch-up phase separately from published visibility" {
            const config_json = "{\"type\":\"embeddings\",\"dimension\":384,\"external\":true}";
            var parsed_config = try ant_json.parseFromSlice(ant_json.Value, std.testing.allocator, config_json, .{});
            defer parsed_config.deinit();
            const identity = (try indexRuntimeIdentity(std.testing.allocator, "dense_idx", parsed_config.value)).?;

            const indexes = try std.testing.allocator.alloc(db_mod.types.DBIndexStats, 1);
            defer std.testing.allocator.free(indexes);
            indexes[0] = .{
                .name = try std.testing.allocator.dupe(u8, "dense_idx"),
                .kind = .dense_vector,
                .doc_count = 25_000,
                .node_count = 128,
                .root_node = 9,
                .replay_applied_sequence = 700,
                .replay_target_sequence = 701,
                .replay_catch_up_required = true,
                .catch_up_active = true,
                .catch_up_phase = .idle,
                .catch_up_applied_sequence = 700,
                .catch_up_target_sequence = 701,
                .coverage_generation = identity.incarnation,
                .coverage_config_hash = identity.config_hash,
                .coverage_identity_ready = true,
            };
            defer std.testing.allocator.free(indexes[0].name);

            const local_items = try std.testing.allocator.alloc(runtime_status.LocalTableRuntimeStatus, 1);
            defer std.testing.allocator.free(local_items);
            local_items[0] = .{
                .group_id = 7,
                .metadata = .{ .source = .live_writer_publish, .freshness = .fresh },
                .stats = .{
                    .doc_count = 25_000,
                    .index_count = 1,
                    .indexes = indexes,
                    .async_indexing = .{
                        .dense_catch_up = .{
                            .active = true,
                            .phase = .replay,
                            .current_sequence = 700,
                            .current_target_sequence = 701,
                        },
                    },
                },
            };
            var local_status = runtime_status.LocalTableRuntimeStatuses{ .items = local_items };

            const snapshot: metadata_api.AdminSnapshot = .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "docs",
                    .indexes_json = "{\"dense_idx\":" ++ config_json ++ "}",
                    .placement_role = "data",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };

            const encoded = (try encodeSingleIndex(std.testing.allocator, &snapshot, "docs", "dense_idx", &local_status)).?;
            defer std.testing.allocator.free(encoded);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"doc_count\":25000") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"query_visible_doc_count\":25000") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"published_doc_count\":25000") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"dense_replay_applied_sequence\":700") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"dense_replay_target_sequence\":701") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"dense_publish_pending\":true") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"replay_catch_up_required\":true") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"catch_up_phase\":\"replay\"") != null);
        }

        test "embeddings index status ignores inactive stale catch-up progress once dense coverage is visible" {
            const config_json = "{\"type\":\"embeddings\",\"dimension\":512,\"external\":true}";
            var parsed_config = try ant_json.parseFromSlice(ant_json.Value, std.testing.allocator, config_json, .{});
            defer parsed_config.deinit();
            const identity = (try indexRuntimeIdentity(std.testing.allocator, "dense_idx", parsed_config.value)).?;
            const indexes = try std.testing.allocator.alloc(db_mod.types.DBIndexStats, 1);
            defer std.testing.allocator.free(indexes);
            indexes[0] = .{
                .name = try std.testing.allocator.dupe(u8, "dense_idx"),
                .kind = .dense_vector,
                .doc_count = 217_500,
                .node_count = 3_300,
                .root_node = 1,
                .publication_target_count = 217_500,
                .publication_target_ready = true,
                .serving_snapshot_ready = true,
                .coverage_generation = identity.incarnation,
                .coverage_config_hash = identity.config_hash,
                .coverage_identity_ready = true,
                .replay_applied_sequence = 325,
                .replay_target_sequence = 325,
                .replay_catch_up_required = false,
                .catch_up_active = false,
                .catch_up_applied_sequence = 77,
                .catch_up_target_sequence = 325,
                .backfill_active = false,
                .backfill_progress = 1.0,
            };
            defer std.testing.allocator.free(indexes[0].name);

            const local_items = try std.testing.allocator.alloc(runtime_status.LocalTableRuntimeStatus, 1);
            defer std.testing.allocator.free(local_items);
            local_items[0] = .{
                .group_id = 7,
                .metadata = .{ .source = .live_writer_publish, .freshness = .fresh },
                .stats = .{
                    .doc_count = 217_500,
                    .index_count = 1,
                    .indexes = indexes,
                },
            };
            var local_status = runtime_status.LocalTableRuntimeStatuses{ .items = local_items };

            const snapshot: metadata_api.AdminSnapshot = .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "docs",
                    .indexes_json = "{\"dense_idx\":{\"type\":\"embeddings\",\"dimension\":512,\"external\":true}}",
                    .placement_role = "data",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };

            const encoded = (try encodeSingleIndex(std.testing.allocator, &snapshot, "docs", "dense_idx", &local_status)).?;
            defer std.testing.allocator.free(encoded);
            try ant_json.testing.expectSubsetJsonText(
                std.testing.allocator,
                "{\"status\":{\"rebuilding\":false,\"backfill_active\":false,\"publication\":{\"target_vectors\":217500,\"searchable_vectors\":217500,\"complete\":true},\"dense_publish_pending\":false,\"replay_applied_sequence\":325,\"replay_target_sequence\":325,\"replay_catch_up_required\":false,\"catch_up_applied_sequence\":325,\"catch_up_phase\":\"idle\"}}",
                encoded,
            );
        }

        test "managed embeddings readiness ignores finalizing catch-up after rate-limit recovery" {
            const config_json = "{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":3,\"embedder\":{\"provider\":\"antfly\",\"model\":\"antflydb/clipclap\"},\"_coverage_incarnation\":42}";
            var parsed_config = try ant_json.parseFromSlice(ant_json.Value, std.testing.allocator, config_json, .{});
            defer parsed_config.deinit();
            const config_hash = try expectedCoverageConfigHash(std.testing.allocator, "semantic_idx", parsed_config.value);
            const indexes = try std.testing.allocator.alloc(db_mod.types.DBIndexStats, 1);
            defer std.testing.allocator.free(indexes);
            indexes[0] = .{
                .name = try std.testing.allocator.dupe(u8, "semantic_idx"),
                .kind = .dense_vector,
                .doc_count = 3,
                .node_count = 1,
                .root_node = 1,
                .publication_target_count = 3,
                .publication_target_ready = true,
                .coverage_produced_count = 3,
                .coverage_generation = 42,
                .coverage_config_hash = config_hash,
                .coverage_identity_ready = true,
                .replay_applied_sequence = 8,
                .replay_target_sequence = 8,
                .replay_catch_up_required = false,
                .catch_up_active = true,
                .catch_up_phase = .applied_sequence_flush,
                .catch_up_applied_sequence = 8,
                .catch_up_target_sequence = 8,
                .backfill_active = true,
                .backfill_progress = 0.5,
            };
            defer std.testing.allocator.free(indexes[0].name);

            const local_items = try std.testing.allocator.alloc(runtime_status.LocalTableRuntimeStatus, 1);
            defer std.testing.allocator.free(local_items);
            local_items[0] = .{
                .group_id = 7,
                .metadata = .{ .source = .live_writer_publish, .freshness = .fresh },
                .stats = .{
                    .source_doc_count = 3,
                    .doc_count = 3,
                    .index_count = 1,
                    .indexes = indexes,
                    .enrichment = .{
                        .enabled = true,
                        .target_sequence = 6,
                        .applied_sequence = 6,
                        .retryable_error_count = 10,
                    },
                },
            };
            var local_status = runtime_status.LocalTableRuntimeStatuses{ .items = local_items };

            const snapshot: metadata_api.AdminSnapshot = .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "docs",
                    .indexes_json = "{\"semantic_idx\":" ++ config_json ++ "}",
                    .placement_role = "data",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };

            const encoded = (try encodeSingleIndex(std.testing.allocator, &snapshot, "docs", "semantic_idx", &local_status)).?;
            defer std.testing.allocator.free(encoded);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"rebuilding\":false") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"backfill_active\":false") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"backfill_progress\":1.000") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"backfill_state\":\"ready\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"replay_applied_sequence\":8") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"replay_target_sequence\":8") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"replay_catch_up_required\":false") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"catch_up_active\":false") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"catch_up_applied_sequence\":8") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"catch_up_phase\":\"idle\"") != null);
        }

        test "partial coverage embeddings readiness counts skipped source units" {
            const config_json = "{\"type\":\"embeddings\",\"coverage_policy\":\"partial\",\"template\":\"{{#if image_url}}{{remoteMedia url=image_url}}{{/if}}\",\"dimension\":512,\"embedder\":{\"provider\":\"antfly\",\"model\":\"antflydb/clipclap\"},\"_coverage_incarnation\":42}";
            var parsed_config = try ant_json.parseFromSlice(ant_json.Value, std.testing.allocator, config_json, .{});
            defer parsed_config.deinit();
            const config_hash = try expectedCoverageConfigHash(std.testing.allocator, "visual_idx", parsed_config.value);
            const indexes = try std.testing.allocator.alloc(db_mod.types.DBIndexStats, 1);
            defer std.testing.allocator.free(indexes);
            indexes[0] = .{
                .name = try std.testing.allocator.dupe(u8, "visual_idx"),
                .kind = .dense_vector,
                .doc_count = 1,
                .node_count = 1,
                .root_node = 1,
                .coverage_produced_count = 1,
                .coverage_skipped_count = 1,
                .coverage_generation = 42,
                .coverage_config_hash = config_hash,
                .coverage_identity_ready = true,
                .replay_applied_sequence = 2,
                .replay_target_sequence = 2,
                .replay_catch_up_required = false,
                .backfill_active = false,
                .backfill_progress = 1.0,
            };
            defer std.testing.allocator.free(indexes[0].name);

            const local_items = try std.testing.allocator.alloc(runtime_status.LocalTableRuntimeStatus, 1);
            defer std.testing.allocator.free(local_items);
            local_items[0] = .{
                .group_id = 7,
                .metadata = .{ .source = .live_writer_publish, .freshness = .fresh },
                .stats = .{
                    .source_doc_count = 2,
                    .doc_count = 2,
                    .index_count = 1,
                    .indexes = indexes,
                    .enrichment = .{
                        .enabled = true,
                        .target_sequence = 2,
                        .applied_sequence = 2,
                        .skipped_source_count = 1,
                    },
                },
            };
            var local_status = runtime_status.LocalTableRuntimeStatuses{ .items = local_items };

            const snapshot: metadata_api.AdminSnapshot = .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "docs",
                    .indexes_json = "{\"visual_idx\":" ++ config_json ++ "}",
                    .placement_role = "data",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };

            const encoded = (try encodeSingleIndex(std.testing.allocator, &snapshot, "docs", "visual_idx", &local_status)).?;
            defer std.testing.allocator.free(encoded);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"rebuilding\":false") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"backfill_active\":false") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"replay_catch_up_required\":false") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"coverage\":{\"policy\":\"partial\",\"observation_complete\":true") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"observation_incomplete_reasons\":[]") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"config_fingerprint\":\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"summary_ready\":true,\"config_mismatch_group_count\":0,\"source_total\":2,\"produced\":1,\"skipped\":1") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"pending\":0") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"complete\":true") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"skipped_source_count\":1") != null);
        }

        test "partial coverage embeddings readiness does not mask pending enrichment" {
            const config_json = "{\"type\":\"embeddings\",\"coverage_policy\":\"partial\",\"template\":\"{{#if image_url}}{{remoteMedia url=image_url}}{{/if}}\",\"dimension\":512,\"embedder\":{\"provider\":\"antfly\",\"model\":\"antflydb/clipclap\"},\"_coverage_incarnation\":42}";
            var parsed_config = try ant_json.parseFromSlice(ant_json.Value, std.testing.allocator, config_json, .{});
            defer parsed_config.deinit();
            const config_hash = try expectedCoverageConfigHash(std.testing.allocator, "visual_idx", parsed_config.value);
            const indexes = try std.testing.allocator.alloc(db_mod.types.DBIndexStats, 1);
            defer std.testing.allocator.free(indexes);
            indexes[0] = .{
                .name = try std.testing.allocator.dupe(u8, "visual_idx"),
                .kind = .dense_vector,
                .doc_count = 1,
                .node_count = 1,
                .root_node = 1,
                .coverage_produced_count = 1,
                .coverage_skipped_count = 1,
                .coverage_generation = 42,
                .coverage_config_hash = config_hash,
                .coverage_identity_ready = true,
                .replay_applied_sequence = 1,
                .replay_target_sequence = 3,
                .replay_catch_up_required = true,
                .backfill_active = true,
                .backfill_progress = 0.333,
            };
            defer std.testing.allocator.free(indexes[0].name);

            const local_items = try std.testing.allocator.alloc(runtime_status.LocalTableRuntimeStatus, 1);
            defer std.testing.allocator.free(local_items);
            local_items[0] = .{
                .group_id = 7,
                .metadata = .{ .source = .live_writer_publish, .freshness = .fresh },
                .stats = .{
                    .source_doc_count = 2,
                    .doc_count = 2,
                    .index_count = 1,
                    .indexes = indexes,
                    .enrichment = .{
                        .enabled = true,
                        .target_sequence = 3,
                        .applied_sequence = 1,
                        .skipped_source_count = 1,
                    },
                },
            };
            var local_status = runtime_status.LocalTableRuntimeStatuses{ .items = local_items };

            const snapshot: metadata_api.AdminSnapshot = .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "docs",
                    .indexes_json = "{\"visual_idx\":" ++ config_json ++ "}",
                    .placement_role = "data",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };

            const encoded = (try encodeSingleIndex(std.testing.allocator, &snapshot, "docs", "visual_idx", &local_status)).?;
            defer std.testing.allocator.free(encoded);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"rebuilding\":true") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"backfill_active\":true") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"backfill_state\":\"running\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"replay_catch_up_required\":true") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"coverage\":{\"policy\":\"partial\",\"observation_complete\":true") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"summary_ready\":true,\"config_mismatch_group_count\":0,\"source_total\":2,\"produced\":1,\"skipped\":1") != null);
        }

        test "managed embeddings readiness prefers replay completion once docs are indexed" {
            const config_json = "{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":3,\"embedder\":{\"provider\":\"antfly\",\"model\":\"antflydb/clipclap\"}}";
            var parsed_config = try ant_json.parseFromSlice(ant_json.Value, std.testing.allocator, config_json, .{});
            defer parsed_config.deinit();
            const identity = (try indexRuntimeIdentity(std.testing.allocator, "semantic_idx", parsed_config.value)).?;
            const indexes = try std.testing.allocator.alloc(db_mod.types.DBIndexStats, 1);
            defer std.testing.allocator.free(indexes);
            indexes[0] = .{
                .name = try std.testing.allocator.dupe(u8, "semantic_idx"),
                .kind = .dense_vector,
                .doc_count = 1,
                .node_count = 1,
                .publication_target_count = 1,
                .publication_target_ready = true,
                .serving_snapshot_ready = true,
                .coverage_generation = identity.incarnation,
                .coverage_config_hash = identity.config_hash,
                .coverage_identity_ready = true,
                .replay_applied_sequence = 2,
                .replay_target_sequence = 2,
                .replay_catch_up_required = false,
                .backfill_active = true,
                .backfill_progress = 0.5,
            };
            defer std.testing.allocator.free(indexes[0].name);

            const local_items = try std.testing.allocator.alloc(runtime_status.LocalTableRuntimeStatus, 1);
            defer std.testing.allocator.free(local_items);
            local_items[0] = .{
                .group_id = 7,
                .metadata = .{ .source = .background_refresh, .freshness = .fresh },
                .stats = .{
                    .doc_count = 2,
                    .index_count = 1,
                    .indexes = indexes,
                    .enrichment = .{
                        .enabled = true,
                        .processed_requests = 2,
                    },
                },
            };
            var local_status = runtime_status.LocalTableRuntimeStatuses{ .items = local_items };

            const snapshot: metadata_api.AdminSnapshot = .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "docs",
                    .indexes_json = "{\"semantic_idx\":" ++ config_json ++ "}",
                    .placement_role = "data",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };

            const encoded = (try encodeSingleIndex(std.testing.allocator, &snapshot, "docs", "semantic_idx", &local_status)).?;
            defer std.testing.allocator.free(encoded);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"rebuilding\":false") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"backfill_active\":false") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"backfill_progress\":1.000") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"backfill_state\":\"ready\"") != null);
        }

        test "managed embeddings readiness does not require table doc count once replay is complete" {
            const config_json = "{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":3,\"embedder\":{\"provider\":\"antfly\",\"model\":\"antflydb/clipclap\"}}";
            var parsed_config = try ant_json.parseFromSlice(ant_json.Value, std.testing.allocator, config_json, .{});
            defer parsed_config.deinit();
            const identity = (try indexRuntimeIdentity(std.testing.allocator, "semantic_idx", parsed_config.value)).?;
            const indexes = try std.testing.allocator.alloc(db_mod.types.DBIndexStats, 1);
            defer std.testing.allocator.free(indexes);
            indexes[0] = .{
                .name = try std.testing.allocator.dupe(u8, "semantic_idx"),
                .kind = .dense_vector,
                .doc_count = 1,
                .node_count = 1,
                .publication_target_count = 1,
                .publication_target_ready = true,
                .serving_snapshot_ready = true,
                .coverage_generation = identity.incarnation,
                .coverage_config_hash = identity.config_hash,
                .coverage_identity_ready = true,
                .replay_applied_sequence = 2,
                .replay_target_sequence = 2,
                .replay_catch_up_required = false,
                .backfill_active = true,
                .backfill_progress = 0.5,
            };
            defer std.testing.allocator.free(indexes[0].name);

            const local_items = try std.testing.allocator.alloc(runtime_status.LocalTableRuntimeStatus, 1);
            defer std.testing.allocator.free(local_items);
            local_items[0] = .{
                .group_id = 7,
                .metadata = .{ .source = .background_refresh, .freshness = .fresh },
                .stats = .{
                    .doc_count = 0,
                    .index_count = 1,
                    .indexes = indexes,
                    .enrichment = .{
                        .enabled = true,
                    },
                },
            };
            var local_status = runtime_status.LocalTableRuntimeStatuses{ .items = local_items };

            const snapshot: metadata_api.AdminSnapshot = .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "docs",
                    .indexes_json = "{\"semantic_idx\":" ++ config_json ++ "}",
                    .placement_role = "data",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };

            const encoded = (try encodeSingleIndex(std.testing.allocator, &snapshot, "docs", "semantic_idx", &local_status)).?;
            defer std.testing.allocator.free(encoded);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"rebuilding\":false") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"backfill_active\":false") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"backfill_progress\":1.000") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"backfill_state\":\"ready\"") != null);
        }

        test "embeddings index replay completion without artifact visibility is not ready" {
            const config_json = "{\"type\":\"embeddings\",\"dimension\":512,\"external\":true}";
            var parsed_config = try ant_json.parseFromSlice(ant_json.Value, std.testing.allocator, config_json, .{});
            defer parsed_config.deinit();
            const identity = (try indexRuntimeIdentity(std.testing.allocator, "vec", parsed_config.value)).?;
            const indexes = try std.testing.allocator.alloc(db_mod.types.DBIndexStats, 1);
            defer std.testing.allocator.free(indexes);
            indexes[0] = .{
                .name = try std.testing.allocator.dupe(u8, "vec"),
                .kind = .dense_vector,
                .doc_count = 0,
                .node_count = 0,
                .root_node = 0,
                .publication_target_ready = true,
                .coverage_generation = identity.incarnation,
                .coverage_config_hash = identity.config_hash,
                .coverage_identity_ready = true,
                .replay_applied_sequence = 4000,
                .replay_target_sequence = 4000,
                .replay_catch_up_required = false,
                .backfill_active = false,
                .backfill_progress = 1.0,
            };
            defer std.testing.allocator.free(indexes[0].name);

            const local_items = try std.testing.allocator.alloc(runtime_status.LocalTableRuntimeStatus, 1);
            defer std.testing.allocator.free(local_items);
            local_items[0] = .{
                .group_id = 7,
                .metadata = .{
                    .source = .background_refresh,
                    .freshness = .fresh,
                },
                .stats = .{
                    .doc_count = 12,
                    .index_count = 1,
                    .indexes = indexes,
                },
            };
            var local_status = runtime_status.LocalTableRuntimeStatuses{ .items = local_items };

            const snapshot: metadata_api.AdminSnapshot = .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "docs",
                    .indexes_json = "{\"vec\":" ++ config_json ++ "}",
                    .placement_role = "data",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };

            const encoded = (try encodeSingleIndex(std.testing.allocator, &snapshot, "docs", "vec", &local_status)).?;
            defer std.testing.allocator.free(encoded);
            try ant_json.testing.expectSubsetJsonText(
                std.testing.allocator,
                "{\"status\":{\"rebuilding\":false,\"backfill_active\":false,\"backfill_state\":\"ready\",\"publication\":{\"target_vectors\":0,\"searchable_vectors\":0,\"complete\":false},\"dense_publish_pending\":true,\"replay_applied_sequence\":4000,\"replay_target_sequence\":4000,\"replay_catch_up_required\":false,\"milestones\":{\"queryable\":{\"reached\":false,\"blockers\":[\"publication\"]}}}}",
                encoded,
            );
        }

        test "empty embeddings index status is ready without dense artifact visibility" {
            const config_json = "{\"type\":\"embeddings\",\"dimension\":3,\"external\":true}";
            var parsed_config = try ant_json.parseFromSlice(ant_json.Value, std.testing.allocator, config_json, .{});
            defer parsed_config.deinit();
            const identity = (try indexRuntimeIdentity(std.testing.allocator, "semantic_idx", parsed_config.value)).?;

            const indexes = try std.testing.allocator.alloc(db_mod.types.DBIndexStats, 1);
            defer std.testing.allocator.free(indexes);
            indexes[0] = .{
                .name = try std.testing.allocator.dupe(u8, "semantic_idx"),
                .kind = .dense_vector,
                .doc_count = 0,
                .node_count = 0,
                .root_node = 0,
                .publication_target_count = 0,
                .publication_target_ready = true,
                .serving_snapshot_ready = true,
                .replay_applied_sequence = 1,
                .replay_target_sequence = 1,
                .replay_catch_up_required = false,
                .backfill_active = true,
                .backfill_progress = 0.0,
                .coverage_generation = identity.incarnation,
                .coverage_config_hash = identity.config_hash,
                .coverage_identity_ready = true,
            };
            defer std.testing.allocator.free(indexes[0].name);

            const local_items = try std.testing.allocator.alloc(runtime_status.LocalTableRuntimeStatus, 1);
            defer std.testing.allocator.free(local_items);
            local_items[0] = .{
                .group_id = 7,
                .metadata = .{
                    .source = .background_refresh,
                    .freshness = .fresh,
                },
                .stats = .{
                    .doc_count = 0,
                    .index_count = 1,
                    .indexes = indexes,
                    .enrichment = .{
                        .enabled = true,
                        .applied_sequence = 1,
                        .target_sequence = 1,
                    },
                },
            };
            var local_status = runtime_status.LocalTableRuntimeStatuses{ .items = local_items };

            const snapshot: metadata_api.AdminSnapshot = .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "docs",
                    .indexes_json = "{\"semantic_idx\":" ++ config_json ++ "}",
                    .placement_role = "data",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };

            const encoded = (try encodeSingleIndex(std.testing.allocator, &snapshot, "docs", "semantic_idx", &local_status)).?;
            defer std.testing.allocator.free(encoded);
            try ant_json.testing.expectSubsetJsonText(
                std.testing.allocator,
                "{\"status\":{\"rebuilding\":false,\"backfill_active\":false,\"backfill_state\":\"ready\",\"publication\":{\"target_vectors\":0,\"searchable_vectors\":0,\"complete\":true},\"dense_publish_pending\":false,\"replay_applied_sequence\":1,\"replay_target_sequence\":1}}",
                encoded,
            );
        }

        test "single embeddings index encoder keeps partial backfill active while indexed docs lag table docs" {
            const config_json = "{\"type\":\"embeddings\",\"coverage_policy\":\"partial\",\"field\":\"body\",\"dimension\":3,\"embedder\":{\"provider\":\"antfly\",\"model\":\"antflydb/clipclap\"},\"_coverage_incarnation\":42}";
            var parsed_config = try ant_json.parseFromSlice(ant_json.Value, std.testing.allocator, config_json, .{});
            defer parsed_config.deinit();
            const config_hash = try expectedCoverageConfigHash(std.testing.allocator, "semantic_idx", parsed_config.value);

            const indexes = try std.testing.allocator.alloc(db_mod.types.DBIndexStats, 1);
            defer std.testing.allocator.free(indexes);
            indexes[0] = .{
                .name = try std.testing.allocator.dupe(u8, "semantic_idx"),
                .kind = .dense_vector,
                .doc_count = 0,
                .node_count = 1,
                .coverage_generation = 42,
                .coverage_config_hash = config_hash,
                .coverage_identity_ready = true,
                .replay_applied_sequence = 1,
                .replay_target_sequence = 1,
            };
            defer std.testing.allocator.free(indexes[0].name);

            const local_items = try std.testing.allocator.alloc(runtime_status.LocalTableRuntimeStatus, 1);
            defer std.testing.allocator.free(local_items);
            local_items[0] = .{
                .group_id = 7,
                .metadata = .{ .source = .live_writer_publish, .freshness = .fresh },
                .stats = .{
                    .doc_count = 3,
                    .source_doc_count = 3,
                    .index_count = 1,
                    .indexes = indexes,
                    .enrichment = .{
                        .enabled = true,
                    },
                },
            };
            var local_status = runtime_status.LocalTableRuntimeStatuses{ .items = local_items };

            const snapshot: metadata_api.AdminSnapshot = .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "docs",
                    .indexes_json = "{\"semantic_idx\":{\"type\":\"embeddings\",\"coverage_policy\":\"partial\",\"field\":\"body\",\"dimension\":3,\"embedder\":{\"provider\":\"antfly\",\"model\":\"antflydb/clipclap\"},\"_coverage_incarnation\":42}}",
                    .placement_role = "data",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };

            const encoded = (try encodeSingleIndex(std.testing.allocator, &snapshot, "docs", "semantic_idx", &local_status)).?;
            defer std.testing.allocator.free(encoded);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"backfill_active\":true") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"backfill_progress\":0.000") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"backfill_state\":\"running\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"replay_applied_sequence\":1") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"replay_target_sequence\":1") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"replay_catch_up_required\":false") != null);
        }

        test "created graph metric configuration projects closed nested schemas" {
            const alloc = std.testing.allocator;
            const config =
                \\{"type":"graph","metrics":{"api_key":{"kind":"pagerank","max_iterations":20,"edge_filter":{"types":["selected"],"secret":"private"},"credentials":"private"}}}
            ;
            const expected =
                \\{"name":"graph_idx","type":"graph","metrics":{"api_key":{"kind":"pagerank","max_iterations":20,"edge_filter":{"types":["selected"]}}}}
            ;
            const created = try encodeCreatedIndexConfig(alloc, "graph_idx", config);
            defer alloc.free(created);
            try ant_json.testing.expectEqualJsonText(alloc, expected, created);
            const stored = (try encodeSingleIndexConfig(alloc, "{\"graph_idx\":" ++ config ++ "}", "graph_idx")).?;
            defer alloc.free(stored);
            try ant_json.testing.expectEqualJsonText(alloc, expected, stored);
        }

        test "index encoders expose graph metric runtime ownership summary" {
            const alloc = std.testing.allocator;
            const shard_a_indexes = try alloc.alloc(db_mod.types.DBIndexStats, 1);
            defer alloc.free(shard_a_indexes);
            shard_a_indexes[0] = .{
                .name = try alloc.dupe(u8, "graph_idx"),
                .kind = .graph,
                .edge_count = 12,
            };
            defer alloc.free(shard_a_indexes[0].name);

            const shard_b_indexes = try alloc.alloc(db_mod.types.DBIndexStats, 1);
            defer alloc.free(shard_b_indexes);
            shard_b_indexes[0] = .{
                .name = try alloc.dupe(u8, "graph_idx"),
                .kind = .graph,
                .edge_count = 8,
            };
            defer alloc.free(shard_b_indexes[0].name);

            const local_items = try alloc.alloc(runtime_status.LocalTableRuntimeStatus, 2);
            defer alloc.free(local_items);
            local_items[0] = .{
                .group_id = 7,
                .metadata = .{ .source = .cached_snapshot, .freshness = .fresh },
                .stats = .{
                    .doc_count = 4,
                    .index_count = 1,
                    .indexes = shard_a_indexes,
                    .graph_metric_runtime = .{
                        .enabled = true,
                        .role = .worker_pool,
                        .owner_id_hash = 0x11,
                        .worker_id_hash = 0x21,
                        .worker_count = 2,
                        .lease_owned = true,
                        .has_lease = true,
                        .takeover_count = 1,
                        .ticks_started = 4,
                        .ticks_completed = 3,
                        .durable_progress_ticks = 2,
                        .total_pages_claimed = 5,
                        .total_pages_completed = 4,
                        .last_pages_claimed = 2,
                        .last_pages_completed = 1,
                    },
                },
            };
            local_items[1] = .{
                .group_id = 8,
                .metadata = .{ .source = .cached_snapshot, .freshness = .fresh },
                .stats = .{
                    .doc_count = 3,
                    .index_count = 1,
                    .indexes = shard_b_indexes,
                    .graph_metric_runtime = .{
                        .enabled = true,
                        .role = .worker_pool,
                        .owner_id_hash = 0x22,
                        .worker_id_hash = 0x42,
                        .worker_count = 1,
                        .lost_leases = 3,
                        .ticks_started = 6,
                        .ticks_completed = 5,
                        .durable_progress_ticks = 4,
                        .total_pages_claimed = 7,
                        .total_pages_completed = 6,
                        .last_pages_claimed = 4,
                        .last_pages_completed = 3,
                    },
                },
            };
            var local_status = runtime_status.LocalTableRuntimeStatuses{ .items = local_items };

            const snapshot: metadata_api.AdminSnapshot = .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "docs",
                    .indexes_json = "{\"graph_idx\":{\"type\":\"graph\"}}",
                    .placement_role = "data",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };

            const encoded = (try encodeSingleIndex(alloc, &snapshot, "docs", "graph_idx", &local_status)).?;
            defer alloc.free(encoded);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"status\":{\"index_type\":\"graph\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"graph_metric_runtime\":{\"enabled\":true,\"role\":\"worker_pool\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"owner_id_hash\":51") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"worker_count\":3") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"takeover_count\":1") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"lost_leases\":3") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"ticks_started\":10") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"total_pages_claimed\":12") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"last_pages_completed\":4") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"shard_status\":{\"7\":{\"index_type\":\"graph\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"owner_id_hash\":17") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"8\":{\"index_type\":\"graph\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"owner_id_hash\":34") != null);
        }

        test "index encoders expose mixed graph metric runtime roles without aggregate role" {
            const alloc = std.testing.allocator;
            var config = try ant_json.parseFromSlice(ant_json.Value, alloc, "{\"type\":\"graph\"}", .{});
            defer config.deinit();
            const identity = (try indexRuntimeIdentity(alloc, "graph_idx", config.value)).?;
            const shard_a_indexes = try alloc.alloc(db_mod.types.DBIndexStats, 1);
            defer alloc.free(shard_a_indexes);
            shard_a_indexes[0] = .{
                .name = try alloc.dupe(u8, "graph_idx"),
                .kind = .graph,
                .edge_count = 12,
                .coverage_generation = identity.incarnation,
                .coverage_config_hash = identity.config_hash,
                .coverage_identity_ready = true,
            };
            defer alloc.free(shard_a_indexes[0].name);

            const shard_b_indexes = try alloc.alloc(db_mod.types.DBIndexStats, 1);
            defer alloc.free(shard_b_indexes);
            shard_b_indexes[0] = .{
                .name = try alloc.dupe(u8, "graph_idx"),
                .kind = .graph,
                .edge_count = 8,
                .graph_counts_pending = true,
                .coverage_generation = identity.incarnation,
                .coverage_config_hash = identity.config_hash,
                .coverage_identity_ready = true,
            };
            defer alloc.free(shard_b_indexes[0].name);

            const local_items = try alloc.alloc(runtime_status.LocalTableRuntimeStatus, 2);
            defer alloc.free(local_items);
            local_items[0] = .{
                .group_id = 7,
                .metadata = .{ .source = .cached_snapshot, .freshness = .fresh },
                .stats = .{
                    .doc_count = 4,
                    .index_count = 1,
                    .indexes = shard_a_indexes,
                    .graph_metric_runtime = .{
                        .enabled = true,
                        .role = .coordinator,
                        .owner_id_hash = 0x11,
                        .worker_count = 0,
                        .has_lease = true,
                        .total_coordinator_steps = 3,
                        .total_retired_input_records = 512,
                        .last_retired_input_records = 256,
                        .total_published = 1,
                    },
                },
            };
            local_items[1] = .{
                .group_id = 8,
                .metadata = .{ .source = .cached_snapshot, .freshness = .fresh },
                .stats = .{
                    .doc_count = 3,
                    .index_count = 1,
                    .indexes = shard_b_indexes,
                    .graph_metric_runtime = .{
                        .enabled = true,
                        .role = .worker_pool,
                        .owner_id_hash = 0x22,
                        .worker_id_hash = 0x42,
                        .worker_count = 2,
                        .has_lease = true,
                        .total_worker_steps = 5,
                        .total_pages_completed = 4,
                    },
                },
            };
            var local_status = runtime_status.LocalTableRuntimeStatuses{ .items = local_items };

            const snapshot: metadata_api.AdminSnapshot = .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "docs",
                    .indexes_json = "{\"graph_idx\":{\"type\":\"graph\"}}",
                    .placement_role = "data",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };

            const encoded = (try encodeSingleIndex(alloc, &snapshot, "docs", "graph_idx", &local_status)).?;
            defer alloc.free(encoded);
            var parsed = try ant_json.parseFromSlice(ant_json.Value, alloc, encoded, .{});
            defer parsed.deinit();

            const aggregate_runtime = parsed.value.object.get("status").?.object.get("graph_metric_runtime").?.object;
            try std.testing.expect(parsed.value.object.get("status").?.object.get("counts_pending").?.bool);
            try std.testing.expect(aggregate_runtime.get("role") == null);
            try std.testing.expectEqual(@as(i64, 0x33), aggregate_runtime.get("owner_id_hash").?.integer);
            try std.testing.expectEqual(@as(i64, 2), aggregate_runtime.get("worker_count").?.integer);
            try std.testing.expectEqual(@as(i64, 3), aggregate_runtime.get("total_coordinator_steps").?.integer);
            try std.testing.expectEqual(@as(i64, 512), aggregate_runtime.get("total_retired_input_records").?.integer);
            try std.testing.expectEqual(@as(i64, 256), aggregate_runtime.get("last_retired_input_records").?.integer);
            try std.testing.expectEqual(@as(i64, 5), aggregate_runtime.get("total_worker_steps").?.integer);
            try std.testing.expectEqual(@as(i64, 4), aggregate_runtime.get("total_pages_completed").?.integer);

            const shard_status = parsed.value.object.get("shard_status").?.object;
            try std.testing.expect(!shard_status.get("7").?.object.get("counts_pending").?.bool);
            try std.testing.expect(shard_status.get("8").?.object.get("counts_pending").?.bool);
            const shard_a_runtime = shard_status.get("7").?.object.get("graph_metric_runtime").?.object;
            const shard_b_runtime = shard_status.get("8").?.object.get("graph_metric_runtime").?.object;
            try std.testing.expectEqualStrings("coordinator", shard_a_runtime.get("role").?.string);
            try std.testing.expectEqualStrings("worker_pool", shard_b_runtime.get("role").?.string);
        }

        test "graph metric catalog controls preserve revisions across index retries" {
            var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
            defer arena.deinit();
            const a = arena.allocator();
            const original =
                \\{"g":{"type":"graph","_index_incarnation":17,"metrics":{"rank":{"kind":"pagerank"}}}}
            ;
            const paused = try prepareGraphMetricControl(a, original, "g", "rank", true);
            try std.testing.expectEqual(@as(u64, 17), paused.decision.incarnation);
            try std.testing.expectEqual(@as(u64, 1), paused.decision.revision);
            const previous = try ant_json.parseFromSliceLeaky(ant_json.Value, a, paused.indexes_json, .{});
            var requested = (try ant_json.parseFromSliceLeaky(ant_json.Value, a, original, .{})).object.get("g").?;
            _ = requested.object.orderedRemove(coverage_policy_mod.incarnation_field);
            const current = previous.object.get("g").?;
            const retried = try reuseIndexIncarnation(a, current, requested, 17);
            try requested.object.put(a, coverage_policy_mod.metric_controls_field, .{ .object = .empty });
            try std.testing.expectError(error.InvalidIndexConfig, reuseIndexIncarnation(a, current, requested, 17));
            const definition = try std.fmt.allocPrint(a, "{{\"g\":{s}}}", .{retried});
            const resumed = try prepareGraphMetricControl(a, definition, "g", "rank", false);
            try std.testing.expectEqual(@as(u64, 2), resumed.decision.revision);
            try std.testing.expect(!resumed.decision.paused);
            try std.testing.expectError(error.MetricNotReady, prepareGraphMetricControl(a, definition, "g", "absent", true));
        }

        test "graph metric status encoder exposes active build pages" {
            var pages = [_]db_mod.types.GraphMetricBuildPageStatus{
                .{
                    .phase = .scan_edges_and_out_degree,
                    .iteration = 0,
                    .page_id = 4,
                    .state = .leased,
                    .range_kind = .reverse_edges,
                    .worker_id = "worker-a",
                    .lease_expires_at_ms = 12345,
                    .attempt = 2,
                    .cursor = "edge:42",
                    .completed_units = 7,
                    .total_units = 11,
                },
                .{
                    .phase = .scan_edges_and_out_degree,
                    .iteration = 0,
                    .page_id = 5,
                    .state = .failed,
                    .range_kind = .reverse_edges,
                    .worker_id = "worker-b",
                    .attempt = 3,
                    .last_error = "boom",
                },
            };

            const encoded = try encodeGraphMetricStatusResponse(std.testing.allocator, .{
                .name = @constCast("pagerank"),
                .state = .building,
                .phase = .scan_edges_and_out_degree,
                .config_fingerprint = std.math.maxInt(u64),
                .build_job_id = 9,
                .build_worker_id = "coordinator",
                .build_cursor = "phase:scan",
                .build_completed_units = 17,
                .build_total_units = 100,
                .build_pages = pages[0..],
                .build_pages_truncated = true,
            });
            defer std.testing.allocator.free(encoded);

            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"build_pages\":[") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"phase\":\"scan_edges_and_out_degree\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"state\":\"leased\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"state\":\"failed\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"range_kind\":\"reverse_edges\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"worker_id\":\"worker-a\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"lease_expires_at_ms\":12345") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"cursor\":\"edge:42\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"completed_units\":7") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"total_units\":11") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"last_error\":\"boom\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "\"build_pages_truncated\":true") != null);
            var parsed = try ant_json.parseFromSlice(ant_json.Value, std.testing.allocator, encoded, .{});
            defer parsed.deinit();
            const status_object = parsed.value.object.get("status").?.object;
            try std.testing.expectEqualStrings("ffffffffffffffff", status_object.get("config_fingerprint").?.string);
        }
    };
    return Suite;
}
comptime {
    if (@import("builtin").is_test) _ = consumer_tests;
}

test "posting refresh status aggregates unknown and pending shards conservatively" {
    const alloc = std.testing.allocator;
    var aggregate: AggregatedIndexStatus = .{};
    aggregateHbcPostingStats(&aggregate.hbc_posting, .{ .refresh_pending = false });
    try std.testing.expect(!aggregate.hbc_posting.refresh_pending);
    // A missing observation has the same conservative default as old senders.
    aggregateHbcPostingStats(&aggregate.hbc_posting, .{});
    aggregateHbcPostingStats(&aggregate.hbc_posting, .{ .refresh_pending = false });
    try std.testing.expect(aggregate.hbc_posting.refresh_pending);
    var encoded: std.ArrayListUnmanaged(u8) = .empty;
    defer encoded.deinit(alloc);
    try appendHbcPostingStatus(alloc, &encoded, aggregate.hbc_posting);
    try std.testing.expect(std.mem.indexOf(u8, encoded.items, "\"refresh_pending\":true") != null);
    encoded.clearRetainingCapacity();
    try appendHbcPostingStatus(alloc, &encoded, .{ .refresh_pending = false });
    try std.testing.expect(std.mem.indexOf(u8, encoded.items, "\"refresh_pending\":false") != null);
}

test "artifact enrichment accepts typed chunker and rejects ambiguous legacy config" {
    const alloc = std.testing.allocator;
    const typed =
        \\{"enrichments":[{"name":"chunks","kind":"chunk","field":"body","chunker":{"provider":"antfly","model":"fixed-bert-tokenizer","store_chunks":false,"text":{"target_tokens":64,"overlap_tokens":8}}}]}
    ;
    try validateArtifactEnrichmentsForTableIndexesJson(alloc, typed);
    const enrichments = try collectArtifactEnrichmentsFromTableIndexesJson(alloc, typed);
    defer db_mod.types.freeEnrichmentConfigs(alloc, enrichments);
    try std.testing.expectEqual(@as(usize, 1), enrichments.len);
    var chunker = try std.json.parseFromSlice(std.json.Value, alloc, enrichments[0].chunker_json, .{});
    defer chunker.deinit();
    try std.testing.expectEqual(false, chunker.value.object.get("store_chunks").?.bool);
    const listed = try encodeArtifactEnrichmentList(alloc, "items", typed);
    defer alloc.free(listed);
    var listed_json = try std.json.parseFromSlice(std.json.Value, alloc, listed, .{});
    defer listed_json.deinit();
    const listed_chunker = listed_json.value.object.get("artifacts").?.array.items[0].object.get("chunker").?;
    try std.testing.expectEqual(false, listed_chunker.object.get("store_chunks").?.bool);

    const legacy =
        \\{"enrichments":[{"name":"chunks","kind":"chunk","field":"body","chunker_json":"{\"provider\":\"antfly\",\"model\":\"fixed-bert-tokenizer\",\"store_chunks\":false,\"text\":{\"target_tokens\":64}}"}]}
    ;
    try validateArtifactEnrichmentsForTableIndexesJson(alloc, legacy);
    const reordered =
        \\{"enrichments":[{"name":"chunks","kind":"chunk","field":"body","chunker":{"provider":"antfly","model":"fixed","text":{"target_tokens":64}}},{"name":"chunks","kind":"chunk","field":"body","chunker":{"text":{"target_tokens":64},"model":"fixed","provider":"antfly"}}]}
    ;
    try validateArtifactEnrichmentsForTableIndexesJson(alloc, reordered);

    const both =
        \\{"enrichments":[{"name":"chunks","kind":"chunk","field":"body","chunker":{"provider":"antfly"},"chunker_json":"{}"}]}
    ;
    try std.testing.expectError(error.InvalidEnrichmentConfig, validateArtifactEnrichmentsForTableIndexesJson(alloc, both));
}

test "artifact enrichment list does not expose internal JSON or producer credentials" {
    const alloc = std.testing.allocator;
    const indexes_json =
        \\{"enrichments":[{"name":"asset","kind":"asset","field":"url","producer_json":"{\"type\":\"document_extraction\",\"config\":{\"api_key\":\"private-token\"}}"},{"name":"chunks","kind":"chunk","field":"body","chunker_json":"{\"provider\":\"antfly\",\"model\":\"fixed\"}"}]}
    ;
    const listed = try encodeArtifactEnrichmentList(alloc, "docs", indexes_json);
    defer alloc.free(listed);
    try std.testing.expect(std.mem.indexOf(u8, listed, "private-token") == null);
    try std.testing.expect(std.mem.indexOf(u8, listed, "producer_json") == null);
    try std.testing.expect(std.mem.indexOf(u8, listed, "chunker_json") == null);
    try std.testing.expect(std.mem.indexOf(u8, listed, "\"chunker\":{") != null);
}

test "resolver curation HTTP hides destination namespace metadata from index resources" {
    const a = std.testing.allocator;
    const source = "{\"default\":{\"type\":\"full_text\"},\"_resolver_curation\":{\"identities\":[]},\"_resolver_namespaces\":{\"version\":1,\"namespaces\":[]}}";
    const configs = try encodeIndexConfigMap(a, source);
    defer a.free(configs);
    try std.testing.expect(std.mem.indexOf(u8, configs, "_resolver_") == null);
    var parsed = try std.json.parseFromSlice(std.json.Value, a, configs, .{});
    defer parsed.deinit();
    try std.testing.expectEqual(@as(usize, 1), parsed.value.object.count());
    try std.testing.expect(parsed.value.object.contains("default"));
}

test "external lake native interrupted publication is pending while integrity and admission failures remain terminal" {
    const a = std.testing.allocator;
    const lake = @import("antfly_local_sources").metadata_lake_index_catalog;
    var config = try std.json.parseFromSlice(std.json.Value, a, "{\"type\":\"full_text\"}", .{});
    defer config.deinit();
    var table: metadata_table_manager.TableRecord = .{ .table_id = 7, .name = "events", .indexes_json = "{\"body_text\":{\"type\":\"full_text\"}}" };
    const desired = try lake.desiredFingerprint(a, table);
    const pending_errors = [_][]const u8{ "ConcurrencyUnavailable", "ResourceTemporarilyUnavailable", "SystemResources", "ProcessFdQuotaExceeded", "SystemFdQuotaExceeded", "Canceled", "Cancelled", "DeadlineExceeded", "Timeout", "TlsTransportReadFailed", "NameServerFailure", "ConnectionReset", "ConnectionResetByPeer", "ConnectionAborted", "ConnectionTimedOut", "ConnectionTimeout", "BrokenPipe", "ConnectionClosed", "ConnectionRefused", "Closed", "NotConnected", "EndOfStream", "UnexpectedEof", "ReadFailed", "WriteFailed", "RecvFailed", "SendFailed", "RateLimited", "RemoteUnavailable", "StorageReadTemporarilyUnavailable" };
    const terminal_errors = [_][]const u8{ "ArtifactIntegrityMismatch", "SqlProgramLimitExceeded", "TlsBadRecordMac", "TlsAlert", "AccessDenied", "Unauthorized", "PreconditionFailed" };
    for (pending_errors ++ terminal_errors, 0..) |reason, i| {
        const catalog_json = try lake.encode(a, .{ .generation = 1, .failure = .{ .generation = 1, .desired = desired, .reason = reason, .retry_at_ms = 1000 } });
        defer a.free(catalog_json);
        table.lake_index_catalog_json = catalog_json;
        const bytes = try encodeLakeIndexResource(a, table, "body_text", config.value, false);
        defer a.free(bytes);
        var parsed = try std.json.parseFromSlice(std.json.Value, a, bytes, .{});
        defer parsed.deinit();
        const status = parsed.value.object.get("status").?;
        try std.testing.expect(status.object.get("readiness") == null);
        try std.testing.expectEqualStrings(if (i < pending_errors.len) "pending" else "failed", status.object.get("readiness_state").?.string);
        try std.testing.expect(!status.object.get("milestones").?.object.get("queryable").?.object.get("reached").?.bool);
        try std.testing.expectEqualStrings(if (i < pending_errors.len) "publication" else "load_failure", status.object.get("pending_reasons").?.array.items[0].string);
        try std.testing.expectEqualStrings(reason, status.object.get("error").?.string);
    }
}

test "ordered artifact inventory enrichment list owns configs through allocation failures" {
    const Harness = struct {
        fn run(a: std.mem.Allocator, storage: *std.heap.FixedBufferAllocator) !void {
            storage.reset();
            const recipe =
                \\{"enrichments":[{"name":"first","kind":"chunk","field":"body","chunk_size":10},{"name":"second","kind":"chunk","field":"body","chunk_size":10}]}
            ;
            const listed = try encodeArtifactEnrichmentList(a, "docs", recipe);
            defer a.free(listed);
        }
    };
    // Reuse the same addresses for each trial. Arena alignment padding can
    // otherwise change which nested JSON allocation needs another arena block.
    const buffer = try std.testing.allocator.alloc(u8, 256 * 1024);
    defer std.testing.allocator.free(buffer);
    var storage = std.heap.FixedBufferAllocator.init(buffer);
    try std.testing.checkAllAllocationFailures(storage.allocator(), Harness.run, .{&storage});
}

test "privacy new index migration preserves protected serving generations" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const privacy = @import("antfly_local_sources").privacy_catalog;
    const aliases = @import("antfly_local_sources").api_index_metadata.aliases;
    const index = "{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":2,\"embedder\":{\"provider\":\"antfly\",\"model\":\"fixture\"}}";
    const logical = try addIndexToTableIndexesJson(a, "{}", "a", index);
    const resource = try privacy.next(a, null, .{ .mode = .redact_for_search_and_ai, .fields = &.{"body"} }, null);
    const initial = try privacy.install(a, logical, resource);
    var pinned = (try std.json.parseFromSlice(std.json.Value, a, initial, .{})).value;
    try pinned.object.put(a, aliases.key, (try std.json.parseFromSlice(std.json.Value, a, "{\"search\":{\"index\":\"a\"}}", .{})).value);
    const before = try std.json.Stringify.valueAlloc(a, pinned, .{});
    const updated = try addIndexToTableIndexesJson(a, before, "b", index);
    try aliases.validateDependencyMutation(a, before, updated);
    try validateArtifactEnrichmentsForTableIndexesJson(a, updated);
    const after = (try std.json.parseFromSlice(std.json.Value, a, updated, .{})).value;
    try std.testing.expectEqualStrings(try std.json.Stringify.valueAlloc(a, pinned.object.get("a").?, .{}), try std.json.Stringify.valueAlloc(a, after.object.get("a").?, .{}));
    const b = after.object.get("b").?;
    try std.testing.expect(b.object.get("embedder") == null);
    try std.testing.expect(std.mem.startsWith(u8, b.object.get("sources").?.array.items[0].object.get("artifact").?.string, "_privacy_"));
    try std.testing.expectEqualStrings(updated, try addIndexToTableIndexesJson(a, updated, "b", index));
    try std.testing.expectError(error.PrivacyManagedGraph, addIndexToTableIndexesJson(a, updated, "a", "{\"type\":\"full_text\"}"));
    try std.testing.expectError(error.IndexAliasNameConflict, addIndexToTableIndexesJson(a, updated, "search", index));
    try std.testing.expectError(error.PrivacyExternalEmbeddingsUnsupported, addIndexToTableIndexesJson(a, updated, "external", "{\"type\":\"embeddings\",\"external\":true,\"dimension\":2}"));
    try std.testing.expectError(error.PrivacyUnsupportedIndexType, addIndexToTableIndexesJson(a, updated, "graph", "{\"type\":\"graph\"}"));
    const stored = (try privacy.current(a, after)).?.value;
    const disabled = try privacy.next(a, stored, .{ .mode = .monitor, .fields = &.{"body"} }, try privacy.etag(a, stored));
    const restored = (try std.json.parseFromSlice(std.json.Value, a, try privacy.install(a, updated, disabled), .{})).value;
    try std.testing.expect(restored.object.get("b").?.object.contains("embedder"));
}

test "privacy model migration retires only unreferenced consumers and their private producers" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const privacy = @import("antfly_local_sources").privacy_catalog;
    const aliases = @import("antfly_local_sources").api_index_metadata.aliases;
    const index = "{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":2,\"embedder\":{\"provider\":\"antfly\",\"model\":\"fixture\"}}";
    const raw = try privacy.install(a, try addIndexToTableIndexesJson(a, "{}", "a", index), try privacy.next(a, null, .{ .mode = .redact_for_search_and_ai, .fields = &.{"body"} }, null));
    var root = (try std.json.parseFromSlice(std.json.Value, a, try addIndexToTableIndexesJson(a, raw, "b", index), .{})).value;
    try root.object.put(a, aliases.key, (try std.json.parseFromSlice(std.json.Value, a, "{\"search\":{\"index\":\"a\"}}", .{})).value);
    try std.testing.expectError(error.IndexReferencedByAlias, removeIndexFromTableIndexesJson(a, try std.json.Stringify.valueAlloc(a, root, .{}), "a"));
    try root.object.getPtr(aliases.key).?.object.getPtr("search").?.object.put(a, "index", .{ .string = "b" });
    const before = try std.json.Stringify.valueAlloc(a, root, .{});
    const updated = (try removeIndexFromTableIndexesJson(a, before, "a")).?;
    const result = (try std.json.parseFromSlice(std.json.Value, a, updated, .{})).value;
    try std.testing.expect(!result.object.contains("a"));
    try std.testing.expectEqualStrings(try std.json.Stringify.valueAlloc(a, root.object.get("b").?, .{}), try std.json.Stringify.valueAlloc(a, result.object.get("b").?, .{}));
    try std.testing.expectEqual(root.object.get("enrichments").?.array.items.len - 2, result.object.get("enrichments").?.array.items.len);
    try std.testing.expectError(error.PrivacyManagedGraph, removeIndexFromTableIndexesJson(a, updated, "full_text_index_v0"));
    try std.testing.expectError(error.IndexReferencedByAlias, removeIndexFromTableIndexesJson(a, updated, "b"));
    try aliases.validateDependencyMutation(a, before, updated);
    try validateArtifactEnrichmentsForTableIndexesJson(a, updated);
}

test "privacy new index targeted activation installs only its root producer closure" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/target-closure", .{tmp.sub_path});
    defer a.free(path);
    var db = try db_mod.DB.open(a, path, .{ .start_index_workers = false, .ttl_cleanup = .{ .enabled = false } });
    defer db.close();
    const reconcile = @import("antfly_local_sources").metadata_local_index_reconcile;
    _ = try reconcile.reconcileDbIndexesWithOptions(a, &db, "{\"serving\":{\"type\":\"full_text\"}}", .{});
    const desired =
        \\{"serving":{"type":"full_text"},"target":{"type":"full_text","artifact_name":"chunks"},"sibling":{"type":"full_text","artifact_name":"unrelated"},"enrichments":[{"name":"units","kind":"asset","field":"url","content_type":"application/json","producer_json":"{\"type\":\"document_extraction\",\"config\":{}}"},{"name":"chunks","kind":"chunk","source_artifact_name":"units","field":"text","chunk_size":128},{"name":"unrelated","kind":"chunk","field":"body","chunk_size":128}]}
    ;
    const added = try reconcile.reconcileDbIndexTargetWithOptions(a, &db, desired, "target", .{});
    try std.testing.expectEqual(@as(usize, 2), added.enrichments_added);
    const configs = try db.listEnrichments(a);
    defer {
        for (configs) |*cfg| cfg.deinit(a);
        a.free(configs);
    }
    try std.testing.expectEqual(@as(usize, 2), configs.len);
    for (configs) |cfg| try std.testing.expect(!std.mem.eql(u8, cfg.name, "unrelated"));
    const again = try reconcile.reconcileDbIndexTargetWithOptions(a, &db, desired, "target", .{});
    try std.testing.expectEqual(@as(usize, 0), again.enrichments_added);
    const indexes = try db.listIndexes(a);
    defer db_mod.types.freeIndexConfigs(a, indexes);
    try std.testing.expectEqual(@as(usize, 2), indexes.len);
}
