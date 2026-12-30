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

pub const std = @import("std");
const record_reader = @import("antfly-json").records;
const stable_sort = @import("../common/stable_sort.zig");
pub const index_metadata = @import("index_metadata.zig");
pub const db_mod = @import("../storage/db/selected_root.zig").db;
pub const managed_embedder = @import("../inference/managed_embedder.zig");
pub const document_content_hash = @import("../storage/db/document_content_hash.zig");
pub const enrichment_config_validation = @import("../storage/db/enrichment/config_validation.zig");
pub const context_sources = @import("../storage/db/enrichment/context_sources.zig");

/// Lowers storage-evaluated `filter_query` clauses of live context sources
/// with the same normalization queries use.
pub fn contextFilterLowering() context_sources.FilterLowering {
    return .{ .lower_fn = struct {
        fn lower(_: ?*anyopaque, alloc: std.mem.Allocator, value: std.json.Value) anyerror![]u8 {
            return @import("query_contract.zig").lowerPublicFilterToRowFilterAlloc(alloc, value);
        }
    }.lower };
}
/// Deterministic topological order, including chunk -> media-output -> chunk
/// pipelines. Kind/name order only breaks ties between independent producers.
/// External dependencies are left to catalog validation or the installed DB.
pub fn sortArtifactEnrichmentsByDependency(alloc: std.mem.Allocator, configs: []db_mod.types.EnrichmentConfig) !void {
    if (configs.len < 2) return;
    stable_sort.sort(db_mod.types.EnrichmentConfig, configs, {}, artifactEnrichmentLessThan);
    var names: std.StringHashMapUnmanaged(usize) = .empty;
    defer names.deinit(alloc);
    for (configs, 0..) |cfg, i| {
        const entry = try names.getOrPut(alloc, cfg.name);
        if (!entry.found_existing) entry.value_ptr.* = i;
    }
    const degrees = try alloc.alloc(usize, configs.len);
    defer alloc.free(degrees);
    @memset(degrees, 0);
    const edges = try alloc.alloc(std.ArrayListUnmanaged(usize), configs.len);
    defer alloc.free(edges);
    for (edges) |*edge| edge.* = .empty;
    defer for (edges) |*edge| edge.deinit(alloc);
    for (configs, 0..) |cfg, i| {
        if (cfg.source_artifact_name.len == 0) continue;
        const parent = names.get(cfg.source_artifact_name) orelse continue;
        try edges[parent].append(alloc, i);
        degrees[i] += 1;
    }
    const Order = struct {
        fn compare(_: void, left: usize, right: usize) std.math.Order {
            return std.math.order(left, right);
        }
    };
    var ready = std.PriorityQueue(usize, void, Order.compare).initContext({});
    defer ready.deinit(alloc);
    try ready.ensureTotalCapacity(alloc, configs.len);
    for (degrees, 0..) |degree, i| if (degree == 0) {
        try ready.push(alloc, i);
    };
    const ordered = try alloc.alloc(db_mod.types.EnrichmentConfig, configs.len);
    defer alloc.free(ordered);
    var count: usize = 0;
    while (ready.pop()) |i| {
        ordered[count] = configs[i];
        count += 1;
        for (edges[i].items) |child| {
            degrees[child] -= 1;
            if (degrees[child] == 0) try ready.push(alloc, child);
        }
    }
    if (count != configs.len) return error.InvalidEnrichmentConfig;
    @memcpy(configs, ordered);
}

/// Parses one `enrichments` array of public configs. `embedding_producer_json`
/// is the enclosing embeddings index's semantic producer, inherited by its
/// embedding enrichments. Needs no embedder configuration, so engines without
/// managed embedders (the hosted serverless runtime) can parse declarations.
pub fn collectArtifactEnrichmentArray(
    alloc: std.mem.Allocator,
    enrichments: std.json.Value,
    embedding_producer_json: ?[]const u8,
    out: *std.ArrayListUnmanaged(db_mod.types.EnrichmentConfig),
) !void {
    return collectEnrichmentArray(alloc, enrichments, embedding_producer_json, null, out);
}

fn collectEnrichmentArray(
    alloc: std.mem.Allocator,
    enrichments: std.json.Value,
    embedding_producer_json: ?[]const u8,
    resolver: ?context_sources.TableResolver,
    out: *std.ArrayListUnmanaged(db_mod.types.EnrichmentConfig),
) !void {
    if (enrichments != .array) return error.InvalidEnrichmentConfig;
    for (enrichments.array.items) |item| {
        var owned = try parseArtifactEnrichmentWithResolver(alloc, item, embedding_producer_json, resolver);
        errdefer owned.deinit(alloc);
        try out.append(alloc, owned);
    }
}

pub fn parseArtifactEnrichment(alloc: std.mem.Allocator, item: std.json.Value, embedding_producer_json: ?[]const u8) !db_mod.types.EnrichmentConfig {
    return parseArtifactEnrichmentWithResolver(alloc, item, embedding_producer_json, null);
}

pub fn parseArtifactEnrichmentWithResolver(alloc: std.mem.Allocator, item: std.json.Value, embedding_producer_json: ?[]const u8, resolver: ?context_sources.TableResolver) !db_mod.types.EnrichmentConfig {
    if (item != .object) return error.InvalidEnrichmentConfig;
    const parsed = record_reader.parseFromValue(db_mod.types.EnrichmentConfig, alloc, item, .{
        .allocate = .alloc_always,
        .ignore_unknown_fields = true,
    }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidEnrichmentConfig,
    };
    defer parsed.deinit();
    var owned = try db_mod.types.EnrichmentConfig.clone(alloc, parsed.value);
    errdefer owned.deinit(alloc);
    if (item.object.get("chunker")) |chunker| {
        const legacy_chunker = item.object.get("chunker_json");
        if (owned.kind != .chunk or chunker != .object or (legacy_chunker != null and legacy_chunker.? != .null))
            return error.InvalidEnrichmentConfig;
        owned.chunker_json = try document_content_hash.canonicalJsonValueAlloc(alloc, chunker);
    }
    if (item.object.get("producer")) |producer| {
        const legacy_producer = item.object.get("producer_json");
        const transcriber = item.object.get("transcriber");
        if (producer != .object or (legacy_producer != null and legacy_producer.? != .null) or (transcriber != null and transcriber.? != .null))
            return error.InvalidEnrichmentConfig;
        owned.producer_json = try document_content_hash.canonicalJsonValueAlloc(alloc, producer);
    }
    if (item.object.get("transcriber")) |transcriber| {
        // The typed shorthand replaces producer_json rather
        // than layering on it, and only an asset stream can
        // hold transcripts.
        if (owned.kind != .asset or owned.producer_json.len > 0) return error.InvalidEnrichmentConfig;
        owned.producer_json = enrichment_config_validation.transcriberShorthandProducerJsonAlloc(alloc, transcriber) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidEnrichmentConfig,
        };
        if (owned.content_type.len == 0) owned.content_type = try alloc.dupe(u8, "application/json");
    }
    const sources = item.object.get("context_sources") orelse .null;
    const refresh = item.object.get("refresh") orelse .null;
    if (sources != .null) {
        if (owned.context_sources_json.len > 0) return error.InvalidEnrichmentConfig;
        owned.context_sources_json = context_sources.canonicalFromPublicAlloc(alloc, sources, refresh, resolver, contextFilterLowering()) catch |err| switch (err) {
            error.OutOfMemory, error.UnknownContextSourceTable => return err,
            else => return error.InvalidEnrichmentConfig,
        };
    } else if (refresh != .null) {
        return error.InvalidEnrichmentConfig;
    } else if (owned.context_sources_json.len > 0) {
        // An omitted or null public field leaves the stored declaration
        // active. Restore against the destination's table identities.
        if (resolver) |lookup| {
            const resolved = try context_sources.reresolveStoredAlloc(alloc, owned.context_sources_json, lookup);
            alloc.free(owned.context_sources_json);
            owned.context_sources_json = resolved;
        } else {
            var stored = context_sources.parseStoredJson(alloc, owned.context_sources_json) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidEnrichmentConfig,
            };
            stored.deinit();
        }
    }
    if (item.object.get("seed")) |seed| {
        if (seed != .null) {
            // The public mapping object is canonicalized; the
            // stored form is never accepted alongside it.
            if (owned.seed_json.len > 0 or owned.kind == .group) return error.InvalidEnrichmentConfig;
            owned.seed_json = @import("../storage/db/artifact_seeds.zig").canonicalMappingAlloc(alloc, seed) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidEnrichmentConfig,
            };
        }
    } else if (owned.seed_json.len > 0) {
        // Stored form (backup/restore): validate the grammar.
        var scratch = std.heap.ArenaAllocator.init(alloc);
        defer scratch.deinit();
        const stored = std.json.parseFromSliceLeaky(std.json.Value, scratch.allocator(), owned.seed_json, .{}) catch return error.InvalidEnrichmentConfig;
        const canonical = @import("../storage/db/artifact_seeds.zig").canonicalMappingAlloc(alloc, stored) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidEnrichmentConfig,
        };
        alloc.free(owned.seed_json);
        owned.seed_json = canonical;
    }
    if (owned.kind == .embedding) {
        if (embedding_producer_json) |raw| {
            const replacement = try alloc.dupe(u8, raw);
            if (owned.producer_json.len > 0) alloc.free(owned.producer_json);
            owned.producer_json = replacement;
        }
    }
    return owned;
}

pub fn collectArtifactEnrichmentsFromValueWithOptions(
    alloc: std.mem.Allocator,
    value: std.json.Value,
    embedding_options: managed_embedder.InitOptions,
    out: *std.ArrayListUnmanaged(db_mod.types.EnrichmentConfig),
) !void {
    return collectResolvedArtifactEnrichments(alloc, value, embedding_options, null, out);
}

/// Resolve identities while canonicalizing nested declarations. The resolver
/// is optional for hosts that bind identities later during reconciliation.
pub fn collectResolvedArtifactEnrichments(
    alloc: std.mem.Allocator,
    value: std.json.Value,
    embedding_options: managed_embedder.InitOptions,
    resolver: ?context_sources.TableResolver,
    out: *std.ArrayListUnmanaged(db_mod.types.EnrichmentConfig),
) !void {
    switch (value) {
        .object => |object| {
            const embedding_producer_json = blk: {
                const type_value = object.get("type") orelse break :blk null;
                if (type_value != .string or !std.mem.eql(u8, type_value.string, "embeddings")) break :blk null;
                if (object.get("embedder") == null) break :blk null;
                break :blk managed_embedder.embeddingCatalogSemanticProducerJsonAllocWithOptions(alloc, value, embedding_options) catch |err| switch (err) {
                    error.OutOfMemory => return err,
                    else => return error.InvalidEnrichmentConfig,
                };
            };
            defer if (embedding_producer_json) |raw| alloc.free(raw);
            if (object.get("enrichments")) |enrichments| try collectEnrichmentArray(alloc, enrichments, embedding_producer_json, resolver, out);
            var it = object.iterator();
            while (it.next()) |entry| {
                if (std.mem.eql(u8, entry.key_ptr.*, "enrichments") or index_metadata.isOpaqueEntry(entry.key_ptr.*)) continue;
                try collectResolvedArtifactEnrichments(alloc, entry.value_ptr.*, embedding_options, resolver, out);
            }
        },
        .array => |array| {
            for (array.items) |item| try collectResolvedArtifactEnrichments(alloc, item, embedding_options, resolver, out);
        },
        else => {},
    }
}

pub fn artifactEnrichmentLessThan(_: void, lhs: db_mod.types.EnrichmentConfig, rhs: db_mod.types.EnrichmentConfig) bool {
    const lhs_rank = artifactEnrichmentKindRank(lhs.kind);
    const rhs_rank = artifactEnrichmentKindRank(rhs.kind);
    if (lhs_rank != rhs_rank) return lhs_rank < rhs_rank;
    return std.mem.lessThan(u8, lhs.name, rhs.name);
}

pub fn artifactEnrichmentKindRank(kind: db_mod.types.EnrichmentKind) u8 {
    return switch (kind) {
        .group => 0,
        .asset => 1,
        .chunk => 2,
        .embedding => 3,
    };
}

pub const tables_api = @import("tables.zig");
pub fn collectArtifactEnrichmentsFromTableIndexesJsonWithOptions(
    alloc: std.mem.Allocator,
    indexes_json: []const u8,
    embedding_options: managed_embedder.InitOptions,
) ![]db_mod.types.EnrichmentConfig {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, indexesJsonSource(indexes_json), .{});
    defer parsed.deinit();

    var out = std.ArrayListUnmanaged(db_mod.types.EnrichmentConfig).empty;
    errdefer {
        for (out.items) |*cfg| cfg.deinit(alloc);
        out.deinit(alloc);
    }
    try collectArtifactEnrichmentsFromValueWithOptions(alloc, parsed.value, embedding_options, &out);
    return try out.toOwnedSlice(alloc);
}

pub fn validateArtifactEnrichmentConfigs(
    alloc: std.mem.Allocator,
    configs: []const db_mod.types.EnrichmentConfig,
) !void {
    try validateArtifactEnrichmentConfigDefinitions(alloc, configs);
    for (configs) |cfg| {
        switch (cfg.kind) {
            .group => {},
            .chunk => {
                if (cfg.source_artifact_name.len > 0 and findArtifactEnrichmentConfig(configs, .asset, cfg.source_artifact_name) == null and findArtifactEnrichmentConfig(configs, .group, cfg.source_artifact_name) == null) {
                    return error.InvalidEnrichmentConfig;
                }
            },
            .embedding => {
                if (cfg.source_artifact_name.len > 0 and findArtifactEnrichmentConfig(configs, .chunk, cfg.source_artifact_name) == null and findArtifactEnrichmentConfig(configs, .group, cfg.source_artifact_name) == null) {
                    return error.InvalidEnrichmentConfig;
                }
            },
            .asset => {
                var producer = try @import("../storage/db/enrichment/asset_producer.zig").parseProducerConfig(alloc, cfg.producer_json);
                defer producer.deinit(alloc);
                if (producer.type == .media_output) {
                    // Media-output projections consume model-aware chunk
                    // passes. Ordinary asset dependencies remain asset-only.
                    const upstream = findArtifactEnrichmentConfig(configs, .chunk, cfg.source_artifact_name) orelse return error.InvalidEnrichmentConfig;
                    try enrichment_config_validation.validateMediaOutputSource(alloc, cfg.producer_json, upstream.chunker_json, upstream.source_artifact_name);
                    continue;
                }
                // Walk the asset-consumes-asset chain: every upstream must
                // resolve to an admitted asset, and the chain must terminate
                // without revisiting this config (self-reference is the
                // one-hop cycle). A cycle that excludes `cfg` is caught when
                // its own members are validated.
                var hops: usize = 0;
                var current: []const u8 = cfg.source_artifact_name;
                while (current.len > 0) {
                    if (std.mem.eql(u8, current, cfg.name)) return error.InvalidEnrichmentConfig;
                    if (findArtifactEnrichmentConfig(configs, .group, current) != null) break;
                    const upstream = findArtifactEnrichmentConfig(configs, .asset, current) orelse
                        return error.InvalidEnrichmentConfig;
                    if (try enrichment_config_validation.assetSourceChainEndsHere(alloc, upstream.producer_json)) break;
                    current = upstream.source_artifact_name;
                    hops += 1;
                    if (hops > configs.len) return error.InvalidEnrichmentConfig;
                }
            },
        }
        if (cfg.prior_context) |context| if (!enrichment_config_validation.priorSharesGroup(configs, cfg.name, context.artifact)) return error.InvalidEnrichmentConfig;
    }
}

pub fn validateArtifactEnrichmentConfigDefinitions(
    alloc: std.mem.Allocator,
    configs: []const db_mod.types.EnrichmentConfig,
) !void {
    for (configs, 0..) |cfg, i| {
        try enrichment_config_validation.validatePublicConfig(alloc, cfg);
        for (configs[0..i]) |prior| {
            if (!std.mem.eql(u8, prior.name, cfg.name)) continue;
            if (!try artifactEnrichmentConfigsEqual(alloc, prior, cfg)) return error.ConflictingEnrichmentConfig;
        }
        if (cfg.full_text_index and cfg.kind == .embedding) return error.InvalidEnrichmentConfig;
    }
}

pub fn findArtifactEnrichmentConfig(
    configs: []const db_mod.types.EnrichmentConfig,
    kind: db_mod.types.EnrichmentKind,
    name: []const u8,
) ?db_mod.types.EnrichmentConfig {
    for (configs) |cfg| {
        if ((cfg.kind == kind or (kind == .asset and cfg.kind == .group)) and std.mem.eql(u8, cfg.name, name)) return cfg;
    }
    return null;
}

pub fn artifactEnrichmentConfigsEqual(
    alloc: std.mem.Allocator,
    a: db_mod.types.EnrichmentConfig,
    b: db_mod.types.EnrichmentConfig,
) !bool {
    return a.kind == b.kind and
        ((a.source == null and b.source == null) or (a.source != null and b.source != null and std.mem.eql(u8, &a.source.?.semanticDigest(), &b.source.?.semanticDigest()))) and
        try optionalPriorContextsEqual(alloc, a.prior_context, b.prior_context) and
        std.mem.eql(u8, a.name, b.name) and
        std.mem.eql(u8, a.field, b.field) and
        std.mem.eql(u8, a.template, b.template) and
        std.mem.eql(u8, a.source_artifact_name, b.source_artifact_name) and
        a.embedding_input == b.embedding_input and
        a.expected_dims == b.expected_dims and
        std.mem.eql(u8, a.vector_space, b.vector_space) and
        a.chunk_size == b.chunk_size and
        a.chunk_overlap == b.chunk_overlap and
        try enrichment_config_validation.producerJsonValuesEqual(alloc, a.chunker_json, b.chunker_json) and
        a.full_text_index == b.full_text_index and
        std.mem.eql(u8, a.content_type, b.content_type) and
        try enrichment_config_validation.producerJsonValuesEqual(alloc, a.producer_json, b.producer_json) and
        neighborContextConfigsEqual(a.neighbor_context, b.neighbor_context) and
        std.mem.eql(u8, a.context_sources_json, b.context_sources_json) and
        std.mem.eql(u8, a.seed_json, b.seed_json) and
        std.meta.eql(a.execution, b.execution);
}

pub fn neighborContextConfigsEqual(
    a: ?db_mod.types.EnrichmentNeighborContextConfig,
    b: ?db_mod.types.EnrichmentNeighborContextConfig,
) bool {
    const lhs = a orelse return b == null;
    const rhs = b orelse return false;
    if (!std.mem.eql(u8, lhs.graph_index, rhs.graph_index) or
        lhs.direction != rhs.direction or
        lhs.limit != rhs.limit or
        lhs.edge_types.len != rhs.edge_types.len) return false;
    for (lhs.edge_types, rhs.edge_types) |lhs_type, rhs_type| {
        if (!std.mem.eql(u8, lhs_type, rhs_type)) return false;
    }
    return true;
}

pub fn indexesJsonSource(indexes_json: []const u8) []const u8 {
    return if (indexes_json.len > 0) indexes_json else tables_api.default_indexes_json;
}

pub fn isReservedIndexMetadataEntry(name: []const u8) bool {
    return index_metadata.isReservedEntry(name);
}

fn optionalPriorContextsEqual(alloc: std.mem.Allocator, a: ?@import("../storage/db/group_sources.zig").PriorContext, b: ?@import("../storage/db/group_sources.zig").PriorContext) !bool {
    if (a == null or b == null) return a == null and b == null;
    const left = try std.json.Stringify.valueAlloc(alloc, a.?, .{});
    defer alloc.free(left);
    const right = try std.json.Stringify.valueAlloc(alloc, b.?, .{});
    defer alloc.free(right);
    return std.mem.eql(u8, left, right);
}
