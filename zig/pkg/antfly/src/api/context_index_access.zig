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
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const context_host = @import("context_host.zig");
const indexes = @import("indexes.zig");
const tables_api = @import("tables.zig");
const local = @import("antfly_local_sources");
const db = local.storage_db_types;
const ctx = local.storage_db_enrichment_context_sources;
const Allocator = std.mem.Allocator;

fn same(lhs: []const u8, rhs: []const u8) bool {
    return std.mem.eql(u8, lhs, rhs);
}

pub fn matchesQueryCatalog(a: Allocator, owner_indexes: []const u8, query_indexes: []const u8) !bool {
    if (same(owner_indexes, query_indexes)) return true;
    // Compare the same projection that query admission reads from the catalog.
    const aliases = local.api_index_metadata.aliases;
    const projected = (try aliases.queryProjectionIfNeeded(a, owner_indexes)) orelse return false;
    defer a.free(projected);
    return same(projected, query_indexes);
}

pub fn hasRootVector(request: db.SearchRequest) bool {
    return request.dense != null or request.sparse != null or
        request.query == .dense_knn or request.query == .sparse_knn;
}

fn usesIndex(request: db.SearchRequest, name: []const u8, config: std.json.Value, ranked_text: bool) bool {
    return switch (indexes.inferIndexType(name, config) orelse return false) {
        .full_text => blk: {
            if (request.hierarchy_children) |children| {
                if (children.literal_hint) |hint| if (same(name, hint.index)) break :blk true;
            }
            for (request.full_text_queries) |search| if (same(name, search.index_name)) break :blk true;
            // The filter resolver already selected its own text producer.
            // A named vector or graph lane supplies no additional text read.
            if (!ranked_text) break :blk false;
            const requested = request.index_name orelse request.primary_text_index_name orelse break :blk true;
            break :blk same(name, requested) or same(name, request.primary_text_index_name orelse requested);
        },
        .embeddings => blk: {
            for (request.dense_queries) |search| if (same(name, search.index_name)) break :blk true;
            for (request.sparse_queries) |search| if (same(name, search.index_name)) break :blk true;
            // Direct storage queries and normalized singleton searches read
            // the same producer. Without a resolved index, retain every
            // candidate producer until the execution path can disambiguate.
            if (!hasRootVector(request)) break :blk false;
            break :blk same(name, request.index_name orelse name);
        },
        .graph => blk: {
            if (request.query == .graph and same(name, request.query.graph.index_name)) break :blk true;
            for (request.graph_queries) |search| if (same(name, search.query.index_name)) break :blk true;
            for (request.graph_retrievers) |search| if (same(name, search.query.index_name)) break :blk true;
            for (request.graph_metric_queries) |search| if (same(name, search.query.index_name)) break :blk true;
            if (request.graph_metric_rerank) |search| if (same(name, search.index_name)) break :blk true;
            break :blk false;
        },
        .algebraic, .relational => false,
    };
}

const FilterIndexes = std.StringHashMapUnmanaged(void);

fn nodeUsesText(a: Allocator, filter: ?[]const u8) !bool {
    const json = filter orelse return false;
    if (std.mem.indexOf(u8, json, "\"match\"") == null and std.mem.indexOf(u8, json, "\\u") == null) return false;
    const value = try std.json.parseFromSliceLeaky(std.json.Value, a, json, .{});
    return local.storage_db_query_search_exec.patternFilterContainsMatch(value, 0) catch return error.InvalidQueryRequest;
}

fn graphUsesText(a: Allocator, graph: anytype) !bool {
    if (try nodeUsesText(a, graph.params.node_filter.filter_query_json)) return true;
    for (graph.pattern) |step| if (try nodeUsesText(a, step.node_filter.filter_query_json)) return true;
    if (graph.match_pattern) |pattern| {
        for (pattern.nodes) |node| if (try nodeUsesText(a, node.filter.filter_query_json)) return true;
        for (pattern.optional) |optional| {
            for (optional.nodes) |node| if (try nodeUsesText(a, node.filter.filter_query_json)) return true;
        }
    }
    return false;
}

fn usesFilterText(a: Allocator, request: db.SearchRequest) !bool {
    if (request.list_filters.len != 0 or request.doc_filter_bindings.len != 0 or
        request.filter_query_json.len != 0 or request.exclusion_query_json.len != 0 or
        request.filter_text != null or request.exclusion_text != null) return true;
    if (try nodeUsesText(a, request.authorization_filter_query_json)) return true;
    if (request.query == .graph and try graphUsesText(a, request.query.graph)) return true;
    for (request.graph_queries) |entry| if (try graphUsesText(a, entry.query)) return true;
    for (request.graph_retrievers) |entry| if (try graphUsesText(a, entry.query)) return true;
    return false;
}

/// A per-list or graph node predicate can read a text projection even
/// when only a vector or graph index was requested. Match the storage
/// resolver's primary, singleton and default lookup order. Retain the
/// resulting name for both producer admission and incarnation fences.
fn collectFilterTextIndex(a: Allocator, selected: *FilterIndexes, request: db.SearchRequest, catalog: std.json.Value) !void {
    if (!try usesFilterText(a, request)) return;
    // An explicit empty name asks for the default at that point in the
    // lookup sequence. If there is no default, try the next named entry.
    var fallback: ?[]const u8 = null;
    var resolved = false;
    for ([_]?[]const u8{ request.primary_text_index_name, request.index_name, "" }) |maybe_name| {
        const name = maybe_name orelse continue;
        if (name.len != 0) {
            const config = catalog.object.get(name) orelse continue;
            if (indexes.inferIndexType(name, config) == .full_text) return selected.put(a, name, {});
            continue;
        }
        if (!resolved) {
            resolved = true;
            fallback = defaultFilterTextIndex(catalog);
        }
        if (fallback) |entry| return selected.put(a, entry, {});
    }
}

fn defaultFilterTextIndex(catalog: std.json.Value) ?[]const u8 {
    var sole: ?[]const u8 = null;
    var count: usize = 0;
    var entries = catalog.object.iterator();
    while (entries.next()) |entry| {
        const name = entry.key_ptr.*;
        if (indexes.inferIndexType(name, entry.value_ptr.*) != .full_text) continue;
        if (same(name, tables_api.default_full_text_index_name)) return name;
        sole = name;
        count += 1;
    }
    return if (count == 1) sole else null;
}

/// Membership predicates can observe graph and vector indexes without a
/// named retrieval list. Walk the normalized filter grammar once per
/// request, including per-list filters and exclusion predicates.
fn collectMembershipIndexes(a: Allocator, selected: *FilterIndexes, json: []const u8) !void {
    if (std.mem.indexOf(u8, json, "\\u") == null and
        std.mem.indexOf(u8, json, "\"reachable\"") == null and
        std.mem.indexOf(u8, json, "\"similar\"") == null) return;
    const value = std.json.parseFromSliceLeaky(std.json.Value, a, json, .{}) catch |err|
        return if (err == error.OutOfMemory) err else error.InvalidQueryRequest;
    try collectMembershipNode(a, selected, value, 0);
}

fn collectMembershipNode(a: Allocator, selected: *FilterIndexes, value: std.json.Value, depth: usize) !void {
    if (depth > 64) return error.InvalidQueryRequest;
    switch (value) {
        .array => |array| for (array.items) |item| try collectMembershipNode(a, selected, item, depth + 1),
        .object => |object| {
            inline for (.{ "reachable", "similar" }) |key| {
                if (object.get(key)) |predicate| {
                    if (predicate != .object) return error.InvalidQueryRequest;
                    const index = predicate.object.get("index") orelse return error.InvalidQueryRequest;
                    if (index != .string or index.string.len == 0) return error.InvalidQueryRequest;
                    try selected.put(a, index.string, {});
                }
            }
            inline for (.{ "conjuncts", "disjuncts" }) |key| {
                if (object.get(key)) |children| try collectMembershipNode(a, selected, children, depth + 1);
            }
            if (object.get("bool")) |branches| if (branches == .object) {
                inline for (.{ "filter", "must", "should", "must_not" }) |key| {
                    if (branches.object.get(key)) |children| try collectMembershipNode(a, selected, children, depth + 1);
                }
            };
        },
        else => {},
    }
}

pub const Selection = struct {
    all_artifacts: bool = false,
    roots: []const []const u8 = &.{},
    index_fences: []const db.IndexAliasFence = &.{},
};

const SpecialFields = local.storage_db_query_projection.SpecialFieldSelection;

fn generatedSelection(fields: []const []const u8) SpecialFields {
    return local.storage_db_query_projection.buildFieldSelectionPlan(fields, false).special;
}

pub fn projectsGenerated(fields: []const []const u8) bool {
    return generatedSelection(fields).any();
}

/// MATCH evaluation precedes the public projection. Keep its input fields
/// in the owner read and authorize them alongside the requested output.
/// Only the original return fields are used by the public response encoder.
/// The allocator belongs to the caller's temporary arena.
pub fn deferredMatchFields(a: Allocator, request: db.SearchRequest, entry: db.NamedGraphQuery) !?[]const []const u8 {
    if (!entry.query.defer_document_projection) return null;
    if (!request.evaluation_graph or request.evaluation_json.len == 0 or entry.query.match_pattern == null)
        return error.UnsupportedQueryRequest;
    const raw = try std.json.parseFromSliceLeaky(std.json.Value, a, request.evaluation_json, .{});
    const plan = try local.functions_expressions.Plan.parse(a, raw);
    if (!same(plan.graph_query orelse return error.UnsupportedQueryRequest, entry.name)) return error.UnsupportedQueryRequest;
    var fields: std.StringArrayHashMapUnmanaged(void) = .empty;
    var unsupported = entry.query.include_all_fields;
    for (entry.query.fields) |field| {
        if (field.len == 0 or field[0] == '-' or std.mem.indexOfScalar(u8, field, '*') != null) {
            unsupported = true;
            continue;
        }
        try fields.put(a, field, {});
    }
    if (fields.count() == 0) unsupported = true;
    for (plan.required_fields) |path| {
        const dot = std.mem.indexOfScalar(u8, path, '.') orelse {
            unsupported = true;
            continue;
        };
        const member = path[dot + 1 ..];
        if (same(member, "document")) unsupported = true;
        const prefix = "document.";
        if (!std.mem.startsWith(u8, member, prefix)) continue;
        const field = member[prefix.len..];
        if (field.len == 0 or field[0] == '-' or std.mem.indexOfScalar(u8, field, '*') != null) unsupported = true;
        try fields.put(a, field, {});
    }
    if (!projectsGenerated(fields.keys()) and !projectsGenerated(entry.query.fields)) return null;
    // A whole binding or wildcard could expose a hidden evaluation input.
    if (unsupported) return error.UnsupportedQueryRequest;
    return fields.keys();
}

// Admission, retained owners and cross-table hydration must interpret
// positive selectors and wildcard siblings identically.
const projectedProducer = local.storage_db_query_projection.projectedProducer;
pub const requireProjectionAudience = local.storage_db_query_projection.requireProjectionAudience;

pub const GroupedParentProjection = struct {
    fields: []const []const u8 = &.{},
    include_all_fields: bool = false,
};

/// A shard can project the parent before returning a group. Include the
/// reranker input in that projection without changing the public output.
/// Null leaves the original mask in place, including on a retained carrier
/// which plans its own scoring inputs over the entire cover.
pub fn groupedParentProjection(a: Allocator, request: *const db.SearchRequest) !?GroupedParentProjection {
    const cfg = request.reranker orelse return null;
    if (!request.hierarchy_grouped_matches or request.include_all_fields or request.usesRetainedQueryCarrier()) return null;
    // Templates can use any field. An exclusion mask starts from the full
    // document and adding a positive selector would change its meaning.
    if (cfg.template.len != 0) return .{ .include_all_fields = true };
    var present = false;
    for (request.fields) |field| {
        if (std.mem.startsWith(u8, field, "-")) return .{ .include_all_fields = true };
        if (same(field, cfg.field)) present = true;
    }
    if (present) return null;
    return .{ .fields = try std.mem.concat(a, []const u8, &.{ request.fields, &.{cfg.field} }) };
}

const GeneratedProjections = struct {
    roots: *std.StringArrayHashMapUnmanaged(void),
    requested: bool = false,
    wildcard: bool = false,

    // A live document statement reads this value from the same pinned
    // posting that supplied the hit. Only that producer's lineage is needed.
    // The owner rechecks the physical index incarnation, producer name and
    // recorded audience. Other readers can hydrate a whole collection.
    fn pinnedEmbedding(self: *const @This(), active: bool, request: db.SearchRequest, catalog: std.json.Value) bool {
        if (!tables_api.liveDocumentStatement(active, request) or self.roots.count() != 1 or
            !request.include_stored or request.include_all_fields or request.dense_queries.len != 1 or
            request.highlight != null or request.aggregations_json.len != 0 or
            request.hierarchy_grouped_matches or request.hierarchy_include_source or request.hierarchy_include_unit or
            request.hierarchy_source_fields.len != 0 or request.hierarchy_match_fields.len != 0 or
            request.hierarchy_unit_fields.len != 0) return false;
        const direct = local.storage_db_query_control_contract.directSingleVectorRequest(request) orelse return false;
        const name = direct.index_name orelse return false;
        const config = catalog.object.get(name) orelse return false;
        if (config != .object or indexes.inferIndexType(name, config) != .embeddings or
            local.api_coverage_policy.incarnation(config) == null) return false;
        if (config.object.get("sparse")) |sparse| if (sparse != .bool or sparse.bool) return false;
        const sources = config.object.get("sources") orelse return false;
        if (sources != .array or sources.array.items.len != 1 or sources.array.items[0] != .object) return false;
        const producer = sources.array.items[0].object.get("artifact") orelse return false;
        if (producer != .string or !same(producer.string, self.roots.keys()[0])) return false;

        const special = generatedSelection(request.fields);
        if (!special.all_embeddings or special.all_artifacts or special.all_chunks) return false;
        for (request.fields) |field| {
            const selected = projectedProducer(special, field) orelse continue;
            const prefix = "_embeddings.";
            if (!std.mem.startsWith(u8, field, prefix) or field.len != prefix.len + selected.len or
                !same(selected, producer.string)) return false;
        }
        return true;
    }

    fn collect(self: *@This(), a: Allocator, fields: []const []const u8) !void {
        // Retain explicit names for historical audience checks even when
        // declarations have disappeared. Wildcards require all declarations.
        const loaded = generatedSelection(fields);
        if (!loaded.any()) return;
        for (fields) |field| {
            const name = projectedProducer(loaded, field) orelse continue;
            self.requested = true;
            if (name.len == 0) self.wildcard = true else try self.roots.put(a, name, {});
        }
    }

    fn collectStored(self: *@This(), a: Allocator, request: *const db.SearchRequest, fields: []const []const u8, include_all: bool) !void {
        try self.collect(a, fields);
        if (!self.requested or include_all or !request.include_stored or !request.defer_stored_projection) return;
        if (request.hierarchy_children == null and !request.hierarchy_omit_implicit_source_ancestor_document and
            !request.hierarchy_grouped_matches and request.hierarchy_group_level != .unit) return;
        // Group and member workers preserve array positions for the final
        // projection. A wildcard like "*.old.1" can become "*" in transit.
        var deferred = try local.storage_hierarchy_navigation.DeferredFields.init(a, fields, false, true);
        defer deferred.deinit(a);
        if (deferred.fields.ptr != fields.ptr) try self.collect(a, deferred.fields);
    }
};

fn collectGeneratedDocuments(a: Allocator, roots: *std.StringArrayHashMapUnmanaged(void), request: db.SearchRequest) !GeneratedProjections {
    var projections: GeneratedProjections = .{ .roots = roots };
    try projections.collectStored(a, &request, request.fields, request.include_all_fields);
    // Highlights can read unprojected documents independently of hit fields.
    if (request.highlight) |highlight| try projections.collect(a, highlight.fields);
    if (request.reranker) |cfg| {
        if (cfg.template.len == 0) try projections.collect(a, &.{cfg.field});
        // A wildcard can select siblings only once the hidden field causes
        // the worker to load a synthetic collection. Authorize that combined
        // mask, including historical producers no longer in the catalog.
        if (projections.requested) {
            if (try groupedParentProjection(a, &request)) |parent| {
                try projections.collectStored(a, &request, parent.fields, parent.include_all_fields);
            }
        }
    }
    try projections.collect(a, request.hierarchy_source_fields);
    try projections.collect(a, request.hierarchy_match_fields);
    try projections.collect(a, request.hierarchy_unit_fields);
    // Every traversal has its own projection, including manually maintained edges.
    if (request.query == .graph) try projections.collect(a, request.query.graph.fields);
    for (request.graph_queries) |entry| {
        const fields = try deferredMatchFields(a, request, entry) orelse entry.query.fields;
        try projections.collect(a, fields);
    }
    for (request.graph_retrievers) |entry| try projections.collect(a, entry.query.fields);
    return projections;
}

const ProducerNames = std.StringArrayHashMapUnmanaged(void);

fn addProducer(a: Allocator, names: *ProducerNames, value: std.json.Value) !void {
    if (value != .string or value.string.len == 0) return error.InvalidTableIndexMetadata;
    try names.put(a, value.string, {});
}

/// Authorization needs every source, including retained singular selectors
/// and source arrays larger than the fixed-size index status preview.
const IndexInputs = struct {
    catalog: std.json.Value,
    names: *ProducerNames,
    default_text: bool = false,

    fn collect(self: *@This(), a: Allocator, name: []const u8, config: std.json.Value) !void {
        const names = self.names;
        const kind = indexes.inferIndexType(name, config) orelse return;
        if (kind == .algebraic or kind == .relational) return;
        if (config != .object) return error.InvalidTableIndexMetadata;
        var explicit = false;
        if (config.object.get("sources")) |sources| {
            if (sources != .array) return error.InvalidTableIndexMetadata;
            for (sources.array.items) |source| {
                if (source != .object) return error.InvalidTableIndexMetadata;
                const artifact = source.object.get("artifact") orelse continue;
                try addProducer(a, names, artifact);
                explicit = true;
            }
        }
        switch (kind) {
            .full_text => {
                const aliases = local.api_index_metadata.aliases;
                if (aliases.usesDefaultTextSources(config)) {
                    // Count-only searches and membership tests also read the
                    // postings of implicit producers. Expand once per catalog.
                    if (!self.default_text) try aliases.addDefaultTextSources(a, self.catalog, names);
                    self.default_text = true;
                } else {
                    if (config.object.get("artifact_name")) |artifact| if (artifact != .null) try addProducer(a, names, artifact);
                    if (config.object.get("chunk_name")) |chunk| if (chunk != .null) try addProducer(a, names, chunk);
                }
            },
            .graph => if (config.object.get("source")) |source| {
                if (source != .object) return error.InvalidTableIndexMetadata;
                if (source.object.get("artifact")) |artifact| try addProducer(a, names, artifact);
            },
            .embeddings => {
                if (config.object.get("source_artifact_name")) |artifact| try addProducer(a, names, artifact);
                if (config.object.get("embedding_name")) |artifact| {
                    try addProducer(a, names, artifact);
                } else if (!explicit) {
                    // Reuse the catalog's inline versus external embedder policy.
                    var implicit: [64][]const u8 = undefined;
                    for (indexes.configuredArtifactSourceNames(name, config, kind, &implicit)) |producer|
                        try names.put(a, producer, {});
                }
            },
            else => unreachable,
        }
    }
};

/// Root producers selected by the already bound public search request. The
/// request's active text index and resolved physical alias names are used
/// instead of interpreting public index selectors a second time.
pub fn selectAlloc(a: Allocator, indexes_json: []const u8, request: db.SearchRequest) !Selection {
    // A private producer or legacy reader has no catalog proof of an
    // active timeline. Keep every possible default text input.
    return selectForStatementAlloc(a, indexes_json, request, false);
}

pub fn selectForStatementAlloc(a: Allocator, indexes_json: []const u8, request: db.SearchRequest, active: bool) !Selection {
    var roots: std.StringArrayHashMapUnmanaged(void) = .empty;
    var scans_all_children = false;
    if (try local.api_table_read_source.HierarchyInputs.select(request)) |inputs| {
        if (inputs.primary) |name| {
            try roots.put(a, name, {});
        } else scans_all_children = true;
        if (inputs.companion) |name| try roots.put(a, name, {});
    }
    const generated = try collectGeneratedDocuments(a, &roots, request);
    const all_artifacts = scans_all_children or generated.wildcard;
    if (indexes_json.len == 0) return .{ .roots = roots.keys(), .all_artifacts = all_artifacts };
    const catalog = try std.json.parseFromSliceLeaky(std.json.Value, a, indexes_json, .{});
    if (catalog != .object) return error.InvalidTableIndexMetadata;
    var membership: FilterIndexes = .empty;
    // A reachable primary page resolves its membership on the captured graph
    // and primary rows. Neither the empty reservation nor the resolved IDs
    // use a default text index. A graph-only identity stamp also has no text
    // ranking, though a real node filter can still require a text producer.
    const primary_graph = tables_api.liveDocumentStatement(active, request) and
        try tables_api.primaryReachablePage(a, request);
    if (!primary_graph) try collectFilterTextIndex(a, &membership, request, catalog);
    const control = local.storage_db_query_control_contract;
    const ranked_text = request.hierarchy_children == null and !primary_graph and !(active and tables_api.graphIdentityOnly(request)) and
        control.readsRankedRootText(control.directSingleVectorRequest(request) orelse request);
    try collectMembershipIndexes(a, &membership, request.filter_query_json);
    try collectMembershipIndexes(a, &membership, request.exclusion_query_json);
    for (request.doc_filter_bindings) |binding| try collectMembershipIndexes(a, &membership, binding.filter_query_json);
    for (request.list_filters) |entry| try collectMembershipIndexes(a, &membership, entry.filter_query_json);
    if (all_artifacts or (generated.requested and !generated.pinnedEmbedding(active, request, catalog))) {
        const declarations = try indexes.collectArtifactEnrichmentsFromTableIndexesJson(a, indexes_json);
        for (declarations) |config| try roots.put(a, config.name, {});
    }
    var selected_inputs: IndexInputs = .{ .catalog = catalog, .names = &roots };
    var configs = catalog.object.iterator();
    while (configs.next()) |entry| {
        const name = entry.key_ptr.*;
        const config = entry.value_ptr.*;
        if (!membership.contains(name) and !usesIndex(request, name, config, ranked_text)) continue;
        try selected_inputs.collect(a, name, config);
    }
    if (!all_artifacts and roots.count() == 0) return .{};

    // An ordinary index can be replaced by a generated one after admission.
    // Pin every input to this audience, including membership predicates and
    // ranked lists that precede the first producer in catalog order. Collect
    // fences only once we know this request needs an audience.
    var fences: std.ArrayListUnmanaged(db.IndexAliasFence) = .empty;
    configs = catalog.object.iterator();
    while (configs.next()) |entry| {
        const name = entry.key_ptr.*;
        const config = entry.value_ptr.*;
        if (!membership.contains(name) and !usesIndex(request, name, config, ranked_text)) continue;
        const incarnation = local.api_coverage_policy.incarnation(config) orelse continue;
        for (request.index_alias_fences) |existing| {
            if (!same(existing.name, name)) continue;
            if (existing.incarnation != incarnation) return error.CatalogGenerationChanged;
            break;
        } else try fences.append(a, .{ .name = name, .incarnation = incarnation });
    }

    return .{ .roots = roots.keys(), .index_fences = fences.items, .all_artifacts = all_artifacts };
}

const Visit = struct { table: u64, name: []const u8 };
pub const ProducerArtifacts = struct {
    table: context_host.TableInfo,
    artifacts: []const []const u8,
};

pub const ProducerScope = struct {
    source_tables: []const []const u8,
    upstream_source_tables: []const []const u8,
    // Group membership and neighbor selection depend on other rows for
    // which the output manifest has no individual commitments.
    unscoped_tables: []const []const u8,
    owner_artifacts: []const []const u8,
    upstream: []const ProducerArtifacts,
};

/// Collect the current source audience of selected producers. A resource can
/// be reached via a local producer input, a contextual artifact reference,
/// or a source's ranked retrieval or generated graph. Mark nodes when
/// queued to bound work even if declarations span cycles.
pub fn producerScopeAlloc(
    a: Allocator,
    tables: []const context_host.TableInfo,
    owner: context_host.TableInfo,
    roots: []const []const u8,
) !ProducerScope {
    const Walk = struct {
        alloc: Allocator,
        visited: std.AutoHashMapUnmanaged(u64, std.StringHashMapUnmanaged(void)) = .empty,
        pending: std.ArrayListUnmanaged(Visit) = .empty,
        configs: std.AutoHashMapUnmanaged(u64, []const db.EnrichmentConfig) = .empty,

        catalogs: std.AutoHashMapUnmanaged(u64, std.json.Value) = .empty,
        ranked: std.AutoHashMapUnmanaged(struct { table: u64, kind: Ranked }, void) = .empty,

        const Ranked = enum { text, vector, request };

        fn indexCatalog(self: *@This(), table: context_host.TableInfo) !std.json.Value {
            const entry = try self.catalogs.getOrPut(self.alloc, table.table_id);
            if (!entry.found_existing) entry.value_ptr.* = try std.json.parseFromSliceLeaky(std.json.Value, self.alloc, if (table.indexes_json.len == 0) "{}" else table.indexes_json, .{});
            const catalog = entry.value_ptr.*;
            if (catalog != .object) return error.InvalidTableIndexMetadata;
            return catalog;
        }

        fn pushGraph(self: *@This(), table: context_host.TableInfo, graph: []const u8) !void {
            const catalog = try self.indexCatalog(table);
            const config = catalog.object.get(graph) orelse return error.ContextSourceTableUnavailable;
            if (indexes.inferIndexType(graph, config) != .graph) return error.ContextSourceTableUnavailable;
            var inputs: ProducerNames = .empty;
            var selected: IndexInputs = .{ .catalog = catalog, .names = &inputs };
            try selected.collect(self.alloc, graph, config);
            for (inputs.keys()) |name| try self.push(table.table_id, name);
        }

        // A retained index can still refer to a producer absent from the
        // current enrichment declarations. A ranked request can select
        // several physical indexes after its source bindings are resolved.
        // Expand that table's index inputs once, even across recursive reads.
        fn pushRanked(self: *@This(), table: context_host.TableInfo, search: ctx.SearchSpec) !void {
            const catalog = try self.indexCatalog(table);
            var inputs: ProducerNames = .empty;
            var selected: IndexInputs = .{ .catalog = catalog, .names = &inputs };
            // The vector shorthand names one index. An alias or a removed
            // selector conservatively retains the vector family.
            if (search.vector_index.len != 0 and search.request.len == 0) {
                if (catalog.object.getEntry(search.vector_index)) |entry| {
                    if (indexes.inferIndexType(entry.key_ptr.*, entry.value_ptr.*) == .embeddings) {
                        try selected.collect(self.alloc, entry.key_ptr.*, entry.value_ptr.*);
                        for (inputs.keys()) |name| try self.push(table.table_id, name);
                        return;
                    }
                }
            }
            const kind: Ranked = if (search.request.len != 0) .request else if (search.vector_index.len != 0) .vector else .text;
            if ((try self.ranked.getOrPut(self.alloc, .{ .table = table.table_id, .kind = kind })).found_existing) return;
            var entries = catalog.object.iterator();
            while (entries.next()) |entry| {
                const index_type = indexes.inferIndexType(entry.key_ptr.*, entry.value_ptr.*) orelse continue;
                if (kind == .text and index_type != .full_text or kind == .vector and index_type != .embeddings) continue;
                try selected.collect(self.alloc, entry.key_ptr.*, entry.value_ptr.*);
            }
            for (inputs.keys()) |name| try self.push(table.table_id, name);
        }

        fn push(self: *@This(), table: u64, name: []const u8) !void {
            const entry = try self.visited.getOrPut(self.alloc, table);
            if (!entry.found_existing) entry.value_ptr.* = .empty;
            if ((try entry.value_ptr.getOrPut(self.alloc, name)).found_existing) return;
            try self.pending.append(self.alloc, .{ .table = table, .name = name });
        }

        fn declarations(self: *@This(), table: context_host.TableInfo) ![]const db.EnrichmentConfig {
            const entry = try self.configs.getOrPut(self.alloc, table.table_id);
            if (!entry.found_existing)
                entry.value_ptr.* = try indexes.collectArtifactEnrichmentsFromTableIndexesJson(self.alloc, table.indexes_json);
            return entry.value_ptr.*;
        }
    };
    var walk: Walk = .{ .alloc = a };
    var source_tables: std.StringArrayHashMapUnmanaged(void) = .empty;
    var upstream_source_tables: std.StringArrayHashMapUnmanaged(void) = .empty;
    var unscoped_tables: ProducerNames = .empty;
    var by_id: std.AutoHashMapUnmanaged(u64, context_host.TableInfo) = .empty;
    for (tables) |table| try by_id.put(a, table.table_id, table);
    for (roots) |name| try walk.push(owner.table_id, name);

    while (walk.pending.pop()) |node| {
        const table = by_id.get(node.table) orelse return error.ContextSourceTableUnavailable;
        const is_root = node.table == owner.table_id and for (roots) |name| {
            if (same(name, node.name)) break true;
        } else false;
        for (try walk.declarations(table)) |config| {
            if (!same(config.name, node.name)) continue;
            if (config.source_artifact_name.len != 0) try walk.push(node.table, config.source_artifact_name);
            if (config.source != null or config.kind == .group or config.prior_context != null or config.neighbor_context != null) {
                try source_tables.put(a, table.name, {});
                try unscoped_tables.put(a, table.name, {});
                if (!is_root) try upstream_source_tables.put(a, table.name, {});
            }
            if (config.prior_context) |prior| try walk.push(node.table, prior.artifact);
            if (config.neighbor_context) |neighbor| try walk.pushGraph(table, neighbor.graph_index);
            if (config.context_sources_json.len == 0) continue;
            var declaration = try ctx.parseStoredJson(a, config.context_sources_json);
            defer declaration.deinit();
            for (declaration.sources) |source| {
                const target_id = if (source.table_id.len == 0) node.table else context_host.parseIdentity(source.table_id) orelse return error.ContextSourceTableUnavailable;
                const target = by_id.get(target_id) orelse return error.ContextSourceTableUnavailable;
                try source_tables.put(a, target.name, {});
                if (!is_root) try upstream_source_tables.put(a, target.name, {});
                for (source.artifact_names) |artifact| try walk.push(target_id, try a.dupe(u8, artifact));
                if (source.kind == .search and source.search.request.len != 0) {
                    // Stored SQL and Cypher requests are exclusive selectors.
                    // They hydrate only the declared fields above. Release
                    // separately checks the executed selector's audience.
                    const shape = try ctx.boundRequestShape(a, source.search.request);
                    if (shape.sql or shape.cypher) continue;
                }
                if (source.kind == .search or (source.kind == .graph and source.graph.include_generated)) {
                    if (source.kind == .graph)
                        try walk.pushGraph(target, source.graph.graph_index)
                    else
                        try walk.pushRanked(target, source.search);
                    // Ranked and generated-edge contexts can read through an
                    // index. Include its table's producer audience until those
                    // requests carry an exact upstream publication set.
                    for (try walk.declarations(target)) |upstream| try walk.push(target_id, upstream.name);
                }
            }
        }
    }
    var owner_artifacts: []const []const u8 = &.{};
    var upstream: std.ArrayListUnmanaged(ProducerArtifacts) = .empty;
    // Catalog order is stable for a captured table set. Each shard read
    // receives that table's own sorted set of physical producer names.
    for (tables) |table| {
        const visited = walk.visited.get(table.table_id) orelse continue;
        const artifacts = try a.alloc([]const u8, visited.count());
        var keys = visited.keyIterator();
        for (artifacts) |*name| name.* = keys.next().?.*;
        stable_sort.sort([]const u8, artifacts, {}, lessThan);
        if (table.table_id == owner.table_id) {
            owner_artifacts = artifacts;
        } else try upstream.append(a, .{ .table = table, .artifacts = artifacts });
    }
    return .{ .source_tables = source_tables.keys(), .upstream_source_tables = upstream_source_tables.keys(), .unscoped_tables = unscoped_tables.keys(), .owner_artifacts = owner_artifacts, .upstream = upstream.items };
}

pub fn lessThan(_: void, lhs: []const u8, rhs: []const u8) bool {
    return std.mem.lessThan(u8, lhs, rhs);
}

test "auth row filter search scopes compare the projected alias catalog" {
    const a = std.testing.allocator;
    const owner =
        \\{"text":{"type":"full_text","sources":[{"artifact":"summary"}]},"_index_aliases":{"live":{"index":"text","readiness":{"complete":true}}},"_index_alias_receipts":{}}
    ;
    const query =
        \\{"text":{"type":"full_text","sources":[{"artifact":"summary"}]},"_index_aliases":{"live":{"index":"text"}}}
    ;
    const changed_alias =
        \\{"text":{"type":"full_text","sources":[{"artifact":"summary"}]},"_index_aliases":{"live":{"index":"other"}}}
    ;
    const changed_producer =
        \\{"text":{"type":"full_text","sources":[{"artifact":"other"}]},"_index_aliases":{"live":{"index":"text"}}}
    ;
    try std.testing.expect(try matchesQueryCatalog(a, owner, owner));
    try std.testing.expect(try matchesQueryCatalog(a, owner, query));
    try std.testing.expect(!try matchesQueryCatalog(a, owner, changed_alias));
    try std.testing.expect(!try matchesQueryCatalog(a, owner, changed_producer));
}

test "auth row filter search scopes follow implicit text producers without projecting documents" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var declaration = try ctx.parsePublicJson(a,
        \\{"peer":{"document":{"key_from":"/peer"},"fields":["body"]}}
    , "");
    defer declaration.deinit();
    @constCast(&declaration.sources[0]).table_id = "srv:20";
    const stored = try declaration.canonicalJsonAlloc(a);
    const catalog = try std.fmt.allocPrint(a,
        \\{{"full_text_index_v0":{{"type":"full_text","_index_incarnation":7}},
        \\"other":{{"type":"full_text","sources":[]}},
        \\"public":{{"type":"full_text","sources":[{{"artifact":"safe","field":"body"}}]}},
        \\"enrichments":[{{"kind":"chunk","name":"parts","field":"body","chunk_size":64,"full_text_index":true,"source_artifact_name":"summary"}},
        \\{{"name":"summary","kind":"asset","field":"body","context_sources_json":{f}}},
        \\{{"name":"unrelated","kind":"asset","field":"private","full_text_index":false}}]}}
    , .{std.json.fmt(stored, .{})});
    const table: context_host.TableInfo = .{ .table_id = 10, .name = "docs", .indexes_json = catalog };
    const peer: context_host.TableInfo = .{ .table_id = 20, .name = "peers", .indexes_json = "{}" };
    var query: db.SearchRequest = .{
        .index_name = "full_text_index_v0",
        .full_text = .{ .match = .{ .field = "body", .text = "example" } },
        .fields = &.{},
    };
    for ([_]db.SearchRequest{
        query,
        .{
            .primary_text_index_name = "full_text_index_v0",
            .filter_query_json =
            \\{"match":{"field":"body","text":"example"}}
            ,
        },
    }) |request| {
        const selected = try selectAlloc(a, catalog, request);
        try std.testing.expectEqualDeep(@as([]const []const u8, &.{"parts"}), selected.roots);
        try std.testing.expectEqualDeep(@as([]const db.IndexAliasFence, &.{.{ .name = "full_text_index_v0", .incarnation = 7 }}), selected.index_fences);
        const scope = try producerScopeAlloc(a, &.{ table, peer }, table, selected.roots);
        try std.testing.expectEqualDeep(@as([]const []const u8, &.{ "parts", "summary" }), scope.owner_artifacts);
        try std.testing.expectEqualDeep(@as([]const []const u8, &.{"peers"}), scope.upstream_source_tables);
    }
    query.index_name = "other";
    try std.testing.expectEqualDeep(@as([]const []const u8, &.{"parts"}), (try selectAlloc(a, catalog, query)).roots);
    query.index_name = "public";
    try std.testing.expectEqualDeep(@as([]const []const u8, &.{"safe"}), (try selectAlloc(a, catalog, query)).roots);
    query.index_name = "full_text_index_v0";
    query.index_alias_fences = &.{.{ .name = "full_text_index_v0", .incarnation = 6 }};
    try std.testing.expectError(error.CatalogGenerationChanged, selectAlloc(a, catalog, query));
}

test "auth row filter text routing shares implicit chunkers and skips opaque configurations" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const catalog =
        \\{"text":{"type":"full_text"},"semantic":{"type":"embeddings","field":"body","chunker":{"full_text_index":{}}},
        \\ "enrichments":[{"kind":"chunk","name":"legacy","chunker_json":"{\"full_text_index\":{}}"},
        \\ {"kind":"asset","name":"summary","full_text_index":true},
        \\ {"kind":"group","name":"events","full_text_index":true},
        \\ {"kind":"chunk","name":"explicit","chunker":{"full_text_index":null}},
        \\ {"kind":"asset","name":"hidden","config":{"enrichments":[{"kind":"asset","name":"private","full_text_index":true}]}}],
        \\ "_privacy":{"enrichments":[{"kind":"asset","name":"opaque","full_text_index":true}]}}
    ;
    const result = try selectAlloc(a, catalog, .{ .index_name = "text", .full_text = .{ .match = .{ .field = "body", .text = "example" } } });
    const names = try a.dupe([]const u8, result.roots);
    std.mem.sort([]const u8, names, {}, lessThan);
    try std.testing.expectEqualDeep(@as([]const []const u8, &.{ "events", "legacy", "semantic_chunks", "summary" }), names);
}

test "auth row filter search scopes follow registered artifact producer inputs" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var context = try ctx.parsePublicJson(a,
        \\{"peer":{"document":{"key_from":"/peer"},"fields":["body"]}}
    , "");
    defer context.deinit();
    const stored = try context.canonicalJsonAlloc(a);
    const catalog = try std.fmt.allocPrint(a,
        \\{{"plain":{{"type":"full_text","field":"body"}},"derived":{{"type":"full_text","sources":[{{"artifact":"chunks","field":"text"}}]}},
        \\"enrichments":[{{"name":"chunks","kind":"chunk","source_artifact_name":"summary","field":"body","chunk_size":64}},
        \\{{"name":"summary","kind":"asset","field":"body","context_sources_json":{f}}}]}}
    , .{std.json.fmt(stored, .{})});
    const table: context_host.TableInfo = .{ .table_id = 10, .name = "docs", .indexes_json = catalog };
    var query: db.SearchRequest = .{
        .index_name = "derived",
        .full_text = .{ .match = .{ .field = "text", .text = "example" } },
    };
    const selected = try selectAlloc(a, catalog, query);
    try std.testing.expectEqual(@as(usize, 1), selected.roots.len);
    try std.testing.expectEqualStrings("chunks", selected.roots[0]);
    const producers = try producerScopeAlloc(a, &.{table}, table, selected.roots);
    try std.testing.expectEqualDeep(@as([]const []const u8, &.{"docs"}), producers.source_tables);
    try std.testing.expectEqualDeep(@as([]const []const u8, &.{ "chunks", "summary" }), producers.owner_artifacts);
    try std.testing.expectEqual(@as(usize, 0), producers.upstream.len);

    query.index_name = "plain";
    const ordinary = try selectAlloc(a, catalog, query);
    try std.testing.expectEqual(@as(usize, 0), ordinary.roots.len);
}

test "auth row filter search scopes retain prior groups and graph producer inputs" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const catalog =
        \\{"text":{"type":"full_text","chunk_name":"segments"},
        \\"links":{"type":"graph","sources":[{"artifact":"edge-facts"},{"artifact":"former"}]},
        \\"enrichments":[
        \\{"name":"segments","kind":"chunk","source_artifact_name":"report","chunk_size":32},
        \\{"name":"report","kind":"asset","source_artifact_name":"turns","prior_context":{"artifact":"earlier","render":"{{id}}"}},
        \\{"name":"turns","kind":"group","source":{"group_by":"conversation","order_by":"ordinal","field":"body"}},
        \\{"name":"earlier","kind":"asset","neighbor_context":{"graph_index":"links"}},
        \\{"name":"edge-facts","kind":"asset","source_artifact_name":"original"}]}
    ;
    const table: context_host.TableInfo = .{ .table_id = 9, .name = "docs", .indexes_json = catalog };
    const selected = try selectAlloc(a, catalog, .{ .index_name = "text", .full_text = .{ .match = .{ .field = "body", .text = "example" } } });
    try std.testing.expectEqualDeep(@as([]const []const u8, &.{"segments"}), selected.roots);
    const producers = try producerScopeAlloc(a, &.{table}, table, selected.roots);
    try std.testing.expectEqualDeep(@as([]const []const u8, &.{ "earlier", "edge-facts", "former", "original", "report", "segments", "turns" }), producers.owner_artifacts);
    try std.testing.expectEqualDeep(@as([]const []const u8, &.{"docs"}), producers.unscoped_tables);
    try std.testing.expectEqualDeep(producers.unscoped_tables, producers.source_tables);
    const missing: context_host.TableInfo = .{ .table_id = 9, .name = "docs", .indexes_json =
        \\{"enrichments":[{"name":"earlier","kind":"asset","neighbor_context":{"graph_index":"removed"}}]}
    };
    try std.testing.expectError(error.ContextSourceTableUnavailable, producerScopeAlloc(a, &.{missing}, missing, &.{"earlier"}));
}

test "auth row filter search scopes keep all physical index sources beyond 64" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var catalog: std.ArrayList(u8) = .empty;
    try catalog.appendSlice(a, "{\"text\":{\"type\":\"full_text\",\"sources\":[");
    for (0..65) |i| try catalog.print(a, "{s}{{\"artifact\":\"part-{d}\"}}", .{ if (i == 0) "" else ",", i });
    try catalog.appendSlice(a, "]}}");
    const selected = try selectAlloc(a, catalog.items, .{ .index_name = "text", .full_text = .{ .match = .{ .field = "body", .text = "term" } } });
    try std.testing.expectEqual(@as(usize, 65), selected.roots.len);
    try std.testing.expectEqualStrings("part-64", selected.roots[64]);
}

test "auth row filter search scopes retain historical producer names on upstream tables" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var declaration = try ctx.parsePublicJson(a,
        \\{"peer":{"document":{"table":"peers","key_from":"/peer"},"fields":["_artifacts.upstream-summary"]}}
    , "");
    defer declaration.deinit();
    @constCast(&declaration.sources[0]).table_id = "srv:20";
    const stored = try declaration.canonicalJsonAlloc(a);
    const table: context_host.TableInfo = .{
        .table_id = 10,
        .name = "docs",
        .indexes_json = try std.fmt.allocPrint(a, "{{\"enrichments\":[{{\"name\":\"summary\",\"kind\":\"asset\",\"field\":\"body\",\"context_sources_json\":{f}}}]}}", .{std.json.fmt(stored, .{})}),
    };
    const peer: context_host.TableInfo = .{
        .table_id = 20,
        .name = "peers",
        .indexes_json =
        \\{"enrichments":[{"name":"upstream-summary","kind":"asset","field":"body","source_artifact_name":"legacy-summary"}]}
        ,
    };
    const producers = try producerScopeAlloc(a, &.{ table, peer }, table, &.{"summary"});
    try std.testing.expectEqualDeep(@as([]const []const u8, &.{"peers"}), producers.source_tables);
    try std.testing.expectEqualDeep(@as([]const []const u8, &.{"summary"}), producers.owner_artifacts);
    try std.testing.expectEqual(@as(usize, 1), producers.upstream.len);
    try std.testing.expectEqual(@as(u64, 20), producers.upstream[0].table.table_id);
    try std.testing.expectEqualDeep(@as([]const []const u8, &.{ "legacy-summary", "upstream-summary" }), producers.upstream[0].artifacts);
}

test "auth row filter search scopes keep only explicit statement projections on the hydration table" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const peer: context_host.TableInfo = .{
        .table_id = 20,
        .name = "orgs",
        .indexes_json =
        \\{"terms":{"type":"full_text","artifact_name":"unrelated"},
        \\ "enrichments":[{"name":"unrelated","kind":"asset","field":"body"},
        \\                {"name":"summary","kind":"asset","field":"body","source_artifact_name":"prior"}]}
        ,
    };
    const sql =
        \\{"table":"orgs","sql":{"statement":"SELECT _id FROM orgs ORDER BY _id"}}
    ;
    const cypher =
        \\{"table":"orgs","cypher":{"graph":"org_graph","query":"MATCH (o:Org) RETURN o"}}
    ;
    const ranked =
        \\{"table":"orgs","full_text_search":{"match":{"$source":"/text"}},"limit":4}
    ;
    const Case = struct { query: []const u8, field: []const u8 = "title", expected: []const []const u8 = &.{} };
    for ([_]Case{
        .{ .query = sql },
        .{ .query = cypher },
        .{ .query = sql, .field = "_artifacts.summary.statement", .expected = &.{ "prior", "summary" } },
        .{ .query = cypher, .field = "_artifacts.summary.statement", .expected = &.{ "prior", "summary" } },
        .{ .query = ranked, .expected = &.{ "prior", "summary", "unrelated" } },
    }) |case| {
        const raw = try std.fmt.allocPrint(a, "{{\"org\":{{\"query\":{s},\"fields\":[{f}]}}}}", .{ case.query, std.json.fmt(case.field, .{}) });
        var declaration = try ctx.parsePublicJson(a, raw, "");
        defer declaration.deinit();
        @constCast(&declaration.sources[0]).table_id = "srv:20";
        const stored = try declaration.canonicalJsonAlloc(a);
        const owner: context_host.TableInfo = .{
            .table_id = 10,
            .name = "people",
            .indexes_json = try std.fmt.allocPrint(a, "{{\"enrichments\":[{{\"name\":\"brief\",\"kind\":\"asset\",\"field\":\"body\",\"context_sources_json\":{f}}}]}}", .{std.json.fmt(stored, .{})}),
        };
        const scope = try producerScopeAlloc(a, &.{ owner, peer }, owner, &.{"brief"});
        try std.testing.expectEqualDeep(@as([]const []const u8, &.{"orgs"}), scope.source_tables);
        try std.testing.expectEqual(@as(usize, @intFromBool(case.expected.len != 0)), scope.upstream.len);
        if (case.expected.len != 0) try std.testing.expectEqualDeep(case.expected, scope.upstream[0].artifacts);
    }
}

test "auth row filter search scopes retain remote index producers after declaration removal" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const peer = context_host.TableInfo{
        .table_id = 20,
        .name = "peers",
        .indexes_json =
        \\{"dense":{"type":"embeddings","dimension":3,"sources":[{"artifact":"vectors"}]},
        \\ "other":{"type":"embeddings","dimension":3,"embedding_name":"unrelated"},
        \\ "terms":{"type":"full_text","artifact_name":"notes"},
        \\ "links":{"type":"graph","sources":[{"artifact":"edges"}]}}
        ,
    };
    const Case = struct { query: []const u8, expected: []const []const u8 };
    for ([_]Case{
        .{ .query =
        \\{"table":"peers","vector":{"$source":"/embedding"},"vector_index":"dense","k":5}
        , .expected = &.{"vectors"} },
        .{ .query =
        \\{"table":"peers","vector":{"$source":"/embedding"},"vector_index":"removed","k":5}
        , .expected = &.{ "unrelated", "vectors" } },
        .{ .query =
        \\{"table":"peers","full_text_search":{"match":{"$source":"/text"}},"limit":4}
        , .expected = &.{ "edges", "notes", "unrelated", "vectors" } },
        .{ .query =
        \\{"table":"peers","text":"solar","k":5}
        , .expected = &.{"notes"} },
        .{ .query =
        \\{"table":"peers","graph_queries":{"g":{"index":"links","traverse":{"include_generated":true}}}}
        , .expected = &.{"edges"} },
        .{ .query =
        \\{"table":"peers","graph_queries":{"g":{"index":"links","traverse":{"include_generated":false}}}}
        , .expected = &.{} },
    }) |case| {
        const raw = try std.fmt.allocPrint(a, "{{\"peer\":{{\"query\":{s},\"fields\":[\"title\"]}}}}", .{case.query});
        var declaration = try ctx.parsePublicJson(a, raw, "");
        defer declaration.deinit();
        @constCast(&declaration.sources[0]).table_id = "srv:20";
        const stored = try declaration.canonicalJsonAlloc(a);
        const owner: context_host.TableInfo = .{
            .table_id = 10,
            .name = "docs",
            .indexes_json = try std.fmt.allocPrint(a, "{{\"enrichments\":[{{\"name\":\"summary\",\"kind\":\"asset\",\"field\":\"body\",\"context_sources_json\":{f}}}]}}", .{std.json.fmt(stored, .{})}),
        };
        const scope = try producerScopeAlloc(a, &.{ owner, peer }, owner, &.{"summary"});
        try std.testing.expectEqualDeep(@as([]const []const u8, &.{"peers"}), scope.source_tables);
        try std.testing.expectEqualDeep(@as([]const []const u8, &.{"summary"}), scope.owner_artifacts);
        if (case.expected.len == 0) {
            try std.testing.expectEqual(0, scope.upstream.len);
        } else {
            try std.testing.expectEqual(1, scope.upstream.len);
            try std.testing.expectEqual(peer.table_id, scope.upstream[0].table.table_id);
            try std.testing.expectEqualDeep(case.expected, scope.upstream[0].artifacts);
        }
    }
}

test "auth row filter search scopes select retriever and nested membership sources" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const catalog =
        \\{"edges":{"type":"graph","source":{"artifact":"brief"}},"vectors":{"type":"embeddings","sources":[{"artifact":"dense"}]}}
    ;
    const selected = try selectAlloc(a, catalog, .{
        .graph_retrievers = &.{.{
            .name = "neighbors",
            .start_set = "text",
            .query = .{ .query_type = .traverse, .index_name = "edges", .start_nodes = .{ .keys = &.{"a"} } },
        }},
    });
    try std.testing.expectEqualDeep(@as([]const []const u8, &.{"brief"}), selected.roots);
    const filtered = try selectAlloc(a, catalog, .{
        .list_filters = &.{.{ .list = "text", .filter_query_json =
        \\{"bool":{"must_not":[{"rea\u0063hable":{"index":"edges","start":{"keys":["origin"]}}}]}}
        }},
        .exclusion_query_json =
        \\{"conjuncts":[{"similar":{"index":"vectors","vector":[1,0],"max_distance":0.5}}]}
        ,
    });
    try std.testing.expectEqualDeep(@as([]const []const u8, &.{ "brief", "dense" }), filtered.roots);
}

test "auth row filter search scopes pin implicit text producers for vector lists and graph nodes" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const catalog =
        \\{"links":{"type":"graph"},"dense":{"type":"embeddings","dimension":3},"sole":{"type":"full_text","artifact_name":"brief","_index_incarnation":17}}
    ;
    const predicate =
        \\{"bool":{"filter":[{"ma\u0074ch":{"path":"/body","text":"private"}}]}}
    ;
    const graph: db.NamedGraphQuery = .{ .name = "walk", .query = .{
        .query_type = .traverse,
        .index_name = "links",
        .start_nodes = .{ .keys = &.{"a"} },
        .params = .{ .node_filter = .{ .filter_query_json = predicate } },
    } };
    const vector: db.SearchRequest = .{
        .index_name = "dense",
        .query = .{ .dense_knn = .{ .vector = &.{ 1, 0, 0 }, .k = 2 } },
        .list_filters = &.{.{ .list = "dense", .filter_query_json = predicate }},
    };
    for ([_]db.SearchRequest{
        vector,
        .{ .query = .{ .graph = graph.query } },
        .{ .index_name = "links", .graph_queries = &.{graph} },
        .{ .index_name = "links", .graph_retrievers = &.{.{ .name = "walk", .start_set = "text", .query = graph.query }} },
    }) |request| {
        const selected = try selectAlloc(a, catalog, request);
        try std.testing.expectEqualDeep(@as([]const []const u8, &.{"brief"}), selected.roots);
        try std.testing.expectEqualDeep(@as([]const db.IndexAliasFence, &.{.{ .name = "sole", .incarnation = 17 }}), selected.index_fences);
    }
    var plain = graph.query;
    plain.params.node_filter.filter_query_json =
        \\{"term":{"path":"/tier","value":"match"}}
    ;
    try std.testing.expectEqual(0, (try selectAlloc(a, catalog, .{ .query = .{ .graph = plain } })).roots.len);
    const multiple =
        \\{"full_text_index_v0":{"type":"full_text","artifact_name":"fallback"},"chosen":{"type":"full_text","artifact_name":"preferred"}}
    ;
    try std.testing.expectEqualDeep(@as([]const []const u8, &.{"fallback"}), (try selectAlloc(a, multiple, vector)).roots);
    var explicit = vector;
    explicit.primary_text_index_name = "";
    explicit.index_name = "chosen";
    try std.testing.expectEqualDeep(@as([]const []const u8, &.{"fallback"}), (try selectAlloc(a, multiple, explicit)).roots);
    // The filter selected the default. A vector sentinel must not acquire
    // the unrelated named producer. An actual root text read needs both.
    const bound =
        \\{"full_text_index_v0":{"type":"full_text","artifact_name":"fallback","_index_incarnation":3},"chosen":{"type":"full_text","artifact_name":"preferred","_index_incarnation":5}}
    ;
    var normalized = explicit;
    normalized.dense = explicit.query.dense_knn;
    normalized.query = .{ .match_all = {} };
    for ([_]db.SearchRequest{ explicit, normalized }) |shape| {
        const scoped = try selectAlloc(a, bound, shape);
        try std.testing.expectEqualDeep(@as([]const []const u8, &.{"fallback"}), scoped.roots);
        try std.testing.expectEqualDeep(@as([]const db.IndexAliasFence, &.{.{ .name = "full_text_index_v0", .incarnation = 3 }}), scoped.index_fences);
    }
    normalized.full_text = .{ .match = .{ .field = "body", .text = "rank" } };
    const both = try selectAlloc(a, bound, normalized);
    try std.testing.expectEqualDeep(@as([]const []const u8, &.{ "fallback", "preferred" }), both.roots);
    try std.testing.expectEqualDeep(@as([]const db.IndexAliasFence, &.{
        .{ .name = "full_text_index_v0", .incarnation = 3 },
        .{ .name = "chosen", .incarnation = 5 },
    }), both.index_fences);
    const no_default =
        \\{"alternative":{"type":"full_text","artifact_name":"other"},"chosen":{"type":"full_text","artifact_name":"preferred"}}
    ;
    try std.testing.expectEqualDeep(@as([]const []const u8, &.{"preferred"}), (try selectAlloc(a, no_default, explicit)).roots);
    try std.testing.expectEqualDeep(@as([]const []const u8, &.{"brief"}), (try selectAlloc(a, catalog, .{
        .query = .{ .graph = plain },
        .authorization_filter_query_json = predicate,
    })).roots);
    explicit.index_name = "dense";
    explicit.primary_text_index_name = "chosen";
    try std.testing.expectEqualDeep(@as([]const []const u8, &.{"preferred"}), (try selectAlloc(a, multiple, explicit)).roots);
}

test "auth row filter search scopes follow generated fields on grouped matches, ancestors and graph documents" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var declaration = try ctx.parsePublicJson(a,
        \\{"peer":{"document":{"table":"peers","key_from":"/peer"},"fields":["body"]}}
    , "");
    defer declaration.deinit();
    @constCast(&declaration.sources[0]).table_id = "srv:20";
    const stored = try declaration.canonicalJsonAlloc(a);
    const owner: context_host.TableInfo = .{
        .table_id = 10,
        .name = "docs",
        .indexes_json = try std.fmt.allocPrint(a, "{{\"enrichments\":[{{\"name\":\"summary\",\"kind\":\"asset\",\"field\":\"body\",\"context_sources_json\":{f}}}]}}", .{std.json.fmt(stored, .{})}),
    };
    const peer: context_host.TableInfo = .{ .table_id = 20, .name = "peers", .indexes_json = "{}" };
    var ranked = try local.api_query_contract.parsePublicQueryRequest(a, null, "docs",
        \\{"full_text_search":{"match":"example","field":"body"},"hierarchy":{"ancestors":{"source":{"fields":["_embeddings.dense"]}}}}
    );
    defer ranked.deinit(a);
    var traversal = try local.api_query_contract.parsePublicQueryRequest(a, null, "docs",
        \\{"fields":["body"],"graph_queries":{"walk":{"index":"links","traverse":{"start":{"keys":["origin"]},"include_documents":true,"fields":["_artifacts.summary"]}}}}
    );
    defer traversal.deinit(a);
    const manual = try selectAlloc(a,
        \\{"links":{"type":"graph","_index_incarnation":42},"enrichments":[{"name":"summary","kind":"asset","field":"body"}]}
    , traversal.req);
    try std.testing.expectEqualDeep(@as([]const db.IndexAliasFence, &.{.{ .name = "links", .incarnation = 42 }}), manual.index_fences);
    const graph = traversal.req.graph_queries[0].query;
    for ([_]db.SearchRequest{
        .{ .hierarchy_match_fields = &.{"_chunks.body"} },
        ranked.req,
        traversal.req,
        .{ .query = .{ .graph = graph } },
        .{ .graph_retrievers = &.{.{ .name = "walk", .start_set = "text", .query = graph }} },
        .{ .hierarchy_unit_fields = &.{"_artifacts.summary"} },
    }, 0..) |request, i| {
        const selected = try selectAlloc(a, owner.indexes_json, request);
        const scope = try producerScopeAlloc(a, &.{ owner, peer }, owner, selected.roots);
        const expected: []const []const u8 = switch (i) {
            0 => &.{ "body", "summary" },
            1 => &.{ "dense", "summary" },
            else => &.{"summary"},
        };
        try std.testing.expectEqualDeep(expected, scope.owner_artifacts);
        try std.testing.expectEqualDeep(@as([]const []const u8, &.{"peers"}), scope.source_tables);
    }
    var retriever = graph;
    retriever.fields = &.{"_artifacts.retired.statement"};
    var direct = graph;
    direct.fields = &.{"_chunks.legacy"};
    const historical = try selectAlloc(a, "{}", .{
        .fields = &.{"_embeddings.dense"},
        .query = .{ .graph = direct },
        .graph_queries = traversal.req.graph_queries,
        .graph_retrievers = &.{.{ .name = "follow", .start_set = "text", .query = retriever }},
    });
    try std.testing.expectEqualDeep(@as([]const []const u8, &.{ "dense", "legacy", "summary", "retired" }), historical.roots);

    var public_graph = graph;
    public_graph.fields = &.{ "body", "-_artifacts" };
    const ordinary = try selectAlloc(a, owner.indexes_json, .{
        .graph_queries = &.{.{ .name = "walk", .query = public_graph }},
        .hierarchy_match_fields = &.{"text"},
        .hierarchy_source_fields = &.{"-_embeddings"},
        .hierarchy_unit_fields = &.{"page"},
    });
    try std.testing.expectEqual(0, ordinary.roots.len);
}

test "auth row filter search scopes isolate only a pinned named document embedding" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var declaration = try ctx.parsePublicJson(a,
        \\{"peer":{"document":{"table":"inputs","key_from":"/source"},"fields":["body"]}}
    , "");
    defer declaration.deinit();
    @constCast(&declaration.sources[0]).table_id = "srv:20";
    const stored = try declaration.canonicalJsonAlloc(a);
    const catalog = try std.fmt.allocPrint(a,
        \\{{"public_vectors":{{"type":"embeddings","_index_incarnation":7,"sources":[{{"artifact":"public_dense"}}]}},
        \\"semantic":{{"type":"embeddings","_index_incarnation":8,"sources":[{{"artifact":"dense"}}]}},
        \\"enrichments":[{{"name":"public_dense","kind":"asset","field":"body"}},
        \\{{"name":"dense","kind":"asset","field":"body","source_artifact_name":"brief"}},
        \\{{"name":"brief","kind":"asset","field":"body","context_sources_json":{f}}}]}}
    , .{std.json.fmt(stored, .{})});
    const table: context_host.TableInfo = .{ .table_id = 10, .name = "docs", .indexes_json = catalog };
    const peer: context_host.TableInfo = .{ .table_id = 20, .name = "inputs", .indexes_json = "{}" };
    var parsed = try local.api_query_contract.parsePublicQueryRequest(a, null, "docs",
        \\{"embeddings":{"public_vectors":[1.0,0.0,0.0]},"indexes":["public_vectors"],"fields":["body","_embeddings.public_dense"],"limit":5}
    );
    defer parsed.deinit(a);
    const selected = try selectForStatementAlloc(a, catalog, parsed.req, true);
    try t.expect(!selected.all_artifacts);
    try t.expectEqualDeep(@as([]const db.IndexAliasFence, &.{.{ .name = "public_vectors", .incarnation = 7 }}), selected.index_fences);
    const scope = try producerScopeAlloc(a, &.{ table, peer }, table, selected.roots);
    try t.expectEqualDeep(@as([]const []const u8, &.{"public_dense"}), scope.owner_artifacts);
    try t.expectEqual(0, scope.source_tables.len);
    const audience: db.RecordedContextAudience = .{ .artifacts = scope.owner_artifacts, .allowed_source_ids = &.{} };
    try requireProjectionAudience(parsed.req.fields, audience);
    try t.expectError(error.Forbidden, requireProjectionAudience(parsed.req.fields, .{ .artifacts = &.{"dense"}, .allowed_source_ids = &.{} }));
    var stale = parsed.req;
    stale.index_alias_fences = &.{.{ .name = "public_vectors", .incarnation = 6 }};
    try t.expectError(error.CatalogGenerationChanged, selectForStatementAlloc(a, catalog, stale, true));

    // Recompute lineage from the catalog even for a cold reader. Selecting
    // the protected posting still requires the original upstream grant.
    var private = try local.api_query_contract.parsePublicQueryRequest(a, null, "docs",
        \\{"embeddings":{"semantic":[1.0,0.0,0.0]},"indexes":["semantic"],"fields":["body","_embeddings.dense"],"limit":5}
    );
    defer private.deinit(a);
    const protected = try selectForStatementAlloc(a, catalog, private.req, true);
    try t.expectEqualDeep(@as([]const []const u8, &.{"dense"}), protected.roots);
    try t.expectError(error.ContextSourceTableUnavailable, producerScopeAlloc(a, &.{table}, table, protected.roots));
    const required = try producerScopeAlloc(a, &.{ table, peer }, table, protected.roots);
    try t.expectEqualDeep(@as([]const []const u8, &.{ "brief", "dense" }), required.owner_artifacts);
    try t.expectEqualDeep(@as([]const []const u8, &.{"inputs"}), required.source_tables);
    for ([_][]const []const u8{
        &.{"_embeddings.dense"},
        &.{ "_embeddings.public_dense", "_embeddings.dense" },
        &.{ "_embeddings.public_dense", "*" },
        &.{"_embeddings.*"},
    }) |fields| {
        var widened = parsed.req;
        widened.fields = fields;
        try t.expectError(error.Forbidden, requireProjectionAudience(fields, audience));
        const expanded = try selectForStatementAlloc(a, catalog, widened, true);
        try t.expectError(error.ContextSourceTableUnavailable, producerScopeAlloc(a, &.{table}, table, expanded.roots));
    }
    const legacy = try selectAlloc(a, catalog, parsed.req);
    try t.expectError(error.ContextSourceTableUnavailable, producerScopeAlloc(a, &.{table}, table, legacy.roots));
}

test "auth row filter search scopes cover snippets and retained named projections" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var ranked = try local.api_query_contract.parsePublicQueryRequest(a, null, "docs",
        \\{"full_text_search":{"match":"example","field":"body"},"fields":["body"],"highlight":{"fields":["_artifacts.brief.statement"]}}
    );
    defer ranked.deinit(a);
    const catalog =
        \\{"enrichments":[{"name":"summary","kind":"asset","field":"body"}]}
    ;
    const selected = try selectAlloc(a, catalog, ranked.req);
    try std.testing.expectEqualDeep(@as([]const []const u8, &.{ "brief", "summary" }), selected.roots);
    const ordinary = try selectAlloc(a, catalog, .{ .fields = &.{"body"}, .highlight = .{ .fields = &.{"body"} } });
    try std.testing.expectEqual(0, ordinary.roots.len);

    // Removing declarations must not bypass the recorded producer audience.
    for ([_][]const u8{ "", "{}" }) |empty| {
        const historical = try selectAlloc(a, empty, .{
            .fields = &.{ "_artifacts.brief", "-_chunks.private" },
            .highlight = ranked.req.highlight,
            .hierarchy_source_fields = &.{"_chunks.body.text"},
            .hierarchy_match_fields = &.{"_embeddings.dense"},
            .hierarchy_unit_fields = &.{"_artifacts.*"},
        });
        try std.testing.expectEqualDeep(@as([]const []const u8, &.{ "brief", "body", "dense" }), historical.roots);
    }
}

test "auth row filter search scopes include hidden reranker inputs and grouped parent fallback" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var ranked = try local.api_query_contract.parsePublicQueryRequest(a, null, "docs",
        \\{"full_text_search":{"match":"example","field":"body"},"fields":["body"],"reranker":{"provider":"antfly","field":"_artifacts.brief.statement"}}
    );
    defer ranked.deinit(a);
    const catalog =
        \\{"enrichments":[{"name":"summary","kind":"asset","field":"body"}]}
    ;
    const selected = try selectAlloc(a, catalog, ranked.req);
    try std.testing.expectEqualDeep(@as([]const []const u8, &.{ "brief", "summary" }), selected.roots);

    var grouped = ranked.req;
    grouped.hierarchy_grouped_matches = true;
    grouped.hierarchy_match_fields = &.{"text"};
    // The source field remains an input even if the chunk projection is
    // ordinary and the producer has disappeared from the current catalog.
    for ([_][]const u8{ "", "{}" }) |empty| {
        grouped.reranker.?.field = "_embeddings.dense";
        const named = try selectAlloc(a, empty, grouped);
        try std.testing.expectEqualDeep(@as([]const []const u8, &.{"dense"}), named.roots);
        try std.testing.expect(!named.all_artifacts);
        grouped.reranker.?.field = "_chunks.*";
        try std.testing.expect((try selectAlloc(a, empty, grouped)).all_artifacts);
    }

    grouped.reranker.?.field = "body";
    try std.testing.expectEqual(0, (try selectAlloc(a, catalog, grouped)).roots.len);
    grouped.reranker.?.field = "_artifacts.unused";
    grouped.reranker.?.template = "{{body}}";
    try std.testing.expectEqual(0, (try selectAlloc(a, catalog, grouped)).roots.len);
    grouped.hierarchy_match_fields = &.{"_chunks.excerpt"};
    const explicit = try selectAlloc(a, "", grouped);
    try std.testing.expectEqualDeep(@as([]const []const u8, &.{"excerpt"}), explicit.roots);
}

test "auth row filter search scopes bind the combined grouped reranker projection" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var ranked = try local.api_query_contract.parsePublicQueryRequest(a, null, "docs",
        \\{"full_text_search":{"match":"example","field":"body"},"fields":["body"],"reranker":{"provider":"antfly","field":"_artifacts.brief.statement"}}
    );
    defer ranked.deinit(a);
    const named: db.RecordedContextAudience = .{ .artifacts = &.{"brief"}, .allowed_source_ids = &.{} };
    const id: [64]u8 = @splat('a');
    for ([_][]const u8{ "_artifacts.brief.statement", "_embeddings.brief", "_chunks.brief.text" }) |field| {
        var request = ranked.req;
        request.reranker.?.field = field;
        request.fields = &.{"*"};
        const ordinary = try selectAlloc(a, "{}", request);
        try t.expect(!ordinary.all_artifacts);
        try t.expectEqualDeep(named.artifacts, ordinary.roots);

        request.hierarchy_grouped_matches = true;
        const parent = (try groupedParentProjection(a, &request)).?;
        try t.expectEqualDeep(@as([]const []const u8, &.{ "*", field }), parent.fields);
        try t.expectError(error.Forbidden, requireProjectionAudience(parent.fields, named));
        try t.expect((try selectAlloc(a, "{}", request)).all_artifacts);

        // With no current declarations the wildcard's named sibling still
        // requires historical evidence. Keep unrelated siblings out of scope.
        request.fields = &.{"*.historical.text"};
        const siblings = try selectAlloc(a, "{}", request);
        try t.expect(!siblings.all_artifacts);
        try t.expectEqualDeep(@as([]const []const u8, &.{ "brief", "historical" }), siblings.roots);
        try requireProjectionAudience((try groupedParentProjection(a, &request)).?.fields, .{ .artifacts = siblings.roots, .allowed_source_ids = &.{} });

        request.hierarchy_omit_implicit_source_ancestor_document = true;
        request.fields = &.{"*.historical.1"};
        try t.expect((try selectAlloc(a, "{}", request)).all_artifacts);
        request.fields = &.{"chapters.1.title"};
        const positional = try selectAlloc(a, "{}", request);
        try t.expect(!positional.all_artifacts);
        try t.expectEqualDeep(named.artifacts, positional.roots);

        request.fields = &.{"*"};
        request.native_query_cut = .{
            .id = &id,
            .table_id = 7,
            .expires_ms = 1000,
            .cover = &.{.{ .group_id = 10, .namespace = .{ .table_id = 7, .shard_id = 10, .range_id = 11 }, .start_key = "" }},
        };
        try t.expect(try groupedParentProjection(a, &request) == null);
        const retained = try selectAlloc(a, "{}", request);
        try t.expect(!retained.all_artifacts);
        try t.expectEqualDeep(named.artifacts, retained.roots);
    }
}

test "auth row filter search scopes pin member hint indexes and keep historical producers" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const catalog =
        \\{"ft":{"type":"full_text","_index_incarnation":10,"sources":[{"artifact":"chunks","field":"text"}]}}
    ;
    var request: db.SearchRequest = .{ .hierarchy_children = .{
        .artifact_name = "chunks",
        .parent_id = "parent",
        .literal_hint = .{ .index = "ft", .field = "text", .contains = "abc" },
    } };
    const selected = try selectAlloc(a, catalog, request);
    try std.testing.expectEqualDeep(@as([]const []const u8, &.{"chunks"}), selected.roots);
    try std.testing.expectEqualDeep(@as([]const db.IndexAliasFence, &.{.{ .name = "ft", .incarnation = 10 }}), selected.index_fences);
    request.index_alias_fences = &.{.{ .name = "ft", .incarnation = 9 }};
    try std.testing.expectError(error.CatalogGenerationChanged, selectAlloc(a, catalog, request));
    request.index_alias_fences = &.{};
    request.hierarchy_children.?.literal_hint = null;
    for ([_][]const u8{ "", "{}" }) |empty| {
        const historical = try selectAlloc(a, empty, request);
        try std.testing.expectEqualDeep(@as([]const []const u8, &.{"chunks"}), historical.roots);
    }
}

test "auth row filter search scopes isolate ordered units by their bound producer" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const catalog =
        \\{"enrichments":[{"name":"old_units","kind":"asset","field":"legacy"},{"name":"new_units","kind":"asset","field":"body"}]}
    ;
    var request: db.SearchRequest = .{ .hierarchy_children = .{ .parent_id = "parent", .unit_artifact_name = "new_units" } };
    for ([_][]const u8{ catalog, "{}", "" }) |indexes_json| {
        const selected = try selectAlloc(a, indexes_json, request);
        try std.testing.expect(!selected.all_artifacts);
        try std.testing.expectEqualDeep(@as([]const []const u8, &.{"new_units"}), selected.roots);
    }
    request.hierarchy_children.?.unit_artifact_name = null;
    const all = try selectAlloc(a, catalog, request);
    try std.testing.expect(all.all_artifacts);
    try std.testing.expectEqual(@as(usize, 2), all.roots.len);
}

test "auth row filter search scopes retain separate visual companion producers" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var request: db.SearchRequest = .{
        .hierarchy_children = .{ .parent_id = "parent", .unit_artifact_name = "pages" },
        .fields = &.{ "text", "visuals:pictures" },
    };
    for ([_][]const u8{ "{}", "" }) |catalog| {
        const selected = try selectAlloc(a, catalog, request);
        try std.testing.expect(!selected.all_artifacts);
        try std.testing.expectEqualDeep(@as([]const []const u8, &.{ "pages", "pictures" }), selected.roots);
    }
    request.fields = &.{"visuals:pages"};
    try std.testing.expectError(error.InvalidQueryRequest, selectAlloc(a, "{}", request));
    request.fields = &.{ "visuals:pictures", "visuals:other" };
    try std.testing.expectError(error.InvalidQueryRequest, selectAlloc(a, "{}", request));
}

test "auth row filter wildcard reads cover historical producers without declarations" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_][]const u8{ "_artifacts", "_chunks.*", "_embeddings", "_artifacts.*.text" }) |field| {
        const selection = try selectAlloc(a, "{}", .{ .fields = &.{field} });
        try std.testing.expect(selection.all_artifacts);
        try std.testing.expectEqual(0, selection.roots.len);
    }
    const named = try selectAlloc(a, "", .{ .fields = &.{ "-_chunks", "_artifacts.summary.*" } });
    try std.testing.expect(!named.all_artifacts);
    try std.testing.expectEqualStrings("summary", named.roots[0]);
}

test "auth row filter search scopes include sibling wildcards over loaded generated documents" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const named: db.RecordedContextAudience = .{ .artifacts = &.{"summary"}, .allowed_source_ids = &.{} };
    const all: db.RecordedContextAudience = .{ .all_artifacts = true, .artifacts = &.{}, .allowed_source_ids = &.{} };
    for ([_][]const u8{ "_artifacts.summary", "_chunks.summary.text", "_embeddings.summary" }) |field| {
        for ([_][]const []const u8{ &.{ "*", field }, &.{ field, "*.*" }, &.{ field, ".*." } }) |fields| {
            const selected = try selectAlloc(a, "{}", .{ .fields = fields });
            try std.testing.expect(selected.all_artifacts);
            try std.testing.expectError(error.Forbidden, requireProjectionAudience(fields, named));
            try requireProjectionAudience(fields, all);
        }
        const siblings: []const []const u8 = &.{ field, "*.historical.text" };
        const selected = try selectAlloc(a, "", .{ .fields = siblings });
        try std.testing.expect(!selected.all_artifacts);
        try std.testing.expectEqualDeep(@as([]const []const u8, &.{ "summary", "historical" }), selected.roots);
        try std.testing.expectError(error.Forbidden, requireProjectionAudience(siblings, named));
        try requireProjectionAudience(&.{ field, "-*", "body.*" }, named);
    }
    try std.testing.expectError(error.Forbidden, requireProjectionAudience(&.{ "_artifacts.summary", "._artifacts..historical" }, named));
    const plain = try selectAlloc(a, "{}", .{ .fields = &.{"*"}, .hierarchy_source_fields = &.{"_chunks.summary"} });
    try std.testing.expect(!plain.all_artifacts);
    try std.testing.expectEqualDeep(named.artifacts, plain.roots);
}

test "auth row filter search scopes pin ranked lists and manual graph generations together" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const graph = db.NamedGraphQuery{
        .name = "walk",
        .query = .{ .query_type = .traverse, .index_name = "links", .start_nodes = .{ .result_ref = .{ .ref = "$query_results", .limit = 1 } } },
    };
    const catalogs = [_][]const u8{
        \\{"links":{"type":"graph","_index_incarnation":41},"text":{"type":"full_text","_index_incarnation":42,"sources":[{"artifact":"brief"}]}}
        ,
        \\{"text":{"type":"full_text","_index_incarnation":42,"sources":[{"artifact":"brief"}]},"links":{"type":"graph","_index_incarnation":41}}
        ,
        \\{"text":{"type":"full_text","_index_incarnation":42},"links":{"type":"graph","_index_incarnation":41,"source":{"artifact":"brief"}}}
        ,
    };
    for (catalogs) |catalog| {
        var request = db.SearchRequest{
            .graph_queries = &.{graph},
            .full_text_queries = &.{.{ .name = "base", .index_name = "text", .query = .{ .match_all = {} } }},
        };
        const selected = try selectAlloc(a, catalog, request);
        try std.testing.expectEqualDeep(@as([]const []const u8, &.{"brief"}), selected.roots);
        try std.testing.expectEqual(2, selected.index_fences.len);
        request.index_alias_fences = selected.index_fences;
        request.recorded_context_audience = .{ .artifacts = selected.roots, .allowed_source_ids = &.{"srv:20"} };
        try @import("distributed_graph.zig").requireArtifactTraversal(a, request);
        request.graph_queries = &.{};
        request.graph_retrievers = &.{.{ .name = "walk", .start_set = "base", .query = graph.query }};
        request.index_alias_fences = &.{.{ .name = "text", .incarnation = 42 }};
        const retriever = try selectAlloc(a, catalog, request);
        try std.testing.expectEqualDeep(@as([]const db.IndexAliasFence, &.{.{ .name = "links", .incarnation = 41 }}), retriever.index_fences);
        request.index_alias_fences = &.{.{ .name = "links", .incarnation = 40 }};
        try std.testing.expectError(error.CatalogGenerationChanged, selectAlloc(a, catalog, request));
    }
    const public = try selectAlloc(a,
        \\{"links":{"type":"graph","_index_incarnation":41}}
    , .{ .graph_queries = &.{graph} });
    try std.testing.expectEqual(0, public.index_fences.len);
}

test "auth row filter search scopes pin mixed retrieval and membership without traversal" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const catalog =
        \\{"links":{"type":"graph","_index_incarnation":41},"text":{"type":"full_text","_index_incarnation":42},"vectors":{"type":"embeddings","_index_incarnation":43,"sources":[{"artifact":"dense"}]},"unused":{"type":"embeddings","_index_incarnation":44}}
    ;
    var request: db.SearchRequest = .{
        .full_text_queries = &.{.{ .name = "base", .index_name = "text", .query = .{ .match_all = {} } }},
        .dense_queries = &.{.{ .name = "rerank", .index_name = "vectors", .query = .{ .vector = &.{ 1, 0 } } }},
        .filter_query_json =
        \\{"reachable":{"index":"links","start":{"keys":["origin"]}}}
        ,
    };
    const selected = try selectAlloc(a, catalog, request);
    try std.testing.expectEqualDeep(@as([]const []const u8, &.{"dense"}), selected.roots);
    try std.testing.expectEqualDeep(@as([]const db.IndexAliasFence, &.{
        .{ .name = "links", .incarnation = 41 },
        .{ .name = "text", .incarnation = 42 },
        .{ .name = "vectors", .incarnation = 43 },
    }), selected.index_fences);

    // A conflicting alias binding must abort before any shard is queried.
    for ([_][]const u8{ "links", "text" }) |name| {
        request.index_alias_fences = &.{.{ .name = name, .incarnation = 40 }};
        try std.testing.expectError(error.CatalogGenerationChanged, selectAlloc(a, catalog, request));
    }
    request.index_alias_fences = selected.index_fences;
    try std.testing.expectEqual(0, (try selectAlloc(a, catalog, request)).index_fences.len);
    request.index_alias_fences = &.{};
    request.dense_queries = &.{};
    try std.testing.expectEqual(0, (try selectAlloc(a, catalog, request)).index_fences.len);

    // A snippet alone also brings a producer into a public ranked query.
    request.highlight = .{ .fields = &.{"_artifacts.brief.statement"} };
    const snippet = try selectAlloc(a, catalog, request);
    try std.testing.expectEqualDeep(@as([]const []const u8, &.{"brief"}), snippet.roots);
    try std.testing.expectEqualDeep(selected.index_fences[0..2], snippet.index_fences);
}
