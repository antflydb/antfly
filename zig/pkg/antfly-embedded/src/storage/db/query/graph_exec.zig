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
const Allocator = std.mem.Allocator;
const types = @import("../types.zig");
const graph_mod = @import("../../../graph/graph.zig");
const graph_query_mod = @import("../../../graph/query.zig");
const graph_pattern_mod = @import("../../../graph/pattern.zig");
const graph_node_identity = @import("../../../graph/node_identity.zig");
const graph_distinct_budget_diagnostic = @import("../../../graph/distinct_budget_diagnostic.zig");
const graph_work_budget_diagnostic = @import("../../../graph/work_budget_diagnostic.zig");
const graph_path_weight_diagnostic = @import("../../../graph/path_weight_diagnostic.zig");
const paths_mod = @import("../../../graph/paths.zig");
const fusion_mod = @import("../../../search/fusion.zig");
const geo_mod = @import("../../../search/geo.zig");
const levenshtein_mod = @import("../../../search/levenshtein.zig");
const pattern_filter_contract = @import("../../../search/pattern_filter_contract.zig");
const regex_mod = @import("../../../search/regex.zig");
const wildcard_mod = @import("../../../search/wildcard.zig");
const rfc3339 = @import("../../../common/rfc3339.zig");
const owned_json = @import("../../../common/owned_json.zig");
const doc_set = @import("../doc_set.zig");
const member_identity = @import("member_identity.zig");
const pathfact_mod = @import("../algebraic/pathfact.zig");
const relational_row_codec = @import("../algebraic/relational_row_codec.zig");
const JsonView = @import("json_view.zig").View;
const runtime_schema = @import("../../schema.zig");

const graph_document_hydration_batch_size: usize = 4096;

pub const NamedResultSet = struct {
    name: []const u8,
    hits: []const types.SearchHit,
    /// A captured pre-rerank list whose hit bodies have already been released.
    member_ids: ?[]const []const u8 = null,
    total_hits: u32,
    total_hits_relation: types.TotalHitsRelation = .exact,
    resolved_doc_set: ?*const doc_set.ResolvedDocSet = null,
    resolved_doc_set_complete: bool = false,
    graph_result: ?*const types.GraphSearchResult = null,
};

pub const GraphQueryExecutor = struct {
    ctx: ?*anyopaque,
    func: *const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        req: types.SearchRequest,
        named: *const types.NamedGraphQuery,
        named_sets: []const NamedResultSet,
        budgets: RequestGraphBudgets,
    ) anyerror!types.GraphSearchResult,
    resolve_hits_to_doc_set: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        req: types.SearchRequest,
        hits: []const types.SearchHit,
    ) anyerror!doc_set.ResolvedDocSet = null,
    resolve_nodes_to_doc_set: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        req: types.SearchRequest,
        nodes: []const graph_query_mod.GraphResultNode,
    ) anyerror!doc_set.ResolvedDocSet = null,
};

/// Graph expansion and exact-distinct state are resources of the enclosing
/// request. Every local execution path receives the same pair so named
/// operations and K-path spur searches cannot multiply documented limits.
pub const RequestGraphBudgets = struct {
    work: *graph_pattern_mod.WorkBudget,
    distinct: *graph_pattern_mod.DistinctBudget,
};

pub const PatternQueryExecutor = struct {
    ctx: ?*anyopaque,
    graph_ctx: ?*anyopaque = null,
    predicate_aware: bool = false,
    /// Caller-derived local execution scope (owning table name, snapshot
    /// completeness); rides the vtable because the storage layer knows
    /// neither its table's name nor its group count.
    scope: graph_query_mod.ExecutionScope = .{},
    match_pattern: *const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        named: *const types.NamedGraphQuery,
        start_key_refs: []const []const u8,
        target_nodes: []const graph_node_identity.Ref,
        budgets: RequestGraphBudgets,
        scope: graph_query_mod.ExecutionScope,
    ) anyerror![]graph_pattern_mod.PatternMatch,
    match_conjunctive: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        named: *const types.NamedGraphQuery,
        start_key_refs: []const []const u8,
        budgets: RequestGraphBudgets,
        scope: graph_query_mod.ExecutionScope,
    ) anyerror![]graph_pattern_mod.PatternMatch = null,
    /// Lists every visible document for a `.all` anchor relation.
    enumerate_visible_doc_ids: ?VisibleDocIdEnumerator = null,
    aggregate_conjunctive: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        named: *const types.NamedGraphQuery,
        start_key_refs: []const []const u8,
        budgets: RequestGraphBudgets,
        scope: graph_query_mod.ExecutionScope,
    ) anyerror![]types.GraphAggregateResult = null,
    load_projected_document: *const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        query: graph_query_mod.GraphQuery,
        key: []const u8,
    ) anyerror!?[]u8,
    load_projected_documents: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        query: graph_query_mod.GraphQuery,
        keys: []const []const u8,
    ) anyerror![]?[]u8 = null,
    resolve_doc_set_doc_ids: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        set: *const doc_set.ResolvedDocSet,
        generation: ?u64,
    ) anyerror!?[][]u8 = null,
    lookup_doc_ordinal: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        doc_id: []const u8,
        generation: ?u64,
    ) anyerror!?doc_set.DocOrdinal = null,
    filter_keys: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        req: types.SearchRequest,
        keys: []const []const u8,
    ) anyerror![]bool = null,
};

pub const NonPatternQueryExecutor = struct {
    ctx: ?*anyopaque,
    graph_ctx: ?*anyopaque = null,
    predicate_aware: bool = false,
    /// Caller-derived local execution scope (owning table name, snapshot
    /// completeness); rides the vtable because the storage layer knows
    /// neither its table's name nor its group count.
    scope: graph_query_mod.ExecutionScope = .{},
    find_shortest_path: *const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        named: *const types.NamedGraphQuery,
        source: []const u8,
        target: []const u8,
        work_budget: *graph_pattern_mod.WorkBudget,
        scope: graph_query_mod.ExecutionScope,
    ) anyerror!?types.GraphPath,
    find_k_shortest_paths: *const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        named: *const types.NamedGraphQuery,
        source: []const u8,
        target: []const u8,
        work_budget: *graph_pattern_mod.WorkBudget,
        scope: graph_query_mod.ExecutionScope,
    ) anyerror![]types.GraphPath,
    execute_graph_query: *const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        named: *const types.NamedGraphQuery,
        start_key_refs: []const []const u8,
        target_keys: [][]u8,
        work_budget: *graph_pattern_mod.WorkBudget,
        scope: graph_query_mod.ExecutionScope,
    ) anyerror!graph_query_mod.GraphQueryResult,
    load_projected_document: *const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        req: types.SearchRequest,
        key: []const u8,
    ) anyerror!?[]u8,
    load_projected_documents: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        req: types.SearchRequest,
        keys: []const []const u8,
    ) anyerror![]?[]u8 = null,
    resolve_doc_set_doc_ids: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        set: *const doc_set.ResolvedDocSet,
        generation: ?u64,
    ) anyerror!?[][]u8 = null,
    lookup_doc_ordinal: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        doc_id: []const u8,
        generation: ?u64,
    ) anyerror!?doc_set.DocOrdinal = null,
    filter_keys: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        req: types.SearchRequest,
        keys: []const []const u8,
    ) anyerror![]bool = null,
};

pub const FusedResultExecutor = struct {
    ctx: ?*anyopaque,
    load_projected_document: *const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        req: types.SearchRequest,
        key: []const u8,
    ) anyerror!?[]u8,
    load_projected_documents: ?*const fn (?*anyopaque, Allocator, types.SearchRequest, []const []const u8) anyerror![]?[]u8 = null,
};

pub const DocSetDocIdResolver = struct {
    ctx: ?*anyopaque = null,
    func: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        set: *const doc_set.ResolvedDocSet,
        generation: ?u64,
    ) anyerror!?[][]u8 = null,
    identity_read_generation: ?u64 = null,
    allow_qualified_identities: bool = false,
    /// Enumerates a complete `.all` relation (a MATCH over the whole table),
    /// bounded by the request's remaining anchor allowance.
    enumerate_visible: ?VisibleDocIdEnumerator = null,
    request: ?*const types.SearchRequest = null,
    budget: ?*graph_pattern_mod.WorkBudget = null,
};

pub const VisibleDocIdEnumerator = *const fn (
    ctx: ?*anyopaque,
    alloc: Allocator,
    req: *const types.SearchRequest,
    budget: *graph_pattern_mod.WorkBudget,
) anyerror![][]u8;

pub const SearchGraphExecutor = struct {
    ctx: ?*anyopaque,
    graph_ctx: ?*anyopaque = null,
    predicate_aware: bool = false,
    /// Caller-derived local execution scope (owning table name, snapshot
    /// completeness); rides the vtable because the storage layer knows
    /// neither its table's name nor its group count.
    scope: graph_query_mod.ExecutionScope = .{},
    execute_graph_query: *const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        graph_query: graph_query_mod.GraphQuery,
        start_key_refs: []const []const u8,
        target_keys: [][]u8,
        scope: graph_query_mod.ExecutionScope,
    ) anyerror!graph_query_mod.GraphQueryResult,
    load_projected_document: *const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        req: types.SearchRequest,
        key: []const u8,
    ) anyerror!?[]u8,
    load_projected_documents: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        req: types.SearchRequest,
        keys: []const []const u8,
    ) anyerror![]?[]u8 = null,
    resolve_doc_set_doc_ids: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        set: *const doc_set.ResolvedDocSet,
        generation: ?u64,
    ) anyerror!?[][]u8 = null,
    lookup_doc_ordinal: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        doc_id: []const u8,
        generation: ?u64,
    ) anyerror!?doc_set.DocOrdinal = null,
    filter_keys: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        req: types.SearchRequest,
        keys: []const []const u8,
    ) anyerror![]bool = null,
};

pub fn sortGraphQueriesByDependencies(alloc: Allocator, queries: []const types.NamedGraphQuery) ![]usize {
    return try graph_query_mod.executionOrderAlloc(alloc, queries);
}

test "graph query dependency sorting enforces request-wide operation bounds" {
    const item = types.NamedGraphQuery{
        .name = "query",
        .query = .{
            .query_type = .neighbors,
            .index_name = "graph",
            .start_nodes = .{ .keys = &.{"doc:a"} },
        },
    };
    const too_many = @as([graph_query_mod.max_named_queries + 1]types.NamedGraphQuery, @splat(item));
    try std.testing.expectError(
        error.InvalidQueryRequest,
        sortGraphQueriesByDependencies(std.testing.allocator, &too_many),
    );

    var complete_match = item;
    complete_match.query.query_type = .pattern;
    complete_match.query.match_pattern = .{
        .nodes = &.{.{ .alias = "anchor" }},
        .edges = &.{},
    };
    const too_many_complete_matches = @as(
        [graph_query_mod.max_match_queries_per_request + 1]types.NamedGraphQuery,
        @splat(complete_match),
    );
    try std.testing.expectError(
        error.GraphMatchOperationLimitExceeded,
        sortGraphQueriesByDependencies(std.testing.allocator, &too_many_complete_matches),
    );

    // Dependency sorting operates on the admitted IR and is deliberately
    // dialect-neutral. The legacy adapter preserves opaque v0.2 map keys;
    // canonical public parsers enforce GraphIdentifier syntax before here.
    var legacy_name = item;
    legacy_name.name = "$legacy";
    const legacy_sorted = try sortGraphQueriesByDependencies(std.testing.allocator, &.{legacy_name});
    defer std.testing.allocator.free(legacy_sorted);
    try std.testing.expectEqualSlices(usize, &.{0}, legacy_sorted);

    var empty_name = item;
    empty_name.name = "";
    const empty_sorted = try sortGraphQueriesByDependencies(std.testing.allocator, &.{empty_name});
    defer std.testing.allocator.free(empty_sorted);
    try std.testing.expectEqualSlices(usize, &.{0}, empty_sorted);

    const too_long_name = @as([graph_query_mod.max_query_name_codepoints + 1]u8, @splat('q'));
    var overlong = item;
    overlong.name = &too_long_name;
    const overlong_sorted = try sortGraphQueriesByDependencies(std.testing.allocator, &.{overlong});
    defer std.testing.allocator.free(overlong_sorted);
    try std.testing.expectEqualSlices(usize, &.{0}, overlong_sorted);
}

test "graph query dependency sorting accepts path result endpoints" {
    const alloc = std.testing.allocator;
    for ([_]graph_query_mod.QueryType{ .shortest_path, .k_shortest_paths }) |query_type| {
        const queries = [_]types.NamedGraphQuery{
            .{
                .name = "dependent",
                .query = .{
                    .query_type = .traverse,
                    .index_name = "graph",
                    .start_nodes = .{ .result_ref = .{ .ref = "$graph_results.path" } },
                },
            },
            .{
                .name = "path",
                .query = .{
                    .query_type = query_type,
                    .index_name = "graph",
                    .start_nodes = .{ .keys = &.{"doc:start"} },
                    .target_nodes = .{ .keys = &.{"doc:end"} },
                    .k = 1,
                },
            },
        };
        const sorted = try sortGraphQueriesByDependencies(alloc, &queries);
        defer alloc.free(sorted);
        try std.testing.expectEqualSlices(usize, &.{ 1, 0 }, sorted);
    }
}

pub fn executeGraphQueries(
    alloc: Allocator,
    req: types.SearchRequest,
    graph_queries: []const types.NamedGraphQuery,
    base_hits: []const types.SearchHit,
    base_total_hits: u32,
    executor: GraphQueryExecutor,
) ![]types.GraphSearchResult {
    var base_resolved_doc_set: ?doc_set.ResolvedDocSet = null;
    defer if (base_resolved_doc_set) |*set| set.deinit(alloc);
    var base_resolved_doc_set_ref: ?*const doc_set.ResolvedDocSet = null;
    const match_all_anchor = req.query == .match_all and (req.full_text == null or req.full_text.? == .match_all) and
        req.dense == null and req.sparse == null and graphQueriesNeedAllDocuments(graph_queries);
    if (match_all_anchor) {
        base_resolved_doc_set = .all;
        base_resolved_doc_set_ref = &base_resolved_doc_set.?;
    } else if (graphQueriesNeedBaseResolvedDocSet(graph_queries)) if (executor.resolve_hits_to_doc_set) |resolve| {
        base_resolved_doc_set = try resolve(executor.ctx, alloc, req, base_hits);
        if (base_resolved_doc_set) |*set| base_resolved_doc_set_ref = set;
    };
    const handoff_total_hits = baseGraphHandoffTotalHits(req, base_hits, base_total_hits);
    const base_resolved_doc_set_complete = match_all_anchor or @as(u64, handoff_total_hits) <= base_hits.len;
    const named_sets = [_]NamedResultSet{.{
        .name = "$query_results",
        .hits = base_hits,
        .total_hits = handoff_total_hits,
        .resolved_doc_set = base_resolved_doc_set_ref,
        .resolved_doc_set_complete = base_resolved_doc_set_complete,
    }};
    return try executeGraphQueriesWithSets(alloc, req, graph_queries, &named_sets, executor);
}

fn graphQueriesNeedAllDocuments(graph_queries: []const types.NamedGraphQuery) bool {
    for (graph_queries) |query| if (query.query.match_pattern != null) return true;
    return false;
}

fn baseGraphHandoffTotalHits(req: types.SearchRequest, base_hits: []const types.SearchHit, base_total_hits: u32) u32 {
    var total = @max(base_total_hits, @as(u32, @intCast(base_hits.len)));
    if (req.limit > 0 and base_hits.len >= req.limit) {
        total = @max(total, @as(u32, @intCast(@min(base_hits.len + 1, @as(usize, std.math.maxInt(u32))))));
    }
    return total;
}

fn graphQueriesNeedBaseResolvedDocSet(graph_queries: []const types.NamedGraphQuery) bool {
    for (graph_queries) |query| {
        if (selectorNeedsBaseResolvedDocSet(query.query.start_nodes)) return true;
        if (query.query.target_nodes) |target_nodes| {
            if (selectorNeedsBaseResolvedDocSet(target_nodes)) return true;
        }
    }
    return false;
}

fn selectorNeedsBaseResolvedDocSet(selector: graph_query_mod.NodeSelector) bool {
    return switch (selector) {
        .keys => false,
        .identities => false,
        .result_ref => |result_ref| result_ref.limit == 0 and isBaseResultRef(result_ref.ref),
    };
}

fn isBaseResultRef(ref: []const u8) bool {
    return std.mem.eql(u8, ref, "$query_results");
}

pub fn executeGraphQueriesWithSets(
    alloc: Allocator,
    req: types.SearchRequest,
    graph_queries: []const types.NamedGraphQuery,
    named_sets: []const NamedResultSet,
    executor: GraphQueryExecutor,
) ![]types.GraphSearchResult {
    const sorted_query_indexes = try sortGraphQueriesByDependencies(alloc, graph_queries);
    defer alloc.free(sorted_query_indexes);

    var available_sets = std.ArrayListUnmanaged(NamedResultSet).empty;
    defer available_sets.deinit(alloc);
    try available_sets.appendSlice(alloc, named_sets);

    const resolved_sets = try alloc.alloc(?doc_set.ResolvedDocSet, graph_queries.len);
    defer {
        for (resolved_sets) |*maybe_set| {
            if (maybe_set.*) |*set| set.deinit(alloc);
        }
        if (resolved_sets.len > 0) alloc.free(resolved_sets);
    }
    @memset(resolved_sets, null);

    try req.graph_execution_limits.validate();
    var request_work_budget = graph_pattern_mod.WorkBudget.initWithLimits(req.graph_execution_limits);
    var request_distinct_budget = graph_pattern_mod.DistinctBudget.init(
        req.graph_execution_limits.max_distinct_identities,
        req.graph_execution_limits.max_distinct_state_bytes,
    );
    const request_budgets = RequestGraphBudgets{
        .work = &request_work_budget,
        .distinct = &request_distinct_budget,
    };

    var results = try alloc.alloc(types.GraphSearchResult, graph_queries.len);
    var initialized: usize = 0;
    errdefer {
        for (results[0..initialized]) |*result| result.deinit(alloc);
        alloc.free(results);
    }

    var dependency_arena = std.heap.ArenaAllocator.init(alloc);
    defer dependency_arena.deinit();
    const dependency_results = try dependency_arena.allocator().alloc(types.GraphSearchResult, graph_queries.len);
    for (sorted_query_indexes, 0..) |query_index, i| {
        results[i] = executor.func(
            executor.ctx,
            alloc,
            req,
            &graph_queries[query_index],
            available_sets.items,
            request_budgets,
        ) catch |err| {
            if (graph_path_weight_diagnostic.isDomainError(err)) {
                graph_path_weight_diagnostic.record(graph_queries[query_index].name, graph_queries[query_index].query, err);
            }
            if (err == error.GraphWorkBudgetExceeded) {
                if (request_work_budget.exhaustion()) |exhaustion| {
                    graph_work_budget_diagnostic.record(
                        graph_queries[query_index].name,
                        graph_queries[query_index].query,
                        exhaustion,
                    );
                }
            }
            if (err == error.GraphDistinctBudgetExceeded) {
                graph_distinct_budget_diagnostic.recordBudget(
                    graph_queries[query_index].name,
                    &request_distinct_budget,
                );
            }
            return err;
        };
        initialized += 1;
        dependency_results[i] = try results[i].dependencyView(dependency_arena.allocator(), graph_queries[query_index].query.evaluation_output_limit, req.graph_owning_table);
        const dependency = &dependency_results[i];
        var resolved_doc_set: ?*const doc_set.ResolvedDocSet = null;
        var resolved_doc_set_complete = false;
        // A source-table doc set cannot represent a qualified graph identity.
        // Canonical dependencies resolve directly from the typed graph result;
        // do not manufacture a key-only compatibility set that can reinterpret
        // `other_table/shared` as `source_table/shared`.
        if (!graphResultHasQualifiedIdentity(dependency.*) and executor.resolve_hits_to_doc_set != null) {
            const resolve = executor.resolve_hits_to_doc_set.?;
            if (dependency.nodes.len == dependency.total_hits) {
                if (executor.resolve_nodes_to_doc_set) |resolve_nodes| {
                    resolved_sets[i] = try resolve_nodes(executor.ctx, alloc, req, dependency.nodes);
                    if (resolved_sets[i]) |*set| {
                        resolved_doc_set = set;
                        resolved_doc_set_complete = true;
                    }
                }
            }
            if (resolved_doc_set == null) {
                resolved_sets[i] = try resolve(executor.ctx, alloc, req, dependency.hits);
                if (resolved_sets[i]) |*set| {
                    resolved_doc_set = set;
                    resolved_doc_set_complete = @as(u64, dependency.total_hits) <= dependency.hits.len;
                }
            }
        }
        try available_sets.append(alloc, .{
            .name = dependency.name,
            .hits = dependency.hits,
            .total_hits = dependency.total_hits,
            .resolved_doc_set = resolved_doc_set,
            .resolved_doc_set_complete = resolved_doc_set_complete,
            .graph_result = dependency,
        });
    }

    // The request budget is stack-owned by this coordinator. Returned paths
    // must keep their allocation ownership, but cannot retain a release hook
    // into that expired stack frame. Keep their charges consumptive until all
    // named operations have run, then detach only at the ownership boundary.
    for (results[0..initialized]) |*result| result.consumeRetainedState();
    if (req.graph_physical_scan_observation) |observed| {
        observed.* = req.graph_execution_limits.max_explored_edges - request_work_budget.remaining_physical_edges;
    }
    return results;
}

fn graphResultHasQualifiedIdentity(result: types.GraphSearchResult) bool {
    for (result.nodes) |node| if (node.table != null) return true;
    for (result.matches) |match| {
        for (match.bindings) |binding| if (binding.node.table != null) return true;
    }
    for (result.aggregates) |aggregate| {
        for (aggregate.distinct_values) |identity| if (identity.table != null) return true;
    }
    for (result.hits) |hit| if (hit.source_table != null) return true;
    return false;
}

pub fn cloneNamedSetAsResult(alloc: Allocator, set: NamedResultSet, include_stored: bool) !types.SearchResult {
    var hits = try alloc.alloc(types.SearchHit, set.hits.len);
    var initialized: usize = 0;
    errdefer {
        for (hits[0..initialized]) |*hit| hit.deinit(alloc);
        alloc.free(hits);
    }

    for (set.hits, 0..) |hit, i| {
        // Keep hit metadata in one canonical clone path as SearchHit evolves.
        // Stored source selection is independent of ancestor/child hydration.
        var selected = hit;
        if (!include_stored) selected.stored_data = null;
        hits[i] = try selected.clone(alloc);
        initialized += 1;
    }

    return .{
        .alloc = alloc,
        .hits = hits,
        .total_hits = set.total_hits,
        .total_hits_relation = set.total_hits_relation,
        .graph_results = &.{},
    };
}

pub fn fuseNamedSets(
    alloc: Allocator,
    req: types.SearchRequest,
    named_sets: []const NamedResultSet,
    executor: FusedResultExecutor,
) !types.SearchResult {
    const scratch = @import("antfly_platform").allocator.reclaimingScratch(alloc);
    var ranked_results = try scratch.alloc(fusion_mod.RankedResult, named_sets.len);
    defer scratch.free(ranked_results);
    var ranked_initialized: usize = 0;
    defer for (ranked_results[0..ranked_initialized]) |result| scratch.free(result.hits);

    // Member identities include the complete artifact provenance and table.
    // Intern every member into a private fusion key: public ids and parent
    // ordinals can both be shared by distinct direct embedding members.
    const member_mode = req.return_mode == .member or req.return_mode == .chunk;
    const ordinal_complete = !member_mode and try namedSetsHaveCompleteOrdinals(scratch, named_sets);
    var member_entries: MemberFusionMap = .empty;
    defer {
        var it = member_entries.valueIterator();
        while (it.next()) |entry| scratch.free(entry.key);
        member_entries.deinit(scratch);
    }
    var ordinal_fusion_keys = std.AutoHashMapUnmanaged(doc_set.DocOrdinal, OrdinalFusionEntry).empty;
    defer ordinal_fusion_keys.deinit(scratch);
    var fusion_key_entries = std.StringHashMapUnmanaged(OrdinalFusionEntry).empty;
    defer fusion_key_entries.deinit(scratch);
    var ordinal_by_id = std.StringHashMapUnmanaged(?doc_set.DocOrdinal).empty;
    defer ordinal_by_id.deinit(scratch);
    // Borrow component data until the winning page is known. A member
    // key needs just one payload entry, even when several lists return it.
    var payloads = std.StringHashMapUnmanaged(FusionPayload).empty;
    defer payloads.deinit(scratch);

    for (named_sets, 0..) |set, i| {
        var ranked_hits = try scratch.alloc(fusion_mod.RankedHit, set.hits.len);
        errdefer scratch.free(ranked_hits);
        for (set.hits, 0..) |*hit, j| {
            const ranked_doc_id = if (member_mode)
                try memberFusionKeyForHit(scratch, &member_entries, hit)
            else if (ordinal_complete) blk: {
                const entry = try ordinalFusionEntryForHit(scratch, &ordinal_fusion_keys, &fusion_key_entries, hit.*);
                break :blk entry.key;
            } else blk: {
                if (hit.doc_ordinal) |ordinal| {
                    const gop = try ordinal_by_id.getOrPut(scratch, hit.id);
                    if (!gop.found_existing) {
                        gop.value_ptr.* = ordinal;
                    } else if (gop.value_ptr.*) |existing| {
                        if (existing != ordinal) gop.value_ptr.* = null;
                    }
                }
                break :blk hit.id;
            };
            try FusionPayload.record(scratch, &payloads, ranked_doc_id, hit, member_mode);
            const raw_score = if (hit.score) |score| score else 0.0;
            ranked_hits[j] = .{
                .doc_id = ranked_doc_id,
                .score = raw_score,
            };
        }
        ranked_results[i] = .{
            .index_name = fusion_mod.weightName(set.name),
            .hits = ranked_hits,
        };
        ranked_initialized += 1;
    }

    if (req.merge_config) |config| try validateFusionWeights(config.weights, ranked_results);

    const merge_config = if (req.merge_config) |config|
        fusion_mod.FusionConfig{
            .strategy = config.strategy,
            .rank_constant = config.rank_constant,
            .window_size = config.window_size,
            .weights = config.weights,
        }
    else
        fusion_mod.FusionConfig{};

    const fused = try fusion_mod.fuse(scratch, ranked_results, merge_config);
    defer fusion_mod.freeHits(scratch, fused);
    const pruned = if (req.pruner) |pruner| pruner.prune(fused) else fused;

    const start = @min(@as(usize, req.offset), pruned.len);
    const limit = @min(@as(usize, req.limit), pruned.len - start);
    var hits = try alloc.alloc(types.SearchHit, limit);
    var initialized: usize = 0;
    errdefer {
        for (hits[0..initialized]) |*hit| hit.deinit(alloc);
        alloc.free(hits);
    }

    for (pruned[start..][0..limit], 0..) |hit, i| {
        const representative = if (ordinal_complete)
            fusion_key_entries.get(hit.doc_id) orelse return error.UnsupportedQueryRequest
        else
            null;
        const payload = payloads.get(hit.doc_id) orelse FusionPayload{};
        const member = payload.member;
        if (member_mode and member == null) return error.UnsupportedQueryRequest;
        const output_doc_id = if (member) |original| original.id else if (representative) |entry| entry.representative_doc_id else hit.doc_id;
        const materialized = blk: {
            const owned_id = try alloc.dupe(u8, output_doc_id);
            errdefer alloc.free(owned_id);
            const source_table = if (member) |original| (if (original.source_table) |table| try alloc.dupe(u8, table) else null) else null;
            errdefer if (source_table) |table| alloc.free(table);
            const owned_index_scores = try types.cloneIndexScores(alloc, hit.index_scores);
            errdefer types.freeIndexScores(alloc, owned_index_scores);
            // Member arms have read and projected the physical row. A
            // missing member cannot be fetched by its public ID, which can
            // also be the key of an unrelated primary document.
            const stored_data = if (req.include_stored and payload.stored != null) try alloc.dupe(u8, payload.stored.?) else null;
            errdefer if (stored_data) |value| alloc.free(value);
            const ancestor_source_data = if (payload.source) |s| try alloc.dupe(u8, s) else null;
            errdefer if (ancestor_source_data) |value| alloc.free(value);
            const ancestor_unit_data = if (payload.unit) |u| try alloc.dupe(u8, u) else null;
            errdefer if (ancestor_unit_data) |value| alloc.free(value);
            var owned_artifact_ref = if (payload.artifact_ref) |ref| try ref.clone(alloc) else null;
            errdefer if (owned_artifact_ref) |*ref| ref.deinit(alloc);
            break :blk types.SearchHit{
                .id = owned_id,
                .source_table = source_table,
                .doc_ordinal = if (member) |original| original.doc_ordinal else if (representative) |entry| entry.ordinal else if (ordinal_by_id.get(hit.doc_id)) |ordinal| ordinal else null,
                .score = @floatCast(hit.score),
                .index_scores = owned_index_scores,
                .stored_data = stored_data,
                .ancestor_source_data = ancestor_source_data,
                .ancestor_unit_data = ancestor_unit_data,
                .unit_metadata_json = try alloc.dupe(u8, payload.unit_metadata_json),
                .projected_ancestors = payload.projected,
                .artifact_ref = owned_artifact_ref,
            };
        };
        hits[i] = materialized;
        initialized += 1;
    }

    if (req.include_stored and hits.len != 0)
        try @import("search_exec.zig").loadMissingFusedDocuments(alloc, req, executor, hits);

    return .{
        .alloc = alloc,
        .hits = hits,
        .total_hits = @intCast(pruned.len),
        .total_hits_relation = fusedTotalHitsRelation(named_sets),
        .graph_results = &.{},
    };
}

fn fusedTotalHitsRelation(named_sets: []const NamedResultSet) types.TotalHitsRelation {
    for (named_sets) |set| {
        // Fusion only sees each source's returned window. Even when a source
        // knows its exact total, the union cannot be exact until that entire
        // source is present and can be deduplicated against the other legs.
        if (set.total_hits_relation != .exact or set.hits.len != set.total_hits) return .gte;
    }
    return .exact;
}

const MemberFusionMap = std.HashMapUnmanaged(
    *const types.SearchHit,
    struct { key: []u8 },
    member_identity.HitContext,
    std.hash_map.default_max_load_percentage,
);

fn memberFusionKeyForHit(
    alloc: Allocator,
    entries: *MemberFusionMap,
    hit: *const types.SearchHit,
) ![]const u8 {
    const slot = try entries.getOrPut(alloc, hit);
    if (slot.found_existing) return slot.value_ptr.key;
    errdefer _ = entries.remove(hit);
    // The fusion key also breaks score ties. Encode the public id first, then
    // disambiguate equal ids by table and canonical artifact identity.
    var buffer: std.ArrayList(u8) = .empty;
    defer buffer.deinit(alloc);
    const append = @import("../../internal_keys.zig").appendEncodedComponent;
    const ref = member_identity.Identity.fromHit(hit.*).artifact_ref;
    const public_id = if (ref) |artifact| try @import("../artifact_ids.zig").artifactPublicIdAlloc(alloc, artifact) else null;
    defer if (public_id) |id| alloc.free(id);
    const physical = ref != null and ref.?.kind != .embedding and @import("../../internal_keys.zig").isInternalUserKey(hit.id);
    try append(&buffer, alloc, if (physical) public_id.? else hit.id);
    try buffer.append(alloc, @intFromBool(hit.source_table != null));
    if (hit.source_table) |table| try append(&buffer, alloc, table);
    if (public_id) |id| try buffer.appendSlice(alloc, id);
    const key = try buffer.toOwnedSlice(alloc);
    slot.value_ptr.* = .{ .key = key };
    return key;
}

const OrdinalFusionEntry = struct {
    key: []const u8,
    representative_doc_id: []const u8,
    ordinal: doc_set.DocOrdinal,
};

/// Payloads borrow named_sets, including the selected representative. Only
/// the final page needs owned bodies, ancestors and artifact provenance.
const FusionPayload = struct {
    member: ?*const types.SearchHit = null,
    stored: ?[]const u8 = null,
    projected: types.ProjectedAncestors = .{},
    unit_metadata_json: []const u8 = "",
    source: ?[]const u8 = null,
    unit: ?[]const u8 = null,
    artifact_ref: ?*const types.ArtifactRef = null,

    fn record(
        alloc: Allocator,
        map: *std.StringHashMapUnmanaged(FusionPayload),
        key: []const u8,
        hit: *const types.SearchHit,
        member_mode: bool,
    ) !void {
        if (!member_mode and hit.ancestor_source_data == null and hit.ancestor_unit_data == null and
            hit.artifact_ref == null and hit.unit_metadata_json.len == 0) return;
        const entry = try map.getOrPut(alloc, key);
        const payload = entry.value_ptr;
        if (!entry.found_existing) payload.* = .{};
        if (member_mode) {
            if (payload.member == null) payload.member = hit;
            if (payload.stored == null) payload.stored = hit.stored_data;
        }
        if (payload.source == null) {
            payload.source = hit.ancestor_source_data;
            payload.projected.source = hit.projected_ancestors.source;
        }
        if (payload.unit == null) {
            payload.unit = hit.ancestor_unit_data;
            payload.projected.unit = hit.projected_ancestors.unit;
        }
        if (payload.unit_metadata_json.len == 0) payload.unit_metadata_json = hit.unit_metadata_json;
        if (payload.artifact_ref == null) {
            if (hit.artifact_ref) |*ref| payload.artifact_ref = ref;
        }
    }
};

fn namedSetsHaveCompleteOrdinals(alloc: Allocator, named_sets: []const NamedResultSet) !bool {
    var ordinals: std.StringHashMapUnmanaged(doc_set.DocOrdinal) = .empty;
    defer ordinals.deinit(alloc);
    for (named_sets) |set| {
        for (set.hits) |hit| {
            const ordinal = hit.doc_ordinal orelse return false;
            const slot = try ordinals.getOrPut(alloc, hit.id);
            if (slot.found_existing and slot.value_ptr.* != ordinal) return false;
            slot.value_ptr.* = ordinal;
        }
    }
    return true;
}

fn ordinalFusionEntryForHit(
    alloc: Allocator,
    ordinal_entries: *std.AutoHashMapUnmanaged(doc_set.DocOrdinal, OrdinalFusionEntry),
    key_entries: *std.StringHashMapUnmanaged(OrdinalFusionEntry),
    hit: types.SearchHit,
) !OrdinalFusionEntry {
    const ordinal = hit.doc_ordinal orelse return error.UnsupportedQueryRequest;
    if (ordinal_entries.get(ordinal)) |entry| return entry;

    const key = hit.id;
    const entry = OrdinalFusionEntry{
        .key = key,
        .representative_doc_id = hit.id,
        .ordinal = ordinal,
    };
    try ordinal_entries.put(alloc, ordinal, entry);
    errdefer _ = ordinal_entries.remove(ordinal);
    try key_entries.put(alloc, key, entry);
    return entry;
}

fn lookupDocOrdinalForGraphHit(
    alloc: Allocator,
    ctx: ?*anyopaque,
    lookup: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        doc_id: []const u8,
        generation: ?u64,
    ) anyerror!?doc_set.DocOrdinal,
    doc_id: []const u8,
    generation: ?u64,
) !?doc_set.DocOrdinal {
    const func = lookup orelse return null;
    return try func(ctx, alloc, doc_id, generation);
}

fn cloneGraphPatternBinding(
    alloc: Allocator,
    binding: anytype,
) !types.GraphPatternBinding {
    const alias = try alloc.dupe(u8, binding.alias);
    errdefer alloc.free(alias);
    const key = try alloc.dupe(u8, binding.key);
    errdefer alloc.free(key);
    const table = if (binding.table) |table_name| try alloc.dupe(u8, table_name) else null;
    errdefer if (table) |table_name| alloc.free(table_name);
    return .{
        .alias = alias,
        .node = .{
            .key = key,
            .depth = binding.depth,
            .distance = @floatFromInt(binding.depth),
            .path = null,
            .path_edges = null,
            .table = table,
        },
    };
}

fn cloneGraphPathEdgeInfo(
    alloc: Allocator,
    edge: anytype,
) !graph_query_mod.PathEdgeInfo {
    const source = try alloc.dupe(u8, edge.source);
    errdefer alloc.free(source);
    const target = try alloc.dupe(u8, edge.target);
    errdefer alloc.free(target);
    const edge_type = try alloc.dupe(u8, edge.edge_type);
    errdefer alloc.free(edge_type);
    const edge_id = try alloc.dupe(u8, edge.edge_id);
    errdefer alloc.free(edge_id);
    const owner_document = try alloc.dupe(u8, edge.owner_document);
    errdefer alloc.free(owner_document);
    const metadata = if (edge.metadata.len > 0) try alloc.dupe(u8, edge.metadata) else "";
    errdefer if (metadata.len > 0) alloc.free(metadata);
    return .{
        .source = source,
        .target = target,
        .edge_type = edge_type,
        .edge_id = edge_id,
        .owner_document = owner_document,
        .weight = edge.weight,
        .metadata = metadata,
        .traversal_direction = if (@hasField(@TypeOf(edge), "traversal_direction"))
            edge.traversal_direction
        else
            null,
    };
}

pub fn convertPatternMatchesToGraphMatches(
    alloc: Allocator,
    raw_matches: []const graph_pattern_mod.PatternMatch,
) ![]types.GraphPatternMatch {
    const matches = try alloc.alloc(types.GraphPatternMatch, raw_matches.len);
    var initialized: usize = 0;
    errdefer {
        for (matches[0..initialized]) |*match| match.deinit(alloc);
        if (matches.len > 0) alloc.free(matches);
    }

    for (raw_matches, 0..) |raw_match, i| {
        const bindings = try alloc.alloc(types.GraphPatternBinding, raw_match.bindings.len);
        var initialized_bindings: usize = 0;
        errdefer {
            for (bindings[0..initialized_bindings]) |*binding| binding.deinit(alloc);
            if (bindings.len > 0) alloc.free(bindings);
        }
        for (raw_match.bindings, 0..) |binding, binding_index| {
            bindings[binding_index] = try cloneGraphPatternBinding(alloc, binding);
            initialized_bindings += 1;
        }

        const path = try alloc.alloc(graph_query_mod.PathEdgeInfo, raw_match.path.len);
        var initialized_path: usize = 0;
        errdefer {
            for (path[0..initialized_path]) |edge| {
                alloc.free(edge.source);
                alloc.free(edge.target);
                alloc.free(edge.edge_type);
                if (edge.edge_id.len > 0) alloc.free(edge.edge_id);
                if (edge.owner_document.len > 0) alloc.free(edge.owner_document);
                if (edge.metadata.len > 0) alloc.free(edge.metadata);
            }
            if (path.len > 0) alloc.free(path);
        }
        for (raw_match.path, 0..) |edge, edge_index| {
            path[edge_index] = try cloneGraphPathEdgeInfo(alloc, edge);
            initialized_path += 1;
        }

        matches[i] = .{
            .bindings = bindings,
            .path = path,
            .null_aliases = try cloneOwnedStringSlice(alloc, raw_match.null_aliases),
        };
        initialized += 1;
    }

    return matches;
}

fn cloneOwnedStringSlice(alloc: Allocator, values: []const []const u8) ![][]u8 {
    const out = try alloc.alloc([]u8, values.len);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |value| alloc.free(value);
        if (out.len > 0) alloc.free(out);
    }
    for (values, 0..) |value, i| {
        out[i] = try alloc.dupe(u8, value);
        initialized += 1;
    }
    return out;
}

pub fn executeSinglePatternQueryWithSets(
    alloc: Allocator,
    req: types.SearchRequest,
    named: *const types.NamedGraphQuery,
    named_sets: []const NamedResultSet,
    executor: PatternQueryExecutor,
    budgets: RequestGraphBudgets,
) !types.GraphSearchResult {
    var start_keys = try resolveGraphSelectorFromSets(alloc, named.query.start_nodes, named_sets, .{
        .ctx = executor.ctx,
        .func = executor.resolve_doc_set_doc_ids,
        .identity_read_generation = req.identity_read_generation,
        .enumerate_visible = executor.enumerate_visible_doc_ids,
        .request = &req,
        .budget = budgets.work,
    });
    defer freeOwnedKeySlice(alloc, start_keys);
    if (!executor.predicate_aware and searchRequestHasGraphPredicates(req)) {
        start_keys = try filterOwnedGraphKeys(
            alloc,
            req,
            start_keys,
            executor.ctx,
            executor.filter_keys,
        );
    }
    const start_key_refs = try castOwnedKeysToConst(alloc, start_keys);
    defer alloc.free(start_key_refs);

    if (named.query.match_pattern != null and named.query.aggregates.len > 0 and
        (executor.predicate_aware or !searchRequestHasGraphPredicates(req)))
    {
        if (executor.aggregate_conjunctive) |aggregate_conjunctive| {
            const aggregates = try aggregate_conjunctive(
                try graphExecutionContext(executor.predicate_aware, executor.graph_ctx, executor.ctx),
                alloc,
                named,
                start_key_refs,
                budgets,
                executor.scope,
            );
            errdefer {
                for (aggregates) |*aggregate| aggregate.deinit(alloc);
                if (aggregates.len > 0) alloc.free(aggregates);
            }
            return .{
                .name = try alloc.dupe(u8, named.name),
                .aggregates = aggregates,
                .hits = &.{},
                .total_hits = 0,
            };
        }
    }

    var target_keys = if (named.query.target_nodes) |target_nodes|
        try resolveGraphSelectorFromSets(alloc, target_nodes, named_sets, .{
            .ctx = executor.ctx,
            .func = executor.resolve_doc_set_doc_ids,
            .identity_read_generation = req.identity_read_generation,
            .enumerate_visible = executor.enumerate_visible_doc_ids,
            .request = &req,
            .budget = budgets.work,
        })
    else
        try alloc.alloc([]u8, 0);
    defer freeOwnedKeySlice(alloc, target_keys);
    if (!executor.predicate_aware and searchRequestHasGraphPredicates(req)) {
        target_keys = try filterOwnedGraphKeys(alloc, req, target_keys, executor.ctx, executor.filter_keys);
    }
    const target_key_refs = try castOwnedKeysToConst(alloc, target_keys);
    defer alloc.free(target_key_refs);
    const target_nodes = try alloc.alloc(graph_node_identity.Ref, target_key_refs.len);
    defer alloc.free(target_nodes);
    for (target_key_refs, 0..) |key, i| target_nodes[i] = .{ .table = null, .key = key };

    var raw_matches = if (named.query.match_pattern != null)
        try (executor.match_conjunctive orelse return error.UnsupportedQueryRequest)(
            try graphExecutionContext(executor.predicate_aware, executor.graph_ctx, executor.ctx),
            alloc,
            named,
            start_key_refs,
            budgets,
            executor.scope,
        )
    else
        try executor.match_pattern(
            try graphExecutionContext(executor.predicate_aware, executor.graph_ctx, executor.ctx),
            alloc,
            named,
            start_key_refs,
            target_nodes,
            budgets,
            executor.scope,
        );
    defer graph_pattern_mod.freeMatches(alloc, raw_matches);
    if (!executor.predicate_aware and searchRequestHasGraphPredicates(req)) {
        raw_matches = try filterPatternMatches(alloc, req, raw_matches, executor.ctx, executor.filter_keys);
    }

    const matches = try convertPatternMatchesToGraphMatches(alloc, raw_matches);
    errdefer {
        for (matches) |*match| match.deinit(alloc);
        if (matches.len > 0) alloc.free(matches);
    }

    const hits = if (patternQueryNeedsHits(req, named))
        try buildPatternDocumentHits(alloc, named.query, req.identity_read_generation, matches, executor)
    else
        try alloc.alloc(types.SearchHit, 0);
    errdefer {
        for (hits) |*hit| hit.deinit(alloc);
        if (hits.len > 0) alloc.free(hits);
    }

    const aggregates = try computePatternAggregates(alloc, named.query.aggregates, matches);
    errdefer {
        for (aggregates) |*aggregate| aggregate.deinit(alloc);
        if (aggregates.len > 0) alloc.free(aggregates);
    }

    return .{
        .name = try alloc.dupe(u8, named.name),
        .nodes = &.{},
        .paths = &.{},
        .matches = matches,
        .aggregates = aggregates,
        .hits = hits,
        .total_hits = @intCast(raw_matches.len),
    };
}

fn computePatternAggregates(
    alloc: Allocator,
    requested: []const graph_query_mod.NamedCountAggregate,
    matches: []const types.GraphPatternMatch,
) ![]types.GraphAggregateResult {
    const out = try alloc.alloc(types.GraphAggregateResult, requested.len);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |*aggregate| aggregate.deinit(alloc);
        alloc.free(out);
    }
    for (requested, 0..) |aggregate, i| {
        out[i] = blk: {
            const distinct_values = if (aggregate.distinct)
                try collectDistinctPatternAlias(alloc, matches, aggregate.of)
            else
                @constCast((&[_]graph_node_identity.Ref{})[0..]);
            errdefer freeOwnedNodeRefs(alloc, distinct_values);
            break :blk .{
                .name = try alloc.dupe(u8, aggregate.name),
                .value = if (std.mem.eql(u8, aggregate.of, "*"))
                    @intCast(matches.len)
                else if (aggregate.distinct)
                    @intCast(distinct_values.len)
                else
                    try countPatternAlias(matches, aggregate.of),
                .distinct_values = distinct_values,
            };
        };
        initialized += 1;
    }
    return out;
}

fn countPatternAlias(
    matches: []const types.GraphPatternMatch,
    alias: []const u8,
) !u128 {
    var count: u128 = 0;
    for (matches) |match| {
        for (match.bindings) |binding| {
            if (!std.mem.eql(u8, binding.alias, alias)) continue;
            count += 1;
            break;
        }
    }
    return count;
}

fn collectDistinctPatternAlias(
    alloc: Allocator,
    matches: []const types.GraphPatternMatch,
    alias: []const u8,
) ![]graph_node_identity.Ref {
    var seen = graph_node_identity.Map(void){};
    defer seen.deinit(alloc);
    var values = std.ArrayListUnmanaged(graph_node_identity.Ref).empty;
    errdefer {
        for (values.items) |value| {
            if (value.table) |table| alloc.free(table);
            alloc.free(value.key);
        }
        values.deinit(alloc);
    }
    for (matches) |match| {
        for (match.bindings) |binding| {
            if (!std.mem.eql(u8, binding.alias, alias)) continue;
            if (try seen.putIfAbsent(alloc, .{ .table = binding.node.table, .key = binding.node.key }, {})) {
                const table = if (binding.node.table) |table_name| try alloc.dupe(u8, table_name) else null;
                errdefer if (table) |table_name| alloc.free(table_name);
                const key = try alloc.dupe(u8, binding.node.key);
                errdefer alloc.free(key);
                try values.append(alloc, .{ .table = table, .key = key });
            }
            break;
        }
    }
    return try values.toOwnedSlice(alloc);
}

fn freeOwnedNodeRefs(alloc: Allocator, values: []const graph_node_identity.Ref) void {
    for (values) |value| {
        if (value.table) |table| alloc.free(table);
        alloc.free(value.key);
    }
    if (values.len > 0) alloc.free(values);
}

test "distinct graph aggregates include table identity" {
    const alloc = std.testing.allocator;
    var people_binding = [_]types.GraphPatternBinding{.{
        .alias = @constCast("entity"),
        .node = .{ .key = @constCast("shared"), .table = @constCast("people"), .depth = 0, .distance = 0, .path = &.{}, .path_edges = &.{} },
    }};
    var company_binding = [_]types.GraphPatternBinding{.{
        .alias = @constCast("entity"),
        .node = .{ .key = @constCast("shared"), .table = @constCast("companies"), .depth = 0, .distance = 0, .path = &.{}, .path_edges = &.{} },
    }};
    const matches = [_]types.GraphPatternMatch{
        .{ .bindings = &people_binding, .path = &.{} },
        .{ .bindings = &company_binding, .path = &.{} },
    };
    const requested = [_]graph_query_mod.NamedCountAggregate{.{ .name = "entities", .of = "entity", .distinct = true }};
    const aggregates = try computePatternAggregates(alloc, &requested, &matches);
    defer {
        for (aggregates) |*aggregate| aggregate.deinit(alloc);
        alloc.free(aggregates);
    }
    try std.testing.expectEqual(@as(u128, 2), aggregates[0].value);
    try std.testing.expectEqual(@as(usize, 2), aggregates[0].distinct_values.len);
}

fn patternQueryNeedsHits(req: types.SearchRequest, named: *const types.NamedGraphQuery) bool {
    if (named.query.include_documents) return true;
    // Conjunctive MATCH dependencies select an explicit binding and resolve
    // directly from GraphPatternMatch rows. Only the older linear pattern IR
    // has unbound dependency flattening, so derive this from plan semantics
    // instead of leaking a public response dialect into execution.
    if (named.query.query_type != .pattern or named.query.match_pattern != null) return false;
    for (req.graph_queries) |candidate| {
        if (selectorReferencesGraphResult(candidate.query.start_nodes, named.name)) return true;
        if (candidate.query.target_nodes) |selector| {
            if (selectorReferencesGraphResult(selector, named.name)) return true;
        }
    }
    return false;
}

fn selectorReferencesGraphResult(selector: graph_query_mod.NodeSelector, name: []const u8) bool {
    return switch (selector) {
        .keys => false,
        .identities => false,
        .result_ref => |result_ref| blk: {
            if (std.mem.eql(u8, result_ref.ref, name)) break :blk true;
            const prefix = "$graph_results.";
            break :blk std.mem.startsWith(u8, result_ref.ref, prefix) and
                std.mem.eql(u8, result_ref.ref[prefix.len..], name);
        },
    };
}

test "pattern hit shaping is lazy but preserves graph dependencies" {
    const seed = types.NamedGraphQuery{
        .name = "seed",
        .query = .{
            .query_type = .pattern,
            .index_name = "graph",
            .start_nodes = .{ .keys = &.{"doc:a"} },
            .pattern = &.{ .{ .alias = "a" }, .{ .alias = "b" } },
        },
    };
    try std.testing.expect(!patternQueryNeedsHits(.{ .graph_queries = &.{seed} }, &seed));

    const dependent = types.NamedGraphQuery{
        .name = "dependent",
        .query = .{
            .query_type = .neighbors,
            .index_name = "graph",
            .start_nodes = .{ .result_ref = .{ .ref = "$graph_results.seed" } },
        },
    };
    try std.testing.expect(patternQueryNeedsHits(.{ .graph_queries = &.{ seed, dependent } }, &seed));

    var with_documents = seed;
    with_documents.query.include_documents = true;
    try std.testing.expect(patternQueryNeedsHits(.{ .graph_queries = &.{with_documents} }, &with_documents));

    const canonical_seed = types.NamedGraphQuery{
        .name = "canonical_seed",
        .query = .{
            .query_type = .pattern,
            .index_name = "graph",
            .start_nodes = .{ .keys = &.{"doc:a"} },
            .match_pattern = .{
                .anchor_alias = "a",
                .nodes = &.{.{ .alias = "a" }},
                .edges = &.{},
            },
            .return_aliases = &.{"a"},
        },
    };
    const canonical_dependent = types.NamedGraphQuery{
        .name = "canonical_dependent",
        .query = .{
            .query_type = .traverse,
            .index_name = "graph",
            .start_nodes = .{ .result_ref = .{
                .ref = "$graph_results.canonical_seed",
                .binding = "a",
            } },
        },
    };
    try std.testing.expect(!patternQueryNeedsHits(
        .{ .graph_queries = &.{ canonical_seed, canonical_dependent } },
        &canonical_seed,
    ));
}

pub fn executeSingleNonPatternQueryWithSets(
    alloc: Allocator,
    req: types.SearchRequest,
    named: *const types.NamedGraphQuery,
    named_sets: []const NamedResultSet,
    executor: NonPatternQueryExecutor,
) !types.GraphSearchResult {
    var work_budget = graph_pattern_mod.WorkBudget.init(
        graph_pattern_mod.default_max_explored_nodes,
        graph_pattern_mod.default_max_explored_edges,
    );
    var distinct_budget = graph_pattern_mod.DistinctBudget.init(
        graph_pattern_mod.default_max_distinct_identities,
        graph_pattern_mod.default_max_distinct_state_bytes,
    );
    var result = try executeSingleNonPatternQueryWithSetsWithBudgets(
        alloc,
        req,
        named,
        named_sets,
        executor,
        .{ .work = &work_budget, .distinct = &distinct_budget },
    );
    result.consumeRetainedState();
    return result;
}

pub fn executeSingleNonPatternQueryWithSetsWithBudgets(
    alloc: Allocator,
    req: types.SearchRequest,
    named: *const types.NamedGraphQuery,
    named_sets: []const NamedResultSet,
    executor: NonPatternQueryExecutor,
    budgets: RequestGraphBudgets,
) !types.GraphSearchResult {
    var start_keys = try resolveGraphSelectorFromSets(alloc, named.query.start_nodes, named_sets, .{
        .ctx = executor.ctx,
        .func = executor.resolve_doc_set_doc_ids,
        .identity_read_generation = req.identity_read_generation,
        .allow_qualified_identities = named.query.query_type == .traverse or named.query.query_type == .neighbors,
    });
    defer freeOwnedKeySlice(alloc, start_keys);
    if (!executor.predicate_aware and searchRequestHasGraphPredicates(req)) {
        start_keys = try filterOwnedGraphKeys(
            alloc,
            req,
            start_keys,
            executor.ctx,
            executor.filter_keys,
        );
    }
    var target_keys = if (named.query.target_nodes) |target_nodes|
        try resolveGraphSelectorFromSets(alloc, target_nodes, named_sets, .{
            .ctx = executor.ctx,
            .func = executor.resolve_doc_set_doc_ids,
            .identity_read_generation = req.identity_read_generation,
        })
    else
        try alloc.alloc([]u8, 0);
    defer freeOwnedKeySlice(alloc, target_keys);
    if (!executor.predicate_aware and searchRequestHasGraphPredicates(req)) {
        target_keys = try filterOwnedGraphKeys(alloc, req, target_keys, executor.ctx, executor.filter_keys);
    }

    switch (named.query.query_type) {
        .shortest_path => {
            if (start_keys.len == 0 or target_keys.len == 0) {
                return emptyGraphSearchResult(alloc, named.name);
            }
            var path = try executor.find_shortest_path(
                try graphExecutionContext(executor.predicate_aware, executor.graph_ctx, executor.ctx),
                alloc,
                named,
                start_keys[0],
                target_keys[0],
                budgets.work,
                executor.scope,
            );
            errdefer if (path) |owned| paths_mod.freePath(alloc, owned);
            if (!executor.predicate_aware and path != null and searchRequestHasGraphPredicates(req) and
                !(try graphPathPassesPredicates(alloc, req, path.?, executor.ctx, executor.filter_keys)))
            {
                paths_mod.freePath(alloc, path.?);
                path = null;
            }
            const paths = if (path) |owned_path| blk: {
                var items = try alloc.alloc(types.GraphPath, 1);
                items[0] = owned_path;
                break :blk items;
            } else try alloc.alloc(types.GraphPath, 0);
            path = null;
            errdefer freeOwnedGraphPaths(alloc, paths);
            return try buildPathGraphSearchResult(alloc, req, named, paths, executor);
        },
        .k_shortest_paths => {
            if (start_keys.len == 0 or target_keys.len == 0 or named.query.k == 0) {
                return emptyGraphSearchResult(alloc, named.name);
            }
            var paths = try executor.find_k_shortest_paths(
                try graphExecutionContext(executor.predicate_aware, executor.graph_ctx, executor.ctx),
                alloc,
                named,
                start_keys[0],
                target_keys[0],
                budgets.work,
                executor.scope,
            );
            errdefer freeOwnedGraphPaths(alloc, paths);
            if (!executor.predicate_aware and searchRequestHasGraphPredicates(req)) {
                paths = try filterGraphPaths(alloc, req, paths, executor.ctx, executor.filter_keys);
            }
            return try buildPathGraphSearchResult(alloc, req, named, paths, executor);
        },
        .pattern => return error.UnsupportedQueryRequest,
        else => {},
    }

    const start_key_refs = try castOwnedKeysToConst(alloc, start_keys);
    defer alloc.free(start_key_refs);

    var effective_named = named.*;
    const preserve_internal_paths = !executor.predicate_aware and searchRequestHasGraphPredicates(req) and
        (named.query.query_type == .traverse or named.query.query_type == .neighbors) and
        !named.query.params.include_paths;
    if (preserve_internal_paths) effective_named.query.params.include_paths = true;

    var graph_result = try executor.execute_graph_query(
        try graphExecutionContext(executor.predicate_aware, executor.graph_ctx, executor.ctx),
        alloc,
        &effective_named,
        start_key_refs,
        target_keys,
        budgets.work,
        executor.scope,
    );
    defer graph_result.deinit(alloc);
    if (!executor.predicate_aware and searchRequestHasGraphPredicates(req)) {
        graph_result.nodes = try filterGraphResultNodes(
            alloc,
            req,
            graph_result.nodes,
            executor.ctx,
            executor.filter_keys,
        );
    }
    if (preserve_internal_paths) discardGraphResultPaths(alloc, graph_result.nodes);

    const total_hits: u32 = @intCast(graph_result.nodes.len);
    const hits = try buildGraphNodeHits(
        alloc,
        req,
        named.query,
        graph_result.nodes,
        executor,
    );

    const name = try alloc.dupe(u8, named.name);
    errdefer alloc.free(name);
    const metric_status = if (named.query.include_metric_status)
        try cloneGraphMetricStatusesFromGraph(alloc, graph_result.metric_status)
    else
        @constCast((&[_]types.GraphMetricStatus{})[0..]);
    errdefer types.freeGraphMetricStatuses(alloc, metric_status);
    const nodes = graph_result.nodes;
    graph_result.nodes = &.{};
    const metric_columns = graph_result.metric_columns;
    graph_result.metric_columns = null;
    const metric_values_slab = graph_result.metric_values_slab;
    graph_result.metric_values_slab = &.{};
    const metric_value_names = graph_result.metric_value_names;
    graph_result.metric_value_names = &.{};

    return .{
        .name = name,
        .nodes = nodes,
        .metric_values_slab = metric_values_slab,
        .metric_columns = metric_columns,
        .metric_value_names = metric_value_names,
        .paths = &.{},
        .matches = &.{},
        .hits = hits,
        .total_hits = total_hits,
        .metric_status = metric_status,
    };
}

fn buildPathGraphSearchResult(
    alloc: Allocator,
    req: types.SearchRequest,
    named: *const types.NamedGraphQuery,
    paths: []types.GraphPath,
    executor: NonPatternQueryExecutor,
) !types.GraphSearchResult {
    const nodes = if (paths.len > 0)
        try alloc.alloc(graph_query_mod.GraphResultNode, paths.len)
    else
        @constCast((&[_]graph_query_mod.GraphResultNode{})[0..]);
    var initialized_nodes: usize = 0;
    errdefer {
        for (nodes[0..initialized_nodes]) |*node| node.deinit(alloc);
        if (nodes.len > 0) alloc.free(nodes);
    }
    for (paths, 0..) |*path, i| {
        nodes[i] = try graph_query_mod.pathToResultNode(alloc, path);
        initialized_nodes += 1;
    }

    const hits = try buildGraphNodeHits(alloc, req, named.query, nodes, executor);

    const name = try alloc.dupe(u8, named.name);
    return .{
        .name = name,
        .nodes = nodes,
        .paths = paths,
        .matches = &.{},
        .hits = hits,
        .total_hits = @intCast(paths.len),
    };
}

pub fn cloneGraphMetricStatusesFromGraph(
    alloc: Allocator,
    statuses: []const graph_query_mod.GraphMetricStatus,
) ![]types.GraphMetricStatus {
    if (statuses.len == 0) return &.{};
    const out = try alloc.alloc(types.GraphMetricStatus, statuses.len);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |*status| status.deinit(alloc);
        alloc.free(out);
    }
    for (statuses, 0..) |status, i| {
        const name = try alloc.dupe(u8, status.name);
        var name_moved = false;
        errdefer if (!name_moved) alloc.free(name);
        var edge_filter = try status.edge_filter.cloneAlloc(alloc);
        var edge_filter_moved = false;
        errdefer if (!edge_filter_moved) edge_filter.deinit(alloc);
        const recent_events = if (status.recent_events.len > 0)
            try alloc.dupe(graph_mod.GraphIndex.GraphMetricEvent, status.recent_events)
        else
            @constCast((&[_]graph_mod.GraphIndex.GraphMetricEvent{})[0..]);
        var recent_events_moved = false;
        errdefer if (!recent_events_moved and recent_events.len > 0) alloc.free(recent_events);
        const last_error = if (status.last_error.len > 0) try alloc.dupe(u8, status.last_error) else "";
        var last_error_moved = false;
        errdefer if (!last_error_moved and last_error.len > 0) alloc.free(last_error);
        const build_worker_id = if (status.build_worker_id.len > 0) try alloc.dupe(u8, status.build_worker_id) else "";
        var build_worker_id_moved = false;
        errdefer if (!build_worker_id_moved and build_worker_id.len > 0) alloc.free(build_worker_id);
        out[i] = .{
            .name = name,
            .state = status.state,
            .phase = status.phase,
            .edge_filter = edge_filter,
            .metadata_version = status.metadata_version,
            .config_fingerprint = status.config_fingerprint,
            .maintenance_paused = status.maintenance_paused,
            .build_queued = status.build_queued,
            .published_generation = status.published_edge_generation,
            .edge_generation = status.edge_generation,
            .target_edge_generation = status.target_edge_generation,
            .queued_generation = status.queued_generation,
            .building_generation = status.building_generation,
            .build_job_id = status.build_job_id,
            .build_started_at_ms = status.build_started_at_ms,
            .build_iteration = status.build_iteration,
            .build_lease_expires_at_ms = status.build_lease_expires_at_ms,
            .build_worker_id = build_worker_id,
            .retry_count = status.retry_count,
            .last_error = last_error,
            .progress = status.progress,
            .converged = status.converged,
            .iterations_completed = status.iterations_completed,
            .delta = status.delta,
            .computed_at_ms = status.computed_at_ms,
            .last_event = status.last_event,
            .recent_events = recent_events,
        };
        name_moved = true;
        edge_filter_moved = true;
        recent_events_moved = true;
        last_error_moved = true;
        build_worker_id_moved = true;
        initialized += 1;
    }
    return out;
}

pub fn executeSearchGraphWithSets(
    alloc: Allocator,
    req: types.SearchRequest,
    graph_query: graph_query_mod.GraphQuery,
    named_sets: []const NamedResultSet,
    executor: SearchGraphExecutor,
) !types.SearchResult {
    var start_keys = try resolveGraphSelectorFromSets(alloc, graph_query.start_nodes, named_sets, .{
        .ctx = executor.ctx,
        .func = executor.resolve_doc_set_doc_ids,
        .identity_read_generation = req.identity_read_generation,
        .allow_qualified_identities = graph_query.query_type == .traverse or graph_query.query_type == .neighbors,
    });
    defer freeOwnedKeySlice(alloc, start_keys);
    if (!executor.predicate_aware and searchRequestHasGraphPredicates(req)) {
        start_keys = try filterOwnedGraphKeys(
            alloc,
            req,
            start_keys,
            executor.ctx,
            executor.filter_keys,
        );
    }
    var target_keys = if (graph_query.target_nodes) |target_nodes|
        try resolveGraphSelectorFromSets(alloc, target_nodes, named_sets, .{
            .ctx = executor.ctx,
            .func = executor.resolve_doc_set_doc_ids,
            .identity_read_generation = req.identity_read_generation,
        })
    else
        try alloc.alloc([]u8, 0);
    defer freeOwnedKeySlice(alloc, target_keys);
    if (!executor.predicate_aware and searchRequestHasGraphPredicates(req)) {
        target_keys = try filterOwnedGraphKeys(alloc, req, target_keys, executor.ctx, executor.filter_keys);
    }

    return try executeResolvedSearchGraph(alloc, req, graph_query, start_keys, target_keys, executor);
}

fn executeResolvedSearchGraph(
    alloc: Allocator,
    req: types.SearchRequest,
    graph_query: graph_query_mod.GraphQuery,
    start_keys: []const []const u8,
    target_keys: [][]u8,
    executor: SearchGraphExecutor,
) !types.SearchResult {
    const start_key_refs = try alloc.dupe([]const u8, start_keys);
    defer alloc.free(start_key_refs);

    var effective_query = graph_query;
    const preserve_internal_paths = !executor.predicate_aware and searchRequestHasGraphPredicates(req) and
        (graph_query.query_type == .traverse or graph_query.query_type == .neighbors) and
        !graph_query.params.include_paths;
    if (preserve_internal_paths) effective_query.params.include_paths = true;

    var result = try executor.execute_graph_query(
        try graphExecutionContext(executor.predicate_aware, executor.graph_ctx, executor.ctx),
        alloc,
        effective_query,
        start_key_refs,
        target_keys,
        executor.scope,
    );
    defer result.deinit(alloc);
    if (!executor.predicate_aware and searchRequestHasGraphPredicates(req)) {
        result.nodes = try filterGraphResultNodes(
            alloc,
            req,
            result.nodes,
            executor.ctx,
            executor.filter_keys,
        );
    }
    if (preserve_internal_paths) discardGraphResultPaths(alloc, result.nodes);

    const total_hits: u32 = @intCast(result.nodes.len);
    const start = @min(req.offset, total_hits);
    const end = @min(start + req.limit, total_hits);

    const hits = try buildGraphNodeHits(
        alloc,
        req,
        graph_query,
        result.nodes[@intCast(start)..@intCast(end)],
        executor,
    );

    return .{
        .alloc = alloc,
        .hits = hits,
        .total_hits = total_hits,
        .graph_results = &.{},
    };
}

pub fn executeSearchGraph(
    alloc: Allocator,
    req: types.SearchRequest,
    graph_query: graph_query_mod.GraphQuery,
    base_hits: ?[]const types.SearchHit,
    executor: SearchGraphExecutor,
) !types.SearchResult {
    var start_keys = try resolveGraphSelectorScoped(alloc, graph_query.start_nodes, base_hits, graph_query.query_type == .traverse or graph_query.query_type == .neighbors);
    defer freeOwnedKeySlice(alloc, start_keys);
    if (!executor.predicate_aware and searchRequestHasGraphPredicates(req)) {
        start_keys = try filterOwnedGraphKeys(
            alloc,
            req,
            start_keys,
            executor.ctx,
            executor.filter_keys,
        );
    }
    var target_keys = if (graph_query.target_nodes) |target_nodes|
        try resolveGraphSelector(alloc, target_nodes, base_hits)
    else
        try alloc.alloc([]u8, 0);
    defer freeOwnedKeySlice(alloc, target_keys);
    if (!executor.predicate_aware and searchRequestHasGraphPredicates(req)) {
        target_keys = try filterOwnedGraphKeys(alloc, req, target_keys, executor.ctx, executor.filter_keys);
    }

    return try executeResolvedSearchGraph(alloc, req, graph_query, start_keys, target_keys, executor);
}

fn buildGraphNodeHits(
    alloc: Allocator,
    req: types.SearchRequest,
    graph_query: graph_query_mod.GraphQuery,
    path_nodes: []const graph_query_mod.GraphResultNode,
    executor: anytype,
) ![]types.SearchHit {
    var unique = @import("../../../graph/node_identity.zig").BorrowedMap(void){};
    defer unique.deinit(alloc);
    var unique_nodes: std.ArrayList(graph_query_mod.GraphResultNode) = .empty;
    defer unique_nodes.deinit(alloc);
    for (path_nodes) |node| {
        if (unique.contains(.{ .table = node.table, .key = node.key })) continue;
        try unique.ensureTotalCapacity(alloc, unique_nodes.items.len + 1);
        unique.putAssumeCapacityNoClobber(.{ .table = node.table, .key = node.key }, {});
        try unique_nodes.append(alloc, node);
    }
    const nodes = unique_nodes.items;
    if (graph_query.include_documents) {
        for (nodes) |node| {
            if (node.table != null) return error.UnsupportedQueryRequest;
        }
    }
    const documents = if (graph_query.include_documents) blk: {
        var projection_req = req;
        projection_req.fields = graph_query.fields;
        projection_req.include_all_fields = graph_query.include_all_fields;
        // Graph results are serialized directly; unlike retrieval hits, there is
        // no later projection stage that can safely consume deferred raw bytes.
        projection_req.defer_stored_projection = false;

        const keys = try alloc.alloc([]const u8, nodes.len);
        defer alloc.free(keys);
        for (nodes, 0..) |node, i| keys[i] = node.key;

        if (executor.load_projected_documents) |load_many| {
            const loaded = try load_many(executor.ctx, alloc, projection_req, keys);
            if (loaded.len != nodes.len) {
                freeOptionalOwnedBytes(alloc, loaded);
                return error.InvalidQueryResult;
            }
            break :blk loaded;
        }

        const loaded = try alloc.alloc(?[]u8, nodes.len);
        @memset(loaded, null);
        var initialized: usize = 0;
        errdefer {
            for (loaded[0..initialized]) |stored| if (stored) |bytes| alloc.free(bytes);
            alloc.free(loaded);
        }
        for (keys, 0..) |key, i| {
            loaded[i] = try executor.load_projected_document(executor.ctx, alloc, projection_req, key);
            initialized += 1;
        }
        break :blk loaded;
    } else null;
    defer if (documents) |loaded| freeOptionalOwnedBytes(alloc, loaded);

    const hits = try alloc.alloc(types.SearchHit, nodes.len);
    var initialized: usize = 0;
    errdefer {
        for (hits[0..initialized]) |*hit| hit.deinit(alloc);
        if (hits.len > 0) alloc.free(hits);
    }
    for (nodes, 0..) |node, i| {
        const stored_data = if (documents) |loaded| blk: {
            const stored = loaded[i];
            loaded[i] = null;
            break :blk stored;
        } else null;
        errdefer if (stored_data) |stored| alloc.free(stored);
        const id = try alloc.dupe(u8, node.key);
        errdefer alloc.free(id);
        const source_table = if (node.table) |table| try alloc.dupe(u8, table) else null;
        errdefer if (source_table) |table| alloc.free(table);
        const doc_ordinal = if (node.table == null)
            try lookupDocOrdinalForGraphHit(
                alloc,
                executor.ctx,
                executor.lookup_doc_ordinal,
                node.key,
                req.identity_read_generation,
            )
        else
            null;
        hits[i] = .{
            .id = id,
            .source_table = source_table,
            .doc_ordinal = doc_ordinal,
            .score = @floatCast(if (graph_query.retriever_score) |ranked| try ranked.score(ranked.ctx, node) else node.distance),
            .stored_data = stored_data,
        };
        initialized += 1;
    }
    return hits;
}

fn freeOptionalOwnedBytes(alloc: Allocator, values: []?[]u8) void {
    for (values) |stored| if (stored) |bytes| alloc.free(bytes);
    if (values.len > 0) alloc.free(values);
}

fn buildPatternDocumentHits(
    alloc: Allocator,
    query: graph_query_mod.GraphQuery,
    identity_read_generation: ?u64,
    matches: []const types.GraphPatternMatch,
    executor: PatternQueryExecutor,
) ![]types.SearchHit {
    var seen = graph_node_identity.Map(void){};
    defer seen.deinit(alloc);
    var nodes = std.ArrayListUnmanaged(graph_query_mod.GraphResultNode).empty;
    defer nodes.deinit(alloc);
    for (matches) |match| {
        for (match.bindings) |binding| {
            // SearchHit is a table-local compatibility view. Cross-table
            // identities remain fully represented by the binding itself and
            // must not be reinterpreted as keys in the source table.
            if (binding.node.table != null) {
                if (query.include_documents) return error.UnsupportedQueryRequest;
                continue;
            }
            if (!try seen.putIfAbsent(alloc, .{ .table = null, .key = binding.node.key }, {})) continue;
            try nodes.append(alloc, binding.node);
        }
    }

    var hits = std.ArrayListUnmanaged(types.SearchHit).empty;
    errdefer {
        for (hits.items) |*hit| hit.deinit(alloc);
        hits.deinit(alloc);
    }
    try hits.ensureTotalCapacity(alloc, nodes.items.len);

    const key_capacity = @min(nodes.items.len, graph_document_hydration_batch_size);
    const keys = try alloc.alloc([]const u8, key_capacity);
    defer if (keys.len > 0) alloc.free(keys);

    var offset: usize = 0;
    while (offset < nodes.items.len) {
        const batch_len = @min(graph_document_hydration_batch_size, nodes.items.len - offset);
        for (nodes.items[offset .. offset + batch_len], 0..) |node, i| keys[i] = node.key;

        const documents = if (query.include_documents) blk: {
            if (executor.load_projected_documents) |load_many| {
                const loaded = try load_many(executor.ctx, alloc, query.documentRetrievalQuery(), keys[0..batch_len]);
                if (loaded.len != batch_len) {
                    freeOptionalOwnedBytes(alloc, loaded);
                    return error.InvalidQueryResult;
                }
                break :blk loaded;
            }

            const loaded = try alloc.alloc(?[]u8, batch_len);
            @memset(loaded, null);
            var initialized: usize = 0;
            errdefer {
                for (loaded[0..initialized]) |stored| if (stored) |bytes| alloc.free(bytes);
                if (loaded.len > 0) alloc.free(loaded);
            }
            for (keys[0..batch_len], 0..) |key, i| {
                loaded[i] = try executor.load_projected_document(executor.ctx, alloc, query.documentRetrievalQuery(), key);
                initialized += 1;
            }
            break :blk loaded;
        } else null;
        defer if (documents) |loaded| freeOptionalOwnedBytes(alloc, loaded);

        for (nodes.items[offset .. offset + batch_len], 0..) |node, i| {
            const stored_data = if (documents) |loaded| blk: {
                const stored = loaded[i];
                loaded[i] = null;
                break :blk stored;
            } else null;
            errdefer if (stored_data) |stored| alloc.free(stored);
            const id = try alloc.dupe(u8, node.key);
            errdefer alloc.free(id);
            const doc_ordinal = if (executor.lookup_doc_ordinal) |lookup|
                try lookup(executor.ctx, alloc, node.key, identity_read_generation)
            else
                null;
            hits.appendAssumeCapacity(.{
                .id = id,
                .doc_ordinal = doc_ordinal,
                .score = @floatCast(node.distance),
                .stored_data = stored_data,
            });
        }
        offset += batch_len;
    }

    return try hits.toOwnedSlice(alloc);
}

fn emptyGraphSearchResult(alloc: Allocator, name: []const u8) !types.GraphSearchResult {
    const owned_name = try alloc.dupe(u8, name);
    errdefer alloc.free(owned_name);
    const hits = try alloc.alloc(types.SearchHit, 0);
    return .{
        .name = owned_name,
        .nodes = &.{},
        .paths = &.{},
        .matches = &.{},
        .hits = hits,
        .total_hits = 0,
    };
}

pub fn searchRequestHasGraphPredicates(req: types.SearchRequest) bool {
    return req.filter_query_json.len > 0 or
        req.exclusion_query_json.len > 0 or
        req.filter_doc_ids_positive or
        req.filter_doc_ids.len > 0 or
        req.exclude_doc_ids.len > 0 or
        req.resolved_doc_filter != null;
}

fn graphExecutionContext(
    predicate_aware: bool,
    graph_ctx: ?*anyopaque,
    default_ctx: ?*anyopaque,
) !?*anyopaque {
    if (!predicate_aware) return default_ctx;
    return graph_ctx orelse error.InvalidGraphPredicateExecutor;
}

fn requireGraphKeyFilter(
    filter_keys: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        req: types.SearchRequest,
        keys: []const []const u8,
    ) anyerror![]bool,
) !*const fn (
    ctx: ?*anyopaque,
    alloc: Allocator,
    req: types.SearchRequest,
    keys: []const []const u8,
) anyerror![]bool {
    return filter_keys orelse error.UnsupportedQueryRequest;
}

fn filterOwnedGraphKeys(
    alloc: Allocator,
    req: types.SearchRequest,
    keys: [][]u8,
    ctx: ?*anyopaque,
    filter_keys: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        req: types.SearchRequest,
        keys: []const []const u8,
    ) anyerror![]bool,
) ![][]u8 {
    if (keys.len == 0) return keys;
    const key_refs = try castOwnedKeysToConst(alloc, keys);
    defer alloc.free(key_refs);
    const mask = try (try requireGraphKeyFilter(filter_keys))(ctx, alloc, req, key_refs);
    defer alloc.free(mask);
    if (mask.len != keys.len) return error.InvalidArgument;

    var kept_count: usize = 0;
    for (mask) |keep| if (keep) {
        kept_count += 1;
    };
    if (kept_count == keys.len) return keys;

    const kept = try alloc.alloc([]u8, kept_count);
    var output_index: usize = 0;
    for (keys, mask) |key, keep| {
        if (keep) {
            kept[output_index] = key;
            output_index += 1;
        } else alloc.free(key);
    }
    alloc.free(keys);
    return kept;
}

fn graphPathPassesPredicates(
    alloc: Allocator,
    req: types.SearchRequest,
    path: types.GraphPath,
    ctx: ?*anyopaque,
    filter_keys: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        req: types.SearchRequest,
        keys: []const []const u8,
    ) anyerror![]bool,
) !bool {
    if (path.nodes.len == 0) return false;
    const mask = try (try requireGraphKeyFilter(filter_keys))(ctx, alloc, req, path.nodes);
    defer alloc.free(mask);
    if (mask.len != path.nodes.len) return error.InvalidArgument;
    for (mask) |allowed| if (!allowed) return false;
    return true;
}

fn discardGraphResultPaths(
    alloc: Allocator,
    nodes: []graph_query_mod.GraphResultNode,
) void {
    for (nodes) |*node| {
        if (node.path) |path| {
            for (path) |key| alloc.free(key);
            alloc.free(path);
            node.path = null;
        }
        if (node.path_edges) |edges| {
            for (edges) |edge| {
                alloc.free(edge.source);
                alloc.free(edge.target);
                alloc.free(edge.edge_type);
                if (edge.edge_id.len > 0) alloc.free(edge.edge_id);
                if (edge.owner_document.len > 0) alloc.free(edge.owner_document);
                if (edge.metadata.len > 0) alloc.free(edge.metadata);
            }
            alloc.free(edges);
            node.path_edges = null;
        }
    }
}

fn freeOwnedGraphPaths(alloc: Allocator, paths: []types.GraphPath) void {
    for (paths) |path| paths_mod.freePath(alloc, path);
    if (paths.len > 0) alloc.free(paths);
}

fn rememberGraphFilterKey(
    alloc: Allocator,
    indexes: *std.StringHashMapUnmanaged(usize),
    keys: *std.ArrayListUnmanaged([]const u8),
    key: []const u8,
) !void {
    const entry = try indexes.getOrPut(alloc, key);
    if (entry.found_existing) return;
    entry.value_ptr.* = keys.items.len;
    try keys.append(alloc, key);
}

fn graphFilterAllows(
    indexes: *const std.StringHashMapUnmanaged(usize),
    mask: []const bool,
    key: []const u8,
) !bool {
    const index = indexes.get(key) orelse return error.InvalidArgument;
    if (index >= mask.len) return error.InvalidArgument;
    return mask[index];
}

fn filterGraphPaths(
    alloc: Allocator,
    req: types.SearchRequest,
    paths: []types.GraphPath,
    ctx: ?*anyopaque,
    filter_keys: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        req: types.SearchRequest,
        keys: []const []const u8,
    ) anyerror![]bool,
) ![]types.GraphPath {
    if (paths.len == 0) return paths;

    var indexes = std.StringHashMapUnmanaged(usize).empty;
    defer indexes.deinit(alloc);
    var keys = std.ArrayListUnmanaged([]const u8).empty;
    defer keys.deinit(alloc);
    for (paths) |path| {
        for (path.nodes) |key| try rememberGraphFilterKey(alloc, &indexes, &keys, key);
    }

    const allowed = try (try requireGraphKeyFilter(filter_keys))(ctx, alloc, req, keys.items);
    defer alloc.free(allowed);
    if (allowed.len != keys.items.len) return error.InvalidArgument;

    const keep_mask = try alloc.alloc(bool, paths.len);
    defer alloc.free(keep_mask);
    var kept_count: usize = 0;
    for (paths, 0..) |path, i| {
        var keep = path.nodes.len > 0;
        for (path.nodes) |key| {
            if (!(try graphFilterAllows(&indexes, allowed, key))) {
                keep = false;
                break;
            }
        }
        keep_mask[i] = keep;
        if (keep_mask[i]) kept_count += 1;
    }
    if (kept_count == paths.len) return paths;

    const kept = try alloc.alloc(types.GraphPath, kept_count);
    var output_index: usize = 0;
    for (paths, keep_mask) |path, keep| {
        if (keep) {
            kept[output_index] = path;
            output_index += 1;
        } else {
            paths_mod.freePath(alloc, path);
        }
    }
    if (paths.len > 0) alloc.free(paths);
    return kept;
}

fn filterGraphResultNodes(
    alloc: Allocator,
    req: types.SearchRequest,
    nodes: []graph_query_mod.GraphResultNode,
    ctx: ?*anyopaque,
    filter_keys: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        req: types.SearchRequest,
        keys: []const []const u8,
    ) anyerror![]bool,
) ![]graph_query_mod.GraphResultNode {
    if (nodes.len == 0) return nodes;

    var indexes = std.StringHashMapUnmanaged(usize).empty;
    defer indexes.deinit(alloc);
    var keys = std.ArrayListUnmanaged([]const u8).empty;
    defer keys.deinit(alloc);
    for (nodes) |node| {
        try rememberGraphFilterKey(alloc, &indexes, &keys, node.key);
        const path = node.path orelse return error.UnsupportedQueryRequest;
        for (path) |key| try rememberGraphFilterKey(alloc, &indexes, &keys, key);
    }

    const allowed = try (try requireGraphKeyFilter(filter_keys))(ctx, alloc, req, keys.items);
    defer alloc.free(allowed);
    if (allowed.len != keys.items.len) return error.InvalidArgument;

    const keep_mask = try alloc.alloc(bool, nodes.len);
    defer alloc.free(keep_mask);
    var kept_count: usize = 0;
    for (nodes, 0..) |node, i| {
        var keep = try graphFilterAllows(&indexes, allowed, node.key);
        if (keep) {
            for (node.path.?) |key| {
                if (!(try graphFilterAllows(&indexes, allowed, key))) {
                    keep = false;
                    break;
                }
            }
        }
        keep_mask[i] = keep;
        if (keep) kept_count += 1;
    }
    if (kept_count == nodes.len) return nodes;

    const kept = try alloc.alloc(graph_query_mod.GraphResultNode, kept_count);
    var output_index: usize = 0;
    for (nodes, keep_mask) |*node, keep| {
        if (keep) {
            kept[output_index] = node.*;
            node.* = undefined;
            output_index += 1;
        } else {
            node.deinit(alloc);
        }
    }
    if (nodes.len > 0) alloc.free(nodes);
    return kept;
}

fn filterPatternMatches(
    alloc: Allocator,
    req: types.SearchRequest,
    matches: []graph_pattern_mod.PatternMatch,
    ctx: ?*anyopaque,
    filter_keys: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        req: types.SearchRequest,
        keys: []const []const u8,
    ) anyerror![]bool,
) ![]graph_pattern_mod.PatternMatch {
    if (matches.len == 0) return matches;

    var indexes = std.StringHashMapUnmanaged(usize).empty;
    defer indexes.deinit(alloc);
    var keys = std.ArrayListUnmanaged([]const u8).empty;
    defer keys.deinit(alloc);
    for (matches) |match| {
        for (match.bindings) |binding| {
            try rememberGraphFilterKey(alloc, &indexes, &keys, binding.key);
        }
        for (match.path) |edge| {
            try rememberGraphFilterKey(alloc, &indexes, &keys, edge.source);
            try rememberGraphFilterKey(alloc, &indexes, &keys, edge.target);
        }
    }
    const allowed = try (try requireGraphKeyFilter(filter_keys))(ctx, alloc, req, keys.items);
    defer alloc.free(allowed);
    if (allowed.len != keys.items.len) return error.InvalidArgument;

    const keep_mask = try alloc.alloc(bool, matches.len);
    defer alloc.free(keep_mask);
    var kept_count: usize = 0;
    for (matches, 0..) |match, i| {
        var keep = true;
        for (match.bindings) |binding| {
            if (!(try graphFilterAllows(&indexes, allowed, binding.key))) {
                keep = false;
                break;
            }
        }
        if (keep) {
            for (match.path) |edge| {
                if (!(try graphFilterAllows(&indexes, allowed, edge.source)) or
                    !(try graphFilterAllows(&indexes, allowed, edge.target)))
                {
                    keep = false;
                    break;
                }
            }
        }
        keep_mask[i] = keep;
        if (keep) kept_count += 1;
    }
    if (kept_count == matches.len) return matches;

    const kept = try alloc.alloc(graph_pattern_mod.PatternMatch, kept_count);
    var output_index: usize = 0;
    for (matches, keep_mask) |*match, keep| {
        if (keep) {
            kept[output_index] = match.*;
            match.* = undefined;
            output_index += 1;
        } else {
            match.deinit(alloc);
        }
    }
    if (matches.len > 0) alloc.free(matches);
    return kept;
}

fn testGraphPathAlloc(
    alloc: Allocator,
    names: []const []const u8,
) !types.GraphPath {
    const nodes = try alloc.alloc([]const u8, names.len);
    var initialized: usize = 0;
    errdefer {
        for (nodes[0..initialized]) |node| alloc.free(node);
        alloc.free(nodes);
    }
    for (names, 0..) |name, i| {
        nodes[i] = try alloc.dupe(u8, name);
        initialized += 1;
    }
    return .{
        .nodes = nodes,
        .edges = try alloc.alloc(paths_mod.PathEdge, 0),
        .total_weight = @floatFromInt(if (names.len > 0) names.len - 1 else 0),
        .length = @intCast(if (names.len > 0) names.len - 1 else 0),
    };
}

test "graph path predicate filtering batches unique keys once" {
    const alloc = std.testing.allocator;
    const Harness = struct {
        calls: usize = 0,
        keys: usize = 0,

        fn filter(
            ctx: ?*anyopaque,
            filter_alloc: Allocator,
            req: types.SearchRequest,
            keys: []const []const u8,
        ) anyerror![]bool {
            _ = req;
            const self: *@This() = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
            self.calls += 1;
            self.keys += keys.len;
            const mask = try filter_alloc.alloc(bool, keys.len);
            for (keys, 0..) |key, i| mask[i] = !std.mem.eql(u8, key, "hidden");
            return mask;
        }
    };

    var paths = try alloc.alloc(types.GraphPath, 2);
    var initialized: usize = 0;
    var input_owned = true;
    errdefer {
        if (input_owned) {
            for (paths[0..initialized]) |path| paths_mod.freePath(alloc, path);
            alloc.free(paths);
        }
    }
    paths[0] = try testGraphPathAlloc(alloc, &.{ "start", "hidden", "target" });
    initialized += 1;
    paths[1] = try testGraphPathAlloc(alloc, &.{ "start", "visible", "target" });
    initialized += 1;

    var harness = Harness{};
    paths = try filterGraphPaths(alloc, .{}, paths, &harness, Harness.filter);
    input_owned = false;
    defer freeOwnedGraphPaths(alloc, paths);

    try std.testing.expectEqual(@as(usize, 1), harness.calls);
    try std.testing.expectEqual(@as(usize, 4), harness.keys);
    try std.testing.expectEqual(@as(usize, 1), paths.len);
    try std.testing.expectEqualStrings("visible", paths[0].nodes[1]);
}

fn validateFusionWeights(weights: []const fusion_mod.NamedWeight, results: []const fusion_mod.RankedResult) !void {
    for (weights, 0..) |weight, i| {
        for (weights[0..i]) |previous| {
            if (std.mem.eql(u8, previous.name, weight.name)) return error.InvalidQueryRequest;
        }
        var found = false;
        for (results) |result| {
            if (std.mem.eql(u8, result.index_name, weight.name)) {
                found = true;
                break;
            }
        }
        if (!found) return error.InvalidQueryRequest;
    }
}

fn castOwnedKeysToConst(alloc: Allocator, keys: [][]u8) ![]const []const u8 {
    var out = try alloc.alloc([]const u8, keys.len);
    for (keys, 0..) |key, i| out[i] = key;
    return out;
}

fn freeOwnedKeySlice(alloc: Allocator, keys: [][]u8) void {
    for (keys) |key| alloc.free(key);
    if (keys.len > 0) alloc.free(keys);
}

pub fn resolveGraphSelector(alloc: Allocator, selector: graph_query_mod.NodeSelector, base_hits: ?[]const types.SearchHit) ![][]u8 {
    return resolveGraphSelectorScoped(alloc, selector, base_hits, false);
}

fn resolveGraphSelectorScoped(alloc: Allocator, selector: graph_query_mod.NodeSelector, base_hits: ?[]const types.SearchHit, allow_qualified: bool) ![][]u8 {
    return switch (selector) {
        .keys => |keys| blk: {
            var duped = try alloc.alloc([]u8, keys.len);
            var initialized: usize = 0;
            errdefer {
                for (duped[0..initialized]) |key| alloc.free(key);
                alloc.free(duped);
            }
            for (keys, 0..) |key, i| {
                duped[i] = try alloc.dupe(u8, key);
                initialized += 1;
            }
            break :blk duped;
        },
        .identities => |identities| blk: {
            var duped = try alloc.alloc([]u8, identities.len);
            var initialized: usize = 0;
            errdefer {
                for (duped[0..initialized]) |key| alloc.free(key);
                alloc.free(duped);
            }
            for (identities, 0..) |identity, i| {
                // Traversal retains the original selector alongside these keys,
                // preserving endpoint tables. Other local query forms still
                // require unqualified selectors.
                if (identity.table != null and !allow_qualified) return error.UnsupportedQueryRequest;
                duped[i] = try alloc.dupe(u8, identity.key);
                initialized += 1;
            }
            break :blk duped;
        },
        .result_ref => |result_ref| blk: {
            const hits = base_hits orelse return error.GraphResultRefNotImplemented;
            if (!std.mem.eql(u8, result_ref.ref, "$query_results") or result_ref.binding != null) {
                return error.GraphResultRefNotImplemented;
            }

            const count: usize = if (result_ref.limit == 0) hits.len else @min(hits.len, result_ref.limit);
            var duped = try alloc.alloc([]u8, count);
            var initialized: usize = 0;
            errdefer {
                for (duped[0..initialized]) |key| alloc.free(key);
                alloc.free(duped);
            }
            for (hits[0..count], 0..) |hit, i| {
                duped[i] = try alloc.dupe(u8, hit.id);
                initialized += 1;
            }
            break :blk duped;
        },
    };
}

const PatternNumberContext = enum { predicate, boolean, literal };

pub fn normalizePatternNumbers(value: *std.json.Value) !void {
    try normalizePatternNumberTree(value, .predicate, 0);
}

fn normalizePatternNumberTree(value: *std.json.Value, context: PatternNumberContext, depth: usize) !void {
    if (depth > 128) return error.InvalidArgument;
    switch (value.*) {
        .number_string => |raw| value.* = std.json.Value.parseFromNumberSlice(raw),
        .array => |array| for (array.items) |*item| try normalizePatternNumberTree(item, context, depth + 1),
        .object => |*object| {
            var it = object.iterator();
            while (it.next()) |entry| {
                const key = entry.key_ptr.*;
                if (context == .predicate and std.mem.eql(u8, key, "range")) continue;
                const child: PatternNumberContext = if (context == .predicate and std.mem.eql(u8, key, "bool"))
                    .boolean
                else if ((context == .predicate and (std.mem.eql(u8, key, "conjuncts") or std.mem.eql(u8, key, "disjuncts"))) or
                    (context == .boolean and (std.mem.eql(u8, key, "must") or std.mem.eql(u8, key, "should") or std.mem.eql(u8, key, "must_not") or std.mem.eql(u8, key, "filter"))))
                    .predicate
                else
                    .literal;
                try normalizePatternNumberTree(entry.value_ptr, child, depth + 1);
            }
        },
        else => {},
    }
}

pub fn parsePatternJsonLeaky(alloc: Allocator, json: []const u8) !std.json.Value {
    var value = try std.json.parseFromSliceLeaky(std.json.Value, alloc, json, .{ .parse_numbers = false, .allocate = .alloc_always });
    try normalizePatternNumbers(&value);
    return value;
}

pub fn exactStandardRangeBound(value: std.json.Value) ?@import("../../../section/typed_doc_values.zig").NumericValue {
    const typed = @import("../../../section/typed_doc_values.zig");
    if (typed.exactNumericValueFromJson(value)) |exact| return exact;
    if (value != .number_string) return null;
    const projected = typed.numericValueFromJson(value) orelse return null;
    if (projected != .f64_val) return null;
    const order = compareStoredRangeNumber(value, .{ .float = projected.f64_val }) catch return null;
    return if (order == .eq) projected else null;
}

pub fn storedDocMatchesPatternFilter(alloc: Allocator, key: []const u8, stored: []const u8, filter_query_json: []const u8) !bool {
    var prepared = try PreparedPatternFilter.init(alloc, filter_query_json);
    defer prepared.deinit();
    return try prepared.matchesStored(alloc, key, stored);
}

pub fn jsonDocMatchesPatternFilter(alloc: Allocator, key: []const u8, doc: std.json.Value, filter_query: std.json.Value) !bool {
    var prepared = try PreparedPatternFilter.initValue(alloc, filter_query);
    defer prepared.deinit();
    return try prepared.matchesJson(alloc, key, doc);
}

/// An immutable, request-scoped filter execution plan. The parsed query and all
/// compiled automata share one arena, so setup is paid once and teardown remains
/// constant-time. A plan may be reused for any number of documents while the
/// caller provides per-document scratch allocation to `matches*`.
pub const PreparedPatternFilter = struct {
    // Logical matchers retain this allocator for lazy regex VM storage. Keep
    // its address stable when the prepared filter moves into a cache or plan.
    arena: *std.heap.ArenaAllocator,
    compiled: CompiledPatternFilter,
    selector: ?*const @import("json_projection_plan.zig").Selector,

    fn empty(backing_alloc: Allocator) !PreparedPatternFilter {
        const arena = try backing_alloc.create(std.heap.ArenaAllocator);
        arena.* = std.heap.ArenaAllocator.init(backing_alloc);
        return .{ .arena = arena, .compiled = undefined, .selector = null };
    }

    pub fn init(backing_alloc: Allocator, filter_query_json: []const u8) !PreparedPatternFilter {
        var out = try empty(backing_alloc);
        errdefer out.deinit();
        const arena_alloc = out.arena.allocator();
        const filter_query = try parsePatternJsonLeaky(arena_alloc, filter_query_json);
        out.compiled = try compilePatternFilter(arena_alloc, filter_query);
        out.selector = try out.compiled.selector(arena_alloc);
        return out;
    }

    pub fn initValue(backing_alloc: Allocator, filter_query: std.json.Value) !PreparedPatternFilter {
        var out = try empty(backing_alloc);
        errdefer out.deinit();
        const arena_alloc = out.arena.allocator();
        // Parsing an existing Value returns it unchanged, even with alloc_always.
        // Compiled predicates must outlive the caller's JSON parser.
        const owned_filter_query = try owned_json.clone(arena_alloc, filter_query);
        out.compiled = try compilePatternFilter(arena_alloc, owned_filter_query);
        out.selector = try out.compiled.selector(arena_alloc);
        return out;
    }

    pub fn deinit(self: *PreparedPatternFilter) void {
        const arena = self.arena;
        const backing_alloc = arena.child_allocator;
        arena.deinit();
        backing_alloc.destroy(arena);
        self.* = undefined;
    }

    /// Borrow both plans for the scan lifetime. Compile their combined paths
    /// once, preserving each plan's numeric semantics on non-projectable rows.
    pub const RowFilters = struct {
        positive: ?*const PreparedPatternFilter,
        negative: ?*const PreparedPatternFilter,
        combined: ?CompiledPatternFilter = null,
        selector: ?*const @import("json_projection_plan.zig").Selector = null,

        pub fn init(arena: Allocator, positive: ?*const PreparedPatternFilter, negative: ?*const PreparedPatternFilter) !RowFilters {
            var plans = RowFilters{ .positive = positive, .negative = negative };
            const include = positive orelse return plans;
            const exclude = negative orelse return plans;
            if (include.selector == null or exclude.selector == null) return plans;
            const pair = try arena.dupe(CompiledPatternFilter, &.{ include.compiled, exclude.compiled });
            const combined = CompiledPatternFilter{ .bool_query = .{ .must = pair[0..1], .must_not = pair[1..] } };
            plans.selector = try combined.selector(arena) orelse return plans;
            plans.combined = combined;
            return plans;
        }

        /// A key selector anywhere in either predicate can distinguish
        /// identical bodies, even if another clause reads a stored field.
        pub fn canReuseBody(self: *const RowFilters) bool {
            if (self.positive) |plan| if (!plan.compiled.canReuseBody()) return false;
            if (self.negative) |plan| if (!plan.compiled.canReuseBody()) return false;
            return true;
        }

        /// Extend both predicate selectors with the fields consumed by a
        /// downstream row operator. Borrowed field names live for the scan.
        pub fn projectionWithPaths(self: *const RowFilters, arena: Allocator, columns: []const @import("json_projection_plan.zig").Path) !?*const @import("json_projection_plan.zig").Selector {
            const projection = @import("json_projection_plan.zig");
            var paths: std.ArrayListUnmanaged(projection.Path) = .empty;
            for ([_]?*const PreparedPatternFilter{ self.positive, self.negative }) |maybe| {
                const plan = maybe orelse continue;
                if (plan.selector == null) return null;
                try plan.compiled.collectPaths(arena, &paths);
            }
            try paths.appendSlice(arena, columns);
            return projection.compile(arena, paths.items) catch |err| switch (err) {
                error.InvalidQueryRequest => null,
                else => return err,
            };
        }

        /// The caller prepares the union selector with the same numeric
        /// and duplicate-key policy as matchesProjected. The result borrows
        /// the view only until the caller finishes collecting this row.
        pub fn matchProjectedRow(self: *const RowFilters, scratch: Allocator, key: []const u8, view: *JsonView) !?ProjectedDate {
            var row = ProjectedRow{ .view = view };
            if (self.positive) |plan| if (!try plan.compiled.matchesWith(scratch, key, &row)) return null;
            if (self.negative) |plan| if (try plan.compiled.matchesWith(scratch, key, &row)) return null;
            return row.date;
        }

        pub fn matchesView(self: *const RowFilters, scratch: Allocator, key: []const u8, view: *JsonView) !bool {
            return try self.matchProjectedRow(scratch, key, view) != null;
        }

        pub fn matchesStored(self: *const RowFilters, scratch: Allocator, key: []const u8, stored: []const u8) !bool {
            if (self.combined) |combined| {
                if (try matchesProjected(combined, self.selector, scratch, key, stored)) |matched| return matched;
            }
            if (self.positive) |plan| if (!try plan.matchesStored(scratch, key, stored)) return false;
            if (self.negative) |plan| if (try plan.matchesStored(scratch, key, stored)) return false;
            return true;
        }
    };

    fn matchesProjected(
        compiled: CompiledPatternFilter,
        projection: ?*const @import("json_projection_plan.zig").Selector,
        scratch_alloc: Allocator,
        key: []const u8,
        stored: []const u8,
    ) !?bool {
        const raw = std.mem.trim(u8, stored, " \r\n\t");
        if (projection) |selector| if (raw.len != 0 and (raw[0] == '{' or raw[0] == '[')) {
            var arena = std.heap.ArenaAllocator.init(scratch_alloc);
            defer arena.deinit();
            var view = JsonView.init(arena.allocator(), stored);
            view.parse_numbers = true;
            try view.prepareProjectionWithOptions(selector, .all, .any_container, .{ .defer_fanout = true });
            var row = ProjectedRow{ .view = &view };
            return try compiled.matchesWith(arena.allocator(), key, &row);
        };
        return null;
    }

    pub fn matchesStored(
        self: *const PreparedPatternFilter,
        scratch_alloc: Allocator,
        key: []const u8,
        stored: []const u8,
    ) !bool {
        if (try matchesProjected(self.compiled, self.selector, scratch_alloc, key, stored)) |matched| return matched;
        const exact = self.compiled.hasStandardRange();
        var parsed = try std.json.parseFromSlice(std.json.Value, scratch_alloc, stored, .{ .parse_numbers = !exact });
        defer parsed.deinit();
        return if (exact)
            self.compiled.matchesPreservedNumbers(scratch_alloc, key, parsed.value)
        else
            self.compiled.matches(scratch_alloc, key, parsed.value);
    }

    pub fn matchesJson(
        self: *const PreparedPatternFilter,
        scratch_alloc: Allocator,
        key: []const u8,
        doc: std.json.Value,
    ) !bool {
        return try self.compiled.matches(scratch_alloc, key, doc);
    }

    pub fn matchesOrdinal(
        self: *const PreparedPatternFilter,
        scratch_alloc: Allocator,
        key: []const u8,
        row: relational_row_codec.OrdinalRowView,
    ) !?bool {
        return try self.compiled.matchesOrdinal(scratch_alloc, key, row);
    }
};

/// A schema-epoch-specific companion to `PreparedPatternFilter`. Field names
/// are resolved to stable column ordinals once per request and schema version,
/// instead of once per predicate for every row in a scan.
pub const PreparedOrdinalPatternFilter = struct {
    arena: std.heap.ArenaAllocator,
    source: *const PreparedPatternFilter,
    ordinals: std.StringHashMapUnmanaged(?u32) = .empty,

    pub fn init(
        backing_alloc: Allocator,
        source: *const PreparedPatternFilter,
        table_schema: runtime_schema.TableSchema,
        layout: *const relational_row_codec.PhysicalLayout,
    ) !PreparedOrdinalPatternFilter {
        var out = PreparedOrdinalPatternFilter{
            .arena = std.heap.ArenaAllocator.init(backing_alloc),
            .source = source,
        };
        errdefer out.arena.deinit();
        try bindOrdinalFields(
            out.arena.allocator(),
            &out.ordinals,
            source.compiled,
            table_schema,
            layout,
        );
        return out;
    }

    pub fn deinit(self: *PreparedOrdinalPatternFilter) void {
        self.arena.deinit();
        self.* = undefined;
    }

    pub fn matches(
        self: *const PreparedOrdinalPatternFilter,
        scratch_alloc: Allocator,
        key: []const u8,
        row: relational_row_codec.OrdinalRowView,
    ) !?bool {
        var evaluation = OrdinalEvaluation{ .alloc = scratch_alloc, .row = row };
        defer evaluation.deinit();
        return try self.source.compiled.matchesOrdinalPrepared(
            scratch_alloc,
            key,
            &evaluation,
            &self.ordinals,
        );
    }
};

fn bindOrdinalFields(
    alloc: Allocator,
    ordinals: *std.StringHashMapUnmanaged(?u32),
    filter: CompiledPatternFilter,
    table_schema: runtime_schema.TableSchema,
    layout: *const relational_row_codec.PhysicalLayout,
) !void {
    switch (filter) {
        .match_all, .match_none, .doc_id, .logical_value => {},
        .conjuncts, .disjuncts => |items| for (items) |item|
            try bindOrdinalFields(alloc, ordinals, item, table_schema, layout),
        .bool_query => |query| {
            for (query.must) |item| try bindOrdinalFields(alloc, ordinals, item, table_schema, layout);
            for (query.should) |item| try bindOrdinalFields(alloc, ordinals, item, table_schema, layout);
            for (query.must_not) |item| try bindOrdinalFields(alloc, ordinals, item, table_schema, layout);
        },
        .field_matcher => |matcher| {
            const top = switch (matcher.path) {
                .single => |segment| segment,
                .dotted => |segments| segments[0],
                .json_pointer => |segments| if (segments.len == 0) return else segments[0],
            };
            const gop = try ordinals.getOrPut(alloc, top);
            if (!gop.found_existing) {
                gop.value_ptr.* = if (layout.ordinalForName(table_schema.relational_columns, top)) |ordinal|
                    @intCast(ordinal)
                else
                    null;
            }
        },
    }
}

// A valid single-root operator can belong to a different evaluator.
// A malformed argument to a supported operator must still be rejected.
test "prepared pattern filters distinguish unsupported operators from malformed predicates" {
    const t = std.testing;
    for ([_][]const u8{
        \\{"unknown":true}
        ,
        \\{"bool":{"must_not":[{"unknown":true}]}}
        ,
    }) |json| {
        try t.expectError(error.UnsupportedQueryRequest, PreparedPatternFilter.init(t.allocator, json));
        var arena = std.heap.ArenaAllocator.init(t.allocator);
        defer arena.deinit();
        const tree = try parsePatternJsonLeaky(arena.allocator(), json);
        try t.expect(try tryCompilePatternFilter(arena.allocator(), tree) == null);
    }
    for ([_][]const u8{
        \\{"term":true}
        ,
        \\{"numeric_range":false}
        ,
        \\{"match_none":{},"unknown":true}
        ,
    }) |json| try t.expectError(error.InvalidArgument, PreparedPatternFilter.init(t.allocator, json));
}

test "prepared pattern filters own source JSON" {
    const alloc = std.testing.allocator;
    const stored = "{\"tenant\":\"acme\"}";

    const encoded = try alloc.dupe(u8, "{\"term\":{\"tenant\":\"acme\"}}");
    var encoded_owned = true;
    defer if (encoded_owned) alloc.free(encoded);
    var encoded_prepared = try PreparedPatternFilter.init(alloc, encoded);
    defer encoded_prepared.deinit();
    @memset(encoded, 'x');
    alloc.free(encoded);
    encoded_owned = false;
    try std.testing.expect(try encoded_prepared.matchesStored(
        alloc,
        "doc-1",
        stored,
    ));

    var value_prepared = blk: {
        var parsed = try std.json.parseFromSlice(
            std.json.Value,
            alloc,
            "{\"term\":{\"tenant\":\"acme\"}}",
            .{ .allocate = .alloc_always },
        );
        defer parsed.deinit();
        break :blk try PreparedPatternFilter.initValue(alloc, parsed.value);
    };
    defer value_prepared.deinit();
    try std.testing.expect(try value_prepared.matchesStored(
        alloc,
        "doc-1",
        stored,
    ));
}

const LogicalFilterLifetime = struct {
    const query =
        \\{"value":{"kind":"matches","field":"payload.text","text":"^(Connection|Network)-[A-Z][a-z]+$"}}
    ;
    const stored =
        \\{"payload":{"text":["ignored","Connection-Refused"]}}
    ;
    noinline fn prepare(a: Allocator, from_value: bool) !PreparedPatternFilter {
        if (!from_value) {
            const bytes = try a.dupe(u8, query);
            defer a.free(bytes);
            return PreparedPatternFilter.init(a, bytes);
        }
        var parsed = try std.json.parseFromSlice(std.json.Value, a, query, .{ .allocate = .alloc_always });
        defer parsed.deinit();
        return PreparedPatternFilter.initValue(a, parsed.value);
    }
    fn exercise(a: Allocator, from_value: bool) !void {
        var original = try prepare(a, from_value);
        var transferred = false;
        defer if (!transferred) original.deinit();
        const moved = try a.create(PreparedPatternFilter);
        defer a.destroy(moved);
        moved.* = original;
        transferred = true;
        original = undefined;
        defer moved.deinit();
        try std.testing.expect(moved.compiled == .logical_value);
        const matcher = moved.compiled.logical_value;
        // Assert retained identity directly: immediate unit evaluation can
        // accidentally reuse the dead builder stack and hide the real bug.
        try std.testing.expectEqual(@intFromPtr(moved.arena), @intFromPtr(matcher.budget.backing.ptr));
        try std.testing.expect(!matcher.runner.?.storage_ready);
        try std.testing.expect(try moved.matchesStored(a, "allowed", stored));
        try std.testing.expect(matcher.runner.?.storage_ready);
        try std.testing.expect(!try moved.matchesStored(a, "denied", "{\"payload\":{\"text\":\"Connection.Refused\"}}"));
        try std.testing.expect(try moved.matchesStored(a, "allowed-again", stored));
    }
};

test "prepared pattern filters retain lazy regex allocator ownership across moves JSON retirement and every allocation failure" {
    for ([_]bool{ false, true }) |from_value| {
        try LogicalFilterLifetime.exercise(std.testing.allocator, from_value);
        try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, LogicalFilterLifetime.exercise, .{from_value});
    }
}

test "prepared pattern filters keep lazy regex owners stable through graph cache admission and reuse" {
    const a = std.testing.allocator;
    var cache = PreparedPatternFilterCache.init(a);
    defer cache.deinit();
    const filter = try cache.getOrPrepare(LogicalFilterLifetime.query);
    try std.testing.expectEqual(@intFromPtr(filter.arena), @intFromPtr(filter.compiled.logical_value.budget.backing.ptr));
    try std.testing.expect(try filter.matchesStored(a, "allowed", LogicalFilterLifetime.stored));
    try std.testing.expectEqual(filter, try cache.getOrPrepare(LogicalFilterLifetime.query));
    try std.testing.expect(!try filter.matchesStored(a, "missing", "{}"));
}

test "prepared pattern filters address large authenticated payloads without scratch allocations" {
    const alloc = std.testing.allocator;
    const json = try alloc.alloc(u8, 1024 * 1024 + 2);
    defer alloc.free(json);
    @memset(json, 'x');
    json[0] = '"';
    json[json.len - 1] = '"';
    const vector = try alloc.alloc(u8, 4096 * 4);
    defer alloc.free(vector);
    @memset(vector, 0);
    std.mem.writeInt(u32, vector[vector.len - 4 ..][0..4], @bitCast(@as(f32, 7)), .little);
    const columns = [_]runtime_schema.RelationalColumn{
        .{ .name = "payload", .path = "payload", .column_type = .json, .is_json = true, .json_kind = .any },
        .{ .name = "embedding", .path = "embedding", .column_type = .dense_vector },
    };
    const schema: runtime_schema.TableSchema = .{ .version = 1, .storage_mode = .relational, .relational_columns = &columns };
    const cells = [_]relational_row_codec.Cell{
        .{ .ordinal = 0, .path = "payload", .value_type = .bytes_val, .is_json = true, .value = .{ .bytes_val = json } },
        .{ .ordinal = 1, .path = "embedding", .value_type = .bytes_val, .is_dense_vector = true, .value = .{ .bytes_val = vector } },
    };
    const encoded = try relational_row_codec.serializeOrdinal(alloc, schema.version, &columns, &cells, @as([relational_row_codec.semantic_hash_len]u8, @splat(0)));
    defer alloc.free(encoded);
    var layout = try relational_row_codec.PhysicalLayout.init(alloc, schema);
    defer layout.deinit();
    const row = try relational_row_codec.ordinalRowViewTrusted(encoded, schema, &layout);
    const queries = [_][]const u8{ "{\"exists\":{\"field\":\"payload\"}}", "{\"term\":{\"embedding.4095\":7}}" };
    for (queries) |query| {
        var filter = try PreparedPatternFilter.init(alloc, query);
        defer filter.deinit();
        var bound = try PreparedOrdinalPatternFilter.init(alloc, &filter, schema, &layout);
        defer bound.deinit();
        var no_allocations = std.testing.FailingAllocator.init(alloc, .{ .fail_index = 0 });
        for (0..100) |_| try std.testing.expect((try bound.matches(no_allocations.allocator(), "row", row)).?);
        try std.testing.expectEqual(@as(usize, 0), no_allocations.alloc_index);
    }
}

test "prepared pattern filters preserve dense vector logical array semantics" {
    const alloc = std.testing.allocator;
    const columns = [_]runtime_schema.RelationalColumn{
        .{ .name = "embedding", .path = "embedding", .column_type = .dense_vector },
    };
    const schema: runtime_schema.TableSchema = .{ .version = 3, .storage_mode = .relational, .relational_columns = &columns };
    const bytes = [_]u8{ 0, 0, 128, 63, 0, 0, 0, 64 };
    const cells = [_]relational_row_codec.Cell{
        .{ .ordinal = 0, .path = "embedding", .value_type = .bytes_val, .is_dense_vector = true, .value = .{ .bytes_val = &bytes } },
    };
    const encoded = try relational_row_codec.serializeOrdinal(alloc, schema.version, &columns, &cells, @as([relational_row_codec.semantic_hash_len]u8, @splat(0)));
    defer alloc.free(encoded);
    var layout = try relational_row_codec.PhysicalLayout.init(alloc, schema);
    defer layout.deinit();
    const row = try relational_row_codec.ordinalRowView(encoded, schema, &layout);
    const logical = try row.reconstructValueAlloc(alloc);
    defer alloc.free(logical);
    const queries = [_][]const u8{
        "{\"term\":{\"embedding\":1}}",
        "{\"term\":{\"embedding\":3}}",
        "{\"exists\":{\"field\":\"embedding.0\"}}",
        "{\"exists\":{\"field\":\"embedding.2\"}}",
        "{\"term\":{\"/embedding/0\":1}}",
        "{\"term\":{\"/embedding/01\":2}}",
        "{\"numeric_range\":{\"field\":\"embedding\",\"min\":1.5}}",
        "{\"bool\":{\"must\":[{\"term\":{\"embedding\":1}},{\"term\":{\"embedding\":2}}]}}",
    };
    for (queries) |query| {
        var filter = try PreparedPatternFilter.init(alloc, query);
        defer filter.deinit();
        var bound = try PreparedOrdinalPatternFilter.init(alloc, &filter, schema, &layout);
        defer bound.deinit();
        const expected = try filter.matchesStored(alloc, "row", logical);
        try std.testing.expectEqual(expected, (try filter.matchesOrdinal(alloc, "row", row)).?);
        try std.testing.expectEqual(expected, (try bound.matches(alloc, "row", row)).?);
        const trusted = try relational_row_codec.ordinalRowViewTrusted(encoded, schema, &layout);
        try std.testing.expectEqual(expected, (try bound.matches(alloc, "row", trusted)).?);
    }
    var allocating = try PreparedPatternFilter.init(alloc, "{\"numeric_range\":{\"field\":\"embedding\",\"min\":1.5}}");
    defer allocating.deinit();
    const Check = struct {
        fn run(scratch: Allocator, filter: *const PreparedPatternFilter, typed_row: relational_row_codec.OrdinalRowView) !void {
            try std.testing.expect((try filter.matchesOrdinal(scratch, "row", typed_row)).?);
        }
    };
    try std.testing.checkAllAllocationFailures(alloc, Check.run, .{ &allocating, row });
}

test "prepared pattern filters preserve document numeric semantics in lazy ordinal cells" {
    const alloc = std.testing.allocator;
    const columns = [_]runtime_schema.RelationalColumn{.{ .name = "payload", .path = "payload", .column_type = .json, .is_json = true, .json_kind = .any }};
    const table = runtime_schema.TableSchema{ .version = 1, .storage_mode = .relational, .relational_columns = &columns };
    var layout = try relational_row_codec.PhysicalLayout.init(alloc, table);
    defer layout.deinit();
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, "{\"fraction\":0.10000000000000001,\"large\":1e21,\"integer\":9007199254740993}", .{ .parse_numbers = false });
    defer parsed.deinit();
    const canonical = try @import("../document_content_hash.zig").canonicalJsonValueAlloc(alloc, parsed.value);
    defer alloc.free(canonical);
    const cells = [_]relational_row_codec.Cell{.{ .ordinal = 0, .path = "payload", .value_type = .bytes_val, .is_json = true, .value = .{ .bytes_val = canonical } }};
    const encoded = try relational_row_codec.serializeOrdinal(alloc, 1, &columns, &cells, @splat(0));
    defer alloc.free(encoded);
    const row = try relational_row_codec.ordinalRowView(encoded, table, &layout);
    const full = try row.reconstructValueAlloc(alloc);
    defer alloc.free(full);
    for ([_][]const u8{
        "{\"term\":{\"payload.fraction\":0.1}}",
        "{\"term\":{\"payload.large\":1e21}}",
        "{\"term\":{\"payload.integer\":9007199254740993}}",
        "{\"term\":{\"/payload/fraction\":0.10000000000000001}}",
    }) |query| {
        var filter = try PreparedPatternFilter.init(alloc, query);
        defer filter.deinit();
        try std.testing.expect(try filter.matchesStored(alloc, "a", full));
        try std.testing.expect((try filter.matchesOrdinal(alloc, "a", row)).?);
    }
}

test "prepared pattern filters evaluate scalar and nested ordinal cells" {
    const alloc = std.testing.allocator;
    const columns = [_]runtime_schema.RelationalColumn{
        .{ .name = "tenant", .path = "tenant", .column_type = .string, .required = true },
        .{ .name = "count", .path = "count", .column_type = .integer, .required = true },
        .{ .name = "payload", .path = "payload", .column_type = .json, .is_json = true, .json_kind = .any },
    };
    const schema: runtime_schema.TableSchema = .{
        .version = 3,
        .storage_mode = .relational,
        .relational_columns = &columns,
    };
    const cells = [_]relational_row_codec.Cell{
        .{ .ordinal = 0, .path = "tenant", .value_type = .bytes_val, .value = .{ .bytes_val = "acme" } },
        .{ .ordinal = 1, .path = "count", .value_type = .i64_val, .value = .{ .i64_val = 42 } },
        .{ .ordinal = 2, .path = "payload", .value_type = .bytes_val, .is_json = true, .value = .{ .bytes_val = "{\"tier\":\"gold\"}" } },
    };
    const encoded = try relational_row_codec.serializeOrdinal(
        alloc,
        schema.version,
        &columns,
        &cells,
        @as([relational_row_codec.semantic_hash_len]u8, @splat(0x7a)),
    );
    defer alloc.free(encoded);
    var layout = try relational_row_codec.PhysicalLayout.init(alloc, schema);
    defer layout.deinit();
    const row = try relational_row_codec.ordinalRowView(encoded, schema, &layout);

    var scalar = try PreparedPatternFilter.init(alloc, "{\"term\":{\"tenant\":\"acme\"}}");
    defer scalar.deinit();
    try std.testing.expect((try scalar.matchesOrdinal(alloc, "doc-1", row)).?);

    var nested = try PreparedPatternFilter.init(alloc, "{\"term\":{\"payload.tier\":\"gold\"}}");
    defer nested.deinit();
    try std.testing.expect((try nested.matchesOrdinal(alloc, "doc-1", row)).?);

    var missing = try PreparedPatternFilter.init(alloc, "{\"exists\":{\"field\":\"absent\"}}");
    defer missing.deinit();
    try std.testing.expect(!(try missing.matchesOrdinal(alloc, "doc-1", row)).?);
}

/// Lazily prepares each distinct graph-node filter at most once per traversal.
/// Keys borrow the pattern request JSON and therefore must outlive the cache.
pub const PreparedPatternFilterCache = struct {
    alloc: Allocator,
    entries: @import("../../../common/string_pointer_map.zig").StringPointerMap(PreparedPatternFilter) = .empty,
    /// The request's parsed filters; a node filter found here is compiled
    /// from its parsed pattern tree instead of parsing the string.
    parsed: ?*const @import("predicate.zig").ParsedSet = null,

    pub fn init(alloc: Allocator) PreparedPatternFilterCache {
        return .{ .alloc = alloc };
    }

    pub fn initParsed(alloc: Allocator, parsed: ?*const @import("predicate.zig").ParsedSet) PreparedPatternFilterCache {
        return .{ .alloc = alloc, .parsed = parsed };
    }

    pub fn deinit(self: *PreparedPatternFilterCache) void {
        var it = self.entries.iterator();
        while (it.next()) |prepared| {
            prepared.value.deinit();
            self.alloc.destroy(prepared.value);
        }
        self.entries.deinit(self.alloc);
        self.* = undefined;
    }

    pub fn getOrPrepare(
        self: *PreparedPatternFilterCache,
        filter_query_json: []const u8,
    ) !*const PreparedPatternFilter {
        if (self.entries.get(filter_query_json)) |prepared| return prepared;

        const prepared = try self.alloc.create(PreparedPatternFilter);
        errdefer self.alloc.destroy(prepared);
        prepared.* = if (@import("predicate.zig").lookup(self.parsed, filter_query_json)) |parsed|
            try PreparedPatternFilter.initValue(self.alloc, parsed.pattern)
        else
            try PreparedPatternFilter.init(self.alloc, filter_query_json);
        errdefer prepared.deinit();
        try self.entries.put(self.alloc, filter_query_json, prepared);
        return prepared;
    }
};

pub fn patternFilterNeedsStoredDoc(filter_query: std.json.Value) !bool {
    _ = try pattern_filter_contract.requireSingleRoot(filter_query);

    if (filter_query.object.get("match_all") != null) return false;
    if (filter_query.object.get("match_none") != null) return false;
    if (filter_query.object.get("doc_id") != null) return false;
    if (filter_query.object.get("match") != null) return error.UnsupportedQueryRequest;

    if (filter_query.object.get("conjuncts")) |conjuncts| {
        if (conjuncts != .array) return error.InvalidArgument;
        for (conjuncts.array.items) |item| {
            if (try patternFilterNeedsStoredDoc(item)) return true;
        }
        return false;
    }

    if (filter_query.object.get("disjuncts")) |disjuncts| {
        if (disjuncts != .array) return error.InvalidArgument;
        for (disjuncts.array.items) |item| {
            if (try patternFilterNeedsStoredDoc(item)) return true;
        }
        return false;
    }

    if (filter_query.object.get("bool")) |bool_query| {
        if (bool_query != .object) return error.InvalidArgument;
        try pattern_filter_contract.validateBool(bool_query.object);

        const has_required = bool_query.object.get("must") != null or
            bool_query.object.get("filter") != null;
        if (bool_query.object.get("must")) |must| {
            if (must != .array or must.array.items.len == 0) return error.InvalidArgument;
            for (must.array.items) |item| {
                if (try patternFilterNeedsStoredDoc(item)) return true;
            }
        }
        if (bool_query.object.get("filter")) |filter| {
            if (filter != .array or filter.array.items.len == 0) return error.InvalidArgument;
            for (filter.array.items) |item| {
                if (try patternFilterNeedsStoredDoc(item)) return true;
            }
        }

        var should_len: usize = 0;
        if (bool_query.object.get("should")) |should| {
            if (should != .array or should.array.items.len == 0) return error.InvalidArgument;
            should_len = should.array.items.len;
            for (should.array.items) |item| {
                if (try patternFilterNeedsStoredDoc(item)) return true;
            }
        }
        _ = try pattern_filter_contract.minimumShould(bool_query.object, should_len, has_required);

        if (bool_query.object.get("must_not")) |must_not| {
            if (must_not != .array or must_not.array.items.len == 0) return error.InvalidArgument;
            for (must_not.array.items) |item| {
                if (try patternFilterNeedsStoredDoc(item)) return true;
            }
        }

        return false;
    }

    return true;
}

// A date-range predicate and a histogram can consume the same string.
// Node identity distinguishes an unvisited field from a failed parse and
// prevents reusing an instant from a different field or an array element.
const ProjectedDate = struct {
    node: ?*const JsonView.Node = null,
    instant: ?i128 = null,
};

const ProjectedRow = struct {
    view: *JsonView,
    date: ProjectedDate = .{},
};

pub const CompiledPatternFilter = union(enum) {
    match_all,
    match_none,
    doc_id: []const []const u8,
    conjuncts: []CompiledPatternFilter,
    disjuncts: []CompiledPatternFilter,
    bool_query: BoolQuery,
    field_matcher: FieldMatcher,
    logical_value: *@import("../../../search/value_query.zig").Matcher,

    pub const BoolQuery = struct {
        must: []CompiledPatternFilter = &.{},
        should: []CompiledPatternFilter = &.{},
        must_not: []CompiledPatternFilter = &.{},
        min_should: usize = 0,
    };

    pub const FieldPath = union(enum) {
        single: []const u8,
        dotted: []const []const u8,
        json_pointer: []const []const u8,

        pub fn collectValues(self: FieldPath, alloc: Allocator, doc: std.json.Value, out: *std.ArrayListUnmanaged(std.json.Value)) !void {
            switch (self) {
                .single => |segment| try collectJsonValuesAtSingleSegment(alloc, doc, segment, out),
                .dotted => |segments| try collectJsonValuesAtPath(alloc, doc, segments, 0, out),
                .json_pointer => |segments| try collectJsonValueAtPointer(alloc, doc, segments, out),
            }
        }
    };

    pub const FieldMatcher = struct {
        path: FieldPath,
        predicate: FieldPredicate,
    };

    pub const FieldPredicate = union(enum) {
        term: PatternScalar,
        terms: []const PatternScalar,
        prefix: []const u8,
        wildcard: []const u8,
        regexp: regex_mod.RegexAutomaton,
        fuzzy: CompiledFuzzy,
        exists,
        numeric_range: std.json.Value,
        standard_range: std.json.Value,
        date_range: CompiledDateRange,
        bool_field: std.json.Value,
        term_range: std.json.Value,
        ip_range: std.json.Value,
        geo_distance: std.json.Value,
        geo_bbox: std.json.Value,
        geo_shape: std.json.Value,

        /// Admit only the exact canonical integer term representation. Integer
        /// and floating JSON terms have distinct kinds in the shared matcher.
        pub fn integerTerm(self: FieldPredicate) !?i64 {
            if (self != .term or self.term.kind != pathfact_mod.kindFromJsonValue(.{ .integer = 0 })) return null;
            const value = std.fmt.parseInt(i64, self.term.value, 10) catch return null;
            var bytes: [32]u8 = undefined;
            const canonical = try std.fmt.bufPrint(&bytes, "{d}", .{value});
            return if (std.mem.eql(u8, canonical, self.term.value)) value else null;
        }

        /// A batch kernel is admitted only when it has the same scalar domain
        /// as the authoritative matcher. Mixed wide integer/float bounds retain
        /// its exact scalar comparison instead of rounding integer endpoints.
        pub fn NumericKernel(comptime T: type) type {
            return struct {
                lower: ?T = null,
                upper: ?T = null,
                inclusive_lower: bool = true,
                inclusive_upper: bool = true,
                fn operand(value: std.json.Value) ?T {
                    if (T == i64) return if (value == .integer) value.integer else null;
                    return switch (value) {
                        .float => |number| if (std.math.isFinite(number)) number else null,
                        .integer => |number| if (number >= -9007199254740992 and number <= 9007199254740992) @floatFromInt(number) else null,
                        else => null,
                    };
                }
            };
        }
        pub fn numericKernel(self: FieldPredicate, comptime T: type) !?NumericKernel(T) {
            const Kernel = NumericKernel(T);
            if (self == .term) {
                if (T == i64) {
                    const value = (try self.integerTerm()) orelse return null;
                    return .{ .lower = value, .upper = value };
                }
                if (self.term.kind != pathfact_mod.kindFromJsonValue(.{ .float = 0 })) return null;
                const value = std.fmt.parseFloat(f64, self.term.value) catch return null;
                // Canonical term matching distinguishes signed zero spellings.
                if (!std.math.isFinite(value) or value == 0) return null;
                var bytes: [64]u8 = undefined;
                const canonical = try jsonScalarTermSlice(.{ .float = value }, &bytes);
                if (!std.mem.eql(u8, canonical, self.term.value)) return null;
                return .{ .lower = value, .upper = value };
            }
            if (self == .standard_range) {
                if (self.standard_range != .object) return null;
                const bounds = (try self.standardBounds()).?;
                if (bounds.lower == null and bounds.upper == null) return null;
                var result: Kernel = .{};
                if (bounds.lower) |bound| {
                    result.lower = Kernel.operand(bound.value) orelse return null;
                    result.inclusive_lower = bound.inclusive;
                }
                if (bounds.upper) |bound| {
                    result.upper = Kernel.operand(bound.value) orelse return null;
                    result.inclusive_upper = bound.inclusive;
                }
                return result;
            }
            if (T == f64 and self == .numeric_range) {
                const range = self.numeric_range;
                if (range != .object) return null;
                var result: Kernel = .{};
                if (range.object.get("min")) |value| result.lower = try jsonNumberFromValue(value);
                if (range.object.get("max")) |value| result.upper = try jsonNumberFromValue(value);
                if (result.lower) |value| if (!std.math.isFinite(value)) return null;
                if (result.upper) |value| if (!std.math.isFinite(value)) return null;
                if (result.lower == null and result.upper == null) return null;
                result.inclusive_lower = try jsonPatternBoolOrDefault(range.object.get("inclusive_min"), true);
                result.inclusive_upper = try jsonPatternBoolOrDefault(range.object.get("inclusive_max"), false);
                return result;
            }
            return null;
        }
        pub fn booleanTerm(self: FieldPredicate) ?bool {
            if (self == .bool_field) {
                if (self.bool_field != .object) return null;
                const value = self.bool_field.object.get("value") orelse return null;
                return if (value == .bool) value.bool else null;
            }
            if (self != .term or self.term.kind != pathfact_mod.kindFromJsonValue(.{ .bool = false })) return null;
            if (std.mem.eql(u8, self.term.value, "true")) return true;
            if (std.mem.eql(u8, self.term.value, "false")) return false;
            return null;
        }
        pub fn nullTerm(self: FieldPredicate) bool {
            return self == .term and self.term.kind == pathfact_mod.kindFromJsonValue(.null) and std.mem.eql(u8, self.term.value, "null");
        }

        /// Canonical bounds shared by index planners and the row evaluator.
        pub fn standardBounds(self: FieldPredicate) !?struct { lower: ?PatternJsonRangeBound, upper: ?PatternJsonRangeBound } {
            if (self != .standard_range) return null;
            return .{ .lower = try standardPatternRangeLowerBound(self.standard_range), .upper = try standardPatternRangeUpperBound(self.standard_range) };
        }

        /// Conservative zone-map test in the same numeric domain as the row
        /// predicate. Equality is retained at exclusive boundaries so pruning
        /// can never remove a matching row through floating-point rounding.
        pub fn mayMatchNumericBounds(self: FieldPredicate, minimum: f64, maximum: f64) !bool {
            if (self != .numeric_range) return true;
            const range = self.numeric_range;
            _ = try jsonValuesContainNumericRange(&.{}, range);
            if (range.object.get("min")) |value|
                if (maximum < try jsonNumberFromValue(value)) return false;
            if (range.object.get("max")) |value|
                if (minimum > try jsonNumberFromValue(value)) return false;
            return true;
        }

        pub fn matches(self: FieldPredicate, alloc: Allocator, values: []const std.json.Value) !bool {
            return switch (self) {
                .term => |value| jsonValuesContainTerm(values, value),
                .terms => |terms| jsonValuesContainAnyTerm(values, terms),
                .prefix => |value| jsonValuesContainPrefix(values, value),
                .wildcard => |value| jsonValuesContainWildcard(values, value),
                .regexp => |value| jsonValuesContainCompiledRegexp(values, @constCast(&value)),
                .fuzzy => |value| try jsonValuesContainFuzzy(alloc, values, value),
                .exists => values.len > 0,
                .numeric_range => |value| try jsonValuesContainNumericRange(values, value),
                .standard_range => |value| try jsonValuesContainStandardRange(values, value),
                .date_range => |bounds| bounds.matches(values),
                .bool_field => |value| try jsonValuesContainBoolField(values, value),
                .term_range => |value| try jsonValuesContainTermRange(values, value),
                .ip_range => |value| try jsonValuesContainIpRange(values, value),
                .geo_distance => |value| try jsonValuesContainGeoDistance(values, value),
                .geo_bbox => |value| try jsonValuesContainGeoBBox(values, value),
                .geo_shape => |value| try jsonValuesContainGeoShape(alloc, values, value),
            };
        }

        /// Shared typed leaf kernel. Scalars borrow their payload; existence
        /// and vector membership do not construct logical composite values.
        pub fn matchesCell(self: FieldPredicate, alloc: Allocator, column: @import("../../schema.zig").RelationalColumn, cell: ?relational_row_codec.Cell) !bool {
            const value = cell orelse return self.matches(alloc, &.{});
            if (self == .exists) return true;
            if (value.is_null) return self.matches(alloc, &.{.null});
            // Exact NUMERIC requires a typed predicate kernel. Do not compare
            // canonical binary as text or silently round it through f64.
            if (value.is_numeric) return error.UnsupportedSqlExecution;
            if (value.is_dense_vector and (self == .term or self == .terms)) {
                const bytes = value.value.bytes_val;
                if (bytes.len % 4 != 0) return error.InvalidData;
                var pos: usize = 0;
                while (pos < bytes.len) : (pos += 4) {
                    const number: f32 = @bitCast(std.mem.readInt(u32, bytes[pos..][0..4], .little));
                    if (try self.matches(alloc, &.{.{ .float = number }})) return true;
                }
                return false;
            }
            var number_buf: [32]u8 = undefined;
            const logical: std.json.Value = switch (value.value) {
                .i64_val => |n| .{ .integer = n },
                .u64_val => |n| if (n <= std.math.maxInt(i64)) .{ .integer = @intCast(n) } else .{ .number_string = try std.fmt.bufPrint(&number_buf, "{d}", .{n}) },
                .f64_val => |n| .{ .float = n },
                .bool_val => |v| .{ .bool = v },
                .bytes_val => |bytes| if (!value.is_json and !value.is_dense_vector) .{ .string = bytes } else try relational_row_codec.ownedJsonValueFromCellAlloc(alloc, column, value),
                else => try relational_row_codec.ownedJsonValueFromCellAlloc(alloc, column, value),
            };
            return self.matches(alloc, &.{logical});
        }
    };

    pub const CompiledFuzzy = struct {
        term: []const u8,
        folded_term: []const u8,
        max_edits: u8,
        prefix_len: u8,
    };

    pub fn hasLogicalValues(self: CompiledPatternFilter) bool {
        return switch (self) {
            .logical_value => true,
            .conjuncts, .disjuncts => |items| blk: {
                for (items) |item| if (item.hasLogicalValues()) break :blk true;
                break :blk false;
            },
            .bool_query => |b| blk: {
                for (b.must) |item| if (item.hasLogicalValues()) break :blk true;
                for (b.should) |item| if (item.hasLogicalValues()) break :blk true;
                for (b.must_not) |item| if (item.hasLogicalValues()) break :blk true;
                break :blk false;
            },
            else => false,
        };
    }

    pub const VerificationInput = enum { scan, known_keys };

    pub fn bindValueWork(self: CompiledPatternFilter, work: *@import("../../../search/value_query.zig").Work, policy: @import("../../../search/value_query.zig").Policy, input: VerificationInput) !void {
        switch (self) {
            .logical_value => |matcher| {
                if (!policy.allow_scan and input != .known_keys) return error.ValueSearchRequiresScan;
                matcher.work = work;
                matcher.policy = policy;
            },
            .conjuncts, .disjuncts => |items| for (items) |item| try item.bindValueWork(work, policy, input),
            .bool_query => |b| {
                for (b.must) |item| try item.bindValueWork(work, policy, input);
                for (b.should) |item| try item.bindValueWork(work, policy, input);
                for (b.must_not) |item| try item.bindValueWork(work, policy, input);
            },
            else => {},
        }
    }

    pub fn hasStandardRange(self: CompiledPatternFilter) bool {
        switch (self) {
            .field_matcher => |matcher| return matcher.predicate == .standard_range,
            .conjuncts, .disjuncts => |children| {
                for (children) |child| if (child.hasStandardRange()) return true;
            },
            .bool_query => |boolean| {
                for ([_][]const CompiledPatternFilter{ boolean.must, boolean.should, boolean.must_not }) |children| {
                    for (children) |child| if (child.hasStandardRange()) return true;
                }
            },
            else => {},
        }
        return false;
    }

    fn canReuseBody(self: CompiledPatternFilter) bool {
        switch (self) {
            .match_all, .match_none => return true,
            // Logical matchers carry their own per-document work budget.
            .doc_id, .logical_value => return false,
            .field_matcher => |field| return switch (field.predicate) {
                .term, .terms, .exists, .date_range => true,
                else => false,
            },
            .conjuncts, .disjuncts => |children| {
                for (children) |child| if (!child.canReuseBody()) return false;
            },
            .bool_query => |b| {
                for ([_][]const CompiledPatternFilter{ b.must, b.should, b.must_not }) |children| {
                    for (children) |child| if (!child.canReuseBody()) return false;
                }
            },
        }
        return true;
    }

    pub fn needsStoredDoc(self: CompiledPatternFilter) bool {
        return switch (self) {
            .match_all, .match_none, .doc_id => false,
            .conjuncts => |items| blk: {
                for (items) |item| if (item.needsStoredDoc()) break :blk true;
                break :blk false;
            },
            .disjuncts => |items| blk: {
                for (items) |item| if (item.needsStoredDoc()) break :blk true;
                break :blk false;
            },
            .bool_query => |bool_query| blk: {
                for (bool_query.must) |item| if (item.needsStoredDoc()) break :blk true;
                for (bool_query.should) |item| if (item.needsStoredDoc()) break :blk true;
                for (bool_query.must_not) |item| if (item.needsStoredDoc()) break :blk true;
                break :blk false;
            },
            .field_matcher, .logical_value => true,
        };
    }

    fn selector(self: CompiledPatternFilter, a: Allocator) !?*const @import("json_projection_plan.zig").Selector {
        var paths: std.ArrayListUnmanaged(@import("json_projection_plan.zig").Path) = .empty;
        self.collectPaths(a, &paths) catch |err| switch (err) {
            error.InvalidQueryRequest => return null,
            else => return err,
        };
        return @import("json_projection_plan.zig").compile(a, paths.items) catch |err| switch (err) {
            error.InvalidQueryRequest => null,
            else => return err,
        };
    }
    fn collectPaths(self: CompiledPatternFilter, a: Allocator, paths: *std.ArrayListUnmanaged(@import("json_projection_plan.zig").Path)) anyerror!void {
        switch (self) {
            .match_all, .match_none, .doc_id => {},
            // Logical value search has its own array fanout/path rules. Keep
            // the general source verifier until that matcher certifies this
            // prepared JSON selector's semantics (including numeric members).
            .logical_value => return error.InvalidQueryRequest,
            .conjuncts, .disjuncts => |items| for (items) |item| try item.collectPaths(a, paths),
            .bool_query => |query| {
                for (query.must) |item| try item.collectPaths(a, paths);
                for (query.should) |item| try item.collectPaths(a, paths);
                for (query.must_not) |item| try item.collectPaths(a, paths);
            },
            .field_matcher => |matcher| {
                const parts = switch (matcher.path) {
                    .single => |name| parts: {
                        const names = try a.alloc([]const u8, 1);
                        names[0] = name;
                        break :parts names;
                    },
                    .dotted, .json_pointer => |parts| parts,
                };
                try paths.append(a, .{ .parts = parts });
            },
        }
    }
    pub fn matches(self: CompiledPatternFilter, alloc: Allocator, key: []const u8, doc: std.json.Value) !bool {
        return self.matchesWith(alloc, key, doc);
    }
    const PreservedNumbers = struct { root: std.json.Value };

    pub fn matchesPreservedNumbers(self: CompiledPatternFilter, alloc: Allocator, key: []const u8, root: std.json.Value) !bool {
        var scratch = std.heap.ArenaAllocator.init(alloc);
        defer scratch.deinit();
        return self.matchesWith(scratch.allocator(), key, PreservedNumbers{ .root = root });
    }

    fn ordinaryStoredValue(alloc: Allocator, value: std.json.Value) !std.json.Value {
        var ordinary = switch (value) {
            .object, .array => try owned_json.clone(alloc, value),
            else => value,
        };
        try normalizePatternNumberTree(&ordinary, .literal, 0);
        return ordinary;
    }

    fn matchesWith(self: CompiledPatternFilter, alloc: Allocator, key: []const u8, doc: anytype) anyerror!bool {
        return switch (self) {
            .logical_value => |matcher| if (comptime @TypeOf(doc) == *ProjectedRow)
                try matcher.document(try doc.view.materialize(&doc.view.root))
            else if (comptime @TypeOf(doc) == PreservedNumbers)
                try matcher.document(try ordinaryStoredValue(alloc, doc.root))
            else
                try matcher.document(doc),
            .match_all => true,
            .match_none => false,
            .doc_id => |ids| blk: {
                for (ids) |id| if (std.mem.eql(u8, key, id)) break :blk true;
                break :blk false;
            },
            .conjuncts => |items| blk: {
                for (items) |item| {
                    if (!(try item.matchesWith(alloc, key, doc))) break :blk false;
                }
                break :blk true;
            },
            .disjuncts => |items| blk: {
                for (items) |item| {
                    if (try item.matchesWith(alloc, key, doc)) break :blk true;
                }
                break :blk false;
            },
            .bool_query => |bool_query| blk: {
                for (bool_query.must) |item| {
                    if (!(try item.matchesWith(alloc, key, doc))) break :blk false;
                }
                if (bool_query.min_should > 0) {
                    var matched: usize = 0;
                    for (bool_query.should) |item| {
                        if (try item.matchesWith(alloc, key, doc)) {
                            matched += 1;
                            if (matched >= bool_query.min_should) break;
                        }
                    }
                    if (matched < bool_query.min_should) break :blk false;
                }
                for (bool_query.must_not) |item| {
                    if (try item.matchesWith(alloc, key, doc)) break :blk false;
                }
                break :blk true;
            },
            .field_matcher => |matcher| blk: {
                var values = std.ArrayListUnmanaged(std.json.Value).empty;
                defer values.deinit(alloc);
                if (comptime @TypeOf(doc) == *ProjectedRow) {
                    const view = doc.view;
                    const pointer = matcher.path == .json_pointer;
                    const parts: []const []const u8 = switch (matcher.path) {
                        .single => |name| &.{name},
                        .dotted, .json_pointer => |parts| parts,
                    };
                    // One decoded member of an object has at most one terminal
                    // value. Borrow it directly instead of allocating traversal
                    // and result lists. Keep the raw spelling for exact ranges.
                    if (parts.len == 1 and matcher.predicate != .standard_range and view.root.kind() == '{') {
                        const member = try view.field(&view.root, parts[0]);
                        if (matcher.predicate == .exists) break :blk member != null;
                        const node = member orelse break :blk try matcher.predicate.matches(alloc, &.{});
                        const value = try view.materialize(node);
                        if (matcher.predicate == .date_range and value == .string) {
                            if (doc.date.node != node) doc.date = .{ .node = node, .instant = jsonDateNsFromValue(value) catch null };
                            const instant = doc.date.instant orelse break :blk false;
                            break :blk matcher.predicate.date_range.contains(instant);
                        }
                        break :blk try matcher.predicate.matches(alloc, &.{value});
                    }
                    if (matcher.predicate == .exists) break :blk try view.hasPath(parts, pointer);
                    if (matcher.predicate == .standard_range)
                        try view.collectExactNumbers(parts, pointer, &values)
                    else
                        try view.collect(parts, pointer, &values);
                } else if (comptime @TypeOf(doc) == PreservedNumbers) {
                    try matcher.path.collectValues(alloc, doc.root, &values);
                    if (matcher.predicate != .standard_range) {
                        for (values.items) |*value| value.* = try ordinaryStoredValue(alloc, value.*);
                    }
                } else try matcher.path.collectValues(alloc, doc, &values);
                break :blk try matcher.predicate.matches(alloc, values.items);
            },
        };
    }

    /// Evaluate directly against one parsed AROW. A null result means the
    /// query addresses the JSON root in a way that cannot be represented by a
    /// column ordinal; callers may then use the general JSON materializer.
    pub fn matchesOrdinal(
        self: CompiledPatternFilter,
        alloc: Allocator,
        key: []const u8,
        row: relational_row_codec.OrdinalRowView,
    ) !?bool {
        var evaluation = OrdinalEvaluation{ .alloc = alloc, .row = row };
        defer evaluation.deinit();
        return try self.matchesOrdinalPrepared(alloc, key, &evaluation, null);
    }

    fn matchesOrdinalPrepared(
        self: CompiledPatternFilter,
        alloc: Allocator,
        key: []const u8,
        evaluation: *OrdinalEvaluation,
        ordinal_bindings: ?*const std.StringHashMapUnmanaged(?u32),
    ) !?bool {
        return switch (self) {
            .logical_value => null,
            .match_all => true,
            .match_none => false,
            .doc_id => |ids| blk: {
                for (ids) |id| if (std.mem.eql(u8, key, id)) break :blk true;
                break :blk false;
            },
            .conjuncts => |items| blk: {
                for (items) |item| {
                    const matched = (try item.matchesOrdinalPrepared(alloc, key, evaluation, ordinal_bindings)) orelse break :blk null;
                    if (!matched) break :blk false;
                }
                break :blk true;
            },
            .disjuncts => |items| blk: {
                for (items) |item| {
                    const matched = (try item.matchesOrdinalPrepared(alloc, key, evaluation, ordinal_bindings)) orelse break :blk null;
                    if (matched) break :blk true;
                }
                break :blk false;
            },
            .bool_query => |bool_query| blk: {
                for (bool_query.must) |item| {
                    const matched = (try item.matchesOrdinalPrepared(alloc, key, evaluation, ordinal_bindings)) orelse break :blk null;
                    if (!matched) break :blk false;
                }
                if (bool_query.min_should > 0) {
                    var matched_count: usize = 0;
                    for (bool_query.should) |item| {
                        const matched = (try item.matchesOrdinalPrepared(alloc, key, evaluation, ordinal_bindings)) orelse break :blk null;
                        if (matched) matched_count += 1;
                    }
                    if (matched_count < bool_query.min_should) break :blk false;
                }
                for (bool_query.must_not) |item| {
                    const matched = (try item.matchesOrdinalPrepared(alloc, key, evaluation, ordinal_bindings)) orelse break :blk null;
                    if (matched) break :blk false;
                }
                break :blk true;
            },
            .field_matcher => |matcher| try matcherMatchesOrdinal(alloc, matcher, evaluation, ordinal_bindings),
        };
    }
};

const OrdinalEvaluation = struct {
    alloc: Allocator,
    row: relational_row_codec.OrdinalRowView,
    parsed_json_cells: std.AutoHashMapUnmanaged(usize, std.json.Parsed(std.json.Value)) = .empty,
    logical_arena: ?std.heap.ArenaAllocator = null,
    logical_cells: std.AutoHashMapUnmanaged(usize, std.json.Value) = .empty,
    json_views: std.AutoHashMapUnmanaged(usize, *JsonView) = .empty,

    fn jsonView(self: *@This(), cell: relational_row_codec.Cell) !*JsonView {
        if (self.json_views.get(cell.ordinal)) |view| return view;
        if (self.logical_arena == null) self.logical_arena = std.heap.ArenaAllocator.init(self.alloc);
        const arena = self.logical_arena.?.allocator();
        const view = try arena.create(JsonView);
        view.* = .init(arena, cell.value.bytes_val);
        try self.json_views.put(arena, cell.ordinal, view);
        return view;
    }

    pub fn deinit(self: *@This()) void {
        var values = self.parsed_json_cells.valueIterator();
        while (values.next()) |parsed| parsed.deinit();
        self.parsed_json_cells.deinit(self.alloc);
        if (self.logical_arena) |*arena| arena.deinit();
        self.* = undefined;
    }

    fn logicalCell(self: *@This(), cell: relational_row_codec.Cell) !std.json.Value {
        if (self.logical_cells.get(cell.ordinal)) |value| return value;
        if (self.logical_arena == null) self.logical_arena = std.heap.ArenaAllocator.init(self.alloc);
        const arena = self.logical_arena.?.allocator();
        const value = try self.row.materializeCellAlloc(arena, cell);
        try self.logical_cells.put(arena, cell.ordinal, value);
        return value;
    }

    fn parsedJsonCell(self: *@This(), ordinal: usize, bytes: []const u8) !std.json.Value {
        if (self.parsed_json_cells.getPtr(ordinal)) |parsed| return parsed.value;
        var parsed = try std.json.parseFromSlice(std.json.Value, self.alloc, bytes, .{});
        errdefer parsed.deinit();
        const gop = try self.parsed_json_cells.getOrPut(self.alloc, ordinal);
        if (gop.found_existing) {
            parsed.deinit();
            return gop.value_ptr.value;
        }
        gop.value_ptr.* = parsed;
        return parsed.value;
    }
};

fn matcherMatchesOrdinal(
    alloc: Allocator,
    matcher: CompiledPatternFilter.FieldMatcher,
    evaluation: *OrdinalEvaluation,
    ordinal_bindings: ?*const std.StringHashMapUnmanaged(?u32),
) !?bool {
    const row = evaluation.row;
    const Path = struct {
        top: []const u8,
        remaining: []const []const u8,
        pointer: bool,
    };
    const path: Path = switch (matcher.path) {
        .single => |top| .{ .top = top, .remaining = &.{}, .pointer = false },
        .dotted => |segments| .{
            .top = segments[0],
            .remaining = segments[1..],
            .pointer = false,
        },
        .json_pointer => |segments| if (segments.len == 0)
            return null
        else
            .{
                .top = segments[0],
                .remaining = segments[1..],
                .pointer = true,
            },
    };

    const ordinal = if (ordinal_bindings) |bindings| blk: {
        const bound = bindings.getPtr(path.top) orelse return error.InvalidArgument;
        break :blk bound.* orelse return try matcher.predicate.matches(alloc, &.{});
    } else row.ordinalForName(path.top) orelse
        return try matcher.predicate.matches(alloc, &.{});
    const maybe_cell = try row.findCell(ordinal);
    const cell = maybe_cell orelse return try matcher.predicate.matches(alloc, &.{});

    if (cell.is_null) {
        if (path.remaining.len == 0) {
            const values = [_]std.json.Value{.null};
            return try matcher.predicate.matches(alloc, &values);
        }
        return try matcher.predicate.matches(alloc, &.{});
    }

    // Existence of a top-level non-null cell is already conclusive and avoids
    // parsing JSON-valued columns for the overwhelmingly common predicate.
    if (path.remaining.len == 0) switch (matcher.predicate) {
        .exists => return true,
        else => {},
    };

    if (cell.is_dense_vector) {
        const bytes = cell.value.bytes_val;
        if (path.remaining.len > 0) {
            // A vector is a flat logical array. Selecting one element should
            // not allocate a JSON array proportional to the vector dimension.
            const segment = path.remaining[0];
            if (path.remaining.len != 1 or (path.pointer and !isCanonicalJsonPointerArrayIndex(segment)))
                return try matcher.predicate.matches(alloc, &.{});
            const index = std.fmt.parseInt(usize, segment, 10) catch
                return try matcher.predicate.matches(alloc, &.{});
            if (index >= bytes.len / @sizeOf(f32)) return try matcher.predicate.matches(alloc, &.{});
            const number: f32 = @bitCast(std.mem.readInt(u32, bytes[index * 4 ..][0..4], .little));
            return try matcher.predicate.matches(alloc, &.{.{ .float = number }});
        }
        switch (matcher.predicate) {
            .term, .terms => {
                var offset: usize = 0;
                while (offset < bytes.len) : (offset += 4) {
                    const number: f32 = @bitCast(std.mem.readInt(u32, bytes[offset..][0..4], .little));
                    if (try matcher.predicate.matches(alloc, &.{.{ .float = number }})) return true;
                }
                return false;
            },
            else => {},
        }
    }

    if (cell.is_json and (path.remaining.len != 0 or matcher.predicate == .standard_range)) {
        const view = try evaluation.jsonView(cell);
        var values = std.ArrayListUnmanaged(std.json.Value).empty;
        if (matcher.predicate == .standard_range)
            try view.collectExactNumbers(path.remaining, path.pointer, &values)
        else
            try view.collect(path.remaining, path.pointer, &values);
        return try matcher.predicate.matches(alloc, values.items);
    }

    var number_buf: [64]u8 = undefined;
    const root: std.json.Value = switch (cell.value) {
        .datetime_ns => |v| .{ .number_string = try std.fmt.bufPrint(&number_buf, "{d}", .{v}) },
        .u64_val => |value| if (value <= std.math.maxInt(i64))
            .{ .integer = @intCast(value) }
        else
            .{ .number_string = try std.fmt.bufPrint(&number_buf, "{d}", .{value}) },
        .i64_val => |value| .{ .integer = value },
        .f64_val => |value| .{ .float = value },
        .bool_val => |value| .{ .bool = value },
        .numeric_val => |value| switch (value) {
            .u64_val => |number| if (number <= std.math.maxInt(i64))
                .{ .integer = @intCast(number) }
            else
                .{ .number_string = try std.fmt.bufPrint(&number_buf, "{d}", .{number}) },
            .i64_val => |number| .{ .integer = number },
            .f64_val => |number| .{ .float = number },
        },
        .bytes_val => |bytes| if (cell.is_dense_vector)
            try evaluation.logicalCell(cell)
        else if (cell.is_json)
            try evaluation.parsedJsonCell(ordinal, bytes)
        else
            .{ .string = bytes },
        // Keep shape-specific predicates on the existing general evaluator.
        .geo_point => return null,
    };
    if (path.remaining.len == 0) {
        const values = [_]std.json.Value{root};
        return try matcher.predicate.matches(alloc, &values);
    }
    var values = std.ArrayListUnmanaged(std.json.Value).empty;
    defer values.deinit(alloc);
    if (path.pointer) {
        try collectJsonValueAtPointer(alloc, root, path.remaining, &values);
    } else {
        try collectJsonValuesAtPath(alloc, root, path.remaining, 0, &values);
    }
    return try matcher.predicate.matches(alloc, values.items);
}

const pattern_filter_max_tree_depth: u8 = 64;
const pattern_filter_max_tree_nodes: usize = 16_384;
const pattern_filter_max_leaf_values: usize = 16_384;

pub fn compilePatternFilter(alloc: Allocator, filter_query: std.json.Value) anyerror!CompiledPatternFilter {
    var remaining_nodes: usize = pattern_filter_max_tree_nodes;
    return try compilePatternFilterBounded(
        alloc,
        filter_query,
        0,
        &remaining_nodes,
    );
}

/// Probe the stored-document compiler from an optional optimization path.
/// Unsupported query families are a normal negative result here, while
/// malformed supported predicates and allocation failures remain errors.
pub fn tryCompilePatternFilter(
    alloc: Allocator,
    filter_query: std.json.Value,
) anyerror!?CompiledPatternFilter {
    return compilePatternFilter(alloc, filter_query) catch |err| switch (err) {
        error.UnsupportedQueryRequest => null,
        else => return err,
    };
}

fn compilePatternFilterBounded(
    alloc: Allocator,
    filter_query: std.json.Value,
    depth: u8,
    remaining_nodes: *usize,
) anyerror!CompiledPatternFilter {
    if (depth >= pattern_filter_max_tree_depth or remaining_nodes.* == 0) {
        return error.InvalidArgument;
    }
    remaining_nodes.* -= 1;
    _ = try pattern_filter_contract.requireSingleRoot(filter_query);

    if (filter_query.object.get("value")) |value| {
        const values = @import("../../../search/value_query.zig");
        const spec = try record_reader.parseFromValue(values.Spec, alloc, value, .{});
        const matcher = try alloc.create(values.Matcher);
        try matcher.init(alloc, spec.value);
        return .{ .logical_value = matcher };
    }
    if (filter_query.object.get("match_all") != null) return .match_all;
    if (filter_query.object.get("match_none") != null) return .match_none;
    if (filter_query.object.get("doc_id")) |doc_id| {
        return .{ .doc_id = try compilePatternDocIds(alloc, doc_id) };
    }
    if (filter_query.object.get("conjuncts")) |conjuncts| {
        return .{ .conjuncts = try compilePatternFilterArray(
            alloc,
            conjuncts,
            depth,
            remaining_nodes,
        ) };
    }
    if (filter_query.object.get("disjuncts")) |disjuncts| {
        return .{ .disjuncts = try compilePatternFilterArray(
            alloc,
            disjuncts,
            depth,
            remaining_nodes,
        ) };
    }
    if (filter_query.object.get("match") != null) {
        return error.UnsupportedQueryRequest;
    }
    if (filter_query.object.get("bool")) |bool_query| {
        if (bool_query != .object) return error.InvalidArgument;
        try pattern_filter_contract.validateBool(bool_query.object);
        var compiled = CompiledPatternFilter.BoolQuery{};
        var must = std.ArrayListUnmanaged(CompiledPatternFilter).empty;
        errdefer must.deinit(alloc);
        if (bool_query.object.get("filter")) |filter| try appendCompiledPatternFilterArray(
            alloc,
            &must,
            filter,
            depth,
            remaining_nodes,
        );
        if (bool_query.object.get("must")) |must_value| try appendCompiledPatternFilterArray(
            alloc,
            &must,
            must_value,
            depth,
            remaining_nodes,
        );
        if (must.items.len > 0) compiled.must = try must.toOwnedSlice(alloc);
        if (bool_query.object.get("should")) |should| {
            compiled.should = try compilePatternFilterArray(
                alloc,
                should,
                depth,
                remaining_nodes,
            );
        }
        if (bool_query.object.get("must_not")) |must_not| {
            compiled.must_not = try compilePatternFilterArray(
                alloc,
                must_not,
                depth,
                remaining_nodes,
            );
        }
        compiled.min_should = try pattern_filter_contract.minimumShould(
            bool_query.object,
            compiled.should.len,
            compiled.must.len > 0,
        );
        return .{ .bool_query = compiled };
    }

    return .{
        .field_matcher = .{
            .path = try compilePatternFieldPath(alloc, try extractPatternField(filter_query)),
            .predicate = try compilePatternFieldPredicate(alloc, filter_query),
        },
    };
}

fn compilePatternDocIds(alloc: Allocator, doc_id: std.json.Value) ![]const []const u8 {
    const ids = switch (doc_id) {
        .object => (doc_id.object.get("ids") orelse return error.InvalidArgument),
        .array => doc_id,
        else => return error.InvalidArgument,
    };
    if (ids != .array or ids.array.items.len == 0) return error.InvalidArgument;
    if (ids.array.items.len > pattern_filter_max_leaf_values) {
        return error.InvalidArgument;
    }
    const compiled = try alloc.alloc([]const u8, ids.array.items.len);
    for (ids.array.items, 0..) |item, i| {
        if (item != .string) return error.InvalidArgument;
        compiled[i] = item.string;
    }
    return compiled;
}

fn compilePatternFilterArray(
    alloc: Allocator,
    items: std.json.Value,
    parent_depth: u8,
    remaining_nodes: *usize,
) anyerror![]CompiledPatternFilter {
    if (items != .array or items.array.items.len == 0) return error.InvalidArgument;
    if (items.array.items.len > remaining_nodes.*) return error.InvalidArgument;
    const compiled = try alloc.alloc(CompiledPatternFilter, items.array.items.len);
    for (items.array.items, 0..) |item, i| {
        compiled[i] = try compilePatternFilterBounded(
            alloc,
            item,
            parent_depth + 1,
            remaining_nodes,
        );
    }
    return compiled;
}

fn appendCompiledPatternFilterArray(
    alloc: Allocator,
    out: *std.ArrayListUnmanaged(CompiledPatternFilter),
    items: std.json.Value,
    parent_depth: u8,
    remaining_nodes: *usize,
) anyerror!void {
    if (items != .array or items.array.items.len == 0) return error.InvalidArgument;
    if (items.array.items.len > remaining_nodes.*) return error.InvalidArgument;
    try out.ensureUnusedCapacity(alloc, items.array.items.len);
    for (items.array.items) |item| {
        out.appendAssumeCapacity(try compilePatternFilterBounded(
            alloc,
            item,
            parent_depth + 1,
            remaining_nodes,
        ));
    }
}

const PatternFieldSpec = struct {
    value: []const u8,
    json_pointer: bool = false,
};

fn patternFieldSpec(value: []const u8) PatternFieldSpec {
    return .{
        .value = value,
        // Match the canonical Zig query contract: a leading slash (or the
        // empty root path) selects JSON Pointer semantics whether the caller
        // used `field`, `path`, or a compact one-key predicate.
        .json_pointer = value.len == 0 or std.mem.startsWith(u8, value, "/"),
    };
}

fn compilePatternFieldPath(
    alloc: Allocator,
    field: PatternFieldSpec,
) !CompiledPatternFilter.FieldPath {
    if (field.json_pointer) {
        if (field.value.len == 0) {
            return .{ .json_pointer = try alloc.alloc([]const u8, 0) };
        }
        var parts = std.mem.splitScalar(u8, field.value[1..], '/');
        var count: usize = 0;
        while (parts.next()) |_| count += 1;
        if (count == 0) return error.InvalidArgument;
        const compiled = try alloc.alloc([]const u8, count);
        var parts2 = std.mem.splitScalar(u8, field.value[1..], '/');
        var i: usize = 0;
        while (parts2.next()) |part| : (i += 1) {
            compiled[i] = try decodePatternJsonPointerSegmentAlloc(alloc, part);
        }
        return .{ .json_pointer = compiled };
    }

    if (std.mem.indexOfScalar(u8, field.value, '.') == null) {
        return .{ .single = field.value };
    }
    var parts = std.mem.splitScalar(u8, field.value, '.');
    var count: usize = 0;
    while (parts.next()) |_| count += 1;
    if (count == 0) return error.InvalidArgument;
    const compiled = try alloc.alloc([]const u8, count);
    var parts2 = std.mem.splitScalar(u8, field.value, '.');
    var i: usize = 0;
    while (parts2.next()) |part| : (i += 1) {
        compiled[i] = part;
    }
    return .{ .dotted = compiled };
}

pub const decodePatternJsonPointerSegmentAlloc = @import("predicate.zig").decodePatternJsonPointerSegmentAlloc;

fn extractPatternField(filter_query: std.json.Value) !PatternFieldSpec {
    return blk: {
        if (filter_query.object.get("term")) |term| {
            break :blk try extractPatternFieldFromStringShape(term, "term");
        }
        if (filter_query.object.get("terms")) |terms| {
            break :blk try extractPatternTermsField(terms);
        }
        if (filter_query.object.get("prefix")) |prefix| {
            break :blk try extractPatternFieldFromStringShape(prefix, "prefix");
        }
        if (filter_query.object.get("wildcard")) |wildcard| {
            break :blk try extractPatternFieldFromStringShape(wildcard, "pattern");
        }
        if (filter_query.object.get("regexp")) |regexp| {
            break :blk try extractPatternFieldFromStringShape(regexp, "pattern");
        }
        if (filter_query.object.get("fuzzy")) |fuzzy| {
            break :blk try extractPatternFuzzyField(fuzzy);
        }
        if (filter_query.object.get("exists")) |exists| {
            break :blk try extractPatternExistsField(exists);
        }
        if (filter_query.object.get("numeric_range")) |range_query| {
            if (range_query != .object) return error.InvalidArgument;
            break :blk try patternFieldOrPathSpec(range_query.object);
        }
        if (filter_query.object.get("range")) |range_query| {
            break :blk try extractStandardRangeField(range_query);
        }
        if (filter_query.object.get("date_range")) |range_query| {
            if (range_query != .object) return error.InvalidArgument;
            break :blk try patternFieldOrPathSpec(range_query.object);
        }
        if (filter_query.object.get("bool_field")) |bool_query| {
            if (bool_query != .object) return error.InvalidArgument;
            break :blk try patternFieldOrPathSpec(bool_query.object);
        }
        if (filter_query.object.get("term_range")) |range_query| {
            if (range_query != .object) return error.InvalidArgument;
            break :blk try patternFieldOrPathSpec(range_query.object);
        }
        if (filter_query.object.get("ip_range")) |range_query| {
            if (range_query != .object) return error.InvalidArgument;
            break :blk try patternFieldOrPathSpec(range_query.object);
        }
        if (filter_query.object.get("geo_distance")) |geo_query| {
            if (geo_query != .object) return error.InvalidArgument;
            break :blk try patternFieldOrPathSpec(geo_query.object);
        }
        if (filter_query.object.get("geo_bbox")) |geo_query| {
            if (geo_query != .object) return error.InvalidArgument;
            break :blk try patternFieldOrPathSpec(geo_query.object);
        }
        if (filter_query.object.get("geo_shape")) |geo_query| {
            if (geo_query != .object) return error.InvalidArgument;
            break :blk try patternFieldOrPathSpec(geo_query.object);
        }
        return error.UnsupportedQueryRequest;
    };
}

const PatternFieldString = struct {
    field: []const u8,
    value: []const u8,
};

const PatternScalar = struct {
    kind: pathfact_mod.Kind,
    value: []const u8,

    pub fn jsonValue(self: PatternScalar) !std.json.Value {
        return switch (self.kind) {
            .string => .{ .string = self.value },
            .number => if (std.fmt.parseInt(i64, self.value, 10)) |v| .{ .integer = v } else |_| .{ .number_string = self.value },
            .bool => .{ .bool = std.mem.eql(u8, self.value, "true") },
            .null => .null,
            else => error.InvalidArgument,
        };
    }
};

const PatternFieldScalar = struct {
    field: []const u8,
    value: PatternScalar,
};

const PatternFieldTerms = struct {
    field: []const u8,
    terms: []const PatternScalar,
};

fn patternFieldOrPathValue(object: std.json.ObjectMap) ?std.json.Value {
    return object.get("field") orelse object.get("path");
}

fn patternFieldOrPathSpec(object: std.json.ObjectMap) !PatternFieldSpec {
    if (object.get("field")) |field| {
        if (object.get("path") != null or field != .string) {
            return error.InvalidArgument;
        }
        return patternFieldSpec(field.string);
    }
    const path = object.get("path") orelse return error.InvalidArgument;
    if (path != .string) return error.InvalidArgument;
    return patternFieldSpec(path.string);
}

fn extractPatternFieldFromStringShape(
    value: std.json.Value,
    value_key: []const u8,
) !PatternFieldSpec {
    if (value != .object) return error.InvalidArgument;
    if (value.object.count() == 1) {
        var it = value.object.iterator();
        return patternFieldSpec((it.next() orelse return error.InvalidArgument).key_ptr.*);
    }
    _ = value.object.get(value_key) orelse value.object.get("value") orelse return error.InvalidArgument;
    return try patternFieldOrPathSpec(value.object);
}

fn extractPatternFieldString(alloc: Allocator, value: std.json.Value, value_key: []const u8) !PatternFieldString {
    if (value != .object) return error.InvalidArgument;
    if (value.object.count() == 1) {
        var it = value.object.iterator();
        const entry = it.next() orelse return error.InvalidArgument;
        if (entry.value_ptr.* != .string) return error.InvalidArgument;
        return .{ .field = entry.key_ptr.*, .value = try alloc.dupe(u8, entry.value_ptr.string) };
    }
    const raw_value = value.object.get(value_key) orelse value.object.get("value") orelse return error.InvalidArgument;
    const field_value = patternFieldOrPathValue(value.object) orelse return error.InvalidArgument;
    if (field_value != .string or raw_value != .string) return error.InvalidArgument;
    return .{ .field = field_value.string, .value = try alloc.dupe(u8, raw_value.string) };
}

fn extractPatternFieldScalar(alloc: Allocator, value: std.json.Value, value_key: []const u8) !PatternFieldScalar {
    if (value != .object) return error.InvalidArgument;
    if (value.object.count() == 1) {
        var it = value.object.iterator();
        const entry = it.next() orelse return error.InvalidArgument;
        return .{ .field = entry.key_ptr.*, .value = try compilePatternScalar(alloc, entry.value_ptr.*) };
    }
    const raw_value = value.object.get(value_key) orelse value.object.get("value") orelse return error.InvalidArgument;
    const field_value = patternFieldOrPathValue(value.object) orelse return error.InvalidArgument;
    if (field_value != .string) return error.InvalidArgument;
    return .{ .field = field_value.string, .value = try compilePatternScalar(alloc, raw_value) };
}

fn extractPatternFieldTerms(alloc: Allocator, value: std.json.Value) !PatternFieldTerms {
    if (value != .object) return error.InvalidArgument;
    if (value.object.count() == 1) {
        var it = value.object.iterator();
        const entry = it.next() orelse return error.InvalidArgument;
        return .{ .field = entry.key_ptr.*, .terms = try compilePatternTerms(alloc, entry.value_ptr.*) };
    }
    const raw_values = value.object.get("values") orelse value.object.get("terms") orelse return error.InvalidArgument;
    const field_value = patternFieldOrPathValue(value.object) orelse return error.InvalidArgument;
    if (field_value != .string) return error.InvalidArgument;
    return .{ .field = field_value.string, .terms = try compilePatternTerms(alloc, raw_values) };
}

fn extractPatternTermsField(value: std.json.Value) !PatternFieldSpec {
    if (value != .object) return error.InvalidArgument;
    if (value.object.count() == 1) {
        var it = value.object.iterator();
        const entry = it.next() orelse return error.InvalidArgument;
        if (entry.value_ptr.* != .array) return error.InvalidArgument;
        return patternFieldSpec(entry.key_ptr.*);
    }
    _ = value.object.get("values") orelse value.object.get("terms") orelse return error.InvalidArgument;
    return try patternFieldOrPathSpec(value.object);
}

fn extractPatternFuzzyField(value: std.json.Value) !PatternFieldSpec {
    if (value != .object) return error.InvalidArgument;
    if (value.object.count() == 1) {
        var it = value.object.iterator();
        return patternFieldSpec((it.next() orelse return error.InvalidArgument).key_ptr.*);
    }
    _ = value.object.get("query") orelse value.object.get("value") orelse return error.InvalidArgument;
    return try patternFieldOrPathSpec(value.object);
}

fn extractPatternFuzzyPredicate(value: std.json.Value) !std.json.Value {
    if (value != .object) return error.InvalidArgument;
    if (value.object.count() == 1) {
        var it = value.object.iterator();
        return (it.next() orelse return error.InvalidArgument).value_ptr.*;
    }
    _ = value.object.get("query") orelse value.object.get("value") orelse return error.InvalidArgument;
    _ = patternFieldOrPathValue(value.object) orelse return error.InvalidArgument;
    return value;
}

fn compilePatternTerms(alloc: Allocator, value: std.json.Value) ![]const PatternScalar {
    if (value != .array or value.array.items.len == 0) return error.InvalidArgument;
    if (value.array.items.len > pattern_filter_max_leaf_values) {
        return error.InvalidArgument;
    }
    const out = try alloc.alloc(PatternScalar, value.array.items.len);
    for (value.array.items, 0..) |item, i| {
        out[i] = try compilePatternScalar(alloc, item);
    }
    return out;
}

fn compilePatternScalar(alloc: Allocator, value: std.json.Value) !PatternScalar {
    return switch (value) {
        .null, .bool, .integer, .float, .number_string, .string => .{
            .kind = pathfact_mod.kindFromJsonValue(value),
            .value = try pathfact_mod.scalarValueAlloc(alloc, value),
        },
        .object, .array => error.InvalidArgument,
    };
}

fn extractPatternExistsField(value: std.json.Value) !PatternFieldSpec {
    return switch (value) {
        .string => |field| patternFieldSpec(field),
        .object => |object| try patternFieldOrPathSpec(object),
        else => error.InvalidArgument,
    };
}

fn extractStandardRangeField(range_query: std.json.Value) !PatternFieldSpec {
    if (range_query != .object) return error.InvalidArgument;
    if (range_query.object.get("field") != null or
        range_query.object.get("path") != null)
    {
        return try patternFieldOrPathSpec(range_query.object);
    }
    if (range_query.object.count() != 1) return error.InvalidArgument;
    var it = range_query.object.iterator();
    const entry = it.next() orelse return error.InvalidArgument;
    if (entry.value_ptr.* != .object) return error.InvalidArgument;
    return patternFieldSpec(entry.key_ptr.*);
}

fn extractStandardRangePredicate(range_query: std.json.Value) !std.json.Value {
    if (range_query != .object) return error.InvalidArgument;
    if (range_query.object.get("field") != null or
        range_query.object.get("path") != null) return range_query;
    if (range_query.object.count() != 1) return error.InvalidArgument;
    var it = range_query.object.iterator();
    const entry = it.next() orelse return error.InvalidArgument;
    if (entry.value_ptr.* != .object) return error.InvalidArgument;
    return entry.value_ptr.*;
}

fn compilePatternFieldPredicate(alloc: Allocator, filter_query: std.json.Value) !CompiledPatternFilter.FieldPredicate {
    if (filter_query.object.get("term")) |term| {
        return .{ .term = (try extractPatternFieldScalar(alloc, term, "term")).value };
    }
    if (filter_query.object.get("terms")) |terms| {
        return .{ .terms = (try extractPatternFieldTerms(alloc, terms)).terms };
    }
    if (filter_query.object.get("prefix")) |prefix| {
        return .{ .prefix = (try extractPatternFieldString(alloc, prefix, "prefix")).value };
    }
    if (filter_query.object.get("wildcard")) |wildcard| {
        return .{ .wildcard = (try extractPatternFieldString(alloc, wildcard, "pattern")).value };
    }
    if (filter_query.object.get("regexp")) |regexp| {
        return .{ .regexp = try regex_mod.compile(alloc, (try extractPatternFieldString(alloc, regexp, "pattern")).value) };
    }
    if (filter_query.object.get("fuzzy")) |fuzzy| {
        return .{ .fuzzy = try compileFuzzyPredicate(alloc, try extractPatternFuzzyPredicate(fuzzy)) };
    }
    if (filter_query.object.get("numeric_range")) |range_query| {
        _ = try jsonValuesContainNumericRange(&.{}, range_query);
        return .{ .numeric_range = range_query };
    }
    if (filter_query.object.get("range")) |range_query| {
        const predicate = try extractStandardRangePredicate(range_query);
        const lower = try standardPatternRangeLowerBound(predicate);
        const upper = try standardPatternRangeUpperBound(predicate);
        if (lower == null and upper == null) return error.InvalidArgument;
        if (lower) |bound| try validatePatternRangeBound(bound.value);
        if (upper) |bound| try validatePatternRangeBound(bound.value);
        return .{ .standard_range = predicate };
    }
    if (filter_query.object.get("date_range")) |range_query| {
        return .{ .date_range = try CompiledDateRange.init(range_query) };
    }
    if (filter_query.object.get("bool_field")) |bool_query| {
        _ = try jsonValuesContainBoolField(&.{}, bool_query);
        return .{ .bool_field = bool_query };
    }
    if (filter_query.object.get("term_range")) |range_query| {
        try validatePatternTermRange(range_query);
        return .{ .term_range = range_query };
    }
    if (filter_query.object.get("ip_range")) |range_query| {
        _ = try jsonValuesContainIpRange(&.{}, range_query);
        return .{ .ip_range = range_query };
    }
    if (filter_query.object.get("geo_distance")) |geo_query| {
        _ = try jsonValuesContainGeoDistance(&.{}, geo_query);
        return .{ .geo_distance = geo_query };
    }
    if (filter_query.object.get("geo_bbox")) |geo_query| {
        _ = try jsonValuesContainGeoBBox(&.{}, geo_query);
        return .{ .geo_bbox = geo_query };
    }
    if (filter_query.object.get("geo_shape")) |geo_query| {
        _ = try jsonValuesContainGeoShape(alloc, &.{}, geo_query);
        return .{ .geo_shape = geo_query };
    }
    if (filter_query.object.get("exists") != null) return .exists;
    return error.UnsupportedQueryRequest;
}

fn validatePatternRangeBound(value: std.json.Value) !void {
    var buf: [64]u8 = undefined;
    _ = try jsonScalarTermSlice(value, &buf);
}

fn validatePatternTermRange(range_query: std.json.Value) !void {
    if (range_query != .object) return error.InvalidArgument;
    const min_value = range_query.object.get("min");
    const max_value = range_query.object.get("max");
    if (min_value == null and max_value == null) return error.InvalidArgument;
    if (min_value) |value| try validatePatternRangeBound(value);
    if (max_value) |value| try validatePatternRangeBound(value);
    if (range_query.object.get("inclusive_min")) |value| {
        if (value != .bool) return error.InvalidArgument;
    }
    if (range_query.object.get("inclusive_max")) |value| {
        if (value != .bool) return error.InvalidArgument;
    }
}

fn collectJsonValuesAtSingleSegment(
    alloc: Allocator,
    value: std.json.Value,
    segment: []const u8,
    out: *std.ArrayListUnmanaged(std.json.Value),
) !void {
    switch (value) {
        .object => |object| {
            const next = object.get(segment) orelse return;
            try out.append(alloc, next);
        },
        .array => |array| {
            if (std.fmt.parseInt(usize, segment, 10)) |index| {
                if (index >= array.items.len) return;
                try out.append(alloc, array.items[index]);
            } else |_| {
                for (array.items) |item| {
                    try collectJsonValuesAtSingleSegment(alloc, item, segment, out);
                }
            }
        },
        else => {},
    }
}

fn docIdMatchesPatternKey(key: []const u8, doc_id: std.json.Value) !bool {
    const ids = switch (doc_id) {
        .object => (doc_id.object.get("ids") orelse return error.InvalidArgument),
        .array => doc_id,
        else => return error.InvalidArgument,
    };
    if (ids != .array or ids.array.items.len == 0) return error.InvalidArgument;
    for (ids.array.items) |item| {
        if (item != .string) return error.InvalidArgument;
        if (std.mem.eql(u8, key, item.string)) return true;
    }
    return false;
}

fn collectJsonValuesAtPath(
    alloc: Allocator,
    value: std.json.Value,
    path: []const []const u8,
    depth: usize,
    out: *std.ArrayListUnmanaged(std.json.Value),
) !void {
    if (depth >= path.len) {
        try out.append(alloc, value);
        return;
    }
    const segment = path[depth];
    switch (value) {
        .object => |object| {
            const next = object.get(segment) orelse return;
            try collectJsonValuesAtPath(alloc, next, path, depth + 1, out);
        },
        .array => |array| {
            if (std.fmt.parseInt(usize, segment, 10)) |index| {
                if (index >= array.items.len) return;
                try collectJsonValuesAtPath(alloc, array.items[index], path, depth + 1, out);
            } else |_| {
                for (array.items) |item| {
                    try collectJsonValuesAtPath(alloc, item, path, depth, out);
                }
            }
        },
        else => {},
    }
}

fn collectJsonValueAtPointer(
    alloc: Allocator,
    root: std.json.Value,
    path: []const []const u8,
    out: *std.ArrayListUnmanaged(std.json.Value),
) !void {
    var current = root;
    for (path) |segment| {
        current = switch (current) {
            .object => |object| object.get(segment) orelse return,
            .array => |array| blk: {
                if (!isCanonicalJsonPointerArrayIndex(segment)) return;
                const index = std.fmt.parseInt(usize, segment, 10) catch return;
                if (index >= array.items.len) return;
                break :blk array.items[index];
            },
            else => return,
        };
    }
    try out.append(alloc, current);
}

pub fn isCanonicalJsonPointerArrayIndex(segment: []const u8) bool {
    if (segment.len == 0) return false;
    if (segment.len > 1 and segment[0] == '0') return false;
    for (segment) |char| {
        if (char < '0' or char > '9') return false;
    }
    return true;
}

fn jsonValuesContainTerm(values: []const std.json.Value, term: PatternScalar) bool {
    for (values) |value| {
        if (value == .array) {
            if (jsonValuesContainTerm(value.array.items, term)) return true;
            continue;
        }
        if (pathfact_mod.kindFromJsonValue(value) != term.kind) continue;
        switch (value) {
            .string => |text| if (std.mem.eql(u8, text, term.value)) return true,
            .number_string => |text| if (std.mem.eql(u8, text, term.value)) return true,
            .integer => |number| {
                var buf: [32]u8 = undefined;
                const rendered = std.fmt.bufPrint(&buf, "{}", .{number}) catch continue;
                if (std.mem.eql(u8, rendered, term.value)) return true;
            },
            .float => |number| {
                var buf: [64]u8 = undefined;
                const rendered = std.fmt.bufPrint(&buf, "{d}", .{number}) catch continue;
                if (std.mem.eql(u8, rendered, term.value)) return true;
            },
            .bool => |boolean| {
                if ((boolean and std.mem.eql(u8, term.value, "true")) or (!boolean and std.mem.eql(u8, term.value, "false"))) return true;
            },
            .null => return true,
            .array => unreachable,
            else => {},
        }
    }
    return false;
}

fn jsonValuesContainAnyTerm(values: []const std.json.Value, terms: []const PatternScalar) bool {
    for (terms) |term| {
        if (jsonValuesContainTerm(values, term)) return true;
    }
    return false;
}

fn jsonValuesContainPrefix(values: []const std.json.Value, prefix: []const u8) bool {
    for (values) |value| {
        switch (value) {
            .string => |candidate| {
                if (std.mem.startsWith(u8, candidate, prefix)) return true;
            },
            .array => |array| if (jsonValuesContainPrefix(array.items, prefix)) return true,
            else => {},
        }
    }
    return false;
}

fn jsonValuesContainWildcard(values: []const std.json.Value, pattern: []const u8) bool {
    for (values) |value| {
        switch (value) {
            .string => |candidate| {
                if (wildcardMatch(pattern, candidate)) return true;
            },
            .array => |array| if (jsonValuesContainWildcard(array.items, pattern)) return true,
            else => {},
        }
    }
    return false;
}

fn jsonValuesContainRegexp(alloc: Allocator, values: []const std.json.Value, pattern: []const u8) !bool {
    for (values) |value| {
        switch (value) {
            .string => |candidate| {
                if (try regexMatches(alloc, pattern, candidate)) return true;
            },
            .array => |array| if (try jsonValuesContainRegexp(alloc, array.items, pattern)) return true,
            else => {},
        }
    }
    return false;
}

fn jsonValuesContainCompiledRegexp(values: []const std.json.Value, compiled: *regex_mod.RegexAutomaton) bool {
    for (values) |value| {
        switch (value) {
            .string => |candidate| {
                if (regex_mod.matchesCompiled("", compiled, candidate)) return true;
            },
            .array => |array| if (jsonValuesContainCompiledRegexp(array.items, compiled)) return true,
            else => {},
        }
    }
    return false;
}

fn jsonValuesContainFuzzy(alloc: Allocator, values: []const std.json.Value, fuzzy_query: CompiledPatternFilter.CompiledFuzzy) !bool {
    for (values) |value| {
        switch (value) {
            .string => |candidate| {
                if (!fuzzyPrefixMatches(fuzzy_query.term, candidate, fuzzy_query.prefix_len)) continue;
                if (try fuzzyMatchString(alloc, candidate, fuzzy_query.folded_term, fuzzy_query.max_edits)) return true;
            },
            .array => |array| if (try jsonValuesContainFuzzy(alloc, array.items, fuzzy_query)) return true,
            else => {},
        }
    }
    return false;
}

fn compileFuzzyPredicate(alloc: Allocator, fuzzy_query: std.json.Value) !CompiledPatternFilter.CompiledFuzzy {
    var term: []const u8 = undefined;
    var max_edits: u8 = 1;
    var prefix_len: u8 = 0;
    var auto_fuzzy = false;
    switch (fuzzy_query) {
        .string => |text| term = text,
        .object => |object| {
            const query_value = object.get("query") orelse object.get("value") orelse return error.InvalidArgument;
            if (query_value != .string) return error.InvalidArgument;
            term = query_value.string;
            if (object.get("max_edits")) |edits| {
                max_edits = switch (edits) {
                    .integer => |number| std.math.cast(u8, number) orelse return error.InvalidArgument,
                    .float => |number| blk: {
                        if (!std.math.isFinite(number) or @round(number) != number) return error.InvalidArgument;
                        const parsed: i64 = @intFromFloat(number);
                        break :blk std.math.cast(u8, parsed) orelse return error.InvalidArgument;
                    },
                    else => return error.InvalidArgument,
                };
                if (max_edits > pattern_filter_contract.max_fuzzy_edits) {
                    return error.InvalidArgument;
                }
            }
            if (object.get("prefix_length")) |prefix| {
                prefix_len = switch (prefix) {
                    .integer => |number| std.math.cast(u8, number) orelse return error.InvalidArgument,
                    .float => |number| blk: {
                        if (!std.math.isFinite(number) or @round(number) != number) return error.InvalidArgument;
                        const parsed: i64 = @intFromFloat(number);
                        break :blk std.math.cast(u8, parsed) orelse return error.InvalidArgument;
                    },
                    else => return error.InvalidArgument,
                };
            }
            if (object.get("auto_fuzzy")) |auto| {
                if (auto != .bool) return error.InvalidArgument;
                auto_fuzzy = auto.bool;
            }
        },
        else => return error.InvalidArgument,
    }

    if (auto_fuzzy) {
        max_edits = if (term.len > 5) 2 else if (term.len > 2) 1 else 0;
    }
    return .{
        .term = term,
        .folded_term = try asciiLowerDup(alloc, term),
        .max_edits = max_edits,
        .prefix_len = prefix_len,
    };
}

fn jsonValuesContainNumericRange(values: []const std.json.Value, range_query: std.json.Value) !bool {
    if (range_query != .object) return error.InvalidArgument;
    const min_value = if (range_query.object.get("min")) |value|
        try jsonNumberFromValue(value)
    else
        null;
    const max_value = if (range_query.object.get("max")) |value|
        try jsonNumberFromValue(value)
    else
        null;
    if (min_value == null and max_value == null) return error.InvalidArgument;
    const inclusive_min = if (range_query.object.get("inclusive_min")) |value| blk: {
        if (value != .bool) return error.InvalidArgument;
        break :blk value.bool;
    } else true;
    const inclusive_max = if (range_query.object.get("inclusive_max")) |value| blk: {
        if (value != .bool) return error.InvalidArgument;
        break :blk value.bool;
    } else false;

    for (values) |value| {
        if (value == .array) {
            if (try jsonValuesContainNumericRange(value.array.items, range_query)) return true;
            continue;
        }
        const candidate = jsonNumberFromValue(value) catch null orelse continue;
        if (min_value) |min| {
            if (candidate < min or (!inclusive_min and candidate == min)) continue;
        }
        if (max_value) |max| {
            if (candidate > max or (!inclusive_max and candidate == max)) continue;
        }
        return true;
    }
    return false;
}

const PatternJsonRangeBound = struct {
    value: std.json.Value,
    inclusive: bool,
};

fn jsonValuesContainStandardRange(values: []const std.json.Value, range_query: std.json.Value) !bool {
    if (range_query != .object) return error.InvalidArgument;
    const lower = try standardPatternRangeLowerBound(range_query);
    const upper = try standardPatternRangeUpperBound(range_query);
    if (lower == null and upper == null) return error.InvalidArgument;

    for (values) |value| {
        if (try jsonValueMatchesStandardRange(value, lower, upper)) return true;
    }
    return false;
}

fn isStandardRangeNumber(value: std.json.Value) bool {
    return switch (value) {
        .integer, .float, .number_string => true,
        else => false,
    };
}

fn compareStoredRangeNumber(value: std.json.Value, bound: std.json.Value) !std.math.Order {
    const order = @import("../../../sql/json_order.zig");
    var budget: order.Budget = .{};
    return order.compareRangeNumbers(value, bound, &budget);
}

fn jsonValueMatchesStandardRange(value: std.json.Value, lower: ?PatternJsonRangeBound, upper: ?PatternJsonRangeBound) !bool {
    if (value == .array) {
        for (value.array.items) |item| {
            if (try jsonValueMatchesStandardRange(item, lower, upper)) return true;
        }
        return false;
    }
    const numeric = @import("../../../section/typed_doc_values.zig");
    if (numeric.exactNumericValueFromJson(value)) |candidate| {
        const min = if (lower) |bound| numeric.exactNumericValueFromJson(bound.value) else null;
        const max = if (upper) |bound| numeric.exactNumericValueFromJson(bound.value) else null;
        if ((lower == null or min != null) and (upper == null or max != null)) {
            if (min) |bound| {
                const order = numeric.compareNumericValues(candidate, bound);
                if (order == .lt or (order == .eq and !lower.?.inclusive)) return false;
            }
            if (max) |bound| {
                const order = numeric.compareNumericValues(candidate, bound);
                if (order == .gt or (order == .eq and !upper.?.inclusive)) return false;
            }
            return true;
        }
    }

    // JSON numeric spellings outside the typed domain still have a numeric
    // order. Temporal strings retain their separate date semantics.
    if (isStandardRangeNumber(value) and
        (lower == null or isStandardRangeNumber(lower.?.value)) and
        (upper == null or isStandardRangeNumber(upper.?.value)))
    {
        if (lower) |bound| {
            const order = try compareStoredRangeNumber(value, bound.value);
            if (order == .lt or (order == .eq and !bound.inclusive)) return false;
        }
        if (upper) |bound| {
            const order = try compareStoredRangeNumber(value, bound.value);
            if (order == .gt or (order == .eq and !bound.inclusive)) return false;
        }
        return true;
    }

    // Temporal strings and typed nanosecond columns share one signed order.
    // Ordinary numeric predicates retain scalar comparison; wide integer
    // timestamp representations use the same signed order as temporal strings.
    const temporal_bounds = (if (lower) |bound| bound.value == .string and jsonTemporalNsFromValue(bound.value) != null else false) or
        (if (upper) |bound| bound.value == .string and jsonTemporalNsFromValue(bound.value) != null else false);
    const wide_integer_bounds = (if (lower) |bound| bound.value == .number_string and jsonTemporalNsFromValue(bound.value) != null else false) or
        (if (upper) |bound| bound.value == .number_string and jsonTemporalNsFromValue(bound.value) != null else false);
    if (temporal_bounds or wide_integer_bounds or ((value == .string or value == .number_string) and jsonTemporalNsFromValue(value) != null)) {
        if (jsonTemporalNsFromValue(value)) |candidate| {
            const min = if (lower) |bound| jsonTemporalNsFromValue(bound.value) else null;
            const max = if (upper) |bound| jsonTemporalNsFromValue(bound.value) else null;
            if ((lower == null or min != null) and (upper == null or max != null)) {
                if (min) |ns| if (candidate < ns or (candidate == ns and !lower.?.inclusive)) return false;
                if (max) |ns| if (candidate > ns or (candidate == ns and !upper.?.inclusive)) return false;
                return true;
            }
        }
    }
    if (isStandardRangeNumber(value)) return error.InvalidArgument;

    if (jsonDateNsFromValue(value)) |candidate| {
        const min_value = if (lower) |bound| jsonDateNsFromValue(bound.value) catch null else null;
        const max_value = if (upper) |bound| jsonDateNsFromValue(bound.value) catch null else null;
        if ((min_value != null or max_value != null) and
            (lower == null or min_value != null) and (upper == null or max_value != null))
        {
            if (min_value) |min| if (candidate < min or (!lower.?.inclusive and candidate == min)) return false;
            if (max_value) |max| if (candidate > max or (!upper.?.inclusive and candidate == max)) return false;
            return true;
        }
    } else |_| {}

    // Numeric bounds can match only numeric values or the temporal forms
    // handled above. Never order a stored string against a numeric token.
    if (lower) |bound| if (isStandardRangeNumber(bound.value)) return false;
    if (upper) |bound| if (isStandardRangeNumber(bound.value)) return false;
    if (lower) |bound| if (std.meta.activeTag(value) != std.meta.activeTag(bound.value)) return false;
    if (upper) |bound| if (std.meta.activeTag(value) != std.meta.activeTag(bound.value)) return false;

    var candidate_buf: [64]u8 = undefined;
    const candidate = jsonScalarTermSlice(value, &candidate_buf) catch return false;
    if (lower) |bound| {
        var min_buf: [64]u8 = undefined;
        const min = try jsonScalarTermSlice(bound.value, &min_buf);
        const order = std.mem.order(u8, candidate, min);
        if (order == .lt or (!bound.inclusive and order == .eq)) return false;
    }
    if (upper) |bound| {
        var max_buf: [64]u8 = undefined;
        const max = try jsonScalarTermSlice(bound.value, &max_buf);
        const order = std.mem.order(u8, candidate, max);
        if (order == .gt or (!bound.inclusive and order == .eq)) return false;
    }
    return true;
}

fn standardPatternRangeLowerBound(range_query: std.json.Value) !?PatternJsonRangeBound {
    var found: ?PatternJsonRangeBound = null;
    if (range_query.object.get("gte")) |value| try setPatternJsonRangeBound(&found, value, true);
    if (range_query.object.get("gt")) |value| try setPatternJsonRangeBound(&found, value, false);
    if (range_query.object.get("from")) |value| try setPatternJsonRangeBound(&found, value, try jsonPatternBoolOrDefault(range_query.object.get("include_lower"), true));
    if (range_query.object.get("min")) |value| try setPatternJsonRangeBound(&found, value, try jsonPatternBoolOrDefault(range_query.object.get("inclusive_min"), true));
    return found;
}

fn standardPatternRangeUpperBound(range_query: std.json.Value) !?PatternJsonRangeBound {
    var found: ?PatternJsonRangeBound = null;
    if (range_query.object.get("lte")) |value| try setPatternJsonRangeBound(&found, value, true);
    if (range_query.object.get("lt")) |value| try setPatternJsonRangeBound(&found, value, false);
    if (range_query.object.get("to")) |value| try setPatternJsonRangeBound(&found, value, try jsonPatternBoolOrDefault(range_query.object.get("include_upper"), true));
    if (range_query.object.get("max")) |value| try setPatternJsonRangeBound(&found, value, try jsonPatternBoolOrDefault(range_query.object.get("inclusive_max"), false));
    return found;
}

fn setPatternJsonRangeBound(found: *?PatternJsonRangeBound, value: std.json.Value, inclusive: bool) !void {
    if (found.* != null or value == .null) return error.InvalidArgument;
    found.* = .{ .value = value, .inclusive = inclusive };
}

fn jsonPatternBoolOrDefault(value: ?std.json.Value, default_value: bool) !bool {
    const actual = value orelse return default_value;
    if (actual != .bool) return error.InvalidArgument;
    return actual.bool;
}

// Decode immutable bounds when planning. A projected batch, stored
// document or ordinal column evaluates exactly the same range, including
// timestamp strings, explicit exclusive endpoints and multivalued fields.
const CompiledDateRange = struct {
    start: ?i128,
    end: ?i128,
    inclusive_start: bool,
    inclusive_end: bool,

    fn init(query: std.json.Value) !CompiledDateRange {
        if (query != .object) return error.InvalidArgument;
        // Match structured validation and temporal planning. Falling back
        // to the primary reader cannot drop an unnormalized date bound.
        const start = query.object.get("start_ns") orelse query.object.get("start");
        const end = query.object.get("end_ns") orelse query.object.get("end");
        if (start == null and end == null) return error.InvalidArgument;
        return .{
            .start = if (start) |value| try jsonDateNsFromValue(value) else null,
            .end = if (end) |value| try jsonDateNsFromValue(value) else null,
            .inclusive_start = try jsonPatternBoolOrDefault(query.object.get("inclusive_start"), true),
            .inclusive_end = try jsonPatternBoolOrDefault(query.object.get("inclusive_end"), false),
        };
    }

    fn contains(self: *const CompiledDateRange, candidate: i128) bool {
        if (self.start) |start| {
            if (candidate < start or (!self.inclusive_start and candidate == start)) return false;
        }
        if (self.end) |end| {
            if (candidate > end or (!self.inclusive_end and candidate == end)) return false;
        }
        return true;
    }

    fn matches(self: *const CompiledDateRange, values: []const std.json.Value) bool {
        for (values) |value| {
            if (value == .array) {
                if (self.matches(value.array.items)) return true;
                continue;
            }
            const candidate = jsonDateNsFromValue(value) catch continue;
            if (self.contains(candidate)) return true;
        }
        return false;
    }
};

fn jsonValuesContainBoolField(values: []const std.json.Value, bool_query: std.json.Value) !bool {
    if (bool_query != .object) return error.InvalidArgument;
    const expected = bool_query.object.get("value") orelse return error.InvalidArgument;
    if (expected != .bool) return error.InvalidArgument;
    for (values) |value| {
        if (value == .array) {
            if (try jsonValuesContainBoolField(value.array.items, bool_query)) return true;
            continue;
        }
        if (value == .bool and value.bool == expected.bool) return true;
    }
    return false;
}

fn jsonValuesContainTermRange(values: []const std.json.Value, range_query: std.json.Value) !bool {
    if (range_query != .object) return error.InvalidArgument;
    const min_value = range_query.object.get("min");
    const max_value = range_query.object.get("max");
    if (min_value == null and max_value == null) return error.InvalidArgument;
    const inclusive_min = if (range_query.object.get("inclusive_min")) |value| blk: {
        if (value != .bool) return error.InvalidArgument;
        break :blk value.bool;
    } else true;
    const inclusive_max = if (range_query.object.get("inclusive_max")) |value| blk: {
        if (value != .bool) return error.InvalidArgument;
        break :blk value.bool;
    } else false;

    for (values) |value| {
        if (value == .array) {
            if (try jsonValuesContainTermRange(value.array.items, range_query)) return true;
            continue;
        }
        var candidate_buf: [64]u8 = undefined;
        const candidate = jsonScalarTermSlice(value, &candidate_buf) catch continue;
        if (min_value) |min_raw| {
            var min_buf: [64]u8 = undefined;
            const min = try jsonScalarTermSlice(min_raw, &min_buf);
            const order = std.mem.order(u8, candidate, min);
            if (order == .lt or (!inclusive_min and order == .eq)) continue;
        }
        if (max_value) |max_raw| {
            var max_buf: [64]u8 = undefined;
            const max = try jsonScalarTermSlice(max_raw, &max_buf);
            const order = std.mem.order(u8, candidate, max);
            if (order == .gt or (!inclusive_max and order == .eq)) continue;
        }
        return true;
    }
    return false;
}

fn jsonValuesContainIpRange(values: []const std.json.Value, ip_range: std.json.Value) !bool {
    if (ip_range != .object) return error.InvalidArgument;
    const cidr_value = ip_range.object.get("cidr") orelse return error.InvalidArgument;
    if (cidr_value != .string) return error.InvalidArgument;
    const parsed = parsePatternCIDR(cidr_value.string);
    const exact_ip = if (parsed == null) parsePatternIPv4(cidr_value.string) else null;
    if (parsed == null and exact_ip == null) return error.InvalidArgument;

    for (values) |value| {
        if (value == .array) {
            if (try jsonValuesContainIpRange(value.array.items, ip_range)) return true;
            continue;
        }
        if (value != .string) continue;
        const candidate = parsePatternIPv4(value.string) orelse continue;
        const matched = if (parsed) |cidr|
            ipInPatternRange(candidate, cidr.network, cidr.prefix_len)
        else if (exact_ip) |wanted|
            std.mem.eql(u8, wanted[0..], candidate[0..])
        else
            false;
        if (matched) return true;
    }
    return false;
}

fn jsonValuesContainGeoDistance(values: []const std.json.Value, geo_query: std.json.Value) !bool {
    if (geo_query != .object) return error.InvalidArgument;
    const lon = switch (geo_query.object.get("lon") orelse return error.InvalidArgument) {
        .integer => |value| @as(f64, @floatFromInt(value)),
        .float => |value| value,
        else => return error.InvalidArgument,
    };
    const lat = switch (geo_query.object.get("lat") orelse return error.InvalidArgument) {
        .integer => |value| @as(f64, @floatFromInt(value)),
        .float => |value| value,
        else => return error.InvalidArgument,
    };
    const radius_meters = switch (geo_query.object.get("radius_meters") orelse return error.InvalidArgument) {
        .integer => |value| @as(f64, @floatFromInt(value)),
        .float => |value| value,
        else => return error.InvalidArgument,
    };
    if (!std.math.isFinite(lat) or !std.math.isFinite(lon) or
        !std.math.isFinite(radius_meters) or
        lat < -90.0 or lat > 90.0 or
        lon < -180.0 or lon > 180.0 or
        radius_meters < 0)
    {
        return error.InvalidArgument;
    }
    const center = geo_mod.GeoPoint{ .lat = lat, .lon = lon };
    for (values) |value| {
        const point = jsonGeoPointFromValue(value) catch continue;
        if (geo_mod.haversineDistance(center, point) <= radius_meters) return true;
    }
    return false;
}

fn jsonValuesContainGeoBBox(values: []const std.json.Value, geo_query: std.json.Value) !bool {
    if (geo_query != .object) return error.InvalidArgument;
    const min_lat = switch (geo_query.object.get("min_lat") orelse return error.InvalidArgument) {
        .integer => |value| @as(f64, @floatFromInt(value)),
        .float => |value| value,
        else => return error.InvalidArgument,
    };
    const min_lon = switch (geo_query.object.get("min_lon") orelse return error.InvalidArgument) {
        .integer => |value| @as(f64, @floatFromInt(value)),
        .float => |value| value,
        else => return error.InvalidArgument,
    };
    const max_lat = switch (geo_query.object.get("max_lat") orelse return error.InvalidArgument) {
        .integer => |value| @as(f64, @floatFromInt(value)),
        .float => |value| value,
        else => return error.InvalidArgument,
    };
    const max_lon = switch (geo_query.object.get("max_lon") orelse return error.InvalidArgument) {
        .integer => |value| @as(f64, @floatFromInt(value)),
        .float => |value| value,
        else => return error.InvalidArgument,
    };
    if (!std.math.isFinite(min_lat) or !std.math.isFinite(min_lon) or
        !std.math.isFinite(max_lat) or !std.math.isFinite(max_lon) or
        min_lat < -90.0 or min_lat > 90.0 or max_lat < -90.0 or max_lat > 90.0 or
        min_lon < -180.0 or min_lon > 180.0 or max_lon < -180.0 or max_lon > 180.0 or
        min_lat > max_lat)
    {
        return error.InvalidArgument;
    }
    for (values) |value| {
        const point = jsonGeoPointFromValue(value) catch continue;
        if (point.lat >= min_lat and point.lat <= max_lat and
            geoLongitudeInRange(point.lon, min_lon, max_lon))
        {
            return true;
        }
    }
    return false;
}

fn geoLongitudeInRange(lon: f64, min_lon: f64, max_lon: f64) bool {
    if (min_lon <= max_lon) return lon >= min_lon and lon <= max_lon;
    return lon >= min_lon or lon <= max_lon;
}

fn jsonValuesContainGeoShape(alloc: Allocator, values: []const std.json.Value, geo_query: std.json.Value) !bool {
    if (geo_query != .object) return error.InvalidArgument;
    const relation = if (geo_query.object.get("relation")) |value|
        try parsePatternGeoShapeRelation(value)
    else
        types.GeoShapeRelation.intersects;
    const polygons = try parsePatternGeoShapePolygons(alloc, geo_query);
    defer freePatternGeoPolygons(alloc, polygons);

    for (values) |value| {
        const point = jsonGeoPointFromValue(value) catch continue;
        for (polygons) |polygon| {
            const inside = geo_mod.pointInPolygon(point, polygon);
            const matched = switch (relation) {
                .intersects, .within => inside,
                .contains => false,
            };
            if (matched) return true;
        }
    }
    return false;
}

fn jsonNumberFromValue(value: std.json.Value) !f64 {
    // Lake columns carry IEEE non-finite values that JSON documents cannot
    // spell. The matcher compares them unordered, and kernels decline
    // non-finite bounds; doc-value parsing below stays finite-only.
    if (value == .float and !std.math.isFinite(value.float)) return value.float;
    const column = @import("../../../section/typed_doc_values.zig");
    return column.numericValueAsF64(column.numericValueFromJson(value) orelse return error.InvalidArgument);
}

fn jsonI64FromValue(value: std.json.Value) !i64 {
    return switch (value) {
        .integer => |number| std.math.cast(i64, number) orelse error.InvalidArgument,
        .float => |number| blk: {
            if (!std.math.isFinite(number) or @round(number) != number) return error.InvalidArgument;
            break :blk std.math.cast(i64, @as(i128, @intFromFloat(number))) orelse error.InvalidArgument;
        },
        else => error.InvalidArgument,
    };
}

fn jsonU64FromValue(value: std.json.Value) !u64 {
    const u64_exclusive_upper_f64: f64 = 18_446_744_073_709_551_616.0;
    return switch (value) {
        .integer => |number| std.math.cast(u64, number) orelse error.InvalidArgument,
        .float => |number| blk: {
            if (!std.math.isFinite(number) or @round(number) != number or
                number < 0 or number >= u64_exclusive_upper_f64) return error.InvalidArgument;
            break :blk @intFromFloat(number);
        },
        .number_string => |text| std.fmt.parseInt(u64, text, 10) catch error.InvalidArgument,
        else => error.InvalidArgument,
    };
}

pub fn jsonTemporalNsFromValue(value: std.json.Value) ?i128 {
    return @import("../../../datetime.zig").rangeNanoseconds(value);
}

pub fn jsonDateNsFromValue(value: std.json.Value) !i128 {
    return switch (value) {
        .float => try jsonU64FromValue(value), // retain legacy integral-float admission
        .string => |text| @import("../../../datetime.zig").parseDateTimeToSignedNs(text) orelse error.InvalidArgument,
        else => jsonTemporalNsFromValue(value) orelse error.InvalidArgument,
    };
}

fn jsonScalarTermSlice(value: std.json.Value, buf: []u8) ![]const u8 {
    return switch (value) {
        .string => |text| text,
        .integer => |number| try std.fmt.bufPrint(buf, "{}", .{number}),
        .float => |number| try std.fmt.bufPrint(buf, "{d}", .{number}),
        .number_string => |text| text,
        .bool => |boolean| if (boolean) "true" else "false",
        .null => "null",
        else => error.InvalidArgument,
    };
}

const PatternCIDRParsed = struct { network: [4]u8, prefix_len: u8 };

fn parsePatternCIDR(cidr: []const u8) ?PatternCIDRParsed {
    const slash_pos = std.mem.indexOfScalar(u8, cidr, '/') orelse return null;
    const ip = parsePatternIPv4(cidr[0..slash_pos]) orelse return null;
    const prefix_len = std.fmt.parseInt(u8, cidr[slash_pos + 1 ..], 10) catch return null;
    if (prefix_len > 32) return null;
    const mask = patternIpMask(prefix_len);
    return .{
        .network = .{ ip[0] & mask[0], ip[1] & mask[1], ip[2] & mask[2], ip[3] & mask[3] },
        .prefix_len = prefix_len,
    };
}

fn parsePatternIPv4(s: []const u8) ?[4]u8 {
    var octets: [4]u8 = undefined;
    var it = std.mem.splitScalar(u8, s, '.');
    for (&octets) |*o| {
        const part = it.next() orelse return null;
        o.* = std.fmt.parseInt(u8, part, 10) catch return null;
    }
    if (it.next() != null) return null;
    return octets;
}

fn patternIpMask(prefix_len: u8) [4]u8 {
    if (prefix_len == 0) return .{ 0, 0, 0, 0 };
    if (prefix_len >= 32) return .{ 0xff, 0xff, 0xff, 0xff };
    const shift: u5 = @intCast(32 - prefix_len);
    const mask: u32 = ~@as(u32, 0) << shift;
    return .{
        @intCast((mask >> 24) & 0xff),
        @intCast((mask >> 16) & 0xff),
        @intCast((mask >> 8) & 0xff),
        @intCast(mask & 0xff),
    };
}

fn ipInPatternRange(ip: [4]u8, network: [4]u8, prefix_len: u8) bool {
    const mask = patternIpMask(prefix_len);
    return (ip[0] & mask[0]) == network[0] and
        (ip[1] & mask[1]) == network[1] and
        (ip[2] & mask[2]) == network[2] and
        (ip[3] & mask[3]) == network[3];
}

fn jsonGeoPointFromValue(value: std.json.Value) !geo_mod.GeoPoint {
    if (value != .object) return error.InvalidArgument;
    return .{
        .lon = switch (value.object.get("lon") orelse return error.InvalidArgument) {
            .integer => |v| @floatFromInt(v),
            .float => |v| v,
            else => return error.InvalidArgument,
        },
        .lat = switch (value.object.get("lat") orelse return error.InvalidArgument) {
            .integer => |v| @floatFromInt(v),
            .float => |v| v,
            else => return error.InvalidArgument,
        },
    };
}

fn parsePatternGeoShapePolygons(alloc: Allocator, value: std.json.Value) ![]const []const geo_mod.GeoPoint {
    if (value.object.get("polygons")) |polygons_value| {
        if (polygons_value != .array or polygons_value.array.items.len == 0) return error.InvalidArgument;
        var polygons = try alloc.alloc([]const geo_mod.GeoPoint, polygons_value.array.items.len);
        var initialized: usize = 0;
        errdefer {
            for (polygons[0..initialized]) |polygon| alloc.free(polygon);
            alloc.free(polygons);
        }
        for (polygons_value.array.items, 0..) |item, i| {
            polygons[i] = try parsePatternGeoPointArray(alloc, item);
            initialized += 1;
        }
        return polygons;
    }
    if (value.object.get("polygon")) |polygon_value| {
        var polygons = try alloc.alloc([]const geo_mod.GeoPoint, 1);
        errdefer alloc.free(polygons);
        polygons[0] = try parsePatternGeoPointArray(alloc, polygon_value);
        return polygons;
    }
    return error.InvalidArgument;
}

fn parsePatternGeoShapeRelation(value: std.json.Value) !types.GeoShapeRelation {
    if (value != .string) return error.InvalidArgument;
    if (std.mem.eql(u8, value.string, "intersects")) return .intersects;
    if (std.mem.eql(u8, value.string, "within")) return .within;
    if (std.mem.eql(u8, value.string, "contains")) return .contains;
    return error.InvalidArgument;
}

fn parsePatternGeoPointArray(alloc: Allocator, value: std.json.Value) ![]const geo_mod.GeoPoint {
    if (value != .array or value.array.items.len < 3) return error.InvalidArgument;
    var points = try alloc.alloc(geo_mod.GeoPoint, value.array.items.len);
    errdefer alloc.free(points);
    for (value.array.items, 0..) |item, i| {
        points[i] = try jsonGeoPointFromValue(item);
    }
    if (std.meta.eql(points[0], points[points.len - 1])) return points;
    var closed = try alloc.alloc(geo_mod.GeoPoint, points.len + 1);
    @memcpy(closed[0..points.len], points);
    closed[points.len] = points[0];
    alloc.free(points);
    return closed;
}

fn freePatternGeoPolygons(alloc: Allocator, polygons: []const []const geo_mod.GeoPoint) void {
    for (polygons) |polygon| alloc.free(polygon);
    alloc.free(polygons);
}

pub fn parsePatternRfc3339ToNs(text: []const u8) !?u64 {
    return rfc3339.parseToUnixNs(text);
}

fn wildcardMatch(pattern: []const u8, text: []const u8) bool {
    return wildcard_mod.match(pattern, text);
}

fn regexMatches(alloc: Allocator, pattern: []const u8, candidate: []const u8) !bool {
    var regex = try regex_mod.compile(alloc, pattern);
    defer regex.deinit();
    return regex_mod.matchesCompiled(pattern, &regex, candidate);
}

fn fuzzyMatchString(alloc: Allocator, candidate: []const u8, folded_term: []const u8, max_edits: u8) !bool {
    if (candidate.len == 0 or folded_term.len == 0) return std.mem.eql(u8, candidate, folded_term);

    const folded_candidate = try asciiLowerDup(alloc, candidate);
    defer alloc.free(folded_candidate);

    var automaton = levenshtein_mod.LevenshteinAutomaton{
        .term = folded_term,
        .max_distance = max_edits,
        .alloc = alloc,
    };
    defer automaton.deinit();

    var state = automaton.automaton().start();
    for (folded_candidate) |b| {
        state = automaton.automaton().accept(state, b);
        if (!automaton.automaton().canMatch(state)) return false;
    }
    return automaton.automaton().isMatch(state);
}

fn fuzzyPrefixMatches(term: []const u8, candidate: []const u8, prefix_len: u8) bool {
    if (prefix_len == 0) return true;
    const prefix: usize = @intCast(prefix_len);
    if (term.len < prefix or candidate.len < prefix) return false;
    return std.mem.eql(u8, term[0..prefix], candidate[0..prefix]);
}

fn asciiLowerDup(alloc: Allocator, input: []const u8) ![]u8 {
    const out = try alloc.dupe(u8, input);
    for (out) |*b| {
        if (b.* >= 'A' and b.* <= 'Z') b.* += 'a' - 'A';
    }
    return out;
}

pub fn resolveGraphSelectorFromSets(
    alloc: Allocator,
    selector: graph_query_mod.NodeSelector,
    named_sets: []const NamedResultSet,
    doc_set_resolver: DocSetDocIdResolver,
) ![][]u8 {
    return switch (selector) {
        .keys => |keys| resolveGraphSelector(alloc, .{ .keys = keys }, null),
        .identities => |identities| resolveGraphSelectorScoped(alloc, .{ .identities = identities }, null, doc_set_resolver.allow_qualified_identities),
        .result_ref => |result_ref| blk: {
            const set = findNamedSetByRef(named_sets, result_ref.ref) orelse return error.GraphResultRefNotImplemented;
            if (result_ref.binding) |binding| {
                const graph_result = set.graph_result orelse return error.InvalidQueryRequest;
                if (result_ref.limit == 0 and
                    (graph_result.truncated or @as(u64, graph_result.total_hits) > graph_result.matches.len))
                    return error.UnsupportedQueryRequest;
                break :blk try resolveMatchBindingKeys(alloc, graph_result.matches, binding, result_ref.limit);
            }
            if (set.member_ids) |ids| {
                const count = if (result_ref.limit == 0) ids.len else @min(result_ref.limit, ids.len);
                break :blk try cloneOwnedStringSlice(alloc, ids[0..count]);
            }
            if (set.graph_result) |graph_result| {
                if (graph_result.aggregates.len > 0) return error.InvalidQueryRequest;
                // Non-pattern graph operations expose their composable output
                // through typed nodes. Resolve those directly so hydration and
                // source-table doc-set projections cannot erase provenance.
                if (graph_result.matches.len == 0) {
                    if (result_ref.limit == 0 and
                        (graph_result.truncated or @as(u64, graph_result.total_hits) > graph_result.nodes.len))
                        return error.UnsupportedQueryRequest;
                    break :blk try resolveTableLocalGraphNodeKeys(
                        alloc,
                        graph_result.nodes,
                        result_ref.limit,
                    );
                }
            }
            if (result_ref.limit == 0) {
                if (set.resolved_doc_set_complete) if (set.resolved_doc_set) |resolved_doc_set| {
                    if (resolved_doc_set.* == .all) if (doc_set_resolver.enumerate_visible) |enumerate| if (doc_set_resolver.budget) |budget| {
                        break :blk try enumerate(doc_set_resolver.ctx, alloc, doc_set_resolver.request orelse return error.InvalidArgument, budget);
                    };
                    const resolve = doc_set_resolver.func orelse return error.UnsupportedQueryRequest;
                    const doc_ids = (try resolve(
                        doc_set_resolver.ctx,
                        alloc,
                        resolved_doc_set,
                        doc_set_resolver.identity_read_generation,
                    )) orelse return error.UnsupportedQueryRequest;
                    break :blk doc_ids;
                };
                if (@as(u64, set.total_hits) > set.hits.len) return error.UnsupportedQueryRequest;
            }
            const count: usize = if (result_ref.limit == 0) set.hits.len else @min(set.hits.len, result_ref.limit);
            var duped = try alloc.alloc([]u8, count);
            var initialized: usize = 0;
            errdefer {
                for (duped[0..initialized]) |key| alloc.free(key);
                alloc.free(duped);
            }
            for (set.hits[0..count], 0..) |hit, i| {
                duped[i] = try alloc.dupe(u8, hit.id);
                initialized += 1;
            }
            break :blk duped;
        },
    };
}

fn resolveMatchBindingKeys(
    alloc: Allocator,
    matches: []const types.GraphPatternMatch,
    alias: []const u8,
    limit: u32,
) ![][]u8 {
    var keys = std.ArrayListUnmanaged([]u8).empty;
    errdefer {
        for (keys.items) |key| alloc.free(key);
        keys.deinit(alloc);
    }
    var seen = std.StringHashMapUnmanaged(void).empty;
    defer seen.deinit(alloc);

    for (matches) |match| {
        for (match.bindings) |binding| {
            if (!std.mem.eql(u8, binding.alias, alias)) continue;
            if (binding.node.table != null) return error.UnsupportedQueryRequest;
            if (seen.contains(binding.node.key)) continue;
            const key = try alloc.dupe(u8, binding.node.key);
            errdefer alloc.free(key);
            try seen.put(alloc, key, {});
            try keys.append(alloc, key);
            if (limit > 0 and keys.items.len >= limit) return try keys.toOwnedSlice(alloc);
            break;
        }
    }
    return try keys.toOwnedSlice(alloc);
}

fn resolveTableLocalGraphNodeKeys(
    alloc: Allocator,
    nodes: []const graph_query_mod.GraphResultNode,
    limit: u32,
) ![][]u8 {
    var keys = std.ArrayListUnmanaged([]u8).empty;
    errdefer {
        for (keys.items) |key| alloc.free(key);
        keys.deinit(alloc);
    }
    var seen = std.StringHashMapUnmanaged(void).empty;
    defer seen.deinit(alloc);

    for (nodes) |node| {
        if (node.table != null) return error.UnsupportedQueryRequest;
        if (seen.contains(node.key)) continue;
        const key = try alloc.dupe(u8, node.key);
        errdefer alloc.free(key);
        try seen.put(alloc, key, {});
        try keys.append(alloc, key);
        if (limit > 0 and keys.items.len >= limit) break;
    }
    return try keys.toOwnedSlice(alloc);
}

fn findNamedSet(named_sets: []const NamedResultSet, name: []const u8) ?NamedResultSet {
    for (named_sets) |set| {
        if (std.mem.eql(u8, set.name, name)) return set;
    }
    return null;
}

pub fn findNamedSetByRef(named_sets: []const NamedResultSet, ref: []const u8) ?NamedResultSet {
    if (findNamedSet(named_sets, ref)) |set| return set;
    if (std.mem.eql(u8, ref, "$query_results")) return findNamedSet(named_sets, "$fused_results");
    if (std.mem.eql(u8, ref, "$full_text_results")) return findNamedSet(named_sets, "full_text");
    if (std.mem.eql(u8, ref, "$embeddings_results")) return findNamedSet(named_sets, "$embeddings_results");
    if (std.mem.startsWith(u8, ref, "$full_text_results.")) {
        return findNamedSet(named_sets, ref["$full_text_results.".len..]);
    }
    if (std.mem.startsWith(u8, ref, "$aknn_results.")) {
        return findNamedSet(named_sets, ref["$aknn_results.".len..]);
    }
    if (std.mem.startsWith(u8, ref, "$graph_results.")) {
        return findNamedSet(named_sets, ref["$graph_results.".len..]);
    }
    if (std.mem.startsWith(u8, ref, "$retriever_results.")) {
        return findNamedSet(named_sets, ref["$retriever_results.".len..]);
    }
    return null;
}

test "graph result refs select one MATCH binding without duplicate seeds" {
    const alloc = std.testing.allocator;
    var bindings_a = [_]types.GraphPatternBinding{.{
        .alias = @constCast("post"),
        .node = .{ .key = "post:1", .depth = 0, .distance = 0, .path = null, .path_edges = null },
    }};
    var bindings_b = [_]types.GraphPatternBinding{.{
        .alias = @constCast("post"),
        .node = .{ .key = "post:1", .depth = 0, .distance = 0, .path = null, .path_edges = null },
    }};
    var matches = [_]types.GraphPatternMatch{
        .{ .bindings = &bindings_a, .path = &.{} },
        .{ .bindings = &bindings_b, .path = &.{} },
    };
    var result = types.GraphSearchResult{
        .name = @constCast("matched"),
        .matches = &matches,
        .hits = &.{},
        .total_hits = 2,
    };
    const sets = [_]NamedResultSet{.{
        .name = "matched",
        .hits = &.{},
        .total_hits = 2,
        .graph_result = &result,
    }};
    const keys = try resolveGraphSelectorFromSets(
        alloc,
        .{ .result_ref = .{ .ref = "$graph_results.matched", .binding = "post" } },
        &sets,
        .{},
    );
    defer {
        for (keys) |key| alloc.free(key);
        alloc.free(keys);
    }
    try std.testing.expectEqual(@as(usize, 1), keys.len);
    try std.testing.expectEqualStrings("post:1", keys[0]);
}

test "graph node result refs deduplicate before applying limit" {
    const alloc = std.testing.allocator;
    const nodes = [_]graph_query_mod.GraphResultNode{
        .{ .key = "doc:a", .depth = 0, .distance = 0, .path = null, .path_edges = null },
        .{ .key = "doc:a", .depth = 1, .distance = 1, .path = null, .path_edges = null },
        .{ .key = "doc:b", .depth = 1, .distance = 1, .path = null, .path_edges = null },
    };
    const keys = try resolveTableLocalGraphNodeKeys(alloc, &nodes, 2);
    defer {
        for (keys) |key| alloc.free(key);
        alloc.free(keys);
    }

    try std.testing.expectEqual(@as(usize, 2), keys.len);
    try std.testing.expectEqualStrings("doc:a", keys[0]);
    try std.testing.expectEqualStrings("doc:b", keys[1]);
}

test "jsonDocMatchesPatternFilter supports stored structured filters" {
    const alloc = std.testing.allocator;

    var parsed_bool = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"bool_field":{"field":"published","value":true}}
    , .{});
    defer parsed_bool.deinit();

    var parsed_term_range = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"term_range":{"field":"tag","min":"m","max":"z","inclusive_min":true,"inclusive_max":false}}
    , .{});
    defer parsed_term_range.deinit();

    var parsed_standard_range = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"range":{"score":{"gte":2.0,"lt":10.0}}}
    , .{});
    defer parsed_standard_range.deinit();

    var parsed_field_value_prefix = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"prefix":{"field":"tag","role":"measure","value":"man"}}
    , .{});
    defer parsed_field_value_prefix.deinit();

    var parsed_terms = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"terms":{"field":"tag","values":["missing","mango"]}}
    , .{});
    defer parsed_terms.deinit();

    var parsed_field_value_fuzzy = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"fuzzy":{"field":"tag","role":"measure","query":"mengo","max_edits":1,"prefix_length":1}}
    , .{});
    defer parsed_field_value_fuzzy.deinit();

    var parsed_ip_range = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"ip_range":{"field":"ip","cidr":"10.0.0.0/8"}}
    , .{});
    defer parsed_ip_range.deinit();

    var parsed_geo_distance = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"geo_distance":{"field":"location","lon":-122.4194,"lat":37.7749,"radius_meters":2000}}
    , .{});
    defer parsed_geo_distance.deinit();

    var parsed_geo_bbox = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"geo_bbox":{"field":"location","min_lat":37.70,"min_lon":-122.50,"max_lat":37.80,"max_lon":-122.40}}
    , .{});
    defer parsed_geo_bbox.deinit();

    var parsed_wrapped_geo_bbox = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"geo_bbox":{"field":"location","min_lat":-1.0,"min_lon":179.5,"max_lat":1.0,"max_lon":-179.5}}
    , .{});
    defer parsed_wrapped_geo_bbox.deinit();

    var parsed_geo_shape = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"geo_shape":{"field":"location","polygon":[{"lon":-122.50,"lat":37.70},{"lon":-122.40,"lat":37.70},{"lon":-122.40,"lat":37.80},{"lon":-122.50,"lat":37.80}]}}
    , .{});
    defer parsed_geo_shape.deinit();

    var parsed_geo_shape_contains = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"geo_shape":{"field":"location","relation":"contains","polygon":[{"lon":-122.50,"lat":37.70},{"lon":-122.40,"lat":37.70},{"lon":-122.40,"lat":37.80},{"lon":-122.50,"lat":37.80}]}}
    , .{});
    defer parsed_geo_shape_contains.deinit();

    var parsed_doc_ids = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"doc_id":["doc:a","doc:b"]}
    , .{});
    defer parsed_doc_ids.deinit();

    var parsed_path_exists = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"exists":{"path":"meta.deleted_at"}}
    , .{});
    defer parsed_path_exists.deinit();

    var parsed_path_term_bool = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"term":{"path":"meta.archived","value":false}}
    , .{});
    defer parsed_path_term_bool.deinit();

    var parsed_terms_with_null = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"terms":{"path":"meta.optional","values":["missing",null]}}
    , .{});
    defer parsed_terms_with_null.deinit();

    var parsed_bool_with_filter = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"bool":{"must":[{"term":{"published":true}}],"filter":[{"term":{"tag":"mango"}}]}}
    , .{});
    defer parsed_bool_with_filter.deinit();

    var parsed_bool_with_filter_miss = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"bool":{"must":[{"term":{"published":true}}],"filter":[{"term":{"tag":"missing"}}]}}
    , .{});
    defer parsed_bool_with_filter_miss.deinit();

    var parsed_geo_doc = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"published":true,"tag":"mango","score":5.0,"ip":"10.1.2.3","location":{"lon":-122.4194,"lat":37.7749},"meta":{"deleted_at":"2026-01-01T00:00:00Z","archived":false,"optional":null}}
    , .{});
    defer parsed_geo_doc.deinit();

    var parsed_wrapped_geo_doc = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"location":{"lon":179.8,"lat":0.0}}
    , .{});
    defer parsed_wrapped_geo_doc.deinit();

    try std.testing.expect(try jsonDocMatchesPatternFilter(alloc, "doc:b", parsed_geo_doc.value, parsed_bool.value));
    try std.testing.expect(try jsonDocMatchesPatternFilter(alloc, "doc:b", parsed_geo_doc.value, parsed_term_range.value));
    try std.testing.expect(try jsonDocMatchesPatternFilter(alloc, "doc:b", parsed_geo_doc.value, parsed_standard_range.value));
    try std.testing.expect(try jsonDocMatchesPatternFilter(alloc, "doc:b", parsed_geo_doc.value, parsed_field_value_prefix.value));
    try std.testing.expect(try jsonDocMatchesPatternFilter(alloc, "doc:b", parsed_geo_doc.value, parsed_terms.value));
    try std.testing.expect(try jsonDocMatchesPatternFilter(alloc, "doc:b", parsed_geo_doc.value, parsed_field_value_fuzzy.value));
    try std.testing.expect(try jsonDocMatchesPatternFilter(alloc, "doc:b", parsed_geo_doc.value, parsed_ip_range.value));
    try std.testing.expect(try jsonDocMatchesPatternFilter(alloc, "doc:b", parsed_geo_doc.value, parsed_geo_distance.value));
    try std.testing.expect(try jsonDocMatchesPatternFilter(alloc, "doc:b", parsed_geo_doc.value, parsed_geo_bbox.value));
    try std.testing.expect(try jsonDocMatchesPatternFilter(alloc, "doc:wrapped", parsed_wrapped_geo_doc.value, parsed_wrapped_geo_bbox.value));
    try std.testing.expect(try jsonDocMatchesPatternFilter(alloc, "doc:b", parsed_geo_doc.value, parsed_geo_shape.value));
    try std.testing.expect(!(try jsonDocMatchesPatternFilter(alloc, "doc:b", parsed_geo_doc.value, parsed_geo_shape_contains.value)));
    try std.testing.expect(try jsonDocMatchesPatternFilter(alloc, "doc:b", parsed_geo_doc.value, parsed_doc_ids.value));
    try std.testing.expect(try jsonDocMatchesPatternFilter(alloc, "doc:b", parsed_geo_doc.value, parsed_path_exists.value));
    try std.testing.expect(try jsonDocMatchesPatternFilter(alloc, "doc:b", parsed_geo_doc.value, parsed_path_term_bool.value));
    try std.testing.expect(try jsonDocMatchesPatternFilter(alloc, "doc:b", parsed_geo_doc.value, parsed_terms_with_null.value));
    try std.testing.expect(try jsonDocMatchesPatternFilter(alloc, "doc:b", parsed_geo_doc.value, parsed_bool_with_filter.value));
    try std.testing.expect(!(try jsonDocMatchesPatternFilter(alloc, "doc:b", parsed_geo_doc.value, parsed_bool_with_filter_miss.value)));

    var compiled_arena = std.heap.ArenaAllocator.init(alloc);
    defer compiled_arena.deinit();
    const compiled = try compilePatternFilter(compiled_arena.allocator(), parsed_bool_with_filter.value);
    try std.testing.expect(compiled == .bool_query);
    try std.testing.expectEqual(@as(usize, 2), compiled.bool_query.must.len);
    try std.testing.expect(try compiled.matches(alloc, "doc:b", parsed_geo_doc.value));
}

test "stored date filters preserve the full unsigned Unix-nanosecond domain" {
    const alloc = std.testing.allocator;
    var doc = try std.json.parseFromSlice(
        std.json.Value,
        alloc,
        \\{"created_at":"2300-01-01T00:00:00Z"}
    ,
        .{},
    );
    defer doc.deinit();
    var filter = try std.json.parseFromSlice(
        std.json.Value,
        alloc,
        \\{"date_range":{"path":"/created_at","start_ns":10413792000000000000}}
    ,
        .{},
    );
    defer filter.deinit();

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const compiled = try compilePatternFilter(arena.allocator(), filter.value);
    try std.testing.expect(try compiled.matches(alloc, "doc:future", doc.value));
}

test "compiled stored filters preserve bool thresholds and reject unsafe leaves" {
    const alloc = std.testing.allocator;
    var doc = try std.json.parseFromSlice(
        std.json.Value,
        alloc,
        \\{"tenant":"acme","tier":"gold","region":"west","score":5}
    ,
        .{},
    );
    defer doc.deinit();

    var threshold = try std.json.parseFromSlice(
        std.json.Value,
        alloc,
        \\{"bool":{"should":[{"term":{"tier":"gold"}},{"term":{"region":"west"}},{"term":{"tenant":"other"}}],"minimum_should_match":2}}
    ,
        .{},
    );
    defer threshold.deinit();
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const compiled_threshold = try compilePatternFilter(arena.allocator(), threshold.value);
    try std.testing.expectEqual(@as(usize, 2), compiled_threshold.bool_query.min_should);
    try std.testing.expect(try compiled_threshold.matches(alloc, "doc:a", doc.value));

    var required_with_optional_should = try std.json.parseFromSlice(
        std.json.Value,
        alloc,
        \\{"bool":{"must":[{"term":{"tenant":"acme"}}],"should":[{"term":{"tier":"missing"}}]}}
    ,
        .{},
    );
    defer required_with_optional_should.deinit();
    const compiled_optional = try compilePatternFilter(
        arena.allocator(),
        required_with_optional_should.value,
    );
    try std.testing.expectEqual(@as(usize, 0), compiled_optional.bool_query.min_should);
    try std.testing.expect(try compiled_optional.matches(alloc, "doc:a", doc.value));

    var pure_should_zero = try std.json.parseFromSlice(
        std.json.Value,
        alloc,
        \\{"bool":{"should":[{"term":{"tier":"missing"}}],"minimum_should_match":0}}
    ,
        .{},
    );
    defer pure_should_zero.deinit();
    const compiled_pure_should = try compilePatternFilter(
        arena.allocator(),
        pure_should_zero.value,
    );
    try std.testing.expectEqual(@as(usize, 1), compiled_pure_should.bool_query.min_should);
    try std.testing.expect(!(try compiled_pure_should.matches(alloc, "doc:a", doc.value)));

    inline for ([_]struct {
        encoded: []const u8,
        expected: anyerror,
    }{
        .{
            .encoded =
            \\{"term":{"tier":"gold"},"range":{"score":{"gte":1}}}
            ,
            .expected = error.InvalidArgument,
        },
        .{
            .encoded =
            \\{"range":{"score":{"gte":null}}}
            ,
            .expected = error.InvalidArgument,
        },
        .{
            .encoded =
            \\{"range":{"score":{"from":1,"include_lower":"yes"}}}
            ,
            .expected = error.InvalidArgument,
        },
        .{
            .encoded =
            \\{"fuzzy":{"field":"tier","query":"gold","max_edits":3}}
            ,
            .expected = error.InvalidArgument,
        },
        .{
            .encoded =
            \\{"match":{"path":"tier","text":"gold","analyzer":"keyword"}}
            ,
            .expected = error.UnsupportedQueryRequest,
        },
        .{
            .encoded =
            \\{"match":{"path":"tier","text":"gold"}}
            ,
            .expected = error.UnsupportedQueryRequest,
        },
        .{
            .encoded =
            \\{"bool":{"must":[{"term":{"tenant":"acme"}}],"should":[{"numeric_range":{"min":1}}],"minimum_should_match":0}}
            ,
            .expected = error.InvalidArgument,
        },
        .{
            .encoded =
            \\{"bool":{"must":[{"term":{"tenant":"acme"}}],"should":[{"date_range":{"start_ns":1}}],"minimum_should_match":0}}
            ,
            .expected = error.InvalidArgument,
        },
        .{
            .encoded =
            \\{"bool":{"must":[{"term":{"tenant":"acme"}}],"should":[{"bool_field":{"path":"published","value":"true"}}],"minimum_should_match":0}}
            ,
            .expected = error.InvalidArgument,
        },
        .{
            .encoded =
            \\{"bool":{"must":[{"term":{"tenant":"acme"}}],"should":[{"geo_distance":{"path":"location","lat":91,"lon":0,"distance_m":100}}],"minimum_should_match":0}}
            ,
            .expected = error.InvalidArgument,
        },
    }) |case| {
        var parsed = try std.json.parseFromSlice(
            std.json.Value,
            alloc,
            case.encoded,
            .{},
        );
        defer parsed.deinit();
        try std.testing.expectError(
            case.expected,
            compilePatternFilter(arena.allocator(), parsed.value),
        );
    }

    var deeply_nested = std.ArrayListUnmanaged(u8).empty;
    defer deeply_nested.deinit(alloc);
    for (0..pattern_filter_max_tree_depth) |_| {
        try deeply_nested.appendSlice(alloc, "{\"conjuncts\":[");
    }
    try deeply_nested.appendSlice(alloc, "{\"match_all\":{}}");
    for (0..pattern_filter_max_tree_depth) |_| {
        try deeply_nested.appendSlice(alloc, "]}");
    }
    var parsed_deeply_nested = try std.json.parseFromSlice(
        std.json.Value,
        alloc,
        deeply_nested.items,
        .{},
    );
    defer parsed_deeply_nested.deinit();
    try std.testing.expectError(
        error.InvalidArgument,
        compilePatternFilter(arena.allocator(), parsed_deeply_nested.value),
    );

    var oversized_children = std.json.Array.init(alloc);
    defer oversized_children.deinit();
    try oversized_children.ensureTotalCapacity(pattern_filter_max_tree_nodes + 1);
    for (0..pattern_filter_max_tree_nodes + 1) |_| {
        try oversized_children.append(.{ .object = std.json.ObjectMap.empty });
    }
    var oversized_root = std.json.ObjectMap.empty;
    defer oversized_root.deinit(alloc);
    try oversized_root.put(
        alloc,
        "conjuncts",
        .{ .array = oversized_children },
    );
    try std.testing.expectError(
        error.InvalidArgument,
        compilePatternFilter(
            arena.allocator(),
            .{ .object = oversized_root },
        ),
    );
}

test "compiled stored filters honor canonical JSON pointer fields and escapes" {
    const alloc = std.testing.allocator;
    var doc = try std.json.parseFromSlice(
        std.json.Value,
        alloc,
        \\{"meta":{"tier":"gold","a/b":{"~key":"escaped"}},"items":[{"role":"admin"},{"role":"reader"}],"/meta/tier":"literal"}
    ,
        .{},
    );
    defer doc.deinit();

    inline for ([_]struct {
        encoded: []const u8,
        expected: bool,
    }{
        .{
            .encoded =
            \\{"term":{"path":"/meta/tier","value":"gold"}}
            ,
            .expected = true,
        },
        .{
            .encoded =
            \\{"term":{"path":"/meta/a~1b/~0key","value":"escaped"}}
            ,
            .expected = true,
        },
        .{
            .encoded =
            \\{"term":{"field":"/meta/tier","value":"gold"}}
            ,
            .expected = true,
        },
        .{
            .encoded =
            \\{"term":{"/meta/tier":"gold"}}
            ,
            .expected = true,
        },
        .{
            .encoded =
            \\{"term":{"path":"/meta/a~2b","value":"escaped"}}
            ,
            .expected = false,
        },
        .{
            .encoded =
            \\{"term":{"path":"/items/0/role","value":"admin"}}
            ,
            .expected = true,
        },
        .{
            .encoded =
            \\{"term":{"path":"/items/role","value":"admin"}}
            ,
            .expected = false,
        },
        .{
            .encoded =
            \\{"term":{"path":"/items/01/role","value":"reader"}}
            ,
            .expected = false,
        },
        .{
            .encoded =
            \\{"term":{"field":"items.role","value":"admin"}}
            ,
            .expected = true,
        },
    }) |case| {
        var parsed = try std.json.parseFromSlice(
            std.json.Value,
            alloc,
            case.encoded,
            .{},
        );
        defer parsed.deinit();
        if (std.mem.indexOf(u8, case.encoded, "~2") != null) {
            try std.testing.expectError(
                error.InvalidArgument,
                jsonDocMatchesPatternFilter(
                    alloc,
                    "doc:pointer",
                    doc.value,
                    parsed.value,
                ),
            );
        } else {
            try std.testing.expectEqual(
                case.expected,
                try jsonDocMatchesPatternFilter(
                    alloc,
                    "doc:pointer",
                    doc.value,
                    parsed.value,
                ),
            );
        }
    }
}

test "stored term filters preserve JSON scalar kinds" {
    const alloc = std.testing.allocator;
    var doc = try std.json.parseFromSlice(
        std.json.Value,
        alloc,
        \\{"string_true":"true","bool_true":true,"string_one":"1","number_one":1,"string_null":"null","null_value":null,"mixed":["1",1,false]}
    ,
        .{},
    );
    defer doc.deinit();

    inline for ([_]struct {
        encoded: []const u8,
        expected: bool,
    }{
        .{ .encoded = "{\"term\":{\"string_true\":\"true\"}}", .expected = true },
        .{ .encoded = "{\"term\":{\"string_true\":true}}", .expected = false },
        .{ .encoded = "{\"term\":{\"bool_true\":true}}", .expected = true },
        .{ .encoded = "{\"term\":{\"bool_true\":\"true\"}}", .expected = false },
        .{ .encoded = "{\"term\":{\"string_one\":1}}", .expected = false },
        .{ .encoded = "{\"term\":{\"number_one\":1}}", .expected = true },
        .{ .encoded = "{\"term\":{\"string_null\":null}}", .expected = false },
        .{ .encoded = "{\"term\":{\"null_value\":null}}", .expected = true },
        .{ .encoded = "{\"terms\":{\"mixed\":[1,true]}}", .expected = true },
        .{ .encoded = "{\"terms\":{\"mixed\":[true]}}", .expected = false },
    }) |case| {
        var parsed_filter = try std.json.parseFromSlice(
            std.json.Value,
            alloc,
            case.encoded,
            .{},
        );
        defer parsed_filter.deinit();
        try std.testing.expectEqual(
            case.expected,
            try jsonDocMatchesPatternFilter(
                alloc,
                "doc:typed",
                doc.value,
                parsed_filter.value,
            ),
        );
    }
}

test "stored structured filters preserve one-key field name collisions" {
    const alloc = std.testing.allocator;
    var parsed_doc = try std.json.parseFromSlice(
        std.json.Value,
        alloc,
        \\{"path":"tenant/file","field":"active","prefix":"prefixed","value":"gold","terms":"listed","query":"near"}
    ,
        .{},
    );
    defer parsed_doc.deinit();

    const filters = [_][]const u8{
        \\{"prefix":{"path":"tenant/"}}
        ,
        \\{"term":{"field":"active"}}
        ,
        \\{"prefix":{"prefix":"pre"}}
        ,
        \\{"term":{"value":"gold"}}
        ,
        \\{"terms":{"terms":["listed"]}}
        ,
        \\{"fuzzy":{"query":{"query":"near","max_edits":0}}}
        ,
    };
    for (filters) |filter_json| {
        var parsed_filter = try std.json.parseFromSlice(
            std.json.Value,
            alloc,
            filter_json,
            .{},
        );
        defer parsed_filter.deinit();
        try std.testing.expect(try jsonDocMatchesPatternFilter(
            alloc,
            "doc:collision",
            parsed_doc.value,
            parsed_filter.value,
        ));
    }
}

test "executeSingleNonPatternQueryWithSets hydrates graph documents from include_documents" {
    const alloc = std.testing.allocator;

    const Harness = struct {
        batch_loaded: bool = false,
        singular_loaded: bool = false,
        seen_generation: ?u64 = null,

        fn findShortestPath(
            _: ?*anyopaque,
            _: Allocator,
            _: *const types.NamedGraphQuery,
            _: []const u8,
            _: []const u8,
            _: *graph_pattern_mod.WorkBudget,
            _: graph_query_mod.ExecutionScope,
        ) anyerror!?types.GraphPath {
            return null;
        }

        fn findKShortestPaths(
            _: ?*anyopaque,
            alloc_inner: Allocator,
            _: *const types.NamedGraphQuery,
            _: []const u8,
            _: []const u8,
            _: *graph_pattern_mod.WorkBudget,
            _: graph_query_mod.ExecutionScope,
        ) anyerror![]types.GraphPath {
            return try alloc_inner.alloc(types.GraphPath, 0);
        }

        fn executeGraphQuery(
            _: ?*anyopaque,
            alloc_inner: Allocator,
            named: *const types.NamedGraphQuery,
            start_key_refs: []const []const u8,
            target_keys: [][]u8,
            _: *graph_pattern_mod.WorkBudget,
            _: graph_query_mod.ExecutionScope,
        ) anyerror!graph_query_mod.GraphQueryResult {
            try std.testing.expectEqualStrings("tree_search", named.name);
            try std.testing.expectEqual(@as(usize, 1), start_key_refs.len);
            try std.testing.expectEqualStrings("doc:root", start_key_refs[0]);
            try std.testing.expectEqual(@as(usize, 0), target_keys.len);

            const node_keys = [_][]const u8{ "doc:child", "doc:sibling", "doc:cousin" };
            const nodes = try alloc_inner.alloc(graph_query_mod.GraphResultNode, node_keys.len);
            var initialized: usize = 0;
            errdefer {
                for (nodes[0..initialized]) |*node| node.deinit(alloc_inner);
                alloc_inner.free(nodes);
            }
            for (node_keys, 0..) |key, i| {
                nodes[i] = .{
                    .key = try alloc_inner.dupe(u8, key),
                    .depth = 1,
                    .distance = 1.0,
                    .path = null,
                    .path_edges = null,
                };
                initialized += 1;
            }
            return .{
                .nodes = nodes,
                .matches = &.{},
            };
        }

        fn loadProjectedDocument(
            ctx: ?*anyopaque,
            alloc_inner: Allocator,
            req: types.SearchRequest,
            key: []const u8,
        ) anyerror!?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.singular_loaded = true;
            _ = req;
            try std.testing.expectEqualStrings("doc:child", key);
            return try alloc_inner.dupe(u8, "{\"unexpected\":true}");
        }

        fn loadProjectedDocuments(
            ctx: ?*anyopaque,
            alloc_inner: Allocator,
            req: types.SearchRequest,
            keys: []const []const u8,
        ) anyerror![]?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.batch_loaded = true;
            try std.testing.expect(!req.include_all_fields);
            try std.testing.expect(!req.defer_stored_projection);
            try std.testing.expectEqual(@as(usize, 1), req.fields.len);
            try std.testing.expectEqualStrings("title", req.fields[0]);
            try std.testing.expectEqual(@as(usize, 3), keys.len);
            try std.testing.expectEqualStrings("doc:child", keys[0]);
            try std.testing.expectEqualStrings("doc:sibling", keys[1]);
            try std.testing.expectEqualStrings("doc:cousin", keys[2]);

            const loaded = try alloc_inner.alloc(?[]u8, keys.len);
            @memset(loaded, null);
            var initialized: usize = 0;
            errdefer {
                for (loaded[0..initialized]) |stored| if (stored) |bytes| alloc_inner.free(bytes);
                alloc_inner.free(loaded);
            }
            for (loaded, 0..) |*stored, i| {
                stored.* = try std.fmt.allocPrint(alloc_inner, "{{\"title\":\"node-{d}\"}}", .{i});
                initialized += 1;
            }
            return loaded;
        }

        fn lookupOrdinal(
            ctx: ?*anyopaque,
            _: Allocator,
            doc_id: []const u8,
            generation: ?u64,
        ) anyerror!?doc_set.DocOrdinal {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.seen_generation = generation;
            if (std.mem.eql(u8, doc_id, "doc:child")) return 77;
            return null;
        }
    };

    var harness = Harness{};
    var named = types.NamedGraphQuery{
        .name = "tree_search",
        .query = .{
            .query_type = .traverse,
            .index_name = "doc_hierarchy",
            .start_nodes = .{ .keys = &.{"doc:root"} },
            .params = .{},
            .include_documents = true,
            .fields = &.{"title"},
            .include_all_fields = false,
        },
    };

    var result = try executeSingleNonPatternQueryWithSets(alloc, .{
        .include_stored = false,
        .fields = &.{"body"},
        .include_all_fields = false,
        .defer_stored_projection = true,
        // Retrieval pagination must never page a named graph operation's
        // independently bounded result or its document hydration.
        .offset = 1,
        .limit = 1,
        .identity_read_generation = 42,
    }, &named, &.{}, .{
        .ctx = &harness,
        .find_shortest_path = Harness.findShortestPath,
        .find_k_shortest_paths = Harness.findKShortestPaths,
        .execute_graph_query = Harness.executeGraphQuery,
        .load_projected_document = Harness.loadProjectedDocument,
        .load_projected_documents = Harness.loadProjectedDocuments,
        .lookup_doc_ordinal = Harness.lookupOrdinal,
    });
    defer result.deinit(alloc);

    try std.testing.expect(harness.batch_loaded);
    try std.testing.expect(!harness.singular_loaded);
    try std.testing.expectEqual(@as(?u64, 42), harness.seen_generation);
    try std.testing.expectEqual(@as(usize, 3), result.hits.len);
    try std.testing.expectEqualStrings("doc:child", result.hits[0].id);
    try std.testing.expectEqual(@as(?doc_set.DocOrdinal, 77), result.hits[0].doc_ordinal);
    try std.testing.expect(result.hits[0].stored_data != null);
    try std.testing.expectEqualStrings("{\"title\":\"node-0\"}", result.hits[0].stored_data.?);
    try std.testing.expectEqualStrings("doc:cousin", result.hits[2].id);
    try std.testing.expectEqualStrings("{\"title\":\"node-2\"}", result.hits[2].stored_data.?);
}

test "stateful path results materialize endpoint nodes for result refs" {
    const alloc = std.testing.allocator;

    const Harness = struct {
        fn makePath(alloc_inner: Allocator, source: []const u8, target: []const u8) !types.GraphPath {
            const nodes = try alloc_inner.alloc([]const u8, 2);
            errdefer alloc_inner.free(nodes);
            nodes[0] = try alloc_inner.dupe(u8, source);
            errdefer alloc_inner.free(nodes[0]);
            nodes[1] = try alloc_inner.dupe(u8, target);
            errdefer alloc_inner.free(nodes[1]);

            const edges = try alloc_inner.alloc(paths_mod.PathEdge, 1);
            errdefer alloc_inner.free(edges);
            const edge_source = try alloc_inner.dupe(u8, source);
            errdefer alloc_inner.free(edge_source);
            const edge_target = try alloc_inner.dupe(u8, target);
            errdefer alloc_inner.free(edge_target);
            const edge_type = try alloc_inner.dupe(u8, "links");
            errdefer alloc_inner.free(edge_type);
            edges[0] = .{
                .source = edge_source,
                .target = edge_target,
                .edge_type = edge_type,
                .weight = 1,
            };
            return .{
                .nodes = nodes,
                .edges = edges,
                .total_weight = 1,
                .length = 1,
            };
        }

        fn findShortestPath(
            _: ?*anyopaque,
            alloc_inner: Allocator,
            _: *const types.NamedGraphQuery,
            source: []const u8,
            target: []const u8,
            _: *graph_pattern_mod.WorkBudget,
            _: graph_query_mod.ExecutionScope,
        ) anyerror!?types.GraphPath {
            return try makePath(alloc_inner, source, target);
        }

        fn findKShortestPaths(
            _: ?*anyopaque,
            alloc_inner: Allocator,
            _: *const types.NamedGraphQuery,
            source: []const u8,
            target: []const u8,
            _: *graph_pattern_mod.WorkBudget,
            _: graph_query_mod.ExecutionScope,
        ) anyerror![]types.GraphPath {
            const paths = try alloc_inner.alloc(types.GraphPath, 1);
            errdefer alloc_inner.free(paths);
            paths[0] = try makePath(alloc_inner, source, target);
            return paths;
        }

        fn executeGraphQuery(
            _: ?*anyopaque,
            _: Allocator,
            _: *const types.NamedGraphQuery,
            _: []const []const u8,
            _: [][]u8,
            _: *graph_pattern_mod.WorkBudget,
            _: graph_query_mod.ExecutionScope,
        ) anyerror!graph_query_mod.GraphQueryResult {
            return error.TestUnexpectedResult;
        }

        fn loadProjectedDocument(
            _: ?*anyopaque,
            alloc_inner: Allocator,
            _: types.SearchRequest,
            key: []const u8,
        ) anyerror!?[]u8 {
            try std.testing.expectEqualStrings("doc:end", key);
            return try alloc_inner.dupe(u8, "{\"title\":\"endpoint\"}");
        }
    };

    for ([_]graph_query_mod.QueryType{ .shortest_path, .k_shortest_paths }) |query_type| {
        var named = types.NamedGraphQuery{
            .name = "path",
            .query = .{
                .query_type = query_type,
                .index_name = "graph",
                .start_nodes = .{ .keys = &.{"doc:start"} },
                .target_nodes = .{ .keys = &.{"doc:end"} },
                .k = 1,
                .include_documents = true,
            },
        };
        var result = try executeSingleNonPatternQueryWithSets(alloc, .{}, &named, &.{}, .{
            .ctx = null,
            .find_shortest_path = Harness.findShortestPath,
            .find_k_shortest_paths = Harness.findKShortestPaths,
            .execute_graph_query = Harness.executeGraphQuery,
            .load_projected_document = Harness.loadProjectedDocument,
        });
        defer result.deinit(alloc);

        try std.testing.expectEqual(@as(usize, 1), result.paths.len);
        try std.testing.expectEqual(@as(usize, 1), result.nodes.len);
        try std.testing.expectEqualStrings("doc:end", result.nodes[0].key);
        try std.testing.expectEqual(@as(usize, 1), result.hits.len);
        try std.testing.expectEqualStrings("{\"title\":\"endpoint\"}", result.hits[0].stored_data.?);

        const named_sets = [_]NamedResultSet{.{
            .name = result.name,
            .hits = result.hits,
            .total_hits = result.total_hits,
            .graph_result = &result,
        }};
        const resolved = try resolveGraphSelectorFromSets(
            alloc,
            .{ .result_ref = .{ .ref = "$graph_results.path" } },
            &named_sets,
            .{},
        );
        defer freeOwnedKeySlice(alloc, resolved);
        try std.testing.expectEqual(@as(usize, 1), resolved.len);
        try std.testing.expectEqualStrings("doc:end", resolved[0]);
    }
}

test "executeSearchGraphWithSets preserves node ordinals" {
    const alloc = std.testing.allocator;

    const Harness = struct {
        seen_generation: ?u64 = null,

        fn executeGraphQuery(
            _: ?*anyopaque,
            alloc_inner: Allocator,
            graph_query: graph_query_mod.GraphQuery,
            start_key_refs: []const []const u8,
            target_keys: [][]u8,
            _: graph_query_mod.ExecutionScope,
        ) anyerror!graph_query_mod.GraphQueryResult {
            try std.testing.expectEqualStrings("doc_hierarchy", graph_query.index_name);
            try std.testing.expectEqual(@as(usize, 1), start_key_refs.len);
            try std.testing.expectEqualStrings("doc:root", start_key_refs[0]);
            try std.testing.expectEqual(@as(usize, 0), target_keys.len);

            const nodes = try alloc_inner.alloc(graph_query_mod.GraphResultNode, 1);
            nodes[0] = .{
                .key = try alloc_inner.dupe(u8, "doc:child"),
                .depth = 1,
                .distance = 1.0,
                .path = null,
                .path_edges = null,
            };
            return .{
                .nodes = nodes,
                .matches = &.{},
            };
        }

        fn loadProjectedDocument(
            _: ?*anyopaque,
            _: Allocator,
            _: types.SearchRequest,
            _: []const u8,
        ) anyerror!?[]u8 {
            return error.TestUnexpectedResult;
        }

        fn lookupOrdinal(
            ctx: ?*anyopaque,
            _: Allocator,
            doc_id: []const u8,
            generation: ?u64,
        ) anyerror!?doc_set.DocOrdinal {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.seen_generation = generation;
            if (std.mem.eql(u8, doc_id, "doc:child")) return 77;
            return null;
        }
    };

    var harness = Harness{};
    var result = try executeSearchGraphWithSets(alloc, .{
        .limit = 10,
        .identity_read_generation = 42,
    }, .{
        .query_type = .traverse,
        .index_name = "doc_hierarchy",
        .start_nodes = .{ .keys = &.{"doc:root"} },
        .params = .{},
    }, &.{}, .{
        .ctx = &harness,
        .execute_graph_query = Harness.executeGraphQuery,
        .load_projected_document = Harness.loadProjectedDocument,
        .lookup_doc_ordinal = Harness.lookupOrdinal,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(?u64, 42), harness.seen_generation);
    try std.testing.expectEqual(@as(usize, 1), result.hits.len);
    try std.testing.expectEqualStrings("doc:child", result.hits[0].id);
    try std.testing.expectEqual(@as(?doc_set.DocOrdinal, 77), result.hits[0].doc_ordinal);
}

test "cloneNamedSetAsResult preserves hit ordinals" {
    const alloc = std.testing.allocator;

    const hit_id = try alloc.dupe(u8, "doc:a");
    defer alloc.free(hit_id);
    const hit_source_table = try alloc.dupe(u8, "people");
    defer alloc.free(hit_source_table);
    const hit_stored = try alloc.dupe(u8, "{\"title\":\"A\"}");
    defer alloc.free(hit_stored);
    const source_hits = [_]types.SearchHit{.{
        .id = hit_id,
        .source_table = hit_source_table,
        .doc_ordinal = 11,
        .score = 0.5,
        .stored_data = hit_stored,
    }};
    const set = NamedResultSet{
        .name = "dense",
        .hits = &source_hits,
        .total_hits = 1,
        .total_hits_relation = .gte,
    };

    var without_stored = try cloneNamedSetAsResult(alloc, set, false);
    defer without_stored.deinit();
    try std.testing.expectEqual(@as(usize, 1), without_stored.hits.len);
    try std.testing.expectEqualStrings("doc:a", without_stored.hits[0].id);
    try std.testing.expectEqualStrings("people", without_stored.hits[0].source_table.?);
    try std.testing.expectEqual(@as(?doc_set.DocOrdinal, 11), without_stored.hits[0].doc_ordinal);
    try std.testing.expect(without_stored.hits[0].stored_data == null);
    try std.testing.expectEqual(types.TotalHitsRelation.gte, without_stored.total_hits_relation);

    var with_stored = try cloneNamedSetAsResult(alloc, set, true);
    defer with_stored.deinit();
    try std.testing.expectEqual(@as(?doc_set.DocOrdinal, 11), with_stored.hits[0].doc_ordinal);
    try std.testing.expectEqualStrings("{\"title\":\"A\"}", with_stored.hits[0].stored_data.?);
}

test "decision functions graph hydration fetches hidden inputs and preserves binding ordinals" {
    const alloc = std.testing.allocator;

    var bindings = try alloc.alloc(types.GraphPatternBinding, 2);
    var match = types.GraphPatternMatch{
        .bindings = bindings,
        .path = &.{},
    };
    defer match.deinit(alloc);
    bindings[0] = .{
        .alias = try alloc.dupe(u8, "root"),
        .node = .{
            .key = try alloc.dupe(u8, "doc:a"),
            .depth = 0,
            .distance = 0.0,
            .path = null,
            .path_edges = null,
        },
    };
    bindings[1] = .{
        .alias = try alloc.dupe(u8, "child"),
        .node = .{
            .key = try alloc.dupe(u8, "doc:b"),
            .depth = 1,
            .distance = 1.0,
            .path = null,
            .path_edges = null,
        },
    };

    const Harness = struct {
        batch_loaded: bool = false,
        full_inputs: bool = false,
        seen_generation: ?u64 = null,

        fn matchPattern(
            _: ?*anyopaque,
            _: Allocator,
            _: *const types.NamedGraphQuery,
            _: []const []const u8,
            _: []const graph_node_identity.Ref,
            _: RequestGraphBudgets,
            _: graph_query_mod.ExecutionScope,
        ) anyerror![]graph_pattern_mod.PatternMatch {
            return error.TestUnexpectedResult;
        }

        fn loadProjectedDocument(
            _: ?*anyopaque,
            _: Allocator,
            _: graph_query_mod.GraphQuery,
            _: []const u8,
        ) anyerror!?[]u8 {
            return error.TestUnexpectedResult;
        }

        fn loadProjectedDocuments(
            ctx: ?*anyopaque,
            alloc_inner: Allocator,
            query: graph_query_mod.GraphQuery,
            keys: []const []const u8,
        ) anyerror![]?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
            self.batch_loaded = true;
            try std.testing.expectEqual(self.full_inputs, query.include_all_fields);
            if (self.full_inputs) try std.testing.expectEqual(@as(usize, 0), query.fields.len) else {
                try std.testing.expectEqual(@as(usize, 1), query.fields.len);
                try std.testing.expectEqualStrings("title", query.fields[0]);
            }
            try std.testing.expectEqual(@as(usize, 2), keys.len);
            try std.testing.expectEqualStrings("doc:a", keys[0]);
            try std.testing.expectEqualStrings("doc:b", keys[1]);
            const loaded = try alloc_inner.alloc(?[]u8, keys.len);
            @memset(loaded, null);
            var initialized: usize = 0;
            errdefer {
                for (loaded[0..initialized]) |stored| if (stored) |bytes| alloc_inner.free(bytes);
                alloc_inner.free(loaded);
            }
            for (loaded, 0..) |*stored, i| {
                stored.* = try std.fmt.allocPrint(alloc_inner, "{{\"title\":\"binding-{d}\"}}", .{i});
                initialized += 1;
            }
            return loaded;
        }

        fn lookupOrdinal(
            ctx: ?*anyopaque,
            _: Allocator,
            doc_id: []const u8,
            generation: ?u64,
        ) anyerror!?doc_set.DocOrdinal {
            const self: *@This() = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
            self.seen_generation = generation;
            if (std.mem.eql(u8, doc_id, "doc:a")) return 11;
            if (std.mem.eql(u8, doc_id, "doc:b")) return 12;
            return null;
        }
    };

    var harness = Harness{};
    const matches = [_]types.GraphPatternMatch{match};
    const hits = try buildPatternDocumentHits(alloc, .{
        .query_type = .pattern,
        .index_name = "graph",
        .start_nodes = .{ .keys = &.{} },
        .include_documents = true,
        .fields = &.{"title"},
        .include_all_fields = false,
    }, 42, &matches, .{
        .ctx = &harness,
        .match_pattern = Harness.matchPattern,
        .load_projected_document = Harness.loadProjectedDocument,
        .load_projected_documents = Harness.loadProjectedDocuments,
        .lookup_doc_ordinal = Harness.lookupOrdinal,
    });
    defer {
        for (hits) |*hit| hit.deinit(alloc);
        if (hits.len > 0) alloc.free(hits);
    }

    try std.testing.expect(harness.batch_loaded);
    try std.testing.expectEqual(@as(?u64, 42), harness.seen_generation);
    try std.testing.expectEqual(@as(usize, 2), hits.len);
    try std.testing.expectEqualStrings("doc:a", hits[0].id);
    try std.testing.expectEqual(@as(?doc_set.DocOrdinal, 11), hits[0].doc_ordinal);
    try std.testing.expectEqualStrings("{\"title\":\"binding-0\"}", hits[0].stored_data.?);
    try std.testing.expectEqualStrings("doc:b", hits[1].id);
    try std.testing.expectEqual(@as(?doc_set.DocOrdinal, 12), hits[1].doc_ordinal);
    try std.testing.expectEqualStrings("{\"title\":\"binding-1\"}", hits[1].stored_data.?);

    harness.full_inputs = true;
    const decision_hits = try buildPatternDocumentHits(alloc, .{
        .query_type = .pattern,
        .index_name = "graph",
        .start_nodes = .{ .keys = &.{} },
        .include_documents = true,
        .fields = &.{"title"},
        .include_all_fields = false,
        .defer_document_projection = true,
    }, 42, &matches, .{
        .ctx = &harness,
        .match_pattern = Harness.matchPattern,
        .load_projected_document = Harness.loadProjectedDocument,
        .load_projected_documents = Harness.loadProjectedDocuments,
        .lookup_doc_ordinal = Harness.lookupOrdinal,
    });
    defer {
        for (decision_hits) |*hit| hit.deinit(alloc);
        alloc.free(decision_hits);
    }
    try std.testing.expectEqual(@as(usize, 2), decision_hits.len);

    bindings[1].node.table = try alloc.dupe(u8, "entities");
    try std.testing.expectError(error.UnsupportedQueryRequest, buildPatternDocumentHits(
        alloc,
        .{
            .query_type = .pattern,
            .index_name = "graph",
            .start_nodes = .{ .keys = &.{} },
            .include_documents = true,
        },
        42,
        &matches,
        .{
            .ctx = &harness,
            .match_pattern = Harness.matchPattern,
            .load_projected_document = Harness.loadProjectedDocument,
            .load_projected_documents = Harness.loadProjectedDocuments,
            .lookup_doc_ordinal = Harness.lookupOrdinal,
        },
    ));
}

test "executeGraphQueries shares MATCH budgets across named local operations" {
    const alloc = std.testing.allocator;
    const Harness = struct {
        first_work: ?*graph_pattern_mod.WorkBudget = null,
        first_distinct: ?*graph_pattern_mod.DistinctBudget = null,
        calls: usize = 0,

        fn execute(
            ctx: ?*anyopaque,
            alloc_inner: Allocator,
            _: types.SearchRequest,
            named: *const types.NamedGraphQuery,
            _: []const NamedResultSet,
            budgets: RequestGraphBudgets,
        ) anyerror!types.GraphSearchResult {
            const self: *@This() = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
            if (self.first_work) |first| {
                try std.testing.expect(first == budgets.work);
                try std.testing.expect(self.first_distinct.? == budgets.distinct);
            } else {
                self.first_work = budgets.work;
                self.first_distinct = budgets.distinct;
            }
            try std.testing.expect(budgets.work.remaining_nodes > 0);
            budgets.work.remaining_nodes -= 1;
            self.calls += 1;
            return .{
                .name = try alloc_inner.dupe(u8, named.name),
                .hits = try alloc_inner.alloc(types.SearchHit, 0),
                .total_hits = 0,
            };
        }
    };

    const queries = [_]types.NamedGraphQuery{
        .{ .name = "first", .query = .{ .query_type = .traverse, .index_name = "g", .start_nodes = .{ .keys = &.{"a"} } } },
        .{ .name = "second", .query = .{ .query_type = .traverse, .index_name = "g", .start_nodes = .{ .keys = &.{"b"} } } },
    };
    var harness = Harness{};
    const results = try executeGraphQueriesWithSets(alloc, .{}, &queries, &.{}, .{
        .ctx = &harness,
        .func = Harness.execute,
    });
    defer {
        for (results) |*result| result.deinit(alloc);
        alloc.free(results);
    }
    try std.testing.expectEqual(@as(usize, 2), harness.calls);
    try std.testing.expectEqual(
        graph_pattern_mod.default_max_explored_nodes - 2,
        harness.first_work.?.remaining_nodes,
    );
}

test "fuseNamedSets preserves source hit ordinals" {
    const alloc = std.testing.allocator;

    const id_a = try alloc.dupe(u8, "doc:a");
    defer alloc.free(id_a);
    const id_b = try alloc.dupe(u8, "doc:b");
    defer alloc.free(id_b);
    const hits = [_]types.SearchHit{
        .{ .id = id_a, .doc_ordinal = 99, .score = 1.0 },
        .{ .id = id_b, .doc_ordinal = 12, .score = 0.5 },
    };
    const named_sets = [_]NamedResultSet{
        .{ .name = "dense", .hits = hits[1..], .total_hits = 1 },
        .{ .name = "text", .hits = hits[0..1], .total_hits = 1 },
    };

    const Harness = struct {
        fn loadProjectedDocument(
            _: ?*anyopaque,
            _: Allocator,
            _: types.SearchRequest,
            _: []const u8,
        ) anyerror!?[]u8 {
            return error.TestUnexpectedResult;
        }
    };

    var result = try fuseNamedSets(alloc, .{
        .limit = 2,
        .include_stored = false,
    }, &named_sets, .{
        .ctx = null,
        .load_projected_document = Harness.loadProjectedDocument,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 2), result.hits.len);
    try std.testing.expectEqualStrings("doc:a", result.hits[0].id);
    try std.testing.expectEqual(@as(?doc_set.DocOrdinal, 99), result.hits[0].doc_ordinal);
    try std.testing.expectEqualStrings("doc:b", result.hits[1].id);
    try std.testing.expectEqual(@as(?doc_set.DocOrdinal, 12), result.hits[1].doc_ordinal);
    try std.testing.expectEqual(types.TotalHitsRelation.exact, result.total_hits_relation);
}

test "fuseNamedSets carries projected member bodies and loads only missing primaries" {
    const Harness = struct {
        calls: usize = 0,

        fn load(raw: ?*anyopaque, alloc: Allocator, _: types.SearchRequest, key: []const u8) !?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            try std.testing.expectEqualStrings("primary", key);
            self.calls += 1;
            return try alloc.dupe(u8, "primary body");
        }

        fn many(raw: ?*anyopaque, alloc: Allocator, req: types.SearchRequest, keys: []const []const u8) ![]?[]u8 {
            try std.testing.expectEqual(@as(usize, 1), keys.len);
            const values = try alloc.alloc(?[]u8, 1);
            errdefer alloc.free(values);
            values[0] = try load(raw, alloc, req, keys[0]);
            return values;
        }

        fn run(alloc: Allocator, batch: bool, include: bool) !void {
            var loader: @This() = .{};
            const id = @constCast("af1:chunk:ZG9j:cGFydHM:0");
            const ref: types.ArtifactRef = .{ .document_id = @constCast("doc"), .name = @constCast("parts"), .kind = .chunk, .chunk_id = 0 };
            const first = [_]types.SearchHit{
                .{ .id = id, .artifact_ref = ref, .score = 3, .ancestor_source_data = @constCast("source"), .projected_ancestors = .{ .source = true } },
                .{ .id = id, .score = 2, .stored_data = @constCast("literal") },
                .{ .id = @constCast("primary"), .score = 1 },
            };
            var absent = ref;
            absent.chunk_id = 1;
            const second = [_]types.SearchHit{
                .{ .id = @constCast("alias"), .artifact_ref = ref, .score = 2, .stored_data = @constCast("chunk body"), .unit_metadata_json = "metadata" },
                .{ .id = @constCast("missing"), .artifact_ref = absent, .score = 1 },
            };
            var result = try fuseNamedSets(alloc, .{ .return_mode = if (batch) .member else .chunk, .limit = 10, .include_stored = include }, &.{
                .{ .name = "first", .hits = &first, .total_hits = first.len },
                .{ .name = "second", .hits = &second, .total_hits = second.len },
            }, .{ .ctx = &loader, .load_projected_document = load, .load_projected_documents = if (batch) many else null });
            defer result.deinit();
            try std.testing.expectEqual(@as(usize, @intFromBool(include)), loader.calls);
            try std.testing.expectEqual(@as(usize, 4), result.hits.len);
            for (result.hits) |hit| {
                if (!include) try std.testing.expect(hit.stored_data == null);
                if (hit.artifact_ref) |artifact| {
                    if (artifact.chunk_id == 1) {
                        try std.testing.expect(hit.stored_data == null);
                        continue;
                    }
                    try std.testing.expectEqualStrings(id, hit.id);
                    try std.testing.expectEqual(@as(usize, 2), hit.index_scores.len);
                    try std.testing.expectEqualStrings("source", hit.ancestor_source_data.?);
                    try std.testing.expect(hit.projected_ancestors.source);
                    try std.testing.expectEqualStrings("metadata", hit.unit_metadata_json);
                    if (include) {
                        try std.testing.expectEqualStrings("chunk body", hit.stored_data.?);
                        try std.testing.expect(hit.stored_data.?.ptr != second[0].stored_data.?.ptr);
                    }
                } else if (include) {
                    try std.testing.expectEqualStrings(if (std.mem.eql(u8, id, hit.id)) "literal" else "primary body", hit.stored_data.?);
                }
            }
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Harness.run, .{ true, true });
    try Harness.run(std.testing.allocator, false, true);
    try Harness.run(std.testing.allocator, true, false);
}

test "fuseNamedSets combines a derived vector with its physical source chunk" {
    const alloc = std.testing.allocator;
    const keys = @import("../../internal_keys.zig");
    const ids = @import("../artifact_ids.zig");
    const chunk = try keys.chunkArtifactKeyAlloc(alloc, "doc", "parts", 0);
    defer alloc.free(chunk);
    const embedding = try keys.derivedEmbeddingArtifactKeyAlloc(alloc, chunk, "vectors");
    defer alloc.free(embedding);
    var text = try ids.resolvePublicArtifactIdentityAlloc(alloc, chunk);
    defer text.deinit(alloc);
    var vector = (try ids.decodeArtifactRefAlloc(alloc, embedding)).?;
    defer vector.deinit(alloc);
    const Harness = struct {
        fn unexpected(_: ?*anyopaque, _: Allocator, _: types.SearchRequest, _: []const u8) anyerror!?[]u8 {
            return error.UnexpectedDocumentRead;
        }
    };
    const lexical = NamedResultSet{ .name = "text", .hits = &.{.{ .id = text.id, .score = 2, .artifact_ref = text.artifact_ref }}, .total_hits = 1 };
    const dense = NamedResultSet{ .name = "vectors", .hits = &.{.{ .id = chunk, .score = 1, .artifact_ref = vector }}, .total_hits = 1 };
    for ([_][2]NamedResultSet{ .{ lexical, dense }, .{ dense, lexical } }) |sets| {
        var result = try fuseNamedSets(alloc, .{ .return_mode = .member, .include_stored = false, .limit = 10 }, &sets, .{ .ctx = null, .load_projected_document = Harness.unexpected });
        defer result.deinit();
        try std.testing.expectEqual(@as(usize, 1), result.hits.len);
        try std.testing.expectEqual(@as(usize, 2), result.hits[0].index_scores.len);
    }
}

test "fuseNamedSets applies offset after fusion and pruning" {
    const alloc = std.testing.allocator;
    const hits = [_]types.SearchHit{
        .{ .id = @constCast("doc:a"), .score = 1.0 },
        .{ .id = @constCast("doc:b"), .score = 0.6 },
        .{ .id = @constCast("doc:c"), .score = 0.2 },
    };
    const named_sets = [_]NamedResultSet{.{
        .name = "dense",
        .hits = &hits,
        .total_hits = hits.len,
    }};
    const Harness = struct {
        fn loadProjectedDocument(_: ?*anyopaque, _: Allocator, _: types.SearchRequest, _: []const u8) anyerror!?[]u8 {
            return error.TestUnexpectedResult;
        }
    };

    var result = try fuseNamedSets(alloc, .{
        .offset = 1,
        .limit = 1,
        .include_stored = false,
    }, &named_sets, .{
        .ctx = null,
        .load_projected_document = Harness.loadProjectedDocument,
    });
    defer result.deinit();
    try std.testing.expectEqual(@as(usize, 1), result.hits.len);
    try std.testing.expectEqualStrings("doc:b", result.hits[0].id);
}

test "fuseNamedSets reports a lower bound while any source window is truncated" {
    const alloc = std.testing.allocator;

    const left_hits = [_]types.SearchHit{
        .{ .id = @constCast("doc:a"), .score = 1.0 },
        .{ .id = @constCast("doc:b"), .score = 0.5 },
    };
    const right_hits = [_]types.SearchHit{
        .{ .id = @constCast("doc:b"), .score = 1.0 },
        .{ .id = @constCast("doc:c"), .score = 0.5 },
    };
    const named_sets = [_]NamedResultSet{
        .{
            .name = "$full_text_results",
            .hits = &left_hits,
            .total_hits = 3,
            .total_hits_relation = .exact,
        },
        .{
            .name = "dense_idx",
            .hits = &right_hits,
            .total_hits = right_hits.len,
            .total_hits_relation = .exact,
        },
    };

    const Harness = struct {
        fn loadProjectedDocument(
            _: ?*anyopaque,
            _: Allocator,
            _: types.SearchRequest,
            _: []const u8,
        ) anyerror!?[]u8 {
            return error.TestUnexpectedResult;
        }
    };

    var result = try fuseNamedSets(alloc, .{
        .limit = 3,
        .include_stored = false,
    }, &named_sets, .{
        .ctx = null,
        .load_projected_document = Harness.loadProjectedDocument,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(u32, 3), result.total_hits);
    try std.testing.expectEqual(types.TotalHitsRelation.gte, result.total_hits_relation);
}

test "fuseNamedSets rejects unknown merge weights" {
    const alloc = std.testing.allocator;

    const id_a = try alloc.dupe(u8, "doc:a");
    defer alloc.free(id_a);
    const id_b = try alloc.dupe(u8, "doc:b");
    defer alloc.free(id_b);
    const left_hits = [_]types.SearchHit{.{ .id = id_a, .score = 1.0 }};
    const right_hits = [_]types.SearchHit{.{ .id = id_b, .score = 0.5 }};
    const named_sets = [_]NamedResultSet{
        .{ .name = "$full_text_results", .hits = &left_hits, .total_hits = left_hits.len },
        .{ .name = "dense_idx", .hits = &right_hits, .total_hits = right_hits.len },
    };

    const Harness = struct {
        fn loadProjectedDocument(
            _: ?*anyopaque,
            _: Allocator,
            _: types.SearchRequest,
            _: []const u8,
        ) anyerror!?[]u8 {
            return error.TestUnexpectedResult;
        }
    };

    try std.testing.expectError(error.InvalidQueryRequest, fuseNamedSets(alloc, .{
        .limit = 2,
        .include_stored = false,
        .merge_config = .{
            .weights = &.{.{ .name = "missing_idx", .weight = 2.0 }},
        },
    }, &named_sets, .{
        .ctx = null,
        .load_projected_document = Harness.loadProjectedDocument,
    }));
}

test "fuseNamedSets deduplicates aliases by ordinal when complete" {
    const alloc = std.testing.allocator;

    const dense_id = try alloc.dupe(u8, "doc:a");
    defer alloc.free(dense_id);
    const sparse_id = try alloc.dupe(u8, "alias:a");
    defer alloc.free(sparse_id);
    const dense_hits = [_]types.SearchHit{.{
        .id = dense_id,
        .doc_ordinal = 11,
        .score = 1.0,
    }};
    const sparse_hits = [_]types.SearchHit{.{
        .id = sparse_id,
        .doc_ordinal = 11,
        .score = 0.9,
    }};
    const named_sets = [_]NamedResultSet{
        .{
            .name = "dense",
            .hits = &dense_hits,
            .total_hits = dense_hits.len,
        },
        .{
            .name = "sparse",
            .hits = &sparse_hits,
            .total_hits = sparse_hits.len,
        },
    };

    const Harness = struct {
        fn loadProjectedDocument(
            _: ?*anyopaque,
            _: Allocator,
            _: types.SearchRequest,
            _: []const u8,
        ) anyerror!?[]u8 {
            return error.TestUnexpectedResult;
        }
    };

    var result = try fuseNamedSets(alloc, .{
        .limit = 10,
        .include_stored = false,
    }, &named_sets, .{
        .ctx = null,
        .load_projected_document = Harness.loadProjectedDocument,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(u32, 1), result.total_hits);
    try std.testing.expectEqual(@as(usize, 1), result.hits.len);
    try std.testing.expectEqualStrings("doc:a", result.hits[0].id);
    try std.testing.expectEqual(@as(?doc_set.DocOrdinal, 11), result.hits[0].doc_ordinal);
}

test "fuseNamedSets drops conflicting source hit ordinals" {
    const alloc = std.testing.allocator;

    const dense_id = try alloc.dupe(u8, "doc:a");
    defer alloc.free(dense_id);
    const sparse_id = try alloc.dupe(u8, "doc:a");
    defer alloc.free(sparse_id);
    const dense_hits = [_]types.SearchHit{.{
        .id = dense_id,
        .doc_ordinal = 11,
        .score = 1.0,
    }};
    const sparse_hits = [_]types.SearchHit{.{
        .id = sparse_id,
        .doc_ordinal = 12,
        .score = 0.9,
    }};
    const named_sets = [_]NamedResultSet{
        .{
            .name = "dense",
            .hits = &dense_hits,
            .total_hits = dense_hits.len,
        },
        .{
            .name = "sparse",
            .hits = &sparse_hits,
            .total_hits = sparse_hits.len,
        },
    };

    const Harness = struct {
        fn loadProjectedDocument(
            _: ?*anyopaque,
            _: Allocator,
            _: types.SearchRequest,
            _: []const u8,
        ) anyerror!?[]u8 {
            return error.TestUnexpectedResult;
        }
    };

    var result = try fuseNamedSets(alloc, .{
        .limit = 1,
        .include_stored = false,
    }, &named_sets, .{
        .ctx = null,
        .load_projected_document = Harness.loadProjectedDocument,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 1), result.hits.len);
    try std.testing.expectEqualStrings("doc:a", result.hits[0].id);
    try std.testing.expect(result.hits[0].doc_ordinal == null);
}

test "fuseNamedSets preserves fused per-index scores" {
    const alloc = std.testing.allocator;

    const dense_id = try alloc.dupe(u8, "doc:a");
    defer alloc.free(dense_id);
    const sparse_id = try alloc.dupe(u8, "doc:a");
    defer alloc.free(sparse_id);
    const dense_hits = [_]types.SearchHit{.{
        .id = dense_id,
        .doc_ordinal = 11,
        .score = 1.0,
    }};
    const sparse_hits = [_]types.SearchHit{.{
        .id = sparse_id,
        .doc_ordinal = 11,
        .score = 0.9,
    }};
    const named_sets = [_]NamedResultSet{
        .{
            .name = "dense",
            .hits = &dense_hits,
            .total_hits = dense_hits.len,
        },
        .{
            .name = "sparse",
            .hits = &sparse_hits,
            .total_hits = sparse_hits.len,
        },
    };

    const Harness = struct {
        fn loadProjectedDocument(
            _: ?*anyopaque,
            _: Allocator,
            _: types.SearchRequest,
            _: []const u8,
        ) anyerror!?[]u8 {
            return error.TestUnexpectedResult;
        }
    };

    var result = try fuseNamedSets(alloc, .{
        .limit = 1,
        .include_stored = false,
    }, &named_sets, .{
        .ctx = null,
        .load_projected_document = Harness.loadProjectedDocument,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 1), result.hits.len);
    try std.testing.expectEqual(@as(usize, 2), result.hits[0].index_scores.len);
    try std.testing.expectEqualStrings("dense", result.hits[0].index_scores[0].index_name);
    try std.testing.expectEqualStrings("sparse", result.hits[0].index_scores[1].index_name);
}

test "fuseNamedSets carries ancestor payloads through fusion (#930)" {
    const alloc = std.testing.allocator;

    // Only the full-text arm's hit carries the hydrated source ancestor;
    // fusion must still surface it on the merged member-mode hit rather than
    // rebuilding a bare {"id": ...} hit from scratch.
    const text_hits = [_]types.SearchHit{
        .{ .id = @constCast("chunk:a#0"), .score = 1.0, .ancestor_source_data = @constCast("{\"filename\":\"a.txt\"}") },
    };
    const vec_hits = [_]types.SearchHit{
        .{ .id = @constCast("chunk:a#0"), .score = 0.5 },
    };
    const named_sets = [_]NamedResultSet{
        .{ .name = "$full_text_results", .hits = &text_hits, .total_hits = 1 },
        .{ .name = "$embeddings_results", .hits = &vec_hits, .total_hits = 1 },
    };

    const Harness = struct {
        fn loadProjectedDocument(_: ?*anyopaque, _: Allocator, _: types.SearchRequest, _: []const u8) anyerror!?[]u8 {
            return null;
        }
    };

    var result = try fuseNamedSets(alloc, .{
        .return_mode = .member,
        .limit = 5,
        .include_stored = false,
    }, &named_sets, .{ .ctx = null, .load_projected_document = Harness.loadProjectedDocument });
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 1), result.hits.len);
    try std.testing.expectEqualStrings("{\"filename\":\"a.txt\"}", result.hits[0].ancestor_source_data.?);
}

test "fuseNamedSets keeps distinct member-mode chunks sharing a parent ordinal (#931)" {
    const alloc = std.testing.allocator;

    const text_hits = [_]types.SearchHit{
        .{ .id = @constCast("chunk:a#0"), .doc_ordinal = 7, .score = 1.0 },
    };
    const vec_hits = [_]types.SearchHit{
        .{ .id = @constCast("chunk:a#0"), .doc_ordinal = 7, .score = 0.9 },
        .{ .id = @constCast("chunk:a#1"), .doc_ordinal = 7, .score = 0.8 },
    };
    const named_sets = [_]NamedResultSet{
        .{ .name = "$full_text_results", .hits = &text_hits, .total_hits = 1 },
        .{ .name = "$embeddings_results", .hits = &vec_hits, .total_hits = 2 },
    };

    const Harness = struct {
        fn loadProjectedDocument(_: ?*anyopaque, _: Allocator, _: types.SearchRequest, _: []const u8) anyerror!?[]u8 {
            return null;
        }
    };

    var result = try fuseNamedSets(alloc, .{
        .return_mode = .member,
        .limit = 5,
        .include_stored = false,
    }, &named_sets, .{ .ctx = null, .load_projected_document = Harness.loadProjectedDocument });
    defer result.deinit();

    // Without the fix this collapses to one hit: both chunks share ordinal 7
    // and ordinal-keyed fusion (used for non-member modes) would merge them.
    try std.testing.expectEqual(@as(usize, 2), result.hits.len);
}

test "executeGraphQueries projects base hits to resolved doc-set for unbounded selectors" {
    const alloc = std.testing.allocator;

    const Harness = struct {
        base_resolved: bool = false,
        projected: bool = false,
        resolve_calls: usize = 0,

        fn execute(
            ctx: ?*anyopaque,
            alloc_inner: Allocator,
            req: types.SearchRequest,
            named: *const types.NamedGraphQuery,
            named_sets: []const NamedResultSet,
            _: RequestGraphBudgets,
        ) anyerror!types.GraphSearchResult {
            return try executeSingleNonPatternQueryWithSets(alloc_inner, req, named, named_sets, .{
                .ctx = ctx,
                .find_shortest_path = findShortestPath,
                .find_k_shortest_paths = findKShortestPaths,
                .execute_graph_query = executeGraphQuery,
                .load_projected_document = loadProjectedDocument,
                .resolve_doc_set_doc_ids = resolveDocSetDocIds,
            });
        }

        fn findShortestPath(
            _: ?*anyopaque,
            _: Allocator,
            _: *const types.NamedGraphQuery,
            _: []const u8,
            _: []const u8,
            _: *graph_pattern_mod.WorkBudget,
            _: graph_query_mod.ExecutionScope,
        ) anyerror!?types.GraphPath {
            return error.TestUnexpectedResult;
        }

        fn findKShortestPaths(
            _: ?*anyopaque,
            _: Allocator,
            _: *const types.NamedGraphQuery,
            _: []const u8,
            _: []const u8,
            _: *graph_pattern_mod.WorkBudget,
            _: graph_query_mod.ExecutionScope,
        ) anyerror![]types.GraphPath {
            return error.TestUnexpectedResult;
        }

        fn executeGraphQuery(
            ctx: ?*anyopaque,
            alloc_inner: Allocator,
            named: *const types.NamedGraphQuery,
            start_key_refs: []const []const u8,
            target_keys: [][]u8,
            _: *graph_pattern_mod.WorkBudget,
            _: graph_query_mod.ExecutionScope,
        ) anyerror!graph_query_mod.GraphQueryResult {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.projected = true;
            try std.testing.expectEqualStrings("citations", named.name);
            try std.testing.expectEqual(@as(usize, 2), start_key_refs.len);
            try std.testing.expectEqualStrings("doc:a", start_key_refs[0]);
            try std.testing.expectEqualStrings("doc:b", start_key_refs[1]);
            try std.testing.expectEqual(@as(usize, 0), target_keys.len);
            return .{
                .nodes = try alloc_inner.alloc(graph_query_mod.GraphResultNode, 0),
                .matches = &.{},
            };
        }

        fn loadProjectedDocument(
            _: ?*anyopaque,
            _: Allocator,
            _: types.SearchRequest,
            _: []const u8,
        ) anyerror!?[]u8 {
            return null;
        }

        fn resolveHits(
            ctx: ?*anyopaque,
            alloc_inner: Allocator,
            _: types.SearchRequest,
            hits: []const types.SearchHit,
        ) anyerror!doc_set.ResolvedDocSet {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            if (self.resolve_calls == 0) {
                self.base_resolved = true;
                try std.testing.expectEqual(@as(usize, 1), hits.len);
                try std.testing.expectEqualStrings("public:seed", hits[0].id);
            } else {
                try std.testing.expectEqual(@as(usize, 0), hits.len);
            }
            self.resolve_calls += 1;
            return try doc_set.fromOrdinalsAlloc(alloc_inner, &.{ 2, 1 });
        }

        fn resolveDocSetDocIds(
            _: ?*anyopaque,
            alloc_inner: Allocator,
            set: *const doc_set.ResolvedDocSet,
            generation: ?u64,
        ) anyerror!?[][]u8 {
            try std.testing.expectEqual(@as(?u64, 42), generation);
            try std.testing.expect(set.containsOrdinal(1));
            try std.testing.expect(set.containsOrdinal(2));

            var out = try alloc_inner.alloc([]u8, 2);
            errdefer alloc_inner.free(out);
            out[0] = try alloc_inner.dupe(u8, "doc:a");
            errdefer alloc_inner.free(out[0]);
            out[1] = try alloc_inner.dupe(u8, "doc:b");
            return out;
        }
    };

    var harness = Harness{};
    const base_id = try alloc.dupe(u8, "public:seed");
    defer alloc.free(base_id);
    const base_hits = [_]types.SearchHit{.{ .id = base_id }};
    const queries = [_]types.NamedGraphQuery{.{
        .name = "citations",
        .query = .{
            .query_type = .traverse,
            .index_name = "graph",
            .start_nodes = .{ .result_ref = .{ .ref = "$query_results", .limit = 0 } },
            .params = .{},
        },
    }};

    const results = try executeGraphQueries(alloc, .{ .identity_read_generation = 42 }, &queries, &base_hits, @intCast(base_hits.len), .{
        .ctx = &harness,
        .func = Harness.execute,
        .resolve_hits_to_doc_set = Harness.resolveHits,
    });
    defer {
        for (results) |*result| result.deinit(alloc);
        alloc.free(results);
    }

    try std.testing.expect(harness.base_resolved);
    try std.testing.expect(harness.projected);
}

test "executeGraphQueries supports limited embeddings result_ref without base doc-set projection" {
    const alloc = std.testing.allocator;

    const Harness = struct {
        projected: bool = false,
        resolve_calls: usize = 0,

        fn execute(
            ctx: ?*anyopaque,
            alloc_inner: Allocator,
            req: types.SearchRequest,
            named: *const types.NamedGraphQuery,
            named_sets: []const NamedResultSet,
            _: RequestGraphBudgets,
        ) anyerror!types.GraphSearchResult {
            return try executeSingleNonPatternQueryWithSets(alloc_inner, req, named, named_sets, .{
                .ctx = ctx,
                .find_shortest_path = findShortestPath,
                .find_k_shortest_paths = findKShortestPaths,
                .execute_graph_query = executeGraphQuery,
                .load_projected_document = loadProjectedDocument,
                .resolve_doc_set_doc_ids = resolveDocSetDocIds,
            });
        }

        fn findShortestPath(
            _: ?*anyopaque,
            _: Allocator,
            _: *const types.NamedGraphQuery,
            _: []const u8,
            _: []const u8,
            _: *graph_pattern_mod.WorkBudget,
            _: graph_query_mod.ExecutionScope,
        ) anyerror!?types.GraphPath {
            return error.TestUnexpectedResult;
        }

        fn findKShortestPaths(
            _: ?*anyopaque,
            _: Allocator,
            _: *const types.NamedGraphQuery,
            _: []const u8,
            _: []const u8,
            _: *graph_pattern_mod.WorkBudget,
            _: graph_query_mod.ExecutionScope,
        ) anyerror![]types.GraphPath {
            return error.TestUnexpectedResult;
        }

        fn executeGraphQuery(
            ctx: ?*anyopaque,
            alloc_inner: Allocator,
            _: *const types.NamedGraphQuery,
            start_key_refs: []const []const u8,
            target_keys: [][]u8,
            _: *graph_pattern_mod.WorkBudget,
            _: graph_query_mod.ExecutionScope,
        ) anyerror!graph_query_mod.GraphQueryResult {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.projected = true;
            try std.testing.expectEqual(@as(usize, 1), start_key_refs.len);
            try std.testing.expectEqualStrings("doc:z", start_key_refs[0]);
            try std.testing.expectEqual(@as(usize, 0), target_keys.len);
            return .{
                .nodes = try alloc_inner.alloc(graph_query_mod.GraphResultNode, 0),
                .matches = &.{},
            };
        }

        fn loadProjectedDocument(
            _: ?*anyopaque,
            _: Allocator,
            _: types.SearchRequest,
            _: []const u8,
        ) anyerror!?[]u8 {
            return null;
        }

        fn resolveHits(
            ctx: ?*anyopaque,
            alloc_inner: Allocator,
            _: types.SearchRequest,
            hits: []const types.SearchHit,
        ) anyerror!doc_set.ResolvedDocSet {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.resolve_calls += 1;
            try std.testing.expectEqual(@as(usize, 0), hits.len);
            return try doc_set.fromOrdinalsAlloc(alloc_inner, &.{});
        }

        fn resolveDocSetDocIds(
            _: ?*anyopaque,
            _: Allocator,
            _: *const doc_set.ResolvedDocSet,
            _: ?u64,
        ) anyerror!?[][]u8 {
            return error.TestUnexpectedResult;
        }
    };

    var harness = Harness{};
    const hit_z = try alloc.dupe(u8, "doc:z");
    defer alloc.free(hit_z);
    const hit_a = try alloc.dupe(u8, "doc:a");
    defer alloc.free(hit_a);
    const base_hits = [_]types.SearchHit{
        .{ .id = hit_z },
        .{ .id = hit_a },
    };
    const queries = [_]types.NamedGraphQuery{.{
        .name = "citations",
        .query = .{
            .query_type = .traverse,
            .index_name = "graph",
            .start_nodes = .{ .result_ref = .{ .ref = "$query_results", .limit = 1 } },
            .params = .{},
        },
    }};

    const results = try executeGraphQueries(alloc, .{}, &queries, &base_hits, @intCast(base_hits.len), .{
        .ctx = &harness,
        .func = Harness.execute,
        .resolve_hits_to_doc_set = Harness.resolveHits,
    });
    defer {
        for (results) |*result| result.deinit(alloc);
        alloc.free(results);
    }

    try std.testing.expect(harness.projected);
    try std.testing.expectEqual(@as(usize, 1), harness.resolve_calls);
}

test "executeGraphQueries releases graph result when doc-set materialization fails" {
    const alloc = std.testing.allocator;

    const Harness = struct {
        fn execute(
            _: ?*anyopaque,
            alloc_inner: Allocator,
            _: types.SearchRequest,
            named: *const types.NamedGraphQuery,
            _: []const NamedResultSet,
            _: RequestGraphBudgets,
        ) anyerror!types.GraphSearchResult {
            const hits = try alloc_inner.alloc(types.SearchHit, 1);
            errdefer alloc_inner.free(hits);
            hits[0] = .{ .id = try alloc_inner.dupe(u8, "doc:result") };
            return .{
                .name = try alloc_inner.dupe(u8, named.name),
                .hits = hits,
                .total_hits = 1,
            };
        }

        fn resolveHits(
            _: ?*anyopaque,
            _: Allocator,
            _: types.SearchRequest,
            hits: []const types.SearchHit,
        ) anyerror!doc_set.ResolvedDocSet {
            try std.testing.expectEqual(@as(usize, 1), hits.len);
            try std.testing.expectEqualStrings("doc:result", hits[0].id);
            return error.TestExpectedError;
        }
    };

    const queries = [_]types.NamedGraphQuery{.{
        .name = "citations",
        .query = .{
            .query_type = .traverse,
            .index_name = "graph",
            .start_nodes = .{ .keys = &.{"doc:start"} },
            .params = .{},
        },
    }};

    try std.testing.expectError(error.TestExpectedError, executeGraphQueries(alloc, .{}, &queries, &.{}, 0, .{
        .ctx = null,
        .func = Harness.execute,
        .resolve_hits_to_doc_set = Harness.resolveHits,
    }));
}

test "graph result_ref uses resolved doc-set for unbounded selectors" {
    const alloc = std.testing.allocator;

    const Harness = struct {
        projected: bool = false,
        resolved: bool = false,

        fn findShortestPath(
            _: ?*anyopaque,
            _: Allocator,
            _: *const types.NamedGraphQuery,
            _: []const u8,
            _: []const u8,
            _: *graph_pattern_mod.WorkBudget,
            _: graph_query_mod.ExecutionScope,
        ) anyerror!?types.GraphPath {
            return error.TestUnexpectedResult;
        }

        fn findKShortestPaths(
            _: ?*anyopaque,
            _: Allocator,
            _: *const types.NamedGraphQuery,
            _: []const u8,
            _: []const u8,
            _: *graph_pattern_mod.WorkBudget,
            _: graph_query_mod.ExecutionScope,
        ) anyerror![]types.GraphPath {
            return error.TestUnexpectedResult;
        }

        fn executeGraphQuery(
            ctx: ?*anyopaque,
            alloc_inner: Allocator,
            named: *const types.NamedGraphQuery,
            start_key_refs: []const []const u8,
            target_keys: [][]u8,
            _: *graph_pattern_mod.WorkBudget,
            _: graph_query_mod.ExecutionScope,
        ) anyerror!graph_query_mod.GraphQueryResult {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.projected = true;
            try std.testing.expectEqualStrings("tree_search", named.name);
            try std.testing.expectEqual(@as(usize, 2), start_key_refs.len);
            try std.testing.expectEqualStrings("doc:a", start_key_refs[0]);
            try std.testing.expectEqualStrings("doc:b", start_key_refs[1]);
            try std.testing.expectEqual(@as(usize, 0), target_keys.len);
            return .{
                .nodes = try alloc_inner.alloc(graph_query_mod.GraphResultNode, 0),
                .matches = &.{},
            };
        }

        fn loadProjectedDocument(
            _: ?*anyopaque,
            _: Allocator,
            _: types.SearchRequest,
            _: []const u8,
        ) anyerror!?[]u8 {
            return null;
        }

        fn resolveDocSetDocIds(
            ctx: ?*anyopaque,
            alloc_inner: Allocator,
            set: *const doc_set.ResolvedDocSet,
            generation: ?u64,
        ) anyerror!?[][]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.resolved = true;
            try std.testing.expectEqual(@as(?u64, 42), generation);
            try std.testing.expect(set.containsOrdinal(1));
            try std.testing.expect(set.containsOrdinal(2));

            var out = try alloc_inner.alloc([]u8, 2);
            errdefer alloc_inner.free(out);
            out[0] = try alloc_inner.dupe(u8, "doc:a");
            errdefer alloc_inner.free(out[0]);
            out[1] = try alloc_inner.dupe(u8, "doc:b");
            return out;
        }
    };

    var harness = Harness{};
    var resolved = try doc_set.fromOrdinalsAlloc(alloc, &.{ 2, 1 });
    defer resolved.deinit(alloc);
    const named_sets = [_]NamedResultSet{.{
        .name = "$query_results",
        .hits = &.{},
        .total_hits = 0,
        .resolved_doc_set = &resolved,
        .resolved_doc_set_complete = true,
    }};
    var named = types.NamedGraphQuery{
        .name = "tree_search",
        .query = .{
            .query_type = .traverse,
            .index_name = "doc_hierarchy",
            .start_nodes = .{ .result_ref = .{ .ref = "$query_results", .limit = 0 } },
            .params = .{},
        },
    };

    var result = try executeSingleNonPatternQueryWithSets(alloc, .{ .identity_read_generation = 42 }, &named, &named_sets, .{
        .ctx = &harness,
        .find_shortest_path = Harness.findShortestPath,
        .find_k_shortest_paths = Harness.findKShortestPaths,
        .execute_graph_query = Harness.executeGraphQuery,
        .load_projected_document = Harness.loadProjectedDocument,
        .resolve_doc_set_doc_ids = Harness.resolveDocSetDocIds,
    });
    defer result.deinit(alloc);

    try std.testing.expect(harness.resolved);
    try std.testing.expect(harness.projected);
}

test "graph result_ref fails closed when unbounded resolved doc-set cannot project" {
    const alloc = std.testing.allocator;

    var resolved = try doc_set.fromOrdinalsAlloc(alloc, &.{ 1, 2 });
    defer resolved.deinit(alloc);
    const hit = try alloc.dupe(u8, "doc:a");
    defer alloc.free(hit);
    const hits = [_]types.SearchHit{.{ .id = hit }};
    const named_sets = [_]NamedResultSet{.{
        .name = "$query_results",
        .hits = &hits,
        .total_hits = hits.len,
        .resolved_doc_set = &resolved,
        .resolved_doc_set_complete = true,
    }};
    const selector = graph_query_mod.NodeSelector{ .result_ref = .{ .ref = "$query_results", .limit = 0 } };

    try std.testing.expectError(error.UnsupportedQueryRequest, resolveGraphSelectorFromSets(alloc, selector, &named_sets, .{}));

    const Harness = struct {
        fn resolveDocSetDocIds(
            _: ?*anyopaque,
            _: Allocator,
            set: *const doc_set.ResolvedDocSet,
            _: ?u64,
        ) anyerror!?[][]u8 {
            try std.testing.expect(set.containsOrdinal(1));
            return null;
        }
    };
    try std.testing.expectError(error.UnsupportedQueryRequest, resolveGraphSelectorFromSets(alloc, selector, &named_sets, .{
        .func = Harness.resolveDocSetDocIds,
    }));
}

test "graph result_ref fails closed when unbounded named set is only a page" {
    const alloc = std.testing.allocator;

    var resolved = try doc_set.fromOrdinalsAlloc(alloc, &.{1});
    defer resolved.deinit(alloc);
    const hit = try alloc.dupe(u8, "doc:a");
    defer alloc.free(hit);
    const hits = [_]types.SearchHit{.{ .id = hit }};
    const named_sets = [_]NamedResultSet{.{
        .name = "$query_results",
        .hits = &hits,
        .total_hits = 2,
        .resolved_doc_set = &resolved,
    }};
    const selector = graph_query_mod.NodeSelector{ .result_ref = .{ .ref = "$query_results", .limit = 0 } };

    const Harness = struct {
        fn resolveDocSetDocIds(
            _: ?*anyopaque,
            _: Allocator,
            _: *const doc_set.ResolvedDocSet,
            _: ?u64,
        ) anyerror!?[][]u8 {
            return error.TestUnexpectedResult;
        }
    };
    try std.testing.expectError(error.UnsupportedQueryRequest, resolveGraphSelectorFromSets(alloc, selector, &named_sets, .{
        .func = Harness.resolveDocSetDocIds,
    }));
}

test "graph result_ref uses complete node doc-set when hits are paged" {
    const alloc = std.testing.allocator;

    const Harness = struct {
        seed_node_projection_count: usize = 0,
        dependent_key_count: usize = 0,

        fn executeGraphQuery(
            ctx: ?*anyopaque,
            alloc_inner: Allocator,
            req: types.SearchRequest,
            named: *const types.NamedGraphQuery,
            named_sets: []const NamedResultSet,
            _: RequestGraphBudgets,
        ) anyerror!types.GraphSearchResult {
            const self: *@This() = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
            if (std.mem.eql(u8, named.name, "seed")) {
                const nodes = try alloc_inner.alloc(graph_query_mod.GraphResultNode, 2);
                nodes[0] = .{ .key = try alloc_inner.dupe(u8, "doc:a"), .depth = 0, .distance = 1.0, .path = null, .path_edges = null };
                nodes[1] = .{ .key = try alloc_inner.dupe(u8, "doc:b"), .depth = 0, .distance = 2.0, .path = null, .path_edges = null };
                const hits = try alloc_inner.alloc(types.SearchHit, 1);
                hits[0] = .{ .id = try alloc_inner.dupe(u8, "doc:a") };
                return .{
                    .name = try alloc_inner.dupe(u8, named.name),
                    .nodes = nodes,
                    .hits = hits,
                    .total_hits = 2,
                };
            }

            const keys = try resolveGraphSelectorFromSets(alloc_inner, named.query.start_nodes, named_sets, .{
                .ctx = self,
                .func = resolveDocSetDocIds,
                .identity_read_generation = req.identity_read_generation,
            });
            defer {
                for (keys) |key| alloc_inner.free(key);
                if (keys.len > 0) alloc_inner.free(keys);
            }
            self.dependent_key_count = keys.len;
            const hits = try alloc_inner.alloc(types.SearchHit, keys.len);
            errdefer alloc_inner.free(hits);
            for (keys, 0..) |key, i| {
                hits[i] = .{ .id = try alloc_inner.dupe(u8, key) };
            }
            return .{
                .name = try alloc_inner.dupe(u8, named.name),
                .nodes = try alloc_inner.alloc(graph_query_mod.GraphResultNode, 0),
                .hits = hits,
                .total_hits = @intCast(hits.len),
            };
        }

        fn resolveNodesToDocSet(
            ctx: ?*anyopaque,
            alloc_inner: Allocator,
            _: types.SearchRequest,
            nodes: []const graph_query_mod.GraphResultNode,
        ) anyerror!doc_set.ResolvedDocSet {
            const self: *@This() = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
            if (nodes.len == 0) return .none;
            self.seed_node_projection_count += 1;
            try std.testing.expectEqual(@as(usize, 2), nodes.len);
            try std.testing.expectEqualStrings("doc:a", nodes[0].key);
            try std.testing.expectEqualStrings("doc:b", nodes[1].key);
            return try doc_set.fromOrdinalsAlloc(alloc_inner, &.{ 1, 2 });
        }

        fn resolveHitsToDocSet(
            _: ?*anyopaque,
            _: Allocator,
            _: types.SearchRequest,
            hits: []const types.SearchHit,
        ) anyerror!doc_set.ResolvedDocSet {
            if (hits.len == 1) return error.TestUnexpectedResult;
            return .none;
        }

        fn resolveDocSetDocIds(
            _: ?*anyopaque,
            alloc_inner: Allocator,
            set: *const doc_set.ResolvedDocSet,
            generation: ?u64,
        ) anyerror!?[][]u8 {
            try std.testing.expectEqual(@as(?u64, 42), generation);
            try std.testing.expect(set.containsOrdinal(1));
            try std.testing.expect(set.containsOrdinal(2));
            const out = try alloc_inner.alloc([]u8, 2);
            errdefer alloc_inner.free(out);
            out[0] = try alloc_inner.dupe(u8, "doc:a");
            errdefer alloc_inner.free(out[0]);
            out[1] = try alloc_inner.dupe(u8, "doc:b");
            return out;
        }
    };

    var harness = Harness{};
    var queries = [_]types.NamedGraphQuery{
        .{
            .name = "seed",
            .query = .{
                .query_type = .traverse,
                .index_name = "graph",
                .start_nodes = .{ .keys = &.{"doc:root"} },
                .params = .{},
            },
        },
        .{
            .name = "dependent",
            .query = .{
                .query_type = .traverse,
                .index_name = "graph",
                .start_nodes = .{ .result_ref = .{ .ref = "$graph_results.seed", .limit = 0 } },
                .params = .{},
            },
        },
    };

    const results = try executeGraphQueriesWithSets(alloc, .{ .limit = 1, .identity_read_generation = 42 }, &queries, &.{}, .{
        .ctx = &harness,
        .func = Harness.executeGraphQuery,
        .resolve_hits_to_doc_set = Harness.resolveHitsToDocSet,
        .resolve_nodes_to_doc_set = Harness.resolveNodesToDocSet,
    });
    defer {
        for (results) |*result| result.deinit(alloc);
        alloc.free(results);
    }

    try std.testing.expectEqual(@as(usize, 1), harness.seed_node_projection_count);
    try std.testing.expectEqual(@as(usize, 2), harness.dependent_key_count);
}

test "graph result_ref with limit preserves hit order" {
    const alloc = std.testing.allocator;

    const Harness = struct {
        projected: bool = false,

        fn findShortestPath(
            _: ?*anyopaque,
            _: Allocator,
            _: *const types.NamedGraphQuery,
            _: []const u8,
            _: []const u8,
            _: *graph_pattern_mod.WorkBudget,
            _: graph_query_mod.ExecutionScope,
        ) anyerror!?types.GraphPath {
            return error.TestUnexpectedResult;
        }

        fn findKShortestPaths(
            _: ?*anyopaque,
            _: Allocator,
            _: *const types.NamedGraphQuery,
            _: []const u8,
            _: []const u8,
            _: *graph_pattern_mod.WorkBudget,
            _: graph_query_mod.ExecutionScope,
        ) anyerror![]types.GraphPath {
            return error.TestUnexpectedResult;
        }

        fn executeGraphQuery(
            ctx: ?*anyopaque,
            alloc_inner: Allocator,
            _: *const types.NamedGraphQuery,
            start_key_refs: []const []const u8,
            target_keys: [][]u8,
            _: *graph_pattern_mod.WorkBudget,
            _: graph_query_mod.ExecutionScope,
        ) anyerror!graph_query_mod.GraphQueryResult {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.projected = true;
            try std.testing.expectEqual(@as(usize, 1), start_key_refs.len);
            try std.testing.expectEqualStrings("doc:z", start_key_refs[0]);
            try std.testing.expectEqual(@as(usize, 0), target_keys.len);
            return .{
                .nodes = try alloc_inner.alloc(graph_query_mod.GraphResultNode, 0),
                .matches = &.{},
            };
        }

        fn loadProjectedDocument(
            _: ?*anyopaque,
            _: Allocator,
            _: types.SearchRequest,
            _: []const u8,
        ) anyerror!?[]u8 {
            return null;
        }

        fn resolveDocSetDocIds(
            _: ?*anyopaque,
            _: Allocator,
            _: *const doc_set.ResolvedDocSet,
            _: ?u64,
        ) anyerror!?[][]u8 {
            return error.TestUnexpectedResult;
        }
    };

    var harness = Harness{};
    var resolved = try doc_set.fromOrdinalsAlloc(alloc, &.{ 1, 2 });
    defer resolved.deinit(alloc);
    const hit_z = try alloc.dupe(u8, "doc:z");
    defer alloc.free(hit_z);
    const hit_a = try alloc.dupe(u8, "doc:a");
    defer alloc.free(hit_a);
    const hits = [_]types.SearchHit{
        .{ .id = hit_z },
        .{ .id = hit_a },
    };
    const named_sets = [_]NamedResultSet{.{
        .name = "$query_results",
        .hits = &hits,
        .total_hits = hits.len,
        .resolved_doc_set = &resolved,
    }};
    var named = types.NamedGraphQuery{
        .name = "tree_search",
        .query = .{
            .query_type = .traverse,
            .index_name = "doc_hierarchy",
            .start_nodes = .{ .result_ref = .{ .ref = "$query_results", .limit = 1 } },
            .params = .{},
        },
    };

    var result = try executeSingleNonPatternQueryWithSets(alloc, .{}, &named, &named_sets, .{
        .ctx = &harness,
        .find_shortest_path = Harness.findShortestPath,
        .find_k_shortest_paths = Harness.findKShortestPaths,
        .execute_graph_query = Harness.executeGraphQuery,
        .load_projected_document = Harness.loadProjectedDocument,
        .resolve_doc_set_doc_ids = Harness.resolveDocSetDocIds,
    });
    defer result.deinit(alloc);

    try std.testing.expect(harness.projected);
}

test "graph query result doc-set resolution receives identity generation" {
    const alloc = std.testing.allocator;

    const Harness = struct {
        saw_generation: bool = false,

        fn execute(
            _: ?*anyopaque,
            alloc_inner: Allocator,
            req: types.SearchRequest,
            named: *const types.NamedGraphQuery,
            _: []const NamedResultSet,
            _: RequestGraphBudgets,
        ) anyerror!types.GraphSearchResult {
            try std.testing.expectEqual(@as(?u64, 42), req.identity_read_generation);
            const hits = try alloc_inner.alloc(types.SearchHit, 1);
            hits[0] = .{ .id = try alloc_inner.dupe(u8, "doc:a") };
            return .{
                .name = try alloc_inner.dupe(u8, named.name),
                .hits = hits,
                .total_hits = 1,
            };
        }

        fn resolve(
            ctx: ?*anyopaque,
            alloc_inner: Allocator,
            req: types.SearchRequest,
            hits: []const types.SearchHit,
        ) anyerror!doc_set.ResolvedDocSet {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            try std.testing.expectEqual(@as(?u64, 42), req.identity_read_generation);
            try std.testing.expectEqual(@as(usize, 1), hits.len);
            try std.testing.expectEqualStrings("doc:a", hits[0].id);
            self.saw_generation = true;
            return try doc_set.fromOrdinalsAlloc(alloc_inner, &.{7});
        }
    };

    var harness = Harness{};
    const queries = [_]types.NamedGraphQuery{.{
        .name = "g",
        .query = .{
            .query_type = .traverse,
            .index_name = "graph",
            .start_nodes = .{ .keys = &.{"doc:a"} },
            .params = .{},
        },
    }};

    const results = try executeGraphQueriesWithSets(alloc, .{
        .identity_read_generation = 42,
    }, &queries, &.{}, .{
        .ctx = &harness,
        .func = Harness.execute,
        .resolve_hits_to_doc_set = Harness.resolve,
    });
    defer {
        for (results) |*result| result.deinit(alloc);
        alloc.free(results);
    }

    try std.testing.expect(harness.saw_generation);
}
test "db query result shape executeSingleNonPatternQueryWithSets hides metric status unless requested" {
    const alloc = std.testing.allocator;

    const Harness = struct {
        fn findShortestPath(
            _: ?*anyopaque,
            _: Allocator,
            _: *const types.NamedGraphQuery,
            _: []const u8,
            _: []const u8,
            _: *graph_pattern_mod.WorkBudget,
            _: graph_query_mod.ExecutionScope,
        ) anyerror!?types.GraphPath {
            return null;
        }

        fn findKShortestPaths(
            _: ?*anyopaque,
            alloc_inner: Allocator,
            _: *const types.NamedGraphQuery,
            _: []const u8,
            _: []const u8,
            _: *graph_pattern_mod.WorkBudget,
            _: graph_query_mod.ExecutionScope,
        ) anyerror![]types.GraphPath {
            return try alloc_inner.alloc(types.GraphPath, 0);
        }

        fn executeGraphQuery(
            _: ?*anyopaque,
            alloc_inner: Allocator,
            _: *const types.NamedGraphQuery,
            _: []const []const u8,
            _: [][]u8,
            _: *graph_pattern_mod.WorkBudget,
            _: graph_query_mod.ExecutionScope,
        ) anyerror!graph_query_mod.GraphQueryResult {
            const metric_status = try alloc_inner.alloc(graph_query_mod.GraphMetricStatus, 1);
            metric_status[0] = .{
                .name = try alloc_inner.dupe(u8, "pagerank"),
                .state = .fresh,
                // The public status reports the published edge generation,
                // independently of the metric image's publication identifier.
                .published_generation = 17,
                .published_edge_generation = 5,
                .edge_generation = 5,
                .target_edge_generation = 5,
                .progress = 1.0,
                .converged = true,
            };
            return .{
                .nodes = try alloc_inner.alloc(graph_query_mod.GraphResultNode, 0),
                .matches = &.{},
                .metric_status = metric_status,
            };
        }

        fn loadProjectedDocument(
            _: ?*anyopaque,
            _: Allocator,
            _: types.SearchRequest,
            _: []const u8,
        ) anyerror!?[]u8 {
            return null;
        }
    };

    const graph_metric_orders = [_]graph_query_mod.GraphMetricOrder{.{
        .name = "pagerank",
        .freshness = .published,
    }};
    var named = types.NamedGraphQuery{
        .name = "tree_search",
        .query = .{
            .query_type = .traverse,
            .index_name = "doc_hierarchy",
            .start_nodes = .{ .keys = &.{"doc:root"} },
            .params = .{},
            .order_by = &graph_metric_orders,
        },
    };
    const executor = NonPatternQueryExecutor{
        .ctx = null,
        .find_shortest_path = Harness.findShortestPath,
        .find_k_shortest_paths = Harness.findKShortestPaths,
        .execute_graph_query = Harness.executeGraphQuery,
        .load_projected_document = Harness.loadProjectedDocument,
    };

    var hidden = try executeSingleNonPatternQueryWithSets(alloc, .{ .limit = 10 }, &named, &.{}, executor);
    defer hidden.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 0), hidden.metric_status.len);

    named.query.include_metric_status = true;
    var included = try executeSingleNonPatternQueryWithSets(alloc, .{ .limit = 10 }, &named, &.{}, executor);
    defer included.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), included.metric_status.len);
    try std.testing.expectEqualStrings("pagerank", included.metric_status[0].name);
    try std.testing.expectEqual(@as(u64, 5), included.metric_status[0].published_generation);
}

test "graph metric status clone owns active build worker id" {
    const alloc = std.testing.allocator;

    const worker_id = try alloc.dupe(u8, "worker-a");
    defer alloc.free(worker_id);
    const statuses = [_]graph_query_mod.GraphMetricStatus{.{
        .name = "pagerank",
        .state = .building,
        .phase = .computing,
        .build_queued = true,
        .building_generation = 7,
        .build_job_id = 12345,
        .build_iteration = 3,
        .build_worker_id = worker_id,
    }};

    const cloned = try cloneGraphMetricStatusesFromGraph(alloc, &statuses);
    defer {
        for (cloned) |*status| status.deinit(alloc);
        alloc.free(cloned);
    }

    try std.testing.expectEqual(@as(usize, 1), cloned.len);
    try std.testing.expectEqualStrings("worker-a", cloned[0].build_worker_id);
    try std.testing.expect(cloned[0].build_worker_id.ptr != worker_id.ptr);
    try std.testing.expectEqual(@as(u64, 12345), cloned[0].build_job_id);
}

test "cloneNamedSetAsResult retains complete member payload under allocation failure" {
    const AllocationHarness = struct {
        fn run(alloc: Allocator) !void {
            const source = [_]types.SearchHit{.{
                .id = @constCast("chunk:0"),
                .stored_data = @constCast("{\"text\":true}"),
                .index_scores = @constCast(&[_]fusion_mod.IndexScore{.{ .index_name = "text", .score = 1.0 }}),
                .chunk_hits = @constCast(&[_]types.ChunkHit{
                    .{ .id = @constCast("child:0"), .stored_data = @constCast("{\"child\":true}"), .ancestor_source_data = @constCast("{\"source\":true}"), .artifact_ref = .{ .document_id = @constCast("doc:a"), .name = @constCast("chunks"), .kind = .chunk, .chunk_id = 0 } },
                    .{ .id = @constCast("child:1"), .ancestor_unit_data = @constCast("{\"unit\":true}") },
                }),
                .ancestor_source_data = @constCast("{\"source\":true}"),
                .ancestor_unit_data = @constCast("{\"unit\":true}"),
                .artifact_ref = .{
                    .document_id = @constCast("doc:a"),
                    .name = @constCast("chunks"),
                    .kind = .chunk,
                    .chunk_id = 0,
                    .unit_id = @constCast("unit:a"),
                    .source = .{ .kind = .asset, .name = @constCast("units"), .unit_id = @constCast("unit:a") },
                },
            }};
            var result = try cloneNamedSetAsResult(alloc, .{ .name = "only", .hits = &source, .total_hits = 1 }, false);
            defer result.deinit();
            try std.testing.expect(result.hits[0].ancestor_source_data != null);
            try std.testing.expect(result.hits[0].ancestor_unit_data != null);
            try std.testing.expect(result.hits[0].stored_data == null);
            try std.testing.expectEqual(@as(usize, 1), result.hits[0].index_scores.len);
            try std.testing.expect(result.hits[0].artifact_ref != null);
            try std.testing.expectEqual(@as(usize, 2), result.hits[0].chunk_hits.len);
            try std.testing.expectEqualStrings(source[0].chunk_hits[0].stored_data.?, result.hits[0].chunk_hits[0].stored_data.?);
            try std.testing.expectEqualStrings(source[0].chunk_hits[1].ancestor_unit_data.?, result.hits[0].chunk_hits[1].ancestor_unit_data.?);
            var included = try cloneNamedSetAsResult(alloc, .{ .name = "only", .hits = &source, .total_hits = 1 }, true);
            defer included.deinit();
            try std.testing.expectEqualStrings(source[0].stored_data.?, included.hits[0].stored_data.?);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, AllocationHarness.run, .{});
}

test "fuseNamedSets preserves complete member identities under allocation failure" {
    const AllocationHarness = struct {
        fn run(alloc: Allocator) !void {
            const first = [_]types.SearchHit{.{
                .id = @constCast("doc:a"),
                .source_table = @constCast("table:a"),
                .doc_ordinal = 7,
                .score = 0.8,
                .artifact_ref = .{ .document_id = @constCast("doc:a"), .name = @constCast("first_embedding"), .kind = .embedding },
            }};
            const second = [_]types.SearchHit{.{
                .id = @constCast("doc:a"),
                .source_table = @constCast("table:a"),
                .doc_ordinal = 7,
                .score = 0.9,
                .artifact_ref = .{ .document_id = @constCast("doc:a"), .name = @constCast("second_embedding"), .kind = .embedding },
            }};
            const Harness = struct {
                fn load(_: ?*anyopaque, _: Allocator, _: types.SearchRequest, _: []const u8) anyerror!?[]u8 {
                    return null;
                }
            };
            inline for ([_]fusion_mod.FusionStrategy{ .rrf, .rsf }) |strategy| {
                var result = try fuseNamedSets(alloc, .{ .return_mode = .member, .limit = 10, .include_stored = false, .merge_config = .{ .strategy = strategy } }, &.{
                    .{ .name = "first", .hits = &first, .total_hits = 1 },
                    .{ .name = "second", .hits = &second, .total_hits = 1 },
                    .{ .name = "repeat", .hits = &first, .total_hits = 1 },
                }, .{ .ctx = null, .load_projected_document = Harness.load });
                defer result.deinit();
                try std.testing.expectEqual(@as(usize, 2), result.hits.len);
                try std.testing.expectEqual(@as(u32, 2), result.total_hits);
                for (result.hits) |hit| {
                    try std.testing.expectEqualStrings("doc:a", hit.id);
                    try std.testing.expectEqualStrings("table:a", hit.source_table.?);
                    try std.testing.expectEqual(@as(?doc_set.DocOrdinal, 7), hit.doc_ordinal);
                    if (std.mem.eql(u8, hit.artifact_ref.?.name, "first_embedding"))
                        try std.testing.expectEqual(@as(usize, 2), hit.index_scores.len);
                }
            }
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, AllocationHarness.run, .{});
}

test "fuseNamedSets member identity separates tables and ignores public id aliases" {
    const alloc = std.testing.allocator;
    const ref: types.ArtifactRef = .{ .document_id = @constCast("doc:a"), .name = @constCast("embedding"), .kind = .embedding };
    const first = [_]types.SearchHit{.{ .id = @constCast("doc:a"), .source_table = @constCast("a"), .artifact_ref = ref, .score = 1 }};
    const alias = [_]types.SearchHit{.{ .id = @constCast("alias"), .source_table = @constCast("a"), .artifact_ref = ref, .score = 1 }};
    const other = [_]types.SearchHit{.{ .id = @constCast("doc:a"), .source_table = @constCast("b"), .artifact_ref = ref, .score = 1 }};
    const Harness = struct {
        fn load(_: ?*anyopaque, _: Allocator, _: types.SearchRequest, _: []const u8) anyerror!?[]u8 {
            return null;
        }
    };
    var result = try fuseNamedSets(alloc, .{ .return_mode = .chunk, .limit = 10, .include_stored = false }, &.{
        .{ .name = "first", .hits = &first, .total_hits = 1 },
        .{ .name = "alias", .hits = &alias, .total_hits = 1 },
        .{ .name = "other", .hits = &other, .total_hits = 1 },
    }, .{ .ctx = null, .load_projected_document = Harness.load });
    defer result.deinit();
    try std.testing.expectEqual(@as(usize, 2), result.hits.len);
    for (result.hits) |hit| {
        try std.testing.expectEqualStrings("doc:a", hit.id);
        try std.testing.expectEqual(@as(usize, if (std.mem.eql(u8, hit.source_table.?, "a")) 2 else 1), hit.index_scores.len);
    }
}

test "external lake shared standard range preserves exact integer order above 2^53 and mixed float boundaries" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const ca = arena.allocator();
    const parsed = try std.json.parseFromSlice(std.json.Value, ca,
        \\{"range":{"amount":{"gt":9007199254740992}}}
    , .{});
    const filter = try compilePatternFilter(ca, parsed.value);
    for ([_]std.json.Value{ .{ .integer = 9007199254740993 }, .{ .integer = 9007199254740994 } }) |value| {
        var doc: std.json.Value = .{ .object = .empty };
        try doc.object.put(ca, "amount", value);
        try std.testing.expect(try filter.matches(ca, "doc", doc));
    }
    var doc: std.json.Value = .{ .object = .empty };
    try doc.object.put(ca, "amount", .{ .float = 9007199254740992.0 });
    try std.testing.expect(!try filter.matches(ca, "doc", doc));
}

test "external lake shared temporal ranges compare signed nanoseconds and offset strings" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parsed = try std.json.parseFromSlice(std.json.Value, a,
        \\{"range":{"ts":{"gte":"1969-12-31T23:59:59.999999999Z","lt":"1970-01-01T01:00:00.000000001+01:00"}}}
    , .{});
    const filter = try compilePatternFilter(a, parsed.value);
    for ([_]std.json.Value{ .{ .integer = -1 }, .{ .integer = 0 }, .{ .string = "1970-01-01T01:00:00+01:00" } }) |value| {
        var doc: std.json.Value = .{ .object = .empty };
        try doc.object.put(a, "ts", value);
        try std.testing.expect(try filter.matches(a, "doc", doc));
    }
    for ([_]std.json.Value{ .{ .integer = -2 }, .{ .integer = 1 }, .null }) |value| {
        var doc: std.json.Value = .{ .object = .empty };
        try doc.object.put(a, "ts", value);
        try std.testing.expect(!try filter.matches(a, "doc", doc));
    }
}

test "external lake temporal numeric ranges preserve timestamps beyond i64" {
    const lower: PatternJsonRangeBound = .{ .value = .{ .integer = std.math.minInt(i64) }, .inclusive = true };
    const upper: PatternJsonRangeBound = .{ .value = .{ .number_string = "9223372036854775809" }, .inclusive = false };
    try std.testing.expect(try jsonValueMatchesStandardRange(.{ .number_string = "9223372036854775808" }, lower, upper));
    try std.testing.expect(try jsonValueMatchesStandardRange(.{ .integer = 0 }, lower, upper));
    try std.testing.expect(!try jsonValueMatchesStandardRange(.{ .number_string = "9223372036854775809" }, lower, upper));
    try std.testing.expect(!try jsonValueMatchesStandardRange(.{ .number_string = "-9223372036854775809" }, lower, upper));
}

test "prepared pattern filters borrow validated document spans with unchanged semantics" {
    const a = std.testing.allocator;
    const wide = try a.alloc(u8, 2 << 20);
    defer a.free(wide);
    @memset(wide, 'x');
    const raw = try std.json.Stringify.valueAlloc(a, .{
        .tenant = "acme",
        .body = wide,
        .payload = .{ .name = "gold", .body = wide, .number = @as(i64, 9007199254740993) },
        .items = .{ .{ .name = "alpha", .body = wide }, .{ .name = "beta", .body = wide } },
        .nil = @as(?u8, null),
    }, .{});
    defer a.free(raw);
    var ordinary = try std.json.parseFromSlice(std.json.Value, a, raw, .{});
    defer ordinary.deinit();
    for ([_][]const u8{
        "{\"term\":{\"tenant\":\"acme\"}}",
        "{\"term\":{\"payload.name\":\"gold\"}}",
        "{\"term\":{\"/payload/number\":9007199254740993}}",
        "{\"prefix\":{\"items.name\":\"al\"}}",
        "{\"term\":{\"/items/1/name\":\"beta\"}}",
        "{\"term\":{\"/items/01/name\":\"beta\"}}",
        "{\"exists\":{\"field\":\"body\"}}",
        "{\"exists\":{\"field\":\"nil\"}}",
        "{\"exists\":{\"field\":\"missing\"}}",
        "{\"bool\":{\"must\":[{\"term\":{\"tenant\":\"acme\"}}],\"should\":[{\"term\":{\"payload.name\":\"gold\"}}],\"minimum_should_match\":1,\"must_not\":[{\"term\":{\"tenant\":\"other\"}}]}}",
    }) |query| {
        var filter = try PreparedPatternFilter.init(a, query);
        defer filter.deinit();
        const expected = try filter.matchesJson(a, "a", ordinary.value);
        var quota: @import("../../lite/test_allocator.zig").BudgetAllocator = .{ .backing = a, .limit = 128 << 10 };
        try std.testing.expectEqual(expected, try filter.matchesStored(quota.allocator(), "a", raw));
        try std.testing.expectEqual(@as(usize, 0), quota.live);
        try std.testing.expect(quota.peak < 128 << 10);
    }
}

test "projected root fields evaluate hourly scan predicates without scratch allocations" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var include = try PreparedPatternFilter.init(a,
        \\{"bool":{"must":[
        \\  {"date_range":{"path":"/at","start_ns":1796083200000000000,"end_ns":1796169600000000000,"inclusive_start":true,"inclusive_end":false}},
        \\  {"term":{"path":"/other","value":"2026-12-01T00:00:00Z"}}
        \\]}}
    );
    defer include.deinit();
    var exclude = try PreparedPatternFilter.init(a,
        \\{"term":{"path":"/other","value":"2026-12-01T01:00:00Z"}}
    );
    defer exclude.deinit();
    const filters = try PreparedPatternFilter.RowFilters.init(arena.allocator(), &include, &exclude);
    for ([_]struct { row: []const u8, want: bool }{
        .{ .row = "{\"at\":\"2026-12-01T00:00:00Z\",\"other\":\"2026-12-01T00:00:00Z\"}", .want = true },
        .{ .row = "{\"at\":\"2026-12-02T00:00:00Z\",\"other\":\"2026-12-01T00:00:00Z\"}", .want = false },
        .{ .row = "{\"at\":\"2026-12-01T12:00:00Z\"}", .want = false },
        .{ .row = "{\"at\":\"2026-12-01T12:00:00Z\",\"other\":[\"2026-12-01T00:00:00Z\",\"2026-12-01T01:00:00Z\"]}", .want = false },
    }) |case| {
        // Isolate predicate evaluation from row preparation. Both the view
        // traversal and predicate scratch must work from the cached values.
        var view = JsonView.init(arena.allocator(), case.row);
        view.parse_numbers = true;
        try view.prepareProjection(filters.selector.?, .all, .object_only);
        for ([_][]const u8{ "at", "other" }) |name| {
            const node = (try view.field(&view.root, name)) orelse continue;
            _ = try view.materialize(node);
        }
        view.alloc = std.testing.failing_allocator;
        const matched = try filters.matchProjectedRow(std.testing.failing_allocator, "id", &view);
        try std.testing.expectEqual(case.want, matched != null);
        if (matched) |date| {
            try std.testing.expect(date.node == (try view.field(&view.root, "at")).?);
            try std.testing.expectEqual(@as(?i128, 1796083200000000000), date.instant);
        }
    }
}

test "projected root fields compile signed date bounds once for scalar and array predicates" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const range = try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(),
        \\{"start_ns":"1969-12-31T23:59:59Z","end_ns":0,"inclusive_start":false,"inclusive_end":true}
    , .{});
    const bounds = try CompiledDateRange.init(range);
    const aliases = try CompiledDateRange.init(try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(),
        \\{"start":"1969-12-31T23:59:59Z","end":"1970-01-01T00:00:00Z","inclusive_start":false,"inclusive_end":true}
    , .{}));
    try std.testing.expectEqualDeep(bounds, aliases);
    const mixed = try CompiledDateRange.init(try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(),
        \\{"start_ns":-1000000000,"start":1,"end":0,"inclusive_start":false,"inclusive_end":true}
    , .{}));
    try std.testing.expectEqualDeep(bounds, mixed);
    try std.testing.expect(!bounds.matches(&.{.{ .integer = -1_000_000_000 }}));
    try std.testing.expect(bounds.matches(&.{.{ .integer = 0 }}));
    try std.testing.expect(!bounds.matches(&.{ .null, .{ .string = "invalid" }, .{ .integer = 1 } }));
    const values = try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(), "[1,[null,-1],99]", .{});
    try std.testing.expect(bounds.matches(&.{values}));
    const defaults = try CompiledDateRange.init(try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(),
        \\{"start_ns":0,"end_ns":1}
    , .{}));
    try std.testing.expect(defaults.matches(&.{.{ .integer = 0 }}));
    try std.testing.expect(!defaults.matches(&.{.{ .integer = 1 }}));
    for ([_][]const u8{ "{}", "{\"start_ns\":0,\"inclusive_end\":1}", "{\"end_ns\":\"invalid\"}" }) |invalid| {
        const query = try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(), invalid, .{});
        try std.testing.expectError(error.InvalidArgument, CompiledDateRange.init(query));
    }
}

test "projected root fields preserve member semantics and nested fallback" {
    const a = std.testing.allocator;
    const row =
        \\{"nil":null,"a/b~c":"escaped","01":"literal","tags":["red","green"],"items":[{"name":"Ada"}]}
    ;
    var parsed = try std.json.parseFromSlice(std.json.Value, a, row, .{});
    defer parsed.deinit();
    for ([_]struct { query: []const u8, want: bool }{
        .{ .query = "{\"exists\":{\"field\":\"nil\"}}", .want = true },
        .{ .query = "{\"exists\":{\"field\":\"absent\"}}", .want = false },
        .{ .query = "{\"term\":{\"nil\":null}}", .want = true },
        .{ .query = "{\"term\":{\"absent\":null}}", .want = false },
        .{ .query = "{\"term\":{\"/a~1b~0c\":\"escaped\"}}", .want = true },
        .{ .query = "{\"term\":{\"/01\":\"literal\"}}", .want = true },
        .{ .query = "{\"wildcard\":{\"tags\":\"gr*\"}}", .want = true },
        .{ .query = "{\"term\":{\"items.name\":\"Ada\"}}", .want = true },
        .{ .query = "{\"term\":{\"/items/00/name\":\"Ada\"}}", .want = false },
    }) |case| {
        var filter = try PreparedPatternFilter.init(a, case.query);
        defer filter.deinit();
        try std.testing.expectEqual(case.want, try filter.matchesJson(a, "id", parsed.value));
        try std.testing.expectEqual(case.want, try filter.matchesStored(a, "id", row));
    }
}

test "paired row filters share one projection for exact ranges and exclusions" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var include = try PreparedPatternFilter.init(a,
        \\{"range":{"amount":{"gt":9007199254740992}}}
    );
    defer include.deinit();
    var exclude = try PreparedPatternFilter.init(a,
        \\{"disjuncts":[{"range":{"amount":{"gt":9007199254740993}}},{"term":{"/meta/status":"blocked"}}]}
    );
    defer exclude.deinit();
    const Filters = PreparedPatternFilter.RowFilters;
    const paired = try Filters.init(arena.allocator(), &include, &exclude);
    try std.testing.expect(paired.selector != null);
    const separate = Filters{ .positive = &include, .negative = &exclude };
    for ([_]struct { row: []const u8, want: bool }{
        .{ .row = "{\"amount\":9007199254740992}", .want = false },
        // Rounding the row value to f64 would put it on the excluded boundary.
        .{ .row = "{\"amount\":9007199254740992.1}", .want = true },
        .{ .row = "{\"amount\":9007199254740993}", .want = true },
        .{ .row = "{\"amount\":9007199254740994}", .want = false },
        .{ .row = "{\"amount\":9007199254740993,\"meta\":{\"status\":\"blocked\"}}", .want = false },
        .{ .row = "42", .want = false },
    }) |case| {
        try std.testing.expectEqual(case.want, try separate.matchesStored(a, "id", case.row));
        try std.testing.expectEqual(case.want, try paired.matchesStored(a, "id", case.row));
    }
}

test "prepared pattern filters borrow spans without hiding invalid documents" {
    const a = std.testing.allocator;
    var filter = try PreparedPatternFilter.init(a, "{\"term\":{\"tenant\":\"acme\"}}");
    defer filter.deinit();
    for ([_][]const u8{
        "{\"tenant\":\"acme\",\"body\":{\"x\":1,\"x\":2}}",
        "{\"tenant\":\"acme\",\"body\":1,\"body\":2}",
    }) |raw| try std.testing.expectError(error.DuplicateField, filter.matchesStored(a, "a", raw));
    try std.testing.expectError(error.SyntaxError, filter.matchesStored(a, "a", "{\"tenant\":\"acme\",\"body\":[}"));
    var all = try PreparedPatternFilter.init(a, "{\"match_all\":{}}");
    defer all.deinit();
    try std.testing.expect(try all.matchesStored(a, "a", "42"));
}

test "prepared pattern filters borrow spans preserving parser failures and allocation cleanup" {
    const a = std.testing.allocator;
    var filter = try PreparedPatternFilter.init(a, "{\"term\":{\"tenant\":\"acme\"}}");
    defer filter.deinit();
    for ([_][]const u8{
        "{\"tenant\":\"acme\",\"body\":\"\\uD800\"}",
        "{\"tenant\":\"acme\",\"body\":\"\\uZZZZ\"}",
        "{\"tenant\":\"acme\",\"body\":\"\xff\"}",
        "{\"tenant\":\"acme\",\"body\":1e99999}",
        "{\"tenant\":\"acme\",\"body\":18446744073709551616}",
    }) |raw| {
        var parsed = std.json.parseFromSlice(std.json.Value, a, raw, .{}) catch |expected| {
            try std.testing.expectError(expected, filter.matchesStored(a, "a", raw));
            continue;
        };
        defer parsed.deinit();
        try std.testing.expectEqual(try filter.matchesJson(a, "a", parsed.value), try filter.matchesStored(a, "a", raw));
    }
    try std.testing.checkAllAllocationFailures(a, struct {
        fn run(alloc: Allocator) !void {
            var prepared = try PreparedPatternFilter.init(alloc, "{\"term\":{\"nested.tenant\":\"acme\"}}");
            defer prepared.deinit();
            try std.testing.expect(try prepared.matchesStored(alloc, "a", "{\"nested\":{\"tenant\":\"acme\",\"ignored\":[1,2,3]}}"));
        }
    }.run, .{});
}

test "prepared pattern filters retain logical value numeric member fanout" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const filter = try std.json.parseFromSliceLeaky(std.json.Value, a,
        \\{"value":{"kind":"contains","field":"a.0","text":"yes"}}
    , .{});
    var prepared = try PreparedPatternFilter.initValue(a, filter);
    defer prepared.deinit();
    try std.testing.expect(prepared.selector == null);
    const documents = [_][]const u8{
        \\{"a":[{"0":"yes"}]}
        ,
        \\{"a":[{"0":"no"},{"0":"yes"}]}
        ,
        \\{"a":["yes"]}
        ,
    };
    for (documents, [_]bool{ true, true, false }) |document, expected| {
        try std.testing.expectEqual(expected, try prepared.matchesStored(a, "doc", document));
        const decoded = try std.json.parseFromSliceLeaky(std.json.Value, a, document, .{});
        try std.testing.expectEqual(expected, try prepared.matchesJson(a, "doc", decoded));
    }
}
