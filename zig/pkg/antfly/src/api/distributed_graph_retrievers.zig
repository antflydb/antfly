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

//! `retrievers.<name>.traverse` (`SearchRequest.graph_retrievers`) on a
//! multi-shard table. The shard-local executor
//! (`search_exec.appendGraphRetrieverSets`) seeds each traversal from its
//! own shard's local named list and fuses locally, so a global top-k seed
//! that lives on another shard is invisible, and nodes reached only through
//! edges on another shard are never found. This module runs the same
//! named-list/traversal/fusion pipeline at the coordinator instead: one
//! fanout returns every shard's lists (`fusion_union`), the coordinator
//! rebuilds each list's global ranking, each traversal runs across every
//! shard from the global list through
//! `distributed_graph.executeCrossRangeGraphRetriever`, and the named sets
//! are fused once, globally, with `graph_exec.fuseNamedSets`. Requests that
//! fuse several lists without traversals take the same path.
//!
//! A single group can usually fuse locally. Statement readers that
//! supply traversal seeds and requests that consume whole ranked lists
//! also use the coordinator (see `requiresCoordinatorFusion`).

const std = @import("std");
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const query_authorization = @import("query_authorization.zig");
const db_mod = @import("antfly_local_sources").api_local_graph.db_mod;
const graph_query_mod = @import("antfly_local_sources").graph_query;
const member_identity = @import("antfly_local_sources").storage_db_query_member_identity;
const graph_exec = @import("antfly_local_sources").storage_db_query_graph_exec;
const table_catalog = @import("table_catalog.zig");
const distributed_graph = @import("distributed_graph.zig");
const graph_work_budget = @import("antfly_local_sources").graph_work_budget;
const raft_mod = @import("../raft/mod.zig");
const search_exec = @import("antfly_local_sources").storage_db_query_search_exec;
pub const control_contract = @import("antfly_local_sources").storage_db_query_control_contract;

/// Routes a per-shard-group fanout call (`queryProvisionedAcrossGroups` or
/// `queryHostedAcrossGroups`) through a type-erased callback so this module
/// does not need to know which table-read source owns the request.
pub const AcrossGroupsFanout = struct {
    ctx: ?*anyopaque,
    func: *const fn (
        ctx: ?*anyopaque,
        alloc: std.mem.Allocator,
        group_ids: []const u64,
        req: db_mod.types.SearchRequest,
        table_name: []const u8,
        consistency: raft_mod.ReadConsistency,
        required_identity_generations: ?[]const ?u64,
    ) anyerror!db_mod.types.SearchResult,

    fn call(
        self: AcrossGroupsFanout,
        alloc: std.mem.Allocator,
        group_ids: []const u64,
        req: db_mod.types.SearchRequest,
        table_name: []const u8,
        consistency: raft_mod.ReadConsistency,
        required_identity_generations: ?[]const ?u64,
    ) !db_mod.types.SearchResult {
        // These callbacks run on the coordinator. A ranked union, membership
        // lookup or hydration pass may outlive its grant while shards reply.
        try query_authorization.checkCoordinator(&req);
        var result = self.func(self.ctx, alloc, group_ids, req, table_name, consistency, required_identity_generations) catch |err|
            return query_authorization.coordinatorFailure(&req, err);
        errdefer result.deinit();
        try query_authorization.checkCoordinator(&req);
        return result;
    }

    /// Reached IDs and their stored values belong to the same source
    /// snapshot as the ranked lists. Pin each shard before the lookup and
    /// verify the returned snapshot before using any membership or body.
    pub fn callSelected(
        self: AcrossGroupsFanout,
        alloc: std.mem.Allocator,
        group_ids: []const u64,
        req: db_mod.types.SearchRequest,
        table_name: []const u8,
        consistency: raft_mod.ReadConsistency,
        source: db_mod.types.SearchResult,
    ) !db_mod.types.SearchResult {
        // A retained carrier executes the immutable original cover. Its
        // current routing group has no identity in that cover.
        if (usesRetainedQueryCarrier(req)) {
            if (group_ids.len != 1) return error.CatalogGenerationChanged;
            return self.call(alloc, group_ids, req, table_name, consistency, null);
        }
        const tokens = source.shard_identity_read_generations;
        if (tokens.len != group_ids.len or tokens.len == 0) return error.TopologyChanged;
        const generations = try alloc.alloc(?u64, group_ids.len);
        defer alloc.free(generations);
        for (group_ids, generations) |group, *generation|
            generation.* = try distributed_graph.identityReadGenerationForGroup(null, tokens, group);
        var result = try self.call(alloc, group_ids, req, table_name, consistency, generations);
        errdefer result.deinit();
        try distributed_graph.validateMatchingSourceSnapshots(source, result);
        return result;
    }
};

const usesRetainedQueryCarrier = db_mod.types.SearchRequest.usesRetainedQueryCarrier;

/// Several groups fuse at the coordinator: every request with traversal
/// retrievers, and every request that fuses more than one ranked list (each
/// shard otherwise ranks lists over its own documents only, so per-shard
/// fusion can rank a document differently than one node would).
///
/// `graph` operations and grouped hierarchy matches take their own
/// coordinators, which fuse their base retrieval through this module
/// (`graphCoordinatorBaseRequest`, `requiresGroupedSelectionFusion`).
pub fn requiresCoordinatorFusion(statement_active: bool, group_count: usize, req: db_mod.types.SearchRequest) bool {
    if (req.hierarchy_grouped_matches) return false;
    // A retriever's whole list exists only inside fusion, on one group too.
    if (req.relationAggregationsNeedLists() and unionFusionSupported(req)) return true;
    if (group_count <= 1) {
        // A published ranked statement cannot carry a traversal into its
        // storage reader, even when only one owner supplies the seed.
        return group_count == 1 and statement_active and req.graph_retrievers.len != 0 and statementRankedPage(req) != null;
    }
    if (req.graph_retrievers.len > 0) return true;
    return search_exec.composedListCount(req) > 1 and unionFusionSupported(req);
}

/// Grouped hierarchy matches on several groups select their parent page with
/// global fusion of the parent-level lists, then expand the selected groups.
pub fn requiresGroupedSelectionFusion(group_count: usize, req: db_mod.types.SearchRequest) bool {
    return group_count > 1 and req.hierarchy_grouped_matches and req.graph_retrievers.len == 0 and
        search_exec.composedListCount(req) > 1 and unionFusionSupported(req);
}

/// Shapes the union fusion runs. The rest never reach per-shard fusion of
/// several lists either: shards refuse field sorts and cursors with more than
/// one list or any vector list, sequential hierarchy reads with any
/// retriever, and text filters with traversals; `graph` operations go
/// through the graph coordinator; `count_only` sums each shard's count of
/// its own documents, which does not depend on ranking.
fn unionFusionSupported(req: db_mod.types.SearchRequest) bool {
    if (req.graph_queries.len != 0 or req.hierarchy_children != null or req.count_only) return false;
    if (req.order_by.len != 0 or req.search_after.len != 0 or req.search_before.len != 0) return false;
    if (req.graph_retrievers.len > 0 and (req.filter_text != null or req.exclusion_text != null)) return false;
    return true;
}

/// Coordinator stages that consume a candidate window rather than the page.
pub fn hasCoordinatorStages(req: db_mod.types.SearchRequest) bool {
    return req.hasHitEvaluation() or req.graph_metric_rerank != null or req.reranker != null or req.pruner != null or
        req.relationAggregationsNeedWindow();
}

/// The request the coordinator post-processes after global fusion: a
/// leading graph metric blend runs there, since no shard saw the fused
/// window to blend it in retrieval.
pub fn postFusionRequest(req: db_mod.types.SearchRequest) db_mod.types.SearchRequest {
    var copy = req;
    if (req.graph_metric_rerank != null) copy.rerank_order.graph_metric_at_coordinator = true;
    return copy;
}

/// A model can score the final page of a primary text list and one
/// explicitly named vector list. The statement reducer fuses these on
/// the retained owners. This is not an outer union or a list retriever.
pub fn statementModelVector(req: db_mod.types.SearchRequest) bool {
    if (req.recorded_context_audience == null or req.fusion_union or req.graph_retrievers.len != 0 or
        req.full_text == null or req.full_text.? == .match_all or req.full_text_queries.len != 0 or req.query != .match_all or
        req.dense != null or req.sparse != null or req.merge_config != null or req.highlight != null or
        req.list_filters.len != 0 or req.doc_filter_bindings.len != 0 or req.filter_text != null or req.exclusion_text != null or
        req.distributed_text_stats.len != 0 or req.captured_relations.len != 0 or req.relation_aggregation_sources.fused or
        search_exec.composedListCount(req) != 2) return false;
    const primary = req.primary_text_index_name orelse return false;
    if (primary.len == 0 or !std.mem.eql(u8, req.index_name orelse primary, primary)) return false;
    const vector = if (req.dense_queries.len == 1 and req.dense_queries[0].name.len != 0 and req.sparse_queries.len == 0)
        req.dense_queries[0].index_name
    else if (req.dense_queries.len == 0 and req.sparse_queries.len == 1 and control_contract.statementSparseComponent(req) != null)
        req.sparse_queries[0].index_name
    else
        return false;
    return vector.len != 0 and !std.mem.eql(u8, primary, vector);
}

/// Rank text and dense arms or a single named sparse seed on pinned readers. Keep each
/// arm's candidate window until traversal and global fusion. The page
/// offset and graph weights apply only to the final list.
pub fn statementRankedPage(req: db_mod.types.SearchRequest) ?db_mod.types.SearchRequest {
    const texts = if (control_contract.hasStatementText(req)) @max(req.full_text_queries.len, 1) else 0;
    const count = search_exec.composedListCount(req);
    const sparse_seed = count == 1 and req.sparse_queries.len == 1 and control_contract.singleSparseStatement(req);
    if (count == 0 or (!sparse_seed and count != texts + req.dense_queries.len)) return null;
    if (req.full_text != null and req.full_text.? == .match_all) return null;
    if (req.full_text_queries.len == 1 and req.full_text_queries[0].query == .match_all) return null;
    var rows = req;
    if (req.fusion_union) {
        // A lone vector list returns raw scores and needs its full k.
        // For several lists statement_fusion applies each k separately.
        const paging = control_contract.componentPaging(req);
        rows.limit = if (count == 1 and req.dense_queries.len == 1)
            control_contract.scoreOrderCandidateWindowK(req.dense_queries[0].query.k, paging)
        else if (sparse_seed)
            control_contract.scoreOrderCandidateWindowK(req.sparse_queries[0].query.k, paging)
        else
            control_contract.pagingCandidateWindow(paging);
        rows.offset = 0;
        // With several arms the outer graph coordinator needs each
        // score, even if a document misses the intermediate fused page.
        rows.fusion_union = count > 1;
        rows.merge_config = null;
    }
    return rows;
}

/// The union fanout's request: each shard keeps the coordinator's candidate
/// window for every list and returns its whole fused union with per-list
/// scores. Coordinator stages run once, after global fusion, so none ride to
/// the shards.
fn unionRequest(req: db_mod.types.SearchRequest) db_mod.types.SearchRequest {
    var union_req = req;
    union_req.fusion_union = true;
    // Weights may reference traversal lists that only the coordinator builds.
    if (union_req.merge_config) |*config| config.weights = &.{};
    union_req.graph_retrievers = &.{};
    union_req.graph_retrievers_json = "";
    // Aggregations run in the ordinary tail over the final result.
    union_req.aggregations_json = "";
    if (hasCoordinatorStages(req)) {
        union_req.offset = 0;
        union_req.limit = control_contract.distributedShardLimit(req);
        union_req.clearCoordinatorScoring();
        union_req.graph_metric_rerank = null;
    }
    return union_req;
}

/// A fresh, minimal sub-request carrying only the fields one retrieval
/// component or the final hydration pass needs. Starting from a zero value
/// instead of `req` keeps every other field (reranker, pruner, graph
/// operations, aggregations, hierarchy, highlighting, ...) off the wire for
/// these internal fanouts; this coordinator path does not support them (see
/// the guards in `executeDistributedGraphRetrievers`).
fn baseComponentRequest(req: db_mod.types.SearchRequest, window: u32) db_mod.types.SearchRequest {
    return query_authorization.derive(req, .retrieval, .{
        .query = req.query,
        .index_name = req.index_name,
        .return_mode = req.return_mode,
        .offset = 0,
        .limit = window,
        // Membership is a key-only statement. Winner hydration supplies
        // its projection explicitly after deriving the same predicates.
        .include_stored = false,
        .include_all_fields = false,
    });
}

fn requestHasMembershipFilter(req: db_mod.types.SearchRequest) bool {
    return req.filter_query_json.len > 0 or req.exclusion_query_json.len > 0 or
        req.filter_prefix.len > 0 or req.filter_doc_ids_positive or req.filter_doc_ids.len > 0 or
        req.exclude_doc_ids.len > 0 or req.authorization_filter_query_json.len > 0;
}

/// Keeps the reached nodes that satisfy the request's membership filter, as
/// the shard path does with its resolved filter. The filter applies to the
/// returned nodes only, never to the hops between them, so it cannot ride
/// on the traversal as a node filter; one id lookup across the groups
/// answers it instead.
fn admitReachedMembers(
    alloc: std.mem.Allocator,
    fanout: AcrossGroupsFanout,
    group_ids: []const u64,
    table_name: []const u8,
    req: db_mod.types.SearchRequest,
    consistency: raft_mod.ReadConsistency,
    source: db_mod.types.SearchResult,
    result: *db_mod.types.GraphSearchResult,
) !void {
    if (result.hits.len == 0 or !requestHasMembershipFilter(req)) return;
    var candidates = std.ArrayListUnmanaged([]const u8).empty;
    defer candidates.deinit(alloc);
    var allowed = std.StringHashMapUnmanaged(void).empty;
    defer allowed.deinit(alloc);
    for (req.filter_doc_ids) |key| try allowed.put(alloc, key, {});
    var excluded = std.StringHashMapUnmanaged(void).empty;
    defer excluded.deinit(alloc);
    for (req.exclude_doc_ids) |key| try excluded.put(alloc, key, {});
    for (result.hits) |hit| {
        if ((req.filter_doc_ids_positive or allowed.count() > 0) and !allowed.contains(hit.id)) continue;
        if (excluded.contains(hit.id)) continue;
        try candidates.append(alloc, hit.id);
    }
    var admitted = std.StringHashMapUnmanaged(void).empty;
    defer admitted.deinit(alloc);
    var lookup: ?db_mod.types.SearchResult = null;
    defer if (lookup) |*value| value.deinit();
    if (candidates.items.len > 0) {
        var member_req = baseComponentRequest(req, @intCast(candidates.items.len));
        member_req.query = .match_all;
        member_req.filter_doc_ids = candidates.items;
        member_req.filter_doc_ids_positive = true;
        member_req.exclude_doc_ids = &.{};
        lookup = try fanout.callSelected(alloc, group_ids, member_req, table_name, consistency, source);
        for (lookup.?.hits) |hit| try admitted.put(alloc, hit.id, {});
    }
    var kept: usize = 0;
    for (result.hits) |hit| {
        if (admitted.contains(hit.id)) kept += 1;
    }
    if (kept < result.hits.len) {
        // Allocate before moving ownership so failure leaves the result intact.
        const retained = try alloc.alloc(db_mod.types.SearchHit, kept);
        var next: usize = 0;
        for (result.hits) |*hit| {
            if (admitted.contains(hit.id)) {
                retained[next] = hit.*;
                next += 1;
            } else {
                hit.deinit(alloc);
            }
        }
        alloc.free(result.hits);
        result.hits = retained;
    }
    result.total_hits = @intCast(kept);
}

fn unusedLoadProjectedDocument(ctx: ?*anyopaque, alloc: std.mem.Allocator, req: db_mod.types.SearchRequest, key: []const u8) anyerror!?[]u8 {
    _ = ctx;
    _ = alloc;
    _ = req;
    _ = key;
    // Fusion below always runs with include_stored = false; this callback
    // only exists to satisfy the executor contract and is never invoked.
    return error.UnsupportedQueryRequest;
}

/// Fusion keeps the page, or, ahead of coordinator stages (evaluation, the
/// graph metric blend, a model reranker, pruning), the candidate window
/// those stages consume; post-processing prunes and pages afterwards.
fn graphRetrieverFusionRequest(req: db_mod.types.SearchRequest) db_mod.types.SearchRequest {
    var copy = req;
    copy.include_stored = false;
    if (!hasCoordinatorStages(req)) return copy;
    copy.offset = 0;
    copy.limit = control_contract.distributedShardLimit(req);
    copy.pruner = null;
    return copy;
}

/// Runs the globally fused result's final page through one more fanout that
/// looks hits up by id, and copies their stored bodies back onto `base`.
/// Fusion above always runs with `include_stored = false` (named sets never
/// carry bodies before fusion decides the winners), so this is the one place
/// bodies are fetched, bounded by the final page size rather than every
/// candidate across every list.
fn hydrateFinalPage(
    alloc: std.mem.Allocator,
    fanout: AcrossGroupsFanout,
    group_ids: []const u64,
    table_name: []const u8,
    req: db_mod.types.SearchRequest,
    consistency: raft_mod.ReadConsistency,
    base: *db_mod.types.SearchResult,
) !void {
    var missing: std.ArrayListUnmanaged([]const u8) = .empty;
    defer missing.deinit(alloc);
    for (base.hits) |hit| if (hit.stored_data == null) try missing.append(alloc, hit.id);
    if (missing.items.len == 0) return;
    const ids = missing.items;

    var hydrate_req = baseComponentRequest(req, @intCast(ids.len));
    hydrate_req.query = .match_all;
    hydrate_req.filter_doc_ids = ids;
    hydrate_req.filter_doc_ids_positive = true;
    hydrate_req.exclude_doc_ids = &.{};
    hydrate_req.limit = @intCast(ids.len);
    hydrate_req.include_stored = req.include_stored;
    hydrate_req.fields = req.fields;
    hydrate_req.field_projection_json = req.field_projection_json;
    hydrate_req.field_projection_plan = req.field_projection_plan;
    hydrate_req.field_projection_transport = req.field_projection_transport;
    hydrate_req.defer_stored_projection = req.defer_stored_projection;
    hydrate_req.include_all_fields = req.include_all_fields;

    var hydrated = try fanout.callSelected(alloc, group_ids, hydrate_req, table_name, consistency, base.*);
    defer hydrated.deinit();

    var bodies = std.StringHashMapUnmanaged([]const u8).empty;
    defer bodies.deinit(alloc);
    for (hydrated.hits) |candidate| {
        if (candidate.stored_data) |body| try bodies.put(alloc, candidate.id, body);
    }
    for (base.hits) |*hit| {
        if (hit.stored_data == null) {
            if (bodies.get(hit.id)) |body| hit.stored_data = try alloc.dupe(u8, body);
        }
    }
}

/// The name a shard gives its only ranked list (`search_exec.searchComposed`),
/// which carries no per-list scores because nothing was fused.
fn singleListName(req: db_mod.types.SearchRequest) []const u8 {
    if (req.full_text_queries.len == 1) return req.full_text_queries[0].name;
    if (req.dense_queries.len == 1) return req.dense_queries[0].name;
    if (req.sparse_queries.len == 1) return req.sparse_queries[0].name;
    if (req.dense != null) return "$embeddings_results";
    if (req.sparse != null) return "$embeddings_results";
    return "full_text";
}

/// How many candidates one node keeps for a list: the component window of
/// `control_contract.componentPaging`, widened to a vector query's own `k`.
fn listWindow(public_req: db_mod.types.SearchRequest, name: []const u8) u32 {
    // Each shard kept this window for the list; the global list keeps the same.
    const req = unionRequest(public_req);
    const window = control_contract.pagingCandidateWindow(control_contract.componentPaging(req));
    for (req.dense_queries) |query| if (std.mem.eql(u8, query.name, name)) return control_contract.scoreOrderCandidateWindowK(query.query.k, control_contract.componentPaging(req));
    for (req.sparse_queries) |query| if (std.mem.eql(u8, query.name, name)) return control_contract.scoreOrderCandidateWindowK(query.query.k, control_contract.componentPaging(req));
    if (std.mem.eql(u8, name, "dense") or (std.mem.eql(u8, name, "$embeddings_results") and req.dense != null)) {
        if (req.dense) |dense| return control_contract.scoreOrderCandidateWindowK(dense.k, control_contract.componentPaging(req));
    }
    if (std.mem.eql(u8, name, "sparse") or (std.mem.eql(u8, name, "$embeddings_results") and req.sparse != null)) {
        if (req.sparse) |sparse| return control_contract.scoreOrderCandidateWindowK(sparse.k, control_contract.componentPaging(req));
    }
    return window;
}

const ListBuilder = struct {
    name: []const u8,
    hits: std.ArrayListUnmanaged(db_mod.types.SearchHit) = .empty,
};

fn hitLess(_: void, left: db_mod.types.SearchHit, right: db_mod.types.SearchHit) bool {
    const l = left.score orelse 0;
    const r = right.score orelse 0;
    if (l != r) return l > r;
    return std.mem.lessThan(u8, left.id, right.id);
}

/// Rebuilds every list's global ranking from the shards' fused unions: each
/// union hit carries its raw score in every list it came from.
fn globalListsAlloc(
    arena: std.mem.Allocator,
    req: db_mod.types.SearchRequest,
    union_hits: []const db_mod.types.SearchHit,
) ![]graph_exec.NamedResultSet {
    var lists: std.ArrayListUnmanaged(ListBuilder) = .empty;
    // Empty arms still participate in weight validation and can seed a
    // traversal. Shard index_scores only identify arms with hits.
    for (req.full_text_queries) |query| try lists.append(arena, .{ .name = query.name });
    if (req.full_text_queries.len == 0 and (req.full_text != null or
        (!search_exec.isDefaultMatchAll(req.query) and search_exec.isTextQuery(req.query))))
        try lists.append(arena, .{ .name = "full_text" });
    for (req.dense_queries) |query| try lists.append(arena, .{ .name = query.name });
    if (req.dense_queries.len == 0 and req.dense != null)
        try lists.append(arena, .{ .name = if (req.sparse == null) "$embeddings_results" else "dense" });
    for (req.sparse_queries) |query| try lists.append(arena, .{ .name = query.name });
    if (req.sparse_queries.len == 0 and req.sparse != null)
        try lists.append(arena, .{ .name = if (req.dense == null) "$embeddings_results" else "sparse" });
    const single = search_exec.composedListCount(req) == 1;
    for (union_hits) |hit| {
        if (single or hit.index_scores.len == 0) {
            try appendListHit(arena, &lists, singleListName(req), hit, hit.score orelse 0);
            continue;
        }
        for (hit.index_scores) |entry| try appendListHit(arena, &lists, entry.index_name, hit, @floatCast(entry.score));
    }
    const sets = try arena.alloc(graph_exec.NamedResultSet, lists.items.len);
    for (lists.items, sets) |*list, *set| {
        stable_sort.sort(db_mod.types.SearchHit, list.hits.items, {}, hitLess);
        const total = list.hits.items.len;
        const kept = @min(total, listWindow(req, list.name));
        set.* = .{
            .name = list.name,
            .hits = list.hits.items[0..kept],
            .total_hits = @intCast(total),
            .total_hits_relation = .gte,
        };
    }
    return sets;
}

fn appendListHit(arena: std.mem.Allocator, lists: *std.ArrayListUnmanaged(ListBuilder), name: []const u8, hit: db_mod.types.SearchHit, score: f32) !void {
    const list = for (lists.items) |*list| {
        if (std.mem.eql(u8, list.name, name)) break list;
    } else blk: {
        try lists.append(arena, .{ .name = try arena.dupe(u8, name) });
        break :blk &lists.items[lists.items.len - 1];
    };
    // The merged result owns the payload until global fusion finishes.
    var candidate = hit;
    candidate.score = score;
    // Ordinals belong to individual shards. Global document fusion uses ids.
    candidate.doc_ordinal = null;
    try list.hits.append(arena, candidate);
}

/// Fusion at the coordinator for a multi-group table: one fanout in which
/// every shard keeps its list windows but returns its whole fused union
/// with per-list scores (`SearchRequest.fusion_union`); the coordinator
/// rebuilds each list's global ranking, runs every `traverse` retriever
/// across shards from those global lists (chaining in the wire's
/// topological order, as the shard executor does), and fuses once. Bodies
/// come from the union; only nodes reached by traversal alone are read
/// again. The result is ready for the ordinary aggregation and
/// post-processing tail.
///
/// With traversal retrievers, request shapes shards refuse alongside them
/// (field sorts and cursors, text filters, hierarchy children) fail closed
/// with `error.UnsupportedQueryRequest`. Post-process the result with
/// `postFusionRequest(req)`.
pub fn executeCoordinatorFusion(
    alloc: std.mem.Allocator,
    fanout: AcrossGroupsFanout,
    catalog: table_catalog.CatalogSource,
    worker: distributed_graph.Worker,
    group_ids: []const u64,
    table_name: []const u8,
    req: db_mod.types.SearchRequest,
    consistency: raft_mod.ReadConsistency,
) !db_mod.types.SearchResult {
    if (req.graph_retrievers.len > 0 and !unionFusionSupported(req)) return error.UnsupportedQueryRequest;
    var arena_state = std.heap.ArenaAllocator.init(alloc);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var merged = try fanout.call(alloc, group_ids, unionRequest(req), table_name, consistency, null);
    defer merged.deinit();

    var named_sets: std.ArrayListUnmanaged(graph_exec.NamedResultSet) = .empty;
    try named_sets.appendSlice(arena, try globalListsAlloc(arena, req, merged.hits));

    var owned_graph_results = std.ArrayListUnmanaged(db_mod.types.GraphSearchResult).empty;
    defer {
        for (owned_graph_results.items) |*result| result.deinit(alloc);
        owned_graph_results.deinit(alloc);
    }
    const stamp = db_mod.types.SearchResult{
        .alloc = alloc,
        .hits = &.{},
        .total_hits = 0,
        .identity_read_generation = merged.identity_read_generation,
        .shard_identity_read_generations = merged.shard_identity_read_generations,
    };
    // Each traversal has its own worker lifetime. Keep the union of target
    // grants through dependent seed lists, document hydration and fusion.
    // Embedded callers may have a table authorizer without an HTTP grant.
    var budget = graph_work_budget.WorkBudget.initWithLimits(req.graph_execution_limits);
    var retained = graph_work_budget.RetainedAllocator{ .backing = alloc, .budget = &budget };
    var targets = query_authorization.ForeignReads.init(retained.allocator(), req.graph_table_read_authorizer);
    defer targets.deinit();
    var traversal = req;
    traversal.graph_table_read_authorizer = targets.authorizer();
    try owned_graph_results.ensureTotalCapacity(alloc, req.graph_retrievers.len);
    for (req.graph_retrievers) |retriever| {
        try checkFusionInputs(alloc, &req, &targets);
        const start = search_exec.graphRetrieverSeedSet(req, named_sets.items, retriever.start_set) orelse return error.InvalidQueryRequest;
        const graph_result = distributed_graph.executeCrossRangeGraphRetriever(
            alloc,
            catalog,
            worker,
            table_name,
            traversal,
            stamp,
            retriever.query,
            retriever.name,
            retriever.score_json,
            start.hits,
            consistency,
        ) catch |err| {
            const failure = if (err == error.OutOfMemory and retained.denied) error.GraphWorkBudgetExceeded else err;
            return fusionFailure(alloc, &req, &targets, failure);
        };
        owned_graph_results.appendAssumeCapacity(graph_result);
        const stored = &owned_graph_results.items[owned_graph_results.items.len - 1];
        try checkFusionInputs(alloc, &req, &targets);
        admitReachedMembers(alloc, fanout, group_ids, table_name, req, consistency, stamp, stored) catch |err|
            return fusionFailure(alloc, &req, &targets, err);
        try named_sets.append(arena, .{
            .name = retriever.name,
            .hits = stored.hits,
            .total_hits = stored.total_hits,
            .total_hits_relation = .exact,
        });
    }

    if (req.graph_retrievers.len != 0) try checkFusionInputs(alloc, &req, &targets);
    const fusion_req = graphRetrieverFusionRequest(req);
    // Storage preserves the raw scores of a single list. Observing that list
    // for an aggregation must not turn its results into reciprocal ranks.
    const single_list = named_sets.items.len == 1 and req.graph_retrievers.len == 0;
    var base = if (single_list) single: {
        var set = named_sets.items[0];
        set.total_hits = merged.total_hits;
        set.total_hits_relation = merged.total_hits_relation;
        const start = @min(@as(usize, fusion_req.offset), set.hits.len);
        set.hits = set.hits[start..][0..@min(fusion_req.limit, set.hits.len - start)];
        break :single try graph_exec.cloneNamedSetAsResult(alloc, set, req.include_stored or req.fields.len > 0);
    } else try graph_exec.fuseNamedSets(alloc, fusion_req, named_sets.items, .{
        .ctx = null,
        .load_projected_document = unusedLoadProjectedDocument,
    });
    errdefer base.deinit();
    base.identity_read_generation = merged.identity_read_generation;
    base.shard_identity_read_generations = try alloc.dupe(db_mod.types.ShardIdentityReadGeneration, merged.shard_identity_read_generations);

    // The union and fused result share the caller's allocator. Move selected
    // payloads and their receipts instead of cloning large stored documents.
    const wants_bodies = req.include_stored or req.fields.len > 0;
    if (!single_list and (wants_bodies or req.highlight != null)) {
        std.debug.assert(merged.alloc.ptr == alloc.ptr and merged.alloc.vtable == alloc.vtable);
        var by_member: std.HashMapUnmanaged(member_identity.Identity, *db_mod.types.SearchHit, member_identity.Context, std.hash_map.default_max_load_percentage) = .empty;
        for (merged.hits) |*hit| try by_member.put(arena, member_identity.Identity.fromHit(hit.*), hit);
        var missing = false;
        for (base.hits) |*hit| {
            const source = by_member.get(member_identity.Identity.fromHit(hit.*)) orelse {
                missing = true;
                continue;
            };
            if (wants_bodies) {
                hit.stored_data = source.stored_data;
                source.stored_data = null;
                hit.finalized_source = source.finalized_source;
                source.finalized_source = null;
                hit.source_value = source.source_value;
                source.source_value = null;
                hit.column_source = source.column_source;
                source.column_source = null;
                hit.computed_json = source.computed_json;
                source.computed_json = null;
                hit.computed_receipt = source.computed_receipt;
                source.computed_receipt = null;
            }
            hit.highlights = source.highlights;
            source.highlights = &.{};
        }
        if (missing and wants_bodies) {
            try checkFusionInputs(alloc, &req, &targets);
            hydrateFinalPage(alloc, fanout, group_ids, table_name, req, consistency, &base) catch |err|
                return fusionFailure(alloc, &req, &targets, err);
        }
    }
    // Graph metric retrievers run per node and were merged across shards.
    base.graph_metric_results = merged.graph_metric_results;
    merged.graph_metric_results = &.{};
    try recordFusionRelations(req, named_sets.items, &base);
    try checkFusionInputs(alloc, &req, &targets);
    return base;
}

fn checkFusionInputs(alloc: std.mem.Allocator, req: *const db_mod.types.SearchRequest, targets: *const query_authorization.ForeignReads) !void {
    if (!targets.empty()) {
        try @import("antfly_local_sources").api_query_response.checkDeadline(req);
        try targets.revalidate(alloc);
    }
    try query_authorization.checkCoordinator(req);
}

// An owner retry must first recheck every traversal that supplied its
// input, including borrowed target grants outside the coordinator grant.
fn fusionFailure(alloc: std.mem.Allocator, req: *const db_mod.types.SearchRequest, targets: *const query_authorization.ForeignReads, failure: anyerror) anyerror {
    if (query_authorization.permissionFailure(failure)) return failure;
    checkFusionInputs(alloc, req, targets) catch |err| return err;
    return failure;
}

/// Captures the relations aggregations read that only fusion sees: each
/// referenced retriever's global list and the fused window.
fn recordFusionRelations(req: db_mod.types.SearchRequest, named_sets: []const graph_exec.NamedResultSet, base: *db_mod.types.SearchResult) !void {
    for (req.captured_relations) |name| {
        if (!db_mod.types.isRetrieverListRelation(name)) continue;
        if (graph_exec.findNamedSetByRef(named_sets, name)) |set| try base.recordRelationMembers(name, set.hits);
    }
}

// The table-read consumer owns these tests. The implementation inventory
// imports this module as well when the linked suites run together.
pub const ConsumerTests = struct {
    test "requiresCoordinatorFusion gates on group count, retrievers and list count" {
        const retrievers = [_]db_mod.types.NamedGraphRetriever{.{
            .name = "near",
            .start_set = "$full_text_results",
            .query = .{ .query_type = .traverse, .index_name = "g", .start_nodes = .{ .keys = &.{} } },
        }};
        const with_retrievers = db_mod.types.SearchRequest{ .graph_retrievers = &retrievers };
        try std.testing.expect(!requiresCoordinatorFusion(false, 1, with_retrievers));
        try std.testing.expect(requiresCoordinatorFusion(false, 2, with_retrievers));
        try std.testing.expect(!requiresCoordinatorFusion(false, 2, db_mod.types.SearchRequest{}));
        // Hybrid text + vector fuses globally on several groups only.
        const hybrid = db_mod.types.SearchRequest{
            .full_text = .{ .match_all = {} },
            .dense = .{ .vector = &.{ 1, 0 }, .k = 10 },
        };
        try std.testing.expect(requiresCoordinatorFusion(false, 3, hybrid));
        try std.testing.expect(!requiresCoordinatorFusion(false, 1, hybrid));
        // Highlighting, text filters, evaluation and the graph metric blend
        // fuse globally too.
        var highlighted = hybrid;
        highlighted.highlight = .{};
        try std.testing.expect(requiresCoordinatorFusion(false, 3, highlighted));
        var text_filtered = hybrid;
        text_filtered.filter_text = .{ .match_all = {} };
        try std.testing.expect(requiresCoordinatorFusion(false, 3, text_filtered));
        var evaluated = hybrid;
        evaluated.evaluation_limit = 20;
        try std.testing.expect(requiresCoordinatorFusion(false, 3, evaluated));
        var blended = hybrid;
        blended.graph_metric_rerank = .{ .index_name = "g", .metric_name = "pagerank" };
        try std.testing.expect(requiresCoordinatorFusion(false, 3, blended));
        // Graph operations and grouped matches use their own coordinators.
        var grouped = hybrid;
        grouped.hierarchy_grouped_matches = true;
        try std.testing.expect(!requiresCoordinatorFusion(false, 3, grouped));
        try std.testing.expect(requiresGroupedSelectionFusion(3, grouped));
        try std.testing.expect(!requiresGroupedSelectionFusion(1, grouped));
        // Shards refuse text filters alongside traversals.
        var traversal_filtered = with_retrievers;
        traversal_filtered.filter_text = .{ .match_all = {} };
        try std.testing.expect(!unionFusionSupported(traversal_filtered));
    }

    test "union requests keep the coordinator window and strip coordinator stages" {
        const req = db_mod.types.SearchRequest{
            .full_text = .{ .match_all = {} },
            .dense = .{ .vector = &.{ 1, 0 }, .k = 10 },
            .offset = 5,
            .limit = 10,
            .evaluation_limit = 40,
            .graph_metric_rerank = .{ .index_name = "g", .metric_name = "pagerank" },
        };
        // The leading graph stage oversamples ten hits by four and keeps
        // the five skipped hits. Evaluation cannot shrink that window.
        const union_req = unionRequest(req);
        try std.testing.expect(union_req.fusion_union);
        try std.testing.expectEqual(@as(u32, 0), union_req.offset);
        try std.testing.expectEqual(@as(u32, 45), union_req.limit);
        try std.testing.expect(!union_req.hasHitEvaluation());
        try std.testing.expect(union_req.graph_metric_rerank == null);
        const fusion_req = graphRetrieverFusionRequest(req);
        try std.testing.expectEqual(@as(u32, 0), fusion_req.offset);
        try std.testing.expectEqual(@as(u32, 45), fusion_req.limit);
        var wider = req;
        wider.evaluation_limit = 60;
        try std.testing.expectEqual(@as(u32, 60), unionRequest(wider).limit);
        try std.testing.expectEqual(@as(u32, 60), graphRetrieverFusionRequest(wider).limit);
        // The coordinator runs the leading blend after fusion.
        try std.testing.expect(req.rerank_order.graphMetricInRetrieval(req));
        const post = postFusionRequest(req);
        try std.testing.expect(!post.rerank_order.graphMetricInRetrieval(post));
    }

    test "global lists rebuild each list's ranking from shard unions" {
        const IndexScore = @typeInfo(@FieldType(db_mod.types.SearchHit, "index_scores")).pointer.child;
        var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena_state.deinit();
        const arena = arena_state.allocator();
        const req = db_mod.types.SearchRequest{
            .full_text = .{ .match_all = {} },
            .dense = .{ .vector = &.{ 1, 0 }, .k = 2 },
            .limit = 2,
        };
        var a_scores = [_]IndexScore{ .{ .index_name = "full_text", .score = 3 }, .{ .index_name = "$embeddings_results", .score = 0.9 } };
        var b_scores = [_]IndexScore{.{ .index_name = "full_text", .score = 5 }};
        var c_scores = [_]IndexScore{.{ .index_name = "$embeddings_results", .score = 0.4 }};
        var d_scores = [_]IndexScore{.{ .index_name = "$embeddings_results", .score = 0.95 }};
        const hits = [_]db_mod.types.SearchHit{
            .{ .id = @constCast("a"), .score = 1, .index_scores = &a_scores },
            .{ .id = @constCast("b"), .score = 1, .index_scores = &b_scores },
            .{ .id = @constCast("c"), .score = 1, .index_scores = &c_scores },
            .{ .id = @constCast("d"), .score = 1, .index_scores = &d_scores },
        };
        const empty = try globalListsAlloc(arena, req, &.{});
        try std.testing.expectEqual(@as(usize, 2), empty.len);
        try std.testing.expect(graph_exec.findNamedSetByRef(empty, "$full_text_results") != null);
        const sets = try globalListsAlloc(arena, req, &hits);
        try std.testing.expectEqual(@as(usize, 2), sets.len);
        for (sets) |set| {
            if (std.mem.eql(u8, set.name, "full_text")) {
                try std.testing.expectEqualStrings("b", set.hits[0].id);
                try std.testing.expectEqualStrings("a", set.hits[1].id);
            } else {
                // The vector list keeps its own window of two: d, a (not c).
                try std.testing.expectEqual(@as(usize, 2), set.hits.len);
                try std.testing.expectEqualStrings("d", set.hits[0].id);
                try std.testing.expectEqualStrings("a", set.hits[1].id);
                try std.testing.expectEqual(@as(u32, 3), set.total_hits);
            }
        }
    }

    test "graphRetrieverFusionRequest widens the window only for a reranker or pruner" {
        const plain = graphRetrieverFusionRequest(.{ .offset = 5, .limit = 10 });
        try std.testing.expectEqual(@as(u32, 5), plain.offset);
        try std.testing.expectEqual(@as(u32, 10), plain.limit);
        try std.testing.expect(!plain.include_stored);

        // Coordinator transforms keep the window every shard keeps.
        const pruned: db_mod.types.SearchRequest = .{ .offset = 5, .limit = 10, .pruner = .{ .min_score_ratio = 0.5 } };
        const widened = graphRetrieverFusionRequest(pruned);
        try std.testing.expectEqual(@as(u32, 0), widened.offset);
        try std.testing.expectEqual(control_contract.distributedShardLimit(pruned), widened.limit);
        try std.testing.expect(widened.pruner == null);
    }
};

test "artifact graph expansion shares authorization with ranked lists and final hydration" {
    const fixture = @import("query_authorization_test.zig");
    var revoked = false;
    const parent = fixture.request(&revoked);
    for ([_]db_mod.types.SearchRequest{
        unionRequest(parent),
        graphRetrieverFusionRequest(parent),
        postFusionRequest(parent),
        baseComponentRequest(parent, 10),
    }) |child| {
        try fixture.expectInherited(parent, child, &revoked, parent.filter_query_json);
    }
}

test "artifact graph expansion retains earlier traversal grants through chained ranked inputs" {
    const Probe = struct {
        revoke: bool = false,
        fn authorize(ctx: ?*const anyopaque, _: std.mem.Allocator, table: []const u8) !db_mod.types.GraphTableReadAuthorization {
            const self: *const @This() = @ptrCast(@alignCast(ctx.?));
            return .{ .allowed = !(self.revoke and std.mem.eql(u8, table, "earlier")) };
        }
    };
    const a = std.testing.allocator;
    var probe = Probe{};
    const req = db_mod.types.SearchRequest{ .graph_table_read_authorizer = .{ .ctx = &probe, .authorize_table = Probe.authorize } };
    var targets = query_authorization.ForeignReads.init(a, req.graph_table_read_authorizer);
    defer targets.deinit();
    for ([_][]const u8{ "earlier", "latest" }) |table| {
        var attempt = query_authorization.ForeignReads.init(a, targets.authorizer());
        defer attempt.deinit();
        var target = try attempt.authorizer().?.authorize(a, table);
        defer target.deinit(a);
        try checkFusionInputs(a, &req, &targets);
    }
    try std.testing.expectEqual(error.TopologyChanged, fusionFailure(a, &req, &targets, error.TopologyChanged));
    probe.revoke = true;
    try std.testing.expectError(error.Forbidden, checkFusionInputs(a, &req, &targets));
    try std.testing.expectEqual(error.Forbidden, fusionFailure(a, &req, &targets, error.TopologyChanged));
    try std.testing.expectEqual(error.RowPolicyDenied, fusionFailure(a, &req, &targets, error.RowPolicyDenied));
    var expired = req;
    expired.execution_deadline_ns = 0;
    try std.testing.expectEqual(error.Timeout, fusionFailure(a, &expired, &targets, error.ReadPeerEndpointUnavailable));
    try std.testing.expectEqual(error.RowPolicyDenied, fusionFailure(a, &expired, &targets, error.RowPolicyDenied));
}

test "artifact graph expansion checks live access around ranked and hydration fanout" {
    const Probe = struct {
        calls: usize = 0,
        revoked: bool = false,

        fn check(ptr: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.revoked) return error.Forbidden;
        }

        fn dispatch(ctx: ?*anyopaque, alloc: std.mem.Allocator, _: []const u64, _: db_mod.types.SearchRequest, _: []const u8, _: raft_mod.ReadConsistency, _: ?[]const ?u64) !db_mod.types.SearchResult {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.calls += 1;
            self.revoked = true;
            const hits = try alloc.alloc(db_mod.types.SearchHit, 1);
            errdefer alloc.free(hits);
            hits[0] = .{ .id = try alloc.dupe(u8, "visible") };
            return .{ .alloc = alloc, .hits = hits, .total_hits = 1 };
        }
    };
    var probe = Probe{};
    const parent = db_mod.types.SearchRequest{ .derived_release = db_mod.types.SearchRequest.DerivedRelease.init(&probe, Probe.check) };
    const fanout = AcrossGroupsFanout{ .ctx = &probe, .func = Probe.dispatch };
    for ([_]db_mod.types.SearchRequest{ unionRequest(parent), baseComponentRequest(parent, 1) }) |req| {
        probe = .{};
        try std.testing.expectError(error.Forbidden, fanout.call(std.testing.allocator, &.{ 1, 2 }, req, "docs", .read_index, null));
        try std.testing.expectError(error.Forbidden, fanout.call(std.testing.allocator, &.{ 1, 2 }, req, "docs", .read_index, null));
        try std.testing.expectEqual(@as(usize, 1), probe.calls);
    }
}

test "artifact graph expansion stops canceled ranked and selected reads and preserves owner denials" {
    const Outcome = enum { expired, cancel_admission, cancel_reply, cancel_release, revoked_retry, denied, transient };
    const Probe = struct {
        outcome: Outcome,
        stop: std.atomic.Value(bool) = .init(false),
        calls: usize = 0,
        checks: usize = 0,

        fn check(ptr: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.checks += 1;
            if (self.outcome == .cancel_admission or (self.outcome == .cancel_release and self.calls != 0))
                self.stop.store(true, .release);
            if (self.outcome == .revoked_retry and self.calls != 0) return error.Forbidden;
        }

        fn dispatch(ctx: ?*anyopaque, a: std.mem.Allocator, _: []const u64, _: db_mod.types.SearchRequest, _: []const u8, _: raft_mod.ReadConsistency, _: ?[]const ?u64) !db_mod.types.SearchResult {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.calls += 1;
            switch (self.outcome) {
                .expired, .cancel_admission => return error.UnexpectedDispatch,
                .cancel_reply => self.stop.store(true, .release),
                .cancel_release => {},
                .revoked_retry, .transient => return error.TopologyChanged,
                .denied => {
                    self.stop.store(true, .release);
                    return error.RowPolicyDenied;
                },
            }
            const hits = try a.alloc(db_mod.types.SearchHit, 1);
            errdefer a.free(hits);
            hits[0] = .{ .id = try a.dupe(u8, "unreleased") };
            return .{ .alloc = a, .hits = hits, .total_hits = 1 };
        }
    };
    const a = std.testing.allocator;
    var tokens = [_]db_mod.types.ShardIdentityReadGeneration{.{ .group_id = 11, .generation = 101 }};
    const source = db_mod.types.SearchResult{ .alloc = a, .hits = &.{}, .total_hits = 0, .shard_identity_read_generations = &tokens };
    for ([_]bool{ false, true }) |selected| {
        for (std.enums.values(Outcome)) |outcome| {
            var probe = Probe{ .outcome = outcome };
            const req = db_mod.types.SearchRequest{
                .execution_deadline_ns = if (outcome == .expired) 0 else null,
                .cancellation = .fromAtomic(&probe.stop),
                .derived_release = if (outcome == .cancel_reply) null else db_mod.types.SearchRequest.DerivedRelease.init(&probe, Probe.check),
            };
            const fanout = AcrossGroupsFanout{ .ctx = &probe, .func = Probe.dispatch };
            const result = if (selected)
                fanout.callSelected(a, &.{11}, baseComponentRequest(req, 1), "docs", .read_index, source)
            else
                fanout.call(a, &.{11}, unionRequest(req), "docs", .read_index, null);
            const failure: anyerror = switch (outcome) {
                .expired => error.Timeout,
                .cancel_admission, .cancel_reply, .cancel_release => error.Cancelled,
                .revoked_retry => error.Forbidden,
                .denied => error.RowPolicyDenied,
                .transient => error.TopologyChanged,
            };
            try std.testing.expectError(failure, result);
            try std.testing.expectEqual(@as(usize, @intFromBool(outcome != .expired and outcome != .cancel_admission)), probe.calls);
            if (outcome == .denied) try std.testing.expectEqual(1, probe.checks);
        }
    }
}

test "artifact graph expansion pins membership and stored hits to the ranked shard generations" {
    const fixture = @import("query_authorization_test.zig");
    const Token = db_mod.types.ShardIdentityReadGeneration;
    const Outcome = enum { same, advanced, incomplete, duplicate, lost_reply };
    const Probe = struct {
        outcome: Outcome,
        parent: *const db_mod.types.SearchRequest,
        revoked: *bool,
        calls: usize = 0,

        fn dispatch(
            ctx: ?*anyopaque,
            alloc: std.mem.Allocator,
            groups: []const u64,
            req: db_mod.types.SearchRequest,
            table: []const u8,
            _: raft_mod.ReadConsistency,
            expected: ?[]const ?u64,
        ) !db_mod.types.SearchResult {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.calls += 1;
            try std.testing.expectEqualStrings("docs", table);
            try std.testing.expectEqualSlices(u64, &.{ 11, 22 }, groups);
            try std.testing.expectEqualSlices(?u64, &.{ 101, 202 }, expected orelse return error.MissingGeneration);
            try fixture.expectInherited(self.parent.*, req, self.revoked, self.parent.filter_query_json);
            try std.testing.expect(req.filter_doc_ids_positive and req.filter_doc_ids.len == 1);
            try std.testing.expectEqualStrings("visible", req.filter_doc_ids[0]);
            if (!req.include_stored) try std.testing.expect(!req.include_all_fields and req.fields.len == 0);

            const id = try alloc.dupe(u8, "visible");
            errdefer alloc.free(id);
            const body = if (req.include_stored) try alloc.dupe(u8, "payload") else null;
            errdefer if (body) |value| alloc.free(value);
            const hits = try alloc.alloc(db_mod.types.SearchHit, 1);
            errdefer alloc.free(hits);
            hits[0] = .{ .id = id, .stored_data = body };
            const tokens = [_]Token{
                .{ .group_id = 11, .generation = 101 },
                .{ .group_id = 22, .generation = if (self.outcome == .advanced) 203 else 202 },
            };
            return .{
                .alloc = alloc,
                .hits = hits,
                .total_hits = 1,
                .shard_identity_read_generations = try alloc.dupe(Token, if (self.outcome == .lost_reply) tokens[0..1] else &tokens),
            };
        }
    };

    const a = std.testing.allocator;
    const groups = [_]u64{ 11, 22 };
    var revoked = false;
    var req = fixture.request(&revoked);
    req.execution_deadline_ns = std.math.maxInt(u64);
    req.identity_read_generation = null;
    req.include_stored = true;
    for ([_]Outcome{ .same, .advanced, .incomplete, .duplicate, .lost_reply }) |outcome| {
        // Source receipt order can differ from the route and reply order.
        var tokens = [_]Token{
            .{ .group_id = if (outcome == .duplicate) 11 else 22, .generation = 202 },
            .{ .group_id = 11, .generation = 101 },
        };
        var probe = Probe{ .outcome = outcome, .parent = &req, .revoked = &revoked };
        const fanout = AcrossGroupsFanout{ .ctx = &probe, .func = Probe.dispatch };
        var graph = db_mod.types.GraphSearchResult{
            .name = try a.dupe(u8, "traverse"),
            .hits = &.{},
            .total_hits = 1,
        };
        defer graph.deinit(a);
        {
            const id = try a.dupe(u8, "visible");
            errdefer a.free(id);
            graph.hits = try a.alloc(db_mod.types.SearchHit, 1);
            graph.hits[0] = .{ .id = id };
        }
        var selected = db_mod.types.SearchResult{
            .alloc = a,
            .hits = graph.hits,
            .total_hits = 1,
            .shard_identity_read_generations = if (outcome == .incomplete) tokens[0..1] else &tokens,
        };

        if (outcome == .same) {
            try admitReachedMembers(a, fanout, &groups, "docs", req, .read_index, selected, &graph);
            try std.testing.expectEqual(@as(usize, 1), graph.hits.len);
            try hydrateFinalPage(a, fanout, &groups, "docs", req, .read_index, &selected);
            try std.testing.expectEqualStrings("payload", graph.hits[0].stored_data.?);
        } else {
            const failure: anyerror = if (outcome == .duplicate) error.InvalidQueryResult else error.TopologyChanged;
            try std.testing.expectError(failure, admitReachedMembers(a, fanout, &groups, "docs", req, .read_index, selected, &graph));
            try std.testing.expectError(failure, hydrateFinalPage(a, fanout, &groups, "docs", req, .read_index, &selected));
            try std.testing.expect(graph.hits[0].stored_data == null);
        }
        const calls: usize = if (outcome == .incomplete or outcome == .duplicate) 0 else 2;
        try std.testing.expectEqual(calls, probe.calls);
    }
}

test "artifact graph expansion preserves an existing immutable carrier cover" {
    const Probe = struct {
        fn dispatch(_: ?*anyopaque, a: std.mem.Allocator, groups: []const u64, req: db_mod.types.SearchRequest, _: []const u8, _: raft_mod.ReadConsistency, expected: ?[]const ?u64) !db_mod.types.SearchResult {
            try std.testing.expect(expected == null);
            try std.testing.expectEqualSlices(u64, &.{30}, groups);
            try std.testing.expectEqual(@as(u64, 10), req.native_query_cut.?.cover[0].group_id);
            return .{ .alloc = a, .hits = &.{}, .total_hits = 0 };
        }
    };
    const a = std.testing.allocator;
    const id: [64]u8 = @splat('a');
    var req: db_mod.types.SearchRequest = .{ .native_query_cut = .{
        .id = &id,
        .table_id = 7,
        .expires_ms = std.math.maxInt(u64),
        .cover = &.{.{ .group_id = 10, .namespace = .{ .table_id = 7, .shard_id = 10, .range_id = 11 }, .start_key = "" }},
        .recipe = .{ .schema_json = "", .read_schema_json = "", .indexes_json = "{}" },
    } };
    const source = db_mod.types.SearchResult{ .alloc = a, .hits = &.{}, .total_hits = 0 };
    const fanout = AcrossGroupsFanout{ .ctx = null, .func = Probe.dispatch };
    var result = try fanout.callSelected(a, &.{30}, baseComponentRequest(req, 1), "docs", .read_index, source);
    defer result.deinit();
    try std.testing.expectError(error.CatalogGenerationChanged, fanout.callSelected(a, &.{ 30, 40 }, req, "docs", .read_index, source));
    req.native_query_cut.?.create = true;
    try std.testing.expectError(error.TopologyChanged, fanout.callSelected(a, &.{30}, req, "docs", .read_index, source));
}
