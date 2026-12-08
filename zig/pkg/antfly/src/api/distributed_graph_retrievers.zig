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
//! named-list/traversal/fusion pipeline at the coordinator instead: every
//! retrieval list is fetched globally (one request per list, merged across
//! shards), each traversal runs across every shard from the global list
//! through `distributed_graph.executeCrossRangeGraphRetriever`, and the
//! named sets are fused once, globally, with `graph_exec.fuseNamedSets`.
//!
//! This only runs for `group_count > 1`; a single group keeps the
//! shard-local fast path (`requiresDistributedGraphRetrieverCoordinator`
//! gates the new path and leaves everything else unchanged).

const std = @import("std");
const db_mod = @import("antfly_local_sources").api_local_graph.db_mod;
const graph_query_mod = @import("antfly_local_sources").graph_query;
const graph_exec = @import("antfly_local_sources").storage_db_query_graph_exec;
const table_catalog = @import("table_catalog.zig");
const distributed_graph = @import("distributed_graph.zig");
const raft_mod = @import("../raft/mod.zig");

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
    ) anyerror!db_mod.types.SearchResult,

    fn call(
        self: AcrossGroupsFanout,
        alloc: std.mem.Allocator,
        group_ids: []const u64,
        req: db_mod.types.SearchRequest,
        table_name: []const u8,
        consistency: raft_mod.ReadConsistency,
    ) !db_mod.types.SearchResult {
        return self.func(self.ctx, alloc, group_ids, req, table_name, consistency);
    }
};

/// Single group keeps the shard-local fast path unchanged: it already
/// seeds, traverses and fuses correctly within its own shard.
pub fn requiresDistributedGraphRetrieverCoordinator(group_count: usize, req: db_mod.types.SearchRequest) bool {
    return group_count > 1 and req.graph_retrievers.len > 0;
}

/// A fresh, minimal sub-request carrying only the fields one retrieval
/// component or the final hydration pass needs. Starting from a zero value
/// instead of `req` keeps every other field (reranker, pruner, graph
/// operations, aggregations, hierarchy, highlighting, ...) off the wire for
/// these internal fanouts; this coordinator path does not support them (see
/// the guards in `executeDistributedGraphRetrievers`).
fn baseComponentRequest(req: db_mod.types.SearchRequest, window: u32) db_mod.types.SearchRequest {
    return .{
        .query = req.query,
        .index_name = req.index_name,
        .filter_query_json = req.filter_query_json,
        .exclusion_query_json = req.exclusion_query_json,
        .filter_prefix = req.filter_prefix,
        .filter_doc_ids = req.filter_doc_ids,
        .filter_doc_ids_positive = req.filter_doc_ids_positive,
        .exclude_doc_ids = req.exclude_doc_ids,
        .authorization_filter_query_json = req.authorization_filter_query_json,
        .return_mode = req.return_mode,
        .cancellation = req.cancellation,
        .execution_deadline_ns = req.execution_deadline_ns,
        .offset = 0,
        .limit = window,
        .include_stored = false,
    };
}

/// Candidate window for every per-list fanout: wide enough to seed a
/// traversal and to survive a later coordinator rerank/prune without a
/// second round trip, bounded below so small pages still see a reasonable
/// pool. This is a heuristic, not an exact budget; oversampling here only
/// costs extra shard-side work, never correctness.
fn candidateWindow(req: db_mod.types.SearchRequest) u32 {
    const page = req.offset +| req.limit;
    const widened = if (req.reranker != null or req.pruner != null) page *| 4 else page;
    return @max(widened, 100);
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
    result: *db_mod.types.GraphSearchResult,
) !void {
    if (result.hits.len == 0 or !requestHasMembershipFilter(req)) return;
    var candidates = std.ArrayListUnmanaged([]const u8).empty;
    defer candidates.deinit(alloc);
    for (result.hits) |hit| {
        if (req.filter_doc_ids_positive or req.filter_doc_ids.len > 0) {
            if (!containsKey(req.filter_doc_ids, hit.id)) continue;
        }
        if (containsKey(req.exclude_doc_ids, hit.id)) continue;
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
        lookup = try fanout.call(alloc, group_ids, member_req, table_name, consistency);
        for (lookup.?.hits) |hit| try admitted.put(alloc, hit.id, {});
    }
    var kept: usize = 0;
    for (result.hits) |*hit| {
        if (admitted.contains(hit.id)) {
            result.hits[kept] = hit.*;
            kept += 1;
        } else {
            hit.deinit(alloc);
        }
    }
    result.hits = if (kept == 0) blk: {
        alloc.free(result.hits);
        break :blk &.{};
    } else try alloc.realloc(result.hits, kept);
    result.total_hits = @intCast(kept);
}

fn containsKey(keys: []const []const u8, key: []const u8) bool {
    for (keys) |candidate| if (std.mem.eql(u8, candidate, key)) return true;
    return false;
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

/// Widens the fusion window exactly as the shard-local
/// `composedFusionRequest` does: a coordinator-side rerank or prune still
/// needs the candidate window, not the final page, out of fusion.
fn graphRetrieverFusionRequest(req: db_mod.types.SearchRequest) db_mod.types.SearchRequest {
    var copy = req;
    copy.include_stored = false;
    if (req.reranker == null and req.pruner == null) return copy;
    copy.offset = 0;
    copy.limit = candidateWindow(req);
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
    if (base.hits.len == 0) return;
    const ids = try alloc.alloc([]const u8, base.hits.len);
    defer alloc.free(ids);
    for (base.hits, ids) |hit, *id| id.* = hit.id;

    var hydrate_req = baseComponentRequest(req, @intCast(ids.len));
    hydrate_req.query = .match_all;
    hydrate_req.filter_query_json = "";
    hydrate_req.exclusion_query_json = "";
    hydrate_req.filter_doc_ids = ids;
    hydrate_req.filter_doc_ids_positive = true;
    hydrate_req.exclude_doc_ids = &.{};
    hydrate_req.limit = @intCast(ids.len);
    hydrate_req.include_stored = req.include_stored;
    hydrate_req.fields = req.fields;
    hydrate_req.include_all_fields = req.include_all_fields;

    var hydrated = try fanout.call(alloc, group_ids, hydrate_req, table_name, consistency);
    defer hydrated.deinit();

    for (base.hits) |*hit| {
        for (hydrated.hits) |candidate| {
            if (!std.mem.eql(u8, candidate.id, hit.id)) continue;
            if (candidate.stored_data) |body| hit.stored_data = try alloc.dupe(u8, body);
            break;
        }
    }
}

/// Fetches one retrieval list globally: a sub-request carrying only that
/// list, fanned out and merged across every shard. Because the sub-request
/// has exactly one named list, each shard clones it unfused instead of
/// fusing (`search_exec.searchComposed`), so the ordinary cross-shard merge
/// (by score) is already the correct global top-k for that list alone.
fn fetchComponentAlloc(
    alloc: std.mem.Allocator,
    fanout: AcrossGroupsFanout,
    group_ids: []const u64,
    table_name: []const u8,
    consistency: raft_mod.ReadConsistency,
    component_req: db_mod.types.SearchRequest,
    name: []const u8,
    named_sets: *std.ArrayListUnmanaged(graph_exec.NamedResultSet),
    owned_results: *std.ArrayListUnmanaged(db_mod.types.SearchResult),
) !void {
    const result = try fanout.call(alloc, group_ids, component_req, table_name, consistency);
    try owned_results.append(alloc, result);
    const stored = &owned_results.items[owned_results.items.len - 1];
    try named_sets.append(alloc, .{
        .name = name,
        .hits = stored.hits,
        .total_hits = stored.total_hits,
        .total_hits_relation = stored.total_hits_relation,
    });
}

/// The coordinator-side equivalent of `search_exec.searchComposed` plus
/// `appendGraphRetrieverSets`, for a multi-shard table: fetches every
/// retrieval list globally, runs every `traverse` retriever across shards
/// seeded from those global lists (chaining through the wire's topological
/// order exactly as the shard-local executor does), and fuses once. Returns
/// a `SearchResult` ready for the ordinary aggregation/post-processing tail
/// (the same shape `queryProvisionedAcrossGroups`/`queryHostedAcrossGroups`
/// return for a plain multi-shard request).
///
/// Scope, documented rather than silently approximated: this path does not
/// support combining `graph` operations (`graph_queries`) with multi-shard
/// `graph_retrievers` in the same request, a structured text filter
/// (`filter_text`/`exclusion_text`), highlighting, hit evaluation, or
/// hierarchy children -- each fails closed with
/// `error.UnsupportedQueryRequest`. Each retrieval list and the traversal
/// read run as separate fanout rounds rather than one, so a concurrent
/// write may become visible between them; this matches the staleness
/// already accepted at `.stale` consistency on the plain multi-shard path,
/// but is not snapshot-identical to the single round trip shard-local path.
pub fn executeDistributedGraphRetrievers(
    alloc: std.mem.Allocator,
    fanout: AcrossGroupsFanout,
    catalog: table_catalog.CatalogSource,
    worker: distributed_graph.Worker,
    group_ids: []const u64,
    table_name: []const u8,
    req: db_mod.types.SearchRequest,
    consistency: raft_mod.ReadConsistency,
) !db_mod.types.SearchResult {
    if (req.graph_queries.len > 0) return error.UnsupportedQueryRequest;
    if (req.filter_text != null or req.exclusion_text != null) return error.UnsupportedQueryRequest;
    if (req.highlight != null) return error.UnsupportedQueryRequest;
    if (req.hasHitEvaluation()) return error.UnsupportedQueryRequest;
    if (req.hierarchy_children != null) return error.UnsupportedQueryRequest;

    const window = candidateWindow(req);
    const component_base = baseComponentRequest(req, window);

    var named_sets = std.ArrayListUnmanaged(graph_exec.NamedResultSet).empty;
    defer named_sets.deinit(alloc);
    var owned_results = std.ArrayListUnmanaged(db_mod.types.SearchResult).empty;
    defer {
        for (owned_results.items) |*result| result.deinit();
        owned_results.deinit(alloc);
    }
    var owned_graph_results = std.ArrayListUnmanaged(db_mod.types.GraphSearchResult).empty;
    defer {
        for (owned_graph_results.items) |*result| result.deinit(alloc);
        owned_graph_results.deinit(alloc);
    }

    if (req.full_text_queries.len > 0) {
        for (req.full_text_queries) |named_query| {
            var one = [1]db_mod.types.NamedFullTextQuery{named_query};
            var component_req = component_base;
            component_req.full_text_queries = &one;
            try fetchComponentAlloc(alloc, fanout, group_ids, table_name, consistency, component_req, named_query.name, &named_sets, &owned_results);
        }
    } else if (req.full_text) |text| {
        var component_req = component_base;
        component_req.full_text = text;
        try fetchComponentAlloc(alloc, fanout, group_ids, table_name, consistency, component_req, "$full_text_results", &named_sets, &owned_results);
    }

    if (req.dense_queries.len > 0) {
        for (req.dense_queries) |named_query| {
            var one = [1]db_mod.types.NamedDenseQuery{named_query};
            var component_req = component_base;
            component_req.dense_queries = &one;
            try fetchComponentAlloc(alloc, fanout, group_ids, table_name, consistency, component_req, named_query.name, &named_sets, &owned_results);
        }
    } else if (req.dense) |dense| {
        var component_req = component_base;
        component_req.dense = dense;
        const name: []const u8 = if (req.sparse == null) "$embeddings_results" else "dense";
        try fetchComponentAlloc(alloc, fanout, group_ids, table_name, consistency, component_req, name, &named_sets, &owned_results);
    }

    if (req.sparse_queries.len > 0) {
        for (req.sparse_queries) |named_query| {
            var one = [1]db_mod.types.NamedSparseQuery{named_query};
            var component_req = component_base;
            component_req.sparse_queries = &one;
            try fetchComponentAlloc(alloc, fanout, group_ids, table_name, consistency, component_req, named_query.name, &named_sets, &owned_results);
        }
    } else if (req.sparse) |sparse| {
        var component_req = component_base;
        component_req.sparse = sparse;
        const name: []const u8 = if (req.dense == null) "$embeddings_results" else "sparse";
        try fetchComponentAlloc(alloc, fanout, group_ids, table_name, consistency, component_req, name, &named_sets, &owned_results);
    }

    if (owned_results.items.len == 0) return error.InvalidQueryRequest;

    // Any fanned-out component's read-generation stamps fence the cross-range
    // traversal reads below; they all routed against the same group set.
    const stamp = owned_results.items[0];
    const base_result_for_stamp = db_mod.types.SearchResult{
        .alloc = alloc,
        .hits = &.{},
        .total_hits = 0,
        .identity_read_generation = stamp.identity_read_generation,
        .shard_identity_read_generations = stamp.shard_identity_read_generations,
    };

    for (req.graph_retrievers) |retriever| {
        const start = graph_exec.findNamedSetByRef(named_sets.items, retriever.start_set) orelse return error.InvalidQueryRequest;
        const graph_result = try distributed_graph.executeCrossRangeGraphRetriever(
            alloc,
            catalog,
            worker,
            table_name,
            req,
            base_result_for_stamp,
            retriever.query,
            retriever.name,
            start.hits,
            consistency,
        );
        try owned_graph_results.append(alloc, graph_result);
        const stored = &owned_graph_results.items[owned_graph_results.items.len - 1];
        try admitReachedMembers(alloc, fanout, group_ids, table_name, req, consistency, stored);
        try named_sets.append(alloc, .{
            .name = retriever.name,
            .hits = stored.hits,
            .total_hits = stored.total_hits,
            .total_hits_relation = .exact,
        });
    }

    const fusion_req = graphRetrieverFusionRequest(req);
    var base = try graph_exec.fuseNamedSets(alloc, fusion_req, named_sets.items, .{
        .ctx = null,
        .load_projected_document = unusedLoadProjectedDocument,
    });
    errdefer base.deinit();

    base.identity_read_generation = stamp.identity_read_generation;
    base.shard_identity_read_generations = try alloc.dupe(db_mod.types.ShardIdentityReadGeneration, stamp.shard_identity_read_generations);

    if (req.include_stored or req.fields.len > 0) {
        try hydrateFinalPage(alloc, fanout, group_ids, table_name, req, consistency, &base);
    }

    return base;
}

test "requiresDistributedGraphRetrieverCoordinator gates on group count and presence" {
    const retrievers = [_]db_mod.types.NamedGraphRetriever{.{
        .name = "near",
        .start_set = "$full_text_results",
        .query = .{ .query_type = .traverse, .index_name = "g", .start_nodes = .{ .keys = &.{} } },
    }};
    const with_retrievers = db_mod.types.SearchRequest{ .graph_retrievers = &retrievers };
    try std.testing.expect(!requiresDistributedGraphRetrieverCoordinator(1, with_retrievers));
    try std.testing.expect(requiresDistributedGraphRetrieverCoordinator(2, with_retrievers));
    try std.testing.expect(!requiresDistributedGraphRetrieverCoordinator(2, db_mod.types.SearchRequest{}));
}

test "candidateWindow oversamples for a reranker or pruner and keeps a floor" {
    try std.testing.expectEqual(@as(u32, 100), candidateWindow(.{ .offset = 0, .limit = 10 }));
    try std.testing.expectEqual(@as(u32, 200), candidateWindow(.{ .offset = 0, .limit = 50 }));
    try std.testing.expectEqual(
        @as(u32, 200),
        candidateWindow(.{ .offset = 0, .limit = 50, .pruner = .{ .min_score_ratio = 0.5 } }),
    );
}

test "graphRetrieverFusionRequest widens the window only for a reranker or pruner" {
    const plain = graphRetrieverFusionRequest(.{ .offset = 5, .limit = 10 });
    try std.testing.expectEqual(@as(u32, 5), plain.offset);
    try std.testing.expectEqual(@as(u32, 10), plain.limit);
    try std.testing.expect(!plain.include_stored);

    const widened = graphRetrieverFusionRequest(.{ .offset = 5, .limit = 10, .pruner = .{ .min_score_ratio = 0.5 } });
    try std.testing.expectEqual(@as(u32, 0), widened.offset);
    try std.testing.expect(widened.limit >= 100);
    try std.testing.expect(widened.pruner == null);
}
