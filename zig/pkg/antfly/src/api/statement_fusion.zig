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

//! Global list ranks from one pinned owner per primary range. A worker
//! returns the union of its component windows, never a local fused page.
//! Primary bodies and highlights travel with those rows. No storage calls
//! are permitted during coordinator fusion.
const std = @import("std");
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const local = @import("antfly_local_sources");
const types = local.storage_db_types;
const graph = local.storage_db_query_graph_exec;
const search = local.storage_db_query_search_exec;

/// A shard cannot assign the global fused score. Keep component lists
/// unordered by client keys until the coordinator has scored the union.
pub fn supportsOrder(req: types.SearchRequest) bool {
    return enabled(req) and !req.count_only and req.limit != 0 and
        req.return_mode != .member and req.return_mode != .chunk and
        search.requestHasVectorScoreOrderOnly(req);
}
const identity = local.storage_db_query_member_identity;
const control = local.storage_db_query_control_contract;
const check = local.api_local_query_contract.checkQueryDeadline;
const Allocator = std.mem.Allocator;

pub fn vectorOnly(req: types.SearchRequest) bool {
    if (control.singleSparseStatement(req)) return true;
    return req.dense_queries.len != 0 and !control.hasStatementText(req) and control.isDefaultMatchAll(req.query) and
        (req.sparse_queries.len == 0 or control.statementSparseComponent(req) != null) and
        req.sparse == null and req.highlight == null and req.field_projection_json.len == 0;
}

fn textCount(req: types.SearchRequest) usize {
    return if (vectorOnly(req)) 0 else @max(req.full_text_queries.len, 1);
}

pub fn enabled(req: types.SearchRequest) bool {
    if (req.hierarchy_grouped_matches or req.hierarchy_group_level == .unit) return false;
    if (req.dense_queries.len != 0 or control.statementSparseComponent(req) != null)
        return req.limit != 0 or req.aggregations_json.len != 0;
    return req.full_text_queries.len > 1 and req.aggregations_json.len == 0 and !req.count_only and req.limit != 0;
}

pub const vectorWindow = control.composedVectorComponentWindow;

pub fn maximumRows(req: types.SearchRequest) usize {
    if (req.aggregations_json.len != 0) return local.api_aggregation_plan.aggregationFullResultBudget();
    const paging = control.componentPaging(req);
    var total = @as(usize, control.pagingCandidateWindow(paging)) *| textCount(req);
    for (req.dense_queries) |list| total +|= control.scoreOrderCandidateWindowK(list.query.k, paging);
    if (control.statementSparseComponent(req)) |sparse| total +|= control.scoreOrderCandidateWindowK(sparse.query.k, paging);
    return total;
}

fn noLoad(_: ?*anyopaque, _: Allocator, _: types.SearchRequest, _: []const u8) anyerror!?[]u8 {
    return error.UnsupportedQueryRequest;
}

const List = struct {
    name: []const u8,
    limit: usize,
    owner_start: usize = 0,
    rows: std.ArrayListUnmanaged(types.SearchHit) = .empty,

    fn append(self: *List, a: Allocator, item: types.SearchHit, full_text_domain: bool) !void {
        // A short list cannot donate the rest of its window to another
        // component, even when the returned union fits the owner budget.
        if (!full_text_domain and self.rows.items.len - self.owner_start >= self.limit)
            return error.QueryCandidateBudgetExceeded;
        try self.rows.append(a, item);
    }

    fn less(_: void, lhs: types.SearchHit, rhs: types.SearchHit) bool {
        if (lhs.score.? != rhs.score.?) return lhs.score.? > rhs.score.?;
        return std.mem.lessThan(u8, lhs.id, rhs.id);
    }
};

pub fn merge(a: Allocator, req: types.SearchRequest, parts: []const types.SearchResult, domain: ?*std.ArrayListUnmanaged(types.SearchHit)) !types.SearchResult {
    return mergeCaptured(a, req, parts, domain, &.{});
}

fn captureLists(page: *types.SearchResult, sets: []const graph.NamedResultSet, texts: usize, refs: []const []const u8) !void {
    for (refs) |ref| {
        if (!types.isRetrieverListRelation(ref)) continue;
        const set = if (std.mem.eql(u8, ref, "$embeddings_results") and sets.len == texts + 1)
            sets[texts]
        else
            graph.findNamedSetByRef(sets, ref) orelse return error.InvalidQueryRequest;
        try page.recordRelationMembers(ref, set.hits);
    }
}

pub fn mergeCaptured(a: Allocator, req: types.SearchRequest, parts: []const types.SearchResult, domain: ?*std.ArrayListUnmanaged(types.SearchHit), refs: []const []const u8) !types.SearchResult {
    try check(req);
    const paging = control.componentPaging(req);
    const texts = textCount(req);
    const sparse = control.statementSparseComponent(req);
    if (sparse == null and (req.sparse_queries.len != 0 or req.sparse != null or req.query == .sparse_knn))
        return error.UnsupportedQueryRequest;
    const dense_end = texts + req.dense_queries.len;
    const lists = try a.alloc(List, dense_end + @as(usize, @intFromBool(sparse != null)));
    defer a.free(lists);
    for (lists[0..texts], 0..) |*list, i| list.* = .{
        .name = if (req.full_text_queries.len == 0) "full_text" else req.full_text_queries[i].name,
        .limit = control.pagingCandidateWindow(paging),
    };
    for (lists[texts..dense_end], req.dense_queries) |*list, dense| list.* = .{
        .name = dense.name,
        .limit = control.scoreOrderCandidateWindowK(dense.query.k, paging),
    };
    if (sparse) |component| lists[dense_end] = .{
        .name = if (req.sparse_queries.len != 0) req.sparse_queries[0].name else component.name orelse return error.InvalidQueryRequest,
        .limit = control.scoreOrderCandidateWindowK(component.query.k, paging),
    };
    defer for (lists) |*list| list.rows.deinit(a);
    var names: std.StringHashMapUnmanaged(usize) = .empty;
    defer names.deinit(a);
    for (lists, 0..) |list, i| {
        // Owners expose the fusion weight key in _index_scores. Keep the
        // original relation names on the sets for captures and graph seeds.
        const score_name = local.search_fusion.weightName(list.name);
        if (score_name.len == 0) return error.InvalidQueryRequest;
        const slot = try names.getOrPut(a, score_name);
        if (slot.found_existing) return error.InvalidQueryRequest;
        slot.value_ptr.* = i;
    }
    var members: std.HashMapUnmanaged(identity.Identity, *const types.SearchHit, identity.Context, std.hash_map.default_max_load_percentage) = .empty;
    defer members.deinit(a);
    // A single vector list can carry an exact total through global paging
    // only when every owner supplied the entire authorized population.
    const single_vector = texts == 0 and lists.len == 1;
    var complete = single_vector;
    const maximum_rows = maximumRows(req);
    for (parts) |part| {
        if (part.hits.len > maximum_rows) return error.QueryCandidateBudgetExceeded;
        for (lists) |*list| list.owner_start = list.rows.items.len;
        if (part.total_hits_relation != .exact or part.total_hits != part.hits.len) complete = false;
        for (part.hits) |*hit| {
            try check(req);
            const slot = try members.getOrPut(a, identity.Identity.fromHit(hit.*));
            if (slot.found_existing) return error.CatalogGenerationChanged;
            slot.value_ptr.* = hit;
            // A lone vector arm returns raw scores. Never turn them into
            // rank fusion scores just to cross an owner boundary.
            if (single_vector) {
                const score = hit.score orelse return error.InvalidRemoteResponse;
                if (!std.math.isFinite(score)) return error.InvalidRemoteResponse;
                var item = hit.*;
                item.doc_ordinal = null;
                item.native_text_doc_id = null;
                try lists[0].append(a, item, false);
                continue;
            }
            if (hit.index_scores.len == 0 or hit.index_scores.len > lists.len) return error.InvalidRemoteResponse;
            for (hit.index_scores, 0..) |raw, i| {
                const idx = names.get(raw.index_name) orelse return error.InvalidRemoteResponse;
                for (hit.index_scores[0..i]) |prior|
                    if (std.mem.eql(u8, prior.index_name, raw.index_name)) return error.InvalidRemoteResponse;
                var item = hit.*;
                item.doc_ordinal = null;
                item.score = @floatCast(raw.score);
                if (!std.math.isFinite(item.score.?)) return error.InvalidRemoteResponse;
                try lists[idx].append(a, item, idx < texts and req.aggregations_json.len != 0);
            }
        }
    }
    const sets = try a.alloc(graph.NamedResultSet, lists.len);
    defer a.free(sets);
    // Borrow full owner rows until reduction finishes. Membership is
    // the union of all text matches and each global vector prefix.
    var selected: std.AutoHashMapUnmanaged(*const types.SearchHit, void) = .empty;
    defer selected.deinit(a);
    for (lists, sets, 0..) |list, *set, i| {
        try check(req);
        stable_sort.sort(types.SearchHit, list.rows.items, {}, List.less);
        if (domain) |rows| {
            const count = if (i < texts) list.rows.items.len else @min(list.rows.items.len, control.composedVectorComponentWindow(req));
            for (list.rows.items[0..count]) |item| {
                try check(req);
                const hit = members.get(identity.Identity.fromHit(item)) orelse return error.InvalidRemoteResponse;
                if (hit.stored_data == null) return error.InvalidRemoteResponse;
                if (!(try selected.getOrPut(a, hit)).found_existing) try rows.append(a, hit.*);
            }
        }
        set.* = .{
            .name = list.name,
            .hits = list.rows.items[0..@min(list.rows.items.len, list.limit)],
            .total_hits = std.math.cast(u32, list.rows.items.len) orelse return error.QueryCandidateBudgetExceeded,
            .total_hits_relation = if (complete and list.rows.items.len <= list.limit) .exact else .gte,
        };
    }
    if (domain) |rows| {
        if (req.count_only or req.limit == 0) return .{
            .alloc = a,
            .hits = &.{},
            .total_hits = @intCast(rows.items.len),
            .total_hits_relation = .exact,
        };
    }
    if (single_vector) {
        var result = sets[0];
        if (req.count_only) result.hits = &.{};
        const begin = @min(req.offset, result.hits.len);
        const end = @min(req.offset +| req.limit, result.hits.len);
        result.hits = result.hits[begin..end];
        var single = try graph.cloneNamedSetAsResult(a, result, req.include_stored or domain != null);
        errdefer single.deinit();
        try captureLists(&single, sets, texts, refs);
        try search.decorateVectorScoreOrderIfRequested(&single, req);
        return single;
    }
    var ranking = req;
    // Fusion counts distinct member identities across lists. Suppress the
    // public page only after selecting the same bounded prefixes as a read.
    if (req.count_only) ranking.limit = 0;
    // Keep list windows unchanged. Page the fused union only after
    // converting scores to the precision returned over the wire.
    if (req.fusion_union or req.order_by.len != 0) {
        if (req.order_by.len != 0 and !supportsOrder(req)) return error.UnsupportedQueryRequest;
        // Each set is already bounded by its own global window. A graph
        // retriever can start from any set, including one whose best hit
        // would be absent from a preliminary fused top-k.
        ranking.offset = 0;
        ranking.limit = std.math.maxInt(u32);
    }
    ranking.include_stored = false;
    ranking.include_all_fields = false;
    ranking.fields = &.{};
    var page = try graph.fuseNamedSets(a, ranking, sets, .{ .ctx = null, .load_projected_document = noLoad });
    errdefer page.deinit();
    if (req.order_by.len != 0) try search.pageVectorScores(&page, req);
    try captureLists(&page, sets, texts, refs);
    for (page.hits) |*hit| {
        try check(req);
        const source = members.get(identity.Identity.fromHit(hit.*)) orelse return error.InvalidRemoteResponse;
        var replacement = try source.clone(a);
        replacement.score = hit.score;
        replacement.doc_ordinal = null;
        replacement.native_text_doc_id = null;
        std.mem.swap(@TypeOf(hit.index_scores), &replacement.index_scores, &hit.index_scores);
        if (req.order_by.len != 0) std.mem.swap(@TypeOf(hit.sort_values), &replacement.sort_values, &hit.sort_values);
        hit.deinit(a);
        hit.* = replacement;
    }
    try check(req);
    return page;
}

test "retained read client search cohort merges global component ranks before paging" {
    const a = std.testing.allocator;
    const req = types.SearchRequest{
        .full_text = .{ .match = .{ .field = "body", .text = "archive" } },
        .dense_queries = &.{.{ .name = "vec", .index_name = "vec", .query = .{ .vector = &.{ 0, 1 }, .k = 1 } }},
        .limit = 1,
        .include_stored = true,
    };
    // a wins a local tie over b. A stronger text result on the
    // second owner displaces a. Global fusion must still have b.
    const Score = std.meta.Elem(@FieldType(types.SearchHit, "index_scores"));
    var text = [_]Score{.{ .index_name = "full_text", .score = 2 }};
    var vec = [_]Score{.{ .index_name = "vec", .score = 1 }};
    var best = [_]Score{.{ .index_name = "full_text", .score = 3 }};
    var left = [_]types.SearchHit{
        .{ .id = @constCast("a"), .index_scores = &text, .doc_ordinal = 1 },
        .{ .id = @constCast("b"), .index_scores = &vec, .doc_ordinal = 2, .stored_data = @constCast("{\"n\":2}") },
    };
    var right = [_]types.SearchHit{.{ .id = @constCast("z"), .index_scores = &best, .doc_ordinal = 2 }};
    const parts = [_]types.SearchResult{ .{ .alloc = a, .hits = &left, .total_hits = 2 }, .{ .alloc = a, .hits = &right, .total_hits = 1 } };
    var page = try merge(a, req, &parts, null);
    defer page.deinit();
    try std.testing.expectEqual(1, page.hits.len);
    try std.testing.expectEqualStrings("b", page.hits[0].id);
    try std.testing.expectEqualStrings("{\"n\":2}", page.hits[0].stored_data.?);
    try std.testing.expect(page.hits[0].doc_ordinal == null);
    best[0].index_name = "unknown";
    try std.testing.expectError(error.InvalidRemoteResponse, merge(a, req, &parts, null));
}

test "retained read client search cohort binds qualified list scores and rejects ambiguous weight names" {
    const a = std.testing.allocator;
    const Score = std.meta.Elem(@FieldType(types.SearchHit, "index_scores"));
    var text = [_]types.NamedFullTextQuery{.{ .name = "$full_text_results", .index_name = "body_idx", .query = .{ .match = .{ .field = "body", .text = "public" } } }};
    var dense = [_]types.NamedDenseQuery{.{ .name = "$aknn_results.semantic", .index_name = "semantic", .query = .{ .vector = &.{ 1, 0 }, .k = 2 } }};
    const req = types.SearchRequest{ .full_text_queries = &text, .dense_queries = &dense, .limit = 2, .return_mode = .member };
    var lexical = [_]Score{.{ .index_name = "full_text", .score = 1 }};
    var vector = [_]Score{.{ .index_name = "semantic", .score = 2 }};
    var hits = [_]types.SearchHit{
        .{ .id = @constCast("doc"), .index_scores = &lexical },
        .{ .id = @constCast("chunk"), .index_scores = &vector },
    };
    const parts = [_]types.SearchResult{.{ .alloc = a, .hits = &hits, .total_hits = 2 }};
    for ([_][]const u8{ "$full_text_results", "$full_text_results.title" }, [_][]const u8{ "full_text", "title" }) |ref, key| {
        text[0].name = ref;
        lexical[0].index_name = key;
        var page = try mergeCaptured(a, req, &parts, null, &.{ ref, dense[0].name });
        defer page.deinit();
        try std.testing.expectEqual(2, page.hits.len);
        try std.testing.expectEqualStrings("doc", page.relationMembers(ref).?[0]);
        try std.testing.expectEqualStrings("chunk", page.relationMembers(dense[0].name).?[0]);
    }
    // Only the requested keys may occur on the owner wire. Never normalize
    // untrusted response names, or let two requests claim the same key.
    lexical[0].index_name = text[0].name;
    try std.testing.expectError(error.InvalidRemoteResponse, merge(a, req, &parts, null));
    dense[0].name = "$aknn_results.title";
    try std.testing.expectError(error.InvalidQueryRequest, merge(a, req, &.{}, null));
    dense[0].name = "$aknn_results.";
    try std.testing.expectError(error.InvalidQueryRequest, merge(a, req, &.{}, null));
}

test "retained read client search cohort counts the same bounded sparse and dense member union as ranking" {
    const a = std.testing.allocator;
    var req = types.SearchRequest{
        .dense_queries = &.{.{ .name = "public", .index_name = "public_vectors", .query = .{ .vector = &.{ 1, 0 }, .k = 1 } }},
        .sparse_queries = &.{.{ .name = "terms", .index_name = "lexical", .query = .{ .indices = &.{7}, .values = &.{1}, .k = 1 } }},
        .limit = 1,
        .return_mode = .member,
        .include_stored = true,
    };
    // The second owner's lexical result displaces the first owner's.
    // The two global winners still both belong to the aggregation domain.
    const Score = std.meta.Elem(@FieldType(types.SearchHit, "index_scores"));
    var both = [_]Score{ .{ .index_name = "public", .score = 3 }, .{ .index_name = "terms", .score = 1 } };
    var lexical = [_]Score{.{ .index_name = "terms", .score = 2 }};
    var left = [_]types.SearchHit{.{ .id = @constCast("a"), .index_scores = &both, .stored_data = @constCast("{}") }};
    var right = [_]types.SearchHit{.{ .id = @constCast("b"), .index_scores = &lexical, .stored_data = @constCast("{}") }};
    const parts = [_]types.SearchResult{
        .{ .alloc = a, .hits = &left, .total_hits = 1 },
        .{ .alloc = a, .hits = &right, .total_hits = 1 },
    };
    try std.testing.expectEqual(2, maximumRows(req));
    var domain: std.ArrayListUnmanaged(types.SearchHit) = .empty;
    defer domain.deinit(a);
    var ranked = try merge(a, req, &parts, &domain);
    defer ranked.deinit();
    try std.testing.expectEqual(1, ranked.hits.len);
    try std.testing.expectEqual(2, ranked.total_hits);
    try std.testing.expectEqual(2, domain.items.len);
    req.count_only = true;
    var count = try merge(a, req, &parts, null);
    defer count.deinit();
    try std.testing.expectEqual(0, count.hits.len);
    try std.testing.expectEqual(ranked.total_hits, count.total_hits);
    try std.testing.expectEqual(ranked.total_hits_relation, count.total_hits_relation);
    both[1].score = 4;
    domain.clearRetainingCapacity();
    var shared = try merge(a, req, &parts, &domain);
    defer shared.deinit();
    try std.testing.expectEqual(0, shared.hits.len);
    try std.testing.expectEqual(1, shared.total_hits);
    try std.testing.expectEqual(1, domain.items.len);
    try std.testing.expectEqualStrings("a", domain.items[0].id);
    // Two owners may each supply a lexical winner. One owner may never
    // send both, even if that owner has no distinct dense-only candidate.
    var over = [_]types.SearchHit{ left[0], right[0] };
    try std.testing.expectError(error.QueryCandidateBudgetExceeded, merge(a, req, &.{.{
        .alloc = a,
        .hits = &over,
        .total_hits = 2,
    }}, null));
    lexical[0].index_name = "unrequested";
    try std.testing.expectError(error.InvalidRemoteResponse, merge(a, req, &parts, null));
}

test "retained read client search cohort reserves one unambiguous text source beside a sparse list" {
    const text = types.TextQuery{ .term = .{ .field = "body", .term = "public" } };
    const first = types.NamedFullTextQuery{ .name = "first", .index_name = "text", .query = text };
    const second = types.NamedFullTextQuery{ .name = "second", .index_name = "other", .query = text };
    var req = types.SearchRequest{
        .full_text_queries = &.{first},
        .sparse_queries = &.{.{ .name = "terms", .index_name = "lexical", .query = .{ .indices = &.{7}, .values = &.{1}, .k = 2 } }},
        .limit = 2,
    };
    try std.testing.expect(control.statementSparseComponent(req) != null);
    req.full_text_queries = &.{ first, second };
    try std.testing.expect(control.statementSparseComponent(req) == null);
    req.full_text_queries = &.{first};
    req.full_text = text;
    try std.testing.expect(control.statementSparseComponent(req) == null);
    req.full_text = null;
    req.query = .{ .term = .{ .field = "body", .term = "public" } };
    try std.testing.expect(control.statementSparseComponent(req) == null);
}

test "retained read client search cohort only certifies exhausted single vector windows" {
    const a = std.testing.allocator;
    var items = [_]types.SearchHit{.{ .id = @constCast("a"), .score = 1 }};
    var parts = [_]types.SearchResult{.{ .alloc = a, .hits = &items, .total_hits = 1 }};
    for ([_]types.SearchRequest{
        .{ .dense_queries = &.{.{ .name = "semantic", .index_name = "semantic", .query = .{ .vector = &.{ 1, 0 }, .k = 2 } }} },
        .{ .sparse_queries = &.{.{ .name = "terms", .index_name = "lexical", .query = .{ .indices = &.{7}, .values = &.{1}, .k = 2 } }} },
    }) |input| {
        var req = input;
        req.limit = 2;
        parts[0].total_hits_relation = .exact;
        var ranked = try merge(a, req, &parts, null);
        defer ranked.deinit();
        try std.testing.expectEqual(1, ranked.hits.len);
        try std.testing.expectEqual(types.TotalHitsRelation.exact, ranked.total_hits_relation);
        req.count_only = true;
        var count = try merge(a, req, &parts, null);
        defer count.deinit();
        try std.testing.expectEqual(0, count.hits.len);
        try std.testing.expectEqual(1, count.total_hits);
        try std.testing.expectEqual(ranked.total_hits_relation, count.total_hits_relation);
        parts[0].total_hits_relation = .gte;
        var partial = try merge(a, req, &parts, null);
        defer partial.deinit();
        try std.testing.expectEqual(types.TotalHitsRelation.gte, partial.total_hits_relation);
    }
}

test "retained read client search cohort preserves named graph seeds outside the fused page" {
    const a = std.testing.allocator;
    const Score = std.meta.Elem(@FieldType(types.SearchHit, "index_scores"));
    var first = [_]Score{.{ .index_name = "first", .score = 3 }};
    var second = [_]Score{.{ .index_name = "second", .score = 2 }};
    var left = [_]types.SearchHit{.{ .id = @constCast("a"), .index_scores = &first }};
    var right = [_]types.SearchHit{.{ .id = @constCast("b"), .index_scores = &second }};
    const parts = [_]types.SearchResult{
        .{ .alloc = a, .hits = &left, .total_hits = 1 },
        .{ .alloc = a, .hits = &right, .total_hits = 1 },
    };
    var req: types.SearchRequest = .{
        .full_text_queries = &.{
            .{ .name = "first", .index_name = "text", .query = .{ .match = .{ .field = "title", .text = "alpha" } } },
            .{ .name = "second", .index_name = "text", .query = .{ .match = .{ .field = "title", .text = "beta" } } },
        },
        .limit = 1,
        .include_stored = false,
        .include_all_fields = false,
    };
    var page = try merge(a, req, &parts, null);
    defer page.deinit();
    try std.testing.expectEqual(1, page.hits.len);
    req.fusion_union = true;
    var seeds = try merge(a, req, &parts, null);
    defer seeds.deinit();
    try std.testing.expectEqual(2, seeds.hits.len);
    for (seeds.hits) |hit| {
        const score = if (std.mem.eql(u8, hit.id, "a")) first[0] else second[0];
        try std.testing.expectEqual(1, hit.index_scores.len);
        try std.testing.expectEqualStrings(score.index_name, hit.index_scores[0].index_name);
        try std.testing.expectEqual(score.score, hit.index_scores[0].score);
    }
}

test "retained read client search cohort orders rounded global scores before pagination" {
    const a = std.testing.allocator;
    var req = types.SearchRequest{
        .full_text = .{ .match = .{ .field = "body", .text = "archive" } },
        .dense_queries = &.{.{ .name = "vec", .index_name = "vec", .query = .{ .vector = &.{ 0, 1 }, .k = 2 } }},
        .order_by = &.{ .{ .field = "_score", .desc = true }, .{ .field = "_id" } },
        .merge_config = .{ .rank_constant = 60, .window_size = 2, .weights = &.{ .{ .name = "full_text", .weight = 1 }, .{ .name = "vec", .weight = 0.999999999 } } },
        .limit = 2,
    };
    const Score = std.meta.Elem(@FieldType(types.SearchHit, "index_scores"));
    var text = [_]Score{.{ .index_name = "full_text", .score = 1 }};
    var vec = [_]Score{.{ .index_name = "vec", .score = 1 }};
    var left = [_]types.SearchHit{.{ .id = @constCast("z"), .index_scores = &text }};
    var right = [_]types.SearchHit{.{ .id = @constCast("a"), .index_scores = &vec }};
    const parts = [_]types.SearchResult{ .{ .alloc = a, .hits = &left, .total_hits = 1 }, .{ .alloc = a, .hits = &right, .total_hits = 1 } };
    var all = try merge(a, req, &parts, null);
    defer all.deinit();
    try std.testing.expectEqual(2, all.hits.len);
    try std.testing.expectEqual(all.hits[0].score, all.hits[1].score);
    try std.testing.expectEqualStrings("a", all.hits[0].id);
    req.limit = 1;
    for (all.hits, 0..) |hit, i| {
        req.offset = @intCast(i);
        var single = try merge(a, req, &parts, null);
        defer single.deinit();
        try std.testing.expectEqual(1, single.hits.len);
        try std.testing.expectEqualStrings(hit.id, single.hits[0].id);
        try std.testing.expectEqualStrings(hit.id, single.hits[0].sort_values[1].string);
    }
}
