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
    return req.dense_queries.len != 0 and !control.hasStatementText(req) and control.isDefaultMatchAll(req.query) and
        req.sparse_queries.len == 0 and req.sparse == null and req.highlight == null and req.field_projection_json.len == 0;
}

fn textCount(req: types.SearchRequest) usize {
    return if (vectorOnly(req)) 0 else @max(req.full_text_queries.len, 1);
}

pub fn enabled(req: types.SearchRequest) bool {
    return (if (req.aggregations_json.len != 0) req.dense_queries.len != 0 else !req.count_only and req.limit != 0) and
        !req.hierarchy_grouped_matches and req.hierarchy_group_level != .unit and
        (req.dense_queries.len > 0 or req.full_text_queries.len > 1);
}

pub const vectorWindow = control.composedVectorComponentWindow;

pub fn maximumRows(req: types.SearchRequest) usize {
    if (req.aggregations_json.len != 0) return local.api_aggregation_plan.aggregationFullResultBudget();
    const paging = control.componentPaging(req);
    var total = @as(usize, control.pagingCandidateWindow(paging)) *| textCount(req);
    for (req.dense_queries) |list| total +|= control.scoreOrderCandidateWindowK(list.query.k, paging);
    return total;
}

fn noLoad(_: ?*anyopaque, _: Allocator, _: types.SearchRequest, _: []const u8) anyerror!?[]u8 {
    return error.UnsupportedQueryRequest;
}

const List = struct {
    name: []const u8,
    limit: usize,
    rows: std.ArrayListUnmanaged(types.SearchHit) = .empty,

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
    const lists = try a.alloc(List, texts + req.dense_queries.len);
    defer a.free(lists);
    for (lists[0..texts], 0..) |*list, i| list.* = .{
        .name = if (req.full_text_queries.len == 0) "full_text" else req.full_text_queries[i].name,
        .limit = control.pagingCandidateWindow(paging),
    };
    for (lists[texts..], req.dense_queries) |*list, dense| list.* = .{
        .name = dense.name,
        .limit = control.scoreOrderCandidateWindowK(dense.query.k, paging),
    };
    defer for (lists) |*list| list.rows.deinit(a);
    var names: std.StringHashMapUnmanaged(usize) = .empty;
    defer names.deinit(a);
    for (lists, 0..) |list, i| {
        const slot = try names.getOrPut(a, list.name);
        if (slot.found_existing or list.name.len == 0) return error.InvalidQueryRequest;
        slot.value_ptr.* = i;
    }
    var members: std.HashMapUnmanaged(identity.Identity, *const types.SearchHit, identity.Context, std.hash_map.default_max_load_percentage) = .empty;
    defer members.deinit(a);
    for (parts) |part| {
        if (part.hits.len > maximumRows(req)) return error.QueryCandidateBudgetExceeded;
        for (part.hits) |*hit| {
            try check(req);
            const slot = try members.getOrPut(a, identity.Identity.fromHit(hit.*));
            if (slot.found_existing) return error.CatalogGenerationChanged;
            slot.value_ptr.* = hit;
            // A lone vector arm returns raw scores. Never turn them into
            // rank fusion scores just to cross an owner boundary.
            if (lists.len == 1 and texts == 0) {
                const score = hit.score orelse return error.InvalidRemoteResponse;
                if (!std.math.isFinite(score)) return error.InvalidRemoteResponse;
                var item = hit.*;
                item.doc_ordinal = null;
                item.native_text_doc_id = null;
                try lists[0].rows.append(a, item);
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
                try lists[idx].rows.append(a, item);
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
            .total_hits_relation = .gte,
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
    if (sets.len == 1 and texts == 0) {
        var result = sets[0];
        const begin = @min(req.offset, result.hits.len);
        const end = @min(req.offset +| req.limit, result.hits.len);
        result.hits = result.hits[begin..end];
        var single = try graph.cloneNamedSetAsResult(a, result, req.include_stored);
        errdefer single.deinit();
        try captureLists(&single, sets, texts, refs);
        try search.decorateVectorScoreOrderIfRequested(&single, req);
        return single;
    }
    var ranking = req;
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
