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

//! The search plan: the typed operator list of docs/design/query-api.md,
//! "Shared IR". JSON requests, SQL `antfly_search` and Cypher `antfly.search`
//! all admit through `parsePublicQueryRequest`, so one admitted request has
//! one plan whichever front end wrote it. The plan names every result set a
//! later operator reads, fixes where each operator runs relative to paging,
//! and carries filters in their canonical predicate encoding.
//!
//! Operators, in execution order:
//!
//!   source -> filter -> retrieve* -> fuse -> rerank* -> prune
//!     -> aggregate -> post_filter -> sort -> page -> project -> graph*
//!
//! `graph` operators run where their start set exists: on `$fused`, before
//! reranking; on `$hits`, after paging. Traversal retrievers are `retrieve`
//! operators that read another retriever's set and feed fusion.

const std = @import("std");
const record_reader = @import("antfly-json").records;
const db_mod = @import("../storage/db/selected_root.zig").db;
const types = db_mod.types;
const search_exec = @import("../storage/db/query/search_exec.zig");
const predicate_mod = @import("../storage/db/query/predicate.zig");

pub const RetrieveKind = enum { text, dense, sparse, graph_metric, traverse };

pub const Operator = union(enum) {
    source: struct { table: []const u8 },
    filter: struct { predicate: []const u8, exclusion: []const u8, prefix: []const u8 = "" },
    retrieve: struct { name: []const u8, kind: RetrieveKind, index: []const u8, start: []const u8 = "", filter: []const u8 = "" },
    fuse: struct { method: []const u8, k: f64, lists: usize },
    rerank_graph_metric: struct { index: []const u8, metric: []const u8 },
    rerank_model: struct { model: []const u8, field: []const u8, candidates: u32 },
    rerank_evaluate: struct { candidates: u32 },
    prune,
    aggregate,
    post_filter,
    sort: struct { fields: []const []const u8 },
    page: struct { offset: u32, limit: u32 },
    project: struct { fields: []const []const u8, computed: bool },
    graph: struct { name: []const u8, index: []const u8, start: []const u8 },
};

pub const SearchPlan = struct {
    operators: []const Operator,

    pub fn eql(a: SearchPlan, b: SearchPlan) bool {
        const left = std.json.Stringify.valueAlloc(std.heap.page_allocator, a.operators, .{}) catch return false;
        defer std.heap.page_allocator.free(left);
        const right = std.json.Stringify.valueAlloc(std.heap.page_allocator, b.operators, .{}) catch return false;
        defer std.heap.page_allocator.free(right);
        return std.mem.eql(u8, left, right);
    }
};

/// Builds the plan an admitted request executes. The arena owns the plan.
pub fn fromRequest(arena: std.mem.Allocator, table: []const u8, req: types.SearchRequest) !SearchPlan {
    var ops: std.ArrayListUnmanaged(Operator) = .empty;
    try ops.append(arena, .{ .source = .{ .table = table } });

    if (req.filter_query_json.len > 0 or req.exclusion_query_json.len > 0 or req.filter_prefix.len > 0) {
        try ops.append(arena, .{ .filter = .{
            .prefix = req.filter_prefix,
            .predicate = try canonicalParsed(arena, req.parsed_filter, req.filter_query_json),
            .exclusion = try canonicalParsed(arena, req.parsed_exclusion, req.exclusion_query_json),
        } });
    }

    var lists: usize = 0;
    if (req.full_text_queries.len > 0) {
        for (req.full_text_queries) |named| {
            try ops.append(arena, .{ .retrieve = .{ .name = named.name, .kind = .text, .index = named.index_name, .filter = try listFilter(arena, req, named.name) } });
            lists += 1;
        }
    } else if (req.full_text != null or (search_exec.isTextQuery(req.query) and !search_exec.isDefaultMatchAll(req.query))) {
        try ops.append(arena, .{ .retrieve = .{ .name = "$full_text_results", .kind = .text, .index = req.index_name orelse "", .filter = try listFilter(arena, req, "$full_text_results") } });
        lists += 1;
    }
    for (req.dense_queries) |named| {
        try ops.append(arena, .{ .retrieve = .{ .name = named.name, .kind = .dense, .index = named.index_name, .filter = try listFilter(arena, req, named.index_name) } });
        lists += 1;
    }
    if (req.dense_queries.len == 0 and req.dense != null) {
        try ops.append(arena, .{ .retrieve = .{ .name = if (req.sparse == null) "$embeddings_results" else "dense", .kind = .dense, .index = req.index_name orelse "", .filter = try listFilter(arena, req, req.index_name orelse "") } });
        lists += 1;
    }
    for (req.sparse_queries) |named| {
        try ops.append(arena, .{ .retrieve = .{ .name = named.name, .kind = .sparse, .index = named.index_name, .filter = try listFilter(arena, req, named.index_name) } });
        lists += 1;
    }
    if (req.sparse_queries.len == 0 and req.sparse != null) {
        try ops.append(arena, .{ .retrieve = .{ .name = if (req.dense == null) "$embeddings_results" else "sparse", .kind = .sparse, .index = req.index_name orelse "" } });
        lists += 1;
    }
    for (req.graph_metric_queries) |named| {
        try ops.append(arena, .{ .retrieve = .{ .name = named.name, .kind = .graph_metric, .index = named.query.index_name } });
    }
    for (req.graph_retrievers) |retriever| {
        try ops.append(arena, .{ .retrieve = .{ .name = retriever.name, .kind = .traverse, .index = retriever.query.index_name, .start = retriever.start_set } });
        lists += 1;
    }

    if (lists > 1) {
        const config = req.merge_config orelse types.MergeConfig{};
        try ops.append(arena, .{ .fuse = .{ .method = @tagName(config.strategy), .k = config.rank_constant, .lists = lists } });
    }

    // Rerank stages in the request's order (`rerank_order`).
    var stage_buf: [3]types.RerankStage = undefined;
    for (req.rerank_order.present(req, &stage_buf)) |stage| switch (stage) {
        .graph_metric => {
            const rerank = req.graph_metric_rerank.?;
            try ops.append(arena, .{ .rerank_graph_metric = .{ .index = rerank.index_name, .metric = rerank.metric_name } });
        },
        .model => {
            const reranker = req.reranker.?;
            try ops.append(arena, .{ .rerank_model = .{ .model = reranker.model, .field = reranker.field, .candidates = reranker.candidate_count orelse req.limit +| req.offset } });
        },
        .evaluate => try ops.append(arena, .{ .rerank_evaluate = .{ .candidates = req.evaluation_limit } }),
    };
    if (req.pruner != null) try ops.append(arena, .prune);
    if (req.aggregations_json.len > 0) try ops.append(arena, .aggregate);
    if (req.evaluation_json.len != 0) {
        const stage = try std.json.parseFromSliceLeaky(std.json.Value, arena, req.evaluation_json, .{});
        if (stage == .object and stage.object.contains("where")) try ops.append(arena, .post_filter);
    }

    if (req.order_by.len > 0) {
        const fields = try arena.alloc([]const u8, req.order_by.len);
        for (req.order_by, fields) |field, *out| out.* = if (field.desc) try std.fmt.allocPrint(arena, "-{s}", .{field.field}) else field.field;
        try ops.append(arena, .{ .sort = .{ .fields = fields } });
    }
    try ops.append(arena, .{ .page = .{ .offset = req.offset, .limit = req.limit } });
    try ops.append(arena, .{ .project = .{ .fields = req.fields, .computed = req.field_projection_json.len > 0 } });

    for (req.graph_queries) |named| {
        const start = switch (named.query.start_nodes) {
            .result_ref => |selector| selector.ref,
            .keys => "keys",
            .identities => "identities",
        };
        try ops.append(arena, .{ .graph = .{ .name = named.name, .index = named.query.index_name, .start = start } });
    }
    return .{ .operators = try ops.toOwnedSlice(arena) };
}

fn canonical(arena: std.mem.Allocator, json: []const u8) ![]const u8 {
    if (json.len == 0) return "";
    return predicate_mod.canonicalizeAlloc(arena, json) catch |err| switch (err) {
        error.OutOfMemory => error.OutOfMemory,
        // Internal envelopes (bindings, resolved sets) stay verbatim.
        error.InvalidQueryRequest => json,
    };
}

/// The canonical encoding from the request's parsed filter when it is
/// current, without parsing the string again.
fn canonicalParsed(arena: std.mem.Allocator, cached: ?*const predicate_mod.Parsed, json: []const u8) ![]const u8 {
    if (cached) |parsed| if (parsed.matches(json)) {
        if (parsed.predicate == .opaque_leaf) return json;
        return try predicate_mod.encodeAlloc(arena, parsed.predicate);
    };
    return canonical(arena, json);
}

fn listFilter(arena: std.mem.Allocator, req: types.SearchRequest, list: []const u8) ![]const u8 {
    for (req.list_filters) |filter| if (std.mem.eql(u8, filter.list, list)) return try canonical(arena, filter.filter_query_json);
    return "";
}

/// JSON form of the plan, reported in `profile` output.
pub fn encodeAlloc(alloc: std.mem.Allocator, plan: SearchPlan) ![]u8 {
    return std.json.Stringify.valueAlloc(alloc, plan.operators, .{});
}

fn planFor(arena: std.mem.Allocator, body: []const u8) !SearchPlan {
    const contract = @import("query_contract.zig");
    var parsed = try contract.parsePublicQueryRequest(std.testing.allocator, null, "docs", body);
    defer parsed.deinit(std.testing.allocator);
    // The plan borrows request strings; copy them through the encoding.
    const plan = try fromRequest(arena, "docs", parsed.req);
    const json = try encodeAlloc(arena, plan);
    return .{ .operators = try record_reader.parseFromSliceLeaky([]const Operator, arena, json, .{ .allocate = .alloc_always }) };
}

test "api query contract plan is the same whichever front end wrote the request" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // Legacy fields, stage keys, the SQL WHERE pushdown shape and the Cypher
    // antfly.search pushdown shape all admit to one plan.
    const legacy = try planFor(a,
        \\{"full_text_search":{"match":{"field":"body","text":"raft"}},"filter_query":{"numeric_range":{"field":"year","min":2020}},"merge_config":{"strategy":"rrf"},"limit":5}
    );
    const staged = try planFor(a,
        \\{"retrievers":{"text":{"text":{"query":{"match":{"field":"body","text":"raft"}}}}},"query":{"range":{"year":{"gte":2020}}},"fusion":{"method":"rrf"},"limit":5}
    );
    const sql_pushdown = try planFor(a,
        \\{"full_text_search":{"match":{"field":"body","text":"raft"}},"filter_query":{"bool":{"filter":[{"range":{"/year":{"gte":2020}}}]}},"limit":5}
    );
    try std.testing.expect(legacy.eql(staged));
    // The pushdown addresses the column by pointer; the plan keeps that, so it
    // differs only in the target spelling.
    try std.testing.expect(!legacy.eql(sql_pushdown));
    try std.testing.expectEqual(RetrieveKind.text, legacy.operators[2].retrieve.kind);
    try std.testing.expectEqualStrings("{\"range\":{\"year\":{\"gte\":2020}}}", legacy.operators[1].filter.predicate);
}

test "api query contract plan names every set and orders stages" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const plan = try planFor(a,
        \\{"retrievers":{"title":{"text":{"query":{"match":{"field":"title","text":"raft"}}}},
        \\  "body":{"text":{"query":{"match":{"field":"body","text":"raft"}}},"filter":{"term":{"field":"lang","value":"en"}}},
        \\  "near":{"traverse":{"index":"cites","start":{"result_ref":"$retrievers.title","limit":3},"max_depth":1}}},
        \\ "fusion":{"method":"rsf","weights":{"title":2}},
        \\ "graph":{"after":{"index":"cites","traverse":{"start":{"result_ref":"$hits"},"max_depth":1}}},
        \\ "limit":7,"offset":2}
    );
    var kinds: std.ArrayListUnmanaged([]const u8) = .empty;
    for (plan.operators) |op| try kinds.append(a, @tagName(op));
    const joined = try std.mem.join(a, ",", kinds.items);
    try std.testing.expectEqualStrings("source,retrieve,retrieve,retrieve,fuse,page,project,graph", joined);
    try std.testing.expectEqualStrings("body", plan.operators[2].retrieve.name);
    try std.testing.expectEqualStrings("{\"term\":{\"field\":\"lang\",\"value\":\"en\"}}", plan.operators[2].retrieve.filter);
    try std.testing.expectEqualStrings("$full_text_results.title", plan.operators[3].retrieve.start);
    try std.testing.expectEqualStrings("$query_results", plan.operators[7].graph.start);
    try std.testing.expectEqual(@as(u32, 2), plan.operators[5].page.offset);
}

test "api query contract plan follows the request's rerank order" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_]struct { body: []const u8, order: []const u8 }{
        .{ .body =
        \\{"full_text_search":{"match":{"field":"body","text":"raft"}},
        \\ "rerank":[{"evaluate":{"scope":"candidates","candidate_count":5}},{"model":{"provider":"antfly","field":"body"}}],"computed":{"rel":{"call":"ai_decide","input":{"field":"body"},"decider":"d","questions":[{"id":"q"}]}}}
        , .order = "rerank_evaluate,rerank_model" },
        .{ .body =
        \\{"full_text_search":{"match":{"field":"body","text":"raft"}},
        \\ "rerank":[{"model":{"provider":"antfly","field":"body"}},{"evaluate":{"scope":"candidates","candidate_count":5}}],"computed":{"rel":{"call":"ai_decide","input":{"field":"body"},"decider":"d","questions":[{"id":"q"}]}}}
        , .order = "rerank_model,rerank_evaluate" },
    }) |case| {
        const plan = try planFor(a, case.body);
        var kinds: std.ArrayListUnmanaged([]const u8) = .empty;
        for (plan.operators) |op| if (op == .rerank_model or op == .rerank_evaluate) try kinds.append(a, @tagName(op));
        try std.testing.expectEqualStrings(case.order, try std.mem.join(a, ",", kinds.items));
    }
}
