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

//! Lowers the stage-shaped public query request (docs/design/query-api.md)
//! onto the request fields the executor consumes today. Each top-level stage
//! key maps onto one or more existing fields:
//!
//! - `retrievers` -> `full_text_search`, `full_text_index`, `semantic_search`,
//!   `embeddings`, `indexes`, `embedding_template`, `search_effort`,
//!   `index_distance_bounds`, `graph_metric`, `_embedding_limits`
//!   (per-index `k`) and `_full_text_queries` (several text lists)
//! - `fusion` -> `merge_config`, with weights keyed by retriever name
//! - `rerank` -> `graph_metric_rerank`, `reranker`, `evaluate`
//! - `computed` -> `select` (pure values) and `evaluate.compute` (inference
//!   and values that ordering, `post_filter` or aggregations depend on)
//! - `post_filter` -> `evaluate.where`; `order_by` and aggregations on
//!   `_computed.<name>` -> `evaluate.order_by` and `evaluate.aggregations`
//! - `graph` -> `graph_queries`; `$hits`, `$fused`, `$retrievers.<name>` and
//!   `$graph.<name>` -> the executor's named result sets
//! - `execution.timeout_ms` / `execution.profile` -> top-level fields
//! - a `prefix` predicate on `_id` in `query` -> `filter_prefix`
//! - `_hierarchy.*` predicates ordered by `_hierarchy.position` ->
//!   `hierarchy.children`; `group_by.field` -> `group_by.level`
//!
//! With retrievers present, `query` decides membership only and is wrapped
//! as a non-scoring filter. A request that mixes a stage key with the legacy
//! field it replaces is invalid. Lowering runs before any other admission
//! step and the output contains no stage keys, so it is idempotent.

const std = @import("std");

const Value = std.json.Value;
const ObjectMap = std.json.ObjectMap;
const Array = std.json.Array;

pub const Error = error{ OutOfMemory, InvalidQueryRequest, UnsupportedQueryRequest };

/// Internal wire field carrying several named full-text lists. Public bodies
/// cannot set it; only lowering emits it, after the forbidden-field check.
pub const full_text_queries_field = "_full_text_queries";

/// Internal wire field carrying ranked traversals that fuse with the other
/// retrieval lists. Like `_full_text_queries`, only lowering emits it.
pub const graph_retrievers_field = "_graph_retrievers";
/// Coordinator rerank order when `evaluate` precedes `model`.
pub const rerank_order_field = "_rerank_order";

/// Internal wire field carrying filters that apply to one retrieval list,
/// keyed by list (text list name, `$full_text_results`, or index name).
pub const list_filters_field = "_list_filters";

/// Coordinator-only field carrying aggregations over a named relation rather
/// than the whole match set: `{name: {"from": <result set>, "aggregation":
/// {...}}}`. The result set is `$candidates`, `$query_results` (`$hits`),
/// `$fused_results`, a retriever's result set, or `$graph_results.<name>`.
pub const relation_aggregations_field = "_relation_aggregations";

const stage_markers = [_][]const u8{
    "\"text\"",
    "\"vector\"",
    "\"retrievers\"",
    "\"fusion\"",
    "\"rerank\"",
    "\"computed\"",
    "\"post_filter\"",
    "\"graph\"",
    "\"execution\"",
    "\"$hits\"",
    "\"$fused\"",
    "\"$retrievers.",
    "\"$graph.",
    "\"$candidates\"",
    "\"$matches\"",
    "\"from\"",
    "_hierarchy.",
    "\"_id\"",
    "\"/_id\"",
};

/// Returns true when the body may use a stage-shaped field. A backslash may
/// hide an escaped member name, so it always forces the full parse.
pub fn mayUseStageShape(body: []const u8) bool {
    if (std.mem.indexOfScalar(u8, body, '\\') != null) return true;
    for (stage_markers) |marker| {
        if (std.mem.indexOf(u8, body, marker) != null) return true;
    }
    return false;
}

/// Returns the lowered body, or null when the request uses no stage keys.
pub fn lowerAlloc(alloc: std.mem.Allocator, body: []const u8) Error!?[]u8 {
    if (!mayUseStageShape(body)) return null;
    var arena_state = std.heap.ArenaAllocator.init(alloc);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var root = std.json.parseFromSliceLeaky(Value, arena, body, .{ .parse_numbers = false }) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        // Malformed bodies keep their existing diagnostics in the parser.
        else => return null,
    };
    if (root != .object) return null;
    var lowering: Lowering = .{ .arena = arena, .root = &root.object };
    if (!try lowering.run()) return null;
    const out = std.json.Stringify.valueAlloc(arena, root, .{}) catch return error.OutOfMemory;
    return try alloc.dupe(u8, out);
}

const RetrieverKind = enum { text, semantic, graph_metric, traverse };

const RetrieverName = struct {
    name: []const u8,
    kind: RetrieverKind,
    filter: ?Value = null,
    /// The executor's name for this list: `full_text`, a text list name, or
    /// the embedding index.
    list_name: []const u8,
    /// The named result set graph operations reference.
    result_set: ?[]const u8,
};

const Lowering = struct {
    arena: std.mem.Allocator,
    root: *ObjectMap,
    changed: bool = false,
    retrievers: std.ArrayListUnmanaged(RetrieverName) = .empty,
    evaluate: ?ObjectMap = null,
    /// Computed names that must run before paging inside `evaluate`.
    pre_page: std.StringArrayHashMapUnmanaged(void) = .empty,
    /// Field aggregations over a named relation, resolved after retrievers
    /// and graph operations are known.
    relation_aggs: ObjectMap = .empty,

    fn run(self: *Lowering) Error!bool {
        try self.lowerExecution();
        try self.lowerIdPrefix();
        try self.collectPrePageRefs();
        try self.lowerRerank();
        try self.lowerComputed();
        try self.lowerPostFilter();
        try self.lowerOrderBy();
        try self.takeAggregationSources();
        try self.lowerExpressionAggregations();
        try self.finishEvaluate();
        try self.lowerShorthand();
        try self.lowerRetrievers();
        try self.lowerFusion();
        try self.lowerGraph();
        try self.lowerRelationAggregations();
        try self.lowerHierarchy();
        return self.changed;
    }

    fn take(self: *Lowering, key: []const u8) ?Value {
        const value = self.root.get(key) orelse return null;
        _ = self.root.orderedRemove(key);
        if (value == .null) return null;
        self.changed = true;
        return value;
    }

    fn has(self: *Lowering, key: []const u8) bool {
        const value = self.root.get(key) orelse return false;
        return value != .null;
    }

    fn put(self: *Lowering, key: []const u8, value: Value) Error!void {
        if (self.has(key)) return error.InvalidQueryRequest;
        try self.root.put(self.arena, key, value);
        self.changed = true;
    }

    fn rejectLegacy(self: *Lowering, legacy: []const []const u8) Error!void {
        for (legacy) |key| if (self.has(key)) return error.InvalidQueryRequest;
    }

    // -- execution ---------------------------------------------------------

    fn lowerExecution(self: *Lowering) Error!void {
        const value = self.root.get("execution") orelse return;
        if (value != .object) return;
        var execution = value.object;
        inline for (.{ "timeout_ms", "profile" }) |key| {
            if (execution.get(key)) |control| {
                _ = execution.orderedRemove(key);
                if (control != .null) try self.put(key, control);
                self.changed = true;
            }
        }
        if (execution.count() == 0) {
            _ = self.root.orderedRemove("execution");
        } else {
            self.root.getPtr("execution").?.* = .{ .object = execution };
        }
    }

    // -- key prefix --------------------------------------------------------

    fn lowerIdPrefix(self: *Lowering) Error!void {
        const query = self.root.getPtr("query") orelse return;
        if (idPrefix(query.*)) |prefix| {
            try self.put("filter_prefix", prefix);
            _ = self.root.orderedRemove("query");
            return;
        }
        if (query.* != .object or query.object.count() != 1) return;
        const bool_body = query.object.getPtr("bool") orelse return;
        if (bool_body.* != .object) return;
        var extracted = false;
        for ([_][]const u8{ "filter", "must" }) |key| {
            const clauses = bool_body.object.getPtr(key) orelse continue;
            if (idPrefix(clauses.*)) |prefix| {
                try self.put("filter_prefix", prefix);
                _ = bool_body.object.orderedRemove(key);
                extracted = true;
            } else if (clauses.* == .array) {
                var i: usize = 0;
                const before = clauses.array.items.len;
                while (i < clauses.array.items.len) {
                    if (idPrefix(clauses.array.items[i])) |prefix| {
                        try self.put("filter_prefix", prefix);
                        _ = clauses.array.orderedRemove(i);
                        extracted = true;
                    } else i += 1;
                }
                if (before != 0 and clauses.array.items.len == 0) _ = bool_body.object.orderedRemove(key);
            }
        }
        if (!extracted) return;
        // Moving the only required clause out of the bool must leave should optional.
        if (!bool_body.object.contains("must") and !bool_body.object.contains("filter") and
            bool_body.object.contains("should") and !bool_body.object.contains("minimum_should_match"))
        {
            try bool_body.object.put(self.arena, "minimum_should_match", .{ .integer = 0 });
        }
        if (bool_body.object.count() == 0) _ = self.root.orderedRemove("query");
    }

    // -- computed values, rerank stages and post-ranking evaluation --------

    fn collectPrePageRefs(self: *Lowering) Error!void {
        if (self.root.get("post_filter")) |filter| try self.collectRefs(filter, 0);
        if (self.root.get("order_by")) |order| if (order == .array) for (order.array.items) |item| {
            if (computedPath(item)) |path| try self.addRef(.{ .string = path });
        };
        if (self.root.get("aggregations")) |aggs| if (aggs == .object) for (aggs.object.values()) |agg| {
            if (computedPath(agg)) |path| try self.addRef(.{ .string = path });
        };
        if (self.root.get("computed")) |computed| if (computed == .object) {
            var it = computed.object.iterator();
            while (it.next()) |entry| if (try isInferenceExpression(entry.value_ptr.*, 0)) {
                try self.pre_page.put(self.arena, entry.key_ptr.*, {});
                if (entry.value_ptr.* != .object) return error.InvalidQueryRequest;
                const call = entry.value_ptr.object;
                if (call.get("input")) |input| try self.collectRefs(input, 0);
                if (call.get("args")) |args| if (args == .array and args.array.items.len > 0) try self.collectRefs(args.array.items[0], 0);
            };
        };
    }

    fn collectRefs(self: *Lowering, value: Value, depth: usize) Error!void {
        if (depth > 128) return error.InvalidQueryRequest;
        switch (value) {
            .object => |object| {
                var it = object.iterator();
                while (it.next()) |entry| {
                    if (std.mem.eql(u8, entry.key_ptr.*, "literal")) continue;
                    if (std.mem.eql(u8, entry.key_ptr.*, "ref")) try self.addRef(entry.value_ptr.*) else try self.collectRefs(entry.value_ptr.*, depth + 1);
                }
            },
            .array => |array| for (array.items) |item| try self.collectRefs(item, depth + 1),
            else => {},
        }
    }

    fn addRef(self: *Lowering, ref: Value) Error!void {
        if (ref != .string) return error.InvalidQueryRequest;
        const name = if (std.mem.indexOfScalar(u8, ref.string, '.')) |dot| ref.string[0..dot] else ref.string;
        try self.pre_page.put(self.arena, name, {});
    }

    fn evaluateStage(self: *Lowering) Error!*ObjectMap {
        if (self.evaluate) |*stage| return stage;
        return error.InvalidQueryRequest;
    }

    fn lowerRerank(self: *Lowering) Error!void {
        const stages = self.take("rerank") orelse return;
        try self.rejectLegacy(&.{ "reranker", "graph_metric_rerank", "evaluate" });
        if (stages != .array or stages.array.items.len == 0) return error.InvalidQueryRequest;
        // Stages run in the order given (`SearchRequest.rerank_order`): the
        // graph metric blend inside retrieval when it comes first, otherwise
        // at the coordinator, like the cross-encoder and evaluation.
        var order: [3][]const u8 = undefined;
        var count: usize = 0;
        for (stages.array.items) |stage| {
            if (stage != .object or stage.object.count() != 1) return error.InvalidQueryRequest;
            const kind = stage.object.keys()[0];
            const config = stage.object.values()[0];
            if (config != .object) return error.InvalidQueryRequest;
            for (order[0..count]) |seen| if (std.mem.eql(u8, seen, kind)) return error.InvalidQueryRequest;
            if (std.mem.eql(u8, kind, "graph_metric")) {
                try self.put("graph_metric_rerank", config);
            } else if (std.mem.eql(u8, kind, "model")) {
                try self.put("reranker", config);
            } else if (std.mem.eql(u8, kind, "evaluate")) {
                var stage_object = ObjectMap.empty;
                var it = config.object.iterator();
                while (it.next()) |entry| try stage_object.put(self.arena, entry.key_ptr.*, entry.value_ptr.*);
                self.evaluate = stage_object;
            } else return error.InvalidQueryRequest;
            order[count] = kind;
            count += 1;
        }
        if (self.evaluate) |*evaluation| {
            const scope = evaluation.get("scope");
            if (scope != null and scope.? == .string and std.mem.eql(u8, scope.?.string, "candidates") and
                !evaluation.contains("graph_query") and !evaluation.contains("candidate_count"))
            {
                try evaluation.put(self.arena, "candidate_count", .{ .integer = try self.evaluationWindow(stages.array.items) });
            }
        }
        const default_order = [_][]const u8{ "graph_metric", "model", "evaluate" };
        var expected: usize = 0;
        const in_default = for (order[0..count]) |kind| {
            while (expected < default_order.len and !std.mem.eql(u8, default_order[expected], kind)) expected += 1;
            if (expected == default_order.len) break false;
            expected += 1;
        } else true;
        if (!in_default) try self.put(rerank_order_field, .{ .string = try std.mem.join(self.arena, ",", order[0..count]) });
    }

    fn unsignedOption(value: ?Value, default: u32) Error!u32 {
        const number = value orelse return default;
        return switch (number) {
            .integer => std.math.cast(u32, number.integer) orelse error.InvalidQueryRequest,
            .number_string => std.fmt.parseInt(u32, number.number_string, 10) catch error.InvalidQueryRequest,
            else => error.InvalidQueryRequest,
        };
    }

    fn evaluationWindow(self: *Lowering, stages: []const Value) Error!u32 {
        const types = @import("../storage/db/types.zig");
        const offset = try unsignedOption(self.root.get("offset"), 0);
        const limit = try unsignedOption(self.root.get("limit"), (types.SearchRequest{}).limit);
        var specs: [3]types.RerankOrder.Window = undefined;
        var eval_index: usize = 0;
        for (stages, 0..) |stage, i| {
            const name = stage.object.keys()[0];
            const config = stage.object.values()[0].object;
            if (std.mem.eql(u8, name, "evaluate")) eval_index = i;
            specs[i] = .{
                .explicit = if (config.get("candidate_count")) |count| try unsignedOption(count, 0) else null,
                .fallback = if (std.mem.eql(u8, name, "graph_metric")) types.defaultGraphMetricWindow(offset, limit) else offset +| limit,
            };
        }
        var out: [3]u32 = undefined;
        return types.RerankOrder.resolveWindows(specs[0..stages.len], &out)[eval_index];
    }

    fn lowerComputed(self: *Lowering) Error!void {
        const computed = self.take("computed") orelse return;
        try self.rejectLegacy(&.{"select"});
        if (computed != .object or computed.object.count() == 0) return error.InvalidQueryRequest;
        var select = ObjectMap.empty;
        var pre_page_pure = ObjectMap.empty;
        var compute = ObjectMap.empty;
        var it = computed.object.iterator();
        while (it.next()) |entry| {
            if (try isInferenceExpression(entry.value_ptr.*, 0)) {
                try compute.put(self.arena, entry.key_ptr.*, try self.decisionCall(entry.value_ptr.*));
            } else if (self.pre_page.contains(entry.key_ptr.*)) {
                // Pure values that evaluation needs run on the SQL scalar
                // engine inside the stage, before inference.
                try pre_page_pure.put(self.arena, entry.key_ptr.*, entry.value_ptr.*);
            } else {
                try select.put(self.arena, entry.key_ptr.*, entry.value_ptr.*);
            }
        }
        if (compute.count() > 0 or pre_page_pure.count() > 0) {
            const stage = try self.evaluateStage();
            if (stage.get("compute") != null or stage.get("projection") != null) return error.InvalidQueryRequest;
            if (compute.count() > 0) try stage.put(self.arena, "compute", .{ .object = compute });
            if (pre_page_pure.count() > 0) try stage.put(self.arena, "projection", .{ .object = pre_page_pure });
        }
        if (select.count() > 0) try self.put("select", .{ .object = select });
    }

    /// `computed` accepts the SQL call form for inference,
    /// `{"call": "ai_score", "args": [input, instructions, levels, decider]}`,
    /// with the positional signatures of the SQL `ai_*` functions, as well as
    /// the evaluation stage's named form (`instructions`/`criteria`/`decider`
    /// members). The evaluation stage (`functions/evaluate_compiler.zig`)
    /// binds both shapes on the SQL scalar engine, which also resolves
    /// inference nested in another call's input, so both pass straight through.
    fn decisionCall(self: *Lowering, value: Value) Error!Value {
        _ = self;
        if (value != .object) return error.InvalidQueryRequest;
        const call = value.object.get("call") orelse return error.UnsupportedQueryRequest;
        if (call != .string or !std.mem.startsWith(u8, call.string, "ai_")) return error.UnsupportedQueryRequest;
        if (value.object.get("args")) |args| {
            if (args != .array or args.array.items.len == 0 or value.object.count() != 2) return error.InvalidQueryRequest;
        } else if (value.object.get("input") == null) return error.InvalidQueryRequest;
        return value;
    }

    fn lowerPostFilter(self: *Lowering) Error!void {
        const filter = self.take("post_filter") orelse return;
        const stage = try self.evaluateStage();
        if (stage.get("where") != null) return error.InvalidQueryRequest;
        try stage.put(self.arena, "where", filter);
        // Elasticsearch semantics: aggregations count what the post filter
        // removes. Ordinary aggregations already run before evaluation.
        try stage.put(self.arena, "aggregation_scope", .{ .string = "evaluated" });
    }

    fn lowerOrderBy(self: *Lowering) Error!void {
        const order_ptr = self.root.getPtr("order_by") orelse return;
        if (order_ptr.* != .array) return;
        var has_computed = false;
        for (order_ptr.array.items) |item| {
            if (computedPath(item) != null) has_computed = true;
        }
        if (!has_computed) return;
        const stage = try self.evaluateStage();
        if (stage.get("order_by") != null) return error.InvalidQueryRequest;
        var evaluated = Array.init(self.arena);
        for (order_ptr.array.items) |item| {
            if (item != .object) return error.InvalidQueryRequest;
            // Field orders cannot interleave with computed orders: the
            // evaluation stage sorts accepted rows on its own keys.
            const path = computedPath(item) orelse return error.UnsupportedQueryRequest;
            var order = ObjectMap.empty;
            var expression = ObjectMap.empty;
            try expression.put(self.arena, "ref", .{ .string = path });
            try order.put(self.arena, "expression", .{ .object = expression });
            if (item.object.get("desc")) |desc| try order.put(self.arena, "descending", desc);
            try evaluated.append(.{ .object = order });
        }
        try stage.put(self.arena, "order_by", .{ .array = evaluated });
        _ = self.root.orderedRemove("order_by");
        self.changed = true;
    }

    /// `aggregations.<name>.from` names the relation an aggregation reads.
    /// `$matches` (every matching document) is the default for field
    /// aggregations and `$candidates` (the evaluated window, before
    /// `post_filter`) the only relation computed values exist in. Field
    /// aggregations over any other relation leave `aggregations` here.
    fn takeAggregationSources(self: *Lowering) Error!void {
        const aggs_ptr = self.root.getPtr("aggregations") orelse return;
        if (aggs_ptr.* != .object) return;
        var moved = std.ArrayListUnmanaged([]const u8).empty;
        var it = aggs_ptr.object.iterator();
        while (it.next()) |entry| {
            if (entry.value_ptr.* != .object) continue;
            if (computedPath(entry.value_ptr.*) != null and entry.value_ptr.object.contains("scope")) return error.UnsupportedQueryRequest;
            const from = entry.value_ptr.object.get("from") orelse continue;
            if (from != .string or !std.mem.startsWith(u8, from.string, "$")) return error.InvalidQueryRequest;
            _ = entry.value_ptr.object.orderedRemove("from");
            self.changed = true;
            if (computedPath(entry.value_ptr.*) != null) {
                // Computed values exist for the evaluated candidates; the page
                // is a subset of them.
                if (std.mem.eql(u8, from.string, "$hits")) {
                    try entry.value_ptr.object.put(self.arena, "scope", .{ .string = "hits" });
                } else if (!std.mem.eql(u8, from.string, "$candidates")) return error.UnsupportedQueryRequest;
                continue;
            }
            if (std.mem.eql(u8, from.string, "$matches")) continue;
            var relation = ObjectMap.empty;
            try relation.put(self.arena, "from", from);
            try relation.put(self.arena, "aggregation", entry.value_ptr.*);
            try self.relation_aggs.put(self.arena, entry.key_ptr.*, .{ .object = relation });
            try moved.append(self.arena, entry.key_ptr.*);
        }
        for (moved.items) |name| _ = aggs_ptr.object.orderedRemove(name);
        if (aggs_ptr.object.count() == 0) _ = self.root.orderedRemove("aggregations");
    }

    /// Resolves each relation to the coordinator's result set name.
    fn lowerRelationAggregations(self: *Lowering) Error!void {
        if (self.relation_aggs.count() == 0) return;
        for (self.relation_aggs.values()) |*relation| {
            const from_ptr = relation.object.getPtr("from").?;
            const ref = from_ptr.string;
            const resolved: []const u8 = if (std.mem.eql(u8, ref, "$candidates"))
                "$candidates"
            else if (std.mem.startsWith(u8, ref, "$graph.")) blk: {
                const name = ref["$graph.".len..];
                const graph = self.root.get("graph_queries") orelse return error.InvalidQueryRequest;
                if (graph != .object or graph.object.get(name) == null) return error.InvalidQueryRequest;
                break :blk try std.fmt.allocPrint(self.arena, "$graph_results.{s}", .{name});
            } else (try self.resultSetFor(ref)) orelse return error.InvalidQueryRequest;
            from_ptr.* = .{ .string = resolved };
        }
        try self.put(relation_aggregations_field, .{ .object = self.relation_aggs });
    }

    fn lowerExpressionAggregations(self: *Lowering) Error!void {
        const aggs_ptr = self.root.getPtr("aggregations") orelse return;
        if (aggs_ptr.* != .object) return;
        var expression_aggs = ObjectMap.empty;
        var it = aggs_ptr.object.iterator();
        while (it.next()) |entry| {
            const path = computedPath(entry.value_ptr.*) orelse continue;
            const scope = entry.value_ptr.object.get("scope");
            if (entry.value_ptr.object.count() != @as(usize, if (scope != null) 3 else 2)) return error.UnsupportedQueryRequest;
            const kind = entry.value_ptr.object.get("type") orelse return error.InvalidQueryRequest;
            var spec = ObjectMap.empty;
            try spec.put(self.arena, "type", kind);
            if (scope) |value| try spec.put(self.arena, "scope", value);
            var expression = ObjectMap.empty;
            try expression.put(self.arena, "ref", .{ .string = path });
            try spec.put(self.arena, "expression", .{ .object = expression });
            try expression_aggs.put(self.arena, entry.key_ptr.*, .{ .object = spec });
        }
        if (expression_aggs.count() == 0) return;
        const stage = try self.evaluateStage();
        if (stage.get("aggregations") != null) return error.InvalidQueryRequest;
        for (expression_aggs.keys()) |name| _ = aggs_ptr.object.orderedRemove(name);
        if (aggs_ptr.object.count() > 0) {
            // Field aggregations cover the whole match set and expression
            // aggregations the evaluated window; one response cannot carry
            // both scopes under the existing `aggregations` member.
            return error.UnsupportedQueryRequest;
        }
        _ = self.root.orderedRemove("aggregations");
        try stage.put(self.arena, "aggregations", .{ .object = expression_aggs });
        self.changed = true;
    }

    fn finishEvaluate(self: *Lowering) Error!void {
        const stage = self.evaluate orelse return;
        if (stage.get("compute") == null and stage.get("projection") == null) return error.InvalidQueryRequest;
        try self.put("evaluate", .{ .object = stage });
    }

    // -- retrievers ----------------------------------------------------------

    /// `"text": "..."` and `"vector": [...]` are one-line retrievers named
    /// `text` (a match over every text field, `_all`) and `vector` (the
    /// table's only eligible embedding index, bound from the catalog).
    /// Together they fuse like any two retrievers. Anything more specific -
    /// a field, an index, `k`, a filter - uses the `retrievers` form.
    fn lowerShorthand(self: *Lowering) Error!void {
        const text = self.take("text");
        const vector = self.take("vector");
        if (text == null and vector == null) return;
        if (self.has("retrievers")) return error.InvalidQueryRequest;
        var retrievers = ObjectMap.empty;
        if (text) |value| {
            if (value != .string or value.string.len == 0) return error.InvalidQueryRequest;
            var match = ObjectMap.empty;
            try match.put(self.arena, "field", .{ .string = "_all" });
            try match.put(self.arena, "text", value);
            var query = ObjectMap.empty;
            try query.put(self.arena, "match", .{ .object = match });
            var config = ObjectMap.empty;
            try config.put(self.arena, "query", .{ .object = query });
            var spec = ObjectMap.empty;
            try spec.put(self.arena, "text", .{ .object = config });
            try retrievers.put(self.arena, "text", .{ .object = spec });
        }
        if (vector) |value| {
            if (value != .array or value.array.items.len == 0) return error.InvalidQueryRequest;
            var config = ObjectMap.empty;
            try config.put(self.arena, "index", .{ .string = @import("index_selection.zig").auto_index });
            try config.put(self.arena, "vector", value);
            var spec = ObjectMap.empty;
            try spec.put(self.arena, "semantic", .{ .object = config });
            try retrievers.put(self.arena, "vector", .{ .object = spec });
        }
        try self.put("retrievers", .{ .object = retrievers });
    }

    fn lowerRetrievers(self: *Lowering) Error!void {
        const retrievers = self.take("retrievers") orelse return;
        try self.rejectLegacy(&.{
            "full_text_search",      "full_text_index",    "semantic_search", "embeddings",
            "indexes",               "embedding_template", "search_effort",   "distance_under",
            "index_distance_bounds", "distance_over",      "graph_metric",
        });
        if (retrievers != .object or retrievers.object.count() == 0) return error.InvalidQueryRequest;

        var text_lists = Array.init(self.arena);
        var indexes = Array.init(self.arena);
        var embeddings = ObjectMap.empty;
        var limits = ObjectMap.empty;
        var bounds = ObjectMap.empty;
        var semantic_text: ?Value = null;
        var shared: SharedSemantic = .{};
        var semantic_count: usize = 0;
        var traversals = ObjectMap.empty;

        var it = retrievers.object.iterator();
        while (it.next()) |entry| {
            const name = entry.key_ptr.*;
            if (name.len == 0 or std.mem.indexOfScalar(u8, name, '.') != null) return error.InvalidQueryRequest;
            const spec = entry.value_ptr.*;
            if (spec != .object) return error.InvalidQueryRequest;
            const kind_name, const config = try retrieverKind(spec.object);
            if (config != .object) return error.InvalidQueryRequest;
            const filter = spec.object.get("filter");
            if (std.mem.eql(u8, kind_name, "text")) {
                var list = ObjectMap.empty;
                const query = config.object.get("query") orelse return error.InvalidQueryRequest;
                try list.put(self.arena, "name", .{ .string = name });
                try list.put(self.arena, "query", query);
                if (config.object.get("index")) |index| {
                    if (index != .string) return error.InvalidQueryRequest;
                    try list.put(self.arena, "index", index);
                }
                for (config.object.keys()) |key| {
                    if (!std.mem.eql(u8, key, "query") and !std.mem.eql(u8, key, "index")) return error.InvalidQueryRequest;
                }
                try text_lists.append(.{ .object = list });
                try self.retrievers.append(self.arena, .{ .name = name, .kind = .text, .list_name = name, .result_set = null, .filter = filter });
            } else if (std.mem.eql(u8, kind_name, "semantic")) {
                // Without an index, the catalog binds the only eligible one
                // (`index_selection.zig`) before the request is parsed.
                const index = config.object.get("index") orelse Value{ .string = @import("index_selection.zig").auto_index };
                if (index != .string or index.string.len == 0) return error.InvalidQueryRequest;
                for (indexes.items) |seen| if (std.mem.eql(u8, seen.string, index.string)) return error.InvalidQueryRequest;
                try indexes.append(index);
                const text = config.object.get("text");
                const vector = config.object.get("vector");
                if ((text == null) == (vector == null)) return error.InvalidQueryRequest;
                if (text) |value| {
                    if (value != .string) return error.InvalidQueryRequest;
                    // One query text is embedded once per selected index.
                    if (semantic_text) |previous| {
                        if (!std.mem.eql(u8, previous.string, value.string)) return error.UnsupportedQueryRequest;
                    } else semantic_text = value;
                }
                if (vector) |value| try embeddings.put(self.arena, index.string, value);
                if (config.object.get("k")) |k| try limits.put(self.arena, index.string, k);
                var endpoints = ObjectMap.empty;
                for ([_][]const u8{ "min_distance", "max_distance" }) |key| {
                    if (config.object.get(key)) |value| try endpoints.put(self.arena, key, value);
                }
                if (endpoints.count() > 0) try bounds.put(self.arena, index.string, .{ .object = endpoints });
                try shared.merge(config.object);
                for (config.object.keys()) |key| {
                    if (!isSemanticKey(key)) return error.InvalidQueryRequest;
                }
                semantic_count += 1;
                try self.retrievers.append(self.arena, .{ .name = name, .kind = .semantic, .list_name = index.string, .result_set = null, .filter = filter });
            } else if (std.mem.eql(u8, kind_name, "graph_metric")) {
                if (filter != null) return error.UnsupportedQueryRequest;
                if (self.has("graph_metric")) return error.UnsupportedQueryRequest;
                try self.put("graph_metric", config);
                try self.retrievers.append(self.arena, .{ .name = name, .kind = .graph_metric, .list_name = name, .result_set = null });
            } else if (std.mem.eql(u8, kind_name, "traverse")) {
                if (filter != null) return error.UnsupportedQueryRequest;
                try traversals.put(self.arena, name, config);
                try self.retrievers.append(self.arena, .{ .name = name, .kind = .traverse, .list_name = name, .result_set = null });
            } else return error.InvalidQueryRequest;
        }

        // Result sets graph operations can start from.
        for (self.retrievers.items) |*retriever| switch (retriever.kind) {
            .text => retriever.result_set = if (text_lists.items.len == 1)
                "$full_text_results"
            else
                try std.fmt.allocPrint(self.arena, "$full_text_results.{s}", .{retriever.name}),
            .semantic => retriever.result_set = if (semantic_count == 1)
                "$embeddings_results"
            else
                try std.fmt.allocPrint(self.arena, "$aknn_results.{s}", .{retriever.list_name}),
            .graph_metric => {},
            .traverse => retriever.result_set = try std.fmt.allocPrint(self.arena, "$retriever_results.{s}", .{retriever.name}),
        };
        if (traversals.count() > 0) try self.lowerTraversals(traversals);

        if (text_lists.items.len == 1 and text_lists.items[0].object.get("index") == null) {
            // One text list keeps the public full-text path and its result name.
            try self.put("full_text_search", text_lists.items[0].object.get("query").?);
            self.retrievers.items[self.indexOfKind(.text).?].list_name = "full_text";
        } else if (text_lists.items.len == 1) {
            try self.put("full_text_search", text_lists.items[0].object.get("query").?);
            try self.put("full_text_index", text_lists.items[0].object.get("index").?);
            self.retrievers.items[self.indexOfKind(.text).?].list_name = "full_text";
        } else if (text_lists.items.len > 1) {
            try self.put(full_text_queries_field, .{ .array = text_lists });
        }
        // Fusion weights are lowered before catalog aliases are bound.
        // A collision here would lose a weight even if alias resolution
        // later gave the vector a distinct physical name.
        if (bounds.count() > 0) {
            for (self.retrievers.items) |retriever| {
                if (retriever.kind != .text and retriever.kind != .traverse) continue;
                if (bounds.contains(retriever.list_name)) return error.InvalidQueryRequest;
            }
        }
        if (indexes.items.len > 0) try self.put("indexes", .{ .array = indexes });
        if (semantic_text) |text| try self.put("semantic_search", text);
        if (embeddings.count() > 0) try self.put("embeddings", .{ .object = embeddings });
        try self.lowerListFilters(text_lists.items.len);
        if (limits.count() > 0) try self.put("_embedding_limits", .{ .object = limits });
        if (bounds.count() > 0) try self.put("index_distance_bounds", .{ .object = bounds });
        try shared.apply(self);

        // Retrievers rank; `query` only decides membership.
        if (self.root.get("query")) |query| if (query != .null) {
            var filter_list = Array.init(self.arena);
            try filter_list.append(query);
            var bool_body = ObjectMap.empty;
            try bool_body.put(self.arena, "filter", .{ .array = filter_list });
            var wrapped = ObjectMap.empty;
            try wrapped.put(self.arena, "bool", .{ .object = bool_body });
            try self.root.put(self.arena, "query", .{ .object = wrapped });
        };
    }

    /// A traversal starts from another retriever's list and ranks the nodes it
    /// reaches; the executor runs it before fusion.
    fn lowerTraversals(self: *Lowering, traversals: ObjectMap) Error!void {
        var lowered = ObjectMap.empty;
        // The executor runs traversals in wire order, so one that starts from
        // another follows it. Emit in dependency order; a cycle never settles.
        var emitted = std.StringArrayHashMapUnmanaged(void).empty;
        while (emitted.count() < traversals.count()) {
            const before = emitted.count();
            var it = traversals.iterator();
            while (it.next()) |entry| {
                if (emitted.contains(entry.key_ptr.*)) continue;
                const source_name = traversalSource(entry.value_ptr.*) orelse return error.InvalidQueryRequest;
                if (traversals.contains(source_name) and !emitted.contains(source_name)) continue;
                try self.lowerTraversal(&lowered, entry.key_ptr.*, entry.value_ptr.*);
                try emitted.put(self.arena, entry.key_ptr.*, {});
            }
            if (emitted.count() == before) return error.InvalidQueryRequest;
        }
        try self.put(graph_retrievers_field, .{ .object = lowered });
    }

    fn traversalSource(config: Value) ?[]const u8 {
        const start = config.object.get("start") orelse return null;
        if (start != .object) return null;
        const ref = start.object.get("result_ref") orelse return null;
        if (ref != .string or !std.mem.startsWith(u8, ref.string, "$retrievers.")) return null;
        return ref.string["$retrievers.".len..];
    }

    fn lowerTraversal(self: *Lowering, lowered: *ObjectMap, name: []const u8, config: Value) Error!void {
        const index = config.object.get("index") orelse return error.InvalidQueryRequest;
        const start = config.object.get("start") orelse return error.InvalidQueryRequest;
        if (start != .object) return error.InvalidQueryRequest;
        const ref = start.object.get("result_ref") orelse return error.InvalidQueryRequest;
        if (ref != .string or !std.mem.startsWith(u8, ref.string, "$retrievers.")) return error.InvalidQueryRequest;
        const source = self.findRetriever(ref.string["$retrievers.".len..]) orelse return error.InvalidQueryRequest;
        const start_set = source.result_set orelse return error.UnsupportedQueryRequest;
        var traverse = ObjectMap.empty;
        var config_it = config.object.iterator();
        while (config_it.next()) |field| {
            if (std.mem.eql(u8, field.key_ptr.*, "index")) continue;
            // `score` ranks the list; the traversal itself never sees it.
            if (std.mem.eql(u8, field.key_ptr.*, "score")) continue;
            if (std.mem.eql(u8, field.key_ptr.*, "start")) {
                var selector = ObjectMap.empty;
                var start_it = start.object.iterator();
                while (start_it.next()) |member| try selector.put(self.arena, member.key_ptr.*, member.value_ptr.*);
                try selector.put(self.arena, "result_ref", .{ .string = start_set });
                try traverse.put(self.arena, "start", .{ .object = selector });
            } else try traverse.put(self.arena, field.key_ptr.*, field.value_ptr.*);
        }
        var spec = ObjectMap.empty;
        try spec.put(self.arena, "index", index);
        try spec.put(self.arena, "traverse", .{ .object = traverse });
        try spec.put(self.arena, "start_set", .{ .string = start_set });
        if (config.object.get("score")) |score| try spec.put(self.arena, "score", score);
        try lowered.put(self.arena, name, .{ .object = spec });
    }

    /// A retriever's own filter applies to its list only. With one retriever
    /// that is the whole request, so it joins the shared filter.
    fn lowerListFilters(self: *Lowering, text_count: usize) Error!void {
        var filters = ObjectMap.empty;
        for (self.retrievers.items) |retriever| {
            const filter = retriever.filter orelse continue;
            const list: []const u8 = switch (retriever.kind) {
                .text => if (text_count == 1) "$full_text_results" else retriever.name,
                .semantic => retriever.list_name,
                .graph_metric, .traverse => return error.UnsupportedQueryRequest,
            };
            // Two retrievers can have distinct public names and still
            // lower to the same list key. Never silently replace a filter.
            for (self.retrievers.items) |other| {
                if (other.kind == retriever.kind) continue;
                const other_list = switch (other.kind) {
                    .text => if (text_count == 1) "$full_text_results" else other.name,
                    .semantic => other.list_name,
                    else => continue,
                };
                if (std.mem.eql(u8, list, other_list)) return error.InvalidQueryRequest;
            }
            try filters.put(self.arena, list, filter);
        }
        if (filters.count() == 0) return;
        if (self.retrievers.items.len == 1) {
            const filter = filters.values()[0];
            if (self.root.get("filter_query")) |existing| if (existing != .null) {
                var both = Array.init(self.arena);
                try both.append(existing);
                try both.append(filter);
                var bool_body = ObjectMap.empty;
                try bool_body.put(self.arena, "filter", .{ .array = both });
                var wrapped = ObjectMap.empty;
                try wrapped.put(self.arena, "bool", .{ .object = bool_body });
                try self.root.put(self.arena, "filter_query", .{ .object = wrapped });
                return;
            };
            try self.root.put(self.arena, "filter_query", filter);
            return;
        }
        try self.put(list_filters_field, .{ .object = filters });
    }

    fn indexOfKind(self: *Lowering, kind: RetrieverKind) ?usize {
        for (self.retrievers.items, 0..) |retriever, i| if (retriever.kind == kind) return i;
        return null;
    }

    fn findRetriever(self: *Lowering, name: []const u8) ?RetrieverName {
        for (self.retrievers.items) |retriever| if (std.mem.eql(u8, retriever.name, name)) return retriever;
        return null;
    }

    // -- fusion ----------------------------------------------------------------

    fn lowerFusion(self: *Lowering) Error!void {
        const fusion = self.take("fusion") orelse return;
        try self.rejectLegacy(&.{"merge_config"});
        if (fusion != .object) return error.InvalidQueryRequest;
        var merge = ObjectMap.empty;
        // Across-source fusion belongs to a composed `source` request, which
        // reads it after lowering; each source fuses its own lists below.
        var sources: ?Value = null;
        var it = fusion.object.iterator();
        while (it.next()) |entry| {
            const key = entry.key_ptr.*;
            const value = entry.value_ptr.*;
            if (std.mem.eql(u8, key, "sources")) {
                if (!self.has("source")) return error.InvalidQueryRequest;
                sources = value;
            } else if (std.mem.eql(u8, key, "method")) {
                try merge.put(self.arena, "strategy", value);
            } else if (std.mem.eql(u8, key, "k")) {
                try merge.put(self.arena, "rank_constant", value);
            } else if (std.mem.eql(u8, key, "window_size")) {
                try merge.put(self.arena, "window_size", value);
            } else if (std.mem.eql(u8, key, "weights")) {
                if (value != .object) return error.InvalidQueryRequest;
                var weights = ObjectMap.empty;
                var weight_it = value.object.iterator();
                while (weight_it.next()) |weight| {
                    const list_name = if (self.retrievers.items.len == 0)
                        weight.key_ptr.*
                    else if (self.findRetriever(weight.key_ptr.*)) |retriever|
                        retriever.list_name
                    else
                        return error.InvalidQueryRequest;
                    try weights.put(self.arena, list_name, weight.value_ptr.*);
                }
                try merge.put(self.arena, "weights", .{ .object = weights });
            } else return error.InvalidQueryRequest;
        }
        if (sources) |value| {
            var kept = ObjectMap.empty;
            try kept.put(self.arena, "sources", value);
            try self.put("fusion", .{ .object = kept });
        }
        if (merge.count() > 0 or sources == null) try self.put("merge_config", .{ .object = merge });
    }

    // -- graph -----------------------------------------------------------------

    fn lowerGraph(self: *Lowering) Error!void {
        if (self.take("graph")) |graph| {
            try self.rejectLegacy(&.{"graph_queries"});
            try self.put("graph_queries", graph);
        }
        const queries = self.root.getPtr("graph_queries") orelse return;
        if (queries.* != .object) return;
        for (queries.object.values()) |*operation| {
            if (operation.* != .object) continue;
            const traverse = operation.object.getPtr("traverse") orelse continue;
            if (traverse.* != .object) continue;
            const start = traverse.object.getPtr("start") orelse continue;
            if (start.* != .object) continue;
            const ref = start.object.getPtr("result_ref") orelse continue;
            if (ref.* != .string) continue;
            if (try self.resultSetFor(ref.string)) |renamed| {
                ref.* = .{ .string = renamed };
                self.changed = true;
            }
        }
    }

    fn resultSetFor(self: *Lowering, ref: []const u8) Error!?[]const u8 {
        if (std.mem.eql(u8, ref, "$hits")) return "$query_results";
        if (std.mem.eql(u8, ref, "$fused")) return "$fused_results";
        if (std.mem.startsWith(u8, ref, "$graph.")) {
            const name = ref["$graph.".len..];
            if (name.len == 0) return error.InvalidQueryRequest;
            return try std.fmt.allocPrint(self.arena, "$graph_results.{s}", .{name});
        }
        if (std.mem.startsWith(u8, ref, "$retrievers.")) {
            const retriever = self.findRetriever(ref["$retrievers.".len..]) orelse return error.InvalidQueryRequest;
            return retriever.result_set orelse error.UnsupportedQueryRequest;
        }
        return null;
    }

    // -- hierarchy -------------------------------------------------------------

    fn lowerHierarchy(self: *Lowering) Error!void {
        if (self.root.getPtr("hierarchy")) |hierarchy| if (hierarchy.* == .object) {
            if (hierarchy.object.getPtr("group_by")) |group_by| if (group_by.* == .object) {
                if (group_by.object.get("field")) |field| {
                    if (group_by.object.get("level") != null or field != .string) return error.InvalidQueryRequest;
                    const level: []const u8 = if (std.mem.eql(u8, field.string, "_hierarchy.source"))
                        "source"
                    else if (std.mem.eql(u8, field.string, "_hierarchy.unit"))
                        "unit"
                    else
                        return error.UnsupportedQueryRequest;
                    _ = group_by.object.orderedRemove("field");
                    try group_by.object.put(self.arena, "level", .{ .string = level });
                    self.changed = true;
                }
            };
        };
        try self.lowerHierarchyRead();
    }

    /// `_hierarchy.parent` predicates ordered by `_hierarchy.position` read a
    /// document's units or an artifact's members in order.
    fn lowerHierarchyRead(self: *Lowering) Error!void {
        const order = self.root.get("order_by") orelse return;
        if (order != .array or order.array.items.len != 1) return;
        const first = order.array.items[0];
        if (first != .object) return;
        const field = first.object.get("field") orelse return;
        if (field != .string or !std.mem.eql(u8, field.string, "_hierarchy.position")) return;
        const query = self.root.get("query") orelse return;
        if (first.object.get("desc")) |desc| if (desc != .bool or desc.bool) return error.UnsupportedQueryRequest;

        var leaves = Array.init(self.arena);
        if (query == .object and query.object.count() == 1 and query.object.get("bool") != null) {
            const bool_body = query.object.get("bool").?;
            if (bool_body != .object) return error.InvalidQueryRequest;
            for (bool_body.object.keys(), bool_body.object.values()) |key, children| {
                if (!std.mem.eql(u8, key, "filter") and !std.mem.eql(u8, key, "must")) return error.UnsupportedQueryRequest;
                if (children == .array) try leaves.appendSlice(children.array.items) else try leaves.append(children);
            }
        } else try leaves.append(query);

        var parents = Array.init(self.arena);
        var level: ?[]const u8 = null;
        var artifact: ?Value = null;
        var admission = Array.init(self.arena);
        for (leaves.items) |leaf| {
            const column = hierarchyColumn(leaf) orelse {
                try admission.append(leaf);
                continue;
            };
            if (std.mem.eql(u8, column.name, "parent")) {
                if (parents.items.len > 0) return error.UnsupportedQueryRequest;
                switch (column.value) {
                    .string => try parents.append(column.value),
                    .array => |values| {
                        if (values.items.len == 0) return error.InvalidQueryRequest;
                        try parents.appendSlice(values.items);
                    },
                    else => return error.InvalidQueryRequest,
                }
            } else if (std.mem.eql(u8, column.name, "level")) {
                if (column.value != .string) return error.InvalidQueryRequest;
                if (level) |previous| if (!std.mem.eql(u8, previous, column.value.string)) return error.UnsupportedQueryRequest;
                level = column.value.string;
            } else if (std.mem.eql(u8, column.name, "artifact")) {
                if (column.value != .string) return error.InvalidQueryRequest;
                if (artifact) |previous| if (!std.mem.eql(u8, previous.string, column.value.string)) return error.UnsupportedQueryRequest;
                artifact = column.value;
            } else return error.UnsupportedQueryRequest;
        }
        // Ordering by position without hierarchy predicates is not a read.
        if (parents.items.len == 0 and level == null and artifact == null) return;
        if (parents.items.len == 0) return error.InvalidQueryRequest;
        for (parents.items) |parent| if (parent != .string) return error.InvalidQueryRequest;
        if (self.retrievers.items.len > 0 or self.has("full_text_search") or self.has("semantic_search")) return error.InvalidQueryRequest;

        if (artifact != null and level != null and !std.mem.eql(u8, level.?, "member")) return error.UnsupportedQueryRequest;
        const member = artifact != null or (level != null and std.mem.eql(u8, level.?, "member"));
        if (!member and level != null and !std.mem.eql(u8, level.?, "unit")) return error.UnsupportedQueryRequest;
        var parent = ObjectMap.empty;
        try parent.put(self.arena, "level", .{ .string = "source" });
        var children = ObjectMap.empty;
        if (member) {
            const name = artifact orelse return error.InvalidQueryRequest;
            try parent.put(self.arena, "ids", .{ .array = parents });
            try children.put(self.arena, "level", .{ .string = "member" });
            try children.put(self.arena, "artifact", name);
            if (admission.items.len > 0) {
                var bool_body = ObjectMap.empty;
                try bool_body.put(self.arena, "filter", .{ .array = admission });
                var wrapped = ObjectMap.empty;
                try wrapped.put(self.arena, "bool", .{ .object = bool_body });
                try self.put("filter_query", .{ .object = wrapped });
            }
        } else {
            if (parents.items.len != 1 or admission.items.len > 0) return error.UnsupportedQueryRequest;
            try parent.put(self.arena, "id", parents.items[0]);
            try children.put(self.arena, "level", .{ .string = "unit" });
        }
        try children.put(self.arena, "parent", .{ .object = parent });

        const hierarchy_ptr = self.root.getPtr("hierarchy");
        if (hierarchy_ptr) |hierarchy| {
            if (hierarchy.* != .object or hierarchy.object.count() > 0) return error.InvalidQueryRequest;
        }
        var hierarchy = ObjectMap.empty;
        try hierarchy.put(self.arena, "children", .{ .object = children });
        _ = self.root.orderedRemove("query");
        try self.root.put(self.arena, "hierarchy", .{ .object = hierarchy });
        self.changed = true;
    }
};

/// The key prefix a `{"prefix":{"field":"_id","value":...}}` leaf names.
fn idPrefix(leaf: Value) ?Value {
    if (leaf != .object or leaf.object.count() != 1) return null;
    const body = leaf.object.get("prefix") orelse return null;
    if (body != .object) return null;
    const field = body.object.get("field") orelse body.object.get("path") orelse return null;
    if (field != .string or !(std.mem.eql(u8, field.string, "_id") or std.mem.eql(u8, field.string, "/_id"))) return null;
    const value = body.object.get("value") orelse return null;
    return if (value == .string) value else null;
}

/// The path under `_computed` that an order or aggregation `field` names.
fn computedPath(item: Value) ?[]const u8 {
    if (item != .object) return null;
    const field = item.object.get("field") orelse return null;
    if (field != .string or !std.mem.startsWith(u8, field.string, "_computed.")) return null;
    const path = field.string["_computed.".len..];
    return if (path.len == 0) null else path;
}

const HierarchyColumn = struct { name: []const u8, value: Value };

fn hierarchyColumn(leaf: Value) ?HierarchyColumn {
    if (leaf != .object or leaf.object.count() != 1) return null;
    const kind = leaf.object.keys()[0];
    const body = leaf.object.values()[0];
    if (body != .object) return null;
    const field = body.object.get("field") orelse return null;
    if (field != .string or !std.mem.startsWith(u8, field.string, "_hierarchy.")) return null;
    const name = field.string["_hierarchy.".len..];
    if (std.mem.eql(u8, kind, "term")) return .{ .name = name, .value = body.object.get("value") orelse return null };
    if (std.mem.eql(u8, kind, "terms")) return .{ .name = name, .value = body.object.get("values") orelse return null };
    return null;
}

fn retrieverKind(spec: ObjectMap) Error!struct { []const u8, Value } {
    var kind: ?[]const u8 = null;
    var config: Value = .null;
    var it = spec.iterator();
    while (it.next()) |entry| {
        if (std.mem.eql(u8, entry.key_ptr.*, "filter")) continue;
        if (kind != null) return error.InvalidQueryRequest;
        kind = entry.key_ptr.*;
        config = entry.value_ptr.*;
    }
    return .{ kind orelse return error.InvalidQueryRequest, config };
}

fn isSemanticKey(key: []const u8) bool {
    inline for (.{ "index", "text", "vector", "k", "template", "effort", "max_distance", "min_distance" }) |known| {
        if (std.mem.eql(u8, key, known)) return true;
    }
    return false;
}

fn isInferenceExpression(value: Value, depth: usize) Error!bool {
    if (depth > 128) return error.InvalidQueryRequest;
    switch (value) {
        .object => |object| {
            if (object.contains("literal")) return false;
            if (object.get("call")) |call| if (call == .string and std.mem.startsWith(u8, call.string, "ai_")) return true;
            for (object.values()) |child| if (try isInferenceExpression(child, depth + 1)) return true;
            return false;
        },
        .array => |array| {
            for (array.items) |item| if (try isInferenceExpression(item, depth + 1)) return true;
            return false;
        },
        else => return false,
    }
}

/// Semantic options the executor applies to every selected index at once.
const SharedSemantic = struct {
    template: ?Value = null,
    effort: ?Value = null,

    fn merge(self: *SharedSemantic, config: ObjectMap) Error!void {
        inline for (.{ .{ "template", "template" }, .{ "effort", "effort" } }) |pair| {
            if (config.get(pair[0])) |value| {
                if (@field(self, pair[1])) |previous| {
                    if (!jsonEqual(previous, value)) return error.UnsupportedQueryRequest;
                } else @field(self, pair[1]) = value;
            }
        }
    }

    fn apply(self: SharedSemantic, lowering: *Lowering) Error!void {
        if (self.template) |value| try lowering.put("embedding_template", value);
        if (self.effort) |value| try lowering.put("search_effort", value);
    }
};

fn jsonEqual(a: Value, b: Value) bool {
    return switch (a) {
        .null => b == .null,
        .bool => |x| b == .bool and b.bool == x,
        .integer => |x| switch (b) {
            .integer => |y| x == y,
            .float => |y| @as(f64, @floatFromInt(x)) == y,
            else => false,
        },
        .float => |x| switch (b) {
            .float => |y| x == y,
            .integer => |y| x == @as(f64, @floatFromInt(y)),
            else => false,
        },
        .number_string => |x| b == .number_string and std.mem.eql(u8, x, b.number_string),
        .string => |x| b == .string and std.mem.eql(u8, x, b.string),
        .array => |x| blk: {
            if (b != .array or b.array.items.len != x.items.len) break :blk false;
            for (x.items, b.array.items) |l, r| if (!jsonEqual(l, r)) break :blk false;
            break :blk true;
        },
        .object => |x| blk: {
            if (b != .object or b.object.count() != x.count()) break :blk false;
            var it = x.iterator();
            while (it.next()) |entry| {
                const other = b.object.get(entry.key_ptr.*) orelse break :blk false;
                if (!jsonEqual(entry.value_ptr.*, other)) break :blk false;
            }
            break :blk true;
        },
    };
}

test {
    _ = @import("traverse_score.zig");
    _ = @import("index_selection.zig");
}

fn expectLowered(input: []const u8, expected: []const u8) !void {
    const alloc = std.testing.allocator;
    const lowered = (try lowerAlloc(alloc, input)) orelse return error.TestExpectedLowering;
    defer alloc.free(lowered);
    const actual = try std.json.parseFromSlice(Value, alloc, lowered, .{});
    defer actual.deinit();
    const wanted = try std.json.parseFromSlice(Value, alloc, expected, .{});
    defer wanted.deinit();
    if (!jsonEqual(actual.value, wanted.value)) {
        std.debug.print("lowered: {s}\nexpected: {s}\n", .{ lowered, expected });
        return error.TestUnexpectedResult;
    }
}

test "api query contract shape leaves legacy requests untouched" {
    const alloc = std.testing.allocator;
    try std.testing.expect((try lowerAlloc(alloc, "{\"full_text_search\":{\"match_all\":{}},\"limit\":3}")) == null);
    try std.testing.expect((try lowerAlloc(alloc, "{\"query\":{\"term\":{\"field\":\"status\",\"value\":\"x\"}}}")) == null);
    try std.testing.expect((try lowerAlloc(alloc, "not json")) == null);
}

test "api query contract stage lowering preserves numeric literals exactly" {
    const a = std.testing.allocator;
    const lowered = (try lowerAlloc(a,
        \\{"execution":{"profile":true},"query":{"range":{"amount":{"gte":9007199254740993.1250}}}}
    )).?;
    defer a.free(lowered);
    try std.testing.expect(std.mem.indexOf(u8, lowered, "9007199254740993.1250") != null);
}

test "api query contract shape preserves graph literals and nested execution settings" {
    try expectLowered(
        \\{"graph":{"g":{"match":{"nodes":{"n":{"filter":{"term":{"result_ref":"$hits"}}}}}}},"execution":{"timeout_ms":5,"profile":true,"value_verification":{}}}
    ,
        \\{"graph_queries":{"g":{"match":{"nodes":{"n":{"filter":{"term":{"result_ref":"$hits"}}}}}}},"timeout_ms":5,"profile":true,"execution":{"value_verification":{}}}
    );
}

test "api query contract shape lowers retrievers and fusion" {
    try expectLowered(
        \\{"query":{"term":{"field":"status","value":"published"}},
        \\ "retrievers":{
        \\   "text":{"text":{"query":{"match":{"field":"body","text":"raft"}}}},
        \\   "vec":{"semantic":{"index":"body_embedding","text":"raft","k":50,"effort":0.8}}},
        \\ "fusion":{"method":"rrf","k":60,"weights":{"text":2,"vec":1}},
        \\ "limit":10}
    ,
        \\{"query":{"bool":{"filter":[{"term":{"field":"status","value":"published"}}]}},
        \\ "limit":10,
        \\ "full_text_search":{"match":{"field":"body","text":"raft"}},
        \\ "indexes":["body_embedding"],
        \\ "semantic_search":"raft",
        \\ "_embedding_limits":{"body_embedding":50},
        \\ "search_effort":0.8,
        \\ "merge_config":{"strategy":"rrf","rank_constant":60,"weights":{"full_text":2,"body_embedding":1}}}
    );
}

test "api query contract shape lowers several text retrievers to named lists" {
    try expectLowered(
        \\{"retrievers":{
        \\   "title":{"text":{"query":{"match":{"field":"title","text":"raft"}},"index":"titles"}},
        \\   "body":{"text":{"query":{"match":{"field":"body","text":"raft"}}},"filter":{"term":{"field":"lang","value":"en"}}}},
        \\ "fusion":{"weights":{"title":2,"body":1}}}
    ,
        \\{"_full_text_queries":[
        \\   {"name":"title","query":{"match":{"field":"title","text":"raft"}},"index":"titles"},
        \\   {"name":"body","query":{"match":{"field":"body","text":"raft"}}}],
        \\ "_list_filters":{"body":{"term":{"field":"lang","value":"en"}}},
        \\ "merge_config":{"weights":{"title":2,"body":1}}}
    );
}

test "api query contract shape lowers rerank stages, computed values and graph references" {
    try expectLowered(
        \\{"retrievers":{"text":{"text":{"query":{"match":{"field":"body","text":"raft"}}}}},
        \\ "rerank":[{"graph_metric":{"index":"cites","metric":"pagerank"}},{"model":{"provider":"antfly","field":"body"}}],
        \\ "computed":{"title_lc":{"call":"lower","args":[{"field":"title"}]}},
        \\ "graph":{"near":{"index":"cites","traverse":{"start":{"result_ref":"$retrievers.text"}}},
        \\          "after":{"index":"cites","traverse":{"start":{"result_ref":"$graph.near"}}},
        \\          "page":{"index":"cites","traverse":{"start":{"result_ref":"$hits"}}}},
        \\ "execution":{"timeout_ms":500}}
    ,
        \\{"timeout_ms":500,
        \\ "graph_metric_rerank":{"index":"cites","metric":"pagerank"},
        \\ "reranker":{"provider":"antfly","field":"body"},
        \\ "select":{"title_lc":{"call":"lower","args":[{"field":"title"}]}},
        \\ "full_text_search":{"match":{"field":"body","text":"raft"}},
        \\ "graph_queries":{"near":{"index":"cites","traverse":{"start":{"result_ref":"$full_text_results"}}},
        \\                  "after":{"index":"cites","traverse":{"start":{"result_ref":"$graph_results.near"}}},
        \\                  "page":{"index":"cites","traverse":{"start":{"result_ref":"$query_results"}}}}}
    );
}

test "api query contract shape lowers evaluation stages with post filters" {
    try expectLowered(
        \\{"rerank":[{"evaluate":{"scope":"candidates","candidate_count":20}}],
        \\ "computed":{
        \\   "relevant":{"call":"ai_decide","input":{"field":"body"},"decider":"d","questions":[{"id":"q"}]},
        \\   "title_lc":{"call":"lower","args":[{"field":"title"}]}},
        \\ "post_filter":{"eq":[{"ref":"relevant.q"},{"literal":true}]},
        \\ "order_by":[{"field":"_computed.relevant.score","desc":true}],
        \\ "aggregations":{"by":{"type":"terms","field":"_computed.relevant.q"}}}
    ,
        \\{"evaluate":{"scope":"candidates","candidate_count":20,
        \\   "compute":{"relevant":{"call":"ai_decide","input":{"field":"body"},"decider":"d","questions":[{"id":"q"}]}},
        \\   "where":{"eq":[{"ref":"relevant.q"},{"literal":true}]},
        \\   "aggregation_scope":"evaluated",
        \\   "order_by":[{"expression":{"ref":"relevant.score"},"descending":true}],
        \\   "aggregations":{"by":{"type":"terms","expression":{"ref":"relevant.q"}}}},
        \\ "select":{"title_lc":{"call":"lower","args":[{"field":"title"}]}}}
    );
}

test "api query contract shape runs pure computed values inside evaluation when needed" {
    try expectLowered(
        \\{"rerank":[{"evaluate":{"scope":"candidates","candidate_count":20}}],
        \\ "computed":{"length":{"call":"length","args":[{"field":"body"}]},"title_lc":{"call":"lower","args":[{"field":"title"}]}},
        \\ "post_filter":{"gt":[{"ref":"length"},{"literal":100}]}}
    ,
        \\{"evaluate":{"scope":"candidates","candidate_count":20,
        \\   "projection":{"length":{"call":"length","args":[{"field":"body"}]}},
        \\   "where":{"gt":[{"ref":"length"},{"literal":100}]},
        \\   "aggregation_scope":"evaluated"},
        \\ "select":{"title_lc":{"call":"lower","args":[{"field":"title"}]}}}
    );
}

test "api query contract inference inputs can reference pure computed fields" {
    try expectLowered(
        \\{"rerank":[{"evaluate":{"candidate_count":4}}],"computed":{"evidence":{"field":"body"},"score":{"call":"ai_probability","input":{"ref":"evidence"},"statement":"yes","decider":"model"}}}
    ,
        \\{"evaluate":{"candidate_count":4,"projection":{"evidence":{"field":"body"}},"compute":{"score":{"call":"ai_probability","input":{"ref":"evidence"},"statement":"yes","decider":"model"}}}}
    );
}

test "api query contract shape lowers SQL-form inference calls" {
    // The evaluation stage binds the SQL call form natively, so lowering
    // passes it straight through instead of translating it to named members.
    try expectLowered(
        \\{"rerank":[{"evaluate":{"scope":"candidates","candidate_count":5}}],
        \\ "computed":{"level":{"call":"ai_score","args":[{"field":"body"},{"literal":"Severity"},{"literal":"[\"low\",\"high\"]"},{"literal":"local"}]}}}
    ,
        \\{"evaluate":{"scope":"candidates","candidate_count":5,
        \\   "compute":{"level":{"call":"ai_score","args":[{"field":"body"},{"literal":"Severity"},{"literal":"[\"low\",\"high\"]"},{"literal":"local"}]}}}}
    );
    try expectLowered(
        \\{"rerank":[{"evaluate":{"scope":"candidates","candidate_count":5}}],
        \\ "computed":{"level":{"call":"ai_score","input":{"field":"body"},"instructions":"Severity","criteria":["low","high"],"decider":"local"}}}
    ,
        \\{"evaluate":{"scope":"candidates","candidate_count":5,
        \\   "compute":{"level":{"call":"ai_score","input":{"field":"body"},"instructions":"Severity","criteria":["low","high"],"decider":"local"}}}}
    );
}

test "api query contract shape lowers hierarchy columns to child traversal" {
    try expectLowered(
        \\{"query":{"bool":{"filter":[
        \\   {"term":{"field":"_hierarchy.parent","value":"doc-1"}},
        \\   {"term":{"field":"_hierarchy.level","value":"unit"}}]}},
        \\ "order_by":[{"field":"_hierarchy.position"}],"fields":["text"],"limit":50}
    ,
        \\{"order_by":[{"field":"_hierarchy.position"}],"fields":["text"],"limit":50,
        \\ "hierarchy":{"children":{"level":"unit","parent":{"level":"source","id":"doc-1"}}}}
    );
    try expectLowered(
        \\{"query":{"bool":{"filter":[
        \\   {"terms":{"field":"_hierarchy.parent","values":["a","b"]}},
        \\   {"term":{"field":"_hierarchy.artifact","value":"summary"}},
        \\   {"term":{"field":"status","value":"published"}}]}},
        \\ "order_by":[{"field":"_hierarchy.position"}],"limit":50}
    ,
        \\{"order_by":[{"field":"_hierarchy.position"}],"limit":50,
        \\ "filter_query":{"bool":{"filter":[{"term":{"field":"status","value":"published"}}]}},
        \\ "hierarchy":{"children":{"level":"member","artifact":"summary","parent":{"level":"source","ids":["a","b"]}}}}
    );
    try expectLowered(
        \\{"hierarchy":{"group_by":{"field":"_hierarchy.unit","matches":{"fields":[]}}},"fields":[]}
    ,
        \\{"hierarchy":{"group_by":{"matches":{"fields":[]},"level":"unit"}},"fields":[]}
    );
}

test "api query contract shape lowers traversal retrievers before fusion" {
    try expectLowered(
        \\{"retrievers":{
        \\   "text":{"text":{"query":{"match":{"field":"body","text":"raft"}}}},
        \\   "near":{"traverse":{"index":"cites","start":{"result_ref":"$retrievers.text","limit":20},"max_depth":2}}},
        \\ "fusion":{"weights":{"text":1,"near":0.5}},
        \\ "graph":{"more":{"index":"cites","traverse":{"start":{"result_ref":"$retrievers.near"}}}}}
    ,
        \\{"full_text_search":{"match":{"field":"body","text":"raft"}},
        \\ "_graph_retrievers":{"near":{"index":"cites",
        \\   "traverse":{"start":{"result_ref":"$full_text_results","limit":20},"max_depth":2},
        \\   "start_set":"$full_text_results"}},
        \\ "merge_config":{"weights":{"full_text":1,"near":0.5}},
        \\ "graph_queries":{"more":{"index":"cites","traverse":{"start":{"result_ref":"$retriever_results.near"}}}}}
    );
}

test "api query contract shape lowers retriever filters to their own lists" {
    try expectLowered(
        \\{"retrievers":{
        \\   "text":{"text":{"query":{"match":{"field":"body","text":"raft"}}},"filter":{"term":{"field":"lang","value":"en"}}},
        \\   "vec":{"semantic":{"index":"body_embedding","text":"raft"},"filter":{"range":{"year":{"gte":2020}}}}}}
    ,
        \\{"full_text_search":{"match":{"field":"body","text":"raft"}},
        \\ "indexes":["body_embedding"],"semantic_search":"raft",
        \\ "_list_filters":{"$full_text_results":{"term":{"field":"lang","value":"en"}},"body_embedding":{"range":{"year":{"gte":2020}}}}}
    );
    // With one retriever its filter is the request's filter.
    try expectLowered(
        \\{"retrievers":{"vec":{"semantic":{"index":"e","text":"raft"},"filter":{"term":{"field":"lang","value":"en"}}}}}
    ,
        \\{"indexes":["e"],"semantic_search":"raft","filter_query":{"term":{"field":"lang","value":"en"}}}
    );
}

test "api query contract shape orders chained traversals and rejects cycles" {
    try expectLowered(
        \\{"retrievers":{
        \\   "far":{"traverse":{"index":"g","start":{"result_ref":"$retrievers.near"},"max_depth":1}},
        \\   "near":{"traverse":{"index":"g","start":{"result_ref":"$retrievers.text"},"max_depth":1}},
        \\   "text":{"text":{"query":{"match_all":{}}}}}}
    ,
        \\{"full_text_search":{"match_all":{}},
        \\ "_graph_retrievers":{
        \\   "near":{"index":"g","traverse":{"start":{"result_ref":"$full_text_results"},"max_depth":1},"start_set":"$full_text_results"},
        \\   "far":{"index":"g","traverse":{"start":{"result_ref":"$retriever_results.near"},"max_depth":1},"start_set":"$retriever_results.near"}}}
    );
    try std.testing.expectError(error.InvalidQueryRequest, lowerAlloc(std.testing.allocator,
        \\{"retrievers":{"a":{"traverse":{"index":"g","start":{"result_ref":"$retrievers.b"}}},"b":{"traverse":{"index":"g","start":{"result_ref":"$retrievers.a"}}}}}
    ));
}

test "api query contract shape lowers key prefix predicates" {
    try expectLowered(
        \\{"query":{"bool":{"filter":{"prefix":{"field":"_id","value":"user:"}},"should":[{"contains":"Ada","field":"name"}]}}}
    ,
        \\{"query":{"bool":{"should":[{"contains":"Ada","field":"name"}],"minimum_should_match":0}},"filter_prefix":"user:"}
    );
    try expectLowered(
        \\{"query":{"bool":{"filter":[{"prefix":{"field":"_id","value":"tenant:acme:"}},{"term":{"field":"status","value":"x"}}]}}}
    ,
        \\{"query":{"bool":{"filter":[{"term":{"field":"status","value":"x"}}]}},"filter_prefix":"tenant:acme:"}
    );
    try expectLowered(
        \\{"query":{"prefix":{"path":"/_id","value":"user:7:"}},"limit":5}
    ,
        \\{"limit":5,"filter_prefix":"user:7:"}
    );
}

test "api query contract rerank stage windows cascade in list order" {
    const contract = @import("query_contract.zig");
    const alloc = std.testing.allocator;
    const computed =
        \\"text":"raft","computed":{"rel":{"call":"ai_decide","input":{"field":"body"},"decider":"d","questions":[{"id":"q"}]}},"limit":10
    ;
    const Case = struct { rerank: []const u8, windows: []const u32 };
    for ([_]Case{
        // A model without a count orders every evaluated candidate.
        .{ .rerank = "[{\"model\":{\"provider\":\"antfly\",\"field\":\"body\"}},{\"evaluate\":{\"scope\":\"candidates\",\"candidate_count\":50}}]", .windows = &.{ 50, 50 } },
        .{ .rerank = "[{\"model\":{\"provider\":\"antfly\",\"field\":\"body\",\"candidate_count\":37}},{\"evaluate\":{\"scope\":\"candidates\"}}]", .windows = &.{ 37, 37 } },
        // An explicit cascade: evaluate 50, then the model reranks the top 20.
        .{ .rerank = "[{\"evaluate\":{\"scope\":\"candidates\",\"candidate_count\":50}},{\"model\":{\"provider\":\"antfly\",\"field\":\"body\",\"candidate_count\":20}}]", .windows = &.{ 50, 20 } },
        // A later stage without a count inherits its predecessor's window.
        .{ .rerank = "[{\"evaluate\":{\"scope\":\"candidates\",\"candidate_count\":30}},{\"model\":{\"provider\":\"antfly\",\"field\":\"body\"}}]", .windows = &.{ 30, 30 } },
    }) |case| {
        const body = try std.fmt.allocPrint(alloc, "{{\"rerank\":{s},{s}}}", .{ case.rerank, computed });
        defer alloc.free(body);
        var parsed = try contract.parsePublicQueryRequest(alloc, null, "docs", body);
        defer parsed.deinit(alloc);
        var buf: [3]u32 = undefined;
        try std.testing.expectEqualSlices(u32, case.windows, parsed.req.rerank_order.windows(parsed.req, &buf));
    }
    // A later stage cannot rerank candidates an earlier one dropped.
    const widening = try std.fmt.allocPrint(alloc, "{{\"rerank\":[{{\"evaluate\":{{\"scope\":\"candidates\",\"candidate_count\":20}}}},{{\"model\":{{\"provider\":\"antfly\",\"field\":\"body\",\"candidate_count\":50}}}}],{s}}}", .{computed});
    defer alloc.free(widening);
    try std.testing.expectError(error.InvalidQueryRequest, contract.parsePublicQueryRequest(alloc, null, "docs", widening));
}

test "api query contract text shorthand parses end to end" {
    const contract = @import("query_contract.zig");
    const alloc = std.testing.allocator;
    var parsed = try contract.parsePublicQueryRequest(alloc, null, "docs", "{\"text\":\"raft snapshots\",\"limit\":3}");
    defer parsed.deinit(alloc);
    try std.testing.expectEqual(@as(u32, 3), parsed.req.limit);
    try std.testing.expect(parsed.req.full_text != null or parsed.req.full_text_queries.len == 1);
}

test "api query contract shape keeps across-source fusion for composed sources only" {
    try expectLowered(
        \\{"source":{"union":[{"table":"a"},{"table":"b"}]},"fusion":{"sources":{"weights":{"a":2}},"k":30}}
    ,
        \\{"source":{"union":[{"table":"a"},{"table":"b"}]},"fusion":{"sources":{"weights":{"a":2}}},"merge_config":{"rank_constant":30}}
    );
    try std.testing.expectError(error.InvalidQueryRequest, lowerAlloc(std.testing.allocator, "{\"fusion\":{\"sources\":{\"weights\":{\"a\":2}}}}"));
}

test "api query contract shape lowers coordinator rerank stages in either order" {
    try expectLowered(
        \\{"rerank":[{"evaluate":{"scope":"candidates","candidate_count":5}},{"model":{"provider":"antfly","field":"body"}}],"computed":{"rel":{"call":"ai_decide","input":{"field":"body"},"decider":"d","questions":[{"id":"q"}]}}}
    ,
        \\{"evaluate":{"scope":"candidates","candidate_count":5,"compute":{"rel":{"call":"ai_decide","input":{"field":"body"},"decider":"d","questions":[{"id":"q"}]}}},"reranker":{"provider":"antfly","field":"body"},"_rerank_order":"evaluate,model"}
    );
    try expectLowered(
        \\{"rerank":[{"model":{"provider":"antfly","field":"body"}},{"evaluate":{"scope":"candidates","candidate_count":5}}],"computed":{"rel":{"call":"ai_decide","input":{"field":"body"},"decider":"d","questions":[{"id":"q"}]}}}
    ,
        \\{"evaluate":{"scope":"candidates","candidate_count":5,"compute":{"rel":{"call":"ai_decide","input":{"field":"body"},"decider":"d","questions":[{"id":"q"}]}}},"reranker":{"provider":"antfly","field":"body"}}
    );
    // The graph metric blend may follow the coordinator stages.
    try expectLowered(
        \\{"rerank":[{"model":{"provider":"antfly","field":"body"}},{"graph_metric":{"index":"g","metric":"pagerank"}}]}
    ,
        \\{"reranker":{"provider":"antfly","field":"body"},"graph_metric_rerank":{"index":"g","metric":"pagerank"},"_rerank_order":"model,graph_metric"}
    );
    const alloc = std.testing.allocator;
    try std.testing.expectError(error.InvalidQueryRequest, lowerAlloc(alloc,
        \\{"rerank":[{"model":{"provider":"antfly","field":"body"}},{"model":{"provider":"antfly","field":"title"}}]}
    ));
}

test "api query contract shape lowers text and vector shorthands to named retrievers" {
    const a = std.testing.allocator;
    const Case = struct { short: []const u8, long: []const u8 };
    for ([_]Case{
        .{
            .short = "{\"text\":\"raft snapshots\",\"limit\":5}",
            .long = "{\"retrievers\":{\"text\":{\"text\":{\"query\":{\"match\":{\"text\":\"raft snapshots\",\"field\":\"_all\"}}}}},\"limit\":5}",
        },
        .{
            .short = "{\"text\":\"raft\",\"vector\":[1,0]}",
            .long = "{\"retrievers\":{\"text\":{\"text\":{\"query\":{\"match\":{\"text\":\"raft\",\"field\":\"_all\"}}}},\"vector\":{\"semantic\":{\"vector\":[1,0]}}}}",
        },
    }) |case| {
        const short = (try lowerAlloc(a, case.short)).?;
        defer a.free(short);
        try expectLowered(case.long, short);
    }
    // `$retrievers.text` names the shorthand's list.
    const graph = (try lowerAlloc(a, "{\"text\":\"raft\",\"graph\":{\"g\":{\"index\":\"g\",\"traverse\":{\"start\":{\"result_ref\":\"$retrievers.text\"}}}}}")).?;
    defer a.free(graph);
    try std.testing.expect(std.mem.indexOf(u8, graph, "\"$full_text_results\"") != null);
    for ([_][]const u8{
        "{\"text\":\"raft\",\"retrievers\":{\"t\":{\"text\":{\"query\":{\"match_all\":{}}}}}}",
        "{\"text\":\"\"}",
        "{\"text\":3}",
        "{\"vector\":[]}",
    }) |body| try std.testing.expectError(error.InvalidQueryRequest, lowerAlloc(a, body));
}

test "api query contract shape rejects mixed and unsupported stages" {
    const alloc = std.testing.allocator;
    for ([_][]const u8{
        "{\"fusion\":{},\"merge_config\":{}}",
        "{\"computed\":{\"x\":{\"literal\":1}},\"select\":{\"x\":{\"literal\":1}}}",
        "{\"retrievers\":{\"t\":{\"text\":{\"query\":{\"match_all\":{}}}}},\"full_text_search\":{\"match_all\":{}}}",
        "{\"post_filter\":{\"eq\":[{\"literal\":1},{\"literal\":1}]}}",
        "{\"retrievers\":{\"t\":{\"text\":{\"query\":{\"match_all\":{}}},\"semantic\":{\"index\":\"x\",\"text\":\"y\"}}}}",
        "{\"retrievers\":{\"v\":{\"semantic\":{\"index\":\"x\"}}}}",
        "{\"retrievers\":{\"t\":{\"text\":{\"query\":{\"match_all\":{}}}}},\"fusion\":{\"weights\":{\"missing\":1}}}",
        "{\"graph\":{\"g\":{\"index\":\"x\",\"traverse\":{\"start\":{\"result_ref\":\"$retrievers.none\"}}}}}",
    }) |body| try std.testing.expectError(error.InvalidQueryRequest, lowerAlloc(alloc, body));
    for ([_][]const u8{
        "{\"retrievers\":{\"a\":{\"semantic\":{\"index\":\"x\",\"text\":\"one\"}},\"b\":{\"semantic\":{\"index\":\"y\",\"text\":\"two\"}}}}",
    }) |body| try std.testing.expectError(error.UnsupportedQueryRequest, lowerAlloc(alloc, body));
}

test "api query contract shape parses stage requests end to end" {
    const contract = @import("query_contract.zig");
    const alloc = std.testing.allocator;
    for ([_][]const u8{
        \\{"retrievers":{"first":{"text":{"query":{"match":{"field":"title","text":"alpha"}}}},"second":{"text":{"query":{"match":{"field":"title","text":"beta"}}}}},"fusion":{"weights":{"first":2,"second":1}},"limit":10}
        ,
        \\{"retrievers":{"first":{"text":{"query":{"match":{"field":"title","text":"alpha"}}},"filter":{"term":{"field":"title","value":"x"}}},"second":{"text":{"query":{"match":{"field":"title","text":"beta"}}}}},"limit":10}
        ,
        \\{"retrievers":{"text":{"text":{"query":{"match":{"field":"title","text":"alpha"}}}},"near":{"traverse":{"index":"g","start":{"result_ref":"$retrievers.text","limit":1},"edge_types":["cites"],"max_depth":2}}},"fusion":{"weights":{"text":1,"near":1}},"execution":{"timeout_ms":30000},"limit":10}
    }) |body| {
        var parsed = contract.parsePublicQueryRequest(alloc, null, "docs", body) catch |err| {
            std.debug.print("stage request failed to parse ({s}): {s}\n", .{ @errorName(err), body });
            return err;
        };
        defer parsed.deinit(alloc);
        // Shards receive the same plan through the worker wire.
        const wire = try @import("query_execution_contract.zig").encodeQueryRequest(alloc, parsed.req);
        defer alloc.free(wire);
        var worker = try contract.parseQueryRequest(alloc, null, "docs", wire);
        defer worker.deinit(alloc);
        try std.testing.expectEqual(parsed.req.full_text_queries.len, worker.req.full_text_queries.len);
        try std.testing.expectEqual(parsed.req.list_filters.len, worker.req.list_filters.len);
        try std.testing.expectEqual(parsed.req.graph_retrievers.len, worker.req.graph_retrievers.len);
    }
}

test "api query contract shape lowers aggregation sources to relation aggregations" {
    try expectLowered(
        \\{"retrievers":{
        \\   "text":{"text":{"query":{"match":{"field":"body","text":"raft"}}}},
        \\   "vec":{"semantic":{"index":"body_embedding","text":"raft"}}},
        \\ "graph":{"near":{"index":"cites","traverse":{"start":{"result_ref":"$hits"}}}},
        \\ "aggregations":{
        \\   "all":{"type":"terms","field":"tag"},
        \\   "every":{"type":"terms","field":"tag","from":"$matches"},
        \\   "page":{"type":"terms","field":"tag","from":"$hits"},
        \\   "window":{"type":"stats","field":"price","from":"$candidates"},
        \\   "fused":{"type":"count","field":"price","from":"$fused"},
        \\   "lexical":{"type":"terms","field":"tag","from":"$retrievers.text"},
        \\   "semantic":{"type":"terms","field":"tag","from":"$retrievers.vec"},
        \\   "cited":{"type":"terms","field":"tag","from":"$graph.near"}},
        \\ "limit":10}
    ,
        \\{"limit":10,
        \\ "aggregations":{"all":{"type":"terms","field":"tag"},"every":{"type":"terms","field":"tag"}},
        \\ "full_text_search":{"match":{"field":"body","text":"raft"}},
        \\ "indexes":["body_embedding"],
        \\ "semantic_search":"raft",
        \\ "graph_queries":{"near":{"index":"cites","traverse":{"start":{"result_ref":"$query_results"}}}},
        \\ "_relation_aggregations":{
        \\   "page":{"from":"$query_results","aggregation":{"type":"terms","field":"tag"}},
        \\   "window":{"from":"$candidates","aggregation":{"type":"stats","field":"price"}},
        \\   "fused":{"from":"$fused_results","aggregation":{"type":"count","field":"price"}},
        \\   "lexical":{"from":"$full_text_results","aggregation":{"type":"terms","field":"tag"}},
        \\   "semantic":{"from":"$embeddings_results","aggregation":{"type":"terms","field":"tag"}},
        \\   "cited":{"from":"$graph_results.near","aggregation":{"type":"terms","field":"tag"}}}}
    );
}

test "api query contract shape rejects unknown and unsupported aggregation sources" {
    const alloc = std.testing.allocator;
    for ([_][]const u8{
        \\{"aggregations":{"a":{"type":"terms","field":"tag","from":"$retrievers.none"}}}
        ,
        \\{"aggregations":{"a":{"type":"terms","field":"tag","from":"$graph.none"}}}
        ,
        \\{"aggregations":{"a":{"type":"terms","field":"tag","from":"$elsewhere"}}}
        ,
        \\{"aggregations":{"a":{"type":"terms","field":"tag","from":"hits"}}}
    }) |body| try std.testing.expectError(error.InvalidQueryRequest, lowerAlloc(alloc, body));
    // Computed values exist only for the evaluated candidates and the page.
    try std.testing.expectError(error.UnsupportedQueryRequest, lowerAlloc(alloc,
        \\{"rerank":[{"evaluate":{"scope":"candidates","candidate_count":20}}],
        \\ "computed":{"s":{"call":"lower","args":[{"field":"title"}]}},
        \\ "aggregations":{"a":{"type":"terms","field":"_computed.s","from":"$fused"}}}
    ));
    // A graph metric retriever has no ranked list to aggregate.
    try std.testing.expectError(error.UnsupportedQueryRequest, lowerAlloc(alloc,
        \\{"retrievers":{"rank":{"graph_metric":{"index":"g","metric":"pagerank"}}},
        \\ "aggregations":{"a":{"type":"terms","field":"tag","from":"$retrievers.rank"}}}
    ));
}

test "api query contract per-index distances lower independently of k and effort" {
    try expectLowered(
        \\{"retrievers":{
        \\ "text":{"semantic":{"index":"body","vector":[1,0]}},
        \\ "video":{"semantic":{"index":"frames","vector":[1,0],"k":8,"max_distance":0.3,"effort":0.7}},
        \\ "photo":{"semantic":{"index":"images","vector":[1,0],"min_distance":0,"max_distance":0.6}}}}
    ,
        \\{"indexes":["body","frames","images"],"embeddings":{"body":[1,0],"frames":[1,0],"images":[1,0]},
        \\ "_embedding_limits":{"frames":8},"index_distance_bounds":{"frames":{"max_distance":0.3},"images":{"min_distance":0,"max_distance":0.6}},"search_effort":0.7}
    );
    try std.testing.expectError(error.InvalidQueryRequest, lowerAlloc(std.testing.allocator,
        \\{"retrievers":{"a":{"semantic":{"index":"a","vector":[1,0]}}},"index_distance_bounds":{"a":{"max_distance":0.3}}}
    ));
}

test "api query contract rejects ambiguous filter targets before binding" {
    try std.testing.expectError(error.InvalidQueryRequest, lowerAlloc(std.testing.allocator,
        \\{"retrievers":{"frames":{"text":{"query":{"match_all":{}}},"filter":{"doc_id":["one"]}},
        \\ "body":{"text":{"query":{"match_all":{}}}},
        \\ "video":{"semantic":{"index":"frames","vector":[1,0]}}}}
    ));
}

test "api query contract prevents losing a bounded alias weight before catalog binding" {
    try std.testing.expectError(error.InvalidQueryRequest, lowerAlloc(std.testing.allocator,
        \\{"retrievers":{"keyword":{"text":{"query":{"match":{"field":"body","text":"cat"}}}},
        \\ "video":{"semantic":{"index":"full_text","vector":[1,0],"max_distance":0.3}}},
        \\ "fusion":{"weights":{"keyword":1,"video":0.5}}}
    ));
}
