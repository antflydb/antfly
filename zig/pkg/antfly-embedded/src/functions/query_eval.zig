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
const stable_sort = @import("../common/stable_sort.zig");
const httpx = @import("httpx");
const query_response = @import("../api/query_response.zig");
const types = @import("../storage/db/types.zig");
const expr = @import("expressions.zig");
const ec = @import("evaluate_compiler.zig");
const decision_eval = @import("../sql/decision_eval.zig");
const sql = @import("../sql/scalar.zig");
const d = @import("decisions.zig");
const runtime = @import("runtime.zig");
const managed = @import("../inference/managed_embedder.zig");
const Json = std.json.Value;

/// Expression fields have the same visibility as public stored documents.
/// Keep this independent of the caller's final projection so hidden inputs
/// remain available without exposing storage revision metadata via _computed.
fn publicExpressionDocument(a: std.mem.Allocator, bytes: []const u8) !Json {
    var value = try std.json.parseFromSliceLeaky(Json, a, bytes, .{ .allocate = .alloc_always });
    @import("../storage/hierarchy_navigation.zig").stripPublicInternalFieldsValue(a, &value);
    return value;
}

pub fn apply(a: std.mem.Allocator, req: types.SearchRequest, result: *types.SearchResult, meta: anytype, options: anytype) !void {
    return applyWithFinalizer(a, req, result, meta, options, {});
}

/// A subsequent rerank stage can reorder and page the evaluated hits while
/// their expression bindings are still available for page-scoped aggregates.
pub fn applyWithFinalizer(a: std.mem.Allocator, req: types.SearchRequest, result: *types.SearchResult, meta: anytype, options: anytype, finalizer: anytype) !void {
    // Pure SQL projections and empty batches may never dispatch a provider.
    try query_response.checkCoordinator(&req);
    var budget: @import("../sql/memory_budget.zig") = .{ .backing = a, .limit = 64 * 1024 * 1024 };
    return applyBounded(a, req, result, meta, options, budget.allocator(), finalizer) catch |err| {
        if (budget.exhausted) return error.DecisionLimitExceeded;
        return err;
    };
}

fn applyBounded(a: std.mem.Allocator, req: types.SearchRequest, result: *types.SearchResult, meta: anytype, options: anytype, temporary: std.mem.Allocator, finalizer: anytype) !void {
    var arena = std.heap.ArenaAllocator.init(temporary);
    defer arena.deinit();
    const scratch = arena.allocator();
    var empty_registry = @import("../common/provider_registry.zig").Registry.init(scratch);
    defer empty_registry.deinit();
    const registry = options.decision_registry orelse &empty_registry;
    const raw = try std.json.parseFromSliceLeaky(Json, scratch, req.evaluation_json, .{});
    const plan = try expr.Plan.parse(scratch, raw);
    if (plan.graph_query) |name| return applyGraph(a, scratch, req, result, meta, options, raw, plan, name);
    const source_total = result.total_hits;
    const source_relation = result.total_hits_relation;
    if (plan.scope == .matches and (source_relation != .exact or result.hits.len != source_total)) return error.DecisionLimitExceeded;
    const count = @min(result.hits.len, plan.candidate_count);
    const shared: ?*managed.ProviderRuntime = if (@hasField(@TypeOf(options), "provider_runtime")) options.provider_runtime else @as(?*managed.ProviderRuntime, null);
    const supplied: ?*managed.ProviderRuntime = shared orelse if (options.reranker_runtime) |service| &service.providers else null;
    var fallback_io: ?std.Io.Threaded = null;
    defer if (fallback_io) |*io| io.deinit();
    const io = if (supplied) |service| service.io else if (options.backend_runtime) |backend| backend.io() orelse return error.QueryRuntimeUnavailable else owned: {
        fallback_io = std.Io.Threaded.init(std.heap.page_allocator, .{});
        break :owned fallback_io.?.io();
    };
    var fallback_providers: ?managed.ProviderRuntime = null;
    defer if (fallback_providers) |*service| service.deinit();
    const providers = supplied orelse owned: {
        fallback_providers = managed.ProviderRuntime.init(std.heap.smp_allocator, io);
        break :owned &fallback_providers.?;
    };
    const binding = req.inference_binding;
    var execution: runtime.Runtime = .{
        .profile_allocator = scratch,
        .derived_release = req.derived_release,
        .registry = registry,
        .provider_runtime = providers,
        .limits = providers.limits,
        .http = try providers.assetHttpClient(),
        .io = io,
        .context = .{ .io = io, .deadline_ns = req.execution_deadline_ns, .cancellation = req.cancellation },
        .source_table = options.source_table,
        .secret_store = options.secret_store,
        .antfly_provider = options.antfly_provider,
        .antfly_api_key = if (@hasField(@TypeOf(options), "inference_api_key")) options.inference_api_key else null,
        .antfly_url = options.inference_api_url,
        .inference_connections = if (binding) |value| value.connections else null,
        .attribution_principal = if (binding) |value| value.principal else null,
        .attribution_metadata_json = if (binding) |value| value.metadata_json else "",
    };
    defer execution.deinit();
    const provider = execution.provider();
    try expr.validatePlanProviders(scratch, plan, provider);
    const documents = try scratch.alloc(Json, count);
    for (result.hits[0..count], documents) |hit, *doc| doc.* = if (hit.stored_data) |bytes| try publicExpressionDocument(scratch, bytes) else .null;
    const seeds = try projectionSeeds(scratch, plan, result.hits[0..count], documents);
    const compiled = plan.compiled;
    const limits: sql.EvalLimits = .{};

    var field_cache: std.StringHashMapUnmanaged([]const sql.Datum) = .empty;
    const full_indices = try scratch.alloc(usize, count);
    for (full_indices, 0..) |*index, i| index.* = i;

    const binding_values = try scratch.alloc([]const sql.Datum, compiled.bindings.len);
    const computed = try scratch.alloc(Json, count);
    for (computed, 0..) |*value, i| value.* = if (seeds) |values| values[i] else d.jsonObject();
    for (compiled.bindings, 0..) |column, index| {
        const rows = try buildRows(scratch, full_indices, documents, seeds, binding_values, &field_cache, column.dependencies);
        binding_values[index] = try decision_eval.evaluateBatchWithLimits(scratch, provider, &column.program, rows, compiled.parameters, limits);
        for (0..count) |k| try d.put(scratch, &computed[k], column.name, try datumJson(binding_values[index][k]));
    }

    const accepted_flags = try scratch.alloc(bool, count);
    @memset(accepted_flags, true);
    if (compiled.where) |where| {
        const rows = try buildRows(scratch, full_indices, documents, seeds, binding_values, &field_cache, where.dependencies);
        const values = try decision_eval.evaluateBatchWithLimits(scratch, provider, &where.program, rows, compiled.parameters, limits);
        for (values, 0..) |value, k| {
            const truth = try datumJson(value);
            accepted_flags[k] = truth == .bool and truth.bool;
        }
    }
    var indexes: std.ArrayList(usize) = .empty;
    for (accepted_flags, 0..) |flag, i| if (flag) try indexes.append(scratch, i);

    const aggregation_indices: []const usize = switch (plan.aggregation_scope) {
        .accepted => indexes.items,
        .evaluated => full_indices,
    };
    var aggregations = try aggregate(scratch, provider, compiled, documents, seeds, binding_values, &field_cache, aggregation_indices, limits, false);

    if (compiled.order_by.len > 0) {
        const keys = try scratch.alloc([]Json, count);
        @memset(keys, &.{});
        for (indexes.items) |index| keys[index] = try scratch.alloc(Json, compiled.order_by.len);
        for (compiled.order_by, 0..) |order, column| {
            const rows = try buildRows(scratch, indexes.items, documents, seeds, binding_values, &field_cache, order.expr.dependencies);
            const values = try decision_eval.evaluateBatchWithLimits(scratch, provider, &order.expr.program, rows, compiled.parameters, limits);
            for (indexes.items, values) |index, value| keys[index][column] = try datumJson(value);
        }
        // Validate comparability before entering an infallible sort callback.
        for (0..compiled.order_by.len) |k| {
            var first: ?Json = null;
            for (indexes.items) |i| {
                if (keys[i][k] == .null) continue;
                if (first) |value| _ = try expr.compare(value, keys[i][k]) else first = keys[i][k];
            }
        }
        const Sort = struct {
            keys: []const []const Json,
            orders: []const ec.OrderEntry,
            fn less(self: @This(), left: usize, right: usize) bool {
                for (self.orders, 0..) |order, k| {
                    const cmp = expr.compare(self.keys[left][k], self.keys[right][k]) catch unreachable;
                    if (cmp == .eq) continue;
                    if (self.keys[left][k] == .null or self.keys[right][k] == .null) return cmp == .lt;
                    return cmp == if (order.descending) std.math.Order.gt else .lt;
                }
                return left < right;
            }
        };
        stable_sort.sort(usize, indexes.items, Sort{ .keys = keys, .orders = compiled.order_by }, Sort.less);
    }
    const accepted = indexes.items.len;
    const start = @min(req.offset, accepted);
    const end = @min(start + req.limit, accepted);
    var page_indices = indexes.items[start..end];
    const selected = try a.alloc(types.SearchHit, page_indices.len);
    var transferred = false;
    var initialized: usize = 0;
    errdefer if (!transferred) {
        for (selected[0..initialized]) |*hit| hit.deinit(a);
        a.free(selected);
    };
    for (indexes.items[start..end], selected) |index, *hit| {
        // Clone so any allocation failure leaves the original result intact.
        hit.* = try result.hits[index].clone(a);
        initialized += 1;
        if (hit.computed_json) |bytes| a.free(bytes);
        hit.computed_json = null;
        if (hit.computed_receipt) |receipt| a.destroy(receipt);
        hit.computed_receipt = null;
        hit.computed_json = try std.json.Stringify.valueAlloc(a, computed[index], .{});
    }
    // Rerankers move owned hits. Track each computed payload by its address
    // so equal keys from different sources still resolve to their own row.
    var rows_by_payload: std.AutoHashMapUnmanaged(usize, usize) = .empty;
    const has_page_aggregations = for (compiled.aggregations) |agg| {
        if (agg.page) break true;
    } else false;
    if (@TypeOf(finalizer) != void and has_page_aggregations) {
        for (selected, page_indices) |hit, index| try rows_by_payload.put(scratch, @intFromPtr(hit.computed_json.?.ptr), index);
    }
    // A finalizer may replace or prune the page. Keep the original hits
    // until their replacement and its aggregate summary can be released.
    const original_hits = result.hits;
    const original_body_allocator = result.stored_data_allocator;
    errdefer {
        for (result.hits) |*hit| hit.deinit(a);
        a.free(result.hits);
        result.hits = original_hits;
        result.stored_data_allocator = original_body_allocator;
        result.total_hits = source_total;
        result.total_hits_relation = source_relation;
    }
    result.hits = selected;
    result.stored_data_allocator = null;
    transferred = true;
    result.total_hits = @intCast(accepted);
    result.total_hits_relation = .exact;
    if (@TypeOf(finalizer) != void) {
        try query_response.checkCoordinator(&req);
        try finalizer.apply(result);
        if (has_page_aggregations) {
            page_indices = page_indices[0..result.hits.len];
            for (result.hits, page_indices) |hit, *index| index.* = rows_by_payload.get(@intFromPtr(hit.computed_json.?.ptr)).?;
        }
    }
    const page_aggregations = try aggregate(scratch, provider, compiled, documents, seeds, binding_values, &field_cache, page_indices, limits, true);
    for (page_aggregations.object.keys(), page_aggregations.object.values()) |name, value| try d.put(scratch, &aggregations, name, value);
    const summary = try std.json.Stringify.valueAlloc(a, .{
        .scope = @tagName(plan.scope),
        .evaluated_rows = count,
        .accepted_rows = accepted,
        .source_total = source_total,
        .source_total_relation = @tagName(source_relation),
        .truncated = plan.scope == .candidates and (source_relation != .exact or source_total > count),
        .inference_rows = execution.rows,
        .batches = execution.batches,
        .latency_ns = execution.latency_ns,
        .provenance = execution.provenance.items,
        .cache_hits = 0,
        .usage = .{ .input_tokens = execution.input_tokens, .output_tokens = execution.output_tokens },
        .aggregations = aggregations,
    }, .{});
    errdefer a.free(summary);
    // Revalidation can itself block. Keep the rollback armed until both
    // the grant and the caller's remaining budget have been checked.
    try query_response.checkCoordinator(&req);
    for (original_hits) |*hit| {
        if (original_body_allocator) |body_allocator| {
            if (hit.stored_data) |body| body_allocator.free(body);
            hit.stored_data = null;
        }
        hit.deinit(a);
    }
    a.free(original_hits);
    if (meta.evaluation_json) |bytes| a.free(bytes);
    meta.evaluation_json = summary;
}

// Keep the recursive evaluator's metadata type independent of the caller.
const GraphEvaluation = struct { evaluation_json: ?[]u8 = null };

fn applyGraph(a: std.mem.Allocator, scratch: std.mem.Allocator, req: types.SearchRequest, result: *types.SearchResult, meta: anytype, options: anytype, raw: Json, plan: expr.Plan, name: []const u8) !void {
    var selected: ?*types.GraphSearchResult = null;
    for (result.graph_results) |*graph| if (std.mem.eql(u8, graph.name, name)) {
        selected = graph;
        break;
    };
    const graph = selected orelse return error.InvalidFunctionExpression;
    if (graph.aggregates.len > 0) return error.UnsupportedQueryRequest;
    if (plan.scope == .matches and graph.truncated) return error.DecisionLimitExceeded;
    const count = @min(graph.matches.len, plan.candidate_count);
    const hits = try a.alloc(types.SearchHit, count);
    var initialized: usize = 0;
    var hits_owned = false;
    errdefer if (!hits_owned) {
        for (hits[0..initialized]) |*hit| hit.deinit(a);
        a.free(hits);
    };
    for (graph.matches[0..count], hits, 0..) |match, *hit, ordinal| {
        var document = d.jsonObject();
        for (match.bindings) |node_binding| {
            var node = d.jsonObject();
            try d.put(scratch, &node, "key", .{ .string = node_binding.node.key });
            try d.put(scratch, &node, "table", if (node_binding.node.table) |table| .{ .string = table } else .null);
            try d.put(scratch, &node, "depth", .{ .integer = node_binding.node.depth });
            var payload: Json = .null;
            for (graph.hits) |stored| {
                if (!std.mem.eql(u8, stored.id, node_binding.node.key)) continue;
                if (!std.mem.eql(u8, stored.source_table orelse options.source_table, node_binding.node.table orelse options.source_table)) continue;
                if (stored.stored_data) |bytes| payload = try publicExpressionDocument(scratch, bytes);
                break;
            }
            try d.put(scratch, &node, "document", payload);
            try d.put(scratch, &document, node_binding.alias, node);
        }
        for (match.null_aliases) |alias| try d.put(scratch, &document, alias, .null);
        hit.* = .{ .id = try std.fmt.allocPrint(a, "{d}", .{ordinal}) };
        initialized += 1;
        hit.stored_data = try std.json.Stringify.valueAlloc(a, document, .{});
    }
    var relation: types.SearchResult = .{ .alloc = a, .hits = hits, .total_hits = @intCast(graph.matches.len), .total_hits_relation = if (graph.truncated) .gte else .exact };
    hits_owned = true;
    defer relation.deinit();
    var stage = raw;
    _ = stage.object.swapRemove("graph_query");
    const stage_json = try std.json.Stringify.valueAlloc(scratch, stage, .{});
    var stage_req = req;
    stage_req.evaluation_json = stage_json;
    for (req.graph_queries) |query| if (std.mem.eql(u8, query.name, name)) {
        if (query.query.evaluation_output_limit) |limit| stage_req.limit = @min(stage_req.limit, limit);
    };
    var staged = GraphEvaluation{};
    errdefer if (staged.evaluation_json) |bytes| a.free(bytes);
    try applyBounded(a, stage_req, &relation, &staged, options, scratch, {});
    const matches = try a.alloc(types.GraphPatternMatch, relation.hits.len);
    errdefer a.free(matches);
    const kept = try scratch.alloc(bool, graph.matches.len);
    @memset(kept, false);
    var ready: usize = 0;
    errdefer for (matches[0..ready]) |match| if (match.computed_json) |bytes| a.free(bytes);
    for (relation.hits, matches) |hit, *match| {
        const ordinal = try std.fmt.parseUnsigned(usize, hit.id, 10);
        match.* = graph.matches[ordinal];
        match.computed_json = try a.dupe(u8, hit.computed_json.?);
        kept[ordinal] = true;
        ready += 1;
    }
    try query_response.checkCoordinator(&req);
    if (meta.evaluation_json) |bytes| a.free(bytes);
    meta.evaluation_json = staged.evaluation_json;
    for (graph.matches, 0..) |*match, i| {
        if (!kept[i]) match.deinit(a) else if (match.computed_json) |bytes| a.free(bytes);
    }
    if (graph.matches.len > 0) a.free(graph.matches);
    graph.matches = matches;
    graph.total_hits = relation.total_hits;
    graph.truncated = graph.truncated or (plan.scope == .candidates and count < kept.len) or relation.total_hits > matches.len + req.offset;
}

/// Pure computed values run on the SQL scalar engine (the `select` program)
/// before inference, so `where`, orders, aggregations and inference-bearing
/// `compute` bindings (as `seed` dependencies) can use them.
fn projectionSeeds(a: std.mem.Allocator, plan: expr.Plan, hits: []const types.SearchHit, documents: []const Json) !?[]const Json {
    const selected = plan.projection orelse return null;
    const projection = @import("../api/field_projection.zig");
    const encoded = try projection.encodePrepared(a, &.{}, selected, .{ .object = .empty });
    defer {
        encoded.plan.deinit();
        a.destroy(encoded.plan);
    }
    const seeds = try a.alloc(Json, documents.len);
    for (hits, documents, seeds) |hit, document, *seed| {
        var source: projection.JsonSource = .{ .id = hit.id, .root = document };
        var values = try encoded.plan.evaluate(a, source.source(), null, .{});
        _ = values.object.orderedRemove(projection.marker);
        seed.* = values;
    }
    return seeds;
}

/// `Program.resultJson` applies SQL's own `NUMERIC` JSON convention (an exact
/// decimal `number_string`, to avoid float round-tripping) for any `.number`
/// kind column, which would silently turn probability/score output like
/// `0.9` into the text `"0.9"`. Nothing in the evaluate grammar produces an
/// exact-arithmetic, array, enum, range, temporal or byte-string Datum, so
/// the plain JSON value already carried by every Datum here is exactly what
/// the old hand-written interpreter (`d.selectResult`) returned.
fn datumJson(datum: sql.Datum) !Json {
    const resolved = try datum.demand();
    return if (resolved.sql_null) .null else resolved.value;
}

/// Lazily materialize one field path's column across every candidate
/// document, shared by every compiled program that depends on it.
fn fieldCells(scratch: std.mem.Allocator, cache: *std.StringHashMapUnmanaged([]const sql.Datum), documents: []const Json, path: []const u8) ![]const sql.Datum {
    if (cache.get(path)) |values| return values;
    const values = try scratch.alloc(sql.Datum, documents.len);
    for (documents, values) |document, *value| value.* = sql.Datum.fromJson(expr.member(document, path));
    try cache.put(scratch, path, values);
    return values;
}

/// Build one compiled program's row page, column by column: a `field`
/// dependency reads the stored document, a `seed` dependency reads the
/// precomputed projection object, and a `binding` dependency reads an
/// already-evaluated `compute` column. `indices` selects (and reorders)
/// which candidate rows participate (all candidates, or only accepted ones).
fn buildRows(scratch: std.mem.Allocator, indices: []const usize, documents: []const Json, seeds: ?[]const Json, binding_values: []const []const sql.Datum, cache: *std.StringHashMapUnmanaged([]const sql.Datum), dependencies: []const ec.Dependency) ![]const []const sql.Datum {
    const rows = try scratch.alloc([]sql.Datum, indices.len);
    for (rows) |*row| row.* = try scratch.alloc(sql.Datum, dependencies.len);
    for (dependencies, 0..) |dependency, column| switch (dependency) {
        .field => |path| {
            const values = try fieldCells(scratch, cache, documents, path);
            for (indices, 0..) |origin, k| rows[k][column] = values[origin];
        },
        .seed => |name| {
            const values = seeds orelse return error.InvalidFunctionExpression;
            for (indices, 0..) |origin, k| rows[k][column] = sql.Datum.fromJson(values[origin].object.get(name) orelse .null);
        },
        .binding => |index| {
            const values = binding_values[index];
            for (indices, 0..) |origin, k| rows[k][column] = values[origin];
        },
    };
    return rows;
}

fn aggregate(scratch: std.mem.Allocator, provider: d.DecisionProvider, compiled: ec.Compiled, documents: []const Json, seeds: ?[]const Json, binding_values: []const []const sql.Datum, cache: *std.StringHashMapUnmanaged([]const sql.Datum), indices: []const usize, limits: sql.EvalLimits, page: bool) !Json {
    var output = d.jsonObject();
    for (compiled.aggregations) |agg| {
        if (agg.page != page) continue;
        const rows = try buildRows(scratch, indices, documents, seeds, binding_values, cache, agg.expr.dependencies);
        const datums = try decision_eval.evaluateBatchWithLimits(scratch, provider, &agg.expr.program, rows, compiled.parameters, limits);
        var sum: f64 = 0;
        var count: usize = 0;
        var extreme: ?f64 = null;
        const minimum = std.mem.eql(u8, agg.kind, "min");
        const maximum = std.mem.eql(u8, agg.kind, "max");
        var buckets: std.StringArrayHashMapUnmanaged(struct { value: Json, count: usize }) = .empty;
        for (datums) |datum| {
            const value = try datumJson(datum);
            if (value == .null) continue;
            count += 1;
            if (std.mem.eql(u8, agg.kind, "terms")) {
                const key = try std.json.Stringify.valueAlloc(scratch, value, .{});
                const bucket = try buckets.getOrPut(scratch, key);
                if (!bucket.found_existing) bucket.value_ptr.* = .{ .value = value, .count = 0 };
                bucket.value_ptr.count += 1;
            } else if (!std.mem.eql(u8, agg.kind, "count")) {
                const number: f64 = switch (value) {
                    .integer => @as(f64, @floatFromInt(value.integer)),
                    .float => value.float,
                    else => return error.FunctionTypeMismatch,
                };
                if (minimum) {
                    extreme = @min(extreme orelse number, number);
                } else if (maximum) {
                    extreme = @max(extreme orelse number, number);
                } else {
                    sum += number;
                    if (!std.math.isFinite(sum)) return error.FunctionTypeMismatch;
                }
            }
        }
        if (std.mem.eql(u8, agg.kind, "terms")) {
            var array = std.json.Array.init(scratch);
            for (buckets.values()) |bucket| {
                var value = d.jsonObject();
                try d.put(scratch, &value, "key", bucket.value);
                try d.put(scratch, &value, "doc_count", .{ .integer = @intCast(bucket.count) });
                try array.append(value);
            }
            var entry = d.jsonObject();
            try d.put(scratch, &entry, "buckets", .{ .array = array });
            try d.put(scratch, &output, agg.name, entry);
        } else {
            const value: Json = if (std.mem.eql(u8, agg.kind, "count"))
                .{ .integer = @intCast(count) }
            else if (std.mem.eql(u8, agg.kind, "avg"))
                (if (count == 0) .null else .{ .float = sum / @as(f64, @floatFromInt(count)) })
            else if (minimum or maximum)
                (if (extreme) |value| .{ .float = value } else .null)
            else
                .{ .float = sum };
            try d.put(scratch, &output, agg.name, value);
        }
    }
    return output;
}

const RevokedGrant = struct {
    after_dispatch: ?*const std.atomic.Value(usize) = null,

    fn check(ptr: *anyopaque) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        if (self.after_dispatch) |calls| {
            if (calls.load(.monotonic) == 0) return;
        }
        return error.Forbidden;
    }

    fn attach(self: *@This(), request: types.SearchRequest) types.SearchRequest {
        var guarded = request;
        guarded.derived_release = types.SearchRequest.DerivedRelease.init(self, check);
        return guarded;
    }
};

test "decision functions candidate filtering sorting and aggregates reuse a named binding" {
    const a = std.testing.allocator;
    const Fake = struct {
        calls: std.atomic.Value(usize) = .init(0),
        fn decide(ptr: *anyopaque, alloc: std.mem.Allocator, body: []const u8, _: ?@import("antfly_inference_execution_context").RequestContext) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = self.calls.fetchAdd(1, .monotonic);
            const parsed = try std.json.parseFromSlice(Json, alloc, body, .{});
            defer parsed.deinit();
            const score: f64 = if (std.mem.eql(u8, parsed.value.object.get("input").?.string, "refund")) 0.9 else 0.1;
            return std.fmt.allocPrint(alloc, "{{\"model\":\"mock\",\"answers\":[{{\"name\":\"answer\",\"type\":\"predicate\",\"decision_method\":\"typed\",\"probability\":{d}}}],\"usage\":{{\"input_tokens\":2,\"output_tokens\":0}}}}", .{score});
        }
    };
    var fake: Fake = .{};
    var registry = @import("../common/provider_registry.zig").Registry.init(a);
    defer registry.deinit();
    try registry.registerDeciderConfig("local", .{ .provider = .antfly, .model = "mock" });
    const definition =
        \\{"scope":"candidates","candidate_count":3,"compute":{"p":{"call":"ai_probability","input":{"field":"body"},"statement":"Refund?","decider":"local"},"reused":{"ref":"p"}},"where":{"gte":[{"ref":"p"},{"literal":0.8}]},"order_by":[{"expression":{"ref":"reused"},"descending":true}],"aggregations":{"mean":{"type":"avg","expression":{"ref":"p"}}}}
    ;
    const hits = try a.alloc(types.SearchHit, 3);
    for (hits, 0..) |*hit, i| hit.* = .{ .id = try std.fmt.allocPrint(a, "{d}", .{i}), .score = 1, .stored_data = try a.dupe(u8, if (i == 0) "{\"body\":\"refund\"}" else if (i == 1) "{\"body\":\"other\"}" else "{\"body\":null}") };
    var result: types.SearchResult = .{ .alloc = a, .hits = hits, .total_hits = 50 };
    defer result.deinit();
    var meta = struct {
        evaluation_json: ?[]u8 = null,
    }{};
    defer if (meta.evaluation_json) |bytes| a.free(bytes);
    const options = struct {
        decision_registry: ?*const @import("../common/provider_registry.zig").Registry,
        reranker_runtime: ?*struct { io: std.Io, http: httpx.Client, providers: managed.ProviderRuntime } = null,
        backend_runtime: ?*@import("../storage/background_runtime.zig").BackendRuntime = null,
        secret_store: ?*@import("../common/secrets.zig").FileStore = null,
        antfly_provider: ?@import("../inference/managed_embedder.zig").AntflyProvider,
        inference_api_url: ?[]const u8 = null,
        source_table: []const u8 = "docs",
    }{ .decision_registry = &registry, .antfly_provider = .{ .ptr = &fake, .embed_dense_texts = undefined, .embed_sparse_texts = undefined, .decide_json = Fake.decide } };
    const req: types.SearchRequest = .{ .evaluation_json = definition, .evaluation_limit = 3, .limit = 1 };
    var revoked = RevokedGrant{};
    try std.testing.expectError(error.Forbidden, apply(a, revoked.attach(req), &result, &meta, options));
    try std.testing.expectEqual(@as(usize, 0), fake.calls.load(.monotonic));
    var during_call = RevokedGrant{ .after_dispatch = &fake.calls };
    try std.testing.expectError(error.Forbidden, apply(a, during_call.attach(req), &result, &meta, options));
    try std.testing.expect(fake.calls.load(.monotonic) > 0);
    try std.testing.expect(meta.evaluation_json == null);
    for (result.hits) |hit| try std.testing.expect(hit.computed_json == null);
    fake.calls.store(0, .monotonic);
    try apply(a, req, &result, &meta, options);
    try std.testing.expectEqual(@as(usize, 2), fake.calls.load(.monotonic));
    try std.testing.expectEqual(@as(usize, 1), result.hits.len);
    try std.testing.expectEqualStrings("0", result.hits[0].id);
    const computed = try std.json.parseFromSlice(Json, a, result.hits[0].computed_json.?, .{});
    defer computed.deinit();
    try std.testing.expectApproxEqAbs(@as(f64, 0.9), computed.value.object.get("reused").?.float, 0.001);
    const summary = try std.json.parseFromSlice(Json, a, meta.evaluation_json.?, .{});
    defer summary.deinit();
    try std.testing.expect(summary.value.object.get("truncated").?.bool);
    try std.testing.expectEqual(@as(i64, 3), summary.value.object.get("evaluated_rows").?.integer);
    try std.testing.expectApproxEqAbs(@as(f64, 0.9), summary.value.object.get("aggregations").?.object.get("mean").?.float, 0.001);
    var incomplete: types.SearchResult = .{ .alloc = a, .hits = &.{}, .total_hits = 10 };
    const matches = "{\"scope\":\"matches\",\"max_rows\":3,\"compute\":{\"x\":{\"literal\":1}}}";
    try std.testing.expectError(error.DecisionLimitExceeded, apply(a, .{ .evaluation_json = matches, .evaluation_limit = 3, .evaluation_matches = true }, &incomplete, &meta, options));
    const graph_hits = try a.alloc(types.SearchHit, 2);
    for (graph_hits, 0..) |*hit, i| hit.* = .{ .id = try std.fmt.allocPrint(a, "node{d}", .{i}), .stored_data = try a.dupe(u8, if (i == 0) "{\"title\":\"Public\",\"body\":\"refund\",\"_artifact_unit_fingerprint\":\"private\"}" else "{\"title\":\"Public\",\"body\":\"other\"}") };
    const graph_matches = try a.alloc(types.GraphPatternMatch, 2);
    for (graph_matches, 0..) |*match, i| {
        const bindings = try a.alloc(types.GraphPatternBinding, 1);
        bindings[0] = .{ .alias = try a.dupe(u8, "customer"), .node = .{ .key = try std.fmt.allocPrint(a, "node{d}", .{i}), .depth = 0, .distance = 0 } };
        match.* = .{ .bindings = bindings, .path = &.{} };
    }
    const graphs = try a.alloc(types.GraphSearchResult, 1);
    graphs[0] = .{ .name = try a.dupe(u8, "customers"), .matches = graph_matches, .hits = graph_hits, .total_hits = 2 };
    const base_hits = try a.alloc(types.SearchHit, 1);
    base_hits[0] = .{ .id = try a.dupe(u8, "base-offset-row") };
    var graph_result: types.SearchResult = .{ .alloc = a, .hits = base_hits, .total_hits = 9, .graph_results = graphs };
    defer graph_result.deinit();
    const graph_stage = "{\"graph_query\":\"customers\",\"scope\":\"matches\",\"max_rows\":2,\"compute\":{\"hidden\":{\"field\":\"customer.document._artifact_unit_fingerprint\"},\"p\":{\"call\":\"ai_probability\",\"input\":{\"field\":\"customer.document.body\"},\"statement\":\"Refund?\",\"decider\":\"local\"}},\"where\":{\"gte\":[{\"ref\":\"p\"},{\"literal\":0.8}]}}";
    const query = @import("../api/query_contract.zig");
    const body = try std.fmt.allocPrint(a, "{{\"limit\":2,\"graph_queries\":{{\"customers\":{{\"index\":\"graph\",\"match\":{{\"anchor\":\"customer\",\"nodes\":{{\"customer\":{{}}}},\"edges\":[]}},\"return\":{{\"bindings\":[\"customer\"],\"include_documents\":true,\"fields\":[\"title\"],\"limit\":2}}}}}},\"evaluate\":{s}}}", .{graph_stage});
    defer a.free(body);
    var request = try query.parseQueryRequest(a, null, "docs", body);
    defer request.deinit(a);
    const graph_query = request.req.graph_queries[0].query;
    try std.testing.expect(graph_query.defer_document_projection);
    try std.testing.expect(!graph_query.include_all_fields);
    const retrieval = graph_query.documentRetrievalQuery();
    try std.testing.expect(retrieval.include_all_fields);
    try std.testing.expectEqual(@as(usize, 0), retrieval.fields.len);
    request.req.limit = 1;
    try std.testing.expectError(error.Forbidden, apply(a, revoked.attach(request.req), &graph_result, &meta, options));
    try std.testing.expectEqual(@as(usize, 2), fake.calls.load(.monotonic));
    // Revoke after the inner relation was admitted but before publishing
    // the graph match documents and their corresponding summary.
    const PublicationGrant = struct {
        checks: usize = 0,
        cancel: ?*std.atomic.Value(bool) = null,

        fn check(ptr: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.checks += 1;
            if (self.checks < 3) return;
            if (self.cancel) |signal| signal.store(true, .release) else return error.Forbidden;
        }
    };
    var publication = PublicationGrant{};
    var local_graph = request.req;
    local_graph.evaluation_json =
        \\{"graph_query":"customers","scope":"matches","max_rows":2,"compute":{"title":{"field":"customer.document.title"}}}
    ;
    local_graph.derived_release = types.SearchRequest.DerivedRelease.init(&publication, PublicationGrant.check);
    const previous_summary = meta.evaluation_json.?;
    local_graph.execution_deadline_ns = 0;
    try std.testing.expectError(error.Timeout, apply(a, local_graph, &graph_result, &meta, options));
    try std.testing.expectEqual(@as(usize, 0), publication.checks);
    local_graph.execution_deadline_ns = null;
    try std.testing.expectError(error.Forbidden, apply(a, local_graph, &graph_result, &meta, options));
    try std.testing.expect(meta.evaluation_json.?.ptr == previous_summary.ptr);
    try std.testing.expectEqual(@as(usize, 2), graphs[0].matches.len);
    for (graphs[0].matches) |match| try std.testing.expect(match.computed_json == null);
    // A successful final grant can race cancellation while the graph's
    // replacement rows and aggregate metadata are still privately staged.
    var cancelled = std.atomic.Value(bool).init(false);
    publication = .{ .cancel = &cancelled };
    local_graph.cancellation = types.CancellationToken.fromAtomic(&cancelled);
    try std.testing.expectError(error.Cancelled, apply(a, local_graph, &graph_result, &meta, options));
    try std.testing.expect(cancelled.load(.acquire));
    try std.testing.expect(meta.evaluation_json.?.ptr == previous_summary.ptr);
    try std.testing.expect(graphs[0].matches.ptr == graph_matches.ptr);
    try std.testing.expectEqual(@as(usize, 2), graphs[0].matches.len);
    for (graphs[0].matches) |match| try std.testing.expect(match.computed_json == null);
    try apply(a, request.req, &graph_result, &meta, options);
    try std.testing.expectEqual(@as(usize, 1), graph_result.hits.len);
    try std.testing.expectEqualStrings("base-offset-row", graph_result.hits[0].id);
    try std.testing.expectEqual(@as(u32, 9), graph_result.total_hits);

    var encoded = try query.encodeQueryResponses(a, "docs", request.req, .{ .evaluation_json = meta.evaluation_json }, graph_result);
    defer encoded.deinit(a);
    const wire = try std.json.parseFromSlice(Json, a, encoded.json, .{});
    defer wire.deinit();
    const graph_wire = wire.value.object.get("responses").?.array.items[0].object.get("graph_results").?.object.get("customers").?;
    const document = graph_wire.object.get("rows").?.array.items[0].object.get("customer").?.object.get("document").?;
    try std.testing.expect(document.object.contains("title"));
    try std.testing.expect(!document.object.contains("body"));
    try std.testing.expect(graph_wire.object.get("computed").?.array.items[0].object.contains("p"));
    try std.testing.expect(graph_wire.object.get("computed").?.array.items[0].object.get("hidden").? == .null);
    try std.testing.expectEqual(@as(usize, 1), graphs[0].matches.len);
    try std.testing.expectEqualStrings("node0", graphs[0].matches[0].bindings[0].node.key);
    try std.testing.expect(graphs[0].matches[0].computed_json != null);

    // Direct calls in each stage form one wave, independent of row count.
    const direct_hits = try a.alloc(types.SearchHit, 4);
    for (direct_hits, 0..) |*hit, i| hit.* = .{ .id = try std.fmt.allocPrint(a, "direct{d}", .{i}), .stored_data = try std.fmt.allocPrint(a, "{{\"body\":\"refund\",\"ordinal\":{d}}}", .{i}) };
    var direct_result: types.SearchResult = .{ .alloc = a, .hits = direct_hits, .total_hits = 4 };
    defer direct_result.deinit();
    const direct_stage =
        \\{"scope":"candidates","candidate_count":4,"compute":{"x":{"literal":1}},"where":{"gte":[{"call":"ai_probability","input":{"field":"body"},"statement":"Refund?","decider":"local"},{"literal":0.8}]},"order_by":[{"expression":{"call":"ai_probability","input":{"field":"body"},"statement":"Refund?","decider":"local"}}],"aggregations":{"largest":{"type":"max","expression":{"literal":1e308}},"literal":{"type":"avg","expression":{"call":"ai_probability","input":{"field":"body"},"statement":"Refund?","decider":"local"}}}}
    ;
    try apply(a, .{ .evaluation_json = direct_stage, .evaluation_limit = 4, .limit = 4 }, &direct_result, &meta, options);
    const direct_summary = try std.json.parseFromSlice(Json, a, meta.evaluation_json.?, .{});
    defer direct_summary.deinit();
    const largest = try std.json.parseFromValue(f64, a, direct_summary.value.object.get("aggregations").?.object.get("largest").?, .{});
    defer largest.deinit();
    try std.testing.expectEqual(@as(f64, 1e308), largest.value);
    try std.testing.expectEqual(@as(i64, 3), direct_summary.value.object.get("batches").?.integer);
    try std.testing.expectApproxEqAbs(@as(f64, 0.9), direct_summary.value.object.get("aggregations").?.object.get("literal").?.float, 0.001);
    try std.testing.expectEqual(@as(usize, 4), direct_result.hits.len);

    const LastHit = struct {
        pub fn apply(_: @This(), window: *types.SearchResult) !void {
            const page = try window.alloc.alloc(types.SearchHit, 1);
            page[0] = window.hits[window.hits.len - 1];
            for (window.hits[0 .. window.hits.len - 1]) |*hit| hit.deinit(window.alloc);
            window.alloc.free(window.hits);
            window.hits = page;
        }
    };
    const page_stage =
        \\{"scope":"candidates","candidate_count":4,"compute":{"row":{"field":"ordinal"}},"aggregations":{"page":{"scope":"hits","type":"sum","expression":{"ref":"row"}}}}
    ;
    // A local-only projection can lose permission while a downstream stage
    // owns a pruned page, without any provider callback to detect it.
    const RevokeOnPage = struct {
        denied: bool = false,

        fn check(ptr: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.denied) return error.Forbidden;
        }

        pub fn apply(self: *@This(), window: *types.SearchResult) !void {
            try (LastHit{}).apply(window);
            self.denied = true;
        }
    };
    var guard = RevokeOnPage{};
    const prior = meta.evaluation_json.?;
    const prior_hits = direct_result.hits;
    try std.testing.expectError(error.Forbidden, applyWithFinalizer(a, .{
        .evaluation_json = page_stage,
        .evaluation_limit = 4,
        .limit = 4,
        .derived_release = types.SearchRequest.DerivedRelease.init(&guard, RevokeOnPage.check),
    }, &direct_result, &meta, options, &guard));
    try std.testing.expect(guard.denied);
    try std.testing.expect(meta.evaluation_json.?.ptr == prior.ptr);
    try std.testing.expect(direct_result.hits.ptr == prior_hits.ptr);
    try std.testing.expectEqual(@as(usize, 4), direct_result.hits.len);
    // The same three boundaries surround admission, page finalization and
    // publication when the finalizer consumes and replaces the hit window.
    cancelled.store(false, .release);
    publication = .{ .cancel = &cancelled };
    try std.testing.expectError(error.Cancelled, applyWithFinalizer(a, .{
        .evaluation_json = page_stage,
        .evaluation_limit = 4,
        .limit = 4,
        .derived_release = types.SearchRequest.DerivedRelease.init(&publication, PublicationGrant.check),
        .cancellation = types.CancellationToken.fromAtomic(&cancelled),
    }, &direct_result, &meta, options, LastHit{}));
    try std.testing.expect(cancelled.load(.acquire));
    try std.testing.expect(meta.evaluation_json.?.ptr == prior.ptr);
    try std.testing.expect(direct_result.hits.ptr == prior_hits.ptr);
    try std.testing.expectEqual(@as(usize, 4), direct_result.hits.len);
    try applyWithFinalizer(a, .{ .evaluation_json = page_stage, .evaluation_limit = 4, .limit = 4 }, &direct_result, &meta, options, LastHit{});
    const page_summary = try std.json.parseFromSlice(Json, a, meta.evaluation_json.?, .{});
    defer page_summary.deinit();
    const page_sum = try std.json.parseFromValue(f64, a, page_summary.value.object.get("aggregations").?.object.get("page").?, .{});
    defer page_sum.deinit();
    try std.testing.expectEqual(@as(f64, 3), page_sum.value);
    var local_options = options;
    local_options.decision_registry = null;
    local_options.antfly_provider = null;
    const local_stage = "{\"scope\":\"candidates\",\"candidate_count\":1,\"compute\":{\"value\":{\"literal\":null}},\"where\":{\"is_null\":{\"ref\":\"value\"}}}";
    try apply(a, .{ .evaluation_json = local_stage, .evaluation_limit = 1, .limit = 1 }, &result, &meta, local_options);
    try std.testing.expectEqual(@as(usize, 1), result.hits.len);
    try std.testing.expectEqual(@as(usize, 16), fake.calls.load(.monotonic));
}

test "decision functions expression documents hide storage revision markers" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const document = try publicExpressionDocument(a,
        \\{"body":"public","_artifact_unit_fingerprint":"private","_hierarchy_unit_revision_token":"private"}
    );
    try std.testing.expect(document.object.contains("body"));
    const stage =
        \\{"scope":"candidates","candidate_count":1,"compute":{"artifact":{"field":"_artifact_unit_fingerprint"},"revision":{"field":"_hierarchy_unit_revision_token"},"public":{"field":"body"}}}
    ;
    const plan = try expr.Plan.parse(a, try std.json.parseFromSliceLeaky(Json, a, stage, .{}));
    var field_cache: std.StringHashMapUnmanaged([]const sql.Datum) = .empty;
    const documents = [_]Json{document};
    const indices = [_]usize{0};
    const binding_values = try a.alloc([]const sql.Datum, plan.compiled.bindings.len);
    for (plan.compiled.bindings, 0..) |binding_entry, i| {
        const rows = try buildRows(a, &indices, &documents, null, binding_values, &field_cache, binding_entry.dependencies);
        binding_values[i] = try decision_eval.evaluateBatchWithLimits(a, null, &binding_entry.program, rows, plan.compiled.parameters, .{});
    }
    try std.testing.expect(binding_values[0][0].sql_null);
    try std.testing.expect(binding_values[1][0].sql_null);
    try std.testing.expectEqualStrings("public", binding_values[2][0].value.string);
}

test "decision functions query evaluations reuse the supplied provider transport for named embeddings" {
    const a = std.testing.allocator;
    var threaded = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer threaded.deinit();
    const io = threaded.io();
    var providers = managed.ProviderRuntime.init(a, io);
    defer providers.deinit();
    const response = "{\"data\":[{\"index\":0,\"embedding\":[1,0]},{\"index\":1,\"embedding\":[0,1]},{\"index\":2,\"embedding\":[1,0]}]}";
    var server = try httpx.TestServer.start(a, io, &.{.{ .method = .POST, .path = "/v1/embeddings", .respond = .{ .body = response } }});
    defer server.deinit();
    const Fixture = struct {
        fn serve(s: *httpx.TestServer) void {
            while (true) s.handleOne() catch return;
        }
    };
    var group = std.Io.Group.init;
    defer group.cancel(io);
    try group.concurrent(io, Fixture.serve, .{&server});
    const url = try a.dupe(u8, server.baseUrl());
    defer a.free(url);
    var registry = @import("../common/provider_registry.zig").Registry.init(a);
    defer registry.deinit();
    try registry.registerEmbedderConfig("dense", .{ .provider = .openai, .url = url, .api_key = "fixture", .model = "test", .dimensions = 2 });
    try registry.registerDeciderConfig("routing", .{ .decision_method = .embedding_similarity, .embedder = "dense", .embedding_options = .{ .dimensions = 2 } });
    const definition =
        \\{"scope":"candidates","candidate_count":1,"compute":{"route":{"call":"ai_choice","input":{"field":"body"},"instructions":"Route","criteria":{"a":"account","b":"billing"},"decider":"routing"}}}
    ;
    const options = .{
        .provider_runtime = &providers,
        .reranker_runtime = @as(?*struct { providers: managed.ProviderRuntime }, null),
        .backend_runtime = @as(?*@import("../storage/background_runtime.zig").BackendRuntime, null),
        .decision_registry = @as(?*const @import("../common/provider_registry.zig").Registry, &registry),
        .source_table = "docs",
        .secret_store = null,
        .antfly_provider = null,
        .inference_api_url = null,
    };
    var shared_client: ?*httpx.Client = null;
    for (0..3) |iteration| {
        const hits = try a.alloc(types.SearchHit, 1);
        hits[0] = .{ .id = try a.dupe(u8, "row"), .stored_data = try a.dupe(u8, "{\"body\":\"account\"}") };
        var result: types.SearchResult = .{ .alloc = a, .hits = hits, .total_hits = 1 };
        defer result.deinit();
        var meta = struct { evaluation_json: ?[]u8 = null }{};
        defer if (meta.evaluation_json) |bytes| a.free(bytes);
        const request: types.SearchRequest = .{ .evaluation_json = definition, .evaluation_limit = 1, .limit = 1 };
        if (iteration == 0) {
            var revoked = RevokedGrant{};
            try std.testing.expectError(error.Forbidden, apply(a, revoked.attach(request), &result, &meta, options));
            try std.testing.expect(result.hits[0].computed_json == null);
        }
        if (iteration == 2) {
            // A per-query ManagedEmbedder with its own pool would ignore this
            // service policy and incorrectly accept the third response.
            shared_client.?.config.max_response_size = 1;
            try std.testing.expectError(error.ResponseTooLarge, apply(a, request, &result, &meta, options));
            continue;
        }
        try apply(a, request, &result, &meta, options);
        const computed = try std.json.parseFromSlice(Json, a, result.hits[0].computed_json.?, .{});
        defer computed.deinit();
        try std.testing.expectEqualStrings("a", computed.value.object.get("route").?.string);
        const client = providers.http_client.load(.acquire) orelse return error.TestUnexpectedResult;
        if (shared_client) |previous| try std.testing.expect(previous == client);
        shared_client = client;
    }
}
