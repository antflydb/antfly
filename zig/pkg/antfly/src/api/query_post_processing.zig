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

//! Query result transforms shared by local and remote execution, independent
//! of routing, replication, and physical storage coordination.
const std = @import("std");
const builtin = @import("builtin");
const local = @import("antfly_local_sources");
const db_mod = local.storage_db_control_root;
const query_api = local.api_query;
const common_secrets = local.common_secrets;
const managed_embedder = local.inference_managed_embedder;
const remote_capabilities = @import("antfly_inference_remote_capabilities");
const execution_context = @import("antfly_inference_execution_context");
const inference_request_context = execution_context;
const scraping = @import("antfly_scraping");
const httpx = @import("httpx");
const platform_time = @import("antfly_platform").time;
const checkQueryDeadline = local.api_local_query_contract.checkQueryDeadline;
const reranking_runtime = @import("../reranking/mod.zig");
const template_mod = local.template;
const template_remote = if (builtin.os.tag == .freestanding)
    local.storage_db_template_remote_stub
else
    local.template_remote;

pub const ManagedReadRuntimeConfig = struct {
    backend_runtime: ?*db_mod.background_runtime.BackendRuntime = null,
    provider_runtime: ?*managed_embedder.ProviderRuntime = null,
    antfly_provider: ?managed_embedder.AntflyProvider = null,
    decision_registry: ?*const @import("antfly_local_sources").common_provider_registry.Registry = null,
    inference_api_url: ?[]const u8 = null,
    /// Unresolved node credential for `inference_api_url`; see
    /// `reranking_runtime.Options.inference_api_key`.
    inference_api_key: ?[]const u8 = null,
    secret_store: ?*common_secrets.FileStore = null,
    reranker_runtime: ?*reranking_runtime.Runtime = null,
    remote_content: ?*const scraping.RemoteContentConfig = null,
    remote_capability_cache: ?*remote_capabilities.Cache = null,
    /// Reads published graph metric scores for a window of hits, for a
    /// graph metric blend placed after another rerank stage.
    graph_metric_scores: ?GraphMetricScoreReader = null,
    /// Aggregates a relation's members (`aggregations.<name>.from`).
    relation_aggregations: ?RelationAggregationReader = null,
    source_table: []const u8 = "",

    pub fn forTable(self: ManagedReadRuntimeConfig, table_name: []const u8) ManagedReadRuntimeConfig {
        var routed = self;
        routed.source_table = table_name;
        return routed;
    }
};

pub const GraphMetricScoreReader = struct {
    ctx: *anyopaque,
    /// Returns one score per id, null when the node has none; also the
    /// published generation the scores came from.
    read: *const fn (ctx: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, req: db_mod.types.SearchRequest, result: *const db_mod.types.SearchResult, ids: []const []const u8) anyerror!GraphMetricScores,
};

pub const RelationAggregationReader = struct {
    ctx: *anyopaque,
    /// Runs `aggregations_json` over the selected rows in relation order.
    read: *const fn (ctx: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, req: db_mod.types.SearchRequest, result: *const db_mod.types.SearchResult, rows: db_mod.types.RelationMembers.View, aggregations_json: []const u8) anyerror![]db_mod.aggregations.SearchAggregationResult,
};

pub const GraphMetricScores = struct {
    scores: []?f64,
    published_generation: u64 = 0,
    status: ?db_mod.types.GraphMetricStatus = null,
};

pub fn applyQueryPostProcessing(
    alloc: std.mem.Allocator,
    req: db_mod.types.SearchRequest,
    result: *db_mod.types.SearchResult,
    meta: *query_api.QueryResponseMeta,
    runtime_cfg: ManagedReadRuntimeConfig,
) !void {
    try applyHitPostProcessing(alloc, req, result, meta, runtime_cfg);
    try applyGraphPostProcessing(alloc, req, result, meta, runtime_cfg);
}

/// Finalize the retrieval page before graph result references consume it.
/// Graph-scoped evaluation depends on traversal output and runs separately.
pub fn applyHitPostProcessing(
    alloc: std.mem.Allocator,
    req: db_mod.types.SearchRequest,
    result: *db_mod.types.SearchResult,
    meta: *query_api.QueryResponseMeta,
    runtime_cfg: ManagedReadRuntimeConfig,
) !void {
    // The rerank stages in the request's order; a graph metric blend that
    // comes first already ran inside retrieval, unless retrieval fused
    // globally and left it to the coordinator.
    var stage_buf: [3]db_mod.types.RerankStage = undefined;
    var hit_req = req;
    if (req.evaluation_graph) hit_req.evaluation_limit = 0;
    var stages = req.rerank_order.present(hit_req, &stage_buf);
    var window_buf: [3]u32 = undefined;
    var windows = req.rerank_order.windows(hit_req, &window_buf);
    const graph_applied = stages.len > 0 and stages[0] == .graph_metric and req.rerank_order.graphMetricInRetrieval(hit_req);
    if (graph_applied) {
        stages = stages[1..];
        windows = windows[1..];
    }
    // Relations aggregations read: the fused window as retrieval returned it,
    // and the candidates `post_filter` and paging narrow.
    const relations = req.relation_aggregation_sources;
    if (relations.fused) try result.recordRelationMembers("$fused_results", result.hits);
    const keeps_window = req.relationAggregationsNeedWindow();
    if (stages.len == 0 and !keeps_window and (req.pruner == null or result.hits.len == 0)) return;
    const query_eval = @import("antfly_local_sources").functions_query_eval;
    // Hits after the last model stage that it did not score stay unpruned.
    var candidate_count = result.hits.len;
    for (stages, 0..) |stage, position| {
        const last = position + 1 == stages.len;
        // A later stage reranks only the top of its predecessor's output.
        if (position > 0 or graph_applied) try narrowToStageWindow(alloc, result, windows[position]);
        switch (stage) {
            .model => if (result.hits.len > 0) {
                candidate_count = try applyReranker(alloc, withModelWindow(req, windows[position]), result, meta, runtime_cfg);
            },
            .graph_metric => if (result.hits.len > 0) {
                try applyGraphMetricStage(alloc, req, result, runtime_cfg);
                candidate_count = result.hits.len;
            },
            .evaluate => {
                try local.api_query_response.checkCoordinator(&req);
                if (relations.candidates) try result.recordRelationMembers("$candidates", result.hits);
                if (last) {
                    // Evaluation pages its own output and reports the window.
                    try query_eval.apply(alloc, req, result, meta, runtime_cfg);
                    return checkQueryDeadline(req);
                }
                var window = req;
                window.offset = 0;
                window.limit = @intCast(@min(result.hits.len, std.math.maxInt(u32)));
                try query_eval.applyWithFinalizer(alloc, window, result, meta, runtime_cfg, RemainingHitStages{
                    .alloc = alloc,
                    .req = req,
                    .meta = meta,
                    .config = runtime_cfg,
                    .stages = stages[position + 1 ..],
                    .windows = windows[position + 1 ..],
                });
                return checkQueryDeadline(req);
            },
        }
    }
    if (relations.candidates) try result.recordRelationMembers("$candidates", result.hits);
    const pruned_count = pruneSearchHitPrefix(req, result.hits[0..@min(candidate_count, result.hits.len)]).len;
    try pageSearchHitsAfterScoreTransforms(alloc, result, pruned_count, req.offset, req.limit);
}

const RemainingHitStages = struct {
    alloc: std.mem.Allocator,
    req: db_mod.types.SearchRequest,
    meta: *query_api.QueryResponseMeta,
    config: ManagedReadRuntimeConfig,
    stages: []const db_mod.types.RerankStage,
    windows: []const u32,

    pub fn apply(self: @This(), result: *db_mod.types.SearchResult) !void {
        var count = result.hits.len;
        for (self.stages, self.windows) |stage, window| {
            if (result.hits.len == 0) break;
            try narrowToStageWindow(self.alloc, result, window);
            count = @min(count, result.hits.len);
            switch (stage) {
                .model => count = try applyReranker(self.alloc, withModelWindow(self.req, window), result, self.meta, self.config),
                .graph_metric => {
                    try applyGraphMetricStage(self.alloc, self.req, result, self.config);
                    count = result.hits.len;
                },
                .evaluate => unreachable,
            }
        }
        const kept = pruneSearchHitPrefix(self.req, result.hits[0..count]).len;
        try pageSearchHitsAfterScoreTransforms(self.alloc, result, kept, self.req.offset, self.req.limit);
    }
};

/// A model stage without its own `candidate_count` reranks its whole window.
fn withModelWindow(req: db_mod.types.SearchRequest, window: u32) db_mod.types.SearchRequest {
    var staged = req;
    if (staged.reranker) |*cfg| {
        if (cfg.candidate_count == null) cfg.candidate_count = @intCast(window);
    }
    return staged;
}

/// Drops the hits past a stage's window; earlier stages ordered them.
fn narrowToStageWindow(alloc: std.mem.Allocator, result: *db_mod.types.SearchResult, window: u32) !void {
    if (result.hits.len <= window) return;
    try pageSearchHitsAfterScoreTransforms(alloc, result, window, 0, window);
}

/// The graph metric blend at the coordinator: published metric scores for
/// the current window, blended exactly as retrieval blends them, reordered
/// without cutting the page (later stages and paging do that).
fn applyGraphMetricStage(
    alloc: std.mem.Allocator,
    req: db_mod.types.SearchRequest,
    result: *db_mod.types.SearchResult,
    runtime_cfg: ManagedReadRuntimeConfig,
) !void {
    const rerank = req.graph_metric_rerank orelse return;
    const reader = runtime_cfg.graph_metric_scores orelse return error.UnsupportedQueryRequest;
    const ids = try alloc.alloc([]const u8, result.hits.len);
    defer alloc.free(ids);
    for (result.hits, ids) |hit, *id| id.* = hit.id;
    // Either side of a blocking owner read can observe a new grant revision.
    try local.api_query_response.checkCoordinator(&req);
    var read = reader.read(reader.ctx, result.alloc, runtime_cfg.source_table, req, result, ids) catch |err|
        return local.api_query_response.coordinatorFailure(&req, err);
    defer result.alloc.free(read.scores);
    errdefer if (read.status) |*status| status.deinit(result.alloc);
    try local.api_query_response.checkCoordinator(&req);
    const blend = db_mod.graph_metric_rerank;
    const selected = try blend.selectPageAlloc(alloc, result.hits, read.scores, .{
        .base_weight = rerank.base_weight,
        .metric_weight = rerank.weight,
        .missing_score = rerank.missing_score,
    }, 0, @intCast(result.hits.len));
    defer alloc.free(selected);
    const reordered = try result.alloc.alloc(db_mod.types.SearchHit, selected.len);
    var initialized: usize = 0;
    errdefer {
        for (reordered[0..initialized]) |*hit| if (hit.score_details) |*details| details.deinit(result.alloc);
        result.alloc.free(reordered);
    }
    for (selected, reordered) |selection, *out| {
        var hit = result.hits[selection.original_index];
        const index_name = try result.alloc.dupe(u8, rerank.index_name);
        errdefer result.alloc.free(index_name);
        const metric_name = try result.alloc.dupe(u8, rerank.metric_name);
        hit.score_details = .{
            .index_name = index_name,
            .metric_name = metric_name,
            .base_score = selection.base_score,
            .base_weight = rerank.base_weight,
            .metric_score = selection.metric_score,
            .metric_score_used = selection.metric_score_used,
            .metric_weight = rerank.weight,
            .missing_score_used = selection.metric_score == null,
            .final_score = selection.final_score,
            .published_generation = read.published_generation,
        };
        hit.score = selection.final_score;
        out.* = hit;
        initialized += 1;
    }
    // Scoring and ordering can outlive the grant observed at owner return.
    // Until this point the old page still owns every original detail.
    try local.api_query_response.checkCoordinator(&req);
    for (result.hits) |*hit| if (hit.score_details) |*details| details.deinit(result.alloc);
    // Every hit is selected (the window is the whole result), so the moved
    // hits own all the memory the old slice held.
    result.alloc.free(result.hits);
    result.hits = reordered;
    if (result.graph_metric_rerank_status) |*status| status.deinit(result.alloc);
    result.graph_metric_rerank_status = read.status;
}

/// Evaluate graph bindings only after their named graph results exist.
pub fn applyGraphPostProcessing(
    alloc: std.mem.Allocator,
    req: db_mod.types.SearchRequest,
    result: *db_mod.types.SearchResult,
    meta: *query_api.QueryResponseMeta,
    runtime_cfg: ManagedReadRuntimeConfig,
) !void {
    if (req.evaluation_limit > 0 and req.evaluation_graph) {
        // Pure and empty graph expressions may not call a provider at all.
        try local.api_query_response.checkCoordinator(&req);
        try local.functions_query_eval.apply(alloc, req, result, meta, runtime_cfg);
        try checkQueryDeadline(req);
    }
    try applyRelationAggregations(alloc, req, result, meta, runtime_cfg);
}

/// `aggregations.<name>.from`: each relation's members aggregate with the
/// ordinary engine, one read per relation, after the page and the graph
/// results exist. `$hits` is the returned page; `$graph.<name>` its nodes in
/// this table; the others were captured where they exist.
pub fn applyRelationAggregations(
    alloc: std.mem.Allocator,
    req: db_mod.types.SearchRequest,
    result: *db_mod.types.SearchResult,
    meta: *query_api.QueryResponseMeta,
    runtime_cfg: ManagedReadRuntimeConfig,
) !void {
    if (req.relation_aggregations_json.len == 0) return;
    try checkQueryDeadline(req);
    const reader = runtime_cfg.relation_aggregations orelse return error.UnsupportedQueryRequest;
    var arena_state = std.heap.ArenaAllocator.init(alloc);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const parsed = try std.json.parseFromSliceLeaky(std.json.Value, arena, req.relation_aggregations_json, .{});
    // Group the aggregations by relation, in request order.
    var groups = std.StringArrayHashMapUnmanaged(std.json.ObjectMap).empty;
    var it = parsed.object.iterator();
    while (it.next()) |entry| {
        const from = entry.value_ptr.object.get("from").?.string;
        const group = try groups.getOrPut(arena, from);
        if (!group.found_existing) group.value_ptr.* = .empty;
        try group.value_ptr.put(arena, entry.key_ptr.*, entry.value_ptr.object.get("aggregation").?);
    }
    // Each relation is a separate owner read. A later denial invalidates
    // the entire derived result, including previously read graph groups.
    const Aggregate = db_mod.aggregations.SearchAggregationResult;
    const batches = try arena.alloc([]Aggregate, groups.count());
    var ready: usize = 0;
    var total = meta.aggregation_results.len;
    errdefer for (batches[0..ready]) |batch| db_mod.aggregations.deinitResults(alloc, batch);
    for (groups.keys(), groups.values()) |from, aggregations| {
        try checkQueryDeadline(req);
        const rows = try relationRowsAlloc(arena, from, result, runtime_cfg.source_table);
        const aggregations_json = try std.json.Stringify.valueAlloc(arena, std.json.Value{ .object = aggregations }, .{});
        try local.api_query_response.checkCoordinator(&req);
        const read = reader.read(reader.ctx, alloc, runtime_cfg.source_table, req, result, rows, aggregations_json) catch |err|
            return local.api_query_response.coordinatorFailure(&req, err);
        batches[ready] = read;
        ready += 1;
        try local.api_query_response.checkCoordinator(&req);
        total = try std.math.add(usize, total, read.len);
    }
    if (total == meta.aggregation_results.len) return;

    const combined = try alloc.alloc(Aggregate, total);
    errdefer alloc.free(combined);
    var offset = meta.aggregation_results.len;
    @memcpy(combined[0..offset], meta.aggregation_results);
    for (batches) |batch| {
        @memcpy(combined[offset..][0..batch.len], batch);
        offset += batch.len;
    }
    try local.api_query_response.checkCoordinator(&req);
    for (batches) |batch| if (batch.len > 0) alloc.free(batch);
    if (meta.aggregation_results.len > 0) alloc.free(meta.aggregation_results);
    meta.aggregation_results = combined;
}

fn relationRowsAlloc(arena: std.mem.Allocator, from: []const u8, result: *const db_mod.types.SearchResult, source_table: []const u8) !db_mod.types.RelationMembers.View {
    if (std.mem.eql(u8, from, "$query_results")) {
        const ids = try arena.alloc([]const u8, result.hits.len);
        for (result.hits, ids) |hit, *id| id.* = hit.id;
        return .{ .ids = ids, .artifacts = try db_mod.types.RelationMembers.artifactMask(arena, result.hits) };
    }
    if (std.mem.startsWith(u8, from, "$graph_results.")) {
        const name = from["$graph_results.".len..];
        for (result.graph_results) |graph| {
            if (!std.mem.eql(u8, graph.name, name)) continue;
            var ids = std.ArrayListUnmanaged([]const u8).empty;
            for (graph.nodes) |node| {
                // Nodes in other tables are not this table's documents.
                if (node.table) |table| if (!std.mem.eql(u8, table, source_table)) continue;
                try ids.append(arena, node.key);
            }
            return .{ .ids = ids.items };
        }
        return error.InvalidQueryRequest;
    }
    for (result.relation_members) |members| if (std.mem.eql(u8, members.name, from))
        return .{ .ids = members.ids, .artifacts = members.artifacts };
    return error.UnsupportedQueryRequest;
}

fn resolveQueryReranker(
    arena: std.mem.Allocator,
    req: db_mod.types.SearchRequest,
    cfg: *reranking_runtime.Config,
) !?local.inference_connection_runtime.ResolvedInferenceConnection {
    const reference = (try local.common_config.InferenceModelReference.parse(cfg.model)) orelse return null;
    const binding = req.inference_binding orelse return error.ConnectionNotFound;
    const connection = try local.common_config.resolveInferenceConnection(
        binding.connections,
        reference.connection,
        "models.rerank",
    );
    if (!std.mem.eql(u8, connection.provider, @tagName(cfg.provider))) return error.InvalidRerankerConfig;
    if (cfg.url.len != 0 or cfg.api_key != null or cfg.account_id != null or
        cfg.gateway_id != null or cfg.project_id.len != 0 or cfg.credentials_path.len != 0)
        return error.InvalidRerankerConfig;

    cfg.model = reference.model;
    cfg.api_key = connection.api_key;
    cfg.account_id = connection.account_id;
    cfg.gateway_id = connection.gateway_id;
    cfg.project_id = connection.project_id orelse "";
    cfg.credentials_path = connection.credentials_path orelse "";
    cfg.url = if (connection.url) |url| url else switch (cfg.provider) {
        .antfly => return error.InvalidRerankerConfig,
        .cloudflare => try @import("antfly_reranking").cloudflare.nativeUrl(
            arena,
            cfg.account_id orelse return error.InvalidRerankerConfig,
            cfg.model,
        ),
        .cohere, .vertex => cfg.defaultedUrl(),
    };
    try cfg.validate();
    return .{ .reference = reference, .config = connection };
}

pub fn applyReranker(
    alloc: std.mem.Allocator,
    req: db_mod.types.SearchRequest,
    result: *db_mod.types.SearchResult,
    meta: *query_api.QueryResponseMeta,
    runtime_cfg: ManagedReadRuntimeConfig,
) !usize {
    var cfg = req.reranker orelse return 0;
    var policy_arena = std.heap.ArenaAllocator.init(alloc);
    defer policy_arena.deinit();
    const connection = resolveQueryReranker(policy_arena.allocator(), req, &cfg) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidQueryRequest,
    };
    if (req.reranker_query_text.len == 0) return error.UnsupportedQueryRequest;
    try local.api_query_response.checkCoordinator(&req);

    const output_limit = req.limit;
    const rerank_count = rerankerCandidateCount(result.hits.len, cfg.candidate_count, req.offset, output_limit);

    var inference_lane: ?db_mod.background_runtime.BackendRuntime.InferenceLaneLease = null;
    defer if (inference_lane) |*lease| lease.release();
    var fallback_io: ?std.Io.Threaded = null;
    defer if (fallback_io) |*io_impl| io_impl.deinit();
    const io = if (runtime_cfg.reranker_runtime) |runtime|
        runtime.io
    else if (runtime_cfg.backend_runtime) |backend| blk: {
        inference_lane = try backend.acquireInferenceLane();
        break :blk inference_lane.?.io();
    } else blk: {
        fallback_io = std.Io.Threaded.init(std.heap.page_allocator, .{});
        break :blk fallback_io.?.io();
    };

    var fallback_http: ?httpx.Client = null;
    defer if (fallback_http) |*http| http.deinit();
    const http = if (connection) |resolved| blk: {
        const binding = req.inference_binding.?;
        fallback_http = try local.inference_connection_runtime.client(policy_arena.allocator(), alloc, io, resolved, cfg.url, "rerank", .{
            .principal = binding.principal,
            .metadata_json = binding.metadata_json,
            .secret_store = runtime_cfg.secret_store,
            .max_response_bytes = 4 << 20,
        });
        break :blk &fallback_http.?;
    } else if (runtime_cfg.reranker_runtime) |runtime|
        &runtime.http
    else blk: {
        fallback_http = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
        break :blk &fallback_http.?;
    };
    const inference_context = inference_request_context.RequestContext{
        .io = io,
        .deadline_ns = req.execution_deadline_ns,
        .cancellation = req.cancellation,
    };
    var admission_lease: ?reranking_runtime.AdmissionLease = if (runtime_cfg.reranker_runtime) |runtime|
        try runtime.acquire(inference_context)
    else
        null;
    defer if (admission_lease) |*lease| lease.release();
    const rerank_start_ns = platform_time.monotonicNs();

    const doc_template = if (cfg.template.len > 0)
        try alloc.dupe(u8, cfg.template)
    else
        try std.fmt.allocPrint(alloc, "{{{{{s}}}}}", .{cfg.field});
    defer alloc.free(doc_template);

    var documents = try RerankerDocuments.init(alloc, rerank_count);
    defer documents.deinit();
    const Gate = local.api_query_response.ProviderAdmission;
    var gate = Gate{
        .release = req.derived_release,
        .deadline_ns = req.execution_deadline_ns,
        .cancellation = req.cancellation,
    };
    var render_config = rerankerRenderConfig(runtime_cfg, req, io);
    if (comptime @hasField(template_remote.RenderConfig, "fetch_guard")) {
        if (gate.release != null) render_config.fetch_guard = .{ .ptr = &gate, .check = Gate.check };
    }
    const candidates = result.hits[0..rerank_count];
    const slots = try alloc.alloc(usize, candidates.len);
    defer alloc.free(slots);
    for (candidates, 0..) |hit, i| {
        if ((i & 31) == 0) try inference_context.check();
        // Custom templates may resolve remote media using protected fields.
        if (cfg.template.len != 0) try gate.revalidate();
        const appended = documents.appendHit(req, cfg, doc_template, hit, render_config);
        if (gate.failure) |err| return err;
        if (try appended) slots[documents.initialized - 1] = i;
    }
    const content = documents.content();

    const dependencies: reranking_runtime.Options = .{
        .admission_guard = if (gate.release != null) .{ .ptr = &gate, .check = Gate.check } else null,
        .antfly_provider = if (connection == null) runtime_cfg.antfly_provider else null,
        .secret_store = runtime_cfg.secret_store,
        .inference_api_key = if (connection == null) runtime_cfg.inference_api_key else null,
        .capability_cache = if (connection == null) runtime_cfg.remote_capability_cache else null,
        .runtime = runtime_cfg.reranker_runtime,
        .execution = execution_context.Context{
            .default_endpoint = if (connection == null) runtime_cfg.inference_api_url else null,
            .capability_cache = if (connection == null) runtime_cfg.remote_capability_cache else null,
            .io = io,
            .routing = .{ .source_table = runtime_cfg.source_table },
            .deadline_ns = req.execution_deadline_ns,
            .cancellation = req.cancellation orelse .none,
        },
        .execution_context = inference_context,
    };
    // Admission, rendering and remote fetches may have blocked. Keep this
    // check outside provider error handling so denial cannot trigger fallback.
    try gate.revalidate();
    const scores: anyerror![]f32 = if (content.texts.len == 0)
        &.{}
    else
        reranking_runtime.rerankContentWithOptions(alloc, http, cfg, dependencies, req.reranker_query_text, content);
    if (gate.failure) |err| {
        if (scores) |values| alloc.free(values) else |_| {}
        return err;
    }
    const owned_scores = scores catch |err| {
        // An owner denial is final. Recheck failed attempts before classifying
        // transport errors, including failures after the last provider guard.
        if (gate.release != null and local.api_query_response.permissionFailure(err)) return err;
        try gate.revalidate();
        return rerankerError(&cfg, err);
    };
    defer alloc.free(owned_scores);
    try checkQueryDeadline(req);
    if (owned_scores.len != documents.initialized) return error.RerankUpstreamFailure;

    const candidate_count = orderRerankedHits(req, candidates, slots[0..owned_scores.len], owned_scores);
    meta.reranker = .{
        .provider = cfg.provider,
        .model = cfg.model,
        .documents_reranked = @intCast(owned_scores.len),
        .duration_ms = @intCast(@divTrunc(platform_time.monotonicNs() - rerank_start_ns, std.time.ns_per_ms)),
    };
    return candidate_count;
}

fn rerankerError(cfg: *const reranking_runtime.Config, err: anyerror) anyerror {
    switch (err) {
        error.InvalidRateLimitPolicy,
        error.ConflictingRateLimitPolicy,
        error.ProviderTokenBudgetExceeded,
        error.UnsupportedMediaTokenBudget,
        error.UnsupportedLocalRateLimit,
        error.InvalidRerankerConfig,
        error.UnsupportedRerankerProvider,
        error.MissingVertexCredentials,
        error.SecretNotFound,
        // The template produced images for a provider or model that cannot
        // score them; the query's reranker configuration must change.
        error.RerankerMediaUnsupported,
        => return error.InvalidQueryRequest,
        else => {
            std.log.debug("reranker provider request failed provider={s} err={s}", .{
                @tagName(cfg.provider),
                @errorName(err),
            });
            const normalized = reranking_runtime.normalizeOperationalError(err);
            return switch (normalized) {
                error.OutOfMemory,
                error.Timeout,
                error.Canceled,
                error.Cancelled,
                error.RerankRateLimited,
                error.RerankTransientFailure,
                error.RerankUpstreamFailure,
                => normalized,
                // Provider implementations expose transport- and parser-
                // specific errors. Keep those details out of the public API.
                else => error.RerankUpstreamFailure,
            };
        },
    }
}

fn orderRerankedHits(
    req: db_mod.types.SearchRequest,
    hits: []db_mod.types.SearchHit,
    slots: []const usize,
    scores: []const f32,
) usize {
    for (slots, scores) |slot, score| hits[slot].score = score;
    // Sort through the scored slots so unscored hits retain their fused rank.
    std.sort.pdqContext(0, slots.len, struct {
        slots: []const usize,
        hits: []db_mod.types.SearchHit,

        pub fn lessThan(self: @This(), left: usize, right: usize) bool {
            const a = self.hits[self.slots[left]];
            const b = self.hits[self.slots[right]];
            if (a.score.? != b.score.?) return a.score.? > b.score.?;
            return std.mem.order(u8, a.id, b.id) == .lt;
        }

        pub fn swap(self: @This(), left: usize, right: usize) void {
            std.mem.swap(db_mod.types.SearchHit, &self.hits[self.slots[left]], &self.hits[self.slots[right]]);
        }
    }{ .hits = hits, .slots = slots });

    // Score-based pruning needs a contiguous window in the model's score
    // domain. Unscored hits in the tail are freed by the usual paging step.
    const pruner = req.pruner orelse return hits.len;
    if (pruner.min_absolute_score == 0 and pruner.min_score_ratio == 0 and
        pruner.std_dev_threshold == 0 and pruner.max_score_gap_percent == 0) return hits.len;
    for (slots, 0..) |slot, i| {
        if (i != slot) std.mem.swap(db_mod.types.SearchHit, &hits[i], &hits[slot]);
    }
    return slots.len;
}

const SearchHitPrunerAdapter = struct {
    pub fn score(hit: db_mod.types.SearchHit) f64 {
        return @floatCast(hit.score orelse 0);
    }

    pub fn indexCount(hit: db_mod.types.SearchHit) usize {
        return hit.index_scores.len;
    }
};

fn pruneSearchHitPrefix(req: db_mod.types.SearchRequest, hits: []db_mod.types.SearchHit) []db_mod.types.SearchHit {
    const pruner = req.pruner orelse return hits;
    return pruner.pruneWith(hits, SearchHitPrunerAdapter);
}

pub fn rerankerCandidateCount(
    hit_count: usize,
    candidate_count: ?u32,
    offset: u32,
    output_limit: u32,
) usize {
    const window = candidate_count orelse offset +| output_limit;
    return @min(hit_count, window);
}

fn rerankerRenderConfig(
    runtime_cfg: ManagedReadRuntimeConfig,
    req: db_mod.types.SearchRequest,
    io: std.Io,
) template_remote.RenderConfig {
    var config: template_remote.RenderConfig = .{};
    if (comptime @hasField(template_remote.RenderConfig, "remote_content")) config.remote_content = runtime_cfg.remote_content;
    if (comptime @hasField(template_remote.RenderConfig, "secret_store")) config.secret_store = runtime_cfg.secret_store;
    if (comptime @hasField(template_remote.RenderConfig, "io")) config.io = io;
    if (comptime @hasField(template_remote.RenderConfig, "deadline_ns")) config.deadline_ns = req.execution_deadline_ns;
    if (comptime @hasField(template_remote.RenderConfig, "cancellation")) {
        if (req.cancellation) |token| if (token.ptr != null and token.is_cancelled_fn != null) {
            config.cancellation = scraping.CancellationToken.fromCallback(token.ptr.?, token.is_cancelled_fn.?);
        };
    }
    return config;
}

/// Only the directives the template helpers emit select part parsing. Plain
/// text that merely contains `<<<`, such as indexed logs, must reach the
/// scorer unchanged rather than be trimmed or stripped by the part parser.
pub fn hasRenderedDirective(rendered: []const u8) bool {
    for ([_][]const u8{ "<<<dotprompt:media:url ", "<<<error:status=", "<<<error:message=" }) |prefix| {
        if (std.mem.indexOf(u8, rendered, prefix) != null) return true;
    }
    return false;
}

fn isFatalRerankerRenderError(err: anyerror) bool {
    return err == error.OutOfMemory or err == error.Timeout or err == error.Canceled or err == error.Cancelled;
}

/// Rendered reranker candidates. A template renders each hit to text; one
/// that uses `media` or `remoteMedia` also yields image parts, which only a
/// multimodal Antfly reranker can score.
const RerankerDocuments = struct {
    alloc: std.mem.Allocator,
    texts: [][]const u8,
    /// Owned parts for documents whose rendering produced media markers.
    owned_parts: []?[]template_mod.ContentPart,
    /// Single text part per document, used as the parts view of a document
    /// without media when another document in the request has media.
    text_parts: []template_mod.ContentPart,
    parts_view: [][]const template_mod.ContentPart,
    initialized: usize = 0,

    fn init(alloc: std.mem.Allocator, count: usize) !RerankerDocuments {
        const texts = try alloc.alloc([]const u8, count);
        errdefer alloc.free(texts);
        const owned_parts = try alloc.alloc(?[]template_mod.ContentPart, count);
        errdefer alloc.free(owned_parts);
        @memset(owned_parts, null);
        const text_parts = try alloc.alloc(template_mod.ContentPart, count);
        errdefer alloc.free(text_parts);
        const parts_view = try alloc.alloc([]const template_mod.ContentPart, count);
        return .{ .alloc = alloc, .texts = texts, .owned_parts = owned_parts, .text_parts = text_parts, .parts_view = parts_view };
    }

    pub fn deinit(self: *RerankerDocuments) void {
        for (self.texts[0..self.initialized]) |text| self.alloc.free(text);
        for (self.owned_parts) |maybe_parts| if (maybe_parts) |parts| template_mod.freeContentParts(self.alloc, parts);
        self.alloc.free(self.texts);
        self.alloc.free(self.owned_parts);
        self.alloc.free(self.text_parts);
        self.alloc.free(self.parts_view);
        self.* = undefined;
    }

    fn appendHit(
        self: *RerankerDocuments,
        req: db_mod.types.SearchRequest,
        cfg: reranking_runtime.Config,
        doc_template: []const u8,
        hit: db_mod.types.SearchHit,
        config: template_remote.RenderConfig,
    ) !bool {
        if (req.hierarchy_grouped_matches and cfg.template.len == 0 and hit.chunk_hits.len > 0) {
            const best = hit.chunk_hits[0];
            if (best.stored_data) |stored| {
                if (best.projected_match) {
                    if (try self.render(doc_template, stored, config)) return true;
                } else {
                    var projected = try local.api_query_contract.projectHierarchyMemberSource(self.alloc, stored, best.artifact_ref, .{
                        .fields = req.hierarchy_match_fields,
                        .include_all_fields = req.hierarchy_match_include_all_fields,
                    });
                    defer db_mod.types.deinitJsonValue(self.alloc, &projected);
                    const raw = try std.json.Stringify.valueAlloc(self.alloc, projected, .{});
                    defer self.alloc.free(raw);
                    if (try self.render(doc_template, raw, config)) return true;
                }
            }
        }
        return self.render(doc_template, hit.stored_data orelse return false, config);
    }

    /// Append one provider input only when rendering produced text or media.
    fn render(
        self: *RerankerDocuments,
        doc_template: []const u8,
        raw: []const u8,
        config: template_remote.RenderConfig,
    ) !bool {
        const index = self.initialized;
        const rendered = template_remote.renderJsonToTextWithConfig(self.alloc, doc_template, raw, config) catch |err| {
            if (isFatalRerankerRenderError(err)) return err;
            return false;
        };
        if (!hasRenderedDirective(rendered)) {
            if (std.mem.trim(u8, rendered, &std.ascii.whitespace).len == 0) {
                self.alloc.free(rendered);
                return false;
            }
            self.texts[index] = rendered;
            self.initialized += 1;
            return true;
        }
        defer self.alloc.free(rendered);
        // Markers are present: split media from text and drop the error
        // directives a failed remote fetch leaves behind.
        const parts = try template_mod.textToParts(self.alloc, rendered);
        errdefer template_mod.freeContentParts(self.alloc, parts);
        var joined: std.ArrayListUnmanaged(u8) = .empty;
        defer joined.deinit(self.alloc);
        var has_media = false;
        for (parts) |part| switch (part) {
            .text => |text| {
                if (joined.items.len > 0) try joined.append(self.alloc, '\n');
                try joined.appendSlice(self.alloc, text);
            },
            else => has_media = true,
        };
        if (!has_media and std.mem.trim(u8, joined.items, &std.ascii.whitespace).len == 0) {
            template_mod.freeContentParts(self.alloc, parts);
            return false;
        }
        self.texts[index] = try joined.toOwnedSlice(self.alloc);
        self.initialized += 1;
        if (has_media) {
            self.owned_parts[index] = parts;
        } else {
            template_mod.freeContentParts(self.alloc, parts);
        }
        return true;
    }

    fn content(self: *RerankerDocuments) reranking_runtime.Documents {
        const texts = self.texts[0..self.initialized];
        const owned_parts = self.owned_parts[0..self.initialized];
        var has_media = false;
        for (owned_parts) |parts| if (parts != null) {
            has_media = true;
        };
        if (!has_media) return .{ .texts = texts };
        const views = self.parts_view[0..self.initialized];
        for (views, owned_parts, self.text_parts[0..self.initialized], texts) |*view, owned, *text_part, text| {
            if (owned) |parts| {
                view.* = parts;
            } else {
                text_part.* = .{ .text = text };
                view.* = @as(*const [1]template_mod.ContentPart, text_part);
            }
        }
        return .{ .texts = texts, .parts = views };
    }
};

pub fn pageSearchHitsAfterScoreTransforms(
    alloc: std.mem.Allocator,
    result: *db_mod.types.SearchResult,
    candidate_count: usize,
    offset: u32,
    limit: u32,
) !void {
    const old_hits = result.hits;
    const candidate_end = @min(candidate_count, old_hits.len);
    const start = @min(@as(usize, offset), candidate_end);
    const keep_len = @min(@as(usize, limit), candidate_end - start);
    if (start == 0 and keep_len == old_hits.len and candidate_end == old_hits.len) return;
    var kept = try alloc.alloc(db_mod.types.SearchHit, keep_len);
    for (old_hits, 0..) |*hit, i| {
        if (i >= start and i < start + keep_len) {
            kept[i - start] = hit.*;
            hit.* = undefined;
        } else {
            hit.deinit(alloc);
        }
    }
    alloc.free(old_hits);
    result.hits = kept;
}

test "artifact graph expansion rechecks score and relation owners before accepting their results" {
    const Probe = struct {
        allowed: bool = true,
        reads: usize = 0,
        defer_denial: bool = false,

        fn check(ptr: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.allowed) return;
            if (!self.defer_denial) return error.Forbidden;
            self.defer_denial = false;
        }

        fn revoke(ptr: *anyopaque, ids: []const []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.reads += 1;
            self.allowed = false;
            try std.testing.expectEqual(@as(usize, 1), ids.len);
            try std.testing.expectEqualStrings("doc:1", ids[0]);
        }

        fn metric(ptr: *anyopaque, alloc: std.mem.Allocator, _: []const u8, _: db_mod.types.SearchRequest, _: *const db_mod.types.SearchResult, ids: []const []const u8) anyerror!GraphMetricScores {
            try revoke(ptr, ids);
            return .{ .scores = try alloc.dupe(?f64, &.{0.5}) };
        }

        fn aggregate(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db_mod.types.SearchRequest, _: *const db_mod.types.SearchResult, rows: db_mod.types.RelationMembers.View, _: []const u8) anyerror![]db_mod.aggregations.SearchAggregationResult {
            const ids = rows.ids;
            try revoke(ptr, ids);
            return &.{};
        }
    };
    const alloc = std.testing.allocator;
    var probe = Probe{};
    const req: db_mod.types.SearchRequest = .{
        .graph_metric_rerank = .{ .index_name = "graph", .metric_name = "pagerank" },
        .relation_aggregations_json =
        \\{"count":{"from":"$query_results","aggregation":{}}}
        ,
        .derived_release = db_mod.types.SearchRequest.DerivedRelease.init(&probe, Probe.check),
    };
    const runtime: ManagedReadRuntimeConfig = .{
        .graph_metric_scores = .{ .ctx = &probe, .read = Probe.metric },
        .relation_aggregations = .{ .ctx = &probe, .read = Probe.aggregate },
    };
    var hits = [_]db_mod.types.SearchHit{.{ .id = @constCast("doc:1") }};
    var result = db_mod.types.SearchResult{ .alloc = alloc, .hits = &hits, .total_hits = 1 };
    var meta = query_api.QueryResponseMeta{};
    defer meta.deinit(alloc);
    try std.testing.expectError(error.Forbidden, applyGraphMetricStage(alloc, req, &result, runtime));
    try std.testing.expect(result.hits[0].score_details == null);
    try std.testing.expectError(error.Forbidden, applyRelationAggregations(alloc, req, &result, &meta, runtime));
    try std.testing.expectEqual(@as(usize, 1), probe.reads);
    probe.allowed = true;
    try std.testing.expectError(error.Forbidden, applyRelationAggregations(alloc, req, &result, &meta, runtime));
    try std.testing.expectError(error.Forbidden, applyGraphMetricStage(alloc, req, &result, runtime));
    try std.testing.expectEqual(@as(usize, 2), probe.reads);

    // Let the owner response pass, then revoke after score details are built.
    probe = .{ .defer_denial = true };
    result.hits[0].score = 0.25;
    try std.testing.expectError(error.Forbidden, applyGraphMetricStage(alloc, req, &result, runtime));
    try std.testing.expect(result.hits.ptr == hits[0..].ptr);
    try std.testing.expect(result.hits[0].score.? == 0.25);
    try std.testing.expect(result.hits[0].score_details == null);
    try std.testing.expectEqual(@as(usize, 1), probe.reads);
}

test "artifact graph expansion withholds all relation aggregations on late revocation" {
    const Aggregate = db_mod.aggregations.SearchAggregationResult;
    const Probe = struct {
        checks: usize = 0,
        reads: usize = 0,
        deny_at: usize,
        second_failure: ?anyerror = null,

        fn check(ptr: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.checks += 1;
            if (self.checks == self.deny_at) return error.Forbidden;
        }

        fn aggregate(ptr: *anyopaque, alloc: std.mem.Allocator, _: []const u8, _: db_mod.types.SearchRequest, _: *const db_mod.types.SearchResult, rows: db_mod.types.RelationMembers.View, _: []const u8) anyerror![]Aggregate {
            const ids = rows.ids;
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.reads += 1;
            if (self.reads == 2) if (self.second_failure) |err| return err;
            const batch = try alloc.alloc(Aggregate, 1);
            errdefer alloc.free(batch);
            batch[0] = .{
                .name = if (ids.len == 0) "graph" else "page",
                .field = "owner",
                .type = "count",
                .value_json = try alloc.dupe(u8, if (ids.len == 0) "0" else "1"),
            };
            return batch;
        }
    };
    const alloc = std.testing.allocator;
    var hits = [_]db_mod.types.SearchHit{.{ .id = @constCast("doc:1") }};
    var graph = [_]db_mod.types.GraphSearchResult{.{ .name = @constCast("neighbors"), .hits = &.{}, .total_hits = 0 }};
    var result = db_mod.types.SearchResult{ .alloc = alloc, .hits = &hits, .total_hits = 1, .graph_results = &graph };
    var meta = query_api.QueryResponseMeta{};
    defer meta.deinit(alloc);
    meta.aggregation_results = try alloc.dupe(Aggregate, &.{.{ .name = "prior", .field = "status", .type = "count" }});
    var probe = Probe{ .deny_at = 4 };
    const req: db_mod.types.SearchRequest = .{
        .relation_aggregations_json =
        \\{"graph":{"from":"$graph_results.neighbors","aggregation":{}},"page":{"from":"$query_results","aggregation":{}}}
        ,
        .derived_release = db_mod.types.SearchRequest.DerivedRelease.init(&probe, Probe.check),
    };
    const runtime: ManagedReadRuntimeConfig = .{ .relation_aggregations = .{ .ctx = &probe, .read = Probe.aggregate } };
    // Deny after the second owner read and again at the publication boundary.
    for ([_]usize{ 4, 5 }) |deny_at| {
        probe = .{ .deny_at = deny_at };
        try std.testing.expectError(error.Forbidden, applyRelationAggregations(alloc, req, &result, &meta, runtime));
        try std.testing.expectEqual(@as(usize, 2), probe.reads);
        try std.testing.expectEqual(@as(usize, 1), meta.aggregation_results.len);
        try std.testing.expectEqualStrings("prior", meta.aggregation_results[0].name);
    }
    // Keep the first batch private if the second owner failed. Withdrawal
    // outranks a retryable failure, while an owner denial remains specific.
    for ([_]anyerror{ error.StorageReadTemporarilyUnavailable, error.RowPolicyDenied }) |failure| {
        probe = .{ .deny_at = 4, .second_failure = failure };
        const expected = if (failure == error.RowPolicyDenied) failure else error.Forbidden;
        try std.testing.expectError(expected, applyRelationAggregations(alloc, req, &result, &meta, runtime));
        try std.testing.expectEqual(@as(usize, 2), probe.reads);
        try std.testing.expectEqual(@as(usize, 1), meta.aggregation_results.len);
        try std.testing.expectEqualStrings("prior", meta.aggregation_results[0].name);
    }
    probe = .{ .deny_at = 0 };
    try applyRelationAggregations(alloc, req, &result, &meta, runtime);
    try std.testing.expectEqual(@as(usize, 3), meta.aggregation_results.len);
    try std.testing.expectEqualStrings("graph", meta.aggregation_results[1].name);
    try std.testing.expectEqualStrings("page", meta.aggregation_results[2].name);
}

test "artifact graph expansion preserves scoped reranker denials and checks graph deadlines" {
    const Probe = struct {
        calls: usize = 0,
        revoked: bool = false,
        failure: anyerror = error.RowPolicyDenied,

        fn grant(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.revoked) return error.Forbidden;
        }
        fn dense(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const []const u8) ![][]f32 {
            return error.TestUnexpectedResult;
        }
        fn sparse(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const []const u8) ![]managed_embedder.SparseEmbedding {
            return error.TestUnexpectedResult;
        }
        fn score(raw: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, inputs: []const []const u8) ![]f32 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            try std.testing.expectEqual(@as(usize, 1), inputs.len);
            try std.testing.expectEqualStrings("snippet", inputs[0]);
            self.revoked = self.failure == error.ConnectionRefused;
            return self.failure;
        }
    };
    const alloc = std.testing.allocator;
    var probe = Probe{};
    const runtime: ManagedReadRuntimeConfig = .{ .antfly_provider = .{
        .ptr = &probe,
        .embed_dense_texts = Probe.dense,
        .embed_sparse_texts = Probe.sparse,
        .rerank_texts = Probe.score,
    } };
    var req: db_mod.types.SearchRequest = .{
        .reranker = .{ .provider = .antfly, .model = "test", .field = "body" },
        .reranker_query_text = "query",
        .derived_release = db_mod.types.SearchRequest.DerivedRelease.init(&probe, Probe.grant),
        .limit = 1,
    };
    var hits = [_]db_mod.types.SearchHit{.{ .id = @constCast("doc"), .stored_data = @constCast("{\"body\":\"snippet\"}") }};
    var result = db_mod.types.SearchResult{ .alloc = alloc, .hits = &hits, .total_hits = 1 };
    var meta = query_api.QueryResponseMeta{};
    defer meta.deinit(alloc);
    try std.testing.expectError(error.RowPolicyDenied, applyReranker(alloc, req, &result, &meta, runtime));
    probe.failure = error.ConnectionRefused;
    try std.testing.expectError(error.Forbidden, applyReranker(alloc, req, &result, &meta, runtime));
    try std.testing.expect(probe.revoked and probe.calls == 2);
    try std.testing.expect(result.hits[0].score == null and meta.reranker == null);

    // An expired graph expression never reaches its input, even on an
    // empty graph. The live callback would otherwise observe revocation.
    try std.testing.expectError(error.Timeout, applyGraphPostProcessing(alloc, .{
        .evaluation_limit = 1,
        .evaluation_graph = true,
        .execution_deadline_ns = 0,
        .derived_release = req.derived_release,
    }, &result, &meta, runtime));

    req.derived_release = null;
    try std.testing.expectError(error.RerankTransientFailure, applyReranker(alloc, req, &result, &meta, runtime));
    result.hits[0].stored_data = null;
    _ = try applyReranker(alloc, req, &result, &meta, runtime);
    try std.testing.expectEqual(@as(u32, 0), meta.reranker.?.documents_reranked);
    try std.testing.expectEqual(@as(usize, 3), probe.calls);
}

test "artifact graph expansion checks every remote helper in a single reranker document" {
    const Probe = struct {
        checks: usize = 0,

        fn check(ptr: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.checks += 1;
            if (self.checks == 2) return error.Forbidden;
        }
    };
    const alloc = std.testing.allocator;
    // The first attempt is rejected by file policy. Revocation on the
    // second attempt must also suppress the third helper and the local text.
    var probe = Probe{};
    try std.testing.expectError(error.Forbidden, template_remote.renderJsonToTextWithConfig(
        alloc,
        "{{body}}{{remoteText url=url}}{{remoteMedia url=url}}{{remotePDF url=url}}",
        \\{"body":"private","url":"file:///blocked.txt"}
    ,
        .{ .io = std.testing.io, .fetch_guard = .{ .ptr = &probe, .check = Probe.check } },
    ));
    try std.testing.expectEqual(@as(usize, 2), probe.checks);

    // An adapter may retry a translated media failure with another helper.
    // A failed authorization must remain terminal for this admission.
    probe = .{};
    const Gate = local.api_query_response.ProviderAdmission;
    var gate = Gate{ .release = db_mod.types.SearchRequest.DerivedRelease.init(&probe, Probe.check) };
    try gate.revalidate();
    for (0..2) |_| try std.testing.expectError(error.Forbidden, Gate.check(&gate));
    try std.testing.expectEqual(@as(usize, 2), probe.checks);
    var expired = Gate{ .release = gate.release, .deadline_ns = 0 };
    try std.testing.expectError(error.Timeout, Gate.check(&expired));
    try std.testing.expectEqual(@as(usize, 2), probe.checks);
}
