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
const record_reader = @import("antfly-json").records;
const ant_json = @import("antfly-json");
const Allocator = std.mem.Allocator;
const indexes_openapi = @import("antfly_indexes_openapi");
const metadata_openapi = @import("antfly_metadata_openapi");
const backups_api = @import("../../api/backups.zig");
const distributed_join = @import("../../api/distributed_join.zig");
const indexes_api = @import("../../api/indexes.zig");
const foreign_sources_api = @import("../../api/foreign_sources.zig");
const join_model = @import("../../api/join_model.zig");
const query_api = @import("antfly_local_sources").api_query;
const query_contract = @import("antfly_local_sources").api_query_contract;
const graph_wire_envelope = @import("antfly_local_sources").api_graph_wire_envelope;
const public_graph_query = @import("../../api/public_graph_query.zig");
const graph_query_diagnostic = @import("../../api/graph_query_diagnostic.zig");
const graph_distinct_budget_diagnostic = @import("antfly_local_sources").graph_distinct_budget_diagnostic;
const graph_path_weight_diagnostic = @import("antfly_local_sources").graph_path_weight_diagnostic;
const graph_work_budget_diagnostic = @import("antfly_local_sources").graph_work_budget_diagnostic;
const public_search_request = @import("antfly_local_sources").api_public_search_request;
const public_text_query = @import("antfly_local_sources").api_public_text_query;
const internal_query_operations = @import("../../api/internal_query_operations.zig");
const public_table_http = @import("../../api/public_table_http.zig");
const table_contract = @import("../../api/table_contract.zig");
const tables_api = @import("../../api/tables.zig");
const table_writes = @import("antfly_local_sources").api_table_index_config;
const analysis_mod = @import("antfly_local_sources").search_analysis;
const shared_vector = @import("antfly_vector").vector;
const storage_source_options = @import("storage_source_options");
const control_only_storage_sources = storage_source_options.control_only;
const db_mod = @import("antfly_local_sources").storage_db_selected_root.db;
const aggregation_contract = @import("antfly_local_sources").storage_db_aggregations_contract;
const kernel_owner_client = if (control_only_storage_sources)
    @import("../../storage/kernel_owner_client.zig")
else
    struct {};
const db_transform = @import("antfly_local_sources").storage_db_transform;
const db_types = @import("antfly_local_sources").storage_db_types;
const db_query_graph = @import("antfly_local_sources").storage_db_query_graph_exec;
const db_embedder = @import("antfly_local_sources").storage_db_enrichment_embedder;
const distributed_stats_mod = @import("antfly_local_sources").search_distributed_stats;
const graph_mod = @import("antfly_local_sources").graph_graph;
const graph_metric_rerank = @import("antfly_local_sources").graph_metric_rerank;
const graph_pattern_mod = @import("antfly_local_sources").graph_pattern;
const relationship_filter = @import("antfly_local_sources").graph_relationship_filter;
const graph_work_budget_mod = @import("antfly_local_sources").graph_work_budget;
const graph_node_admission = @import("antfly_local_sources").graph_node_admission;
const graph_node_identity = @import("antfly_local_sources").graph_node_identity;
const graph_paths = @import("antfly_local_sources").graph_paths;
const graph_query_mod = @import("antfly_local_sources").graph_query;
const graph_traversal = @import("antfly_local_sources").graph_traversal;
const http_routes = @import("http_routes.zig");
const http_types = @import("http_types.zig");
const api_service = @import("service.zig");
const api_types = @import("types.zig");
const query_types = @import("query_types.zig");
const artifacts_mod = @import("../artifacts/mod.zig");
const build_mod = @import("../build/mod.zig");
const catalog_types = @import("../catalog/types.zig");
const catalog_mod = @import("../catalog/mod.zig");
const named_outputs = @import("../enrichment/named_outputs.zig");
const local_artifact_seeds = @import("antfly_local_sources").storage_db_artifact_seeds;

const seed_planning = @import("../../api/seed_planning.zig");
const SeedOutcomes = std.ArrayListUnmanaged(local_artifact_seeds.OutcomeEntry);

fn freeSeedOutcomes(alloc: Allocator, outcomes: *SeedOutcomes) void {
    for (outcomes.items) |entry| {
        alloc.free(entry.key);
        alloc.free(entry.name);
    }
    outcomes.deinit(alloc);
}

const manifest_mod = @import("../manifest/mod.zig");
const query_mod = @import("../query/mod.zig");
const query_materializer = @import("../query/materializer.zig");
const document_facts_reader = @import("../query/document_facts_reader.zig");
const runtime_bootstrap = @import("../runtime/bootstrap.zig");
const runtime_manager = @import("../runtime/manager.zig");
const document_segment_mod = @import("../document_segment/mod.zig");
const segment_mod = @import("../segment/mod.zig");
const wal_mod = @import("../wal/mod.zig");
const search_sources = @import("../search_sources.zig");
const managed_embedder = @import("antfly_local_sources").inference_managed_embedder;
const scraping = @import("antfly_scraping");
const platform_time = @import("antfly_platform").time;
const graph_segment_mod = @import("../graph_segment/mod.zig");
const graph_metric_segment_mod = @import("../graph_metric_segment/mod.zig");
const foreign_mod = @import("../../foreign/mod.zig");
const query_execution = @import("query_execution.zig");

const SyncWaitCancellation = struct {
    upstream: CancellationToken,
    deadline_ns: u64,

    fn token(self: *const @This()) CancellationToken {
        return .{ .ptr = self, .is_cancelled_fn = isCancelled };
    }

    fn isCancelled(ptr: *const anyopaque) bool {
        const state: *const @This() = @ptrCast(@alignCast(ptr));
        return state.upstream.isCancelled() or platform_time.monotonicNs() >= state.deadline_ns;
    }
};
const json_helpers = @import("antfly_local_sources").api_json_helpers;
const ParsedJsonPathValue = json_helpers.ParsedJsonPathValue;
const parseJsonValueAlloc = json_helpers.parseJsonValueAlloc;
const parseJsonObjectAlloc = json_helpers.parseJsonObjectAlloc;
const parseJsonPathValueAlloc = json_helpers.parseJsonPathValueAlloc;
const parseOwnedJsonValueAlloc = json_helpers.parseOwnedJsonValueAlloc;
const common_config = @import("antfly_local_sources").common_config;
const CancellationToken = @import("antfly_cancellation").CancellationToken;
const api_operation = @import("antfly_local_sources").api_operation;
const request_admission = @import("antfly_local_sources").common_request_admission;
const RequestAdmission = request_admission.RequestAdmission;

pub const HttpRequest = http_types.HttpRequest;
pub const HttpResponse = http_types.HttpResponse;

const SearchExecution = struct {
    plan: query_mod.SearchPlan,
    session: ?query_mod.QuerySession,
    hits: []query_mod.QuerySearchHit,
    execution_stats: query_mod.QuerySearchExecutionStats,
    requested_offset: usize,
    requested_limit: usize,
    profile_requested: bool,

    pub fn deinit(self: *SearchExecution, alloc: Allocator) void {
        query_mod.freeSearchHits(alloc, self.hits);
        if (self.session) |*session| session.deinit();
        self.plan.deinit(alloc);
        self.* = undefined;
    }

    fn takeSession(self: *SearchExecution) query_mod.QuerySession {
        const session = self.session.?;
        self.session = null;
        return session;
    }
};

const ServerlessAggregationComputation = struct {
    total_hits: u32,
    requests: []const db_mod.aggregations.SearchAggregationRequest = &.{},
    results: []db_mod.aggregations.SearchAggregationResult,

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        query_api.freeAggregationRequests(alloc, self.requests);
        db_mod.aggregations.deinitResults(alloc, self.results);
        self.* = undefined;
    }
};

const ServerlessAggregationContextOwned = struct {
    ctx: db_mod.aggregations.Context = .{},

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        distributed_stats_mod.deinitTextFieldStats(alloc, self.ctx.distributed_text_stats);
        db_mod.aggregations.deinitDistributedBackgroundTextStats(alloc, self.ctx.distributed_background_text_stats);
        self.* = undefined;
    }
};

const SignificantTermFieldSet = struct {
    field: []u8,
    terms: std.ArrayListUnmanaged([]u8) = .empty,

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        alloc.free(self.field);
        for (self.terms.items) |term| alloc.free(term);
        self.terms.deinit(alloc);
        self.* = undefined;
    }
};

const JsonValueMap = std.json.ArrayHashMap(std.json.Value);

const GraphResultSet = struct {
    name: []const u8,
    hits: []const db_types.SearchHit,
    total_hits: u32,
    graph_result: ?*const db_types.GraphSearchResult = null,
};

fn publicGraphSeedTotalHits(hits_len: usize, limit: u32) u32 {
    var total: u32 = @intCast(@min(hits_len, std.math.maxInt(u32)));
    if (limit > 0 and hits_len >= limit) {
        total = @max(total, @as(u32, @intCast(@min(hits_len + 1, @as(usize, std.math.maxInt(u32))))));
    }
    return total;
}

pub fn testPublicGraphSeedTotalHits() !void {
    try std.testing.expectEqual(@as(u32, 0), publicGraphSeedTotalHits(0, 10));
    try std.testing.expectEqual(@as(u32, 1), publicGraphSeedTotalHits(1, 10));
    try std.testing.expectEqual(@as(u32, 2), publicGraphSeedTotalHits(1, 1));
    try std.testing.expectEqual(@as(u32, 11), publicGraphSeedTotalHits(10, 10));
}

pub const SupportedJoinRequest = query_execution.SupportedJoinRequest;
const SupportedJoinFilters = query_execution.SupportedJoinFilters;
const JoinedQueryStats = query_execution.JoinedQueryStats;
const JoinTableStats = query_execution.JoinTableStats;
const PlannedJoinExecution = query_execution.PlannedJoinExecution;
const RightJoinQueryResult = query_execution.RightJoinQueryResult;
const freeSupportedJoinRequest = query_execution.freeSupportedJoinRequest;
const joinUsesForeignSource = query_execution.joinUsesForeignSource;
const parseSupportedJoinRequestValueAlloc = query_execution.parseSupportedJoinRequestValueAlloc;
const parseSupportedJoinClauseValue = query_execution.parseSupportedJoinClauseValue;

fn normalizeServerlessCreateIndexConfig(
    alloc: Allocator,
    index_name: []const u8,
    expanded_index_json: []const u8,
    options: managed_embedder.InitOptions,
) ![]u8 {
    return try table_writes.normalizeManagedEmbeddingIndexDimensionJsonWithOptions(
        alloc,
        index_name,
        expanded_index_json,
        options,
    );
}

fn validateDirectBatchBounds(req: db_types.BatchRequest) !void {
    if (req.writes.len +| req.deletes.len +| req.transforms.len > 1024) return error.CommitRequirementTooLarge;
    var bytes: usize = 0;
    var operations: usize = 0;
    const Budget = struct {
        fn add(total: *usize, size: usize) !void {
            total.* = std.math.add(usize, total.*, size) catch return error.CommitRequirementTooLarge;
            if (total.* > 8 * 1024 * 1024) return error.CommitRequirementTooLarge;
        }
    };
    for (req.writes) |write| {
        try Budget.add(&bytes, write.key.len);
        try Budget.add(&bytes, write.value.len +| 32);
    }
    for (req.deletes) |key| try Budget.add(&bytes, key.len +| 32);
    for (req.transforms) |transform| {
        try Budget.add(&bytes, transform.key.len +| 32);
        for (transform.operations) |operation| {
            operations += 1;
            if (operations > 16384) return error.CommitRequirementTooLarge;
            try Budget.add(&bytes, operation.path.len);
            if (operation.value_json) |value| try Budget.add(&bytes, value.len);
        }
    }
}

pub const HttpHandler = struct {
    alloc: Allocator,
    api: *api_service.Service,
    catalog: *catalog_mod.CatalogService,
    manifests: *manifest_mod.ManifestStore,
    progress: *catalog_mod.ProgressStore,
    query: *query_mod.QueryRuntime,
    query_cache: ?*query_mod.QueryCache = null,
    /// Native indexed hosts opt into bounded fresh transforms. The stack owns
    /// only the derived cache; each batch owns its pinned base and WAL cut.
    live_read_options: ?query_mod.LiveSession.Options = null,
    managed_query_embedder: ?*managed_embedder.ManagedEmbedder = null,
    embedding_provider_runtime: ?*managed_embedder.ProviderRuntime = null,
    embedding_cache: ?internal_query_operations.QueryEmbeddingCache = null,
    inference_api_url: ?[]const u8 = null,
    inference_api_key: ?[]const u8 = null,
    embedding_secret_store: ?*@import("antfly_local_sources").common_secrets.FileStore = null,
    remote_content: ?*const scraping.RemoteContentConfig = null,
    io: ?std.Io = null,
    foreign_registry: ?*const foreign_mod.Registry = null,
    published_search_sources: search_sources.PublishedSearchSources = .{},
    runtime_status: *const api_types.RuntimeStatusResult,
    runtime_metrics: ?*runtime_manager.ManagedRuntime = null,
    graph_execution_limits: @import("antfly_local_sources").graph_work_budget.Limits = .{},
    query_admission: RequestAdmission = RequestAdmission.init(common_config.default_query_max_concurrent_requests),
    write_admission: RequestAdmission = RequestAdmission.init(common_config.default_write_max_concurrent_requests),

    pub fn init(
        alloc: Allocator,
        api: *api_service.Service,
        catalog: *catalog_mod.CatalogService,
        manifests: *manifest_mod.ManifestStore,
        progress: *catalog_mod.ProgressStore,
        query: *query_mod.QueryRuntime,
        runtime_status: *const api_types.RuntimeStatusResult,
    ) HttpHandler {
        return .{
            .alloc = alloc,
            .api = api,
            .catalog = catalog,
            .manifests = manifests,
            .progress = progress,
            .query = query,
            .runtime_status = runtime_status,
        };
    }

    pub fn setIo(self: *HttpHandler, io: ?std.Io) void {
        self.io = io;
    }

    /// Install operator-owned graph ceilings. Public query bodies cannot
    /// override these values.
    pub fn setGraphExecutionLimits(self: *HttpHandler, limits: @import("antfly_local_sources").graph_work_budget.Limits) !void {
        try limits.validate();
        self.graph_execution_limits = limits;
    }

    pub fn handle(self: *HttpHandler, input: HttpRequest) !HttpResponse {
        const guard = http_types.RequestGuard{ .context = try input.context().platformDeadline() };
        var req = input;
        req.cancellation = guard.token();
        const request_context = guard.context;
        try guard.context.ensureActive();
        const route = http_routes.match(req.method, req.path) orelse return try textResponse(self.alloc, 404, "not found");
        if (req.query_admission) |scope| {
            if (route != .table_query_request or !std.mem.eql(u8, route.table_query_request.table_name, scope.table))
                return textResponse(self.alloc, 403, "query admission does not cover this route");
        }
        const admission: ?*RequestAdmission = switch (http_routes.admissionClass(route)) {
            .none => null,
            .query => &self.query_admission,
            .write => &self.write_admission,
        };
        if (admission) |gate| {
            if (!gate.tryAcquire()) {
                var response = try textResponse(self.alloc, 429, if (gate == &self.query_admission) "query capacity exhausted" else "write capacity exhausted");
                response.retry_after_seconds = 1;
                return response;
            }
        }
        defer if (admission) |gate| gate.release();
        try guard.context.ensureActive();

        var response = switch (route) {
            .health => try self.handleHealth(),
            .healthz => try self.handleHealthz(),
            .readyz => try self.handleReadyz(),
            .metrics => try self.handleMetrics(),
            .status => try self.handleStatus(),
            .list_namespaces => try self.handleListNamespaces(),
            .list_tables => try self.handleListTables(),
            .ensure_namespace => |value| try self.handleEnsureNamespace(value.namespace, req.body),
            .ensure_table => |value| try self.handleEnsureTable(value.table_name, req.body),
            .table_indexes => |value| try self.handlePublicTableListIndexes(value.table_name),
            .table_index => |value| switch (req.method) {
                .get => try self.handlePublicTableGetIndex(value.table_name, value.index_name),
                .post => try self.handlePublicTableCreateIndex(value.table_name, value.index_name, req.body),
                .delete => try self.handlePublicTableDeleteIndex(value.table_name, value.index_name),
                else => unreachable,
            },
            .ingest_batch => |value| try self.handleIngestBatch(value.namespace, req.body),
            .ingest_table_batch => |value| try self.handleIngestTableBatch(value.table_name, req.body),
            .table_batch => |value| try self.handleTableBatch(value.table_name, req.body, request_context),
            .table_enrichment_counts => |value| try self.handleTableEnrichmentCounts(value.table_name, req.body),
            .table_lookup => |value| try self.handleTableLookup(value.table_name, value.key, req.cancellation),
            .build_namespace => |value| try self.handleBuildNamespace(value.namespace),
            .internal_table_build => |value| try self.handleBuildTable(value.table_name),
            .build_status => |value| try self.handleBuildStatus(value.namespace),
            .internal_table_build_status => |value| try self.handleTableBuildStatus(value.table_name),
            .policy => |value| switch (req.method) {
                .get => try self.handleGetPolicy(value.namespace),
                .put => try self.handleSetPolicy(value.namespace, req.body),
                else => unreachable,
            },
            .internal_table_policy => |value| switch (req.method) {
                .get => try self.handleGetTablePolicy(value.table_name),
                .put => try self.handleSetTablePolicy(value.table_name, req.body),
                else => unreachable,
            },
            .head => |value| try self.handleHead(value.namespace),
            .publish_head => |value| try self.handlePublishHead(value.namespace, req.body),
            .query => |value| try self.handleQuery(value.namespace, req.cancellation),
            .table_query => |value| try self.handleTableQuery(value.table_name, req.cancellation),
            .table_query_request => |value| try self.handleTableQueryRequest(value.table_name, req.body, request_context, if (req.query_admission) |scope| scope.row_filter_json else null),
            .table_query_published => |value| try self.handleTableQueryPublished(value.table_name, req.cancellation),
            .table_query_latest => |value| try self.handleTableQueryLatest(value.table_name, req.cancellation),
            .query_search => |value| try self.handleQuerySearch(value.namespace, req.body, req.cancellation),
            .table_query_search => |value| try self.handleTableQuerySearch(value.table_name, req.body, req.cancellation),
            .table_query_graph_neighbors => |value| try self.handleTableQueryGraphNeighbors(value.table_name, req.body, req.cancellation),
            .table_query_graph_traverse => |value| try self.handleTableQueryGraphTraverse(value.table_name, req.body, req.cancellation),
            .table_query_graph_shortest_path => |value| try self.handleTableQueryGraphShortestPath(value.table_name, req.body, req.cancellation),
            .query_graph_neighbors => |value| try self.handleQueryGraphNeighbors(value.namespace, req.body, req.cancellation),
            .query_graph_traverse => |value| try self.handleQueryGraphTraverse(value.namespace, req.body, req.cancellation),
            .query_graph_shortest_path => |value| try self.handleQueryGraphShortestPath(value.namespace, req.body, req.cancellation),
            .query_head => |value| try self.handleQueryHead(value.namespace, req.cancellation),
            .query_latest => |value| try self.handleQueryLatest(value.namespace, req.cancellation),
            .query_version => |value| try self.handleQueryVersion(value.namespace, value.version, req.cancellation),
            .query_version_graph_neighbors => |value| try self.handleQueryVersionGraphNeighbors(value.namespace, value.version, req.body, req.cancellation),
            .query_version_graph_traverse => |value| try self.handleQueryVersionGraphTraverse(value.namespace, value.version, req.body, req.cancellation),
            .query_version_graph_shortest_path => |value| try self.handleQueryVersionGraphShortestPath(value.namespace, value.version, req.body, req.cancellation),
            .query_head_artifact => |value| try self.handleQueryHeadArtifact(value.namespace, value.artifact_index, req.cancellation),
            .query_version_artifact => |value| try self.handleQueryVersionArtifact(value.namespace, value.version.?, value.artifact_index, req.cancellation),
        };
        errdefer response.deinit(self.alloc);
        // Batch responses carry durable WAL acceptance, including pending
        // publication. Never replace them with a pre-commit timeout response.
        if (route != .table_batch) try guard.context.ensureActive();
        // Adapting a public result re-encodes it after the table API's own
        // handoff. Check the original capability again at this outer handoff.
        if (req.query_admission) |scope| {
            if (!scope.authority.allows(scope.authority.ptr, scope.table)) {
                const denied = try textResponse(self.alloc, 403, "query admission withdrawn");
                response.deinit(self.alloc);
                return denied;
            }
            try guard.context.ensureActive();
        }
        query_contract.operation_trace.observeResponse(public_table_http.QueryTemporarilyUnavailableReason, .hosted, response.status, response.body);
        return response;
    }

    pub fn configureAdmission(self: *HttpHandler, query_capacity: usize, write_capacity: usize) void {
        self.query_admission = RequestAdmission.init(query_capacity);
        self.write_admission = RequestAdmission.init(write_capacity);
    }

    pub fn setRuntimeMetrics(self: *HttpHandler, runtime: *runtime_manager.ManagedRuntime) void {
        self.runtime_metrics = runtime;
    }

    pub fn setQueryCache(self: *HttpHandler, query_cache: *query_mod.QueryCache) void {
        self.query_cache = query_cache;
    }

    pub fn setManagedDenseQueryEmbedder(
        self: *HttpHandler,
        embedder: *managed_embedder.ManagedEmbedder,
        index_name: []const u8,
    ) void {
        self.managed_query_embedder = embedder;
        self.published_search_sources = search_sources.withDenseQueryIndexName(self.published_search_sources, index_name);
    }

    pub fn setEmbeddingProviderRuntime(
        self: *HttpHandler,
        runtime: *managed_embedder.ProviderRuntime,
    ) void {
        self.embedding_provider_runtime = runtime;
    }

    pub fn setRemoteContent(self: *HttpHandler, remote_content: ?*const scraping.RemoteContentConfig) void {
        self.remote_content = remote_content;
    }

    pub fn setPublishedSearchSources(self: *HttpHandler, sources: search_sources.PublishedSearchSources) void {
        self.published_search_sources = sources;
    }

    pub fn setForeignRegistry(self: *HttpHandler, registry: *const foreign_mod.Registry) void {
        self.foreign_registry = registry;
    }

    fn requireMutableRoute(self: *HttpHandler) !?HttpResponse {
        if (self.runtime_status.role == .query_only) {
            return try textResponse(self.alloc, 503, "maintenance routes unavailable on query-only runtime");
        }
        return null;
    }

    fn requirePublishRoute(self: *HttpHandler) !?HttpResponse {
        if (try self.requireMutableRoute()) |resp| return resp;
        if (!self.runtime_status.publish_enabled) {
            return try textResponse(self.alloc, 503, "publish routes disabled");
        }
        return null;
    }

    fn handleHealth(self: *HttpHandler) !HttpResponse {
        const namespaces = try self.catalog.listNamespacesAlloc(self.alloc);
        defer self.catalog.freeNamespaces(self.alloc, namespaces);
        return try jsonResponse(self.alloc, 200, api_types.HealthResult{
            .live = true,
            .ready = self.runtime_status.validated,
            .validated = self.runtime_status.validated,
            .namespace_count = namespaces.len,
        });
    }

    fn handleHealthz(self: *HttpHandler) !HttpResponse {
        return try jsonResponse(self.alloc, 200, .{ .status = "ok" });
    }

    fn handleReadyz(self: *HttpHandler) !HttpResponse {
        const ready = self.runtime_status.validated;
        return try jsonResponse(self.alloc, if (ready) 200 else 503, .{
            .status = if (ready) "ready" else "not_ready",
            .validated = ready,
        });
    }

    fn handleStatus(self: *HttpHandler) !HttpResponse {
        var status = self.runtime_status.*;
        // A runtime that has not validated readiness must not advertise the
        // optimistic default as authoritative health. Preserve any explicit
        // failure state supplied by the runtime owner.
        if (!status.validated and status.health == .healthy) status.health = .unknown;
        return try jsonResponse(self.alloc, 200, status);
    }

    fn handleMetrics(self: *HttpHandler) !HttpResponse {
        const namespaces = try self.catalog.listNamespacesAlloc(self.alloc);
        defer self.catalog.freeNamespaces(self.alloc, namespaces);

        var namespace_metrics = try self.alloc.alloc(api_types.MetricsNamespace, namespaces.len);
        errdefer self.alloc.free(namespace_metrics);

        var initialized: usize = 0;
        errdefer {
            for (namespace_metrics[0..initialized]) |*ns| ns.deinit(self.alloc);
            self.alloc.free(namespace_metrics);
        }

        var total_pending_records: u64 = 0;
        var total_retained_versions: usize = 0;
        var total_retained_artifacts: usize = 0;
        var publish_recommended_namespaces: usize = 0;
        var namespaces_with_head_republish_pending: usize = 0;
        var namespaces_with_wal_artifact_publish_pending: usize = 0;
        var namespaces_with_wal_enrichment_publish_pending: usize = 0;
        var namespaces_with_enrichment_in_progress: usize = 0;
        var namespaces_with_enrichment_complete: usize = 0;
        var namespaces_with_enrichment_executing: usize = 0;
        var namespaces_with_enrichment_awaiting_execution: usize = 0;
        var namespaces_with_enrichment_deferred_for_publish_threshold: usize = 0;
        var namespaces_with_enrichment_ready_for_publish: usize = 0;
        var namespaces_with_full_text_materialization_pending: usize = 0;
        var namespaces_with_dense_vector_materialization_pending: usize = 0;
        var namespaces_with_sparse_vector_materialization_pending: usize = 0;
        var namespaces_with_chunk_preview_materialization_pending: usize = 0;
        var namespaces_with_chunk_embeddings_materialization_pending: usize = 0;
        var namespaces_with_rerank_terms_materialization_pending: usize = 0;
        var total_enrichment_pending_documents: u64 = 0;
        var lexical_sparse_incomplete_namespaces: usize = 0;
        var chunk_preview_incomplete_namespaces: usize = 0;
        var chunk_embeddings_incomplete_namespaces: usize = 0;
        var rerank_terms_incomplete_namespaces: usize = 0;
        const namespace_query_metrics = try self.query.namespaceMetricsAlloc(self.alloc);
        defer {
            for (namespace_query_metrics) |*metric| metric.deinit(self.alloc);
            self.alloc.free(namespace_query_metrics);
        }

        for (namespaces, 0..) |namespace, idx| {
            var status = try self.catalog.buildStatus(namespace.name);
            defer status.deinit(self.alloc);
            const ns_query_metrics = findNamespaceQueryMetrics(namespace_query_metrics, namespace.name);
            const ns_query_count_f32: f32 = if (ns_query_metrics) |metric|
                (if (metric.metrics.total_queries == 0) 0 else @floatFromInt(metric.metrics.total_queries))
            else
                0;

            namespace_metrics[idx] = .{
                .namespace = try self.alloc.dupe(u8, namespace.name),
                .head_version = status.head_version,
                .latest_wal_lsn = status.latest_wal_lsn,
                .freshness_lag_records = status.freshness_lag_records,
                .pending_records = status.pending_records,
                .retained_versions = status.retained_versions,
                .retained_artifacts = status.retained_artifacts,
                .publish_admitted = status.publish_admitted,
                .publish_recommended = status.publish_recommended,
                .next_publish_reason = status.next_publish_reason,
                .mutation_tail_resolution = status.mutation_tail_resolution,
                .head_document_publish_mode = status.head_document_publish_mode,
                .next_document_publish_mode = status.next_document_publish_mode,
                .document_base_version = status.document_base_version,
                .document_lineage_versions = status.document_lineage_versions,
                .pending_materialization_families = status.pending_materialization_families,
                .derived_output_resolutions = status.derived_output_resolutions,
                .compaction_recommended = status.compaction_recommended,
                .mutation_tail_compaction_recommended = status.mutation_tail_compaction_recommended,
                .vector_compaction_recommended = status.vector_compaction_recommended,
                .vector_compaction_driver_index_name = if (status.vector_compaction_driver_index_name) |value| try self.alloc.dupe(u8, value) else null,
                .vector_compaction_distance_metric = status.vector_compaction_distance_metric,
                .vector_cluster_count = status.vector_cluster_count,
                .vector_target_cluster_count = status.vector_target_cluster_count,
                .vector_base_probe_count = status.vector_base_probe_count,
                .vector_target_base_probe_count = status.vector_target_base_probe_count,
                .vector_shortlist_multiplier = status.vector_shortlist_multiplier,
                .vector_target_shortlist_multiplier = status.vector_target_shortlist_multiplier,
                .vector_cluster_imbalance = status.vector_cluster_imbalance,
                .vector_cluster_distance_span_max = status.vector_cluster_distance_span_max,
                .enrichment_enabled = status.enrichment_enabled,
                .lexical_sparse_model_preference = status.lexical_sparse_model_preference,
                .lexical_sparse_complete = status.lexical_sparse_complete,
                .chunk_preview_enabled = status.chunk_preview_enabled,
                .chunk_preview_complete = status.chunk_preview_complete,
                .chunk_embeddings_enabled = status.chunk_embeddings_enabled,
                .chunk_embeddings_model_preference = status.chunk_embeddings_model_preference,
                .chunk_embeddings_complete = status.chunk_embeddings_complete,
                .rerank_terms_enabled = status.rerank_terms_enabled,
                .rerank_terms_complete = status.rerank_terms_complete,
                .enrichment_failure_policy = status.enrichment_failure_policy,
                .enrichment_active_stage = status.enrichment_active_stage,
                .enrichment_stage_source = status.enrichment_stage_source,
                .enrichment_stage_state = status.enrichment_stage_state,
                .enrichment_in_progress = status.enrichment_in_progress,
                .enrichment_complete = status.enrichment_complete,
                .enrichment_pending_documents = status.enrichment_pending_document_count,
                .ann_total_queries = if (ns_query_metrics) |metric| metric.metrics.total_queries else 0,
                .ann_vector_queries = if (ns_query_metrics) |metric| metric.metrics.vector_queries else 0,
                .ann_hybrid_queries = if (ns_query_metrics) |metric| metric.metrics.hybrid_queries else 0,
                .ann_sparse_queries = if (ns_query_metrics) |metric| metric.metrics.sparse_queries else 0,
                .ann_avg_actual_probes = if (ns_query_count_f32 == 0) 0 else @as(f32, @floatFromInt(ns_query_metrics.?.metrics.total_actual_probes)) / ns_query_count_f32,
                .ann_avg_shortlist_candidates = if (ns_query_count_f32 == 0) 0 else @as(f32, @floatFromInt(ns_query_metrics.?.metrics.total_shortlist_candidates)) / ns_query_count_f32,
                .ann_avg_exact_reranks = if (ns_query_count_f32 == 0) 0 else @as(f32, @floatFromInt(ns_query_metrics.?.metrics.total_exact_reranks)) / ns_query_count_f32,
                .ann_avg_cluster_prunes = if (ns_query_count_f32 == 0) 0 else @as(f32, @floatFromInt(ns_query_metrics.?.metrics.total_cluster_prunes)) / ns_query_count_f32,
            };
            initialized += 1;
            total_pending_records += status.pending_records;
            total_retained_versions += status.retained_versions;
            total_retained_artifacts += status.retained_artifacts;
            if (status.publish_recommended) publish_recommended_namespaces += 1;
            if (status.next_publish_reason) |reason| switch (reason) {
                .head_republish => namespaces_with_head_republish_pending += 1,
                .wal_artifact_update => namespaces_with_wal_artifact_publish_pending += 1,
                .wal_enrichment => namespaces_with_wal_enrichment_publish_pending += 1,
            };
            if (status.pending_materialization_families.full_text) namespaces_with_full_text_materialization_pending += 1;
            if (status.pending_materialization_families.dense_vector) namespaces_with_dense_vector_materialization_pending += 1;
            if (status.pending_materialization_families.sparse_vector) namespaces_with_sparse_vector_materialization_pending += 1;
            if (status.pending_materialization_families.chunk_preview) namespaces_with_chunk_preview_materialization_pending += 1;
            if (status.pending_materialization_families.chunk_embeddings) namespaces_with_chunk_embeddings_materialization_pending += 1;
            if (status.pending_materialization_families.rerank_terms) namespaces_with_rerank_terms_materialization_pending += 1;
            if (status.enrichment_in_progress) namespaces_with_enrichment_in_progress += 1;
            if (status.enrichment_complete) namespaces_with_enrichment_complete += 1;
            if (status.enrichment_stage_state) |stage_state| switch (stage_state) {
                .executing => namespaces_with_enrichment_executing += 1,
                .awaiting_execution => namespaces_with_enrichment_awaiting_execution += 1,
                .deferred_for_publish_threshold => namespaces_with_enrichment_deferred_for_publish_threshold += 1,
                .ready_for_publish => namespaces_with_enrichment_ready_for_publish += 1,
            };
            if (!status.lexical_sparse_complete) lexical_sparse_incomplete_namespaces += 1;
            if (status.chunk_preview_enabled and !status.chunk_preview_complete) chunk_preview_incomplete_namespaces += 1;
            if (status.chunk_embeddings_enabled and !status.chunk_embeddings_complete) chunk_embeddings_incomplete_namespaces += 1;
            if (status.rerank_terms_enabled and !status.rerank_terms_complete) rerank_terms_incomplete_namespaces += 1;
            total_enrichment_pending_documents += status.enrichment_pending_document_count;
        }

        const runtime_stats = if (self.runtime_metrics) |runtime|
            runtime.metricsSnapshot()
        else
            runtime_manager.RuntimeRunStats{};
        const cache_stats = if (self.query_cache) |query_cache|
            query_cache.statsSnapshot()
        else
            query_mod.QueryCacheStats{};
        const query_metrics = self.query.metricsSnapshot();
        const query_count_f32: f32 = if (query_metrics.total_queries == 0) 0 else @floatFromInt(query_metrics.total_queries);
        const query_admission = self.query_admission.stats();
        const write_admission = self.write_admission.stats();

        var result = api_types.MetricsResult{
            .live = true,
            .ready = self.runtime_status.validated,
            .validated = self.runtime_status.validated,
            .query_capacity = query_admission.capacity,
            .query_in_flight = query_admission.in_flight,
            .query_peak_in_flight = query_admission.peak_in_flight,
            .query_rejected_total = query_admission.rejected_total,
            .write_capacity = write_admission.capacity,
            .write_in_flight = write_admission.in_flight,
            .write_peak_in_flight = write_admission.peak_in_flight,
            .write_rejected_total = write_admission.rejected_total,
            .namespace_count = namespaces.len,
            .total_pending_records = total_pending_records,
            .total_retained_versions = total_retained_versions,
            .total_retained_artifacts = total_retained_artifacts,
            .publish_recommended_namespaces = publish_recommended_namespaces,
            .namespaces_with_head_republish_pending = namespaces_with_head_republish_pending,
            .namespaces_with_wal_artifact_publish_pending = namespaces_with_wal_artifact_publish_pending,
            .namespaces_with_wal_enrichment_publish_pending = namespaces_with_wal_enrichment_publish_pending,
            .namespaces_with_enrichment_in_progress = namespaces_with_enrichment_in_progress,
            .namespaces_with_enrichment_complete = namespaces_with_enrichment_complete,
            .namespaces_with_enrichment_executing = namespaces_with_enrichment_executing,
            .namespaces_with_enrichment_awaiting_execution = namespaces_with_enrichment_awaiting_execution,
            .namespaces_with_enrichment_deferred_for_publish_threshold = namespaces_with_enrichment_deferred_for_publish_threshold,
            .namespaces_with_enrichment_ready_for_publish = namespaces_with_enrichment_ready_for_publish,
            .namespaces_with_full_text_materialization_pending = namespaces_with_full_text_materialization_pending,
            .namespaces_with_dense_vector_materialization_pending = namespaces_with_dense_vector_materialization_pending,
            .namespaces_with_sparse_vector_materialization_pending = namespaces_with_sparse_vector_materialization_pending,
            .namespaces_with_chunk_preview_materialization_pending = namespaces_with_chunk_preview_materialization_pending,
            .namespaces_with_chunk_embeddings_materialization_pending = namespaces_with_chunk_embeddings_materialization_pending,
            .namespaces_with_rerank_terms_materialization_pending = namespaces_with_rerank_terms_materialization_pending,
            .total_enrichment_pending_documents = total_enrichment_pending_documents,
            .lexical_sparse_incomplete_namespaces = lexical_sparse_incomplete_namespaces,
            .chunk_preview_incomplete_namespaces = chunk_preview_incomplete_namespaces,
            .chunk_embeddings_incomplete_namespaces = chunk_embeddings_incomplete_namespaces,
            .rerank_terms_incomplete_namespaces = rerank_terms_incomplete_namespaces,
            .published_namespaces = runtime_stats.published_namespaces,
            .publish_budget_rejected_namespaces = runtime_stats.publish_budget_rejected_namespaces,
            .publish_head_conflicts = runtime_stats.publish_head_conflicts,
            .compacted_namespaces = runtime_stats.compacted_namespaces,
            .compact_head_conflicts = runtime_stats.compact_head_conflicts,
            .pruned_namespaces = runtime_stats.pruned_namespaces,
            .prune_gc_conflicts = runtime_stats.prune_gc_conflicts,
            .deleted_versions = runtime_stats.deleted_versions,
            .deleted_artifacts = runtime_stats.deleted_artifacts,
            .wal_records_removed = runtime_stats.wal_records_removed,
            .enriched_namespaces = runtime_stats.enriched_namespaces,
            .enriched_documents = runtime_stats.enriched_documents,
            .enrichment_wal_appends = runtime_stats.enrichment_wal_appends,
            .enrichment_model_documents = runtime_stats.enrichment_model_documents,
            .enrichment_fallback_documents = runtime_stats.enrichment_fallback_documents,
            .enrichment_failed_documents = runtime_stats.enrichment_failed_documents,
            .enrichment_stage_failures = runtime_stats.enrichment_stage_failures,
            .enrichment_conflicts = runtime_stats.enrichment_conflicts,
            .cache_hits = cache_stats.hits,
            .cache_misses = cache_stats.misses,
            .cache_writes = cache_stats.writes,
            .cache_full_hits = cache_stats.full_hits,
            .cache_full_misses = cache_stats.full_misses,
            .cache_full_writes = cache_stats.full_writes,
            .cache_range_hits = cache_stats.range_hits,
            .cache_range_misses = cache_stats.range_misses,
            .cache_range_writes = cache_stats.range_writes,
            .cache_block_hits = cache_stats.block_hits,
            .cache_block_misses = cache_stats.block_misses,
            .cache_block_writes = cache_stats.block_writes,
            .cache_routing_block_hits = cache_stats.routing_block_hits,
            .cache_routing_block_misses = cache_stats.routing_block_misses,
            .cache_routing_block_writes = cache_stats.routing_block_writes,
            .cache_payload_block_hits = cache_stats.payload_block_hits,
            .cache_payload_block_misses = cache_stats.payload_block_misses,
            .cache_payload_block_writes = cache_stats.payload_block_writes,
            .cache_approx_payload_block_hits = cache_stats.approx_payload_block_hits,
            .cache_approx_payload_block_misses = cache_stats.approx_payload_block_misses,
            .cache_approx_payload_block_writes = cache_stats.approx_payload_block_writes,
            .cache_exact_payload_block_hits = cache_stats.exact_payload_block_hits,
            .cache_exact_payload_block_misses = cache_stats.exact_payload_block_misses,
            .cache_exact_payload_block_writes = cache_stats.exact_payload_block_writes,
            .cache_evictions = cache_stats.evictions,
            .cache_bypasses = cache_stats.bypasses,
            .cache_integrity_failures = cache_stats.integrity_failures,
            .cache_current_bytes = cache_stats.current_bytes,
            .cache_pinned_bytes = cache_stats.pinned_bytes,
            .cache_payload_bytes = cache_stats.payload_bytes,
            .cache_pinned_block_count = cache_stats.pinned_block_count,
            .cache_payload_block_count = cache_stats.payload_block_count,
            .cache_max_bytes = cache_stats.max_bytes,
            .cache_max_payload_bytes = cache_stats.max_payload_bytes,
            .ann_total_queries = query_metrics.total_queries,
            .ann_vector_queries = query_metrics.vector_queries,
            .ann_hybrid_queries = query_metrics.hybrid_queries,
            .ann_sparse_queries = query_metrics.sparse_queries,
            .ann_total_actual_probes = query_metrics.total_actual_probes,
            .ann_total_shortlist_candidates = query_metrics.total_shortlist_candidates,
            .ann_total_quantized_candidates = query_metrics.total_quantized_candidates,
            .ann_total_exact_reranks = query_metrics.total_exact_reranks,
            .ann_total_cluster_prunes = query_metrics.total_cluster_prunes,
            .ann_avg_actual_probes = if (query_count_f32 == 0) 0 else @as(f32, @floatFromInt(query_metrics.total_actual_probes)) / query_count_f32,
            .ann_avg_shortlist_candidates = if (query_count_f32 == 0) 0 else @as(f32, @floatFromInt(query_metrics.total_shortlist_candidates)) / query_count_f32,
            .ann_avg_quantized_candidates = if (query_count_f32 == 0) 0 else @as(f32, @floatFromInt(query_metrics.total_quantized_candidates)) / query_count_f32,
            .ann_avg_exact_reranks = if (query_count_f32 == 0) 0 else @as(f32, @floatFromInt(query_metrics.total_exact_reranks)) / query_count_f32,
            .ann_avg_cluster_prunes = if (query_count_f32 == 0) 0 else @as(f32, @floatFromInt(query_metrics.total_cluster_prunes)) / query_count_f32,
            .namespaces = namespace_metrics,
        };
        defer result.deinit(self.alloc);
        return try jsonResponse(self.alloc, 200, result);
    }

    fn handleListNamespaces(self: *HttpHandler) !HttpResponse {
        const namespaces = try self.catalog.listNamespacesAlloc(self.alloc);
        defer self.catalog.freeNamespaces(self.alloc, namespaces);
        return try jsonResponse(self.alloc, 200, namespaces);
    }

    fn handleListTables(self: *HttpHandler) !HttpResponse {
        const tables = try self.catalog.listTablesAlloc(self.alloc);
        defer self.catalog.freeTables(self.alloc, tables);

        const result = try self.alloc.alloc(api_types.TableRecord, tables.len);
        var initialized: usize = 0;
        defer {
            for (result[0..initialized]) |*record| record.deinit(self.alloc);
            self.alloc.free(result);
        }

        for (tables, 0..) |table, idx| {
            result[idx] = .{
                .table_name = try self.alloc.dupe(u8, table.table_name),
                .created_at_ns = table.created_at_ns,
                .policy = table.policy,
                .schema_json = try self.alloc.dupe(u8, table.schema_json),
                .read_schema_json = try self.alloc.dupe(u8, table.read_schema_json),
                .indexes_json = try self.alloc.dupe(u8, table.indexes_json),
            };
            initialized += 1;
        }

        return try jsonResponse(self.alloc, 200, result);
    }

    fn handleEnsureNamespace(self: *HttpHandler, namespace: []const u8, body: []const u8) !HttpResponse {
        if (try self.requireMutableRoute()) |resp| return resp;
        const req = parseEnsureNamespaceRequest(self.alloc, body) catch return try textResponse(self.alloc, 400, "invalid namespace request");
        const policy = req.policy orelse catalog_mod.NamespacePolicy{};
        const created = try self.catalog.ensureNamespaceWithPolicy(namespace, req.created_at_ns, policy);

        var result = api_types.EnsureNamespaceResult{
            .namespace = try self.alloc.dupe(u8, namespace),
            .created = created,
            .created_at_ns = req.created_at_ns,
            .policy = if (created) policy else try self.catalog.getPolicy(namespace),
        };
        defer result.deinit(self.alloc);
        return try jsonResponse(self.alloc, if (created) 201 else 200, result);
    }

    fn handleEnsureTable(self: *HttpHandler, table_name: []const u8, body: []const u8) !HttpResponse {
        if (try self.requireMutableRoute()) |resp| return resp;
        var req = parseEnsureTableRequest(self.alloc, body) catch return try textResponse(self.alloc, 400, "invalid table request");
        defer req.deinit(self.alloc);
        @import("../catalog/storage_capabilities.zig").requireDefinition(self.alloc, req.schema_json orelse "", req.read_schema_json orelse "", req.indexes_json orelse "") catch |err| switch (err) {
            error.RelationalStorageUnavailable => return try textResponse(self.alloc, 405, "relational tables and constraints require the native storage-owner runtime"),
            error.OutOfMemory => return err,
            else => return try textResponse(self.alloc, 400, "invalid table definition"),
        };
        const policy = req.policy orelse catalog_mod.NamespacePolicy{};
        const indexes_json = req.indexes_json orelse tables_api.default_indexes_json;
        tables_api.validatePublicAlgebraicIndexesJson(self.alloc, indexes_json) catch |err| switch (err) {
            error.InvalidCreateTableRequest => return try textResponse(self.alloc, 400, "unsupported table index configuration"),
            else => return err,
        };
        validateServerlessIndexCatalog(self.alloc, indexes_json) catch |err| switch (err) {
            error.UnsupportedGraphMetricRefreshMode => return try textResponse(self.alloc, 400, "manual graph metric refresh is not supported in serverless; use background refresh"),
            error.GraphMetricConfigurationLimitExceeded => return try textResponse(self.alloc, 400, "graph metric configuration exceeds serverless limits (maximum 16 graph metric indexes, 16 metrics per graph, 64 metrics total, 64 edge types per filter, 256-byte index names, and 128-byte metric names)"),
            error.UnsupportedServerlessArtifactIndexSources => return try unsupportedArtifactIndexSourcesResponse(self.alloc),
            error.UnsupportedCreateTableRequest, error.InvalidTableIndexMetadata => return try textResponse(self.alloc, 400, "unsupported table index configuration"),
            error.InvalidServerlessEnrichment => return try textResponse(self.alloc, 400, "invalid enrichment declaration: \"enrichments\" must hold valid enrichment configs"),
            error.UnsupportedServerlessEnrichment => return try textResponse(self.alloc, 400, "unsupported enrichment in serverless: grouped sources, prior context, graph neighbor context and cross-document context sources are not available"),
            else => return err,
        };
        const created = try self.catalog.ensureTableWithDefinition(
            table_name,
            req.created_at_ns,
            policy,
            req.schema_json orelse "",
            req.read_schema_json orelse "",
            indexes_json,
        );

        if (!created) {
            const has_definition_update = req.schema_json != null or req.read_schema_json != null or req.indexes_json != null;
            if (has_definition_update) {
                var table = (try self.catalog.getTableAlloc(self.alloc, table_name)) orelse return try textResponse(self.alloc, 404, "not found");
                defer table.deinit(self.alloc);
                _ = self.catalog.setTableDefinition(
                    table_name,
                    req.schema_json orelse table.schema_json,
                    req.read_schema_json orelse table.read_schema_json,
                    req.indexes_json orelse table.indexes_json,
                ) catch |err| switch (err) {
                    error.RelationalStorageUnavailable => return try textResponse(self.alloc, 405, "relational tables and constraints require the native storage-owner runtime"),
                    else => return err,
                };
            }
            return try jsonResponse(self.alloc, 200, struct {}{});
        }

        var result = api_types.EnsureTableResult{
            .table_name = try self.alloc.dupe(u8, table_name),
            .created = true,
            .created_at_ns = req.created_at_ns,
            .policy = policy,
        };
        defer result.deinit(self.alloc);
        return try jsonResponse(self.alloc, 201, result);
    }

    fn handleListTableIndexes(self: *HttpHandler, table_name: []const u8) !HttpResponse {
        var table = (try self.catalog.getTableAlloc(self.alloc, table_name)) orelse return try textResponse(self.alloc, 404, "not found");
        defer table.deinit(self.alloc);
        var status = self.catalog.tableBuildStatus(table_name) catch |err| {
            std.log.err("table index list status failed table={s} err={}", .{ table_name, err });
            return error.InternalFailure;
        };
        defer status.deinit(self.alloc);
        const metric_statuses = try self.graphMetricIndexStatusesAlloc(table_name, table.indexes_json, null, .none);
        defer freeServerlessGraphMetricStatuses(self.alloc, metric_statuses);
        const body = encodeServerlessIndexListWithGraphMetricsAlloc(self.alloc, table.indexes_json, status, metric_statuses) catch |err| {
            std.log.err("table index list encode failed table={s} err={}", .{ table_name, err });
            return error.InternalFailure;
        };
        defer self.alloc.free(body);
        return try jsonSliceResponse(self.alloc, 200, body);
    }

    fn handleGetTableIndex(self: *HttpHandler, table_name: []const u8, index_name: []const u8) !HttpResponse {
        var table = (try self.catalog.getTableAlloc(self.alloc, table_name)) orelse return try textResponse(self.alloc, 404, "not found");
        defer table.deinit(self.alloc);
        var status = self.catalog.tableBuildStatus(table_name) catch |err| {
            std.log.err("table index status failed table={s} index={s} err={}", .{ table_name, index_name, err });
            return error.InternalFailure;
        };
        defer status.deinit(self.alloc);
        const metric_statuses = try self.graphMetricIndexStatusesAlloc(table_name, table.indexes_json, index_name, .none);
        defer freeServerlessGraphMetricStatuses(self.alloc, metric_statuses);
        const body = (encodeServerlessSingleIndexWithGraphMetricsAlloc(self.alloc, table.indexes_json, index_name, status, metric_statuses) catch |err| {
            std.log.err("table index encode failed table={s} index={s} err={}", .{ table_name, index_name, err });
            return error.InternalFailure;
        }) orelse {
            return try textResponse(self.alloc, 404, "not found");
        };
        defer self.alloc.free(body);
        return try jsonSliceResponse(self.alloc, 200, body);
    }

    fn graphMetricIndexStatusesAlloc(
        self: *HttpHandler,
        table_name: []const u8,
        indexes_json: []const u8,
        only_index_name: ?[]const u8,
        cancellation: CancellationToken,
    ) ![]ServerlessGraphMetricStatus {
        try cancellation.check();
        const specs = try build_mod.graph_metric_config.parseIndexSpecsAlloc(self.alloc, indexes_json);
        defer build_mod.graph_metric_config.freeIndexSpecs(self.alloc, specs);
        var status_count: usize = 0;
        for (specs) |spec| {
            if (only_index_name) |name| if (!std.mem.eql(u8, spec.index_name, name)) continue;
            status_count = std.math.add(usize, status_count, spec.configs.len) catch return error.OutOfMemory;
        }
        if (status_count == 0) return try self.alloc.alloc(ServerlessGraphMetricStatus, 0);

        const statuses = try self.alloc.alloc(ServerlessGraphMetricStatus, status_count);
        var initialized: usize = 0;
        errdefer {
            for (statuses[0..initialized]) |*status| status.deinit(self.alloc);
            self.alloc.free(statuses);
        }

        const namespace = self.catalog.resolveTableNamespaceAlloc(table_name) catch |err| switch (err) {
            error.FileNotFound => null,
            else => return err,
        };
        defer if (namespace) |value| self.alloc.free(value);
        var maybe_session: ?query_mod.QuerySession = if (namespace) |value|
            self.query.openHeadSession(value) catch |err| switch (err) {
                error.FileNotFound => null,
                else => return err,
            }
        else
            null;
        defer if (maybe_session) |*session| session.deinit();
        if (maybe_session) |*session| session.setCancellation(cancellation);

        for (specs) |spec| {
            if (only_index_name) |name| if (!std.mem.eql(u8, spec.index_name, name)) continue;
            for (spec.configs) |config| {
                try cancellation.check();
                const owned_index_name = try self.alloc.dupe(u8, spec.index_name);
                var index_name_moved = false;
                errdefer if (!index_name_moved) self.alloc.free(owned_index_name);
                const owned_metric_name = try self.alloc.dupe(u8, config.name);
                var metric_name_moved = false;
                errdefer if (!metric_name_moved) self.alloc.free(owned_metric_name);
                var status = ServerlessGraphMetricStatus{
                    .index_name = owned_index_name,
                    .metric_name = owned_metric_name,
                    .kind = config.kind,
                    .config_fingerprint = build_mod.lake_graph_metric.configFingerprint(config),
                    .state = .pending,
                };
                index_name_moved = true;
                metric_name_moved = true;
                var status_moved = false;
                errdefer if (!status_moved) status.deinit(self.alloc);

                if (maybe_session) |*session| {
                    const graph_index = session.findNamedArtifactIndex(.graph_segment, spec.index_name);
                    const artifact_name = try graph_metric_segment_mod.artifactNameAlloc(self.alloc, spec.index_name, config.name);
                    defer self.alloc.free(artifact_name);
                    const metric_index = session.findNamedArtifactIndex(.graph_metric_segment, artifact_name);
                    if (graph_index != null and metric_index != null) {
                        const metric_ref = session.artifactRef(metric_index.?).?;
                        const graph_ref = session.artifactRef(graph_index.?).?;
                        status.published_generation = if (metric_ref.published_generation != 0)
                            metric_ref.published_generation
                        else
                            session.manifest.version;
                        status.materializer_fingerprint = metric_ref.materializer_fingerprint;
                        const source_checksum = blk: {
                            artifacts_mod.validateSha256ArtifactIdentity(graph_ref.artifact_id, graph_ref.checksum) catch break :blk null;
                            break :blk artifacts_mod.sha256DigestFromChecksum(graph_ref.checksum) catch null;
                        };
                        const valid_identity = metric_ref.graph_metric_config_fingerprint == status.config_fingerprint;
                        const valid_source = if (source_checksum) |digest|
                            std.mem.eql(u8, &digest, &metric_ref.graph_metric_source_checksum)
                        else
                            false;
                        const current_policy = metric_ref.materializer_fingerprint == build_mod.lake_graph_metric.materializerFingerprint(.{});
                        const current_format = metric_ref.metadata_version == graph_metric_segment_mod.wire_version;
                        status.state = if (!valid_identity or !valid_source or !current_policy or !current_format)
                            .stale
                        else switch (metric_ref.graph_metric_materialization_state) {
                            .ready => .ready,
                            .rejected => .rejected,
                        };
                        status.rejection_reason = @fromBackingInt(@backingInt(metric_ref.graph_metric_rejection_reason));
                    }
                }
                statuses[initialized] = status;
                initialized += 1;
                status_moved = true;
            }
        }
        return statuses;
    }

    fn handleCreateTableIndex(self: *HttpHandler, table_name: []const u8, index_name: []const u8, body: []const u8) !HttpResponse {
        if (try self.requireMutableRoute()) |resp| return resp;
        var table = (try self.catalog.getTableAlloc(self.alloc, table_name)) orelse return try textResponse(self.alloc, 404, "not found");
        defer table.deinit(self.alloc);

        const index_json = table_contract.parseCreateIndexRequest(self.alloc, index_name, body) catch {
            return try textResponse(self.alloc, 400, "invalid create index request");
        };
        defer self.alloc.free(index_json);
        tables_api.validatePublicAlgebraicIndexJson(self.alloc, index_json) catch |err| switch (err) {
            error.InvalidCreateTableRequest => return try textResponse(self.alloc, 400, "unsupported index configuration"),
            else => return err,
        };
        const expanded_index_json = tables_api.expandSchemaDerivedAlgebraicIndexAlloc(self.alloc, table_name, index_json, table.schema_json) catch |err| switch (err) {
            error.InvalidCreateTableRequest, error.UnsupportedCreateTableRequest => return try textResponse(self.alloc, 400, "unsupported index configuration"),
            else => return err,
        };
        defer self.alloc.free(expanded_index_json);

        table_writes.validateIndexConfig(self.alloc, index_name, expanded_index_json) catch |err| switch (err) {
            error.InvalidCreateTableRequest, error.UnsupportedCreateTableRequest => return try textResponse(self.alloc, 400, "unsupported index configuration"),
            else => return err,
        };

        const next_indexes_json = try indexes_api.addIndexToTableIndexesJson(self.alloc, table.indexes_json, index_name, expanded_index_json);
        defer self.alloc.free(next_indexes_json);
        validateServerlessIndexCatalog(self.alloc, next_indexes_json) catch |err| switch (err) {
            error.UnsupportedGraphMetricRefreshMode => return try textResponse(self.alloc, 400, "manual graph metric refresh is not supported in serverless; use background refresh"),
            error.GraphMetricConfigurationLimitExceeded => return try textResponse(self.alloc, 400, "graph metric configuration exceeds serverless limits (maximum 16 graph metric indexes, 16 metrics per graph, 64 metrics total, 64 edge types per filter, 256-byte index names, and 128-byte metric names)"),
            error.UnsupportedServerlessArtifactIndexSources => return try unsupportedArtifactIndexSourcesResponse(self.alloc),
            error.UnsupportedCreateTableRequest => return try textResponse(self.alloc, 400, "unsupported index configuration"),
            error.InvalidTableIndexMetadata => return try textResponse(self.alloc, 400, "invalid index configuration"),
            error.InvalidServerlessEnrichment => return try textResponse(self.alloc, 400, "invalid enrichment declaration: \"enrichments\" must hold valid enrichment configs"),
            error.UnsupportedServerlessEnrichment => return try textResponse(self.alloc, 400, "unsupported enrichment in serverless: grouped sources, prior context, graph neighbor context and cross-document context sources are not available"),
            else => return err,
        };

        const updated = try self.catalog.setTableDefinition(
            table_name,
            table.schema_json,
            table.read_schema_json,
            next_indexes_json,
        );
        if (!updated) return try textResponse(self.alloc, 404, "not found");
        return try jsonResponse(self.alloc, 201, struct {}{});
    }

    fn handleDeleteTableIndex(self: *HttpHandler, table_name: []const u8, index_name: []const u8) !HttpResponse {
        if (try self.requireMutableRoute()) |resp| return resp;
        var table = (try self.catalog.getTableAlloc(self.alloc, table_name)) orelse return try textResponse(self.alloc, 404, "not found");
        defer table.deinit(self.alloc);

        const next_indexes_json = (try indexes_api.removeIndexFromTableIndexesJson(self.alloc, table.indexes_json, index_name)) orelse {
            return try textResponse(self.alloc, 404, "not found");
        };
        defer self.alloc.free(next_indexes_json);

        const updated = try self.catalog.setTableDefinition(
            table_name,
            table.schema_json,
            table.read_schema_json,
            next_indexes_json,
        );
        if (!updated) return try textResponse(self.alloc, 404, "not found");
        return try jsonResponse(self.alloc, 201, struct {}{});
    }

    fn handleIngestBatch(self: *HttpHandler, namespace: []const u8, body: []const u8) !HttpResponse {
        if (try self.requireMutableRoute()) |resp| return resp;
        self.catalog.ensureNamespaceWritesAllowed(namespace) catch |err| switch (err) {
            error.RelationalStorageUnavailable => return try textResponse(self.alloc, 405, "relational writes require the native storage-owner runtime"),
            error.ExternalTableReadOnly => return try textResponse(self.alloc, 405, "external table is read-only"),
            else => return try textResponse(self.alloc, 500, "write admission failed"),
        };
        var status = self.catalog.buildStatus(namespace) catch return try textResponse(self.alloc, 500, "status failed");
        defer status.deinit(self.alloc);
        if (!status.publish_admitted) {
            return try textResponse(self.alloc, 429, "namespace backpressured");
        }

        const req = parseIngestBatchRequest(self.alloc, namespace, body) catch return try textResponse(self.alloc, 400, "invalid ingest request");
        defer freeDocumentMutations(self.alloc, req.mutations);

        return ingestResponse(self.alloc, self.api, req, null);
    }

    fn handleIngestTableBatch(self: *HttpHandler, table_name: []const u8, body: []const u8) !HttpResponse {
        if (try self.requireMutableRoute()) |resp| return resp;
        self.catalog.ensureTableWritesAllowed(table_name) catch |err| switch (err) {
            error.RelationalStorageUnavailable => return try textResponse(self.alloc, 405, "relational writes require the native storage-owner runtime"),
            error.NamespaceNotFound => return try textResponse(self.alloc, 404, "not found"),
            error.ExternalTableReadOnly => return try textResponse(self.alloc, 405, "external table is read-only"),
            else => return try textResponse(self.alloc, 500, "write admission failed"),
        };
        var status = self.catalog.tableBuildStatus(table_name) catch return try textResponse(self.alloc, 500, "status failed");
        defer status.deinit(self.alloc);
        if (!status.publish_admitted) {
            return try textResponse(self.alloc, 429, "table backpressured");
        }

        var parsed = ant_json.parseFromSlice(api_types.TableIngestBatchInputBody, self.alloc, body, .{}) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return try textResponse(self.alloc, 400, "invalid ingest request"),
        };
        defer parsed.deinit();
        const mutations = lowerTableIngestMutationsAlloc(self.alloc, parsed.value.mutations) catch |err| switch (err) {
            error.OutOfMemory => return err,
            error.InvalidDocumentMutation => return try textResponse(
                self.alloc,
                400,
                "upserts require an object document and deletes must omit document",
            ),
        };
        defer self.alloc.free(mutations);
        const namespace = self.catalog.resolveTableNamespaceAlloc(table_name) catch return try textResponse(self.alloc, 404, "not found");
        defer self.alloc.free(namespace);

        return ingestResponse(self.alloc, self.api, .{
            .namespace = namespace,
            .timestamp_ns = parsed.value.timestamp_ns,
            .mutations = mutations,
        }, table_name);
    }

    fn handleTableBatch(self: *HttpHandler, table_name: []const u8, body: []const u8, request: api_operation.RequestContext) !HttpResponse {
        var api = self.tableApi(request.cancellation);
        api.request = request;
        if (try seed_planning.requested(self.alloc, body)) {
            const namespace = self.catalog.resolveTableNamespaceAlloc(table_name) catch |err| switch (err) {
                error.NamespaceNotFound => return textResponse(self.alloc, 404, "not found"),
                else => return err,
            };
            defer self.alloc.free(namespace);
            var declarations = try self.namedDeclarations(table_name);
            defer declarations.deinit(self.alloc);
            var owner = SeedPlanOwner{ .declarations = declarations, .handler = self, .namespace = namespace, .cancellation = request.cancellation };
            defer owner.read.deinit(self.alloc);
            const plan = seed_planning.planTableBatch(self.alloc, &owner, table_name, body) catch |err| switch (err) {
                error.InvalidBatchRequest => return textResponse(self.alloc, 400, "invalid batch request"),
                error.ValueTooLong => return textResponse(self.alloc, 413, "value too large"),
                else => return err,
            };
            defer self.alloc.free(plan);
            return jsonSliceResponse(self.alloc, 200, plan);
        }
        var resp = try public_table_http.handleTableBatch(self.alloc, table_name, body, api);
        defer resp.deinit(self.alloc);
        return switch (resp.status) {
            201, 202 => try jsonSliceResponse(self.alloc, resp.status, resp.body),
            else => if (resp.json)
                try jsonSliceResponse(self.alloc, resp.status, resp.body)
            else
                try textResponse(self.alloc, resp.status, resp.body),
        };
    }

    /// One pinned live view or one materialization of a legacy layout.
    /// The same bodies and versions back every key in a validation request.
    const SeedRead = struct {
        live: ?*query_mod.LiveSession = null,
        documents: ?[]query_materializer.Document = null,
        index: std.StringHashMapUnmanaged(*const query_materializer.Document) = .empty,
        point: ?[]const u8 = null,

        fn deinit(read: *SeedRead, alloc: Allocator) void {
            read.index.deinit(alloc);
            if (read.documents) |docs| query_materializer.freeDocuments(alloc, docs);
            if (read.live) |live| live.deinit();
        }

        fn open(read: *SeedRead, handler: *HttpHandler, namespace: []const u8, cancel: CancellationToken, allow_materialized: bool) !void {
            try cancel.check();
            if (read.live != null or read.documents != null) return;
            read.live = try handler.openSeedRead(namespace, read.point, cancel);
            // LiveSession.open checks the published manifest for document facts.
            // A point read satisfied by the WAL overlay need not fetch the root.
            if (read.live != null) return;
            if (!allow_materialized) return error.CommitRequirementUnavailable;
            read.documents = try handler.allocLatestDocumentsAlloc(namespace);
            for (read.documents.?) |*doc| try read.index.put(handler.alloc, doc.doc_id, doc);
        }

        fn lookupAlloc(read: *const SeedRead, alloc: Allocator, key: []const u8) !?[]const u8 {
            if (read.live) |live| return try live.lookupAlloc(key);
            const doc = read.index.get(key) orelse return null;
            return try alloc.dupe(u8, doc.body);
        }

        fn version(read: *const SeedRead, key: []const u8) !u64 {
            if (read.live) |live| return live.documentVersion(key);
            return if (read.index.get(key)) |doc| doc.last_lsn else 0;
        }
    };

    const SeedPlanOwner = struct {
        handler: *HttpHandler,
        namespace: []const u8,
        declarations: catalog_mod.named_enrichments.Declarations,
        cancellation: CancellationToken,

        read: SeedRead = .{},

        pub fn selectKeys(self: *@This(), keys: []const []const u8) void {
            self.read.point = if (keys.len == 1) keys[0] else null;
        }

        pub fn lookup(self: *@This(), a: Allocator, table: []const u8, key: []const u8, opts: db_types.LookupOptions, consistency: anytype) !?db_types.LookupResult {
            _ = consistency;
            _ = table;
            var plan = try @import("antfly_local_sources").storage_db_artifact_seed_plan.parse(a, opts.seed_plan_json);
            defer plan.deinit();
            const req = db_types.BatchRequest{ .writes = plan.writes, .deletes = plan.deletes, .transforms = plan.transforms, .predicates = plan.predicates };
            try local_artifact_seeds.requireSeedOnlyTransformBindings(a, req, self.declarations, externallyMaintainedSeed);
            if (req.predicates.len != 0) {
                try self.read.open(self.handler, self.namespace, self.cancellation, true);
                const version = try self.read.version(key);
                for (req.predicates) |predicate| if (predicate.expected_version != version) return error.VersionConflict;
            }
            const mutations = try self.handler.resolveTableBatchMutationsAlloc(self.namespace, req, self.cancellation, &self.read);
            defer freeDocumentMutations(self.handler.alloc, mutations);
            var outcomes = SeedOutcomes.empty;
            defer freeSeedOutcomes(self.handler.alloc, &outcomes);
            try self.handler.acceptNamedOutputs(self.declarations, self.namespace, mutations, self.cancellation, &outcomes, &self.read);
            return .{ .json = try std.json.Stringify.valueAlloc(a, .{ .seeds = outcomes.items }, .{ .emit_null_optional_fields = false }) };
        }
    };

    fn handlePublicTableListIndexes(self: *HttpHandler, table_name: []const u8) !HttpResponse {
        return self.handleIndexResource(table_name, null, .{});
    }

    fn handlePublicTableGetIndex(self: *HttpHandler, table_name: []const u8, index_name: []const u8) !HttpResponse {
        return self.handleIndexResource(table_name, index_name, .{});
    }

    /// Typed native hosting entry point: names are data, never URL fragments.
    pub fn handleIndexResource(self: *HttpHandler, table_name: []const u8, index_name: ?[]const u8, context: api_operation.RequestContext) !HttpResponse {
        const guard = http_types.RequestGuard{ .context = try context.platformDeadline() };
        try guard.context.ensureActive();
        var resp = if (index_name) |name|
            try public_table_http.handleTableGetIndex(self.alloc, table_name, name, self.tableApi(guard.token()))
        else
            try public_table_http.handleTableListIndexes(self.alloc, table_name, self.tableApi(guard.token()));
        defer resp.deinit(self.alloc);
        try guard.context.ensureActive();
        return if (resp.json) try jsonSliceResponse(self.alloc, resp.status, resp.body) else try textResponse(self.alloc, resp.status, resp.body);
    }

    fn handlePublicTableCreateIndex(self: *HttpHandler, table_name: []const u8, index_name: []const u8, body: []const u8) !HttpResponse {
        var resp = try public_table_http.handleTableCreateIndex(self.alloc, table_name, index_name, body, self.tableApi(.none));
        defer resp.deinit(self.alloc);
        return switch (resp.status) {
            201 => try typedJsonResponse(indexes_openapi.types.CreatedIndex, self.alloc, 201, resp.body),
            else => try textResponse(self.alloc, resp.status, resp.body),
        };
    }

    fn handlePublicTableDeleteIndex(self: *HttpHandler, table_name: []const u8, index_name: []const u8) !HttpResponse {
        var resp = try public_table_http.handleTableDeleteIndex(self.alloc, table_name, index_name, self.tableApi(.none));
        defer resp.deinit(self.alloc);
        return switch (resp.status) {
            201 => try typedJsonResponse(struct {}, self.alloc, 201, resp.body),
            else => try textResponse(self.alloc, resp.status, resp.body),
        };
    }

    fn publicationFailureResponse(alloc: std.mem.Allocator, err: anyerror) !?HttpResponse {
        return switch (err) {
            error.ExternalSourcePlanResolverUnavailable, error.ExternalSourcePlanRequired => try textResponse(alloc, 503, "external source resolution is required; configure an external source resolver before publishing"),
            error.WorkLeaseLost, error.ManifestVersionRetired, error.ManifestReadLeaseExpired, error.ManifestReadLeaseContended, error.DocumentFactsSourceChanged => blk: {
                var response = try textResponse(alloc, 503, "publication authority changed or another builder is active; retry");
                response.retry_after_seconds = 1;
                break :blk response;
            },
            error.GraphPageRecordTooLarge => try textResponse(alloc, 422, "encoded graph identity exceeds the 256 KiB composite key limit; shorten node, edge-type, or table identifiers"),
            else => null,
        };
    }

    fn handleBuildNamespace(self: *HttpHandler, namespace: []const u8) !HttpResponse {
        if (try self.requirePublishRoute()) |resp| return resp;
        var result = self.catalog.buildNamespace(namespace) catch |err| switch (err) {
            error.HeadChanged => return try textResponse(self.alloc, 409, "head changed"),
            error.LakeSidecarBuildBudgetExceeded => return try textResponse(self.alloc, 422, "sidecar build exceeds resource limits; published head is unchanged"),
            else => return (try publicationFailureResponse(self.alloc, err)) orelse try textResponse(self.alloc, 500, "build failed"),
        };
        defer result.deinit(self.alloc);
        return try jsonResponse(self.alloc, 202, result);
    }

    fn handleBuildTable(self: *HttpHandler, table_name: []const u8) !HttpResponse {
        if (try self.requirePublishRoute()) |resp| return resp;
        var result = self.catalog.buildTable(table_name) catch |err| switch (err) {
            error.NamespaceNotFound => return try textResponse(self.alloc, 404, "not found"),
            error.HeadChanged => return try textResponse(self.alloc, 409, "head changed"),
            error.LakeSidecarBuildBudgetExceeded => return try textResponse(self.alloc, 422, "sidecar build exceeds resource limits; published head is unchanged"),
            else => return (try publicationFailureResponse(self.alloc, err)) orelse try textResponse(self.alloc, 500, "build failed"),
        };
        defer result.deinit(self.alloc);
        var table_result = api_types.TableBuildResult{
            .table_name = try self.alloc.dupe(u8, table_name),
            .published = result.published,
            .version = result.version,
            .wal_start_lsn = result.wal_start_lsn,
            .wal_end_lsn = result.wal_end_lsn,
            .artifact_count = result.artifact_count,
        };
        defer table_result.deinit(self.alloc);
        return try jsonResponse(self.alloc, 202, table_result);
    }

    fn handleBuildStatus(self: *HttpHandler, namespace: []const u8) !HttpResponse {
        var status = self.catalog.buildStatus(namespace) catch |err| switch (err) {
            error.LakeSidecarBuildBudgetExceeded => return try textResponse(self.alloc, 422, "publication prediction exceeds resource limits; published head is unchanged"),
            else => return (try publicationFailureResponse(self.alloc, err)) orelse try textResponse(self.alloc, 500, "status failed"),
        };
        defer status.deinit(self.alloc);
        return try jsonResponse(self.alloc, 200, status);
    }

    /// The current document and its version (`X-Antfly-Version`), the
    /// precondition a transform names in `expected_version`.
    fn handleTableLookup(self: *HttpHandler, table_name: []const u8, key: []const u8, cancellation: CancellationToken) !HttpResponse {
        const namespace = self.catalog.resolveTableNamespaceAlloc(table_name) catch |err| switch (err) {
            error.NamespaceNotFound => return try textResponse(self.alloc, 404, "not found"),
            else => return err,
        };
        defer self.alloc.free(namespace);
        var version: u64 = 0;
        const body = body: {
            if (try self.openSeedRead(namespace, key, cancellation)) |session| {
                defer session.deinit();
                version = try session.documentVersion(key);
                break :body try session.lookupAlloc(key);
            }
            const docs = try self.allocLatestDocumentsAlloc(namespace);
            defer query_materializer.freeDocuments(self.alloc, docs);
            for (docs) |doc| if (std.mem.eql(u8, doc.doc_id, key)) {
                version = doc.last_lsn;
                break :body try self.alloc.dupe(u8, doc.body);
            };
            break :body null;
        } orelse return textResponse(self.alloc, 404, "not found");
        errdefer self.alloc.free(body);
        return .{ .status = 200, .content_type = try self.alloc.dupe(u8, "application/json"), .body = body, .version = version };
    }

    fn openSeedRead(self: *HttpHandler, namespace: []const u8, key: ?[]const u8, cancellation: CancellationToken) !?*query_mod.LiveSession {
        var configured = self.live_read_options orelse return null;
        configured.cancellation = cancellation;
        configured.io = self.io;
        configured.view.point_id = key;
        configured.lazy_facts = key != null;
        return query_mod.LiveSession.open(self.alloc, self.query, self.api.wal, namespace, configured) catch |err| switch (err) {
            error.HostedDocumentFactsRequired => null,
            else => return err,
        };
    }

    /// Named enrichment counts of the published HEAD, one page of documents
    /// at a time: `{"from": key, "limit": n}` (both optional).
    fn handleTableEnrichmentCounts(self: *HttpHandler, table_name: []const u8, body: []const u8) !HttpResponse {
        const Request = struct { from: []const u8 = "", limit: usize = 1000 };
        var parsed = record_reader.parseFromSlice(Request, self.alloc, if (std.mem.trim(u8, body, " \t\r\n").len == 0) "{}" else body, .{}) catch return try textResponse(self.alloc, 400, "invalid counts request");
        defer parsed.deinit();
        if (parsed.value.limit == 0 or parsed.value.limit > 100_000) return try textResponse(self.alloc, 400, "limit must be between 1 and 100000");
        var table = (try self.catalog.getTableAlloc(self.alloc, table_name)) orelse return try textResponse(self.alloc, 404, "not found");
        defer table.deinit(self.alloc);
        const json = self.catalog.namedEnrichmentCountsJsonAlloc(self.alloc, table.namespace, table.indexes_json, parsed.value.from, parsed.value.limit) catch |err| {
            std.log.warn("table enrichment counts failed table={s} err={s}", .{ table_name, @errorName(err) });
            return try textResponse(self.alloc, 500, "counts failed");
        };
        defer self.alloc.free(json);
        return try jsonSliceResponse(self.alloc, 200, json);
    }

    fn handleTableBuildStatus(self: *HttpHandler, table_name: []const u8) !HttpResponse {
        var status = self.catalog.tableBuildStatus(table_name) catch |err| switch (err) {
            error.LakeSidecarBuildBudgetExceeded => return try textResponse(self.alloc, 422, "publication prediction exceeds resource limits; published head is unchanged"),
            error.NamespaceNotFound => return try textResponse(self.alloc, 404, "not found"),
            else => {
                if (try publicationFailureResponse(self.alloc, err)) |response| return response;
                std.log.warn("table build status failed table={s} err={s}", .{ table_name, @errorName(err) });
                return try textResponse(self.alloc, 500, "status failed");
            },
        };
        defer status.deinit(self.alloc);
        var table_status = api_types.TableBuildStatus.fromNamespaceBuildStatus(self.alloc, table_name, status) catch {
            return try textResponse(self.alloc, 500, "status failed");
        };
        defer table_status.deinit(self.alloc);
        return try jsonResponse(self.alloc, 200, table_status);
    }

    fn handleGetPolicy(self: *HttpHandler, namespace: []const u8) !HttpResponse {
        const policy = self.catalog.getPolicy(namespace) catch return try textResponse(self.alloc, 404, "not found");
        var result = api_types.NamespacePolicyResult{
            .namespace = try self.alloc.dupe(u8, namespace),
            .policy = policy,
        };
        defer result.deinit(self.alloc);
        return try jsonResponse(self.alloc, 200, result);
    }

    fn handleGetTablePolicy(self: *HttpHandler, table_name: []const u8) !HttpResponse {
        const policy = self.catalog.getTablePolicy(table_name) catch |err| switch (err) {
            error.NamespaceNotFound => return try textResponse(self.alloc, 404, "not found"),
            else => return try textResponse(self.alloc, 500, "policy failed"),
        };
        var result = api_types.TablePolicyResult{
            .table_name = try self.alloc.dupe(u8, table_name),
            .policy = policy,
        };
        defer result.deinit(self.alloc);
        return try jsonResponse(self.alloc, 200, result);
    }

    fn handleSetPolicy(self: *HttpHandler, namespace: []const u8, body: []const u8) !HttpResponse {
        if (try self.requireMutableRoute()) |resp| return resp;
        const req = parseNamespacePolicyRequest(self.alloc, body) catch return try textResponse(self.alloc, 400, "invalid policy request");
        const policy = self.catalog.setPolicy(namespace, req) catch return try textResponse(self.alloc, 404, "not found");
        var result = api_types.NamespacePolicyResult{
            .namespace = try self.alloc.dupe(u8, namespace),
            .policy = policy,
        };
        defer result.deinit(self.alloc);
        return try jsonResponse(self.alloc, 200, result);
    }

    fn handleSetTablePolicy(self: *HttpHandler, table_name: []const u8, body: []const u8) !HttpResponse {
        if (try self.requireMutableRoute()) |resp| return resp;
        const req = parseNamespacePolicyRequest(self.alloc, body) catch return try textResponse(self.alloc, 400, "invalid policy request");
        const policy = self.catalog.setTablePolicy(table_name, req) catch |err| switch (err) {
            error.NamespaceNotFound => return try textResponse(self.alloc, 404, "not found"),
            else => return try textResponse(self.alloc, 500, "policy failed"),
        };
        var result = api_types.TablePolicyResult{
            .table_name = try self.alloc.dupe(u8, table_name),
            .policy = policy,
        };
        defer result.deinit(self.alloc);
        return try jsonResponse(self.alloc, 200, result);
    }

    fn handleHead(self: *HttpHandler, namespace: []const u8) !HttpResponse {
        const version = self.progress.getHead(namespace) catch |err| switch (err) {
            error.FileNotFound => return try textResponse(self.alloc, 404, "not found"),
            else => return try textResponse(self.alloc, 500, "head failed"),
        };

        var manifest = self.manifests.getAlloc(namespace, version) catch return try textResponse(self.alloc, 500, "head failed");
        defer manifest.deinit(self.alloc);
        return try jsonResponse(self.alloc, 200, manifest);
    }

    fn handlePublishHead(self: *HttpHandler, namespace: []const u8, body: []const u8) !HttpResponse {
        if (try self.requirePublishRoute()) |resp| return resp;
        const req = parseHeadPublishRequest(self.alloc, body) catch return try textResponse(self.alloc, 400, "invalid head publish request");
        var manifest = self.manifests.getAlloc(namespace, req.version) catch |err| switch (err) {
            error.FileNotFound => return try textResponse(self.alloc, 404, "manifest version not found"),
            else => return try textResponse(self.alloc, 500, "head publish failed"),
        };
        defer manifest.deinit(self.alloc);
        const published = self.progress.compareAndSwapHead(namespace, req.expected_head, req.version) catch return try textResponse(self.alloc, 500, "head publish failed");
        const current_head = self.progress.getHead(namespace) catch |err| switch (err) {
            error.FileNotFound => null,
            else => return try textResponse(self.alloc, 500, "head publish failed"),
        };

        var result = api_types.HeadPublishResult{
            .namespace = try self.alloc.dupe(u8, namespace),
            .requested_version = req.version,
            .expected_head = req.expected_head,
            .current_head = current_head,
            .published = published,
        };
        defer result.deinit(self.alloc);
        return try jsonResponse(self.alloc, if (published) 200 else 409, result);
    }

    fn handleQuery(self: *HttpHandler, namespace: []const u8, cancellation: CancellationToken) !HttpResponse {
        const policy = self.catalog.getPolicy(namespace) catch return try textResponse(self.alloc, 404, "not found");
        return switch (policy.default_query_view) {
            .published => try self.handleQueryHead(namespace, cancellation),
            .latest => try self.handleQueryLatest(namespace, cancellation),
        };
    }

    fn handleTableQuery(self: *HttpHandler, table_name: []const u8, cancellation: CancellationToken) !HttpResponse {
        return try self.handlePublicTableQueryView(table_name, .default_view, cancellation);
    }

    fn handleTableQueryPublished(self: *HttpHandler, table_name: []const u8, cancellation: CancellationToken) !HttpResponse {
        return try self.handlePublicTableQueryView(table_name, .published, cancellation);
    }

    fn handleTableQueryLatest(self: *HttpHandler, table_name: []const u8, cancellation: CancellationToken) !HttpResponse {
        return try self.handlePublicTableQueryView(table_name, .latest, cancellation);
    }

    fn handlePublicTableQueryView(
        self: *HttpHandler,
        table_name: []const u8,
        view: public_table_http.TableApi.TableQueryView,
        cancellation: CancellationToken,
    ) !HttpResponse {
        try cancellation.check();
        var resp = try public_table_http.handleTableQueryView(
            self.alloc,
            table_name,
            view,
            self.tableApi(cancellation),
        );
        defer resp.deinit(self.alloc);
        try cancellation.check();
        return switch (resp.status) {
            200 => try typedJsonResponse(query_types.TableQueryResult, self.alloc, 200, resp.body),
            else => try textResponse(self.alloc, resp.status, resp.body),
        };
    }

    fn executePublishedSearch(
        self: *HttpHandler,
        namespace: []const u8,
        table_name: ?[]const u8,
        body: []const u8,
        cancellation: CancellationToken,
        diagnostics: ?*api_operation.RequestDiagnostics,
        admission: ?*query_mod.SearchPlan.Admission,
    ) !SearchExecution {
        try cancellation.check();
        var session = try self.query.openHeadSessionWithCancellation(namespace, cancellation);
        errdefer session.deinit();
        var plan = try query_mod.parseSearchPlanAlloc(self.alloc, body, session.manifest.stats.published_search_sources);
        errdefer plan.deinit(self.alloc);
        try plan.admit(admission);
        const requested_offset = plan.request.offset;
        const requested_limit = plan.request.limit;
        if (plan.request.count_only) {
            plan.request.offset = 0;
            plan.request.limit = std.math.maxInt(usize);
        }
        // The serving generation owns the producer configuration. A catalog
        // update can become visible before its replacement vectors do.
        self.resolveSemanticQueryRequest(table_name, session.manifest.stats.indexes_json, &plan, cancellation, diagnostics) catch |err|
            return internal_query_operations.normalizeQueryEmbeddingOperationalError(err) orelse err;
        session.setCancellation(cancellation);
        session.setDiagnostics(diagnostics);
        // Install the runtime before any query work. Graph-metric reranking
        // happens immediately after this function returns its pinned session;
        // deferring setIo until graph traversal silently serialized all of its
        // independent immutable range reads.
        session.setIo(self.io);

        var execution_stats = query_mod.QuerySearchExecutionStats{};
        const hits = try query_mod.searchIndexedPlanWithStatsAlloc(self.alloc, &session, plan, &execution_stats);
        errdefer query_mod.freeSearchHits(self.alloc, hits);
        try self.query.recordSearchStats(session.namespace(), plan.request.mode, execution_stats);

        return .{
            .plan = plan,
            .session = session,
            .hits = hits,
            .execution_stats = execution_stats,
            .requested_offset = requested_offset,
            .requested_limit = requested_limit,
            .profile_requested = plan.profile_requested,
        };
    }

    fn executePublicTableQueryJsonAlloc(self: *HttpHandler, table_name: []const u8, body: []const u8, cancellation: CancellationToken, diagnostics: ?*api_operation.RequestDiagnostics, admission: ?*query_mod.SearchPlan.Admission) anyerror![]u8 {
        try cancellation.check();
        var raw_request = ant_json.parseFromSlice(std.json.Value, self.alloc, body, .{}) catch
            return error.InvalidQueryRequest;
        defer raw_request.deinit();
        if (raw_request.value != .object) return error.InvalidQueryRequest;
        try query_contract.validatePublicQueryEnvelopeValueAlloc(self.alloc, raw_request.value);
        if (admission) |scope| {
            // These routes can visit a different table, aggregate against
            // unfiltered background rows, or follow edges before evaluating
            // vertex permissions. Refuse them before contacting any owner.
            for ([_][]const u8{ "foreign_sources", "join", "graph_queries", "graph_searches", "graph_metric", "graph_metric_rerank" }) |key| {
                if (public_search_request.hasNonNullField(raw_request.value.object, key)) return error.RowPolicyUnsupported;
            }
            if (scope.rows != null and public_search_request.hasNonNullField(raw_request.value.object, "aggregations")) return error.RowPolicyUnsupported;
        }
        // Published search does not expose the managed coordinator's named
        // relation windows. Refuse them before probing a foreign or native
        // source, since either branch could otherwise drop the lowered field.
        if (public_search_request.hasNonNullField(raw_request.value.object, "_relation_aggregations"))
            return error.UnsupportedQueryRequest;

        // Serverless exposes only the current graph contract. Preserve the
        // OpenAPI distinction between omission and explicit null before feature
        // routing can let another request mode claim the envelope.
        if (raw_request.value.object.get("graph_queries")) |value|
            if (value == .null) return error.InvalidQueryRequest;
        if (raw_request.value.object.get("graph_searches")) |value|
            if (value == .null) return error.InvalidQueryRequest;

        if (public_search_request.hasNonNullField(raw_request.value.object, "graph_searches")) {
            graph_query_diagnostic.record(
                "$request",
                "graph_searches",
                .legacy_graph_searches_not_supported,
            );
            return error.GraphQueryModeUnsupported;
        }

        if (self.executeForeignPublicTableQueryJsonValueAlloc(table_name, body, raw_request.value, cancellation) catch |err| switch (err) {
            error.InvalidQueryRequest => return error.InvalidQueryRequest,
            error.UnsupportedQueryRequest => return error.UnsupportedQueryRequest,
            else => return err,
        }) |json| {
            return json;
        }

        const join_req = parseSupportedJoinRequestValueAlloc(self.alloc, body, raw_request.value) catch |err| switch (err) {
            error.InvalidQueryRequest => return error.InvalidQueryRequest,
            error.UnsupportedQueryRequest => return error.UnsupportedQueryRequest,
            else => return err,
        };
        if (join_req) |parsed_join| {
            defer {
                var owned = parsed_join;
                owned.deinit(self.alloc);
            }
            return try self.executeSupportedJoinedPublicTableQueryRequest(table_name, body, parsed_join.join, parsed_join.foreign_sources, cancellation, diagnostics);
        }

        return try self.executePlainPublicTableQueryJsonValueAlloc(table_name, body, raw_request.value, cancellation, diagnostics, admission);
    }

    fn executeForeignPublicTableQueryJsonValueAlloc(
        self: *HttpHandler,
        table_name: []const u8,
        body: []const u8,
        raw_request: std.json.Value,
        cancellation: CancellationToken,
    ) anyerror!?[]u8 {
        try cancellation.check();
        if (raw_request != .object) return error.InvalidQueryRequest;
        if (!public_search_request.hasNonNullField(raw_request.object, "foreign_sources"))
            return null;

        var parsed_request = ant_json.parseFromSlice(metadata_openapi.QueryRequest, self.alloc, body, .{
            .allocate = .alloc_always,
        }) catch return error.InvalidQueryRequest;
        defer parsed_request.deinit();
        const request = parsed_request.value;

        var foreign_sources = foreign_sources_api.postgresSourceMapFromMetadataOpenApiResolved(self.alloc, request.foreign_sources) catch |err| switch (err) {
            error.UnsupportedSourceKind => return error.UnsupportedQueryRequest,
            else => return err,
        };
        defer foreign_sources.deinit(self.alloc);

        const foreign_source = foreign_sources.get(table_name) orelse return null;
        try foreign_sources_api.validateSupportedPublicQuery(self.alloc, body, request);

        if (request.join != null) {
            const join_value = raw_request.object.get("join") orelse return error.InvalidQueryRequest;
            var parsed_join = try parseSupportedJoinClauseValue(self.alloc, join_value);
            defer parsed_join.deinit(self.alloc);
            return try self.executeSupportedJoinedForeignPublicTableQueryJsonAlloc(
                table_name,
                body,
                foreign_source,
                parsed_join,
                foreign_sources,
                cancellation,
            );
        }

        return try self.encodeForeignPublicTableQueryResponseJsonAlloc(table_name, body, request, foreign_source, cancellation);
    }

    fn encodeForeignPublicTableQueryResponseJsonAlloc(
        self: *HttpHandler,
        table_name: []const u8,
        body: []const u8,
        request: metadata_openapi.QueryRequest,
        foreign_source: foreign_mod.PostgresConfig,
        cancellation: CancellationToken,
    ) anyerror![]u8 {
        try cancellation.check();
        const registry = self.foreign_registry orelse return error.UnsupportedQueryRequest;
        const started_ns = platform_time.monotonicNs();
        const limit = try foreignQueryLimit(request.limit);
        const offset = try foreignQueryOffset(request.offset);
        const aggregations_json = if (request.aggregations) |aggregations|
            try std.json.Stringify.valueAlloc(self.alloc, aggregations, .{})
        else
            null;
        defer if (aggregations_json) |json| self.alloc.free(json);
        const aggregation_requests = if (aggregations_json) |json|
            try query_api.parseAggregationRequestsJson(self.alloc, json)
        else
            &.{};
        defer query_api.freeAggregationRequests(self.alloc, aggregation_requests);

        const filter_query_json = try foreign_sources_api.buildPublicQueryFilterJsonAlloc(self.alloc, foreign_source, body, request);
        defer if (filter_query_json) |query| self.alloc.free(query);

        const foreign_order_by = try cloneForeignSortFieldsAlloc(self.alloc, request.order_by);
        defer freeForeignSortFields(self.alloc, foreign_order_by);

        var params = try foreign_source.toQueryParams(self.alloc, .{
            .fields = if (request.fields) |fields| fields else &.{},
            .filter_query_json = filter_query_json,
            .limit = limit,
            .offset = offset,
            .order_by = foreign_order_by,
        });
        defer params.deinit(self.alloc);
        params.cancellation = cancellation;

        const source_config = try foreign_source.toSourceConfig(self.alloc);
        var foreign_query_source = try registry.create(self.alloc, source_config);
        defer foreign_query_source.deinit(self.alloc);

        var query_result = try foreign_query_source.query(self.alloc, params);
        defer query_result.deinit(self.alloc);
        const aggregation_results: []db_mod.aggregations.SearchAggregationResult = if (aggregation_requests.len > 0) blk: {
            var aggregate_params = try foreign_sources_api.buildPostgresAggregateParamsAlloc(
                self.alloc,
                foreign_source,
                aggregation_requests,
                filter_query_json,
            );
            defer aggregate_params.deinit(self.alloc);
            aggregate_params.cancellation = cancellation;
            var aggregate_result = foreign_query_source.aggregate(self.alloc, aggregate_params) catch |err| switch (err) {
                error.UnsupportedAggregate => return error.UnsupportedQueryRequest,
                else => return err,
            };
            defer aggregate_result.deinit(self.alloc);
            break :blk try foreign_sources_api.foreignAggregateResultsToSearchResultsAlloc(self.alloc, aggregation_requests, aggregate_result);
        } else @constCast(@as([]const db_mod.aggregations.SearchAggregationResult, &.{}));

        const result_hits = if (request.count == true)
            try self.alloc.alloc(db_types.SearchHit, 0)
        else
            try buildForeignSearchHitsAlloc(self.alloc, foreign_source, query_result.rows);
        var result: db_types.SearchResult = .{
            .alloc = self.alloc,
            .hits = result_hits,
            .total_hits = @intCast(@min(query_result.total, std.math.maxInt(u32))),
        };
        defer result.deinit();

        var response_meta: query_api.QueryResponseMeta = .{
            .took_ms = @intCast(@divTrunc(platform_time.monotonicNs() - started_ns, std.time.ns_per_ms)),
            .aggregation_results = aggregation_results,
        };
        defer response_meta.deinit(self.alloc);

        var response = try query_api.encodeQueryResponses(self.alloc, table_name, .{
            .count_only = request.count == true,
            .profile = request.profile == true,
            .limit = @intCast(limit orelse 10),
            .offset = @intCast(offset),
            .aggregations_json = aggregations_json orelse &.{},
        }, response_meta, result);
        defer response.deinit(self.alloc);
        return try self.alloc.dupe(u8, response.json);
    }

    fn executeSupportedJoinedForeignPublicTableQueryJsonAlloc(
        self: *HttpHandler,
        table_name: []const u8,
        body: []const u8,
        foreign_source: foreign_mod.PostgresConfig,
        join: SupportedJoinRequest,
        foreign_sources: foreign_mod.PostgresSourceMap,
        cancellation: CancellationToken,
    ) anyerror![]u8 {
        try cancellation.check();
        var contract_request = record_reader.parseFromSlice(metadata_openapi.QueryRequest, self.alloc, body, .{
            .ignore_unknown_fields = true,
            .allocate = .alloc_always,
        }) catch return error.InvalidQueryRequest;
        defer contract_request.deinit();
        if (contract_request.value.count == true) return error.InvalidQueryRequest;

        const rewrite = distributed_join.rewriteJoinedBaseQueryBodyAlloc(self.alloc, body, join.left_field) catch return error.InternalQueryFailure;
        const appended_left_field = rewrite.appended_left_field;
        const primary_body = rewrite.body;
        defer self.alloc.free(primary_body);

        var primary_request = record_reader.parseFromSlice(metadata_openapi.QueryRequest, self.alloc, primary_body, .{
            .allocate = .alloc_always,
        }) catch return error.InvalidQueryRequest;
        defer primary_request.deinit();
        const primary_json = try self.encodeForeignPublicTableQueryResponseJsonAlloc(table_name, primary_body, primary_request.value, foreign_source, cancellation);
        errdefer self.alloc.free(primary_json);

        var owned_response = parseOwnedJsonValueAlloc(self.alloc, primary_json) catch return error.InternalQueryFailure;
        defer deinitJsonValue(self.alloc, &owned_response);
        const hits_ptr = queryHitsArrayPtr(&owned_response) catch return error.InvalidQueryRequest;
        if (hits_ptr.items.len == 0) return primary_json;

        const plan = planSupportedJoinExecution(self, self.alloc, join, hits_ptr.items, foreign_sources);
        var right_result = try self.executeSupportedRightJoinQuery(join, hits_ptr.items, plan, foreign_sources, cancellation);
        defer right_result.deinit(self.alloc);

        var stats: JoinedQueryStats = .{
            .left_rows_scanned = @intCast(hits_ptr.items.len),
            .right_rows_scanned = @intCast(right_result.hits.len),
        };
        var matched_right_ids = std.StringHashMapUnmanaged(void){};
        defer matched_right_ids.deinit(self.alloc);

        var joined_hits = std.json.Array.init(self.alloc);
        defer {
            for (joined_hits.items) |*item| deinitJsonValue(self.alloc, item);
            joined_hits.deinit();
        }

        for (hits_ptr.items) |hit_value| {
            var joined_hit = cloneJsonValue(self.alloc, hit_value) catch return error.InternalQueryFailure;
            errdefer deinitJsonValue(self.alloc, &joined_hit);
            const source_value = joined_hit.object.getPtr("_source") orelse return error.InvalidQueryRequest;
            if (source_value.* != .object) return error.InvalidQueryRequest;
            if (appended_left_field) removeFieldFromSourceObject(self.alloc, source_value, join.left_field);

            const left_value = extractJoinValueFromHit(hit_value, join.left_field) orelse {
                stats.rows_unmatched_left += 1;
                if (join.join_type == .left) {
                    try joined_hits.append(joined_hit);
                } else {
                    deinitJsonValue(self.alloc, &joined_hit);
                }
                continue;
            };
            const matched_right = findFirstMatchingRightHit(join, left_value, right_result.hits) orelse {
                stats.rows_unmatched_left += 1;
                if (join.join_type == .left) {
                    try joined_hits.append(joined_hit);
                } else {
                    deinitJsonValue(self.alloc, &joined_hit);
                }
                continue;
            };

            try mergeRightHitIntoSource(self.alloc, source_value, join, matched_right);
            if (matched_right.object.get("_id")) |matched_id| {
                if (matched_id == .string) try matched_right_ids.put(self.alloc, matched_id.string, {});
            }
            try joined_hits.append(joined_hit);
            stats.rows_matched += 1;
        }

        if (join.join_type == .right) {
            const requested_left_fields = try allocRequestedFieldsFromRequest(self.alloc, contract_request.value);
            defer freeJsonStringArray(self.alloc, requested_left_fields);
            for (right_result.hits) |right_hit| {
                const right_id = switch (right_hit) {
                    .object => |obj| switch (obj.get("_id") orelse continue) {
                        .string => |text| text,
                        else => continue,
                    },
                    else => continue,
                };
                if (matched_right_ids.contains(right_id)) continue;
                try joined_hits.append(try buildUnmatchedRightJoinHit(self.alloc, right_hit, join, requested_left_fields, appended_left_field));
                stats.rows_unmatched_right += 1;
            }
        }

        var existing_hits_value: std.json.Value = .{ .array = hits_ptr.* };
        deinitJsonValue(self.alloc, &existing_hits_value);
        hits_ptr.* = std.json.Array.init(self.alloc);
        for (joined_hits.items) |item| {
            try hits_ptr.append(try cloneJsonValue(self.alloc, item));
        }
        try updateJoinedResponseMetadata(self.alloc, &owned_response, joined_hits.items.len, hits_ptr.items);
        try maybeAttachJoinProfile(self.alloc, &owned_response, stats, plan, right_result.strategy_used);

        self.alloc.free(primary_json);
        return stringifyJsonValueAlloc(self.alloc, owned_response) catch error.InternalQueryFailure;
    }

    fn foreignQueryLimit(limit: ?i64) !?usize {
        const raw = limit orelse 10;
        if (raw <= 0) return 10;
        return std.math.cast(usize, raw) orelse error.InvalidQueryRequest;
    }

    fn foreignQueryOffset(offset: ?i64) !usize {
        const raw = offset orelse 0;
        if (raw < 0) return error.InvalidQueryRequest;
        return std.math.cast(usize, raw) orelse error.InvalidQueryRequest;
    }

    fn cloneForeignSortFieldsAlloc(
        alloc: Allocator,
        order_by: ?[]const metadata_openapi.SortField,
    ) ![]foreign_mod.SortField {
        const fields = order_by orelse return &.{};
        if (fields.len == 0) return &.{};

        const out = try alloc.alloc(foreign_mod.SortField, fields.len);
        var initialized: usize = 0;
        errdefer {
            for (out[0..initialized]) |*item| item.deinit(alloc);
            alloc.free(out);
        }
        for (fields, 0..) |field, idx| {
            out[idx] = .{
                .field = try alloc.dupe(u8, field.field),
                .desc = field.desc orelse false,
            };
            initialized += 1;
        }
        return out;
    }

    fn freeForeignSortFields(alloc: Allocator, fields: []foreign_mod.SortField) void {
        for (fields) |*field| field.deinit(alloc);
        if (fields.len > 0) alloc.free(fields);
    }

    fn buildForeignSearchHitsAlloc(
        alloc: Allocator,
        foreign_source: foreign_mod.PostgresConfig,
        rows: []const std.json.Value,
    ) ![]db_types.SearchHit {
        if (rows.len == 0) return &.{};

        const hits = try alloc.alloc(db_types.SearchHit, rows.len);
        var initialized: usize = 0;
        errdefer {
            for (hits[0..initialized]) |*hit| hit.deinit(alloc);
            alloc.free(hits);
        }

        for (rows, 0..) |row, idx| {
            if (row != .object) return error.InvalidQueryRequest;
            const id = if (try foreign_sources_api.deriveSearchIdAlloc(alloc, foreign_source, row)) |value|
                value
            else
                try std.fmt.allocPrint(alloc, "{d}", .{idx});
            errdefer alloc.free(id);

            const stored_data = try stringifyJsonValueAlloc(alloc, row);
            errdefer alloc.free(stored_data);

            hits[idx] = .{
                .id = id,
                .score = 1,
                .stored_data = stored_data,
            };
            initialized += 1;
        }
        return hits;
    }

    fn executePlainPublicTableQueryJsonAlloc(
        self: *HttpHandler,
        table_name: []const u8,
        body: []const u8,
        cancellation: CancellationToken,
        diagnostics: ?*api_operation.RequestDiagnostics,
    ) anyerror![]u8 {
        var raw_request = ant_json.parseFromSlice(std.json.Value, self.alloc, body, .{}) catch
            return error.InvalidQueryRequest;
        defer raw_request.deinit();
        try query_contract.validatePublicQueryEnvelopeValueAlloc(self.alloc, raw_request.value);
        return self.executePlainPublicTableQueryJsonValueAlloc(
            table_name,
            body,
            raw_request.value,
            cancellation,
            diagnostics,
            null,
        );
    }

    fn executePlainPublicTableQueryJsonValueAlloc(
        self: *HttpHandler,
        table_name: []const u8,
        body: []const u8,
        raw_request: std.json.Value,
        cancellation: CancellationToken,
        diagnostics: ?*api_operation.RequestDiagnostics,
        admission: ?*query_mod.SearchPlan.Admission,
    ) anyerror![]u8 {
        const started_ns = if (diagnostics) |value| value.query_started_ns orelse platform_time.monotonicNs() else platform_time.monotonicNs();
        try cancellation.check();
        const namespace = self.catalog.resolveTableNamespaceAlloc(table_name) catch return error.FileNotFound;
        defer self.alloc.free(namespace);

        const graph_response = self.handleTablePublicGraphQueryRequestValue(table_name, namespace, body, raw_request, cancellation, diagnostics) catch |err| switch (err) {
            // Once the graph boundary has recognized the request, unsupported
            // semantics are an exact-execution capability response, not a
            // malformed request or an internal server failure.
            error.UnsupportedQueryRequest => return error.GraphQueryModeUnsupported,
            else => return err,
        };
        if (graph_response) |owned_response| {
            var response = owned_response;
            defer response.deinit(self.alloc);
            if (response.status == 200) return try self.alloc.dupe(u8, response.body);
            return switch (response.status) {
                400 => error.InvalidQueryRequest,
                422 => error.UnsupportedHierarchyGrouping,
                404 => error.FileNotFound,
                else => error.InternalQueryFailure,
            };
        }

        const aggregations_json = parsePublicAggregationsJsonAlloc(self.alloc, body) catch |err| switch (err) {
            error.InvalidQueryRequest => return error.InvalidQueryRequest,
            else => return error.InternalQueryFailure,
        };
        defer if (aggregations_json) |json| self.alloc.free(json);

        var execution = self.executePublishedSearch(namespace, table_name, body, cancellation, diagnostics, admission) catch |err| {
            switch (err) {
                error.RowPolicyAuthenticationRequired,
                error.RowPolicyUnsupported,
                error.QueryCandidateBudgetExceeded,
                error.QueryEmbeddingInputTooLarge,
                error.QueryEmbeddingOverloaded,
                error.EmbedRateLimited,
                error.EmbedTransientFailure,
                error.EmbedUpstreamFailure,
                error.Timeout,
                => return err,
                error.InvalidQueryRequest,
                error.EmbeddingIndexNotFound,
                error.InvalidEmbeddingDimensions,
                error.PermanentPromptFailure,
                error.TransientPromptFailure,
                error.VectorQueryRequired,
                error.VectorDimsMismatch,
                error.SparseQueryRequired,
                => {
                    std.log.warn("serverless public table search rejected table={s} err={}", .{ table_name, err });
                    return error.InvalidQueryRequest;
                },
                error.UnsupportedQueryRequest => return error.UnsupportedQueryRequest,
                error.UnsupportedHierarchyGrouping => return error.UnsupportedHierarchyGrouping,
                error.FileNotFound,
                error.VectorSegmentNotFound,
                error.SparseSegmentNotFound,
                => return error.FileNotFound,
                else => {
                    if (public_table_http.queryCancellationError(err)) |operation| return operation;
                    std.log.err("serverless public table search failed table={s} err={}", .{ table_name, err });
                    return error.InternalQueryFailure;
                },
            }
        };
        defer execution.deinit(self.alloc);

        const db_hits = try allocDbSearchHitsAlloc(self.alloc, execution.hits);
        defer freeDbSearchHits(self.alloc, db_hits);

        const req: db_types.SearchRequest = .{
            .count_only = execution.plan.request.count_only,
            .profile = execution.profile_requested,
            .aggregations_json = aggregations_json orelse "",
        };
        // The native request adapter below intentionally omits execution
        // operators. Attribute the result from this pinned, resolved plan.
        var selected: [3][]const u8 = undefined;
        const sources = execution.plan.sources.asSlice();
        for (sources, 0..) |source, i| selected[i] = source.indexName();
        var meta: query_api.QueryResponseMeta = .{ .resolved_indexes = selected[0..sources.len] };
        defer meta.deinit(self.alloc);
        var total_hits_u32: u32 = @intCast(@min(execution.hits.len, std.math.maxInt(u32)));

        var result = db_types.SearchResult{
            .alloc = self.alloc,
            .hits = db_hits,
            .total_hits = total_hits_u32,
        };
        var computed_aggregations: ?ServerlessAggregationComputation = null;
        defer if (computed_aggregations) |*computed| computed.deinit(self.alloc);

        if (aggregations_json) |json| {
            computed_aggregations = computeServerlessAggregationResultsAlloc(self, &execution, json) catch |err| switch (normalizePublicAggregationError(err)) {
                error.InvalidQueryRequest => return error.InvalidQueryRequest,
                error.UnsupportedQueryRequest => return error.UnsupportedQueryRequest,
                else => return public_table_http.queryCancellationError(err) orelse error.InternalQueryFailure,
            };
            const computed = &computed_aggregations.?;
            total_hits_u32 = computed.total_hits;
            result.total_hits = total_hits_u32;
            meta.aggregation_results = computed.results;
            computed.results = &.{};
        }

        meta.took_ms = @intCast((platform_time.monotonicNs() -| started_ns) / std.time.ns_per_ms);
        var response = try query_api.encodeQueryResponses(
            self.alloc,
            table_name,
            req,
            meta,
            result,
        );
        defer response.deinit(self.alloc);
        return try self.alloc.dupe(u8, response.json);
    }

    fn parsePublicAggregationsJsonAlloc(alloc: Allocator, body: []const u8) !?[]u8 {
        var public_request = record_reader.parseFromSlice(metadata_openapi.QueryRequest, alloc, body, .{
            .ignore_unknown_fields = true,
            .allocate = .alloc_always,
        }) catch return error.InvalidQueryRequest;
        defer public_request.deinit();
        const aggregations = public_request.value.aggregations orelse return null;
        return try std.json.Stringify.valueAlloc(alloc, aggregations, .{});
    }

    fn computeServerlessAggregationResultsAlloc(
        self: *HttpHandler,
        execution: *SearchExecution,
        aggregations_json: []const u8,
    ) !ServerlessAggregationComputation {
        const requests = try query_api.parseAggregationRequestsJson(self.alloc, aggregations_json);
        errdefer query_api.freeAggregationRequests(self.alloc, requests);
        if (requests.len == 0) return .{
            .total_hits = @intCast(@min(execution.hits.len, std.math.maxInt(u32))),
            .requests = requests,
            .results = &.{},
        };

        const current_complete = !execution.plan.request.count_only and
            execution.requested_offset == 0 and
            execution.hits.len < execution.requested_limit;
        const source_hits = if (current_complete)
            execution.hits
        else blk: {
            const saved_offset = execution.plan.request.offset;
            const saved_limit = execution.plan.request.limit;
            const saved_count_only = execution.plan.request.count_only;
            defer {
                execution.plan.request.offset = saved_offset;
                execution.plan.request.limit = saved_limit;
                execution.plan.request.count_only = saved_count_only;
            }

            execution.plan.request.offset = 0;
            execution.plan.request.limit = db_mod.aggregations.max_aggregation_source_hits + 1;
            execution.plan.request.count_only = false;

            var aggregation_stats = query_mod.QuerySearchExecutionStats{};
            break :blk try query_mod.searchIndexedPlanWithStatsAlloc(
                self.alloc,
                &execution.session.?,
                execution.plan,
                &aggregation_stats,
            );
        };
        defer if (source_hits.ptr != execution.hits.ptr) query_mod.freeSearchHits(self.alloc, source_hits);
        if (source_hits.len > db_mod.aggregations.max_aggregation_source_hits)
            return error.QueryCandidateBudgetExceeded;

        var ctx_owned = try @This().collectServerlessAggregationContextAlloc(
            self.alloc,
            &execution.session.?,
            requests,
            source_hits,
        );
        defer ctx_owned.deinit(self.alloc);
        ctx_owned.ctx.control.cancellation = execution.session.?.readCancellation();

        const db_hits = try allocDbAggregationHitsAlloc(self.alloc, &execution.session.?, source_hits);
        defer freeDbSearchHits(self.alloc, db_hits);

        const total_hits: u32 = @intCast(@min(source_hits.len, std.math.maxInt(u32)));
        return .{
            .total_hits = total_hits,
            .requests = requests,
            .results = if (comptime control_only_storage_sources)
                try computeServerlessAggregationsThroughKernel(
                    self.alloc,
                    aggregations_json,
                    total_hits,
                    db_hits,
                    ctx_owned.ctx,
                )
            else
                try db_mod.aggregations.computeSearchAggregations(
                    self.alloc,
                    requests,
                    .{
                        .alloc = self.alloc,
                        .hits = db_hits,
                        .total_hits = total_hits,
                    },
                    ctx_owned.ctx,
                ),
        };
    }

    fn computeServerlessAggregationsThroughKernel(
        alloc: Allocator,
        aggregations_json: []const u8,
        total_hits: u32,
        db_hits: []const db_types.SearchHit,
        ctx: db_mod.aggregations.Context,
    ) ![]db_mod.aggregations.SearchAggregationResult {
        const hits = try alloc.alloc(kernel_owner_client.AggregationHit, db_hits.len);
        defer if (hits.len > 0) alloc.free(hits);
        for (db_hits, 0..) |hit, i| hits[i] = .{
            .stored_data = .fromSlice(hit.stored_data orelse ""),
        };

        const context_json = try std.json.Stringify.valueAlloc(alloc, aggregation_contract.ComputeContextWire{
            .text_analysis = if (ctx.text_analysis) |value| value.* else null,
            .distributed_text_stats = ctx.distributed_text_stats,
            .distributed_background_text_stats = ctx.distributed_background_text_stats,
        }, .{});
        defer alloc.free(context_json);

        var response = try kernel_owner_client.aggregate(.{
            .total_hits = total_hits,
            .aggregations_json = .fromSlice(aggregations_json),
            .context_json = .fromSlice(context_json),
            .hits = if (hits.len == 0) null else hits.ptr,
            .hit_count = @intCast(hits.len),
            .execution_deadline_ns = ctx.control.deadline_ns orelse 0,
            .has_execution_deadline = @intFromBool(ctx.control.deadline_ns != null),
            .cancellation_ctx = if (ctx.control.cancellation != null) @ptrCast(@constCast(&ctx.control.cancellation.?)) else null,
            .cancellation_fn = if (ctx.control.cancellation != null) struct {
                fn cancelled(ptr: ?*anyopaque) callconv(.c) u8 {
                    const token: *const @import("antfly_cancellation").CancellationToken = @ptrCast(@alignCast(ptr.?));
                    return @intFromBool(token.isCancelled());
                }
            }.cancelled else null,
        });
        defer response.deinit();
        const results = record_reader.parseFromSliceLeaky(
            []db_mod.aggregations.SearchAggregationResult,
            alloc,
            response.bytes(),
            .{},
        ) catch return error.StorageKernelFailure;
        for (results) |*aggregation| markServerlessAggregationLabelsOwned(aggregation);
        return results;
    }

    fn markServerlessAggregationLabelsOwned(result: *db_mod.aggregations.SearchAggregationResult) void {
        result.owns_labels = true;
        for (result.buckets) |*bucket| {
            for (bucket.aggregations) |*child| markServerlessAggregationLabelsOwned(child);
        }
    }

    fn allocDbAggregationHitsAlloc(
        alloc: Allocator,
        session: *query_mod.QuerySession,
        hits: []const query_mod.QuerySearchHit,
    ) ![]db_types.SearchHit {
        const docs = try @This().loadPublishedDocumentsAlloc(alloc, session);
        defer query_materializer.freeDocuments(alloc, docs);

        var bodies = std.StringHashMap([]const u8).init(alloc);
        defer bodies.deinit();
        try bodies.ensureTotalCapacity(@intCast(docs.len));
        for (docs) |doc| {
            try bodies.put(doc.doc_id, doc.body);
        }

        const out_hits = try alloc.alloc(db_types.SearchHit, hits.len);
        errdefer alloc.free(out_hits);
        var initialized_hits: usize = 0;
        errdefer {
            for (out_hits[0..initialized_hits]) |*hit| hit.deinit(alloc);
        }

        for (hits, 0..) |hit, idx| {
            const body = bodies.get(hit.doc_id) orelse hit.body;
            out_hits[idx] = .{
                .id = try alloc.dupe(u8, hit.doc_id),
                .score = @as(f32, @floatFromInt(hit.score)) / 1000.0,
                .distance = hit.distance,
                .stored_data = try normalizeServerlessAggregationStoredDataAlloc(alloc, body),
            };
            initialized_hits += 1;
        }
        return out_hits;
    }

    fn normalizeServerlessAggregationStoredDataAlloc(
        alloc: Allocator,
        body: []const u8,
    ) ![]u8 {
        var parsed = std.json.parseFromSlice(std.json.Value, alloc, body, .{}) catch {
            return try std.fmt.allocPrint(alloc, "{{\"body\":{f}}}", .{std.json.fmt(body, .{})});
        };
        defer parsed.deinit();
        if (parsed.value == .object) return try alloc.dupe(u8, body);
        return try std.fmt.allocPrint(alloc, "{{\"body\":{f}}}", .{std.json.fmt(parsed.value, .{})});
    }

    fn encodeServerlessAggregationsValueAlloc(
        self: *HttpHandler,
        table_name: []const u8,
        execution: *SearchExecution,
        aggregations_json: []const u8,
    ) !std.json.Value {
        var computed = try computeServerlessAggregationResultsAlloc(self, execution, aggregations_json);
        defer computed.deinit(self.alloc);

        var meta: query_api.QueryResponseMeta = .{
            .aggregation_results = computed.results,
        };
        defer meta.deinit(self.alloc);
        computed.results = &.{};

        var response = try query_api.encodeQueryResponses(
            self.alloc,
            table_name,
            .{
                // This private adapter extracts only the aggregation member.
                // Avoid materializing and validating discarded hit payloads.
                .count_only = true,
                .aggregations_json = aggregations_json,
            },
            meta,
            .{
                .alloc = self.alloc,
                .hits = &.{},
                .total_hits = computed.total_hits,
            },
        );
        defer response.deinit(self.alloc);

        // This adapter needs only the canonical aggregation member from the
        // response it just encoded. Keep that boundary as owned dynamic JSON:
        // reparsing through the full generated response type couples this
        // internal projection to unrelated response-union validation.
        var parsed = try parseOwnedJsonValueAlloc(self.alloc, response.json);
        defer deinitJsonValue(self.alloc, &parsed);
        if (parsed != .object) return error.InternalQueryFailure;
        const responses = parsed.object.get("responses") orelse return error.InternalQueryFailure;
        if (responses != .array or responses.array.items.len != 1) return error.InternalQueryFailure;
        const first = responses.array.items[0];
        if (first != .object) return error.InternalQueryFailure;
        const aggregations = first.object.get("aggregations") orelse return .null;
        return try cloneJsonValue(self.alloc, aggregations);
    }

    fn collectServerlessAggregationContextAlloc(
        alloc: Allocator,
        session: *query_mod.QuerySession,
        requests: []const db_mod.aggregations.SearchAggregationRequest,
        hits: []const query_mod.QuerySearchHit,
    ) !ServerlessAggregationContextOwned {
        const field_sets = try @This().collectServerlessSignificantTermFieldSetsAlloc(alloc, requests, hits);
        defer {
            for (field_sets) |*item| item.deinit(alloc);
            if (field_sets.len > 0) alloc.free(field_sets);
        }
        if (field_sets.len == 0) return .{};

        const docs = try @This().loadPublishedDocumentsAlloc(alloc, session);
        defer query_materializer.freeDocuments(alloc, docs);

        const stats = try alloc.alloc(distributed_stats_mod.TextFieldStats, field_sets.len);
        var initialized: usize = 0;
        errdefer {
            distributed_stats_mod.deinitTextFieldStats(alloc, stats[0..initialized]);
            if (stats.len > 0) alloc.free(stats);
        }
        for (field_sets, 0..) |field_set, idx| {
            stats[idx] = try @This().computeServerlessFieldTextStatsAlloc(alloc, docs, field_set.field, field_set.terms.items);
            initialized = idx + 1;
        }

        const background_count = blk: {
            var count: usize = 0;
            for (requests) |request| {
                if (std.mem.eql(u8, request.type, "significant_terms") and request.background_query != null) count += 1;
            }
            break :blk count;
        };
        const background_stats = if (background_count == 0)
            &.{}
        else blk: {
            const out = try alloc.alloc(db_mod.aggregations.DistributedBackgroundTextStats, background_count);
            var bg_initialized: usize = 0;
            errdefer {
                db_mod.aggregations.deinitDistributedBackgroundTextStats(alloc, out[0..bg_initialized]);
                if (out.len > 0) alloc.free(out);
            }
            for (requests) |request| {
                if (!std.mem.eql(u8, request.type, "significant_terms")) continue;
                const background_query = request.background_query orelse continue;
                const terms = for (field_sets) |field_set| {
                    if (std.mem.eql(u8, field_set.field, request.field)) break field_set.terms.items;
                } else &.{};
                out[bg_initialized] = try @This().computeServerlessBackgroundTextStatsAlloc(
                    alloc,
                    docs,
                    request.name,
                    request.field,
                    terms,
                    background_query,
                );
                bg_initialized += 1;
            }
            break :blk out;
        };
        return .{
            .ctx = .{
                .distributed_text_stats = stats,
                .distributed_background_text_stats = background_stats,
            },
        };
    }

    fn collectServerlessSignificantTermFieldSetsAlloc(
        alloc: Allocator,
        requests: []const db_mod.aggregations.SearchAggregationRequest,
        hits: []const query_mod.QuerySearchHit,
    ) ![]SignificantTermFieldSet {
        var sets = std.ArrayListUnmanaged(SignificantTermFieldSet).empty;
        errdefer {
            for (sets.items) |*item| item.deinit(alloc);
            sets.deinit(alloc);
        }

        for (requests) |request| {
            if (!std.mem.eql(u8, request.type, "significant_terms")) continue;
            const field_index = blk: {
                for (sets.items, 0..) |item, idx| {
                    if (std.mem.eql(u8, item.field, request.field)) break :blk idx;
                }
                try sets.append(alloc, .{
                    .field = try alloc.dupe(u8, request.field),
                });
                break :blk sets.items.len - 1;
            };

            for (hits) |hit| try @This().appendUniqueSignificantTermsFromBodyAlloc(
                alloc,
                hit.body,
                request.field,
                &sets.items[field_index].terms,
            );
        }

        return try sets.toOwnedSlice(alloc);
    }

    fn computeServerlessFieldTextStatsAlloc(
        alloc: Allocator,
        docs: []const query_materializer.Document,
        field: []const u8,
        terms: []const []u8,
    ) !distributed_stats_mod.TextFieldStats {
        const counts = try alloc.alloc(u32, terms.len);
        defer alloc.free(counts);
        @memset(counts, 0);

        for (docs) |doc| try @This().countMatchingSignificantTermsInBodyAlloc(
            alloc,
            doc.body,
            field,
            terms,
            counts,
        );

        const term_doc_freqs = try alloc.alloc(distributed_stats_mod.TermDocFreq, terms.len);
        var initialized: usize = 0;
        errdefer {
            for (term_doc_freqs[0..initialized]) |*item| item.deinit(alloc);
            if (term_doc_freqs.len > 0) alloc.free(term_doc_freqs);
        }
        for (terms, 0..) |term, idx| {
            term_doc_freqs[idx] = .{
                .term = try alloc.dupe(u8, term),
                .doc_freq = counts[idx],
            };
            initialized = idx + 1;
        }

        return .{
            .field = try alloc.dupe(u8, field),
            .global_doc_count = @intCast(@min(docs.len, std.math.maxInt(u32))),
            .global_total_field_len = 0,
            .term_doc_freqs = term_doc_freqs,
        };
    }

    fn computeServerlessBackgroundTextStatsAlloc(
        alloc: Allocator,
        docs: []const query_materializer.Document,
        aggregation_name: []const u8,
        field: []const u8,
        terms: []const []u8,
        background_query: db_mod.aggregations.BackgroundQuery,
    ) !db_mod.aggregations.DistributedBackgroundTextStats {
        const counts = try alloc.alloc(u32, terms.len);
        defer alloc.free(counts);
        @memset(counts, 0);

        var background_doc_count: u32 = 0;
        for (docs) |doc| try @This().countBackgroundSignificantTermsInBodyAlloc(
            alloc,
            doc.body,
            field,
            terms,
            background_query,
            &background_doc_count,
            counts,
        );

        const term_doc_freqs = try alloc.alloc(distributed_stats_mod.TermDocFreq, terms.len);
        var initialized: usize = 0;
        errdefer {
            for (term_doc_freqs[0..initialized]) |*item| item.deinit(alloc);
            if (term_doc_freqs.len > 0) alloc.free(term_doc_freqs);
        }
        for (terms, 0..) |term, idx| {
            term_doc_freqs[idx] = .{
                .term = try alloc.dupe(u8, term),
                .doc_freq = counts[idx],
            };
            initialized = idx + 1;
        }

        return .{
            .aggregation_name = try alloc.dupe(u8, aggregation_name),
            .field = try alloc.dupe(u8, field),
            .background_doc_count = background_doc_count,
            .term_doc_freqs = term_doc_freqs,
        };
    }

    fn appendUniqueSignificantTermsFromValueAlloc(
        alloc: Allocator,
        value: std.json.Value,
        out: *std.ArrayListUnmanaged([]u8),
    ) !void {
        var seen = std.StringHashMap(void).init(alloc);
        defer {
            var it = seen.keyIterator();
            while (it.next()) |key| alloc.free(key.*);
            seen.deinit();
        }
        try @This().collectSignificantTermsFromValueAlloc(alloc, value, &seen);
        var it = seen.keyIterator();
        while (it.next()) |term| {
            if (@This().containsOwnedString(out.items, term.*)) continue;
            try out.append(alloc, try alloc.dupe(u8, term.*));
        }
    }

    fn appendUniqueSignificantTermsFromBodyAlloc(
        alloc: Allocator,
        body: []const u8,
        field: []const u8,
        out: *std.ArrayListUnmanaged([]u8),
    ) !void {
        var parsed = (try parseJsonPathValueAlloc(alloc, body, field)) orelse return;
        defer parsed.deinit();
        try @This().appendUniqueSignificantTermsFromValueAlloc(alloc, parsed.value, out);
    }

    fn countMatchingSignificantTermsInBodyAlloc(
        alloc: Allocator,
        body: []const u8,
        field: []const u8,
        terms: []const []u8,
        counts: []u32,
    ) !void {
        var parsed = (try parseJsonPathValueAlloc(alloc, body, field)) orelse return;
        defer parsed.deinit();

        var seen = std.StringHashMap(void).init(alloc);
        defer {
            var it = seen.keyIterator();
            while (it.next()) |key| alloc.free(key.*);
            seen.deinit();
        }
        try @This().collectSignificantTermsFromValueAlloc(alloc, parsed.value, &seen);

        for (terms, 0..) |term, idx| {
            if (seen.contains(term)) counts[idx] += 1;
        }
    }

    fn countBackgroundSignificantTermsInBodyAlloc(
        alloc: Allocator,
        body: []const u8,
        field: []const u8,
        terms: []const []u8,
        background_query: db_mod.aggregations.BackgroundQuery,
        background_doc_count: *u32,
        counts: []u32,
    ) !void {
        var parsed = (try parseBackgroundMatchedJsonPathValueAlloc(alloc, body, field, background_query)) orelse return;
        defer parsed.deinit();
        background_doc_count.* += 1;

        var seen = std.StringHashMap(void).init(alloc);
        defer {
            var it = seen.keyIterator();
            while (it.next()) |key| alloc.free(key.*);
            seen.deinit();
        }
        try @This().collectSignificantTermsFromValueAlloc(alloc, parsed.value, &seen);

        for (terms, 0..) |term, idx| {
            if (seen.contains(term)) counts[idx] += 1;
        }
    }

    fn collectSignificantTermsFromValueAlloc(
        alloc: Allocator,
        value: std.json.Value,
        seen_terms: *std.StringHashMap(void),
    ) !void {
        switch (value) {
            .array => |arr| for (arr.items) |item| try @This().collectSignificantTermsFromValueAlloc(alloc, item, seen_terms),
            .string => {
                const tokens = try analysis_mod.default_analyzer.analyze(alloc, value.string);
                defer analysis_mod.Analyzer.freeTokens(alloc, tokens);
                for (tokens) |tok| {
                    const entry = try seen_terms.getOrPut(tok.term);
                    if (entry.found_existing) continue;
                    entry.key_ptr.* = try alloc.dupe(u8, tok.term);
                    entry.value_ptr.* = {};
                }
            },
            else => {},
        }
    }

    fn documentMatchesBackgroundQueryAlloc(
        alloc: Allocator,
        root: std.json.Value,
        query: db_mod.aggregations.BackgroundQuery,
    ) !bool {
        return switch (query) {
            .match_all => true,
            .term => |term_query| blk: {
                const value = extractJsonPathValue(root, term_query.field) orelse break :blk false;
                break :blk jsonValueContainsExactTerm(value, term_query.term);
            },
            .match => |match_query| blk: {
                const value = extractJsonPathValue(root, match_query.field) orelse break :blk false;
                var doc_terms = std.StringHashMap(void).init(alloc);
                defer {
                    var it = doc_terms.keyIterator();
                    while (it.next()) |key| alloc.free(key.*);
                    doc_terms.deinit();
                }
                try @This().collectSignificantTermsFromValueAlloc(alloc, value, &doc_terms);

                const query_tokens = try analysis_mod.default_analyzer.analyze(alloc, match_query.text);
                defer analysis_mod.Analyzer.freeTokens(alloc, query_tokens);
                for (query_tokens) |token| {
                    if (!doc_terms.contains(token.term)) break :blk false;
                }
                break :blk query_tokens.len > 0;
            },
        };
    }

    fn jsonValueContainsExactTerm(value: std.json.Value, term: []const u8) bool {
        return switch (value) {
            .string => std.mem.eql(u8, value.string, term),
            .array => |arr| blk: {
                for (arr.items) |item| {
                    if (@This().jsonValueContainsExactTerm(item, term)) break :blk true;
                }
                break :blk false;
            },
            else => false,
        };
    }

    fn containsOwnedString(items: []const []u8, needle: []const u8) bool {
        for (items) |item| {
            if (std.mem.eql(u8, item, needle)) return true;
        }
        return false;
    }

    fn loadPublishedDocumentsAlloc(
        alloc: Allocator,
        session: *query_mod.QuerySession,
    ) ![]query_materializer.Document {
        var remaining: u64 = 512 * 1024 * 1024;
        if (try document_facts_reader.Reader.create(alloc, session, &remaining)) |reader| {
            defer reader.destroy();
            return reader.materializeAlloc();
        }
        const doc_index = session.findArtifactIndex(.document_segment) orelse return error.DocumentSegmentNotFound;
        const doc_payload = try session.fetchArtifactAlloc(doc_index);
        defer alloc.free(doc_payload);
        const doc_entries = try document_segment_mod.decodeAlloc(alloc, doc_payload);
        defer document_segment_mod.freeEntries(alloc, doc_entries);

        const base_docs = try allocMaterializedDocumentsFromDocumentEntries(alloc, doc_entries);
        errdefer query_materializer.freeDocuments(alloc, base_docs);

        const mutation_index = session.findArtifactIndex(.mutation_segment) orelse return base_docs;
        const mutation_payload = try session.fetchArtifactAlloc(mutation_index);
        defer alloc.free(mutation_payload);
        const mutation_entries = try segment_mod.decodeAlloc(alloc, mutation_payload);
        defer segment_mod.freeEntries(alloc, mutation_entries);
        const overlay = try allocMaterializerMutationsFromEntries(alloc, mutation_entries);
        defer freeMaterializerMutations(alloc, overlay);
        const docs = try query_materializer.materializeWithBodiesAlloc(alloc, base_docs, overlay, .{ .artifacts = session.artifacts, .namespace = session.namespace(), .cancellation = session.readCancellation() });
        query_materializer.freeDocuments(alloc, base_docs);
        return docs;
    }

    fn executeSupportedJoinedPublicTableQueryRequest(
        self: *HttpHandler,
        table_name: []const u8,
        body: []const u8,
        join: SupportedJoinRequest,
        foreign_sources: foreign_mod.PostgresSourceMap,
        cancellation: CancellationToken,
        diagnostics: ?*api_operation.RequestDiagnostics,
    ) anyerror![]u8 {
        try cancellation.check();
        var contract_request = record_reader.parseFromSlice(metadata_openapi.QueryRequest, self.alloc, body, .{
            .ignore_unknown_fields = true,
            .allocate = .alloc_always,
        }) catch return error.InvalidQueryRequest;
        defer contract_request.deinit();
        if (contract_request.value.count == true) return error.InvalidQueryRequest;

        const rewrite = distributed_join.rewriteJoinedBaseQueryBodyAlloc(self.alloc, body, join.left_field) catch return error.InternalQueryFailure;
        const appended_left_field = rewrite.appended_left_field;
        const primary_body = rewrite.body;
        defer self.alloc.free(primary_body);

        const primary_json = self.executePlainPublicTableQueryJsonAlloc(table_name, primary_body, cancellation, diagnostics) catch |err| {
            std.log.warn("serverless joined query rejected rewritten left input table={s} err={}", .{ table_name, err });
            return err;
        };
        errdefer self.alloc.free(primary_json);

        var owned_response = parseOwnedJsonValueAlloc(self.alloc, primary_json) catch return error.InternalQueryFailure;
        defer deinitJsonValue(self.alloc, &owned_response);
        const hits_ptr = queryHitsArrayPtr(&owned_response) catch return error.InvalidQueryRequest;
        if (hits_ptr.items.len == 0) return primary_json;

        const plan = planSupportedJoinExecution(self, self.alloc, join, hits_ptr.items, foreign_sources);
        var right_result = self.executeSupportedRightJoinQuery(join, hits_ptr.items, plan, foreign_sources, cancellation) catch |err| {
            std.log.warn("serverless joined query rejected right input table={s} right_table={s} err={}", .{ table_name, join.right_table, err });
            return err;
        };
        defer right_result.deinit(self.alloc);

        var stats: JoinedQueryStats = .{
            .left_rows_scanned = @intCast(hits_ptr.items.len),
            .right_rows_scanned = @intCast(right_result.hits.len),
        };
        var matched_right_ids = std.StringHashMapUnmanaged(void){};
        defer matched_right_ids.deinit(self.alloc);

        var joined_hits = std.json.Array.init(self.alloc);
        defer {
            for (joined_hits.items) |*item| deinitJsonValue(self.alloc, item);
            joined_hits.deinit();
        }

        for (hits_ptr.items) |hit_value| {
            var joined_hit = cloneJsonValue(self.alloc, hit_value) catch return error.InternalQueryFailure;
            errdefer deinitJsonValue(self.alloc, &joined_hit);
            const source_value = joined_hit.object.getPtr("_source") orelse return error.InvalidQueryRequest;
            if (source_value.* != .object) return error.InvalidQueryRequest;
            if (appended_left_field) removeFieldFromSourceObject(self.alloc, source_value, join.left_field);

            const left_value = extractJoinValueFromHit(hit_value, join.left_field) orelse {
                stats.rows_unmatched_left += 1;
                if (join.join_type == .left) {
                    try joined_hits.append(joined_hit);
                } else {
                    deinitJsonValue(self.alloc, &joined_hit);
                }
                continue;
            };
            const matched_right = findFirstMatchingRightHit(join, left_value, right_result.hits) orelse {
                stats.rows_unmatched_left += 1;
                if (join.join_type == .left) {
                    try joined_hits.append(joined_hit);
                } else {
                    deinitJsonValue(self.alloc, &joined_hit);
                }
                continue;
            };

            try mergeRightHitIntoSource(self.alloc, source_value, join, matched_right);
            if (matched_right.object.get("_id")) |matched_id| {
                if (matched_id == .string) try matched_right_ids.put(self.alloc, matched_id.string, {});
            }
            try joined_hits.append(joined_hit);
            stats.rows_matched += 1;
        }

        if (join.join_type == .right) {
            const requested_left_fields = try allocRequestedFieldsFromRequest(self.alloc, contract_request.value);
            defer freeJsonStringArray(self.alloc, requested_left_fields);
            for (right_result.hits) |right_hit| {
                const right_id = switch (right_hit) {
                    .object => |obj| switch (obj.get("_id") orelse continue) {
                        .string => |text| text,
                        else => continue,
                    },
                    else => continue,
                };
                if (matched_right_ids.contains(right_id)) continue;
                try joined_hits.append(try buildUnmatchedRightJoinHit(self.alloc, right_hit, join, requested_left_fields, appended_left_field));
                stats.rows_unmatched_right += 1;
            }
        }

        var existing_hits_value: std.json.Value = .{ .array = hits_ptr.* };
        deinitJsonValue(self.alloc, &existing_hits_value);
        hits_ptr.* = std.json.Array.init(self.alloc);
        for (joined_hits.items) |item| {
            try hits_ptr.append(try cloneJsonValue(self.alloc, item));
        }
        try updateJoinedResponseMetadata(self.alloc, &owned_response, joined_hits.items.len, hits_ptr.items);
        try maybeAttachJoinProfile(self.alloc, &owned_response, stats, plan, right_result.strategy_used);

        self.alloc.free(primary_json);
        return stringifyJsonValueAlloc(self.alloc, owned_response) catch error.InternalQueryFailure;
    }

    fn executeSupportedRightJoinQuery(
        self: *HttpHandler,
        join: SupportedJoinRequest,
        left_hits: []const std.json.Value,
        plan: PlannedJoinExecution,
        foreign_sources: foreign_mod.PostgresSourceMap,
        cancellation: CancellationToken,
    ) anyerror!RightJoinQueryResult {
        try cancellation.check();
        if (foreign_sources.get(join.right_table)) |foreign_source| {
            return try self.executeForeignRightJoinQuery(foreign_source, join, left_hits, foreign_sources, cancellation);
        }
        const namespace = self.catalog.resolveTableNamespaceAlloc(join.right_table) catch return error.FileNotFound;
        defer self.alloc.free(namespace);

        var session = self.query.openHeadSessionWithCancellation(namespace, cancellation) catch |err| switch (err) {
            error.FileNotFound => return error.FileNotFound,
            else => return err,
        };
        defer session.deinit();
        session.setCancellation(cancellation);

        const docs = try self.allocPublishedDocumentsAlloc(&session);
        defer query_materializer.freeDocuments(self.alloc, docs);

        var filter_text: ?public_text_query.PublicTextSpec = null;
        defer if (filter_text) |*spec| spec.deinit(self.alloc);
        if (join.right_filters) |filters| {
            if (filters.filter_query) |filter_query| {
                filter_text = public_text_query.parseTextSpecAlloc(self.alloc, filter_query) catch |err| switch (err) {
                    error.InvalidQueryRequest, error.UnsupportedQueryRequest => return error.InvalidQueryRequest,
                    else => return err,
                };
            }
        }

        const limit = if (join.right_filters) |filters| filters.limit else null;
        var hits = std.ArrayListUnmanaged(std.json.Value).empty;
        errdefer {
            for (hits.items) |*item| deinitJsonValue(self.alloc, item);
            hits.deinit(self.alloc);
        }

        for (docs, 0..) |doc, doc_index| {
            if (doc_index % 64 == 0) try cancellation.check();
            if (join.right_filters) |filters| {
                if (filters.filter_prefix) |prefix| {
                    if (!std.mem.startsWith(u8, doc.doc_id, prefix)) continue;
                }
            }

            var parsed_body = parseJsonObjectAlloc(self.alloc, doc.body) catch return error.InvalidQueryRequest;
            defer parsed_body.deinit();

            if (filter_text) |spec| {
                if (!try documentMatchesPublicTextSpec(self.alloc, doc.doc_id, parsed_body.value, spec)) continue;
            }

            if (join.join_type != .right) {
                const right_value = extractJoinValueFromDocument(doc.doc_id, parsed_body.value, join.right_field) orelse continue;
                var matched = false;
                for (left_hits) |left_hit| {
                    const left_value = extractJoinValueFromHit(left_hit, join.left_field) orelse continue;
                    if (jsonValuesEqual(left_value, right_value)) {
                        matched = true;
                        break;
                    }
                }
                if (!matched) continue;
            }

            try hits.append(self.alloc, try buildRightJoinHitFromDocument(self.alloc, doc.doc_id, parsed_body.value));
            if (limit) |max_hits| {
                if (hits.items.len >= max_hits) break;
            }
        }

        if (join.nested_join) |nested_join| {
            const nested_hits = try self.executeSupportedJoinedHitsAlloc(nested_join.*, hits.items, foreign_sources, cancellation);
            for (hits.items) |*item| deinitJsonValue(self.alloc, item);
            hits.deinit(self.alloc);
            return .{
                .hits = nested_hits,
                .strategy_used = plan.strategy,
            };
        }

        return .{
            .hits = try hits.toOwnedSlice(self.alloc),
            .strategy_used = plan.strategy,
        };
    }

    fn executeForeignRightJoinQuery(
        self: *HttpHandler,
        foreign_source: foreign_mod.PostgresConfig,
        join: SupportedJoinRequest,
        left_hits: []const std.json.Value,
        foreign_sources: foreign_mod.PostgresSourceMap,
        cancellation: CancellationToken,
    ) anyerror!RightJoinQueryResult {
        try cancellation.check();
        const registry = self.foreign_registry orelse return error.UnsupportedQueryRequest;

        const effective_fields = try buildForeignJoinFieldListAlloc(self.alloc, join);
        defer freeOwnedStringSlice(self.alloc, effective_fields);
        const raw_filter_query_json = if (join.right_filters) |filters|
            if (filters.filter_query) |query|
                try stringifyJsonValueAlloc(self.alloc, query)
            else
                null
        else
            null;
        defer if (raw_filter_query_json) |query| self.alloc.free(query);
        const filter_query_json = try foreign_sources_api.buildEffectiveFilterQueryJsonAlloc(
            self.alloc,
            foreign_source,
            raw_filter_query_json,
            if (join.right_filters) |filters| filters.filter_prefix else null,
        );
        defer if (filter_query_json) |query| self.alloc.free(query);

        var params = try foreign_source.toQueryParams(self.alloc, .{
            .fields = effective_fields,
            .filter_query_json = filter_query_json,
            .limit = if (join.right_filters) |filters| filters.limit else null,
        });
        defer params.deinit(self.alloc);
        params.cancellation = cancellation;

        const source_config = try foreign_source.toSourceConfig(self.alloc);
        var foreign_query_source = try registry.create(self.alloc, source_config);
        defer foreign_query_source.deinit(self.alloc);

        var result = try foreign_query_source.query(self.alloc, params);
        defer result.deinit(self.alloc);

        var hits = std.ArrayListUnmanaged(std.json.Value).empty;
        errdefer {
            for (hits.items) |*item| deinitJsonValue(self.alloc, item);
            hits.deinit(self.alloc);
        }

        for (result.rows, 0..) |row, row_index| {
            if (row_index % 64 == 0) try cancellation.check();
            if (row != .object) return error.UnsupportedQueryRequest;
            const match_value = extractJsonPathValue(row, join.right_field) orelse continue;
            if (join.join_type != .right) {
                var matched = false;
                for (left_hits) |left_hit| {
                    const left_value = extractJoinValueFromHit(left_hit, join.left_field) orelse continue;
                    if (jsonValuesEqual(left_value, match_value)) {
                        matched = true;
                        break;
                    }
                }
                if (!matched) continue;
            }
            try hits.append(self.alloc, try buildForeignRightJoinHit(self.alloc, foreign_source, row, match_value));
        }

        const owned_hits = try hits.toOwnedSlice(self.alloc);
        if (join.nested_join) |nested_join| {
            try self.applyNestedJoinToRightHitsAlloc(join.right_table, owned_hits, nested_join, foreign_sources, cancellation);
        }

        return .{
            .hits = owned_hits,
            .strategy_used = .broadcast,
        };
    }

    fn executeSupportedJoinedHitsAlloc(
        self: *HttpHandler,
        join: SupportedJoinRequest,
        left_hits: []const std.json.Value,
        foreign_sources: foreign_mod.PostgresSourceMap,
        cancellation: CancellationToken,
    ) anyerror![]std.json.Value {
        try cancellation.check();
        if (left_hits.len == 0 and join.join_type != .right) return try self.alloc.alloc(std.json.Value, 0);

        const plan = planSupportedJoinExecution(self, self.alloc, join, left_hits, foreign_sources);
        var right_result = try self.executeSupportedRightJoinQuery(join, left_hits, plan, foreign_sources, cancellation);
        defer right_result.deinit(self.alloc);

        const requested_left_fields = if (join.join_type == .right)
            try allocRequestedFieldsFromHits(self.alloc, left_hits)
        else
            try self.alloc.alloc(std.json.Value, 0);
        defer freeJsonStringArray(self.alloc, requested_left_fields);

        var matched_right_ids = std.StringHashMapUnmanaged(void){};
        defer matched_right_ids.deinit(self.alloc);

        var joined_hits = std.ArrayListUnmanaged(std.json.Value).empty;
        errdefer {
            for (joined_hits.items) |*item| deinitJsonValue(self.alloc, item);
            joined_hits.deinit(self.alloc);
        }

        for (left_hits, 0..) |hit_value, hit_index| {
            if (hit_index % 64 == 0) try cancellation.check();
            var joined_hit = cloneJsonValue(self.alloc, hit_value) catch return error.InternalQueryFailure;
            errdefer deinitJsonValue(self.alloc, &joined_hit);
            const source_value = joined_hit.object.getPtr("_source") orelse return error.InvalidQueryRequest;
            if (source_value.* != .object) return error.InvalidQueryRequest;

            const left_value = extractJoinValueFromHit(hit_value, join.left_field) orelse {
                if (join.join_type == .left) {
                    try joined_hits.append(self.alloc, joined_hit);
                } else {
                    deinitJsonValue(self.alloc, &joined_hit);
                }
                continue;
            };
            const matched_right = findFirstMatchingRightHit(join, left_value, right_result.hits) orelse {
                if (join.join_type == .left) {
                    try joined_hits.append(self.alloc, joined_hit);
                } else {
                    deinitJsonValue(self.alloc, &joined_hit);
                }
                continue;
            };

            try mergeRightHitIntoSource(self.alloc, source_value, join, matched_right);
            if (matched_right.object.get("_id")) |matched_id| {
                if (matched_id == .string) try matched_right_ids.put(self.alloc, matched_id.string, {});
            }
            try joined_hits.append(self.alloc, joined_hit);
        }

        if (join.join_type == .right) {
            for (right_result.hits) |right_hit| {
                const right_id = switch (right_hit) {
                    .object => |obj| switch (obj.get("_id") orelse continue) {
                        .string => |text| text,
                        else => continue,
                    },
                    else => continue,
                };
                if (matched_right_ids.contains(right_id)) continue;
                try joined_hits.append(self.alloc, try buildUnmatchedRightJoinHit(self.alloc, right_hit, join, requested_left_fields, false));
            }
        }

        return try joined_hits.toOwnedSlice(self.alloc);
    }

    fn applyNestedJoinToRightHitsAlloc(
        self: *HttpHandler,
        parent_table_name: []const u8,
        right_hits: []std.json.Value,
        nested_join: *SupportedJoinRequest,
        foreign_sources: foreign_mod.PostgresSourceMap,
        cancellation: CancellationToken,
    ) anyerror!void {
        _ = parent_table_name;
        if (right_hits.len == 0) return;

        const plan = planSupportedJoinExecution(self, self.alloc, nested_join.*, right_hits, foreign_sources);
        var nested_result = try self.executeSupportedRightJoinQuery(nested_join.*, right_hits, plan, foreign_sources, cancellation);
        defer nested_result.deinit(self.alloc);

        for (right_hits, 0..) |*hit, hit_index| {
            if (hit_index % 64 == 0) try cancellation.check();
            const left_value = extractJoinValueFromHit(hit.*, nested_join.left_field) orelse continue;
            const matched_right = findFirstMatchingRightHit(nested_join.*, left_value, nested_result.hits) orelse continue;
            const source_value = hit.object.getPtr("_source") orelse return error.InvalidQueryRequest;
            if (source_value.* != .object) return error.InvalidQueryRequest;
            try mergeRightHitIntoSource(self.alloc, source_value, nested_join.*, matched_right);
        }
    }

    fn executePublicTableQueryViewJsonAlloc(
        self: *HttpHandler,
        table_name: []const u8,
        requested_view: public_table_http.TableApi.TableQueryView,
        cancellation: CancellationToken,
    ) ![]u8 {
        try cancellation.check();
        const namespace = self.catalog.resolveTableNamespaceAlloc(table_name) catch return error.FileNotFound;
        defer self.alloc.free(namespace);

        const resolved_view: query_types.QueryView = switch (requested_view) {
            .published => .published,
            .latest => .latest,
            .default_view => blk: {
                const policy = self.catalog.getPolicy(namespace) catch return error.FileNotFound;
                break :blk switch (policy.default_query_view) {
                    .published => .published,
                    .latest => .latest,
                };
            },
        };

        var session = self.query.openHeadSessionWithCancellation(namespace, cancellation) catch |err| switch (err) {
            error.FileNotFound => return error.FileNotFound,
            else => return err,
        };
        defer session.deinit();
        session.setCancellation(cancellation);

        if (resolved_view == .latest) {
            const records = try self.api.wal.readFromAlloc(namespace, session.manifest.wal_end_lsn + 1);
            defer wal_mod.freeRecords(self.alloc, records);

            const tail = try allocTailMutations(self.alloc, records);
            defer freeQueryMutations(self.alloc, tail);
            return try self.encodeTableQuerySessionResponseJsonAlloc(table_name, &session, .latest, tail);
        }

        return try self.encodeTableQuerySessionResponseJsonAlloc(table_name, &session, .published, &.{});
    }

    fn handleTableQueryRequest(self: *HttpHandler, table_name: []const u8, body: []const u8, request: api_operation.RequestContext, row_filter_json: ?[]const u8) !HttpResponse {
        try request.ensureActive();
        var diagnostics = api_operation.RequestDiagnostics{};
        var api = self.tableApiWithDiagnostics(request.cancellation, &diagnostics);
        api.request = request;
        api.request.diagnostics = &diagnostics;
        var resp = try public_table_http.handleTableQueryRequest(
            self.alloc,
            table_name,
            body,
            row_filter_json,
            api,
        );
        defer resp.deinit(self.alloc);
        try request.ensureActive();
        if (resp.status == 422) {
            if (diagnostics.graph_metric_rejection) |*diagnostic| {
                const rejection_body = try public_table_http.graphMetricMaterializationRejectedBodyWithContext(
                    self.alloc,
                    diagnostic.graphIndexName(),
                    diagnostic.metricName(),
                    diagnostic.materializer_fingerprint,
                );
                defer self.alloc.free(rejection_body);
                return try jsonSliceResponse(self.alloc, 422, rejection_body);
            }
        }
        return try adaptPublicTableQueryResponse(self.alloc, resp);
    }

    fn handleTablePublicGraphQueryRequest(
        self: *HttpHandler,
        table_name: []const u8,
        namespace: []const u8,
        body: []const u8,
        cancellation: CancellationToken,
    ) !?HttpResponse {
        var raw_request = ant_json.parseFromSlice(std.json.Value, self.alloc, body, .{}) catch
            return error.InvalidQueryRequest;
        defer raw_request.deinit();
        try query_contract.validatePublicQueryEnvelopeValueAlloc(self.alloc, raw_request.value);
        return self.handleTablePublicGraphQueryRequestValue(
            table_name,
            namespace,
            body,
            raw_request.value,
            cancellation,
            null,
        );
    }

    fn handleTablePublicGraphQueryRequestValue(
        self: *HttpHandler,
        table_name: []const u8,
        namespace: []const u8,
        body: []const u8,
        raw_request: std.json.Value,
        cancellation: CancellationToken,
        diagnostics: ?*api_operation.RequestDiagnostics,
    ) !?HttpResponse {
        try cancellation.check();
        if (raw_request != .object) return error.InvalidQueryRequest;
        if (raw_request.object.get("graph_searches")) |legacy_graph_request| {
            if (legacy_graph_request == .null) return error.InvalidQueryRequest;
            graph_query_diagnostic.record(
                "$request",
                "graph_searches",
                .legacy_graph_searches_not_supported,
            );
            return error.UnsupportedQueryRequest;
        }
        const graph_request = raw_request.object.get("graph_queries");
        if (graph_request) |value| if (value == .null) return error.InvalidQueryRequest;
        const has_graph_metric = public_search_request.hasNonNullField(raw_request.object, "graph_metric");
        const has_graph_metric_rerank = public_search_request.hasNonNullField(raw_request.object, "graph_metric_rerank");
        if (graph_request == null and !has_graph_metric and !has_graph_metric_rerank) return null;

        const unsupported_controls = [_][]const u8{
            "aggregations",
            "analyses",
            "order_by",
            "search_after",
            "search_before",
            "document_renderer",
            "join",
            "foreign_sources",
            "merge_config",
            "pruner",
            "reranker",
            "expand_strategy",
            "distance_over",
            "distance_under",
            "index_distance_bounds",
        };
        for (unsupported_controls) |field| {
            if (public_search_request.hasNonNullField(raw_request.object, field)) {
                graph_query_diagnostic.record(
                    "$request",
                    field,
                    .request_control_not_supported,
                );
                return error.UnsupportedQueryRequest;
            }
        }
        var parsed_request = ant_json.parseFromSlice(metadata_openapi.QueryRequest, self.alloc, body, .{
            .allocate = .alloc_always,
            .parse_numbers = false,
        }) catch return error.InvalidQueryRequest;
        defer parsed_request.deinit();
        const request = parsed_request.value;
        const started_ns = if (diagnostics) |value| value.query_started_ns orelse platform_time.monotonicNs() else platform_time.monotonicNs();
        const graph_queries = public_graph_query.parseCanonicalGraphQueriesAlloc(self.alloc, request) catch |err| {
            std.log.warn("serverless public graph request admission failed table={s} err={}", .{ table_name, err });
            return err;
        };
        defer public_graph_query.freeNamedGraphQueries(self.alloc, graph_queries);
        for (graph_queries) |named| try validatePublishedRelationshipFilters(named);

        var metric_requests = try query_api.parseGraphMetricRequestsAlloc(self.alloc, body);
        defer metric_requests.deinit(self.alloc);
        // Serverless serves immutable published metric segments and cannot
        // compute query-seeded personalized PageRank from a live edge
        // snapshot. Fail closed rather than silently returning global scores.
        for (metric_requests.queries) |named| {
            if (named.query.seed_nodes.len != 0) {
                graph_query_diagnostic.record("$request", "graph_metric", .request_control_not_supported);
                return error.UnsupportedQueryRequest;
            }
        }
        if (metric_requests.rerank) |rerank| {
            if (rerank.seed_nodes.len != 0) {
                graph_query_diagnostic.record("$request", "graph_metric_rerank", .request_control_not_supported);
                return error.UnsupportedQueryRequest;
            }
        }

        var req: db_types.SearchRequest = .{
            .count_only = request.count == true,
            .profile = request.profile == true,
            .graph_queries = graph_queries,
            .graph_metric_queries = metric_requests.queries,
            .graph_metric_rerank = metric_requests.rerank,
            .limit = if (request.limit) |limit| std.math.cast(u32, limit) orelse 10 else 10,
            .offset = if (request.offset) |offset| std.math.cast(u32, offset) orelse 0 else 0,
            .cancellation = cancellation,
        };
        if (request.graph_queries) |canonical_operations| {
            req.graph_query_transport = graph_wire_envelope.captureTypedCanonicalOperationsAlloc(
                self.alloc,
                canonical_operations,
                graph_queries,
            ) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                else => return error.InvalidQueryRequest,
            };
        }
        defer if (req.graph_query_transport) |*transport| transport.deinit(self.alloc);
        var search_hits: []db_types.SearchHit = &.{};
        defer if (search_hits.len > 0) freeDbSearchHits(self.alloc, search_hits);
        var search_total_hits: u32 = 0;
        var initial_sets = std.ArrayListUnmanaged(GraphResultSet).empty;
        defer initial_sets.deinit(self.alloc);

        var session: query_mod.QuerySession = undefined;
        var session_initialized = false;
        defer if (session_initialized) session.deinit();
        var graph_metric_rerank_status: ?db_types.GraphMetricStatus = null;
        defer if (graph_metric_rerank_status) |*status| status.deinit(self.alloc);

        if (requestHasSearchInputs(request)) {
            var search_request = requestWithoutGraphControls(request);
            if (metric_requests.rerank) |rerank| {
                try db_types.validateGraphMetricRerankWindow(rerank, req.offset, req.limit);
                search_request.offset = 0;
                search_request.limit = @intCast(db_types.graphMetricRerankCandidateCount(rerank, req.offset, req.limit));
            }
            const search_body = try std.json.Stringify.valueAlloc(self.alloc, search_request, .{});
            defer self.alloc.free(search_body);

            var execution = self.executePublishedSearch(namespace, table_name, search_body, cancellation, diagnostics, null) catch |err| switch (err) {
                error.InvalidQueryRequest,
                error.EmbeddingIndexNotFound,
                error.InvalidEmbeddingDimensions,
                error.PermanentPromptFailure,
                error.TransientPromptFailure,
                error.VectorQueryRequired,
                error.VectorDimsMismatch,
                error.SparseQueryRequired,
                => return error.InvalidQueryRequest,
                error.UnsupportedQueryRequest => return error.UnsupportedQueryRequest,
                error.UnsupportedHierarchyGrouping => return try unsupportedHierarchyGroupingResponse(self.alloc),
                else => return err,
            };
            defer execution.deinit(self.alloc);

            req.count_only = execution.plan.request.count_only;
            req.profile = execution.profile_requested;
            search_hits = try allocDbSearchHitsAlloc(self.alloc, execution.hits);
            search_total_hits = publicGraphSeedTotalHits(execution.hits.len, req.limit);

            session = execution.takeSession();
            session_initialized = true;
            if (metric_requests.rerank) |rerank| {
                if (req.count_only) return error.UnsupportedQueryRequest;
                const reranked = try self.applyPublicGraphMetricRerank(
                    &session,
                    search_hits,
                    rerank,
                    req.offset,
                    req.limit,
                );
                graph_metric_rerank_status = reranked.status;
                search_hits = reranked.hits;
            }
            try initial_sets.append(self.alloc, .{
                .name = "$query_results",
                .hits = search_hits,
                .total_hits = search_total_hits,
            });
            try initial_sets.append(self.alloc, .{
                .name = "$fused_results",
                .hits = search_hits,
                .total_hits = search_total_hits,
            });
            if (request.full_text_search != null) {
                try initial_sets.append(self.alloc, .{
                    .name = "$full_text_results",
                    .hits = search_hits,
                    .total_hits = search_total_hits,
                });
            }
            if (execution.plan.usesVectorLane() and !execution.plan.usesTextLane() and !execution.plan.usesSparseLane()) {
                try initial_sets.append(self.alloc, .{
                    .name = "$embeddings_results",
                    .hits = search_hits,
                    .total_hits = search_total_hits,
                });
            }
            if (execution.plan.usesSparseLane() and !execution.plan.usesTextLane() and !execution.plan.usesVectorLane()) {
                try initial_sets.append(self.alloc, .{
                    .name = "$embeddings_results",
                    .hits = search_hits,
                    .total_hits = search_total_hits,
                });
            }
        } else {
            session = self.query.openHeadSessionWithCancellation(namespace, cancellation) catch |err| switch (err) {
                error.FileNotFound => return try textResponse(self.alloc, 404, "not found"),
                else => return err,
            };
            session_initialized = true;
            session.setCancellation(cancellation);
            session.setDiagnostics(diagnostics);
        }
        session.setIo(self.io);
        if (metric_requests.rerank) |rerank| {
            _ = rerank;
            if (!requestHasSearchInputs(request)) return error.UnsupportedQueryRequest;
        }

        const results = self.executePublicGraphQueriesAlloc(&session, table_name, graph_queries, initial_sets.items) catch |err| {
            std.log.warn("serverless public graph request execution failed table={s} err={}", .{ table_name, err });
            return err;
        };
        defer {
            for (results) |*result| result.deinit(self.alloc);
            if (results.len > 0) self.alloc.free(results);
        }

        const metric_results = try self.executePublicGraphMetricQueriesAlloc(&session, metric_requests.queries);
        defer {
            for (metric_results) |*metric_result| metric_result.deinit(self.alloc);
            if (metric_results.len > 0) self.alloc.free(metric_results);
        }

        const result: db_types.SearchResult = .{
            .alloc = self.alloc,
            .hits = search_hits,
            .total_hits = search_total_hits,
            .graph_results = results,
            .graph_metric_results = metric_results,
            .graph_metric_rerank_status = graph_metric_rerank_status,
        };

        var response = query_api.encodeQueryResponses(
            self.alloc,
            table_name,
            req,
            .{ .took_ms = @intCast(@divTrunc(platform_time.monotonicNs() - started_ns, std.time.ns_per_ms)) },
            result,
        ) catch |err| {
            std.log.warn("serverless public graph response encoding failed table={s} err={}", .{ table_name, err });
            return err;
        };
        defer response.deinit(self.alloc);
        return try typedJsonResponse(metadata_openapi.QueryResponses, self.alloc, 200, response.json);
    }

    fn executePublicGraphMetricQueriesAlloc(
        self: *HttpHandler,
        session: *query_mod.QuerySession,
        queries: []const db_types.NamedGraphMetricQuery,
    ) ![]db_types.GraphMetricResult {
        const results = try self.alloc.alloc(db_types.GraphMetricResult, queries.len);
        errdefer self.alloc.free(results);
        var initialized: usize = 0;
        errdefer for (results[0..initialized]) |*result| result.deinit(self.alloc);
        for (queries, 0..) |named, i| {
            try session.checkCancellation();
            var metric = try query_mod.graphMetricTopAlloc(self.alloc, session, named.query.index_name, named.query.metric_name, named.query.top_k);
            defer metric.deinit(self.alloc);
            const scores = try metric.takePublicScoresAlloc(self.alloc, session);
            errdefer {
                for (scores) |*score| score.deinit(self.alloc);
                self.alloc.free(scores);
            }
            const name = try self.alloc.dupe(u8, named.name);
            errdefer self.alloc.free(name);
            const index_name = try self.alloc.dupe(u8, named.query.index_name);
            errdefer self.alloc.free(index_name);
            const metric_name = try self.alloc.dupe(u8, named.query.metric_name);
            errdefer self.alloc.free(metric_name);
            var status = try self.graphMetricStatusAlloc(
                named.query.metric_name,
                metric.config_fingerprint,
                metric.edge_filter,
                metric.converged,
                metric.iterations_completed,
                metric.delta,
                metric.metadata_version,
                metric.published_generation,
                metric.edge_generation,
                metric.computed_at_ms,
            );
            errdefer status.deinit(self.alloc);
            results[i] = .{
                .name = name,
                .index_name = index_name,
                .metric_name = metric_name,
                .scores = scores,
                .status = status,
            };
            initialized += 1;
        }
        return results;
    }

    const PublicGraphMetricColumns = struct {
        columns: []query_mod.graph_metric_reader.ScoreColumn,

        pub fn deinit(self: *@This(), alloc: Allocator) void {
            for (self.columns) |*column| column.deinit(alloc);
            if (self.columns.len > 0) alloc.free(self.columns);
            self.* = undefined;
        }
    };

    const CachedPublicGraphMetricColumn = struct {
        scores: []?f64,
        memory: query_mod.runtime.GraphMetricReadBudget.Reservation = .{},
        /// Stable indexes into the original graph result. This slice is owned
        /// by the request workspace and shared by columns loaded together.
        source_rows: []const usize,
    };

    fn metricDependencyIndex(names: []const []const u8, name: []const u8) ?usize {
        for (names, 0..) |candidate, i| if (std.mem.eql(u8, candidate, name)) return i;
        return null;
    }

    fn releaseUnusedPublicGraphMetricColumns(
        self: *HttpHandler,
        dependency_names: []const []const u8,
        cached_columns: []?CachedPublicGraphMetricColumn,
        first_future_names: []const []const u8,
        second_future_names: []const []const u8,
    ) void {
        std.debug.assert(dependency_names.len == cached_columns.len);
        for (dependency_names, cached_columns) |name, *maybe_column| {
            if (metricDependencyIndex(first_future_names, name) != null or
                metricDependencyIndex(second_future_names, name) != null)
            {
                continue;
            }
            var column = maybe_column.* orelse continue;
            if (column.scores.len > 0) self.alloc.free(column.scores);
            column.memory.deinit();
            maybe_column.* = null;
        }
    }

    fn loadPublicGraphMetricColumns(
        self: *HttpHandler,
        session: *query_mod.QuerySession,
        graph_index_name: []const u8,
        metric_names: []const []const u8,
        nodes: []const graph_query_mod.GraphResultNode,
        source_rows: []const usize,
        dependency_names: []const []const u8,
        statuses: []db_types.GraphMetricStatus,
        status_initialized: []bool,
    ) !PublicGraphMetricColumns {
        if (statuses.len != dependency_names.len or status_initialized.len != dependency_names.len)
            return error.InvalidQueryRequest;
        const columns = try self.alloc.alloc(query_mod.graph_metric_reader.ScoreColumn, metric_names.len);
        var initialized_columns: usize = 0;
        errdefer {
            for (columns[0..initialized_columns]) |*column| column.deinit(self.alloc);
            if (columns.len > 0) self.alloc.free(columns);
        }

        // Metric segments contain only nodes local to the query table. Keep
        // table-qualified identities out of the lookup entirely; flattening
        // them to `key` could alias an unrelated local node with the same key.
        var local_node_count: usize = 0;
        for (source_rows) |source_row| {
            if (source_row >= nodes.len) return error.InvalidQueryRequest;
            local_node_count += @intFromBool(graphMetricLocalNodeId(nodes[source_row]) != null);
        }
        var adapter_memory = try session.reserveGraphMetricMemory(std.math.mul(usize, local_node_count, @sizeOf([]const u8) + @sizeOf(usize)) catch
            return error.GraphMetricQueryBudgetExceeded);
        defer adapter_memory.deinit();
        const node_ids = try self.alloc.alloc([]const u8, local_node_count);
        defer self.alloc.free(node_ids);
        const local_node_indexes = try self.alloc.alloc(usize, local_node_count);
        defer self.alloc.free(local_node_indexes);
        var local_node_index: usize = 0;
        for (source_rows, 0..) |source_row, result_index| {
            const node = nodes[source_row];
            const node_id = graphMetricLocalNodeId(node) orelse continue;
            node_ids[local_node_index] = node_id;
            local_node_indexes[local_node_index] = result_index;
            local_node_index += 1;
        }

        var point_score_columns = try query_mod.graph_metric_reader.scoreColumnsScopedAlloc(
            self.alloc,
            session,
            graph_index_name,
            metric_names,
            node_ids,
        );
        defer point_score_columns.deinit(self.alloc);
        for (metric_names, point_score_columns.columns, 0..) |metric_name, *point_scores, i| {
            const dependency_index = metricDependencyIndex(dependency_names, metric_name) orelse
                return error.InvalidQueryRequest;
            if (!status_initialized[dependency_index]) {
                statuses[dependency_index] = try self.graphMetricStatusAlloc(metric_name, point_scores.config_fingerprint, point_scores.edge_filter, point_scores.converged, point_scores.iterations_completed, point_scores.delta, point_scores.metadata_version, point_scores.published_generation, point_scores.edge_generation, point_scores.computed_at_ms);
                status_initialized[dependency_index] = true;
            }
            var local_column = try point_scores.takeColumn();
            errdefer local_column.deinit(self.alloc);
            var aligned_memory: query_mod.runtime.GraphMetricReadBudget.Reservation = .{};
            errdefer aligned_memory.deinit();
            if (local_node_count != source_rows.len) {
                const aligned_bytes = std.math.mul(usize, source_rows.len, @sizeOf(?f64)) catch
                    return error.GraphMetricQueryBudgetExceeded;
                // The local result remains live while the aligned column is
                // allocated, so charge the peak expansion rather than only
                // the eventual delta.
                aligned_memory = try session.reserveGraphMetricMemory(aligned_bytes);
            }
            const aligned = try scatterLocalGraphMetricScoresAlloc(
                self.alloc,
                source_rows.len,
                local_node_indexes,
                local_column.scores,
            );
            if (local_node_count != source_rows.len) {
                // Scatter consumed/freed the local allocation.
                local_column.memory.deinit();
                columns[i] = .{ .scores = aligned, .memory = aligned_memory };
            } else columns[i] = .{ .scores = aligned, .memory = local_column.memory };
            initialized_columns += 1;
        }
        return .{ .columns = columns };
    }

    fn ensurePublicGraphMetricColumns(
        self: *HttpHandler,
        session: *query_mod.QuerySession,
        graph_index_name: []const u8,
        requested_names: []const []const u8,
        nodes: []const graph_query_mod.GraphResultNode,
        source_rows: []const usize,
        dependency_names: []const []const u8,
        statuses: []db_types.GraphMetricStatus,
        status_initialized: []bool,
        cached_columns: []?CachedPublicGraphMetricColumn,
    ) !void {
        var missing_names: [graph_query_mod.graph_metric_dependency_limit][]const u8 = undefined;
        var missing_count: usize = 0;
        for (requested_names) |name| {
            const dependency_index = metricDependencyIndex(dependency_names, name) orelse
                return error.InvalidQueryRequest;
            if (cached_columns[dependency_index] != null) continue;
            missing_names[missing_count] = name;
            missing_count += 1;
        }
        if (missing_count == 0) return;
        var loaded = try self.loadPublicGraphMetricColumns(
            session,
            graph_index_name,
            missing_names[0..missing_count],
            nodes,
            source_rows,
            dependency_names,
            statuses,
            status_initialized,
        );
        defer loaded.deinit(self.alloc);
        for (missing_names[0..missing_count], loaded.columns) |name, *column| {
            const dependency_index = metricDependencyIndex(dependency_names, name).?;
            cached_columns[dependency_index] = .{ .scores = column.scores, .memory = column.memory, .source_rows = source_rows };
            column.* = .{ .scores = &.{} };
        }
    }

    fn publicGraphMetricStageColumns(
        dependency_names: []const []const u8,
        stage_names: []const []const u8,
        cached_columns: []const ?CachedPublicGraphMetricColumn,
        active_rows: []const usize,
        out: [][]?f64,
    ) !void {
        if (out.len != stage_names.len) return error.InvalidQueryRequest;
        for (stage_names, out) |name, *column| {
            const dependency_index = metricDependencyIndex(dependency_names, name) orelse
                return error.InvalidQueryRequest;
            const cached = cached_columns[dependency_index] orelse return error.InvalidQueryRequest;
            // Every selection transition rebases all resident columns with the
            // direct parent indexes returned by the shared selector. A cache
            // entry from another lineage is corrupt request state; recovering
            // its position with per-row binary searches hides that invariant
            // and turns repeated clauses into O(columns * rows * log(rows)).
            if (!std.mem.eql(usize, cached.source_rows, active_rows))
                return error.InvalidQueryRequest;
            column.* = cached.scores;
        }
    }

    fn rebasePublicGraphMetricColumns(
        self: *HttpHandler,
        session: *query_mod.QuerySession,
        cached_columns: []?CachedPublicGraphMetricColumn,
        current_rows: []const usize,
        next_rows: []const usize,
        selected_parent_indexes: []const usize,
    ) !void {
        if (next_rows.len != selected_parent_indexes.len) return error.InvalidQueryRequest;
        if (cached_columns.len > graph_query_mod.graph_metric_dependency_limit)
            return error.InvalidQueryRequest;

        // Rebase transactionally. A late allocation or corrupt parent index
        // must leave every cache entry on the old lineage; otherwise earlier
        // entries would retain source_rows pointing at a selection the caller
        // is about to free while later entries still describe current_rows.
        var replacements: [graph_query_mod.graph_metric_dependency_limit]?[]?f64 = @splat(null);
        var reservations: [graph_query_mod.graph_metric_dependency_limit]query_mod.runtime.GraphMetricReadBudget.Reservation = @splat(.{});
        defer for (&reservations) |*reservation| reservation.deinit();
        errdefer for (replacements[0..cached_columns.len]) |maybe_scores| if (maybe_scores) |scores| self.alloc.free(scores);
        for (cached_columns, 0..) |maybe_column, column_index| {
            const cached = maybe_column orelse continue;
            if (!std.mem.eql(usize, cached.source_rows, current_rows) or cached.scores.len != current_rows.len)
                return error.InvalidQueryRequest;
            const retained_bytes = std.math.mul(usize, next_rows.len, @sizeOf(?f64)) catch
                return error.GraphMetricQueryBudgetExceeded;
            reservations[column_index] = try session.reserveGraphMetricMemory(retained_bytes);
            const rebased = try self.alloc.alloc(?f64, next_rows.len);
            // Register ownership before validating/copying the selector. The
            // transaction rollback must also cover malformed parent ordinals.
            replacements[column_index] = rebased;
            for (selected_parent_indexes, rebased) |parent_index, *score| {
                if (parent_index >= cached.scores.len) return error.InvalidQueryRequest;
                score.* = cached.scores[parent_index];
            }
        }
        for (cached_columns, replacements[0..cached_columns.len], reservations[0..cached_columns.len]) |*maybe_column, *maybe_replacement, *reservation| {
            const cached = if (maybe_column.*) |*value| value else continue;
            const rebased = maybe_replacement.*.?;
            if (cached.scores.len > 0) self.alloc.free(cached.scores);
            cached.memory.deinit();
            cached.scores = rebased;
            cached.memory = reservation.*;
            reservation.* = .{};
            cached.source_rows = next_rows;
            maybe_replacement.* = null;
        }
    }

    fn applyPublicGraphMetricShape(
        self: *HttpHandler,
        session: *query_mod.QuerySession,
        query: graph_query_mod.GraphQuery,
        result: *db_types.GraphSearchResult,
    ) !void {
        try graph_query_mod.validateGraphMetricQueryShape(query);
        const read_plan = try graph_query_mod.MetricReadPlan.init(query);
        const dependency_names = read_plan.dependencies.buffer;
        const dependency_count = read_plan.dependencies.len;
        if (dependency_count == 0) return;
        if (graphMetricPostProcessingNeeded(query) and result.nodes.len > graph_query_mod.graph_metric_candidate_limit) return error.QueryCandidateBudgetExceeded;

        const statuses = try self.alloc.alloc(db_types.GraphMetricStatus, dependency_count);
        var status_initialized: [graph_query_mod.graph_metric_dependency_limit]bool = @splat(false);
        var statuses_owned = true;
        errdefer if (statuses_owned) {
            for (statuses, status_initialized[0..dependency_count]) |*status, initialized| if (initialized) status.deinit(self.alloc);
            self.alloc.free(statuses);
        };
        const filter_names_buffer = read_plan.filters.buffer;
        const filter_name_count = read_plan.filters.len;
        const order_names_buffer = read_plan.orders.buffer;
        const order_name_count = read_plan.orders.len;
        const projection_names_buffer = read_plan.projections.buffer;
        const projection_name_count = read_plan.projections.len;

        const initial_row_bytes = std.math.mul(usize, result.nodes.len, @sizeOf(usize)) catch
            return error.GraphMetricQueryBudgetExceeded;
        var active_row_memory = try session.reserveGraphMetricMemory(initial_row_bytes);
        defer active_row_memory.deinit();
        const initial_rows = try self.alloc.alloc(usize, result.nodes.len);
        for (initial_rows, 0..) |*row, i| row.* = i;
        var active_rows: []usize = initial_rows;
        defer if (active_rows.len > 0) self.alloc.free(active_rows);

        var cached_columns: [graph_query_mod.graph_metric_dependency_limit]?CachedPublicGraphMetricColumn = @splat(null);
        defer for (cached_columns[0..dependency_count]) |*maybe_column| if (maybe_column.*) |*column| {
            if (column.scores.len > 0) self.alloc.free(column.scores);
            column.memory.deinit();
        };
        var stage_column_buffer: [graph_query_mod.graph_metric_dependency_limit][]?f64 = undefined;

        // Resolve selective filters first so later I/O only covers survivors.
        // Stable original-row ordinals compose across stages; resident columns
        // are rebased transactionally and nodes move once after selection.
        if (filter_name_count > 0) {
            try self.ensurePublicGraphMetricColumns(
                session,
                query.index_name,
                filter_names_buffer[0..filter_name_count],
                result.nodes,
                active_rows,
                dependency_names[0..dependency_count],
                statuses,
                status_initialized[0..dependency_count],
                cached_columns[0..dependency_count],
            );
            const filter_columns = stage_column_buffer[0..filter_name_count];
            try publicGraphMetricStageColumns(
                dependency_names[0..dependency_count],
                filter_names_buffer[0..filter_name_count],
                cached_columns[0..dependency_count],
                active_rows,
                filter_columns,
            );
            var filter_query = query;
            filter_query.metrics = &.{};
            filter_query.order_by = &.{};
            // The selector retains its candidate permutation while copying
            // the selected prefix; reserve both arrays before entering it.
            var selection_memory = try session.reserveGraphMetricMemory(std.math.mul(usize, active_rows.len, 2 * @sizeOf(usize)) catch
                return error.GraphMetricQueryBudgetExceeded);
            defer selection_memory.deinit();
            const selected = try graph_query_mod.GraphQueryEngine.selectLoadedMetricCandidateIndexesAlloc(
                self.alloc,
                filter_names_buffer[0..filter_name_count],
                filter_columns,
                filter_query,
                order_name_count == 0,
                active_rows.len,
            );
            defer self.alloc.free(selected);
            self.releaseUnusedPublicGraphMetricColumns(
                dependency_names[0..dependency_count],
                cached_columns[0..dependency_count],
                order_names_buffer[0..order_name_count],
                projection_names_buffer[0..projection_name_count],
            );
            const filtered_rows = blk: {
                var memory = try session.reserveGraphMetricMemory(std.math.mul(usize, selected.len, @sizeOf(usize)) catch return error.GraphMetricQueryBudgetExceeded);
                errdefer memory.deinit();
                const rows = try self.alloc.alloc(usize, selected.len);
                errdefer self.alloc.free(rows);
                for (selected, rows) |source_index, *row| {
                    if (source_index >= active_rows.len) return error.InvalidQueryRequest;
                    row.* = active_rows[source_index];
                }
                try self.rebasePublicGraphMetricColumns(
                    session,
                    cached_columns[0..dependency_count],
                    active_rows,
                    rows,
                    selected,
                );
                break :blk .{ .rows = rows, .memory = memory };
            };
            if (active_rows.len > 0) self.alloc.free(active_rows);
            active_row_memory.deinit();
            active_rows = filtered_rows.rows;
            active_row_memory = filtered_rows.memory;
        }

        if (order_name_count > 0) {
            try self.ensurePublicGraphMetricColumns(
                session,
                query.index_name,
                order_names_buffer[0..order_name_count],
                result.nodes,
                active_rows,
                dependency_names[0..dependency_count],
                statuses,
                status_initialized[0..dependency_count],
                cached_columns[0..dependency_count],
            );
            const order_columns = stage_column_buffer[0..order_name_count];
            try publicGraphMetricStageColumns(
                dependency_names[0..dependency_count],
                order_names_buffer[0..order_name_count],
                cached_columns[0..dependency_count],
                active_rows,
                order_columns,
            );
            var order_query = query;
            order_query.metrics = &.{};
            order_query.where_metric = &.{};
            var selection_memory = try session.reserveGraphMetricMemory(std.math.mul(usize, active_rows.len, 2 * @sizeOf(usize)) catch
                return error.GraphMetricQueryBudgetExceeded);
            defer selection_memory.deinit();
            const selected = try graph_query_mod.GraphQueryEngine.selectLoadedMetricCandidateIndexesAlloc(
                self.alloc,
                order_names_buffer[0..order_name_count],
                order_columns,
                order_query,
                true,
                active_rows.len,
            );
            defer self.alloc.free(selected);
            self.releaseUnusedPublicGraphMetricColumns(
                dependency_names[0..dependency_count],
                cached_columns[0..dependency_count],
                projection_names_buffer[0..projection_name_count],
                &.{},
            );
            const ordered_rows = blk: {
                var memory = try session.reserveGraphMetricMemory(std.math.mul(usize, selected.len, @sizeOf(usize)) catch return error.GraphMetricQueryBudgetExceeded);
                errdefer memory.deinit();
                const rows = try self.alloc.alloc(usize, selected.len);
                errdefer self.alloc.free(rows);
                for (selected, rows) |source_index, *row| {
                    if (source_index >= active_rows.len) return error.InvalidQueryRequest;
                    row.* = active_rows[source_index];
                }
                try self.rebasePublicGraphMetricColumns(
                    session,
                    cached_columns[0..dependency_count],
                    active_rows,
                    rows,
                    selected,
                );
                break :blk .{ .rows = rows, .memory = memory };
            };
            if (active_rows.len > 0) self.alloc.free(active_rows);
            active_row_memory.deinit();
            active_rows = ordered_rows.rows;
            active_row_memory = ordered_rows.memory;
        }

        try self.ensurePublicGraphMetricColumns(
            session,
            query.index_name,
            projection_names_buffer[0..projection_name_count],
            result.nodes,
            active_rows,
            dependency_names[0..dependency_count],
            statuses,
            status_initialized[0..dependency_count],
            cached_columns[0..dependency_count],
        );
        for (status_initialized[0..dependency_count]) |initialized| if (!initialized)
            return error.InvalidQueryRequest;

        var projected_retained_bytes = graph_query_mod.GraphQueryEngine.compactMaterializationBytes(query.metrics.len, active_rows, result.nodes.len) catch return error.GraphMetricQueryBudgetExceeded;
        projected_retained_bytes = std.math.add(usize, projected_retained_bytes, std.math.mul(usize, dependency_count, @sizeOf([]u8)) catch
            return error.GraphMetricQueryBudgetExceeded) catch return error.GraphMetricQueryBudgetExceeded;
        projected_retained_bytes = std.math.add(usize, projected_retained_bytes, std.math.mul(usize, dependency_count, @sizeOf(db_types.GraphMetricStatus)) catch
            return error.GraphMetricQueryBudgetExceeded) catch return error.GraphMetricQueryBudgetExceeded;
        projected_retained_bytes = std.math.add(usize, projected_retained_bytes, std.math.mul(usize, projection_name_count, @sizeOf([]u8) + @sizeOf([]const u8)) catch return error.GraphMetricQueryBudgetExceeded) catch return error.GraphMetricQueryBudgetExceeded;
        for (projection_names_buffer[0..projection_name_count]) |name| {
            projected_retained_bytes = std.math.add(usize, projected_retained_bytes, name.len) catch return error.GraphMetricQueryBudgetExceeded;
        }
        for (statuses[0..dependency_count]) |status| {
            // The status and the projection dictionary intentionally own
            // independent copies: status may be omitted from the response
            // while projected metric names must remain valid.
            projected_retained_bytes = std.math.add(usize, projected_retained_bytes, std.math.mul(usize, status.name.len, 2) catch
                return error.GraphMetricQueryBudgetExceeded) catch
                return error.GraphMetricQueryBudgetExceeded;
            projected_retained_bytes = std.math.add(usize, projected_retained_bytes, std.math.mul(usize, status.edge_filter.types.len, @sizeOf([]const u8)) catch
                return error.GraphMetricQueryBudgetExceeded) catch return error.GraphMetricQueryBudgetExceeded;
            for (status.edge_filter.types) |edge_type| {
                projected_retained_bytes = std.math.add(usize, projected_retained_bytes, edge_type.len) catch
                    return error.GraphMetricQueryBudgetExceeded;
            }
        }
        try session.chargeGraphMetricRetained(projected_retained_bytes);

        const metric_value_names = try self.alloc.alloc([]u8, dependency_count);
        var initialized_metric_names: usize = 0;
        var metric_names_owned = true;
        errdefer if (metric_names_owned) {
            for (metric_value_names[0..initialized_metric_names]) |name| self.alloc.free(name);
            self.alloc.free(metric_value_names);
        };
        for (statuses[0..dependency_count], 0..) |status, i| {
            metric_value_names[i] = try self.alloc.dupe(u8, status.name);
            initialized_metric_names += 1;
        }
        // Keep the old slab alive until the single final node move has
        // installed every replacement view. Filtering and ordering above only
        // changed stable ordinals, so no intermediate node or metric copies
        // are required.
        const projection_columns = stage_column_buffer[0..projection_name_count];
        try publicGraphMetricStageColumns(
            dependency_names[0..dependency_count],
            projection_names_buffer[0..projection_name_count],
            cached_columns[0..dependency_count],
            active_rows,
            projection_columns,
        );
        const projection_metric_value_names = try self.alloc.alloc([]const u8, projection_name_count);
        defer self.alloc.free(projection_metric_value_names);
        for (projection_names_buffer[0..projection_name_count], 0..) |name, i| {
            const dependency_index = metricDependencyIndex(dependency_names[0..dependency_count], name) orelse
                return error.InvalidQueryRequest;
            projection_metric_value_names[i] = metric_value_names[dependency_index];
        }
        const owned_projection_names = try self.alloc.alloc([]u8, projection_name_count);
        var owned_name_count: usize = 0;
        var projection_names_owned = true;
        errdefer if (projection_names_owned) {
            for (owned_projection_names[0..owned_name_count]) |name| self.alloc.free(name);
            self.alloc.free(owned_projection_names);
        };
        for (projection_metric_value_names, owned_projection_names) |name, *owned| {
            owned.* = try self.alloc.dupe(u8, name);
            owned_name_count += 1;
        }
        const previous_metric_values_slab = result.metric_values_slab;
        const replacement_columns = if (projection_name_count != 0) try graph_query_mod.GraphQueryEngine.materializeSelectedMetricColumnsCompact(
            self.alloc,
            self.alloc,
            self.alloc,
            owned_projection_names,
            projection_columns,
            active_rows,
            &result.nodes,
        ) else empty: {
            _ = try graph_query_mod.GraphQueryEngine.materializeSelectedMetricColumns(self.alloc, &.{}, &.{}, active_rows, &result.nodes);
            self.alloc.free(owned_projection_names);
            break :empty null;
        };
        projection_names_owned = false;
        result.metric_values_slab = &.{};
        if (previous_metric_values_slab.len > 0) self.alloc.free(previous_metric_values_slab);
        if (result.metric_columns) |owner| owner.deinit(self.alloc);
        result.metric_columns = replacement_columns;
        for (result.metric_value_names) |name| self.alloc.free(name);
        if (result.metric_value_names.len > 0) self.alloc.free(result.metric_value_names);
        result.metric_value_names = &.{};
        for (metric_value_names) |name| self.alloc.free(name);
        self.alloc.free(metric_value_names);
        metric_names_owned = false;
        for (result.metric_status) |*status| status.deinit(self.alloc);
        if (result.metric_status.len > 0) self.alloc.free(result.metric_status);
        result.metric_status = statuses;
        statuses_owned = false;
        if (!query.include_metric_status) {
            try stripServerlessGraphMetricStatus(self.alloc, result);
        }
        if (result.paths.len > 0) try self.rebuildPublicGraphPathsFromNodes(result);
        try self.rebuildPublicGraphHitsFromNodes(session.readCancellation(), result);
    }

    fn rebuildPublicGraphPathsFromNodes(self: *HttpHandler, result: *db_types.GraphSearchResult) !void {
        const paths = try self.alloc.alloc(db_types.GraphPath, result.nodes.len);
        var initialized: usize = 0;
        errdefer {
            for (paths[0..initialized]) |path| graph_paths.freePath(self.alloc, path);
            self.alloc.free(paths);
        }
        for (result.nodes, 0..) |node, i| {
            paths[i] = try graphResultNodeToDbPathAlloc(self.alloc, node);
            initialized += 1;
        }
        for (result.paths) |path| graph_paths.freePath(self.alloc, path);
        self.alloc.free(result.paths);
        result.paths = paths;
    }

    const PublicGraphHitKey = struct {
        source_table: ?[]const u8,
        id: []const u8,
    };

    const PublicGraphHitKeyContext = struct {
        pub fn hash(_: @This(), key: PublicGraphHitKey) u64 {
            var hasher = std.hash.Wyhash.init(0x6772_6170_682d_6869);
            if (key.source_table) |table| {
                hasher.update(&.{1});
                hasher.update(table);
            } else {
                hasher.update(&.{0});
            }
            hasher.update(&.{0});
            hasher.update(key.id);
            return hasher.final();
        }

        pub fn eql(_: @This(), lhs: PublicGraphHitKey, rhs: PublicGraphHitKey) bool {
            if (!std.mem.eql(u8, lhs.id, rhs.id)) return false;
            if (lhs.source_table == null or rhs.source_table == null) return lhs.source_table == null and rhs.source_table == null;
            return std.mem.eql(u8, lhs.source_table.?, rhs.source_table.?);
        }
    };

    fn rebuildPublicGraphHitsFromNodes(
        self: *HttpHandler,
        cancellation: CancellationToken,
        result: *db_types.GraphSearchResult,
    ) !void {
        var hit_indexes = std.HashMapUnmanaged(PublicGraphHitKey, usize, PublicGraphHitKeyContext, std.hash_map.default_max_load_percentage).empty;
        defer hit_indexes.deinit(self.alloc);
        try hit_indexes.ensureTotalCapacity(self.alloc, @intCast(result.hits.len));
        for (result.hits, 0..) |hit, i| {
            if (i % 4096 == 0) try cancellation.check();
            const gop = hit_indexes.getOrPutAssumeCapacity(.{ .source_table = hit.source_table, .id = hit.id });
            if (!gop.found_existing) gop.value_ptr.* = i;
        }

        const hits = try self.alloc.alloc(db_types.SearchHit, result.nodes.len);
        errdefer if (hits.len > 0) self.alloc.free(hits);
        var initialized: usize = 0;
        errdefer for (hits[0..initialized]) |*hit| hit.deinit(self.alloc);
        for (result.nodes, 0..) |node, i| {
            if (i % 4096 == 0) try cancellation.check();
            if (hit_indexes.get(.{ .source_table = node.table, .id = node.key })) |existing_index| {
                const existing = result.hits[existing_index];
                hits[i] = try existing.clone(self.alloc);
                hits[i].score = clampGraphMetricScore(node.distance);
            } else {
                hits[i] = try newPublicGraphHitAlloc(self.alloc, node);
            }
            initialized += 1;
        }
        for (result.hits) |*hit| hit.deinit(self.alloc);
        if (result.hits.len > 0) self.alloc.free(result.hits);
        result.hits = hits;
        // Pattern-query totals count matches, while traversal totals count
        // result nodes. Metric filtering/sorting applies to nodes only.
        if (result.matches.len == 0) result.total_hits = @intCast(result.nodes.len);
    }

    fn newPublicGraphHitAlloc(alloc: Allocator, node: graph_query_mod.GraphResultNode) !db_types.SearchHit {
        const id = try alloc.dupe(u8, node.key);
        errdefer alloc.free(id);
        const source_table = if (node.table) |table| try alloc.dupe(u8, table) else null;
        return .{ .id = id, .source_table = source_table, .score = clampGraphMetricScore(node.distance) };
    }

    const PublicGraphMetricRerankResult = struct {
        status: db_types.GraphMetricStatus,
        hits: []db_types.SearchHit,
    };

    fn applyPublicGraphMetricRerank(
        self: *HttpHandler,
        session: *query_mod.QuerySession,
        hits: []db_types.SearchHit,
        rerank: db_types.GraphMetricRerank,
        offset: u32,
        limit: u32,
    ) !PublicGraphMetricRerankResult {
        const node_ids = try self.alloc.alloc([]const u8, hits.len);
        defer self.alloc.free(node_ids);
        for (hits, 0..) |hit, i| node_ids[i] = hit.id;
        var metric = try query_mod.graphMetricScoresAlloc(self.alloc, session, rerank.index_name, rerank.metric_name, node_ids);
        defer metric.deinit(self.alloc);
        try session.checkCancellation();
        const selected = try graph_metric_rerank.selectPageAlloc(
            self.alloc,
            hits,
            metric.scores,
            .{
                .base_weight = rerank.base_weight,
                .metric_weight = rerank.weight,
                .missing_score = rerank.missing_score,
            },
            offset,
            limit,
        );
        defer self.alloc.free(selected);
        try session.checkCancellation();
        var status = try self.graphMetricStatusAlloc(
            rerank.metric_name,
            metric.config_fingerprint,
            metric.edge_filter,
            metric.converged,
            metric.iterations_completed,
            metric.delta,
            metric.metadata_version,
            metric.published_generation,
            metric.edge_generation,
            metric.computed_at_ms,
        );
        errdefer status.deinit(self.alloc);
        for (selected) |selection| {
            try session.checkCancellation();
            const hit = &hits[selection.original_index];
            const index_name = try self.alloc.dupe(u8, rerank.index_name);
            errdefer self.alloc.free(index_name);
            const metric_name = try self.alloc.dupe(u8, rerank.metric_name);
            if (hit.score_details) |*old| old.deinit(self.alloc);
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
                .published_generation = metric.published_generation,
            };
            hit.score = selection.final_score;
        }
        const retained = try self.alloc.alloc(bool, hits.len);
        defer self.alloc.free(retained);
        @memset(retained, false);
        const kept = try self.alloc.alloc(db_types.SearchHit, selected.len);
        for (selected, 0..) |selection, i| {
            retained[selection.original_index] = true;
            kept[i] = hits[selection.original_index];
            hits[selection.original_index] = undefined;
        }
        for (hits, retained) |*hit, keep| if (!keep) hit.deinit(self.alloc);
        if (hits.len > 0) self.alloc.free(hits);
        return .{ .status = status, .hits = kept };
    }

    fn graphMetricStatusAlloc(
        self: *HttpHandler,
        metric_name: []const u8,
        config_fingerprint: u64,
        edge_filter: graph_mod.GraphMetricEdgeFilter,
        converged: bool,
        iterations_completed: u32,
        delta: f64,
        metadata_version: u16,
        published_generation: u64,
        edge_generation: u64,
        computed_at_ms: u64,
    ) !db_types.GraphMetricStatus {
        const name = try self.alloc.dupe(u8, metric_name);
        errdefer self.alloc.free(name);
        const owned_filter = try edge_filter.cloneAlloc(self.alloc);
        return .{
            .name = name,
            .state = .fresh,
            .phase = .complete,
            .edge_filter = owned_filter,
            .metadata_version = metadata_version,
            .config_fingerprint = config_fingerprint,
            .published_generation = published_generation,
            .edge_generation = edge_generation,
            .target_edge_generation = edge_generation,
            .progress = 1,
            .converged = converged,
            .iterations_completed = iterations_completed,
            .delta = delta,
            .computed_at_ms = computed_at_ms,
        };
    }

    fn handleQuerySearch(self: *HttpHandler, namespace: []const u8, body: []const u8, cancellation: CancellationToken) !HttpResponse {
        const aggregations_json = parsePublicAggregationsJsonAlloc(self.alloc, body) catch |err| switch (err) {
            error.InvalidQueryRequest => return try textResponse(self.alloc, 400, "invalid query request"),
            else => return try textResponse(self.alloc, 500, "query failed"),
        };
        defer if (aggregations_json) |json| self.alloc.free(json);

        var execution = self.executePublishedSearch(namespace, null, body, cancellation, null, null) catch |err| {
            switch (err) {
                error.Timeout, error.DeadlineExceeded, error.Canceled, error.Cancelled => return (try queryOperationalFailureResponse(self.alloc, err)).?,

                error.InvalidQueryRequest,
                error.EmbeddingIndexNotFound,
                error.InvalidEmbeddingDimensions,
                error.PermanentPromptFailure,
                error.TransientPromptFailure,
                error.VectorQueryRequired,
                error.VectorDimsMismatch,
                error.SparseQueryRequired,
                => {
                    std.log.err("serverless query invalid namespace={s} err={}", .{ namespace, err });
                    return try textResponse(self.alloc, 400, "invalid query request");
                },
                error.UnsupportedQueryRequest => return try unsupportedQueryResponse(self.alloc),
                error.UnsupportedHierarchyGrouping => return try unsupportedHierarchyGroupingResponse(self.alloc),
                error.FileNotFound => {
                    std.log.err("serverless query missing namespace={s} err={}", .{ namespace, err });
                    return try textResponse(self.alloc, 404, "not found");
                },
                error.VectorSegmentNotFound => {
                    std.log.err("serverless query missing vector segment namespace={s} err={}", .{ namespace, err });
                    return try textResponse(self.alloc, 404, "vector segment not found");
                },
                error.SparseSegmentNotFound => {
                    std.log.err("serverless query missing sparse segment namespace={s} err={}", .{ namespace, err });
                    return try textResponse(self.alloc, 404, "sparse segment not found");
                },
                else => {
                    std.log.err("serverless query failed namespace={s} err={}", .{ namespace, err });
                    return try textResponse(self.alloc, 500, "query failed");
                },
            }
        };
        defer execution.deinit(self.alloc);

        const out_hits = try allocQueryHitsAlloc(self.alloc, execution.hits, execution.plan.request.fields, execution.plan.request.count_only);
        defer freeQueryHits(self.alloc, out_hits);

        var aggregations: ?std.json.Value = null;
        defer if (aggregations) |*value| deinitJsonValue(self.alloc, value);
        if (aggregations_json) |json| {
            aggregations = encodeServerlessAggregationsValueAlloc(self, execution.session.?.namespace(), &execution, json) catch |err| switch (normalizePublicAggregationError(err)) {
                error.Timeout, error.DeadlineExceeded, error.Canceled, error.Cancelled => return (try queryOperationalFailureResponse(self.alloc, err)).?,

                error.InvalidQueryRequest => return try textResponse(self.alloc, 400, "invalid query request"),
                error.UnsupportedQueryRequest => return try unsupportedQueryResponse(self.alloc),
                else => {
                    std.log.err("namespace aggregations failed namespace={s} err={}", .{ namespace, err });
                    return try textResponse(self.alloc, 500, "query failed");
                },
            };
        }

        var status = try self.catalog.buildStatus(execution.session.?.namespace());
        defer status.deinit(self.alloc);

        return try jsonResponse(self.alloc, 200, query_types.QuerySearchResult{
            .namespace = execution.session.?.namespace(),
            .version = execution.session.?.version(),
            .view = .published,
            .published_wal_end_lsn = execution.session.?.manifest.wal_end_lsn,
            .latest_wal_lsn = status.latest_wal_lsn,
            .freshness_lag_records = status.latest_wal_lsn -| execution.session.?.manifest.wal_end_lsn,
            .query_text = execution.plan.request.text,
            .mode = execution.plan.request.mode,
            .operator = execution.plan.request.operator,
            .fusion_strategy = execution.plan.request.fusion_strategy,
            .vector_dims = if (execution.plan.request.vector) |vector| vector.len else 0,
            .sparse_term_count = if (execution.plan.request.sparse) |sparse| sparse.len else 0,
            .num_probes = execution.plan.request.num_probes,
            .actual_probe_count = execution.execution_stats.actual_probe_count,
            .actual_shortlist_count = execution.execution_stats.actual_shortlist_count,
            .quantized_candidate_count = execution.execution_stats.quantized_candidate_count,
            .exact_rerank_count = execution.execution_stats.exact_rerank_count,
            .cluster_prune_count = execution.execution_stats.cluster_prune_count,
            .count_only = execution.plan.request.count_only,
            .offset = execution.requested_offset,
            .limit = execution.requested_limit,
            .min_score = execution.plan.request.min_score,
            .hit_count = execution.hits.len,
            .hits = out_hits,
            .aggregations = aggregations,
            .enrichment = queryEnrichmentStatus(status, execution.session.?.manifest.stats.document_count),
        });
    }

    fn handleTableQuerySearch(self: *HttpHandler, table_name: []const u8, body: []const u8, cancellation: CancellationToken) !HttpResponse {
        const aggregations_json = parsePublicAggregationsJsonAlloc(self.alloc, body) catch |err| switch (err) {
            error.InvalidQueryRequest => return try textResponse(self.alloc, 400, "invalid query request"),
            else => return try textResponse(self.alloc, 500, "query failed"),
        };
        defer if (aggregations_json) |json| self.alloc.free(json);

        const namespace = self.catalog.resolveTableNamespaceAlloc(table_name) catch return try textResponse(self.alloc, 404, "not found");
        defer self.alloc.free(namespace);
        var execution = self.executePublishedSearch(namespace, table_name, body, cancellation, null, null) catch |err| switch (err) {
            error.Timeout, error.DeadlineExceeded, error.Canceled, error.Cancelled => return (try queryOperationalFailureResponse(self.alloc, err)).?,

            error.InvalidQueryRequest,
            error.EmbeddingIndexNotFound,
            error.InvalidEmbeddingDimensions,
            error.PermanentPromptFailure,
            error.TransientPromptFailure,
            error.VectorQueryRequired,
            error.VectorDimsMismatch,
            error.SparseQueryRequired,
            => return try textResponse(self.alloc, 400, "invalid query request"),
            error.UnsupportedQueryRequest => return try unsupportedQueryResponse(self.alloc),
            error.UnsupportedHierarchyGrouping => return try unsupportedHierarchyGroupingResponse(self.alloc),
            error.FileNotFound => return try textResponse(self.alloc, 404, "not found"),
            error.VectorSegmentNotFound => return try textResponse(self.alloc, 404, "vector segment not found"),
            error.SparseSegmentNotFound => return try textResponse(self.alloc, 404, "sparse segment not found"),
            else => return try textResponse(self.alloc, 500, "query failed"),
        };
        defer execution.deinit(self.alloc);

        const out_hits = try allocQueryHitsAlloc(self.alloc, execution.hits, execution.plan.request.fields, execution.plan.request.count_only);
        defer freeQueryHits(self.alloc, out_hits);

        var aggregations: ?std.json.Value = null;
        defer if (aggregations) |*value| deinitJsonValue(self.alloc, value);
        if (aggregations_json) |json| {
            aggregations = encodeServerlessAggregationsValueAlloc(self, table_name, &execution, json) catch |err| switch (normalizePublicAggregationError(err)) {
                error.Timeout, error.DeadlineExceeded, error.Canceled, error.Cancelled => return (try queryOperationalFailureResponse(self.alloc, err)).?,

                error.InvalidQueryRequest => return try textResponse(self.alloc, 400, "invalid query request"),
                error.UnsupportedQueryRequest => return try unsupportedQueryResponse(self.alloc),
                error.UnsupportedHierarchyGrouping => return try unsupportedHierarchyGroupingResponse(self.alloc),
                else => {
                    std.log.err("table aggregations failed table={s} err={}", .{ table_name, err });
                    return try textResponse(self.alloc, 500, "query failed");
                },
            };
        }

        var status = try self.catalog.buildStatus(execution.session.?.namespace());
        defer status.deinit(self.alloc);

        return try jsonResponse(self.alloc, 200, query_types.TableQuerySearchResult{
            .table_name = table_name,
            .version = execution.session.?.version(),
            .view = .published,
            .published_wal_end_lsn = execution.session.?.manifest.wal_end_lsn,
            .latest_wal_lsn = status.latest_wal_lsn,
            .freshness_lag_records = status.latest_wal_lsn -| execution.session.?.manifest.wal_end_lsn,
            .query_text = execution.plan.request.text,
            .mode = execution.plan.request.mode,
            .operator = execution.plan.request.operator,
            .fusion_strategy = execution.plan.request.fusion_strategy,
            .vector_dims = if (execution.plan.request.vector) |vector| vector.len else 0,
            .sparse_term_count = if (execution.plan.request.sparse) |sparse| sparse.len else 0,
            .num_probes = execution.plan.request.num_probes,
            .actual_probe_count = execution.execution_stats.actual_probe_count,
            .actual_shortlist_count = execution.execution_stats.actual_shortlist_count,
            .quantized_candidate_count = execution.execution_stats.quantized_candidate_count,
            .exact_rerank_count = execution.execution_stats.exact_rerank_count,
            .cluster_prune_count = execution.execution_stats.cluster_prune_count,
            .count_only = execution.plan.request.count_only,
            .offset = execution.requested_offset,
            .limit = execution.requested_limit,
            .min_score = execution.plan.request.min_score,
            .hit_count = execution.hits.len,
            .hits = out_hits,
            .aggregations = aggregations,
            .enrichment = queryEnrichmentStatus(status, execution.session.?.manifest.stats.document_count),
        });
    }

    fn handleTableQueryGraphNeighbors(self: *HttpHandler, table_name: []const u8, body: []const u8, cancellation: CancellationToken) !HttpResponse {
        var req = query_mod.parseGraphNeighborsPlanAlloc(self.alloc, body) catch {
            return try textResponse(self.alloc, 400, "invalid graph query request");
        };
        defer req.deinit(self.alloc);

        const namespace = self.catalog.resolveTableNamespaceAlloc(table_name) catch return try textResponse(self.alloc, 404, "not found");
        defer self.alloc.free(namespace);

        var session = self.query.openHeadSessionWithCancellation(namespace, cancellation) catch |err| switch (err) {
            error.FileNotFound => return try textResponse(self.alloc, 404, "not found"),
            else => return try textResponse(self.alloc, 500, "query failed"),
        };
        defer session.deinit();
        session.setCancellation(cancellation);
        return try self.tableQueryGraphNeighborsResponse(&session, table_name, namespace, req);
    }

    fn handleTableQueryGraphTraverse(self: *HttpHandler, table_name: []const u8, body: []const u8, cancellation: CancellationToken) !HttpResponse {
        var req = query_mod.parseGraphTraversePlanAlloc(self.alloc, body) catch {
            return try textResponse(self.alloc, 400, "invalid graph traverse request");
        };
        defer req.deinit(self.alloc);

        const namespace = self.catalog.resolveTableNamespaceAlloc(table_name) catch return try textResponse(self.alloc, 404, "not found");
        defer self.alloc.free(namespace);

        var session = self.query.openHeadSessionWithCancellation(namespace, cancellation) catch |err| switch (err) {
            error.FileNotFound => return try textResponse(self.alloc, 404, "not found"),
            else => return try textResponse(self.alloc, 500, "query failed"),
        };
        defer session.deinit();
        session.setCancellation(cancellation);
        return try self.tableQueryGraphTraverseResponse(&session, table_name, namespace, req);
    }

    fn handleTableQueryGraphShortestPath(self: *HttpHandler, table_name: []const u8, body: []const u8, cancellation: CancellationToken) !HttpResponse {
        var req = query_mod.parseGraphShortestPathPlanAlloc(self.alloc, body) catch {
            return try textResponse(self.alloc, 400, "invalid graph shortest path request");
        };
        defer req.deinit(self.alloc);

        const namespace = self.catalog.resolveTableNamespaceAlloc(table_name) catch return try textResponse(self.alloc, 404, "not found");
        defer self.alloc.free(namespace);

        var session = self.query.openHeadSessionWithCancellation(namespace, cancellation) catch |err| switch (err) {
            error.FileNotFound => return try textResponse(self.alloc, 404, "not found"),
            else => return try textResponse(self.alloc, 500, "query failed"),
        };
        defer session.deinit();
        session.setCancellation(cancellation);
        return try self.tableQueryGraphShortestPathResponse(&session, table_name, namespace, req);
    }

    fn resolveSemanticQueryRequest(self: *HttpHandler, table_name: ?[]const u8, published_indexes_json: []const u8, plan: *query_mod.SearchPlan, cancellation: CancellationToken, diagnostics: ?*api_operation.RequestDiagnostics) !void {
        try cancellation.check();
        const semantic_search = plan.request.semantic_search orelse return;
        if (plan.request.vector != null) return error.InvalidQueryRequest;

        const index_name = (plan.vectorSource() orelse return error.InvalidQueryRequest).index_name;
        const principal = if (diagnostics) |value| value.query_principal else null;
        var source = internal_query_operations.QueryAdmission{
            .release = if (plan.admission) |scope| scope.release() else null,
            .deadline_ns = if (diagnostics) |value| value.query_deadline_ns else null,
            .cancellation = cancellation,
        };
        try source.revalidate();
        const options: internal_query_operations.QueryEmbeddingOptions = .{
            .admission = if (source.release != null) &source else null,
            .storage = self.embedding_cache,
            .retry_not_before_ns = if (diagnostics) |value| &value.query_embedding_retry_not_before_ns else null,
            .domain = if (principal != null) .principal else .anonymous,
            .scope = if (principal) |value| value.subject else "",
            .cancellation = cancellation,
            .request_id = if (diagnostics) |value| value.request_id else "",
            .deadline_ns = if (diagnostics) |value| value.query_deadline_ns else null,
        };
        var legacy_table = if (published_indexes_json.len == 0)
            if (table_name) |name| (try self.catalog.getTableAlloc(self.alloc, name)) orelse return error.InvalidQueryRequest else null
        else
            null;
        defer if (legacy_table) |*table| table.deinit(self.alloc);
        const indexes_json: ?[]const u8 = if (published_indexes_json.len != 0)
            published_indexes_json
        else if (legacy_table) |table|
            table.indexes_json
        else
            null;
        if (indexes_json) |indexes| {
            var runtime = try managed_embedder.ManagedEmbedder.initFromIndexesJsonWithOptions(self.alloc, indexes, .{
                .admission_guard = if (options.admission) |grant| .{ .ptr = grant, .check = internal_query_operations.QueryAdmission.check } else null,
                .io = self.io,
                .remote_content = self.remote_content,
                .provider_runtime = self.embedding_provider_runtime,
                .remote_capability_cache = if (self.embedding_provider_runtime) |provider| &provider.remote_capability_cache else null,
                .inference_api_url = self.inference_api_url,
                .inference_api_key = self.inference_api_key,
                .secret_store = self.embedding_secret_store,
            });
            defer runtime.deinit();
            if (runtime.hasDenseEntries()) {
                // Object vector segments do not carry an accepted producer
                // revision. A pin in catalog metadata cannot certify them.
                plan.request.vector = try internal_query_operations.computeManagedQueryVector(&runtime, self.alloc, index_name, semantic_search, plan.request.embedding_template, options);
                return;
            }
        }

        const runtime = self.managed_query_embedder orelse return error.InvalidQueryRequest;
        plan.request.vector = try internal_query_operations.computeManagedQueryVector(runtime, self.alloc, index_name, semantic_search, plan.request.embedding_template, options);
    }

    fn handleQueryGraphNeighbors(self: *HttpHandler, namespace: []const u8, body: []const u8, cancellation: CancellationToken) !HttpResponse {
        var req = query_mod.parseGraphNeighborsPlanAlloc(self.alloc, body) catch {
            return try textResponse(self.alloc, 400, "invalid graph query request");
        };
        defer req.deinit(self.alloc);

        var session = self.query.openHeadSessionWithCancellation(namespace, cancellation) catch |err| switch (err) {
            error.FileNotFound => return try textResponse(self.alloc, 404, "not found"),
            else => return try textResponse(self.alloc, 500, "query failed"),
        };
        defer session.deinit();
        session.setCancellation(cancellation);
        return try self.queryGraphNeighborsResponse(&session, namespace, req);
    }

    fn handleQueryVersionGraphNeighbors(self: *HttpHandler, namespace: []const u8, version: u64, body: []const u8, cancellation: CancellationToken) !HttpResponse {
        var req = query_mod.parseGraphNeighborsPlanAlloc(self.alloc, body) catch {
            return try textResponse(self.alloc, 400, "invalid graph query request");
        };
        defer req.deinit(self.alloc);

        var session = self.query.openVersionSessionWithCancellation(namespace, version, cancellation) catch |err| switch (err) {
            error.FileNotFound => return try textResponse(self.alloc, 404, "not found"),
            else => return try textResponse(self.alloc, 500, "query failed"),
        };
        defer session.deinit();
        session.setCancellation(cancellation);
        return try self.queryGraphNeighborsResponse(&session, namespace, req);
    }

    fn executePublicGraphQueriesAlloc(
        self: *HttpHandler,
        session: *query_mod.QuerySession,
        source_table: []const u8,
        graph_queries: []const db_types.NamedGraphQuery,
        initial_sets: []const GraphResultSet,
    ) ![]db_types.GraphSearchResult {
        const sorted_query_indexes = try public_graph_query.sortQueriesByDependencies(self.alloc, graph_queries);
        defer self.alloc.free(sorted_query_indexes);

        // MATCH work and exact-distinct state are request resources, not
        // operation resources. Sharing these counters prevents a batch of
        // named MATCH operations from multiplying the documented bounds.
        var request_work_budget = graph_pattern_mod.WorkBudget.initWithLimits(self.graph_execution_limits);
        var request_distinct_budget = graph_pattern_mod.DistinctBudget.init(
            self.graph_execution_limits.max_distinct_identities,
            self.graph_execution_limits.max_distinct_state_bytes,
        );
        var request_graph_read_budget = ServerlessGraphReadBudget{
            .cancellation = session.readCancellation(),
            .work_budget = &request_work_budget,
        };
        var request_cache = PublicGraphRequestCache.init(self, session, &request_work_budget);
        defer request_cache.deinit();

        var available_sets = std.ArrayListUnmanaged(GraphResultSet).empty;
        defer available_sets.deinit(self.alloc);
        try available_sets.appendSlice(self.alloc, initial_sets);

        const results = try self.alloc.alloc(db_types.GraphSearchResult, graph_queries.len);
        var initialized: usize = 0;
        errdefer {
            for (results[0..initialized]) |*result| result.deinit(self.alloc);
            if (graph_queries.len > 0) self.alloc.free(results);
        }
        for (sorted_query_indexes, 0..) |query_index, idx| {
            try session.checkCancellation();
            const named_query = graph_queries[query_index];
            results[idx] = self.executePublicGraphQueryAlloc(
                source_table,
                named_query,
                available_sets.items,
                &request_work_budget,
                &request_distinct_budget,
                &request_graph_read_budget,
                &request_cache,
            ) catch |err| {
                std.log.warn(
                    "serverless public graph operation failed operation={s} mode={s} err={}",
                    .{ named_query.name, graph_query_diagnostic.feature(named_query.query), err },
                );
                if (graph_path_weight_diagnostic.isDomainError(err)) {
                    graph_path_weight_diagnostic.record(named_query.name, named_query.query, err);
                }
                if (err == error.GraphWorkBudgetExceeded) {
                    if (request_work_budget.exhaustion()) |exhaustion| {
                        graph_work_budget_diagnostic.record(named_query.name, named_query.query, exhaustion);
                    }
                }
                if (err == error.GraphDistinctBudgetExceeded) {
                    graph_distinct_budget_diagnostic.recordBudget(named_query.name, &request_distinct_budget);
                }
                if (graph_query_diagnostic.reasonForError(err)) |reason| {
                    graph_query_diagnostic.record(
                        named_query.name,
                        graph_query_diagnostic.feature(named_query.query),
                        reason,
                    );
                }
                return err;
            };
            initialized += 1;
            try self.applyPublicGraphMetricShape(session, named_query.query, &results[idx]);
            try available_sets.append(self.alloc, .{
                .name = results[idx].name,
                .hits = results[idx].hits,
                .total_hits = results[idx].total_hits,
                .graph_result = &results[idx],
            });
        }
        // The shared request budget is stack-owned. Preserve its output
        // charges across all named operations, then detach release hooks only
        // once the completed results cross this ownership boundary.
        for (results[0..initialized]) |*result| result.consumeRetainedState();
        return results;
    }

    fn executePublicGraphQueryAlloc(
        self: *HttpHandler,
        source_table: []const u8,
        named_query: db_types.NamedGraphQuery,
        available_sets: []const GraphResultSet,
        request_work_budget: *graph_pattern_mod.WorkBudget,
        request_distinct_budget: *graph_pattern_mod.DistinctBudget,
        request_graph_read_budget: *ServerlessGraphReadBudget,
        request_cache: *PublicGraphRequestCache,
    ) !db_types.GraphSearchResult {
        return switch (named_query.query.query_type) {
            .neighbors => try self.executePublicNeighborsQueryAlloc(source_table, named_query, available_sets, request_work_budget, request_graph_read_budget, request_cache),
            .traverse => try self.executePublicTraverseQueryAlloc(source_table, named_query, available_sets, request_work_budget, request_graph_read_budget, request_cache),
            .shortest_path => try self.executePublicShortestPathQueryAlloc(source_table, named_query, available_sets, request_work_budget, request_graph_read_budget, request_cache),
            .k_shortest_paths => try self.executePublicKShortestPathsQueryAlloc(source_table, named_query, available_sets, request_work_budget, request_graph_read_budget, request_cache),
            .pattern => try self.executePublicPatternQueryAlloc(
                source_table,
                named_query,
                available_sets,
                request_work_budget,
                request_distinct_budget,
                request_graph_read_budget,
                request_cache,
            ),
        };
    }

    fn executePublicNeighborsQueryAlloc(
        self: *HttpHandler,
        source_table: []const u8,
        named_query: db_types.NamedGraphQuery,
        available_sets: []const GraphResultSet,
        request_work_budget: *graph_pattern_mod.WorkBudget,
        request_graph_read_budget: *ServerlessGraphReadBudget,
        request_cache: *PublicGraphRequestCache,
    ) !db_types.GraphSearchResult {
        var effective = named_query;
        effective.query.params.max_depth = 1;
        return try self.executePublicTraversalQueryAlloc(source_table, effective, available_sets, request_work_budget, request_graph_read_budget, request_cache);
    }

    fn executePublicTraverseQueryAlloc(
        self: *HttpHandler,
        source_table: []const u8,
        named_query: db_types.NamedGraphQuery,
        available_sets: []const GraphResultSet,
        request_work_budget: *graph_pattern_mod.WorkBudget,
        request_graph_read_budget: *ServerlessGraphReadBudget,
        request_cache: *PublicGraphRequestCache,
    ) !db_types.GraphSearchResult {
        return try self.executePublicTraversalQueryAlloc(source_table, named_query, available_sets, request_work_budget, request_graph_read_budget, request_cache);
    }

    fn executePublicTraversalQueryAlloc(
        self: *HttpHandler,
        source_table: []const u8,
        named_query: db_types.NamedGraphQuery,
        available_sets: []const GraphResultSet,
        request_work_budget: *graph_pattern_mod.WorkBudget,
        request_graph_read_budget: *ServerlessGraphReadBudget,
        request_cache: *PublicGraphRequestCache,
    ) !db_types.GraphSearchResult {
        const start_keys = try public_graph_query.resolveGraphSelectorAlloc(self.alloc, source_table, named_query.query.start_nodes, available_sets);
        defer freeOwnedKeySlice(self.alloc, start_keys);

        const cached = try request_cache.graphSegment(named_query.query.index_name);
        const edge_reader = ServerlessTraversalEdgeReader{ .cached = cached, .budget = request_graph_read_budget };
        var filter_ctx = PatternDocumentFilterContext{
            .alloc = self.alloc,
            .documents = request_cache,
            .cache = &request_cache.filter_cache,
            .source_table = source_table,
        };
        var admission_ctx = ServerlessGraphAdmissionContext{
            .filter_ctx = &filter_ctx,
            .filter = named_query.query.params.node_filter,
        };
        const admission: ?graph_node_admission.NodeAdmission = if (graph_query_mod.nodeFilterActive(named_query.query.params.node_filter)) .{
            .ctx = @ptrCast(&admission_ctx),
            .filter_many = serverlessGraphNodeAdmission,
        } else null;

        var nodes = std.ArrayListUnmanaged(graph_query_mod.GraphResultNode).empty;
        errdefer {
            for (nodes.items) |*node| node.deinit(self.alloc);
            nodes.deinit(self.alloc);
        }
        var seen = graph_node_identity.Map(void){};
        defer seen.deinit(self.alloc);

        const result_limit = named_query.query.params.max_results;
        const bounded = result_limit > 0;
        const collection_limit = graph_query_mod.resultCollectionLimit(result_limit);
        var truncated = false;
        for (start_keys) |start_key| {
            if (nodes.items.len >= collection_limit) {
                truncated = true;
                break;
            }
            const remaining: usize = if (bounded)
                collection_limit - nodes.items.len
            else
                0;
            // Ask an individual traversal for one result beyond the remaining
            // collection budget. This preserves completeness signaling when its
            // local cap is reached, including when global de-duplication consumes
            // that probe.
            const traversal_limit: u32 = if (bounded)
                @intCast(@min(remaining + 1, std.math.maxInt(u32)))
            else
                0;
            const traversal_nodes = try graph_traversal.traverseWithEdgeReader(self.alloc, edge_reader, start_key, .{
                .direction = named_query.query.params.direction,
                .edge_types = named_query.query.params.edge_types,
                .max_depth = named_query.query.params.max_depth,
                .edge_filter = named_query.query.params.edge_filter,
                .min_weight = named_query.query.params.min_weight,
                .max_weight = named_query.query.params.max_weight,
                .max_results = traversal_limit,
                .deduplicate = named_query.query.params.deduplicate,
                .include_paths = named_query.query.params.include_paths,
                .node_admission = admission,
                .work_budget = request_work_budget,
            });
            defer graph_traversal.freeOwnedResults(self.alloc, traversal_nodes);
            const traversal_overflow = bounded and traversal_nodes.len > remaining;

            for (traversal_nodes) |node| {
                if (named_query.query.params.deduplicate and !named_query.query.params.include_paths) {
                    if (!try seen.putIfAbsent(self.alloc, .{ .table = node.target_table, .key = node.key }, {})) continue;
                }

                var result_node = try graphResultNodeFromTraversalAlloc(self.alloc, node);
                errdefer result_node.deinit(self.alloc);
                try nodes.append(self.alloc, result_node);
                if (nodes.items.len >= collection_limit) {
                    truncated = true;
                    break;
                }
            }
            if (traversal_overflow) truncated = true;
            if (nodes.items.len >= collection_limit) break;
        }

        if (graph_query_mod.resultCountIsTruncated(nodes.items.len, result_limit)) {
            truncated = true;
            const public_len: usize = @intCast(result_limit);
            for (nodes.items[public_len..]) |*node| node.deinit(self.alloc);
            nodes.items.len = public_len;
        }

        const total_hits: u32 = @intCast(nodes.items.len);
        const owned_nodes = try nodes.toOwnedSlice(self.alloc);
        errdefer {
            for (owned_nodes) |*node| node.deinit(self.alloc);
            if (owned_nodes.len > 0) self.alloc.free(owned_nodes);
        }
        const hits = try self.buildGraphNodeDocumentHitsAlloc(source_table, named_query.query, owned_nodes, request_cache);
        errdefer {
            for (hits) |*hit| hit.deinit(self.alloc);
            if (hits.len > 0) self.alloc.free(hits);
        }
        return .{
            .name = try self.alloc.dupe(u8, named_query.name),
            .nodes = owned_nodes,
            .hits = hits,
            .total_hits = total_hits,
            .truncated = truncated,
        };
    }

    fn executePublicShortestPathQueryAlloc(
        self: *HttpHandler,
        source_table: []const u8,
        named_query: db_types.NamedGraphQuery,
        available_sets: []const GraphResultSet,
        request_work_budget: *graph_pattern_mod.WorkBudget,
        request_graph_read_budget: *ServerlessGraphReadBudget,
        request_cache: *PublicGraphRequestCache,
    ) !db_types.GraphSearchResult {
        return try self.executePublicPathsQueryAlloc(source_table, named_query, available_sets, request_work_budget, request_graph_read_budget, request_cache, false);
    }

    fn executePublicKShortestPathsQueryAlloc(
        self: *HttpHandler,
        source_table: []const u8,
        named_query: db_types.NamedGraphQuery,
        available_sets: []const GraphResultSet,
        request_work_budget: *graph_pattern_mod.WorkBudget,
        request_graph_read_budget: *ServerlessGraphReadBudget,
        request_cache: *PublicGraphRequestCache,
    ) !db_types.GraphSearchResult {
        return try self.executePublicPathsQueryAlloc(source_table, named_query, available_sets, request_work_budget, request_graph_read_budget, request_cache, true);
    }

    fn executePublicPathsQueryAlloc(
        self: *HttpHandler,
        source_table: []const u8,
        named_query: db_types.NamedGraphQuery,
        available_sets: []const GraphResultSet,
        request_work_budget: *graph_pattern_mod.WorkBudget,
        request_graph_read_budget: *ServerlessGraphReadBudget,
        request_cache: *PublicGraphRequestCache,
        multiple: bool,
    ) !db_types.GraphSearchResult {
        const start_keys = try public_graph_query.resolveGraphSelectorAlloc(self.alloc, source_table, named_query.query.start_nodes, available_sets);
        defer freeOwnedKeySlice(self.alloc, start_keys);
        const target_selector = named_query.query.target_nodes orelse return error.UnsupportedQueryRequest;
        const target_keys = try public_graph_query.resolveGraphSelectorAlloc(self.alloc, source_table, target_selector, available_sets);
        defer freeOwnedKeySlice(self.alloc, target_keys);

        const cached = try request_cache.graphSegment(named_query.query.index_name);
        const edge_reader = ServerlessPathEdgeReader{ .cached = cached, .budget = request_graph_read_budget };
        var filter_ctx = PatternDocumentFilterContext{
            .alloc = self.alloc,
            .documents = request_cache,
            .cache = &request_cache.filter_cache,
            .source_table = source_table,
        };
        var admission_ctx = ServerlessGraphAdmissionContext{
            .filter_ctx = &filter_ctx,
            .filter = named_query.query.params.node_filter,
        };
        const admission: ?graph_node_admission.NodeAdmission = if (graph_query_mod.nodeFilterActive(named_query.query.params.node_filter)) .{
            .ctx = @ptrCast(&admission_ctx),
            .filter_many = serverlessGraphNodeAdmission,
        } else null;
        const opts = graph_paths.PathFindOptions{
            .weight_mode = named_query.query.params.weight_mode,
            .edge_types = named_query.query.params.edge_types,
            .direction = named_query.query.params.direction,
            .max_depth = named_query.query.params.max_depth,
            .edge_filter = named_query.query.params.edge_filter,
            .min_weight = named_query.query.params.min_weight,
            .max_weight = named_query.query.params.max_weight,
            .node_admission = admission,
            .work_budget = request_work_budget,
        };

        var paths = std.ArrayListUnmanaged(db_types.GraphPath).empty;
        errdefer {
            for (paths.items) |path| graph_paths.freePath(self.alloc, path);
            paths.deinit(self.alloc);
        }

        for (start_keys) |start_key| {
            for (target_keys) |target_key| {
                if (multiple) {
                    const found = try graph_paths.findKShortestPathsWithEdgeReader(
                        self.alloc,
                        edge_reader,
                        start_key,
                        target_key,
                        named_query.query.k,
                        opts,
                    );
                    var found_owned = true;
                    defer if (found_owned) graph_paths.freePaths(self.alloc, found);
                    try paths.ensureUnusedCapacity(self.alloc, found.len);
                    paths.appendSliceAssumeCapacity(found);
                    if (found.len > 0) self.alloc.free(found);
                    found_owned = false;
                } else if (try graph_paths.findShortestPathWithEdgeReader(self.alloc, edge_reader, start_key, target_key, opts)) |path| {
                    try paths.append(self.alloc, path);
                }
            }
        }

        const total_hits: u32 = @intCast(paths.items.len);
        const owned_paths = try paths.toOwnedSlice(self.alloc);
        errdefer {
            for (owned_paths) |path| graph_paths.freePath(self.alloc, path);
            if (owned_paths.len > 0) self.alloc.free(owned_paths);
        }
        const nodes = try self.alloc.alloc(graph_query_mod.GraphResultNode, owned_paths.len);
        var initialized_nodes: usize = 0;
        errdefer {
            for (nodes[0..initialized_nodes]) |*node| node.deinit(self.alloc);
            if (nodes.len > 0) self.alloc.free(nodes);
        }
        for (owned_paths, 0..) |*path, i| {
            nodes[i] = try graph_query_mod.pathToResultNode(self.alloc, path);
            initialized_nodes += 1;
        }
        // Result identities exist independently of document hydration. This
        // keeps `$graph_results.<name>` composition stable when callers toggle
        // include_documents and mirrors the distributed path executor.
        const hits = try self.buildGraphNodeDocumentHitsAlloc(source_table, named_query.query, nodes, request_cache);
        errdefer {
            for (hits) |*hit| hit.deinit(self.alloc);
            if (hits.len > 0) self.alloc.free(hits);
        }
        return .{
            .name = try self.alloc.dupe(u8, named_query.name),
            .nodes = nodes,
            .paths = owned_paths,
            .hits = hits,
            .total_hits = total_hits,
        };
    }

    fn executePublicPatternQueryAlloc(
        self: *HttpHandler,
        source_table: []const u8,
        named_query: db_types.NamedGraphQuery,
        available_sets: []const GraphResultSet,
        request_work_budget: *graph_pattern_mod.WorkBudget,
        request_distinct_budget: *graph_pattern_mod.DistinctBudget,
        request_graph_read_budget: *ServerlessGraphReadBudget,
        request_cache: *PublicGraphRequestCache,
    ) !db_types.GraphSearchResult {
        const conjunctive_pattern = named_query.query.match_pattern;
        if (conjunctive_pattern) |pattern| {
            // This snapshot can evaluate stored-document predicates only for
            // the queried table. Reject the unsupported query shape up front
            // so its outcome never depends on whether an external candidate
            // happens to be present in the current graph.
            if (conjunctivePatternHasExternalDocumentFilter(source_table, pattern))
                return error.GraphExternalAliasDocumentFilterUnsupported;
        }
        const target_keys = if (named_query.query.target_nodes) |selector|
            try public_graph_query.resolveGraphSelectorAlloc(self.alloc, source_table, selector, available_sets)
        else
            try self.alloc.alloc([]u8, 0);
        defer freeOwnedKeySlice(self.alloc, target_keys);
        const target_key_refs = try castOwnedKeysToConst(self.alloc, target_keys);
        defer self.alloc.free(target_key_refs);
        const target_nodes = try self.alloc.alloc(graph_node_identity.Ref, target_key_refs.len);
        defer self.alloc.free(target_nodes);
        for (target_key_refs, 0..) |key, i| target_nodes[i] = .{ .table = null, .key = key };

        // Anchor enumeration needs the document relation. Point predicates and
        // returned bodies use the facts index without enumerating other IDs.
        const need_docs = conjunctive_pattern != null or named_query.query.include_documents or patternRequiresDocumentFilter(named_query.query.pattern);
        const enumerate_docs = conjunctive_pattern != null or (need_docs and request_cache.session.findArtifactIndex(.document_facts) == null);
        const docs: []const PublicDocumentRef = if (enumerate_docs) try request_cache.documents() else &.{};

        var filter_ctx = PatternDocumentFilterContext{
            .alloc = self.alloc,
            .documents = request_cache,
            .cache = &request_cache.filter_cache,
            .source_table = source_table,
        };

        const start_keys = if (conjunctive_pattern == null)
            try public_graph_query.resolveGraphSelectorAlloc(self.alloc, source_table, named_query.query.start_nodes, available_sets)
        else
            try self.alloc.alloc([]u8, 0);
        defer freeOwnedKeySlice(self.alloc, start_keys);
        const start_key_refs = try castOwnedKeysToConst(self.alloc, start_keys);
        defer self.alloc.free(start_key_refs);

        const cached = try request_cache.graphSegment(named_query.query.index_name);
        const edge_reader = ServerlessPatternEdgeReader{
            .cached = cached,
            .budget = request_graph_read_budget,
            .source_table = source_table,
        };
        const match_opts = graph_pattern_mod.MatchOptions{
            .max_results = if (named_query.query.return_limit > 0)
                std.math.add(u32, named_query.query.return_limit, 1) catch named_query.query.return_limit
            else
                named_query.query.params.max_results,
            .return_aliases = named_query.query.return_aliases,
            .target_nodes = target_nodes,
            .target_required = named_query.query.target_nodes != null,
            .include_paths = named_query.query.params.include_paths,
            .evaluator = if (need_docs) .{
                .ctx = @ptrCast(&filter_ctx),
                .func = publishedPatternNodeFilterEvaluator,
                .batch_func = publishedPatternNodeFilterBatchEvaluator,
            } else null,
            .work_budget = request_work_budget,
            .distinct_budget = request_distinct_budget,
            .start_validation = if (conjunctive_pattern != null) .prevalidated else .required,
            .anchors_precharged = conjunctive_pattern != null,
        };

        if (conjunctive_pattern) |pattern| {
            if (named_query.query.aggregates.len > 0) {
                const requested_specs = try self.alloc.alloc(graph_pattern_mod.CountAggregateSpec, named_query.query.aggregates.len);
                defer self.alloc.free(requested_specs);
                for (named_query.query.aggregates, 0..) |aggregate, i| requested_specs[i] = .{
                    .alias = if (std.mem.eql(u8, aggregate.of, "*")) null else aggregate.of,
                    .distinct = aggregate.distinct,
                };
                var aggregate_plan = try graph_pattern_mod.CountAggregatePlan.init(self.alloc, requested_specs);
                defer aggregate_plan.deinit(self.alloc);
                var stream = try graph_pattern_mod.ConjunctiveCountAggregateStream.init(
                    self.alloc,
                    aggregate_plan.unique_specs,
                    request_distinct_budget,
                );
                defer stream.deinit(self.alloc);
                var cursor: usize = 0;
                var anchor_buffer: [public_graph_anchor_page_size][]const u8 = undefined;
                while (cursor < docs.len) {
                    const page = try nextConjunctiveAnchorPage(
                        docs,
                        &cursor,
                        &anchor_buffer,
                        pattern,
                        &filter_ctx,
                        request_work_budget,
                    );
                    if (page.len == 0) continue;
                    try request_cache.session.checkCancellation();
                    try stream.consumePageWithEdgeReader(self.alloc, edge_reader, page, pattern, match_opts);
                }
                const computed = try stream.finishAlloc(self.alloc);
                defer {
                    for (computed) |*aggregate| aggregate.deinit(self.alloc);
                    if (computed.len > 0) self.alloc.free(computed);
                }
                const aggregates = try self.alloc.alloc(db_types.GraphAggregateResult, named_query.query.aggregates.len);
                var initialized: usize = 0;
                errdefer {
                    for (aggregates[0..initialized]) |*aggregate| aggregate.deinit(self.alloc);
                    if (aggregates.len > 0) self.alloc.free(aggregates);
                }
                const distinct_value_owners = try self.alloc.alloc(?usize, computed.len);
                defer if (distinct_value_owners.len > 0) self.alloc.free(distinct_value_owners);
                @memset(distinct_value_owners, null);
                for (named_query.query.aggregates, 0..) |aggregate, i| {
                    const computed_index = aggregate_plan.output_indexes[i];
                    const value = &computed[computed_index];
                    const name = try self.alloc.dupe(u8, aggregate.name);
                    errdefer self.alloc.free(name);
                    if (distinct_value_owners[computed_index]) |owner| {
                        aggregates[i] = .{
                            .name = name,
                            .value = value.value,
                            .distinct_values = aggregates[owner].distinct_values,
                            .distinct_values_owned = false,
                        };
                    } else {
                        distinct_value_owners[computed_index] = i;
                        aggregates[i] = .{
                            .name = name,
                            .value = value.value,
                            .distinct_values = value.distinct_values,
                        };
                        value.distinct_values = &.{};
                    }
                    initialized += 1;
                }
                return .{
                    .name = try self.alloc.dupe(u8, named_query.name),
                    .aggregates = aggregates,
                    .hits = &.{},
                    .total_hits = 0,
                };
            }
        }

        const raw_matches = if (conjunctive_pattern) |pattern| blk: {
            var collected = std.ArrayListUnmanaged(graph_pattern_mod.PatternMatch).empty;
            errdefer {
                for (collected.items) |*match| match.deinit(self.alloc);
                collected.deinit(self.alloc);
            }
            var cursor: usize = 0;
            var anchor_buffer: [public_graph_anchor_page_size][]const u8 = undefined;
            while (cursor < docs.len and (match_opts.max_results == 0 or collected.items.len < match_opts.max_results)) {
                const page = try nextConjunctiveAnchorPage(
                    docs,
                    &cursor,
                    &anchor_buffer,
                    pattern,
                    &filter_ctx,
                    request_work_budget,
                );
                if (page.len == 0) continue;
                try request_cache.session.checkCancellation();
                var page_opts = match_opts;
                if (match_opts.max_results > 0) {
                    page_opts.max_results = match_opts.max_results - @as(u32, @intCast(collected.items.len));
                }
                const page_matches = try graph_pattern_mod.matchConjunctivePatternWithEdgeReader(
                    self.alloc,
                    edge_reader,
                    page,
                    pattern,
                    page_opts,
                );
                var page_owned = true;
                defer if (page_owned) graph_pattern_mod.freeMatches(self.alloc, page_matches);
                try collected.ensureUnusedCapacity(self.alloc, page_matches.len);
                collected.appendSliceAssumeCapacity(page_matches);
                if (page_matches.len > 0) self.alloc.free(page_matches);
                page_owned = false;
            }
            break :blk try collected.toOwnedSlice(self.alloc);
        } else try graph_pattern_mod.matchPatternWithEdgeReader(
            self.alloc,
            edge_reader,
            start_key_refs,
            named_query.query.pattern,
            match_opts,
        );
        defer graph_pattern_mod.freeMatches(self.alloc, raw_matches);

        const result_len = if (named_query.query.return_limit > 0)
            @min(raw_matches.len, named_query.query.return_limit)
        else
            raw_matches.len;
        const matches = try self.convertPatternMatchesToGraphMatchesAlloc(raw_matches[0..result_len]);
        errdefer {
            for (matches) |*match| match.deinit(self.alloc);
            if (matches.len > 0) self.alloc.free(matches);
        }

        const nodes = if (graphMetricDependenciesNeeded(named_query.query))
            try collectUniquePublicPatternNodesAlloc(self.alloc, matches)
        else
            try self.alloc.alloc(graph_query_mod.GraphResultNode, 0);
        errdefer {
            for (nodes) |*node| node.deinit(self.alloc);
            if (nodes.len > 0) self.alloc.free(nodes);
        }

        const hits = try self.buildPatternDocumentHitsAlloc(source_table, named_query.query, matches, request_cache);
        errdefer {
            for (hits) |*hit| hit.deinit(self.alloc);
            if (hits.len > 0) self.alloc.free(hits);
        }

        return .{
            .name = try self.alloc.dupe(u8, named_query.name),
            .nodes = nodes,
            .paths = &.{},
            .matches = matches,
            .hits = hits,
            .total_hits = @intCast(raw_matches.len),
            .truncated = named_query.query.return_limit > 0 and raw_matches.len > named_query.query.return_limit,
        };
    }

    fn convertPatternMatchesToGraphMatchesAlloc(
        self: *HttpHandler,
        raw_matches: []const graph_pattern_mod.PatternMatch,
    ) ![]db_types.GraphPatternMatch {
        const matches = try self.alloc.alloc(db_types.GraphPatternMatch, raw_matches.len);
        var initialized: usize = 0;
        errdefer {
            for (matches[0..initialized]) |*match| match.deinit(self.alloc);
            if (matches.len > 0) self.alloc.free(matches);
        }

        for (raw_matches, 0..) |raw_match, i| {
            const bindings = try self.alloc.alloc(db_types.GraphPatternBinding, raw_match.bindings.len);
            var initialized_bindings: usize = 0;
            errdefer {
                for (bindings[0..initialized_bindings]) |*binding| binding.deinit(self.alloc);
                if (bindings.len > 0) self.alloc.free(bindings);
            }
            for (raw_match.bindings, 0..) |binding, binding_index| {
                bindings[binding_index] = .{
                    .alias = try self.alloc.dupe(u8, binding.alias),
                    .node = .{
                        .key = try self.alloc.dupe(u8, binding.key),
                        .table = if (binding.table) |table| try self.alloc.dupe(u8, table) else null,
                        .depth = binding.depth,
                        .distance = @floatFromInt(binding.depth),
                        .path = null,
                        .path_edges = null,
                    },
                };
                initialized_bindings += 1;
            }

            const path = try self.alloc.alloc(graph_query_mod.PathEdgeInfo, raw_match.path.len);
            var initialized_path: usize = 0;
            errdefer {
                for (path[0..initialized_path]) |edge| {
                    self.alloc.free(edge.source);
                    self.alloc.free(edge.target);
                    self.alloc.free(edge.edge_type);
                }
                if (path.len > 0) self.alloc.free(path);
            }
            for (raw_match.path, 0..) |edge, edge_index| {
                path[edge_index] = .{
                    .source = try self.alloc.dupe(u8, edge.source),
                    .target = try self.alloc.dupe(u8, edge.target),
                    .edge_type = try self.alloc.dupe(u8, edge.edge_type),
                    .weight = edge.weight,
                };
                initialized_path += 1;
            }

            const null_aliases = try self.alloc.alloc([]u8, raw_match.null_aliases.len);
            var initialized_null_aliases: usize = 0;
            errdefer {
                for (null_aliases[0..initialized_null_aliases]) |alias| self.alloc.free(alias);
                if (null_aliases.len > 0) self.alloc.free(null_aliases);
            }
            for (raw_match.null_aliases, 0..) |alias, alias_index| {
                null_aliases[alias_index] = try self.alloc.dupe(u8, alias);
                initialized_null_aliases += 1;
            }

            matches[i] = .{
                .bindings = bindings,
                .path = path,
                .null_aliases = null_aliases,
            };
            initialized += 1;
        }

        return matches;
    }

    fn buildPatternDocumentHitsAlloc(
        self: *HttpHandler,
        source_table: []const u8,
        query: graph_query_mod.GraphQuery,
        matches: []const db_types.GraphPatternMatch,
        request_cache: *PublicGraphRequestCache,
    ) ![]db_types.SearchHit {
        var hits = std.ArrayListUnmanaged(db_types.SearchHit).empty;
        errdefer {
            for (hits.items) |*hit| hit.deinit(self.alloc);
            hits.deinit(self.alloc);
        }

        const projected_fields = if (query.include_documents and !query.include_all_fields)
            try dupFieldsAlloc(self.alloc, query.fields)
        else
            null;
        defer freeFields(self.alloc, projected_fields);

        var seen = std.StringHashMapUnmanaged(void).empty;
        defer {
            var it = seen.keyIterator();
            while (it.next()) |key| self.alloc.free(key.*);
            seen.deinit(self.alloc);
        }

        for (matches) |match| {
            for (match.bindings) |binding| {
                // This request cache owns one source-table snapshot. Fail
                // closed when document hydration would require a different
                // snapshot rather than returning a partial response.
                if (binding.node.table) |table| {
                    if (!std.mem.eql(u8, table, source_table)) {
                        if (query.include_documents) return error.UnsupportedQueryRequest;
                        continue;
                    }
                    // A same-table qualifier is part of the canonical graph
                    // identity, but it still belongs to this exact published
                    // snapshot and is safe to hydrate.
                }
                if (seen.contains(binding.node.key)) continue;
                try seen.put(self.alloc, try self.alloc.dupe(u8, binding.node.key), {});
                const body = if (query.include_documents)
                    if (try request_cache.documentBody(binding.node.key)) |stored|
                        if (query.include_all_fields)
                            try self.alloc.dupe(u8, stored)
                        else
                            try projectBodyFieldsAlloc(self.alloc, stored, projected_fields.?)
                    else
                        null
                else
                    null;
                try hits.append(self.alloc, .{
                    .id = try self.alloc.dupe(u8, binding.node.key),
                    .score = @floatCast(binding.node.distance),
                    .stored_data = body,
                });
            }
        }

        return try hits.toOwnedSlice(self.alloc);
    }

    fn buildGraphNodeDocumentHitsAlloc(
        self: *HttpHandler,
        source_table: []const u8,
        query: graph_query_mod.GraphQuery,
        nodes: []const graph_query_mod.GraphResultNode,
        request_cache: *PublicGraphRequestCache,
    ) ![]db_types.SearchHit {
        if (!query.include_documents) return try self.alloc.alloc(db_types.SearchHit, 0);
        var hits = std.ArrayListUnmanaged(db_types.SearchHit).empty;
        errdefer {
            for (hits.items) |*hit| hit.deinit(self.alloc);
            hits.deinit(self.alloc);
        }
        const projected_fields = if (!query.include_all_fields)
            try dupFieldsAlloc(self.alloc, query.fields)
        else
            null;
        defer freeFields(self.alloc, projected_fields);
        var seen = graph_node_identity.BorrowedMap(void){};
        defer seen.deinit(self.alloc);
        for (nodes) |node| {
            const ref = graph_node_identity.Ref{ .table = node.table, .key = node.key };
            if (seen.contains(ref)) continue;
            try seen.ensureTotalCapacity(self.alloc, hits.items.len + 1);
            seen.putAssumeCapacityNoClobber(ref, {});
            // This request cache owns one source-table snapshot. Same-table
            // qualifiers are safe; external qualified nodes cannot be
            // hydrated from this snapshot.
            if (node.table) |table| {
                if (!std.mem.eql(u8, table, source_table)) return error.UnsupportedQueryRequest;
            }
            const stored_data = if (try request_cache.documentBody(node.key)) |body|
                if (query.include_all_fields)
                    try self.alloc.dupe(u8, body)
                else
                    try projectBodyFieldsAlloc(self.alloc, body, projected_fields.?)
            else
                null;
            errdefer if (stored_data) |body| self.alloc.free(body);
            try hits.append(self.alloc, .{
                .id = try self.alloc.dupe(u8, node.key),
                .score = @floatCast(node.distance),
                .stored_data = stored_data,
            });
        }
        return try hits.toOwnedSlice(self.alloc);
    }

    fn queryGraphNeighborsResponse(self: *HttpHandler, session: *query_mod.QuerySession, namespace: []const u8, req: query_mod.GraphNeighborsRequest) !HttpResponse {
        return self.graphNeighborsResponseImpl(session, namespace, null, req);
    }

    fn tableQueryGraphNeighborsResponse(self: *HttpHandler, session: *query_mod.QuerySession, table_name: []const u8, namespace: []const u8, req: query_mod.GraphNeighborsRequest) !HttpResponse {
        return self.graphNeighborsResponseImpl(session, namespace, table_name, req);
    }

    fn graphNeighborsResponseImpl(self: *HttpHandler, session: *query_mod.QuerySession, namespace: []const u8, table_name: ?[]const u8, req: query_mod.GraphNeighborsRequest) !HttpResponse {
        // Serving a pinned graph only needs the WAL tip for freshness. Never
        // load pending documents or run publication planning on the read path.
        const status = .{ .latest_wal_lsn = self.api.wal.latestLsn(namespace) catch return try textResponse(self.alloc, 500, "query failed") };
        const neighbors = query_mod.graphNeighborsAlloc(self.alloc, session, req) catch |err| switch (err) {
            error.GraphSegmentNotFound => return try textResponse(self.alloc, 404, "graph segment not found"),
            error.GraphNeighborQueryBudgetExceeded => return try textResponse(self.alloc, 422, "graph neighbor query exceeds configured limits"),
            error.DeadlineExceeded => return try textResponse(self.alloc, 504, "graph snapshot deadline exceeded; retry the query"),
            error.Canceled => return error.Canceled,
            else => return try textResponse(self.alloc, 500, "query failed"),
        };
        defer query_mod.freeGraphNeighbors(self.alloc, neighbors);

        const out_neighbors = try self.alloc.alloc(query_types.GraphNeighbor, neighbors.len);
        var initialized_neighbors: usize = 0;
        errdefer {
            for (out_neighbors[0..initialized_neighbors]) |neighbor| freeGraphNeighbor(self.alloc, neighbor);
            self.alloc.free(out_neighbors);
        }
        for (neighbors, 0..) |neighbor, idx| {
            out_neighbors[idx] = try dupGraphNeighborAlloc(self.alloc, neighbor);
            initialized_neighbors += 1;
        }
        defer freeGraphNeighbors(self.alloc, out_neighbors);

        if (table_name) |tn| {
            return try jsonResponse(self.alloc, 200, query_types.TableGraphNeighborsResult{
                .table_name = tn,
                .version = session.version(),
                .published_wal_end_lsn = session.manifest.wal_end_lsn,
                .latest_wal_lsn = status.latest_wal_lsn,
                .freshness_lag_records = status.latest_wal_lsn -| session.manifest.wal_end_lsn,
                .node_id = req.doc_id,
                .direction = req.direction,
                .edge_type = firstEdgeType(req.edge_types),
                .limit = req.limit,
                .neighbor_count = out_neighbors.len,
                .neighbors = out_neighbors,
            });
        }
        return try jsonResponse(self.alloc, 200, query_types.GraphNeighborsResult{
            .namespace = session.namespace(),
            .version = session.version(),
            .published_wal_end_lsn = session.manifest.wal_end_lsn,
            .latest_wal_lsn = status.latest_wal_lsn,
            .freshness_lag_records = status.latest_wal_lsn -| session.manifest.wal_end_lsn,
            .node_id = req.doc_id,
            .direction = req.direction,
            .edge_type = firstEdgeType(req.edge_types),
            .limit = req.limit,
            .neighbor_count = out_neighbors.len,
            .neighbors = out_neighbors,
        });
    }

    fn handleQueryGraphTraverse(self: *HttpHandler, namespace: []const u8, body: []const u8, cancellation: CancellationToken) !HttpResponse {
        var req = query_mod.parseGraphTraversePlanAlloc(self.alloc, body) catch {
            return try textResponse(self.alloc, 400, "invalid graph traverse request");
        };
        defer req.deinit(self.alloc);

        var session = self.query.openHeadSessionWithCancellation(namespace, cancellation) catch |err| switch (err) {
            error.FileNotFound => return try textResponse(self.alloc, 404, "not found"),
            else => return try textResponse(self.alloc, 500, "query failed"),
        };
        defer session.deinit();
        session.setCancellation(cancellation);
        return try self.queryGraphTraverseResponse(&session, namespace, req);
    }

    fn handleQueryVersionGraphTraverse(self: *HttpHandler, namespace: []const u8, version: u64, body: []const u8, cancellation: CancellationToken) !HttpResponse {
        var req = query_mod.parseGraphTraversePlanAlloc(self.alloc, body) catch {
            return try textResponse(self.alloc, 400, "invalid graph traverse request");
        };
        defer req.deinit(self.alloc);

        var session = self.query.openVersionSessionWithCancellation(namespace, version, cancellation) catch |err| switch (err) {
            error.FileNotFound => return try textResponse(self.alloc, 404, "not found"),
            else => return try textResponse(self.alloc, 500, "query failed"),
        };
        defer session.deinit();
        session.setCancellation(cancellation);
        return try self.queryGraphTraverseResponse(&session, namespace, req);
    }

    fn handleQueryGraphShortestPath(self: *HttpHandler, namespace: []const u8, body: []const u8, cancellation: CancellationToken) !HttpResponse {
        var req = query_mod.parseGraphShortestPathPlanAlloc(self.alloc, body) catch {
            return try textResponse(self.alloc, 400, "invalid graph shortest path request");
        };
        defer req.deinit(self.alloc);

        var session = self.query.openHeadSessionWithCancellation(namespace, cancellation) catch |err| switch (err) {
            error.FileNotFound => return try textResponse(self.alloc, 404, "not found"),
            else => return try textResponse(self.alloc, 500, "query failed"),
        };
        defer session.deinit();
        session.setCancellation(cancellation);
        return try self.queryGraphShortestPathResponse(&session, namespace, req);
    }

    fn handleQueryVersionGraphShortestPath(self: *HttpHandler, namespace: []const u8, version: u64, body: []const u8, cancellation: CancellationToken) !HttpResponse {
        var req = query_mod.parseGraphShortestPathPlanAlloc(self.alloc, body) catch {
            return try textResponse(self.alloc, 400, "invalid graph shortest path request");
        };
        defer req.deinit(self.alloc);

        var session = self.query.openVersionSessionWithCancellation(namespace, version, cancellation) catch |err| switch (err) {
            error.FileNotFound => return try textResponse(self.alloc, 404, "not found"),
            else => return try textResponse(self.alloc, 500, "query failed"),
        };
        defer session.deinit();
        session.setCancellation(cancellation);
        return try self.queryGraphShortestPathResponse(&session, namespace, req);
    }

    fn queryGraphTraverseResponse(self: *HttpHandler, session: *query_mod.QuerySession, namespace: []const u8, req: query_mod.GraphTraverseRequest) !HttpResponse {
        return self.graphTraverseResponseImpl(session, namespace, null, req);
    }

    fn tableQueryGraphTraverseResponse(self: *HttpHandler, session: *query_mod.QuerySession, table_name: []const u8, namespace: []const u8, req: query_mod.GraphTraverseRequest) !HttpResponse {
        return self.graphTraverseResponseImpl(session, namespace, table_name, req);
    }

    fn graphTraverseResponseImpl(self: *HttpHandler, session: *query_mod.QuerySession, namespace: []const u8, table_name: ?[]const u8, req: query_mod.GraphTraverseRequest) !HttpResponse {
        const status = .{ .latest_wal_lsn = self.api.wal.latestLsn(namespace) catch return try textResponse(self.alloc, 500, "query failed") };
        const nodes = query_mod.graphTraverseAlloc(self.alloc, session, req) catch |err| switch (err) {
            error.GraphSegmentNotFound => return try textResponse(self.alloc, 404, "graph segment not found"),
            error.GraphTraversalQueryBudgetExceeded => return try textResponse(self.alloc, 422, "graph traversal query exceeds configured limits"),
            error.DeadlineExceeded => return try textResponse(self.alloc, 504, "graph snapshot deadline exceeded; retry the query"),
            error.Canceled => return error.Canceled,
            else => return try textResponse(self.alloc, 500, "query failed"),
        };
        defer query_mod.freeGraphTraversalNodes(self.alloc, nodes);

        const out_nodes = try self.alloc.alloc(query_types.GraphTraversalNode, nodes.len);
        var initialized_nodes: usize = 0;
        errdefer {
            for (out_nodes[0..initialized_nodes]) |node| freeGraphTraversalNode(self.alloc, node);
            self.alloc.free(out_nodes);
        }
        for (nodes, 0..) |node, idx| {
            out_nodes[idx] = try dupGraphTraversalNodeAlloc(self.alloc, node);
            initialized_nodes += 1;
        }
        defer freeGraphTraversalNodes(self.alloc, out_nodes);

        if (table_name) |tn| {
            return try jsonResponse(self.alloc, 200, query_types.TableGraphTraverseResult{
                .table_name = tn,
                .version = session.version(),
                .published_wal_end_lsn = session.manifest.wal_end_lsn,
                .latest_wal_lsn = status.latest_wal_lsn,
                .freshness_lag_records = status.latest_wal_lsn -| session.manifest.wal_end_lsn,
                .start_node_id = req.start_doc_id,
                .direction = req.direction,
                .edge_type = firstEdgeType(req.edge_types),
                .max_depth = req.max_depth,
                .limit = req.limit,
                .node_count = out_nodes.len,
                .nodes = out_nodes,
            });
        }
        return try jsonResponse(self.alloc, 200, query_types.GraphTraverseResult{
            .namespace = session.namespace(),
            .version = session.version(),
            .published_wal_end_lsn = session.manifest.wal_end_lsn,
            .latest_wal_lsn = status.latest_wal_lsn,
            .freshness_lag_records = status.latest_wal_lsn -| session.manifest.wal_end_lsn,
            .start_node_id = req.start_doc_id,
            .direction = req.direction,
            .edge_type = firstEdgeType(req.edge_types),
            .max_depth = req.max_depth,
            .limit = req.limit,
            .node_count = out_nodes.len,
            .nodes = out_nodes,
        });
    }

    fn queryGraphShortestPathResponse(self: *HttpHandler, session: *query_mod.QuerySession, namespace: []const u8, req: query_mod.GraphShortestPathRequest) !HttpResponse {
        return self.graphShortestPathResponseImpl(session, namespace, null, req);
    }

    fn tableQueryGraphShortestPathResponse(self: *HttpHandler, session: *query_mod.QuerySession, table_name: []const u8, namespace: []const u8, req: query_mod.GraphShortestPathRequest) !HttpResponse {
        return self.graphShortestPathResponseImpl(session, namespace, table_name, req);
    }

    fn graphShortestPathResponseImpl(self: *HttpHandler, session: *query_mod.QuerySession, namespace: []const u8, table_name: ?[]const u8, req: query_mod.GraphShortestPathRequest) !HttpResponse {
        const status = .{ .latest_wal_lsn = self.api.wal.latestLsn(namespace) catch return try textResponse(self.alloc, 500, "query failed") };
        const maybe_path = query_mod.graphShortestPathAlloc(self.alloc, session, req) catch |err| switch (err) {
            error.GraphSegmentNotFound => return try textResponse(self.alloc, 404, "graph segment not found"),
            error.GraphTraversalQueryBudgetExceeded => return try textResponse(self.alloc, 422, "graph shortest-path query exceeds configured limits"),
            error.DeadlineExceeded => return try textResponse(self.alloc, 504, "graph snapshot deadline exceeded; retry the query"),
            error.Canceled => return error.Canceled,
            else => return try textResponse(self.alloc, 500, "query failed"),
        };

        if (maybe_path) |owned_path| {
            var path = owned_path;
            defer query_mod.freeGraphShortestPath(self.alloc, &path);

            const out_node_path = try dupGraphPathAlloc(self.alloc, path.path);
            defer freeGraphPath(self.alloc, out_node_path);
            const out_edge_path = try dupGraphEdgePathAlloc(self.alloc, path.edge_path);
            defer freeGraphEdgePath(self.alloc, out_edge_path);

            if (table_name) |tn| {
                return try jsonResponse(self.alloc, 200, query_types.TableGraphShortestPathResult{
                    .table_name = tn,
                    .version = session.version(),
                    .published_wal_end_lsn = session.manifest.wal_end_lsn,
                    .latest_wal_lsn = status.latest_wal_lsn,
                    .freshness_lag_records = status.latest_wal_lsn -| session.manifest.wal_end_lsn,
                    .start_node_id = req.start_doc_id,
                    .end_node_id = req.end_doc_id,
                    .direction = req.direction,
                    .edge_type = firstEdgeType(req.edge_types),
                    .max_depth = req.max_depth,
                    .found = true,
                    .depth = path.depth,
                    .node_path = out_node_path,
                    .edge_path = out_edge_path,
                });
            }
            return try jsonResponse(self.alloc, 200, query_types.GraphShortestPathResult{
                .namespace = session.namespace(),
                .version = session.version(),
                .published_wal_end_lsn = session.manifest.wal_end_lsn,
                .latest_wal_lsn = status.latest_wal_lsn,
                .freshness_lag_records = status.latest_wal_lsn -| session.manifest.wal_end_lsn,
                .start_node_id = req.start_doc_id,
                .end_node_id = req.end_doc_id,
                .direction = req.direction,
                .edge_type = firstEdgeType(req.edge_types),
                .max_depth = req.max_depth,
                .found = true,
                .depth = path.depth,
                .node_path = out_node_path,
                .edge_path = out_edge_path,
            });
        }

        if (table_name) |tn| {
            return try jsonResponse(self.alloc, 200, query_types.TableGraphShortestPathResult{
                .table_name = tn,
                .version = session.version(),
                .published_wal_end_lsn = session.manifest.wal_end_lsn,
                .latest_wal_lsn = status.latest_wal_lsn,
                .freshness_lag_records = status.latest_wal_lsn -| session.manifest.wal_end_lsn,
                .start_node_id = req.start_doc_id,
                .end_node_id = req.end_doc_id,
                .direction = req.direction,
                .edge_type = firstEdgeType(req.edge_types),
                .max_depth = req.max_depth,
                .found = false,
            });
        }
        return try jsonResponse(self.alloc, 200, query_types.GraphShortestPathResult{
            .namespace = session.namespace(),
            .version = session.version(),
            .published_wal_end_lsn = session.manifest.wal_end_lsn,
            .latest_wal_lsn = status.latest_wal_lsn,
            .freshness_lag_records = status.latest_wal_lsn -| session.manifest.wal_end_lsn,
            .start_node_id = req.start_doc_id,
            .end_node_id = req.end_doc_id,
            .direction = req.direction,
            .edge_type = firstEdgeType(req.edge_types),
            .max_depth = req.max_depth,
            .found = false,
        });
    }

    fn handleQueryHead(self: *HttpHandler, namespace: []const u8, cancellation: CancellationToken) !HttpResponse {
        var session = self.query.openHeadSessionWithCancellation(namespace, cancellation) catch |err| switch (err) {
            error.FileNotFound => return try textResponse(self.alloc, 404, "not found"),
            else => return try textResponse(self.alloc, 500, "query failed"),
        };
        defer session.deinit();
        session.setCancellation(cancellation);
        return try self.querySessionResponse(&session, .published, &.{});
    }

    fn handleQueryLatest(self: *HttpHandler, namespace: []const u8, cancellation: CancellationToken) !HttpResponse {
        var session = self.query.openHeadSessionWithCancellation(namespace, cancellation) catch |err| switch (err) {
            error.FileNotFound => return try textResponse(self.alloc, 404, "not found"),
            else => return try textResponse(self.alloc, 500, "query failed"),
        };
        defer session.deinit();
        session.setCancellation(cancellation);

        const records = self.api.wal.readFromAlloc(namespace, session.manifest.wal_end_lsn + 1) catch return try textResponse(self.alloc, 500, "query failed");
        defer wal_mod.freeRecords(self.alloc, records);

        const tail = try allocTailMutations(self.alloc, records);
        defer freeQueryMutations(self.alloc, tail);
        return try self.querySessionResponse(&session, .latest, tail);
    }

    fn handleQueryVersion(self: *HttpHandler, namespace: []const u8, version: u64, cancellation: CancellationToken) !HttpResponse {
        var session = self.query.openVersionSessionWithCancellation(namespace, version, cancellation) catch |err| switch (err) {
            error.FileNotFound => return try textResponse(self.alloc, 404, "not found"),
            else => return try textResponse(self.alloc, 500, "query failed"),
        };
        defer session.deinit();
        session.setCancellation(cancellation);
        return try self.querySessionResponse(&session, .published, &.{});
    }

    fn handleQueryHeadArtifact(self: *HttpHandler, namespace: []const u8, artifact_index: usize, cancellation: CancellationToken) !HttpResponse {
        var session = self.query.openHeadSessionWithCancellation(namespace, cancellation) catch |err| switch (err) {
            error.FileNotFound => return try textResponse(self.alloc, 404, "not found"),
            else => return try textResponse(self.alloc, 500, "query failed"),
        };
        defer session.deinit();
        session.setCancellation(cancellation);
        return try self.queryArtifactResponse(&session, artifact_index);
    }

    fn handleQueryVersionArtifact(self: *HttpHandler, namespace: []const u8, version: u64, artifact_index: usize, cancellation: CancellationToken) !HttpResponse {
        var session = self.query.openVersionSessionWithCancellation(namespace, version, cancellation) catch |err| switch (err) {
            error.FileNotFound => return try textResponse(self.alloc, 404, "not found"),
            else => return try textResponse(self.alloc, 500, "query failed"),
        };
        defer session.deinit();
        session.setCancellation(cancellation);
        return try self.queryArtifactResponse(&session, artifact_index);
    }

    fn querySessionResponse(self: *HttpHandler, session: *query_mod.QuerySession, view: query_types.QueryView, tail: []const query_types.QueryTailMutation) !HttpResponse {
        var status = self.catalog.buildStatus(session.namespace()) catch return try textResponse(self.alloc, 500, "query failed");
        defer status.deinit(self.alloc);
        const artifacts = try self.alloc.alloc(query_types.QueryArtifactSummary, session.artifactCount());
        defer self.alloc.free(artifacts);

        for (artifacts, 0..) |*artifact, idx| {
            const artifact_ref = session.artifactRef(idx) orelse return try textResponse(self.alloc, 500, "query failed");
            artifact.* = .{
                .index = idx,
                .kind = artifact_ref.kind,
                .artifact_id = artifact_ref.artifact_id,
                .byte_len = artifact_ref.byte_len,
                .checksum = artifact_ref.checksum,
                .search_sources = artifactSearchSources(artifact_ref.kind, session.manifest.stats.published_search_sources),
                .materialized_derived_outputs = artifactDerivedOutputs(artifact_ref.kind, session.manifest.stats.derived_outputs),
            };
        }

        const documents = try self.materializeDocumentsAlloc(session, tail);
        defer freeQueryDocuments(self.alloc, documents);

        return try jsonResponse(self.alloc, 200, query_types.QueryResult{
            .namespace = session.namespace(),
            .version = session.version(),
            .view = view,
            .materialized_search_sources = status.materialized_search_sources,
            .materialized_derived_outputs = status.materialized_derived_outputs,
            .published_wal_end_lsn = session.manifest.wal_end_lsn,
            .visible_wal_end_lsn = if (tail.len == 0) session.manifest.wal_end_lsn else tail[tail.len - 1].lsn,
            .latest_wal_lsn = status.latest_wal_lsn,
            .freshness_lag_records = status.latest_wal_lsn -| (if (tail.len == 0) session.manifest.wal_end_lsn else tail[tail.len - 1].lsn),
            .artifact_count = artifacts.len,
            .artifacts = artifacts,
            .document_count = documents.len,
            .documents = documents,
            .overlay_mutation_count = tail.len,
            .publication = queryPublicationStatus(status),
            .enrichment = queryEnrichmentStatus(status, session.manifest.stats.document_count),
        });
    }

    fn tableQuerySessionResponse(
        self: *HttpHandler,
        table_name: []const u8,
        session: *query_mod.QuerySession,
        view: query_types.QueryView,
        tail: []const query_types.QueryTailMutation,
    ) !HttpResponse {
        var result = try self.buildTableQuerySessionResultAlloc(table_name, session, view, tail);
        defer freeTableQueryResult(self.alloc, &result);
        return try jsonResponse(self.alloc, 200, result);
    }

    fn buildTableQuerySessionResultAlloc(
        self: *HttpHandler,
        table_name: []const u8,
        session: *query_mod.QuerySession,
        view: query_types.QueryView,
        tail: []const query_types.QueryTailMutation,
    ) !query_types.TableQueryResult {
        var status = self.catalog.buildStatus(session.namespace()) catch return error.InternalQueryFailure;
        defer status.deinit(self.alloc);
        var materialized_search_sources = try search_sources.clonePublishedSearchSourcesAlloc(self.alloc, status.materialized_search_sources);
        errdefer search_sources.deinitPublishedSearchSources(self.alloc, &materialized_search_sources);
        var materialized_derived_outputs = try search_sources.cloneMaterializedDerivedOutputsAlloc(self.alloc, status.materialized_derived_outputs);
        errdefer search_sources.deinitMaterializedDerivedOutputs(self.alloc, &materialized_derived_outputs);
        var publication = try cloneQueryPublicationStatusAlloc(self.alloc, status);
        errdefer deinitQueryPublicationStatus(self.alloc, &publication);
        const artifacts = try self.alloc.alloc(query_types.QueryArtifactSummary, session.artifactCount());
        errdefer self.alloc.free(artifacts);

        for (artifacts, 0..) |*artifact, idx| {
            const artifact_ref = session.artifactRef(idx) orelse return error.InternalQueryFailure;
            artifact.* = .{
                .index = idx,
                .kind = artifact_ref.kind,
                .artifact_id = artifact_ref.artifact_id,
                .byte_len = artifact_ref.byte_len,
                .checksum = artifact_ref.checksum,
                .search_sources = artifactSearchSources(artifact_ref.kind, session.manifest.stats.published_search_sources),
                .materialized_derived_outputs = artifactDerivedOutputs(artifact_ref.kind, session.manifest.stats.derived_outputs),
            };
        }

        const documents = try self.materializeDocumentsAlloc(session, tail);
        errdefer freeQueryDocuments(self.alloc, documents);

        return .{
            .table_name = table_name,
            .version = session.version(),
            .view = view,
            .materialized_search_sources = materialized_search_sources,
            .materialized_derived_outputs = materialized_derived_outputs,
            .published_wal_end_lsn = session.manifest.wal_end_lsn,
            .visible_wal_end_lsn = if (tail.len == 0) session.manifest.wal_end_lsn else tail[tail.len - 1].lsn,
            .latest_wal_lsn = status.latest_wal_lsn,
            .freshness_lag_records = status.latest_wal_lsn -| (if (tail.len == 0) session.manifest.wal_end_lsn else tail[tail.len - 1].lsn),
            .artifact_count = artifacts.len,
            .artifacts = artifacts,
            .document_count = documents.len,
            .documents = documents,
            .overlay_mutation_count = tail.len,
            .publication = publication,
            .enrichment = queryEnrichmentStatus(status, session.manifest.stats.document_count),
        };
    }

    fn encodeTableQuerySessionResponseJsonAlloc(
        self: *HttpHandler,
        table_name: []const u8,
        session: *query_mod.QuerySession,
        view: query_types.QueryView,
        tail: []const query_types.QueryTailMutation,
    ) ![]u8 {
        var result = try self.buildTableQuerySessionResultAlloc(table_name, session, view, tail);
        defer freeTableQueryResult(self.alloc, &result);
        const payload = try std.json.Stringify.valueAlloc(self.alloc, result, .{});
        return payload;
    }

    fn queryArtifactResponse(self: *HttpHandler, session: *query_mod.QuerySession, artifact_index: usize) !HttpResponse {
        const artifact_ref = session.artifactRef(artifact_index) orelse return try textResponse(self.alloc, 404, "not found");
        const mutations = self.allocArtifactMutations(session, artifact_index) catch return try textResponse(self.alloc, 500, "query failed");
        defer freeQueryMutations(self.alloc, mutations);
        const documents = self.allocArtifactDocuments(session, artifact_index) catch return try textResponse(self.alloc, 500, "query failed");
        defer freeQueryDocuments(self.alloc, documents);

        return try jsonResponse(self.alloc, 200, query_types.QueryArtifactResult{
            .namespace = session.namespace(),
            .version = session.version(),
            .artifact = .{
                .index = artifact_index,
                .kind = artifact_ref.kind,
                .artifact_id = artifact_ref.artifact_id,
                .byte_len = artifact_ref.byte_len,
                .checksum = artifact_ref.checksum,
                .search_sources = artifactSearchSources(artifact_ref.kind, session.manifest.stats.published_search_sources),
                .materialized_derived_outputs = artifactDerivedOutputs(artifact_ref.kind, session.manifest.stats.derived_outputs),
                .mutations = mutations,
                .documents = documents,
            },
        });
    }

    fn artifactSearchSources(
        artifact_kind: manifest_mod.ArtifactKind,
        published_search_sources: search_sources.PublishedSearchSources,
    ) search_sources.PublishedSearchSources {
        return search_sources.publishedSearchSourcesForArtifactKind(artifact_kind, published_search_sources);
    }

    fn artifactDerivedOutputs(
        artifact_kind: manifest_mod.ArtifactKind,
        outputs: search_sources.MaterializedDerivedOutputs,
    ) search_sources.MaterializedDerivedOutputs {
        return search_sources.materializedDerivedOutputsForArtifactKind(artifact_kind, outputs);
    }

    fn allocSessionEntries(self: *HttpHandler, session: *query_mod.QuerySession) ![]query_types.QueryMutation {
        var out = std.ArrayListUnmanaged(query_types.QueryMutation).empty;
        errdefer freeQueryMutations(self.alloc, out.items);

        for (0..session.artifactCount()) |artifact_index| {
            const artifact_ref = session.artifactRef(artifact_index) orelse continue;
            if (artifact_ref.kind != .mutation_segment) continue;

            const entries = try self.allocArtifactMutations(session, artifact_index);
            defer freeQueryMutations(self.alloc, entries);
            for (entries) |entry| {
                const doc_id = try self.alloc.dupe(u8, entry.doc_id);
                errdefer self.alloc.free(doc_id);
                const body = if (entry.body) |value| try self.alloc.dupe(u8, value) else null;
                errdefer if (body) |value| self.alloc.free(value);
                try out.append(self.alloc, .{
                    .lsn = entry.lsn,
                    .timestamp_ns = entry.timestamp_ns,
                    .kind = entry.kind,
                    .doc_id = doc_id,
                    .body = body,
                });
            }
        }

        return try out.toOwnedSlice(self.alloc);
    }

    fn materializeDocumentsAlloc(self: *HttpHandler, session: *query_mod.QuerySession, tail: []const query_types.QueryTailMutation) ![]query_types.QueryDocument {
        const published = try self.allocPublishedDocumentsAlloc(session);
        defer query_materializer.freeDocuments(self.alloc, published);

        const materialized = if (tail.len == 0)
            try cloneMaterializedDocumentsAlloc(self.alloc, published)
        else blk: {
            const overlay = try allocTailMaterializerMutations(self.alloc, tail);
            defer freeMaterializerMutations(self.alloc, overlay);
            break :blk try query_materializer.materializeWithBodiesAlloc(self.alloc, published, overlay, .{ .artifacts = session.artifacts, .namespace = session.namespace(), .cancellation = session.readCancellation() });
        };
        defer query_materializer.freeDocuments(self.alloc, materialized);

        const docs = try self.alloc.alloc(query_types.QueryDocument, materialized.len);
        errdefer self.alloc.free(docs);
        var initialized: usize = 0;
        errdefer {
            for (docs[0..initialized]) |doc| {
                self.alloc.free(doc.doc_id);
                self.alloc.free(doc.body);
            }
        }

        for (materialized, 0..) |doc, idx| {
            docs[idx] = .{
                .doc_id = try self.alloc.dupe(u8, doc.doc_id),
                .body = try self.alloc.dupe(u8, doc.body),
            };
            initialized += 1;
        }
        return docs;
    }

    fn allocPublishedDocumentsAlloc(self: *HttpHandler, session: *query_mod.QuerySession) ![]query_materializer.Document {
        var remaining: u64 = 512 * 1024 * 1024;
        if (try document_facts_reader.Reader.create(self.alloc, session, &remaining)) |reader| {
            defer reader.destroy();
            return reader.materializeAlloc();
        }
        for (0..session.artifactCount()) |artifact_index| {
            const artifact_ref = session.artifactRef(artifact_index) orelse continue;
            if (artifact_ref.kind != .document_segment) continue;

            const contents = try session.fetchArtifactAlloc(artifact_index);
            defer self.alloc.free(contents);
            const entries = try document_segment_mod.decodeAlloc(self.alloc, contents);
            defer document_segment_mod.freeEntries(self.alloc, entries);
            const published = try allocMaterializedDocumentsFromDocumentEntries(self.alloc, entries);
            const mutations = try allocSessionMutationOverlayAlloc(self, session);
            defer freeMaterializerMutations(self.alloc, mutations);
            if (mutations.len == 0) return published;
            defer query_materializer.freeDocuments(self.alloc, published);
            return try query_materializer.materializeWithBodiesAlloc(self.alloc, published, mutations, .{ .artifacts = session.artifacts, .namespace = session.namespace(), .cancellation = session.readCancellation() });
        }

        const published_entries = try self.allocSessionEntries(session);
        defer freeQueryMutations(self.alloc, published_entries);

        const all_mutations = try self.alloc.alloc(query_materializer.Mutation, published_entries.len);
        defer self.alloc.free(all_mutations);
        for (published_entries, 0..) |entry, idx| {
            all_mutations[idx] = .{
                .lsn = entry.lsn,
                .timestamp_ns = entry.timestamp_ns,
                .kind = entry.kind,
                .doc_id = entry.doc_id,
                .body = entry.body,
            };
        }
        return try query_materializer.materializeWithBodiesAlloc(self.alloc, &.{}, all_mutations, .{ .artifacts = session.artifacts, .namespace = session.namespace(), .cancellation = session.readCancellation() });
    }

    fn allocSessionMutationOverlayAlloc(self: *HttpHandler, session: *query_mod.QuerySession) ![]query_materializer.Mutation {
        var mutations = std.ArrayListUnmanaged(query_materializer.Mutation).empty;
        errdefer {
            for (mutations.items) |mutation| {
                self.alloc.free(@constCast(mutation.doc_id));
                if (mutation.body) |body| self.alloc.free(@constCast(body));
            }
            mutations.deinit(self.alloc);
        }

        for (0..session.artifactCount()) |artifact_index| {
            const artifact_ref = session.artifactRef(artifact_index) orelse continue;
            if (artifact_ref.kind != .mutation_segment) continue;
            const contents = try session.fetchArtifactAlloc(artifact_index);
            defer self.alloc.free(contents);
            const entries = try segment_mod.decodeAlloc(self.alloc, contents);
            defer segment_mod.freeEntries(self.alloc, entries);
            for (entries) |entry| {
                const doc_id = try self.alloc.dupe(u8, entry.doc_id);
                errdefer self.alloc.free(doc_id);
                const body = if (entry.body) |value| try self.alloc.dupe(u8, value) else null;
                errdefer if (body) |value| self.alloc.free(value);
                try mutations.append(self.alloc, .{
                    .lsn = entry.lsn,
                    .timestamp_ns = entry.timestamp_ns,
                    .kind = entry.kind,
                    .doc_id = doc_id,
                    .body = body,
                });
            }
        }
        return try mutations.toOwnedSlice(self.alloc);
    }

    fn allocArtifactMutations(self: *HttpHandler, session: *query_mod.QuerySession, artifact_index: usize) ![]query_types.QueryMutation {
        const artifact_ref = session.artifactRef(artifact_index) orelse return error.ArtifactNotFound;
        if (artifact_ref.kind != .mutation_segment) return try self.alloc.alloc(query_types.QueryMutation, 0);

        const contents = try session.fetchArtifactAlloc(artifact_index);
        defer self.alloc.free(contents);
        return try decodeSegmentEntriesAlloc(self.alloc, contents);
    }

    fn allocArtifactDocuments(self: *HttpHandler, session: *query_mod.QuerySession, artifact_index: usize) ![]query_types.QueryDocument {
        const artifact_ref = session.artifactRef(artifact_index) orelse return error.ArtifactNotFound;
        if (artifact_ref.kind != .document_segment) return try self.alloc.alloc(query_types.QueryDocument, 0);

        const contents = try session.fetchArtifactAlloc(artifact_index);
        defer self.alloc.free(contents);
        const entries = try document_segment_mod.decodeAlloc(self.alloc, contents);
        defer document_segment_mod.freeEntries(self.alloc, entries);

        const docs = try self.alloc.alloc(query_types.QueryDocument, entries.len);
        errdefer self.alloc.free(docs);

        var initialized: usize = 0;
        errdefer {
            for (docs[0..initialized]) |doc| {
                self.alloc.free(doc.doc_id);
                self.alloc.free(doc.body);
            }
        }

        for (entries, 0..) |entry, idx| {
            docs[idx] = .{
                .doc_id = try self.alloc.dupe(u8, entry.doc_id),
                .body = try self.alloc.dupe(u8, entry.body),
            };
            initialized += 1;
        }
        return docs;
    }

    /// Check submitted work before source reads, then bound every allocation
    /// in transform resolution independently of the provider scratch quota.
    fn resolveDirectTableBatchMutationsAlloc(self: *HttpHandler, namespace: []const u8, req: db_types.BatchRequest, request: api_operation.RequestContext) ![]api_types.DocumentMutation {
        try validateDirectBatchBounds(req);
        try request.ensureActive();
        var quota = @import("antfly_platform").allocator.reclamation.Quota.init(self.alloc, 64 * 1024 * 1024);
        defer quota.deinit();
        var scoped = self.*;
        scoped.alloc = quota.allocator();
        const Control = struct {
            fn canceled(ptr: *const anyopaque) bool {
                const control: *const api_operation.RequestContext = @ptrCast(@alignCast(ptr));
                control.ensureActive() catch return true;
                return false;
            }
        };
        const mutations = scoped.resolveTableBatchMutationsAlloc(namespace, req, .{ .ptr = &request, .is_cancelled_fn = Control.canceled }, null) catch |err| {
            try request.ensureActive();
            if (quota.limit_exceeded) return error.CommitRequirementTooLarge;
            return err;
        };
        defer freeDocumentMutations(scoped.alloc, mutations);
        try request.ensureActive();
        var bytes: usize = 0;
        for (mutations) |mutation| {
            bytes = std.math.add(usize, bytes, mutation.doc_id.len + (if (mutation.body) |body| body.len else 0) + 32) catch return error.CommitRequirementTooLarge;
            if (bytes > 8 * 1024 * 1024) return error.CommitRequirementTooLarge;
        }
        const output = try self.alloc.alloc(api_types.DocumentMutation, mutations.len);
        errdefer self.alloc.free(output);
        var initialized: usize = 0;
        errdefer for (output[0..initialized]) |*mutation| mutation.deinit(self.alloc);
        for (mutations, output) |mutation, *out| {
            const id = try self.alloc.dupe(u8, mutation.doc_id);
            errdefer self.alloc.free(id);
            out.* = .{ .kind = mutation.kind, .doc_id = id, .body = if (mutation.body) |body| try self.alloc.dupe(u8, body) else null };
            initialized += 1;
        }
        return output;
    }

    fn namedDeclarations(self: *HttpHandler, table_name: []const u8) !catalog_mod.named_enrichments.Declarations {
        var table = (try self.catalog.getTableAlloc(self.alloc, table_name)) orelse return error.NamespaceNotFound;
        defer table.deinit(self.alloc);
        return catalog_mod.named_enrichments.parseAlloc(self.alloc, table.indexes_json);
    }

    fn externallyMaintainedSeed(declarations: catalog_mod.named_enrichments.Declarations, name: []const u8) !bool {
        const cfg = declarations.find(name) orelse return false;
        return catalog_mod.named_enrichments.externallyMaintained(cfg.*);
    }

    /// Each key's version: the LSN of its last WAL mutation (source writes and
    /// enrichment output alike), or 0 when it does not exist. `latest`
    /// receives the namespace LSN the versions were read at.
    fn documentVersionsAlloc(self: *HttpHandler, namespace: []const u8, keys: []const []const u8, latest: *u64, cancellation: CancellationToken) ![]u64 {
        const versions = try self.alloc.alloc(u64, keys.len);
        errdefer self.alloc.free(versions);
        if (try self.openSeedRead(namespace, if (keys.len == 1) keys[0] else null, cancellation)) |session| {
            defer session.deinit();
            latest.* = session.view.token.lsn;
            for (keys, versions) |key, *version| version.* = try session.documentVersion(key);
            return versions;
        }
        var by_key = std.StringArrayHashMapUnmanaged(u64).empty;
        defer by_key.deinit(self.alloc);
        try by_key.ensureTotalCapacity(self.alloc, keys.len);
        for (keys) |key| by_key.putAssumeCapacity(key, 0);
        latest.* = try self.api.wal.latestLsn(namespace);
        var published_lsn: u64 = 0;
        const head = self.progress.getHead(namespace) catch |err| switch (err) {
            error.FileNotFound => 0,
            else => return err,
        };
        if (head != 0) {
            var session = try self.query.openHeadSession(namespace);
            defer session.deinit();
            published_lsn = session.manifest.wal_end_lsn;
            var remaining: u64 = 512 * 1024 * 1024;
            if (try document_facts_reader.Reader.create(self.alloc, &session, &remaining)) |reader| {
                defer reader.destroy();
                for (by_key.keys(), by_key.values()) |key, *version| {
                    if (try reader.lookup(key)) |fact| version.* = fact.last_lsn;
                }
            } else {
                const published = try self.allocPublishedDocumentsAlloc(&session);
                defer query_materializer.freeDocuments(self.alloc, published);
                for (published) |document| for (by_key.keys(), by_key.values()) |key, *version| {
                    if (std.mem.eql(u8, document.doc_id, key)) version.* = document.last_lsn;
                };
            }
        }
        if (latest.* > published_lsn) {
            const records = try self.api.wal.readFromAlloc(namespace, published_lsn + 1);
            defer wal_mod.freeRecords(self.alloc, records);
            for (records) |record| {
                if (record.lsn > latest.*) break;
                var mutation = try @import("codec.zig").decodeMutationAlloc(self.alloc, record.payload);
                defer mutation.deinit(self.alloc);
                if (mutation.kind == .catalog) continue;
                if (by_key.getPtr(mutation.doc_id)) |version| version.* = if (mutation.kind == .delete) 0 else record.lsn;
            }
        }
        for (keys, versions) |key, *version| version.* = by_key.get(key).?;
        return versions;
    }

    fn acceptNamedOutputs(self: *HttpHandler, declarations: catalog_mod.named_enrichments.Declarations, namespace: []const u8, mutations: []api_types.DocumentMutation, cancellation: CancellationToken, outcomes: *SeedOutcomes, snapshot: ?*SeedRead) !void {
        var local_read = SeedRead{ .point = if (mutations.len == 1) mutations[0].doc_id else null };
        defer local_read.deinit(self.alloc);
        const read = snapshot orelse &local_read;
        for (mutations) |*mutation| {
            try cancellation.check();
            const body = mutation.body orelse continue;
            if (mutation.kind != .upsert) continue;
            const prior = if (declarations.configs.len != 0) prior: {
                try read.open(self, namespace, cancellation, true);
                break :prior try read.lookupAlloc(self.alloc, mutation.doc_id);
            } else prior: {
                if (!try local_artifact_seeds.documentHasSeedMember(self.alloc, body)) continue;
                break :prior null;
            };
            defer if (prior) |bytes| self.alloc.free(bytes);
            var accepted = try named_outputs.acceptAlloc(self.alloc, declarations, mutation.doc_id, prior, body, .keep);
            errdefer accepted.deinit(self.alloc);
            try outcomes.appendSlice(self.alloc, accepted.outcomes);
            if (accepted.outcomes.len != 0) self.alloc.free(accepted.outcomes);
            accepted.outcomes = &.{};
            self.alloc.free(body);
            mutation.body = accepted.body;
        }
    }

    fn resolveTableBatchMutationsAlloc(self: *HttpHandler, namespace: []const u8, req: db_types.BatchRequest, cancellation: CancellationToken, snapshot: ?*SeedRead) ![]api_types.DocumentMutation {
        try cancellation.check();
        const Staged = struct { body: ?[]const u8 = null, owned: bool = false };
        var staged = std.StringArrayHashMapUnmanaged(Staged).empty;
        defer {
            for (staged.values()) |entry| if (entry.owned) self.alloc.free(entry.body.?);
            staged.deinit(self.alloc);
        }
        for (req.writes) |write| try staged.put(self.alloc, write.key, .{ .body = write.value });
        for (req.deletes) |key| try staged.put(self.alloc, key, .{});
        var local_read = SeedRead{ .point = if (req.transforms.len == 1) req.transforms[0].key else null };
        defer local_read.deinit(self.alloc);
        const read = snapshot orelse &local_read;
        for (req.transforms) |transform| {
            try cancellation.check();
            const staged_entry = staged.get(transform.key);
            const stored = if (staged_entry == null) stored: {
                try read.open(self, namespace, cancellation, req.commit_requires != .direct_enrichments);
                break :stored try read.lookupAlloc(self.alloc, transform.key);
            } else null;
            defer if (stored) |body| self.alloc.free(body);
            // Only client-supplied seeds belong to the staged input. Previously
            // accepted outputs are reconciled against their source at admission.
            const stripped = if (stored) |body| try named_outputs.sourceForTransformAlloc(self.alloc, body) else null;
            defer if (stripped) |body| self.alloc.free(body);
            const existing_body = if (staged_entry) |entry| entry.body else stripped orelse stored;
            var reserved_paths = false;
            for (transform.operations) |operation| if (try db_transform.reservedProjectionOperation(operation)) |_| {
                reserved_paths = true;
            };
            const resolved = (if (reserved_paths)
                try db_transform.resolveDocumentTransformWithReservedFields(self.alloc, existing_body, transform)
            else
                try db_transform.resolveDocumentTransformWithCancellation(self.alloc, existing_body, transform, cancellation)) orelse continue;
            errdefer self.alloc.free(resolved);

            const entry = try staged.getOrPut(self.alloc, transform.key);
            if (entry.found_existing and entry.value_ptr.owned) self.alloc.free(entry.value_ptr.body.?);
            entry.value_ptr.* = .{ .body = resolved, .owned = true };
        }

        const mutations = try self.alloc.alloc(api_types.DocumentMutation, staged.count());
        errdefer self.alloc.free(mutations);
        var initialized: usize = 0;
        errdefer for (mutations[0..initialized]) |*mutation| mutation.deinit(self.alloc);
        // Keep the public WAL order: deletes precede upserts.
        for ([_]bool{ true, false }) |deleted| {
            for (staged.keys(), staged.values()) |key, *entry| {
                if ((entry.body == null) != deleted) continue;
                const id = try self.alloc.dupe(u8, key);
                errdefer self.alloc.free(id);
                mutations[initialized] = .{
                    .kind = if (deleted) .delete else .upsert,
                    .doc_id = id,
                    .body = if (entry.owned) @constCast(entry.body.?) else if (entry.body) |body| try self.alloc.dupe(u8, body) else null,
                };
                entry.owned = false;
                initialized += 1;
            }
        }
        return mutations;
    }

    fn tableApi(self: *HttpHandler, cancellation: CancellationToken) public_table_http.TableApi {
        return self.tableApiWithDiagnostics(cancellation, null);
    }

    fn tableApiWithDiagnostics(
        self: *HttpHandler,
        cancellation: CancellationToken,
        diagnostics: ?*api_operation.RequestDiagnostics,
    ) public_table_http.TableApi {
        return .{
            .ptr = self,
            .request = .{ .cancellation = cancellation, .diagnostics = diagnostics },
            .vtable = &.{
                .execute_table_batch = executePublicTableBatch,
                .execute_table_query_request = executePublicTableQueryRequest,
                .execute_table_query_view = executePublicTableQueryView,
                .execute_table_backup = executePublicTableBackup,
                .execute_table_restore = executePublicTableRestore,
                .execute_table_list_indexes = executePublicTableListIndexes,
                .execute_table_get_index = executePublicTableGetIndex,
                .execute_table_create_index = executePublicTableCreateIndex,
                .execute_table_delete_index = executePublicTableDeleteIndex,
            },
        };
    }

    fn executePublicTableBatch(
        ptr: *anyopaque,
        alloc: Allocator,
        table_name: []const u8,
        req: db_types.BatchRequest,
        request: api_operation.RequestContext,
    ) public_table_http.TableApi.ExecuteBatchError!void {
        _ = alloc;
        const self: *HttpHandler = @ptrCast(@alignCast(ptr));
        if (self.runtime_status.role == .query_only) return error.Unavailable;

        const namespace = self.catalog.resolveTableNamespaceAlloc(table_name) catch |err| switch (err) {
            error.NamespaceNotFound => return error.NotFound,
            else => {
                std.log.err("serverless public table batch resolve failed table={s} err={}", .{ table_name, err });
                return error.InternalFailure;
            },
        };
        defer self.alloc.free(namespace);

        const gated = req.commit_requires == .direct_enrichments;
        const indexed_guards = self.api.wal.supportsCatalogFences();
        if (gated and !indexed_guards) return error.Unavailable;
        var declarations = self.namedDeclarations(table_name) catch |err| return if (err == error.NamespaceNotFound) error.NotFound else error.InternalFailure;
        defer declarations.deinit(self.alloc);
        const named_reads = declarations.configs.len != 0 and (req.transforms.len != 0 or req.writes.len != 0);
        const catalog_fence = if ((gated or named_reads) and indexed_guards) fence: {
            const cut = self.catalog.directCatalogFence(namespace) catch return error.Unavailable;
            // The catalog may have changed between discovery and fencing.
            const confirmed = self.namedDeclarations(table_name) catch return error.Unavailable;
            declarations.deinit(self.alloc);
            declarations = confirmed;
            break :fence cut;
        } else null;
        const source_cut = if (named_reads and !gated and catalog_fence == null) self.api.wal.latestLsn(namespace) catch return error.Unavailable else null;
        self.catalog.ensureTableWritesAllowed(table_name) catch |err| switch (err) {
            error.NamespaceNotFound => return error.NotFound,
            error.RelationalStorageUnavailable => return error.MethodNotAllowed,
            error.ExternalTableReadOnly => return error.MethodNotAllowed,
            else => {
                std.log.err("serverless public table batch write admission failed table={s} err={}", .{ table_name, err });
                return error.InternalFailure;
            },
        };

        var status = self.catalog.tableBuildStatus(table_name) catch |err| switch (err) {
            error.NamespaceNotFound => return error.NotFound,
            else => {
                std.log.err("serverless public table batch status failed table={s} err={}", .{ table_name, err });
                return error.InternalFailure;
            },
        };
        defer status.deinit(self.alloc);
        if (!status.publish_admitted) return error.Backpressured;
        request.ensureActive() catch |err| return if (err == error.DeadlineExceeded) error.DeadlineExceeded else if (err == error.Canceled) error.Canceled else error.InternalFailure;
        try self.preflightPublicTableBatchSyncLevel(req.sync_level, status);

        if (gated) validateDirectBatchBounds(req) catch return error.InvalidBatchRequest;
        var reads = std.StringArrayHashMapUnmanaged(void).empty;
        defer reads.deinit(self.alloc);
        if (gated) {
            for (req.transforms) |transform| reads.put(self.alloc, transform.key, {}) catch return error.InternalFailure;
            if (named_reads) for (req.writes) |write| reads.put(self.alloc, write.key, {}) catch return error.InternalFailure;
        }
        // Seed-only transforms bind to the source version their seeds were
        // computed from; preconditions are checked against the namespace LSN
        // they were read at, and the append is conditional on it (#1791).
        local_artifact_seeds.requireSeedOnlyTransformBindings(self.alloc, req, declarations, externallyMaintainedSeed) catch |err| return if (err == error.OutOfMemory) error.InternalFailure else error.InvalidBatchRequest;
        const version_fence: ?u64 = if (req.predicates.len == 0) null else fence: {
            const keys = self.alloc.alloc([]const u8, req.predicates.len) catch return error.InternalFailure;
            defer self.alloc.free(keys);
            for (req.predicates, keys) |predicate, *key| key.* = predicate.key;
            var latest: u64 = 0;
            const versions = self.documentVersionsAlloc(namespace, keys, &latest, request.cancellation) catch |err| switch (err) {
                error.WalReadBudgetExceeded, error.WalVisibilityUnavailable, error.WalSnapshotExpired => return error.Backpressured,
                else => {
                    std.log.err("serverless version read failed table={s} err={}", .{ table_name, err });
                    return error.InternalFailure;
                },
            };
            defer self.alloc.free(versions);
            for (req.predicates, versions) |predicate, version| if (predicate.expected_version != version) return error.Conflict;
            break :fence latest;
        };
        const mutations = (if (gated)
            self.resolveDirectTableBatchMutationsAlloc(namespace, req, request)
        else
            self.resolveTableBatchMutationsAlloc(namespace, req, request.cancellation, null)) catch |err| switch (err) {
            error.CommitRequirementTooLarge => return error.InvalidBatchRequest,
            error.CommitRequirementUnavailable => return error.Unavailable,
            error.InvalidArgument, error.UnsupportedTransformOperation, error.ArtifactSeedDocumentNotFound => return error.InvalidBatchRequest,
            error.Canceled => return error.Canceled,
            error.DeadlineExceeded => return error.DeadlineExceeded,
            error.WalReadBudgetExceeded, error.WalVisibilityUnavailable, error.WalSnapshotExpired => return error.Backpressured,
            else => {
                std.log.err("serverless public table batch mutation resolution failed table={s} namespace={s} err={}", .{ table_name, namespace, err });
                return error.InternalFailure;
            },
        };
        defer freeDocumentMutations(self.alloc, mutations);
        var outcomes = SeedOutcomes.empty;
        defer freeSeedOutcomes(self.alloc, &outcomes);
        self.acceptNamedOutputs(declarations, namespace, mutations, request.cancellation, &outcomes, null) catch |err| switch (err) {
            error.InvalidArtifactSeed, error.UnknownArtifactSeed, error.ArtifactSeedMissing, error.ArtifactSeedNotAccepted, error.InvalidDocumentBody => return error.InvalidBatchRequest,
            error.Canceled => return error.Canceled,
            error.DeadlineExceeded => return error.DeadlineExceeded,
            error.WalReadBudgetExceeded, error.WalVisibilityUnavailable, error.WalSnapshotExpired => return error.Backpressured,
            else => {
                std.log.err("serverless named output acceptance failed table={s} namespace={s} err={}", .{ table_name, namespace, err });
                return error.InternalFailure;
            },
        };

        request.ensureActive() catch |err| return if (err == error.DeadlineExceeded) error.DeadlineExceeded else if (err == error.Canceled) error.Canceled else error.InternalFailure;
        if (req.seed_report) |sink| if (outcomes.items.len > 0) {
            const json = std.json.Stringify.valueAlloc(self.alloc, outcomes.items, .{ .emit_null_optional_fields = false }) catch return error.InternalFailure;
            defer self.alloc.free(json);
            sink.report(sink.ptr, json);
        };
        const timestamp = currentTimeNs();
        const operation_id = if (gated) std.fmt.allocPrint(self.alloc, "direct/{s}/{s}/{d}", .{ namespace, request.request_id, timestamp }) catch return error.InternalFailure else null;
        defer if (operation_id) |id| self.alloc.free(id);
        const prepared = if (gated) blk: {
            const runtime = self.runtime_metrics orelse return error.Unavailable;
            break :blk runtime.prepareDirectMutationsWithContext(namespace, mutations, .{ .io = self.io orelse runtime.io, .deadline_ns = (request.platformDeadline() catch return error.InternalFailure).deadline_ns, .cancellation = request.cancellation }) catch |err| switch (err) {
                error.UnsupportedCommitRequirement => return error.UnsupportedCommitRequirement,
                error.CommitRequirementTooLarge, error.InvalidDocumentBody, error.InvalidDocumentMutation => return error.InvalidBatchRequest,
                error.Canceled, error.Cancelled => return error.Canceled,
                error.Timeout, error.DeadlineExceeded => return error.DeadlineExceeded,
                else => return error.Unavailable,
            };
        } else null;
        defer if (prepared) |values| freeDocumentMutations(self.alloc, values);
        request.ensureActive() catch |err| return if (err == error.DeadlineExceeded) error.DeadlineExceeded else error.Canceled;
        var result = (if (prepared) |values|
            self.api.ingestPreparedBatchWithReadSet(.{ .namespace = namespace, .timestamp_ns = timestamp, .operation_id = operation_id, .mutations = values }, catalog_fence.?, reads.keys())
        else
            self.api.ingestBatch(.{ .namespace = namespace, .timestamp_ns = timestamp, .mutations = mutations, .expected_latest_lsn = version_fence, .source_cut = source_cut, .catalog_fence = catalog_fence })) catch |err| {
            if (err == error.VersionConflict) return error.Conflict;
            if (err == error.CommitRequirementUnavailable or err == error.AtomicBatchAppendUnsupported) return error.Unavailable;
            if (err == error.CommitRequirementTooLarge or err == error.InvalidDocumentBody or err == error.InvalidDocumentMutation) return error.InvalidBatchRequest;
            std.log.err("serverless public table batch ingest failed table={s} namespace={s} err={}", .{ table_name, namespace, err });
            return error.InternalFailure;
        };
        defer result.deinit(self.alloc);

        self.enforcePublicTableBatchSyncLevel(table_name, namespace, req.sync_level, result.end_lsn, request) catch |err| {
            if (err == error.InternalFailure) {
                std.log.err("serverless public table batch sync wait failed table={s} sync_level={} end_lsn={} err={}", .{
                    table_name,
                    req.sync_level,
                    result.end_lsn,
                    err,
                });
            }
            return err;
        };
    }

    fn preflightPublicTableBatchSyncLevel(
        self: *HttpHandler,
        sync_level: db_types.SyncLevel,
        status: catalog_types.BuildStatus,
    ) public_table_http.TableApi.ExecuteBatchError!void {
        const requires_background_materialization = switch (sync_level) {
            .propose, .write => false,
            .full_text => status.chunk_preview_enabled,
            .enrichments, .full_index => status.enrichment_enabled or
                status.chunk_preview_enabled or
                status.chunk_embeddings_enabled or
                status.rerank_terms_enabled,
        };
        switch (sync_level) {
            .propose, .write => {},
            .full_text, .enrichments, .full_index => if (requires_background_materialization) {
                const runtime = self.runtime_metrics orelse return error.UnsupportedSyncLevel;
                if (!runtime.supportsSynchronousMaterialization()) return error.UnsupportedSyncLevel;
            },
        }
        if (sync_level != .full_index) return;
        if (status.graph_metrics_rejected != 0) return error.GraphMetricMaterializationRejected;
    }

    fn enforcePublicTableBatchSyncLevel(
        self: *HttpHandler,
        table_name: []const u8,
        namespace: []const u8,
        sync_level: db_types.SyncLevel,
        end_lsn: u64,
        request: api_operation.RequestContext,
    ) public_table_http.TableApi.ExecuteBatchError!void {
        switch (sync_level) {
            .propose, .write => return,
            .full_text, .enrichments, .full_index => {},
        }
        const sync_request = request.platformDeadline() catch return error.CommittedPending;
        const timeout_ns = 30 * std.time.ns_per_s;
        const start_ns = platform_time.monotonicNs();
        const deadline_ns = @min(start_ns +| timeout_ns, sync_request.deadline_ns orelse std.math.maxInt(u64));
        const sync_cancellation_state = SyncWaitCancellation{
            .upstream = sync_request.cancellation,
            .deadline_ns = deadline_ns,
        };
        const sync_cancellation = sync_cancellation_state.token();
        while (true) {
            sync_cancellation.check() catch return error.CommittedPending;
            const build_result = self.catalog.buildTableWithCancellation(table_name, sync_cancellation) catch |err| switch (err) {
                error.Canceled => return error.CommittedPending,
                error.NamespaceNotFound => return error.CommittedRepairRequired,
                // Background publication may own or take over the lease.
                // Observe its progress and retry within the same sync deadline.
                error.HeadChanged, error.WorkLeaseLost => null,
                else => {
                    std.log.err("serverless public table batch build failed table={s} sync_level={} err={}", .{ table_name, sync_level, err });
                    return error.CommittedRepairRequired;
                },
            };
            if (build_result) |build| {
                var owned_build = build;
                owned_build.deinit(self.alloc);
            }

            var status = self.catalog.tableBuildStatus(table_name) catch |err| switch (err) {
                error.NamespaceNotFound => return error.CommittedRepairRequired,
                else => {
                    std.log.err("serverless public table batch post-build status failed table={s} sync_level={} err={}", .{ table_name, sync_level, err });
                    return error.CommittedRepairRequired;
                },
            };
            defer status.deinit(self.alloc);

            if (sync_level == .full_index and status.graph_metrics_rejected != 0) return error.CommittedGraphMetricMaterializationRejected;
            if (tableSyncLevelSatisfied(sync_level, end_lsn, status)) return;

            if (syncLevelNeedsBackgroundMaterialization(sync_level, status)) {
                const runtime = self.runtime_metrics orelse return error.CommittedRepairRequired;
                _ = runtime.runNamespaceMaterializationOnceWithCancellation(namespace, sync_cancellation) catch |err| switch (err) {
                    error.Canceled => return error.CommittedPending,
                    else => {
                        std.log.err("serverless public table batch targeted materialization failed table={s} namespace={s} sync_level={} err={}", .{ table_name, namespace, sync_level, err });
                        return error.CommittedRepairRequired;
                    },
                };
            }
            if (request.cancellation.isCancelled()) return error.CommittedPending;
            if (platform_time.monotonicNs() >= deadline_ns) {
                std.log.err(
                    "serverless public table batch sync timeout table={s} sync_level={} end_lsn={} published={} latest={} pending_rebuild={} enrichment_complete={} chunk_preview_complete={} chunk_embeddings_complete={} rerank_terms_complete={} graph_metrics_configured={} graph_metrics_pending={} graph_metrics_rejected={} active_stage={any}",
                    .{
                        table_name,
                        sync_level,
                        end_lsn,
                        status.published_wal_end_lsn,
                        status.latest_wal_lsn,
                        status.pending_materialization_rebuild,
                        status.enrichment_complete,
                        status.chunk_preview_complete,
                        status.chunk_embeddings_complete,
                        status.rerank_terms_complete,
                        status.graph_metrics_configured,
                        status.graph_metrics_pending,
                        status.graph_metrics_rejected,
                        status.enrichment_active_stage,
                    },
                );
                return error.CommittedPending;
            }

            sleepNs(10 * std.time.ns_per_ms);
        }
    }

    fn tableSyncLevelSatisfied(
        sync_level: db_types.SyncLevel,
        end_lsn: u64,
        status: catalog_types.BuildStatus,
    ) bool {
        if (status.published_wal_end_lsn < end_lsn) return false;

        return switch (sync_level) {
            .propose, .write => true,
            .full_text => fullTextSyncSatisfied(status),
            .enrichments => status.enrichment_complete,
            .full_index => fullIndexSyncSatisfied(status),
        };
    }

    fn syncLevelNeedsBackgroundMaterialization(sync_level: db_types.SyncLevel, status: catalog_types.BuildStatus) bool {
        return switch (sync_level) {
            .propose, .write => false,
            .full_text => status.chunk_preview_enabled and !status.chunk_preview_complete,
            .enrichments => !status.enrichment_complete,
            .full_index => (status.enrichment_enabled and !status.enrichment_complete) or
                (status.chunk_preview_enabled and !status.chunk_preview_complete) or
                (status.chunk_embeddings_enabled and !status.chunk_embeddings_complete) or
                (status.rerank_terms_enabled and !status.rerank_terms_complete),
        };
    }

    fn fullTextSyncSatisfied(status: catalog_types.BuildStatus) bool {
        if (status.artifact_actions.document_segment == .rebuild) return false;
        if (status.full_text_index_actions.len > 0) {
            for (status.full_text_index_actions) |entry| {
                if (entry.action == .rebuild) return false;
                if (entry.chunked_source_count > 0 and
                    (status.pending_materialization_families.chunk_preview or !status.chunk_preview_complete))
                {
                    return false;
                }
            }
            return true;
        }
        return status.artifact_actions.full_text != .rebuild;
    }

    fn fullIndexSyncSatisfied(status: catalog_types.BuildStatus) bool {
        if (status.graph_metrics_pending != 0 or status.graph_metrics_rejected != 0) return false;
        if (status.head_republish_recommended or status.pending_materialization_rebuild) return false;
        if (!status.enrichment_complete) return false;
        if (!fullTextSyncSatisfied(status)) return false;
        if (status.artifact_actions.dense_vector == .rebuild) return false;
        if (status.artifact_actions.sparse_vector == .rebuild) return false;
        if (status.artifact_actions.graph == .rebuild) return false;
        if (hasPendingNamedPublication(status.vector_index_actions)) return false;
        if (hasPendingNamedPublication(status.sparse_index_actions)) return false;
        if (hasPendingNamedPublication(status.graph_index_actions)) return false;
        if (status.pending_materialization_families.full_text) return false;
        if (status.pending_materialization_families.dense_vector) return false;
        if (status.pending_materialization_families.sparse_vector) return false;
        if (status.pending_materialization_families.chunk_preview) return false;
        if (status.pending_materialization_families.chunk_embeddings) return false;
        if (status.pending_materialization_families.rerank_terms) return false;
        return true;
    }

    fn hasPendingNamedPublication(actions: []const catalog_types.NamedArtifactPublicationAction) bool {
        for (actions) |entry| {
            if (entry.action == .rebuild) return true;
        }
        return false;
    }

    fn executePublicTableQueryRequest(
        ptr: *anyopaque,
        alloc: Allocator,
        table_name: []const u8,
        body: []const u8,
        row_filter_json: ?[]const u8,
        request: api_operation.RequestContext,
    ) public_table_http.TableApi.ExecuteQueryError![]u8 {
        _ = alloc;
        const self: *HttpHandler = @ptrCast(@alignCast(ptr));
        const context = request.platformDeadline() catch |err| return if (err == error.DeadlineExceeded) error.DeadlineExceeded else if (err == error.Canceled) error.Canceled else error.InternalFailure;
        const guard = http_types.RequestGuard{ .context = context };
        const Admission = query_mod.SearchPlan.Admission;
        var scope = Admission{ .table = table_name, .authority = context.table_read_authorization, .rows = null };
        try scope.check();
        var filter: ?Admission.Predicate = if (row_filter_json) |json|
            Admission.Predicate.init(self.alloc, json) catch |err| switch (err) {
                error.OutOfMemory => return error.InternalFailure,
                else => return error.RowPolicyUnsupported,
            }
        else
            null;
        defer if (filter) |*predicate| predicate.deinit();
        if (filter) |*predicate| scope.rows = predicate;
        const admission = if (scope.authority != null or scope.rows != null) &scope else null;
        var local_diagnostics: api_operation.RequestDiagnostics = .{};
        const diagnostics = request.diagnostics orelse &local_diagnostics;
        diagnostics.query_started_ns = context.query_started_ns orelse platform_time.monotonicNs();
        diagnostics.request_id = context.request_id;
        diagnostics.query_deadline_ns = context.deadline_ns;
        diagnostics.query_principal = context.principal;
        const outcome = self.executePublicTableQueryJsonAlloc(table_name, body, guard.token(), diagnostics, admission);
        scope.check() catch |denied| {
            if (outcome) |bytes| self.alloc.free(bytes) else |_| {}
            return denied;
        };
        return outcome catch |err| switch (normalizePublicAggregationError(err)) {
            error.RowPolicyAuthenticationRequired => return error.RowPolicyAuthenticationRequired,
            error.RowPolicyUnsupported => return error.RowPolicyUnsupported,
            error.ManifestReadLeaseContended, error.ManifestVersionRetired, error.StorageBusy => return error.StorageReadTemporarilyUnavailable,
            error.ManifestReadLeaseExpired, error.DeadlineExceeded => return error.DeadlineExceeded,
            error.InvalidQueryRequest => return error.InvalidQueryRequest,
            error.InvalidFilterQueryRequest => return error.InvalidFilterQueryRequest,
            error.InvalidExclusionQueryRequest => return error.InvalidExclusionQueryRequest,
            error.UnsupportedNodeFilterQuery => return error.UnsupportedNodeFilterQuery,
            error.UnsupportedFilterQueryRequest => return error.UnsupportedFilterQueryRequest,
            error.UnsupportedExclusionQueryRequest => return error.UnsupportedExclusionQueryRequest,
            error.UnsupportedQueryRequest => return error.UnsupportedQueryRequest,
            error.UnsupportedHierarchyGrouping => return error.UnsupportedHierarchyGrouping,
            error.FileNotFound => return error.NotFound,
            error.DocIdentityUnavailable => return error.DocIdentityUnavailable,
            error.UnsupportedExactSort => return error.UnsupportedExactSort,
            error.QueryCandidateBudgetExceeded => return error.QueryCandidateBudgetExceeded,
            error.ReembedBudgetExceeded => return error.ReembedBudgetExceeded,
            error.ReembedSetupRetry => return error.ReembedSetupRetry,
            error.GraphMetricQueryBudgetExceeded => return error.GraphMetricQueryBudgetExceeded,
            error.GraphTraversalQueryBudgetExceeded => return error.QueryCandidateBudgetExceeded,
            error.GraphWorkBudgetExceeded => return error.GraphWorkBudgetExceeded,
            error.GraphMinWeightDomainViolation => return error.GraphMinWeightDomainViolation,
            error.GraphMaxWeightDomainViolation => return error.GraphMaxWeightDomainViolation,
            error.GraphPathWeightOverflow => return error.GraphPathWeightOverflow,
            error.GraphDistinctBudgetExceeded => return error.GraphDistinctBudgetExceeded,
            error.GraphAnchorFilterRequiresIndex => return error.GraphAnchorFilterRequiresIndex,
            error.GraphMatchOperationLimitExceeded => return error.GraphMatchOperationLimitExceeded,
            error.GraphQueryModeUnsupported => return error.GraphQueryModeUnsupported,
            error.GraphExternalAliasDocumentFilterUnsupported => return error.GraphExternalAliasDocumentFilterUnsupported,
            error.GraphExternalAliasSourceUnsupported => return error.GraphExternalAliasSourceUnsupported,
            error.GraphReverseVariablePathUnsupported => return error.GraphReverseVariablePathUnsupported,
            error.QueryEmbeddingInputTooLarge,
            error.QueryEmbeddingOverloaded,
            error.EmbedRateLimited,
            error.EmbedTransientFailure,
            error.EmbedUpstreamFailure,
            error.Timeout,
            error.Canceled,
            => |operation| return operation,
            else => {
                if (public_table_http.queryCancellationError(err)) |operation| return operation;
                std.log.err("serverless public table query failed table={s} err={}", .{ table_name, err });
                return error.InternalFailure;
            },
        };
    }

    fn executePublicTableQueryView(
        ptr: *anyopaque,
        alloc: Allocator,
        table_name: []const u8,
        view: public_table_http.TableApi.TableQueryView,
        request: api_operation.RequestContext,
    ) public_table_http.TableApi.ExecuteQueryViewError![]u8 {
        _ = alloc;
        const self: *HttpHandler = @ptrCast(@alignCast(ptr));
        return self.executePublicTableQueryViewJsonAlloc(table_name, view, request.cancellation) catch |err| switch (err) {
            error.ManifestReadLeaseContended, error.ManifestVersionRetired, error.StorageBusy => return error.StorageReadTemporarilyUnavailable,
            error.ManifestReadLeaseExpired, error.DeadlineExceeded => return error.DeadlineExceeded,
            error.FileNotFound => return error.NotFound,
            error.DocIdentityUnavailable => return error.DocIdentityUnavailable,
            error.Canceled => return error.Canceled,
            else => return error.InternalFailure,
        };
    }

    fn executePublicTableBackup(
        _: *anyopaque,
        _: Allocator,
        _: []const u8,
        _: []const u8,
        _: backups_api.BackupFormat,
        _: ?backups_api.TableBackupFence,
        _: []const u8,
        _: []const u8,
        _: *backups_api.BackupLocation,
        _: *public_table_http.TableApi.BackupExecutionReceipt,
        _: api_operation.RequestContext,
    ) public_table_http.TableApi.ExecuteBackupError!void {
        return error.MethodNotAllowed;
    }

    fn executePublicTableRestore(
        _: *anyopaque,
        _: Allocator,
        _: []const u8,
        _: []const u8,
        _: []const u8,
        _: []const u8,
        _: *backups_api.BackupLocation,
        _: api_operation.RequestContext,
    ) public_table_http.TableApi.ExecuteRestoreError!void {
        return error.MethodNotAllowed;
    }

    fn executePublicTableListIndexes(
        ptr: *anyopaque,
        alloc: Allocator,
        table_name: []const u8,
        request: api_operation.RequestContext,
    ) public_table_http.TableApi.ExecuteListIndexesError![]u8 {
        const self: *HttpHandler = @ptrCast(@alignCast(ptr));
        var table = (self.catalog.getTableAlloc(self.alloc, table_name) catch |err| {
            std.log.err("serverless public table index list lookup failed table={s} err={}", .{ table_name, err });
            return error.InternalFailure;
        }) orelse return error.NotFound;
        defer table.deinit(self.alloc);
        var status = self.catalog.tableBuildStatus(table_name) catch |err| {
            std.log.err("serverless public table index list status failed table={s} err={}", .{ table_name, err });
            return error.InternalFailure;
        };
        defer status.deinit(self.alloc);
        const metric_statuses = self.graphMetricIndexStatusesAlloc(table_name, table.indexes_json, null, request.cancellation) catch |err| switch (err) {
            error.Canceled => return error.Canceled,
            else => return error.InternalFailure,
        };
        defer freeServerlessGraphMetricStatuses(self.alloc, metric_statuses);
        return encodeServerlessIndexListWithGraphMetricsAlloc(alloc, table.indexes_json, status, metric_statuses) catch |err| {
            std.log.err("serverless public table index list encode failed table={s} err={}", .{ table_name, err });
            return error.InternalFailure;
        };
    }

    fn executePublicTableGetIndex(
        ptr: *anyopaque,
        alloc: Allocator,
        table_name: []const u8,
        index_name: []const u8,
        request: api_operation.RequestContext,
    ) public_table_http.TableApi.ExecuteGetIndexError![]u8 {
        const self: *HttpHandler = @ptrCast(@alignCast(ptr));
        var table = (self.catalog.getTableAlloc(self.alloc, table_name) catch |err| {
            std.log.err("serverless public table index lookup failed table={s} index={s} err={}", .{ table_name, index_name, err });
            return error.InternalFailure;
        }) orelse return error.NotFound;
        defer table.deinit(self.alloc);
        var status = self.catalog.tableBuildStatus(table_name) catch |err| {
            std.log.err("serverless public table index status failed table={s} index={s} err={}", .{ table_name, index_name, err });
            return error.InternalFailure;
        };
        defer status.deinit(self.alloc);
        const metric_statuses = self.graphMetricIndexStatusesAlloc(table_name, table.indexes_json, index_name, request.cancellation) catch |err| switch (err) {
            error.Canceled => return error.Canceled,
            else => return error.InternalFailure,
        };
        defer freeServerlessGraphMetricStatuses(self.alloc, metric_statuses);
        return (encodeServerlessSingleIndexWithGraphMetricsAlloc(alloc, table.indexes_json, index_name, status, metric_statuses) catch |err| {
            std.log.err("serverless public table index encode failed table={s} index={s} err={}", .{ table_name, index_name, err });
            return error.InternalFailure;
        }) orelse error.NotFound;
    }

    fn executePublicTableCreateIndex(
        ptr: *anyopaque,
        alloc: Allocator,
        table_name: []const u8,
        index_name: []const u8,
        body: []const u8,
        request: api_operation.RequestContext,
    ) public_table_http.TableApi.ExecuteCreateIndexError![]u8 {
        const self: *HttpHandler = @ptrCast(@alignCast(ptr));
        if (self.runtime_status.role == .query_only) return error.MethodNotAllowed;
        var table = (self.catalog.getTableAlloc(self.alloc, table_name) catch return error.InternalFailure) orelse return error.NotFound;
        defer table.deinit(self.alloc);

        const index_json = table_contract.parseCreateIndexRequest(alloc, index_name, body) catch {
            return error.InvalidIndexRequest;
        };
        defer alloc.free(index_json);
        if (@import("../../api/relational_index/mutation.zig").isRelational(alloc, index_json) catch return error.InvalidIndexRequest) return error.MethodNotAllowed;
        if (@import("../../api/relational_index/mutation.zig").contains(alloc, table.schema_json, index_name) catch return error.InternalFailure) return error.Conflict;
        tables_api.validatePublicAlgebraicIndexJson(alloc, index_json) catch {
            return error.InvalidIndexRequest;
        };
        const expanded_index_json = tables_api.expandSchemaDerivedAlgebraicIndexAlloc(alloc, table_name, index_json, table.schema_json) catch |err| switch (err) {
            error.InvalidCreateTableRequest, error.UnsupportedCreateTableRequest => return error.InvalidIndexRequest,
            else => return error.InternalFailure,
        };
        defer alloc.free(expanded_index_json);
        const normalized_index_json = normalizeServerlessCreateIndexConfig(
            alloc,
            index_name,
            expanded_index_json,
            .{
                .io = self.io,
                .remote_content = self.remote_content,
            },
        ) catch |err| switch (err) {
            error.InvalidCreateTableRequest, error.UnsupportedCreateTableRequest => return error.InvalidIndexRequest,
            error.EmbeddingProbeUnavailable => return error.ProbeUnavailable,
            error.ResourceLimitExceeded => return error.ResourceLimitExceeded,
            error.MemoryBudgetExceeded => return error.MemoryBudgetExceeded,
            error.InferenceEndpointAccessDenied => return error.InferenceEndpointAccessDenied,
            error.ModelNotFound => return error.ModelNotFound,
            else => return error.InternalFailure,
        };
        defer alloc.free(normalized_index_json);
        table_writes.validateIndexConfigWithOptions(alloc, index_name, normalized_index_json, .{
            .io = self.io,
            .remote_content = self.remote_content,
        }) catch |err| switch (err) {
            error.InvalidCreateTableRequest, error.UnsupportedCreateTableRequest => return error.InvalidIndexRequest,
            error.EmbeddingProbeUnavailable => return error.ProbeUnavailable,
            error.ResourceLimitExceeded => return error.ResourceLimitExceeded,
            error.MemoryBudgetExceeded => return error.MemoryBudgetExceeded,
            error.InferenceEndpointAccessDenied => return error.InferenceEndpointAccessDenied,
            error.ModelNotFound => return error.ModelNotFound,
            else => return error.InternalFailure,
        };
        const next_indexes_json = indexes_api.addIndexToTableIndexesJson(alloc, table.indexes_json, index_name, normalized_index_json) catch |err| switch (err) {
            error.InvalidTableIndexMetadata, error.InvalidCreateIndexRequest => return error.InvalidIndexRequest,
            else => return error.InternalFailure,
        };
        defer alloc.free(next_indexes_json);
        const response_body = indexes_api.encodeCreatedIndexConfig(alloc, index_name, normalized_index_json) catch return error.InternalFailure;
        errdefer alloc.free(response_body);
        validateServerlessIndexCatalog(alloc, next_indexes_json) catch |err| switch (err) {
            error.UnsupportedCreateTableRequest, error.UnsupportedGraphMetricRefreshMode, error.InvalidTableIndexMetadata, error.InvalidServerlessEnrichment, error.UnsupportedServerlessEnrichment => return error.InvalidIndexRequest,
            error.GraphMetricConfigurationLimitExceeded => return error.GraphMetricConfigurationLimitExceeded,
            error.UnsupportedServerlessArtifactIndexSources => return error.UnsupportedArtifactIndexSources,
            else => return error.InternalFailure,
        };
        request.ensureActive() catch |err| switch (err) {
            error.Canceled => return error.Canceled,
            error.DeadlineExceeded => return error.DeadlineExceeded,
            else => unreachable,
        };
        const updated = self.catalog.setTableDefinition(
            table_name,
            table.schema_json,
            table.read_schema_json,
            next_indexes_json,
        ) catch return error.InternalFailure;
        if (!updated) return error.NotFound;
        return response_body;
    }

    fn executePublicTableDeleteIndex(
        ptr: *anyopaque,
        alloc: Allocator,
        table_name: []const u8,
        index_name: []const u8,
        request: api_operation.RequestContext,
    ) public_table_http.TableApi.ExecuteDeleteIndexError!void {
        const self: *HttpHandler = @ptrCast(@alignCast(ptr));
        if (self.runtime_status.role == .query_only) return error.MethodNotAllowed;
        var table = (self.catalog.getTableAlloc(self.alloc, table_name) catch return error.InternalFailure) orelse return error.NotFound;
        defer table.deinit(self.alloc);
        if (@import("../../api/relational_index/mutation.zig").contains(alloc, table.schema_json, index_name) catch return error.InternalFailure) return error.MethodNotAllowed;

        const next_indexes_json = (indexes_api.removeIndexFromTableIndexesJson(alloc, table.indexes_json, index_name) catch return error.InternalFailure) orelse {
            return error.NotFound;
        };
        defer alloc.free(next_indexes_json);
        request.ensureActive() catch |err| switch (err) {
            error.Canceled => return error.Canceled,
            error.DeadlineExceeded => return error.DeadlineExceeded,
            else => unreachable,
        };
        const updated = self.catalog.setTableDefinition(
            table_name,
            table.schema_json,
            table.read_schema_json,
            next_indexes_json,
        ) catch return error.InternalFailure;
        if (!updated) return error.NotFound;
    }

    fn allocLatestDocumentsAlloc(self: *HttpHandler, namespace: []const u8) ![]query_materializer.Document {
        var status = try self.catalog.buildStatus(namespace);
        defer status.deinit(self.alloc);

        if (status.head_version == 0) {
            const records = try self.api.wal.readFromAlloc(namespace, 1);
            defer wal_mod.freeRecords(self.alloc, records);
            const tail = try allocTailMutations(self.alloc, records);
            defer freeQueryMutations(self.alloc, tail);
            if (tail.len == 0) return try self.alloc.alloc(query_materializer.Document, 0);
            const overlay = try allocTailMaterializerMutations(self.alloc, tail);
            defer freeMaterializerMutations(self.alloc, overlay);
            return try query_materializer.materializeWithBodiesAlloc(self.alloc, &.{}, overlay, .{ .artifacts = self.api.builder.artifacts, .namespace = namespace });
        }

        var session = try self.query.openHeadSession(namespace);
        defer session.deinit();
        const published = try self.allocPublishedDocumentsAlloc(&session);
        errdefer query_materializer.freeDocuments(self.alloc, published);

        const records = try self.api.wal.readFromAlloc(namespace, session.manifest.wal_end_lsn + 1);
        defer wal_mod.freeRecords(self.alloc, records);
        const tail = try allocTailMutations(self.alloc, records);
        defer freeQueryMutations(self.alloc, tail);
        if (tail.len == 0) return published;

        const overlay = try allocTailMaterializerMutations(self.alloc, tail);
        defer freeMaterializerMutations(self.alloc, overlay);
        const materialized = try query_materializer.materializeWithBodiesAlloc(self.alloc, published, overlay, .{ .artifacts = session.artifacts, .namespace = session.namespace(), .cancellation = session.readCancellation() });
        query_materializer.freeDocuments(self.alloc, published);
        return materialized;
    }
};

fn allocTailMaterializerMutations(alloc: Allocator, tail: []const query_types.QueryTailMutation) ![]query_materializer.Mutation {
    const mutations = try alloc.alloc(query_materializer.Mutation, tail.len);
    errdefer alloc.free(mutations);

    var initialized: usize = 0;
    errdefer freeMaterializerMutations(alloc, mutations[0..initialized]);

    for (tail, 0..) |entry, idx| {
        mutations[idx] = .{
            .lsn = entry.lsn,
            .timestamp_ns = entry.timestamp_ns,
            .kind = entry.kind,
            .doc_id = try alloc.dupe(u8, entry.doc_id),
            .body = if (entry.body) |body| try alloc.dupe(u8, body) else null,
        };
        initialized += 1;
    }
    return mutations;
}

fn currentTimeNs() u64 {
    return platform_time.monotonicNs();
}

fn sleepNs(duration_ns: u64) void {
    var req = std.posix.timespec{
        .sec = @intCast(duration_ns / std.time.ns_per_s),
        .nsec = @intCast(duration_ns % std.time.ns_per_s),
    };
    while (true) switch (std.posix.errno(std.posix.system.nanosleep(&req, &req))) {
        .SUCCESS => return,
        .INTR => continue,
        else => return,
    };
}

fn findMaterializedDocumentBody(docs: []const query_materializer.Document, doc_id: []const u8) ?[]const u8 {
    for (docs) |doc| {
        if (std.mem.eql(u8, doc.doc_id, doc_id)) return doc.body;
    }
    return null;
}

const PatternDocumentFilterContext = struct {
    alloc: Allocator,
    documents: *PublicGraphRequestCache,
    cache: *db_query_graph.PreparedPatternFilterCache,
    source_table: []const u8,
};

const ServerlessGraphAdmissionContext = struct {
    filter_ctx: *PatternDocumentFilterContext,
    filter: graph_pattern_mod.NodeFilter,
};

const AdmittedAdjacencyReader = struct {
    allocation: graph_work_budget_mod.RetainedAllocator,
    reader: graph_segment_mod.AdjacencyReader,

    fn translate(self: *@This(), err: anyerror) anyerror {
        if (err == error.OutOfMemory and self.allocation.denied) return error.QueryCandidateBudgetExceeded;
        if (err == error.GraphMetricBuildBudgetExceeded) return error.GraphTraversalQueryBudgetExceeded;
        return err;
    }
};

const CachedPublicGraphSegment = struct {
    index_name: []u8,
    segment: graph_segment_mod.Segment = .{ .adjacencies = &.{} },
    adjacency_index: graph_segment_mod.AdjacencyIndex = .{},
    paged: ?*AdmittedAdjacencyReader = null,
    /// Canonical edge metadata aligned with segment.neighbor_tables. Building
    /// it once avoids serializing the same table qualifier for every edge scan
    /// and clone in a request.
    neighbor_table_metadata: [][]u8 = &.{},

    fn edgeMetadata(self: @This(), edge: graph_segment_mod.Edge) ?[]const u8 {
        const table_id = edge.neighbor_table_id orelse return null;
        if (self.paged) |paged| if (paged.reader.dynamicTableMetadata(table_id)) |metadata| return metadata;
        if (table_id >= self.neighbor_table_metadata.len) return null;
        return self.neighbor_table_metadata[table_id];
    }
};

const PublicDocumentArtifactBody = struct {
    artifact_index: usize,
    offset: u64,
    len: u32,
};

const PublicDocumentBodyPrefetch = struct {
    document_index: usize,
    locator: PublicDocumentArtifactBody,

    fn lessThan(_: void, lhs: @This(), rhs: @This()) bool {
        if (lhs.locator.artifact_index != rhs.locator.artifact_index)
            return lhs.locator.artifact_index < rhs.locator.artifact_index;
        if (lhs.locator.offset != rhs.locator.offset)
            return lhs.locator.offset < rhs.locator.offset;
        return lhs.document_index < rhs.document_index;
    }
};

fn deduplicateSortedDocumentPrefetches(
    locators: []PublicDocumentBodyPrefetch,
) []PublicDocumentBodyPrefetch {
    if (locators.len < 2) return locators;
    var unique_count: usize = 1;
    for (locators[1..]) |candidate| {
        if (candidate.document_index == locators[unique_count - 1].document_index) continue;
        locators[unique_count] = candidate;
        unique_count += 1;
    }
    return locators[0..unique_count];
}

const PublicDocumentRefsAllocation = struct {
    items: []PublicDocumentRef,
    retained_bytes: usize,
};

const BudgetedMutationOverlay = struct {
    items: []query_materializer.Mutation,
    lease: graph_work_budget_mod.RetainedLease,

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        freeMaterializerMutations(alloc, self.items);
        self.lease.deinit();
        self.* = undefined;
    }
};

const PublicDocumentBody = union(enum) {
    artifact: PublicDocumentArtifactBody,
    fact: document_facts_reader.Fact,
    owned: []u8,
    cached: []const u8,
    deleted,
    moved,
};

/// Request-owned identity plus a lazy body locator. The exact anchor relation
/// retains IDs and locations, not every stored document body.
const PublicDocumentRef = struct {
    doc_id: []u8,
    body: PublicDocumentBody,
    last_lsn: u64,
    last_timestamp_ns: u64,

    pub fn deinit(self: *PublicDocumentRef, alloc: Allocator) void {
        switch (self.body) {
            .owned => |body| {
                alloc.free(self.doc_id);
                alloc.free(body);
            },
            .artifact, .fact, .cached, .deleted => alloc.free(self.doc_id),
            .moved => {},
        }
        self.* = undefined;
    }
};

fn freePublicDocumentRefs(alloc: Allocator, docs: []PublicDocumentRef) void {
    for (docs) |*doc| doc.deinit(alloc);
    alloc.free(docs);
}

fn lessPublicDocumentRef(_: void, lhs: PublicDocumentRef, rhs: PublicDocumentRef) bool {
    return std.mem.order(u8, lhs.doc_id, rhs.doc_id) == .lt;
}

/// Immutable published data and compiled node filters are request resources.
/// Keep one copy per source snapshot/index so named MATCH operations share
/// decoding and materialization costs while their execution remains ordered.
const PublicGraphRequestCache = struct {
    handler: *HttpHandler,
    session: *query_mod.QuerySession,
    work_budget: *graph_pattern_mod.WorkBudget,
    retained_lease: graph_work_budget_mod.RetainedLease,
    published_documents: ?[]PublicDocumentRef = null,
    published_document_index: std.StringHashMapUnmanaged(usize) = .empty,
    published_body_blocks: std.ArrayListUnmanaged([]u8) = .empty,
    segments: std.ArrayListUnmanaged(CachedPublicGraphSegment) = .empty,
    filter_cache: db_query_graph.PreparedPatternFilterCache,
    graph_read_remaining: u64 = 512 * 1024 * 1024,
    facts_reader: ?*document_facts_reader.Reader = null,
    facts_allocation: graph_work_budget_mod.RetainedAllocator = undefined,
    facts_bodies: std.StringHashMapUnmanaged([]u8) = .empty,

    fn init(
        handler: *HttpHandler,
        session: *query_mod.QuerySession,
        work_budget: *graph_pattern_mod.WorkBudget,
    ) PublicGraphRequestCache {
        return .{
            .handler = handler,
            .session = session,
            .work_budget = work_budget,
            .retained_lease = .{ .budget = work_budget },
            .filter_cache = db_query_graph.PreparedPatternFilterCache.init(handler.alloc),
        };
    }

    pub fn deinit(self: *PublicGraphRequestCache) void {
        if (self.facts_reader) |reader| {
            const alloc = self.facts_allocation.allocator();
            var bodies = self.facts_bodies.iterator();
            while (bodies.next()) |entry| {
                alloc.free(entry.key_ptr.*);
                alloc.free(entry.value_ptr.*);
            }
            self.facts_bodies.deinit(alloc);
            reader.destroy();
            std.debug.assert(self.facts_allocation.live_bytes == 0);
        }
        self.filter_cache.deinit();
        self.published_document_index.deinit(self.handler.alloc);
        if (self.published_documents) |docs| freePublicDocumentRefs(self.handler.alloc, docs);
        for (self.published_body_blocks.items) |block| self.handler.alloc.free(block);
        self.published_body_blocks.deinit(self.handler.alloc);
        for (self.segments.items) |*entry| {
            if (entry.paged) |paged| {
                paged.reader.deinit();
                std.debug.assert(paged.allocation.live_bytes == 0);
                self.handler.alloc.destroy(paged);
            }
            self.handler.alloc.free(entry.index_name);
            entry.adjacency_index.deinit(self.handler.alloc);
            for (entry.neighbor_table_metadata) |metadata| self.handler.alloc.free(metadata);
            if (entry.neighbor_table_metadata.len > 0)
                self.handler.alloc.free(entry.neighbor_table_metadata);
            graph_segment_mod.freeSegment(self.handler.alloc, &entry.segment);
        }
        self.segments.deinit(self.handler.alloc);
        self.retained_lease.deinit();
        self.* = undefined;
    }

    fn reserveRetained(self: *PublicGraphRequestCache, additional: usize) !void {
        const total = std.math.add(usize, self.retained_lease.bytes, additional) catch
            return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes);
        try self.retained_lease.resize(total);
    }

    fn ensureRetainedListCapacity(
        self: *PublicGraphRequestCache,
        comptime T: type,
        list: *std.ArrayListUnmanaged(T),
        required_capacity: usize,
    ) !void {
        if (required_capacity <= list.capacity) return;
        const replaced_bytes = std.math.mul(usize, list.capacity, @sizeOf(T)) catch
            return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes);
        const replacement_bytes = std.math.mul(usize, required_capacity, @sizeOf(T)) catch
            return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes);
        var replacement = try self.retained_lease.reserveReplacement(replaced_bytes, replacement_bytes);
        defer replacement.deinit();
        try list.ensureTotalCapacityPrecise(self.handler.alloc, required_capacity);
        replacement.commit();
    }

    fn documents(self: *PublicGraphRequestCache) ![]const PublicDocumentRef {
        return self.documentsImpl() catch |err| {
            if (err == error.OutOfMemory and self.facts_reader != null and self.facts_allocation.denied) return error.QueryCandidateBudgetExceeded;
            return err;
        };
    }

    fn documentsImpl(self: *PublicGraphRequestCache) ![]const PublicDocumentRef {
        if (self.published_documents == null) {
            self.published_documents = try self.allocPublishedDocumentRefs();
            const docs = self.published_documents.?;
            const capacity = std.math.cast(std.StringHashMapUnmanaged(usize).Size, docs.len) orelse
                return error.QueryCandidateBudgetExceeded;
            const map_capacity = graph_work_budget_mod.hashMapCapacityForCount(
                docs.len,
                std.hash_map.default_max_load_percentage,
            ) catch return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes);
            const map_bytes = graph_work_budget_mod.hashMapRetainedBytes([]const u8, usize, map_capacity) catch
                return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes);
            try self.reserveRetained(map_bytes);
            try self.published_document_index.ensureTotalCapacity(self.handler.alloc, capacity);
            for (docs, 0..) |doc, idx| {
                const gop = self.published_document_index.getOrPutAssumeCapacity(doc.doc_id);
                if (gop.found_existing) return error.InvalidDocumentSegment;
                gop.value_ptr.* = idx;
            }
        }
        return self.published_documents.?;
    }

    fn factsReader(self: *PublicGraphRequestCache) !?*document_facts_reader.Reader {
        if (self.facts_reader) |reader| return reader;
        if (self.session.findArtifactIndex(.document_facts) == null) return null;
        self.facts_allocation = .{ .backing = self.handler.alloc, .budget = self.work_budget };
        self.facts_reader = document_facts_reader.Reader.create(self.facts_allocation.allocator(), self.session, &self.graph_read_remaining) catch |err| {
            if (err == error.OutOfMemory and self.facts_allocation.denied) return error.QueryCandidateBudgetExceeded;
            return err;
        };
        return self.facts_reader;
    }

    fn allocFactsDocumentRefs(self: *PublicGraphRequestCache, reader: *document_facts_reader.Reader) ![]PublicDocumentRef {
        const alloc = self.handler.alloc;
        const count = std.math.cast(usize, reader.root.document_count) orelse return error.QueryCandidateBudgetExceeded;
        const prior = self.retained_lease.bytes;
        try self.reserveRetained(try std.math.mul(usize, count, @sizeOf(PublicDocumentRef)));
        errdefer self.retained_lease.resize(prior) catch unreachable;
        const out = try alloc.alloc(PublicDocumentRef, count);
        errdefer alloc.free(out);
        var initialized: usize = 0;
        errdefer for (out[0..initialized]) |*doc| doc.deinit(alloc);
        var cursor = try @import("../graph_segment/page_tree.zig").Cursor.init(reader.alloc, reader.cache.store(), reader.root.page, "", null);
        defer cursor.deinit();
        while (try cursor.next()) |record| {
            if (initialized == count) return error.InvalidDocumentFactsRoot;
            const fact = try @import("../build/document_facts.zig").decodeRecord(record);
            try self.reserveRetained(record.key.len);
            out[initialized] = .{ .doc_id = try alloc.dupe(u8, record.key), .body = .{ .fact = fact }, .last_lsn = fact.last_lsn, .last_timestamp_ns = fact.last_timestamp_ns };
            initialized += 1;
        }
        if (initialized != count) return error.InvalidDocumentFactsRoot;
        return out;
    }

    fn documentBody(self: *PublicGraphRequestCache, doc_id: []const u8) !?[]const u8 {
        return self.documentBodyImpl(doc_id) catch |err| {
            if (err == error.OutOfMemory and self.facts_reader != null and self.facts_allocation.denied) return error.QueryCandidateBudgetExceeded;
            return err;
        };
    }

    fn documentBodyImpl(self: *PublicGraphRequestCache, doc_id: []const u8) !?[]const u8 {
        if (try self.factsReader()) |reader| {
            if (self.facts_bodies.get(doc_id)) |body| return body;
            const fact = try reader.lookup(doc_id) orelse return null;
            const alloc = self.facts_allocation.allocator();
            const body = try reader.readBodyAlloc(fact);
            errdefer alloc.free(body);
            const id = try alloc.dupe(u8, doc_id);
            errdefer alloc.free(id);
            try self.facts_bodies.put(alloc, id, body);
            return body;
        }
        _ = try self.documents();
        const idx = self.published_document_index.get(doc_id) orelse return null;
        const doc = &self.published_documents.?[idx];
        switch (doc.body) {
            .owned => |body| return body,
            .cached => |body| return body,
            .deleted, .moved => return null,
            .fact => unreachable, // facts are routed through the point reader above
            .artifact => |locator| {
                try self.reserveRetained(locator.len);
                const body = self.session.fetchArtifactRangeAlloc(
                    locator.artifact_index,
                    locator.offset,
                    locator.len,
                ) catch |err| {
                    self.retained_lease.resize(self.retained_lease.bytes - locator.len) catch unreachable;
                    return err;
                };
                if (body.len != locator.len) {
                    self.handler.alloc.free(body);
                    self.retained_lease.resize(self.retained_lease.bytes - locator.len) catch unreachable;
                    return error.InvalidDocumentSegment;
                }
                doc.body = .{ .owned = body };
                return body;
            },
        }
    }

    fn prefetchDocumentBodies(
        self: *PublicGraphRequestCache,
        docs: []const PublicDocumentRef,
        filter_prefix: []const u8,
    ) !void {
        const max_coalesced_bytes: usize = 4 * 1024 * 1024;
        const max_gap_bytes: u64 = 64 * 1024;
        var pending_count: usize = 0;
        for (docs) |candidate| {
            if (self.pendingDocumentBodyPrefetch(candidate, filter_prefix) != null) pending_count += 1;
        }
        const locator_bytes = std.math.mul(usize, pending_count, @sizeOf(PublicDocumentBodyPrefetch)) catch
            return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes);
        var locator_lease = try graph_work_budget_mod.RetainedLease.init(self.work_budget, locator_bytes);
        defer locator_lease.deinit();
        const locators = try self.handler.alloc.alloc(PublicDocumentBodyPrefetch, pending_count);
        defer self.handler.alloc.free(locators);
        var locator_count: usize = 0;
        for (docs) |candidate| {
            if (self.pendingDocumentBodyPrefetch(candidate, filter_prefix)) |pending| {
                locators[locator_count] = pending;
                locator_count += 1;
            }
        }
        std.debug.assert(locator_count == pending_count);
        stable_sort.sort(PublicDocumentBodyPrefetch, locators[0..locator_count], {}, PublicDocumentBodyPrefetch.lessThan);
        locator_count = deduplicateSortedDocumentPrefetches(locators[0..locator_count]).len;

        var cursor: usize = 0;
        while (cursor < locator_count) {
            const first_locator = locators[cursor].locator;
            var end_cursor = cursor + 1;
            var range_end = std.math.add(u64, first_locator.offset, first_locator.len) catch
                return error.InvalidDocumentSegment;
            while (end_cursor < locator_count) : (end_cursor += 1) {
                const next_locator = locators[end_cursor].locator;
                if (next_locator.artifact_index != first_locator.artifact_index or next_locator.offset < range_end) break;
                const gap = next_locator.offset - range_end;
                const next_end = std.math.add(u64, next_locator.offset, next_locator.len) catch
                    return error.InvalidDocumentSegment;
                const total_len = next_end - first_locator.offset;
                if (gap > max_gap_bytes or total_len > max_coalesced_bytes) break;
                range_end = next_end;
            }
            const range_len_u64 = range_end - first_locator.offset;
            const range_len = std.math.cast(usize, range_len_u64) orelse return error.InvalidDocumentSegment;
            try self.ensureRetainedListCapacity(
                []u8,
                &self.published_body_blocks,
                self.published_body_blocks.items.len + 1,
            );
            try self.reserveRetained(range_len);
            const block = self.session.fetchArtifactRangeAlloc(
                first_locator.artifact_index,
                first_locator.offset,
                range_len,
            ) catch |err| {
                self.retained_lease.resize(self.retained_lease.bytes - range_len) catch unreachable;
                return err;
            };
            if (block.len != range_len) {
                self.handler.alloc.free(block);
                self.retained_lease.resize(self.retained_lease.bytes - range_len) catch unreachable;
                return error.InvalidDocumentSegment;
            }
            self.published_body_blocks.appendAssumeCapacity(block);
            for (locators[cursor..end_cursor]) |candidate| {
                const doc = &self.published_documents.?[candidate.document_index];
                const locator = switch (doc.body) {
                    .artifact => |value| value,
                    .owned, .fact, .cached, .deleted, .moved => continue,
                };
                if (locator.artifact_index != first_locator.artifact_index or locator.offset < first_locator.offset)
                    continue;
                const local_start = std.math.cast(usize, locator.offset - first_locator.offset) orelse
                    return error.InvalidDocumentSegment;
                const local_end = std.math.add(usize, local_start, locator.len) catch
                    return error.InvalidDocumentSegment;
                if (local_end > block.len) return error.InvalidDocumentSegment;
                doc.body = .{ .cached = block[local_start..local_end] };
            }
            cursor = end_cursor;
        }
    }

    fn pendingDocumentBodyPrefetch(
        self: *PublicGraphRequestCache,
        candidate: PublicDocumentRef,
        filter_prefix: []const u8,
    ) ?PublicDocumentBodyPrefetch {
        if (filter_prefix.len > 0 and !std.mem.startsWith(u8, candidate.doc_id, filter_prefix)) return null;
        const document_index = self.published_document_index.get(candidate.doc_id) orelse return null;
        const locator = switch (self.published_documents.?[document_index].body) {
            .artifact => |value| value,
            .owned, .fact, .cached, .deleted, .moved => return null,
        };
        return .{ .document_index = document_index, .locator = locator };
    }

    fn allocPublishedDocumentRefs(self: *PublicGraphRequestCache) ![]PublicDocumentRef {
        if (try self.factsReader()) |reader| return self.allocFactsDocumentRefs(reader);
        const base_allocation = blk: {
            for (0..self.session.artifactCount()) |artifact_index| {
                const artifact_ref = self.session.artifactRef(artifact_index) orelse continue;
                if (artifact_ref.kind != .document_segment) continue;
                break :blk try self.allocDocumentArtifactRefs(artifact_index, artifact_ref);
            }
            break :blk PublicDocumentRefsAllocation{
                .items = try self.handler.alloc.alloc(PublicDocumentRef, 0),
                .retained_bytes = 0,
            };
        };
        var base = base_allocation.items;
        var base_retained_bytes = base_allocation.retained_bytes;
        errdefer freePublicDocumentRefs(self.handler.alloc, base);
        errdefer if (base_retained_bytes > 0)
            self.retained_lease.resize(self.retained_lease.bytes - base_retained_bytes) catch unreachable;

        var mutation_overlay = try self.allocBudgetedMutationOverlay();
        defer mutation_overlay.deinit(self.handler.alloc);
        if (mutation_overlay.items.len == 0) {
            base_retained_bytes = 0;
            return base;
        }
        const mutations = mutation_overlay.items;
        const application_peak_bytes = try self.mutationApplicationPeakBytes(base.len, mutations);
        var application_lease = try graph_work_budget_mod.RetainedLease.init(self.work_budget, application_peak_bytes);
        defer application_lease.deinit();

        var slots = std.ArrayListUnmanaged(PublicDocumentRef){
            .items = base,
            .capacity = base.len,
            .pointer_stability = .{},
        };
        base = &.{};
        defer {
            for (slots.items) |*slot| slot.deinit(self.handler.alloc);
            slots.deinit(self.handler.alloc);
        }
        var slot_by_id = std.StringHashMapUnmanaged(usize).empty;
        defer slot_by_id.deinit(self.handler.alloc);
        const slot_capacity = std.math.add(usize, slots.items.len, mutations.len) catch
            return error.QueryCandidateBudgetExceeded;
        try slots.ensureTotalCapacityPrecise(self.handler.alloc, slot_capacity);
        try slot_by_id.ensureTotalCapacity(self.handler.alloc, @intCast(slot_capacity));
        for (slots.items, 0..) |slot, idx| {
            const gop = slot_by_id.getOrPutAssumeCapacity(slot.doc_id);
            if (gop.found_existing) return error.InvalidDocumentSegment;
            gop.value_ptr.* = idx;
        }

        for (mutations) |mutation| {
            const idx = slot_by_id.get(mutation.doc_id) orelse blk: {
                const doc_id = try self.handler.alloc.dupe(u8, mutation.doc_id);
                errdefer self.handler.alloc.free(doc_id);
                slots.appendAssumeCapacity(.{
                    .doc_id = doc_id,
                    .body = .deleted,
                    .last_lsn = 0,
                    .last_timestamp_ns = 0,
                });
                const new_idx = slots.items.len - 1;
                const gop = slot_by_id.getOrPutAssumeCapacity(slots.items[new_idx].doc_id);
                std.debug.assert(!gop.found_existing);
                gop.value_ptr.* = new_idx;
                break :blk new_idx;
            };
            var slot = &slots.items[idx];
            if (mutation.lsn < slot.last_lsn or
                (mutation.lsn == slot.last_lsn and mutation.timestamp_ns < slot.last_timestamp_ns)) continue;
            const next_body: PublicDocumentBody = switch (mutation.kind) {
                .checkpoint => resolved: {
                    var no_writes: u64 = 0;
                    var pages = @import("../graph_segment/page_store.zig").PageStore{ .domain = @import("../graph_segment/page_store.zig").PageStore.namespaceDomain(self.session.namespace()), .artifacts = self.session.artifacts, .cancellation = self.session.readCancellation(), .remaining_read_bytes = &self.graph_read_remaining, .remaining_write_bytes = &no_writes };
                    break :resolved .{ .owned = try @import("../build/document_facts.zig").resolveCheckpointBodyAlloc(self.handler.alloc, &pages, mutation.body orelse return error.InvalidDocumentBody) };
                },
                .upsert => .{ .owned = try self.handler.alloc.dupe(u8, mutation.body orelse "") },
                .catalog => continue,
                .enriched, .prepared => .{ .owned = try self.handler.alloc.dupe(u8, (try @import("../build/document_facts.zig").parseEnrichedBody(mutation.body orelse return error.InvalidDocumentBody)).body) },
                .delete => .deleted,
            };
            switch (slot.body) {
                .owned => |body| self.handler.alloc.free(body),
                .artifact, .fact, .cached, .deleted, .moved => {},
            }
            slot.body = next_body;
            slot.last_lsn = mutation.lsn;
            slot.last_timestamp_ns = mutation.timestamp_ns;
        }

        var live_count: usize = 0;
        for (slots.items) |slot| switch (slot.body) {
            .deleted, .moved => {},
            .artifact, .fact, .owned, .cached => live_count += 1,
        };
        var out_bytes = std.math.mul(usize, live_count, @sizeOf(PublicDocumentRef)) catch
            return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes);
        for (slots.items) |slot| switch (slot.body) {
            .deleted, .moved => {},
            .artifact, .fact, .cached => out_bytes = std.math.add(usize, out_bytes, slot.doc_id.len) catch
                return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes),
            .owned => |body| {
                out_bytes = std.math.add(usize, out_bytes, slot.doc_id.len) catch
                    return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes);
                out_bytes = std.math.add(usize, out_bytes, body.len) catch
                    return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes);
            },
        };
        const before_out = self.retained_lease.bytes;
        try self.reserveRetained(out_bytes);
        errdefer self.retained_lease.resize(before_out) catch unreachable;
        const out = try self.handler.alloc.alloc(PublicDocumentRef, live_count);
        var out_idx: usize = 0;
        errdefer {
            for (out[0..out_idx]) |*doc| doc.deinit(self.handler.alloc);
            self.handler.alloc.free(out);
        }
        for (slots.items) |*slot| {
            switch (slot.body) {
                .deleted, .moved => continue,
                .artifact, .fact, .owned, .cached => {},
            }
            out[out_idx] = slot.*;
            slot.body = .moved;
            out_idx += 1;
        }
        stable_sort.sort(PublicDocumentRef, out, {}, lessPublicDocumentRef);
        try self.retained_lease.resize(self.retained_lease.bytes - base_retained_bytes);
        base_retained_bytes = 0;
        return out;
    }

    /// Decode the mutation tail under one lease that follows its actual live
    /// allocation shape. The lease grows before each fetch, decode, list
    /// reallocation, and copy, then contracts as transient owners are freed.
    fn allocBudgetedMutationOverlay(self: *PublicGraphRequestCache) !BudgetedMutationOverlay {
        var lease = graph_work_budget_mod.RetainedLease{ .budget = self.work_budget };
        errdefer lease.deinit();
        var mutations = std.ArrayListUnmanaged(query_materializer.Mutation).empty;
        errdefer {
            for (mutations.items) |mutation| {
                self.handler.alloc.free(@constCast(mutation.doc_id));
                if (mutation.body) |body| self.handler.alloc.free(@constCast(body));
            }
            mutations.deinit(self.handler.alloc);
        }
        var copied_bytes: usize = 0;
        for (0..self.session.artifactCount()) |artifact_index| {
            const artifact_ref = self.session.artifactRef(artifact_index) orelse continue;
            if (artifact_ref.kind != .mutation_segment) continue;
            const artifact_bytes = std.math.cast(usize, artifact_ref.byte_len) orelse
                return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes);
            const owned_before = std.math.add(
                usize,
                std.math.mul(usize, mutations.capacity, @sizeOf(query_materializer.Mutation)) catch
                    return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes),
                copied_bytes,
            ) catch return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes);
            try lease.resize(std.math.add(usize, owned_before, artifact_bytes) catch
                return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes));
            var retained_after = owned_before;
            {
                const contents = try self.session.fetchArtifactAlloc(artifact_index);
                defer self.handler.alloc.free(contents);
                if (contents.len != artifact_bytes) return error.InvalidSegment;

                const header = try segment_mod.decodeHeader(contents);
                const decoded_struct_bytes = std.math.mul(usize, header.count, @sizeOf(segment_mod.Entry)) catch
                    return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes);
                const wire_fixed_entry_bytes: usize = 8 + 8 + 1 + 4 + 4;
                const encoded_fixed_bytes = std.math.mul(usize, header.count, wire_fixed_entry_bytes) catch
                    return error.InvalidSegment;
                const minimum_bytes = std.math.add(usize, segment_mod.header_len, encoded_fixed_bytes) catch
                    return error.InvalidSegment;
                if (minimum_bytes > contents.len) return error.InvalidSegment;
                const variable_bytes = contents.len - minimum_bytes;
                const decoded_bytes = std.math.add(usize, decoded_struct_bytes, variable_bytes) catch
                    return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes);
                try lease.resize(std.math.add(
                    usize,
                    std.math.add(usize, owned_before, artifact_bytes) catch
                        return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes),
                    decoded_bytes,
                ) catch return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes));
                const entries = try segment_mod.decodeAlloc(self.handler.alloc, contents);
                defer segment_mod.freeEntries(self.handler.alloc, entries);

                const required_capacity = std.math.add(usize, mutations.items.len, entries.len) catch
                    return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes);
                const new_array_bytes = std.math.mul(usize, required_capacity, @sizeOf(query_materializer.Mutation)) catch
                    return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes);
                // During list growth both the old and new arrays may be live. The
                // decoded strings and their copied owners also overlap briefly.
                try lease.resize(std.math.add(
                    usize,
                    std.math.add(
                        usize,
                        std.math.add(usize, owned_before, artifact_bytes) catch
                            return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes),
                        decoded_bytes,
                    ) catch return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes),
                    std.math.add(usize, new_array_bytes, variable_bytes) catch
                        return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes),
                ) catch return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes));
                try mutations.ensureTotalCapacityPrecise(self.handler.alloc, required_capacity);
                for (entries) |entry| {
                    const doc_id = try self.handler.alloc.dupe(u8, entry.doc_id);
                    errdefer self.handler.alloc.free(doc_id);
                    const body = if (entry.body) |value| try self.handler.alloc.dupe(u8, value) else null;
                    errdefer if (body) |value| self.handler.alloc.free(value);
                    mutations.appendAssumeCapacity(.{
                        .lsn = entry.lsn,
                        .timestamp_ns = entry.timestamp_ns,
                        .kind = entry.kind,
                        .doc_id = doc_id,
                        .body = body,
                    });
                    copied_bytes = std.math.add(usize, copied_bytes, doc_id.len) catch unreachable;
                    if (body) |value| copied_bytes = std.math.add(usize, copied_bytes, value.len) catch unreachable;
                }
                retained_after = std.math.add(
                    usize,
                    std.math.mul(usize, mutations.capacity, @sizeOf(query_materializer.Mutation)) catch unreachable,
                    copied_bytes,
                ) catch unreachable;
            }
            try lease.resize(retained_after);
        }
        const items = try mutations.toOwnedSlice(self.handler.alloc);
        return .{ .items = items, .lease = lease };
    }

    fn mutationApplicationPeakBytes(
        self: *PublicGraphRequestCache,
        base_count: usize,
        mutations: []const query_materializer.Mutation,
    ) !usize {
        const slot_count = std.math.add(usize, base_count, mutations.len) catch
            return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes);
        const map_capacity = graph_work_budget_mod.hashMapCapacityForCount(
            slot_count,
            std.hash_map.default_max_load_percentage,
        ) catch return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes);
        var bytes = std.math.mul(usize, slot_count, @sizeOf(PublicDocumentRef)) catch
            return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes);
        bytes = std.math.add(
            usize,
            bytes,
            graph_work_budget_mod.hashMapRetainedBytes([]const u8, usize, map_capacity) catch
                return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes),
        ) catch return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes);
        for (mutations) |mutation| {
            bytes = std.math.add(usize, bytes, mutation.doc_id.len) catch
                return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes);
            if (mutation.body) |body| bytes = std.math.add(usize, bytes, body.len) catch
                return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes);
        }
        return bytes;
    }

    fn allocDocumentArtifactRefs(
        self: *PublicGraphRequestCache,
        artifact_index: usize,
        artifact_ref: manifest_mod.ArtifactRef,
    ) !PublicDocumentRefsAllocation {
        if (artifact_ref.byte_len < 12) return error.InvalidDocumentSegment;
        const initial_len: usize = @intCast(@min(artifact_ref.byte_len, document_segment_mod.header_len));
        var header_lease = try graph_work_budget_mod.RetainedLease.init(self.work_budget, initial_len);
        defer header_lease.deinit();
        const header_bytes = try self.session.fetchArtifactRangeAlloc(artifact_index, 0, initial_len);
        defer self.handler.alloc.free(header_bytes);
        const header = try document_segment_mod.decodeHeader(header_bytes);

        const directory_len = try header.indexedBytes();
        if (@as(u64, directory_len) > artifact_ref.byte_len) return error.InvalidDocumentSegment;
        const identity_bytes = header.identityBytes() catch return error.InvalidDocumentSegment;
        const transient_bytes = std.math.add(
            usize,
            directory_len,
            std.math.add(
                usize,
                std.math.mul(
                    usize,
                    header.count,
                    @sizeOf(document_segment_mod.IndexEntry),
                ) catch
                    return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes),
                identity_bytes,
            ) catch
                return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes),
        ) catch return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes);
        var directory_lease = try graph_work_budget_mod.RetainedLease.init(self.work_budget, transient_bytes);
        defer directory_lease.deinit();
        const directory = try self.session.fetchArtifactRangeAlloc(artifact_index, 0, directory_len);
        defer self.handler.alloc.free(directory);
        const index = try document_segment_mod.decodeIndexAlloc(self.handler.alloc, directory, artifact_ref.byte_len);
        defer document_segment_mod.freeIndexEntries(self.handler.alloc, index);

        const retained_bytes = std.math.add(
            usize,
            std.math.mul(usize, index.len, @sizeOf(PublicDocumentRef)) catch
                return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes),
            identity_bytes,
        ) catch return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes);
        const prior_retained = self.retained_lease.bytes;
        try self.reserveRetained(retained_bytes);
        errdefer self.retained_lease.resize(prior_retained) catch unreachable;
        const refs = try self.handler.alloc.alloc(PublicDocumentRef, index.len);
        errdefer self.handler.alloc.free(refs);
        var initialized: usize = 0;
        errdefer for (refs[0..initialized]) |*entry| entry.deinit(self.handler.alloc);
        for (index, refs) |entry, *ref| {
            ref.* = .{
                .doc_id = try self.handler.alloc.dupe(u8, entry.doc_id),
                .body = .{ .artifact = .{
                    .artifact_index = artifact_index,
                    .offset = entry.body_offset,
                    .len = entry.body_len,
                } },
                .last_lsn = entry.last_lsn,
                .last_timestamp_ns = entry.last_timestamp_ns,
            };
            initialized += 1;
        }
        return .{ .items = refs, .retained_bytes = retained_bytes };
    }

    fn pagedGraphSegment(self: *PublicGraphRequestCache, index_name: []const u8, artifact_ref: manifest_mod.ArtifactRef) !?*const CachedPublicGraphSegment {
        const prior = self.retained_lease.bytes;
        try self.reserveRetained(@sizeOf(AdmittedAdjacencyReader) + index_name.len);
        errdefer self.retained_lease.resize(prior) catch unreachable;
        const paged = try self.handler.alloc.create(AdmittedAdjacencyReader);
        errdefer self.handler.alloc.destroy(paged);
        paged.allocation = .{ .backing = self.handler.alloc, .budget = self.work_budget };
        paged.reader = (graph_segment_mod.AdjacencyReader.initCached(paged.allocation.allocator(), self.session.artifacts, artifact_ref, self.session.readCancellation(), &self.graph_read_remaining, self.session.graphAdjacencyCache()) catch |err| return paged.translate(err)) orelse {
            self.handler.alloc.destroy(paged);
            try self.retained_lease.resize(prior);
            return null;
        };
        errdefer paged.reader.deinit();
        if (paged.reader.pages) |reader| {
            if (!std.mem.eql(u8, &reader.root.domain, &@import("../graph_segment/page_store.zig").PageStore.namespaceDomain(self.session.namespace()))) return error.GraphPageDomainMismatch;
        }
        try self.reserveRetained(try std.math.mul(usize, paged.reader.tables.len, @sizeOf([]u8)));
        const metadata = try self.handler.alloc.alloc([]u8, paged.reader.tables.len);
        errdefer self.handler.alloc.free(metadata);
        var initialized: usize = 0;
        errdefer for (metadata[0..initialized]) |value| self.handler.alloc.free(value);
        for (paged.reader.tables, metadata) |table, *value| {
            const reserved = try std.math.add(usize, try std.math.mul(usize, table.len, 6), "{\"target_table\":\"\"}".len);
            try self.reserveRetained(reserved);
            value.* = try std.json.Stringify.valueAlloc(self.handler.alloc, .{ .target_table = table }, .{});
            initialized += 1;
            try self.retained_lease.resize(self.retained_lease.bytes - (reserved - value.len));
        }
        const name = try self.handler.alloc.dupe(u8, index_name);
        errdefer self.handler.alloc.free(name);
        try self.ensureRetainedListCapacity(CachedPublicGraphSegment, &self.segments, self.segments.items.len + 1);
        self.segments.appendAssumeCapacity(.{ .index_name = name, .paged = paged, .neighbor_table_metadata = metadata });
        return &self.segments.items[self.segments.items.len - 1];
    }

    fn graphSegment(self: *PublicGraphRequestCache, index_name: []const u8) !*const CachedPublicGraphSegment {
        for (self.segments.items) |*entry| {
            if (std.mem.eql(u8, entry.index_name, index_name)) return entry;
        }
        const graph_index = query_mod.graph_reader.findGraphArtifactIndex(self.session, index_name) orelse
            return error.GraphSegmentNotFound;
        const artifact_ref = self.session.artifactRef(graph_index) orelse return error.GraphSegmentNotFound;
        if (try self.pagedGraphSegment(index_name, artifact_ref)) |entry| return entry;
        const payload_len = std.math.cast(usize, artifact_ref.byte_len) orelse
            return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes);
        if (payload_len > self.graph_read_remaining) return error.GraphTraversalQueryBudgetExceeded;
        self.graph_read_remaining -= payload_len;
        var payload_lease = try graph_work_budget_mod.RetainedLease.init(self.work_budget, payload_len);
        defer payload_lease.deinit();
        const payload = try self.session.fetchArtifactAlloc(graph_index);
        defer self.handler.alloc.free(payload);
        if (payload.len != payload_len) return error.InvalidGraphSegment;

        var view_lease = try graph_work_budget_mod.RetainedLease.init(self.work_budget, try graph_segment_mod.codec.compact.viewRetainedBytes(payload));
        defer view_lease.deinit();
        var view = graph_segment_mod.codec.compact.viewAlloc(self.handler.alloc, payload, .{}, self.session.readCancellation()) catch |err| switch (err) {
            error.OutOfMemory, error.Canceled, error.UnsupportedGraphSegmentVersion => return err,
            else => return error.InvalidGraphSegment,
        };
        defer view.deinit(self.handler.alloc);
        var persistent_bytes = try view.decodedBytes();
        const adjacency_count = view.adjacencies.len;
        const map_capacity = graph_work_budget_mod.hashMapCapacityForCount(
            adjacency_count,
            std.hash_map.default_max_load_percentage,
        ) catch return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes);
        persistent_bytes = std.math.add(
            usize,
            persistent_bytes,
            graph_work_budget_mod.hashMapRetainedBytes([]const u8, usize, map_capacity) catch
                return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes),
        ) catch return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes);
        const table_count = view.tables.len;
        persistent_bytes = std.math.add(
            usize,
            persistent_bytes,
            std.math.mul(usize, table_count, @sizeOf([]u8)) catch
                return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes),
        ) catch return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes);
        // JSON string escaping expands one source byte to at most six bytes.
        // Reserve that hard upper bound before metadata serialization.
        var reserved_metadata_payload_bytes: usize = 0;
        for (view.tables) |table| {
            const metadata_len = std.math.add(
                usize,
                std.math.mul(usize, table.len, 6) catch
                    return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes),
                "{\"target_table\":\"\"}".len,
            ) catch return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes);
            persistent_bytes = std.math.add(usize, persistent_bytes, metadata_len) catch
                return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes);
            reserved_metadata_payload_bytes = std.math.add(usize, reserved_metadata_payload_bytes, metadata_len) catch
                return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes);
        }
        persistent_bytes = std.math.add(usize, persistent_bytes, index_name.len) catch
            return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes);
        const prior_retained = self.retained_lease.bytes;
        try self.reserveRetained(persistent_bytes);
        errdefer self.retained_lease.resize(prior_retained) catch unreachable;

        var segment = try graph_segment_mod.codec.compact.decodeViewAlloc(self.handler.alloc, view, self.session.readCancellation());
        errdefer graph_segment_mod.freeSegment(self.handler.alloc, &segment);
        var adjacency_index = try graph_segment_mod.AdjacencyIndex.initWithCancellation(
            self.handler.alloc,
            segment,
            self.session.readCancellation(),
        );
        errdefer adjacency_index.deinit(self.handler.alloc);
        const neighbor_table_metadata = try self.handler.alloc.alloc([]u8, segment.neighbor_tables.len);
        var initialized_metadata: usize = 0;
        errdefer {
            for (neighbor_table_metadata[0..initialized_metadata]) |metadata|
                self.handler.alloc.free(metadata);
            if (neighbor_table_metadata.len > 0) self.handler.alloc.free(neighbor_table_metadata);
        }
        for (segment.neighbor_tables, 0..) |table, i| {
            neighbor_table_metadata[i] = try std.json.Stringify.valueAlloc(
                self.handler.alloc,
                .{ .target_table = table },
                .{},
            );
            initialized_metadata += 1;
        }
        var actual_metadata_payload_bytes: usize = 0;
        for (neighbor_table_metadata) |metadata| {
            actual_metadata_payload_bytes = std.math.add(usize, actual_metadata_payload_bytes, metadata.len) catch
                return self.work_budget.exhaust(.retained_state_bytes, self.work_budget.max_retained_state_bytes);
        }
        if (actual_metadata_payload_bytes < reserved_metadata_payload_bytes) {
            try self.retained_lease.resize(
                self.retained_lease.bytes - (reserved_metadata_payload_bytes - actual_metadata_payload_bytes),
            );
        }
        const owned_name = try self.handler.alloc.dupe(u8, index_name);
        errdefer self.handler.alloc.free(owned_name);
        try self.ensureRetainedListCapacity(
            CachedPublicGraphSegment,
            &self.segments,
            self.segments.items.len + 1,
        );
        self.segments.appendAssumeCapacity(.{
            .index_name = owned_name,
            .segment = segment,
            .adjacency_index = adjacency_index,
            .neighbor_table_metadata = neighbor_table_metadata,
        });
        return &self.segments.items[self.segments.items.len - 1];
    }
};

const public_graph_max_edges_scanned: usize = 1_000_000;
const public_graph_anchor_page_size: usize = 256;

const ServerlessGraphReadBudget = struct {
    cancellation: CancellationToken,
    edges_scanned: usize = 0,
    work_budget: ?*graph_pattern_mod.WorkBudget = null,

    fn admitEdges(self: *ServerlessGraphReadBudget, count: usize) !void {
        self.edges_scanned = std.math.add(usize, self.edges_scanned, count) catch {
            if (self.work_budget) |budget| return budget.exhaust(.explored_edges, budget.max_edges);
            return error.GraphTraversalQueryBudgetExceeded;
        };
        if (self.edges_scanned > public_graph_max_edges_scanned) {
            if (self.work_budget) |budget| return budget.exhaust(.explored_edges, budget.max_edges);
            return error.GraphTraversalQueryBudgetExceeded;
        }
        try self.cancellation.check();
    }
};

fn openPublicEdgeStream(a: Allocator, cached: *const CachedPublicGraphSegment, budget: *ServerlessGraphReadBudget, key: []const u8, kinds: []const []const u8, direction: graph_mod.EdgeDirection, include_qualified: bool) !@import("antfly_local_sources").graph_edge_stream.Stream {
    const Stream = @import("antfly_local_sources").graph_edge_stream.Stream;
    if (cached.paged == null) {
        const edges = try allocPublicSegmentEdgesBounded(a, cached, budget, null, key, kinds, direction, include_qualified, if (budget.work_budget) |b| b.edgeLimit() else public_graph_max_edges_scanned, if (budget.work_budget) |b| b.edgeByteLimit() else 64 * 1024 * 1024);
        errdefer {
            for (edges) |edge| freeOwnedGraphEdge(a, edge);
            a.free(edges);
        }
        return Stream.fromOwned(a, ServerlessTraversalEdgeReader{ .cached = cached, .budget = budget }, edges);
    }
    const reader = &cached.paged.?.reader;
    const ids = reader.resolveTypes(kinds) catch |err| return cached.paged.?.translate(err);
    errdefer if (ids) |values| reader.alloc.free(values);
    const node = reader.ordinal(key) catch |err| return cached.paged.?.translate(err);
    return Stream.init(a, PublicEdgeCursor{ .cached = cached, .budget = budget, .key = key, .node = node, .types_filter = ids, .direction = direction, .phase = if (direction == .in) .in else .out, .include_qualified = include_qualified });
}

const PublicEdgeCursor = struct {
    const WireEdge = @import("../graph_segment/packed.zig").Edge;
    cached: *const CachedPublicGraphSegment,
    budget: *ServerlessGraphReadBudget,
    key: []const u8,
    node: ?u32,
    types_filter: ?[]u32,
    direction: graph_mod.EdgeDirection,
    phase: graph_mod.EdgeDirection,
    include_qualified: bool,
    cursor: ?graph_segment_mod.AdjacencyReader.Cursor = null,
    pending: ?WireEdge = null,
    remaining: usize = 0,
    done: bool = false,

    pub fn deinit(self: *PublicEdgeCursor, _: Allocator) void {
        if (self.cursor) |*cursor| cursor.deinit();
        if (self.types_filter) |ids| self.cached.paged.?.reader.alloc.free(ids);
    }

    fn nextWire(self: *PublicEdgeCursor) !?WireEdge {
        if (self.pending) |edge| {
            self.pending = null;
            return edge;
        }
        const reader = &self.cached.paged.?.reader;
        while (!self.done and self.node != null) {
            self.remaining = public_graph_max_edges_scanned -| self.budget.edges_scanned;
            const initial = self.remaining;
            if (self.cursor == null) self.cursor = try reader.cursorOrdinal(self.node.?, self.types_filter, self.phase == .in, &self.remaining);
            const edge = try self.cursor.?.nextWire();
            try self.budget.admitEdges(initial - self.remaining);
            if (edge) |value| {
                if ((!self.include_qualified and value.table != null) or
                    (self.direction == .both and self.phase == .in and value.node == self.node.?)) continue;
                return value;
            }
            self.cursor.?.deinit();
            self.cursor = null;
            if (self.direction == .both and self.phase == .out) self.phase = .in else self.done = true;
        }
        return null;
    }

    pub fn nextPage(self: *PublicEdgeCursor, a: Allocator, count: usize, max_bytes: usize) !?[]graph_mod.Edge {
        return self.nextPageInner(a, count, max_bytes) catch |err| return self.cached.paged.?.translate(err);
    }

    fn nextPageInner(self: *PublicEdgeCursor, a: Allocator, count: usize, max_bytes: usize) !?[]graph_mod.Edge {
        var out = std.ArrayListUnmanaged(graph_mod.Edge).empty;
        errdefer {
            for (out.items) |edge| freeOwnedGraphEdge(a, edge);
            out.deinit(a);
        }
        const reader = &self.cached.paged.?.reader;
        var owned_bytes: usize = 0;
        while (out.items.len < count) {
            const wire_edge = try self.nextWire() orelse break;
            var edge = try reader.copyEdge(wire_edge);
            defer edge.deinit(reader.alloc);
            const metadata = if (self.phase == .out) self.cached.edgeMetadata(edge) else null;
            var size: usize = @sizeOf(graph_mod.Edge);
            for ([_]usize{ self.key.len, edge.neighbor_id.len, edge.edge_type.len, if (metadata) |bytes| bytes.len else 0 }) |len| {
                size = std.math.add(usize, size, len) catch return error.GraphExploredEdgeBytesBudgetExceeded;
            }
            if (size > max_bytes -| owned_bytes or (out.items.len > 0 and size +| owned_bytes > @import("antfly_local_sources").graph_edge_stream.batch_bytes)) {
                if (out.items.len == 0) return error.GraphExploredEdgeBytesBudgetExceeded;
                self.pending = wire_edge;
                break;
            }
            try out.ensureUnusedCapacity(a, 1);
            out.appendAssumeCapacity(try clonePublicSegmentEdge(a, if (self.phase == .in) edge.neighbor_id else self.key, if (self.phase == .in) self.key else edge.neighbor_id, edge.edge_type, edge.weight, metadata));
            owned_bytes += size;
        }
        if (out.items.len == 0) {
            out.deinit(a);
            return null;
        }
        return try out.toOwnedSlice(a);
    }
};

// Published lake sidecars contain only physical endpoints, type, and weight.
// Validate once at admission rather than synthesizing absent fact data during
// traversal, which would make null/temporal predicates silently succeed.
fn validatePublishedRelationshipFilter(operation: []const u8, filter: relationship_filter.Filter) !void {
    if (filter.valid_at_ns != null or filter.known_at_ns != null) {
        graph_query_diagnostic.record(operation, "edge_filter", .request_control_not_supported);
        return error.UnsupportedQueryRequest;
    }
    for (filter.properties) |predicate| {
        const supported = std.mem.eql(u8, predicate.field, "/source") or
            std.mem.eql(u8, predicate.field, "/target") or
            std.mem.eql(u8, predicate.field, "/type") or
            std.mem.eql(u8, predicate.field, "/weight");
        if (!supported) {
            graph_query_diagnostic.record(operation, "edge_filter", .request_control_not_supported);
            return error.UnsupportedQueryRequest;
        }
    }
}

fn validatePublishedMatchEdges(operation: []const u8, edges: []const graph_pattern_mod.MatchEdge) !void {
    for (edges) |edge| try validatePublishedRelationshipFilter(operation, edge.step.edge_filter);
}

fn validatePublishedMatchPredicates(operation: []const u8, predicates: []const graph_pattern_mod.MatchPredicate) !void {
    for (predicates) |predicate| switch (predicate) {
        .not_equal => {},
        .not_exists => |edges| try validatePublishedMatchEdges(operation, edges),
    };
}

fn validatePublishedRelationshipFilters(named: db_types.NamedGraphQuery) !void {
    try validatePublishedRelationshipFilter(named.name, named.query.params.edge_filter);
    for (named.query.pattern) |step| try validatePublishedRelationshipFilter(named.name, step.edge.edge_filter);
    if (named.query.match_pattern) |pattern| {
        try validatePublishedMatchEdges(named.name, pattern.edges);
        try validatePublishedMatchPredicates(named.name, pattern.predicates);
        for (pattern.optional) |optional| {
            try validatePublishedMatchEdges(named.name, optional.edges);
            try validatePublishedMatchPredicates(named.name, optional.predicates);
        }
    }
}

const ServerlessTraversalEdgeReader = struct {
    cached: *const CachedPublicGraphSegment,
    budget: *ServerlessGraphReadBudget,

    pub fn openEdgeStream(self: @This(), a: Allocator, key: []const u8, kinds: []const []const u8, direction: graph_mod.EdgeDirection) !@import("antfly_local_sources").graph_edge_stream.Stream {
        return openPublicEdgeStream(a, self.cached, self.budget, key, kinds, direction, true);
    }

    pub fn getEdges(
        self: @This(),
        alloc: Allocator,
        key: []const u8,
        direction: graph_mod.EdgeDirection,
    ) ![]graph_mod.Edge {
        return try allocPublicSegmentEdges(alloc, self.cached, self.budget, null, key, &.{}, direction, true);
    }

    pub fn getEdgesBoundedForTraversal(
        self: @This(),
        alloc: Allocator,
        key: []const u8,
        edge_types: []const []const u8,
        direction: graph_mod.EdgeDirection,
        max_edges: usize,
        max_bytes: usize,
    ) ![]graph_mod.Edge {
        return try allocPublicSegmentEdgesBounded(alloc, self.cached, self.budget, null, key, edge_types, direction, true, max_edges, max_bytes);
    }

    pub fn freeEdges(_: @This(), alloc: Allocator, edges: []graph_mod.Edge) void {
        for (edges) |edge| freeOwnedGraphEdge(alloc, edge);
        if (edges.len > 0) alloc.free(edges);
    }
};

/// Canonical serverless path selectors are table-local. A qualified edge is a
/// valid terminal result for traversal and MATCH, but it cannot satisfy or be
/// expanded as an unqualified local path endpoint.
const ServerlessPathEdgeReader = struct {
    cached: *const CachedPublicGraphSegment,
    budget: *ServerlessGraphReadBudget,

    pub fn openEdgeStream(self: @This(), a: Allocator, key: []const u8, kinds: []const []const u8, direction: graph_mod.EdgeDirection) !@import("antfly_local_sources").graph_edge_stream.Stream {
        return openPublicEdgeStream(a, self.cached, self.budget, key, kinds, direction, false);
    }

    pub fn getEdges(
        self: @This(),
        alloc: Allocator,
        key: []const u8,
        direction: graph_mod.EdgeDirection,
    ) ![]graph_mod.Edge {
        return try allocPublicSegmentEdges(alloc, self.cached, self.budget, null, key, &.{}, direction, false);
    }

    pub fn getEdgesBoundedForPath(
        self: @This(),
        alloc: Allocator,
        key: []const u8,
        edge_types: []const []const u8,
        direction: graph_mod.EdgeDirection,
        max_edges: usize,
        max_bytes: usize,
    ) ![]graph_mod.Edge {
        return try allocPublicSegmentEdgesBounded(alloc, self.cached, self.budget, null, key, edge_types, direction, false, max_edges, max_bytes);
    }

    pub fn freeEdges(_: @This(), alloc: Allocator, edges: []graph_mod.Edge) void {
        for (edges) |edge| freeOwnedGraphEdge(alloc, edge);
        if (edges.len > 0) alloc.free(edges);
    }
};

const ServerlessPatternEdgeReader = struct {
    cached: *const CachedPublicGraphSegment,
    budget: *ServerlessGraphReadBudget,
    source_table: []const u8,

    pub fn openPatternEdgeStream(self: @This(), a: Allocator, table: ?[]const u8, key: []const u8, kinds: []const []const u8, direction: graph_mod.EdgeDirection, declared: bool) !@import("antfly_local_sources").graph_edge_stream.Stream {
        try self.validatePatternSourceTable(table, declared);
        return openPublicEdgeStream(a, self.cached, self.budget, key, kinds, direction, true);
    }

    /// MATCH represents nodes in the queried table with a null qualifier. Keep
    /// explicit source-table spelling equivalent to omission in every runtime.
    pub fn canonicalizeTable(self: @This(), table: ?[]const u8) ?[]const u8 {
        const value = table orelse return null;
        return if (std.mem.eql(u8, value, self.source_table)) null else value;
    }

    /// Serverless artifacts contain exactly one physical source table. Perform
    /// this check before streaming any half of a split cross-table traversal.
    pub fn validatePatternSourceTable(
        self: @This(),
        table: ?[]const u8,
        _: bool,
    ) !void {
        if (self.canonicalizeTable(table) != null)
            return error.GraphExternalAliasSourceUnsupported;
    }

    pub fn getEdges(
        self: @This(),
        alloc: Allocator,
        table: ?[]const u8,
        key: []const u8,
        edge_types: []const []const u8,
        direction: graph_mod.EdgeDirection,
    ) ![]graph_mod.Edge {
        return try self.getEdgesBounded(
            alloc,
            table,
            key,
            edge_types,
            direction,
            graph_pattern_mod.default_max_explored_edges,
            graph_pattern_mod.default_max_explored_edge_bytes,
        );
    }

    pub fn getEdgesBounded(
        self: @This(),
        alloc: Allocator,
        table: ?[]const u8,
        key: []const u8,
        edge_types: []const []const u8,
        direction: graph_mod.EdgeDirection,
        max_edges: usize,
        max_owned_bytes: usize,
    ) ![]graph_mod.Edge {
        // A serverless snapshot contains only the queried table's source
        // segment. Treating an external alias as a local source would turn an
        // incomplete MATCH into an exact-looking empty relation.
        if (self.canonicalizeTable(table) != null)
            return error.GraphExternalAliasSourceUnsupported;
        return try allocPublicSegmentEdgesBounded(
            alloc,
            self.cached,
            self.budget,
            null,
            key,
            edge_types,
            direction,
            true,
            max_edges,
            max_owned_bytes,
        );
    }

    pub fn freeEdges(_: @This(), alloc: Allocator, edges: []graph_mod.Edge) void {
        for (edges) |edge| freeOwnedGraphEdge(alloc, edge);
        if (edges.len > 0) alloc.free(edges);
    }

    pub fn probeEdgesBounded(
        self: @This(),
        alloc: Allocator,
        table: ?[]const u8,
        probes: []const graph_mod.EdgeProbe,
        max_owned_bytes: usize,
    ) ![]?graph_mod.Edge {
        const results = try alloc.alloc(?graph_mod.Edge, probes.len);
        @memset(results, null);
        errdefer {
            for (results) |maybe_edge| if (maybe_edge) |edge| freeOwnedGraphEdge(alloc, edge);
            alloc.free(results);
        }
        if (self.canonicalizeTable(table) != null)
            return error.GraphExternalAliasSourceUnsupported;
        var owned_bytes: usize = 0;
        for (probes, 0..) |probe, probe_index| {
            var paged_edge: ?graph_segment_mod.Edge = null;
            defer if (paged_edge) |*edge| edge.deinit(self.cached.paged.?.reader.alloc);
            const lookup: graph_segment_mod.EdgeLookup = if (self.cached.paged) |paged| blk: {
                var remaining = public_graph_max_edges_scanned -| self.budget.edges_scanned;
                const initial = remaining;
                paged_edge = paged.reader.probe(probe.source, probe.edge_type, probe.target, &remaining) catch |err| return paged.translate(err);
                break :blk .{ .edge = paged_edge, .inspected = initial - remaining };
            } else blk: {
                const adjacency = self.cached.adjacency_index.find(self.cached.segment, probe.source) orelse continue;
                break :blk graph_segment_mod.findEdgeByTypeAndNeighbor(adjacency.out_edges, probe.edge_type, probe.target);
            };
            try self.budget.admitEdges(lookup.inspected);
            if (lookup.edge) |edge| {
                const metadata = self.cached.edgeMetadata(edge);
                var edge_bytes: usize = @sizeOf(graph_mod.Edge);
                edge_bytes = std.math.add(usize, edge_bytes, probe.source.len) catch
                    return error.QueryCandidateBudgetExceeded;
                edge_bytes = std.math.add(usize, edge_bytes, probe.target.len) catch
                    return error.QueryCandidateBudgetExceeded;
                edge_bytes = std.math.add(usize, edge_bytes, edge.edge_type.len) catch
                    return error.QueryCandidateBudgetExceeded;
                edge_bytes = std.math.add(usize, edge_bytes, if (metadata) |value| value.len else 0) catch
                    return error.QueryCandidateBudgetExceeded;
                owned_bytes = std.math.add(usize, owned_bytes, edge_bytes) catch
                    return error.QueryCandidateBudgetExceeded;
                if (owned_bytes > max_owned_bytes) return error.QueryCandidateBudgetExceeded;
                results[probe_index] = try clonePublicSegmentEdge(
                    alloc,
                    probe.source,
                    probe.target,
                    edge.edge_type,
                    edge.weight,
                    metadata,
                );
            }
        }
        return results;
    }

    pub fn freeProbedEdges(_: @This(), alloc: Allocator, edges: []?graph_mod.Edge) void {
        for (edges) |maybe_edge| if (maybe_edge) |edge| freeOwnedGraphEdge(alloc, edge);
        alloc.free(edges);
    }
};

fn allocPublicSegmentEdges(
    alloc: Allocator,
    cached: *const CachedPublicGraphSegment,
    budget: *ServerlessGraphReadBudget,
    table: ?[]const u8,
    key: []const u8,
    edge_types: []const []const u8,
    direction: graph_mod.EdgeDirection,
    include_qualified_targets: bool,
) ![]graph_mod.Edge {
    return try allocPublicSegmentEdgesBounded(
        alloc,
        cached,
        budget,
        table,
        key,
        edge_types,
        direction,
        include_qualified_targets,
        std.math.maxInt(usize),
        std.math.maxInt(usize),
    );
}

fn allocPublicSegmentEdgesBounded(
    alloc: Allocator,
    cached: *const CachedPublicGraphSegment,
    budget: *ServerlessGraphReadBudget,
    table: ?[]const u8,
    key: []const u8,
    edge_types: []const []const u8,
    direction: graph_mod.EdgeDirection,
    include_qualified_targets: bool,
    max_edges: usize,
    max_owned_bytes: usize,
) ![]graph_mod.Edge {
    if (max_edges == 0 or max_owned_bytes == 0) return error.QueryCandidateBudgetExceeded;
    // Serverless snapshots contain one table-local graph segment. Never alias a
    // cross-table identity into that local key space.
    if (table != null) return try alloc.alloc(graph_mod.Edge, 0);
    var paged_adjacency: ?graph_segment_mod.Adjacency = null;
    defer if (paged_adjacency) |*adjacency| adjacency.deinit(cached.paged.?.reader.alloc);
    const adjacency = if (cached.paged) |paged| blk: {
        var remaining = public_graph_max_edges_scanned -| budget.edges_scanned;
        const initial = remaining;
        paged_adjacency = paged.reader.adjacencyFiltered(key, edge_types, direction, max_edges, &remaining, include_qualified_targets, true) catch |err| return paged.translate(err);
        try budget.admitEdges(initial - remaining);
        break :blk paged_adjacency orelse return try alloc.alloc(graph_mod.Edge, 0);
    } else cached.adjacency_index.find(cached.segment, key) orelse return try alloc.alloc(graph_mod.Edge, 0);
    // Charge physical adjacency work even when a mirrored self-loop is later
    // suppressed from the logical result.
    const scanned = (if (direction == .out or direction == .both) adjacency.out_edges.len else 0) +
        (if (direction == .in or direction == .both) adjacency.in_edges.len else 0);
    if (cached.paged == null) try budget.admitEdges(scanned);

    var edge_count: usize = 0;
    var owned_bytes: usize = 0;
    if (direction == .out or direction == .both) for (adjacency.out_edges) |edge| {
        if (!include_qualified_targets and edge.neighbor_table_id != null) continue;
        if (!patternEdgeTypeRequested(edge.edge_type, edge_types)) continue;
        edge_count = std.math.add(usize, edge_count, 1) catch return error.QueryCandidateBudgetExceeded;
        const metadata_len = if (cached.edgeMetadata(edge)) |metadata| metadata.len else 0;
        var edge_bytes: usize = @sizeOf(graph_mod.Edge);
        edge_bytes = std.math.add(usize, edge_bytes, adjacency.node_id.len) catch return error.QueryCandidateBudgetExceeded;
        edge_bytes = std.math.add(usize, edge_bytes, edge.neighbor_id.len) catch return error.QueryCandidateBudgetExceeded;
        edge_bytes = std.math.add(usize, edge_bytes, edge.edge_type.len) catch return error.QueryCandidateBudgetExceeded;
        edge_bytes = std.math.add(usize, edge_bytes, metadata_len) catch return error.QueryCandidateBudgetExceeded;
        owned_bytes = std.math.add(usize, owned_bytes, edge_bytes) catch return error.QueryCandidateBudgetExceeded;
        if (edge_count > max_edges or owned_bytes > max_owned_bytes) return error.QueryCandidateBudgetExceeded;
    };
    if (direction == .in or direction == .both) for (adjacency.in_edges) |edge| {
        if (isMirroredBothSelfLoop(direction, adjacency.node_id, edge)) continue;
        if (!patternEdgeTypeRequested(edge.edge_type, edge_types)) continue;
        edge_count = std.math.add(usize, edge_count, 1) catch return error.QueryCandidateBudgetExceeded;
        var edge_bytes: usize = @sizeOf(graph_mod.Edge);
        edge_bytes = std.math.add(usize, edge_bytes, edge.neighbor_id.len) catch return error.QueryCandidateBudgetExceeded;
        edge_bytes = std.math.add(usize, edge_bytes, adjacency.node_id.len) catch return error.QueryCandidateBudgetExceeded;
        edge_bytes = std.math.add(usize, edge_bytes, edge.edge_type.len) catch return error.QueryCandidateBudgetExceeded;
        owned_bytes = std.math.add(usize, owned_bytes, edge_bytes) catch return error.QueryCandidateBudgetExceeded;
        if (edge_count > max_edges or owned_bytes > max_owned_bytes) return error.QueryCandidateBudgetExceeded;
    };

    const edges = try alloc.alloc(graph_mod.Edge, edge_count);
    var initialized: usize = 0;
    errdefer {
        for (edges[0..initialized]) |edge| freeOwnedGraphEdge(alloc, edge);
        if (edges.len > 0) alloc.free(edges);
    }
    if (direction == .out or direction == .both) {
        for (adjacency.out_edges) |edge| {
            if (!include_qualified_targets and edge.neighbor_table_id != null) continue;
            if (!patternEdgeTypeRequested(edge.edge_type, edge_types)) continue;
            edges[initialized] = try clonePublicSegmentEdge(
                alloc,
                adjacency.node_id,
                edge.neighbor_id,
                edge.edge_type,
                edge.weight,
                cached.edgeMetadata(edge),
            );
            initialized += 1;
        }
    }
    if (direction == .in or direction == .both) {
        for (adjacency.in_edges) |edge| {
            if (isMirroredBothSelfLoop(direction, adjacency.node_id, edge)) continue;
            if (!patternEdgeTypeRequested(edge.edge_type, edge_types)) continue;
            edges[initialized] = try clonePublicSegmentEdge(
                alloc,
                edge.neighbor_id,
                adjacency.node_id,
                edge.edge_type,
                edge.weight,
                null,
            );
            initialized += 1;
        }
    }
    return edges;
}

fn isMirroredBothSelfLoop(
    direction: graph_mod.EdgeDirection,
    node_id: []const u8,
    edge: graph_segment_mod.Edge,
) bool {
    return direction == .both and std.mem.eql(u8, node_id, edge.neighbor_id);
}

fn clonePublicSegmentEdge(
    alloc: Allocator,
    source_value: []const u8,
    target_value: []const u8,
    edge_type_value: []const u8,
    weight: f32,
    metadata_value: ?[]const u8,
) !graph_mod.Edge {
    const source = try alloc.dupe(u8, source_value);
    errdefer alloc.free(source);
    const target = try alloc.dupe(u8, target_value);
    errdefer alloc.free(target);
    const edge_type = try alloc.dupe(u8, edge_type_value);
    errdefer alloc.free(edge_type);
    const metadata: []const u8 = if (metadata_value) |value|
        try alloc.dupe(u8, value)
    else
        &.{};
    errdefer if (metadata.len > 0) alloc.free(metadata);
    return .{
        .source = source,
        .target = target,
        .edge_type = edge_type,
        .weight = weight,
        .created_at = 0,
        .updated_at = 0,
        .metadata = metadata,
    };
}

fn nextConjunctiveAnchorPage(
    docs: []const PublicDocumentRef,
    cursor: *usize,
    buffer: [][]const u8,
    pattern: graph_pattern_mod.ConjunctivePattern,
    filter_ctx: *PatternDocumentFilterContext,
    work_budget: *graph_pattern_mod.WorkBudget,
) ![]const []const u8 {
    const anchor = graph_pattern_mod.selectConjunctiveAnchor(pattern) orelse return error.InvalidQueryRequest;
    var page_len: usize = 0;
    while (cursor.* < docs.len and page_len < buffer.len) {
        const raw_end = @min(docs.len, cursor.* + (buffer.len - page_len));
        if (anchor.filter.filter_query_json != null)
            try filter_ctx.documents.prefetchDocumentBodies(
                docs[cursor.*..raw_end],
                anchor.filter.filter_prefix,
            );
        while (cursor.* < raw_end) {
            const doc = docs[cursor.*];
            cursor.* += 1;
            try work_budget.consumeAnchors(1);
            if (!try publishedPatternNodeFilterEvaluator(
                @ptrCast(filter_ctx),
                .{ .table = null, .key = doc.doc_id },
                anchor.filter,
            )) continue;
            buffer[page_len] = doc.doc_id;
            page_len += 1;
        }
    }
    return buffer[0..page_len];
}

fn patternRequiresDocumentFilter(pattern: []const graph_pattern_mod.PatternStep) bool {
    for (pattern) |step| {
        if (step.node_filter.filter_query_json != null) return true;
    }
    return false;
}

fn matchNodesHaveExternalDocumentFilter(source_table: []const u8, nodes: []const graph_pattern_mod.MatchNode) bool {
    for (nodes) |node| {
        const external = if (node.table) |table| !std.mem.eql(u8, table, source_table) else false;
        if (external and node.filter.filter_query_json != null) return true;
    }
    return false;
}

fn conjunctivePatternHasExternalDocumentFilter(source_table: []const u8, pattern: graph_pattern_mod.ConjunctivePattern) bool {
    if (matchNodesHaveExternalDocumentFilter(source_table, pattern.nodes)) return true;
    for (pattern.optional) |optional_pattern| {
        if (matchNodesHaveExternalDocumentFilter(source_table, optional_pattern.nodes)) return true;
    }
    return false;
}

test "serverless graph document predicates use admitted facts points without corpus hydration" {
    const a = std.testing.allocator;
    const facts = @import("../build/document_facts.zig");
    const PageStore = @import("../graph_segment/page_store.zig").PageStore;
    var memory = @import("objectstore").MemoryClient.init(a);
    defer memory.deinit();
    var impl = try @import("../artifacts/object_store.zig").ObjectStore.initWithClient(a, memory.client(), "artifacts", "tenant");
    var artifacts = impl.artifactStore();
    defer artifacts.deinit();
    var reads: u64 = 1024 * 1024;
    var writes: u64 = reads;
    var pages: PageStore = .{ .domain = PageStore.namespaceDomain("docs"), .attempt = @splat(1), .artifacts = &artifacts, .remaining_read_bytes = &reads, .remaining_write_bytes = &writes };
    const first_body = try facts.putBody(a, &pages, "{\"name\":\"a\"}");
    const second_body = try facts.putBody(a, &pages, "{\"name\":\"b\"}");
    const empty: facts.Root = .{ .domain = pages.domain, .policy_fingerprint = @splat(1) };
    var plan = try facts.planAlloc(a, pages.store(), empty, &.{
        .{ .id = "a", .value = .{ .body = first_body, .last_lsn = 1, .last_timestamp_ns = 10 } },
        .{ .id = "b", .value = .{ .body = second_body, .last_lsn = 1, .last_timestamp_ns = 10 } },
    }, 1);
    defer plan.deinit();
    const root = try plan.publish(pages.store(), empty);
    const ref = try facts.publishRoot(a, &pages, root);
    defer a.free(ref.artifact_id);
    defer a.free(ref.checksum);
    var refs = [_]manifest_mod.ArtifactRef{ref};
    var session: query_mod.QuerySession = .{ .alloc = a, .artifacts = &artifacts, .owns_manifest = false, .manifest = .{
        .namespace = "docs",
        .version = 1,
        .built_at_ns = 1,
        .wal_start_lsn = 0,
        .wal_end_lsn = 1,
        .stats = .{ .document_count = 2, .document_base_version = 1 },
        .artifacts = &refs,
    } };
    defer session.deinit();
    // Missing unrelated content must not be touched by an exact node lookup.
    try artifacts.delete(&try second_body.identity(pages.domain));
    var handler: HttpHandler = undefined;
    handler.alloc = a;
    var budget = graph_work_budget_mod.WorkBudget.initWithLimits(.{ .max_retained_state_bytes = 1024 * 1024 });
    var cache = PublicGraphRequestCache.init(&handler, &session, &budget);
    defer cache.deinit();
    const body = (try cache.documentBody("a")).?;
    try std.testing.expectEqualStrings("{\"name\":\"a\"}", body);
    try std.testing.expect(cache.published_documents == null);
    const remaining = cache.graph_read_remaining;
    try std.testing.expectEqual(body.ptr, (try cache.documentBody("a")).?.ptr);
    try std.testing.expectEqual(remaining, cache.graph_read_remaining);
    const docs = try cache.documents();
    try std.testing.expectEqual(@as(usize, 2), docs.len);
    try std.testing.expect(docs[1].body == .fact);
    // Anchor enumeration retains identities and body refs, not every body.
    try std.testing.expectEqual(@as(usize, 1), cache.facts_bodies.count());
}

test "serverless document body prefetch order is artifact monotonic" {
    var locators = [_]PublicDocumentBodyPrefetch{
        .{ .document_index = 0, .locator = .{ .artifact_index = 1, .offset = 90, .len = 5 } },
        .{ .document_index = 1, .locator = .{ .artifact_index = 0, .offset = 40, .len = 5 } },
        .{ .document_index = 2, .locator = .{ .artifact_index = 1, .offset = 10, .len = 5 } },
        .{ .document_index = 2, .locator = .{ .artifact_index = 1, .offset = 10, .len = 5 } },
    };
    std.mem.sort(PublicDocumentBodyPrefetch, &locators, {}, PublicDocumentBodyPrefetch.lessThan);
    const unique = deduplicateSortedDocumentPrefetches(&locators);
    try std.testing.expectEqual(@as(usize, 3), unique.len);
    try std.testing.expectEqual(@as(usize, 0), unique[0].locator.artifact_index);
    try std.testing.expectEqual(@as(u64, 10), unique[1].locator.offset);
    try std.testing.expectEqual(@as(u64, 90), unique[2].locator.offset);
}

test "serverless detects document filters on required and optional external aliases" {
    const local = graph_pattern_mod.MatchNode{ .alias = "local" };
    const external = graph_pattern_mod.MatchNode{
        .alias = "external",
        .table = "entities",
        .filter = .{ .filter_query_json = "{\"term\":{\"kind\":\"person\"}}" },
    };
    try std.testing.expect(conjunctivePatternHasExternalDocumentFilter("docs", .{
        .nodes = &.{ local, external },
        .edges = &.{},
    }));
    try std.testing.expect(conjunctivePatternHasExternalDocumentFilter("docs", .{
        .nodes = &.{local},
        .edges = &.{},
        .optional = &.{.{
            .nodes = &.{external},
            .edges = &.{},
        }},
    }));
    try std.testing.expect(!conjunctivePatternHasExternalDocumentFilter("docs", .{
        .nodes = &.{
            local,
            .{ .alias = "external", .table = "entities", .filter = .{ .filter_prefix = "person:" } },
        },
        .edges = &.{},
    }));
    const explicitly_local = graph_pattern_mod.MatchNode{
        .alias = "local",
        .table = "docs",
        .filter = .{ .filter_query_json = "{\"term\":{\"kind\":\"document\"}}" },
    };
    try std.testing.expect(!conjunctivePatternHasExternalDocumentFilter("docs", .{
        .nodes = &.{explicitly_local},
        .edges = &.{},
    }));
}

fn patternEdgeTypeRequested(edge_type: []const u8, requested: []const []const u8) bool {
    if (requested.len == 0) return true;
    for (requested) |item| {
        if (std.mem.eql(u8, edge_type, item)) return true;
    }
    return false;
}

fn publishedPatternNodeFilterEvaluator(ctx: ?*anyopaque, node: graph_node_identity.Ref, filter: graph_pattern_mod.NodeFilter) anyerror!bool {
    const active: *PatternDocumentFilterContext = @ptrCast(@alignCast(ctx orelse return error.UnsupportedNodeFilterQuery));
    if (filter.filter_prefix.len > 0 and !std.mem.startsWith(u8, node.key, filter.filter_prefix)) return false;
    if (filter.filter_query_json == null) return true;
    if (node.table) |table| {
        if (!std.mem.eql(u8, table, active.source_table))
            return error.GraphExternalAliasDocumentFilterUnsupported;
    }
    const body = try active.documents.documentBody(node.key) orelse return false;
    const prepared = try active.cache.getOrPrepare(filter.filter_query_json.?);
    return try prepared.matchesStored(active.alloc, node.key, body);
}

fn publishedPatternNodeFilterBatchEvaluator(
    ctx: ?*anyopaque,
    alloc: Allocator,
    nodes: []const graph_node_identity.Ref,
    filter: graph_pattern_mod.NodeFilter,
) anyerror![]bool {
    const active: *PatternDocumentFilterContext = @ptrCast(@alignCast(ctx orelse return error.UnsupportedNodeFilterQuery));
    if (filter.filter_query_json != null and active.documents.session.findArtifactIndex(.document_facts) == null) {
        const refs = try alloc.alloc(PublicDocumentRef, nodes.len);
        defer alloc.free(refs);
        var refs_len: usize = 0;
        _ = try active.documents.documents();
        for (nodes) |node| {
            if (filter.filter_prefix.len > 0 and !std.mem.startsWith(u8, node.key, filter.filter_prefix)) continue;
            if (node.table) |table| {
                if (!std.mem.eql(u8, table, active.source_table)) continue;
            }
            const idx = active.documents.published_document_index.get(node.key) orelse continue;
            refs[refs_len] = active.documents.published_documents.?[idx];
            refs_len += 1;
        }
        try active.documents.prefetchDocumentBodies(refs[0..refs_len], filter.filter_prefix);
    }
    const decisions = try alloc.alloc(bool, nodes.len);
    errdefer alloc.free(decisions);
    for (nodes, 0..) |node, idx| {
        decisions[idx] = try publishedPatternNodeFilterEvaluator(ctx, node, filter);
    }
    return decisions;
}

fn serverlessGraphNodeAdmission(
    ctx: ?*anyopaque,
    alloc: Allocator,
    nodes: []const graph_node_admission.NodeRef,
) anyerror![]bool {
    const active: *ServerlessGraphAdmissionContext = @ptrCast(@alignCast(ctx orelse return error.UnsupportedNodeFilterQuery));
    if (active.filter.filter_query_json != null and active.filter_ctx.documents.session.findArtifactIndex(.document_facts) == null) {
        const refs = try alloc.alloc(PublicDocumentRef, nodes.len);
        defer alloc.free(refs);
        var refs_len: usize = 0;
        _ = try active.filter_ctx.documents.documents();
        for (nodes) |node| {
            if (active.filter.filter_prefix.len > 0 and
                !std.mem.startsWith(u8, node.key, active.filter.filter_prefix)) continue;
            if (node.external and if (node.table) |table|
                !std.mem.eql(u8, table, active.filter_ctx.source_table)
            else
                false) continue;
            const idx = active.filter_ctx.documents.published_document_index.get(node.key) orelse continue;
            refs[refs_len] = active.filter_ctx.documents.published_documents.?[idx];
            refs_len += 1;
        }
        try active.filter_ctx.documents.prefetchDocumentBodies(refs[0..refs_len], active.filter.filter_prefix);
    }
    const admitted = try alloc.alloc(bool, nodes.len);
    errdefer alloc.free(admitted);
    for (nodes, 0..) |node, i| {
        admitted[i] = (!node.external or if (node.table) |table|
            std.mem.eql(u8, table, active.filter_ctx.source_table)
        else
            true) and try publishedPatternNodeFilterEvaluator(
            @ptrCast(active.filter_ctx),
            .{ .table = node.table, .key = node.key },
            active.filter,
        );
    }
    return admitted;
}

fn findNamespaceQueryMetrics(
    metrics: []const query_mod.NamespaceQueryExecutionMetrics,
    namespace: []const u8,
) ?query_mod.NamespaceQueryExecutionMetrics {
    for (metrics) |metric| {
        if (std.mem.eql(u8, metric.namespace, namespace)) return metric;
    }
    return null;
}

fn freeGraphNeighbors(alloc: Allocator, neighbors: []query_types.GraphNeighbor) void {
    for (neighbors) |neighbor| freeGraphNeighbor(alloc, neighbor);
    alloc.free(neighbors);
}

fn freeGraphNeighbor(alloc: Allocator, neighbor: query_types.GraphNeighbor) void {
    alloc.free(neighbor.doc_id);
    alloc.free(neighbor.edge_type);
}

fn dupGraphNeighborAlloc(alloc: Allocator, neighbor: query_mod.GraphNeighbor) !query_types.GraphNeighbor {
    const doc_id = try alloc.dupe(u8, neighbor.doc_id);
    errdefer alloc.free(doc_id);
    const edge_type = try alloc.dupe(u8, neighbor.edge_type);
    return .{
        .doc_id = doc_id,
        .edge_type = edge_type,
        .weight = neighbor.weight,
        .direction = neighbor.direction,
    };
}

fn freeGraphTraversalNodes(alloc: Allocator, nodes: []query_types.GraphTraversalNode) void {
    for (nodes) |node| freeGraphTraversalNode(alloc, node);
    alloc.free(nodes);
}

fn freeGraphTraversalNode(alloc: Allocator, node: query_types.GraphTraversalNode) void {
    alloc.free(node.doc_id);
    if (node.parent_doc_id) |value| alloc.free(value);
    if (node.via_edge_type) |value| alloc.free(value);
    if (node.path) |path| freeGraphPath(alloc, path);
    if (node.edge_path) |path| freeGraphEdgePath(alloc, path);
}

fn dupGraphTraversalNodeAlloc(alloc: Allocator, node: query_mod.GraphTraversalNode) !query_types.GraphTraversalNode {
    const doc_id = try alloc.dupe(u8, node.doc_id);
    errdefer alloc.free(doc_id);
    const parent_doc_id = if (node.parent_doc_id) |value| try alloc.dupe(u8, value) else null;
    errdefer if (parent_doc_id) |value| alloc.free(value);
    const via_edge_type = if (node.via_edge_type) |value| try alloc.dupe(u8, value) else null;
    errdefer if (via_edge_type) |value| alloc.free(value);
    const path = if (node.path) |value| try dupGraphPathAlloc(alloc, value) else null;
    errdefer if (path) |value| freeGraphPath(alloc, value);
    const edge_path = if (node.edge_path) |value| try dupGraphEdgePathAlloc(alloc, value) else null;
    return .{
        .doc_id = doc_id,
        .depth = node.depth,
        .parent_doc_id = parent_doc_id,
        .via_edge_type = via_edge_type,
        .path = path,
        .edge_path = edge_path,
    };
}

fn graphTotalHits(results: []const db_types.GraphSearchResult) u32 {
    var total: u32 = 0;
    for (results) |result| total +|= result.total_hits;
    return total;
}

fn freeOwnedKeySlice(alloc: Allocator, keys: [][]u8) void {
    for (keys) |key| alloc.free(key);
    alloc.free(keys);
}

fn castOwnedKeysToConst(alloc: Allocator, keys: [][]u8) ![]const []const u8 {
    const out = try alloc.alloc([]const u8, keys.len);
    errdefer alloc.free(out);
    for (keys, 0..) |key, idx| out[idx] = key;
    return out;
}

fn freeOwnedGraphEdge(alloc: Allocator, edge: graph_mod.Edge) void {
    alloc.free(edge.source);
    alloc.free(edge.target);
    alloc.free(edge.edge_type);
    if (edge.metadata.len > 0) alloc.free(edge.metadata);
}

fn requestHasSearchInputs(request: metadata_openapi.QueryRequest) bool {
    return request.query != null or
        request.full_text_search != null or
        request.embeddings != null or
        request.semantic_search != null or
        request.filter_query != null or
        request.exclusion_query != null;
}

fn requestWithoutGraphControls(request: metadata_openapi.QueryRequest) metadata_openapi.QueryRequest {
    var search_request = request;
    // Graph controls execute against the same pinned session after ordinary
    // retrieval and must never leak into the ordinary search planner.
    search_request.graph_queries = null;
    search_request.graph_metric = null;
    search_request.graph_metric_rerank = null;
    return search_request;
}

fn graphMetricPostProcessingNeeded(query: graph_query_mod.GraphQuery) bool {
    return query.where_metric.len > 0 or query.order_by.len > 0;
}

fn graphMetricLocalNodeId(node: graph_query_mod.GraphResultNode) ?[]const u8 {
    if (node.table != null) return null;
    return node.key;
}

/// Takes ownership of `local_scores` on success and expands it into graph
/// result order. Qualified rows are deliberately left null.
fn scatterLocalGraphMetricScoresAlloc(
    alloc: Allocator,
    node_count: usize,
    local_node_indexes: []const usize,
    local_scores: []?f64,
) ![]?f64 {
    if (local_node_indexes.len != local_scores.len or local_scores.len > node_count)
        return error.InvalidQueryRequest;
    if (local_scores.len == node_count) {
        for (local_node_indexes, 0..) |result_index, expected_index| {
            if (result_index != expected_index) return error.InvalidQueryRequest;
        }
        return local_scores;
    }
    const scores = try alloc.alloc(?f64, node_count);
    errdefer alloc.free(scores);
    @memset(scores, null);
    var previous_index: ?usize = null;
    for (local_node_indexes, local_scores) |result_index, score| {
        if (result_index >= node_count or (previous_index != null and result_index <= previous_index.?))
            return error.InvalidQueryRequest;
        scores[result_index] = score;
        previous_index = result_index;
    }
    alloc.free(local_scores);
    return scores;
}

test "serverless graph metric column rebasing releases retired memory and rolls back failures" {
    const alloc = std.testing.allocator;
    var handler = HttpHandler{ .alloc = alloc, .api = undefined, .catalog = undefined, .manifests = undefined, .progress = undefined, .query = undefined, .runtime_status = undefined };
    var session = query_mod.QuerySession{ .alloc = alloc, .artifacts = undefined, .manifest = undefined };
    const bytes = 4 * @sizeOf(?f64);
    session.graph_metric_read_budget.limits.max_retained_bytes = 2 * bytes;
    const scores = try alloc.dupe(?f64, &.{ 0, 1, 2, 3 });
    var columns = [_]?HttpHandler.CachedPublicGraphMetricColumn{.{ .scores = scores, .source_rows = &.{ 0, 1, 2, 3 }, .memory = try session.reserveGraphMetricMemory(bytes) }};
    defer {
        alloc.free(columns[0].?.scores);
        columns[0].?.memory.deinit();
    }
    for (0..100) |_| {
        try handler.rebasePublicGraphMetricColumns(&session, &columns, &.{ 0, 1, 2, 3 }, &.{ 0, 1, 2, 3 }, &.{ 0, 1, 2, 3 });
        try std.testing.expectEqual(@as(u64, bytes), session.graph_metric_read_budget.retained_bytes);
    }
    try std.testing.expectError(error.InvalidQueryRequest, handler.rebasePublicGraphMetricColumns(&session, &columns, &.{ 0, 1, 2, 3 }, &.{ 0, 1, 2, 3 }, &.{ 0, 1, 2, 4 }));
    try std.testing.expectEqual(@as(u64, bytes), session.graph_metric_read_budget.retained_bytes);
    try std.testing.expectEqualSlices(?f64, &.{ 0, 1, 2, 3 }, columns[0].?.scores);
}

test "serverless graph metric lookup preserves qualified node identity" {
    const local: graph_query_mod.GraphResultNode = .{ .key = "shared", .depth = 0, .distance = 0 };
    const qualified: graph_query_mod.GraphResultNode = .{ .key = "shared", .table = "entities", .depth = 0, .distance = 0 };
    try std.testing.expectEqualStrings("shared", graphMetricLocalNodeId(local).?);
    try std.testing.expect(graphMetricLocalNodeId(qualified) == null);

    const local_scores = try std.testing.allocator.alloc(?f64, 1);
    local_scores[0] = 42;
    const scattered = try scatterLocalGraphMetricScoresAlloc(
        std.testing.allocator,
        2,
        &.{0},
        local_scores,
    );
    defer std.testing.allocator.free(scattered);
    try std.testing.expectEqual(@as(?f64, 42), scattered[0]);
    try std.testing.expectEqual(@as(?f64, null), scattered[1]);
}

test "serverless graph metric qualified scatter is allocation-failure safe" {
    const Runner = struct {
        fn run(alloc: Allocator) !void {
            const local_scores = try alloc.alloc(?f64, 1);
            local_scores[0] = 7;
            const scattered = scatterLocalGraphMetricScoresAlloc(alloc, 2, &.{0}, local_scores) catch |err| {
                alloc.free(local_scores);
                return err;
            };
            defer alloc.free(scattered);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Runner.run, .{});
}

fn graphMetricDependenciesNeeded(query: graph_query_mod.GraphQuery) bool {
    return query.metrics.len > 0 or graphMetricPostProcessingNeeded(query);
}

fn appendUniqueMetricDependency(
    names: *[graph_query_mod.graph_metric_dependency_limit][]const u8,
    count: *usize,
    name: []const u8,
) void {
    for (names[0..count.*]) |existing| if (std.mem.eql(u8, existing, name)) return;
    std.debug.assert(count.* < names.len);
    names[count.*] = name;
    count.* += 1;
}

fn clampGraphMetricScore(value: f64) f32 {
    if (std.math.isNan(value)) return 0;
    const max = std.math.floatMax(f32);
    return @floatCast(std.math.clamp(value, -max, max));
}

fn stripServerlessGraphMetricStatus(alloc: Allocator, result: *db_types.GraphSearchResult) !void {
    // Projected values intern names in the status list while scoring. Give the
    // output-bounded projection independent ownership before hiding and
    // releasing that internal lifecycle metadata.
    for (result.nodes) |*node| {
        for (node.metrics) |*metric| try metric.ensureNameOwned(alloc);
    }
    for (result.metric_status) |*status| status.deinit(alloc);
    if (result.metric_status.len > 0) alloc.free(result.metric_status);
    result.metric_status = &.{};
}

fn graphResultNodeToDbPathAlloc(alloc: Allocator, node: graph_query_mod.GraphResultNode) !db_types.GraphPath {
    const source_nodes = node.path orelse return error.InvalidGraphQueryResult;
    const source_edges = node.path_edges orelse return error.InvalidGraphQueryResult;
    if (source_edges.len + 1 != source_nodes.len) return error.InvalidGraphQueryResult;

    const nodes = try alloc.alloc([]const u8, source_nodes.len);
    var initialized_nodes: usize = 0;
    errdefer {
        for (nodes[0..initialized_nodes]) |item| alloc.free(item);
        alloc.free(nodes);
    }
    for (source_nodes, 0..) |item, i| {
        nodes[i] = try alloc.dupe(u8, item);
        initialized_nodes += 1;
    }

    var node_tables: []?[]const u8 = &.{};
    var initialized_tables: usize = 0;
    errdefer {
        for (node_tables[0..initialized_tables]) |table| if (table) |value| alloc.free(value);
        if (node_tables.len > 0) alloc.free(node_tables);
    }
    if (node.path_tables) |source_tables| {
        if (source_tables.len != source_nodes.len) return error.InvalidGraphQueryResult;
        node_tables = try alloc.alloc(?[]const u8, source_tables.len);
        @memset(node_tables, null);
        for (source_tables, 0..) |table, i| {
            if (table) |value| node_tables[i] = try alloc.dupe(u8, value);
            initialized_tables += 1;
        }
    }

    const edges = try alloc.alloc(graph_paths.PathEdge, source_edges.len);
    var initialized_edges: usize = 0;
    errdefer {
        for (edges[0..initialized_edges]) |edge| {
            alloc.free(edge.source);
            alloc.free(edge.target);
            alloc.free(edge.edge_type);
            if (edge.metadata.len > 0) alloc.free(edge.metadata);
        }
        alloc.free(edges);
    }
    for (source_edges, 0..) |edge, i| {
        const source = try alloc.dupe(u8, edge.source);
        errdefer alloc.free(source);
        const target = try alloc.dupe(u8, edge.target);
        errdefer alloc.free(target);
        const edge_type = try alloc.dupe(u8, edge.edge_type);
        errdefer alloc.free(edge_type);
        const metadata = if (edge.metadata.len > 0) try alloc.dupe(u8, edge.metadata) else "";
        edges[i] = .{
            .source = source,
            .target = target,
            .edge_type = edge_type,
            .weight = edge.weight,
            .metadata = metadata,
            .traversal_direction = edge.traversal_direction,
        };
        initialized_edges += 1;
    }
    return .{
        .nodes = nodes,
        .node_tables = node_tables,
        .edges = edges,
        .total_weight = node.distance,
        .length = node.depth,
    };
}

fn collectUniquePublicPatternNodesAlloc(
    alloc: Allocator,
    matches: []const db_types.GraphPatternMatch,
) ![]graph_query_mod.GraphResultNode {
    var binding_count: usize = 0;
    for (matches) |match| binding_count = std.math.add(usize, binding_count, match.bindings.len) catch
        return error.QueryCandidateBudgetExceeded;

    var seen = graph_node_identity.BorrowedMap(void){};
    defer seen.deinit(alloc);
    try seen.ensureTotalCapacity(alloc, binding_count);
    var nodes = std.ArrayListUnmanaged(graph_query_mod.GraphResultNode).empty;
    errdefer {
        for (nodes.items) |*result_node| result_node.deinit(alloc);
        nodes.deinit(alloc);
    }
    try nodes.ensureTotalCapacity(alloc, binding_count);

    for (matches) |match| {
        for (match.bindings) |binding| {
            const identity = graph_node_identity.Ref{ .table = binding.node.table, .key = binding.node.key };
            if (seen.contains(identity)) continue;
            const key = try alloc.dupe(u8, binding.node.key);
            const table = if (binding.node.table) |value|
                alloc.dupe(u8, value) catch |err| {
                    alloc.free(key);
                    return err;
                }
            else
                null;
            nodes.appendAssumeCapacity(.{
                .key = key,
                .table = table,
                .depth = binding.node.depth,
                .distance = binding.node.distance,
            });
            const stored = nodes.items[nodes.items.len - 1];
            seen.putAssumeCapacityNoClobber(.{ .table = stored.table, .key = stored.key }, {});
        }
    }
    return try nodes.toOwnedSlice(alloc);
}

fn firstEdgeType(edge_types: ?[]const []const u8) ?[]const u8 {
    const values = edge_types orelse return null;
    if (values.len != 1) return null;
    return values[0];
}

fn dupFieldsAlloc(alloc: Allocator, values: []const []const u8) !?[][]u8 {
    if (values.len == 0) return null;
    const out = try alloc.alloc([]u8, values.len);
    errdefer alloc.free(out);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |value| alloc.free(value);
    }
    for (values, 0..) |value, idx| {
        out[idx] = try alloc.dupe(u8, value);
        initialized += 1;
    }
    return out;
}

fn freeFields(alloc: Allocator, values: ?[][]u8) void {
    const items = values orelse return;
    for (items) |value| alloc.free(value);
    alloc.free(items);
}

fn allocPathNodes(alloc: Allocator, nodes: []const []const u8) ![]const []const u8 {
    const out = try alloc.alloc([]const u8, nodes.len);
    errdefer alloc.free(out);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |node| alloc.free(node);
    }
    for (nodes, 0..) |node, idx| {
        out[idx] = try alloc.dupe(u8, node);
        initialized += 1;
    }
    return out;
}

fn graphResultNodeFromTraversalAlloc(
    alloc: Allocator,
    node: graph_traversal.TraversalResult,
) !graph_query_mod.GraphResultNode {
    const key = try alloc.dupe(u8, node.key);
    errdefer alloc.free(key);
    const table = if (node.target_table) |value| try alloc.dupe(u8, value) else null;
    errdefer if (table) |value| alloc.free(value);
    const path = if (node.path) |value| try allocPathNodes(alloc, value) else null;
    errdefer if (path) |value| freeGraphPath(alloc, value);
    const path_tables = if (path) |value|
        try allocPathTablesFromTerminal(alloc, value.len, node.target_table)
    else
        null;
    errdefer if (path_tables) |values| freeOptionalPathTables(alloc, values);

    return .{
        .key = key,
        .table = table,
        .depth = node.depth,
        .distance = node.distance,
        .path = path,
        .path_tables = path_tables,
        .path_edges = null,
    };
}

fn allocPathTablesFromTerminal(
    alloc: Allocator,
    path_len: usize,
    terminal_table: ?[]const u8,
) !?[]const ?[]const u8 {
    const table = terminal_table orelse return null;
    if (path_len == 0) return null;
    const out = try alloc.alloc(?[]const u8, path_len);
    @memset(out, null);
    errdefer alloc.free(out);
    out[path_len - 1] = try alloc.dupe(u8, table);
    return out;
}

fn freeOptionalPathTables(alloc: Allocator, tables: []const ?[]const u8) void {
    for (tables) |table| if (table) |value| alloc.free(value);
    alloc.free(tables);
}

fn dupGraphPathAlloc(alloc: Allocator, path: [][]u8) ![][]u8 {
    const out = try alloc.alloc([]u8, path.len);
    errdefer alloc.free(out);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |segment| alloc.free(segment);
    }
    for (path, 0..) |segment, idx| {
        out[idx] = try alloc.dupe(u8, segment);
        initialized += 1;
    }
    return out;
}

fn freeGraphPath(alloc: Allocator, path: []const []const u8) void {
    for (path) |segment| alloc.free(segment);
    alloc.free(path);
}

fn dupGraphEdgePathAlloc(alloc: Allocator, path: []query_mod.GraphPathHop) ![]query_types.GraphPathHop {
    const out = try alloc.alloc(query_types.GraphPathHop, path.len);
    errdefer alloc.free(out);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |hop| {
            alloc.free(hop.from_doc_id);
            alloc.free(hop.to_doc_id);
            alloc.free(hop.edge_type);
        }
    }
    for (path, 0..) |hop, idx| {
        const from_doc_id = try alloc.dupe(u8, hop.from_doc_id);
        errdefer alloc.free(from_doc_id);
        const to_doc_id = try alloc.dupe(u8, hop.to_doc_id);
        errdefer alloc.free(to_doc_id);
        const edge_type = try alloc.dupe(u8, hop.edge_type);
        out[idx] = .{
            .from_doc_id = from_doc_id,
            .to_doc_id = to_doc_id,
            .edge_type = edge_type,
            .weight = hop.weight,
            .direction = hop.direction,
        };
        initialized += 1;
    }
    return out;
}

fn freeGraphEdgePath(alloc: Allocator, path: []query_types.GraphPathHop) void {
    for (path) |hop| {
        alloc.free(hop.from_doc_id);
        alloc.free(hop.to_doc_id);
        alloc.free(hop.edge_type);
    }
    alloc.free(path);
}

fn queryEnrichmentStatus(
    status: catalog_types.BuildStatus,
    total_document_count: u64,
) query_types.QueryEnrichmentStatus {
    const processed_document_count = @min(status.enrichment_doc_offset, total_document_count);
    const complete = !status.enrichment_enabled or total_document_count == 0 or
        (status.enrichment_head_version != null and
            status.enrichment_head_version.? == status.head_version and
            processed_document_count >= total_document_count);
    return .{
        .enabled = status.enrichment_enabled,
        .in_progress = status.enrichment_in_progress,
        .complete = complete,
        .stage_source = status.enrichment_stage_source,
        .stage_state = status.enrichment_stage_state,
        .pipeline_version = status.enrichment_pipeline_version,
        .head_version = status.enrichment_head_version,
        .processed_document_count = processed_document_count,
        .total_document_count = total_document_count,
    };
}

fn queryPublicationStatus(status: catalog_types.BuildStatus) query_types.QueryPublicationStatus {
    const has_vector_driver = status.vector_compaction_driver_index_name != null;
    return .{
        .publish_recommended = status.publish_recommended,
        .next_publish_reason = status.next_publish_reason,
        .mutation_tail_resolution = status.mutation_tail_resolution,
        .mutation_tail_compaction_recommended = status.mutation_tail_compaction_recommended,
        .vector_compaction_driver_index_name = status.vector_compaction_driver_index_name,
        .vector_distance_metric = if (has_vector_driver) status.vector_compaction_distance_metric else null,
        .vector_compaction_recommended = has_vector_driver and status.vector_compaction_recommended and status.vector_target_cluster_count != null,
        .vector_cluster_count = if (has_vector_driver) status.vector_cluster_count else null,
        .vector_base_probe_count = if (has_vector_driver) status.vector_base_probe_count else null,
        .vector_shortlist_multiplier = if (has_vector_driver) status.vector_shortlist_multiplier else null,
        .vector_cluster_imbalance = if (has_vector_driver) status.vector_cluster_imbalance else null,
        .vector_cluster_distance_span_max = if (has_vector_driver) status.vector_cluster_distance_span_max else null,
        .vector_target_cluster_count = if (has_vector_driver) status.vector_target_cluster_count else null,
        .vector_target_base_probe_count = if (has_vector_driver) status.vector_target_base_probe_count else null,
        .vector_target_shortlist_multiplier = if (has_vector_driver) status.vector_target_shortlist_multiplier else null,
        .head_document_publish_mode = status.head_document_publish_mode,
        .next_document_publish_mode = status.next_document_publish_mode,
        .document_base_version = status.document_base_version,
        .document_lineage_versions = status.document_lineage_versions,
        .head_republish_recommended = status.head_republish_recommended,
        .pending_materialization_rebuild = status.pending_materialization_rebuild,
        .pending_materialization_families = status.pending_materialization_families,
        .head_artifact_actions = status.head_artifact_actions,
        .head_full_text_index_actions = status.head_full_text_index_actions,
        .head_vector_index_actions = status.head_vector_index_actions,
        .head_sparse_index_actions = status.head_sparse_index_actions,
        .head_graph_index_actions = status.head_graph_index_actions,
        .artifact_actions = status.artifact_actions,
        .full_text_index_actions = status.full_text_index_actions,
        .vector_index_actions = status.vector_index_actions,
        .sparse_index_actions = status.sparse_index_actions,
        .graph_index_actions = status.graph_index_actions,
        .head_derived_output_actions = status.head_derived_output_actions,
        .derived_output_actions = status.derived_output_actions,
        .derived_output_resolutions = status.derived_output_resolutions,
        .pending_records = status.pending_records,
    };
}

fn cloneFullTextIndexPublicationActionsAlloc(
    alloc: Allocator,
    items: []const catalog_types.FullTextIndexPublicationAction,
) ![]catalog_types.FullTextIndexPublicationAction {
    const out = try alloc.alloc(catalog_types.FullTextIndexPublicationAction, items.len);
    errdefer alloc.free(out);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |*entry| entry.deinit(alloc);
    }
    for (items, 0..) |item, idx| {
        out[idx] = .{
            .name = try alloc.dupe(u8, item.name),
            .action = item.action,
            .source_mode = item.source_mode,
            .chunked_source_count = item.chunked_source_count,
        };
        initialized += 1;
    }
    return out;
}

fn cloneNamedArtifactPublicationActionsAlloc(
    alloc: Allocator,
    items: []const catalog_types.NamedArtifactPublicationAction,
) ![]catalog_types.NamedArtifactPublicationAction {
    const out = try alloc.alloc(catalog_types.NamedArtifactPublicationAction, items.len);
    errdefer alloc.free(out);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |*entry| entry.deinit(alloc);
    }
    for (items, 0..) |item, idx| {
        out[idx] = .{
            .name = try alloc.dupe(u8, item.name),
            .action = item.action,
        };
        initialized += 1;
    }
    return out;
}

fn cloneQueryPublicationStatusAlloc(
    alloc: Allocator,
    status: catalog_types.BuildStatus,
) !query_types.QueryPublicationStatus {
    var result = queryPublicationStatus(status);
    result.vector_compaction_driver_index_name = null;
    result.head_full_text_index_actions = &.{};
    result.head_vector_index_actions = &.{};
    result.head_sparse_index_actions = &.{};
    result.head_graph_index_actions = &.{};
    result.full_text_index_actions = &.{};
    result.vector_index_actions = &.{};
    result.sparse_index_actions = &.{};
    result.graph_index_actions = &.{};
    errdefer deinitQueryPublicationStatus(alloc, &result);

    if (status.vector_compaction_driver_index_name) |value| {
        result.vector_compaction_driver_index_name = try alloc.dupe(u8, value);
    }
    result.head_full_text_index_actions = try cloneFullTextIndexPublicationActionsAlloc(alloc, status.head_full_text_index_actions);
    result.head_vector_index_actions = try cloneNamedArtifactPublicationActionsAlloc(alloc, status.head_vector_index_actions);
    result.head_sparse_index_actions = try cloneNamedArtifactPublicationActionsAlloc(alloc, status.head_sparse_index_actions);
    result.head_graph_index_actions = try cloneNamedArtifactPublicationActionsAlloc(alloc, status.head_graph_index_actions);
    result.full_text_index_actions = try cloneFullTextIndexPublicationActionsAlloc(alloc, status.full_text_index_actions);
    result.vector_index_actions = try cloneNamedArtifactPublicationActionsAlloc(alloc, status.vector_index_actions);
    result.sparse_index_actions = try cloneNamedArtifactPublicationActionsAlloc(alloc, status.sparse_index_actions);
    result.graph_index_actions = try cloneNamedArtifactPublicationActionsAlloc(alloc, status.graph_index_actions);
    return result;
}

fn deinitQueryPublicationStatus(
    alloc: Allocator,
    status: *query_types.QueryPublicationStatus,
) void {
    if (status.vector_compaction_driver_index_name) |value| alloc.free(@constCast(value));
    for (@constCast(status.head_full_text_index_actions)) |*entry| entry.deinit(alloc);
    if (status.head_full_text_index_actions.len > 0) alloc.free(@constCast(status.head_full_text_index_actions));
    for (@constCast(status.head_vector_index_actions)) |*entry| entry.deinit(alloc);
    if (status.head_vector_index_actions.len > 0) alloc.free(@constCast(status.head_vector_index_actions));
    for (@constCast(status.head_sparse_index_actions)) |*entry| entry.deinit(alloc);
    if (status.head_sparse_index_actions.len > 0) alloc.free(@constCast(status.head_sparse_index_actions));
    for (@constCast(status.head_graph_index_actions)) |*entry| entry.deinit(alloc);
    if (status.head_graph_index_actions.len > 0) alloc.free(@constCast(status.head_graph_index_actions));
    for (@constCast(status.full_text_index_actions)) |*entry| entry.deinit(alloc);
    if (status.full_text_index_actions.len > 0) alloc.free(@constCast(status.full_text_index_actions));
    for (@constCast(status.vector_index_actions)) |*entry| entry.deinit(alloc);
    if (status.vector_index_actions.len > 0) alloc.free(@constCast(status.vector_index_actions));
    for (@constCast(status.sparse_index_actions)) |*entry| entry.deinit(alloc);
    if (status.sparse_index_actions.len > 0) alloc.free(@constCast(status.sparse_index_actions));
    for (@constCast(status.graph_index_actions)) |*entry| entry.deinit(alloc);
    if (status.graph_index_actions.len > 0) alloc.free(@constCast(status.graph_index_actions));
    status.* = undefined;
}

fn freeMaterializerMutations(alloc: Allocator, mutations: []query_materializer.Mutation) void {
    for (mutations) |mutation| {
        alloc.free(@constCast(mutation.doc_id));
        if (mutation.body) |body| alloc.free(@constCast(body));
    }
    alloc.free(mutations);
}

fn allocMaterializedDocumentsFromDocumentEntries(alloc: Allocator, entries: []const document_segment_mod.Entry) ![]query_materializer.Document {
    const docs = try alloc.alloc(query_materializer.Document, entries.len);
    errdefer alloc.free(docs);

    var initialized: usize = 0;
    errdefer {
        for (docs[0..initialized]) |*doc| doc.deinit(alloc);
    }

    for (entries, 0..) |entry, idx| {
        docs[idx] = .{
            .doc_id = try alloc.dupe(u8, entry.doc_id),
            .body = try alloc.dupe(u8, entry.body),
            .last_lsn = entry.last_lsn,
            .last_timestamp_ns = entry.last_timestamp_ns,
        };
        initialized += 1;
    }
    return docs;
}

fn allocMaterializerMutationsFromEntries(alloc: Allocator, entries: []const segment_mod.Entry) ![]query_materializer.Mutation {
    const mutations = try alloc.alloc(query_materializer.Mutation, entries.len);
    errdefer alloc.free(mutations);

    var initialized: usize = 0;
    errdefer freeMaterializerMutations(alloc, mutations[0..initialized]);

    for (entries, 0..) |entry, idx| {
        mutations[idx] = .{
            .lsn = entry.lsn,
            .timestamp_ns = entry.timestamp_ns,
            .kind = entry.kind,
            .doc_id = try alloc.dupe(u8, entry.doc_id),
            .body = if (entry.body) |body| try alloc.dupe(u8, body) else null,
        };
        initialized += 1;
    }
    return mutations;
}

fn cloneMaterializedDocumentsAlloc(alloc: Allocator, docs: []const query_materializer.Document) ![]query_materializer.Document {
    const cloned = try alloc.alloc(query_materializer.Document, docs.len);
    errdefer alloc.free(cloned);

    var initialized: usize = 0;
    errdefer {
        for (cloned[0..initialized]) |*doc| doc.deinit(alloc);
    }

    for (docs, 0..) |doc, idx| {
        cloned[idx] = .{
            .doc_id = try alloc.dupe(u8, doc.doc_id),
            .body = try alloc.dupe(u8, doc.body),
            .source_input_bytes = doc.source_input_bytes,
            .last_lsn = doc.last_lsn,
            .last_timestamp_ns = doc.last_timestamp_ns,
        };
        initialized += 1;
    }
    return cloned;
}

fn parseHeadPublishRequest(alloc: Allocator, body: []const u8) !api_types.HeadPublishRequest {
    var parsed = try record_reader.parseFromSlice(api_types.HeadPublishRequest, alloc, body, .{});
    defer parsed.deinit();
    return parsed.value;
}

fn parseIngestBatchRequest(alloc: Allocator, namespace: []const u8, body: []const u8) !api_types.IngestBatchRequest {
    const ParsedMutation = struct {
        kind: []const u8,
        doc_id: []const u8,
        body: ?[]const u8 = null,
    };
    const ParsedRequest = struct {
        timestamp_ns: u64,
        mutations: []ParsedMutation,
    };

    var parsed = try record_reader.parseFromSlice(ParsedRequest, alloc, body, .{});
    defer parsed.deinit();

    const mutations = try alloc.alloc(api_types.DocumentMutation, parsed.value.mutations.len);
    errdefer alloc.free(mutations);

    var initialized: usize = 0;
    errdefer {
        for (mutations[0..initialized]) |*mutation| mutation.deinit(alloc);
    }

    for (parsed.value.mutations, 0..) |mutation, idx| {
        const doc_id = try alloc.dupe(u8, mutation.doc_id);
        errdefer alloc.free(doc_id);
        const mutation_body = if (mutation.body) |body_value| try alloc.dupe(u8, body_value) else null;
        errdefer if (mutation_body) |owned| alloc.free(owned);
        mutations[idx] = .{
            .kind = try parseMutationKind(mutation.kind),
            .doc_id = doc_id,
            .body = mutation_body,
        };
        initialized += 1;
    }

    return .{
        .namespace = namespace,
        .timestamp_ns = parsed.value.timestamp_ns,
        .mutations = mutations,
    };
}

fn lowerTableIngestMutationsAlloc(
    alloc: Allocator,
    input_mutations: []const api_types.TableIngestMutationInput,
) ![]api_types.DocumentMutation {
    const mutations = try alloc.alloc(api_types.DocumentMutation, input_mutations.len);
    errdefer alloc.free(mutations);
    for (input_mutations, 0..) |mutation, idx| {
        mutations[idx] = switch (mutation.kind) {
            .checkpoint, .enriched, .prepared, .catalog => return error.InvalidDocumentMutation,
            .upsert => switch (mutation.document) {
                .object => |document| .{
                    .kind = .upsert,
                    .doc_id = mutation.doc_id,
                    .body = document.bytes,
                },
                .absent, .null_value, .non_object => return error.InvalidDocumentMutation,
            },
            .delete => switch (mutation.document) {
                .absent => .{
                    .kind = .delete,
                    .doc_id = mutation.doc_id,
                },
                .null_value, .object, .non_object => return error.InvalidDocumentMutation,
            },
        };
    }
    return mutations;
}

test "serverless multiprovider replacement batches need no read services and unwind every allocation" {
    const Runner = struct {
        fn run(a: Allocator) !void {
            // No query/catalog/WAL service is installed: replacements must
            // depend only on the admitted request's owned input bytes.
            var handler: HttpHandler = undefined;
            handler.alloc = a;
            handler.live_read_options = null;
            const mutations = try handler.resolveTableBatchMutationsAlloc("unused", .{
                .writes = &.{ .{ .key = "a", .value = "{\"v\":1}" }, .{ .key = "b", .value = "{\"v\":2}" } },
                .deletes = &.{ "c", "d" },
            }, .none, null);
            defer freeDocumentMutations(a, mutations);
            try std.testing.expectEqual(@as(usize, 4), mutations.len);
            try std.testing.expectEqual(api_types.MutationKind.delete, mutations[0].kind);
            try std.testing.expectEqualStrings("c", mutations[0].doc_id);
            try std.testing.expectEqualStrings("{\"v\":2}", mutations[3].body.?);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Runner.run, .{});
}

test "serverless seed transforms compose with same-batch source mutations" {
    const a = std.testing.allocator;
    var handler: HttpHandler = undefined;
    handler.alloc = a;
    handler.live_read_options = null;
    const mutations = try handler.resolveTableBatchMutationsAlloc("unused", .{
        .writes = &.{ .{ .key = "row", .value = "{\"v\":1}" }, .{ .key = "deleted", .value = "{}" } },
        .deletes = &.{"deleted"},
        .transforms = &.{
            .{ .key = "row", .operations = &.{.{ .op = .set, .path = "_artifacts.notes", .value_json = "{\"value\":\"seed\"}" }} },
            .{ .key = "row", .operations = &.{.{ .op = .set, .path = "n", .value_json = "2" }} },
            .{ .key = "deleted", .operations = &.{.{ .op = .set, .path = "v", .value_json = "3" }} },
        },
    }, .none, null);
    defer freeDocumentMutations(a, mutations);
    try std.testing.expectEqual(@as(usize, 2), mutations.len);
    try std.testing.expectEqual(api_types.MutationKind.delete, mutations[0].kind);
    try std.testing.expectEqualStrings("{\"v\":1,\"_artifacts\":{\"notes\":{\"value\":\"seed\"}},\"n\":2}", mutations[1].body.?);
}

test "serverless public table mutation admission lowers embedded object documents without copying" {
    const alloc = std.testing.allocator;
    var valid = try ant_json.parseFromSlice(api_types.TableIngestBatchInputBody, alloc,
        \\{"timestamp_ns":1,"mutations":[{"kind":"upsert","doc_id":"doc-a","document":{"body":"alpha"}},{"kind":"delete","doc_id":"doc-b"}]}
    , .{});
    defer valid.deinit();
    const mutations = try lowerTableIngestMutationsAlloc(alloc, valid.value.mutations);
    defer alloc.free(mutations);
    try std.testing.expectEqual(@as(usize, 2), mutations.len);
    try std.testing.expectEqualStrings("{\"body\":\"alpha\"}", mutations[0].body.?);
    try std.testing.expect(mutations[0].body.?.ptr == valid.value.mutations[0].document.object.bytes.ptr);

    inline for (.{
        \\{"timestamp_ns":1,"mutations":[{"kind":"upsert","doc_id":"doc-a","document":"plain text"}]}
        ,
        \\{"timestamp_ns":1,"mutations":[{"kind":"upsert","doc_id":"doc-a","document":42}]}
        ,
        \\{"timestamp_ns":1,"mutations":[{"kind":"upsert","doc_id":"doc-a","document":[1,2]}]}
        ,
        \\{"timestamp_ns":1,"mutations":[{"kind":"upsert","doc_id":"doc-a"}]}
        ,
        \\{"timestamp_ns":1,"mutations":[{"kind":"delete","doc_id":"doc-a","document":null}]}
        ,
        \\{"timestamp_ns":1,"mutations":[{"kind":"delete","doc_id":"doc-a","document":{}}]}
        ,
    }) |invalid| {
        var parsed = try ant_json.parseFromSlice(api_types.TableIngestBatchInputBody, alloc, invalid, .{});
        defer parsed.deinit();
        try std.testing.expectError(
            error.InvalidDocumentMutation,
            lowerTableIngestMutationsAlloc(alloc, parsed.value.mutations),
        );
    }

    try std.testing.expectError(
        error.UnexpectedToken,
        ant_json.parseFromSlice(api_types.TableIngestBatchInputBody, alloc, "[]", .{}),
    );
}

fn parseEnsureNamespaceRequest(alloc: Allocator, body: []const u8) !api_types.EnsureNamespaceRequest {
    if (std.mem.trim(u8, body, &std.ascii.whitespace).len == 0) return .{};
    var parsed = try record_reader.parseFromSlice(api_types.EnsureNamespaceRequest, alloc, body, .{});
    defer parsed.deinit();
    return parsed.value;
}

fn allocRequestedFieldsFromRequest(
    alloc: Allocator,
    request: metadata_openapi.QueryRequest,
) ![]std.json.Value {
    const fields = request.fields orelse return try alloc.alloc(std.json.Value, 0);
    const out = try alloc.alloc(std.json.Value, fields.len);
    errdefer alloc.free(out);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |*item| deinitJsonValue(alloc, item);
    }
    for (fields, 0..) |field, idx| {
        out[idx] = .{ .string = try alloc.dupe(u8, field) };
        initialized = idx + 1;
    }
    return out;
}

fn parseEnsureTableRequest(alloc: Allocator, body: []const u8) !api_types.EnsureTableRequest {
    const EnsureTableRequestInput = struct {
        created_at_ns: u64 = 0,
        policy: ?api_types.NamespacePolicyRequest = null,
        schema_json: ?[]const u8 = null,
        schema: ?std.json.Value = null,
        read_schema_json: ?[]const u8 = null,
        read_schema: ?std.json.Value = null,
        indexes_json: ?[]const u8 = null,
        indexes: ?std.json.Value = null,
    };

    if (std.mem.trim(u8, body, &std.ascii.whitespace).len == 0) return .{};

    var parsed = try record_reader.parseFromSlice(EnsureTableRequestInput, alloc, body, .{});
    defer parsed.deinit();
    // The serialized spelling has precedence. It must not mask a managed
    // directive supplied alongside it through the structured spelling.
    inline for (.{ parsed.value.schema, parsed.value.read_schema }) |schema| {
        if (schema) |value| if (value == .object and @import("antfly_local_sources").schema_table_schema_impl.requestsManagedEncryption(value.object))
            return error.InvalidTableRequest;
    }
    var out: api_types.EnsureTableRequest = .{};
    errdefer out.deinit(alloc);
    out.created_at_ns = parsed.value.created_at_ns;
    out.policy = parsed.value.policy;
    out.schema_json = if (parsed.value.schema_json) |value|
        try alloc.dupe(u8, value)
    else if (parsed.value.schema) |value|
        try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(value, .{})})
    else
        null;
    out.read_schema_json = if (parsed.value.read_schema_json) |value|
        try alloc.dupe(u8, value)
    else if (parsed.value.read_schema) |value|
        try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(value, .{})})
    else
        null;
    out.indexes_json = if (parsed.value.indexes) |value|
        table_contract.normalizeTableDefinitionIndexesValueAlloc(alloc, value) catch return error.InvalidTableRequest
    else if (parsed.value.indexes_json) |value|
        try alloc.dupe(u8, value)
    else
        null;
    return out;
}

test "managed enrollment cannot downgrade in serverless read or write schema aliases" {
    const a = std.testing.allocator;
    for ([_][]const u8{
        "{\"schema\":{\"managed_encryption\":{}},\"schema_json\":\"{}\"}",
        "{\"read_schema\":{\"storage_mode\":\"protected_document\"},\"read_schema_json\":\"{}\"}",
    }) |body| try std.testing.expectError(error.InvalidTableRequest, parseEnsureTableRequest(a, body));
    for ([_][]const u8{
        "{\"schema_json\":\"{\\\"managed_encryption\\\":{}}\"}",
        "{\"read_schema_json\":\"{\\\"managed_encryption\\\":{}}\"}",
    }) |body| {
        var req = try parseEnsureTableRequest(a, body);
        defer req.deinit(a);
        try std.testing.expectError(error.InvalidTableSchema, @import("../catalog/storage_capabilities.zig").requireDefinition(a, req.schema_json orelse "", req.read_schema_json orelse "", ""));
    }
}

const ServerlessIndexStatus = struct {
    readiness_ready: bool,
    readiness_incarnation: ?u64,
    rebuilding: bool,
    backfill_active: bool,
    doc_count: u64,
    total_indexed: u64,
    materialization_blocked: bool = false,
    materialization_blocker: ?[]const u8 = null,
    planned_publication_action: ?catalog_types.ArtifactPublicationAction = null,
    head_publication_action: ?catalog_types.ArtifactPublicationAction = null,
    vector_compaction_driver: bool = false,
    vector_compaction_recommended: bool = false,
    vector_distance_metric: ?shared_vector.DistanceMetric = null,
    vector_cluster_count: ?u32 = null,
    vector_base_probe_count: ?u32 = null,
    vector_shortlist_multiplier: ?u32 = null,
    vector_cluster_imbalance: ?f32 = null,
    vector_cluster_distance_span_max: ?f32 = null,
    vector_target_cluster_count: ?u32 = null,
    vector_target_base_probe_count: ?u32 = null,
    vector_target_shortlist_multiplier: ?u32 = null,
    full_text_source_mode: ?catalog_types.FullTextSourceMode = null,
    chunked_source_count: usize = 0,
};

const GraphMetricMaterializationState = enum {
    unsupported,
    pending,
    ready,
    rejected,
    stale,
    unavailable,
};

const ServerlessGraphMetricStatus = struct {
    index_name: []u8,
    metric_name: []u8,
    kind: graph_mod.GraphMetricKind,
    state: GraphMetricMaterializationState = .pending,
    rejection_reason: graph_metric_segment_mod.RejectionReason = .none,
    config_fingerprint: u64,
    materializer_fingerprint: u64 = 0,
    published_generation: u64 = 0,

    pub fn deinit(self: *ServerlessGraphMetricStatus, alloc: Allocator) void {
        alloc.free(self.index_name);
        alloc.free(self.metric_name);
        self.* = undefined;
    }
};

fn freeServerlessGraphMetricStatuses(alloc: Allocator, statuses: []ServerlessGraphMetricStatus) void {
    for (statuses) |*status| status.deinit(alloc);
    if (statuses.len > 0) alloc.free(statuses);
}

fn graphMetricStatusesForIndex(
    statuses: []const ServerlessGraphMetricStatus,
    index_name: []const u8,
) []const ServerlessGraphMetricStatus {
    var start: ?usize = null;
    var end: usize = 0;
    for (statuses, 0..) |status, i| {
        if (!std.mem.eql(u8, status.index_name, index_name)) {
            if (start != null) break;
            continue;
        }
        if (start == null) start = i;
        end = i + 1;
    }
    return if (start) |value| statuses[value..end] else &.{};
}

fn encodeServerlessIndexListAlloc(
    alloc: Allocator,
    indexes_json: []const u8,
    status: catalog_types.BuildStatus,
) ![]u8 {
    return try encodeServerlessIndexListWithGraphMetricsAlloc(alloc, indexes_json, status, &.{});
}

fn encodeServerlessIndexListWithGraphMetricsAlloc(
    alloc: Allocator,
    indexes_json: []const u8,
    status: catalog_types.BuildStatus,
    graph_metric_statuses: []const ServerlessGraphMetricStatus,
) ![]u8 {
    const config_map_json = try indexes_api.encodeIndexConfigMap(alloc, indexes_json);
    defer alloc.free(config_map_json);
    var parsed = try record_reader.parseFromSlice(JsonValueMap, alloc, config_map_json, .{});
    defer parsed.deinit();

    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    try out.append(alloc, '[');
    var first = true;
    var it = parsed.value.map.iterator();
    while (it.next()) |entry| {
        // Named enrichments are listed by their own route, not as indexes.
        if (catalog_mod.named_enrichments.isReservedEntry(entry.key_ptr.*)) continue;
        if (!first) try out.append(alloc, ',');
        first = false;
        try appendServerlessIndexEntry(alloc, &out, entry.key_ptr.*, entry.value_ptr.*, status, graph_metric_statuses);
    }
    try out.append(alloc, ']');
    return try out.toOwnedSlice(alloc);
}

fn encodeServerlessSingleIndexAlloc(
    alloc: Allocator,
    indexes_json: []const u8,
    index_name: []const u8,
    status: catalog_types.BuildStatus,
) !?[]u8 {
    return try encodeServerlessSingleIndexWithGraphMetricsAlloc(alloc, indexes_json, index_name, status, &.{});
}

fn encodeServerlessSingleIndexWithGraphMetricsAlloc(
    alloc: Allocator,
    indexes_json: []const u8,
    index_name: []const u8,
    status: catalog_types.BuildStatus,
    graph_metric_statuses: []const ServerlessGraphMetricStatus,
) !?[]u8 {
    const config_json = try indexes_api.encodeSingleIndexConfig(alloc, indexes_json, index_name);
    defer if (config_json) |value| alloc.free(value);
    const encoded = config_json orelse return null;
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, encoded, .{});
    defer parsed.deinit();
    const config = parsed.value;

    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    try appendServerlessIndexEntry(alloc, &out, index_name, config, status, graph_metric_statuses);
    return try out.toOwnedSlice(alloc);
}

fn appendServerlessIndexEntry(
    alloc: Allocator,
    out: *std.ArrayListUnmanaged(u8),
    index_name: []const u8,
    config: std.json.Value,
    status: catalog_types.BuildStatus,
    graph_metric_statuses: []const ServerlessGraphMetricStatus,
) !void {
    const config_json = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(config, .{})});
    defer alloc.free(config_json);
    const index_metric_statuses = graphMetricStatusesForIndex(graph_metric_statuses, index_name);
    const runtime = try serverlessIndexStatus(index_name, config, status, index_metric_statuses);
    try out.appendSlice(alloc, "{\"config\":");
    try out.appendSlice(alloc, config_json);
    try out.appendSlice(alloc, ",\"status\":");
    try appendServerlessIndexStatusJson(alloc, out, runtime, index_metric_statuses);
    try out.appendSlice(alloc, ",\"shard_status\":{}}");
}

fn appendServerlessIndexStatusJson(
    alloc: Allocator,
    out: *std.ArrayListUnmanaged(u8),
    status: ServerlessIndexStatus,
    graph_metric_statuses: []const ServerlessGraphMetricStatus,
) !void {
    const milestone = .{
        .reached = status.readiness_ready,
        .blockers = @as([]const []const u8, if (status.readiness_ready) &.{} else if (status.materialization_blocked) &.{ "runtime_observation", "publication" } else &.{"publication"}),
    };
    const milestones = try std.json.Stringify.valueAlloc(alloc, .{ .queryable = milestone, .complete = milestone }, .{});
    defer alloc.free(milestones);
    try out.appendSlice(alloc, "{\"milestones\":");
    try out.appendSlice(alloc, milestones);
    try out.appendSlice(alloc, ",\"readiness_state\":");
    try out.appendSlice(alloc, if (status.readiness_ready) "\"ready\"" else "\"pending\"");
    if (status.readiness_incarnation) |incarnation| {
        try out.print(alloc, ",\"incarnation\":\"g-{x:0>16}\"", .{incarnation});
    }
    try out.appendSlice(alloc, ",\"pending_reasons\":");
    if (status.readiness_ready) {
        try out.appendSlice(alloc, "[]");
    } else if (status.materialization_blocked) {
        try out.appendSlice(alloc, "[\"runtime_unavailable\",\"publication\"]");
    } else {
        try out.appendSlice(alloc, "[\"publication\"]");
    }
    try out.appendSlice(alloc, ",\"rebuilding\":");
    try out.appendSlice(alloc, if (status.rebuilding) "true" else "false");
    try out.appendSlice(alloc, ",\"backfill_active\":");
    try out.appendSlice(alloc, if (status.backfill_active) "true" else "false");
    const counts = try std.fmt.allocPrint(
        alloc,
        ",\"doc_count\":{},\"total_indexed\":{},\"materialization_blocked\":{s}",
        .{
            status.doc_count,
            status.total_indexed,
            if (status.materialization_blocked) "true" else "false",
        },
    );
    defer alloc.free(counts);
    try out.appendSlice(alloc, counts);
    if (status.materialization_blocker) |blocker| {
        const encoded_blocker = try std.json.Stringify.valueAlloc(alloc, blocker, .{});
        defer alloc.free(encoded_blocker);
        const encoded_field = try std.fmt.allocPrint(
            alloc,
            ",\"materialization_blocker\":{s}",
            .{encoded_blocker},
        );
        defer alloc.free(encoded_field);
        try out.appendSlice(alloc, encoded_field);
    }
    if (status.planned_publication_action) |action| {
        const encoded_action = try std.json.Stringify.valueAlloc(alloc, action, .{});
        defer alloc.free(encoded_action);
        const encoded_field = try std.fmt.allocPrint(
            alloc,
            ",\"planned_publication_action\":{s}",
            .{encoded_action},
        );
        defer alloc.free(encoded_field);
        try out.appendSlice(alloc, encoded_field);
    }
    if (status.head_publication_action) |action| {
        const encoded_action = try std.json.Stringify.valueAlloc(alloc, action, .{});
        defer alloc.free(encoded_action);
        const encoded_field = try std.fmt.allocPrint(
            alloc,
            ",\"head_publication_action\":{s}",
            .{encoded_action},
        );
        defer alloc.free(encoded_field);
        try out.appendSlice(alloc, encoded_field);
    }
    const encoded_vector_compaction = try std.fmt.allocPrint(
        alloc,
        ",\"vector_compaction_driver\":{s},\"vector_compaction_recommended\":{s}",
        .{
            if (status.vector_compaction_driver) "true" else "false",
            if (status.vector_compaction_recommended) "true" else "false",
        },
    );
    defer alloc.free(encoded_vector_compaction);
    try out.appendSlice(alloc, encoded_vector_compaction);
    if (status.vector_compaction_driver) {
        try out.appendSlice(alloc, ",\"vector_distance_metric\":");
        if (status.vector_distance_metric) |value| {
            const encoded_metric = try std.fmt.allocPrint(alloc, "\"{s}\"", .{@tagName(value)});
            defer alloc.free(encoded_metric);
            try out.appendSlice(alloc, encoded_metric);
        } else try out.appendSlice(alloc, "null");
        try out.appendSlice(alloc, ",\"vector_cluster_count\":");
        if (status.vector_cluster_count) |value|
            try out.print(alloc, "{}", .{value})
        else
            try out.appendSlice(alloc, "null");
        try out.appendSlice(alloc, ",\"vector_base_probe_count\":");
        if (status.vector_base_probe_count) |value|
            try out.print(alloc, "{}", .{value})
        else
            try out.appendSlice(alloc, "null");
        try out.appendSlice(alloc, ",\"vector_shortlist_multiplier\":");
        if (status.vector_shortlist_multiplier) |value|
            try out.print(alloc, "{}", .{value})
        else
            try out.appendSlice(alloc, "null");
        try out.appendSlice(alloc, ",\"vector_cluster_imbalance\":");
        if (status.vector_cluster_imbalance) |value|
            try out.print(alloc, "{d}", .{value})
        else
            try out.appendSlice(alloc, "null");
        try out.appendSlice(alloc, ",\"vector_cluster_distance_span_max\":");
        if (status.vector_cluster_distance_span_max) |value|
            try out.print(alloc, "{d}", .{value})
        else
            try out.appendSlice(alloc, "null");
        try out.appendSlice(alloc, ",\"vector_target_cluster_count\":");
        if (status.vector_target_cluster_count) |value|
            try out.print(alloc, "{}", .{value})
        else
            try out.appendSlice(alloc, "null");
        try out.appendSlice(alloc, ",\"vector_target_base_probe_count\":");
        if (status.vector_target_base_probe_count) |value|
            try out.print(alloc, "{}", .{value})
        else
            try out.appendSlice(alloc, "null");
        try out.appendSlice(alloc, ",\"vector_target_shortlist_multiplier\":");
        if (status.vector_target_shortlist_multiplier) |value|
            try out.print(alloc, "{}", .{value})
        else
            try out.appendSlice(alloc, "null");
    }
    if (status.full_text_source_mode) |source_mode| {
        const encoded_mode = try std.json.Stringify.valueAlloc(alloc, source_mode, .{});
        defer alloc.free(encoded_mode);
        const encoded_chunk_count = try std.fmt.allocPrint(
            alloc,
            ",\"full_text_source_mode\":{s},\"chunked_source_count\":{},\"chunked_full_text\":{s}",
            .{
                encoded_mode,
                status.chunked_source_count,
                if (status.chunked_source_count > 0) "true" else "false",
            },
        );
        defer alloc.free(encoded_chunk_count);
        try out.appendSlice(alloc, encoded_chunk_count);
    }
    if (graph_metric_statuses.len > 0) {
        try out.appendSlice(alloc, ",\"graph_metrics\":[");
        for (graph_metric_statuses, 0..) |metric, i| {
            if (i > 0) try out.append(alloc, ',');
            const encoded_name = try std.json.Stringify.valueAlloc(alloc, metric.metric_name, .{});
            defer alloc.free(encoded_name);
            try out.print(
                alloc,
                "{{\"name\":{s},\"kind\":\"{s}\",\"state\":\"{s}\",\"config_fingerprint\":\"{x:0>16}\",\"materializer_fingerprint\":\"{x:0>16}\",\"published_generation\":{}",
                .{
                    encoded_name,
                    @tagName(metric.kind),
                    @tagName(metric.state),
                    metric.config_fingerprint,
                    metric.materializer_fingerprint,
                    metric.published_generation,
                },
            );
            if (metric.rejection_reason != .none) {
                try out.print(alloc, ",\"rejection_reason\":\"{s}\"", .{@tagName(metric.rejection_reason)});
            }
            if (metric.state == .unsupported) {
                try out.appendSlice(alloc, ",\"unavailable_reason\":\"graph_metric_publication_not_enabled\",\"retryable\":false");
            }
            try out.append(alloc, '}');
        }
        try out.append(alloc, ']');
    }
    try out.append(alloc, '}');
}

fn serverlessIndexStatus(
    index_name: []const u8,
    config: std.json.Value,
    status: catalog_types.BuildStatus,
    graph_metric_statuses: []const ServerlessGraphMetricStatus,
) !ServerlessIndexStatus {
    if (config != .object) return error.InvalidTableIndexMetadata;
    const kind = switch (indexes_api.inferIndexType(index_name, config) orelse return error.InvalidTableIndexMetadata) {
        .full_text => "full_text",
        .embeddings => "embeddings",
        .graph => "graph",
        .algebraic => "algebraic",
        // Relational definitions belong to the schema catalog, not the
        // artifact publication journal. Never infer their readiness from a
        // full-text/vector WAL head if corrupt metadata puts one here.
        .relational => return error.InvalidTableIndexMetadata,
    };

    const has_documents = status.enrichment_total_document_count != 0 or status.latest_wal_lsn != 0;
    const full_text_action = findFullTextIndexPublicationAction(status.full_text_index_actions, index_name);
    const head_full_text_action = findFullTextIndexPublicationAction(status.head_full_text_index_actions, index_name);
    const vector_action = findNamedArtifactPublicationAction(status.vector_index_actions, index_name);
    const head_vector_action = findNamedArtifactPublicationAction(status.head_vector_index_actions, index_name);
    const sparse_action = findNamedArtifactPublicationAction(status.sparse_index_actions, index_name);
    const head_sparse_action = findNamedArtifactPublicationAction(status.head_sparse_index_actions, index_name);
    const graph_action = findNamedArtifactPublicationAction(status.graph_index_actions, index_name);
    const head_graph_action = findNamedArtifactPublicationAction(status.head_graph_index_actions, index_name);
    const config_action = findIndexConfigPublicationStatus(status.index_config_actions, index_name);
    const config_published = if (config_action) |action| action.action == .reuse else false;
    const built = if (std.mem.eql(u8, kind, "full_text")) blk: {
        if (full_text_action) |action| {
            break :blk action.action == .reuse;
        }
        break :blk status.head_version != 0;
    } else if (std.mem.eql(u8, kind, "embeddings")) blk: {
        const sparse = if (config.object.get("sparse")) |value| switch (value) {
            .bool => |flag| flag,
            else => return error.InvalidTableIndexMetadata,
        } else false;
        if (sparse) {
            if (sparse_action) |action| {
                break :blk action.action == .reuse;
            }
            break :blk search_sources.containsSparseIndexName(status.materialized_search_sources, index_name);
        }
        if (vector_action) |action| {
            break :blk action.action == .reuse;
        }
        break :blk search_sources.containsVectorIndexName(status.materialized_search_sources, index_name);
    } else if (std.mem.eql(u8, kind, "graph")) blk: {
        if (graph_action) |action| {
            break :blk action.action == .reuse;
        }
        break :blk status.head_version != 0;
    } else if (std.mem.eql(u8, kind, "algebraic")) blk: {
        break :blk config_published;
    } else return error.InvalidTableIndexMetadata;

    const doc_count: u64 = if (built)
        if (status.enrichment_total_document_count != 0)
            status.enrichment_total_document_count
        else if (has_documents)
            1
        else
            0
    else
        0;
    var graph_metric_blocked = false;
    for (graph_metric_statuses) |metric| {
        if (metric.state != .ready) {
            graph_metric_blocked = true;
            break;
        }
    }
    const materialization_blocker: ?[]const u8 = if (std.mem.eql(u8, kind, "full_text")) blk: {
        if (full_text_action) |action| {
            if (action.chunked_source_count > 0 and status.pending_materialization_families.chunk_preview) break :blk "chunk_preview";
        }
        if (status.pending_materialization_families.full_text) break :blk "full_text";
        break :blk null;
    } else if (std.mem.eql(u8, kind, "embeddings")) blk: {
        const sparse = try isSparseEmbeddingsIndex(config);
        if (sparse) {
            if (status.pending_materialization_families.sparse_vector) break :blk "lexical_sparse";
            break :blk null;
        }
        if (indexUsesChunkEmbeddings(config) and status.pending_materialization_families.chunk_embeddings) break :blk "chunk_embeddings";
        if (status.pending_materialization_families.dense_vector) break :blk "dense_vector";
        break :blk null;
    } else if (std.mem.eql(u8, kind, "graph") and graph_metric_blocked)
        "graph_metric"
    else
        null;
    const is_vector_driver = std.mem.eql(u8, kind, "embeddings") and !try isSparseEmbeddingsIndex(config) and status.vector_compaction_driver_index_name != null and std.mem.eql(u8, status.vector_compaction_driver_index_name.?, index_name);
    const readiness_ready = config_published and built and materialization_blocker == null;
    return .{
        .readiness_ready = readiness_ready,
        .readiness_incarnation = if (config_action) |action| action.incarnation else null,
        .rebuilding = !built and has_documents,
        .backfill_active = !built and has_documents,
        .doc_count = doc_count,
        .total_indexed = doc_count,
        .materialization_blocked = materialization_blocker != null,
        .materialization_blocker = materialization_blocker,
        .planned_publication_action = if (std.mem.eql(u8, kind, "full_text"))
            if (full_text_action) |action| action.action else null
        else if (std.mem.eql(u8, kind, "embeddings")) blk: {
            const sparse = if (config.object.get("sparse")) |value| switch (value) {
                .bool => |flag| flag,
                else => return error.InvalidTableIndexMetadata,
            } else false;
            break :blk if (sparse)
                if (sparse_action) |action| action.action else null
            else if (vector_action) |action|
                action.action
            else
                null;
        } else if (std.mem.eql(u8, kind, "graph"))
            if (graph_action) |action| action.action else null
        else if (std.mem.eql(u8, kind, "algebraic"))
            if (config_action) |action| action.action else null
        else
            null,
        .head_publication_action = if (std.mem.eql(u8, kind, "full_text"))
            if (head_full_text_action) |action| action.action else null
        else if (std.mem.eql(u8, kind, "embeddings")) blk: {
            const sparse = if (config.object.get("sparse")) |value| switch (value) {
                .bool => |flag| flag,
                else => return error.InvalidTableIndexMetadata,
            } else false;
            break :blk if (sparse)
                if (head_sparse_action) |action| action.action else null
            else if (head_vector_action) |action|
                action.action
            else
                null;
        } else if (std.mem.eql(u8, kind, "graph"))
            if (head_graph_action) |action| action.action else null
        else
            null,
        .vector_compaction_driver = is_vector_driver,
        .vector_compaction_recommended = is_vector_driver and status.compaction_recommended and status.vector_target_cluster_count != null,
        .vector_distance_metric = if (is_vector_driver) status.vector_compaction_distance_metric else null,
        .vector_cluster_count = if (is_vector_driver) status.vector_cluster_count else null,
        .vector_base_probe_count = if (is_vector_driver) status.vector_base_probe_count else null,
        .vector_shortlist_multiplier = if (is_vector_driver) status.vector_shortlist_multiplier else null,
        .vector_cluster_imbalance = if (is_vector_driver) status.vector_cluster_imbalance else null,
        .vector_cluster_distance_span_max = if (is_vector_driver) status.vector_cluster_distance_span_max else null,
        .vector_target_cluster_count = if (is_vector_driver) status.vector_target_cluster_count else null,
        .vector_target_base_probe_count = if (is_vector_driver) status.vector_target_base_probe_count else null,
        .vector_target_shortlist_multiplier = if (is_vector_driver) status.vector_target_shortlist_multiplier else null,
        .full_text_source_mode = if (std.mem.eql(u8, kind, "full_text") and full_text_action != null) full_text_action.?.source_mode else null,
        .chunked_source_count = if (std.mem.eql(u8, kind, "full_text") and full_text_action != null) full_text_action.?.chunked_source_count else 0,
    };
}

fn isSparseEmbeddingsIndex(config: std.json.Value) !bool {
    if (config != .object) return error.InvalidTableIndexMetadata;
    return if (config.object.get("sparse")) |value| switch (value) {
        .bool => |flag| flag,
        else => return error.InvalidTableIndexMetadata,
    } else false;
}

fn indexUsesChunkEmbeddings(config: std.json.Value) bool {
    if (config != .object) return false;
    return config.object.get("chunker") != null;
}

fn findFullTextIndexPublicationAction(
    actions: []const catalog_types.FullTextIndexPublicationAction,
    index_name: []const u8,
) ?catalog_types.FullTextIndexPublicationAction {
    for (actions) |entry| {
        if (std.mem.eql(u8, entry.name, index_name)) return entry;
    }
    return null;
}

fn findNamedArtifactPublicationAction(
    actions: []const catalog_types.NamedArtifactPublicationAction,
    index_name: []const u8,
) ?catalog_types.NamedArtifactPublicationAction {
    for (actions) |entry| {
        if (std.mem.eql(u8, entry.name, index_name)) return entry;
    }
    return null;
}

fn findIndexConfigPublicationStatus(
    actions: []const catalog_types.IndexConfigPublicationStatus,
    index_name: []const u8,
) ?catalog_types.IndexConfigPublicationStatus {
    var low: usize = 0;
    var high = actions.len;
    while (low < high) {
        const mid = low + (high - low) / 2;
        const order = std.mem.order(u8, actions[mid].name, index_name);
        switch (order) {
            .lt => low = mid + 1,
            .gt => high = mid,
            .eq => return actions[mid],
        }
    }
    return null;
}

test "serverless readiness serializes durable incarnation as an opaque token" {
    const alloc = std.testing.allocator;
    var encoded = std.ArrayListUnmanaged(u8).empty;
    defer encoded.deinit(alloc);
    try appendServerlessIndexStatusJson(alloc, &encoded, .{
        .readiness_ready = true,
        .readiness_incarnation = 42,
        .rebuilding = false,
        .backfill_active = false,
        .doc_count = 0,
        .total_indexed = 0,
    }, &.{});
    try ant_json.testing.expectSubsetJsonText(
        alloc,
        "{\"readiness_state\":\"ready\",\"milestones\":{\"queryable\":{\"reached\":true},\"complete\":{\"reached\":true}},\"pending_reasons\":[]}",
        encoded.items,
    );
    try std.testing.expect(std.mem.indexOf(u8, encoded.items, "\"incarnation\":\"g-000000000000002a\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded.items, "_coverage_incarnation") == null);
}

test "serverless pending readiness is explicitly non-queryable and incomplete" {
    const alloc = std.testing.allocator;
    var encoded = std.ArrayListUnmanaged(u8).empty;
    defer encoded.deinit(alloc);
    try appendServerlessIndexStatusJson(alloc, &encoded, .{
        .readiness_ready = false,
        .readiness_incarnation = null,
        .rebuilding = true,
        .backfill_active = true,
        .doc_count = 0,
        .total_indexed = 0,
    }, &.{});
    try ant_json.testing.expectSubsetJsonText(
        alloc,
        "{\"readiness_state\":\"pending\",\"milestones\":{\"queryable\":{\"reached\":false},\"complete\":{\"reached\":false}},\"pending_reasons\":[\"publication\"]}",
        encoded.items,
    );
}

fn validateServerlessIndexCatalog(alloc: Allocator, indexes_json: []const u8) !void {
    table_writes.validateGraphIndexesJson(alloc, indexes_json) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidTableIndexMetadata,
    };
    const graph_metric_specs = build_mod.graph_metric_config.parseIndexSpecsAlloc(alloc, indexes_json) catch |err| switch (err) {
        error.OutOfMemory, error.UnsupportedGraphMetricRefreshMode, error.GraphMetricConfigurationLimitExceeded => return err,
        else => return error.InvalidTableIndexMetadata,
    };
    defer build_mod.graph_metric_config.freeIndexSpecs(alloc, graph_metric_specs);
    var parsed = try record_reader.parseFromSlice(JsonValueMap, alloc, indexes_json, .{});
    defer parsed.deinit();

    // Named enrichments (#1791) are validated as a whole.
    var declarations = catalog_mod.named_enrichments.parseAlloc(alloc, indexes_json) catch |err| switch (err) {
        error.OutOfMemory => return err,
        error.UnsupportedServerlessEnrichment => return err,
        else => return error.InvalidServerlessEnrichment,
    };
    defer declarations.deinit(alloc);
    var graph_count: usize = 0;
    var it = parsed.value.map.iterator();
    while (it.next()) |entry| {
        if (catalog_mod.named_enrichments.isReservedEntry(entry.key_ptr.*)) continue;
        if (entry.value_ptr.* != .object) return error.InvalidTableIndexMetadata;
        const kind = if (entry.value_ptr.object.get("type")) |value|
            switch (value) {
                .string => value.string,
                else => return error.InvalidTableIndexMetadata,
            }
        else
            "full_text";

        if (try serverlessIndexUsesArtifactSources(kind, entry.value_ptr.*) and !consumesNamedEmbedding(declarations, kind, entry.key_ptr.*, entry.value_ptr.*)) {
            return error.UnsupportedServerlessArtifactIndexSources;
        }

        if (std.mem.eql(u8, kind, "full_text")) {
            continue;
        }
        if (std.mem.eql(u8, kind, "embeddings")) {
            const sparse = if (entry.value_ptr.object.get("sparse")) |value| switch (value) {
                .bool => |flag| flag,
                else => return error.InvalidTableIndexMetadata,
            } else false;
            _ = sparse;
            continue;
        }
        if (std.mem.eql(u8, kind, "graph")) {
            if (@import("antfly_local_sources").api_index_metadata.declaresDag(entry.value_ptr.*))
                return error.UnsupportedCreateTableRequest;
            graph_count += 1;
            continue;
        }
        if (std.mem.eql(u8, kind, "algebraic")) {
            try validateServerlessAlgebraicIndexConfig(alloc, entry.value_ptr.*);
            continue;
        }
        return error.UnsupportedCreateTableRequest;
    }

    if (graph_count > 1) {
        return error.UnsupportedCreateTableRequest;
    }
}

/// The serverless document projection can consume one same-named embedding enrichment.
fn consumesNamedEmbedding(declarations: catalog_mod.named_enrichments.Declarations, kind: []const u8, index_name: []const u8, config: std.json.Value) bool {
    if (!std.mem.eql(u8, kind, "embeddings") or config != .object) return false;
    const name = catalog_mod.named_enrichments.singleEmbeddingSource(config) orelse return false;
    if (!std.mem.eql(u8, name, index_name)) return false;
    const declared = declarations.find(name) orelse return false;
    return declared.kind == .embedding;
}

fn serverlessIndexUsesArtifactSources(kind: []const u8, config: std.json.Value) !bool {
    if (config != .object) return error.InvalidTableIndexMetadata;
    if (config.object.get("sources")) |sources| {
        if (sources != .array or sources.array.items.len == 0) return error.InvalidTableIndexMetadata;
        return true;
    }
    if (std.mem.eql(u8, kind, "full_text")) {
        return config.object.get("artifact_name") != null or config.object.get("chunk_name") != null;
    }
    if (std.mem.eql(u8, kind, "embeddings")) {
        return config.object.get("embedding_name") != null or config.object.get("source_artifact_name") != null;
    }
    if (std.mem.eql(u8, kind, "graph")) {
        return config.object.get("source") != null;
    }
    return false;
}

fn validateServerlessAlgebraicIndexConfig(alloc: Allocator, value: std.json.Value) !void {
    if (value != .object) return error.InvalidTableIndexMetadata;
    var parsed = record_reader.parseFromValue(db_mod.algebraic.index.Config, alloc, value, .{
        .allocate = .alloc_always,
        .ignore_unknown_fields = true,
    }) catch return error.InvalidTableIndexMetadata;
    defer parsed.deinit();

    db_mod.algebraic.index.validateConfig(parsed.value) catch return error.InvalidTableIndexMetadata;
}

fn parseNamespacePolicyRequest(alloc: Allocator, body: []const u8) !api_types.NamespacePolicyRequest {
    var parsed = try record_reader.parseFromSlice(api_types.NamespacePolicyRequest, alloc, body, .{});
    defer parsed.deinit();
    return parsed.value;
}

fn parseMutationKind(raw: []const u8) !api_types.MutationKind {
    if (std.mem.eql(u8, raw, "upsert")) return .upsert;
    if (std.mem.eql(u8, raw, "delete")) return .delete;
    return error.InvalidMutationKind;
}

fn freeDocumentMutations(alloc: Allocator, mutations: []const api_types.DocumentMutation) void {
    for (mutations) |mutation| {
        alloc.free(mutation.doc_id);
        if (mutation.body) |body| alloc.free(body);
    }
    alloc.free(mutations);
}

fn allocTailMutations(alloc: Allocator, records: []const wal_mod.Record) ![]query_types.QueryTailMutation {
    const tail = try alloc.alloc(query_types.QueryTailMutation, records.len);
    errdefer alloc.free(tail);

    var initialized: usize = 0;
    errdefer {
        for (tail[0..initialized]) |entry| {
            alloc.free(entry.doc_id);
            if (entry.body) |body| alloc.free(body);
        }
    }

    for (records, 0..) |record, idx| {
        var mutation = try @import("codec.zig").decodeMutationAlloc(alloc, record.payload);
        defer mutation.deinit(alloc);
        tail[idx] = .{
            .lsn = record.lsn,
            .timestamp_ns = record.timestamp_ns,
            .kind = mutation.kind,
            .doc_id = try alloc.dupe(u8, mutation.doc_id),
            .body = if (mutation.body) |body| try alloc.dupe(u8, body) else null,
        };
        initialized += 1;
    }
    return tail;
}

fn decodeSegmentEntriesAlloc(alloc: Allocator, contents: []const u8) ![]query_types.QueryMutation {
    const segment_entries = try segment_mod.decodeAlloc(alloc, contents);
    defer segment_mod.freeEntries(alloc, segment_entries);

    const entries = try alloc.alloc(query_types.QueryMutation, segment_entries.len);
    errdefer alloc.free(entries);

    var initialized: usize = 0;
    errdefer {
        for (entries[0..initialized]) |entry| {
            alloc.free(entry.doc_id);
            if (entry.body) |body| alloc.free(body);
        }
    }

    for (segment_entries, 0..) |entry, idx| {
        entries[idx] = .{
            .lsn = entry.lsn,
            .timestamp_ns = entry.timestamp_ns,
            .kind = entry.kind,
            .doc_id = try alloc.dupe(u8, entry.doc_id),
            .body = if (entry.body) |body| try alloc.dupe(u8, body) else null,
        };
        initialized += 1;
    }
    return entries;
}

fn freeQueryMutations(alloc: Allocator, tail: []const query_types.QueryMutation) void {
    for (tail) |entry| {
        alloc.free(entry.doc_id);
        if (entry.body) |body| alloc.free(body);
    }
    alloc.free(tail);
}

fn freeQueryDocuments(alloc: Allocator, docs: []const query_types.QueryDocument) void {
    for (docs) |doc| {
        alloc.free(doc.doc_id);
        alloc.free(doc.body);
    }
    alloc.free(docs);
}

fn freeTableQueryResult(alloc: Allocator, result: *query_types.TableQueryResult) void {
    search_sources.deinitPublishedSearchSources(alloc, &result.materialized_search_sources);
    search_sources.deinitMaterializedDerivedOutputs(alloc, &result.materialized_derived_outputs);
    deinitQueryPublicationStatus(alloc, &result.publication);
    alloc.free(result.artifacts);
    freeQueryDocuments(alloc, result.documents);
    result.* = undefined;
}

fn freeQueryHits(alloc: Allocator, hits: []const query_types.QueryHit) void {
    for (hits) |hit| {
        alloc.free(hit.doc_id);
        alloc.free(hit.body);
    }
    alloc.free(hits);
}

fn allocDbSearchHitsAlloc(
    alloc: Allocator,
    hits: []const query_mod.QuerySearchHit,
) ![]db_types.SearchHit {
    const out_hits = try alloc.alloc(db_types.SearchHit, hits.len);
    errdefer alloc.free(out_hits);
    var initialized_hits: usize = 0;
    errdefer {
        for (out_hits[0..initialized_hits]) |*hit| hit.deinit(alloc);
    }
    for (hits, 0..) |hit, idx| {
        out_hits[idx] = .{
            .id = try alloc.dupe(u8, hit.doc_id),
            .score = @as(f32, @floatFromInt(hit.score)) / 1000.0,
            .distance = hit.distance,
            .stored_data = try alloc.dupe(u8, hit.body),
        };
        initialized_hits += 1;
    }
    return out_hits;
}

fn freeDbSearchHits(alloc: Allocator, hits: []db_types.SearchHit) void {
    for (hits) |*hit| hit.deinit(alloc);
    alloc.free(hits);
}

fn pagePublicGraphMetricRerankedHits(
    alloc: Allocator,
    hits: []db_types.SearchHit,
    offset: u32,
    limit: u32,
) ![]db_types.SearchHit {
    const start = @min(@as(usize, offset), hits.len);
    const keep_len = @min(@as(usize, limit), hits.len - start);
    if (start == 0 and keep_len == hits.len) return hits;

    const kept = try alloc.alloc(db_types.SearchHit, keep_len);
    for (hits, 0..) |*hit, i| {
        if (i >= start and i < start + keep_len) {
            kept[i - start] = hit.*;
            hit.* = undefined;
        } else {
            hit.deinit(alloc);
        }
    }
    alloc.free(hits);
    return kept;
}

fn allocQueryHitsAlloc(
    alloc: Allocator,
    hits: []const query_mod.QuerySearchHit,
    fields: ?[][]u8,
    count_only: bool,
) ![]query_types.QueryHit {
    if (count_only) return try alloc.alloc(query_types.QueryHit, 0);

    const out_hits = try alloc.alloc(query_types.QueryHit, hits.len);
    errdefer alloc.free(out_hits);
    var initialized_hits: usize = 0;
    errdefer {
        for (out_hits[0..initialized_hits]) |hit| {
            alloc.free(hit.doc_id);
            alloc.free(hit.body);
        }
    }
    for (hits, 0..) |hit, idx| {
        out_hits[idx] = .{
            .doc_id = try alloc.dupe(u8, hit.doc_id),
            .body = if (fields) |requested_fields|
                try projectBodyFieldsAlloc(alloc, hit.body, requested_fields)
            else
                try alloc.dupe(u8, hit.body),
            .score = hit.score,
            .distance = hit.distance,
        };
        initialized_hits += 1;
    }
    return out_hits;
}

fn projectBodyFieldsAlloc(alloc: Allocator, body: []const u8, fields: [][]u8) ![]u8 {
    var arena_impl = std.heap.ArenaAllocator.init(alloc);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();

    var parsed = parseJsonObjectAlloc(arena, body) catch {
        return try alloc.dupe(u8, body);
    };
    defer parsed.deinit();

    var out_obj = std.json.ObjectMap.empty;
    for (fields) |field| {
        const value = json_helpers.extractJsonPathValue(parsed.value, field) orelse continue;
        try insertProjectedFieldPath(arena, &out_obj, field, value);
    }

    return try std.json.Stringify.valueAlloc(alloc, std.json.Value{ .object = out_obj }, .{});
}

fn insertProjectedFieldPath(
    alloc: Allocator,
    out_obj: *std.json.ObjectMap,
    field: []const u8,
    value: std.json.Value,
) !void {
    var current = out_obj;
    var remaining = field;
    while (true) {
        if (std.mem.indexOfScalar(u8, remaining, '.')) |dot_idx| {
            const segment = remaining[0..dot_idx];
            remaining = remaining[dot_idx + 1 ..];

            if (current.getPtr(segment)) |existing| {
                if (existing.* != .object) {
                    existing.* = .{ .object = std.json.ObjectMap.empty };
                }
                current = &existing.object;
                continue;
            }

            try current.put(alloc, segment, .{ .object = std.json.ObjectMap.empty });
            current = &current.getPtr(segment).?.object;
            continue;
        }

        try current.put(alloc, remaining, value);
        return;
    }
}

fn planSupportedJoinExecution(self: *HttpHandler, alloc: Allocator, join: SupportedJoinRequest, left_hits: []const std.json.Value, foreign_sources: foreign_mod.PostgresSourceMap) PlannedJoinExecution {
    return query_execution.planSupportedJoinExecution(self.foreign_registry, alloc, join, left_hits, foreign_sources);
}

fn estimateForeignJoinTableStats(self: *HttpHandler, foreign_source: foreign_mod.PostgresConfig) ?JoinTableStats {
    return query_execution.estimateForeignJoinTableStats(self.foreign_registry, self.alloc, foreign_source);
}

const estimateJoinPlanCosts = query_execution.estimateJoinPlanCosts;
const buildRightJoinQueryValue = query_execution.buildRightJoinQueryValue;
const buildCombinedRightFilterQueryValue = query_execution.buildCombinedRightFilterQueryValue;
const buildSupportedJoinClauseValue = query_execution.buildSupportedJoinClauseValue;
const buildJoinEqualityQuery = query_execution.buildJoinEqualityQuery;
const ensureQueryFieldsContains = query_execution.ensureQueryFieldsContains;
const queryHitsArrayPtr = query_execution.queryHitsArrayPtr;
const queryTotalHits = query_execution.queryTotalHits;
const queryRequestedFields = query_execution.queryRequestedFields;
const extractJoinValueFromHit = query_execution.extractJoinValueFromHit;
const extractJoinValueFromDocument = query_execution.extractJoinValueFromDocument;
const extractJsonPathValue = query_execution.extractJsonPathValue;
const freeOwnedStringSlice = query_execution.freeOwnedStringSlice;
const buildForeignJoinFieldListAlloc = query_execution.buildForeignJoinFieldListAlloc;
const scalarJsonValueStringAlloc = query_execution.scalarJsonValueStringAlloc;
const buildForeignRightJoinHit = query_execution.buildForeignRightJoinHit;
const buildUnmatchedRightJoinHit = join_model.buildUnmatchedRightJoinHitAlloc;
const buildRightJoinHitFromDocument = query_execution.buildRightJoinHitFromDocument;
const findFirstMatchingRightHit = query_execution.findFirstMatchingRightHit;
const mergeRightHitIntoSource = join_model.mergeRightHitIntoSourceAlloc;
const maybeAttachJoinProfile = query_execution.maybeAttachJoinProfile;
const allocRequestedFieldsFromHits = query_execution.allocRequestedFieldsFromHits;
const freeJsonStringArray = query_execution.freeJsonStringArray;
const documentMatchesPublicTextSpec = query_execution.documentMatchesPublicTextSpec;

const putJsonObjectFieldOwned = query_execution.putJsonObjectFieldOwned;

fn removeOwnedJsonObjectField(
    alloc: Allocator,
    obj: *std.json.ObjectMap,
    key: []const u8,
) void {
    if (obj.fetchOrderedRemove(key)) |kv| {
        alloc.free(@constCast(kv.key));
        var value = kv.value;
        deinitJsonValue(alloc, &value);
    }
}

fn stringifyJsonValueAlloc(alloc: Allocator, value: std.json.Value) ![]u8 {
    return try json_helpers.stringifyJsonValueAlloc(alloc, value);
}

const cloneJsonValue = query_execution.cloneJsonValue;
const deinitJsonValue = query_execution.deinitJsonValue;
const removeFieldFromSourceObject = join_model.removeFieldFromSourceObject;
const computeJsonHitMaxScore = query_execution.computeJsonHitMaxScore;
const jsonValuesEqual = query_execution.jsonValuesEqual;

fn updateJoinedResponseMetadata(
    alloc: Allocator,
    root: *std.json.Value,
    total_hits: usize,
    hits: []const std.json.Value,
) !void {
    try join_model.applyJoinResponseMetadata(alloc, try join_model.queryHitsObjectPtr(root), .{
        .total_hits = total_hits,
        .max_score = computeJsonHitMaxScore(hits),
    });
}

// Keep the original JSON field order. The end of the buffer has room for
// both u64 LSNs, so the WAL result can be written without allocating.
const IngestAcknowledgement = struct {
    response: HttpResponse,
    const end_field = ",\"end_lsn\":";
    const digits = std.fmt.count("{d}", .{std.math.maxInt(u64)});
    const reserved: [digits * 2 + end_field.len]u8 = @splat(' ');

    fn init(alloc: Allocator, req: api_types.IngestBatchRequest, table: ?[]const u8) !IngestAcknowledgement {
        const content_type = try alloc.dupe(u8, "application/json");
        errdefer alloc.free(content_type);
        const body = try std.fmt.allocPrint(alloc, "{{\"{s}\":{f},\"mutation_count\":{d},\"start_lsn\":" ++ reserved ++ "}}", .{
            if (table != null) "table_name" else "namespace",
            std.json.fmt(table orelse req.namespace, .{}),
            req.mutations.len,
        });
        return .{ .response = .{ .status = 202, .content_type = content_type, .body = body } };
    }

    fn finish(self: IngestAcknowledgement, start: u64, end: u64) HttpResponse {
        const body = self.response.body;
        const fields = body[body.len - 1 - reserved.len .. body.len - 1];
        // Unused reserved bytes remain valid JSON whitespace before the brace.
        _ = std.fmt.bufPrint(fields, "{d}" ++ end_field ++ "{d}", .{ start, end }) catch unreachable;
        return self.response;
    }
};

fn ingestResponse(alloc: Allocator, api: *api_service.Service, req: api_types.IngestBatchRequest, table: ?[]const u8) !HttpResponse {
    var ack = try IngestAcknowledgement.init(alloc, req, table);
    var result = api.ingestBatch(req) catch {
        ack.response.deinit(alloc);
        return textResponse(alloc, 500, "ingest failed");
    };
    defer result.deinit(api.alloc);
    return ack.finish(result.start_lsn, result.end_lsn);
}

test "serverless ingest acknowledges an accepted WAL batch after allocation stops" {
    const a = std.testing.allocator;
    const Stop = struct {
        original: *wal_mod.WalStore,
        failing: *std.testing.FailingAllocator,
        remaining: usize,

        fn append(raw: *anyopaque, ns: []const u8, ts: u64, payload: []const u8) !u64 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const result = try self.original.append(ns, ts, payload);
            self.remaining -= 1;
            if (self.remaining == 0) self.failing.fail_index = self.failing.alloc_index;
            return result;
        }
    };
    var path_buf: [256]u8 = undefined;
    const root = tmpPath(&path_buf, "ack");
    defer cleanupTmp(root);
    var fs = try wal_mod.FsStore.init(a, std.mem.span(root));
    var original = fs.walStore();
    defer original.deinit();
    const req: api_types.IngestBatchRequest = .{
        .namespace = "docs",
        .timestamp_ns = 7,
        .mutations = &.{ .{ .kind = .upsert, .doc_id = "one", .body = "{}" }, .{ .kind = .delete, .doc_id = "two" } },
    };

    for ([_]?[]const u8{ null, "quoted\"\\\nname" }, 0..) |table, index| {
        var failing = std.testing.FailingAllocator.init(a, .{});
        var stop: Stop = .{ .original = &original, .failing = &failing, .remaining = req.mutations.len };
        var vtable = original.vtable.*;
        vtable.append = Stop.append;
        var wal: wal_mod.WalStore = .{ .allocator = a, .ptr = &stop, .vtable = &vtable };
        var api = api_service.Service.init(failing.allocator(), &wal, undefined);
        for (0..2) |fail_index| {
            var denied = std.testing.FailingAllocator.init(a, .{ .fail_index = fail_index });
            try std.testing.expectError(error.OutOfMemory, ingestResponse(denied.allocator(), &api, req, table));
        }
        const before = try original.latestLsn(req.namespace);
        try std.testing.expectEqual(index * 2, before);
        var response = try ingestResponse(failing.allocator(), &api, req, table);
        defer response.deinit(failing.allocator());
        try std.testing.expect(!failing.has_induced_failure);
        try std.testing.expectEqual(@as(u16, 202), response.status);
        try std.testing.expectEqualStrings("application/json", response.content_type);
        var parsed = try std.json.parseFromSlice(std.json.Value, a, response.body, .{});
        defer parsed.deinit();
        const obj = parsed.value.object;
        try std.testing.expectEqualStrings(table orelse req.namespace, obj.get(if (table != null) "table_name" else "namespace").?.string);
        try std.testing.expectEqual(@as(i64, 2), obj.get("mutation_count").?.integer);
        try std.testing.expectEqual(@as(i64, @intCast(before + 1)), obj.get("start_lsn").?.integer);
        try std.testing.expectEqual(@as(i64, @intCast(before + 2)), obj.get("end_lsn").?.integer);
        try std.testing.expectEqual(before + 2, try original.latestLsn(req.namespace));
    }
}

test "serverless ingest acknowledgement fits zero and full-width LSNs" {
    const a = std.testing.allocator;
    for ([_]u64{ 0, std.math.maxInt(u64) }) |lsn| {
        const ack = try IngestAcknowledgement.init(a, .{ .namespace = "docs", .timestamp_ns = 0, .mutations = &.{} }, null);
        var response = ack.finish(lsn, lsn);
        defer response.deinit(a);
        var parsed = try std.json.parseFromSlice(api_types.IngestBatchResult, a, response.body, .{});
        defer parsed.deinit();
        try std.testing.expectEqual(lsn, parsed.value.start_lsn);
        try std.testing.expectEqual(lsn, parsed.value.end_lsn);
        try std.testing.expectEqual(@as(usize, 0), parsed.value.mutation_count);
    }
}

fn jsonResponse(alloc: Allocator, status: u16, value: anytype) !HttpResponse {
    const content_type = try alloc.dupe(u8, "application/json");
    errdefer alloc.free(content_type);
    return .{
        .status = status,
        .content_type = content_type,
        .body = try std.json.Stringify.valueAlloc(alloc, value, .{}),
    };
}

fn jsonSliceResponse(alloc: Allocator, status: u16, body: []const u8) !HttpResponse {
    return .{
        .status = status,
        .content_type = try alloc.dupe(u8, "application/json"),
        .body = try alloc.dupe(u8, body),
    };
}

fn parseJsonResponseBody(comptime T: type, alloc: Allocator, body: []const u8) !T {
    var parsed = try record_reader.parseFromSlice(T, alloc, body, .{ .allocate = .alloc_always });
    defer parsed.deinit();
    return parsed.value;
}

fn typedJsonResponse(comptime T: type, alloc: Allocator, status: u16, body: []const u8) !HttpResponse {
    var arena_impl = std.heap.ArenaAllocator.init(alloc);
    defer arena_impl.deinit();
    const parsed = try parseJsonResponseBody(T, arena_impl.allocator(), body);
    return try jsonResponse(alloc, status, parsed);
}

fn adaptPublicTableQueryResponse(alloc: Allocator, response: public_table_http.OwnedResponse) !HttpResponse {
    if (response.status == 200) {
        return try typedJsonResponse(metadata_openapi.QueryResponses, alloc, response.status, response.body);
    }
    var adapted = if (response.json)
        try jsonSliceResponse(alloc, response.status, response.body)
    else
        try textResponse(alloc, response.status, response.body);
    adapted.retry_after_seconds = response.retry_after_seconds;
    return adapted;
}

test "typed index status response rejects extended variant fields but raw json preserves them" {
    const alloc = std.testing.allocator;
    const body =
        \\{
        \\  "config": { "name": "graph_idx", "type": "graph" },
        \\  "status": {
        \\    "index_type": "graph",
        \\    "rebuilding": false,
        \\    "backfill_active": false,
        \\    "doc_count": 0,
        \\    "total_indexed": 0,
        \\    "chunked_full_text": true
        \\  },
        \\  "shard_status": {}
        \\}
    ;

    try std.testing.expectError(
        error.UnknownField,
        typedJsonResponse(metadata_openapi.IndexStatus, alloc, 200, body),
    );

    var raw = try jsonSliceResponse(alloc, 200, body);
    defer raw.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), raw.status);
    try std.testing.expectEqualStrings("application/json", raw.content_type);
    try std.testing.expectEqualStrings(body, raw.body);
}

fn parseJsonTestBody(comptime T: type, alloc: Allocator, body: []const u8) !std.json.Parsed(T) {
    return try ant_json.parseFromSlice(T, alloc, body, .{
        .ignore_unknown_fields = true,
    });
}

fn parseBackgroundMatchedJsonPathValueAlloc(
    alloc: Allocator,
    body: []const u8,
    path: []const u8,
    background_query: db_mod.aggregations.BackgroundQuery,
) !?ParsedJsonPathValue {
    var parsed = parseJsonValueAlloc(alloc, body) catch return null;
    errdefer parsed.deinit();
    if (!(try HttpHandler.documentMatchesBackgroundQueryAlloc(alloc, parsed.value, background_query))) return null;
    const value = extractJsonPathValue(parsed.value, path) orelse return null;
    return .{
        .parsed = parsed,
        .value = value,
    };
}

const TestQueryHitInput = struct {
    _id: []const u8,
    _source: std.json.Value,
};

const OwnedJsonValueSlice = struct {
    alloc: Allocator,
    values: []std.json.Value,

    pub fn deinit(self: *@This()) void {
        for (self.values) |*value| deinitJsonValue(self.alloc, value);
        self.alloc.free(self.values);
    }
};

fn parseTestQueryHitsAlloc(alloc: Allocator, body: []const u8) !OwnedJsonValueSlice {
    var parsed = try record_reader.parseFromSlice([]const TestQueryHitInput, alloc, body, .{});
    defer parsed.deinit();

    const hits = try alloc.alloc(std.json.Value, parsed.value.len);
    var initialized: usize = 0;
    errdefer {
        for (hits[0..initialized]) |*value| deinitJsonValue(alloc, value);
        alloc.free(hits);
    }

    for (parsed.value, 0..) |input, idx| {
        var hit = std.json.Value{ .object = std.json.ObjectMap.empty };
        errdefer deinitJsonValue(alloc, &hit);
        try hit.object.put(alloc, try alloc.dupe(u8, "_id"), .{ .string = try alloc.dupe(u8, input._id) });
        try hit.object.put(alloc, try alloc.dupe(u8, "_source"), try cloneJsonValue(alloc, input._source));
        hits[idx] = hit;
        initialized += 1;
    }

    return .{
        .alloc = alloc,
        .values = hits,
    };
}

fn testQueryHitSourcePathValue(hit: anytype, path: []const u8) ?std.json.Value {
    const source = hit._source orelse return null;
    if (source.map.get(path)) |direct| return direct;
    var parts = std.mem.splitScalar(u8, path, '.');
    const first = parts.next() orelse return null;
    var current = source.map.get(first) orelse return null;
    while (parts.next()) |part| {
        if (current != .object) return null;
        current = current.object.get(part) orelse return null;
    }
    return current;
}

fn testOwnedHitSourcePathValue(hit: std.json.Value, path: []const u8) ?std.json.Value {
    const source = hit.object.get("_source") orelse return null;
    return extractJsonPathValue(source, path);
}

fn testJoinProfileFieldValue(response: anytype, field: []const u8) ?std.json.Value {
    const profile = response.profile orelse return null;
    if (profile != .object) return null;
    const join = profile.object.get("join") orelse return null;
    if (join != .object) return null;
    return join.object.get(field);
}

const ServerlessIndexStatusTestResponse = struct {
    const Status = struct {
        readiness_state: []const u8,
        incarnation: ?[]const u8 = null,
        pending_reasons: []const []const u8,
        rebuilding: ?bool = null,
        backfill_active: ?bool = null,
        doc_count: ?u64 = null,
        total_indexed: ?u64 = null,
        materialization_blocked: ?bool = null,
        materialization_blocker: ?[]const u8 = null,
        planned_publication_action: ?[]const u8 = null,
        head_publication_action: ?[]const u8 = null,
        vector_compaction_driver: ?bool = null,
        vector_compaction_recommended: ?bool = null,
        vector_distance_metric: ?[]const u8 = null,
        vector_cluster_count: ?u32 = null,
        vector_base_probe_count: ?u32 = null,
        vector_shortlist_multiplier: ?u32 = null,
        vector_cluster_imbalance: ?f32 = null,
        vector_cluster_distance_span_max: ?f32 = null,
        vector_target_cluster_count: ?u32 = null,
        vector_target_base_probe_count: ?u32 = null,
        vector_target_shortlist_multiplier: ?u32 = null,
        full_text_source_mode: ?[]const u8 = null,
        chunked_source_count: ?usize = null,
        chunked_full_text: ?bool = null,
    };

    config: struct {
        name: []const u8,
    },
    status: Status,
};

fn parseServerlessIndexStatusTestResponse(
    alloc: Allocator,
    body: []const u8,
    expected_name: []const u8,
) !std.json.Parsed(ServerlessIndexStatusTestResponse) {
    var parsed_name = try parseOwnedJsonValueAlloc(alloc, body);
    defer deinitJsonValue(alloc, &parsed_name);
    try std.testing.expectEqualStrings(
        expected_name,
        parsed_name.object.get("config").?.object.get("name").?.string,
    );

    const parsed = try record_reader.parseFromSlice(ServerlessIndexStatusTestResponse, alloc, body, .{
        .ignore_unknown_fields = true,
    });
    try std.testing.expectEqualStrings(expected_name, parsed.value.config.name);
    return parsed;
}

const TestAggregationBucket = struct {
    key: []const u8,
    doc_count: i64,
    score: ?f64 = null,
    bg_count: ?i64 = null,
};

const TestAggregationMetadata = struct {
    bg_doc_count: ?i64 = null,
};

const TestAggregationValue = struct {
    count: ?i64 = null,
    buckets: ?[]const TestAggregationBucket = null,
    metadata: ?TestAggregationMetadata = null,
};

const TestSearchAggregationsResponse = struct {
    aggregations: ?std.json.ArrayHashMap(TestAggregationValue) = null,
};

const TestQueryAggregationsResponse = struct {
    responses: []const struct {
        aggregations: ?std.json.ArrayHashMap(TestAggregationValue) = null,
    },
};

fn textResponse(alloc: Allocator, status: u16, body: []const u8) !HttpResponse {
    return .{
        .status = status,
        .content_type = try alloc.dupe(u8, "text/plain"),
        .body = try alloc.dupe(u8, body),
    };
}

fn unsupportedHierarchyGroupingResponse(alloc: Allocator) !HttpResponse {
    return jsonResponse(alloc, 422, public_table_http.UnsupportedHierarchyGroupingError{});
}

fn unsupportedQueryResponse(alloc: Allocator) !HttpResponse {
    return jsonResponse(alloc, 422, public_table_http.UnsupportedQueryError{});
}

/// Match the existing public query contract at both serverless boundaries.
fn queryOperationalFailureResponse(alloc: Allocator, err: anyerror) !?HttpResponse {
    switch (public_table_http.queryCancellationError(err) orelse return null) {
        error.Canceled => return try textResponse(alloc, 499, "client closed request"),
        error.Timeout, error.DeadlineExceeded => {},
    }
    var response = try public_table_http.queryDependencyErrorOwnedResponse(alloc, 504, "query_timeout", "query timed out", true);
    errdefer response.deinit(alloc);
    return .{
        .status = response.status,
        .content_type = try alloc.dupe(u8, "application/json"),
        .body = response.body,
        .retry_after_seconds = response.retry_after_seconds,
    };
}

/// Preserve the public distinction between malformed aggregation input and a
/// well-formed capability this deployment cannot execute. Stateful and
/// serverless query surfaces share this normalization so callers receive the
/// same 400/422 contract independent of the serving architecture.
const normalizePublicAggregationError = public_table_http.normalizePublicAggregationError;

const UnsupportedArtifactIndexSourcesError = struct {
    @"error": []const u8 = "unsupported_index_capability",
    message: []const u8 = "artifact-backed index sources are not supported by this deployment",
    retryable: bool = false,
};

fn unsupportedArtifactIndexSourcesResponse(alloc: Allocator) !HttpResponse {
    return jsonResponse(alloc, 400, UnsupportedArtifactIndexSourcesError{});
}

test "serverless artifact index capability response is structured and actionable" {
    const alloc = std.testing.allocator;
    var response = try unsupportedArtifactIndexSourcesResponse(alloc);
    defer response.deinit(alloc);

    try std.testing.expectEqual(@as(u16, 400), response.status);
    try std.testing.expectEqualStrings("application/json", response.content_type);
    var parsed = try std.json.parseFromSlice(UnsupportedArtifactIndexSourcesError, alloc, response.body, .{});
    defer parsed.deinit();
    try std.testing.expectEqualStrings("unsupported_index_capability", parsed.value.@"error");
    try std.testing.expect(std.mem.indexOf(u8, parsed.value.message, "artifact-backed index sources") != null);
    try std.testing.expect(!parsed.value.retryable);
}

test "serverless unsupported hierarchy grouping response uses the public contract" {
    const alloc = std.testing.allocator;
    var response = try unsupportedHierarchyGroupingResponse(alloc);
    defer response.deinit(alloc);

    try std.testing.expectEqual(@as(u16, 422), response.status);
    try std.testing.expectEqualStrings("application/json", response.content_type);
    var parsed = try std.json.parseFromSlice(
        public_table_http.UnsupportedHierarchyGroupingError,
        alloc,
        response.body,
        .{},
    );
    defer parsed.deinit();
    try std.testing.expectEqualStrings("unsupported_hierarchy_grouping", parsed.value.@"error");
    try std.testing.expectEqualStrings("use_source_grouping_or_direct_members", parsed.value.action);
    try std.testing.expect(std.mem.indexOf(u8, parsed.value.message, "return_mode") == null);
}

test "serverless unsupported query response uses the public contract" {
    const alloc = std.testing.allocator;
    var response = try unsupportedQueryResponse(alloc);
    defer response.deinit(alloc);

    try std.testing.expectEqual(@as(u16, 422), response.status);
    try std.testing.expectEqualStrings("application/json", response.content_type);
    var parsed = try std.json.parseFromSlice(
        public_table_http.UnsupportedQueryError,
        alloc,
        response.body,
        .{},
    );
    defer parsed.deinit();
    try std.testing.expectEqualStrings("unsupported_query_request", parsed.value.@"error");
    try std.testing.expect(!parsed.value.retryable);
}

test "serverless aggregation errors preserve invalid and unsupported classes" {
    try std.testing.expectEqual(error.InvalidQueryRequest, normalizePublicAggregationError(error.InvalidQueryRequest));
    try std.testing.expectEqual(error.InvalidQueryRequest, normalizePublicAggregationError(error.InvalidAggregation));
    try std.testing.expectEqual(error.UnsupportedQueryRequest, normalizePublicAggregationError(error.UnsupportedQueryRequest));
    try std.testing.expectEqual(error.UnsupportedQueryRequest, normalizePublicAggregationError(error.UnsupportedAggregation));
    try std.testing.expectEqual(error.OutOfMemory, normalizePublicAggregationError(error.OutOfMemory));
}

test "serverless public table query adapter preserves structured error content type" {
    const alloc = std.testing.allocator;
    var public_response = public_table_http.OwnedResponse{
        .status = 422,
        .body = try public_table_http.unsupportedQueryBody(alloc),
        .json = true,
    };
    defer public_response.deinit(alloc);

    var response = try adaptPublicTableQueryResponse(alloc, public_response);
    defer response.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 422), response.status);
    try std.testing.expectEqualStrings("application/json", response.content_type);
    var parsed = try std.json.parseFromSlice(public_table_http.UnsupportedQueryError, alloc, response.body, .{});
    defer parsed.deinit();
    try std.testing.expectEqualStrings("unsupported_query_request", parsed.value.@"error");

    var public_text_response = public_table_http.OwnedResponse{
        .status = 400,
        .body = try alloc.dupe(u8, "invalid query request"),
    };
    defer public_text_response.deinit(alloc);
    var text_response = try adaptPublicTableQueryResponse(alloc, public_text_response);
    defer text_response.deinit(alloc);
    try std.testing.expectEqualStrings("text/plain", text_response.content_type);
    var retryable = try public_table_http.queryTemporarilyUnavailableOwnedResponse(alloc, .query_embedding_temporarily_unavailable);
    defer retryable.deinit(alloc);
    retryable.retry_after_seconds = 19;
    var adapted_retry = try adaptPublicTableQueryResponse(alloc, retryable);
    defer adapted_retry.deinit(alloc);
    try std.testing.expectEqual(@as(?u32, 19), adapted_retry.retry_after_seconds);
}

test "serverless http handler serves internal namespace lifecycle, admission, and query head" {
    const alloc = std.testing.allocator;

    var artifact_root_buf: [256]u8 = undefined;
    var manifest_root_buf: [256]u8 = undefined;
    var wal_root_buf: [256]u8 = undefined;
    var catalog_root_buf: [256]u8 = undefined;
    const artifact_root = tmpPath(&artifact_root_buf, "artifacts");
    const manifest_root = tmpPath(&manifest_root_buf, "manifests");
    const wal_root = tmpPath(&wal_root_buf, "wal");
    const catalog_root = tmpPath(&catalog_root_buf, "catalog");
    defer cleanupTmp(artifact_root);
    defer cleanupTmp(manifest_root);
    defer cleanupTmp(wal_root);
    defer cleanupTmp(catalog_root);

    var fs_artifacts = try @import("../artifacts/mod.zig").FsStore.init(alloc, std.mem.span(artifact_root));
    var artifact_store = fs_artifacts.artifactStore();
    defer artifact_store.deinit();

    var fs_manifests = try manifest_mod.FsStore.init(alloc, std.mem.span(manifest_root));
    var manifest_store = fs_manifests.manifestStore();
    defer manifest_store.deinit();

    var fs_progress = try @import("../catalog/fs_progress_store.zig").FsProgressStore.init(alloc, std.mem.span(manifest_root));
    var progress_store = fs_progress.progressStore();
    defer progress_store.deinit();

    var fs_wal = try @import("../wal/mod.zig").FsStore.init(alloc, std.mem.span(wal_root));
    var wal_store = fs_wal.walStore();
    defer wal_store.deinit();

    var fs_catalog = try @import("../catalog/fs_store.zig").FsStore.init(alloc, std.mem.span(catalog_root));
    var catalog_store = fs_catalog.catalogStore();
    defer catalog_store.deinit();

    var builder = build_mod.Builder.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store);
    var api = api_service.Service.init(alloc, &wal_store, &builder);
    var catalog = catalog_mod.CatalogService.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store, &builder, &catalog_store);
    defer catalog.deinit();
    var query = query_mod.QueryRuntime.init(alloc, &artifact_store, &manifest_store, &progress_store);
    defer query.deinit();
    var runtime_status = api_types.RuntimeStatusResult{
        .role = .combined,
        .tick_interval_ms = 1,
        .validated = true,
        .targets = try alloc.alloc(api_types.RuntimeStorageTarget, 0),
    };
    defer runtime_status.deinit(alloc);
    var handler = HttpHandler.init(alloc, &api, &catalog, &manifest_store, &progress_store, &query, &runtime_status);

    var status = try handler.handle(.{
        .method = .get,
        .path = "/status",
    });
    defer status.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), status.status);
    var parsed_status = try parseJsonTestBody(api_types.RuntimeStatusResult, alloc, status.body);
    defer parsed_status.deinit();
    try std.testing.expect(parsed_status.value.validated);
    try std.testing.expectEqual(api_types.RuntimeRole.combined, parsed_status.value.role);
    try std.testing.expectEqual(@as(u64, 1), parsed_status.value.tick_interval_ms);
    try std.testing.expectEqual(@as(usize, 0), parsed_status.value.targets.len);

    // Serverless diagnostics are additive to the public status schema so every
    // generated SDK can discover the capability before attempting a mutation.
    var public_status = try parseJsonTestBody(metadata_openapi.ClusterStatus, alloc, status.body);
    defer public_status.deinit();
    try std.testing.expectEqual(metadata_openapi.ClusterHealth.healthy, public_status.value.health);
    try std.testing.expectEqualStrings("serverless", public_status.value.deployment_mode.?);
    try std.testing.expect(!public_status.value.index_capabilities.?.artifact_sources);

    var health = try handler.handle(.{
        .method = .get,
        .path = "/health",
    });
    defer health.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), health.status);
    var parsed_health = try parseJsonTestBody(api_types.HealthResult, alloc, health.body);
    defer parsed_health.deinit();
    try std.testing.expect(parsed_health.value.live);
    try std.testing.expect(parsed_health.value.ready);
    try std.testing.expect(parsed_health.value.validated);
    try std.testing.expectEqual(@as(usize, 0), parsed_health.value.namespace_count);

    var healthz = try handler.handle(.{
        .method = .get,
        .path = "/healthz",
    });
    defer healthz.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), healthz.status);
    try std.testing.expectEqualStrings("application/json", healthz.content_type);
    try std.testing.expect(std.mem.indexOf(u8, healthz.body, "\"status\":\"ok\"") != null);

    var readyz = try handler.handle(.{
        .method = .get,
        .path = "/readyz",
    });
    defer readyz.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), readyz.status);
    try std.testing.expectEqualStrings("application/json", readyz.content_type);
    try std.testing.expect(std.mem.indexOf(u8, readyz.body, "\"status\":\"ready\"") != null);

    runtime_status.validated = false;
    var not_readyz = try handler.handle(.{
        .method = .get,
        .path = "/readyz",
    });
    defer not_readyz.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 503), not_readyz.status);
    try std.testing.expect(std.mem.indexOf(u8, not_readyz.body, "\"status\":\"not_ready\"") != null);

    var not_ready_status = try handler.handle(.{
        .method = .get,
        .path = "/status",
    });
    defer not_ready_status.deinit(alloc);
    var parsed_not_ready_status = try parseJsonTestBody(api_types.RuntimeStatusResult, alloc, not_ready_status.body);
    defer parsed_not_ready_status.deinit();
    try std.testing.expectEqual(api_types.RuntimeHealth.unknown, parsed_not_ready_status.value.health);

    runtime_status.health = .degraded;
    var degraded_status = try handler.handle(.{
        .method = .get,
        .path = "/status",
    });
    defer degraded_status.deinit(alloc);
    var parsed_degraded_status = try parseJsonTestBody(api_types.RuntimeStatusResult, alloc, degraded_status.body);
    defer parsed_degraded_status.deinit();
    try std.testing.expectEqual(api_types.RuntimeHealth.degraded, parsed_degraded_status.value.health);
    runtime_status.health = .healthy;
    runtime_status.validated = true;

    var metrics = try handler.handle(.{
        .method = .get,
        .path = "/metrics",
    });
    defer metrics.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), metrics.status);
    var parsed_metrics = try parseJsonTestBody(api_types.MetricsResult, alloc, metrics.body);
    defer parsed_metrics.deinit();
    try std.testing.expectEqual(@as(u64, 0), parsed_metrics.value.total_pending_records);
    try std.testing.expectEqual(@as(usize, 0), parsed_metrics.value.publish_head_conflicts);
    try std.testing.expectEqual(@as(u64, 0), parsed_metrics.value.cache_hits);
    try std.testing.expectEqual(@as(u64, 0), parsed_metrics.value.cache_block_hits);
    try std.testing.expectEqual(@as(u64, 0), parsed_metrics.value.cache_routing_block_hits);
    try std.testing.expectEqual(@as(usize, 0), parsed_metrics.value.enriched_namespaces);
    try std.testing.expectEqual(@as(u64, 0), parsed_metrics.value.cache_pinned_bytes);
    try std.testing.expectEqual(@as(u64, 0), parsed_metrics.value.cache_pinned_block_count);
    try std.testing.expectEqual(@as(u64, 0), parsed_metrics.value.cache_approx_payload_block_hits);
    try std.testing.expectEqual(@as(u64, 0), parsed_metrics.value.cache_max_payload_bytes);
    try std.testing.expectEqual(@as(usize, common_config.default_query_max_concurrent_requests), parsed_metrics.value.query_capacity);
    try std.testing.expectEqual(@as(usize, common_config.default_write_max_concurrent_requests), parsed_metrics.value.write_capacity);

    var create = try handler.handle(.{
        .method = .put,
        .path = "/internal/v1/namespaces/docs",
        .body = "{\"created_at_ns\":123,\"policy\":{\"default_query_view\":\"published\",\"keep_latest_versions\":4,\"max_pending_records\":4,\"compaction_trigger_version_count\":2,\"vector_distance_metric\":\"inner_product\"}}",
    });
    defer create.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 201), create.status);
    var parsed_create = try parseJsonTestBody(api_types.EnsureNamespaceResult, alloc, create.body);
    defer parsed_create.deinit();
    try std.testing.expectEqualStrings("docs", parsed_create.value.namespace);
    try std.testing.expect(parsed_create.value.created);
    try std.testing.expectEqual(@as(u64, 123), parsed_create.value.created_at_ns);
    try std.testing.expectEqual(@as(u64, 4), parsed_create.value.policy.keep_latest_versions);
    try std.testing.expectEqual(shared_vector.DistanceMetric.inner_product, parsed_create.value.policy.vector_distance_metric);

    handler.configureAdmission(1, 1);
    try std.testing.expect(handler.query_admission.tryAcquire());
    try std.testing.expect(handler.write_admission.tryAcquire());
    var saturated_query = try handler.handle(.{
        .method = .get,
        .path = "/internal/v1/namespaces/docs/query/head",
    });
    defer saturated_query.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 429), saturated_query.status);
    try std.testing.expectEqual(@as(?u32, 1), saturated_query.retry_after_seconds);
    var saturated_write = try handler.handle(.{
        .method = .put,
        .path = "/internal/v1/namespaces/docs/ingest-batch",
        .body = "{}",
    });
    defer saturated_write.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 429), saturated_write.status);
    try std.testing.expectEqual(@as(?u32, 1), saturated_write.retry_after_seconds);
    handler.query_admission.release();
    handler.write_admission.release();

    var admission_metrics = try handler.handle(.{
        .method = .get,
        .path = "/metrics",
    });
    defer admission_metrics.deinit(alloc);
    var parsed_admission_metrics = try parseJsonTestBody(api_types.MetricsResult, alloc, admission_metrics.body);
    defer parsed_admission_metrics.deinit();
    try std.testing.expectEqual(@as(usize, 1), parsed_admission_metrics.value.query_capacity);
    try std.testing.expectEqual(@as(usize, 0), parsed_admission_metrics.value.query_in_flight);
    try std.testing.expectEqual(@as(usize, 1), parsed_admission_metrics.value.query_peak_in_flight);
    try std.testing.expectEqual(@as(u64, 1), parsed_admission_metrics.value.query_rejected_total);
    try std.testing.expectEqual(@as(usize, 1), parsed_admission_metrics.value.write_capacity);
    try std.testing.expectEqual(@as(usize, 0), parsed_admission_metrics.value.write_in_flight);
    try std.testing.expectEqual(@as(usize, 1), parsed_admission_metrics.value.write_peak_in_flight);
    try std.testing.expectEqual(@as(u64, 1), parsed_admission_metrics.value.write_rejected_total);

    var list = try handler.handle(.{
        .method = .get,
        .path = "/internal/v1/namespaces",
    });
    defer list.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), list.status);
    var parsed_list = try parseJsonTestBody([]catalog_types.NamespaceRecord, alloc, list.body);
    defer parsed_list.deinit();
    try std.testing.expectEqual(@as(usize, 1), parsed_list.value.len);
    try std.testing.expectEqualStrings("docs", parsed_list.value[0].name);
    try std.testing.expectEqual(@as(u64, 4), parsed_list.value[0].policy.keep_latest_versions);
    try std.testing.expectEqual(shared_vector.DistanceMetric.inner_product, parsed_list.value[0].policy.vector_distance_metric);

    var policy = try handler.handle(.{
        .method = .get,
        .path = "/internal/v1/namespaces/docs/policy",
    });
    defer policy.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), policy.status);
    var parsed_policy = try parseJsonTestBody(api_types.NamespacePolicyResult, alloc, policy.body);
    defer parsed_policy.deinit();
    try std.testing.expectEqualStrings("docs", parsed_policy.value.namespace);
    try std.testing.expectEqual(@as(u64, 4), parsed_policy.value.policy.keep_latest_versions);
    try std.testing.expectEqual(shared_vector.DistanceMetric.inner_product, parsed_policy.value.policy.vector_distance_metric);

    var ingest = try handler.handle(.{
        .method = .put,
        .path = "/internal/v1/namespaces/docs/ingest-batch",
        .body =
        \\{"timestamp_ns":456,"mutations":[{"kind":"upsert","doc_id":"doc-a","body":"alpha"},{"kind":"delete","doc_id":"doc-b"}]}
        ,
    });
    defer ingest.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 202), ingest.status);
    var parsed_ingest = try parseJsonTestBody(api_types.IngestBatchResult, alloc, ingest.body);
    defer parsed_ingest.deinit();
    try std.testing.expectEqualStrings("docs", parsed_ingest.value.namespace);
    try std.testing.expectEqual(@as(usize, 2), parsed_ingest.value.mutation_count);
    try std.testing.expectEqual(@as(u64, 1), parsed_ingest.value.start_lsn);
    try std.testing.expectEqual(@as(u64, 2), parsed_ingest.value.end_lsn);

    var before = try handler.handle(.{
        .method = .get,
        .path = "/internal/v1/namespaces/docs/build-status",
    });
    defer before.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), before.status);
    var parsed_before = try parseJsonTestBody(catalog_types.BuildStatus, alloc, before.body);
    defer parsed_before.deinit();
    try std.testing.expectEqualStrings("docs", parsed_before.value.namespace);
    try std.testing.expectEqual(@as(u64, 2), parsed_before.value.pending_records);
    try std.testing.expectEqual(@as(u64, 2), parsed_before.value.freshness_lag_records);
    try std.testing.expect(parsed_before.value.publish_admitted);
    try std.testing.expect(parsed_before.value.publish_recommended);
    try std.testing.expectEqual(@as(?catalog_types.NextPublishReason, .wal_artifact_update), parsed_before.value.next_publish_reason);
    try std.testing.expectEqual(catalog_types.MutationTailResolution.none, parsed_before.value.mutation_tail_resolution);
    try std.testing.expectEqual(@as(?shared_vector.DistanceMetric, null), parsed_before.value.vector_compaction_distance_metric);
    try std.testing.expectEqual(@as(?catalog_types.DocumentPublishMode, null), parsed_before.value.head_document_publish_mode);
    try std.testing.expectEqual(@as(?catalog_types.DocumentPublishMode, .append_mutation_tail), parsed_before.value.next_document_publish_mode);
    try std.testing.expectEqual(@as(u64, 0), parsed_before.value.document_lineage_versions);
    try std.testing.expectEqual(@as(bool, false), parsed_before.value.compaction_recommended);
    try std.testing.expect(parsed_before.value.enrichment_complete);

    var build = try handler.handle(.{
        .method = .post,
        .path = "/internal/v1/namespaces/docs/build",
    });
    defer build.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 202), build.status);
    var parsed_build = try parseJsonTestBody(build_mod.BuildResult, alloc, build.body);
    defer parsed_build.deinit();
    try std.testing.expectEqualStrings("docs", parsed_build.value.namespace);
    try std.testing.expect(parsed_build.value.published);
    try std.testing.expectEqual(@as(u64, 1), parsed_build.value.version);
    try std.testing.expectEqual(@as(u64, 1), parsed_build.value.wal_start_lsn);
    try std.testing.expectEqual(@as(u64, 2), parsed_build.value.wal_end_lsn);
    try std.testing.expectEqual(@as(usize, 5), parsed_build.value.artifact_count);

    var head = try handler.handle(.{
        .method = .get,
        .path = "/internal/v1/namespaces/docs/head",
    });
    defer head.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), head.status);
    var parsed_head = try parseJsonTestBody(manifest_mod.Manifest, alloc, head.body);
    defer parsed_head.deinit();
    try std.testing.expectEqual(@as(u64, 1), parsed_head.value.version);
    try std.testing.expectEqual(@as(u64, 2), parsed_head.value.wal_end_lsn);

    var publish_head = try handler.handle(.{
        .method = .put,
        .path = "/internal/v1/namespaces/docs/head",
        .body = "{\"version\":1,\"expected_head\":null}",
    });
    defer publish_head.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 409), publish_head.status);

    var query_head = try handler.handle(.{
        .method = .get,
        .path = "/internal/v1/namespaces/docs/query/head",
    });
    defer query_head.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), query_head.status);
    var parsed_query_head = try parseJsonTestBody(query_types.QueryResult, alloc, query_head.body);
    defer parsed_query_head.deinit();
    try std.testing.expectEqual(query_types.QueryView.published, parsed_query_head.value.view);
    try std.testing.expectEqual(@as(u64, 2), parsed_query_head.value.latest_wal_lsn);
    try std.testing.expectEqual(@as(u64, 0), parsed_query_head.value.freshness_lag_records);
    try std.testing.expectEqual(@as(usize, 5), parsed_query_head.value.artifact_count);
    try std.testing.expectEqual(@as(usize, 5), parsed_query_head.value.artifacts.len);
    try std.testing.expectEqual(manifest_mod.ArtifactKind.mutation_segment, parsed_query_head.value.artifacts[0].kind);
    try std.testing.expectEqual(@as(usize, 1), parsed_query_head.value.document_count);
    try std.testing.expectEqual(@as(usize, 1), parsed_query_head.value.documents.len);
    try std.testing.expectEqualStrings("doc-a", parsed_query_head.value.documents[0].doc_id);
    try std.testing.expectEqual(@as(usize, 0), parsed_query_head.value.overlay_mutation_count);
    try std.testing.expectEqual(@as(bool, false), parsed_query_head.value.publication.publish_recommended);
    try std.testing.expectEqual(@as(?catalog_types.NextPublishReason, null), parsed_query_head.value.publication.next_publish_reason);
    try std.testing.expectEqual(catalog_types.MutationTailResolution.none, parsed_query_head.value.publication.mutation_tail_resolution);
    try std.testing.expectEqual(@as(?catalog_types.DocumentPublishMode, .append_mutation_tail), parsed_query_head.value.publication.head_document_publish_mode);
    try std.testing.expectEqual(@as(?catalog_types.DocumentPublishMode, null), parsed_query_head.value.publication.next_document_publish_mode);
    try std.testing.expectEqual(@as(u64, 1), parsed_query_head.value.publication.document_lineage_versions);
    try std.testing.expectEqual(@as(bool, false), parsed_query_head.value.publication.pending_materialization_families.full_text);
    try std.testing.expectEqual(@as(bool, false), parsed_query_head.value.enrichment.enabled);
    try std.testing.expectEqual(@as(?catalog_types.EnrichmentStageSource, null), parsed_query_head.value.enrichment.stage_source);
    try std.testing.expectEqual(@as(?catalog_types.EnrichmentStageState, null), parsed_query_head.value.enrichment.stage_state);
    try std.testing.expect(parsed_query_head.value.enrichment.complete);

    var query_search = try handler.handle(.{
        .method = .post,
        .path = "/internal/v1/namespaces/docs/query/search",
        .body = "{\"text\":\"alpha\",\"limit\":5}",
    });
    defer query_search.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), query_search.status);
    var parsed_query_search = try parseJsonTestBody(query_types.QuerySearchResult, alloc, query_search.body);
    defer parsed_query_search.deinit();
    try std.testing.expectEqualStrings("alpha", parsed_query_search.value.query_text);
    try std.testing.expectEqual(query_mod.QueryOperator.all_terms, parsed_query_search.value.operator);
    try std.testing.expectEqual(query_mod.QueryFusionStrategy.weighted_rrf, parsed_query_search.value.fusion_strategy);
    try std.testing.expectEqual(@as(u64, 2), parsed_query_search.value.latest_wal_lsn);
    try std.testing.expectEqual(@as(u64, 0), parsed_query_search.value.freshness_lag_records);
    try std.testing.expectEqual(@as(usize, 0), parsed_query_search.value.offset);
    try std.testing.expectEqual(@as(usize, 1), parsed_query_search.value.hit_count);
    try std.testing.expectEqual(@as(usize, 1), parsed_query_search.value.hits.len);
    try std.testing.expectEqual(@as(usize, 0), parsed_query_search.value.actual_probe_count);
    try std.testing.expectEqual(@as(usize, 0), parsed_query_search.value.cluster_prune_count);
    try std.testing.expectEqualStrings("doc-a", parsed_query_search.value.hits[0].doc_id);
    try std.testing.expectEqual(@as(bool, false), parsed_query_search.value.enrichment.enabled);

    var query_search_aggregated = try handler.handle(.{
        .method = .post,
        .path = "/internal/v1/namespaces/docs/query/search",
        .body =
        \\{"full_text_search":{"query":"body:alpha"},"limit":5,"aggregations":{"body_terms":{"type":"terms","field":"body","size":5},"body_sig":{"type":"significant_terms","field":"body","size":5}}}
        ,
    });
    defer query_search_aggregated.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), query_search_aggregated.status);
    var parsed_query_search_aggregated = try parseJsonTestBody(TestSearchAggregationsResponse, alloc, query_search_aggregated.body);
    defer parsed_query_search_aggregated.deinit();
    const search_aggs = parsed_query_search_aggregated.value.aggregations.?;
    try std.testing.expectEqual(@as(usize, 2), search_aggs.map.count());
    try std.testing.expectEqual(@as(i64, 1), search_aggs.map.get("body_terms").?.buckets.?[0].doc_count);
    try std.testing.expect(search_aggs.map.get("body_sig").?.buckets.?[0].score != null);

    var metrics_after_query = try handler.handle(.{
        .method = .get,
        .path = "/metrics",
    });
    defer metrics_after_query.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), metrics_after_query.status);
    var parsed_metrics_after_query = try parseJsonTestBody(api_types.MetricsResult, alloc, metrics_after_query.body);
    defer parsed_metrics_after_query.deinit();
    try std.testing.expectEqual(@as(u64, 2), parsed_metrics_after_query.value.ann_total_queries);
    try std.testing.expectEqual(@as(u64, 0), parsed_metrics_after_query.value.ann_total_actual_probes);
    try std.testing.expectEqual(@as(usize, 0), parsed_metrics_after_query.value.publish_recommended_namespaces);
    try std.testing.expectEqual(@as(usize, 0), parsed_metrics_after_query.value.namespaces_with_head_republish_pending);
    try std.testing.expectEqual(@as(usize, 0), parsed_metrics_after_query.value.namespaces_with_wal_artifact_publish_pending);
    try std.testing.expectEqual(@as(usize, 0), parsed_metrics_after_query.value.namespaces_with_wal_enrichment_publish_pending);
    try std.testing.expectEqual(@as(usize, 1), parsed_metrics_after_query.value.namespaces_with_enrichment_complete);
    try std.testing.expectEqual(@as(usize, 0), parsed_metrics_after_query.value.namespaces_with_enrichment_executing);
    try std.testing.expectEqual(@as(usize, 0), parsed_metrics_after_query.value.namespaces_with_enrichment_deferred_for_publish_threshold);
    try std.testing.expectEqual(@as(usize, 0), parsed_metrics_after_query.value.namespaces_with_full_text_materialization_pending);
    try std.testing.expectEqual(@as(usize, 0), parsed_metrics_after_query.value.namespaces_with_dense_vector_materialization_pending);
    try std.testing.expectEqual(@as(usize, 0), parsed_metrics_after_query.value.namespaces_with_sparse_vector_materialization_pending);
    try std.testing.expectEqual(@as(usize, 0), parsed_metrics_after_query.value.namespaces_with_chunk_preview_materialization_pending);
    try std.testing.expectEqual(@as(usize, 0), parsed_metrics_after_query.value.namespaces_with_chunk_embeddings_materialization_pending);
    try std.testing.expectEqual(@as(usize, 0), parsed_metrics_after_query.value.namespaces_with_rerank_terms_materialization_pending);
    try std.testing.expectEqual(@as(usize, 1), parsed_metrics_after_query.value.namespaces.len);
    try std.testing.expectEqualStrings("docs", parsed_metrics_after_query.value.namespaces[0].namespace);
    try std.testing.expectEqual(@as(?catalog_types.NextPublishReason, null), parsed_metrics_after_query.value.namespaces[0].next_publish_reason);
    try std.testing.expectEqual(@as(bool, false), parsed_metrics_after_query.value.namespaces[0].pending_materialization_families.full_text);
    try std.testing.expectEqual(@as(?catalog_types.EnrichmentStageSource, null), parsed_metrics_after_query.value.namespaces[0].enrichment_stage_source);
    try std.testing.expectEqual(@as(?catalog_types.EnrichmentStageState, null), parsed_metrics_after_query.value.namespaces[0].enrichment_stage_state);
    try std.testing.expectEqual(@as(f32, 0), parsed_metrics_after_query.value.ann_avg_actual_probes);

    var query_version = try handler.handle(.{
        .method = .get,
        .path = "/internal/v1/namespaces/docs/query/versions/1",
    });
    defer query_version.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), query_version.status);
    var parsed_query_version = try parseJsonTestBody(query_types.QueryResult, alloc, query_version.body);
    defer parsed_query_version.deinit();
    try std.testing.expectEqual(@as(u64, 1), parsed_query_version.value.version);
    try std.testing.expectEqual(query_types.QueryView.published, parsed_query_version.value.view);
    try std.testing.expectEqual(@as(usize, 1), parsed_query_version.value.documents.len);

    var query_artifact = try handler.handle(.{
        .method = .get,
        .path = "/internal/v1/namespaces/docs/query/head/artifacts/0",
    });
    defer query_artifact.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), query_artifact.status);
    var parsed_query_artifact = try parseJsonTestBody(query_types.QueryArtifactResult, alloc, query_artifact.body);
    defer parsed_query_artifact.deinit();
    try std.testing.expectEqual(@as(u64, 1), parsed_query_artifact.value.version);
    try std.testing.expectEqual(@as(usize, 0), parsed_query_artifact.value.artifact.index);
    try std.testing.expectEqual(manifest_mod.ArtifactKind.mutation_segment, parsed_query_artifact.value.artifact.kind);
    try std.testing.expect(parsed_query_artifact.value.artifact.byte_len > 0);
    try std.testing.expectEqual(@as(usize, 2), parsed_query_artifact.value.artifact.mutations.len);
    try std.testing.expectEqual(@as(usize, 0), parsed_query_artifact.value.artifact.documents.len);
    try std.testing.expectEqualStrings("doc-a", parsed_query_artifact.value.artifact.mutations[0].doc_id);
    try std.testing.expectEqualStrings("doc-b", parsed_query_artifact.value.artifact.mutations[1].doc_id);

    var document_artifact = try handler.handle(.{
        .method = .get,
        .path = "/internal/v1/namespaces/docs/query/head/artifacts/1",
    });
    defer document_artifact.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), document_artifact.status);
    var parsed_document_artifact = try parseJsonTestBody(query_types.QueryArtifactResult, alloc, document_artifact.body);
    defer parsed_document_artifact.deinit();
    try std.testing.expectEqual(manifest_mod.ArtifactKind.document_segment, parsed_document_artifact.value.artifact.kind);
    try std.testing.expectEqual(@as(usize, 0), parsed_document_artifact.value.artifact.mutations.len);
    try std.testing.expectEqual(@as(usize, 1), parsed_document_artifact.value.artifact.documents.len);
    try std.testing.expectEqualStrings("alpha", parsed_document_artifact.value.artifact.documents[0].body);

    const next_mutation = [_]api_types.DocumentMutation{
        .{ .kind = .upsert, .doc_id = "doc-c", .body = "gamma" },
    };
    var next_ingest = try api.ingestBatch(.{
        .namespace = "docs",
        .timestamp_ns = 789,
        .mutations = &next_mutation,
    });
    defer next_ingest.deinit(alloc);

    var set_policy = try handler.handle(.{
        .method = .put,
        .path = "/internal/v1/namespaces/docs/policy",
        .body = "{\"default_query_view\":\"latest\",\"keep_latest_versions\":2,\"max_pending_records\":4,\"compaction_trigger_version_count\":2,\"vector_distance_metric\":\"l2_squared\"}",
    });
    defer set_policy.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), set_policy.status);
    var parsed_set_policy = try parseJsonTestBody(api_types.NamespacePolicyResult, alloc, set_policy.body);
    defer parsed_set_policy.deinit();
    try std.testing.expectEqualStrings("docs", parsed_set_policy.value.namespace);
    try std.testing.expectEqual(shared_vector.DistanceMetric.l2_squared, parsed_set_policy.value.policy.vector_distance_metric);
    try std.testing.expectEqual(catalog_types.DefaultQueryView.latest, parsed_set_policy.value.policy.default_query_view);

    var query_default = try handler.handle(.{
        .method = .get,
        .path = "/internal/v1/namespaces/docs/query",
    });
    defer query_default.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), query_default.status);
    var parsed_query_default = try parseJsonTestBody(query_types.QueryResult, alloc, query_default.body);
    defer parsed_query_default.deinit();
    try std.testing.expectEqual(query_types.QueryView.latest, parsed_query_default.value.view);
    try std.testing.expectEqual(@as(u64, 3), parsed_query_default.value.latest_wal_lsn);
    try std.testing.expectEqual(@as(u64, 0), parsed_query_default.value.freshness_lag_records);
    try std.testing.expectEqual(@as(usize, 1), parsed_query_default.value.overlay_mutation_count);
    try std.testing.expectEqual(@as(usize, 2), parsed_query_default.value.documents.len);
    try std.testing.expectEqualStrings("doc-a", parsed_query_default.value.documents[0].doc_id);
    try std.testing.expectEqualStrings("doc-c", parsed_query_default.value.documents[1].doc_id);

    var query_latest = try handler.handle(.{
        .method = .get,
        .path = "/internal/v1/namespaces/docs/query/latest",
    });
    defer query_latest.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), query_latest.status);
    var parsed_query_latest = try parseJsonTestBody(query_types.QueryResult, alloc, query_latest.body);
    defer parsed_query_latest.deinit();
    try std.testing.expectEqual(query_types.QueryView.latest, parsed_query_latest.value.view);
    try std.testing.expectEqual(@as(u64, 3), parsed_query_latest.value.latest_wal_lsn);
    try std.testing.expectEqual(@as(u64, 0), parsed_query_latest.value.freshness_lag_records);
    try std.testing.expectEqual(@as(usize, 1), parsed_query_latest.value.overlay_mutation_count);
    try std.testing.expectEqual(@as(usize, 2), parsed_query_latest.value.documents.len);
    try std.testing.expectEqualStrings("doc-a", parsed_query_latest.value.documents[0].doc_id);
    try std.testing.expectEqualStrings("doc-c", parsed_query_latest.value.documents[1].doc_id);
    try std.testing.expectEqual(@as(bool, false), parsed_query_latest.value.publication.vector_compaction_recommended);
    try std.testing.expectEqual(@as(?shared_vector.DistanceMetric, null), parsed_query_latest.value.publication.vector_distance_metric);
    try std.testing.expectEqual(@as(?u32, null), parsed_query_latest.value.publication.vector_cluster_count);
    try std.testing.expectEqual(@as(?u32, null), parsed_query_latest.value.publication.vector_base_probe_count);
    try std.testing.expectEqual(@as(?u32, null), parsed_query_latest.value.publication.vector_shortlist_multiplier);
    try std.testing.expectEqual(@as(?u32, null), parsed_query_latest.value.publication.vector_target_cluster_count);
}

test "http handler serves public table joins on published heads" {
    const alloc = std.testing.allocator;

    const DummyForeign = struct {
        fn destroy(ptr: *anyopaque, inner_alloc: std.mem.Allocator) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            inner_alloc.destroy(self);
        }

        fn query(_: *anyopaque, inner_alloc: std.mem.Allocator, params: foreign_mod.QueryParams) !foreign_mod.QueryResult {
            const rows = try inner_alloc.alloc(std.json.Value, 2);
            if (std.mem.eql(u8, params.table, "addresses")) {
                rows[0] = try parseOwnedJsonValueAlloc(inner_alloc, "{\"id\":\"addr:a\",\"city\":\"Seattle\"}");
                rows[1] = try parseOwnedJsonValueAlloc(inner_alloc, "{\"id\":\"addr:b\",\"city\":\"Portland\"}");
            } else {
                rows[0] = try parseOwnedJsonValueAlloc(inner_alloc, "{\"id\":\"cust:a\",\"name\":\"Alice\",\"address_id\":\"addr:a\"}");
                rows[1] = try parseOwnedJsonValueAlloc(inner_alloc, "{\"id\":\"cust:b\",\"name\":\"Bob\",\"address_id\":\"addr:b\"}");
            }
            return .{ .rows = rows, .total = 2 };
        }

        fn statistics(_: *anyopaque, _: []const u8) !foreign_mod.TableStatistics {
            return .{ .row_count = 2, .size_bytes = 128 };
        }

        fn factory(inner_alloc: std.mem.Allocator, config: foreign_mod.Config) !foreign_mod.Source {
            var owned = config;
            defer owned.deinit(inner_alloc);
            const self = try inner_alloc.create(@This());
            return .{
                .ptr = self,
                .vtable = &.{
                    .deinit = destroy,
                    .query = query,
                    .statistics = statistics,
                },
            };
        }
    };

    var artifact_root_buf: [256]u8 = undefined;
    var manifest_root_buf: [256]u8 = undefined;
    var wal_root_buf: [256]u8 = undefined;
    var catalog_root_buf: [256]u8 = undefined;
    const artifact_root = tmpPath(&artifact_root_buf, "artifacts-http-table-joins");
    const manifest_root = tmpPath(&manifest_root_buf, "manifests-http-table-joins");
    const wal_root = tmpPath(&wal_root_buf, "wal-http-table-joins");
    const catalog_root = tmpPath(&catalog_root_buf, "catalog-http-table-joins");
    defer cleanupTmp(artifact_root);
    defer cleanupTmp(manifest_root);
    defer cleanupTmp(wal_root);
    defer cleanupTmp(catalog_root);

    var fs_artifacts = try @import("../artifacts/mod.zig").FsStore.init(alloc, std.mem.span(artifact_root));
    var artifact_store = fs_artifacts.artifactStore();
    defer artifact_store.deinit();

    var fs_manifests = try manifest_mod.FsStore.init(alloc, std.mem.span(manifest_root));
    var manifest_store = fs_manifests.manifestStore();
    defer manifest_store.deinit();

    var fs_progress = try @import("../catalog/fs_progress_store.zig").FsProgressStore.init(alloc, std.mem.span(manifest_root));
    var progress_store = fs_progress.progressStore();
    defer progress_store.deinit();

    var fs_wal = try @import("../wal/mod.zig").FsStore.init(alloc, std.mem.span(wal_root));
    var wal_store = fs_wal.walStore();
    defer wal_store.deinit();

    var fs_catalog = try @import("../catalog/fs_store.zig").FsStore.init(alloc, std.mem.span(catalog_root));
    var catalog_store = fs_catalog.catalogStore();
    defer catalog_store.deinit();

    var builder = build_mod.Builder.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store);
    var api = api_service.Service.init(alloc, &wal_store, &builder);
    var catalog = catalog_mod.CatalogService.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store, &builder, &catalog_store);
    defer catalog.deinit();
    var query = query_mod.QueryRuntime.init(alloc, &artifact_store, &manifest_store, &progress_store);
    defer query.deinit();
    var runtime_status = api_types.RuntimeStatusResult{
        .role = .combined,
        .tick_interval_ms = 1,
        .validated = true,
        .targets = try alloc.alloc(api_types.RuntimeStorageTarget, 0),
    };
    defer runtime_status.deinit(alloc);
    var handler = HttpHandler.init(alloc, &api, &catalog, &manifest_store, &progress_store, &query, &runtime_status);

    var foreign_registry = foreign_mod.Registry{};
    defer foreign_registry.deinit(alloc);
    try foreign_registry.register(alloc, .postgres, DummyForeign.factory);
    handler.foreign_registry = &foreign_registry;

    try std.testing.expect(try catalog.ensureTableWithDefinition(
        "orders",
        100,
        .{},
        "{\"version\":0}",
        "",
        tables_api.default_indexes_json,
    ));
    try std.testing.expect(try catalog.ensureTableWithDefinition(
        "customers",
        101,
        .{},
        "{\"version\":0}",
        "",
        tables_api.default_indexes_json,
    ));
    try std.testing.expect(try catalog.ensureTableWithDefinition(
        "addresses",
        102,
        .{},
        "{\"version\":0}",
        "",
        tables_api.default_indexes_json,
    ));

    const order_mutations = [_]api_types.DocumentMutation{
        .{ .kind = .upsert, .doc_id = "order:1", .body = "{\"body\":\"alpha order\",\"title\":\"Alpha order\",\"customer_id\":\"cust:a\"}" },
        .{ .kind = .upsert, .doc_id = "order:2", .body = "{\"body\":\"orphan order\",\"title\":\"Orphan order\",\"customer_id\":\"cust:missing\"}" },
    };
    var order_ingest = try api.ingestBatch(.{ .namespace = "orders", .timestamp_ns = 100, .mutations = &order_mutations });
    defer order_ingest.deinit(alloc);
    var order_build = try catalog.buildTable("orders");
    defer order_build.deinit(alloc);

    const customer_mutations = [_]api_types.DocumentMutation{
        .{ .kind = .upsert, .doc_id = "cust:a", .body = "{\"name\":\"Alice\",\"address_id\":\"addr:a\"}" },
        .{ .kind = .upsert, .doc_id = "cust:b", .body = "{\"name\":\"Bob\",\"address_id\":\"addr:b\"}" },
    };
    var customer_ingest = try api.ingestBatch(.{ .namespace = "customers", .timestamp_ns = 101, .mutations = &customer_mutations });
    defer customer_ingest.deinit(alloc);
    var customer_build = try catalog.buildTable("customers");
    defer customer_build.deinit(alloc);

    const address_mutations = [_]api_types.DocumentMutation{
        .{ .kind = .upsert, .doc_id = "addr:a", .body = "{\"city\":\"Seattle\"}" },
        .{ .kind = .upsert, .doc_id = "addr:b", .body = "{\"city\":\"Portland\"}" },
    };
    var address_ingest = try api.ingestBatch(.{ .namespace = "addresses", .timestamp_ns = 102, .mutations = &address_mutations });
    defer address_ingest.deinit(alloc);
    var address_build = try catalog.buildTable("addresses");
    defer address_build.deinit(alloc);

    const inner_body =
        \\{"full_text_search":{"query":"body:order"},"fields":["title","customer_id"],"profile":true,"join":{"right_table":"customers","join_type":"inner","on":{"left_field":"customer_id","right_field":"_id","operator":"eq"}}}
    ;
    var inner = try handler.handle(.{
        .method = .post,
        .path = "/tables/orders/query",
        .body = inner_body,
    });
    defer inner.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), inner.status);

    var parsed_inner = try std.json.parseFromSlice(metadata_openapi.QueryResponses, alloc, inner.body, .{});
    defer parsed_inner.deinit();
    const inner_response = parsed_inner.value.responses.?[0];
    const inner_hits = inner_response.hits.?.hits.?;
    try std.testing.expectEqual(@as(usize, 1), inner_hits.len);
    try std.testing.expectEqual(@as(u64, 1), inner_response.hits.?.total.?.value);
    try std.testing.expectEqualStrings("Alice", testQueryHitSourcePathValue(inner_hits[0], "customers.name").?.string);
    try std.testing.expectEqualStrings("index_lookup", testJoinProfileFieldValue(inner_response, "strategy_used").?.string);

    const left_body =
        \\{"full_text_search":{"query":"body:order"},"fields":["title","customer_id"],"profile":true,"join":{"right_table":"customers","join_type":"left","on":{"left_field":"customer_id","right_field":"_id","operator":"eq"}}}
    ;
    var left = try handler.handle(.{
        .method = .post,
        .path = "/tables/orders/query",
        .body = left_body,
    });
    defer left.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), left.status);

    var parsed_left = try std.json.parseFromSlice(metadata_openapi.QueryResponses, alloc, left.body, .{});
    defer parsed_left.deinit();
    const left_hits = parsed_left.value.responses.?[0].hits.?.hits.?;
    try std.testing.expectEqual(@as(usize, 2), left_hits.len);
    var found_left_unmatched = false;
    for (left_hits) |hit| {
        const source = hit._source.?;
        if (testQueryHitSourcePathValue(hit, "title")) |title| {
            if (title == .string and std.mem.eql(u8, title.string, "Orphan order")) {
                try std.testing.expect(source.map.get("customers.name") == null);
                found_left_unmatched = true;
            }
        }
    }
    try std.testing.expect(found_left_unmatched);

    const nested_body =
        \\{"full_text_search":{"query":"body:order"},"fields":["title","customer_id"],"profile":true,"join":{"right_table":"customers","join_type":"left","on":{"left_field":"customer_id","right_field":"_id","operator":"eq"},"right_fields":["name","addresses.city"],"nested_join":{"right_table":"addresses","join_type":"left","on":{"left_field":"address_id","right_field":"_id","operator":"eq"},"right_fields":["city"]}}}
    ;
    var nested = try handler.handle(.{
        .method = .post,
        .path = "/tables/orders/query",
        .body = nested_body,
    });
    defer nested.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), nested.status);

    var parsed_nested = try std.json.parseFromSlice(metadata_openapi.QueryResponses, alloc, nested.body, .{});
    defer parsed_nested.deinit();
    const nested_hits = parsed_nested.value.responses.?[0].hits.?.hits.?;
    try std.testing.expectEqual(@as(usize, 2), nested_hits.len);
    var found_nested_city = false;
    for (nested_hits) |hit| {
        if (testQueryHitSourcePathValue(hit, "customers.name")) |name| {
            if (name == .string and std.mem.eql(u8, name.string, "Alice")) {
                try std.testing.expectEqualStrings("Seattle", testQueryHitSourcePathValue(hit, "customers.addresses.city").?.string);
                found_nested_city = true;
            }
        }
    }
    try std.testing.expect(found_nested_city);

    const right_body =
        \\{"full_text_search":{"query":"body:order"},"fields":["title","customer_id"],"profile":true,"join":{"right_table":"customers","join_type":"right","on":{"left_field":"customer_id","right_field":"_id","operator":"eq"}}}
    ;
    var right = try handler.handle(.{
        .method = .post,
        .path = "/tables/orders/query",
        .body = right_body,
    });
    defer right.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), right.status);

    var parsed_right = try std.json.parseFromSlice(metadata_openapi.QueryResponses, alloc, right.body, .{});
    defer parsed_right.deinit();
    const right_response = parsed_right.value.responses.?[0];
    const right_hits = right_response.hits.?.hits.?;
    try std.testing.expectEqual(@as(usize, 2), right_hits.len);
    var found_right_unmatched = false;
    for (right_hits) |hit| {
        if (testQueryHitSourcePathValue(hit, "customers.name")) |name| {
            if (name == .string and std.mem.eql(u8, name.string, "Bob")) {
                try std.testing.expect(testQueryHitSourcePathValue(hit, "title").? == .null);
                try std.testing.expect(testQueryHitSourcePathValue(hit, "customer_id").? == .null);
                found_right_unmatched = true;
            }
        }
    }
    try std.testing.expect(found_right_unmatched);
    try std.testing.expectEqualStrings("broadcast", testJoinProfileFieldValue(right_response, "strategy_used").?.string);

    const foreign_body =
        \\{"full_text_search":{"query":"body:order"},"fields":["title","customer_id"],"profile":true,"join":{"right_table":"pg_customers","join_type":"inner","on":{"left_field":"customer_id","right_field":"id","operator":"eq"}},"foreign_sources":{"pg_customers":{"type":"postgres","dsn":"postgres://db","postgres_table":"customers"}}}
    ;
    var foreign = try handler.handle(.{
        .method = .post,
        .path = "/tables/orders/query",
        .body = foreign_body,
    });
    defer foreign.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), foreign.status);

    var parsed_foreign = try std.json.parseFromSlice(metadata_openapi.QueryResponses, alloc, foreign.body, .{});
    defer parsed_foreign.deinit();
    const foreign_response = parsed_foreign.value.responses.?[0];
    const foreign_hits = foreign_response.hits.?.hits.?;
    try std.testing.expectEqual(@as(usize, 1), foreign_hits.len);
    try std.testing.expectEqualStrings("Alice", testQueryHitSourcePathValue(foreign_hits[0], "pg_customers.name").?.string);
    try std.testing.expectEqualStrings("broadcast", testJoinProfileFieldValue(foreign_response, "strategy_used").?.string);

    const nested_foreign_body =
        \\{"full_text_search":{"query":"body:order"},"fields":["title","customer_id"],"profile":true,"join":{"right_table":"customers","join_type":"left","on":{"left_field":"customer_id","right_field":"_id","operator":"eq"},"right_fields":["name","pg_addresses.city"],"nested_join":{"right_table":"pg_addresses","join_type":"left","on":{"left_field":"address_id","right_field":"id","operator":"eq"},"right_fields":["city"]}},"foreign_sources":{"pg_addresses":{"type":"postgres","dsn":"postgres://db","postgres_table":"addresses"}}}
    ;
    var nested_foreign = try handler.handle(.{
        .method = .post,
        .path = "/tables/orders/query",
        .body = nested_foreign_body,
    });
    defer nested_foreign.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), nested_foreign.status);

    var parsed_nested_foreign = try std.json.parseFromSlice(metadata_openapi.QueryResponses, alloc, nested_foreign.body, .{});
    defer parsed_nested_foreign.deinit();
    const nested_foreign_hits = parsed_nested_foreign.value.responses.?[0].hits.?.hits.?;
    try std.testing.expectEqual(@as(usize, 2), nested_foreign_hits.len);
    var found_nested_foreign_city = false;
    for (nested_foreign_hits) |hit| {
        const source = hit._source.?;
        if (source.map.get("customers.name")) |name| {
            if (name == .string and std.mem.eql(u8, name.string, "Alice")) {
                try std.testing.expectEqualStrings("Seattle", source.map.get("customers.pg_addresses.city").?.string);
                found_nested_foreign_city = true;
            }
        }
    }
    try std.testing.expect(found_nested_foreign_city);
}

test "http handler join planner uses foreign source statistics" {
    const alloc = std.testing.allocator;

    const DummyForeign = struct {
        fn destroy(ptr: *anyopaque, inner_alloc: std.mem.Allocator) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            inner_alloc.destroy(self);
        }

        fn query(_: *anyopaque, _: std.mem.Allocator, _: foreign_mod.QueryParams) !foreign_mod.QueryResult {
            return .{ .rows = &.{}, .total = 0 };
        }

        fn statistics(_: *anyopaque, _: []const u8) !foreign_mod.TableStatistics {
            return .{ .row_count = 64, .size_bytes = 1024 };
        }

        fn factory(inner_alloc: std.mem.Allocator, config: foreign_mod.Config) !foreign_mod.Source {
            var owned = config;
            defer owned.deinit(inner_alloc);
            const self = try inner_alloc.create(@This());
            return .{
                .ptr = self,
                .vtable = &.{
                    .deinit = destroy,
                    .query = query,
                    .statistics = statistics,
                },
            };
        }
    };

    var registry = foreign_mod.Registry{};
    defer registry.deinit(alloc);
    try registry.register(alloc, .postgres, DummyForeign.factory);

    var handler: HttpHandler = .{
        .alloc = alloc,
        .api = undefined,
        .catalog = undefined,
        .manifests = undefined,
        .progress = undefined,
        .query = undefined,
        .runtime_status = undefined,
        .foreign_registry = null,
    };
    handler.setForeignRegistry(&registry);

    var parsed_hits = try parseTestQueryHitsAlloc(alloc,
        \\[
        \\  {"_id":"doc:1","_source":{"customer_id":"cust:1"}},
        \\  {"_id":"doc:2","_source":{"customer_id":"cust:2"}}
        \\]
    );
    defer parsed_hits.deinit();

    const join: SupportedJoinRequest = .{
        .right_table = @constCast("pg_customers"),
        .join_type = .inner,
        .left_field = @constCast("customer_id"),
        .right_field = @constCast("_id"),
    };
    var foreign_sources = foreign_mod.PostgresSourceMap{
        .entries = try alloc.alloc(foreign_mod.PostgresNamedConfig, 1),
    };
    defer foreign_sources.deinit(alloc);
    foreign_sources.entries[0] = .{
        .name = try alloc.dupe(u8, "pg_customers"),
        .config = .{
            .dsn = try alloc.dupe(u8, "postgres://db"),
            .postgres_table = try alloc.dupe(u8, "customers"),
            .columns = &.{},
        },
    };

    const plan = planSupportedJoinExecution(&handler, alloc, join, parsed_hits.values, foreign_sources);
    try std.testing.expect(plan.used_stats);
    try std.testing.expectEqual(PlannedJoinExecution.StrategyUsed.broadcast, plan.strategy);
}

test "http handler join parser accepts foreign source maps" {
    const alloc = std.testing.allocator;
    const body =
        \\{"fields":["title"],"join":{"right_table":"customers","join_type":"inner","on":{"left_field":"customer_id","right_field":"_id","operator":"eq"}},"foreign_sources":{"pg_customers":{"type":"postgres","dsn":"postgres://db","postgres_table":"customers"}}}
    ;
    var raw = try ant_json.parseFromSlice(std.json.Value, alloc, body, .{});
    defer raw.deinit();
    const parsed = (try parseSupportedJoinRequestValueAlloc(alloc, body, raw.value)).?;
    defer {
        var owned = parsed;
        owned.deinit(alloc);
    }

    try std.testing.expectEqualStrings("customers", parsed.join.right_table);
    try std.testing.expect(parsed.foreign_sources.contains("pg_customers"));
}

test "serverless fallback semantic query reuses embeddings for the same principal" {
    const alloc = std.testing.allocator;
    const Provider = struct {
        calls: usize = 0,
        revoke: bool = false,
        denied: bool = false,

        fn allows(raw: *const anyopaque, table: []const u8) bool {
            const self: *const @This() = @ptrCast(@alignCast(raw));
            return !self.denied and std.mem.eql(u8, table, "live-catalog");
        }

        fn embedDense(raw: *anyopaque, a: Allocator, _: []const u8, texts: []const []const u8) ![][]f32 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(@as(usize, 1), texts.len);
            self.calls += 1;
            if (self.revoke) self.denied = true;
            const rows = try a.alloc([]f32, 1);
            errdefer a.free(rows);
            rows[0] = try a.dupe(f32, &.{ 1, 0 });
            return rows;
        }

        fn embedSparse(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8) ![]@import("antfly_local_sources").storage_db_enrichment_embedder.SparseEmbedding {
            return error.TestUnexpectedResult;
        }
    };
    var provider = Provider{};
    const name = "semantic";
    const index_config =
        "{\"semantic\":{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":2,\"embedder\":{\"provider\":\"antfly\",\"model\":\"test-fallback\"}}}";
    var managed = try managed_embedder.ManagedEmbedder.initFromIndexesJsonWithOptions(alloc, index_config, .{
        .antfly_provider = .{ .ptr = &provider, .embed_dense_texts = Provider.embedDense, .embed_sparse_texts = Provider.embedSparse },
    });
    defer managed.deinit();
    var budget = @import("antfly_cache_budget").CacheBudget.init(1024 * 1024);
    var cache = @import("antfly_inference_query_embedding_cache").QueryEmbeddingCache.init(alloc, std.testing.io, .{});
    defer cache.deinit(&budget);
    var handler: HttpHandler = .{
        .alloc = alloc,
        .api = undefined,
        .catalog = undefined,
        .manifests = undefined,
        .progress = undefined,
        .query = undefined,
        .runtime_status = undefined,
        .managed_query_embedder = &managed,
        .embedding_cache = .{ .cache = &cache, .budget = &budget },
    };
    var diagnostics: api_operation.RequestDiagnostics = .{ .request_id = "object-fallback" };
    for ([_][]const u8{ "alice", "alice", "bob" }) |principal| {
        diagnostics.query_principal = .{ .kind = .user, .subject = principal };
        var plan = try query_mod.parseSearchPlanAlloc(
            alloc,
            "{\"semantic_search\":\"same query\"}",
            search_sources.publishedSearchSourcesForNames(name, search_sources.default_sparse_embedding_index_name),
        );
        defer plan.deinit(alloc);
        // A published definition is authoritative even if it has no
        // managed provider for the request; the live catalog is untouched.
        try handler.resolveSemanticQueryRequest("live-catalog", "{}", &plan, .none, &diagnostics);
        try std.testing.expectEqualSlices(f32, &.{ 1, 0 }, plan.request.vector.?);
    }
    try std.testing.expectEqual(@as(usize, 2), provider.calls);

    // The shared provider has no caller-specific policy. The plan lends it
    // one for discovery, retries and publication, including cache hits.
    var scope = query_mod.SearchPlan.Admission{ .table = "live-catalog", .authority = .{ .ptr = &provider, .allows = Provider.allows }, .rows = null };
    for ([_]bool{ true, false }) |withdraw| {
        provider.denied = false;
        provider.revoke = withdraw;
        var plan = try query_mod.parseSearchPlanAlloc(
            alloc,
            "{\"semantic_search\":\"guarded question\"}",
            search_sources.publishedSearchSourcesForNames(name, search_sources.default_sparse_embedding_index_name),
        );
        defer plan.deinit(alloc);
        try plan.admit(&scope);
        const outcome = handler.resolveSemanticQueryRequest("live-catalog", "{}", &plan, .none, &diagnostics);
        if (withdraw) {
            try std.testing.expectError(error.RowPolicyAuthenticationRequired, outcome);
            try std.testing.expect(plan.request.vector == null);
        } else {
            try outcome;
            try std.testing.expectEqualSlices(f32, &.{ 1, 0 }, plan.request.vector.?);
        }
    }
    try std.testing.expectEqual(@as(usize, 4), provider.calls);
}

test "serverless local table query routes a foreign right join before plain search" {
    const alloc = std.testing.allocator;
    const body =
        \\{"limit":10,"fields":["customer_id","product"],"full_text_search":{"query":"body:order"},"join":{"right_table":"pg_customers","join_type":"left","on":{"left_field":"customer_id","right_field":"customer_id","operator":"eq"},"right_fields":["name","email","tier"]},"foreign_sources":{"pg_customers":{"type":"postgres","dsn":"postgres://db","postgres_table":"customers"}}}
    ;
    var raw = try ant_json.parseFromSlice(std.json.Value, alloc, body, .{});
    defer raw.deinit();

    var handler: HttpHandler = .{
        .alloc = alloc,
        .api = undefined,
        .catalog = undefined,
        .manifests = undefined,
        .progress = undefined,
        .query = undefined,
        .runtime_status = undefined,
        .foreign_registry = null,
    };
    try std.testing.expect((try handler.executeForeignPublicTableQueryJsonValueAlloc(
        "orders",
        body,
        raw.value,
        .none,
    )) == null);

    var parsed_join = (try parseSupportedJoinRequestValueAlloc(alloc, body, raw.value)).?;
    defer parsed_join.deinit(alloc);
    try std.testing.expect(parsed_join.foreign_sources.contains("pg_customers"));

    const rewrite = try distributed_join.rewriteJoinedBaseQueryBodyAlloc(
        alloc,
        body,
        parsed_join.join.left_field,
    );
    defer alloc.free(rewrite.body);
    var rewritten = try ant_json.parseFromSlice(std.json.Value, alloc, rewrite.body, .{});
    defer rewritten.deinit();
    try query_contract.validatePublicQueryEnvelopeValueAlloc(alloc, rewritten.value);
    try std.testing.expect(rewritten.value.object.get("join") == null);
    try std.testing.expect(rewritten.value.object.get("foreign_sources") == null);
    try std.testing.expect(rewritten.value.object.get("merge_config") == null);
    try std.testing.expect(rewritten.value.object.get("reranker") == null);
    try std.testing.expect(rewritten.value.object.get("graph_queries") == null);
    try std.testing.expect(rewritten.value.object.get("pruner") == null);

    var plan = try query_mod.parseSearchPlanAlloc(
        alloc,
        rewrite.body,
        search_sources.defaultPublishedSearchSources(),
    );
    defer plan.deinit(alloc);
    try std.testing.expect(plan.usesTextLane());
}

test "http handler join parser accepts projected foreign joins over full text" {
    const alloc = std.testing.allocator;
    const body =
        \\{"limit":10,"fields":["customer_id","product"],"full_text_search":{"query":"body:order"},"join":{"right_table":"pg_customers","join_type":"left","on":{"left_field":"customer_id","right_field":"customer_id","operator":"eq"},"right_fields":["name","email","tier"]},"foreign_sources":{"pg_customers":{"type":"postgres","dsn":"postgres://localhost:5432/postgres?sslmode=disable","postgres_table":"customers","columns":[{"name":"customer_id","type":"text"},{"name":"name","type":"text"}]}}}
    ;
    var raw = try ant_json.parseFromSlice(std.json.Value, alloc, body, .{});
    defer raw.deinit();
    const parsed = (try parseSupportedJoinRequestValueAlloc(alloc, body, raw.value)).?;
    defer {
        var owned = parsed;
        owned.deinit(alloc);
    }

    try std.testing.expectEqualStrings("pg_customers", parsed.join.right_table);
    try std.testing.expectEqual(SupportedJoinRequest.JoinType.left, parsed.join.join_type);
    try std.testing.expectEqual(@as(usize, 3), parsed.join.right_fields.len);
    try std.testing.expect(parsed.foreign_sources.contains("pg_customers"));
}

test "http handler executes foreign right join query through registry" {
    const alloc = std.testing.allocator;

    const DummyForeign = struct {
        fn destroy(ptr: *anyopaque, inner_alloc: std.mem.Allocator) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            inner_alloc.destroy(self);
        }

        fn query(_: *anyopaque, inner_alloc: std.mem.Allocator, _: foreign_mod.QueryParams) !foreign_mod.QueryResult {
            const rows = try inner_alloc.alloc(std.json.Value, 2);
            rows[0] = try parseOwnedJsonValueAlloc(inner_alloc, "{\"id\":\"cust:a\",\"name\":\"Alice\"}");
            rows[1] = try parseOwnedJsonValueAlloc(inner_alloc, "{\"id\":\"cust:b\",\"name\":\"Bob\"}");
            return .{ .rows = rows, .total = 2 };
        }

        fn statistics(_: *anyopaque, _: []const u8) !foreign_mod.TableStatistics {
            return .{ .row_count = 2, .size_bytes = 128 };
        }

        fn factory(inner_alloc: std.mem.Allocator, config: foreign_mod.Config) !foreign_mod.Source {
            var owned = config;
            defer owned.deinit(inner_alloc);
            const self = try inner_alloc.create(@This());
            return .{
                .ptr = self,
                .vtable = &.{
                    .deinit = destroy,
                    .query = query,
                    .statistics = statistics,
                },
            };
        }
    };

    var registry = foreign_mod.Registry{};
    defer registry.deinit(alloc);
    try registry.register(alloc, .postgres, DummyForeign.factory);

    var handler: HttpHandler = .{
        .alloc = alloc,
        .api = undefined,
        .catalog = undefined,
        .manifests = undefined,
        .progress = undefined,
        .query = undefined,
        .runtime_status = undefined,
        .foreign_registry = &registry,
    };

    var parsed_hits = try parseTestQueryHitsAlloc(alloc,
        \\[
        \\  {"_id":"order:1","_source":{"customer_id":"cust:a"}}
        \\]
    );
    defer parsed_hits.deinit();

    const join: SupportedJoinRequest = .{
        .right_table = try alloc.dupe(u8, "pg_customers"),
        .join_type = .inner,
        .left_field = try alloc.dupe(u8, "customer_id"),
        .right_field = try alloc.dupe(u8, "id"),
    };
    defer {
        var owned = join;
        owned.deinit(alloc);
    }

    var foreign_config: foreign_mod.PostgresConfig = .{
        .dsn = try alloc.dupe(u8, "postgres://db"),
        .postgres_table = try alloc.dupe(u8, "customers"),
        .columns = &.{},
    };
    defer foreign_config.deinit(alloc);

    var right = try handler.executeForeignRightJoinQuery(foreign_config, join, parsed_hits.values, .{}, .none);
    defer right.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 1), right.hits.len);
    try std.testing.expectEqualStrings("cust:a", right.hits[0].object.get("_id").?.string);
    try std.testing.expectEqualStrings("Alice", testOwnedHitSourcePathValue(right.hits[0], "name").?.string);
}

test "http handler executes direct foreign table query through registry" {
    const alloc = std.testing.allocator;
    const c = struct {
        extern fn setenv(name: [*:0]const u8, value: [*:0]const u8, overwrite: c_int) c_int;
        extern fn unsetenv(name: [*:0]const u8) c_int;
    };
    try std.testing.expectEqual(@as(c_int, 0), c.setenv("PG_DSN", "postgres://resolved", 1));
    defer _ = c.unsetenv("PG_DSN");

    const DummyForeign = struct {
        var last_dsn: ?[]u8 = null;

        fn destroy(ptr: *anyopaque, inner_alloc: std.mem.Allocator) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            inner_alloc.destroy(self);
        }

        fn query(_: *anyopaque, inner_alloc: std.mem.Allocator, _: foreign_mod.QueryParams) !foreign_mod.QueryResult {
            const rows = try inner_alloc.alloc(std.json.Value, 2);
            rows[0] = try parseOwnedJsonValueAlloc(inner_alloc, "{\"id\":\"cust:a\",\"name\":\"Alice\"}");
            rows[1] = try parseOwnedJsonValueAlloc(inner_alloc, "{\"id\":\"cust:b\",\"name\":\"Bob\"}");
            return .{ .rows = rows, .total = 2 };
        }

        fn statistics(_: *anyopaque, _: []const u8) !foreign_mod.TableStatistics {
            return .{ .row_count = 2, .size_bytes = 128 };
        }

        fn factory(inner_alloc: std.mem.Allocator, config: foreign_mod.Config) !foreign_mod.Source {
            if (last_dsn) |value| inner_alloc.free(value);
            last_dsn = try inner_alloc.dupe(u8, config.dsn);
            var owned = config;
            defer owned.deinit(inner_alloc);
            const self = try inner_alloc.create(@This());
            return .{
                .ptr = self,
                .vtable = &.{
                    .deinit = destroy,
                    .query = query,
                    .statistics = statistics,
                },
            };
        }
    };

    var registry = foreign_mod.Registry{};
    defer {
        if (DummyForeign.last_dsn) |value| alloc.free(value);
        registry.deinit(alloc);
    }
    try registry.register(alloc, .postgres, DummyForeign.factory);

    var handler: HttpHandler = .{
        .alloc = alloc,
        .api = undefined,
        .catalog = undefined,
        .manifests = undefined,
        .progress = undefined,
        .query = undefined,
        .runtime_status = undefined,
        .foreign_registry = null,
    };
    handler.setForeignRegistry(&registry);

    const body =
        \\{"fields":["name"],"limit":1,"offset":2,"order_by":[{"field":"name"}],"filter_query":{"term":"active","field":"status"},"foreign_sources":{"pg_customers":{"type":"postgres","dsn":"${secret:pg_dsn}","postgres_table":"customers","columns":[{"name":"status","type":"text"}]}}}
    ;

    var raw_request = try ant_json.parseFromSlice(std.json.Value, alloc, body, .{});
    defer raw_request.deinit();
    const json = (try handler.executeForeignPublicTableQueryJsonValueAlloc(
        "pg_customers",
        body,
        raw_request.value,
        .none,
    )).?;
    defer alloc.free(json);

    var parsed = try std.json.parseFromSlice(metadata_openapi.QueryResponses, alloc, json, .{});
    defer parsed.deinit();
    const responses = parsed.value.responses.?;
    try std.testing.expectEqual(@as(usize, 1), responses.len);
    const hits = responses[0].hits.?.hits.?;
    try std.testing.expectEqual(@as(usize, 2), hits.len);
    try std.testing.expectEqualStrings("cust:a", hits[0]._id);
    try std.testing.expectEqualStrings("Alice", testQueryHitSourcePathValue(hits[0], "name").?.string);
    try std.testing.expectEqualStrings("postgres://resolved", DummyForeign.last_dsn.?);
}

test "http handler executes direct foreign table aggregations through registry" {
    const alloc = std.testing.allocator;

    const DummyForeign = struct {
        fn destroy(ptr: *anyopaque, inner_alloc: std.mem.Allocator) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            inner_alloc.destroy(self);
        }

        fn query(ptr: *anyopaque, inner_alloc: std.mem.Allocator, _: foreign_mod.QueryParams) !foreign_mod.QueryResult {
            _ = ptr;
            const rows = try inner_alloc.alloc(std.json.Value, 1);
            rows[0] = try parseOwnedJsonValueAlloc(inner_alloc, "{\"id\":\"cust:a\",\"name\":\"Alice\",\"version\":1}");
            return .{ .rows = rows, .total = 1 };
        }

        fn aggregate(ptr: *anyopaque, inner_alloc: std.mem.Allocator, _: foreign_mod.AggregateParams) !foreign_mod.AggregateResult {
            _ = ptr;
            const results = try inner_alloc.alloc(foreign_mod.NamedValue, 2);
            results[0] = .{
                .name = try inner_alloc.dupe(u8, "version_stats"),
                .value = try parseOwnedJsonValueAlloc(inner_alloc, "{\"count\":2,\"min\":1,\"max\":2,\"avg\":1.5,\"sum\":3}"),
            };
            results[1] = .{
                .name = try inner_alloc.dupe(u8, "name_terms"),
                .value = try parseOwnedJsonValueAlloc(inner_alloc, "[{\"key\":\"Alice\",\"doc_count\":1},{\"key\":\"Bob\",\"doc_count\":1}]"),
            };
            return .{ .results = results };
        }

        fn statistics(_: *anyopaque, _: []const u8) !foreign_mod.TableStatistics {
            return .{ .row_count = 2, .size_bytes = 128 };
        }

        fn factory(inner_alloc: std.mem.Allocator, config: foreign_mod.Config) !foreign_mod.Source {
            var owned = config;
            defer owned.deinit(inner_alloc);
            const self = try inner_alloc.create(@This());
            return .{
                .ptr = self,
                .vtable = &.{
                    .deinit = destroy,
                    .query = query,
                    .aggregate = aggregate,
                    .statistics = statistics,
                },
            };
        }
    };

    var registry = foreign_mod.Registry{};
    defer registry.deinit(alloc);
    try registry.register(alloc, .postgres, DummyForeign.factory);

    var artifact_root_buf: [256]u8 = undefined;
    var manifest_root_buf: [256]u8 = undefined;
    var wal_root_buf: [256]u8 = undefined;
    var catalog_root_buf: [256]u8 = undefined;
    const artifact_root = tmpPath(&artifact_root_buf, "artifacts-http-foreign-agg");
    const manifest_root = tmpPath(&manifest_root_buf, "manifests-http-foreign-agg");
    const wal_root = tmpPath(&wal_root_buf, "wal-http-foreign-agg");
    const catalog_root = tmpPath(&catalog_root_buf, "catalog-http-foreign-agg");
    defer cleanupTmp(artifact_root);
    defer cleanupTmp(manifest_root);
    defer cleanupTmp(wal_root);
    defer cleanupTmp(catalog_root);

    var fs_artifacts = try artifacts_mod.FsStore.init(alloc, std.mem.span(artifact_root));
    var artifacts_store = fs_artifacts.artifactStore();
    defer artifacts_store.deinit();

    var fs_manifests = try manifest_mod.FsStore.init(alloc, std.mem.span(manifest_root));
    var manifest_store = fs_manifests.manifestStore();
    defer manifest_store.deinit();

    var fs_wal = try wal_mod.FsStore.init(alloc, std.mem.span(wal_root));
    var wal_store = fs_wal.walStore();
    defer wal_store.deinit();

    var fs_progress = try catalog_mod.FsProgressStore.init(alloc, std.mem.span(catalog_root));
    var progress_store = fs_progress.progressStore();
    defer progress_store.deinit();

    var fs_catalog = try catalog_mod.FsStore.init(alloc, std.mem.span(catalog_root));
    var catalog_store = fs_catalog.catalogStore();
    defer catalog_store.deinit();

    var builder = build_mod.Builder.init(alloc, &artifacts_store, &manifest_store, &progress_store, &wal_store);
    var catalog = catalog_mod.CatalogService.init(alloc, &artifacts_store, &manifest_store, &progress_store, &wal_store, &builder, &catalog_store);
    var api = api_service.Service.init(alloc, &wal_store, &builder);
    var query = query_mod.QueryRuntime.init(alloc, &artifacts_store, &manifest_store, &progress_store);
    defer query.deinit();
    var runtime_status = api_types.RuntimeStatusResult{
        .role = .combined,
        .tick_interval_ms = 1,
        .validated = true,
        .targets = try alloc.alloc(api_types.RuntimeStorageTarget, 0),
    };
    defer runtime_status.deinit(alloc);

    var handler = HttpHandler.init(alloc, &api, &catalog, &manifest_store, &progress_store, &query, &runtime_status);
    handler.setForeignRegistry(&registry);

    const body =
        \\{"fields":["name"],"aggregations":{"version_stats":{"type":"stats","field":"version"},"name_terms":{"type":"terms","field":"name","size":5}},"foreign_sources":{"pg_customers":{"type":"postgres","dsn":"postgres://db","postgres_table":"customers","columns":[{"name":"version","type":"bigint"},{"name":"name","type":"text"}]}}}
    ;

    var response = try handler.handle(.{
        .method = .post,
        .path = "/tables/pg_customers/query",
        .body = body,
    });
    defer response.deinit(alloc);

    try std.testing.expectEqual(@as(u16, 200), response.status);
    var parsed_response = try parseJsonTestBody(metadata_openapi.QueryResponses, alloc, response.body);
    defer parsed_response.deinit();
    try std.testing.expectEqual(@as(usize, 1), parsed_response.value.responses.?.len);
    const aggregations = parsed_response.value.responses.?[0].aggregations.?;
    try std.testing.expectEqual(@as(usize, 2), aggregations.map.count());
    const version_stats = aggregations.map.get("version_stats").?;
    try std.testing.expectEqual(@as(?i64, 2), version_stats.count);
    const name_terms = aggregations.map.get("name_terms").?;
    try std.testing.expectEqual(@as(usize, 2), name_terms.buckets.?.len);
    try std.testing.expectEqualStrings("Alice", name_terms.buckets.?[0].key);
}

test "http handler metrics expose deferred pending wal enrichment state" {
    const alloc = std.testing.allocator;

    var artifact_root_buf: [256]u8 = undefined;
    var manifest_root_buf: [256]u8 = undefined;
    var wal_root_buf: [256]u8 = undefined;
    var catalog_root_buf: [256]u8 = undefined;
    const artifact_root = tmpPath(&artifact_root_buf, "artifacts-http-metrics-enrichment-state");
    const manifest_root = tmpPath(&manifest_root_buf, "manifests-http-metrics-enrichment-state");
    const wal_root = tmpPath(&wal_root_buf, "wal-http-metrics-enrichment-state");
    const catalog_root = tmpPath(&catalog_root_buf, "catalog-http-metrics-enrichment-state");
    defer cleanupTmp(artifact_root);
    defer cleanupTmp(manifest_root);
    defer cleanupTmp(wal_root);
    defer cleanupTmp(catalog_root);

    var fs_artifacts = try @import("../artifacts/mod.zig").FsStore.init(alloc, std.mem.span(artifact_root));
    var artifact_store = fs_artifacts.artifactStore();
    defer artifact_store.deinit();

    var fs_manifests = try @import("../manifest/mod.zig").FsStore.init(alloc, std.mem.span(manifest_root));
    var manifest_store = fs_manifests.manifestStore();
    defer manifest_store.deinit();

    var fs_progress = try @import("../catalog/fs_progress_store.zig").FsProgressStore.init(alloc, std.mem.span(manifest_root));
    var progress_store = fs_progress.progressStore();
    defer progress_store.deinit();

    var fs_wal = try @import("../wal/mod.zig").FsStore.init(alloc, std.mem.span(wal_root));
    var wal_store = fs_wal.walStore();
    defer wal_store.deinit();

    var fs_catalog = try @import("../catalog/fs_store.zig").FsStore.init(alloc, std.mem.span(catalog_root));
    var catalog_store = fs_catalog.catalogStore();
    defer catalog_store.deinit();

    var builder = build_mod.Builder.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store);
    var api = api_service.Service.init(alloc, &wal_store, &builder);
    var catalog = catalog_mod.CatalogService.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store, &builder, &catalog_store);
    defer catalog.deinit();
    var query = query_mod.QueryRuntime.init(alloc, &artifact_store, &manifest_store, &progress_store);
    defer query.deinit();
    var runtime_status = api_types.RuntimeStatusResult{
        .role = .combined,
        .tick_interval_ms = 1,
        .validated = true,
        .targets = try alloc.alloc(api_types.RuntimeStorageTarget, 0),
    };
    defer runtime_status.deinit(alloc);
    var handler = HttpHandler.init(alloc, &api, &catalog, &manifest_store, &progress_store, &query, &runtime_status);

    try std.testing.expect(try catalog.ensureTableWithDefinition(
        "docs",
        100,
        .{
            .chunk_preview_enabled = true,
            .chunk_preview_publish_min_pending_records = 32,
        },
        "",
        "",
        tables_api.default_indexes_json,
    ));

    const first = [_]api_types.DocumentMutation{
        .{ .kind = .upsert, .doc_id = "doc-a", .body = "{\"text\":\"alpha bravo\",\"chunk_preview\":[\"alpha bravo\"],\"_enrichment\":{\"chunk_preview\":true,\"chunk_preview_version\":1}}" },
    };
    var ingest_first = try api.ingestBatch(.{ .namespace = "docs", .timestamp_ns = 100, .mutations = &first });
    defer ingest_first.deinit(alloc);
    var build_first = try catalog.buildTable("docs");
    defer build_first.deinit(alloc);

    const second = [_]api_types.DocumentMutation{
        .{ .kind = .upsert, .doc_id = "doc-a", .body = "{\"text\":\"charlie delta\"}" },
    };
    var ingest_second = try api.ingestBatch(.{ .namespace = "docs", .timestamp_ns = 200, .mutations = &second });
    defer ingest_second.deinit(alloc);

    var metrics = try handler.handle(.{
        .method = .get,
        .path = "/metrics",
    });
    defer metrics.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), metrics.status);
    var parsed_metrics = try parseJsonTestBody(api_types.MetricsResult, alloc, metrics.body);
    defer parsed_metrics.deinit();
    try std.testing.expectEqual(@as(usize, 1), parsed_metrics.value.namespaces_with_enrichment_deferred_for_publish_threshold);
    try std.testing.expectEqual(@as(usize, 0), parsed_metrics.value.namespaces_with_enrichment_ready_for_publish);
    try std.testing.expectEqual(@as(usize, 1), parsed_metrics.value.namespaces_with_wal_enrichment_publish_pending);
    try std.testing.expectEqual(@as(usize, 1), parsed_metrics.value.namespaces_with_chunk_preview_materialization_pending);
    try std.testing.expectEqual(@as(usize, 0), parsed_metrics.value.namespaces_with_dense_vector_materialization_pending);
    try std.testing.expectEqual(@as(usize, 1), parsed_metrics.value.namespaces.len);
    try std.testing.expectEqual(@as(?catalog_types.EnrichmentStageSource, .pending_wal), parsed_metrics.value.namespaces[0].enrichment_stage_source);
    try std.testing.expectEqual(@as(?catalog_types.EnrichmentStageState, .deferred_for_publish_threshold), parsed_metrics.value.namespaces[0].enrichment_stage_state);
    try std.testing.expectEqual(@as(?catalog_types.NextPublishReason, .wal_enrichment), parsed_metrics.value.namespaces[0].next_publish_reason);
    try std.testing.expectEqual(@as(bool, false), parsed_metrics.value.namespaces[0].compaction_recommended);
    try std.testing.expectEqual(@as(bool, false), parsed_metrics.value.namespaces[0].mutation_tail_compaction_recommended);
    try std.testing.expectEqual(@as(bool, false), parsed_metrics.value.namespaces[0].vector_compaction_recommended);
    try std.testing.expectEqual(@as(?catalog_types.DocumentPublishMode, .append_mutation_tail), parsed_metrics.value.namespaces[0].head_document_publish_mode);
    try std.testing.expectEqual(@as(?catalog_types.DocumentPublishMode, .append_mutation_tail), parsed_metrics.value.namespaces[0].next_document_publish_mode);
    try std.testing.expectEqual(@as(bool, true), parsed_metrics.value.namespaces[0].pending_materialization_families.chunk_preview);
    try std.testing.expectEqual(catalog_types.DerivedOutputResolution.pending_materialization, parsed_metrics.value.namespaces[0].derived_output_resolutions.chunk_preview);
}

test "http handler index status exposes chunk preview blocker for chunk-backed full text" {
    const alloc = std.testing.allocator;

    var artifact_root_buf: [256]u8 = undefined;
    var manifest_root_buf: [256]u8 = undefined;
    var wal_root_buf: [256]u8 = undefined;
    var catalog_root_buf: [256]u8 = undefined;
    const artifact_root = tmpPath(&artifact_root_buf, "artifacts-http-index-blocker");
    const manifest_root = tmpPath(&manifest_root_buf, "manifests-http-index-blocker");
    const wal_root = tmpPath(&wal_root_buf, "wal-http-index-blocker");
    const catalog_root = tmpPath(&catalog_root_buf, "catalog-http-index-blocker");
    defer cleanupTmp(artifact_root);
    defer cleanupTmp(manifest_root);
    defer cleanupTmp(wal_root);
    defer cleanupTmp(catalog_root);

    var fs_artifacts = try @import("../artifacts/mod.zig").FsStore.init(alloc, std.mem.span(artifact_root));
    var artifact_store = fs_artifacts.artifactStore();
    defer artifact_store.deinit();

    var fs_manifests = try @import("../manifest/mod.zig").FsStore.init(alloc, std.mem.span(manifest_root));
    var manifest_store = fs_manifests.manifestStore();
    defer manifest_store.deinit();

    var fs_progress = try @import("../catalog/fs_progress_store.zig").FsProgressStore.init(alloc, std.mem.span(manifest_root));
    var progress_store = fs_progress.progressStore();
    defer progress_store.deinit();

    var fs_wal = try @import("../wal/mod.zig").FsStore.init(alloc, std.mem.span(wal_root));
    var wal_store = fs_wal.walStore();
    defer wal_store.deinit();

    var fs_catalog = try @import("../catalog/fs_store.zig").FsStore.init(alloc, std.mem.span(catalog_root));
    var catalog_store = fs_catalog.catalogStore();
    defer catalog_store.deinit();

    var builder = build_mod.Builder.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store);
    var api = api_service.Service.init(alloc, &wal_store, &builder);
    var catalog = catalog_mod.CatalogService.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store, &builder, &catalog_store);
    defer catalog.deinit();
    var query = query_mod.QueryRuntime.init(alloc, &artifact_store, &manifest_store, &progress_store);
    defer query.deinit();
    var runtime_status = api_types.RuntimeStatusResult{
        .role = .combined,
        .tick_interval_ms = 1,
        .validated = true,
        .targets = try alloc.alloc(api_types.RuntimeStorageTarget, 0),
    };
    defer runtime_status.deinit(alloc);
    var handler = HttpHandler.init(alloc, &api, &catalog, &manifest_store, &progress_store, &query, &runtime_status);

    try std.testing.expect(try catalog.ensureTableWithDefinition(
        "docs",
        100,
        .{
            .chunk_preview_enabled = true,
            .chunk_preview_publish_min_pending_records = 32,
        },
        "{\"version\":0}",
        "",
        "{\"full_text_index_v0\":{\"type\":\"full_text\"},\"semantic_chunked_idx\":{\"field\":\"body\",\"dimension\":3,\"chunker\":{\"provider\":\"antfly\",\"store_chunks\":false,\"full_text_index\":{},\"text\":{\"target_tokens\":4,\"overlap_tokens\":0}}}}",
    ));

    const first = [_]api_types.DocumentMutation{
        .{ .kind = .upsert, .doc_id = "doc-a", .body = "{\"body\":\"alpha bravo\",\"chunk_preview\":[\"alpha bravo\"],\"_enrichment\":{\"chunk_preview\":true,\"chunk_preview_version\":1}}" },
    };
    var ingest_first = try api.ingestBatch(.{ .namespace = "docs", .timestamp_ns = 100, .mutations = &first });
    defer ingest_first.deinit(alloc);
    var build_first = try catalog.buildTable("docs");
    defer build_first.deinit(alloc);

    const second = [_]api_types.DocumentMutation{
        .{ .kind = .upsert, .doc_id = "doc-b", .body = "{\"body\":\"charlie delta echo foxtrot golf\"}" },
    };
    var ingest_second = try api.ingestBatch(.{ .namespace = "docs", .timestamp_ns = 200, .mutations = &second });
    defer ingest_second.deinit(alloc);

    var full_text_index = try handler.handle(.{
        .method = .get,
        .path = "/tables/docs/indexes/full_text_index_v0",
    });
    defer full_text_index.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), full_text_index.status);
    var parsed_full_text_index = try parseServerlessIndexStatusTestResponse(alloc, full_text_index.body, "full_text_index_v0");
    defer parsed_full_text_index.deinit();
    try std.testing.expectEqual(@as(?bool, true), parsed_full_text_index.value.status.materialization_blocked);
    try std.testing.expectEqualStrings("chunk_preview", parsed_full_text_index.value.status.materialization_blocker.?);
    try std.testing.expectEqual(@as(?bool, true), parsed_full_text_index.value.status.chunked_full_text);
}

test "http handler index status exposes chunk embeddings blocker for chunked dense index" {
    const alloc = std.testing.allocator;

    var artifact_root_buf: [256]u8 = undefined;
    var manifest_root_buf: [256]u8 = undefined;
    var wal_root_buf: [256]u8 = undefined;
    var catalog_root_buf: [256]u8 = undefined;
    const artifact_root = tmpPath(&artifact_root_buf, "artifacts-http-index-chunk-embeddings");
    const manifest_root = tmpPath(&manifest_root_buf, "manifests-http-index-chunk-embeddings");
    const wal_root = tmpPath(&wal_root_buf, "wal-http-index-chunk-embeddings");
    const catalog_root = tmpPath(&catalog_root_buf, "catalog-http-index-chunk-embeddings");
    defer cleanupTmp(artifact_root);
    defer cleanupTmp(manifest_root);
    defer cleanupTmp(wal_root);
    defer cleanupTmp(catalog_root);

    var fs_artifacts = try @import("../artifacts/mod.zig").FsStore.init(alloc, std.mem.span(artifact_root));
    var artifact_store = fs_artifacts.artifactStore();
    defer artifact_store.deinit();

    var fs_manifests = try @import("../manifest/mod.zig").FsStore.init(alloc, std.mem.span(manifest_root));
    var manifest_store = fs_manifests.manifestStore();
    defer manifest_store.deinit();

    var fs_progress = try @import("../catalog/fs_progress_store.zig").FsProgressStore.init(alloc, std.mem.span(manifest_root));
    var progress_store = fs_progress.progressStore();
    defer progress_store.deinit();

    var fs_wal = try @import("../wal/mod.zig").FsStore.init(alloc, std.mem.span(wal_root));
    var wal_store = fs_wal.walStore();
    defer wal_store.deinit();

    var fs_catalog = try @import("../catalog/fs_store.zig").FsStore.init(alloc, std.mem.span(catalog_root));
    var catalog_store = fs_catalog.catalogStore();
    defer catalog_store.deinit();

    var builder = build_mod.Builder.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store);
    var api = api_service.Service.init(alloc, &wal_store, &builder);
    var catalog = catalog_mod.CatalogService.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store, &builder, &catalog_store);
    defer catalog.deinit();
    var query = query_mod.QueryRuntime.init(alloc, &artifact_store, &manifest_store, &progress_store);
    defer query.deinit();
    var runtime_status = api_types.RuntimeStatusResult{
        .role = .combined,
        .tick_interval_ms = 1,
        .validated = true,
        .targets = try alloc.alloc(api_types.RuntimeStorageTarget, 0),
    };
    defer runtime_status.deinit(alloc);
    var handler = HttpHandler.init(alloc, &api, &catalog, &manifest_store, &progress_store, &query, &runtime_status);

    try std.testing.expect(try catalog.ensureTableWithDefinition(
        "docs",
        100,
        .{
            .chunk_embeddings_enabled = true,
            .chunk_embeddings_publish_min_pending_records = 32,
        },
        "{\"version\":0}",
        "",
        "{\"semantic_chunked_idx\":{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":3,\"chunker\":{\"provider\":\"antfly\",\"store_chunks\":false,\"text\":{\"target_tokens\":4,\"overlap_tokens\":0}}}}",
    ));

    const first = [_]api_types.DocumentMutation{
        .{ .kind = .upsert, .doc_id = "doc-a", .body = "{\"body\":\"alpha bravo\",\"chunk_preview\":[\"alpha bravo\"],\"chunk_embeddings\":[{\"chunk\":\"alpha bravo\",\"embedding\":[1,0,0]}],\"_enrichment\":{\"chunk_preview\":true,\"chunk_preview_version\":1,\"chunk_embeddings\":true,\"chunk_embeddings_version\":1}}" },
    };
    var ingest_first = try api.ingestBatch(.{ .namespace = "docs", .timestamp_ns = 100, .mutations = &first });
    defer ingest_first.deinit(alloc);
    var build_first = try catalog.buildTable("docs");
    defer build_first.deinit(alloc);

    const second = [_]api_types.DocumentMutation{
        .{ .kind = .upsert, .doc_id = "doc-b", .body = "{\"body\":\"charlie delta echo foxtrot golf\",\"chunk_preview\":[\"charlie delta\",\"echo foxtrot golf\"],\"_enrichment\":{\"chunk_preview\":true,\"chunk_preview_version\":1}}" },
    };
    var ingest_second = try api.ingestBatch(.{ .namespace = "docs", .timestamp_ns = 200, .mutations = &second });
    defer ingest_second.deinit(alloc);

    var semantic_index = try handler.handle(.{
        .method = .get,
        .path = "/tables/docs/indexes/semantic_chunked_idx",
    });
    defer semantic_index.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), semantic_index.status);
    var parsed_semantic_index = try parseServerlessIndexStatusTestResponse(alloc, semantic_index.body, "semantic_chunked_idx");
    defer parsed_semantic_index.deinit();
    try std.testing.expectEqual(@as(?bool, true), parsed_semantic_index.value.status.materialization_blocked);
    try std.testing.expectEqualStrings("chunk_embeddings", parsed_semantic_index.value.status.materialization_blocker.?);
}

test "http handler index status exposes lexical sparse blocker for sparse index" {
    const alloc = std.testing.allocator;

    var artifact_root_buf: [256]u8 = undefined;
    var manifest_root_buf: [256]u8 = undefined;
    var wal_root_buf: [256]u8 = undefined;
    var catalog_root_buf: [256]u8 = undefined;
    const artifact_root = tmpPath(&artifact_root_buf, "artifacts-http-index-lexical-sparse");
    const manifest_root = tmpPath(&manifest_root_buf, "manifests-http-index-lexical-sparse");
    const wal_root = tmpPath(&wal_root_buf, "wal-http-index-lexical-sparse");
    const catalog_root = tmpPath(&catalog_root_buf, "catalog-http-index-lexical-sparse");
    defer cleanupTmp(artifact_root);
    defer cleanupTmp(manifest_root);
    defer cleanupTmp(wal_root);
    defer cleanupTmp(catalog_root);

    var fs_artifacts = try @import("../artifacts/mod.zig").FsStore.init(alloc, std.mem.span(artifact_root));
    var artifact_store = fs_artifacts.artifactStore();
    defer artifact_store.deinit();

    var fs_manifests = try @import("../manifest/mod.zig").FsStore.init(alloc, std.mem.span(manifest_root));
    var manifest_store = fs_manifests.manifestStore();
    defer manifest_store.deinit();

    var fs_progress = try @import("../catalog/fs_progress_store.zig").FsProgressStore.init(alloc, std.mem.span(manifest_root));
    var progress_store = fs_progress.progressStore();
    defer progress_store.deinit();

    var fs_wal = try @import("../wal/mod.zig").FsStore.init(alloc, std.mem.span(wal_root));
    var wal_store = fs_wal.walStore();
    defer wal_store.deinit();

    var fs_catalog = try @import("../catalog/fs_store.zig").FsStore.init(alloc, std.mem.span(catalog_root));
    var catalog_store = fs_catalog.catalogStore();
    defer catalog_store.deinit();

    var builder = build_mod.Builder.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store);
    var api = api_service.Service.init(alloc, &wal_store, &builder);
    var catalog = catalog_mod.CatalogService.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store, &builder, &catalog_store);
    defer catalog.deinit();
    var query = query_mod.QueryRuntime.init(alloc, &artifact_store, &manifest_store, &progress_store);
    defer query.deinit();
    var runtime_status = api_types.RuntimeStatusResult{
        .role = .combined,
        .tick_interval_ms = 1,
        .validated = true,
        .targets = try alloc.alloc(api_types.RuntimeStorageTarget, 0),
    };
    defer runtime_status.deinit(alloc);
    var handler = HttpHandler.init(alloc, &api, &catalog, &manifest_store, &progress_store, &query, &runtime_status);

    try std.testing.expect(try catalog.ensureTableWithDefinition(
        "docs",
        100,
        .{
            .enrichment_enabled = true,
            .enrichment_publish_min_pending_records = 32,
        },
        "{\"version\":0}",
        "",
        "{\"sparse_idx\":{\"type\":\"embeddings\",\"sparse\":true}}",
    ));

    const first = [_]api_types.DocumentMutation{
        .{ .kind = .upsert, .doc_id = "doc-a", .body = "{\"text\":\"alpha bravo\",\"sparse_embedding\":{\"alpha\":0.5,\"bravo\":0.5},\"_enrichment\":{\"lexical_sparse\":true,\"lexical_sparse_version\":1}}" },
    };
    var ingest_first = try api.ingestBatch(.{ .namespace = "docs", .timestamp_ns = 100, .mutations = &first });
    defer ingest_first.deinit(alloc);
    var build_first = try catalog.buildTable("docs");
    defer build_first.deinit(alloc);

    const second = [_]api_types.DocumentMutation{
        .{ .kind = .upsert, .doc_id = "doc-b", .body = "{\"text\":\"charlie delta echo foxtrot golf\"}" },
    };
    var ingest_second = try api.ingestBatch(.{ .namespace = "docs", .timestamp_ns = 200, .mutations = &second });
    defer ingest_second.deinit(alloc);

    var sparse_index = try handler.handle(.{
        .method = .get,
        .path = "/tables/docs/indexes/sparse_idx",
    });
    defer sparse_index.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), sparse_index.status);
    var parsed_sparse_index = try parseServerlessIndexStatusTestResponse(alloc, sparse_index.body, "sparse_idx");
    defer parsed_sparse_index.deinit();
    try std.testing.expectEqual(@as(?bool, true), parsed_sparse_index.value.status.materialization_blocked);
    try std.testing.expectEqualStrings("lexical_sparse", parsed_sparse_index.value.status.materialization_blocker.?);
}

test "serverless http handler index status exposes graph publication actions" {
    const alloc = std.testing.allocator;

    var artifact_root_buf: [256]u8 = undefined;
    var manifest_root_buf: [256]u8 = undefined;
    var wal_root_buf: [256]u8 = undefined;
    var catalog_root_buf: [256]u8 = undefined;
    const artifact_root = tmpPath(&artifact_root_buf, "artifacts-http-index-graph-actions");
    const manifest_root = tmpPath(&manifest_root_buf, "manifests-http-index-graph-actions");
    const wal_root = tmpPath(&wal_root_buf, "wal-http-index-graph-actions");
    const catalog_root = tmpPath(&catalog_root_buf, "catalog-http-index-graph-actions");
    defer cleanupTmp(artifact_root);
    defer cleanupTmp(manifest_root);
    defer cleanupTmp(wal_root);
    defer cleanupTmp(catalog_root);

    var fs_artifacts = try @import("../artifacts/mod.zig").FsStore.init(alloc, std.mem.span(artifact_root));
    var artifact_store = fs_artifacts.artifactStore();
    defer artifact_store.deinit();

    var fs_manifests = try @import("../manifest/mod.zig").FsStore.init(alloc, std.mem.span(manifest_root));
    var manifest_store = fs_manifests.manifestStore();
    defer manifest_store.deinit();

    var fs_progress = try @import("../catalog/fs_progress_store.zig").FsProgressStore.init(alloc, std.mem.span(manifest_root));
    var progress_store = fs_progress.progressStore();
    defer progress_store.deinit();

    var fs_wal = try @import("../wal/mod.zig").FsStore.init(alloc, std.mem.span(wal_root));
    var wal_store = fs_wal.walStore();
    defer wal_store.deinit();

    var fs_catalog = try @import("../catalog/fs_store.zig").FsStore.init(alloc, std.mem.span(catalog_root));
    var catalog_store = fs_catalog.catalogStore();
    defer catalog_store.deinit();

    var builder = build_mod.Builder.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store);
    var api = api_service.Service.init(alloc, &wal_store, &builder);
    var catalog = catalog_mod.CatalogService.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store, &builder, &catalog_store);
    defer catalog.deinit();
    var query = query_mod.QueryRuntime.init(alloc, &artifact_store, &manifest_store, &progress_store);
    defer query.deinit();
    var runtime_status = api_types.RuntimeStatusResult{
        .role = .combined,
        .tick_interval_ms = 1,
        .validated = true,
        .targets = try alloc.alloc(api_types.RuntimeStorageTarget, 0),
    };
    defer runtime_status.deinit(alloc);
    var handler = HttpHandler.init(alloc, &api, &catalog, &manifest_store, &progress_store, &query, &runtime_status);

    try std.testing.expect(try catalog.ensureTableWithDefinition(
        "docs",
        100,
        .{},
        "{\"default_type\":\"doc\"}",
        "",
        "{\"semantic_idx\":{\"type\":\"embeddings\",\"dimension\":3}}",
    ));

    const mutations = [_]api_types.DocumentMutation{
        .{ .kind = .upsert, .doc_id = "doc-a", .body = "{\"text\":\"alpha\",\"embedding\":[1,0,0],\"graph_edges\":[{\"type\":\"related\",\"to\":\"doc-b\"}]}" },
    };
    var ingest = try api.ingestBatch(.{ .namespace = "docs", .timestamp_ns = 123, .mutations = &mutations });
    defer ingest.deinit(alloc);

    var first_build = try catalog.buildTable("docs");
    defer first_build.deinit(alloc);
    try std.testing.expect(first_build.published);

    try std.testing.expect(try catalog.setTableDefinition(
        "docs",
        "{\"default_type\":\"doc\"}",
        "",
        "{\"semantic_idx\":{\"type\":\"embeddings\",\"dimension\":3},\"graph_idx\":{\"type\":\"graph\"}}",
    ));

    var planned = try handler.handle(.{
        .method = .get,
        .path = "/tables/docs/indexes/graph_idx",
    });
    defer planned.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), planned.status);
    var parsed_planned = try parseServerlessIndexStatusTestResponse(alloc, planned.body, "graph_idx");
    defer parsed_planned.deinit();
    // The new name binds the already published default graph root; declaring
    // an alias requires publication, but no adjacency reconstruction.
    try std.testing.expectEqualStrings("reuse", parsed_planned.value.status.planned_publication_action.?);
    try std.testing.expectEqualStrings("pending", parsed_planned.value.status.readiness_state);
    try std.testing.expect(parsed_planned.value.status.pending_reasons.len > 0);
    // Graph indexes do not yet persist a private incarnation. Omitting the
    // optional token is safer than deriving one from redacted response JSON.
    try std.testing.expectEqual(@as(?[]const u8, null), parsed_planned.value.status.incarnation);
    try std.testing.expect(std.mem.indexOf(u8, planned.body, "target_revision") == null);
    try std.testing.expect(std.mem.indexOf(u8, planned.body, "published_revision") == null);

    var rebuild = try catalog.buildTable("docs");
    defer rebuild.deinit(alloc);
    try std.testing.expect(rebuild.published);

    var head = try handler.handle(.{
        .method = .get,
        .path = "/tables/docs/indexes/graph_idx",
    });
    defer head.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), head.status);
    var parsed_head = try parseServerlessIndexStatusTestResponse(alloc, head.body, "graph_idx");
    defer parsed_head.deinit();
    try std.testing.expectEqualStrings("reuse", parsed_head.value.status.head_publication_action.?);
    try std.testing.expectEqualStrings("ready", parsed_head.value.status.readiness_state);
    try std.testing.expectEqual(@as(usize, 0), parsed_head.value.status.pending_reasons.len);
    try std.testing.expectEqual(@as(?[]const u8, null), parsed_head.value.status.incarnation);
    try std.testing.expect(std.mem.indexOf(u8, head.body, "target_revision") == null);
    try std.testing.expect(std.mem.indexOf(u8, head.body, "published_revision") == null);
}

test "serverless http handler index status predicts graph reuse and rebuild before publish" {
    const alloc = std.testing.allocator;

    var artifact_root_buf: [256]u8 = undefined;
    var manifest_root_buf: [256]u8 = undefined;
    var wal_root_buf: [256]u8 = undefined;
    var catalog_root_buf: [256]u8 = undefined;
    const artifact_root = tmpPath(&artifact_root_buf, "artifacts-http-index-graph-predict");
    const manifest_root = tmpPath(&manifest_root_buf, "manifests-http-index-graph-predict");
    const wal_root = tmpPath(&wal_root_buf, "wal-http-index-graph-predict");
    const catalog_root = tmpPath(&catalog_root_buf, "catalog-http-index-graph-predict");
    defer cleanupTmp(artifact_root);
    defer cleanupTmp(manifest_root);
    defer cleanupTmp(wal_root);
    defer cleanupTmp(catalog_root);

    var fs_artifacts = try @import("../artifacts/mod.zig").FsStore.init(alloc, std.mem.span(artifact_root));
    var artifact_store = fs_artifacts.artifactStore();
    defer artifact_store.deinit();

    var fs_manifests = try @import("../manifest/mod.zig").FsStore.init(alloc, std.mem.span(manifest_root));
    var manifest_store = fs_manifests.manifestStore();
    defer manifest_store.deinit();

    var fs_progress = try @import("../catalog/fs_progress_store.zig").FsProgressStore.init(alloc, std.mem.span(manifest_root));
    var progress_store = fs_progress.progressStore();
    defer progress_store.deinit();

    var fs_wal = try @import("../wal/mod.zig").FsStore.init(alloc, std.mem.span(wal_root));
    var wal_store = fs_wal.walStore();
    defer wal_store.deinit();

    var fs_catalog = try @import("../catalog/fs_store.zig").FsStore.init(alloc, std.mem.span(catalog_root));
    var catalog_store = fs_catalog.catalogStore();
    defer catalog_store.deinit();

    var builder = build_mod.Builder.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store);
    var api = api_service.Service.init(alloc, &wal_store, &builder);
    var catalog = catalog_mod.CatalogService.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store, &builder, &catalog_store);
    defer catalog.deinit();
    var query = query_mod.QueryRuntime.init(alloc, &artifact_store, &manifest_store, &progress_store);
    defer query.deinit();
    var runtime_status = api_types.RuntimeStatusResult{
        .role = .combined,
        .tick_interval_ms = 1,
        .validated = true,
        .targets = try alloc.alloc(api_types.RuntimeStorageTarget, 0),
    };
    defer runtime_status.deinit(alloc);
    var handler = HttpHandler.init(alloc, &api, &catalog, &manifest_store, &progress_store, &query, &runtime_status);

    try std.testing.expect(try catalog.ensureTableWithDefinition(
        "docs",
        100,
        .{},
        "{\"default_type\":\"doc\"}",
        "",
        "{\"graph_idx\":{\"type\":\"graph\"}}",
    ));

    const first = [_]api_types.DocumentMutation{
        .{ .kind = .upsert, .doc_id = "doc-a", .body = "{\"text\":\"alpha\",\"graph_edges\":[{\"edge_type\":\"related\",\"target\":\"doc-b\"}]}" },
    };
    var ingest_first = try api.ingestBatch(.{ .namespace = "docs", .timestamp_ns = 100, .mutations = &first });
    defer ingest_first.deinit(alloc);
    var build_first = try catalog.buildTable("docs");
    defer build_first.deinit(alloc);

    const text_only = [_]api_types.DocumentMutation{
        .{ .kind = .upsert, .doc_id = "doc-a", .body = "{\"text\":\"bravo\",\"graph_edges\":[{\"edge_type\":\"related\",\"target\":\"doc-b\"}]}" },
    };
    var ingest_text = try api.ingestBatch(.{ .namespace = "docs", .timestamp_ns = 200, .mutations = &text_only });
    defer ingest_text.deinit(alloc);

    var graph_reuse = try handler.handle(.{
        .method = .get,
        .path = "/tables/docs/indexes/graph_idx",
    });
    defer graph_reuse.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), graph_reuse.status);
    var parsed_graph_reuse = try parseServerlessIndexStatusTestResponse(alloc, graph_reuse.body, "graph_idx");
    defer parsed_graph_reuse.deinit();
    try std.testing.expectEqualStrings("reuse", parsed_graph_reuse.value.status.planned_publication_action.?);

    var build_second = try catalog.buildTable("docs");
    defer build_second.deinit(alloc);
    try std.testing.expect(build_second.published);

    const graph_change = [_]api_types.DocumentMutation{
        .{ .kind = .upsert, .doc_id = "doc-a", .body = "{\"text\":\"bravo\",\"graph_edges\":[{\"edge_type\":\"related\",\"target\":\"doc-c\"}]}" },
    };
    var ingest_graph = try api.ingestBatch(.{ .namespace = "docs", .timestamp_ns = 300, .mutations = &graph_change });
    defer ingest_graph.deinit(alloc);

    var graph_rebuild = try handler.handle(.{
        .method = .get,
        .path = "/tables/docs/indexes/graph_idx",
    });
    defer graph_rebuild.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), graph_rebuild.status);
    var parsed_graph_rebuild = try parseServerlessIndexStatusTestResponse(alloc, graph_rebuild.body, "graph_idx");
    defer parsed_graph_rebuild.deinit();
    try std.testing.expectEqualStrings("rebuild", parsed_graph_rebuild.value.status.planned_publication_action.?);
}

test "serverless http handler create index expands schema-derived algebraic config" {
    const alloc = std.testing.allocator;

    var artifact_root_buf: [256]u8 = undefined;
    var manifest_root_buf: [256]u8 = undefined;
    var wal_root_buf: [256]u8 = undefined;
    var catalog_root_buf: [256]u8 = undefined;
    const artifact_root = tmpPath(&artifact_root_buf, "artifacts-http-algebraic-create-index");
    const manifest_root = tmpPath(&manifest_root_buf, "manifests-http-algebraic-create-index");
    const wal_root = tmpPath(&wal_root_buf, "wal-http-algebraic-create-index");
    const catalog_root = tmpPath(&catalog_root_buf, "catalog-http-algebraic-create-index");
    defer cleanupTmp(artifact_root);
    defer cleanupTmp(manifest_root);
    defer cleanupTmp(wal_root);
    defer cleanupTmp(catalog_root);

    var fs_artifacts = try @import("../artifacts/mod.zig").FsStore.init(alloc, std.mem.span(artifact_root));
    var artifact_store = fs_artifacts.artifactStore();
    defer artifact_store.deinit();

    var fs_manifests = try manifest_mod.FsStore.init(alloc, std.mem.span(manifest_root));
    var manifest_store = fs_manifests.manifestStore();
    defer manifest_store.deinit();

    var fs_progress = try @import("../catalog/fs_progress_store.zig").FsProgressStore.init(alloc, std.mem.span(manifest_root));
    var progress_store = fs_progress.progressStore();
    defer progress_store.deinit();

    var fs_wal = try @import("../wal/mod.zig").FsStore.init(alloc, std.mem.span(wal_root));
    var wal_store = fs_wal.walStore();
    defer wal_store.deinit();

    var fs_catalog = try @import("../catalog/fs_store.zig").FsStore.init(alloc, std.mem.span(catalog_root));
    var catalog_store = fs_catalog.catalogStore();
    defer catalog_store.deinit();

    var builder = build_mod.Builder.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store);
    var api = api_service.Service.init(alloc, &wal_store, &builder);
    var catalog = catalog_mod.CatalogService.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store, &builder, &catalog_store);
    defer catalog.deinit();
    var query = query_mod.QueryRuntime.init(alloc, &artifact_store, &manifest_store, &progress_store);
    defer query.deinit();
    var runtime_status = api_types.RuntimeStatusResult{
        .role = .combined,
        .tick_interval_ms = 1,
        .validated = true,
        .targets = try alloc.alloc(api_types.RuntimeStorageTarget, 0),
    };
    defer runtime_status.deinit(alloc);
    var handler = HttpHandler.init(alloc, &api, &catalog, &manifest_store, &progress_store, &query, &runtime_status);

    try std.testing.expect(try catalog.ensureTableWithDefinition(
        "docs",
        100,
        .{},
        "{\"version\":1,\"default_type\":\"doc\",\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"customer\":{\"type\":\"keyword\"},\"amount\":{\"type\":\"number\"},\"created_at\":{\"type\":\"datetime\"}}}}}}",
        "",
        "{\"full_text_index_v0\":{\"type\":\"full_text\"}}",
    ));

    const initial_docs = [_]api_types.DocumentMutation{
        .{ .kind = .upsert, .doc_id = "order-1", .body = "{\"customer\":\"acme\",\"amount\":42,\"created_at\":\"2026-01-01T00:00:00Z\"}" },
    };
    var ingest = try api.ingestBatch(.{ .namespace = "docs", .timestamp_ns = 150, .mutations = &initial_docs });
    defer ingest.deinit(alloc);

    var initial_build = try catalog.buildTable("docs");
    defer initial_build.deinit(alloc);
    try std.testing.expect(initial_build.published);

    var create = try handler.handle(.{
        .method = .post,
        .path = "/tables/docs/indexes/sales_rollup",
        .body =
        \\{"name":"sales_rollup","type":"algebraic","derive_from_schema":true}
        ,
    });
    defer create.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 201), create.status);

    var table = (try catalog.getTableAlloc(alloc, "docs")).?;
    defer table.deinit(alloc);
    try std.testing.expect(std.mem.indexOf(u8, table.indexes_json, "\"derive_from_schema\"") == null);
    try std.testing.expect(std.mem.indexOf(u8, table.indexes_json, "\"sales_rollup\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, table.indexes_json, "\"type\":\"algebraic\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, table.indexes_json, "\"group_fields\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, table.indexes_json, "\"measure_fields\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, table.indexes_json, "\"time_fields\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, table.indexes_json, "\"materializations\":[]") != null);
    try std.testing.expect(std.mem.indexOf(u8, table.indexes_json, "\"sum_by_customer\"") == null);

    var detail = try handler.handle(.{
        .method = .get,
        .path = "/tables/docs/indexes/sales_rollup",
    });
    defer detail.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), detail.status);
    try std.testing.expect(std.mem.indexOf(u8, detail.body, "\"derive_from_schema\"") == null);
    var parsed_detail = try parseServerlessIndexStatusTestResponse(alloc, detail.body, "sales_rollup");
    defer parsed_detail.deinit();
    try std.testing.expectEqualStrings("rebuild", parsed_detail.value.status.planned_publication_action.?);
    try std.testing.expectEqualStrings("pending", parsed_detail.value.status.readiness_state);
    const planned_incarnation = parsed_detail.value.status.incarnation.?;
    try std.testing.expect(std.mem.startsWith(u8, planned_incarnation, "g-"));
    try std.testing.expect(std.mem.indexOf(u8, detail.body, "target_revision") == null);
    try std.testing.expect(std.mem.indexOf(u8, detail.body, "published_revision") == null);

    var algebraic_build = try catalog.buildTable("docs");
    defer algebraic_build.deinit(alloc);
    try std.testing.expect(algebraic_build.published);

    var published_detail = try handler.handle(.{
        .method = .get,
        .path = "/tables/docs/indexes/sales_rollup",
    });
    defer published_detail.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), published_detail.status);
    var parsed_published = try parseServerlessIndexStatusTestResponse(alloc, published_detail.body, "sales_rollup");
    defer parsed_published.deinit();
    try std.testing.expectEqualStrings("ready", parsed_published.value.status.readiness_state);
    try std.testing.expectEqualStrings(planned_incarnation, parsed_published.value.status.incarnation.?);
    try std.testing.expect(std.mem.indexOf(u8, published_detail.body, "target_revision") == null);
    try std.testing.expect(std.mem.indexOf(u8, published_detail.body, "published_revision") == null);
}

test "serverless create index normalization resolves and persists one probed embedding dimension" {
    const FakeProvider = struct {
        calls: usize = 0,
        failure: ?anyerror = null,

        fn provider(self: *@This()) managed_embedder.AntflyProvider {
            return .{
                .ptr = self,
                .embed_dense_texts = embedDense,
                .embed_sparse_texts = embedSparse,
            };
        }

        fn embedDense(ptr: *anyopaque, alloc: Allocator, _: []const u8, texts: []const []const u8) ![][]f32 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            if (self.failure) |failure| return failure;
            const vectors = try alloc.alloc([]f32, texts.len);
            errdefer alloc.free(vectors);
            var initialized: usize = 0;
            errdefer for (vectors[0..initialized]) |vector| alloc.free(vector);
            for (vectors) |*vector| {
                vector.* = try alloc.dupe(f32, &.{ 0.25, 0.5, 0.75 });
                initialized += 1;
            }
            return vectors;
        }

        fn embedSparse(_: *anyopaque, alloc: Allocator, _: []const u8, _: []const []const u8) ![]db_embedder.SparseEmbedding {
            return try alloc.alloc(db_embedder.SparseEmbedding, 0);
        }
    };

    const alloc = std.testing.allocator;
    var provider = FakeProvider{};
    const options = managed_embedder.InitOptions{ .antfly_provider = provider.provider() };
    const normalized = try normalizeServerlessCreateIndexConfig(alloc, "semantic_idx",
        \\{"type":"embeddings","field":"body","embedder":{"provider":"antfly","model":"antflydb/clipclap"}}
    , options);
    defer alloc.free(normalized);

    try std.testing.expectEqual(@as(usize, 1), provider.calls);
    try table_writes.validateIndexConfigWithOptions(alloc, "semantic_idx", normalized, options);
    try std.testing.expectEqual(@as(usize, 1), provider.calls);

    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, normalized, .{});
    defer parsed.deinit();
    const dimension = parsed.value.object.get("dimension") orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(i64, 3), dimension.integer);

    const indexes_json = try indexes_api.addIndexToTableIndexesJson(
        alloc,
        tables_api.default_indexes_json,
        "semantic_idx",
        normalized,
    );
    defer alloc.free(indexes_json);
    var parsed_indexes = try std.json.parseFromSlice(std.json.Value, alloc, indexes_json, .{});
    defer parsed_indexes.deinit();
    const stored = parsed_indexes.value.object.get("semantic_idx") orelse return error.TestUnexpectedResult;
    const stored_dimension = stored.object.get("dimension") orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(i64, 3), stored_dimension.integer);

    const response = try indexes_api.encodeCreatedIndexConfig(alloc, "semantic_idx", normalized);
    defer alloc.free(response);
    try ant_json.testing.expectEqualJsonText(
        alloc,
        "{\"name\":\"semantic_idx\",\"type\":\"embeddings\",\"publication_policy\":\"progressive\",\"field\":\"body\",\"embedder\":{\"provider\":\"antfly\",\"model\":\"antflydb/clipclap\"},\"dimension\":3}",
        response,
    );
    for ([_]anyerror{ error.ResourceLimitExceeded, error.MemoryBudgetExceeded }) |failure| {
        provider.failure = failure;
        try std.testing.expectError(failure, normalizeServerlessCreateIndexConfig(alloc, "semantic_idx",
            \\{"type":"embeddings","field":"body","embedder":{"provider":"antfly","model":"antflydb/clipclap"}}
        , options));
    }
}

test "serverless index catalog validation admits named enrichment declarations" {
    const alloc = std.testing.allocator;
    try validateServerlessIndexCatalog(alloc,
        \\{"body":{"type":"full_text"},"enrichments":[{"name":"notes","kind":"asset","content_type":"text/plain"},{"name":"summary_v1","kind":"asset","field":"body","producer":{"type":"generator","config":{"provider":"antfly","model":"g"}}}]}
    );
    try std.testing.expectError(error.InvalidServerlessEnrichment, validateServerlessIndexCatalog(alloc,
        \\{"enrichments":[{"name":"","kind":"asset"}]}
    ));
    try std.testing.expectError(error.UnsupportedServerlessEnrichment, validateServerlessIndexCatalog(alloc,
        \\{"enrichments":[{"name":"x","kind":"asset","field":"body","neighbor_context":{"graph_index":"g"},"producer":{"type":"generator","config":{"provider":"antfly","model":"g"}}}]}
    ));
    try @import("../catalog/storage_capabilities.zig").requireDefinition(alloc, "", "{}", "{\"enrichments\":[{\"name\":\"notes\",\"kind\":\"asset\"}]}");
    // An embeddings index consumes a declared embedding of its own name.
    try validateServerlessIndexCatalog(alloc,
        \\{"body_vec":{"type":"embeddings","dimension":3,"sources":[{"artifact":"body_vec"}]},"enrichments":[{"name":"body_vec","kind":"embedding","field":"body","expected_dims":3}]}
    );
    try std.testing.expectError(error.UnsupportedServerlessArtifactIndexSources, validateServerlessIndexCatalog(alloc,
        \\{"other":{"type":"embeddings","dimension":3,"sources":[{"artifact":"body_vec"}]},"enrichments":[{"name":"body_vec","kind":"embedding","field":"body","expected_dims":3}]}
    ));
}

test "serverless index catalog validation rejects malformed configs" {
    const alloc = std.testing.allocator;

    try std.testing.expectError(error.UnsupportedCreateTableRequest, validateServerlessIndexCatalog(alloc,
        \\{"relations":{"type":"graph","edge_types":[{"name":"parent","topology":"dag"}]}}
    ));

    try validateServerlessIndexCatalog(alloc,
        \\{"sales_rollup":{"type":"algebraic","version":1,"group_fields":[{"name":"customer","path":"customer","type":"keyword"}],"measure_fields":[{"name":"amount","path":"amount","type":"number"}],"time_fields":[{"name":"created_at","path":"created_at","type":"datetime"}],"materializations":[{"name":"sum_by_customer","op":"sum","group_by":["customer"],"measure":"amount","time":"created_at","bucket":"day"}]}}
    );

    try std.testing.expectError(error.InvalidTableIndexMetadata, validateServerlessIndexCatalog(alloc,
        \\{"sales_rollup":{"type":"algebraic","version":1,"group_fields":[{"name":"customer","path":"customer","type":"keyword"}],"materializations":[{"name":"bad","op":"median","group_by":["customer"]}]}}
    ));

    try std.testing.expectError(error.InvalidTableIndexMetadata, validateServerlessIndexCatalog(alloc,
        \\{"sales_rollup":{"type":"algebraic","version":1,"group_fields":[{"name":"customer","path":"customer","type":"keyword"}],"measure_fields":[{"name":"amount","path":"amount","type":"number"}],"materializations":[{"name":"bad","op":"sum","group_by":["missing"],"measure":"amount"}]}}
    ));

    try validateServerlessIndexCatalog(alloc,
        \\{"sales_rollup":{"type":"algebraic","version":1,"time_fields":[{"name":"created_at","path":"created_at","type":"datetime"}],"materializations":[{"name":"weekly","op":"count","time":"created_at","bucket":"week"}]}}
    );

    try std.testing.expectError(error.InvalidTableIndexMetadata, validateServerlessIndexCatalog(alloc,
        \\{"sales_rollup":{"type":"algebraic","version":1,"time_fields":[{"name":"created_at","path":"created_at","type":"datetime"}],"materializations":[{"name":"bad","op":"count","time":"created_at","bucket":"fortnight"}]}}
    ));

    try std.testing.expectError(error.InvalidTableIndexMetadata, validateServerlessIndexCatalog(alloc,
        \\{"relations":{"type":"graph","source":{"artifact":"relations_v1","path":"$.relations[0]"}}}
    ));
    try std.testing.expectError(error.UnsupportedGraphMetricRefreshMode, validateServerlessIndexCatalog(alloc,
        \\{"relations":{"type":"graph","metrics":{"rank":{"kind":"pagerank","refresh":"manual"}}}}
    ));
}

test "serverless graph metric node post-processing preserves hydrated hits and pattern totals" {
    const alloc = std.testing.allocator;
    var handler: HttpHandler = undefined;
    handler.alloc = alloc;

    const nodes = try alloc.alloc(graph_query_mod.GraphResultNode, 1);
    nodes[0] = .{ .key = try alloc.dupe(u8, "doc-a"), .depth = 0, .distance = 0.75, .path = null, .path_edges = null };
    const hits = try alloc.alloc(db_types.SearchHit, 1);
    hits[0] = .{ .id = try alloc.dupe(u8, "doc-a"), .stored_data = try alloc.dupe(u8, "{\"title\":\"kept\"}") };
    const matches = try alloc.alloc(db_types.GraphPatternMatch, 1);
    matches[0] = .{ .bindings = &.{}, .path = &.{} };
    var result = db_types.GraphSearchResult{
        .name = try alloc.dupe(u8, "pattern"),
        .nodes = nodes,
        .matches = matches,
        .hits = hits,
        .total_hits = 7,
    };
    defer result.deinit(alloc);

    try handler.rebuildPublicGraphHitsFromNodes(.none, &result);
    try std.testing.expectEqual(@as(usize, 1), result.hits.len);
    try std.testing.expectEqualStrings("{\"title\":\"kept\"}", result.hits[0].stored_data.?);
    try std.testing.expectEqual(@as(u32, 7), result.total_hits);
}

test "serverless hidden graph metric status leaves projected names independently owned" {
    const alloc = std.testing.allocator;
    const statuses = try alloc.alloc(db_types.GraphMetricStatus, 1);
    statuses[0] = .{ .name = try alloc.dupe(u8, "pagerank") };
    const values = try alloc.alloc(graph_query_mod.GraphMetricValue, 1);
    values[0] = .{ .name = statuses[0].name, .score = 0.75, .name_owned = false };
    const nodes = try alloc.alloc(graph_query_mod.GraphResultNode, 1);
    nodes[0] = .{
        .key = try alloc.dupe(u8, "doc-a"),
        .depth = 0,
        .distance = 0,
        .metrics = values,
    };
    var result = db_types.GraphSearchResult{
        .name = try alloc.dupe(u8, "neighbors"),
        .nodes = nodes,
        .hits = &.{},
        .total_hits = 1,
        .metric_status = statuses,
    };
    defer result.deinit(alloc);

    try stripServerlessGraphMetricStatus(alloc, &result);
    try std.testing.expectEqual(@as(usize, 0), result.metric_status.len);
    try std.testing.expect(result.nodes[0].metrics[0].name_owned);
    try std.testing.expectEqualStrings("pagerank", result.nodes[0].metrics[0].name);
}

test "serverless index catalog rejects artifact-backed sources before publication" {
    const alloc = std.testing.allocator;
    const unsupported = [_][]const u8{
        "{\"chunks\":{\"type\":\"full_text\",\"sources\":[{\"artifact\":\"document_chunks_v1\"}]}}",
        "{\"chunks\":{\"type\":\"full_text\",\"artifact_name\":\"document_chunks_v1\"}}",
        "{\"vectors\":{\"type\":\"embeddings\",\"dimension\":3,\"sources\":[{\"artifact\":\"document_dense_v1\"}]}}",
        "{\"vectors\":{\"type\":\"embeddings\",\"dimension\":3,\"embedding_name\":\"document_dense_v1\",\"source_artifact_name\":\"document_chunks_v1\"}}",
        "{\"relations\":{\"type\":\"graph\",\"sources\":[{\"artifact\":\"relations_v1\"}]}}",
        "{\"relations\":{\"type\":\"graph\",\"source\":{\"artifact\":\"relations_v1\"}}}",
    };
    for (unsupported) |indexes_json| {
        try std.testing.expectError(
            error.UnsupportedServerlessArtifactIndexSources,
            validateServerlessIndexCatalog(alloc, indexes_json),
        );
    }

    try validateServerlessIndexCatalog(alloc,
        \\{"text":{"type":"full_text","field":"body"},"vectors":{"type":"embeddings","field":"body","dimension":3},"relations":{"type":"graph","edge_types":[{"name":"related","field":"related_ids"}]}}
    );
    try validateServerlessIndexCatalog(alloc,
        \\{"full_text_index_v0":{"type":"full_text"},"body_search":{"type":"full_text","field":"body"}}
    );
}

test "serverless request deadlines preserve accepted WAL and pending publication" {
    const alloc = std.testing.allocator;

    var artifact_root_buf: [256]u8 = undefined;
    var manifest_root_buf: [256]u8 = undefined;
    var wal_root_buf: [256]u8 = undefined;
    var catalog_root_buf: [256]u8 = undefined;
    const artifact_root = tmpPath(&artifact_root_buf, "artifacts-deadline-http");
    const manifest_root = tmpPath(&manifest_root_buf, "manifests-deadline-http");
    const wal_root = tmpPath(&wal_root_buf, "wal-deadline-http");
    const catalog_root = tmpPath(&catalog_root_buf, "catalog-deadline-http");
    defer cleanupTmp(artifact_root);
    defer cleanupTmp(manifest_root);
    defer cleanupTmp(wal_root);
    defer cleanupTmp(catalog_root);

    var fs_artifacts = try @import("../artifacts/mod.zig").FsStore.init(alloc, std.mem.span(artifact_root));
    var artifact_store = fs_artifacts.artifactStore();
    defer artifact_store.deinit();

    var fs_manifests = try manifest_mod.FsStore.init(alloc, std.mem.span(manifest_root));
    var manifest_store = fs_manifests.manifestStore();
    defer manifest_store.deinit();

    var fs_progress = try @import("../catalog/fs_progress_store.zig").FsProgressStore.init(alloc, std.mem.span(manifest_root));
    var progress_store = fs_progress.progressStore();
    defer progress_store.deinit();

    var fs_wal = try @import("../wal/mod.zig").FsStore.init(alloc, std.mem.span(wal_root));
    var wal_store = fs_wal.walStore();
    defer wal_store.deinit();

    var fs_catalog = try @import("../catalog/fs_store.zig").FsStore.init(alloc, std.mem.span(catalog_root));
    var catalog_store = fs_catalog.catalogStore();
    defer catalog_store.deinit();

    var builder = build_mod.Builder.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store);
    var api = api_service.Service.init(alloc, &wal_store, &builder);
    var catalog = catalog_mod.CatalogService.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store, &builder, &catalog_store);
    defer catalog.deinit();
    var query = query_mod.QueryRuntime.init(alloc, &artifact_store, &manifest_store, &progress_store);
    defer query.deinit();
    var runtime_status = api_types.RuntimeStatusResult{
        .role = .combined,
        .tick_interval_ms = 1,
        .validated = true,
        .targets = try alloc.alloc(api_types.RuntimeStorageTarget, 0),
    };
    defer runtime_status.deinit(alloc);
    var handler = HttpHandler.init(alloc, &api, &catalog, &manifest_store, &progress_store, &query, &runtime_status);

    var create = try handler.handle(.{ .method = .put, .path = "/tables/docs", .body = "{\"schema\":{\"default_type\":\"doc\"}}" });
    defer create.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 201), create.status);
    const namespace = try catalog.resolveTableNamespaceAlloc("docs");
    defer alloc.free(namespace);
    const Clock = struct {
        var ticks: i96 = 0;
        var append_fn: @FieldType(wal_mod.WalStore.VTable, "append") = undefined;
        fn now(_: ?*anyopaque, _: std.Io.Clock) std.Io.Timestamp {
            return .{ .nanoseconds = ticks };
        }
        fn append(ptr: *anyopaque, ns: []const u8, timestamp: u64, payload: []const u8) !u64 {
            const lsn = try append_fn(ptr, ns, timestamp, payload);
            // Deterministic expiry immediately after durable append.
            ticks = 100;
            return lsn;
        }
    };
    Clock.ticks = 0;
    var clock_vtable = std.testing.io.vtable.*;
    clock_vtable.now = Clock.now;
    const clock_io = std.Io{ .userdata = null, .vtable = &clock_vtable };
    const borrow = @import("antfly_runtime_abi").io_abi.Borrow.init(&clock_io);
    var table_api = handler.tableApi(.none);
    table_api.request = .{ .deadline_ns = 0, .deadline_io = borrow };
    const body = "{\"inserts\":{\"doc:a\":{\"body\":\"alpha\"}},\"sync_level\":\"full_index\"}";
    try std.testing.expectError(error.DeadlineExceeded, public_table_http.handleTableBatch(alloc, "docs", body, table_api));
    try std.testing.expectEqual(@as(u64, 0), try wal_store.latestLsn(namespace));

    const original_vtable = wal_store.vtable;
    Clock.append_fn = original_vtable.append;
    var wal_vtable = original_vtable.*;
    wal_vtable.append = Clock.append;
    wal_store.vtable = &wal_vtable;
    defer wal_store.vtable = original_vtable;
    table_api.request.deadline_ns = 100;
    var pending = try public_table_http.handleTableBatch(alloc, "docs", body, table_api);
    defer pending.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 202), pending.status);
    try std.testing.expect(std.mem.indexOf(u8, pending.body, "committed") != null);
    try std.testing.expectEqual(@as(u64, 1), try wal_store.latestLsn(namespace));

    // Query read checkpoints preserve the deadline error rather than reducing
    // it to a disconnected-client cancellation.
    Clock.ticks = 0;
    const guard = http_types.RequestGuard{ .context = .{ .deadline_ns = 100, .deadline_io = borrow } };
    try guard.token().check();
    Clock.ticks = 100;
    try std.testing.expectError(error.DeadlineExceeded, guard.token().check());
    try std.testing.expect(guard.token().isCancelled());
}

test "serverless http handler serves the table public lifecycle and consistency routes" {
    const alloc = std.testing.allocator;

    var artifact_root_buf: [256]u8 = undefined;
    var manifest_root_buf: [256]u8 = undefined;
    var wal_root_buf: [256]u8 = undefined;
    var catalog_root_buf: [256]u8 = undefined;
    const artifact_root = tmpPath(&artifact_root_buf, "artifacts-table-http");
    const manifest_root = tmpPath(&manifest_root_buf, "manifests-table-http");
    const wal_root = tmpPath(&wal_root_buf, "wal-table-http");
    const catalog_root = tmpPath(&catalog_root_buf, "catalog-table-http");
    defer cleanupTmp(artifact_root);
    defer cleanupTmp(manifest_root);
    defer cleanupTmp(wal_root);
    defer cleanupTmp(catalog_root);

    var fs_artifacts = try @import("../artifacts/mod.zig").FsStore.init(alloc, std.mem.span(artifact_root));
    var artifact_store = fs_artifacts.artifactStore();
    defer artifact_store.deinit();

    var fs_manifests = try manifest_mod.FsStore.init(alloc, std.mem.span(manifest_root));
    var manifest_store = fs_manifests.manifestStore();
    defer manifest_store.deinit();

    var fs_progress = try @import("../catalog/fs_progress_store.zig").FsProgressStore.init(alloc, std.mem.span(manifest_root));
    var progress_store = fs_progress.progressStore();
    defer progress_store.deinit();

    var fs_wal = try @import("../wal/mod.zig").FsStore.init(alloc, std.mem.span(wal_root));
    var wal_store = fs_wal.walStore();
    defer wal_store.deinit();

    var fs_catalog = try @import("../catalog/fs_store.zig").FsStore.init(alloc, std.mem.span(catalog_root));
    var catalog_store = fs_catalog.catalogStore();
    defer catalog_store.deinit();

    var builder = build_mod.Builder.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store);
    var api = api_service.Service.init(alloc, &wal_store, &builder);
    var catalog = catalog_mod.CatalogService.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store, &builder, &catalog_store);
    defer catalog.deinit();
    var query = query_mod.QueryRuntime.init(alloc, &artifact_store, &manifest_store, &progress_store);
    defer query.deinit();
    var runtime_status = api_types.RuntimeStatusResult{
        .role = .combined,
        .tick_interval_ms = 1,
        .validated = true,
        .targets = try alloc.alloc(api_types.RuntimeStorageTarget, 0),
    };
    defer runtime_status.deinit(alloc);
    var handler = HttpHandler.init(alloc, &api, &catalog, &manifest_store, &progress_store, &query, &runtime_status);

    var create = try handler.handle(.{
        .method = .put,
        .path = "/tables/docs",
        .body = "{\"created_at_ns\":123,\"policy\":{\"default_query_view\":\"latest\",\"keep_latest_versions\":3},\"schema\":{\"default_type\":\"doc\"},\"indexes\":{\"semantic_idx\":{\"type\":\"embeddings\",\"dimension\":3}}}",
    });
    defer create.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 201), create.status);
    var parsed_create = try parseJsonTestBody(api_types.EnsureTableResult, alloc, create.body);
    defer parsed_create.deinit();
    try std.testing.expectEqualStrings("docs", parsed_create.value.table_name);
    try std.testing.expect(parsed_create.value.created);
    try std.testing.expectEqual(@as(u64, 123), parsed_create.value.created_at_ns);
    try std.testing.expectEqual(catalog_types.DefaultQueryView.latest, parsed_create.value.policy.default_query_view);

    var list = try handler.handle(.{
        .method = .get,
        .path = "/tables",
    });
    defer list.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), list.status);
    var parsed_list = try parseJsonTestBody([]api_types.TableRecord, alloc, list.body);
    defer parsed_list.deinit();
    try std.testing.expectEqual(@as(usize, 1), parsed_list.value.len);
    try std.testing.expectEqualStrings("docs", parsed_list.value[0].table_name);

    var policy = try handler.handle(.{
        .method = .get,
        .path = "/internal/v1/tables/docs/policy",
    });
    defer policy.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), policy.status);
    var parsed_policy = try parseJsonTestBody(api_types.TablePolicyResult, alloc, policy.body);
    defer parsed_policy.deinit();
    try std.testing.expectEqualStrings("docs", parsed_policy.value.table_name);
    try std.testing.expectEqual(catalog_types.DefaultQueryView.latest, parsed_policy.value.policy.default_query_view);

    var ingest = try handler.handle(.{
        .method = .put,
        .path = "/tables/docs/ingest-batch",
        .body =
        \\{"timestamp_ns":456,"mutations":[{"kind":"upsert","doc_id":"doc-a","document":{"body":"alpha","version":1,"embedding":[1,0,0]}}]}
        ,
    });
    defer ingest.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 202), ingest.status);
    var parsed_ingest = try parseJsonTestBody(api_types.TableIngestBatchResult, alloc, ingest.body);
    defer parsed_ingest.deinit();
    try std.testing.expectEqualStrings("docs", parsed_ingest.value.table_name);
    try std.testing.expectEqual(@as(usize, 1), parsed_ingest.value.mutation_count);

    var build_status = try handler.handle(.{
        .method = .get,
        .path = "/internal/v1/tables/docs/build-status",
    });
    defer build_status.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), build_status.status);
    var parsed_build_status = try parseJsonTestBody(api_types.TableBuildStatus, alloc, build_status.body);
    defer parsed_build_status.deinit();
    try std.testing.expectEqualStrings("docs", parsed_build_status.value.table_name);
    try std.testing.expectEqual(@as(u64, 1), parsed_build_status.value.pending_records);
    try std.testing.expectEqual(@as(?catalog_types.NextPublishReason, .wal_artifact_update), parsed_build_status.value.next_publish_reason);
    try std.testing.expectEqual(@as(bool, false), parsed_build_status.value.compaction_recommended);
    try std.testing.expectEqual(@as(bool, false), parsed_build_status.value.mutation_tail_compaction_recommended);
    try std.testing.expectEqual(@as(bool, false), parsed_build_status.value.vector_compaction_recommended);
    try std.testing.expectEqual(catalog_types.MutationTailResolution.none, parsed_build_status.value.mutation_tail_resolution);
    try std.testing.expectEqual(@as(?[]u8, null), parsed_build_status.value.vector_compaction_driver_index_name);
    try std.testing.expectEqual(@as(?shared_vector.DistanceMetric, null), parsed_build_status.value.vector_compaction_distance_metric);
    try std.testing.expectEqual(@as(?catalog_types.DocumentPublishMode, null), parsed_build_status.value.head_document_publish_mode);
    try std.testing.expectEqual(@as(?catalog_types.DocumentPublishMode, .append_mutation_tail), parsed_build_status.value.next_document_publish_mode);

    var build = try handler.handle(.{
        .method = .post,
        .path = "/internal/v1/tables/docs/build",
    });
    defer build.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 202), build.status);
    var parsed_build = try parseJsonTestBody(api_types.TableBuildResult, alloc, build.body);
    defer parsed_build.deinit();
    try std.testing.expectEqualStrings("docs", parsed_build.value.table_name);
    try std.testing.expect(parsed_build.value.published);
    try std.testing.expectEqual(@as(u64, 1), parsed_build.value.version);

    var query_published = try handler.handle(.{
        .method = .get,
        .path = "/tables/docs/query/published",
    });
    defer query_published.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), query_published.status);
    var parsed_query_published = try parseJsonTestBody(query_types.TableQueryResult, alloc, query_published.body);
    defer parsed_query_published.deinit();
    try std.testing.expectEqualStrings("docs", parsed_query_published.value.table_name);
    try std.testing.expectEqual(query_types.QueryView.published, parsed_query_published.value.view);
    try std.testing.expectEqual(@as(usize, 1), parsed_query_published.value.documents.len);
    try std.testing.expectEqualStrings("doc-a", parsed_query_published.value.documents[0].doc_id);
    try std.testing.expectEqual(@as(bool, false), parsed_query_published.value.publication.publish_recommended);
    try std.testing.expectEqual(@as(bool, false), parsed_query_published.value.publication.mutation_tail_compaction_recommended);
    try std.testing.expectEqual(@as(?[]const u8, null), parsed_query_published.value.publication.vector_compaction_driver_index_name);
    try std.testing.expectEqual(@as(?shared_vector.DistanceMetric, null), parsed_query_published.value.publication.vector_distance_metric);
    try std.testing.expectEqual(@as(bool, false), parsed_query_published.value.publication.vector_compaction_recommended);
    try std.testing.expectEqual(@as(?u32, null), parsed_query_published.value.publication.vector_cluster_count);
    try std.testing.expectEqual(@as(?u32, null), parsed_query_published.value.publication.vector_base_probe_count);
    try std.testing.expectEqual(@as(?u32, null), parsed_query_published.value.publication.vector_shortlist_multiplier);
    try std.testing.expectEqual(@as(?u32, null), parsed_query_published.value.publication.vector_target_cluster_count);
    try std.testing.expectEqual(@as(?u32, null), parsed_query_published.value.publication.vector_target_base_probe_count);
    try std.testing.expectEqual(@as(?u32, null), parsed_query_published.value.publication.vector_target_shortlist_multiplier);

    var search = try handler.handle(.{
        .method = .post,
        .path = "/tables/docs/query/search",
        .body = "{\"text\":\"alpha\",\"limit\":5}",
    });
    defer search.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), search.status);
    var parsed_search = try parseJsonTestBody(query_types.TableQuerySearchResult, alloc, search.body);
    defer parsed_search.deinit();
    try std.testing.expectEqualStrings("docs", parsed_search.value.table_name);
    try std.testing.expectEqual(@as(usize, 1), parsed_search.value.hit_count);
    try std.testing.expectEqualStrings("doc-a", parsed_search.value.hits[0].doc_id);

    var public_search = try handler.handle(.{
        .method = .post,
        .path = "/tables/docs/query/search",
        .body = "{\"full_text_search\":{\"query\":\"body:alpha\"},\"limit\":5}",
    });
    defer public_search.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), public_search.status);
    var parsed_public_search = try parseJsonTestBody(query_types.TableQuerySearchResult, alloc, public_search.body);
    defer parsed_public_search.deinit();
    try std.testing.expectEqualStrings("docs", parsed_public_search.value.table_name);
    try std.testing.expectEqualStrings("alpha", parsed_public_search.value.query_text);
    try std.testing.expectEqual(@as(usize, 1), parsed_public_search.value.hit_count);

    var public_aggregated_search = try handler.handle(.{
        .method = .post,
        .path = "/tables/docs/query/search",
        .body =
        \\{"full_text_search":{"query":"body:alpha"},"limit":5,"aggregations":{"version_stats":{"type":"stats","field":"version"},"body_terms":{"type":"terms","field":"body","size":5}}}
        ,
    });
    defer public_aggregated_search.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), public_aggregated_search.status);
    var parsed_public_aggregated_search = try parseJsonTestBody(TestSearchAggregationsResponse, alloc, public_aggregated_search.body);
    defer parsed_public_aggregated_search.deinit();
    const public_search_aggs = parsed_public_aggregated_search.value.aggregations.?;
    try std.testing.expectEqual(@as(?i64, 1), public_search_aggs.map.get("version_stats").?.count);
    try std.testing.expectEqualStrings("alpha", public_search_aggs.map.get("body_terms").?.buckets.?[0].key);

    var public_significant_terms_search = try handler.handle(.{
        .method = .post,
        .path = "/tables/docs/query/search",
        .body =
        \\{"full_text_search":{"query":"body:alpha"},"limit":5,"aggregations":{"body_sig_bg":{"type":"significant_terms","field":"body","size":5,"background_filter":{"match":{"body":"alpha"}}}}}
        ,
    });
    defer public_significant_terms_search.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), public_significant_terms_search.status);
    var parsed_public_significant_terms_search = try parseJsonTestBody(TestSearchAggregationsResponse, alloc, public_significant_terms_search.body);
    defer parsed_public_significant_terms_search.deinit();
    const public_sig_search = parsed_public_significant_terms_search.value.aggregations.?.map.get("body_sig_bg").?;
    try std.testing.expectEqualStrings("alpha", public_sig_search.buckets.?[0].key);
    try std.testing.expect(public_sig_search.buckets.?[0].bg_count != null);

    var vector_search = try handler.handle(.{
        .method = .post,
        .path = "/tables/docs/query/search",
        .body = "{\"embeddings\":{\"semantic_idx\":[1,0,0]},\"indexes\":[\"semantic_idx\"],\"limit\":5}",
    });
    defer vector_search.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), vector_search.status);
    var parsed_vector_search = try parseJsonTestBody(query_types.TableQuerySearchResult, alloc, vector_search.body);
    defer parsed_vector_search.deinit();
    try std.testing.expectEqual(@as(usize, 1), parsed_vector_search.value.hit_count);
    try std.testing.expectEqualStrings("doc-a", parsed_vector_search.value.hits[0].doc_id);

    var public_search_via_query = try handler.handle(.{
        .method = .post,
        .path = "/tables/docs/query",
        .body = "{\"full_text_search\":{\"query\":\"body:alpha\"},\"limit\":5}",
    });
    defer public_search_via_query.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), public_search_via_query.status);
    var parsed_public_search_via_query = try parseJsonTestBody(metadata_openapi.QueryResponses, alloc, public_search_via_query.body);
    defer parsed_public_search_via_query.deinit();
    try std.testing.expectEqual(@as(usize, 1), parsed_public_search_via_query.value.responses.?.len);
    try std.testing.expectEqualStrings("docs", parsed_public_search_via_query.value.responses.?[0].table.?);
    try std.testing.expectEqual(@as(u64, 1), parsed_public_search_via_query.value.responses.?[0].hits.?.total.?.value);
    try std.testing.expectEqualStrings("doc-a", parsed_public_search_via_query.value.responses.?[0].hits.?.hits.?[0]._id);

    var public_aggregated_query = try handler.handle(.{
        .method = .post,
        .path = "/tables/docs/query",
        .body =
        \\{"full_text_search":{"query":"body:alpha"},"limit":5,"aggregations":{"version_stats":{"type":"stats","field":"version"},"body_terms":{"type":"terms","field":"body","size":5}}}
        ,
    });
    defer public_aggregated_query.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), public_aggregated_query.status);
    var parsed_public_aggregated_query = try parseJsonTestBody(TestQueryAggregationsResponse, alloc, public_aggregated_query.body);
    defer parsed_public_aggregated_query.deinit();
    const public_aggregated_query_aggs = parsed_public_aggregated_query.value.responses[0].aggregations.?;
    try std.testing.expectEqual(@as(usize, 2), public_aggregated_query_aggs.map.count());
    const version_stats = public_aggregated_query_aggs.map.get("version_stats").?;
    try std.testing.expectEqual(@as(?i64, 1), version_stats.count);
    const body_terms = public_aggregated_query_aggs.map.get("body_terms").?;
    try std.testing.expectEqual(@as(usize, 1), body_terms.buckets.?.len);
    try std.testing.expectEqualStrings("alpha", body_terms.buckets.?[0].key);
    try std.testing.expectEqual(@as(i64, 1), body_terms.buckets.?[0].doc_count);

    var public_significant_terms_query = try handler.handle(.{
        .method = .post,
        .path = "/tables/docs/query",
        .body =
        \\{"full_text_search":{"query":"body:alpha"},"limit":5,"aggregations":{"body_sig":{"type":"significant_terms","field":"body","size":5}}}
        ,
    });
    defer public_significant_terms_query.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), public_significant_terms_query.status);
    var parsed_public_significant_terms_query = try parseJsonTestBody(TestQueryAggregationsResponse, alloc, public_significant_terms_query.body);
    defer parsed_public_significant_terms_query.deinit();
    const body_sig = parsed_public_significant_terms_query.value.responses[0].aggregations.?.map.get("body_sig").?;
    try std.testing.expectEqual(@as(usize, 1), body_sig.buckets.?.len);
    try std.testing.expectEqualStrings("alpha", body_sig.buckets.?[0].key);
    try std.testing.expect(body_sig.buckets.?[0].score != null);

    var public_significant_terms_bg_query = try handler.handle(.{
        .method = .post,
        .path = "/tables/docs/query",
        .body =
        \\{"full_text_search":{"query":"body:alpha"},"limit":5,"aggregations":{"body_sig_bg":{"type":"significant_terms","field":"body","size":5,"background_filter":{"match":{"body":"alpha"}}}}}
        ,
    });
    defer public_significant_terms_bg_query.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), public_significant_terms_bg_query.status);
    var parsed_public_significant_terms_bg_query = try parseJsonTestBody(TestQueryAggregationsResponse, alloc, public_significant_terms_bg_query.body);
    defer parsed_public_significant_terms_bg_query.deinit();
    const body_sig_bg = parsed_public_significant_terms_bg_query.value.responses[0].aggregations.?.map.get("body_sig_bg").?;
    try std.testing.expectEqual(@as(usize, 1), body_sig_bg.buckets.?.len);
    try std.testing.expectEqualStrings("alpha", body_sig_bg.buckets.?[0].key);
    try std.testing.expect(body_sig_bg.buckets.?[0].bg_count != null);

    var count_only_search = try handler.handle(.{
        .method = .post,
        .path = "/tables/docs/query/search",
        .body = "{\"full_text_search\":{\"query\":\"body:alpha\"},\"count\":true}",
    });
    defer count_only_search.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), count_only_search.status);
    var parsed_count_only_search = try parseJsonTestBody(query_types.TableQuerySearchResult, alloc, count_only_search.body);
    defer parsed_count_only_search.deinit();
    try std.testing.expect(parsed_count_only_search.value.count_only);
    try std.testing.expectEqual(@as(usize, 1), parsed_count_only_search.value.hit_count);
    try std.testing.expectEqual(@as(usize, 0), parsed_count_only_search.value.hits.len);

    var projected_fields_search = try handler.handle(.{
        .method = .post,
        .path = "/tables/docs/query/search",
        .body = "{\"full_text_search\":{\"query\":\"body:alpha\"},\"fields\":[\"body\",\"version\"]}",
    });
    defer projected_fields_search.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), projected_fields_search.status);
    var parsed_projected_fields_search = try parseJsonTestBody(query_types.TableQuerySearchResult, alloc, projected_fields_search.body);
    defer parsed_projected_fields_search.deinit();
    try std.testing.expectEqual(@as(usize, 1), parsed_projected_fields_search.value.hits.len);
    try std.testing.expectEqualStrings("{\"body\":\"alpha\",\"version\":1}", parsed_projected_fields_search.value.hits[0].body);

    var unsupported_fields_search = try handler.handle(.{
        .method = .post,
        .path = "/tables/docs/query/search",
        .body = "{\"full_text_search\":{\"query\":\"body:alpha\"},\"fields\":[\"_chunks.*\"]}",
    });
    defer unsupported_fields_search.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 422), unsupported_fields_search.status);
    try std.testing.expectEqualStrings("application/json", unsupported_fields_search.content_type);
    var unsupported_fields_error = try parseJsonTestBody(public_table_http.UnsupportedQueryError, alloc, unsupported_fields_search.body);
    defer unsupported_fields_error.deinit();
    try std.testing.expectEqualStrings("unsupported_query_request", unsupported_fields_error.value.@"error");

    var text_only_update = try handler.handle(.{
        .method = .put,
        .path = "/tables/docs/ingest-batch",
        .body =
        \\{"timestamp_ns":600,"mutations":[{"kind":"upsert","doc_id":"doc-a","document":{"body":"bravo","priority":10,"version":1,"embedding":[1,0,0]}}]}
        ,
    });
    defer text_only_update.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 202), text_only_update.status);

    var second_build = try handler.handle(.{
        .method = .post,
        .path = "/internal/v1/tables/docs/build",
    });
    defer second_build.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 202), second_build.status);

    var full_text_index = try handler.handle(.{
        .method = .get,
        .path = "/tables/docs/indexes/full_text_index_v0",
    });
    defer full_text_index.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), full_text_index.status);
    var parsed_full_text_index = try parseServerlessIndexStatusTestResponse(alloc, full_text_index.body, "full_text_index_v0");
    defer parsed_full_text_index.deinit();
    try std.testing.expectEqualStrings("reuse", parsed_full_text_index.value.status.planned_publication_action.?);
    try std.testing.expectEqualStrings("rebuild", parsed_full_text_index.value.status.head_publication_action.?);
    try std.testing.expectEqual(@as(?bool, false), parsed_full_text_index.value.status.materialization_blocked);
    try std.testing.expectEqual(@as(?bool, false), parsed_full_text_index.value.status.vector_compaction_driver);
    try std.testing.expectEqual(@as(?bool, false), parsed_full_text_index.value.status.vector_compaction_recommended);

    var semantic_index = try handler.handle(.{
        .method = .get,
        .path = "/tables/docs/indexes/semantic_idx",
    });
    defer semantic_index.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), semantic_index.status);
    var parsed_semantic_index = try parseServerlessIndexStatusTestResponse(alloc, semantic_index.body, "semantic_idx");
    defer parsed_semantic_index.deinit();
    try std.testing.expectEqualStrings("reuse", parsed_semantic_index.value.status.planned_publication_action.?);
    try std.testing.expectEqualStrings("reuse", parsed_semantic_index.value.status.head_publication_action.?);
    try std.testing.expectEqual(@as(?bool, false), parsed_semantic_index.value.status.materialization_blocked);
    try std.testing.expectEqual(@as(?bool, false), parsed_semantic_index.value.status.vector_compaction_driver);
    try std.testing.expectEqual(@as(?[]const u8, null), parsed_semantic_index.value.status.vector_distance_metric);
    try std.testing.expectEqual(@as(?bool, false), parsed_semantic_index.value.status.vector_compaction_recommended);
    try std.testing.expectEqual(@as(?u32, null), parsed_semantic_index.value.status.vector_cluster_count);
    try std.testing.expectEqual(@as(?u32, null), parsed_semantic_index.value.status.vector_base_probe_count);
    try std.testing.expectEqual(@as(?u32, null), parsed_semantic_index.value.status.vector_shortlist_multiplier);
    try std.testing.expectEqual(@as(?f32, null), parsed_semantic_index.value.status.vector_cluster_imbalance);
    try std.testing.expectEqual(@as(?f32, null), parsed_semantic_index.value.status.vector_cluster_distance_span_max);
    try std.testing.expectEqual(@as(?u32, null), parsed_semantic_index.value.status.vector_target_cluster_count);
    try std.testing.expectEqual(@as(?u32, null), parsed_semantic_index.value.status.vector_target_base_probe_count);
    try std.testing.expectEqual(@as(?u32, null), parsed_semantic_index.value.status.vector_target_shortlist_multiplier);

    var next_ingest = try handler.handle(.{
        .method = .put,
        .path = "/tables/docs/ingest-batch",
        .body =
        \\{"timestamp_ns":789,"mutations":[{"kind":"upsert","doc_id":"doc-b","document":{"body":"beta"}}]}
        ,
    });
    defer next_ingest.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 202), next_ingest.status);

    var query_default = try handler.handle(.{
        .method = .get,
        .path = "/tables/docs/query",
    });
    defer query_default.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), query_default.status);
    var parsed_query_default = try parseJsonTestBody(query_types.TableQueryResult, alloc, query_default.body);
    defer parsed_query_default.deinit();
    try std.testing.expectEqualStrings("docs", parsed_query_default.value.table_name);
    try std.testing.expectEqual(query_types.QueryView.latest, parsed_query_default.value.view);
    try std.testing.expectEqual(@as(bool, true), parsed_query_default.value.publication.publish_recommended);
    try std.testing.expectEqual(@as(?catalog_types.NextPublishReason, .wal_artifact_update), parsed_query_default.value.publication.next_publish_reason);
    try std.testing.expectEqual(@as(?catalog_types.DocumentPublishMode, .append_mutation_tail), parsed_query_default.value.publication.head_document_publish_mode);
    try std.testing.expectEqual(@as(?catalog_types.DocumentPublishMode, .append_mutation_tail), parsed_query_default.value.publication.next_document_publish_mode);
    try std.testing.expectEqual(@as(bool, false), parsed_query_default.value.publication.pending_materialization_families.full_text);
    try std.testing.expectEqualStrings("reuse", @tagName(parsed_query_default.value.publication.artifact_actions.dense_vector));
    try std.testing.expectEqual(@as(usize, 1), parsed_query_default.value.publication.full_text_index_actions.len);
    try std.testing.expectEqualStrings("full_text_index_v0", parsed_query_default.value.publication.full_text_index_actions[0].name);
    try std.testing.expectEqual(@as(usize, 1), parsed_query_default.value.publication.vector_index_actions.len);
    try std.testing.expectEqualStrings("semantic_idx", parsed_query_default.value.publication.vector_index_actions[0].name);
    try std.testing.expectEqual(@as(usize, 2), parsed_query_default.value.documents.len);
    try std.testing.expectEqualStrings("doc-a", parsed_query_default.value.documents[0].doc_id);
    try std.testing.expectEqualStrings("doc-b", parsed_query_default.value.documents[1].doc_id);

    var query_latest = try handler.handle(.{
        .method = .get,
        .path = "/tables/docs/query/latest",
    });
    defer query_latest.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), query_latest.status);
    var parsed_query_latest = try parseJsonTestBody(query_types.TableQueryResult, alloc, query_latest.body);
    defer parsed_query_latest.deinit();
    try std.testing.expectEqualStrings("docs", parsed_query_latest.value.table_name);
    try std.testing.expectEqual(query_types.QueryView.latest, parsed_query_latest.value.view);
    try std.testing.expectEqual(@as(usize, 1), parsed_query_latest.value.overlay_mutation_count);
    try std.testing.expectEqual(@as(bool, true), parsed_query_latest.value.publication.publish_recommended);
    try std.testing.expectEqual(@as(?catalog_types.NextPublishReason, .wal_artifact_update), parsed_query_latest.value.publication.next_publish_reason);
    try std.testing.expectEqual(@as(?catalog_types.DocumentPublishMode, .append_mutation_tail), parsed_query_latest.value.publication.head_document_publish_mode);
    try std.testing.expectEqual(@as(?catalog_types.DocumentPublishMode, .append_mutation_tail), parsed_query_latest.value.publication.next_document_publish_mode);
    try std.testing.expectEqual(@as(bool, false), parsed_query_latest.value.publication.pending_materialization_families.full_text);
    try std.testing.expectEqualStrings("reuse", @tagName(parsed_query_latest.value.publication.artifact_actions.dense_vector));
    try std.testing.expectEqual(@as(usize, 1), parsed_query_latest.value.publication.vector_index_actions.len);
    try std.testing.expectEqualStrings("semantic_idx", parsed_query_latest.value.publication.vector_index_actions[0].name);
    try std.testing.expectEqual(@as(usize, 2), parsed_query_latest.value.documents.len);
    try std.testing.expectEqualStrings("doc-a", parsed_query_latest.value.documents[0].doc_id);
    try std.testing.expectEqualStrings("doc-b", parsed_query_latest.value.documents[1].doc_id);

    var transformed_batch = try handler.handle(.{
        .method = .post,
        .path = "/tables/docs/batch",
        .body =
        \\{"transforms":[{"key":"doc-a","operations":[{"op":"$set","path":"status","value":"updated"},{"op":"$min","path":"priority","value":4},{"op":"$max","path":"version","value":3}]}]}
        ,
    });
    defer transformed_batch.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 201), transformed_batch.status);
    var parsed_transformed_batch = try parseJsonTestBody(metadata_openapi.BatchResponse, alloc, transformed_batch.body);
    defer parsed_transformed_batch.deinit();
    try std.testing.expectEqual(@as(?i64, 1), parsed_transformed_batch.value.transformed);

    var transformed_latest = try handler.handle(.{
        .method = .get,
        .path = "/tables/docs/query/latest",
    });
    defer transformed_latest.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), transformed_latest.status);
    var parsed_transformed_latest = try parseJsonTestBody(query_types.TableQueryResult, alloc, transformed_latest.body);
    defer parsed_transformed_latest.deinit();
    try std.testing.expectEqual(@as(usize, 2), parsed_transformed_latest.value.documents.len);
    try std.testing.expectEqualStrings("doc-a", parsed_transformed_latest.value.documents[0].doc_id);
    try std.testing.expectEqualStrings("doc-b", parsed_transformed_latest.value.documents[1].doc_id);
    const TransformedDocument = struct {
        body: []const u8,
        priority: i64,
        version: i64,
        status: []const u8,
    };
    var parsed_transformed_document = try parseJsonTestBody(TransformedDocument, alloc, parsed_transformed_latest.value.documents[0].body);
    defer parsed_transformed_document.deinit();
    try std.testing.expectEqualStrings("bravo", parsed_transformed_document.value.body);
    try std.testing.expectEqual(@as(i64, 4), parsed_transformed_document.value.priority);
    try std.testing.expectEqual(@as(i64, 3), parsed_transformed_document.value.version);
    try std.testing.expectEqualStrings("updated", parsed_transformed_document.value.status);
    try exercisePublishedRowAdmission(&handler);
}

fn exercisePublishedRowAdmission(handler: *HttpHandler) !void {
    const t = std.testing;
    const a = handler.alloc;
    var seed = try handler.handle(.{ .method = .put, .path = "/tables/docs/ingest-batch", .body =
        \\{"timestamp_ns":1000,"mutations":[
        \\{"kind":"upsert","doc_id":"row-a","document":{"body":"quartz","tenant":"private","embedding":[1,0,0]}},
        \\{"kind":"upsert","doc_id":"row-b","document":{"body":"quartz","tenant":"visible","embedding":[0.9,0.1,0]}},
        \\{"kind":"upsert","doc_id":"row-c","document":{"body":"quartz","tenant":"visible","embedding":[0,1,0]}}]}
    });
    defer seed.deinit(a);
    try t.expectEqual(@as(u16, 202), seed.status);
    var publish = try handler.handle(.{ .method = .post, .path = "/internal/v1/tables/docs/build" });
    defer publish.deinit(a);
    try t.expectEqual(@as(u16, 202), publish.status);

    const Grant = struct {
        calls: usize = 0,
        deny_at: ?usize = null,

        fn allows(raw: *const anyopaque, table: []const u8) bool {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            self.calls += 1;
            return std.mem.eql(u8, table, "docs") and self.deny_at != self.calls;
        }
    };
    var grant = Grant{};
    var request = HttpRequest{
        .method = .post,
        .path = "/tables/docs/query",
        .query_admission = .{
            .table = "docs",
            .authority = .{ .ptr = &grant, .allows = Grant.allows },
            .row_filter_json = "{\"term\":{\"tenant\":\"visible\"}}",
        },
    };
    const Case = struct { body: []const u8, expected: []const u8 };
    for ([_]Case{
        .{ .body = "{\"full_text_search\":{\"query\":\"body:quartz\"},\"limit\":1}", .expected = "row-b" },
        .{ .body = "{\"full_text_search\":{\"query\":\"body:quartz\"},\"limit\":1,\"offset\":1}", .expected = "row-c" },
        .{ .body = "{\"embeddings\":{\"semantic_idx\":[1,0,0]},\"indexes\":[\"semantic_idx\"],\"limit\":1}", .expected = "row-b" },
    }) |case| {
        request.body = case.body;
        grant = .{};
        var page = try handler.handle(request);
        defer page.deinit(a);
        try t.expectEqual(@as(u16, 200), page.status);
        var parsed = try parseJsonTestBody(metadata_openapi.QueryResponses, a, page.body);
        defer parsed.deinit();
        const hits = parsed.value.responses.?[0].hits.?.hits.?;
        try t.expectEqual(1, hits.len);
        try t.expectEqualStrings(case.expected, hits[0]._id);
        try t.expect(std.mem.indexOf(u8, page.body, "row-a") == null);

        // Withdraw only at the final handoff after serialization.
        try t.expect(grant.calls > 1);
        grant = .{ .deny_at = grant.calls };
        var rejected = try handler.handle(request);
        defer rejected.deinit(a);
        try t.expectEqual(@as(u16, 403), rejected.status);
        try t.expect(std.mem.indexOf(u8, rejected.body, "row-") == null);
    }
    grant = .{};
    request.body = "{\"full_text_search\":{\"query\":\"body:quartz\"},\"count\":true}";
    var count = try handler.handle(request);
    defer count.deinit(a);
    try t.expectEqual(@as(u16, 200), count.status);
    var parsed = try parseJsonTestBody(metadata_openapi.QueryResponses, a, count.body);
    defer parsed.deinit();
    try t.expectEqual(@as(u64, 2), parsed.value.responses.?[0].hits.?.total.?.value);
    request.body = "{\"graph_queries\":{\"walk\":{\"index\":\"g\",\"traverse\":{\"start\":{\"keys\":[\"row-a\"]},\"max_depth\":1}}}}";
    var unsupported = try handler.handle(request);
    defer unsupported.deinit(a);
    try t.expectEqual(@as(u16, 409), unsupported.status);
    request.path = "/tables/docs/query/search";
    var wrong_route = try handler.handle(request);
    defer wrong_route.deinit(a);
    try t.expectEqual(@as(u16, 403), wrong_route.status);
}

test "http handler accepts structured table updates for metadata-only republish planning" {
    const alloc = std.testing.allocator;

    var artifact_root_buf: [256]u8 = undefined;
    var manifest_root_buf: [256]u8 = undefined;
    var wal_root_buf: [256]u8 = undefined;
    var catalog_root_buf: [256]u8 = undefined;
    const artifact_root = tmpPath(&artifact_root_buf, "artifacts-http-update-table");
    const manifest_root = tmpPath(&manifest_root_buf, "manifests-http-update-table");
    const wal_root = tmpPath(&wal_root_buf, "wal-http-update-table");
    const catalog_root = tmpPath(&catalog_root_buf, "catalog-http-update-table");
    defer cleanupTmp(artifact_root);
    defer cleanupTmp(manifest_root);
    defer cleanupTmp(wal_root);
    defer cleanupTmp(catalog_root);

    var fs_artifacts = try @import("../artifacts/mod.zig").FsStore.init(alloc, std.mem.span(artifact_root));
    var artifact_store = fs_artifacts.artifactStore();
    defer artifact_store.deinit();

    var fs_manifests = try @import("../manifest/mod.zig").FsStore.init(alloc, std.mem.span(manifest_root));
    var manifest_store = fs_manifests.manifestStore();
    defer manifest_store.deinit();

    var fs_progress = try @import("../catalog/fs_progress_store.zig").FsProgressStore.init(alloc, std.mem.span(manifest_root));
    var progress_store = fs_progress.progressStore();
    defer progress_store.deinit();

    var fs_wal = try @import("../wal/mod.zig").FsStore.init(alloc, std.mem.span(wal_root));
    var wal_store = fs_wal.walStore();
    defer wal_store.deinit();

    var fs_catalog = try @import("../catalog/fs_store.zig").FsStore.init(alloc, std.mem.span(catalog_root));
    var catalog_store = fs_catalog.catalogStore();
    defer catalog_store.deinit();

    var builder = build_mod.Builder.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store);
    var api = api_service.Service.init(alloc, &wal_store, &builder);
    var catalog = catalog_mod.CatalogService.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store, &builder, &catalog_store);
    defer catalog.deinit();
    var query = query_mod.QueryRuntime.init(alloc, &artifact_store, &manifest_store, &progress_store);
    defer query.deinit();
    var runtime_status = api_types.RuntimeStatusResult{
        .role = .combined,
        .tick_interval_ms = 1,
        .validated = true,
        .targets = try alloc.alloc(api_types.RuntimeStorageTarget, 0),
    };
    defer runtime_status.deinit(alloc);
    var handler = HttpHandler.init(alloc, &api, &catalog, &manifest_store, &progress_store, &query, &runtime_status);

    var create = try handler.handle(.{
        .method = .put,
        .path = "/tables/docs",
        .body = "{\"created_at_ns\":123,\"schema\":{\"version\":1,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"body\":{\"type\":\"string\"}}}}}},\"indexes\":{\"semantic_idx\":{\"type\":\"embeddings\",\"dimension\":3}}}",
    });
    defer create.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 201), create.status);

    var ingest = try handler.handle(.{
        .method = .put,
        .path = "/tables/docs/ingest-batch",
        .body =
        \\{"timestamp_ns":456,"mutations":[{"kind":"upsert","doc_id":"doc-a","document":{"body":"alpha","_embeddings":{"semantic_idx":[1,0,0]}}}]}
        ,
    });
    defer ingest.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 202), ingest.status);

    var build = try handler.handle(.{
        .method = .post,
        .path = "/internal/v1/tables/docs/build",
    });
    defer build.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 202), build.status);

    var update = try handler.handle(.{
        .method = .put,
        .path = "/tables/docs",
        .body =
        \\{"schema":{"version":2,"document_schemas":{"doc":{"schema":{"type":"object","properties":{"body":{"type":"string"},"title":{"type":"string"}}}}}},"read_schema":{"version":1,"document_schemas":{"doc":{"schema":{"type":"object","properties":{"body":{"type":"string"}}}}}},"indexes":{"full_text_index_v0":{"type":"full_text"},"full_text_index_v1":{"type":"full_text"},"semantic_idx":{"type":"embeddings","dimension":3,"distance_metric":"inner_product"}}}
        ,
    });
    defer update.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), update.status);

    var build_status = try handler.handle(.{
        .method = .get,
        .path = "/internal/v1/tables/docs/build-status",
    });
    defer build_status.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), build_status.status);
    var parsed_build_status = try parseJsonTestBody(api_types.TableBuildStatus, alloc, build_status.body);
    defer parsed_build_status.deinit();
    try std.testing.expectEqual(@as(usize, 2), parsed_build_status.value.full_text_index_actions.len);
    try std.testing.expectEqual(@as(usize, 1), parsed_build_status.value.vector_index_actions.len);
    try std.testing.expectEqualStrings("semantic_idx", parsed_build_status.value.vector_index_actions[0].name);
    try std.testing.expectEqual(catalog_types.ArtifactPublicationAction.rebuild, parsed_build_status.value.vector_index_actions[0].action);

    var republish = try handler.handle(.{
        .method = .post,
        .path = "/internal/v1/tables/docs/build",
    });
    defer republish.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 202), republish.status);
    var parsed_republish = try parseJsonTestBody(api_types.TableBuildResult, alloc, republish.body);
    defer parsed_republish.deinit();
    try std.testing.expect(parsed_republish.value.published);
    try std.testing.expectEqual(@as(u64, 2), parsed_republish.value.version);
    try std.testing.expectEqual(@as(u64, 1), parsed_republish.value.wal_end_lsn);

    var after_status = try handler.handle(.{
        .method = .get,
        .path = "/internal/v1/tables/docs/build-status",
    });
    defer after_status.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), after_status.status);
    var parsed_after_status = try parseJsonTestBody(api_types.TableBuildStatus, alloc, after_status.body);
    defer parsed_after_status.deinit();
    try std.testing.expect(!parsed_after_status.value.publish_recommended);
    try std.testing.expect(!parsed_after_status.value.head_republish_recommended);
    try std.testing.expectEqual(@as(u64, 2), parsed_after_status.value.head_version);
    try std.testing.expectEqual(@as(u64, 1), parsed_after_status.value.published_wal_end_lsn);
    try std.testing.expectEqual(@as(usize, 1), parsed_after_status.value.head_vector_index_actions.len);
    try std.testing.expectEqualStrings("semantic_idx", parsed_after_status.value.head_vector_index_actions[0].name);
    try std.testing.expectEqual(catalog_types.ArtifactPublicationAction.rebuild, parsed_after_status.value.head_vector_index_actions[0].action);

    var semantic_index = try handler.handle(.{
        .method = .get,
        .path = "/tables/docs/indexes/semantic_idx",
    });
    defer semantic_index.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), semantic_index.status);
    var parsed_semantic_index = try parseServerlessIndexStatusTestResponse(alloc, semantic_index.body, "semantic_idx");
    defer parsed_semantic_index.deinit();
    try std.testing.expectEqualStrings("rebuild", parsed_semantic_index.value.status.head_publication_action.?);
    try std.testing.expectEqual(@as(?bool, false), parsed_semantic_index.value.status.materialization_blocked);

    var before_partial = (try catalog.getTableAlloc(alloc, "docs")).?;
    defer before_partial.deinit(alloc);
    var partial = try handler.handle(.{ .method = .put, .path = "/tables/docs", .body = "{\"schema\":{\"version\":3}}" });
    defer partial.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), partial.status);
    var after_partial = (try catalog.getTableAlloc(alloc, "docs")).?;
    defer after_partial.deinit(alloc);
    try std.testing.expectEqualStrings(before_partial.indexes_json, after_partial.indexes_json);

    // Retained unsupported metadata must return an actionable capability error,
    // not mutate the table or silently discard its indexes during a partial PUT.
    try std.testing.expect(try catalog_store.setTableDefinition("docs", "{}", "{\"storage_mode\":\"relational\"}", after_partial.indexes_json));
    var unavailable = try handler.handle(.{ .method = .put, .path = "/tables/docs", .body = "{\"schema\":{\"version\":4}}" });
    defer unavailable.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 405), unavailable.status);
    var unchanged = (try catalog.getTableAlloc(alloc, "docs")).?;
    defer unchanged.deinit(alloc);
    try std.testing.expectEqualStrings("{}", unchanged.schema_json);
    var refused = try handler.handle(.{ .method = .put, .path = "/tables/unsupported", .body = "{\"schema\":{\"storage_mode\":\"relational\"}}" });
    defer refused.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 405), refused.status);
    try std.testing.expect((try catalog.getTableAlloc(alloc, "unsupported")) == null);
}

test "http handler query publication exposes vector compaction targets" {
    const alloc = std.testing.allocator;

    var artifact_root_buf: [256]u8 = undefined;
    var manifest_root_buf: [256]u8 = undefined;
    var wal_root_buf: [256]u8 = undefined;
    var catalog_root_buf: [256]u8 = undefined;
    const artifact_root = tmpPath(&artifact_root_buf, "artifacts-table-http-vector-compaction");
    const manifest_root = tmpPath(&manifest_root_buf, "manifests-table-http-vector-compaction");
    const wal_root = tmpPath(&wal_root_buf, "wal-table-http-vector-compaction");
    const catalog_root = tmpPath(&catalog_root_buf, "catalog-table-http-vector-compaction");
    defer cleanupTmp(artifact_root);
    defer cleanupTmp(manifest_root);
    defer cleanupTmp(wal_root);
    defer cleanupTmp(catalog_root);

    var fs_artifacts = try @import("../artifacts/mod.zig").FsStore.init(alloc, std.mem.span(artifact_root));
    var artifact_store = fs_artifacts.artifactStore();
    defer artifact_store.deinit();

    var fs_manifests = try manifest_mod.FsStore.init(alloc, std.mem.span(manifest_root));
    var manifest_store = fs_manifests.manifestStore();
    defer manifest_store.deinit();

    var fs_progress = try @import("../catalog/fs_progress_store.zig").FsProgressStore.init(alloc, std.mem.span(manifest_root));
    var progress_store = fs_progress.progressStore();
    defer progress_store.deinit();

    var fs_wal = try @import("../wal/mod.zig").FsStore.init(alloc, std.mem.span(wal_root));
    var wal_store = fs_wal.walStore();
    defer wal_store.deinit();

    var fs_catalog = try @import("../catalog/fs_store.zig").FsStore.init(alloc, std.mem.span(catalog_root));
    var catalog_store = fs_catalog.catalogStore();
    defer catalog_store.deinit();

    var builder = build_mod.Builder.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store);
    var api = api_service.Service.init(alloc, &wal_store, &builder);
    var catalog = catalog_mod.CatalogService.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store, &builder, &catalog_store);
    defer catalog.deinit();
    var query = query_mod.QueryRuntime.init(alloc, &artifact_store, &manifest_store, &progress_store);
    defer query.deinit();
    var runtime_status = api_types.RuntimeStatusResult{
        .role = .combined,
        .tick_interval_ms = 1,
        .validated = true,
        .targets = try alloc.alloc(api_types.RuntimeStorageTarget, 0),
    };
    defer runtime_status.deinit(alloc);
    var handler = HttpHandler.init(alloc, &api, &catalog, &manifest_store, &progress_store, &query, &runtime_status);

    var create = try handler.handle(.{
        .method = .put,
        .path = "/tables/docs",
        .body = "{\"created_at_ns\":123,\"policy\":{\"vector_compaction_max_cluster_imbalance\":0.0,\"vector_compaction_max_distance_span\":0.0},\"schema\":{\"default_type\":\"doc\"},\"indexes\":{\"semantic_idx\":{\"type\":\"embeddings\",\"dimension\":2}}}",
    });
    defer create.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 201), create.status);

    const ingest_body =
        \\{"timestamp_ns":456,"mutations":[
        \\{"kind":"upsert","doc_id":"doc-a","document":{"body":"alpha","embedding":[0,0]}},
        \\{"kind":"upsert","doc_id":"doc-b","document":{"body":"bravo","embedding":[10,0]}},
        \\{"kind":"upsert","doc_id":"doc-c","document":{"body":"charlie","embedding":[0,10]}},
        \\{"kind":"upsert","doc_id":"doc-d","document":{"body":"delta","embedding":[10,10]}}
        \\]}
    ;
    var ingest = try handler.handle(.{
        .method = .put,
        .path = "/tables/docs/ingest-batch",
        .body = ingest_body,
    });
    defer ingest.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 202), ingest.status);

    var build = try handler.handle(.{
        .method = .post,
        .path = "/internal/v1/tables/docs/build",
    });
    defer build.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 202), build.status);

    var build_status = try handler.handle(.{
        .method = .get,
        .path = "/internal/v1/tables/docs/build-status",
    });
    defer build_status.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), build_status.status);
    var parsed_build_status = try parseJsonTestBody(api_types.TableBuildStatus, alloc, build_status.body);
    defer parsed_build_status.deinit();
    try std.testing.expectEqualStrings("docs", parsed_build_status.value.table_name);
    try std.testing.expectEqualStrings("semantic_idx", parsed_build_status.value.vector_compaction_driver_index_name.?);
    try std.testing.expectEqual(shared_vector.default_distance_metric, parsed_build_status.value.vector_compaction_distance_metric.?);
    try std.testing.expectEqual(@as(bool, true), parsed_build_status.value.compaction_recommended);
    try std.testing.expectEqual(@as(bool, false), parsed_build_status.value.mutation_tail_compaction_recommended);
    try std.testing.expectEqual(@as(bool, true), parsed_build_status.value.vector_compaction_recommended);

    var query_published = try handler.handle(.{
        .method = .get,
        .path = "/tables/docs/query/published",
    });
    defer query_published.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), query_published.status);
    var parsed_query_published = try parseJsonTestBody(query_types.TableQueryResult, alloc, query_published.body);
    defer parsed_query_published.deinit();
    try std.testing.expectEqualStrings("semantic_idx", parsed_query_published.value.publication.vector_compaction_driver_index_name.?);
    try std.testing.expectEqual(@as(bool, false), parsed_query_published.value.publication.mutation_tail_compaction_recommended);
    try std.testing.expectEqual(shared_vector.default_distance_metric, parsed_query_published.value.publication.vector_distance_metric.?);
    try std.testing.expectEqual(@as(bool, true), parsed_query_published.value.publication.vector_compaction_recommended);
    try std.testing.expect(parsed_query_published.value.publication.vector_cluster_count != null);
    try std.testing.expect(parsed_query_published.value.publication.vector_base_probe_count != null);
    try std.testing.expect(parsed_query_published.value.publication.vector_shortlist_multiplier != null);
    try std.testing.expect(parsed_query_published.value.publication.vector_cluster_imbalance != null);
    try std.testing.expect(parsed_query_published.value.publication.vector_cluster_distance_span_max != null);
    try std.testing.expect(parsed_query_published.value.publication.vector_target_cluster_count != null);
    try std.testing.expect(parsed_query_published.value.publication.vector_target_base_probe_count != null);
    try std.testing.expect(parsed_query_published.value.publication.vector_target_shortlist_multiplier != null);

    var semantic_index = try handler.handle(.{
        .method = .get,
        .path = "/tables/docs/indexes/semantic_idx",
    });
    defer semantic_index.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), semantic_index.status);
    var parsed_semantic_index = try parseServerlessIndexStatusTestResponse(alloc, semantic_index.body, "semantic_idx");
    defer parsed_semantic_index.deinit();
    try std.testing.expectEqual(@as(?bool, true), parsed_semantic_index.value.status.vector_compaction_driver);
    try std.testing.expectEqualStrings(@tagName(shared_vector.default_distance_metric), parsed_semantic_index.value.status.vector_distance_metric.?);
    try std.testing.expectEqual(@as(?bool, true), parsed_semantic_index.value.status.vector_compaction_recommended);
    try std.testing.expect(parsed_semantic_index.value.status.vector_cluster_count != null);
    try std.testing.expect(parsed_semantic_index.value.status.vector_base_probe_count != null);
    try std.testing.expect(parsed_semantic_index.value.status.vector_shortlist_multiplier != null);
    try std.testing.expect(parsed_semantic_index.value.status.vector_cluster_imbalance != null);
    try std.testing.expect(parsed_semantic_index.value.status.vector_cluster_distance_span_max != null);
    try std.testing.expect(parsed_semantic_index.value.status.vector_target_cluster_count != null);
}

test "http handler resolves table routes through persisted serving namespace mappings" {
    const alloc = std.testing.allocator;

    var artifact_root_buf: [256]u8 = undefined;
    var manifest_root_buf: [256]u8 = undefined;
    var wal_root_buf: [256]u8 = undefined;
    var catalog_root_buf: [256]u8 = undefined;
    const artifact_root = tmpPath(&artifact_root_buf, "artifacts-table-mapped");
    const manifest_root = tmpPath(&manifest_root_buf, "manifests-table-mapped");
    const wal_root = tmpPath(&wal_root_buf, "wal-table-mapped");
    const catalog_root = tmpPath(&catalog_root_buf, "catalog-table-mapped");
    defer cleanupTmp(artifact_root);
    defer cleanupTmp(manifest_root);
    defer cleanupTmp(wal_root);
    defer cleanupTmp(catalog_root);

    var fs_artifacts = try @import("../artifacts/mod.zig").FsStore.init(alloc, std.mem.span(artifact_root));
    var artifact_store = fs_artifacts.artifactStore();
    defer artifact_store.deinit();

    var fs_manifests = try manifest_mod.FsStore.init(alloc, std.mem.span(manifest_root));
    var manifest_store = fs_manifests.manifestStore();
    defer manifest_store.deinit();

    var fs_progress = try @import("../catalog/fs_progress_store.zig").FsProgressStore.init(alloc, std.mem.span(manifest_root));
    var progress_store = fs_progress.progressStore();
    defer progress_store.deinit();

    var fs_wal = try @import("../wal/mod.zig").FsStore.init(alloc, std.mem.span(wal_root));
    var wal_store = fs_wal.walStore();
    defer wal_store.deinit();

    var fs_catalog = try @import("../catalog/fs_store.zig").FsStore.init(alloc, std.mem.span(catalog_root));
    var catalog_store = fs_catalog.catalogStore();
    defer catalog_store.deinit();

    try std.testing.expect(try catalog_store.ensureTable("docs", "docs-serving", 100, .{
        .default_query_view = .published,
    }, "", "", "{}"));

    var builder = build_mod.Builder.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store);
    var api = api_service.Service.init(alloc, &wal_store, &builder);
    var catalog = catalog_mod.CatalogService.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store, &builder, &catalog_store);
    defer catalog.deinit();
    var query = query_mod.QueryRuntime.init(alloc, &artifact_store, &manifest_store, &progress_store);
    defer query.deinit();
    var runtime_status = api_types.RuntimeStatusResult{
        .role = .combined,
        .tick_interval_ms = 1,
        .validated = true,
        .targets = try alloc.alloc(api_types.RuntimeStorageTarget, 0),
    };
    defer runtime_status.deinit(alloc);
    var handler = HttpHandler.init(alloc, &api, &catalog, &manifest_store, &progress_store, &query, &runtime_status);

    var invalid_ingest = try handler.handle(.{
        .method = .put,
        .path = "/tables/docs/ingest-batch",
        .body =
        \\{"timestamp_ns":456,"mutations":[{"kind":"upsert","doc_id":"doc-a","document":"alpha"}]}
        ,
    });
    defer invalid_ingest.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 400), invalid_ingest.status);
    try std.testing.expectEqualStrings(
        "upserts require an object document and deletes must omit document",
        invalid_ingest.body,
    );

    var malformed_ingest = try handler.handle(.{
        .method = .put,
        .path = "/tables/docs/ingest-batch",
        .body = "[]",
    });
    defer malformed_ingest.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 400), malformed_ingest.status);
    try std.testing.expectEqualStrings("invalid ingest request", malformed_ingest.body);

    var ingest = try handler.handle(.{
        .method = .put,
        .path = "/tables/docs/ingest-batch",
        .body =
        \\{"timestamp_ns":456,"mutations":[{"kind":"upsert","doc_id":"doc-a","document":{"body":"alpha"}}]}
        ,
    });
    defer ingest.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 202), ingest.status);
    var parsed_ingest = try parseJsonTestBody(api_types.TableIngestBatchResult, alloc, ingest.body);
    defer parsed_ingest.deinit();
    try std.testing.expectEqualStrings("docs", parsed_ingest.value.table_name);

    var build = try handler.handle(.{
        .method = .post,
        .path = "/internal/v1/tables/docs/build",
    });
    defer build.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 202), build.status);
    var parsed_build = try parseJsonTestBody(api_types.TableBuildResult, alloc, build.body);
    defer parsed_build.deinit();
    try std.testing.expectEqualStrings("docs", parsed_build.value.table_name);

    var query_published = try handler.handle(.{
        .method = .get,
        .path = "/tables/docs/query/published",
    });
    defer query_published.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), query_published.status);
    var parsed_query_published = try parseJsonTestBody(query_types.TableQueryResult, alloc, query_published.body);
    defer parsed_query_published.deinit();
    try std.testing.expectEqualStrings("docs", parsed_query_published.value.table_name);
    try std.testing.expectEqual(@as(usize, 1), parsed_query_published.value.documents.len);
    try std.testing.expectEqualStrings("doc-a", parsed_query_published.value.documents[0].doc_id);
}

test "http handler accepts named enrichment seeds on serverless table batches" {
    const alloc = std.testing.allocator;
    var artifact_root_buf: [256]u8 = undefined;
    var manifest_root_buf: [256]u8 = undefined;
    var wal_root_buf: [256]u8 = undefined;
    var catalog_root_buf: [256]u8 = undefined;
    const artifact_root = tmpPath(&artifact_root_buf, "artifacts-named-seeds");
    const manifest_root = tmpPath(&manifest_root_buf, "manifests-named-seeds");
    const wal_root = tmpPath(&wal_root_buf, "wal-named-seeds");
    const catalog_root = tmpPath(&catalog_root_buf, "catalog-named-seeds");
    defer cleanupTmp(artifact_root);
    defer cleanupTmp(manifest_root);
    defer cleanupTmp(wal_root);
    defer cleanupTmp(catalog_root);
    var fs_artifacts = try @import("../artifacts/mod.zig").FsStore.init(alloc, std.mem.span(artifact_root));
    var artifact_store = fs_artifacts.artifactStore();
    defer artifact_store.deinit();
    var fs_manifests = try manifest_mod.FsStore.init(alloc, std.mem.span(manifest_root));
    var manifest_store = fs_manifests.manifestStore();
    defer manifest_store.deinit();
    var fs_progress = try @import("../catalog/fs_progress_store.zig").FsProgressStore.init(alloc, std.mem.span(manifest_root));
    var progress_store = fs_progress.progressStore();
    defer progress_store.deinit();
    var fs_wal = try @import("../wal/mod.zig").FsStore.init(alloc, std.mem.span(wal_root));
    var wal_store = fs_wal.walStore();
    defer wal_store.deinit();
    var fs_catalog = try @import("../catalog/fs_store.zig").FsStore.init(alloc, std.mem.span(catalog_root));
    var catalog_store = fs_catalog.catalogStore();
    defer catalog_store.deinit();
    var builder = build_mod.Builder.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store);
    var api = api_service.Service.init(alloc, &wal_store, &builder);
    var catalog = catalog_mod.CatalogService.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store, &builder, &catalog_store);
    defer catalog.deinit();
    var query = query_mod.QueryRuntime.init(alloc, &artifact_store, &manifest_store, &progress_store);
    defer query.deinit();
    var runtime_status = api_types.RuntimeStatusResult{ .role = .combined, .tick_interval_ms = 1, .validated = true, .targets = try alloc.alloc(api_types.RuntimeStorageTarget, 0) };
    defer runtime_status.deinit(alloc);
    var handler = HttpHandler.init(alloc, &api, &catalog, &manifest_store, &progress_store, &query, &runtime_status);

    var plain = try handler.handle(.{ .method = .put, .path = "/tables/plain", .body = "{\"created_at_ns\":1}" });
    defer plain.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 201), plain.status);
    // Without declarations, seed members fail instead of landing as JSON.
    var undeclared = try handler.handle(.{ .method = .post, .path = "/tables/plain/batch", .body = "{\"inserts\":{\"doc:a\":{\"body\":\"x\",\"_artifacts\":{\"notes\":{\"value\":\"n\"}}}}}" });
    defer undeclared.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 400), undeclared.status);

    var create = try handler.handle(.{ .method = .put, .path = "/tables/docs", .body =
        \\{"created_at_ns":2,"indexes":{"enrichments":[{"name":"notes","kind":"asset","content_type":"text/plain"},{"name":"passages","kind":"chunk","field":"body","chunk_size":64}]}}
    });
    defer create.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 201), create.status);
    var preview = try handler.handle(.{ .method = .post, .path = "/tables/docs/batch", .body =
        \\{"validate\u005fonly":true,"inserts":{"preview":{"_artifacts":{"notes":{"value":"proposed"}}}}}
    });
    defer preview.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), preview.status);
    try std.testing.expect(std.mem.indexOf(u8, preview.body, "\"outcome\":\"accepted\"") != null);
    var absent = try handler.handle(.{ .method = .get, .path = "/tables/docs/lookup/preview" });
    defer absent.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 404), absent.status);
    var seeded = try handler.handle(.{ .method = .post, .path = "/tables/docs/batch", .body =
        \\{"inserts":{"doc:a":{"body":"alpha beta","_artifacts":{"notes":{"value":"n"}},"_chunks":{"passages":[{"_chunk_id":0,"_content":"alpha beta"}]}}}}
    });
    defer seeded.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 201), seeded.status);
    try std.testing.expect(std.mem.indexOf(u8, seeded.body, "\"seeds\":[") != null);
    try std.testing.expect(std.mem.indexOf(u8, seeded.body, "\"name\":\"passages\",\"outcome\":\"accepted\"") != null);

    // An unrelated edit keeps both outputs; a seed transform replaces the
    // external note without expected_version.
    var edited = try handler.handle(.{ .method = .post, .path = "/tables/docs/batch", .body =
        \\{"inserts":{"doc:a":{"body":"alpha beta","title":"t"}},"transforms":[]}
    });
    defer edited.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 201), edited.status);
    var transformed = try handler.handle(.{ .method = .post, .path = "/tables/docs/batch", .body =
        \\{"transforms":[{"key":"doc:a","operations":[{"op":"$set","path":"_artifacts.notes","value":{"value":"edited"}}]}]}
    });
    defer transformed.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 201), transformed.status);
    try std.testing.expect(std.mem.indexOf(u8, transformed.body, "\"name\":\"notes\",\"outcome\":\"replaced\"") != null);

    const namespace = try catalog.resolveTableNamespaceAlloc("docs");
    defer alloc.free(namespace);
    const latest = try handler.allocLatestDocumentsAlloc(namespace);
    defer query_materializer.freeDocuments(alloc, latest);
    const stored = findMaterializedDocumentBody(latest, "doc:a").?;
    for ([_][]const u8{ "alpha beta", "\"title\":\"t\"", "edited", "\"_chunk_id\":0", "\"origin\":\"seeded\"" }) |expected| {
        if (std.mem.indexOf(u8, stored, expected) == null) {
            std.debug.print("stored {s} lacks {s}\n", .{ stored, expected });
            return error.TestUnexpectedResult;
        }
    }

    for ([_]bool{ false, true }) |upsert| {
        const absent_body = try std.fmt.allocPrint(alloc,
            \\{{"transforms":[{{"key":"doc:none","upsert":{},"operations":[{{"op":"$set","path":"_artifacts.notes","value":{{"value":"orphan"}}}}]}}]}}
        , .{upsert});
        defer alloc.free(absent_body);
        var absent_seed = try handler.handle(.{ .method = .post, .path = "/tables/docs/batch", .body = absent_body });
        defer absent_seed.deinit(alloc);
        try std.testing.expectEqual(@as(u16, 400), absent_seed.status);
    }

    // A seed-only transform of an output with an input binds to a version.
    var looked_up = try handler.handle(.{ .method = .get, .path = "/tables/docs/lookup/doc:a" });
    defer looked_up.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), looked_up.status);
    const version = looked_up.version.?;
    try std.testing.expect(std.mem.indexOf(u8, looked_up.body, "\"title\":\"t\"") != null);
    var missing = try handler.handle(.{ .method = .get, .path = "/tables/docs/lookup/doc:none" });
    defer missing.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 404), missing.status);
    const seed_chunks = "{{\"transforms\":[{{\"key\":\"doc:a\",{s}\"operations\":[{{\"op\":\"$set\",\"path\":\"_chunks.passages\",\"value\":[{{\"_chunk_id\":0,\"_content\":\"alpha\"}}]}}]}}]}}";
    const unbound_body = try std.fmt.allocPrint(alloc, seed_chunks, .{""});
    defer alloc.free(unbound_body);
    var unbound = try handler.handle(.{ .method = .post, .path = "/tables/docs/batch", .body = unbound_body });
    defer unbound.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 400), unbound.status);
    const stale_precondition = try std.fmt.allocPrint(alloc, "\"expected_version\":\"{d}\",", .{version + 100});
    defer alloc.free(stale_precondition);
    const stale_body = try std.fmt.allocPrint(alloc, seed_chunks, .{stale_precondition});
    defer alloc.free(stale_body);
    var stale = try handler.handle(.{ .method = .post, .path = "/tables/docs/batch", .body = stale_body });
    defer stale.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 409), stale.status);
    const precondition = try std.fmt.allocPrint(alloc, "\"expected_version\":\"{d}\",", .{version});
    defer alloc.free(precondition);
    const replacing = try std.fmt.allocPrint(alloc, seed_chunks, .{precondition});
    defer alloc.free(replacing);
    const bound_body = try std.fmt.allocPrint(alloc, "{{\"seed_conflict\":\"replace\",{s}", .{replacing[1..]});
    defer alloc.free(bound_body);
    var bound = try handler.handle(.{ .method = .post, .path = "/tables/docs/batch", .body = bound_body });
    defer bound.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 201), bound.status);
    if (std.mem.indexOf(u8, bound.body, "\"name\":\"passages\",\"outcome\":\"replaced\"") == null) {
        std.debug.print("bound {s}\n", .{bound.body});
        return error.TestUnexpectedResult;
    }
    var relooked = try handler.handle(.{ .method = .get, .path = "/tables/docs/lookup/doc:a" });
    defer relooked.deinit(alloc);
    try std.testing.expect(relooked.version.? > version);

    // Counts read the published HEAD: nothing before publication.
    var unpublished = try handler.handle(.{ .method = .post, .path = "/tables/docs/enrichments/counts" });
    defer unpublished.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), unpublished.status);
    try std.testing.expect(std.mem.indexOf(u8, unpublished.body, "\"head_version\":0,\"documents\":0") != null);
    var build = try catalog.buildTable("docs");
    defer build.deinit(alloc);
    var counts = try handler.handle(.{ .method = .post, .path = "/tables/docs/enrichments/counts", .body = "{\"limit\":10}" });
    defer counts.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), counts.status);
    for ([_][]const u8{ "\"documents\":1,\"next\":null,\"pending_documents\":0", "{\"name\":\"passages\",\"kind\":\"chunk\",\"seeded\":1,\"generated\":0,\"external\":0,\"pending\":0,\"failed\":0}" }) |expected| {
        if (std.mem.indexOf(u8, counts.body, expected) == null) {
            std.debug.print("counts {s} lack {s}\n", .{ counts.body, expected });
            return error.TestUnexpectedResult;
        }
    }
    var invalid = try handler.handle(.{ .method = .post, .path = "/tables/docs/enrichments/counts", .body = "{\"limit\":0}" });
    defer invalid.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 400), invalid.status);
}

test "http handler honors public serverless sync levels on table batch writes" {
    const alloc = std.testing.allocator;

    var artifact_root_buf: [256]u8 = undefined;
    var manifest_root_buf: [256]u8 = undefined;
    var wal_root_buf: [256]u8 = undefined;
    var catalog_root_buf: [256]u8 = undefined;
    const artifact_root = tmpPath(&artifact_root_buf, "artifacts-table-sync-levels");
    const manifest_root = tmpPath(&manifest_root_buf, "manifests-table-sync-levels");
    const wal_root = tmpPath(&wal_root_buf, "wal-table-sync-levels");
    const catalog_root = tmpPath(&catalog_root_buf, "catalog-table-sync-levels");
    defer cleanupTmp(artifact_root);
    defer cleanupTmp(manifest_root);
    defer cleanupTmp(wal_root);
    defer cleanupTmp(catalog_root);

    var fs_artifacts = try @import("../artifacts/mod.zig").FsStore.init(alloc, std.mem.span(artifact_root));
    var artifact_store = fs_artifacts.artifactStore();
    defer artifact_store.deinit();

    var fs_manifests = try manifest_mod.FsStore.init(alloc, std.mem.span(manifest_root));
    var manifest_store = fs_manifests.manifestStore();
    defer manifest_store.deinit();

    const ContendedProgress = struct {
        const FsProgressStore = @import("../catalog/fs_progress_store.zig").FsProgressStore;
        const Lease = build_mod.work_lease;

        fs: FsProgressStore,
        lease_vtable: Lease.Provider.VTable = undefined,
        denied_acquisitions: usize = 0,

        fn leaseProvider(ptr: *anyopaque) Lease.Provider {
            const fs: *FsProgressStore = @ptrCast(@alignCast(ptr));
            const self: *@This() = @fieldParentPtr("fs", fs);
            return .{ .ptr = ptr, .vtable = &self.lease_vtable };
        }

        fn acquire(ptr: *anyopaque, namespace: []const u8, owner: []const u8, now: u64, ttl: u64) !?Lease.Acquisition {
            const fs: *FsProgressStore = @ptrCast(@alignCast(ptr));
            const self: *@This() = @fieldParentPtr("fs", fs);
            if (self.denied_acquisitions > 0) {
                self.denied_acquisitions -= 1;
                return null;
            }
            var base = fs.progressStore();
            const provider = try base.workLeaseProvider();
            return provider.acquire(namespace, owner, now, ttl);
        }
    };
    var progress_fixture = ContendedProgress{
        .fs = try ContendedProgress.FsProgressStore.init(alloc, std.mem.span(manifest_root)),
    };
    var progress_store = progress_fixture.fs.progressStore();
    defer progress_store.deinit();
    progress_fixture.lease_vtable = (try progress_store.workLeaseProvider()).vtable.*;
    progress_fixture.lease_vtable.acquire = ContendedProgress.acquire;
    var progress_vtable = progress_store.vtable.*;
    progress_vtable.work_lease_provider = ContendedProgress.leaseProvider;
    progress_store.vtable = &progress_vtable;

    var fs_wal = try @import("../wal/mod.zig").FsStore.init(alloc, std.mem.span(wal_root));
    var wal_store = fs_wal.walStore();
    defer wal_store.deinit();

    var fs_catalog = try @import("../catalog/fs_store.zig").FsStore.init(alloc, std.mem.span(catalog_root));
    var catalog_store = fs_catalog.catalogStore();
    defer catalog_store.deinit();

    var builder = build_mod.Builder.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store);
    var api = api_service.Service.init(alloc, &wal_store, &builder);
    var catalog = catalog_mod.CatalogService.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store, &builder, &catalog_store);
    defer catalog.deinit();
    var query = query_mod.QueryRuntime.init(alloc, &artifact_store, &manifest_store, &progress_store);
    defer query.deinit();
    var runtime_status = api_types.RuntimeStatusResult{
        .role = .combined,
        .tick_interval_ms = 1,
        .validated = true,
        .targets = try alloc.alloc(api_types.RuntimeStorageTarget, 0),
    };
    defer runtime_status.deinit(alloc);
    var handler = HttpHandler.init(alloc, &api, &catalog, &manifest_store, &progress_store, &query, &runtime_status);

    var create_docs = try handler.handle(.{
        .method = .put,
        .path = "/tables/docs",
        .body = "{\"created_at_ns\":123}",
    });
    defer create_docs.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 201), create_docs.status);

    // A background publisher owns the lease during the first two attempts.
    // The batch must wait for publication instead of returning repair_required.
    progress_fixture.denied_acquisitions = 2;
    var full_text_batch = try handler.handle(.{
        .method = .post,
        .path = "/tables/docs/batch",
        .body =
        \\{"inserts":{"doc:a":{"body":"alpha sync level"}},"sync_level":"full_text"}
        ,
    });
    defer full_text_batch.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 201), full_text_batch.status);
    try std.testing.expectEqual(@as(usize, 0), progress_fixture.denied_acquisitions);

    var search = try handler.handle(.{
        .method = .post,
        .path = "/tables/docs/query/search",
        .body = "{\"full_text_search\":{\"query\":\"body:alpha\"},\"limit\":5}",
    });
    defer search.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), search.status);
    var parsed_search = try parseJsonTestBody(query_types.TableQuerySearchResult, alloc, search.body);
    defer parsed_search.deinit();
    try std.testing.expectEqual(@as(usize, 1), parsed_search.value.hit_count);
    try std.testing.expectEqualStrings("doc:a", parsed_search.value.hits[0].doc_id);

    var create_enriched = try handler.handle(.{
        .method = .put,
        .path = "/tables/enriched",
        .body =
        \\{"created_at_ns":124,"policy":{"chunk_embeddings_enabled":true},"indexes":{"semantic_idx":{"type":"embeddings","dimension":3}}}
        ,
    });
    defer create_enriched.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 201), create_enriched.status);

    var unsupported = try handler.handle(.{
        .method = .post,
        .path = "/tables/enriched/batch",
        .body =
        \\{"inserts":{"doc:a":{"body":"alpha sync level","_embeddings":{"semantic_idx":[1,0,0]}}},"sync_level":"enrichments"}
        ,
    });
    defer unsupported.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 400), unsupported.status);
    try std.testing.expect(std.mem.indexOf(u8, unsupported.body, "unsupported sync_level") != null);
    try std.testing.expectEqual(@as(u64, 0), try wal_store.latestLsn("enriched"));
    var gated = try handler.handle(.{
        .method = .post,
        .path = "/tables/enriched/batch",
        .body = "{\"inserts\":{\"doc:gated\":{\"body\":\"must not commit\"}},\"commit_requires\":\"direct_enrichments\",\"sync_level\":\"write\"}",
    });
    defer gated.deinit(alloc);
    // Legacy filesystem WAL cannot provide a conditional atomic batch.
    try std.testing.expectEqual(@as(u16, 503), gated.status);
    try std.testing.expectEqual(@as(u64, 0), try wal_store.latestLsn("enriched"));
    var no_gate = try handler.handle(.{
        .method = .post,
        .path = "/tables/enriched/batch",
        .body = "{\"inserts\":{\"doc:none\":{\"body\":\"portable wait-only write\"}},\"commit_requires\":\"none\",\"sync_level\":\"write\"}",
    });
    defer no_gate.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 201), no_gate.status);
    try std.testing.expect((try wal_store.latestLsn("enriched")) > 0);
}

test "serverless full_index sync waits for enrichment and index publication" {
    var status = readyServerlessBuildStatusForSyncTest();
    try std.testing.expect(HttpHandler.tableSyncLevelSatisfied(.full_index, 10, status));
    try std.testing.expect(!HttpHandler.syncLevelNeedsBackgroundMaterialization(.full_text, status));
    try std.testing.expect(!HttpHandler.syncLevelNeedsBackgroundMaterialization(.full_index, status));

    status.chunk_preview_enabled = true;
    status.chunk_preview_complete = false;
    try std.testing.expect(HttpHandler.syncLevelNeedsBackgroundMaterialization(.full_text, status));
    try std.testing.expect(HttpHandler.syncLevelNeedsBackgroundMaterialization(.full_index, status));
    status.chunk_preview_enabled = false;
    status.chunk_preview_complete = true;

    status.enrichment_complete = false;
    try std.testing.expect(!HttpHandler.tableSyncLevelSatisfied(.full_index, 10, status));
    status.enrichment_complete = true;

    var full_text_rebuild = [_]catalog_types.FullTextIndexPublicationAction{.{
        .name = @constCast("full_text_index_v0"),
        .action = .rebuild,
    }};
    status.full_text_index_actions = full_text_rebuild[0..];
    try std.testing.expect(!HttpHandler.tableSyncLevelSatisfied(.full_index, 10, status));
    status.full_text_index_actions = &.{};

    var vector_rebuild = [_]catalog_types.NamedArtifactPublicationAction{.{
        .name = @constCast("semantic_idx"),
        .action = .rebuild,
    }};
    status.vector_index_actions = vector_rebuild[0..];
    try std.testing.expect(!HttpHandler.tableSyncLevelSatisfied(.full_index, 10, status));
    status.vector_index_actions = &.{};

    var sparse_rebuild = [_]catalog_types.NamedArtifactPublicationAction{.{
        .name = @constCast("sparse_idx"),
        .action = .rebuild,
    }};
    status.sparse_index_actions = sparse_rebuild[0..];
    try std.testing.expect(!HttpHandler.tableSyncLevelSatisfied(.full_index, 10, status));
    status.sparse_index_actions = &.{};

    var graph_rebuild = [_]catalog_types.NamedArtifactPublicationAction{.{
        .name = @constCast("graph_idx"),
        .action = .rebuild,
    }};
    status.graph_index_actions = graph_rebuild[0..];
    try std.testing.expect(!HttpHandler.tableSyncLevelSatisfied(.full_index, 10, status));
    status.graph_index_actions = &.{};

    status.pending_materialization_families.chunk_embeddings = true;
    try std.testing.expect(!HttpHandler.tableSyncLevelSatisfied(.full_index, 10, status));
    status.pending_materialization_families.chunk_embeddings = false;

    status.pending_materialization_families.rerank_terms = true;
    try std.testing.expect(!HttpHandler.tableSyncLevelSatisfied(.full_index, 10, status));
    status.pending_materialization_families.rerank_terms = false;

    status.artifact_actions.dense_vector = .rebuild;
    try std.testing.expect(!HttpHandler.tableSyncLevelSatisfied(.full_index, 10, status));
    status.artifact_actions.dense_vector = .reuse;

    status.graph_metrics_configured = 1;
    status.graph_metrics_pending = 1;
    try std.testing.expect(!HttpHandler.tableSyncLevelSatisfied(.full_index, 10, status));
    status.graph_metrics_pending = 0;
    status.graph_metrics_rejected = 1;
    try std.testing.expect(!HttpHandler.tableSyncLevelSatisfied(.full_index, 10, status));
    status.graph_metrics_rejected = 0;
    try std.testing.expect(HttpHandler.tableSyncLevelSatisfied(.full_index, 10, status));

    try std.testing.expect(!HttpHandler.tableSyncLevelSatisfied(.full_index, 11, status));
    try std.testing.expect(HttpHandler.tableSyncLevelSatisfied(.enrichments, 10, status));
}

test "serverless sync wait cancellation combines request cancellation and deadline" {
    var upstream_signal = std.atomic.Value(bool).init(false);
    const expired = SyncWaitCancellation{
        .upstream = CancellationToken.fromAtomic(&upstream_signal),
        .deadline_ns = 0,
    };
    try std.testing.expect(expired.token().isCancelled());

    const upstream_only = SyncWaitCancellation{
        .upstream = CancellationToken.fromAtomic(&upstream_signal),
        .deadline_ns = std.math.maxInt(u64),
    };
    try std.testing.expect(!upstream_only.token().isCancelled());
    upstream_signal.store(true, .release);
    try std.testing.expect(upstream_only.token().isCancelled());
}

test "serverless full_index graph metric preflight fails before commit" {
    var status = readyServerlessBuildStatusForSyncTest();
    status.graph_metrics_configured = 1;
    var handler: HttpHandler = undefined;
    try handler.preflightPublicTableBatchSyncLevel(.full_index, status);
    try handler.preflightPublicTableBatchSyncLevel(.write, status);

    status.graph_metrics_rejected = 1;
    try std.testing.expectError(
        error.GraphMetricMaterializationRejected,
        handler.preflightPublicTableBatchSyncLevel(.full_index, status),
    );
}

fn readyServerlessBuildStatusForSyncTest() catalog_types.BuildStatus {
    const ready_actions: catalog_types.ArtifactPublicationActions = .{
        .document_segment = .reuse,
        .full_text = .reuse,
        .dense_vector = .reuse,
        .sparse_vector = .reuse,
        .graph = .reuse,
    };
    return .{
        .namespace = @constCast("docs"),
        .published_search_sources = .{},
        .materialized_search_sources = .{},
        .materialized_derived_outputs = .{},
        .head_version = 1,
        .published_wal_end_lsn = 10,
        .latest_wal_lsn = 10,
        .freshness_lag_records = 0,
        .pending_records = 0,
        .next_version = 1,
        .publish_admitted = true,
        .max_pending_records = 128,
        .retained_versions = 1,
        .retained_artifacts = 1,
        .compaction_recommended = false,
        .mutation_tail_resolution = .none,
        .vector_compaction_driver_index_name = null,
        .vector_compaction_distance_metric = null,
        .vector_cluster_count = 0,
        .vector_target_cluster_count = null,
        .vector_base_probe_count = 0,
        .vector_target_base_probe_count = null,
        .vector_shortlist_multiplier = 0,
        .vector_target_shortlist_multiplier = null,
        .vector_cluster_imbalance = 0,
        .vector_cluster_distance_span_max = 0,
        .publish_recommended = false,
        .next_publish_reason = null,
        .head_document_publish_mode = null,
        .next_document_publish_mode = null,
        .document_base_version = 1,
        .document_lineage_versions = 1,
        .head_republish_recommended = false,
        .pending_materialization_rebuild = false,
        .pending_materialization_families = .{},
        .head_artifact_actions = ready_actions,
        .head_full_text_index_actions = &.{},
        .head_vector_index_actions = &.{},
        .head_sparse_index_actions = &.{},
        .head_graph_index_actions = &.{},
        .head_derived_output_actions = .{},
        .artifact_actions = ready_actions,
        .full_text_index_actions = &.{},
        .vector_index_actions = &.{},
        .sparse_index_actions = &.{},
        .graph_index_actions = &.{},
        .derived_output_actions = .{},
        .derived_output_resolutions = .{},
        .enrichment_enabled = false,
        .lexical_sparse_model_preference = .prefer_model,
        .lexical_sparse_complete = true,
        .chunk_preview_enabled = false,
        .chunk_preview_complete = true,
        .chunk_embeddings_enabled = false,
        .chunk_embeddings_model_preference = .prefer_model,
        .chunk_embeddings_complete = true,
        .rerank_terms_enabled = false,
        .rerank_terms_complete = true,
        .enrichment_failure_policy = .skip_document,
        .enrichment_active_stage = null,
        .enrichment_stage_source = null,
        .enrichment_stage_state = null,
        .enrichment_in_progress = false,
        .enrichment_complete = true,
        .enrichment_head_version = null,
        .enrichment_doc_offset = 0,
        .enrichment_total_document_count = 0,
        .enrichment_pending_document_count = 0,
        .enrichment_batch_size = 32,
        .enrichment_publish_min_pending_records = 16,
        .enrichment_pipeline_version = 1,
    };
}

test "serverless graph index status exposes rejected metric policy and blocker" {
    const alloc = std.testing.allocator;
    const status = readyServerlessBuildStatusForSyncTest();
    var metric_status = ServerlessGraphMetricStatus{
        .index_name = try alloc.dupe(u8, "graph_idx"),
        .metric_name = try alloc.dupe(u8, "pagerank"),
        .kind = .pagerank,
        .state = .rejected,
        .rejection_reason = .build_budget_exceeded,
        .config_fingerprint = 0x11,
        .materializer_fingerprint = 0x22,
        .published_generation = 7,
    };
    defer metric_status.deinit(alloc);
    const metric_statuses = [_]ServerlessGraphMetricStatus{metric_status};
    const encoded = (try encodeServerlessSingleIndexWithGraphMetricsAlloc(
        alloc,
        "{\"graph_idx\":{\"type\":\"graph\",\"metrics\":{\"pagerank\":{\"kind\":\"pagerank\"}}}}",
        "graph_idx",
        status,
        &metric_statuses,
    )).?;
    defer alloc.free(encoded);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, encoded, .{});
    defer parsed.deinit();
    const runtime = parsed.value.object.get("status").?.object;
    try std.testing.expect(runtime.get("materialization_blocked").?.bool);
    try std.testing.expectEqualStrings("graph_metric", runtime.get("materialization_blocker").?.string);
    const metric = runtime.get("graph_metrics").?.array.items[0].object;
    try std.testing.expectEqualStrings("rejected", metric.get("state").?.string);
    try std.testing.expectEqualStrings("build_budget_exceeded", metric.get("rejection_reason").?.string);
    try std.testing.expectEqualStrings("0000000000000022", metric.get("materializer_fingerprint").?.string);
}

test "serverless graph index status exposes disabled publication as terminal" {
    const alloc = std.testing.allocator;
    const status = readyServerlessBuildStatusForSyncTest();
    var metric_status = ServerlessGraphMetricStatus{
        .index_name = try alloc.dupe(u8, "graph_idx"),
        .metric_name = try alloc.dupe(u8, "pagerank"),
        .kind = .pagerank,
        .state = .unsupported,
        .config_fingerprint = 0x11,
    };
    defer metric_status.deinit(alloc);
    const metric_statuses = [_]ServerlessGraphMetricStatus{metric_status};
    const encoded = (try encodeServerlessSingleIndexWithGraphMetricsAlloc(
        alloc,
        "{\"graph_idx\":{\"type\":\"graph\",\"metrics\":{\"pagerank\":{\"kind\":\"pagerank\"}}}}",
        "graph_idx",
        status,
        &metric_statuses,
    )).?;
    defer alloc.free(encoded);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, encoded, .{});
    defer parsed.deinit();
    const metric = parsed.value.object.get("status").?.object.get("graph_metrics").?.array.items[0].object;
    try std.testing.expectEqualStrings("unsupported", metric.get("state").?.string);
    try std.testing.expectEqualStrings("graph_metric_publication_not_enabled", metric.get("unavailable_reason").?.string);
    try std.testing.expect(!metric.get("retryable").?.bool);
}

test "serverless http handler serves published graph query endpoints" {
    const alloc = std.testing.allocator;

    var artifact_root_buf: [256]u8 = undefined;
    var manifest_root_buf: [256]u8 = undefined;
    var wal_root_buf: [256]u8 = undefined;
    var catalog_root_buf: [256]u8 = undefined;
    const artifact_root = tmpPath(&artifact_root_buf, "artifacts-graph");
    const manifest_root = tmpPath(&manifest_root_buf, "manifests-graph");
    const wal_root = tmpPath(&wal_root_buf, "wal-graph");
    const catalog_root = tmpPath(&catalog_root_buf, "catalog-graph");
    defer cleanupTmp(artifact_root);
    defer cleanupTmp(manifest_root);
    defer cleanupTmp(wal_root);
    defer cleanupTmp(catalog_root);

    var fs_artifacts = try @import("../artifacts/mod.zig").FsStore.init(alloc, std.mem.span(artifact_root));
    var artifact_store = fs_artifacts.artifactStore();
    defer artifact_store.deinit();

    var fs_manifests = try manifest_mod.FsStore.init(alloc, std.mem.span(manifest_root));
    var manifest_store = fs_manifests.manifestStore();
    defer manifest_store.deinit();

    var fs_progress = try @import("../catalog/fs_progress_store.zig").FsProgressStore.init(alloc, std.mem.span(manifest_root));
    var progress_store = fs_progress.progressStore();
    defer progress_store.deinit();

    var fs_wal = try @import("../wal/mod.zig").FsStore.init(alloc, std.mem.span(wal_root));
    var wal_store = fs_wal.walStore();
    defer wal_store.deinit();

    var fs_catalog = try @import("../catalog/fs_store.zig").FsStore.init(alloc, std.mem.span(catalog_root));
    var catalog_store = fs_catalog.catalogStore();
    defer catalog_store.deinit();

    var builder = build_mod.Builder.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store);
    var api = api_service.Service.init(alloc, &wal_store, &builder);
    var catalog = catalog_mod.CatalogService.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store, &builder, &catalog_store);
    defer catalog.deinit();
    var query = query_mod.QueryRuntime.init(alloc, &artifact_store, &manifest_store, &progress_store);
    defer query.deinit();
    var runtime_status = api_types.RuntimeStatusResult{
        .role = .combined,
        .tick_interval_ms = 1,
        .validated = true,
        .targets = try alloc.alloc(api_types.RuntimeStorageTarget, 0),
    };
    defer runtime_status.deinit(alloc);
    var handler = HttpHandler.init(alloc, &api, &catalog, &manifest_store, &progress_store, &query, &runtime_status);

    var create = try handler.handle(.{
        .method = .put,
        .path = "/internal/v1/namespaces/docs",
        .body = "{\"created_at_ns\":100}",
    });
    defer create.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 201), create.status);

    var create_table = try handler.handle(.{
        .method = .put,
        .path = "/tables/docs",
        .body = "{\"created_at_ns\":100}",
    });
    defer create_table.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 201), create_table.status);

    var ingest = try handler.handle(.{
        .method = .put,
        .path = "/internal/v1/namespaces/docs/ingest-batch",
        .body =
        \\{"timestamp_ns":200,"mutations":[
        \\{"kind":"upsert","doc_id":"doc-a","body":"{\"title\":\"alpha\",\"text\":\"alpha\",\"graph_edges\":[{\"target\":\"doc-b\",\"edge_type\":\"cites\",\"weight\":1.5},{\"target\":\"doc-c\",\"edge_type\":\"related\",\"weight\":0.5}]}"},
        \\{"kind":"upsert","doc_id":"doc-b","body":"{\"title\":\"beta\",\"text\":\"beta\",\"graph_edges\":[{\"target\":\"doc-c\",\"edge_type\":\"cites\",\"weight\":2.0}]}"},
        \\{"kind":"upsert","doc_id":"doc-c","body":"{\"title\":\"gamma\",\"text\":\"gamma\"}"}
        \\]}
        ,
    });
    defer ingest.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 202), ingest.status);
    var parsed_ingest = try parseJsonTestBody(api_types.IngestBatchResult, alloc, ingest.body);
    defer parsed_ingest.deinit();
    try std.testing.expectEqualStrings("docs", parsed_ingest.value.namespace);
    try std.testing.expectEqual(@as(usize, 3), parsed_ingest.value.mutation_count);

    var build = try handler.handle(.{
        .method = .post,
        .path = "/internal/v1/namespaces/docs/build",
    });
    defer build.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 202), build.status);
    var parsed_build = try parseJsonTestBody(build_mod.BuildResult, alloc, build.body);
    defer parsed_build.deinit();
    try std.testing.expect(parsed_build.value.published);
    try std.testing.expectEqual(@as(u64, 1), parsed_build.value.version);

    var neighbors = try handler.handle(.{
        .method = .post,
        .path = "/internal/v1/namespaces/docs/query/graph/neighbors",
        .body = "{\"doc_id\":\"doc-a\",\"direction\":\"out\",\"limit\":10}",
    });
    defer neighbors.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), neighbors.status);
    var parsed_neighbors = try parseJsonTestBody(query_types.GraphNeighborsResult, alloc, neighbors.body);
    defer parsed_neighbors.deinit();
    try std.testing.expectEqual(@as(u64, 1), parsed_neighbors.value.version);
    try std.testing.expectEqualStrings("doc-a", parsed_neighbors.value.node_id);
    try std.testing.expectEqual(@as(usize, 2), parsed_neighbors.value.neighbor_count);
    try std.testing.expectEqual(@as(usize, 2), parsed_neighbors.value.neighbors.len);
    try std.testing.expectEqualStrings("doc-b", parsed_neighbors.value.neighbors[0].doc_id);
    try std.testing.expectEqualStrings("cites", parsed_neighbors.value.neighbors[0].edge_type);
    try std.testing.expectEqualStrings("doc-c", parsed_neighbors.value.neighbors[1].doc_id);
    try std.testing.expectEqualStrings("related", parsed_neighbors.value.neighbors[1].edge_type);

    var oversized_neighbors = try handler.handle(.{
        .method = .post,
        .path = "/internal/v1/namespaces/docs/query/graph/neighbors",
        .body = "{\"doc_id\":\"doc-a\",\"direction\":\"out\",\"limit\":100001}",
    });
    defer oversized_neighbors.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 422), oversized_neighbors.status);
    try std.testing.expectEqualStrings("graph neighbor query exceeds configured limits", oversized_neighbors.body);

    var version_neighbors = try handler.handle(.{
        .method = .post,
        .path = "/internal/v1/namespaces/docs/query/versions/1/graph/neighbors",
        .body = "{\"doc_id\":\"doc-a\",\"direction\":\"out\",\"edge_type\":\"cites\",\"limit\":10}",
    });
    defer version_neighbors.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), version_neighbors.status);
    var parsed_version_neighbors = try parseJsonTestBody(query_types.GraphNeighborsResult, alloc, version_neighbors.body);
    defer parsed_version_neighbors.deinit();
    try std.testing.expectEqual(@as(u64, 1), parsed_version_neighbors.value.version);
    try std.testing.expectEqualStrings("cites", parsed_version_neighbors.value.edge_type.?);
    try std.testing.expectEqual(@as(usize, 1), parsed_version_neighbors.value.neighbor_count);
    try std.testing.expectEqualStrings("doc-b", parsed_version_neighbors.value.neighbors[0].doc_id);

    var table_neighbors = try handler.handle(.{
        .method = .post,
        .path = "/tables/docs/query/graph/neighbors",
        .body = "{\"doc_id\":\"doc-a\",\"direction\":\"out\",\"limit\":10}",
    });
    defer table_neighbors.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), table_neighbors.status);
    var parsed_table_neighbors = try parseJsonTestBody(query_types.TableGraphNeighborsResult, alloc, table_neighbors.body);
    defer parsed_table_neighbors.deinit();
    try std.testing.expectEqualStrings("docs", parsed_table_neighbors.value.table_name);
    try std.testing.expectEqual(@as(usize, 2), parsed_table_neighbors.value.neighbor_count);

    var traverse = try handler.handle(.{
        .method = .post,
        .path = "/internal/v1/namespaces/docs/query/graph/traverse",
        .body = "{\"start_doc_id\":\"doc-a\",\"direction\":\"out\",\"edge_type\":\"cites\",\"max_depth\":2,\"limit\":10,\"include_start\":true}",
    });
    defer traverse.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), traverse.status);
    var parsed_traverse = try parseJsonTestBody(query_types.GraphTraverseResult, alloc, traverse.body);
    defer parsed_traverse.deinit();
    try std.testing.expectEqualStrings("doc-a", parsed_traverse.value.start_node_id);
    try std.testing.expectEqual(@as(usize, 3), parsed_traverse.value.node_count);
    try std.testing.expectEqual(@as(usize, 3), parsed_traverse.value.nodes.len);
    try std.testing.expectEqualStrings("doc-a", parsed_traverse.value.nodes[0].doc_id);
    try std.testing.expectEqualStrings("doc-b", parsed_traverse.value.nodes[1].doc_id);
    try std.testing.expectEqualStrings("doc-a", parsed_traverse.value.nodes[1].parent_doc_id.?);
    try std.testing.expectEqualStrings("doc-c", parsed_traverse.value.nodes[2].doc_id);
    try std.testing.expectEqualStrings("doc-b", parsed_traverse.value.nodes[2].parent_doc_id.?);
    try std.testing.expectEqualStrings("cites", parsed_traverse.value.nodes[2].via_edge_type.?);
    try std.testing.expectEqual(@as(usize, 3), parsed_traverse.value.nodes[2].path.?.len);
    try std.testing.expectEqualStrings("doc-c", parsed_traverse.value.nodes[2].path.?[2]);
    try std.testing.expect(parsed_traverse.value.nodes[2].edge_path != null);

    var oversized_traverse = try handler.handle(.{
        .method = .post,
        .path = "/internal/v1/namespaces/docs/query/graph/traverse",
        .body = "{\"start_doc_id\":\"doc-a\",\"direction\":\"out\",\"max_depth\":65,\"limit\":10}",
    });
    defer oversized_traverse.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 422), oversized_traverse.status);
    try std.testing.expectEqualStrings("graph traversal query exceeds configured limits", oversized_traverse.body);

    var table_traverse = try handler.handle(.{
        .method = .post,
        .path = "/tables/docs/query/graph/traverse",
        .body = "{\"start_doc_id\":\"doc-a\",\"direction\":\"out\",\"edge_type\":\"cites\",\"max_depth\":2,\"limit\":10,\"include_start\":true}",
    });
    defer table_traverse.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), table_traverse.status);
    var parsed_table_traverse = try parseJsonTestBody(query_types.TableGraphTraverseResult, alloc, table_traverse.body);
    defer parsed_table_traverse.deinit();
    try std.testing.expectEqualStrings("docs", parsed_table_traverse.value.table_name);
    try std.testing.expectEqual(@as(usize, 3), parsed_table_traverse.value.node_count);

    var version_traverse = try handler.handle(.{
        .method = .post,
        .path = "/internal/v1/namespaces/docs/query/versions/1/graph/traverse",
        .body = "{\"start_doc_id\":\"doc-a\",\"direction\":\"out\",\"edge_type\":\"cites\",\"max_depth\":2,\"limit\":10,\"include_start\":true}",
    });
    defer version_traverse.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), version_traverse.status);
    var parsed_version_traverse = try parseJsonTestBody(query_types.GraphTraverseResult, alloc, version_traverse.body);
    defer parsed_version_traverse.deinit();
    try std.testing.expectEqual(@as(u64, 1), parsed_version_traverse.value.version);
    try std.testing.expectEqual(@as(usize, 3), parsed_version_traverse.value.node_count);
    try std.testing.expectEqualStrings("doc-b", parsed_version_traverse.value.nodes[2].parent_doc_id.?);

    var shortest = try handler.handle(.{
        .method = .post,
        .path = "/internal/v1/namespaces/docs/query/graph/shortest-path",
        .body = "{\"start_doc_id\":\"doc-a\",\"end_doc_id\":\"doc-c\",\"direction\":\"out\",\"edge_type\":\"cites\",\"max_depth\":4}",
    });
    defer shortest.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), shortest.status);
    var parsed_shortest = try parseJsonTestBody(query_types.GraphShortestPathResult, alloc, shortest.body);
    defer parsed_shortest.deinit();
    try std.testing.expect(parsed_shortest.value.found);
    try std.testing.expectEqual(@as(?u32, 2), parsed_shortest.value.depth);
    try std.testing.expectEqualStrings("doc-a", parsed_shortest.value.start_node_id);
    try std.testing.expectEqualStrings("doc-c", parsed_shortest.value.end_node_id);
    try std.testing.expectEqual(@as(usize, 3), parsed_shortest.value.node_path.?.len);
    try std.testing.expectEqualStrings("doc-b", parsed_shortest.value.node_path.?[1]);
    try std.testing.expect(parsed_shortest.value.edge_path != null);
    try std.testing.expectEqualStrings("doc-b", parsed_shortest.value.edge_path.?[0].to_doc_id);
    try std.testing.expectEqualStrings("doc-c", parsed_shortest.value.edge_path.?[1].to_doc_id);
    try std.testing.expectEqualStrings("cites", parsed_shortest.value.edge_path.?[0].edge_type);

    var oversized_shortest = try handler.handle(.{
        .method = .post,
        .path = "/internal/v1/namespaces/docs/query/graph/shortest-path",
        .body = "{\"start_doc_id\":\"doc-a\",\"end_doc_id\":\"doc-c\",\"direction\":\"out\",\"max_depth\":65}",
    });
    defer oversized_shortest.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 422), oversized_shortest.status);
    try std.testing.expectEqualStrings("graph shortest-path query exceeds configured limits", oversized_shortest.body);

    var table_shortest = try handler.handle(.{
        .method = .post,
        .path = "/tables/docs/query/graph/shortest-path",
        .body = "{\"start_doc_id\":\"doc-a\",\"end_doc_id\":\"doc-c\",\"direction\":\"out\",\"edge_type\":\"cites\",\"max_depth\":4}",
    });
    defer table_shortest.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), table_shortest.status);
    var parsed_table_shortest = try parseJsonTestBody(query_types.TableGraphShortestPathResult, alloc, table_shortest.body);
    defer parsed_table_shortest.deinit();
    try std.testing.expectEqualStrings("docs", parsed_table_shortest.value.table_name);
    try std.testing.expect(parsed_table_shortest.value.found);

    var version_shortest = try handler.handle(.{
        .method = .post,
        .path = "/internal/v1/namespaces/docs/query/versions/1/graph/shortest-path",
        .body = "{\"start_doc_id\":\"doc-a\",\"end_doc_id\":\"doc-c\",\"direction\":\"out\",\"edge_type\":\"cites\",\"max_depth\":4}",
    });
    defer version_shortest.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), version_shortest.status);
    var parsed_version_shortest = try parseJsonTestBody(query_types.GraphShortestPathResult, alloc, version_shortest.body);
    defer parsed_version_shortest.deinit();
    try std.testing.expectEqual(@as(u64, 1), parsed_version_shortest.value.version);
    try std.testing.expect(parsed_version_shortest.value.found);
    try std.testing.expectEqual(@as(usize, 3), parsed_version_shortest.value.node_path.?.len);

    var from_search = try handler.handle(.{
        .method = .post,
        .path = "/tables/docs/query",
        .body =
        \\{"full_text_search":{"query":"alpha"},"graph_queries":{"neighbors_from_search":{"index":"graph_idx","traverse":{"start":{"result_ref":"$query_results","limit":1},"edge_types":["cites","related"],"max_depth":1}}},"limit":10}
        ,
    });
    defer from_search.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), from_search.status);
    var parsed_from_search = try parseJsonTestBody(metadata_openapi.QueryResponses, alloc, from_search.body);
    defer parsed_from_search.deinit();
    try std.testing.expectEqual(@as(usize, 1), parsed_from_search.value.responses.?.len);
    try std.testing.expectEqual(@as(u64, 1), parsed_from_search.value.responses.?[0].hits.?.total.?.value);
    const neighbors_from_search_result = parsed_from_search.value.responses.?[0].graph_results.?.map.get("neighbors_from_search").?;
    const neighbors_from_search = switch (neighbors_from_search_result) {
        .graph_nodes_result => |result| result,
        else => return error.TestUnexpectedResult,
    };
    try std.testing.expectEqual(@as(usize, 2), neighbors_from_search.nodes.len);
    try std.testing.expectEqualStrings("doc-b", neighbors_from_search.nodes[0].key);
    try std.testing.expectEqualStrings("doc-c", neighbors_from_search.nodes[1].key);

    // A seed is also a reachable endpoint. Keep both doc-a -> doc-b ->
    // doc-c and doc-b -> doc-c when paths are requested with node dedup.
    var overlapping = try handler.handle(.{ .method = .post, .path = "/tables/docs/query", .body =
        \\{"graph_queries":{"walk":{"index":"graph_idx","traverse":{"start":{"keys":["doc-a","doc-b"]},"edge_types":["cites"],"max_depth":2,"include_paths":true,"deduplicate_nodes":true}}}}
    });
    defer overlapping.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), overlapping.status);
    var parsed_overlapping = try parseJsonTestBody(metadata_openapi.QueryResponses, alloc, overlapping.body);
    defer parsed_overlapping.deinit();
    const overlapping_nodes = parsed_overlapping.value.responses.?[0].graph_results.?.map.get("walk").?.graph_nodes_result.nodes;
    try std.testing.expectEqual(@as(usize, 3), overlapping_nodes.len);
    try std.testing.expectEqualStrings("doc-a", overlapping_nodes[1].path.?[0].key);
    try std.testing.expectEqualStrings("doc-b", overlapping_nodes[2].path.?[0].key);

    // Exercise actual public admission and execution: rejected edges must not
    // enter traversal, path ranking, or MATCH, and literals remain lossless.
    const filtered_cases = [_]struct { body: []const u8, count: usize, path_len: usize = 0 }{
        .{ .body =
        \\{"graph_queries":{"filtered":{"index":"graph_idx","traverse":{"start":{"keys":["doc-a"]},"max_depth":1,"edge_filter":{"properties":[{"field":"/weight","op":"gt","value":1}]}}}}}
        , .count = 1, .path_len = 0 },
        .{ .body =
        \\{"graph_queries":{"filtered":{"index":"graph_idx","traverse":{"start":{"keys":["doc-a"]},"max_depth":1,"edge_filter":{"properties":[{"field":"/weight","op":"eq","value":1.5000000000000001}]}}}}}
        , .count = 0, .path_len = 0 },
        .{ .body =
        \\{"graph_queries":{"filtered":{"index":"graph_idx","shortest_path":{"from":{"key":"doc-a"},"to":{"key":"doc-c"},"edge_filter":{"properties":[{"field":"/weight","op":"gte","value":1}]},"objective":"min_weight_sum"}}}}
        , .count = 1, .path_len = 3 },
        .{ .body =
        \\{"graph_queries":{"filtered":{"index":"graph_idx","k_shortest_paths":{"from":{"key":"doc-a"},"to":{"key":"doc-c"},"edge_filter":{"properties":[{"field":"/weight","op":"gte","value":1}]},"k":2,"objective":"min_weight_sum"}}}}
        , .count = 1, .path_len = 3 },
        .{ .body =
        \\{"graph_queries":{"filtered":{"index":"graph_idx","shortest_path":{"from":{"key":"doc-a"},"to":{"key":"doc-c"},"edge_filter":{"properties":[{"field":"/weight","op":"gt","value":10000}]},"objective":"min_weight_sum"}}}}
        , .count = 0, .path_len = 0 },
        .{ .body =
        \\{"graph_queries":{"filtered":{"index":"graph_idx","k_shortest_paths":{"from":{"key":"doc-a"},"to":{"key":"doc-c"},"edge_filter":{"properties":[{"field":"/weight","op":"gt","value":10000}]},"k":2,"objective":"min_weight_sum"}}}}
        , .count = 0, .path_len = 0 },
        .{ .body =
        \\{"graph_queries":{"filtered":{"index":"graph_idx","match":{"anchor":"a","nodes":{"a":{"filter":{"ids":["doc-a"]}},"b":{}},"edges":[{"from":"a","to":"b","types":["cites"],"edge_filter":{"properties":[{"field":"/weight","op":"eq","value":1.5000000000000001}]}}]},"return":{"bindings":["a","b"],"limit":10}}}}
        , .count = 0, .path_len = 0 },
        .{ .body =
        \\{"graph_queries":{"filtered":{"index":"graph_idx","match":{"anchor":"a","nodes":{"a":{"filter":{"ids":["doc-a"]}},"b":{}},"edges":[{"from":"a","to":"b","types":["cites"],"edge_filter":{"properties":[{"field":"/weight","op":"eq","value":1.5}]}}]},"return":{"bindings":["a","b"],"limit":10}}}}
        , .count = 1, .path_len = 0 },
    };
    // The response sidecar is built from the same typed contract as execution,
    // rather than the rounded raw tree used only for feature routing.
    var precise_request = try ant_json.parseFromSlice(metadata_openapi.QueryRequest, alloc, filtered_cases[1].body, .{ .parse_numbers = false });
    defer precise_request.deinit();
    const expected_names = [_]struct { name: []const u8 }{.{ .name = "filtered" }};
    var precise_transport = try graph_wire_envelope.captureTypedCanonicalOperationsAlloc(alloc, precise_request.value.graph_queries.?, &expected_names);
    defer precise_transport.deinit(alloc);
    try std.testing.expect(std.mem.indexOf(u8, precise_transport.operations_json, "1.5000000000000001") != null);
    const wrong_names = [_]struct { name: []const u8 }{.{ .name = "other" }};
    try std.testing.expectError(error.InvalidGraphWireEnvelope, graph_wire_envelope.captureTypedCanonicalOperationsAlloc(alloc, precise_request.value.graph_queries.?, &wrong_names));

    for (filtered_cases) |case| {
        var response = try handler.handle(.{ .method = .post, .path = "/tables/docs/query", .body = case.body });
        defer response.deinit(alloc);
        try std.testing.expectEqual(@as(u16, 200), response.status);
        var parsed = try parseJsonTestBody(metadata_openapi.QueryResponses, alloc, response.body);
        defer parsed.deinit();
        const result = parsed.value.responses.?[0].graph_results.?.map.get("filtered").?;
        switch (result) {
            .graph_nodes_result => |nodes| try std.testing.expectEqual(case.count, nodes.nodes.len),
            .graph_paths_result => |paths| {
                try std.testing.expectEqual(case.count, paths.paths.len);
                if (case.path_len != 0) {
                    try std.testing.expectEqual(case.path_len, paths.paths[0].path.nodes.len);
                    try std.testing.expectEqual(@as(f64, 3.5), paths.paths[0].path.weight_sum);
                }
            },
            .graph_bindings_result => |bindings| try std.testing.expectEqual(case.count, bindings.rows.len),
            else => return error.TestUnexpectedResult,
        }
    }

    // Unsupported fact data must fail before any graph reads, including when
    // the predicate is buried in optional or negative pattern clauses.
    const unsupported_filters = [_][]const u8{
        \\{"graph_queries":{"filtered":{"index":"graph_idx","traverse":{"start":{"keys":["doc-a"]},"max_depth":1,"edge_filter":{"valid_at":"2022-01-01T00:00:00Z"}}}}}
        ,
        \\{"graph_queries":{"filtered":{"index":"graph_idx","shortest_path":{"from":{"key":"doc-a"},"to":{"key":"doc-c"},"edge_filter":{"known_at":"2022-01-01T00:00:00Z"}}}}}
        ,
        \\{"graph_queries":{"filtered":{"index":"graph_idx","k_shortest_paths":{"from":{"key":"doc-a"},"to":{"key":"doc-c"},"edge_filter":{"properties":[{"field":"/edge_id","op":"is_null"}]},"k":2}}}}
        ,
        \\{"graph_queries":{"filtered":{"index":"graph_idx","match":{"anchor":"a","nodes":{"a":{"filter":{"ids":["doc-a"]}},"b":{}},"edges":[{"from":"a","to":"b","types":["cites"],"edge_filter":{"properties":[{"field":"/metadata/score","op":"is_null"}]}}]},"return":{"bindings":["a","b"],"limit":10}}}}
        ,
        \\{"graph_queries":{"filtered":{"index":"graph_idx","match":{"anchor":"a","nodes":{"a":{"filter":{"ids":["doc-a"]}},"b":{}},"edges":[{"from":"a","to":"b","types":["cites"]}],"where":{"not_exists":{"edges":[{"from":"a","to":"b","edge_filter":{"valid_at":"2022-01-01T00:00:00Z"}}]}}},"return":{"bindings":["a","b"],"limit":10}}}}
        ,
        \\{"graph_queries":{"filtered":{"index":"graph_idx","match":{"anchor":"a","nodes":{"a":{"filter":{"ids":["doc-a"]}},"b":{}},"edges":[{"from":"a","to":"b","types":["cites"]}],"optional":[{"nodes":{"c":{}},"edges":[{"from":"a","to":"c","edge_filter":{"valid_at":"2022-01-01T00:00:00Z"}}]}]},"return":{"bindings":["a","b"],"limit":10}}}}
        ,
        \\{"graph_queries":{"filtered":{"index":"graph_idx","match":{"anchor":"a","nodes":{"a":{"filter":{"ids":["doc-a"]}},"b":{}},"edges":[{"from":"a","to":"b","types":["cites"]}],"optional":[{"nodes":{"c":{}},"edges":[{"from":"b","to":"c"}],"where":{"not_exists":{"edges":[{"from":"a","to":"c","edge_filter":{"valid_at":"2022-01-01T00:00:00Z"}}]}}}]},"return":{"bindings":["a","b"],"limit":10}}}}
        ,
    };
    for (unsupported_filters) |body| {
        var response = try handler.handle(.{ .method = .post, .path = "/tables/docs/query", .body = body });
        defer response.deinit(alloc);
        try std.testing.expectEqual(@as(u16, 422), response.status);
        var parsed = try parseJsonTestBody(metadata_openapi.GraphQueryUnsupportedError, alloc, response.body);
        defer parsed.deinit();
        try std.testing.expectEqualStrings("filtered", parsed.value.operation);
        try std.testing.expectEqualStrings("edge_filter", parsed.value.feature);
        try std.testing.expectEqualStrings("request_control_not_supported", parsed.value.reason);
    }

    var from_fused = try handler.handle(.{
        .method = .post,
        .path = "/tables/docs/query",
        .body =
        \\{"full_text_search":{"query":"alpha"},"graph_queries":{"neighbors_from_fused":{"index":"graph_idx","traverse":{"start":{"result_ref":"$query_results","limit":1},"edge_types":["cites","related"],"max_depth":1}}},"limit":10}
        ,
    });
    defer from_fused.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), from_fused.status);
    var parsed_from_fused = try parseJsonTestBody(metadata_openapi.QueryResponses, alloc, from_fused.body);
    defer parsed_from_fused.deinit();
    try std.testing.expectEqual(@as(usize, 1), parsed_from_fused.value.responses.?.len);
    try std.testing.expectEqual(@as(u64, 1), parsed_from_fused.value.responses.?[0].hits.?.total.?.value);
    const neighbors_from_fused_result = parsed_from_fused.value.responses.?[0].graph_results.?.map.get("neighbors_from_fused").?;
    const neighbors_from_fused = switch (neighbors_from_fused_result) {
        .graph_nodes_result => |result| result,
        else => return error.TestUnexpectedResult,
    };
    try std.testing.expectEqual(@as(usize, 2), neighbors_from_fused.nodes.len);
    try std.testing.expectEqualStrings("doc-b", neighbors_from_fused.nodes[0].key);
    try std.testing.expectEqualStrings("doc-c", neighbors_from_fused.nodes[1].key);

    const pattern_request_json =
        \\{"graph_queries":{"two_hop":{"index":"graph_idx","match":{"anchor":"a","nodes":{"a":{"filter":{"ids":["doc-a"]}},"b":{"filter":{"term":"beta","path":"/title"}},"c":{"filter":{"prefix":"ga","path":"/title"}}},"edges":[{"from":"a","to":"b","types":["cites"]},{"from":"b","to":"c","types":["cites"]}]},"return":{"bindings":["a","b","c"],"limit":10}}},"limit":10}
    ;
    var typed_pattern_request = try ant_json.parseFromSlice(
        metadata_openapi.QueryRequest,
        alloc,
        pattern_request_json,
        .{ .allocate = .alloc_always },
    );
    defer typed_pattern_request.deinit();
    const generated_pattern_body = try std.json.Stringify.valueAlloc(
        alloc,
        typed_pattern_request.value,
        .{ .emit_null_optional_fields = false },
    );
    defer alloc.free(generated_pattern_body);
    var generated_pattern_value = try ant_json.parseFromSlice(
        std.json.Value,
        alloc,
        generated_pattern_body,
        .{},
    );
    defer generated_pattern_value.deinit();
    try std.testing.expect(generated_pattern_value.value.object.get("aggregations") == null);

    var pattern = try handler.handle(.{
        .method = .post,
        .path = "/tables/docs/query",
        .body = generated_pattern_body,
    });
    defer pattern.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), pattern.status);
    var parsed_pattern = try parseJsonTestBody(metadata_openapi.QueryResponses, alloc, pattern.body);
    defer parsed_pattern.deinit();
    const two_hop_result = parsed_pattern.value.responses.?[0].graph_results.?.map.get("two_hop").?;
    const two_hop = switch (two_hop_result) {
        .graph_bindings_result => |result| result,
        else => return error.TestUnexpectedResult,
    };
    try std.testing.expectEqual(@as(usize, 1), two_hop.rows.len);
    const row = two_hop.rows[0].map;
    const binding_a = row.get("a").? orelse return error.TestUnexpectedResult;
    const binding_b = row.get("b").? orelse return error.TestUnexpectedResult;
    const binding_c = row.get("c").? orelse return error.TestUnexpectedResult;
    try std.testing.expectEqualStrings("doc-a", binding_a.key);
    try std.testing.expectEqualStrings("doc-b", binding_b.key);
    try std.testing.expectEqualStrings("doc-c", binding_c.key);

    var legacy_pattern = try handler.handle(.{
        .method = .post,
        .path = "/tables/docs/query",
        .body =
        \\{"graph_searches":{"two_hop":{"type":"neighbors","index":"graph_idx","start_nodes":{"keys":["doc-a"]}}},"limit":10}
        ,
    });
    defer legacy_pattern.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 422), legacy_pattern.status);
    var parsed_legacy_pattern = try parseJsonTestBody(
        metadata_openapi.GraphQueryUnsupportedError,
        alloc,
        legacy_pattern.body,
    );
    defer parsed_legacy_pattern.deinit();
    try std.testing.expectEqualStrings("$request", parsed_legacy_pattern.value.operation);
    try std.testing.expectEqualStrings("graph_searches", parsed_legacy_pattern.value.feature);
    try std.testing.expectEqualStrings(
        "legacy_graph_searches_not_supported",
        parsed_legacy_pattern.value.reason,
    );

    // Legacy rejection is a request-envelope invariant. Feature routing must
    // not let a foreign-source control claim the request first.
    var mixed_legacy_pattern = try handler.handle(.{
        .method = .post,
        .path = "/tables/docs/query",
        .body =
        \\{"graph_searches":{"two_hop":{"type":"neighbors","index":"graph_idx","start_nodes":{"keys":["doc-a"]}}},"foreign_sources":{"ignored":{"type":"unsupported"}}}
        ,
    });
    defer mixed_legacy_pattern.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 422), mixed_legacy_pattern.status);
    var parsed_mixed_legacy = try parseJsonTestBody(
        metadata_openapi.GraphQueryUnsupportedError,
        alloc,
        mixed_legacy_pattern.body,
    );
    defer parsed_mixed_legacy.deinit();
    try std.testing.expectEqualStrings("graph_searches", parsed_mixed_legacy.value.feature);
    try std.testing.expectEqualStrings(
        "legacy_graph_searches_not_supported",
        parsed_mixed_legacy.value.reason,
    );

    // Internal storage controls are rejected by the common raw envelope before
    // foreign, join, graph, or ordinary retrieval routing can consume them.
    var internal_foreign = try handler.handle(.{
        .method = .post,
        .path = "/tables/docs/query",
        .body =
        \\{"foreign_sources":{"ignored":{"type":"unsupported"}},"identity_read_generation":1}
        ,
    });
    defer internal_foreign.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 400), internal_foreign.status);

    var unsupported_control = try handler.handle(.{
        .method = .post,
        .path = "/tables/docs/query",
        .body =
        \\{"graph_queries":{"two_hop":{"index":"graph_idx","match":{"anchor":"a","nodes":{"a":{"filter":{"ids":["doc-a"]}},"b":{}},"edges":[{"from":"a","to":"b","types":["cites"]}]},"return":{"bindings":["a","b"]}}},"order_by":[{"field":"created_at"}]}
        ,
    });
    defer unsupported_control.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 422), unsupported_control.status);
    var parsed_unsupported_control = try parseJsonTestBody(
        metadata_openapi.GraphQueryUnsupportedError,
        alloc,
        unsupported_control.body,
    );
    defer parsed_unsupported_control.deinit();
    try std.testing.expectEqualStrings("$request", parsed_unsupported_control.value.operation);
    try std.testing.expectEqualStrings("order_by", parsed_unsupported_control.value.feature);
    try std.testing.expectEqualStrings(
        "request_control_not_supported",
        parsed_unsupported_control.value.reason,
    );

    var invalid_version_neighbors = try handler.handle(.{
        .method = .post,
        .path = "/internal/v1/namespaces/docs/query/versions/1/graph/neighbors",
        .body = "{\"doc_id\":\"   \"}",
    });
    defer invalid_version_neighbors.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 400), invalid_version_neighbors.status);

    var invalid_version_traverse = try handler.handle(.{
        .method = .post,
        .path = "/internal/v1/namespaces/docs/query/versions/1/graph/traverse",
        .body = "{\"start_doc_id\":\"\"}",
    });
    defer invalid_version_traverse.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 400), invalid_version_traverse.status);

    var invalid_version_shortest = try handler.handle(.{
        .method = .post,
        .path = "/internal/v1/namespaces/docs/query/versions/1/graph/shortest-path",
        .body = "{\"start_doc_id\":\"doc-a\",\"end_doc_id\":\"\"}",
    });
    defer invalid_version_shortest.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 400), invalid_version_shortest.status);
}

test "http handler returns 404 and 400 for missing or invalid requests" {
    const alloc = std.testing.allocator;

    var artifact_root_buf: [256]u8 = undefined;
    var manifest_root_buf: [256]u8 = undefined;
    var wal_root_buf: [256]u8 = undefined;
    var catalog_root_buf: [256]u8 = undefined;
    const artifact_root = tmpPath(&artifact_root_buf, "artifacts-errors");
    const manifest_root = tmpPath(&manifest_root_buf, "manifests-errors");
    const wal_root = tmpPath(&wal_root_buf, "wal-errors");
    const catalog_root = tmpPath(&catalog_root_buf, "catalog-errors");
    defer cleanupTmp(artifact_root);
    defer cleanupTmp(manifest_root);
    defer cleanupTmp(wal_root);
    defer cleanupTmp(catalog_root);

    var fs_artifacts = try @import("../artifacts/mod.zig").FsStore.init(alloc, std.mem.span(artifact_root));
    var artifact_store = fs_artifacts.artifactStore();
    defer artifact_store.deinit();

    var fs_manifests = try manifest_mod.FsStore.init(alloc, std.mem.span(manifest_root));
    var manifest_store = fs_manifests.manifestStore();
    defer manifest_store.deinit();

    var fs_progress = try @import("../catalog/fs_progress_store.zig").FsProgressStore.init(alloc, std.mem.span(manifest_root));
    var progress_store = fs_progress.progressStore();
    defer progress_store.deinit();

    var fs_wal = try @import("../wal/mod.zig").FsStore.init(alloc, std.mem.span(wal_root));
    var wal_store = fs_wal.walStore();
    defer wal_store.deinit();

    var fs_catalog = try @import("../catalog/fs_store.zig").FsStore.init(alloc, std.mem.span(catalog_root));
    var catalog_store = fs_catalog.catalogStore();
    defer catalog_store.deinit();

    var builder = build_mod.Builder.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store);
    var api = api_service.Service.init(alloc, &wal_store, &builder);
    var catalog = catalog_mod.CatalogService.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store, &builder, &catalog_store);
    defer catalog.deinit();
    var query = query_mod.QueryRuntime.init(alloc, &artifact_store, &manifest_store, &progress_store);
    defer query.deinit();
    var runtime_status = api_types.RuntimeStatusResult{
        .role = .combined,
        .tick_interval_ms = 1,
        .validated = true,
        .targets = try alloc.alloc(api_types.RuntimeStorageTarget, 0),
    };
    defer runtime_status.deinit(alloc);
    var handler = HttpHandler.init(alloc, &api, &catalog, &manifest_store, &progress_store, &query, &runtime_status);

    var missing = try handler.handle(.{
        .method = .get,
        .path = "/internal/v1/namespaces/missing/head",
    });
    defer missing.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 404), missing.status);

    var invalid = try handler.handle(.{
        .method = .put,
        .path = "/internal/v1/namespaces/docs/ingest-batch",
        .body = "{\"timestamp_ns\":1,\"mutations\":[{\"kind\":\"bogus\",\"doc_id\":\"x\"}]}",
    });
    defer invalid.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 400), invalid.status);

    var missing_manifest = try handler.handle(.{
        .method = .put,
        .path = "/internal/v1/namespaces/docs/head",
        .body = "{\"version\":99}",
    });
    defer missing_manifest.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 404), missing_manifest.status);

    var missing_artifact = try handler.handle(.{
        .method = .get,
        .path = "/internal/v1/namespaces/missing/query/head/artifacts/0",
    });
    defer missing_artifact.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 404), missing_artifact.status);

    var missing_policy = try handler.handle(.{
        .method = .get,
        .path = "/internal/v1/namespaces/missing/policy",
    });
    defer missing_policy.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 404), missing_policy.status);
}

test "http handler rejects ingest when namespace is backpressured" {
    const alloc = std.testing.allocator;

    var artifact_root_buf: [256]u8 = undefined;
    var manifest_root_buf: [256]u8 = undefined;
    var wal_root_buf: [256]u8 = undefined;
    var catalog_root_buf: [256]u8 = undefined;
    const artifact_root = tmpPath(&artifact_root_buf, "artifacts-backpressure");
    const manifest_root = tmpPath(&manifest_root_buf, "manifests-backpressure");
    const wal_root = tmpPath(&wal_root_buf, "wal-backpressure");
    const catalog_root = tmpPath(&catalog_root_buf, "catalog-backpressure");
    defer cleanupTmp(artifact_root);
    defer cleanupTmp(manifest_root);
    defer cleanupTmp(wal_root);
    defer cleanupTmp(catalog_root);

    var fs_artifacts = try @import("../artifacts/mod.zig").FsStore.init(alloc, std.mem.span(artifact_root));
    var artifact_store = fs_artifacts.artifactStore();
    defer artifact_store.deinit();

    var fs_manifests = try manifest_mod.FsStore.init(alloc, std.mem.span(manifest_root));
    var manifest_store = fs_manifests.manifestStore();
    defer manifest_store.deinit();

    var fs_progress = try @import("../catalog/fs_progress_store.zig").FsProgressStore.init(alloc, std.mem.span(manifest_root));
    var progress_store = fs_progress.progressStore();
    defer progress_store.deinit();

    var fs_wal = try @import("../wal/mod.zig").FsStore.init(alloc, std.mem.span(wal_root));
    var wal_store = fs_wal.walStore();
    defer wal_store.deinit();

    var fs_catalog = try @import("../catalog/fs_store.zig").FsStore.init(alloc, std.mem.span(catalog_root));
    var catalog_store = fs_catalog.catalogStore();
    defer catalog_store.deinit();

    var builder = build_mod.Builder.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store);
    var api = api_service.Service.init(alloc, &wal_store, &builder);
    var catalog = catalog_mod.CatalogService.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store, &builder, &catalog_store);
    defer catalog.deinit();
    var query = query_mod.QueryRuntime.init(alloc, &artifact_store, &manifest_store, &progress_store);
    defer query.deinit();
    var runtime_status = api_types.RuntimeStatusResult{
        .role = .combined,
        .tick_interval_ms = 1,
        .validated = true,
        .targets = try alloc.alloc(api_types.RuntimeStorageTarget, 0),
    };
    defer runtime_status.deinit(alloc);
    var handler = HttpHandler.init(alloc, &api, &catalog, &manifest_store, &progress_store, &query, &runtime_status);

    var create = try handler.handle(.{
        .method = .put,
        .path = "/internal/v1/namespaces/docs",
        .body = "{\"created_at_ns\":1,\"policy\":{\"max_pending_records\":0}}",
    });
    defer create.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 201), create.status);

    var first_ingest = try handler.handle(.{
        .method = .put,
        .path = "/internal/v1/namespaces/docs/ingest-batch",
        .body = "{\"timestamp_ns\":1,\"mutations\":[{\"kind\":\"upsert\",\"doc_id\":\"doc-a\",\"body\":\"alpha\"}]}",
    });
    defer first_ingest.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 202), first_ingest.status);

    var second_ingest = try handler.handle(.{
        .method = .put,
        .path = "/internal/v1/namespaces/docs/ingest-batch",
        .body = "{\"timestamp_ns\":2,\"mutations\":[{\"kind\":\"upsert\",\"doc_id\":\"doc-b\",\"body\":\"beta\"}]}",
    });
    defer second_ingest.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 429), second_ingest.status);
}

test "serverless public graph seed total marks saturated pages incomplete" {
    try testPublicGraphSeedTotalHits();
}

test "serverless public graph query rejects exact sort controls" {
    const alloc = std.testing.allocator;
    var handler = HttpHandler{
        .alloc = alloc,
        .api = undefined,
        .catalog = undefined,
        .manifests = undefined,
        .progress = undefined,
        .query = undefined,
        .runtime_status = undefined,
    };

    var diagnostic_storage: graph_query_diagnostic.Storage = .{};
    const diagnostic_binding = graph_query_diagnostic.bind(&diagnostic_storage);
    defer diagnostic_binding.deinit();

    graph_query_diagnostic.reset();
    defer graph_query_diagnostic.reset();
    try std.testing.expectError(error.UnsupportedQueryRequest, handler.handleTablePublicGraphQueryRequest(
        "docs",
        "docs",
        "{\"graph_queries\":{\"related\":{\"index\":\"graph_idx\",\"traverse\":{\"start\":{\"keys\":[\"doc:1\"]},\"max_depth\":1}}},\"order_by\":[{\"field\":\"created_at\"}]}",
        .none,
    ));
    const order_by_diagnostic = graph_query_diagnostic.take() orelse return error.TestUnexpectedResult;
    try std.testing.expectEqualStrings("$request", order_by_diagnostic.operation);
    try std.testing.expectEqualStrings("order_by", order_by_diagnostic.feature);
    try std.testing.expectEqual(
        graph_query_diagnostic.Reason.request_control_not_supported,
        order_by_diagnostic.reason,
    );
    try std.testing.expectError(error.UnsupportedQueryRequest, handler.handleTablePublicGraphQueryRequest(
        "docs",
        "docs",
        "{\"graph_queries\":{\"related\":{\"index\":\"graph_idx\",\"traverse\":{\"start\":{\"keys\":[\"doc:1\"]},\"max_depth\":1}}},\"search_after\":[\"2026-01-01T00:00:00Z\",\"doc:1\"]}",
        .none,
    ));
    const search_after_diagnostic = graph_query_diagnostic.take() orelse return error.TestUnexpectedResult;
    try std.testing.expectEqualStrings("$request", search_after_diagnostic.operation);
    try std.testing.expectEqualStrings("search_after", search_after_diagnostic.feature);
    try std.testing.expectEqual(
        graph_query_diagnostic.Reason.request_control_not_supported,
        search_after_diagnostic.reason,
    );
    try std.testing.expectError(error.InvalidQueryRequest, handler.handleTablePublicGraphQueryRequest(
        "docs",
        "docs",
        "{\"graph_queries\":{\"related\":{\"index\":\"graph_idx\",\"traverse\":{\"start\":{\"keys\":[\"doc:1\"]},\"max_depth\":1}}},\"limti\":10}",
        .none,
    ));

    try std.testing.expectError(error.UnsupportedQueryRequest, handler.handleTablePublicGraphQueryRequest(
        "docs",
        "docs",
        "{\"graph_searches\":{\"related\":{\"type\":\"neighbors\",\"index\":\"graph_idx\",\"start_nodes\":{\"keys\":[\"doc:1\"]}}}}",
        .none,
    ));
    const legacy_diagnostic = graph_query_diagnostic.take() orelse return error.TestUnexpectedResult;
    try std.testing.expectEqualStrings("$request", legacy_diagnostic.operation);
    try std.testing.expectEqualStrings("graph_searches", legacy_diagnostic.feature);
    try std.testing.expectEqual(
        graph_query_diagnostic.Reason.legacy_graph_searches_not_supported,
        legacy_diagnostic.reason,
    );

    // Serverless implements only the current non-nullable graph contract; a
    // legacy field remains invalid even when its value is null.
    try std.testing.expectError(error.InvalidQueryRequest, handler.handleTablePublicGraphQueryRequest(
        "docs",
        "docs",
        "{\"graph_searches\":null}",
        .none,
    ));

    const null_graph_options = [_][]const u8{
        "{\"graph_queries\":null}",
        "{\"graph_queries\":{\"path\":{\"index\":\"graph_idx\",\"shortest_path\":{\"from\":{\"key\":\"doc:1\"},\"to\":{\"key\":\"doc:2\"},\"objective\":null}}}}",
        "{\"graph_queries\":{\"path\":{\"index\":\"graph_idx\",\"shortest_path\":{\"from\":{\"key\":\"doc:1\"},\"to\":{\"key\":\"doc:2\"},\"edge_weight\":null}}}}",
        "{\"graph_queries\":{\"walk\":{\"index\":\"graph_idx\",\"traverse\":{\"start\":{\"keys\":[\"doc:1\"]},\"edge_weight\":{\"min\":null,\"max\":1}}}}}",
    };
    for (null_graph_options) |body| {
        try std.testing.expectError(error.InvalidQueryRequest, handler.handleTablePublicGraphQueryRequest(
            "docs",
            "docs",
            body,
            .none,
        ));
    }

    var typed_plain_request = try ant_json.parseFromSlice(
        metadata_openapi.QueryRequest,
        alloc,
        "{\"order_by\":[{\"field\":\"_id\"}],\"limit\":10}",
        .{ .allocate = .alloc_always },
    );
    defer typed_plain_request.deinit();
    const generated_plain_body = try std.json.Stringify.valueAlloc(
        alloc,
        typed_plain_request.value,
        .{ .emit_null_optional_fields = false },
    );
    defer alloc.free(generated_plain_body);
    try std.testing.expect((try handler.handleTablePublicGraphQueryRequest(
        "docs",
        "docs",
        generated_plain_body,
        .none,
    )) == null);
}

test "serverless public packed graph streams bound hub prefixes and resume across pages" {
    const a = std.testing.allocator;
    var root_buf: [256]u8 = undefined;
    const root = tmpPath(&root_buf, "public-graph-stream");
    defer cleanupTmp(root);
    var fs = try artifacts_mod.FsStore.init(a, std.mem.span(root));
    var store = fs.artifactStore();
    defer store.deinit();
    var builder = graph_segment_mod.Builder{ .alloc = a };
    defer builder.deinit();
    for (0..130) |i| {
        const key = try std.fmt.allocPrint(a, "n{d:0>3}", .{i});
        defer a.free(key);
        try builder.addEdge("hub", key, "link", 1, null);
    }
    const payload = try builder.encodeAlloc(1024 * 1024, .none);
    defer a.free(payload);
    var meta = try store.put(payload);
    defer meta.deinit(a);
    var ref = manifest_mod.ArtifactRef{ .kind = .graph_segment, .name = "g", .artifact_id = meta.artifact_id, .checksum = meta.checksum, .byte_len = meta.byte_len };
    try graph_segment_mod.codec.compact.bindTopologyControl(&ref, payload);
    var paged: AdmittedAdjacencyReader = undefined;
    paged.allocation = .{ .backing = a, .budget = null };
    var remaining: u64 = 1024 * 1024;
    paged.reader = (try graph_segment_mod.AdjacencyReader.initPackedOracle(paged.allocation.allocator(), &store, ref, .none, &remaining)).?;
    defer paged.reader.deinit();
    const cached = CachedPublicGraphSegment{ .index_name = @constCast("g"), .paged = &paged };
    for ([_]usize{ 1, 130 }) |limit| {
        var budget = graph_work_budget_mod.WorkBudget.init(200, limit);
        var reads = ServerlessGraphReadBudget{ .cancellation = .none, .work_budget = &budget };
        const reader = ServerlessTraversalEdgeReader{ .cached = &cached, .budget = &reads };
        const reached = try graph_traversal.traverseWithEdgeReader(a, reader, "hub", .{ .max_depth = 1, .max_results = @intCast(limit), .work_budget = &budget });
        defer graph_traversal.freeOwnedResults(a, reached);
        try std.testing.expectEqual(limit, reached.len);
        try std.testing.expectEqualStrings("n000", reached[0].key);
        try std.testing.expectEqual(limit, reads.edges_scanned);
    }
}

test "serverless public graph reader shares weighted traversal and k shortest semantics" {
    const alloc = std.testing.allocator;
    const EdgeDef = struct { neighbor: []const u8, weight: f32 };
    const Builder = struct {
        fn edges(a: Allocator, defs: []const EdgeDef) ![]graph_segment_mod.Edge {
            const out = try a.alloc(graph_segment_mod.Edge, defs.len);
            var initialized: usize = 0;
            errdefer {
                for (out[0..initialized]) |*edge| edge.deinit(a);
                a.free(out);
            }
            for (defs, 0..) |def, i| {
                out[i] = .{
                    .neighbor_id = try a.dupe(u8, def.neighbor),
                    .edge_type = try a.dupe(u8, "e"),
                    .weight = def.weight,
                };
                initialized += 1;
            }
            return out;
        }

        fn adjacency(a: Allocator, key: []const u8, out_defs: []const EdgeDef, in_defs: []const EdgeDef) !graph_segment_mod.Adjacency {
            const node_id = try a.dupe(u8, key);
            errdefer a.free(node_id);
            const out_edges = try edges(a, out_defs);
            errdefer {
                for (out_edges) |*edge| edge.deinit(a);
                a.free(out_edges);
            }
            return .{
                .node_id = node_id,
                .out_edges = out_edges,
                .in_edges = try edges(a, in_defs),
            };
        }
    };

    var segment = graph_segment_mod.Segment{ .adjacencies = try alloc.alloc(graph_segment_mod.Adjacency, 4) };
    var initialized: usize = 0;
    errdefer {
        for (segment.adjacencies[0..initialized]) |*adjacency| adjacency.deinit(alloc);
        alloc.free(segment.adjacencies);
    }
    segment.adjacencies[0] = try Builder.adjacency(alloc, "a", &.{ .{ .neighbor = "b", .weight = 1 }, .{ .neighbor = "c", .weight = 2 } }, &.{});
    initialized += 1;
    segment.adjacencies[1] = try Builder.adjacency(alloc, "b", &.{.{ .neighbor = "d", .weight = 1 }}, &.{.{ .neighbor = "a", .weight = 1 }});
    initialized += 1;
    segment.adjacencies[2] = try Builder.adjacency(alloc, "c", &.{.{ .neighbor = "d", .weight = 2 }}, &.{.{ .neighbor = "a", .weight = 2 }});
    initialized += 1;
    segment.adjacencies[3] = try Builder.adjacency(alloc, "d", &.{}, &.{ .{ .neighbor = "b", .weight = 1 }, .{ .neighbor = "c", .weight = 2 } });
    initialized += 1;
    defer graph_segment_mod.freeSegment(alloc, &segment);

    var adjacency_index = try graph_segment_mod.AdjacencyIndex.init(alloc, segment);
    defer adjacency_index.deinit(alloc);
    const cached = CachedPublicGraphSegment{
        .index_name = @constCast("g"),
        .segment = segment,
        .adjacency_index = adjacency_index,
    };

    var path_budget = ServerlessGraphReadBudget{ .cancellation = .none };
    const path_reader = ServerlessTraversalEdgeReader{ .cached = &cached, .budget = &path_budget };
    const shortest = (try graph_paths.findShortestPathWithEdgeReader(alloc, path_reader, "a", "d", .{
        .weight_mode = .min_weight,
        .max_depth = 4,
    })).?;
    defer graph_paths.freePath(alloc, shortest);
    try std.testing.expectEqual(@as(f64, 2), shortest.total_weight);
    try std.testing.expectEqualStrings("b", shortest.nodes[1]);

    const alternatives = try graph_paths.findKShortestPathsWithEdgeReader(alloc, path_reader, "a", "d", 2, .{
        .weight_mode = .min_weight,
        .max_depth = 4,
    });
    defer graph_paths.freePaths(alloc, alternatives);
    try std.testing.expectEqual(@as(usize, 2), alternatives.len);
    try std.testing.expectEqual(@as(f64, 2), alternatives[0].total_weight);
    try std.testing.expectEqual(@as(f64, 4), alternatives[1].total_weight);

    var traversal_budget = ServerlessGraphReadBudget{ .cancellation = .none };
    const traversal_reader = ServerlessTraversalEdgeReader{ .cached = &cached, .budget = &traversal_budget };
    const reached = try graph_traversal.traverseWithEdgeReader(alloc, traversal_reader, "a", .{
        .edge_types = &.{"e"},
        .max_depth = 2,
        .min_weight = 1.5,
        .max_results = 10,
        .include_paths = true,
    });
    defer graph_traversal.freeOwnedResults(alloc, reached);
    try std.testing.expectEqual(@as(usize, 2), reached.len);
    try std.testing.expectEqualStrings("c", reached[0].key);
    try std.testing.expectEqualStrings("d", reached[1].key);
}

test "serverless public graph reader preserves qualified endpoint identity" {
    const alloc = std.testing.allocator;
    var segment = graph_segment_mod.Segment{
        .neighbor_tables = try alloc.alloc([]u8, 1),
        .adjacencies = try alloc.alloc(graph_segment_mod.Adjacency, 1),
    };
    segment.neighbor_tables[0] = try alloc.dupe(u8, "entities");
    segment.adjacencies[0] = .{
        .node_id = try alloc.dupe(u8, "doc:a"),
        .out_edges = try alloc.alloc(graph_segment_mod.Edge, 1),
        .in_edges = try alloc.alloc(graph_segment_mod.Edge, 0),
    };
    segment.adjacencies[0].out_edges[0] = .{
        .neighbor_id = try alloc.dupe(u8, "shared"),
        .edge_type = try alloc.dupe(u8, "mentions"),
        .weight = 1,
        .neighbor_table_id = 0,
    };
    defer graph_segment_mod.freeSegment(alloc, &segment);

    var adjacency_index = try graph_segment_mod.AdjacencyIndex.init(alloc, segment);
    defer adjacency_index.deinit(alloc);
    const neighbor_table_metadata = try alloc.alloc([]u8, 1);
    defer alloc.free(neighbor_table_metadata);
    neighbor_table_metadata[0] = try std.json.Stringify.valueAlloc(
        alloc,
        .{ .target_table = "entities" },
        .{},
    );
    defer alloc.free(neighbor_table_metadata[0]);
    const cached = CachedPublicGraphSegment{
        .index_name = @constCast("g"),
        .segment = segment,
        .adjacency_index = adjacency_index,
        .neighbor_table_metadata = neighbor_table_metadata,
    };
    var budget = ServerlessGraphReadBudget{ .cancellation = .none };
    const reader = ServerlessTraversalEdgeReader{ .cached = &cached, .budget = &budget };
    const reached = try graph_traversal.traverseWithEdgeReader(alloc, reader, "doc:a", .{
        .max_depth = 2,
        .max_results = 10,
        .include_paths = true,
    });
    defer graph_traversal.freeOwnedResults(alloc, reached);
    try std.testing.expectEqual(@as(usize, 1), reached.len);
    try std.testing.expectEqualStrings("shared", reached[0].key);
    try std.testing.expectEqualStrings("entities", reached[0].target_table.?);
    var result_node = try graphResultNodeFromTraversalAlloc(alloc, reached[0]);
    defer result_node.deinit(alloc);
    try std.testing.expectEqualStrings("doc:a", result_node.path.?[0]);
    try std.testing.expect(result_node.path_tables.?[0] == null);
    try std.testing.expectEqualStrings("entities", result_node.path_tables.?[1].?);

    var path_budget = ServerlessGraphReadBudget{ .cancellation = .none };
    const path_reader = ServerlessPathEdgeReader{ .cached = &cached, .budget = &path_budget };
    const qualified_path = try graph_paths.findShortestPathWithEdgeReader(
        alloc,
        path_reader,
        "doc:a",
        "shared",
        .{},
    );
    defer if (qualified_path) |path| graph_paths.freePath(alloc, path);
    try std.testing.expect(qualified_path == null);

    var pattern_budget = ServerlessGraphReadBudget{ .cancellation = .none };
    const pattern_reader = ServerlessPatternEdgeReader{
        .cached = &cached,
        .budget = &pattern_budget,
        .source_table = "docs",
    };
    const bounded = try pattern_reader.getEdgesBounded(
        alloc,
        null,
        "doc:a",
        &.{"mentions"},
        .out,
        1,
        graph_pattern_mod.default_max_explored_edge_bytes,
    );
    defer pattern_reader.freeEdges(alloc, bounded);
    try std.testing.expectEqual(@as(usize, 1), bounded.len);
    const explicitly_local = try pattern_reader.getEdgesBounded(
        alloc,
        "docs",
        "doc:a",
        &.{"mentions"},
        .out,
        1,
        graph_pattern_mod.default_max_explored_edge_bytes,
    );
    defer pattern_reader.freeEdges(alloc, explicitly_local);
    try std.testing.expectEqual(@as(usize, 1), explicitly_local.len);
    try std.testing.expectError(
        error.QueryCandidateBudgetExceeded,
        pattern_reader.getEdgesBounded(alloc, null, "doc:a", &.{"mentions"}, .out, 1, 1),
    );
    const probe = graph_mod.EdgeProbe{
        .source = "doc:a",
        .target = "shared",
        .edge_type = "mentions",
    };
    const probe_bytes = @sizeOf(graph_mod.Edge) + probe.source.len + probe.target.len +
        probe.edge_type.len + neighbor_table_metadata[0].len;
    const probed = try pattern_reader.probeEdgesBounded(alloc, null, &.{probe}, probe_bytes);
    defer pattern_reader.freeProbedEdges(alloc, probed);
    try std.testing.expect(probed[0] != null);
    try std.testing.expectEqualStrings(neighbor_table_metadata[0], probed[0].?.metadata);
    try std.testing.expectError(
        error.QueryCandidateBudgetExceeded,
        pattern_reader.probeEdgesBounded(alloc, null, &.{probe}, probe_bytes - 1),
    );
    const missing_probe = graph_mod.EdgeProbe{
        .source = "doc:a",
        .target = "missing",
        .edge_type = "mentions",
    };
    const missing_probe_result = try pattern_reader.probeEdgesBounded(alloc, null, &.{missing_probe}, 0);
    defer pattern_reader.freeProbedEdges(alloc, missing_probe_result);
    try std.testing.expect(missing_probe_result[0] == null);
    try std.testing.expectError(
        error.GraphExternalAliasSourceUnsupported,
        pattern_reader.getEdgesBounded(
            alloc,
            "entities",
            "shared",
            &.{"mentions"},
            .in,
            1,
            graph_pattern_mod.default_max_explored_edge_bytes,
        ),
    );
}

test "serverless exact match counts one physical self loop for both direction" {
    const alloc = std.testing.allocator;
    var segment = graph_segment_mod.Segment{
        .adjacencies = try alloc.alloc(graph_segment_mod.Adjacency, 1),
    };
    segment.adjacencies[0] = .{
        .node_id = try alloc.dupe(u8, "same"),
        .out_edges = try alloc.alloc(graph_segment_mod.Edge, 1),
        .in_edges = try alloc.alloc(graph_segment_mod.Edge, 1),
    };
    segment.adjacencies[0].out_edges[0] = .{
        .neighbor_id = try alloc.dupe(u8, "same"),
        .edge_type = try alloc.dupe(u8, "LOOP"),
        .weight = 1,
    };
    segment.adjacencies[0].in_edges[0] = .{
        .neighbor_id = try alloc.dupe(u8, "same"),
        .edge_type = try alloc.dupe(u8, "LOOP"),
        .weight = 1,
    };
    defer graph_segment_mod.freeSegment(alloc, &segment);

    var adjacency_index = try graph_segment_mod.AdjacencyIndex.init(alloc, segment);
    defer adjacency_index.deinit(alloc);
    const cached = CachedPublicGraphSegment{
        .index_name = @constCast("g"),
        .segment = segment,
        .adjacency_index = adjacency_index,
    };
    var read_budget = ServerlessGraphReadBudget{ .cancellation = .none };
    const reader = ServerlessPatternEdgeReader{
        .cached = &cached,
        .budget = &read_budget,
        .source_table = "docs",
    };
    const nodes = [_]graph_pattern_mod.MatchNode{ .{ .alias = "a" }, .{ .alias = "b" } };
    const match_edges = [_]graph_pattern_mod.MatchEdge{.{
        .from = "a",
        .to = "b",
        .step = .{ .types = &.{"LOOP"}, .direction = .both },
    }};
    const pattern = graph_pattern_mod.ConjunctivePattern{
        .anchor_alias = "a",
        .nodes = &nodes,
        .edges = &match_edges,
    };
    const aggregate_specs = [_]graph_pattern_mod.CountAggregateSpec{.{}};
    const aggregates = try graph_pattern_mod.aggregateConjunctivePatternWithEdgeReader(
        alloc,
        reader,
        &.{"same"},
        pattern,
        &aggregate_specs,
        .{},
    );
    defer {
        for (aggregates) |*aggregate| aggregate.deinit(alloc);
        alloc.free(aggregates);
    }
    try std.testing.expectEqual(@as(u128, 1), aggregates[0].value);
    // The work budget reflects both physical adjacency entries even though the
    // logical relationship is emitted once.
    try std.testing.expectEqual(@as(usize, 2), read_budget.edges_scanned);
}

test "serverless conjunctive anchors are enumerated in borrowed bounded pages" {
    const docs = [_]PublicDocumentRef{
        .{ .doc_id = @constCast("a"), .body = .deleted, .last_lsn = 1, .last_timestamp_ns = 1 },
        .{ .doc_id = @constCast("b"), .body = .deleted, .last_lsn = 1, .last_timestamp_ns = 1 },
        .{ .doc_id = @constCast("c"), .body = .deleted, .last_lsn = 1, .last_timestamp_ns = 1 },
        .{ .doc_id = @constCast("d"), .body = .deleted, .last_lsn = 1, .last_timestamp_ns = 1 },
        .{ .doc_id = @constCast("e"), .body = .deleted, .last_lsn = 1, .last_timestamp_ns = 1 },
    };
    const nodes = [_]graph_pattern_mod.MatchNode{.{ .alias = "anchor" }};
    const pattern = graph_pattern_mod.ConjunctivePattern{
        .anchor_alias = "anchor",
        .nodes = &nodes,
        .edges = &.{},
    };
    var filter_ctx = PatternDocumentFilterContext{
        .alloc = std.testing.allocator,
        .documents = undefined,
        .cache = undefined,
        .source_table = "docs",
    };
    var cursor: usize = 0;
    var buffer: [2][]const u8 = undefined;
    var work_budget = graph_pattern_mod.WorkBudget.init(
        graph_pattern_mod.default_max_explored_nodes,
        graph_pattern_mod.default_max_explored_edges,
    );
    const first = try nextConjunctiveAnchorPage(&docs, &cursor, &buffer, pattern, &filter_ctx, &work_budget);
    try std.testing.expectEqualSlices([]const u8, &.{ "a", "b" }, first);
    const second = try nextConjunctiveAnchorPage(&docs, &cursor, &buffer, pattern, &filter_ctx, &work_budget);
    try std.testing.expectEqualSlices([]const u8, &.{ "c", "d" }, second);
    const third = try nextConjunctiveAnchorPage(&docs, &cursor, &buffer, pattern, &filter_ctx, &work_budget);
    try std.testing.expectEqualSlices([]const u8, &.{"e"}, third);
    try std.testing.expectEqual(docs.len, cursor);
    try std.testing.expectEqual(
        graph_pattern_mod.default_max_scanned_anchors - docs.len,
        work_budget.remaining_anchors,
    );
}

test "serverless publication errors distinguish retryable authority from identity admission" {
    const alloc = std.testing.allocator;
    for ([_]anyerror{ error.ExternalSourcePlanResolverUnavailable, error.ExternalSourcePlanRequired }) |err| {
        var response = (try HttpHandler.publicationFailureResponse(alloc, err)).?;
        defer response.deinit(alloc);
        try std.testing.expectEqual(@as(u16, 503), response.status);
        try std.testing.expectEqualStrings("external source resolution is required; configure an external source resolver before publishing", response.body);
        try std.testing.expectEqual(@as(?u32, null), response.retry_after_seconds);
    }
    for ([_]anyerror{ error.WorkLeaseLost, error.ManifestVersionRetired, error.ManifestReadLeaseExpired, error.ManifestReadLeaseContended, error.DocumentFactsSourceChanged }) |err| {
        var response = (try HttpHandler.publicationFailureResponse(alloc, err)).?;
        defer response.deinit(alloc);
        try std.testing.expectEqual(@as(u16, 503), response.status);
        try std.testing.expectEqual(@as(?u32, 1), response.retry_after_seconds);
    }
    var oversized = (try HttpHandler.publicationFailureResponse(alloc, error.GraphPageRecordTooLarge)).?;
    defer oversized.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 422), oversized.status);
    try std.testing.expectEqual(@as(?u32, null), oversized.retry_after_seconds);
    try std.testing.expect((try HttpHandler.publicationFailureResponse(alloc, error.InvalidDocumentFactsRoot)) == null);
}

test "serverless ordinary search planning strips every graph metric control" {
    const alloc = std.testing.allocator;
    var parsed = try std.json.parseFromSlice(
        metadata_openapi.QueryRequest,
        alloc,
        \\{"full_text_search":{"query":"needle"},"graph_metric":{"index":"graph_idx","metric":"pagerank"},"graph_metric_rerank":{"index":"graph_idx","metric":"pagerank"},"graph_queries":{"walk":{"index":"graph_idx","traverse":{"start":{"keys":["doc:a"]}}}}}
    ,
        .{ .allocate = .alloc_always },
    );
    defer parsed.deinit();
    const search_request = requestWithoutGraphControls(parsed.value);
    try std.testing.expect(search_request.full_text_search != null);
    try std.testing.expect(search_request.graph_metric == null);
    try std.testing.expect(search_request.graph_metric_rerank == null);
    try std.testing.expect(search_request.graph_queries == null);
}

test "serverless graph HTTP result copies are allocation-failure safe" {
    const alloc = std.testing.allocator;
    var node_path = [_][]u8{ @constCast("doc-a"), @constCast("doc-b") };
    var edge_path = [_]query_mod.GraphPathHop{.{
        .from_doc_id = @constCast("doc-a"),
        .to_doc_id = @constCast("doc-b"),
        .edge_type = @constCast("cites"),
        .weight = 1.0,
        .direction = .out,
    }};
    const node = query_mod.GraphTraversalNode{
        .doc_id = @constCast("doc-b"),
        .depth = 1,
        .parent_doc_id = @constCast("doc-a"),
        .via_edge_type = @constCast("cites"),
        .path = &node_path,
        .edge_path = &edge_path,
    };

    const AllocationRunner = struct {
        fn run(a: Allocator, source: query_mod.GraphTraversalNode) !void {
            const copy = try dupGraphTraversalNodeAlloc(a, source);
            defer freeGraphTraversalNode(a, copy);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(alloc, AllocationRunner.run, .{node});
}

var test_nonce: std.atomic.Value(u64) = .init(0);

fn threadedIo() std.Io.Threaded {
    return std.Io.Threaded.init(std.heap.page_allocator, .{});
}

fn nowNs() u64 {
    var io_impl = threadedIo();
    defer io_impl.deinit();
    const now = std.Io.Timestamp.now(io_impl.io(), .awake);
    return @intCast(now.toNanoseconds());
}

fn tmpPath(buf: []u8, label: []const u8) [*:0]const u8 {
    const nonce = test_nonce.fetchAdd(1, .monotonic);
    const slice = std.fmt.bufPrint(buf, "/tmp/antfly-serverless-http-{s}-{d}-{d}\x00", .{
        label,
        nowNs(),
        nonce,
    }) catch unreachable;
    return @ptrCast(slice.ptr);
}

fn cleanupTmp(path: [*:0]const u8) void {
    var io_impl = threadedIo();
    defer io_impl.deinit();
    std.Io.Dir.cwd().deleteTree(io_impl.io(), std.mem.span(path)) catch {};
}

test "serverless graph metric compact admission charges actual final backing" {
    const a = std.testing.allocator;
    const n = 50_000;
    const rows = try a.alloc(usize, n);
    defer a.free(rows);
    for (rows, 0..) |*row, i| row.* = i;
    const exact = try graph_query_mod.GraphQueryEngine.compactMaterializationBytes(4, rows, n);
    try std.testing.expectEqual(n * 4 * @sizeOf(f64) + @sizeOf(graph_query_mod.GraphMetricColumns), exact);
    const query_runtime = @import("../query/runtime.zig");
    var budget = query_runtime.GraphMetricReadBudget{ .limits = .{ .max_retained_bytes = 2 * 1024 * 1024 } };
    try budget.chargeRetained(exact);
    const partial = try graph_query_mod.GraphQueryEngine.compactMaterializationBytes(4, rows[0..20_000], n);
    var small = query_runtime.GraphMetricReadBudget{ .limits = .{ .max_retained_bytes = 2 * 1024 * 1024 } };
    try std.testing.expectError(error.GraphMetricQueryBudgetExceeded, small.chargeRetained(partial));
    const zero = try graph_query_mod.GraphQueryEngine.compactMaterializationBytes(0, rows, n);
    try std.testing.expectEqual(@as(usize, 0), zero);
}

test "highlight query operational errors preserve public deadline and cancellation outcomes" {
    const a = std.testing.allocator;
    for ([_]anyerror{ error.Timeout, error.DeadlineExceeded, error.Canceled, error.Cancelled }) |err| {
        var response = (try queryOperationalFailureResponse(a, err)).?;
        defer response.deinit(a);
        if (err == error.Timeout or err == error.DeadlineExceeded) {
            try std.testing.expectEqual(@as(u16, 504), response.status);
            try std.testing.expectEqual(@as(?u32, 1), response.retry_after_seconds);
            const value = try std.json.parseFromSlice(std.json.Value, a, response.body, .{});
            defer value.deinit();
            try std.testing.expectEqualStrings("query_timeout", value.value.object.get("code").?.string);
            try std.testing.expect(value.value.object.get("retryable").?.bool);
        } else {
            try std.testing.expectEqual(@as(u16, 499), response.status);
            try std.testing.expectEqualStrings("client closed request", response.body);
        }
    }
    try std.testing.expect((try queryOperationalFailureResponse(a, error.OutOfMemory)) == null);
}

test "commit requirements serverless raw bounds precede resolution allocation and reads" {
    var failed = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    var handler: HttpHandler = undefined;
    handler.alloc = failed.allocator();
    const writes: [1025]db_types.BatchWrite = @splat(.{ .key = "same", .value = "{}" });
    try std.testing.expectError(error.CommitRequirementTooLarge, handler.resolveDirectTableBatchMutationsAlloc("docs", .{ .writes = &writes, .commit_requires = .direct_enrichments }, .{}));
    const operations: [16385]db_types.TransformOp = @splat(.{ .op = .unset, .path = "x" });
    try std.testing.expectError(error.CommitRequirementTooLarge, handler.resolveDirectTableBatchMutationsAlloc("docs", .{ .transforms = &.{.{ .key = "same", .operations = &operations }}, .commit_requires = .direct_enrichments }, .{}));
    try std.testing.expect(!failed.has_induced_failure);
}
