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
const CancellationToken = @import("antfly_cancellation").CancellationToken;
const metadata_api = @import("../metadata/api.zig");
const metadata_table_manager = @import("../metadata/table_manager.zig");
const metadata_transition_state = @import("../metadata/transition_state.zig");
const managed_embedder = @import("antfly_local_sources").inference_managed_embedder;
const query_embedding_cache = @import("antfly_inference_query_embedding_cache");
const cache_budget = @import("antfly_cache_budget");
const common_secrets = @import("antfly_local_sources").common_secrets;
const platform_time = @import("antfly_platform").time;
const scraping = @import("antfly_scraping");
const db_mod = @import("antfly_source_root").antfly_sources.selected_db;

pub const max_query_embedding_input_bytes: usize = 1024 * 1024;
pub const max_query_embedding_template_bytes: usize = 64 * 1024;
pub const default_query_embedding_timeout_ns: u64 = 30 * std.time.ns_per_s;
const db_embedder = @import("antfly_local_sources").storage_db_enrichment_embedder;
const algebraic_ir = @import("antfly_local_sources").storage_db_algebraic_ir;
const distributed_graph = @import("distributed_graph.zig");
const query_api = @import("antfly_local_sources").api_query;
const query_contract = @import("antfly_local_sources").api_query_contract;
const tables_api = @import("tables.zig");
const raft_reconciler = @import("../raft/reconciler.zig");

/// Only the embedder boundary knows that a socket, quota or provider failure
/// belongs to query embedding. Keep cancellation and unrelated errors intact.
pub fn embeddingProviderError(err: anyerror) anyerror {
    return switch (err) {
        error.ProviderTokenBudgetExceeded => error.QueryEmbeddingInputTooLarge,
        error.ProviderQuotaRegistryFull => error.QueryEmbeddingOverloaded,
        error.QueueFull,
        error.EmbedAdmissionRefused,
        error.InferenceCapacityUnavailable,
        error.InferenceCapabilitiesStale,
        error.RemoteCapabilityDiscoveryTransient,
        error.RemoteCapabilitySelectorAbsent,
        error.TlsTransportReadFailed,
        error.ResourceTemporarilyUnavailable,
        error.ConcurrencyUnavailable,
        => error.EmbedTransientFailure,
        error.EmbedRequestFailed,
        error.EmptyEmbeddingResponse,
        error.InvalidEmbeddingResponse,
        error.InvalidEmbeddingIdentity,
        error.EmbeddingIdentityMismatch,
        error.EmptyResponse,
        error.InvalidEmbeddingDimensions,
        error.SecretNotFound,
        error.InferenceEndpointAccessDenied,
        error.RemoteCapabilityDiscoveryRejected,
        error.InvalidInferenceCapabilities,
        error.IncompleteCapabilityLease,
        error.InvalidCapabilityRoutingToken,
        error.InvalidCapabilityRevision,
        error.InferenceCapabilitiesUnavailable,
        => error.EmbedUpstreamFailure,
        error.ConnectionRefused,
        error.ConnectionResetByPeer,
        error.NetworkUnreachable,
        error.HostUnreachable,
        error.TemporaryNameServerFailure,
        error.NameServerFailure,
        error.ConnectionTimedOut,
        => error.EmbedTransientFailure,
        else => err,
    };
}

/// Request handlers may recognize an already classified failure, but cannot
/// infer which provider was called from an underlying transport error.
pub fn queryEmbeddingOperationalError(err: anyerror) ?anyerror {
    return switch (err) {
        error.InferenceAttributionDenied,
        error.QueryEmbeddingInputTooLarge,
        error.QueryEmbeddingOverloaded,
        error.EmbedRateLimited,
        error.EmbedTransientFailure,
        error.EmbedUpstreamFailure,
        error.Timeout,
        => err,
        else => null,
    };
}

pub const CatalogSource = struct {
    ptr: *anyopaque,
    admin_snapshot: ?*const fn (ptr: *anyopaque) anyerror!metadata_api.AdminSnapshot = null,
    free_admin_snapshot: ?*const fn (ptr: *anyopaque, snapshot: *metadata_api.AdminSnapshot) void = null,

    fn adminSnapshot(self: CatalogSource) !?metadata_api.AdminSnapshot {
        const fn_ptr = self.admin_snapshot orelse return null;
        return try fn_ptr(self.ptr);
    }

    fn freeAdminSnapshot(self: CatalogSource, snapshot: *metadata_api.AdminSnapshot) void {
        const fn_ptr = self.free_admin_snapshot orelse return;
        fn_ptr(self.ptr, snapshot);
    }
};

pub const QueryRouter = struct {
    ptr: *anyopaque,
    route_query_to_read_schema: *const fn (ptr: *anyopaque, table_name: []const u8, req: *db_mod.types.SearchRequest) anyerror!void,

    fn route(self: QueryRouter, table_name: []const u8, req: *db_mod.types.SearchRequest) !void {
        return try self.route_query_to_read_schema(self.ptr, table_name, req);
    }
};

pub const Context = struct {
    catalog: CatalogSource,
    query_router: QueryRouter,
    query_planning: ?QueryPlanningContext = null,
    graph_execution_limits: @import("antfly_local_sources").graph_work_budget.Limits = .{},

    fn queryPlanning(self: Context) ?QueryPlanningContext {
        if (self.query_planning) |planning| return planning;
        return .{
            .ptr = self.catalog.ptr,
            .admin_snapshot = self.catalog.admin_snapshot orelse return null,
            .free_admin_snapshot = self.catalog.free_admin_snapshot orelse return null,
        };
    }

    /// Parse and semantically plan an internal query without depending on an
    /// HTTP request or response type. The returned request is owned by
    /// `alloc`.
    pub fn planQuery(
        self: Context,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        body: []const u8,
    ) !query_api.OwnedQueryRequest {
        var semantic_resolver = SemanticStatusResolver{ .planning = self.queryPlanning() };
        var request = try query_api.parseQueryRequest(alloc, semantic_resolver.iface(), table_name, body);
        request.req.graph_execution_limits = self.graph_execution_limits;
        if (request.req.usesInferenceBinding()) {
            if (semantic_resolver.planning) |planning| {
                if (planning.inference_connections) |connections| request.req.inference_binding = .{
                    .connections = connections,
                    .principal = planning.attribution_principal,
                    .metadata_json = planning.attribution_metadata_json,
                };
            }
        }
        return request;
    }

    /// Route a planned request to the schema generation that owns the read.
    pub fn routeQuery(self: Context, table_name: []const u8, req: *db_mod.types.SearchRequest) !void {
        return self.query_router.route(table_name, req);
    }
};

pub const QueryPlanningContext = struct {
    /// Borrowed only by the synchronous semantic planner and its embedder.
    derived_release: ?db_mod.types.SearchRequest.DerivedRelease = null,
    distinguish_missing_index: bool = false,
    retry_not_before_ns: ?*u64 = null,
    /// Borrowed from the coordinator's immutable query catalog cut. Carrying
    /// the selected producer config avoids another metadata read after alias
    /// resolution and excludes control-state receipts from embedder parsing.
    indexes_json: ?[]const u8 = null,
    ptr: *anyopaque,
    admin_snapshot: *const fn (ptr: *anyopaque) anyerror!metadata_api.AdminSnapshot,
    free_admin_snapshot: *const fn (ptr: *anyopaque, snapshot: *metadata_api.AdminSnapshot) void,
    antfly_provider: ?managed_embedder.AntflyProvider = null,
    io: ?std.Io = null,
    remote_content: ?*const scraping.RemoteContentConfig = null,
    inference_api_url: ?[]const u8 = null,
    inference_api_key: ?[]const u8 = null,
    inference_connections: ?*const @import("antfly_local_sources").common_config.Config.ConnectionsConfig = null,
    secret_store: ?*common_secrets.FileStore = null,
    provider_runtime: ?*managed_embedder.ProviderRuntime = null,
    query_embedding_cache: ?*query_embedding_cache.QueryEmbeddingCache = null,
    query_embedding_budget: ?*cache_budget.CacheBudget = null,
    query_embedding_security_domain: managed_embedder.QueryCacheSecurityDomain = .internal,
    query_embedding_security_scope: []const u8 = "internal",
    attribution_principal: ?[]const u8 = null,
    attribution_metadata_json: []const u8 = "",
    query_embedding_deadline_ns: ?u64 = null,
    query_cancellation: ?CancellationToken = null,
    request_id: []const u8 = "",

    fn adminSnapshot(self: QueryPlanningContext) !metadata_api.AdminSnapshot {
        return try self.admin_snapshot(self.ptr);
    }

    fn freeAdminSnapshot(self: QueryPlanningContext, snapshot: *metadata_api.AdminSnapshot) void {
        self.free_admin_snapshot(self.ptr, snapshot);
    }
};

pub const QueryEmbeddingCache = struct {
    cache: *query_embedding_cache.QueryEmbeddingCache,
    budget: *cache_budget.CacheBudget,
};

pub const QueryAdmission = @import("antfly_local_sources").api_query_response.ProviderAdmission;

pub const QueryEmbeddingOptions = struct {
    admission: ?*QueryAdmission = null,
    retry_not_before_ns: ?*u64 = null,
    storage: ?QueryEmbeddingCache = null,
    domain: managed_embedder.QueryCacheSecurityDomain = .internal,
    scope: []const u8 = "internal",
    deadline_ns: ?u64 = null,
    cancellation: ?CancellationToken = null,
    request_id: []const u8 = "",
};

const QueryComputeContext = struct {
    admission: ?*QueryAdmission,
    prepared: *const managed_embedder.ManagedEmbedder.PreparedQueryEmbedding,
    text: []const u8,
    embedding_template: ?[]const u8,
    retry_not_before_ns: ?*u64,

    fn run(ptr: *anyopaque, alloc: std.mem.Allocator) ![]f32 {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        _ = db_mod.enrichment_types.interactive_embed_inflight.fetchAdd(1, .monotonic);
        defer _ = db_mod.enrichment_types.interactive_embed_inflight.fetchSub(1, .monotonic);
        const outcome = self.prepared.embedWithRetryHint(alloc, self.text, self.embedding_template, self.retry_not_before_ns);
        // Check before the cache can publish a vector or share a failure
        // with waiters that have independent credentials and revisions.
        if (self.admission) |admission| admission.revalidate() catch {
            if (outcome) |vector| alloc.free(vector) else |_| {}
            return error.QueryEmbeddingProducerDenied;
        };
        return outcome;
    }
};

pub fn computeManagedQueryVector(
    runtime: *const managed_embedder.ManagedEmbedder,
    alloc: std.mem.Allocator,
    index_name: []const u8,
    text: []const u8,
    embedding_template: ?[]const u8,
    options: QueryEmbeddingOptions,
) ![]f32 {
    if (text.len > max_query_embedding_input_bytes) return error.QueryEmbeddingInputTooLarge;
    if (embedding_template) |value| {
        if (value.len > max_query_embedding_template_bytes) return error.QueryEmbeddingInputTooLarge;
    }
    if (options.retry_not_before_ns) |hint| hint.* = 0;
    const deadline = effectiveQueryEmbeddingDeadlineNs(options.deadline_ns, platform_time.monotonicNs());
    var attempt: usize = 0;
    while (true) : (attempt += 1) {
        if (options.admission) |admission| try admission.revalidate();
        if (deadline <= platform_time.monotonicNs()) return error.Timeout;
        var prepared = runtime.prepareAdmittedQueryEmbedding(
            alloc,
            index_name,
            deadline,
            options.cancellation,
            options.request_id,
            options.retry_not_before_ns,
            embedding_template != null,
            if (options.admission) |admission| .{ .ptr = admission, .check = QueryAdmission.check } else null,
        ) catch |err| {
            if (options.admission) |admission| try admission.revalidate();
            if (err == error.InferenceCapabilitiesStale and attempt == 0) continue;
            return embeddingProviderError(err);
        };
        defer prepared.deinit(alloc);
        var compute = QueryComputeContext{ .admission = options.admission, .prepared = &prepared, .text = text, .embedding_template = embedding_template, .retry_not_before_ns = options.retry_not_before_ns };
        const result = computePreparedQueryVector(&compute, alloc, options, deadline) catch |err| {
            if (options.admission) |admission| try admission.revalidate();
            // Never publish a different revision under the rejected cache key.
            if (err == error.InferenceCapabilitiesStale and attempt == 0) continue;
            return embeddingProviderError(err);
        };
        errdefer alloc.free(result);
        if (options.admission) |admission| try admission.revalidate();
        return result;
    }
}

fn computePreparedQueryVector(compute: *QueryComputeContext, alloc: std.mem.Allocator, options: QueryEmbeddingOptions, deadline: u64) ![]f32 {
    const storage = options.storage orelse return QueryComputeContext.run(compute, alloc);
    const cache_deadline = storage.cache.deadlineFromNative(deadline);
    if (compute.embedding_template == null) {
        const key = compute.prepared.cacheKey(options.domain, options.scope, compute.text) catch |err| switch (err) {
            error.QueryEmbeddingNotCacheable => return storage.cache.computeUncached(alloc, cache_deadline, compute, QueryComputeContext.run),
            else => return err,
        };
        return storage.cache.getOrComputeWithRetryHint(storage.budget, alloc, key, cache_deadline, options.cancellation orelse .none, compute, QueryComputeContext.run, options.retry_not_before_ns, if (compute.prepared.cacheHasFixedExpiration()) .fixed else .sliding);
    }
    return storage.cache.computeUncached(alloc, cache_deadline, compute, QueryComputeContext.run);
}

fn effectiveQueryEmbeddingDeadlineNs(request_deadline_ns: ?u64, now_ns: u64) u64 {
    return request_deadline_ns orelse now_ns +| default_query_embedding_timeout_ns;
}

pub fn planSemanticQuery(
    planning: QueryPlanningContext,
    alloc: std.mem.Allocator,
    table_name: []const u8,
    index_name: []const u8,
    semantic_search: []const u8,
    embedding_template: ?[]const u8,
    limit: u32,
) !db_mod.types.DenseKnnQuery {
    return (try planSemanticQueryKind(false, planning, alloc, table_name, index_name, semantic_search, embedding_template, limit)).dense;
}

pub fn planSemanticQueryKind(
    allow_sparse: bool,
    planning: QueryPlanningContext,
    alloc: std.mem.Allocator,
    table_name: []const u8,
    index_name: []const u8,
    semantic_search: []const u8,
    embedding_template: ?[]const u8,
    limit: u32,
) !query_contract.SemanticQuery {
    var admission = QueryAdmission{
        .release = planning.derived_release,
        .cancellation = planning.query_cancellation,
        .deadline_ns = planning.query_embedding_deadline_ns,
    };
    const result = planAdmittedQuery(allow_sparse, planning, alloc, table_name, index_name, semantic_search, embedding_template, limit, &admission) catch |err| {
        try admission.revalidate();
        return err;
    };
    errdefer result.deinit(alloc);
    // Cache hits and coalesced waiters need their own check. Neither ran
    // the provider callback on this admission.
    try admission.revalidate();
    return result;
}

fn planAdmittedQuery(
    allow_sparse: bool,
    planning: QueryPlanningContext,
    alloc: std.mem.Allocator,
    table_name: []const u8,
    index_name: []const u8,
    semantic_search: []const u8,
    embedding_template: ?[]const u8,
    limit: u32,
    admission: *QueryAdmission,
) !query_contract.SemanticQuery {
    if (semantic_search.len > max_query_embedding_input_bytes) return error.QueryEmbeddingInputTooLarge;
    if (embedding_template) |value| {
        if (value.len > max_query_embedding_template_bytes) return error.QueryEmbeddingInputTooLarge;
    }
    const now_ns = platform_time.monotonicNs();
    const embedding_deadline_ns = effectiveQueryEmbeddingDeadlineNs(planning.query_embedding_deadline_ns, now_ns);
    admission.deadline_ns = embedding_deadline_ns;
    if (embedding_deadline_ns <= now_ns) return error.Timeout;

    var snapshot: ?metadata_api.AdminSnapshot = if (planning.indexes_json == null) try planning.adminSnapshot() else null;
    defer if (snapshot) |*value| planning.freeAdminSnapshot(value);
    const indexes_json = planning.indexes_json orelse (tables_api.findTableByName(&snapshot.?, table_name) orelse return error.TableNotFound).indexes_json;
    try admission.revalidate();
    var runtime = managed_embedder.ManagedEmbedder.initFromIndexesJsonWithOptions(alloc, indexes_json, .{
        .admission_guard = if (admission.release != null) .{ .ptr = admission, .check = QueryAdmission.check } else null,
        .antfly_provider = planning.antfly_provider,
        .io = planning.io,
        .deadline_ns = embedding_deadline_ns,
        .cancellation = planning.query_cancellation,
        .remote_content = planning.remote_content,
        .inference_api_url = planning.inference_api_url,
        .inference_api_key = planning.inference_api_key,
        .inference_connections = planning.inference_connections,
        .attribution_principal = planning.attribution_principal,
        .attribution_metadata_json = planning.attribution_metadata_json,
        .defer_attribution_denial = true,
        .secret_store = planning.secret_store,
        .provider_runtime = planning.provider_runtime,
        .remote_capability_cache = if (planning.provider_runtime) |runtime| &runtime.remote_capability_cache else null,
        .request_id = planning.request_id,
    }) catch |err| return embeddingProviderError(err);
    defer runtime.deinit();

    if (allow_sparse and runtime.isSparseQueryIndex(index_name)) {
        _ = db_mod.enrichment_types.interactive_embed_inflight.fetchAdd(1, .monotonic);
        defer _ = db_mod.enrichment_types.interactive_embed_inflight.fetchSub(1, .monotonic);
        const embedding = runtime.embedSparseQuery(alloc, index_name, semantic_search, embedding_template, embedding_deadline_ns, planning.query_cancellation, planning.request_id, planning.retry_not_before_ns) catch |err|
            return embeddingProviderError(err);
        return .{ .sparse = .{ .indices = embedding.indices, .values = embedding.values, .k = limit } };
    }
    return .{
        .dense = .{
            .vector = computeManagedQueryVector(&runtime, alloc, index_name, semantic_search, embedding_template, .{
                .admission = if (admission.release != null) admission else null,
                .storage = if (planning.query_embedding_cache) |cache|
                    if (planning.query_embedding_budget) |budget| .{ .cache = cache, .budget = budget } else null
                else
                    null,
                .domain = planning.query_embedding_security_domain,
                .scope = planning.query_embedding_security_scope,
                .deadline_ns = embedding_deadline_ns,
                .cancellation = planning.query_cancellation,
                .request_id = planning.request_id,
                .retry_not_before_ns = planning.retry_not_before_ns,
            }) catch |err| {
                if (planning.distinguish_missing_index and err == error.EmbeddingIndexNotFound) {
                    // A declared vector index without a query embedder retains its
                    // dependency error. Only an absent catalog name is a 404.
                    if (try @import("indexes.zig").lookupSingleIndexConfig(alloc, indexes_json, index_name)) |found| {
                        var config = found;
                        config.deinit();
                    } else return error.QueryIndexNotFound;
                }
                return err;
            },
            .k = limit,
        },
    };
}

pub fn resolveDenseQuery(
    planning: QueryPlanningContext,
    alloc: std.mem.Allocator,
    table_name: []const u8,
    index_name: []const u8,
    semantic_search: []const u8,
    embedding_template: ?[]const u8,
    limit: u32,
) !db_mod.types.DenseKnnQuery {
    return try planSemanticQuery(
        planning,
        alloc,
        table_name,
        index_name,
        semantic_search,
        embedding_template,
        limit,
    );
}

test "semantic query planning reuses equivalent embeddings across tables and isolates principals" {
    const alloc = std.testing.allocator;
    try std.testing.expectEqual(@as(u64, 123 + default_query_embedding_timeout_ns), effectiveQueryEmbeddingDeadlineNs(null, 123));
    try std.testing.expectEqual(@as(u64, 456), effectiveQueryEmbeddingDeadlineNs(456, 123));
    const FakeCatalog = struct {
        const indexes_json =
            \\{"semantic_idx":{"type":"embeddings","field":"body","dimension":3,"embedder":{"provider":"antfly","model":"antflydb/test-embedder"}}}
        ;

        fn adminSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
            return .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{
                    .{ .table_id = 1, .name = "docs_a", .schema_json = "{}", .indexes_json = indexes_json, .placement_role = "data" },
                    .{ .table_id = 2, .name = "docs_b", .schema_json = "{}", .indexes_json = indexes_json, .placement_role = "data" },
                })[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };
        }

        fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
    };
    const FakeProvider = struct {
        calls: usize = 0,
        failure: ?anyerror = null,
        revoked: bool = false,
        withdraw_on_dispatch: bool = false,
        stopped: std.atomic.Value(bool) = .init(false),
        stop_on_check: bool = false,
        stop_on_dispatch: bool = false,

        fn check(ptr: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.revoked) return error.Forbidden;
            if (self.stop_on_check) self.stopped.store(true, .release);
        }

        fn revokeOnHit(ptr: *anyopaque, _: query_embedding_cache.Key) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.revoked = true;
        }

        fn provider(self: *@This()) managed_embedder.AntflyProvider {
            return .{
                .ptr = self,
                .embed_dense_texts = embedDense,
                .embed_sparse_texts = embedSparse,
            };
        }

        fn dispatch(self: *@This()) !void {
            if (self.withdraw_on_dispatch) self.revoked = true;
            if (self.stop_on_dispatch) self.stopped.store(true, .release);
            if (self.failure) |err| return err;
        }

        fn embedDense(ptr: *anyopaque, inner_alloc: std.mem.Allocator, _: []const u8, texts: []const []const u8) ![][]f32 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try self.dispatch();
            const vectors = try inner_alloc.alloc([]f32, texts.len);
            errdefer inner_alloc.free(vectors);
            var initialized: usize = 0;
            errdefer for (vectors[0..initialized]) |vector| inner_alloc.free(vector);
            for (vectors) |*vector| {
                vector.* = try inner_alloc.dupe(f32, &.{ 1, 2, 3 });
                initialized += 1;
            }
            return vectors;
        }

        fn embedSparse(ptr: *anyopaque, inner_alloc: std.mem.Allocator, _: []const u8, _: []const []const u8) ![]db_embedder.SparseEmbedding {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.dispatch();
            const batch = try inner_alloc.alloc(db_embedder.SparseEmbedding, 1);
            errdefer inner_alloc.free(batch);
            const indices = try inner_alloc.dupe(u32, &.{17});
            errdefer inner_alloc.free(indices);
            batch[0] = .{ .indices = indices, .values = try inner_alloc.dupe(f32, &.{0.75}) };
            return batch;
        }
    };

    var budget = cache_budget.CacheBudget.init(1024 * 1024);
    var cache = query_embedding_cache.QueryEmbeddingCache.init(alloc, std.Io.Threaded.global_single_threaded.io(), .{});
    defer cache.deinit(&budget);
    var provider = FakeProvider{};
    const base: QueryPlanningContext = .{
        .ptr = undefined,
        .admin_snapshot = FakeCatalog.adminSnapshot,
        .free_admin_snapshot = FakeCatalog.freeAdminSnapshot,
        .antfly_provider = provider.provider(),
        .query_embedding_cache = &cache,
        .query_embedding_budget = &budget,
        .query_embedding_security_domain = .principal,
        .query_embedding_security_scope = "alice",
    };

    var sparse = base;
    sparse.indexes_json =
        \\{"lex":{"type":"embeddings","field":"body","sparse":true,"embedder":{"provider":"antfly","model":"antflydb/test-sparse"}}}
    ;
    const sparse_query = try planSemanticQueryKind(true, sparse, alloc, "docs_a", "lex", "query", null, 5);
    defer sparse_query.deinit(alloc);
    try std.testing.expectEqualSlices(u32, &.{17}, sparse_query.sparse.indices);
    try std.testing.expectEqualSlices(f32, &.{0.75}, sparse_query.sparse.values);

    const first = try planSemanticQuery(base, alloc, "docs_a", "semantic_idx", "same query", null, 5);
    defer alloc.free(first.vector);
    const equivalent = try planSemanticQuery(base, alloc, "docs_b", "semantic_idx", "same query", null, 5);
    defer alloc.free(equivalent.vector);
    try std.testing.expectEqual(@as(usize, 1), provider.calls);
    try std.testing.expectEqualSlices(f32, first.vector, equivalent.vector);

    var other_principal = base;
    other_principal.query_embedding_security_scope = "bob";
    const isolated = try planSemanticQuery(other_principal, alloc, "docs_b", "semantic_idx", "same query", null, 5);
    defer alloc.free(isolated.vector);
    try std.testing.expectEqual(@as(usize, 2), provider.calls);

    const templated = try planSemanticQuery(base, alloc, "docs_a", "semantic_idx", "same query", "{{this}}", 5);
    defer alloc.free(templated.vector);
    const templated_again = try planSemanticQuery(base, alloc, "docs_a", "semantic_idx", "same query", "{{this}}", 5);
    defer alloc.free(templated_again.vector);
    try std.testing.expectEqual(@as(usize, 4), provider.calls);
    try std.testing.expectEqual(@as(u64, 2), cache.stats(&budget).uncached_computations);

    const oversized = try alloc.alloc(u8, max_query_embedding_input_bytes + 1);
    defer alloc.free(oversized);
    @memset(oversized, 'x');
    try std.testing.expectError(
        error.QueryEmbeddingInputTooLarge,
        planSemanticQuery(base, alloc, "docs_a", "semantic_idx", oversized, null, 5),
    );
    try std.testing.expectEqual(@as(usize, 4), provider.calls);

    const oversized_template = try alloc.alloc(u8, max_query_embedding_template_bytes + 1);
    defer alloc.free(oversized_template);
    @memset(oversized_template, 'x');
    try std.testing.expectError(
        error.QueryEmbeddingInputTooLarge,
        planSemanticQuery(base, alloc, "docs_a", "semantic_idx", "same query", oversized_template, 5),
    );
    try std.testing.expectEqual(@as(usize, 4), provider.calls);

    var expired = base;
    expired.query_embedding_deadline_ns = 1;
    try std.testing.expectError(
        error.Timeout,
        planSemanticQuery(expired, alloc, "docs_a", "semantic_idx", "same query", null, 5),
    );
    try std.testing.expectEqual(@as(usize, 4), provider.calls);

    var guarded = base;
    guarded.derived_release = db_mod.types.SearchRequest.DerivedRelease.init(&provider, FakeProvider.check);
    guarded.query_cancellation = CancellationToken.fromAtomic(&provider.stopped);
    // A positive admission may have waited past cancellation. Neither a
    // cache hit nor a new model attempt may consume the result.
    provider.stop_on_check = true;
    for ([_][]const u8{ "same query", "different query" }) |text| {
        provider.stopped.store(false, .release);
        try std.testing.expectError(error.Cancelled, planSemanticQuery(guarded, alloc, "docs_a", "semantic_idx", text, null, 5));
        try std.testing.expect(provider.stopped.load(.acquire));
    }
    try std.testing.expectEqual(@as(usize, 4), provider.calls);
    provider.stop_on_check = false;
    provider.stopped.store(false, .release);
    // A hit borrows no provider, but can still pause after pinning the vector.
    cache.setLifecycleHook(.{ .ptr = &provider, .after_pin = FakeProvider.revokeOnHit });
    try std.testing.expectError(error.Forbidden, planSemanticQuery(guarded, alloc, "docs_a", "semantic_idx", "same query", null, 5));
    cache.setLifecycleHook(null);
    try std.testing.expect(provider.revoked);
    try std.testing.expectEqual(@as(usize, 4), provider.calls);

    // A denied producer must not publish its answer into a shared cache.
    provider.revoked = false;
    provider.withdraw_on_dispatch = true;
    try std.testing.expectError(error.Forbidden, planSemanticQuery(guarded, alloc, "docs_a", "semantic_idx", "new question", null, 5));
    try std.testing.expect(provider.revoked);
    try std.testing.expectEqual(@as(usize, 5), provider.calls);
    provider.revoked = false;
    provider.withdraw_on_dispatch = false;
    const retry = try planSemanticQuery(guarded, alloc, "docs_a", "semantic_idx", "new question", null, 5);
    defer alloc.free(retry.vector);
    try std.testing.expectEqual(@as(usize, 6), provider.calls);

    provider.failure = error.ConnectionRefused;
    try std.testing.expectError(error.EmbedTransientFailure, planSemanticQuery(base, alloc, "docs_a", "semantic_idx", "refused", null, 5));
    try std.testing.expectError(error.EmbedTransientFailure, planSemanticQueryKind(true, sparse, alloc, "docs_a", "lex", "refused", null, 5));

    // The same provider failure must not invite a retry after the request
    // loses its grant or is cancelled while the provider is running.
    sparse.derived_release = guarded.derived_release;
    sparse.query_cancellation = guarded.query_cancellation;
    for ([_]bool{ false, true }) |is_sparse| {
        const planning = if (is_sparse) sparse else guarded;
        const index_name: []const u8 = if (is_sparse) "lex" else "semantic_idx";
        provider.withdraw_on_dispatch = true;
        try std.testing.expectError(error.Forbidden, planSemanticQueryKind(is_sparse, planning, alloc, "docs_a", index_name, "withdrawn during refusal", null, 5));
        try std.testing.expect(provider.revoked);
        provider.revoked = false;
        provider.withdraw_on_dispatch = false;

        provider.stop_on_dispatch = true;
        try std.testing.expectError(error.Cancelled, planSemanticQueryKind(is_sparse, planning, alloc, "docs_a", index_name, "cancelled during refusal", null, 5));
        try std.testing.expect(provider.stopped.load(.acquire));
        provider.stopped.store(false, .release);
        provider.stop_on_dispatch = false;
    }

    provider.failure = null;
    provider.withdraw_on_dispatch = true;
    try std.testing.expectError(error.Forbidden, planSemanticQueryKind(true, sparse, alloc, "docs_a", "lex", "withdrawn", null, 5));
    try std.testing.expect(provider.revoked);
}

const SemanticStatusResolver = struct {
    planning: ?QueryPlanningContext,

    fn iface(self: *SemanticStatusResolver) query_contract.SemanticResolver {
        return .{
            .ptr = self,
            .vtable = &.{
                .resolve_dense_query = resolveDenseQueryImpl,
            },
        };
    }

    fn resolveDenseQueryImpl(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        index_name: []const u8,
        semantic_search: []const u8,
        embedding_template: ?[]const u8,
        limit: u32,
    ) !db_mod.types.DenseKnnQuery {
        const self: *SemanticStatusResolver = @ptrCast(@alignCast(ptr));
        return try planSemanticQuery(self.planning orelse return error.UnsupportedQueryRequest, alloc, table_name, index_name, semantic_search, embedding_template, limit);
    }
};
