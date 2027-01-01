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

//! Physical local-query provider. The storage archive owns and closes the DB;
//! this component borrows that opaque handle for one complete query and returns
//! one encoded response. Index internals never cross the ABI. The provider is
//! co-located with the storage kernel. Private DB layout checks belong to its
//! capability issuer; the independently compiled dispatcher sees no DB type.

const std = @import("std");
const record_reader = @import("antfly-json").records;
const abi = @import("local_query_abi");
const error_identity = @import("kernel_error_identity");
const db_mod = @import("antfly_source_root").antfly_sources.selected_db;
const query_api = @import("antfly_local_sources").api_query;
const local_query = @import("antfly_source_root").antfly_sources.local_query;
const distributed_graph = @import("antfly_local_sources").api_local_graph;
const aggregation_plan = @import("../api/aggregation_plan.zig");
const local_query_contract = @import("antfly_local_sources").api_local_query_contract;

/// Issue a synchronous execution capability only after validating the caller's
/// existing native DB borrow in the physical owner. The donor remains owned
/// and admitted by its caller; no stack-backed adapter or allocator is retained.
pub fn issue(
    borrow: *const abi.CheckedDbBorrow,
    out_execution: *abi.QueryExecution,
    out_failure: *abi.FailureIdentity,
) callconv(.c) abi.Status {
    out_execution.* = .{};
    out_failure.* = .{};
    const db = borrow.resolve(db_mod.DB) catch |err| return fail(err, .validate_request, out_failure);
    out_execution.* = .{ .context = db, .execute_fn = executeIssued };
    return .ok;
}

pub fn issueForDb(db: *db_mod.DB) abi.QueryExecution {
    return .{ .context = db, .execute_fn = executeIssued };
}

fn executeIssued(context: ?*anyopaque, request: *const abi.LocalQueryRequest, out_response: *abi.QueryOwnedResponse, out_failure: *abi.FailureIdentity) callconv(.c) abi.Status {
    out_response.* = .{};
    out_failure.* = .{};
    const pointer = context orelse return fail(error.InvalidArgument, .validate_request, out_failure);
    if (@intFromPtr(pointer) % @alignOf(db_mod.DB) != 0) return fail(error.InvalidArgument, .validate_request, out_failure);
    const db: *db_mod.DB = @ptrCast(@alignCast(pointer));
    return executeForDb(db, request, out_response, out_failure);
}

fn executeForDb(live_db: *db_mod.DB, request: *const abi.LocalQueryRequest, out_response: *abi.QueryOwnedResponse, out_failure: *abi.FailureIdentity) abi.Status {
    out_response.* = .{};
    out_failure.* = .{};
    if (request.version != abi.query_request_version)
        return fail(error.InvalidAbiVersion, .validate_request, out_failure);
    const table_name = request.table_name.slice();
    if (table_name.len == 0 or request.request_json.len == 0)
        return fail(error.InvalidArgument, .validate_request, out_failure);

    const alloc = std.heap.c_allocator;
    // Envelope inspection belongs to the requested operation. Preserve its
    // diagnostic stage even when malformed JSON fails before dispatch.
    const json_parse_stage: abi.LocalQueryOperation = switch (request.kind) {
        .search => parseOperation(request.dialect),
        .graph_expand => .parse_graph_expand,
        .graph_hydrate => .parse_graph_hydrate,
        .graph_edges => .parse_graph_edges,
        .text_stats => .text_stats,
        .algebraic_partials => .algebraic_partials,
        .preflight => .preflight,
    };
    var parsed = std.json.parseFromSlice(std.json.Value, alloc, request.request_json.slice(), .{}) catch |err|
        return fail(if (err == error.OutOfMemory) err else error.InvalidQueryRequest, json_parse_stage, out_failure);
    defer parsed.deinit();
    var body = parsed.value;
    if (body == .object) if (body.object.get("query_request")) |nested| {
        body = nested;
    };
    if (body == .object) if (body.object.get("query_json")) |nested| {
        if (nested == .string) body = std.json.parseFromSliceLeaky(std.json.Value, parsed.arena.allocator(), nested.string, .{}) catch |err|
            return fail(if (err == error.OutOfMemory) err else error.InvalidQueryRequest, json_parse_stage, out_failure);
    };
    // Retained data owns historical document versions. The live owner still
    // decides who may read those versions, through the last encoded byte.
    const retained_request = body == .object and body.object.contains("_native_cut");
    if (retained_request and request.dialect != .internal)
        return fail(error.InvalidQueryRequest, .validate_request, out_failure);
    var policy = if (retained_request)
        live_db.beginSearchPolicyLease() catch |err| return fail(err, .validate_request, out_failure)
    else
        null;
    defer if (policy) |*lease| lease.release();
    const status = dispatchLocalQuery(live_db, request, body, parsed.value, out_response, out_failure);
    if (status == .ok) if (policy) |*lease| lease.check() catch |err| {
        alloc.free(out_response.buffer.slice());
        out_response.* = .{};
        return fail(err, .validate_request, out_failure);
    };
    return status;
}

fn dispatchLocalQuery(
    live_db: *db_mod.DB,
    request: *const abi.LocalQueryRequest,
    body: std.json.Value,
    envelope: std.json.Value,
    out_response: *abi.QueryOwnedResponse,
    out_failure: *abi.FailureIdentity,
) abi.Status {
    const alloc = std.heap.c_allocator;
    const table_name = request.table_name.slice();
    var retained: ?db_mod.DB = null;
    defer if (retained) |*cut| cut.close();
    if (body == .object) if (body.object.get("_native_cut")) |input| {
        const bytes = std.json.Stringify.valueAlloc(alloc, input, .{}) catch |err| return fail(err, .validate_request, out_failure);
        defer alloc.free(bytes);
        var descriptor = record_reader.parseFromSlice(@typeInfo(@FieldType(db_mod.types.SearchRequest, "native_query_cut")).optional.child, alloc, bytes, .{}) catch |err| return fail(err, .validate_request, out_failure);
        defer descriptor.deinit();
        if (!descriptor.value.create and descriptor.value.cover.len > 1) {
            // The public coordinator sends the original cover to one current
            // carrier. Physical storage owns all lazy remote generation leases.
            if (request.kind != .search and request.kind != .preflight) return fail(error.UnsupportedQueryRequest, .validate_request, out_failure);
            var cover = @import("native_retained_cover.zig").Owner.init(alloc, live_db, table_name, descriptor.value, requestCancellationToken(request)) catch |err| return fail(err, .validate_request, out_failure);
            defer cover.deinit();
            const query_json = std.json.Stringify.valueAlloc(alloc, body, .{}) catch |err| return fail(err, .validate_request, out_failure);
            defer alloc.free(query_json);
            var owned = query_api.parseQueryRequest(alloc, null, table_name, query_json) catch |err| return fail(err, .validate_request, out_failure);
            defer owned.deinit(alloc);
            @import("antfly_local_sources").storage_local_query_controls.applyExecutionOptions(&owned.req, request.execution_options);
            owned.req.cancellation = requestCancellationToken(request);
            if (request.has_execution_deadline != 0) owned.req.execution_deadline_ns = request.execution_deadline_ns;
            if (request.kind == .preflight) {
                const max_work: u32 = if (envelope.object.get("max_work")) |value| if (value == .integer) std.math.cast(u32, value.integer) orelse return fail(error.InvalidQueryRequest, .preflight, out_failure) else return fail(error.InvalidQueryRequest, .preflight, out_failure) else 0;
                var summary = cover.preflight(alloc, owned.req, max_work) catch |err| return fail(err, .preflight, out_failure);
                defer summary.deinit(alloc);
                const summary_bytes = std.json.Stringify.valueAlloc(alloc, summary, .{}) catch |err| return fail(err, .preflight, out_failure);
                out_response.buffer = .{ .ptr = summary_bytes.ptr, .len = @intCast(summary_bytes.len) };
                return .ok;
            }
            const response = cover.execute(alloc, owned.req) catch |err| return fail(err, executeOperation(request.dialect), out_failure);
            out_response.* = .{ .buffer = .{ .ptr = response.json.ptr, .len = @intCast(response.json.len) }, .identity_read_generation = response.identity_read_generation orelse 0, .has_identity_read_generation = @intFromBool(response.identity_read_generation != null) };
            return .ok;
        }
        var direct = descriptor.value;
        if (!direct.create and direct.cover.len == 1) {
            // One original range needs one physical executor. Keep its origin
            // namespace while avoiding a nested coordinator and duplicate work
            // accounting. This also retains native readonly-backend handling.
            direct = direct.forGroup(direct.cover[0].group_id) catch |err| return fail(err, .validate_request, out_failure);
        }
        retained = live_db.openQueryCut(direct, requestCancellationToken(request)) catch |err| return fail(err, .validate_request, out_failure);
    };
    const db: *db_mod.DB = if (retained) |*cut| cut else live_db;

    return switch (request.kind) {
        .search => executeSearch(request, db, table_name, out_response, out_failure),
        .graph_expand => executeGraphExpand(request, db, table_name, &out_response.buffer, out_failure),
        .graph_hydrate => executeGraphHydrate(request, db, &out_response.buffer, out_failure),
        .graph_edges => executeGraphEdges(request, db, &out_response.buffer, out_failure),
        .text_stats => executeTextStats(request, db, table_name, &out_response.buffer, out_failure),
        .algebraic_partials => executeAlgebraicPartials(request, db, &out_response.buffer, out_failure),
        .preflight => executePreflight(request, db, table_name, &out_response.buffer, out_failure),
    };
}

fn executeSearch(
    request: *const abi.LocalQueryRequest,
    db: *db_mod.DB,
    table_name: []const u8,
    out_response: *abi.QueryOwnedResponse,
    out_failure: *abi.FailureIdentity,
) abi.Status {
    const alloc = std.heap.c_allocator;
    if (request.dialect == .public) query_api.validateStoragePublicQueryRequest(alloc, request.request_json.slice()) catch |err|
        return fail(err, parseOperation(request.dialect), out_failure);
    var owned = switch (request.dialect) {
        .internal => query_api.parseQueryRequest(
            alloc,
            null,
            table_name,
            request.request_json.slice(),
        ),
        .public => query_api.parsePublicQueryRequest(
            alloc,
            null,
            table_name,
            request.request_json.slice(),
        ),
    } catch |err| return fail(err, parseOperation(request.dialect), out_failure);
    defer owned.deinit(alloc);
    // Public C ABI queries name this database's owning table. Preserve that
    // namespace when canonicalizing explicit self-table start identities.
    if (request.dialect == .public) owned.req.graph_owning_table = table_name;

    @import("antfly_local_sources").storage_local_query_controls.applyExecutionOptions(&owned.req, request.execution_options);
    if (request.has_execution_deadline != 0) {
        owned.req.execution_deadline_ns = if (owned.req.execution_deadline_ns) |parsed_deadline|
            @min(parsed_deadline, request.execution_deadline_ns)
        else
            request.execution_deadline_ns;
    }
    owned.req.cancellation = requestCancellationToken(request);
    @import("antfly_local_sources").api_local_query_contract.checkQueryDeadline(owned.req) catch |err|
        return fail(err, executeOperation(request.dialect), out_failure);

    var execution_req = owned.req;
    if (db.open_mode == .query_readonly) if (execution_req.remote_snapshot) |token| if (std.mem.startsWith(u8, token, "native2:")) {
        // This DB already owns the authenticated retained generation. Public
        // capabilities identify that generation, not a text-index snapshot;
        // forwarding them would reopen or recapture it on remote storage.
        execution_req.remote_snapshot = null;
        execution_req.native_query_cut = null;
        execution_req.identity_read_generation = null;
    };
    // A raw shard page leaves reduction to its coordinator. A retained
    // replay carries the whole original cover, even when it has one range.
    // That owner alone can fold the original rows. Use the descriptor from
    // before narrowing the cut to the already-open physical generation.
    const raw = request.execution_options.enabled != 0 and request.execution_options.raw_search_result != 0;
    const finalize_aggregations = execution_req.aggregations_json.len != 0 and
        (!raw or owned.req.usesRetainedQueryCarrier());
    const statement = if (finalize_aggregations)
        db.tryStatementAggregation(alloc, execution_req) catch |err| return fail(err, executeOperation(request.dialect), out_failure)
    else
        null;
    var lease: ?db_mod.DB.QueryReadLease = if (finalize_aggregations and statement == null)
        db.beginQueryReadLease() catch |err| return fail(err, executeOperation(request.dialect), out_failure)
    else
        null;
    defer if (lease) |*held| held.release();
    const captured: db_mod.SearchWithDenseProfileResult = if (statement) |page|
        .{ .request = page.request, .result = page.result }
    else if (lease) |*held|
        held.search(alloc, execution_req) catch |err| return fail(err, executeOperation(request.dialect), out_failure)
    else if (owned.req.profile)
        db.searchWithDenseProfile(alloc, execution_req) catch |err|
            return fail(err, executeOperation(request.dialect), out_failure)
    else blk: {
        const unprofiled = db.searchWithCapturedRequest(alloc, execution_req) catch |err|
            return fail(err, executeOperation(request.dialect), out_failure);
        break :blk .{ .request = unprofiled.request, .result = unprofiled.result };
    };
    var result = captured.result;
    defer result.deinit();
    result.retained_capture = db.retained_capture;
    var meta: query_api.QueryResponseMeta = .{
        .remote_snapshot = if (owned.req.remote_snapshot) |token| if (std.mem.startsWith(u8, token, "native2:") and db.open_mode == .query_readonly) alloc.dupe(u8, token) catch |err| return fail(err, executeOperation(request.dialect), out_failure) else null else null,
        .dense_search = if (captured.dense_profile) |profile|
            @import("../api/dense_search_profile.zig").fromStorage(profile)
        else
            null,
    };
    defer meta.deinit(alloc);
    if (statement != null) {
        if (!meta.takeStatementAggregations(&result))
            return fail(error.UnsupportedQueryRequest, executeOperation(request.dialect), out_failure);
    } else if (lease) |*held| {
        applyAggregations(alloc, db, held, captured.request, result, &meta) catch |err|
            return fail(err, executeOperation(request.dialect), out_failure);
        held.release();
        lease = null;
    }
    @import("antfly_local_sources").api_local_query_contract.checkQueryDeadline(owned.req) catch |err|
        return fail(err, executeOperation(request.dialect), out_failure);

    var response = query_api.encodeQueryResponses(
        alloc,
        table_name,
        captured.request,
        meta,
        result,
    ) catch |err| return fail(err, encodeOperation(request.dialect), out_failure);
    @import("antfly_local_sources").api_local_query_contract.checkQueryDeadline(owned.req) catch |err| {
        response.deinit(alloc);
        return fail(err, executeOperation(request.dialect), out_failure);
    };
    const bytes = response.json;
    out_response.* = .{
        .buffer = .{ .ptr = bytes.ptr, .len = @intCast(bytes.len) },
        .identity_read_generation = response.identity_read_generation orelse 0,
        .has_identity_read_generation = @intFromBool(response.identity_read_generation != null),
    };
    return .ok;
}

/// Aggregation sub-queries share the owner's read lease and generation.
const LeaseSearcher = struct {
    lease: *db_mod.DB.QueryReadLease,

    pub fn search(self: LeaseSearcher, alloc: std.mem.Allocator, req: db_mod.types.SearchRequest) !db_mod.types.SearchResult {
        return (try self.lease.search(alloc, req)).result;
    }
};

fn applyAggregations(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    lease: *db_mod.DB.QueryReadLease,
    req: db_mod.types.SearchRequest,
    result: db_mod.types.SearchResult,
    meta: *query_api.QueryResponseMeta,
) !void {
    const aggregation_req = req;
    const requests = try query_api.parseAggregationRequestsJson(alloc, aggregation_req.aggregations_json);
    defer query_api.freeAggregationRequests(alloc, requests);
    const algebraic_name = if (db_mod.aggregations.containsDateHistogram(requests)) blk: {
        const entry = db_mod.aggregations.resolveTemporalAlgebraicIndex(db.core.index_manager, aggregation_req.index_name) orelse break :blk aggregation_req.index_name;
        break :blk @as(?[]const u8, entry.config.name);
    } else aggregation_req.index_name;
    var ctx: db_mod.aggregations.Context = .{
        .control = .{ .cancellation = req.cancellation, .deadline_ns = req.execution_deadline_ns },
        .index_manager = db.core.index_manager,
        .doc_store = db.core.store,
        .full_text_index_name = if (aggregation_req.full_text_queries.len == 1) aggregation_req.full_text_queries[0].index_name else aggregation_req.index_name,
        .algebraic_index_name = algebraic_name,
        .algebraic_available = try local_query.algebraicIndexFreshEnoughForName(alloc, algebraic_name, db),
        .identity_read_generation = aggregation_req.identity_read_generation,
    };
    const constraints = if (aggregation_plan.canConsiderAlgebraicAggregations(aggregation_req))
        try local_query_contract.algebraicConstraintsForRequestAlloc(alloc, aggregation_req)
    else
        null;
    defer if (constraints) |items| local_query_contract.freeAlgebraicConstraints(alloc, items);
    if (constraints) |items| if (ctx.algebraic_available) {
        ctx.algebraic_scope = .root;
        ctx.algebraic_constraints = items;
    };
    var schema_view = db.core.acquireSchemaView();
    defer if (schema_view) |*view| view.release();
    const time = @import("antfly_platform").time;
    const visibility_proven = if (schema_view) |view|
        local_query_contract.temporalRangeVisibleThroughDeadline(req, ctx.algebraic_constraints, view.tableSchema().ttl_field, view.visibilityTtlDurationNs(), time.realtimeNs(), time.monotonicNs())
    else
        true;
    _ = try db.currentIdentityReadGenerationForRequest(aggregation_req.identity_read_generation);
    ctx.temporal_materializations_exact = visibility_proven;
    if (try db_mod.aggregations.tryTemporalMaterializedAggregations(alloc, requests, ctx)) |accelerated| {
        errdefer db_mod.aggregations.deinitResults(alloc, accelerated);
        for (accelerated) |*aggregation| try db_mod.aggregations.cloneSearchAggregationResultLabelsDeep(alloc, aggregation);
        meta.aggregation_results = accelerated;
        meta.aggregation_execution = "materialized_temporal";
        return;
    }
    // A declined temporal attempt must not immediately rescan the same index
    // during the exact stored-row fallback.
    ctx.temporal_materializations_exact = false;
    if (db_mod.aggregations.containsDateHistogram(requests)) {
        ctx.algebraic_available = false;
        ctx.algebraic_scope = .disabled;
    }
    var full: ?db_mod.types.SearchResult = null;
    defer if (full) |*value| value.deinit();
    const selected = if (aggregation_plan.aggregationCanUseCurrentResult(req, result)) result else blk: {
        const full_req = try aggregation_plan.aggregationFullResultRequest(req, result, "local-owner");
        full = try aggregation_plan.collectAggregationFullResult(alloc, req, full_req, LeaseSearcher{ .lease = lease }, "local-owner");
        break :blk full.?;
    };
    if (db_mod.aggregations.containsDateHistogram(requests)) meta.aggregation_execution = "scan";
    const results = try db_mod.aggregations.computeSearchAggregations(alloc, requests, selected, ctx);
    errdefer db_mod.aggregations.deinitResults(alloc, results);
    for (results) |*aggregation| try db_mod.aggregations.cloneSearchAggregationResultLabelsDeep(alloc, aggregation);
    meta.aggregation_results = results;
}

fn executeGraphExpand(
    request: *const abi.LocalQueryRequest,
    db: *db_mod.DB,
    table_name: []const u8,
    out_response: *abi.OwnedBytes,
    out_failure: *abi.FailureIdentity,
) abi.Status {
    const alloc = std.heap.c_allocator;
    var parsed = distributed_graph.parseGraphExpandRequest(alloc, request.request_json.slice()) catch |err|
        return fail(err, .parse_graph_expand, out_failure);
    defer parsed.deinit(alloc);
    applyControls(request, &parsed);
    var result = local_query.executeStorageKernelGraphExpand(alloc, db, table_name, parsed) catch |err|
        return fail(err, .execute_graph_expand, out_failure);
    defer result.deinit(alloc);
    const response = distributed_graph.encodeGraphExpandResponse(alloc, result) catch |err|
        return fail(err, .encode_graph_expand, out_failure);
    out_response.* = .{ .ptr = response.ptr, .len = @intCast(response.len) };
    return .ok;
}

fn executeGraphHydrate(
    request: *const abi.LocalQueryRequest,
    db: *db_mod.DB,
    out_response: *abi.OwnedBytes,
    out_failure: *abi.FailureIdentity,
) abi.Status {
    const alloc = std.heap.c_allocator;
    var parsed = distributed_graph.parseGraphHydrateRequest(alloc, request.request_json.slice()) catch |err|
        return fail(err, .parse_graph_hydrate, out_failure);
    defer parsed.deinit(alloc);
    applyControls(request, &parsed);
    var result = local_query.executeStorageKernelGraphHydrate(alloc, db, parsed) catch |err|
        return fail(err, .execute_graph_hydrate, out_failure);
    defer result.deinit(alloc);
    const response = distributed_graph.encodeGraphHydrateResponse(alloc, result) catch |err|
        return fail(err, .encode_graph_hydrate, out_failure);
    out_response.* = .{ .ptr = response.ptr, .len = @intCast(response.len) };
    return .ok;
}

fn executeGraphEdges(
    request: *const abi.LocalQueryRequest,
    db: *db_mod.DB,
    out_response: *abi.OwnedBytes,
    out_failure: *abi.FailureIdentity,
) abi.Status {
    const alloc = std.heap.c_allocator;
    var parsed = distributed_graph.parseGraphEdgesRequest(alloc, request.request_json.slice()) catch |err|
        return fail(err, .parse_graph_edges, out_failure);
    defer parsed.deinit(alloc);
    applyControls(request, &parsed);
    var result = local_query.executeStorageKernelGraphEdges(alloc, db, parsed) catch |err|
        return fail(err, .execute_graph_edges, out_failure);
    defer result.deinit(alloc);
    const response = distributed_graph.encodeGraphEdgesResponse(alloc, result) catch |err|
        return fail(err, .encode_graph_edges, out_failure);
    out_response.* = .{ .ptr = response.ptr, .len = @intCast(response.len) };
    return .ok;
}

fn executeTextStats(
    request: *const abi.LocalQueryRequest,
    db: *db_mod.DB,
    table_name: []const u8,
    out_response: *abi.OwnedBytes,
    out_failure: *abi.FailureIdentity,
) abi.Status {
    const response = local_query.executeStorageKernelTextStats(
        std.heap.c_allocator,
        db,
        table_name,
        request.request_json.slice(),
    ) catch |err| return fail(err, .text_stats, out_failure);
    out_response.* = .{ .ptr = response.ptr, .len = @intCast(response.len) };
    return .ok;
}

fn executeAlgebraicPartials(
    request: *const abi.LocalQueryRequest,
    db: *db_mod.DB,
    out_response: *abi.OwnedBytes,
    out_failure: *abi.FailureIdentity,
) abi.Status {
    var envelope = std.json.parseFromSlice(std.json.Value, std.heap.c_allocator, request.request_json.slice(), .{}) catch |err| return fail(err, .algebraic_partials, out_failure);
    defer envelope.deinit();
    const response = if (envelope.value == .object and envelope.value.object.contains("temporal_query"))
        local_query.executeTemporalQuery(std.heap.c_allocator, db, request.request_json.slice(), .{
            .cancellation = requestCancellationToken(request),
            .deadline_ns = if (request.has_execution_deadline != 0) request.execution_deadline_ns else null,
        }) catch |err| return fail(err, .algebraic_partials, out_failure)
    else
        local_query.executeStorageKernelAlgebraicPartials(
            std.heap.c_allocator,
            db,
            request.request_json.slice(),
        ) catch |err| return fail(err, .algebraic_partials, out_failure);
    out_response.* = .{ .ptr = response.ptr, .len = @intCast(response.len) };
    return .ok;
}

fn executePreflight(
    request: *const abi.LocalQueryRequest,
    db: *db_mod.DB,
    table_name: []const u8,
    out_response: *abi.OwnedBytes,
    out_failure: *abi.FailureIdentity,
) abi.Status {
    const response = local_query.executeStorageKernelPreflight(
        std.heap.c_allocator,
        db,
        table_name,
        request.request_json.slice(),
    ) catch |err| return fail(err, .preflight, out_failure);
    out_response.* = .{ .ptr = response.ptr, .len = @intCast(response.len) };
    return .ok;
}

fn applyControls(request: *const abi.LocalQueryRequest, graph_request: anytype) void {
    graph_request.execution_deadline_ns = if (request.has_execution_deadline != 0)
        request.execution_deadline_ns
    else
        null;
    graph_request.timeout_ms = null;
    graph_request.cancellation = requestCancellationToken(request);
}

fn requestCancellationToken(request: *const abi.LocalQueryRequest) db_mod.types.CancellationToken {
    if (request.cancellation_fn == null) return .none;
    return .{
        .ptr = request,
        .is_cancelled_fn = struct {
            fn requested(ptr: *const anyopaque) bool {
                const local_request: *const abi.LocalQueryRequest = @ptrCast(@alignCast(ptr));
                const callback = local_request.cancellation_fn orelse return false;
                return callback(local_request.cancellation_ctx) != 0;
            }
        }.requested,
    };
}

fn fail(
    err: anyerror,
    operation: abi.LocalQueryOperation,
    out_failure: *abi.FailureIdentity,
) abi.Status {
    std.log.debug("local query rejected operation={s} err={s}", .{ @tagName(operation), @errorName(err) });
    // Query-level identities must be established before the generic runtime
    // callback ABI. Dedicated aggregation failures are not callback details;
    // query consumers already transport these canonical query classes.
    const query_error = switch (err) {
        error.InvalidAggregation => error.InvalidQueryRequest,
        error.UnsupportedAggregation => error.UnsupportedQueryRequest,
        else => err,
    };
    out_failure.* = error_identity.failureFromError(
        query_error,
        .local_query,
        abi.abi_version,
        @backingInt(operation),
    );
    return out_failure.status;
}

fn parseOperation(dialect: abi.LocalQueryDialect) abi.LocalQueryOperation {
    return switch (dialect) {
        .internal => .parse_internal_request,
        .public => .parse_public_request,
    };
}

fn executeOperation(dialect: abi.LocalQueryDialect) abi.LocalQueryOperation {
    return switch (dialect) {
        .internal => .execute_internal_query,
        .public => .execute_public_query,
    };
}

fn encodeOperation(dialect: abi.LocalQueryDialect) abi.LocalQueryOperation {
    return switch (dialect) {
        .internal => .encode_internal_response,
        .public => .encode_public_response,
    };
}

pub fn bufferDestroy(buffer: *abi.OwnedBytes) callconv(.c) void {
    if (buffer.ptr) |ptr| std.heap.c_allocator.free(ptr[0..@intCast(buffer.len)]);
    buffer.* = .{};
}
