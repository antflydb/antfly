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

//! Physical local-query execution. Routing and owner acquisition belong to callers.

const std = @import("std");
const storage_engine = @import("engine_dispatch.zig").implementation;
const graph_mod = @import("../graph/graph.zig");
const graph_query_mod = @import("../graph/query.zig");
const graph_exec_mod = @import("db/query/graph_exec.zig");
const query_api = @import("../api/query.zig");
const query_contract = @import("../api/query_contract.zig");
const local_graph = @import("../api/graph.zig");
const platform_time = @import("antfly_platform").time;
const distributed_stats_mod = @import("../search/distributed_stats.zig");
const db_mod = @import("antfly_source_root").antfly_sources.selected_db;
const db_query_search = @import("db/query/search_exec.zig");
const contract = @import("../api/query_execution_contract.zig");
const AlgebraicPartialsRequestInput = contract.AlgebraicPartialsRequestInput;
const AlgebraicTensorAccessPathInput = contract.AlgebraicTensorAccessPathInput;
const AlgebraicTensorExprInput = contract.AlgebraicTensorExprInput;
const AlgebraicTensorProgramInput = contract.AlgebraicTensorProgramInput;
const BackgroundTextStatsFieldRequestInput = contract.BackgroundTextStatsFieldRequestInput;
const OwnedAlgebraicTensorAccessPath = contract.OwnedAlgebraicTensorAccessPath;
const OwnedAlgebraicTensorExpr = contract.OwnedAlgebraicTensorExpr;
const OwnedAlgebraicTensorProgram = contract.OwnedAlgebraicTensorProgram;
const OwnedBackgroundTextStatsFieldRequest = contract.OwnedBackgroundTextStatsFieldRequest;
const OwnedTextStatsFieldRequest = contract.OwnedTextStatsFieldRequest;
const ParsedAlgebraicPartialsRequest = contract.ParsedAlgebraicPartialsRequest;
const ParsedBackgroundTextStatsRequest = contract.ParsedBackgroundTextStatsRequest;
const ParsedExplicitTextStatsRequest = contract.ParsedExplicitTextStatsRequest;
const ParsedTextStatsRequest = contract.ParsedTextStatsRequest;
const StorageKernelPreflightWireRequest = contract.StorageKernelPreflightWireRequest;
const TextStatsFieldRequestInput = contract.TextStatsFieldRequestInput;
const TextStatsRequestInput = contract.TextStatsRequestInput;
const TextStatsRequestMode = contract.TextStatsRequestMode;
const algebraicTensorAccessPathListHas = contract.algebraicTensorAccessPathListHas;
const algebraicTensorAccessPathMatches = contract.algebraicTensorAccessPathMatches;
const algebraicTensorAccessPathValue = contract.algebraicTensorAccessPathValue;
const algebraicTensorAccessPathValuesAlloc = contract.algebraicTensorAccessPathValuesAlloc;
const algebraicTensorExprValue = contract.algebraicTensorExprValue;
const algebraic_ir = contract.algebraic_ir;
const algebraic_law = contract.algebraic_law;
const algebraic_planner = @import("db/algebraic/planner.zig");
const appendJsonFieldName = contract.appendJsonFieldName;
const appendJsonFieldString = contract.appendJsonFieldString;
const appendJsonFieldU32 = contract.appendJsonFieldU32;
const appendJsonFieldU64 = contract.appendJsonFieldU64;
const appendJsonString = contract.appendJsonString;
const checkQueryDeadline = contract.checkQueryDeadline;
const encodeAlgebraicPartialsResponse = contract.encodeAlgebraicPartialsResponse;
const encodeBackgroundTextStatsResponse = contract.encodeBackgroundTextStatsResponse;
const encodeTextStatsResponse = contract.encodeTextStatsResponse;
const graphHydrateRequestHasResolvedDocFilter = contract.graphHydrateRequestHasResolvedDocFilter;
const graphHydrateSearchRequest = contract.graphHydrateSearchRequest;
const identityGenerationFromTextStatsResolvedFilter = contract.identityGenerationFromTextStatsResolvedFilter;
const lawIdSlicesEqual = contract.lawIdSlicesEqual;
const optionalDictionaryEqual = contract.optionalDictionaryEqual;
const parseAlgebraicPartialsRequest = contract.parseAlgebraicPartialsRequest;
const parseAlgebraicTensorAccessPathAlloc = contract.parseAlgebraicTensorAccessPathAlloc;
const parseBackgroundQueryRequestAlloc = contract.parseBackgroundQueryRequestAlloc;
const parseTextStatsRequest = contract.parseTextStatsRequest;
const parsedAlgebraicTensorExpressionsAlloc = contract.parsedAlgebraicTensorExpressionsAlloc;
const tensorDimensionSlicesEqual = contract.tensorDimensionSlicesEqual;
const tensorFragmentSlicesEqual = contract.tensorFragmentSlicesEqual;
const validateAlgebraicPartialsAccessPaths = contract.validateAlgebraicPartialsAccessPaths;
const validateAlgebraicProgramPartialsProof = contract.validateAlgebraicProgramPartialsProof;

pub fn validateGraphHydrateResolvedDocFilterForDb(req: local_graph.GraphHydrateRequest, db: *db_mod.DB) !void {
    if (comptime storage_engine.enabled) return storage_engine.call("queryValidateGraphHydrateResolvedDocFilterForDb", .{ req, db });
    if (!graphHydrateRequestHasResolvedDocFilter(req)) return;
    const ctx = req.resolved_doc_filter_wire_context orelse return error.UnsupportedQueryRequest;
    if (!ctx.namespace.eql(db.core.identity_namespace)) return error.DocIdentityNamespaceMismatch;
    const generation = try db.currentIdentityReadGenerationForRequest(req.identity_read_generation);
    if (generation != ctx.identity_read_generation) return error.IdentityReadGenerationChanged;
}

pub fn executeStorageKernelGraphExpand(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    table_name: []const u8,
    req: local_graph.GraphExpandRequest,
) !local_graph.GraphExpandResponse {
    if (comptime storage_engine.enabled) return storage_engine.call("queryExecuteStorageKernelGraphExpand", .{ alloc, db, table_name, req });
    if (req.topology_epoch != 0) return error.InvalidArgument;
    var raw_graph = try db.beginRawGraphReadLease();
    defer raw_graph.release();
    const expansions = try alloc.alloc(local_graph.GraphExpansion, req.frontier.len);
    var initialized: usize = 0;
    errdefer {
        for (expansions[0..initialized]) |*expansion| expansion.deinit(alloc);
        alloc.free(expansions);
    }
    for (req.frontier, 0..) |item, i| {
        const frontier_key = try alloc.dupe(u8, item.key);
        errdefer alloc.free(frontier_key);
        const search_req = try local_graph.frontierItemToSearchRequest(alloc, req, item);
        defer local_graph.freeExpandSearchRequest(alloc, search_req);
        var result = try db.search(alloc, search_req);
        defer result.deinit();
        var graph_result = if (result.graph_results.len > 0) take: {
            if (req.exclude_nodes.len == 0 and req.exclude_edges.len == 0) {
                // Search and expansion share the allocator, and this result is
                // consumed exclusively. Transfer all owners, including metric
                // slabs and statuses, before retiring the source container.
                const owned = result.graph_results[0];
                result.graph_results[0] = .{ .name = &.{}, .hits = &.{}, .total_hits = 0 };
                break :take owned;
            }
            break :take try local_graph.filterGraphSearchResult(alloc, table_name, result.graph_results[0], req.exclude_nodes, req.exclude_edges);
        } else try local_graph.emptyGraphSearchResult(alloc, req.name);
        errdefer graph_result.deinit(alloc);
        for (graph_result.hits) |*hit| hit.deinit(alloc);
        if (graph_result.hits.len > 0) alloc.free(graph_result.hits);
        graph_result.hits = @constCast((&[_]db_mod.types.SearchHit{})[0..]);
        try checkQueryDeadline(search_req);
        expansions[i] = .{
            .frontier_id = item.id,
            .frontier_key = frontier_key,
            .graph_result = graph_result,
        };
        initialized += 1;
    }
    try raw_graph.check();
    return .{ .expansions = expansions };
}

pub fn executeStorageKernelGraphHydrate(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    req: local_graph.GraphHydrateRequest,
) !local_graph.GraphHydrateResponse {
    if (comptime storage_engine.enabled) return storage_engine.call("queryExecuteStorageKernelGraphHydrate", .{ alloc, db, req });
    if (req.topology_epoch != 0) return error.InvalidArgument;
    var raw_graph = try db.beginRawGraphReadLease();
    defer raw_graph.release();
    try validateGraphHydrateResolvedDocFilterForDb(req, db);
    try validateGraphHydrateIncomingIndexIdentity(req, db);
    const search_req = graphHydrateSearchRequest(req);
    try checkQueryDeadline(search_req);
    const hits = if (req.include_hits)
        try db.graphHydrateKeysForInternalRead(alloc, search_req, req.keys)
    else
        @constCast((&[_]db_mod.types.SearchHit{})[0..]);
    errdefer {
        for (hits) |*hit| hit.deinit(alloc);
        if (hits.len > 0) alloc.free(hits);
    }
    try checkQueryDeadline(search_req);
    const incoming = if (req.incoming_index_name.len > 0)
        try db.graphHasIncomingEdgesForInternalReadBoundedAt(alloc, req.incoming_index_name, req.keys, .{ .generation = req.incoming_index_identity.incarnation, .config_fingerprint = req.incoming_index_identity.config_hash }, req.identity_read_generation, req.incoming_ttl_now_ns, @min(req.incoming_max_scanned_rows, @import("../graph/work_budget.zig").default_max_explored_edges), req.recorded_context_audience)
    else
        null;
    const has_incoming = if (incoming) |probe| probe.has_incoming else @constCast((&[_]bool{})[0..]);
    errdefer if (incoming) |probe| probe.deinit(alloc);
    if (req.metric_reads.len > 0 and req.metric_index_name.len == 0) return error.InvalidQueryRequest;
    var metric_scores: []?f64 = @constCast((&[_]?f64{})[0..]);
    errdefer if (metric_scores.len > 0) alloc.free(metric_scores);
    var metric_status: []db_mod.types.GraphMetricStatus = @constCast((&[_]db_mod.types.GraphMetricStatus{})[0..]);
    errdefer db_mod.types.freeGraphMetricStatuses(alloc, metric_status);
    if (req.metric_reads.len > 0) {
        try local_graph.validateGraphMetricReadsForDistributedTransport(req.metric_reads);
        if (!req.metric_index_identity.valid()) return error.IndexGenerationMismatch;
        const identity = db.core.index_manager.coverageIdentityForIndex(req.metric_index_name) orelse
            return error.IndexGenerationMismatch;
        if (identity.generation != req.metric_index_identity.incarnation or
            identity.config_fingerprint == null or
            identity.config_fingerprint.? != req.metric_index_identity.config_hash)
            return error.IndexGenerationMismatch;
        const entry = db.core.graphIndex(req.metric_index_name) orelse return error.IndexNotFound;
        const names = try alloc.alloc([]const u8, req.metric_reads.len);
        defer alloc.free(names);
        const policies = try alloc.alloc(graph_mod.GraphIndex.GraphMetricColumnReadPolicy, req.metric_reads.len);
        defer alloc.free(policies);
        for (req.metric_reads, names, policies) |read, *name, *policy| {
            name.* = read.name;
            policy.* = .{ .require_fresh = read.freshness == .fresh };
        }
        var session = try entry.index.openGraphMetricReadSessionAlloc(alloc, names, policies);
        defer session.deinit();
        const score_count = std.math.mul(usize, req.keys.len, req.metric_reads.len) catch return error.GraphWorkBudgetExceeded;
        metric_scores = if (score_count > 0)
            try alloc.alloc(?f64, score_count)
        else
            @constCast((&[_]?f64{})[0..]);
        const columns = try alloc.alloc([]?f64, req.metric_reads.len);
        defer alloc.free(columns);
        for (columns, 0..) |*column, i| column.* = metric_scores[i * req.keys.len ..][0..req.keys.len];
        try session.readColumns(alloc, names, req.keys, columns);
        const graph_statuses = try alloc.alloc(graph_query_mod.GraphMetricStatus, session.statuses.len);
        var initialized: usize = 0;
        defer {
            for (graph_statuses[0..initialized]) |*status| status.deinit(alloc);
            alloc.free(graph_statuses);
        }
        for (session.statuses, graph_statuses) |status, *out| {
            out.* = try graph_query_mod.cloneGraphMetricStatus(alloc, status);
            initialized += 1;
        }
        metric_status = try graph_exec_mod.cloneGraphMetricStatusesFromGraph(alloc, graph_statuses);
    }
    try checkQueryDeadline(search_req);
    try raw_graph.check();
    return .{
        .hits = hits,
        .has_incoming = has_incoming,
        .metric_scores = metric_scores,
        .metric_status = metric_status,
        .incoming_index_identity = req.incoming_index_identity,
        .has_physical_incoming = if (incoming) |probe| probe.has_physical_incoming else @constCast((&[_]bool{})[0..]),
        .incoming_ttl_now_ns = if (incoming != null) req.incoming_ttl_now_ns else null,
        .incoming_scanned_rows = if (incoming) |probe| @intCast(probe.scanned_rows) else null,
    };
}

pub fn executeStorageKernelGraphEdges(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    req: local_graph.GraphEdgesRequest,
) !local_graph.GraphEdgesResponse {
    if (comptime storage_engine.enabled) return storage_engine.call("queryExecuteStorageKernelGraphEdges", .{ alloc, db, req });
    if (req.topology_epoch != 0) return error.InvalidArgument;
    var raw_graph = try db.beginRawGraphReadLease();
    defer raw_graph.release();
    const control_req = db_mod.types.SearchRequest{
        .identity_read_generation = req.identity_read_generation,
        .execution_deadline_ns = req.execution_deadline_ns orelse local_graph.executionDeadlineFromTimeoutMs(req.timeout_ms),
        .cancellation = req.cancellation,
    };
    try checkQueryDeadline(control_req);
    try local_graph.validateGraphEdgesTensorAccessPath(alloc, req);
    var controlled = req;
    controlled.execution_deadline_ns = control_req.execution_deadline_ns;
    var result = try db.graphEdgesForInternalRead(alloc, controlled);
    errdefer result.deinit(alloc);
    try checkQueryDeadline(control_req);
    try raw_graph.check();
    return result;
}

pub fn validateGraphHydrateIncomingIndexIdentity(
    req: local_graph.GraphHydrateRequest,
    db: *db_mod.DB,
) !void {
    if (comptime storage_engine.enabled) return storage_engine.call("queryValidateGraphHydrateIncomingIndexIdentity", .{ req, db });
    try req.validateRecordedAudience();
    if (req.incoming_index_name.len > 0) {
        if (!req.incoming_index_identity.valid()) return error.IndexGenerationMismatch;
        const actual = db.core.index_manager.coverageIdentityForIndex(req.incoming_index_name) orelse
            return error.IndexGenerationMismatch;
        if (actual.generation != req.incoming_index_identity.incarnation or
            actual.config_fingerprint == null or
            actual.config_fingerprint.? != req.incoming_index_identity.config_hash)
        {
            std.log.warn(
                "graph incoming index identity mismatch index={s} expected_incarnation={d} actual_generation={d} expected_config_hash={d} actual_config_hash={?d}",
                .{
                    req.incoming_index_name,
                    req.incoming_index_identity.incarnation,
                    actual.generation,
                    req.incoming_index_identity.config_hash,
                    actual.config_fingerprint,
                },
            );
            return error.IndexGenerationMismatch;
        }
    }
}

pub fn currentIdentityReadGenerationForDb(requested: ?u64, db: *db_mod.DB) !u64 {
    if (comptime storage_engine.enabled) return storage_engine.call("queryCurrentIdentityReadGenerationForDb", .{ requested, db });
    return try db.currentIdentityReadGenerationForRequest(requested);
}

/// The checkpoint, physical cells and any correcting facts must share one
/// storage root. Sample the live worker *before* pinning that root. A worker
/// may finish a whole window ahead of its checkpoint, but its maximum effect
/// sequence alone cannot certify a contiguous prefix (e.g. shadow backfill).
pub fn algebraicCoverageAtCut(txn: anytype, entry: anytype, live: ?u64, target: u64) !?u64 {
    if (entry.index.hasErrors() or !entry.index.plannerLifecycleReady()) return null;
    if ((live orelse 0) > target or !try entry.index.effectsWithinCut(txn, target)) return null;
    const state = @import("db/derived/apply_state.zig");
    const progress = state.loadProgressTxn(txn, entry.config.name) catch |err| switch (err) {
        error.InvalidDerivedApplyState => return null,
        else => return err,
    };
    const record = progress orelse return if (target == 0) 0 else null;
    if (record.status != .clean or record.applied_sequence > target) return null;
    if (record.config_hash != @import("db/types.zig").indexConfigHash(entry.config) and
        (record.config_hash != 0 or target != 0)) return null;
    // Partial windows are corrected from the durable checkpoint, with
    // before-images and replay records borrowed from this same transaction.
    return if (live == target) target else record.applied_sequence;
}

pub fn algebraicIndexFreshEnoughForName(
    alloc: std.mem.Allocator,
    index_name_opt: ?[]const u8,
    db: *db_mod.DB,
) !bool {
    if (comptime storage_engine.enabled) return storage_engine.call("queryAlgebraicIndexFreshEnoughForName", .{ alloc, index_name_opt, db });
    const entry = db.core.index_manager.servingAlgebraicIndex(index_name_opt) orelse return false;
    const live = db.executor.appliedSequence(entry.config.name);
    var txn = try db.core.store.beginReadTxn();
    defer txn.abort();
    const target = db.core.nextDerivedSequence();
    if (try db.core.store.lastReplaySequenceFromTxn(&txn, 0) != target) return false;
    return try algebraicCoverageAtCut(&txn, entry, live, target) == target;
}

pub fn collectTextStatsFromDbForRequest(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    request: ParsedTextStatsRequest,
) ![]const distributed_stats_mod.TextFieldStats {
    if (comptime storage_engine.enabled) return storage_engine.call("queryCollectTextStatsFromDbForRequest", .{ alloc, db, request });
    return switch (request) {
        .query_request => |owned_query| try db.collectSearchRequestTextStats(alloc, owned_query.req),
        .explicit_fields => |parsed| blk: {
            const generation = try db.currentIdentityReadGenerationForRequest(parsed.identity_read_generation);
            if (parsed.resolved_doc_filter) |filter| {
                if (parsed.identity_read_generation == null or generation != filter.context.identity_read_generation) return error.UnsupportedQueryRequest;
                if (!filter.context.namespace.eql(db.core.identity_namespace)) return error.DocIdentityNamespaceMismatch;
            }
            const explicit = try alloc.alloc(db_query_search.ExplicitTextStatRequest, parsed.items.len);
            defer alloc.free(explicit);
            for (parsed.items, 0..) |item, i| {
                explicit[i] = .{
                    .index_name = item.index_name,
                    .field = item.field,
                    .terms = item.terms,
                    .resolved_doc_filter = if (parsed.resolved_doc_filter) |filter| filter.resolved_doc_filter else null,
                };
            }
            break :blk try db.collectExplicitTextStatsWithPrivacyPolicy(alloc, explicit, parsed.privacy_policy_version);
        },
        .background_fields => return error.InvalidQueryRequest,
    };
}

pub fn collectBackgroundTextStatsFromDbForRequest(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    request: ParsedTextStatsRequest,
) ![]const db_mod.aggregations.DistributedBackgroundTextStats {
    if (comptime storage_engine.enabled) return storage_engine.call("queryCollectBackgroundTextStatsFromDbForRequest", .{ alloc, db, request });
    return switch (request) {
        .background_fields => |parsed| blk: {
            const generation = try db.currentIdentityReadGenerationForRequest(parsed.identity_read_generation);
            if (parsed.resolved_doc_filter) |filter| {
                if (parsed.identity_read_generation == null or generation != filter.context.identity_read_generation) return error.UnsupportedQueryRequest;
                if (!filter.context.namespace.eql(db.core.identity_namespace)) return error.DocIdentityNamespaceMismatch;
            }
            const explicit = try alloc.alloc(db_query_search.ExplicitBackgroundTextStatRequest, parsed.items.len);
            defer alloc.free(explicit);
            for (parsed.items, 0..) |item, i| {
                explicit[i] = .{
                    .aggregation_name = item.aggregation_name,
                    .index_name = item.index_name,
                    .field = item.field,
                    .terms = item.terms,
                    .background_query = item.background_query,
                    .resolved_doc_filter = if (parsed.resolved_doc_filter) |filter| filter.resolved_doc_filter else null,
                };
            }
            break :blk try db.collectExplicitBackgroundTextStatsWithPrivacyPolicy(alloc, explicit, parsed.privacy_policy_version);
        },
        else => return error.InvalidQueryRequest,
    };
}

pub fn collectAlgebraicPartialsFromDbForRequest(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    request: ParsedAlgebraicPartialsRequest,
) ![]db_mod.algebraic.distributed.Partial {
    if (comptime storage_engine.enabled) return storage_engine.call("queryCollectAlgebraicPartialsFromDbForRequest", .{ alloc, db, request });
    var lease = try db.beginQueryReadLease();
    var capturing = true;
    defer if (capturing) lease.release();
    var policy = try lease.retainPolicy();
    defer policy.release();
    const target = db.core.nextDerivedSequence();
    const generation = try db.currentIdentityReadGenerationForRequest(request.identity_read_generation);
    const catalog = &db.core.index_manager.catalog_mutex;
    catalog.lockShared();
    defer if (capturing) catalog.unlockShared();
    const entry = db.core.index_manager.algebraicIndex(request.index_name) orelse return error.UnsupportedQueryRequest;
    if (db.core.index_manager.repairUnavailableAssumeCatalog(entry.config.name)) return error.UnsupportedQueryRequest;
    const live = db.executor.appliedSequence(entry.config.name);
    var txn = try db.core.store.beginReadTxn();
    defer txn.abort();
    if (try db.core.store.lastReplaySequenceFromTxn(&txn, 0) != target or
        try algebraicCoverageAtCut(&txn, entry, live, target) != target) return error.UnsupportedQueryRequest;

    // Retain the physical namespace, including dynamically promoted sketches.
    // Neither planning nor execution may borrow the mutable catalog past here.
    const name = try alloc.dupe(u8, entry.index.name);
    defer alloc.free(name);
    const namespace = try alloc.dupe(u8, entry.index.storage_namespace);
    defer alloc.free(namespace);
    const config = try entry.index.partialReaderConfigAlloc(alloc);
    defer alloc.free(config);
    const counters = entry.index.partial_counters.retain();
    defer counters.release();
    const ready = entry.index.projection_config_ready;
    capturing = false;
    catalog.unlockShared();
    lease.release();

    try policy.checkCurrent();
    var store = txn.borrowStatementStore() catch |err| switch (err) {
        error.ReadSnapshotForkUnsupported => return error.UnsupportedQueryRequest,
    };
    defer store.close();
    var index = try db_mod.algebraic.index.Index.openWithPartialCounters(alloc, name, namespace, config, counters);
    defer index.close();
    index.projection_config_ready = ready;
    const partials = collectAlgebraicPartialsAtCut(alloc, &store, &index, request, generation) catch |err| switch (err) {
        error.ReadSnapshotForkUnsupported => return error.UnsupportedQueryRequest,
        else => return err,
    };
    errdefer db_mod.algebraic.distributed.freePartials(alloc, partials);
    try policy.checkCurrent();
    return partials;
}

fn collectAlgebraicPartialsAtCut(
    alloc: std.mem.Allocator,
    store: *@import("docstore.zig").DocStore,
    index: *db_mod.algebraic.index.Index,
    request: ParsedAlgebraicPartialsRequest,
    generation: u64,
) ![]db_mod.algebraic.distributed.Partial {
    if (request.tensor_program) |*program| {
        const access_path_values = try algebraicTensorAccessPathValuesAlloc(alloc, request.tensor_access_paths);
        defer if (access_path_values.len > 0) alloc.free(access_path_values);
        var view = try program.asProgramAlloc(alloc);
        defer view.deinit(alloc);
        if (try index.scanDistributedPartialsForTensorProgramAtGeneration(store, access_path_values, view.program, generation)) |partials| {
            return partials;
        }
        const exprs = try algebraicTensorProgramOutputExpressionsForIndexAlloc(alloc, index, request.tensor_access_paths, program);
        defer if (exprs.len > 0) alloc.free(exprs);
        return try index.scanDistributedPartialsForExpressions(store, exprs);
    }
    try validateAlgebraicPartialsAccessPaths(alloc, request.tensor_access_paths, request.tensor_exprs);
    const exprs = try parsedAlgebraicTensorExpressionsAlloc(alloc, request.tensor_exprs);
    defer if (exprs.len > 0) alloc.free(exprs);
    return try index.scanDistributedPartialsForExpressions(store, exprs);
}

pub fn algebraicTensorProgramOutputExpressionsForIndexAlloc(
    alloc: std.mem.Allocator,
    index: ?*const db_mod.algebraic.index.Index,
    access_paths: []OwnedAlgebraicTensorAccessPath,
    program: *const OwnedAlgebraicTensorProgram,
) ![]algebraic_ir.TensorExpr {
    if (comptime storage_engine.enabled) return storage_engine.call("queryAlgebraicTensorProgramOutputExpressionsForIndexAlloc", .{ alloc, index, access_paths, program });
    const path_values = try algebraicTensorAccessPathValuesAlloc(alloc, access_paths);
    defer if (path_values.len > 0) alloc.free(path_values);
    var view = try program.asProgramAlloc(alloc);
    defer view.deinit(alloc);
    const proof = try algebraic_ir.tensorProgramProof(alloc, path_values, view.program);
    if (!proof.safe()) return error.InvalidQueryRequest;
    const single_output = [_]algebraic_ir.TensorProgramRef{view.program.output};
    const refs = if (view.program.outputs.len > 0) view.program.outputs else single_output[0..];
    const exprs = try alloc.alloc(algebraic_ir.TensorExpr, refs.len);
    errdefer if (exprs.len > 0) alloc.free(exprs);
    for (refs, 0..) |ref, i| {
        const step_idx = switch (ref) {
            .step => |idx| idx,
            .input => return error.InvalidQueryRequest,
        };
        if (step_idx >= view.program.steps.len) return error.InvalidQueryRequest;
        const expr = view.program.steps[step_idx].expr;
        exprs[i] = try algebraicTensorProgramOutputExpressionForStep(alloc, index, path_values, expr);
    }
    return exprs;
}

pub fn algebraicTensorProgramOutputExpressionForStep(
    alloc: std.mem.Allocator,
    index: ?*const db_mod.algebraic.index.Index,
    path_values: []const algebraic_ir.PhysicalAccessPath,
    expr: algebraic_ir.TensorExpr,
) !algebraic_ir.TensorExpr {
    if (comptime storage_engine.enabled) return storage_engine.call("queryAlgebraicTensorProgramOutputExpressionForStep", .{ alloc, index, path_values, expr });
    if (expr.layout == .materialized_expr) {
        var plan = (try algebraic_ir.planMaterializedExpressionAlloc(alloc, expr)) orelse return error.InvalidQueryRequest;
        defer plan.deinit(alloc);
        if (!algebraicTensorAccessPathListHas(path_values, plan.access_path)) return error.InvalidQueryRequest;
        return expr;
    }
    if (expr.layout == .materialized_tensor) {
        const concrete_index = index orelse return error.InvalidQueryRequest;
        const materialization = expr.semantic_id orelse expr.owner orelse return error.InvalidQueryRequest;
        const mat = findAlgebraicMaterialization(concrete_index, materialization) orelse return error.InvalidQueryRequest;
        const access_path = algebraic_planner.materializationAccessPath(mat) orelse return error.InvalidQueryRequest;
        if (!algebraicTensorAccessPathListHas(path_values, access_path)) return error.InvalidQueryRequest;
        const output_expr = algebraic_planner.materializationTensorExpression(mat) orelse return error.InvalidQueryRequest;
        if (expr.law_id != null and output_expr.law_id != expr.law_id) return error.InvalidQueryRequest;
        return output_expr;
    }
    return error.InvalidQueryRequest;
}

pub fn findAlgebraicMaterialization(
    index: *const db_mod.algebraic.index.Index,
    name: []const u8,
) ?db_mod.algebraic.index.MaterializationConfig {
    if (comptime storage_engine.enabled) return storage_engine.call("queryFindAlgebraicMaterialization", .{ index, name }) catch @panic("incompatible storage owner");
    for (index.config().materializations) |mat| {
        if (std.mem.eql(u8, mat.name, name)) return mat;
    }
    return null;
}

pub fn executeStorageKernelTextStats(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    table_name: []const u8,
    body: []const u8,
) ![]u8 {
    if (comptime storage_engine.enabled) return storage_engine.call("queryExecuteStorageKernelTextStats", .{ alloc, db, table_name, body });
    var parsed = try parseTextStatsRequest(alloc, table_name, body);
    defer parsed.deinit(alloc);
    return switch (parsed) {
        .background_fields => blk: {
            const stats = try collectBackgroundTextStatsFromDbForRequest(alloc, db, parsed);
            defer db_mod.aggregations.deinitDistributedBackgroundTextStats(alloc, stats);
            break :blk try encodeBackgroundTextStatsResponse(alloc, stats);
        },
        else => blk: {
            const stats = try collectTextStatsFromDbForRequest(alloc, db, parsed);
            defer distributed_stats_mod.deinitTextFieldStats(alloc, stats);
            break :blk try encodeTextStatsResponse(alloc, stats);
        },
    };
}

pub fn executeStorageKernelAlgebraicPartials(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    body: []const u8,
) ![]u8 {
    if (comptime storage_engine.enabled) return storage_engine.call("queryExecuteStorageKernelAlgebraicPartials", .{ alloc, db, body });
    var envelope = try std.json.parseFromSlice(std.json.Value, alloc, body, .{});
    defer envelope.deinit();
    if (envelope.value == .object and envelope.value.object.contains("temporal_query"))
        return executeTemporalQuery(alloc, db, body, .{});
    var parsed = try parseAlgebraicPartialsRequest(alloc, body);
    defer parsed.deinit(alloc);
    const partials = try collectAlgebraicPartialsFromDbForRequest(alloc, db, parsed);
    defer db_mod.algebraic.distributed.freePartials(alloc, partials);
    return try encodeAlgebraicPartialsResponse(alloc, partials);
}

pub fn executeStorageKernelPreflight(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    table_name: []const u8,
    request_json: []const u8,
) ![]u8 {
    if (comptime storage_engine.enabled) return storage_engine.call("queryExecuteStorageKernelPreflight", .{ alloc, db, table_name, request_json });
    var wire = try std.json.parseFromSlice(StorageKernelPreflightWireRequest, alloc, request_json, .{});
    defer wire.deinit();
    var owned = try query_api.parseQueryRequest(alloc, null, table_name, wire.value.query_json);
    defer owned.deinit(alloc);
    var summary = try db.preflightSearchRequest(alloc, owned.req, wire.value.max_work);
    defer summary.deinit(alloc);
    return try std.json.Stringify.valueAlloc(alloc, summary, .{});
}

/// Coarse temporal plan/export/fold operation. No physical pointers escape this
/// owner. All intermediate allocations have one bounded request lifetime.
pub fn executeTemporalQuery(alloc: std.mem.Allocator, db: *db_mod.DB, body: []const u8, control: @import("../search/query.zig").ExecutionControl) ![]u8 {
    const started_ns = @import("antfly_platform").time.monotonicNs();
    if (body.len > contract.temporal_max_bytes) return std.json.Stringify.valueAlloc(alloc, contract.TemporalDecline.scan_temporal_budget, .{});
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const wire = try std.json.parseFromSliceLeaky(contract.TemporalWire, a, body, .{ .ignore_unknown_fields = true });
    var owned = try query_api.parseQueryRequest(a, null, wire.table_name, wire.temporal_query);
    if (control.cancellation != null) owned.req.cancellation = control.cancellation;
    owned.req.execution_deadline_ns = wire.executionDeadline(started_ns, owned.req.execution_deadline_ns, control.deadline_ns);
    const req = owned.req;
    const execution: @import("../search/query.zig").ExecutionControl = .{ .cancellation = req.cancellation, .deadline_ns = req.execution_deadline_ns };
    try execution.check();
    if (!contract.canConsiderAlgebraicAggregations(req)) return std.json.Stringify.valueAlloc(alloc, contract.TemporalDecline.scan_unsupported_temporal_shape, .{});
    const constraints = (try contract.algebraicConstraintsForRequestAlloc(a, req)) orelse return std.json.Stringify.valueAlloc(alloc, contract.TemporalDecline.scan_unproven_temporal_predicate, .{});
    const requests = try query_api.parseAggregationRequestsJson(a, req.aggregations_json);
    if (requests.len == 0) return std.json.Stringify.valueAlloc(alloc, contract.TemporalDecline.scan_unsupported_temporal_shape, .{});
    var lease = try db.beginQueryReadLease();
    var capturing = true;
    defer if (capturing) lease.release();
    _ = try db.currentIdentityReadGenerationForRequest(req.identity_read_generation);
    var schema = db.core.acquireSchemaView();
    defer if (schema) |*view| view.release();
    const time = @import("antfly_platform").time;
    if (schema) |view| if (!contract.temporalRangeVisibleThroughDeadline(req, constraints, view.tableSchema().ttl_field, view.visibilityTtlDurationNs(), time.realtimeNs(), time.monotonicNs())) return std.json.Stringify.valueAlloc(alloc, contract.TemporalDecline.scan_temporal_ttl_visibility, .{});
    var policy = try lease.retainPolicy();
    defer policy.release();
    const catalog = &db.core.index_manager.catalog_mutex;
    catalog.lockShared();
    defer if (capturing) catalog.unlockShared();
    const entry = switch (db_mod.aggregations.selectTemporalAlgebraicIndexAssumeCatalog(db.core.index_manager, req.index_name)) {
        .ready => |ready| ready,
        .decline => |reason| return std.json.Stringify.valueAlloc(alloc, reason, .{}),
    };
    const live = db.executor.appliedSequence(entry.config.name);
    const store = db.core.store;
    var txn = try store.beginReadTxn();
    defer txn.abort();
    // Group commit can cross the apply admission boundary. Only certify
    // the namespace if this transaction has the exact replay watermark.
    const target = db.core.nextDerivedSequence();
    if (try store.lastReplaySequenceFromTxn(&txn, 0) != target)
        return std.json.Stringify.valueAlloc(alloc, contract.TemporalDecline.scan_stale_temporal_index, .{});
    if (entry.index.hasErrors() or !entry.index.plannerLifecycleReady())
        return std.json.Stringify.valueAlloc(alloc, contract.TemporalDecline.scan_temporal_index_not_ready, .{});
    if (try algebraicCoverageAtCut(&txn, entry, live, target) != target)
        return std.json.Stringify.valueAlloc(alloc, contract.TemporalDecline.scan_stale_temporal_index, .{});
    const projection = try TemporalProjection.capture(a, entry.index);
    capturing = false;
    catalog.unlockShared();
    lease.release();

    try execution.check();
    try policy.checkCurrent();
    const result = try projection.execute(alloc, store, &txn, requests, constraints, execution, wire.shards_json);
    errdefer alloc.free(result);
    try execution.check();
    try policy.checkCurrent();
    return result;
}

/// Immutable interpretation of materialized rows. Owned by the statement
/// arena. Always use the same primary transaction for the physical cells.
pub const TemporalProjection = struct {
    primary_total: ?u64 = null,
    require_matched_total: bool = false,
    delta_after: ?u64 = null,
    changes: ?[]const db_mod.algebraic.index.TemporalChange = null,
    name: []const u8,
    namespace: []const u8,
    config: []const u8,
    ready: bool,

    pub fn capture(a: std.mem.Allocator, index: anytype) !TemporalProjection {
        return .{
            .name = try a.dupe(u8, index.name),
            .namespace = try a.dupe(u8, index.storage_namespace),
            .config = try std.json.Stringify.valueAlloc(a, index.config(), .{}),
            .ready = index.projection_config_ready,
        };
    }

    pub fn execute(projection: TemporalProjection, alloc: std.mem.Allocator, store: anytype, txn: anytype, requests: []const db_mod.aggregations.SearchAggregationRequest, constraints: []const db_mod.aggregations.FixedConstraint, execution: @import("../search/query.zig").ExecutionControl, shards_json: ?[]const u8) ![]u8 {
        try execution.check();
        if (shards_json == null and projection.delta_after != null and projection.changes == null)
            return std.json.Stringify.valueAlloc(alloc, contract.TemporalDecline.scan_stale_temporal_index, .{});
        var scratch = std.heap.ArenaAllocator.init(alloc);
        defer scratch.deinit();
        const a = scratch.allocator();
        var index = try db_mod.algebraic.index.Index.openWithStorageNamespace(alloc, projection.name, projection.namespace, projection.config);
        defer index.close();
        index.projection_config_ready = projection.ready;
        const signature = try std.json.Stringify.valueAlloc(a, .{ .name = projection.name, .config = index.config() }, .{});
        var budget = @import("db/aggregations_contract.zig").HistogramOutputBudget{};
        var scan_budget = db_mod.algebraic.index.TemporalScanBudget{ .control = execution };
        const ctx: db_mod.aggregations.Context = .{ .control = execution, .histogram_output_budget = &budget, .temporal_materializations_exact = true, .temporal_scan_budget = &scan_budget, .statement_txn = txn, .temporal_changes = projection.changes };
        if (shards_json) |json| {
            if (json.len > contract.temporal_max_bytes) return std.json.Stringify.valueAlloc(alloc, contract.TemporalDecline.scan_temporal_budget, .{});
            const shards = try std.json.parseFromSliceLeaky([]const contract.TemporalShard, a, json, .{});
            for (shards) |shard| if (!std.mem.eql(u8, shard.signature, signature) or shard.partials.len != requests.len) return std.json.Stringify.valueAlloc(alloc, contract.TemporalDecline.scan_temporal_schema_changed, .{});
            const results = try a.alloc(db_mod.aggregations.SearchAggregationResult, requests.len);
            var total_cells: usize = 0;
            for (requests, 0..) |request, i| {
                var partials = std.ArrayList(db_mod.algebraic.distributed.Partial).empty;
                for (shards) |shard| {
                    const cells = shard.partials[i];
                    total_cells += cells.len;
                    if (total_cells > contract.temporal_max_cells) return std.json.Stringify.valueAlloc(alloc, contract.TemporalDecline.scan_temporal_budget, .{});
                    try partials.appendSlice(a, cells);
                }
                try execution.check();
                var merged = try db_mod.algebraic.distributed.mergePartialsWithControlAlloc(a, partials.items, execution);
                defer merged.deinit(a);
                results[i] = (try db_mod.aggregations.temporalAggregationFromDistributedPartialsAlloc(a, &index, request, constraints, merged, ctx)) orelse return std.json.Stringify.valueAlloc(alloc, contract.TemporalDecline.scan_temporal_materialization_declined, .{});
            }
            try execution.check();
            const output = try std.json.Stringify.valueAlloc(alloc, results, .{});
            errdefer alloc.free(output);
            try execution.check();
            return output;
        }
        const partials = try a.alloc([]const db_mod.algebraic.distributed.Partial, requests.len);
        var total_cells: usize = 0;
        for (requests, 0..) |request, i| {
            partials[i] = (try db_mod.aggregations.temporalPartialsAlloc(a, &index, store, request, constraints, ctx)) orelse return std.json.Stringify.valueAlloc(alloc, if (projection.delta_after != null) contract.TemporalDecline.scan_stale_temporal_index else contract.TemporalDecline.scan_temporal_materialization_declined, .{});
            total_cells += partials[i].len;
            if (total_cells > contract.temporal_max_cells) return std.json.Stringify.valueAlloc(alloc, contract.TemporalDecline.scan_temporal_budget, .{});
        }
        try execution.check();
        // Terms need a separate partition of the input, including rows with
        // no group key. Use the same snapshot, delta and shared scan budget.
        // The planner rejects layouts with unproved extra group dimensions.
        const matched_total: ?u64 = if (projection.require_matched_total) total: {
            if (requests.len == 0 or requests[0].aggregations.len != 1 or ctx.statement_txn == null) return error.UnsupportedQueryRequest;
            const counts = (try db_mod.aggregations.temporalPartialsAlloc(a, &index, store, requests[0].aggregations[0], constraints, ctx)) orelse
                return std.json.Stringify.valueAlloc(alloc, contract.TemporalDecline.scan_temporal_materialization_declined, .{});
            if (counts.len > contract.temporal_max_cells - total_cells)
                return std.json.Stringify.valueAlloc(alloc, contract.TemporalDecline.scan_temporal_budget, .{});
            var sum: u64 = 0;
            for (counts) |cell| {
                try execution.check();
                if (cell.law_id != .count) return error.InvalidAggregation;
                const count = std.fmt.parseInt(u64, cell.value, 10) catch return error.InvalidAggregation;
                sum = try std.math.add(u64, sum, count);
            }
            break :total sum;
        } else null;
        const pending_keys = if (projection.changes) |changes| changes.len else 0;
        const response = try std.json.Stringify.valueAlloc(alloc, contract.TemporalShard{
            .pending_keys = if (pending_keys != 0 and total_cells != 0) @intCast(pending_keys) else null,
            .signature = signature,
            .partials = partials,
            .primary_total = projection.primary_total,
            .matched_total = matched_total,
        }, .{ .emit_null_optional_fields = false });
        if (response.len > contract.temporal_max_bytes) {
            alloc.free(response);
            return std.json.Stringify.valueAlloc(alloc, contract.TemporalDecline.scan_temporal_budget, .{});
        }
        errdefer alloc.free(response);
        try execution.check();
        return response;
    }
};
