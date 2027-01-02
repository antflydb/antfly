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
const record_reader = @import("antfly-json").records;
const ant_json = @import("antfly-json");
const join_planning = @import("join_planning.zig");
const RouteBudget = @import("table_router.zig").RouteBudget;
const CancellationToken = @import("antfly_cancellation").CancellationToken;
const platform_sync = @import("antfly_platform").sync;
const table_reads = @import("antfly_local_sources").api_table_read_source;
const query_api = @import("antfly_local_sources").api_query;
const query_contract = @import("antfly_local_sources").api_query_contract;
const foreign_mod = @import("../foreign/mod.zig");
const foreign_sources_api = @import("foreign_sources.zig");
const backend_erased = @import("antfly_local_sources").storage_backend_erased;
const metadata_api = @import("../metadata/api.zig");
const metadata_openapi = @import("antfly_metadata_openapi");
const metadata_server_openapi = @import("antfly_metadata_server_openapi");
const metadata_reconciler = @import("../metadata/reconciler.zig");
const metadata_table_manager = @import("../metadata/table_manager.zig");
const tables_api = @import("tables.zig");
const platform_time = @import("antfly_platform").time;
const table_catalog = @import("table_catalog.zig");
const platform_clock = @import("antfly_platform").clock;
const db_mod = @import("antfly_local_sources").storage_db_selected_root.db;
const raft_mod = @import("../raft/mod.zig");
const public_table_http = @import("public_table_http.zig");
const join_model = @import("join_model.zig");
const json_helpers = @import("antfly_local_sources").api_json_helpers;
const unmatched_right_join_group_chunk_limit: u32 = 128;

/// Preserve ownership and transport failures as typed coordinator outcomes.
/// A stale group owner must restart the complete public join against a fresh
/// topology; a broken worker transport must fail the whole join unavailable.
/// Neither condition is an internal error, and neither may publish a partial
/// result assembled from only the workers that answered.
pub fn normalizeDistributedJoinOperationalError(err: anyerror) anyerror {
    return switch (err) {
        error.UnknownGroup,
        error.NotLeader,
        error.GroupLeaderUnavailable,
        error.LeaderUnavailable,
        => error.DistributedQueryUnavailable,
        error.RemoteUnavailable,
        error.ConnectionFailed,
        error.ConnectionReset,
        error.ConnectionRefused,
        error.ConnectionResetByPeer,
        error.ConnectionClosed,
        error.ConnectionAborted,
        error.ConnectionTimeout,
        error.ConnectionTimedOut,
        error.BrokenPipe,
        error.NotConnected,
        error.NetworkUnreachable,
        error.NetworkDown,
        error.HostUnreachable,
        error.DnsResolutionFailed,
        error.TemporaryNameServerFailure,
        error.NameServerFailure,
        error.RecvFailed,
        error.SendFailed,
        error.FinalizerAcknowledgementUnavailable,
        error.ResourceBudgetExceeded,
        error.StorageDescriptorPressure,
        error.ProcessFdQuotaExceeded,
        error.SystemFdQuotaExceeded,
        error.PersistentDescriptorAdmissionExhausted,
        error.StorageReadTemporarilyUnavailable,
        error.ResidentDbRetryRequired,
        error.WriterLocked,
        error.LsmRootWriterAlreadyOpen,
        => error.DistributedQueryUnavailable,
        else => err,
    };
}

test "distributed join ownership and transport failures remain retryable and fail closed" {
    try std.testing.expectEqual(error.DistributedQueryUnavailable, normalizeDistributedJoinOperationalError(error.UnknownGroup));
    try std.testing.expectEqual(error.DistributedQueryUnavailable, normalizeDistributedJoinOperationalError(error.NotLeader));
    try std.testing.expectEqual(error.DistributedQueryUnavailable, normalizeDistributedJoinOperationalError(error.ConnectionResetByPeer));
    try std.testing.expectEqual(error.DistributedQueryUnavailable, normalizeDistributedJoinOperationalError(error.SendFailed));
    try std.testing.expectEqual(error.DistributedQueryUnavailable, normalizeDistributedJoinOperationalError(error.ResourceBudgetExceeded));
    try std.testing.expectEqual(error.DistributedQueryUnavailable, normalizeDistributedJoinOperationalError(error.FinalizerAcknowledgementUnavailable));
    try std.testing.expectEqual(error.InternalFailure, normalizeDistributedJoinOperationalError(error.InternalFailure));
    inline for (.{
        .{ error.Forbidden, error.RowPolicyAuthenticationRequired },
        .{ error.RowPolicyDenied, error.RowPolicyAuthenticationRequired },
        .{ error.RowPolicyReadersActive, error.RowPolicyCatalogChanged },
        .{ error.RowPolicyTopologyUnsupported, error.RowPolicyUnsupported },
        .{ error.RowPolicyAuthorityUnavailable, error.RowPolicyAuthorityUnavailable },
    }) |case| {
        try std.testing.expect(normalizeJoinPolicyError(case[0]).? == case[1]);
        try std.testing.expect(normalizeDistributedJoinBindingError(case[0]) == case[1]);
    }
    try std.testing.expect(normalizeJoinPolicyError(error.UnknownGroup) == null);
}

/// Production-neutral observation points for durable distributed-join work.
/// Callers may use these to coordinate process lifecycle, fault injection, or
/// diagnostics without replacing the planner, worker protocol, or job store.
pub const LifecyclePhase = enum {
    partition_worker_started,
    partition_worker_completed,
    finalizer_result_persisted,
};

pub const LifecycleEvent = struct {
    phase: LifecyclePhase,
    job_id: u64 = 0,
    owner_group_id: u64 = 0,
    partition_index: usize = 0,
    /// Borrowed for the synchronous hook call only. A hook may park at this
    /// lease-free worker boundary until the owning request is canceled, but
    /// must not retain the token.
    cancellation: ?CancellationToken = null,
};

pub const LifecycleHook = struct {
    ptr: *anyopaque,
    reach_fn: *const fn (*anyopaque, LifecycleEvent) anyerror!void,

    pub fn reach(self: LifecycleHook, event: LifecycleEvent) !void {
        try self.reach_fn(self.ptr, event);
    }
};

// ---------------------------------------------------------------------------
// JoinContext vtable
// ---------------------------------------------------------------------------

pub const JoinContext = struct {
    /// Borrowed synchronous query state. Background jobs retain only the
    /// ordinary server context; request bindings never escape their owner.
    query_execution: ?QueryExecution = null,
    planning_scope: ?*PlanningScope = null,
    routing_session: ?*table_catalog.RoutingSession = null,
    require_authoritative_routing: bool = true,
    fanout_io: ?@import("antfly_runtime_abi").io_abi.Borrow = null,

    ptr: *anyopaque,
    vtable: *const VTable,
    /// Absolute deadline in monotonicNowNs(), not the native query clock.
    execution_deadline_ns: ?u64 = null,
    cancellation: ?CancellationToken = null,
    lifecycle_hook: ?LifecycleHook = null,

    pub const ReadPolicy = struct {
        proof: []const u8 = "",
        database: []const u8 = "",
    };

    pub const QueryExecution = struct {
        // Request-owned authority, never serialized with a shuffle job.
        right_policy: ?*const fn (*anyopaque, []const u8, ?u64, u32) anyerror!ReadPolicy = null,
        ptr: *anyopaque,
        plain: @FieldType(VTable, "execute_plain_query"),
        dispatch: @FieldType(VTable, "execute_query_dispatch"),
        build: @FieldType(VTable, "build_owned_search_request"),
        authorize_workers: bool,
    };

    pub const VTable = struct {
        acquire_planning: *const fn (*anyopaque, std.mem.Allocator, RouteBudget) anyerror!?*join_planning.Generation,
        local_table_stats: ?*const fn (
            *anyopaque,
            []const u8,
            *const metadata_api.AdminSnapshot,
        ) anyerror!?JoinTableStats = null,
        get_join_shuffle_lease: ?*const fn (*anyopaque, u64) anyerror!?metadata_table_manager.ShuffleJoinLeaseRecord = null,
        upsert_join_shuffle_lease: ?*const fn (*anyopaque, metadata_table_manager.ShuffleJoinLeaseRecord) anyerror!void = null,
        remove_join_shuffle_lease: ?*const fn (*anyopaque, u64) anyerror!void = null,
        realtime_now_millis: ?*const fn (*anyopaque) u64 = null,
        monotonic_now_ns: ?*const fn (*anyopaque) u64 = null,
        execute_plain_query: *const fn (*anyopaque, std.mem.Allocator, table_reads.TableReadSource, []const u8, []const u8, ?[]const u8, ?u64, ?CancellationToken) anyerror!query_api.QueryResponse,
        execute_query_dispatch: *const fn (*anyopaque, std.mem.Allocator, table_reads.TableReadSource, []const u8, []const u8, ?[]const u8, ?u64, ?CancellationToken) anyerror![]u8,
        build_owned_search_request: *const fn (*anyopaque, std.mem.Allocator, []const u8, std.json.Value, ?u64, ?CancellationToken) anyerror!query_api.OwnedQueryRequest,
        ensure_foreign_registry: *const fn (*anyopaque) anyerror!*const foreign_mod.Registry,
    };

    pub fn withNativeExecutionDeadline(self: JoinContext, deadline_ns: ?u64) JoinContext {
        return self.withDeadlineFrom(.{ .deadline_ns = deadline_ns });
    }

    pub fn withDeadlineFrom(self: JoinContext, source: table_catalog.RoutingBudget) JoinContext {
        var out = self;
        out.execution_deadline_ns = if (source.deadline_ns) |deadline| blk: {
            if (self.vtable.monotonic_now_ns == null and source.io == null) break :blk deadline;
            const target_now = self.monotonicNowNs();
            break :blk target_now +| (deadline -| source.nowNs());
        } else null;
        return out;
    }

    /// Query, foreign-source, and CPU-side callbacks retain native deadlines.
    /// Sample the destination first so crossing the boundary cannot add time.
    pub fn nativeExecutionDeadline(self: JoinContext) ?u64 {
        const deadline = self.execution_deadline_ns orelse return null;
        if (self.vtable.monotonic_now_ns == null) return deadline;
        const native_now = platform_time.monotonicNs();
        return native_now +| (deadline -| self.monotonicNowNs());
    }

    pub fn withCancellation(self: JoinContext, cancellation: ?CancellationToken) JoinContext {
        var out = self;
        out.cancellation = cancellation;
        return out;
    }

    /// Converts a transport-relative budget into this process's monotonic
    /// clock domain. Absolute monotonic timestamps must never cross hosts.
    pub fn withRemainingExecutionBudgetMs(self: JoinContext, remaining_ms: ?u64) !JoinContext {
        const budget_ms = remaining_ms orelse return self;
        if (budget_ms == 0) return error.Timeout;
        const remote_deadline_ns = self.monotonicNowNs() +| budget_ms *| std.time.ns_per_ms;
        var out = self;
        out.execution_deadline_ns = if (self.execution_deadline_ns) |local_deadline|
            @min(local_deadline, remote_deadline_ns)
        else
            remote_deadline_ns;
        try out.ensureExecutionDeadline();
        return out;
    }

    /// Returns a ceiling-rounded relative budget so serialization cannot make
    /// a live sub-millisecond deadline expire early on the receiving node.
    pub fn remainingExecutionBudgetMs(self: JoinContext) !?u64 {
        const deadline_ns = self.execution_deadline_ns orelse return null;
        const now_ns = self.monotonicNowNs();
        if (now_ns >= deadline_ns) return error.Timeout;
        const remaining_ns = deadline_ns - now_ns;
        return @max(@as(u64, 1), (remaining_ns +| std.time.ns_per_ms - 1) / std.time.ns_per_ms);
    }

    pub fn ensureExecutionDeadline(self: JoinContext) !void {
        if (self.cancellation) |value| {
            if (value.isCancelled()) return error.Cancelled;
        }
        const deadline_ns = self.execution_deadline_ns orelse return;
        if (self.monotonicNowNs() >= deadline_ns) return error.Timeout;
    }

    fn checkedWorkerReply(self: JoinContext, alloc: std.mem.Allocator, reply: anyerror!?query_api.QueryResponse) !?query_api.QueryResponse {
        var response = reply catch |err| {
            try self.ensureExecutionDeadline();
            return err;
        };
        errdefer if (response) |*value| value.deinit(alloc);
        try self.ensureExecutionDeadline();
        return response;
    }

    // Worker JSON borrows the reply. Clone once into the caller's accumulator
    // so a failed clone or a late reply uses its normal cleanup path.
    fn appendWorkerHits(self: JoinContext, alloc: std.mem.Allocator, out: *std.json.Array, hits: []const std.json.Value) !void {
        try self.ensureExecutionDeadline();
        try appendClonedJsonHitsToArray(alloc, out, hits);
        try self.ensureExecutionDeadline();
    }

    /// One retained observation per synchronous join, including all planning,
    /// lookup/broadcast selection, and shuffle worker selection. Background
    /// jobs deliberately acquire a fresh observation in their own scope.
    pub const PlanningScope = struct {
        acquired: bool = false,
        generation: ?*join_planning.Generation = null,

        pub fn deinit(self: *PlanningScope) void {
            if (self.generation) |generation| generation.release();
            self.* = .{};
        }
    };

    pub fn acquirePlanning(self: JoinContext, alloc: std.mem.Allocator) !?*join_planning.Generation {
        try self.ensureExecutionDeadline();
        if (self.planning_scope) |scope| if (scope.acquired)
            return if (scope.generation) |generation| generation.retain() else null;
        const result = self.vtable.acquire_planning(self.ptr, alloc, .{
            .clock = .{ .deadline_ns = self.nativeExecutionDeadline() },
            .cancellation = self.cancellation,
        }) catch |err| switch (err) {
            error.CatalogRoutingSnapshotTimeout => return error.Timeout,
            else => return err,
        };
        errdefer if (result) |generation| generation.release();
        try self.ensureExecutionDeadline();
        if (self.planning_scope) |scope| {
            scope.acquired = true;
            scope.generation = if (result) |generation| generation.retain() else null;
        }
        return result;
    }

    fn localPlanningTableStats(self: JoinContext, table: join_planning.Table) !?JoinTableStats {
        // The local runtime-status adapter only needs this table and ranges.
        // Never capture a diagnostic snapshot to fill missing estimates.
        var records = [_]metadata_table_manager.TableRecord{.{ .table_id = table.table_id, .name = table.name }};
        const view: metadata_api.AdminSnapshot = .{
            .status = .{ .metadata_group_id = 0, .metrics = .{} },
            .tables = &records,
            .ranges = table.ranges,
            .stores = &.{},
            .placement_intents = &.{},
            .split_transitions = &.{},
            .merge_transitions = &.{},
        };
        return self.localTableStats(table.name, &view);
    }

    pub fn localTableStats(
        self: JoinContext,
        table_name: []const u8,
        snapshot: *const metadata_api.AdminSnapshot,
    ) !?JoinTableStats {
        const fn_ptr = self.vtable.local_table_stats orelse return null;
        return try fn_ptr(self.ptr, table_name, snapshot);
    }

    pub fn getJoinShuffleLease(self: JoinContext, job_id: u64) !?metadata_table_manager.ShuffleJoinLeaseRecord {
        const fn_ptr = self.vtable.get_join_shuffle_lease orelse return null;
        return try fn_ptr(self.ptr, job_id);
    }

    pub fn upsertJoinShuffleLease(self: JoinContext, record: metadata_table_manager.ShuffleJoinLeaseRecord) !bool {
        const fn_ptr = self.vtable.upsert_join_shuffle_lease orelse return false;
        try fn_ptr(self.ptr, record);
        return true;
    }

    pub fn removeJoinShuffleLease(self: JoinContext, job_id: u64) !bool {
        const fn_ptr = self.vtable.remove_join_shuffle_lease orelse return false;
        try fn_ptr(self.ptr, job_id);
        return true;
    }

    pub fn executePlainQuery(self: JoinContext, alloc: std.mem.Allocator, source: table_reads.TableReadSource, table_name: []const u8, body: []const u8, row_filter_json: ?[]const u8) !query_api.QueryResponse {
        const execute = if (self.query_execution) |q| q.plain else self.vtable.execute_plain_query;
        return try execute(
            if (self.query_execution) |q| q.ptr else self.ptr,
            alloc,
            source,
            table_name,
            body,
            row_filter_json,
            self.nativeExecutionDeadline(),
            self.cancellation,
        );
    }

    pub fn executeQueryDispatch(self: JoinContext, alloc: std.mem.Allocator, source: table_reads.TableReadSource, table_name: []const u8, body: []const u8, row_filter_json: ?[]const u8) ![]u8 {
        const execute = if (self.query_execution) |q| q.dispatch else self.vtable.execute_query_dispatch;
        return try execute(
            if (self.query_execution) |q| q.ptr else self.ptr,
            alloc,
            source,
            table_name,
            body,
            row_filter_json,
            self.nativeExecutionDeadline(),
            self.cancellation,
        );
    }

    pub fn buildOwnedSearchRequest(self: JoinContext, alloc: std.mem.Allocator, table_name: []const u8, query_value: std.json.Value) !query_api.OwnedQueryRequest {
        const execute = if (self.query_execution) |q| q.build else self.vtable.build_owned_search_request;
        return try execute(
            if (self.query_execution) |q| q.ptr else self.ptr,
            alloc,
            table_name,
            query_value,
            self.nativeExecutionDeadline(),
            self.cancellation,
        );
    }

    pub fn ensureForeignRegistry(self: JoinContext) !*const foreign_mod.Registry {
        return try self.vtable.ensure_foreign_registry(self.ptr);
    }

    pub fn supportsSharedJoinShuffleLease(self: JoinContext) bool {
        return self.vtable.get_join_shuffle_lease != null and
            self.vtable.upsert_join_shuffle_lease != null;
    }

    pub fn realtimeNowMillis(self: JoinContext) u64 {
        const now = self.vtable.realtime_now_millis orelse return joinJobNowMillis();
        return now(self.ptr);
    }

    pub fn monotonicNowNs(self: JoinContext) u64 {
        const now = self.vtable.monotonic_now_ns orelse return platform_time.monotonicNs();
        return now(self.ptr);
    }

    pub fn reachLifecycle(self: JoinContext, event: LifecycleEvent) !void {
        if (self.lifecycle_hook) |hook| try hook.reach(event);
    }
};

// ---------------------------------------------------------------------------
// JoinJobStoreConfig
// ---------------------------------------------------------------------------

pub const JoinJobStoreConfig = struct {
    storage: workflow.Context = .{ .session = null },
    join_job_store: ?*backend_erased.Store = null,
    join_job_store_path: ?[]const u8 = null,
    join_job_lease_ttl_ms: ?u64 = null,
    join_job_retention_ms: ?u64 = null,
};

// ---------------------------------------------------------------------------
// Join types
// ---------------------------------------------------------------------------

const workflow = @import("workflow_storage.zig");
pub const OpenedJoinJobStore = workflow.OpenedStore;

pub const JoinShuffleJobPhase = enum {
    preparing,
    dispatching,
    finalizing,
    succeeded,
    failed,
};

pub const JoinShuffleExecutionMode = enum {
    transient,
    durable,
};

pub const JoinShuffleJobState = struct {
    owner_group_id: ?u64 = null,
    phase: JoinShuffleJobPhase = .preparing,
    total_partitions: usize = 0,
    completed_partitions: usize = 0,
    next_partition_index: usize = 0,
    worker_retries: usize = 0,
    finalizer_retries: usize = 0,
    coordinator_finalized: bool = false,
    last_updated_at_millis: u64 = 0,
    expires_at_millis: u64 = 0,
    last_error: ?[]u8 = null,
    partial_response: ?[]u8 = null,
    cached_response: ?[]u8 = null,

    pub fn deinit(self: *JoinShuffleJobState, alloc: std.mem.Allocator) void {
        if (self.last_error) |value| alloc.free(value);
        if (self.partial_response) |value| alloc.free(value);
        if (self.cached_response) |value| alloc.free(value);
        self.* = undefined;
    }
};

pub const EncodedJoinJobState = struct {
    job_id: ?u64 = null,
    owner_group_id: ?u64 = null,
    phase: []const u8,
    total_partitions: u64,
    completed_partitions: u64,
    next_partition_index: ?u64 = null,
    worker_retries: u64,
    finalizer_retries: u64,
    coordinator_finalized: bool,
    last_updated_at_millis: u64,
    expires_at_millis: u64,
    last_error: ?[]const u8 = null,
    partial_response: ?[]const u8 = null,
    cached_response: ?[]const u8 = null,
};

pub const JoinShuffleResumeState = struct {
    result: JoinPartitionExecutionResult,
    next_partition_index: usize,

    pub fn deinit(self: *JoinShuffleResumeState, alloc: std.mem.Allocator) void {
        self.result.deinit(alloc);
        self.* = undefined;
    }
};

/// Internal worker envelope. Public admission replaces native names before
/// constructing this representation; labels never participate in routing.
/// Borrowed from the admitted request or the owning worker message.
/// Omit right_table on scoped clauses so older workers reject them.
const WorkerRead = struct {
    table: []const u8,
    audience: db_mod.types.RecordedContextAudience,
    fences: []const db_mod.types.IndexAliasFence,

    fn validate(self: @This(), table: []const u8) !void {
        if (!std.mem.eql(u8, self.table, table) or self.fences.len > 64) return error.InvalidQueryRequest;
        try self.audience.validate();
        for (self.fences) |fence| if (fence.name.len == 0 or fence.incarnation == 0) return error.InvalidQueryRequest;
    }

    fn attach(self: @This(), table: []const u8, request: *db_mod.types.SearchRequest) !void {
        try self.validate(table);
        if (request.recorded_context_audience != null or request.index_alias_fences.len != 0) return error.InvalidQueryRequest;
        request.recorded_context_audience = self.audience;
        request.index_alias_fences = self.fences;
    }
};

fn workerJoinFromWire(alloc: std.mem.Allocator, wire: BoundJoinClause) !SupportedJoinRequest {
    const read = wire.worker_read orelse return supportedBoundJoinFromWire(alloc, wire);
    if (wire.right_table != null or wire.nested_join.valueOrNull() != null) return error.InvalidQueryRequest;
    try read.validate(read.table);
    var plain = wire;
    plain.right_table = read.table;
    plain.worker_read = null;
    var join = try supportedBoundJoinFromWire(alloc, plain);
    join.worker_read = read;
    return join;
}

const BoundJoinClause = struct {
    worker_read: ?WorkerRead = null,
    right_table: ?[]const u8 = null,
    right_target: ?metadata_openapi.CatalogTableTarget = null,
    right_label: ?[]const u8 = null,
    join_type: ?metadata_openapi.JoinType = null,
    on: metadata_openapi.JoinCondition,
    right_filters: ?metadata_openapi.JoinFilters = null,
    right_fields: ?[]const []const u8 = null,
    strategy_hint: ?metadata_openapi.JoinStrategy = null,
    nested_join: @FieldType(metadata_openapi.JoinClause, "nested_join") = .absent,
};

fn supportedBoundJoinFromWire(alloc: std.mem.Allocator, wire: BoundJoinClause) !SupportedJoinRequest {
    if (wire.right_target != null or wire.worker_read != null) return error.InvalidQueryRequest;
    const physical = wire.right_table orelse return error.InvalidQueryRequest;
    try tables_api.validateInternalTableMutationName(physical);
    var result = try supportedJoinRequestFromOpenApi(alloc, .{
        .right_table = "__bound__",
        .join_type = wire.join_type,
        .on = wire.on,
        .right_filters = wire.right_filters,
        .right_fields = wire.right_fields,
        .strategy_hint = wire.strategy_hint,
    });
    errdefer result.deinit(alloc);
    const owned_physical = try alloc.dupe(u8, physical);
    alloc.free(result.right_table);
    result.right_table = owned_physical;
    if (wire.right_label) |label| result.right_label = try alloc.dupe(u8, label);
    if (wire.nested_join.valueOrNull()) |value| {
        const encoded = try std.json.Stringify.valueAlloc(alloc, value, .{});
        defer alloc.free(encoded);
        const parsed = try record_reader.parseFromSlice(BoundJoinClause, alloc, encoded, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        const nested = try alloc.create(SupportedJoinRequest);
        errdefer alloc.destroy(nested);
        nested.* = try supportedBoundJoinFromWire(alloc, parsed.value);
        result.nested_join = nested;
    }
    return result;
}

pub fn parseBoundJoinRequestWithSecrets(alloc: std.mem.Allocator, body: []const u8, secrets: ?*@import("antfly_local_sources").common_secrets.FileStore) !?ParsedSupportedJoinRequest {
    const parsed = try record_reader.parseFromSlice(struct { join: ?BoundJoinClause = null }, alloc, body, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    const wire = parsed.value.join orelse return null;
    var bound = try supportedBoundJoinFromWire(alloc, wire);
    errdefer bound.deinit(alloc);
    var envelope = try metadata_server_openapi.server.parseQueryTableBody(alloc, body);
    defer envelope.deinit();
    return .{ .join = bound, .foreign_sources = try foreign_sources_api.postgresSourceMapFromMetadataOpenApiResolvedWithSecrets(alloc, envelope.value.foreign_sources, secrets) };
}

pub const SupportedJoinRequest = struct {
    pub const JoinType = enum {
        inner,
        left,
        right,
    };

    worker_read: ?WorkerRead = null,
    right_table: []u8,
    right_label: ?[]u8 = null,
    join_type: JoinType = .inner,
    left_field: []u8,
    right_field: []u8,
    right_filters: ?SupportedJoinFilters = null,
    right_fields: [][]const u8 = &.{},
    strategy_hint: ?[]u8 = null,
    nested_join: ?*SupportedJoinRequest = null,
    operator: metadata_openapi.JoinOperator = .eq,

    pub fn deinit(self: *SupportedJoinRequest, alloc: std.mem.Allocator) void {
        alloc.free(self.right_table);
        if (self.right_label) |label| alloc.free(label);
        alloc.free(self.left_field);
        alloc.free(self.right_field);
        if (self.right_filters) |*filters| filters.deinit(alloc);
        for (self.right_fields) |field| alloc.free(@constCast(field));
        if (self.right_fields.len > 0) alloc.free(self.right_fields);
        if (self.strategy_hint) |hint| alloc.free(hint);
        if (self.nested_join) |nested| {
            nested.deinit(alloc);
            alloc.destroy(nested);
        }
        self.* = undefined;
    }
};

pub const SupportedJoinFilters = struct {
    filter_query: ?std.json.Value = null,
    filter_prefix: ?[]u8 = null,
    limit: ?usize = null,

    pub fn deinit(self: *SupportedJoinFilters, alloc: std.mem.Allocator) void {
        if (self.filter_query) |*query| deinitJsonValue(alloc, query);
        if (self.filter_prefix) |prefix| alloc.free(prefix);
        self.* = undefined;
    }
};

pub fn combineFilterQueryWithRowFilterJson(
    alloc: std.mem.Allocator,
    existing_filter_query: anytype,
    row_filter_json: []const u8,
) !std.json.Value {
    var parsed = ant_json.parseFromSlice(ant_json.Value, alloc, row_filter_json, .{}) catch return error.InvalidQueryRequest;
    defer parsed.deinit();
    const Optional = @TypeOf(existing_filter_query);
    const Child = @typeInfo(Optional).optional.child;
    if (comptime Child == std.json.Value) {
        return try combineFilterQueryValues(alloc, existing_filter_query, parsed.value);
    }
    if (existing_filter_query) |raw| {
        if (comptime @hasField(Child, "bytes")) {
            const existing = ant_json.parseFromSlice(ant_json.Value, alloc, raw.bytes, .{}) catch return error.InvalidQueryRequest;
            defer existing.deinit();
            return try combineFilterQueryValues(alloc, existing.value, parsed.value);
        }
    }
    return try combineFilterQueryValues(alloc, null, parsed.value);
}

pub fn applyRightTableRowFilterJson(
    alloc: std.mem.Allocator,
    join: *SupportedJoinRequest,
    row_filter_json: []const u8,
) !void {
    if (join.right_filters == null) join.right_filters = .{};
    var filters = &join.right_filters.?;
    var combined = try combineFilterQueryWithRowFilterJson(alloc, filters.filter_query, row_filter_json);
    errdefer deinitJsonValue(alloc, &combined);
    if (filters.filter_query) |*existing| deinitJsonValue(alloc, existing);
    filters.filter_query = combined;
}

fn combineFilterQueryValues(
    alloc: std.mem.Allocator,
    existing_filter_query: ?std.json.Value,
    row_filter: std.json.Value,
) !std.json.Value {
    const existing = existing_filter_query orelse return try cloneJsonValue(alloc, row_filter);

    var conjuncts = std.json.Array.init(alloc);
    var conjuncts_owned = true;
    errdefer if (conjuncts_owned) {
        for (conjuncts.items) |*item| deinitJsonValue(alloc, item);
        conjuncts.deinit();
    };
    var existing_clone = try cloneJsonValue(alloc, existing);
    var existing_clone_owned = true;
    errdefer if (existing_clone_owned) deinitJsonValue(alloc, &existing_clone);
    try conjuncts.append(existing_clone);
    existing_clone_owned = false;

    var row_filter_clone = try cloneJsonValue(alloc, row_filter);
    var row_filter_clone_owned = true;
    errdefer if (row_filter_clone_owned) deinitJsonValue(alloc, &row_filter_clone);
    try conjuncts.append(row_filter_clone);
    row_filter_clone_owned = false;

    var root = std.json.ObjectMap.empty;
    errdefer {
        var root_value: std.json.Value = .{ .object = root };
        deinitJsonValue(alloc, &root_value);
    }
    const key = try alloc.dupe(u8, "conjuncts");
    errdefer alloc.free(key);
    try root.put(alloc, key, .{ .array = conjuncts });
    conjuncts_owned = false;
    return .{ .object = root };
}

pub const JoinedQueryStats = struct {
    left_rows_scanned: i64 = 0,
    right_rows_scanned: i64 = 0,
    rows_matched: i64 = 0,
    rows_unmatched_left: i64 = 0,
    rows_unmatched_right: i64 = 0,
};

pub const JoinTableStats = join_planning.TableStats;

pub const PlannedJoinExecution = struct {
    strategy: RightJoinQueryResult.StrategyUsed = .broadcast,
    estimated_cost: f64 = 0,
    estimated_rows: u64 = 0,
    estimated_memory_bytes: u64 = 0,
    used_stats: bool = false,
    shuffle_partitions: usize = 0,
    shuffle_candidate: bool = false,
    forced_broadcast_fallback: bool = false,
};

const StatefulJoinStrategyDecision = struct {
    strategy: RightJoinQueryResult.StrategyUsed,
    shuffle_partitions: usize = 0,
    shuffle_candidate: bool = false,
    forced_broadcast_fallback: bool = false,

    fn apply(self: StatefulJoinStrategyDecision, plan: *PlannedJoinExecution) void {
        plan.strategy = self.strategy;
        plan.shuffle_partitions = self.shuffle_partitions;
        plan.shuffle_candidate = self.shuffle_candidate;
        plan.forced_broadcast_fallback = self.forced_broadcast_fallback;
    }
};

pub const RightJoinQueryResult = struct {
    pub const StrategyUsed = enum {
        index_lookup,
        broadcast,
        shuffle,
    };

    parsed: ?std.json.Parsed(std.json.Value) = null,
    hits: []const std.json.Value = &.{},
    owned_hits: []std.json.Value = &.{},
    strategy_used: StrategyUsed = .index_lookup,
    distributed_execution: bool = false,
    groups_queried: usize = 0,

    pub fn deinit(self: *RightJoinQueryResult, alloc: std.mem.Allocator) void {
        if (self.parsed) |*parsed| parsed.deinit();
        if (self.owned_hits.len > 0) {
            for (self.owned_hits) |*hit| deinitJsonValue(alloc, hit);
            alloc.free(self.owned_hits);
        }
        self.* = undefined;
    }
};

pub const JoinPartitionExecutionResult = struct {
    pub const WorkerAttempt = struct {
        partition_index: usize,
        worker_group_id: u64,
        succeeded: bool,
    };

    pub const FinalizerAttempt = struct {
        worker_group_id: u64,
        succeeded: bool,
    };

    hits: []std.json.Value,
    stats: JoinedQueryStats = .{},
    groups_queried: usize = 0,
    execution_mode: JoinShuffleExecutionMode = .transient,
    matched_right_ids: [][]u8 = &.{},
    job_id: ?u64 = null,
    job_phase: ?JoinShuffleJobPhase = null,
    total_partitions: usize = 0,
    completed_partitions: usize = 0,
    expires_at_millis: u64 = 0,
    worker_retries: usize = 0,
    finalizer_retries: usize = 0,
    finalizer_group_id: ?u64 = null,
    coordinator_finalized: bool = false,
    imported_owner_group_id: ?u64 = null,
    imported_partial_state: bool = false,
    imported_cached_result: bool = false,
    worker_attempts: []WorkerAttempt = &.{},
    finalizer_attempts: []FinalizerAttempt = &.{},

    pub fn deinit(self: *JoinPartitionExecutionResult, alloc: std.mem.Allocator) void {
        for (self.hits) |*hit| deinitJsonValue(alloc, hit);
        if (self.hits.len > 0) alloc.free(self.hits);
        for (self.matched_right_ids) |id| alloc.free(id);
        if (self.matched_right_ids.len > 0) alloc.free(self.matched_right_ids);
        if (self.worker_attempts.len > 0) alloc.free(self.worker_attempts);
        if (self.finalizer_attempts.len > 0) alloc.free(self.finalizer_attempts);
        self.* = undefined;
    }
};

fn internalTransportTimeoutMs(ctx: JoinContext) !?u32 {
    const remaining_ms = (try ctx.remainingExecutionBudgetMs()) orelse return null;
    return @intCast(@min(remaining_ms, @as(u64, std.math.maxInt(u32))));
}

const DistributedRightJoinUnmatchedCandidates = struct {
    right_result: RightJoinQueryResult,
    matched_right_ids: std.StringHashMapUnmanaged(void) = .{},

    pub fn deinit(self: *DistributedRightJoinUnmatchedCandidates, alloc: std.mem.Allocator) void {
        self.right_result.deinit(alloc);
        self.matched_right_ids.deinit(alloc);
        self.* = undefined;
    }
};

const DistributedRightJoinUnmatchedCompletion = struct {
    hits: []std.json.Value,
    groups_queried: usize,
    right_rows_scanned: usize,

    pub fn deinit(self: *DistributedRightJoinUnmatchedCompletion, alloc: std.mem.Allocator) void {
        for (self.hits) |*item| deinitJsonValue(alloc, item);
        if (self.hits.len > 0) alloc.free(self.hits);
        self.* = undefined;
    }
};

pub const JoinedRightMergeResult = join_model.JoinOwnedShell(JoinedQueryStats);

pub const LoadedRightJoinQuery = struct {
    parsed: std.json.Parsed(std.json.Value),
    hits: []std.json.Value,

    pub fn deinit(self: *LoadedRightJoinQuery) void {
        self.parsed.deinit();
        self.* = undefined;
    }
};

/// Pinned requests carry no legacy routing key. A worker which does not
/// recognize this payload must reject the missing join.right_table before
/// it can issue an independent read.
const StatementPartition = struct {
    table: []const u8,
    right: []const std.json.Value,
    left_fields: []const std.json.Value,
    const max_bytes = 8 * 1024 * 1024;
    const max_rows = 65_536;
    const max_partitions = 16;
};

pub const JoinPartitionRequest = struct {
    statement: ?StatementPartition = null,
    job_id: ?u64 = null,
    join: SupportedJoinRequest,
    left_hits: []const std.json.Value,
    appended_left_field: bool = false,
    partition_index: usize = 0,
    partition_count: usize = 1,
    right_group_ids: []const u64 = &.{},
    remaining_timeout_ms: ?u64 = null,
    parsed: std.json.Parsed(EncodedJoinPartitionRequest),

    pub fn deinit(self: *JoinPartitionRequest, alloc: std.mem.Allocator) void {
        freeSupportedJoinRequest(alloc, &self.join);
        self.parsed.deinit();
        self.* = undefined;
    }
};

pub const JoinRowsRequest = struct {
    job_id: ?u64 = null,
    join: SupportedJoinRequest,
    partition_index: usize = 0,
    partition_count: usize = 1,
    remaining_timeout_ms: ?u64 = null,
    parsed: std.json.Parsed(EncodedJoinRowsRequest),

    pub fn deinit(self: *JoinRowsRequest, alloc: std.mem.Allocator) void {
        freeSupportedJoinRequest(alloc, &self.join);
        self.parsed.deinit();
        self.* = undefined;
    }
};

pub const JoinUnmatchedRequest = struct {
    join: SupportedJoinRequest,
    left_hit_count: usize = 0,
    left_fields: []const []const u8 = &.{},
    appended_left_field: bool = false,
    matched_right_ids: []const []const u8 = &.{},
    remaining_timeout_ms: ?u64 = null,
    parsed: std.json.Parsed(EncodedJoinUnmatchedRequest),

    pub fn deinit(self: *JoinUnmatchedRequest, alloc: std.mem.Allocator) void {
        freeSupportedJoinRequest(alloc, &self.join);
        self.parsed.deinit();
        self.* = undefined;
    }
};

pub const JoinFinalizeRequest = struct {
    job_id: ?u64 = null,
    handoff_owner_group_id: ?u64 = null,
    join: SupportedJoinRequest,
    left_hits: []const std.json.Value,
    left_fields: []const std.json.Value = &.{},
    appended_left_field: bool = false,
    shuffle_partitions: usize = 1,
    remaining_timeout_ms: ?u64 = null,
    parsed: std.json.Parsed(EncodedJoinFinalizeRequest),

    pub fn deinit(self: *JoinFinalizeRequest, alloc: std.mem.Allocator) void {
        freeSupportedJoinRequest(alloc, &self.join);
        self.parsed.deinit();
        self.* = undefined;
    }
};

pub const EncodedJoinPartitionRequest = struct {
    statement: ?StatementPartition = null,
    job_id: ?u64 = null,
    join: BoundJoinClause,
    left_hits: []const std.json.Value,
    appended_left_field: ?bool = null,
    partition_index: ?u64 = null,
    partition_count: ?u64 = null,
    right_group_ids: ?[]const u64 = null,
    remaining_timeout_ms: ?u64 = null,
};

pub const EncodedJoinRowsRequest = struct {
    job_id: ?u64 = null,
    join: BoundJoinClause,
    partition_index: ?u64 = null,
    partition_count: ?u64 = null,
    remaining_timeout_ms: ?u64 = null,
};

pub const EncodedJoinUnmatchedRequest = struct {
    join: BoundJoinClause,
    left_hit_count: ?u64 = null,
    left_fields: ?[]const []const u8 = null,
    appended_left_field: ?bool = null,
    matched_right_ids: ?[]const []const u8 = null,
    remaining_timeout_ms: ?u64 = null,
};

pub const EncodedJoinFinalizeRequest = struct {
    job_id: ?u64 = null,
    handoff_owner_group_id: ?u64 = null,
    join: BoundJoinClause,
    left_hits: []const std.json.Value,
    left_fields: ?[]const std.json.Value = null,
    appended_left_field: ?bool = null,
    shuffle_partitions: ?u64 = null,
    remaining_timeout_ms: ?u64 = null,
};

pub const EncodedJoinRowsResponse = struct {
    hits: []const std.json.Value,
};

pub const EncodedJoinUnmatchedResponse = struct {
    hits: []const std.json.Value,
    right_rows_scanned: u64,
};

pub const EncodedJoinJobStateRequest = struct {
    job_id: u64,
};

pub const EncodedJoinPartitionStats = struct {
    left_rows_scanned: i64,
    right_rows_scanned: i64,
    rows_matched: i64,
    rows_unmatched_left: i64 = 0,
    rows_unmatched_right: i64 = 0,
};

pub const EncodedJoinPartitionWorkerAttempt = struct {
    partition_index: u64,
    worker_group_id: u64,
    succeeded: bool,
};

pub const EncodedJoinPartitionFinalizerAttempt = struct {
    worker_group_id: u64,
    succeeded: bool,
};

pub const EncodedJoinPartitionResponse = struct {
    hits: []const std.json.Value,
    stats: EncodedJoinPartitionStats,
    matched_right_ids: ?[]const []const u8 = null,
    job_id: ?u64 = null,
    job_phase: ?[]const u8 = null,
    total_partitions: ?u64 = null,
    completed_partitions: ?u64 = null,
    expires_at_millis: ?u64 = null,
    worker_retries: ?u64 = null,
    finalizer_retries: ?u64 = null,
    finalizer_group_id: ?u64 = null,
    coordinator_finalized: ?bool = null,
    imported_owner_group_id: ?u64 = null,
    imported_partial_state: ?bool = null,
    imported_cached_result: ?bool = null,
    worker_attempts: ?[]const EncodedJoinPartitionWorkerAttempt = null,
    finalizer_attempts: ?[]const EncodedJoinPartitionFinalizerAttempt = null,
};

pub const ParsedSupportedJoinRequest = struct {
    join: SupportedJoinRequest,
    foreign_sources: foreign_mod.PostgresSourceMap = .{},

    pub fn deinit(self: *ParsedSupportedJoinRequest, alloc: std.mem.Allocator) void {
        freeSupportedJoinRequest(alloc, &self.join);
        self.foreign_sources.deinit(alloc);
        self.* = undefined;
    }
};

pub const JoinedBaseQueryRewrite = struct {
    body: []u8,
    appended_left_field: bool,
};

// ---------------------------------------------------------------------------
// JoinJobStore
// ---------------------------------------------------------------------------

pub const JoinJobStore = struct {
    alloc: std.mem.Allocator,
    ctx: ?JoinContext = null,
    cfg: JoinJobStoreConfig,
    opened_join_job_store: ?*OpenedJoinJobStore = null,
    join_jobs_mutex: std.atomic.Mutex = .unlocked,
    join_jobs: std.AutoHashMapUnmanaged(u64, JoinShuffleJobState) = .{},
    next_join_job_id: u64 = 1,

    pub fn init(alloc: std.mem.Allocator, cfg: JoinJobStoreConfig) JoinJobStore {
        return .{
            .alloc = alloc,
            .cfg = cfg,
        };
    }

    pub fn initWithStore(alloc: std.mem.Allocator, cfg: JoinJobStoreConfig) !JoinJobStore {
        if (cfg.join_job_store != null and cfg.join_job_store_path != null)
            return error.InvalidJoinJobStoreConfig;
        var self = init(alloc, cfg);
        if (cfg.join_job_store) |runtime_store| {
            const store = try alloc.create(OpenedJoinJobStore);
            errdefer alloc.destroy(store);
            store.* = try OpenedJoinJobStore.openRuntime(alloc, runtime_store);
            self.opened_join_job_store = store;
        } else if (cfg.join_job_store_path) |path| {
            const store = try alloc.create(OpenedJoinJobStore);
            errdefer alloc.destroy(store);
            store.* = try cfg.storage.open(alloc, .join, path);
            self.opened_join_job_store = store;
        }
        return self;
    }

    pub fn deinit(self: *JoinJobStore) void {
        var it = self.join_jobs.iterator();
        while (it.next()) |entry| {
            entry.value_ptr.deinit(self.alloc);
        }
        self.join_jobs.deinit(self.alloc);
        if (self.opened_join_job_store) |store| {
            store.deinit();
            self.alloc.destroy(store);
        }
        self.* = undefined;
    }

    pub fn setContext(self: *JoinJobStore, ctx: JoinContext) void {
        self.ctx = ctx;
        self.ctx.?.query_execution = null;
        self.ctx.?.planning_scope = null;
        self.ctx.?.routing_session = null;
        self.ctx.?.execution_deadline_ns = null;
        self.ctx.?.cancellation = null;
    }

    pub fn hasDurableStore(self: *const JoinJobStore) bool {
        return self.opened_join_job_store != null;
    }

    fn nowMillis(self: *const JoinJobStore) u64 {
        return if (self.ctx) |ctx| ctx.realtimeNowMillis() else joinJobNowMillis();
    }

    // -- timing helpers --

    fn joinJobLeaseTtlMillis(self: *const JoinJobStore) u64 {
        return self.cfg.join_job_lease_ttl_ms orelse 30_000;
    }

    fn joinJobRetentionMillis(self: *const JoinJobStore) u64 {
        return self.cfg.join_job_retention_ms orelse 300_000;
    }

    pub fn joinJobExpiryForPhase(self: *const JoinJobStore, phase: JoinShuffleJobPhase, now_ms: u64) u64 {
        return now_ms + switch (phase) {
            .preparing, .dispatching, .finalizing => self.joinJobLeaseTtlMillis(),
            .succeeded, .failed => self.joinJobRetentionMillis(),
        };
    }

    // -- id generation --

    pub fn nextJoinJobId(self: *JoinJobStore) u64 {
        lockAtomic(&self.join_jobs_mutex);
        defer self.join_jobs_mutex.unlock();
        const job_id = self.next_join_job_id;
        self.next_join_job_id += 1;
        return job_id;
    }

    pub fn stableDistributedJoinJobId(
        self: *JoinJobStore,
        alloc: std.mem.Allocator,
        join: SupportedJoinRequest,
        left_hits: []const std.json.Value,
        appended_left_field: bool,
        shuffle_partitions: usize,
    ) !u64 {
        _ = self;
        var hasher = std.hash.Wyhash.init(0);
        var join_value = try encodeSupportedJoinClauseValue(alloc, join);
        defer deinitJsonValue(alloc, &join_value);
        const join_json = try stringifyJsonValueAlloc(alloc, join_value);
        defer alloc.free(join_json);
        hasher.update(join_json);
        hasher.update(if (appended_left_field) "1" else "0");
        var partition_buf: [32]u8 = undefined;
        const partition_text = try std.fmt.bufPrint(&partition_buf, "{d}", .{shuffle_partitions});
        hasher.update(partition_text);
        for (left_hits, 0..) |hit, i| {
            if (hit == .object) {
                if (hit.object.get("_id")) |id_value| {
                    if (id_value == .string) {
                        hasher.update(id_value.string);
                        continue;
                    }
                }
            }
            var index_buf: [32]u8 = undefined;
            const index_text = try std.fmt.bufPrint(&index_buf, "#{d}", .{i});
            hasher.update(index_text);
        }
        const job_id = hasher.final();
        return if (job_id == 0) 1 else job_id;
    }

    // -- lease helpers --

    pub fn syncSharedJoinShuffleLease(self: *JoinJobStore, job_id: u64, owner_group_id: ?u64, phase: JoinShuffleJobPhase) void {
        const owner = owner_group_id orelse return;
        const ctx = self.ctx orelse return;
        _ = ctx.upsertJoinShuffleLease(.{
            .job_id = job_id,
            .owner_group_id = owner,
            .expires_at_ms = self.joinJobExpiryForPhase(phase, self.nowMillis()),
        }) catch |err| {
            std.log.warn("distributed join lease sync failed job_id={d} owner_group_id={d} err={}", .{ job_id, owner, err });
            return;
        };
    }

    pub fn clearSharedJoinShuffleLease(self: *JoinJobStore, job_id: u64) void {
        const ctx = self.ctx orelse return;
        _ = ctx.removeJoinShuffleLease(job_id) catch |err| {
            std.log.warn("distributed join lease removal failed job_id={d} err={}", .{ job_id, err });
            return;
        };
    }

    pub fn sharedJoinShuffleFinalizerStartIndex(self: *JoinJobStore, job_id: u64, worker_group_ids: []const u64) usize {
        const deterministic_index = preferredFinalizerStartIndex(job_id, worker_group_ids);
        const ctx = self.ctx orelse return deterministic_index;
        const now_ms = self.nowMillis();
        const projected = ctx.getJoinShuffleLease(job_id) catch |err| {
            std.log.warn("distributed join lease lookup failed job_id={d} err={}", .{ job_id, err });
            self.syncSharedJoinShuffleLease(job_id, worker_group_ids[deterministic_index], .finalizing);
            return deterministic_index;
        };
        if (projected) |lease| {
            if (lease.expires_at_ms > now_ms) {
                if (indexOfWorkerGroup(worker_group_ids, lease.owner_group_id)) |index| {
                    self.syncSharedJoinShuffleLease(job_id, lease.owner_group_id, .finalizing);
                    return index;
                }
            }
        }
        self.syncSharedJoinShuffleLease(job_id, worker_group_ids[deterministic_index], .finalizing);
        return deterministic_index;
    }

    pub fn shouldUseDurableDistributedJoin(
        self: *const JoinJobStore,
        plan: PlannedJoinExecution,
        left_hit_count: usize,
        worker_group_count: usize,
    ) bool {
        if (plan.strategy != .shuffle) return false;
        if (worker_group_count <= 1) return false;
        if (self.ctx == null or !self.ctx.?.supportsSharedJoinShuffleLease()) return false;
        if (self.opened_join_job_store == null) return false;
        return left_hit_count >= 64 or plan.shuffle_partitions > 2;
    }

    // -- persistence --

    fn persistJoinJobState(self: *JoinJobStore, job_id: u64, state: JoinShuffleJobState) !void {
        const opened = self.opened_join_job_store orelse return;
        const key = try joinJobKey(self.alloc, job_id);
        defer self.alloc.free(key);
        const encoded = try encodeJoinJobState(self.alloc, job_id, state);
        defer self.alloc.free(encoded);
        try opened.docstore.put(key, encoded);
    }

    fn loadPersistedJoinJobState(self: *JoinJobStore, alloc: std.mem.Allocator, job_id: u64) !?JoinShuffleJobState {
        const opened = self.opened_join_job_store orelse return null;
        const key = try joinJobKey(alloc, job_id);
        defer alloc.free(key);
        const body = opened.docstore.get(alloc, key) catch |err| switch (err) {
            error.NotFound => return null,
            else => return err,
        };
        defer alloc.free(body);
        return try parseJoinJobState(alloc, body);
    }

    fn deletePersistedJoinJobState(self: *JoinJobStore, alloc: std.mem.Allocator, job_id: u64) void {
        const opened = self.opened_join_job_store orelse return;
        const key = joinJobKey(alloc, job_id) catch return;
        defer alloc.free(key);
        opened.docstore.delete(key) catch {};
    }

    // -- cleanup --

    pub fn cleanupExpiredJoinJobs(self: *JoinJobStore) void {
        const now_ms = self.nowMillis();
        lockAtomic(&self.join_jobs_mutex);
        defer self.join_jobs_mutex.unlock();
        var expired = std.ArrayListUnmanaged(u64).empty;
        defer expired.deinit(self.alloc);
        var it = self.join_jobs.iterator();
        while (it.next()) |entry| {
            if (entry.value_ptr.expires_at_millis == 0 or entry.value_ptr.expires_at_millis > now_ms) continue;
            expired.append(self.alloc, entry.key_ptr.*) catch continue;
        }
        for (expired.items) |job_id| {
            if (self.join_jobs.fetchRemove(job_id)) |removed| {
                var state = removed.value;
                state.deinit(self.alloc);
                self.deletePersistedJoinJobState(self.alloc, job_id);
                self.clearSharedJoinShuffleLease(job_id);
            }
        }
    }

    // -- recording --

    pub fn recordJoinJobStart(self: *JoinJobStore, job_id: u64, owner_group_id: ?u64, total_partitions: usize) !void {
        lockAtomic(&self.join_jobs_mutex);
        defer self.join_jobs_mutex.unlock();
        const entry = try self.join_jobs.getOrPut(self.alloc, job_id);
        if (!entry.found_existing) {
            entry.value_ptr.* = .{};
        }
        if (entry.value_ptr.last_error) |value| {
            self.alloc.free(value);
            entry.value_ptr.last_error = null;
        }
        if (entry.value_ptr.partial_response) |value| {
            self.alloc.free(value);
            entry.value_ptr.partial_response = null;
        }
        if (entry.value_ptr.cached_response) |value| {
            self.alloc.free(value);
            entry.value_ptr.cached_response = null;
        }
        entry.value_ptr.owner_group_id = owner_group_id;
        entry.value_ptr.phase = .dispatching;
        entry.value_ptr.total_partitions = total_partitions;
        entry.value_ptr.completed_partitions = 0;
        entry.value_ptr.next_partition_index = 0;
        entry.value_ptr.worker_retries = 0;
        entry.value_ptr.finalizer_retries = 0;
        entry.value_ptr.coordinator_finalized = false;
        entry.value_ptr.last_updated_at_millis = self.nowMillis();
        entry.value_ptr.expires_at_millis = self.joinJobExpiryForPhase(.dispatching, entry.value_ptr.last_updated_at_millis);
        try self.persistJoinJobState(job_id, entry.value_ptr.*);
    }

    pub fn recordJoinJobProgress(
        self: *JoinJobStore,
        job_id: u64,
        next_partition_index: usize,
        partial_result: JoinPartitionExecutionResult,
    ) !void {
        lockAtomic(&self.join_jobs_mutex);
        defer self.join_jobs_mutex.unlock();
        const state = self.join_jobs.getPtr(job_id) orelse return;
        const encoded = try self.encodeJoinPartitionResponse(self.alloc, partial_result);
        errdefer self.alloc.free(encoded);
        if (state.partial_response) |value| self.alloc.free(value);
        state.partial_response = encoded;
        state.completed_partitions = partial_result.completed_partitions;
        state.next_partition_index = next_partition_index;
        state.worker_retries = partial_result.worker_retries;
        state.phase = .finalizing;
        state.last_updated_at_millis = self.nowMillis();
        state.expires_at_millis = self.joinJobExpiryForPhase(.finalizing, state.last_updated_at_millis);
        try self.persistJoinJobState(job_id, state.*);
    }

    pub fn recordJoinJobSucceeded(
        self: *JoinJobStore,
        job_id: u64,
        finalizer_group_id: ?u64,
        finalizer_retries: usize,
        coordinator_finalized: bool,
        encoded_response: []const u8,
    ) !void {
        lockAtomic(&self.join_jobs_mutex);
        defer self.join_jobs_mutex.unlock();
        const state = self.join_jobs.getPtr(job_id) orelse return;
        if (state.cached_response) |value| self.alloc.free(value);
        if (state.partial_response) |value| {
            self.alloc.free(value);
            state.partial_response = null;
        }
        if (state.last_error) |value| {
            self.alloc.free(value);
            state.last_error = null;
        }
        state.owner_group_id = finalizer_group_id;
        state.phase = .succeeded;
        state.completed_partitions = state.total_partitions;
        state.next_partition_index = state.total_partitions;
        state.finalizer_retries = finalizer_retries;
        state.coordinator_finalized = coordinator_finalized;
        state.cached_response = try self.alloc.dupe(u8, encoded_response);
        state.last_updated_at_millis = self.nowMillis();
        state.expires_at_millis = self.joinJobExpiryForPhase(.succeeded, state.last_updated_at_millis);
        try self.persistJoinJobState(job_id, state.*);
    }

    pub fn recordJoinJobFailed(self: *JoinJobStore, job_id: u64, err: anyerror) !void {
        lockAtomic(&self.join_jobs_mutex);
        defer self.join_jobs_mutex.unlock();
        const state = self.join_jobs.getPtr(job_id) orelse return;
        if (state.last_error) |value| self.alloc.free(value);
        if (state.partial_response) |value| {
            self.alloc.free(value);
            state.partial_response = null;
        }
        state.phase = .failed;
        state.last_error = try std.fmt.allocPrint(self.alloc, "{s}", .{@errorName(err)});
        state.last_updated_at_millis = self.nowMillis();
        state.expires_at_millis = self.joinJobExpiryForPhase(.failed, state.last_updated_at_millis);
        try self.persistJoinJobState(job_id, state.*);
        self.clearSharedJoinShuffleLease(job_id);
    }

    // -- loading --

    pub fn loadJoinJobCachedResult(self: *JoinJobStore, alloc: std.mem.Allocator, job_id: u64) !?JoinPartitionExecutionResult {
        self.cleanupExpiredJoinJobs();
        const now_ms = self.nowMillis();
        lockAtomic(&self.join_jobs_mutex);
        if (self.join_jobs.getPtr(job_id)) |state| {
            const cached = state.cached_response orelse {
                self.join_jobs_mutex.unlock();
                return null;
            };
            if (state.expires_at_millis != 0 and state.expires_at_millis <= now_ms) {
                self.join_jobs_mutex.unlock();
                self.cleanupExpiredJoinJobs();
                return null;
            }
            const total_partitions = state.total_partitions;
            const completed_partitions = state.completed_partitions;
            const phase = state.phase;
            const finalizer_retries = state.finalizer_retries;
            const coordinator_finalized = state.coordinator_finalized;
            self.join_jobs_mutex.unlock();
            var result = try self.parseJoinPartitionResponse(alloc, cached);
            result.job_id = job_id;
            result.total_partitions = total_partitions;
            result.completed_partitions = completed_partitions;
            result.job_phase = phase;
            result.finalizer_retries = finalizer_retries;
            result.coordinator_finalized = coordinator_finalized;
            result.expires_at_millis = state.expires_at_millis;
            return result;
        }
        self.join_jobs_mutex.unlock();

        var persisted = (try self.loadPersistedJoinJobState(alloc, job_id)) orelse return null;
        defer persisted.deinit(alloc);
        if (persisted.expires_at_millis != 0 and persisted.expires_at_millis <= now_ms) {
            self.deletePersistedJoinJobState(alloc, job_id);
            self.clearSharedJoinShuffleLease(job_id);
            return null;
        }
        const cached = persisted.cached_response orelse return null;

        lockAtomic(&self.join_jobs_mutex);
        defer self.join_jobs_mutex.unlock();
        const entry = try self.join_jobs.getOrPut(self.alloc, job_id);
        if (!entry.found_existing) {
            entry.value_ptr.* = .{
                .owner_group_id = persisted.owner_group_id,
                .phase = persisted.phase,
                .total_partitions = persisted.total_partitions,
                .completed_partitions = persisted.completed_partitions,
                .worker_retries = persisted.worker_retries,
                .finalizer_retries = persisted.finalizer_retries,
                .coordinator_finalized = persisted.coordinator_finalized,
                .last_updated_at_millis = persisted.last_updated_at_millis,
                .last_error = if (persisted.last_error) |value| try self.alloc.dupe(u8, value) else null,
                .cached_response = try self.alloc.dupe(u8, cached),
            };
        }
        var result = try self.parseJoinPartitionResponse(alloc, cached);
        result.job_id = job_id;
        result.total_partitions = persisted.total_partitions;
        result.completed_partitions = persisted.completed_partitions;
        result.job_phase = persisted.phase;
        result.finalizer_retries = persisted.finalizer_retries;
        result.coordinator_finalized = persisted.coordinator_finalized;
        result.expires_at_millis = persisted.expires_at_millis;
        return result;
    }

    pub fn loadJoinJobResumeState(self: *JoinJobStore, alloc: std.mem.Allocator, job_id: u64) !?JoinShuffleResumeState {
        self.cleanupExpiredJoinJobs();
        const now_ms = self.nowMillis();
        lockAtomic(&self.join_jobs_mutex);
        if (self.join_jobs.getPtr(job_id)) |state| {
            const partial = state.partial_response orelse {
                self.join_jobs_mutex.unlock();
                return null;
            };
            if (state.cached_response != null or state.phase == .succeeded or state.phase == .failed) {
                self.join_jobs_mutex.unlock();
                return null;
            }
            if (state.expires_at_millis != 0 and state.expires_at_millis <= now_ms) {
                self.join_jobs_mutex.unlock();
                self.cleanupExpiredJoinJobs();
                return null;
            }
            const next_partition_index = state.next_partition_index;
            self.join_jobs_mutex.unlock();
            return .{
                .result = try self.parseJoinPartitionResponse(alloc, partial),
                .next_partition_index = next_partition_index,
            };
        }
        self.join_jobs_mutex.unlock();

        var persisted = (try self.loadPersistedJoinJobState(alloc, job_id)) orelse return null;
        defer persisted.deinit(alloc);
        if (persisted.cached_response != null or persisted.phase == .succeeded or persisted.phase == .failed) return null;
        const partial = persisted.partial_response orelse return null;
        if (persisted.expires_at_millis != 0 and persisted.expires_at_millis <= now_ms) {
            self.deletePersistedJoinJobState(alloc, job_id);
            self.clearSharedJoinShuffleLease(job_id);
            return null;
        }

        var result = try self.parseJoinPartitionResponse(alloc, partial);
        errdefer result.deinit(alloc);
        lockAtomic(&self.join_jobs_mutex);
        defer self.join_jobs_mutex.unlock();
        const entry = try self.join_jobs.getOrPut(self.alloc, job_id);
        if (!entry.found_existing) {
            entry.value_ptr.* = .{
                .owner_group_id = persisted.owner_group_id,
                .phase = persisted.phase,
                .total_partitions = persisted.total_partitions,
                .completed_partitions = persisted.completed_partitions,
                .next_partition_index = persisted.next_partition_index,
                .worker_retries = persisted.worker_retries,
                .finalizer_retries = persisted.finalizer_retries,
                .coordinator_finalized = persisted.coordinator_finalized,
                .last_updated_at_millis = persisted.last_updated_at_millis,
                .expires_at_millis = persisted.expires_at_millis,
                .last_error = if (persisted.last_error) |value| try self.alloc.dupe(u8, value) else null,
                .partial_response = try self.alloc.dupe(u8, partial),
                .cached_response = null,
            };
        }
        return .{
            .result = result,
            .next_partition_index = persisted.next_partition_index,
        };
    }

    pub fn loadJoinJobStateSnapshot(self: *JoinJobStore, alloc: std.mem.Allocator, job_id: u64) !?[]u8 {
        self.cleanupExpiredJoinJobs();
        const now_ms = self.nowMillis();
        lockAtomic(&self.join_jobs_mutex);
        if (self.join_jobs.getPtr(job_id)) |state| {
            if (state.expires_at_millis != 0 and state.expires_at_millis <= now_ms) {
                self.join_jobs_mutex.unlock();
                self.cleanupExpiredJoinJobs();
                return null;
            }
            const encoded = try encodeJoinJobState(alloc, job_id, state.*);
            self.join_jobs_mutex.unlock();
            return encoded;
        }
        self.join_jobs_mutex.unlock();

        var persisted = (try self.loadPersistedJoinJobState(alloc, job_id)) orelse return null;
        defer persisted.deinit(alloc);
        if (persisted.expires_at_millis != 0 and persisted.expires_at_millis <= now_ms) {
            self.deletePersistedJoinJobState(alloc, job_id);
            self.clearSharedJoinShuffleLease(job_id);
            return null;
        }
        return try encodeJoinJobState(alloc, job_id, persisted);
    }

    pub fn installJoinJobStateSnapshot(self: *JoinJobStore, alloc: std.mem.Allocator, job_id: u64, body: []const u8) !void {
        var parsed = try parseJoinJobState(alloc, body);
        errdefer parsed.deinit(alloc);
        defer parsed.deinit(alloc);
        lockAtomic(&self.join_jobs_mutex);
        defer self.join_jobs_mutex.unlock();
        const entry = try self.join_jobs.getOrPut(self.alloc, job_id);
        if (entry.found_existing) {
            entry.value_ptr.deinit(self.alloc);
        }
        entry.value_ptr.* = .{
            .owner_group_id = parsed.owner_group_id,
            .phase = parsed.phase,
            .total_partitions = parsed.total_partitions,
            .completed_partitions = parsed.completed_partitions,
            .next_partition_index = parsed.next_partition_index,
            .worker_retries = parsed.worker_retries,
            .finalizer_retries = parsed.finalizer_retries,
            .coordinator_finalized = parsed.coordinator_finalized,
            .last_updated_at_millis = parsed.last_updated_at_millis,
            .expires_at_millis = parsed.expires_at_millis,
            .last_error = if (parsed.last_error) |value| try self.alloc.dupe(u8, value) else null,
            .partial_response = if (parsed.partial_response) |value| try self.alloc.dupe(u8, value) else null,
            .cached_response = if (parsed.cached_response) |value| try self.alloc.dupe(u8, value) else null,
        };
        try self.persistJoinJobState(job_id, entry.value_ptr.*);
    }

    // -- encoding/decoding for partition responses --

    pub fn encodeJoinPartitionResponse(
        self: *const JoinJobStore,
        alloc: std.mem.Allocator,
        result: JoinPartitionExecutionResult,
    ) ![]u8 {
        _ = self;
        var root = std.json.Value{ .object = std.json.ObjectMap.empty };
        defer deinitJsonValue(alloc, &root);

        var hits_value = std.json.Value{ .array = std.json.Array.init(alloc) };
        errdefer deinitJsonValue(alloc, &hits_value);
        for (result.hits) |hit| {
            try hits_value.array.append(try cloneJsonValue(alloc, hit));
        }
        try putOwnedJsonField(alloc, &root.object, "hits", hits_value);

        var stats_value = std.json.Value{ .object = std.json.ObjectMap.empty };
        errdefer deinitJsonValue(alloc, &stats_value);
        try putOwnedJsonField(alloc, &stats_value.object, "left_rows_scanned", .{ .integer = result.stats.left_rows_scanned });
        try putOwnedJsonField(alloc, &stats_value.object, "right_rows_scanned", .{ .integer = result.stats.right_rows_scanned });
        try putOwnedJsonField(alloc, &stats_value.object, "rows_matched", .{ .integer = result.stats.rows_matched });
        try putOwnedJsonField(alloc, &stats_value.object, "rows_unmatched_left", .{ .integer = result.stats.rows_unmatched_left });
        try putOwnedJsonField(alloc, &stats_value.object, "rows_unmatched_right", .{ .integer = result.stats.rows_unmatched_right });
        try putOwnedJsonField(alloc, &root.object, "stats", stats_value);
        var matched_right_ids_value = std.json.Value{ .array = std.json.Array.init(alloc) };
        errdefer deinitJsonValue(alloc, &matched_right_ids_value);
        for (result.matched_right_ids) |matched_id| {
            try matched_right_ids_value.array.append(.{ .string = try alloc.dupe(u8, matched_id) });
        }
        try putOwnedJsonField(alloc, &root.object, "matched_right_ids", matched_right_ids_value);
        if (result.job_id) |value| try putOwnedJsonU64Field(alloc, &root.object, "job_id", value);
        if (result.job_phase) |value| try putOwnedJsonField(alloc, &root.object, "job_phase", .{ .string = try alloc.dupe(u8, phaseString(value)) });
        try putOwnedJsonField(alloc, &root.object, "total_partitions", .{ .integer = @intCast(result.total_partitions) });
        try putOwnedJsonField(alloc, &root.object, "completed_partitions", .{ .integer = @intCast(result.completed_partitions) });
        try putOwnedJsonField(alloc, &root.object, "expires_at_millis", .{ .integer = @intCast(result.expires_at_millis) });
        try putOwnedJsonField(alloc, &root.object, "worker_retries", .{ .integer = @intCast(result.worker_retries) });
        try putOwnedJsonField(alloc, &root.object, "finalizer_retries", .{ .integer = @intCast(result.finalizer_retries) });
        if (result.finalizer_group_id) |group_id| {
            try putOwnedJsonU64Field(alloc, &root.object, "finalizer_group_id", group_id);
        }
        try putOwnedJsonField(alloc, &root.object, "coordinator_finalized", .{ .bool = result.coordinator_finalized });
        if (result.imported_owner_group_id) |group_id| {
            try putOwnedJsonU64Field(alloc, &root.object, "imported_owner_group_id", group_id);
        }
        try putOwnedJsonField(alloc, &root.object, "imported_partial_state", .{ .bool = result.imported_partial_state });
        try putOwnedJsonField(alloc, &root.object, "imported_cached_result", .{ .bool = result.imported_cached_result });
        var attempts_value = std.json.Value{ .array = std.json.Array.init(alloc) };
        errdefer deinitJsonValue(alloc, &attempts_value);
        for (result.worker_attempts) |attempt| {
            var attempt_obj = std.json.ObjectMap.empty;
            try putOwnedJsonField(alloc, &attempt_obj, "partition_index", .{ .integer = @intCast(attempt.partition_index) });
            try putOwnedJsonU64Field(alloc, &attempt_obj, "worker_group_id", attempt.worker_group_id);
            try putOwnedJsonField(alloc, &attempt_obj, "succeeded", .{ .bool = attempt.succeeded });
            try attempts_value.array.append(.{ .object = attempt_obj });
        }
        try putOwnedJsonField(alloc, &root.object, "worker_attempts", attempts_value);
        var finalizer_attempts_value = std.json.Value{ .array = std.json.Array.init(alloc) };
        errdefer deinitJsonValue(alloc, &finalizer_attempts_value);
        for (result.finalizer_attempts) |attempt| {
            var attempt_obj = std.json.ObjectMap.empty;
            try putOwnedJsonU64Field(alloc, &attempt_obj, "worker_group_id", attempt.worker_group_id);
            try putOwnedJsonField(alloc, &attempt_obj, "succeeded", .{ .bool = attempt.succeeded });
            try finalizer_attempts_value.array.append(.{ .object = attempt_obj });
        }
        try putOwnedJsonField(alloc, &root.object, "finalizer_attempts", finalizer_attempts_value);
        return try stringifyJsonValueAlloc(alloc, root);
    }

    pub fn parseJoinPartitionResponse(
        self: *const JoinJobStore,
        alloc: std.mem.Allocator,
        body: []const u8,
    ) !JoinPartitionExecutionResult {
        _ = self;
        var parsed = try record_reader.parseFromSlice(EncodedJoinPartitionResponse, alloc, body, .{
            .ignore_unknown_fields = true,
        });
        defer parsed.deinit();
        const owned_hits = try alloc.alloc(std.json.Value, parsed.value.hits.len);
        errdefer alloc.free(owned_hits);
        for (parsed.value.hits, 0..) |item, i| {
            owned_hits[i] = try cloneJsonValue(alloc, item);
        }

        const matched_right_ids: [][]u8 = if (parsed.value.matched_right_ids) |value| blk: {
            const ids = try alloc.alloc([]u8, value.len);
            errdefer {
                for (ids[0..]) |id| alloc.free(id);
                alloc.free(ids);
            }
            for (value, 0..) |item, i| {
                ids[i] = try alloc.dupe(u8, item);
            }
            break :blk ids;
        } else &.{};

        const worker_attempts: []JoinPartitionExecutionResult.WorkerAttempt = if (parsed.value.worker_attempts) |value| blk: {
            const attempts = try alloc.alloc(JoinPartitionExecutionResult.WorkerAttempt, value.len);
            errdefer alloc.free(attempts);
            for (value, 0..) |item, i| {
                attempts[i] = .{
                    .partition_index = std.math.cast(usize, item.partition_index) orelse return error.InvalidQueryRequest,
                    .worker_group_id = item.worker_group_id,
                    .succeeded = item.succeeded,
                };
            }
            break :blk attempts;
        } else &.{};
        errdefer if (worker_attempts.len > 0) alloc.free(worker_attempts);

        const finalizer_attempts: []JoinPartitionExecutionResult.FinalizerAttempt = if (parsed.value.finalizer_attempts) |value| blk: {
            const attempts = try alloc.alloc(JoinPartitionExecutionResult.FinalizerAttempt, value.len);
            errdefer alloc.free(attempts);
            for (value, 0..) |item, i| {
                attempts[i] = .{
                    .worker_group_id = item.worker_group_id,
                    .succeeded = item.succeeded,
                };
            }
            break :blk attempts;
        } else &.{};
        errdefer if (finalizer_attempts.len > 0) alloc.free(finalizer_attempts);

        return .{
            .hits = owned_hits,
            .stats = .{
                .left_rows_scanned = parsed.value.stats.left_rows_scanned,
                .right_rows_scanned = parsed.value.stats.right_rows_scanned,
                .rows_matched = parsed.value.stats.rows_matched,
                .rows_unmatched_left = parsed.value.stats.rows_unmatched_left,
                .rows_unmatched_right = parsed.value.stats.rows_unmatched_right,
            },
            .matched_right_ids = matched_right_ids,
            .job_id = parsed.value.job_id,
            .job_phase = if (parsed.value.job_phase) |value| try phaseFromString(value) else null,
            .total_partitions = if (parsed.value.total_partitions) |value|
                std.math.cast(usize, value) orelse return error.InvalidQueryRequest
            else
                0,
            .completed_partitions = if (parsed.value.completed_partitions) |value|
                std.math.cast(usize, value) orelse return error.InvalidQueryRequest
            else
                0,
            .expires_at_millis = parsed.value.expires_at_millis orelse 0,
            .worker_retries = if (parsed.value.worker_retries) |value|
                std.math.cast(usize, value) orelse return error.InvalidQueryRequest
            else
                0,
            .finalizer_retries = if (parsed.value.finalizer_retries) |value|
                std.math.cast(usize, value) orelse return error.InvalidQueryRequest
            else
                0,
            .finalizer_group_id = parsed.value.finalizer_group_id,
            .coordinator_finalized = parsed.value.coordinator_finalized orelse false,
            .imported_owner_group_id = parsed.value.imported_owner_group_id,
            .imported_partial_state = parsed.value.imported_partial_state orelse false,
            .imported_cached_result = parsed.value.imported_cached_result orelse false,
            .worker_attempts = worker_attempts,
            .finalizer_attempts = finalizer_attempts,
        };
    }

    pub fn snapshotJoinJobProgressResult(
        self: *JoinJobStore,
        alloc: std.mem.Allocator,
        hits: []const std.json.Value,
        stats: JoinedQueryStats,
        groups_queried: usize,
        matched_right_ids: *const std.StringHashMapUnmanaged(void),
        job_id: u64,
        total_partitions: usize,
        completed_partitions: usize,
        worker_retries: usize,
        worker_attempts: []const JoinPartitionExecutionResult.WorkerAttempt,
    ) !JoinPartitionExecutionResult {
        return try buildJoinPartitionExecutionResultAlloc(
            alloc,
            hits,
            stats,
            groups_queried,
            matched_right_ids,
            job_id,
            .finalizing,
            total_partitions,
            completed_partitions,
            self.joinJobExpiryForPhase(.finalizing, self.nowMillis()),
            worker_retries,
            worker_attempts,
        );
    }
};

// ---------------------------------------------------------------------------
// Execution functions (top-level pub)
// ---------------------------------------------------------------------------

pub fn executeSupportedJoinedPublicTableQueryRequest(
    unbound_ctx: JoinContext,
    job_store: *JoinJobStore,
    backing: std.mem.Allocator,
    unbound_source: table_reads.TableReadSource,
    table_name: []const u8,
    body: []const u8,
    row_filter_json: ?[]const u8,
    join: SupportedJoinRequest,
    foreign_sources: foreign_mod.PostgresSourceMap,
) (public_table_http.TableApi.ExecuteQueryError || error{ OutOfMemory, DocIdentityNamespaceMismatch, Timeout, Cancelled, Forbidden, CatalogGenerationChanged })![]u8 {
    // Retry only a rejected, unexecuted native admission. Each attempt
    // destroys its planning scope, routing lease and both sets of readers.
    // A nested request or a peer fence remains bound to its parent.
    var attempt: usize = 0;
    while (true) : (attempt += 1) {
        try unbound_ctx.ensureExecutionDeadline();
        const response = executeJoinedAttempt(unbound_ctx, job_store, backing, unbound_source, table_name, body, row_filter_json, join, foreign_sources) catch |err| switch (err) {
            error.JoinAdmissionDisplaced => {
                if (attempt >= 3 or unbound_ctx.routing_session != null or unbound_source.route_fence != null)
                    return error.DistributedQueryUnavailable;
                continue;
            },
            else => |other| return other,
        };
        // Destroying the binding releases remote snapshots after the last
        // renewal. Recheck both original scopes after those calls complete.
        errdefer backing.free(response);
        if (unbound_source.route_fence) |fence| {
            const admission = RouteBudget{
                .clock = .{ .deadline_ns = fence.admission_deadline_ns, .io = fence.admission_deadline_io },
                .cancellation = fence.admission_cancellation,
            };
            try admission.check();
        }
        try unbound_ctx.ensureExecutionDeadline();
        return response;
    }
}

fn executeJoinedAttempt(
    unbound_ctx: JoinContext,
    job_store: *JoinJobStore,
    backing: std.mem.Allocator,
    unbound_source: table_reads.TableReadSource,
    table_name: []const u8,
    body: []const u8,
    row_filter_json: ?[]const u8,
    join: SupportedJoinRequest,
    foreign_sources: foreign_mod.PostgresSourceMap,
) (public_table_http.TableApi.ExecuteQueryError || error{ OutOfMemory, DocIdentityNamespaceMismatch, Timeout, Cancelled, Forbidden, CatalogGenerationChanged, JoinAdmissionDisplaced })![]u8 {
    var scope: JoinContext.PlanningScope = .{};
    defer scope.deinit();
    var binding = JoinReadBinding.init(unbound_ctx, backing, unbound_source) catch |err| {
        std.log.warn("join routing admission failed err={s}", .{@errorName(err)});
        return normalizeDistributedJoinBindingError(err);
    };
    defer binding.deinit();
    var ctx = binding.ctx;
    const source = binding.source;
    if (ctx.planning_scope == null) ctx.planning_scope = &scope;
    // This is a public core entry point, not only an ApiHttpServer wrapper.
    // Install the production context before durable eligibility and lease
    // operations inspect the store. Requiring every transport caller to do
    // this separately silently downgraded direct public queries to transient
    // shuffle execution.
    job_store.setContext(ctx);
    try ctx.ensureExecutionDeadline();
    const uses_foreign = joinUsesForeignSource(join, foreign_sources);
    // Reserve both inputs before any owner acquires a reader. The binding
    // owns the right snapshot through final validation, even on failure.
    const native = if (!uses_foreign) binding.view else null;
    // Nothing retaining this stack allocator may outlive the statement.
    var memory: @import("antfly_local_sources").sql_memory_budget = .{ .backing = backing, .limit = 64 * 1024 * 1024 };
    var filter_arena = std.heap.ArenaAllocator.init(memory.allocator());
    defer filter_arena.deinit();
    var filters: std.ArrayList(StatementFilter) = .empty;
    var targets: std.ArrayList(table_reads.RelationalSnapshotTarget) = .empty;
    defer targets.deinit(backing);
    defer if (native) |view| {
        view.join_targets = &.{};
    };
    if (native) |view| {
        var node: ?*const SupportedJoinRequest = &join;
        var depth: usize = 0;
        while (node) |current| : (node = current.nested_join) {
            try ctx.ensureExecutionDeadline();
            if (depth == 256) return error.InvalidQueryRequest;
            depth += 1;
            const a = filter_arena.allocator();
            const filter = StatementFilter.prepare(a, current.right_filters) catch |err| {
                if (err != error.OutOfMemory) return error.InvalidQueryRequest;
                if (memory.allocationFailureIsLocal()) return error.CapacityUnavailable;
                return error.OutOfMemory;
            };
            filters.append(a, filter) catch {
                if (memory.allocationFailureIsLocal()) return error.CapacityUnavailable;
                return error.OutOfMemory;
            };
            for (targets.items) |*target| {
                if (!std.mem.eql(u8, target.table, current.right_table)) continue;
                target.text_index = target.text_index or filter.text.len != 0;
                break;
            } else try targets.append(backing, .{ .table = current.right_table, .schema_version = 0, .text_index = filter.text.len != 0 });
        }
        view.join_targets = targets.items;
    }
    var contract_request = metadata_server_openapi.server.parseQueryTableBody(backing, body) catch return error.InvalidQueryRequest;
    defer contract_request.deinit();
    try ctx.ensureExecutionDeadline();
    const requested_left_field_strings = contract_request.value.fields orelse &.{};
    const requested_left_fields = backing.alloc(std.json.Value, requested_left_field_strings.len) catch return error.InternalFailure;
    defer backing.free(requested_left_fields);
    for (requested_left_field_strings, 0..) |field, i| {
        requested_left_fields[i] = .{ .string = field };
    }
    if (contract_request.value.count == true) return error.InvalidQueryRequest;
    const rewrite = rewriteJoinedBaseQueryBodyAlloc(backing, body, join.left_field) catch {
        return error.InternalFailure;
    };
    const appended_left_field = rewrite.appended_left_field;
    const primary_body = rewrite.body;
    defer backing.free(primary_body);
    try ctx.ensureExecutionDeadline();

    var primary_source = source;
    primary_source.joined_statement = native != null;
    var primary_result = ctx.executePlainQuery(backing, primary_source, table_name, primary_body, row_filter_json) catch |err| switch (err) {
        error.InvalidQueryRequest => return error.InvalidQueryRequest,
        error.TableNotFound => return error.NotFound,
        error.DocIdentityNamespaceMismatch => return error.DocIdentityNamespaceMismatch,
        error.Forbidden => return error.Forbidden,
        error.CatalogGenerationChanged => return error.CatalogGenerationChanged,
        error.Timeout => return error.Timeout,
        error.Cancelled => return error.Cancelled,
        else => {
            if (normalizeJoinPolicyError(err)) |policy| return policy;
            const normalized = normalizeDistributedJoinOperationalError(err);
            if (native) |view| {
                if (normalized == error.DistributedQueryUnavailable and view.admission_topology_changed and view.joined_snapshot == null)
                    return error.JoinAdmissionDisplaced;
            }
            if (native != null) std.log.warn("join statement primary failed err={s}", .{@errorName(err)});
            if (normalized == error.DistributedQueryUnavailable)
                return error.DistributedQueryUnavailable;
            std.log.err("distributed join primary query failed table={s} right_table={s} err={}", .{ table_name, join.right_table, err });
            return error.InternalFailure;
        },
    };
    defer primary_result.deinit(backing);
    try ctx.ensureExecutionDeadline();

    // Charge the scan, repeated projections and final encoding together.
    const alloc = if (native != null) memory.allocator() else backing;
    var owned_response = json_helpers.parseOwnedJsonValueAlloc(alloc, primary_result.json) catch |err| {
        if (err == error.OutOfMemory and memory.allocationFailureIsLocal()) return error.CapacityUnavailable;
        return error.InternalFailure;
    };
    defer deinitJsonValue(alloc, &owned_response);
    const hits_ptr = queryHitsArrayPtr(&owned_response) catch return error.InternalFailure;
    if (hits_ptr.items.len == 0 and (native == null or join.join_type != .right)) {
        if (native) |view| {
            const snapshot = view.joined_snapshot orelse return error.DistributedQueryUnavailable;
            snapshot.renew(ctx.nativeExecutionDeadline()) catch |err| {
                std.log.warn("join statement validation failed err={s}", .{@errorName(err)});
                return normalizeDistributedJoinBindingError(err);
            };
        }
        const empty_response = try encodeJoinedResponse(backing, if (native != null) &memory else null, owned_response);
        errdefer backing.free(empty_response);
        try ctx.ensureExecutionDeadline();
        return empty_response;
    }
    // Plan a captured statement after reading both sides. No stats lookup
    // or lookup worker may reopen a table after snapshot capture.
    var plan = if (native != null) PlannedJoinExecution{} else planSupportedJoinExecution(ctx, alloc, table_name, join, hits_ptr.items, foreign_sources) catch |err| switch (err) {
        error.InvalidQueryRequest, error.UnsupportedQueryRequest => return error.InvalidQueryRequest,
        error.DocIdentityNamespaceMismatch => return error.DocIdentityNamespaceMismatch,
        error.Forbidden => return error.Forbidden,
        error.CatalogGenerationChanged => return error.CatalogGenerationChanged,
        error.Timeout => return error.Timeout,
        error.Cancelled => return error.Cancelled,
        else => {
            std.log.err("distributed join planning failed table={s} right_table={s} err={}", .{ table_name, join.right_table, err });
            return error.InternalFailure;
        },
    };

    if (native == null and !uses_foreign and plan.strategy == .shuffle and join.nested_join == null) {
        if (executeSupportedDistributedJoinFinalized(ctx, job_store, alloc, source, join, hits_ptr.items, requested_left_fields, appended_left_field, plan) catch |err| switch (err) {
            error.InvalidQueryRequest, error.UnsupportedQueryRequest => return error.InvalidQueryRequest,
            error.TableNotFound => return error.NotFound,
            error.DocIdentityNamespaceMismatch => return error.DocIdentityNamespaceMismatch,
            error.Forbidden => return error.Forbidden,
            error.CatalogGenerationChanged => return error.CatalogGenerationChanged,
            error.Timeout => return error.Timeout,
            error.Cancelled => return error.Cancelled,
            else => {
                if (normalizeJoinPolicyError(err)) |policy| return policy;
                const normalized = normalizeDistributedJoinOperationalError(err);
                if (normalized == error.DistributedQueryUnavailable)
                    return error.DistributedQueryUnavailable;
                std.log.err("distributed shuffle join failed table={s} err={}", .{ table_name, err });
                return error.InternalFailure;
            },
        }) |distributed_join_value| {
            var distributed_join = distributed_join_value;
            defer distributed_join.deinit(alloc);
            try join_model.applyJoinShellToResponse(alloc, &owned_response, distributed_join);
            try maybeAttachJoinProfile(alloc, &owned_response, distributed_join.stats, plan, .shuffle, true, distributed_join.groups_queried);
            try maybeAttachJoinWorkerExecution(alloc, &owned_response, distributed_join);
            try ctx.ensureExecutionDeadline();
            const response_json = stringifyJsonValueAlloc(alloc, owned_response) catch return error.InternalFailure;
            errdefer alloc.free(response_json);
            try ctx.ensureExecutionDeadline();
            return response_json;
        }
    }

    var arena = std.heap.ArenaAllocator.init(memory.allocator());
    defer arena.deinit();
    var right_result = if (native) |view|
        readJoinedSnapshot(ctx, memory.allocator(), arena.allocator(), view, join, hits_ptr.items, filters.items) catch |err| {
            std.log.warn("join statement scan failed captured={} err={s}", .{ view.joined_snapshot != null, @errorName(err) });
            if (err == error.InvalidQueryRequest or err == error.UnsupportedQueryRequest) return error.InvalidQueryRequest;
            if (err == error.OutOfMemory and memory.allocationFailureIsLocal()) return error.CapacityUnavailable;
            return normalizeDistributedJoinBindingError(err);
        }
    else
        executeSupportedRightJoinQuery(ctx, job_store, alloc, source, join, hits_ptr.items, plan, foreign_sources) catch |err| switch (err) {
            error.InvalidQueryRequest, error.UnsupportedQueryRequest => return error.InvalidQueryRequest,
            error.TableNotFound => return error.NotFound,
            error.DocIdentityNamespaceMismatch => return error.DocIdentityNamespaceMismatch,
            error.Forbidden => return error.Forbidden,
            error.CatalogGenerationChanged => return error.CatalogGenerationChanged,
            error.Timeout => return error.Timeout,
            error.Cancelled => return error.Cancelled,
            else => {
                if (normalizeJoinPolicyError(err)) |policy| return policy;
                const normalized = normalizeDistributedJoinOperationalError(err);
                if (normalized == error.DistributedQueryUnavailable) return error.DistributedQueryUnavailable;
                std.log.err("distributed join right query failed table={s} right_table={s} err={}", .{ table_name, join.right_table, err });
                return error.InternalFailure;
            },
        };
    defer right_result.deinit(alloc);
    if (native != null) plan = planStatementJoin(join, hits_ptr.items.len, right_result.hits.len, right_result.strategy_used == .index_lookup);
    if (native != null and plan.strategy == .shuffle) {
        applyStatementShuffle(ctx, job_store, alloc, memory.allocator(), source, &owned_response, join, hits_ptr.items, right_result.hits, requested_left_fields, appended_left_field, plan) catch |err| {
            if (err == error.OutOfMemory and memory.allocationFailureIsLocal()) return error.CapacityUnavailable;
            return normalizeDistributedJoinBindingError(err);
        };
    } else {
        const stats = applyJoinedRightHitsToResponseWithContext(
            ctx,
            alloc,
            &owned_response,
            hits_ptr.items,
            join,
            right_result.hits,
            requested_left_fields,
            appended_left_field,
        ) catch |err| switch (err) {
            error.InvalidQueryRequest => return error.InvalidQueryRequest,
            error.Cancelled => return error.Cancelled,
            error.Timeout => return error.Timeout,
            else => {
                if (err == error.OutOfMemory and memory.allocationFailureIsLocal()) return error.CapacityUnavailable;
                std.log.err("distributed join response merge failed table={s} right_table={s} err={}", .{ table_name, join.right_table, err });
                return error.InternalFailure;
            },
        };
        try maybeAttachJoinProfile(alloc, &owned_response, stats, plan, right_result.strategy_used, right_result.distributed_execution, right_result.groups_queried);
    }
    try ctx.ensureExecutionDeadline();
    const response_json = try encodeJoinedResponse(backing, if (native != null) &memory else null, owned_response);
    errdefer backing.free(response_json);
    try ctx.ensureExecutionDeadline();
    if (native) |view| {
        const snapshot = view.joined_snapshot orelse return error.DistributedQueryUnavailable;
        snapshot.renew(ctx.nativeExecutionDeadline()) catch |err| {
            std.log.warn("join statement validation failed err={s}", .{@errorName(err)});
            return normalizeDistributedJoinBindingError(err);
        };
        try ctx.ensureExecutionDeadline();
    }
    return response_json;
}

fn encodeJoinedResponse(backing: std.mem.Allocator, memory: ?*@import("antfly_local_sources").sql_memory_budget, response: std.json.Value) error{ CapacityUnavailable, OutOfMemory, InternalFailure }![]u8 {
    const budget = memory orelse return stringifyJsonValueAlloc(backing, response) catch return error.InternalFailure;
    const bytes = stringifyJsonValueAlloc(budget.allocator(), response) catch |err| {
        if (err == error.OutOfMemory and budget.allocationFailureIsLocal()) return error.CapacityUnavailable;
        return error.InternalFailure;
    };
    defer budget.allocator().free(bytes);
    return backing.dupe(u8, bytes);
}

test "distributed join pinned shuffle charges response encoding to the statement budget" {
    const a = std.testing.allocator;
    var memory: @import("antfly_local_sources").sql_memory_budget = .{ .backing = a, .limit = 16 };
    try std.testing.expectError(error.CapacityUnavailable, encodeJoinedResponse(a, &memory, .{ .string = "more than sixteen bytes" }));
    try std.testing.expectEqual(0, memory.live);
    memory.limit = 4096;
    const bytes = try encodeJoinedResponse(a, &memory, .{ .string = "ok" });
    defer a.free(bytes);
    try std.testing.expectEqualStrings("\"ok\"", bytes);
    try std.testing.expectEqual(0, memory.live);
}

/// The native document view preserves numeric lexemes. Match the ordinary
/// left JSON decoder after policy evaluation without changing borrowed pages.
fn normalizeJoinedNumbers(value: *std.json.Value, depth: usize) !void {
    if (depth > 128) return error.InvalidQueryRequest;
    switch (value.*) {
        .number_string => |raw| value.* = std.json.Value.parseFromNumberSlice(raw),
        .array => |array| for (array.items) |*child| try normalizeJoinedNumbers(child, depth + 1),
        .object => |*object| for (object.values()) |*child| try normalizeJoinedNumbers(child, depth + 1),
        else => {},
    }
}

test "distributed join retained document keys compare like left response JSON" {
    const a = std.testing.allocator;
    const body = "[42,12.25,18446744073709551616,{\"id\":-2}]";
    var retained = try std.json.parseFromSlice(std.json.Value, a, body, .{ .parse_numbers = false });
    defer retained.deinit();
    const left = try std.json.parseFromSlice(std.json.Value, a, body, .{});
    defer left.deinit();
    try normalizeJoinedNumbers(&retained.value, 0);
    try std.testing.expect(jsonValuesEqual(left.value, retained.value));
}

/// Keep analyzer-dependent membership on the pinned text index. Separate
/// only conjunctions. In particular a stored row grant conjoined with a
/// user search must still be enforced on the primary and at the coordinator.
const StatementFilter = struct {
    stored: []const u8 = "",
    text: []const u8 = "",

    fn prepare(a: std.mem.Allocator, filters: ?SupportedJoinFilters) !StatementFilter {
        const query = (filters orelse return .{}).filter_query orelse return .{};
        const json = try query_contract.normalizePublicStoredFilterQueryAlloc(a, query);
        if (json.len == 0) return error.InvalidQueryRequest;
        const root = try std.json.parseFromSliceLeaky(std.json.Value, a, json, .{ .parse_numbers = false });
        var stored = std.json.Array.init(a);
        var text = std.json.Array.init(a);
        try separate(root, &stored, &text, 0);
        if (text.items.len == 0) return .{ .stored = json };
        const analyzed = if (stored.items.len == 0) json else try encode(a, text.items);
        if (analyzed.len > 64 * 1024) return error.InvalidQueryRequest;
        return .{ .stored = try encode(a, stored.items), .text = analyzed };
    }

    fn separate(node: std.json.Value, stored: *std.json.Array, text: *std.json.Array, depth: u8) anyerror!void {
        if (node != .object or depth >= 64) return error.InvalidQueryRequest;
        // Normalization can rewrite a public conjunction as bool.must.
        // Only mandatory, positive clauses can be evaluated independently.
        if (node.object.count() == 1) {
            if (node.object.get("conjuncts")) |items| {
                return separateAll(items, stored, text, depth);
            }
            if (node.object.get("bool")) |clauses| {
                if (clauses != .object or clauses.object.count() == 0) return error.InvalidQueryRequest;
                const must = clauses.object.get("must");
                const filter = clauses.object.get("filter");
                const required = @as(usize, @intFromBool(must != null)) + @intFromBool(filter != null);
                if (required == clauses.object.count()) {
                    if (must) |items| try separateAll(items, stored, text, depth);
                    if (filter) |items| try separateAll(items, stored, text, depth);
                    return;
                }
            }
        }
        if (try @import("antfly_local_sources").storage_db_query_search_exec.patternFilterContainsMatch(node, depth))
            try text.append(node)
        else
            try stored.append(node);
    }

    fn separateAll(items: std.json.Value, stored: *std.json.Array, text: *std.json.Array, depth: u8) !void {
        if (items != .array or items.array.items.len == 0) return error.InvalidQueryRequest;
        for (items.array.items) |item| try separate(item, stored, text, depth + 1);
    }

    fn encode(a: std.mem.Allocator, nodes: []const std.json.Value) ![]const u8 {
        if (nodes.len == 0) return "";
        if (nodes.len == 1) return std.json.Stringify.valueAlloc(a, nodes[0], .{});
        return std.json.Stringify.valueAlloc(a, .{ .conjuncts = nodes }, .{});
    }
};

/// Read the primary document projection on the statement's retained owners.
/// The input pages are short-lived. Hits borrow only the bounded merge arena,
/// never the current page or a mutable owner response.
fn readJoinedSnapshot(
    ctx: JoinContext,
    scratch: std.mem.Allocator,
    arena: std.mem.Allocator,
    view: *table_reads.JoinReadView,
    join: SupportedJoinRequest,
    left: []const std.json.Value,
    prepared: []const StatementFilter,
) anyerror!RightJoinQueryResult {
    try ctx.ensureExecutionDeadline();
    const snapshot = view.joined_snapshot orelse return error.SqlStatementSnapshotRequired;
    const target = for (view.join_targets) |item| {
        if (std.mem.eql(u8, item.table, join.right_table)) break item;
    } else return error.SqlStatementSnapshotRequired;
    const version = target.schema_version;
    const deadline = ctx.nativeExecutionDeadline();
    const filters = join.right_filters orelse SupportedJoinFilters{};
    const prefix: []const u8 = filters.filter_prefix orelse "";
    const limit = filters.limit orelse std.math.maxInt(usize);
    if (prepared.len == 0) return error.InvalidQueryRequest;
    const filter_json = prepared[0].stored;
    const text = prepared[0].text;
    if (text.len > 0 and !target.text_index) return error.SqlStatementSnapshotRequired;
    const Pattern = @import("antfly_local_sources").search_pattern_filter.PreparedPatternFilter;
    var predicate = if (filter_json.len != 0) Pattern.init(scratch, filter_json) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidQueryRequest,
    } else null;
    defer if (predicate) |*filter| filter.deinit();
    var policy: JoinContext.ReadPolicy = .{};
    if (ctx.query_execution) |execution| {
        if (execution.right_policy) |authorize| {
            policy = try authorize(execution.ptr, join.right_table, target.table_id, version);
        }
    }
    var candidates = try EqualityJoinIndex.init(scratch, left, join.left_field, deadline, ctx.cancellation);
    defer candidates.deinit(scratch);
    // Several left rows can refer to one document. Use the same exact
    // half-open key range as a SQL point read, on the captured snapshot.
    const point = statementLookupKey(join, &candidates);
    const cursor = try snapshot.open(scratch, .{
        .table = join.right_table,
        .table_id = target.table_id,
        .from = point orelse "",
        .to = if (point) |key| try std.mem.concat(arena, u8, &.{ key, &.{0} }) else "",
        .opts = .{
            .inclusive_from = point != null,
            .exclusive_to = point != null,
            .execution_deadline_ns = deadline,
            .cancellation = ctx.cancellation,
            .row_policy_principal_proof = policy.proof,
            .row_policy_database = policy.database,
            .include_documents = true,
            .filter_query_json = filter_json,
            .relational_query = .{
                .fields = &.{"_doc"},
                .schema_version = version,
                .text_filter = if (text.len != 0) .{ .query = text, .format = .statement_pattern } else null,
            },
        },
    });
    defer cursor.deinit();
    var hits = std.json.Array.init(arena);
    var poller: JoinDeadlinePoller = .{ .deadline_ns = deadline, .cancellation = ctx.cancellation };
    var pages: usize = 0;
    while (hits.items.len < limit) {
        try ctx.ensureExecutionDeadline();
        if (pages == 4096) return error.ResourceBudgetExceeded;
        pages += 1;
        var page = try cursor.next(scratch, unmatched_right_join_group_chunk_limit);
        defer page.deinit();
        for (page.rows) |row| {
            try poller.poll();
            if (row.schema_version != version or row.stale_frozen_birth) return error.SqlStatementSnapshotRequired;
            if (!std.mem.startsWith(u8, row.id, prefix)) continue;
            const root = try (try row.cell("_doc")).demand();
            if (root.sql_null or root.value != .object) return error.InvalidSqlBackendResponse;
            if (predicate) |*filter| {
                if (!try filter.compiled.matchesPreservedNumbers(scratch, row.id, root.value)) continue;
            }
            if (join.join_type != .right) {
                var key: std.json.Value = if (std.mem.eql(u8, join.right_field, "_id"))
                    .{ .string = row.id }
                else
                    extractJsonPathValue(root.value, join.right_field) orelse continue;
                var temporary = std.heap.ArenaAllocator.init(scratch);
                defer temporary.deinit();
                if (key == .array or key == .object) key = try cloneJsonValue(temporary.allocator(), key);
                try normalizeJoinedNumbers(&key, 0);
                if (join.operator == .eq and EqualityJoinIndex.supports(key)) {
                    if (candidates.lookupIndex(key) == null) continue;
                } else {
                    // Nonmatching candidates cannot consume the right limit.
                    for (left) |hit| {
                        try poller.poll();
                        const value = extractJoinValueFromHit(hit, join.left_field) orelse continue;
                        if (jsonValuesCompare(value, key, join.operator)) break;
                    } else continue;
                }
            }
            if (hits.items.len == 65_536) return error.ResourceBudgetExceeded;
            var obj = std.json.ObjectMap.empty;
            try obj.put(arena, "_id", .{ .string = try arena.dupe(u8, row.id) });
            try obj.put(arena, "_score", .{ .float = 0 });
            var source = try cloneJsonValue(arena, root.value);
            try normalizeJoinedNumbers(&source, 0);
            try obj.put(arena, "_source", source);
            try hits.append(.{ .object = obj });
            if (hits.items.len == limit) break;
        }
        if (page.after == null) break;
    }
    try ctx.ensureExecutionDeadline();
    if (join.nested_join) |nested| {
        if (hits.items.len != 0 or nested.join_type == .right) {
            const next = try readJoinedSnapshot(ctx, scratch, arena, view, nested.*, hits.items, prepared[1..]);
            // Nested edges use the ordinary join algebra too. Enriching rows
            // in place would silently turn a filtered inner edge into a left
            // join and drop unmatched rows of a right edge. The entire shell
            // belongs to the same bounded statement arena.
            const merged = try mergeJoinedRightHitsAllocWithContext(ctx, arena, hits.items, nested.*, next.hits, join.right_fields, false);
            return .{ .hits = merged.hits, .strategy_used = .broadcast, .distributed_execution = true, .groups_queried = cursor.groups_queried };
        }
    }
    return .{ .hits = hits.items, .strategy_used = if (point != null) .index_lookup else .broadcast, .distributed_execution = true, .groups_queried = cursor.groups_queried };
}

fn statementLookupKey(join: SupportedJoinRequest, candidates: *const EqualityJoinIndex) ?[]const u8 {
    if (join.operator != .eq or !join_model.joinSupportsIndexLookup(join) or
        !std.mem.eql(u8, join.strategy_hint orelse "", "index_lookup") or candidates.strings.count() != 1) return null;
    var keys = candidates.strings.keyIterator();
    const key = keys.next().?.*;
    return if (key.len == 0) null else key;
}

fn statementPartitionRows(
    ctx: JoinContext,
    a: std.mem.Allocator,
    rows: []const std.json.Value,
    field: []const u8,
    index: usize,
    count: usize,
) ![]const std.json.Value {
    var part = std.json.Array.init(a);
    for (rows, 0..) |hit, i| {
        if (i % 64 == 0) try ctx.ensureExecutionDeadline();
        // Keep unmatched outer rows once, including those without a key.
        const bucket = if (extractJoinValueFromHit(hit, field)) |key|
            if (key == .float and key.float == 0) partitionForJoinValue(.{ .float = 0 }, count) else partitionForJoinValue(key, count)
        else
            0;
        if (bucket == index) try part.append(hit);
    }
    return part.items;
}

fn encodeStatementPartition(
    a: std.mem.Allocator,
    join: SupportedJoinRequest,
    left: []const std.json.Value,
    right: []const std.json.Value,
    fields: []const std.json.Value,
    appended: bool,
    index: usize,
    count: usize,
    timeout: ?u64,
) ![]u8 {
    if (left.len > StatementPartition.max_rows or right.len > StatementPartition.max_rows) return error.ResourceBudgetExceeded;
    const bytes = try std.json.Stringify.valueAlloc(a, .{
        .statement = StatementPartition{ .table = join.right_table, .right = right, .left_fields = fields },
        .join = .{
            .right_label = join.right_label,
            .join_type = @tagName(join.join_type),
            .on = .{ .left_field = join.left_field, .right_field = join.right_field, .operator = "eq" },
            .right_fields = join.right_fields,
        },
        .left_hits = left,
        .appended_left_field = appended,
        .partition_index = index,
        .partition_count = count,
        .remaining_timeout_ms = timeout,
    }, .{});
    errdefer a.free(bytes);
    if (bytes.len > StatementPartition.max_bytes) return error.ResourceBudgetExceeded;
    return bytes;
}

// The pinned reader has already enforced the predicates and row policy.
// Use the actual inputs to the merge, including a filtered or empty RHS.
fn planStatementJoin(join: SupportedJoinRequest, left_rows: usize, right_rows: usize, point: bool) PlannedJoinExecution {
    const left: JoinTableStats = .{ .row_count = left_rows, .row_count_known = true };
    const right: JoinTableStats = .{ .row_count = right_rows, .row_count_known = true };
    var plan: PlannedJoinExecution = .{ .used_stats = true };
    if (join_model.resolveJoinStrategyHint(RightJoinQueryResult.StrategyUsed, join, point)) |hint| {
        plan.strategy = hint.strategy;
        if (hint.shuffle_requested and join.operator == .eq) {
            plan.strategy = .shuffle;
            plan.shuffle_candidate = true;
        } else {
            plan.forced_broadcast_fallback = hint.forced_broadcast_fallback;
        }
    } else if (join.operator == .eq) {
        chooseJoinExecutionStrategyWithStats(&plan, join, false, left_rows, 0, left, right);
    }
    estimateJoinPlanCosts(&plan, plan.strategy, left_rows, right_rows, right.estimatedSizeBytes());
    return plan;
}

/// Workers receive the statement's materialized inputs only. Durable shuffle
/// caches and independently acquired unmatched-row queries cannot serve a
/// pinned statement. The coordinator validates the lease before delivery.
fn applyStatementShuffle(
    ctx: JoinContext,
    job_store: *JoinJobStore,
    alloc: std.mem.Allocator,
    scratch: std.mem.Allocator,
    source: table_reads.TableReadSource,
    response: *std.json.Value,
    join: SupportedJoinRequest,
    left: []const std.json.Value,
    right: []const std.json.Value,
    fields: []const std.json.Value,
    appended: bool,
    estimated: PlannedJoinExecution,
) !void {
    if (ctx.routing_session == null) return error.SqlStatementSnapshotRequired;
    var groups = (try DistributedRightJoinGroups.init(ctx, scratch, join.right_table, 1)) orelse return error.TopologyChanged;
    defer groups.deinit();
    const count = @min(groups.group_ids.len, StatementPartition.max_partitions);
    var result = JoinPartitionExecutionResult{ .hits = &.{}, .total_partitions = count, .coordinator_finalized = true };
    var merged = std.json.Array.init(scratch);
    defer {
        for (merged.items) |*hit| deinitJsonValue(scratch, hit);
        merged.deinit();
    }
    const attempts = try scratch.alloc(JoinPartitionExecutionResult.WorkerAttempt, count);
    defer scratch.free(attempts);
    for (groups.group_ids[0..count], 0..) |group, index| {
        try ctx.ensureExecutionDeadline();
        var arena = std.heap.ArenaAllocator.init(scratch);
        defer arena.deinit();
        const a = arena.allocator();
        const lhs = try statementPartitionRows(ctx, a, left, join.left_field, index, count);
        const rhs = try statementPartitionRows(ctx, a, right, join.right_field, index, count);
        if (lhs.len == 0 and (join.join_type != .right or rhs.len == 0)) continue;
        const body = try encodeStatementPartition(a, join, lhs, rhs, fields, appended, index, count, try ctx.remainingExecutionBudgetMs());
        try ctx.ensureExecutionDeadline();
        var part = (try dispatchJoinPartitionBody(ctx, job_store, a, source, group, join, body)) orelse return error.DistributedQueryUnavailable;
        defer part.deinit(a);
        try ctx.ensureExecutionDeadline();
        if (part.job_id != null or part.execution_mode != .transient or part.imported_cached_result or
            part.stats.left_rows_scanned != @as(i64, @intCast(lhs.len)) or
            part.stats.right_rows_scanned != @as(i64, @intCast(rhs.len)) or
            part.hits.len > lhs.len + rhs.len) return error.InvalidRemoteResponse;
        attempts[result.groups_queried] = .{ .partition_index = index, .worker_group_id = group, .succeeded = true };
        result.groups_queried += 1;
        result.stats.left_rows_scanned += part.stats.left_rows_scanned;
        result.stats.right_rows_scanned += part.stats.right_rows_scanned;
        result.stats.rows_matched += part.stats.rows_matched;
        result.stats.rows_unmatched_left += part.stats.rows_unmatched_left;
        result.stats.rows_unmatched_right += part.stats.rows_unmatched_right;
        try appendClonedJsonHitsToArray(scratch, &merged, part.hits);
    }
    result.worker_attempts = attempts[0..result.groups_queried];
    result.completed_partitions = count;
    result.hits = merged.items;
    try ctx.ensureExecutionDeadline();
    try join_model.applyJoinShellToResponse(alloc, response, result);
    var plan = estimated;
    plan.shuffle_partitions = count;
    estimateJoinPlanCosts(&plan, .shuffle, left.len, right.len, 0);
    try maybeAttachJoinProfile(alloc, response, result.stats, plan, .shuffle, true, result.groups_queried);
    try maybeAttachJoinWorkerExecution(alloc, response, result);
}

test "distributed join pinned shuffle splits text membership from a mandatory stored grant" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const value = try std.json.parseFromSliceLeaky(std.json.Value, a,
        \\{"conjuncts":[{"query":"tier:gold"},{"term":{"path":"tenant","term":"owned"}}]}
    , .{});
    const filter = try StatementFilter.prepare(a, .{ .filter_query = value });
    errdefer std.debug.print("filter stored={s} text={s}\n", .{ filter.stored, filter.text });
    try std.testing.expect(std.mem.indexOf(u8, filter.stored, "owned") != null);
    try std.testing.expect(std.mem.indexOf(u8, filter.text, "gold") != null);
    try std.testing.expect(std.mem.indexOf(u8, filter.text, "owned") == null);
    const mixed = try std.json.parseFromSliceLeaky(std.json.Value, a,
        \\{"disjuncts":[{"match":{"path":"tier","text":"gold"}},{"term":{"path":"tier","term":"silver"}}]}
    , .{});
    const either = try StatementFilter.prepare(a, .{ .filter_query = mixed });
    try std.testing.expect(either.stored.len == 0);
    try std.testing.expect(std.mem.indexOf(u8, either.text, "silver") != null);

    const excluded = try std.json.parseFromSliceLeaky(std.json.Value, a,
        \\{"bool":{"must":[{"term":{"path":"tenant","term":"owned"}}],"must_not":[{"match":{"path":"tier","text":"silver"}}]}}
    , .{});
    const negative = try StatementFilter.prepare(a, .{ .filter_query = excluded });
    try std.testing.expect(negative.stored.len == 0);
    try std.testing.expect(std.mem.indexOf(u8, negative.text, "must_not") != null);
    try std.testing.expect(std.mem.indexOf(u8, negative.text, "owned") != null);
}

test "distributed join pinned shuffle uses captured cardinalities without reopening a table" {
    var join: SupportedJoinRequest = .{ .right_table = @constCast("customers"), .left_field = @constCast("customer_id"), .right_field = @constCast("_id") };
    const large = join_model.join_broadcast_threshold_bytes / join_model.join_estimated_row_bytes + 1;
    const small = planStatementJoin(join, 3, 2, false);
    try std.testing.expect(small.used_stats and small.estimated_cost > 0);
    try std.testing.expectEqual(.broadcast, small.strategy);
    try std.testing.expectEqual(.broadcast, planStatementJoin(join, large, 0, false).strategy);
    try std.testing.expectEqual(.shuffle, planStatementJoin(join, large, large, false).strategy);
    join.strategy_hint = @constCast("broadcast");
    try std.testing.expectEqual(.broadcast, planStatementJoin(join, large, large, false).strategy);
    join.strategy_hint = @constCast("shuffle");
    try std.testing.expectEqual(.shuffle, planStatementJoin(join, 3, 0, false).strategy);
    join.strategy_hint = @constCast("index_lookup");
    var keys = EqualityJoinIndex{};
    defer keys.deinit(std.testing.allocator);
    try keys.strings.put(std.testing.allocator, "customer", 0);
    try std.testing.expectEqualStrings("customer", statementLookupKey(join, &keys).?);
    try std.testing.expectEqual(.index_lookup, planStatementJoin(join, 3, 1, true).strategy);
    join.join_type = .right;
    try std.testing.expect(statementLookupKey(join, &keys) == null);
    join.join_type = .inner;
    try keys.strings.put(std.testing.allocator, "customer2", 1);
    try std.testing.expect(statementLookupKey(join, &keys) == null);
    const fallback = planStatementJoin(join, 3, 2, false);
    try std.testing.expect(fallback.forced_broadcast_fallback);
    try std.testing.expectEqual(.broadcast, fallback.strategy);
}

test "distributed join pinned shuffle carries empty right input without a legacy lookup target" {
    const a = std.testing.allocator;
    const join = SupportedJoinRequest{ .right_table = @constCast("customers"), .left_field = @constCast("id"), .right_field = @constCast("_id"), .join_type = .left };
    var hit = try testJoinHitAlloc(a, "a", 1, "b");
    defer deinitJsonValue(a, &hit);
    const body = try encodeStatementPartition(a, join, &.{hit}, &.{}, &.{}, false, 0, 1, 500);
    defer a.free(body);
    var parsed = try parseJoinPartitionRequest(a, body);
    defer parsed.deinit(a);
    try std.testing.expect(parsed.parsed.value.join.right_table == null);
    try std.testing.expectEqualStrings("customers", parsed.join.right_table);
    try std.testing.expectEqual(@as(usize, 0), parsed.statement.?.right.len);
    try std.testing.expect(parsed.job_id == null and parsed.right_group_ids.len == 0);
}

/// Authorize the same projection and filters the remote row worker will
/// run. Keep the parser owner alive until the last dispatch and include
/// its audience in the join clause before looking up any cached result.
fn prepareWorkerRead(ctx: JoinContext, alloc: std.mem.Allocator, join: *SupportedJoinRequest) !?query_api.OwnedQueryRequest {
    const execution = ctx.query_execution orelse return null;
    if (!execution.authorize_workers) return null;
    if (join.worker_read != null or join.nested_join != null) return error.InvalidQueryRequest;
    var query = try buildRightJoinPartitionRowsQueryValue(alloc, join.*);
    defer deinitJsonValue(alloc, &query);
    var owned = try ctx.buildOwnedSearchRequest(alloc, join.right_table, query);
    errdefer owned.deinit(alloc);
    if (owned.req.recorded_context_audience) |audience| {
        const read = WorkerRead{ .table = join.right_table, .audience = audience, .fences = owned.req.index_alias_fences };
        try read.validate(join.right_table);
        join.worker_read = read;
    }
    return owned;
}

pub fn executeSupportedDistributedJoinFinalized(
    unbound_ctx: JoinContext,
    job_store: *JoinJobStore,
    alloc: std.mem.Allocator,
    unbound_source: table_reads.TableReadSource,
    join: SupportedJoinRequest,
    left_hits: []const std.json.Value,
    left_fields: []const std.json.Value,
    appended_left_field: bool,
    plan: PlannedJoinExecution,
) !?JoinPartitionExecutionResult {
    var binding = try JoinReadBinding.init(unbound_ctx, alloc, unbound_source);
    defer binding.deinit();
    const ctx = binding.ctx;
    const source = binding.source;
    var authorized = join;
    var admission = try prepareWorkerRead(ctx, alloc, &authorized);
    defer if (admission) |*request| request.deinit(alloc);
    const engine: StatefulDistributedShuffleEngine = .{
        .ctx = ctx,
        .job_store = job_store,
        .alloc = alloc,
        .source = source,
        .join = authorized,
        .left_hits = left_hits,
        .appended_left_field = appended_left_field,
        .plan = plan,
    };
    return try engine.executeFinalizedAlloc(left_fields);
}

fn applyDistributedFinalizerResultMetadata(
    alloc: std.mem.Allocator,
    result: *JoinPartitionExecutionResult,
    job_id: ?u64,
    finalizer_group_id: ?u64,
    retry_delta: usize,
    execution_mode: JoinShuffleExecutionMode,
    finalizer_attempts: []JoinPartitionExecutionResult.FinalizerAttempt,
    coordinator_finalized: bool,
) !void {
    errdefer if (finalizer_attempts.len > 0) alloc.free(finalizer_attempts);

    if (result.job_id == null) result.job_id = job_id;
    if (result.finalizer_group_id == null) result.finalizer_group_id = finalizer_group_id;
    result.finalizer_retries += retry_delta;
    result.execution_mode = execution_mode;
    result.coordinator_finalized = coordinator_finalized;
    if (result.finalizer_attempts.len > 0) alloc.free(result.finalizer_attempts);
    result.finalizer_attempts = finalizer_attempts;
}

const StatefulShuffleFinalizerState = struct {
    stable_job_id: u64,
    durable: bool,
    durable_job_id: ?u64,
    previous_owner_group_id: ?u64,
    execution_mode: JoinShuffleExecutionMode,
    finalizer_attempts: std.ArrayListUnmanaged(JoinPartitionExecutionResult.FinalizerAttempt) = .empty,

    fn init(
        ctx: JoinContext,
        job_store: *JoinJobStore,
        stable_job_id: u64,
        plan: PlannedJoinExecution,
        left_hit_count: usize,
        worker_group_count: usize,
    ) StatefulShuffleFinalizerState {
        const durable = job_store.shouldUseDurableDistributedJoin(plan, left_hit_count, worker_group_count);
        const previous_owner_group_id = if (durable) blk: {
            const lease = ctx.getJoinShuffleLease(stable_job_id) catch null;
            break :blk if (lease) |value| value.owner_group_id else null;
        } else null;
        return .{
            .stable_job_id = stable_job_id,
            .durable = durable,
            .durable_job_id = if (durable) stable_job_id else null,
            .previous_owner_group_id = previous_owner_group_id,
            .execution_mode = if (durable) .durable else .transient,
        };
    }

    pub fn deinit(self: *StatefulShuffleFinalizerState, alloc: std.mem.Allocator) void {
        self.finalizer_attempts.deinit(alloc);
        self.* = undefined;
    }

    fn maybeLoadImportedCachedResult(
        self: *const StatefulShuffleFinalizerState,
        ctx: ?JoinContext,
        job_store: *JoinJobStore,
        alloc: std.mem.Allocator,
        source: table_reads.TableReadSource,
        table_name: []const u8,
    ) !?JoinPartitionExecutionResult {
        if (!self.durable or self.previous_owner_group_id == null) return null;
        if (try job_store.loadJoinJobCachedResult(alloc, self.stable_job_id)) |cached| return cached;
        if (try tryImportRemoteJoinJobState(ctx, job_store, alloc, source, self.previous_owner_group_id.?, table_name, self.stable_job_id)) {
            if (try job_store.loadJoinJobCachedResult(alloc, self.stable_job_id)) |cached_value| {
                var cached = cached_value;
                cached.imported_owner_group_id = self.previous_owner_group_id.?;
                cached.imported_cached_result = true;
                return cached;
            }
        }
        return null;
    }

    fn startIndex(
        self: *const StatefulShuffleFinalizerState,
        job_store: *JoinJobStore,
        worker_group_ids: []const u64,
    ) usize {
        return if (self.durable)
            job_store.sharedJoinShuffleFinalizerStartIndex(self.stable_job_id, worker_group_ids)
        else
            preferredFinalizerStartIndex(self.stable_job_id, worker_group_ids);
    }

    fn handoffOwnerGroupId(self: *const StatefulShuffleFinalizerState, finalizer_group_id: u64) ?u64 {
        return if (self.previous_owner_group_id) |owner|
            if (owner != finalizer_group_id) owner else null
        else
            null;
    }

    fn noteFailedOwner(self: *StatefulShuffleFinalizerState, finalizer_group_id: u64) void {
        if (self.durable and finalizer_group_id != 0)
            self.previous_owner_group_id = finalizer_group_id;
    }

    fn recordAttempt(
        self: *StatefulShuffleFinalizerState,
        alloc: std.mem.Allocator,
        worker_group_id: u64,
        succeeded: bool,
    ) !void {
        try self.finalizer_attempts.append(alloc, .{
            .worker_group_id = worker_group_id,
            .succeeded = succeeded,
        });
    }

    fn finalizeResult(
        self: *StatefulShuffleFinalizerState,
        alloc: std.mem.Allocator,
        job_store: *JoinJobStore,
        result: *JoinPartitionExecutionResult,
        finalizer_group_id: ?u64,
        retry_delta: usize,
        coordinator_finalized: bool,
    ) !void {
        try applyDistributedFinalizerResultMetadata(
            alloc,
            result,
            self.durable_job_id,
            finalizer_group_id,
            retry_delta,
            self.execution_mode,
            try self.finalizer_attempts.toOwnedSlice(alloc),
            coordinator_finalized,
        );
        self.finalizer_attempts = .empty;
        if (self.durable) {
            job_store.syncSharedJoinShuffleLease(self.stable_job_id, result.finalizer_group_id, .succeeded);
        }
    }
};

const StatefulShufflePartitionState = struct {
    joined_hits: std.json.Array,
    seen_groups: std.AutoHashMapUnmanaged(u64, void) = .{},
    worker_attempts: std.ArrayListUnmanaged(JoinPartitionExecutionResult.WorkerAttempt) = .empty,
    matched_right_ids: std.StringHashMapUnmanaged(void) = .{},
    stats: JoinedQueryStats = .{},
    worker_retries: usize = 0,
    completed_partitions: usize = 0,
    next_partition_index: usize = 0,
    imported_owner_group_id: ?u64 = null,
    imported_partial_state: bool = false,
    imported_cached_result: bool = false,

    fn init(alloc: std.mem.Allocator) StatefulShufflePartitionState {
        return .{
            .joined_hits = std.json.Array.init(alloc),
        };
    }

    pub fn deinit(self: *StatefulShufflePartitionState, alloc: std.mem.Allocator) void {
        for (self.joined_hits.items) |*item| deinitJsonValue(alloc, item);
        self.joined_hits.deinit();
        self.seen_groups.deinit(alloc);
        self.worker_attempts.deinit(alloc);
        self.matched_right_ids.deinit(alloc);
        self.* = undefined;
    }

    fn restoreAlloc(
        self: *StatefulShufflePartitionState,
        alloc: std.mem.Allocator,
        resume_value: JoinShuffleResumeState,
    ) !void {
        for (resume_value.result.hits) |item| {
            try self.joined_hits.append(try cloneJsonValue(alloc, item));
        }
        self.stats = resume_value.result.stats;
        self.worker_retries = resume_value.result.worker_retries;
        self.completed_partitions = resume_value.result.completed_partitions;
        self.next_partition_index = resume_value.next_partition_index;
        self.imported_owner_group_id = resume_value.result.imported_owner_group_id;
        self.imported_partial_state = resume_value.result.imported_partial_state;
        self.imported_cached_result = resume_value.result.imported_cached_result;
        for (resume_value.result.worker_attempts) |attempt| {
            try self.worker_attempts.append(alloc, attempt);
            try self.seen_groups.put(alloc, attempt.worker_group_id, {});
        }
        for (resume_value.result.matched_right_ids) |matched_id| {
            try self.matched_right_ids.put(alloc, matched_id, {});
        }
    }

    fn groupsQueried(self: *const StatefulShufflePartitionState) usize {
        return self.seen_groups.count();
    }

    fn markPartitionCompleted(self: *StatefulShufflePartitionState, partition_index: usize) void {
        self.completed_partitions = partition_index + 1;
    }

    fn applyWorkerResultAlloc(
        self: *StatefulShufflePartitionState,
        alloc: std.mem.Allocator,
        worker_result: *const JoinPartitionExecutionResult,
    ) !void {
        self.stats.left_rows_scanned += worker_result.stats.left_rows_scanned;
        self.stats.right_rows_scanned += worker_result.stats.right_rows_scanned;
        self.stats.rows_matched += worker_result.stats.rows_matched;
        self.stats.rows_unmatched_left += worker_result.stats.rows_unmatched_left;
        self.stats.rows_unmatched_right += worker_result.stats.rows_unmatched_right;
        for (worker_result.matched_right_ids) |matched_id| {
            try self.matched_right_ids.put(alloc, matched_id, {});
        }
        try appendClonedJsonHitsToArray(alloc, &self.joined_hits, worker_result.hits);
    }

    fn recordProgress(
        self: *const StatefulShufflePartitionState,
        job_store: *JoinJobStore,
        alloc: std.mem.Allocator,
        maybe_job_id: ?u64,
        partition_count: usize,
    ) !void {
        const job_id = maybe_job_id orelse return;
        var partial_result = try job_store.snapshotJoinJobProgressResult(
            alloc,
            self.joined_hits.items,
            self.stats,
            self.groupsQueried(),
            &self.matched_right_ids,
            job_id,
            partition_count,
            self.completed_partitions,
            self.worker_retries,
            self.worker_attempts.items,
        );
        defer partial_result.deinit(alloc);
        try job_store.recordJoinJobProgress(job_id, self.completed_partitions, partial_result);
    }

    fn buildResultAlloc(
        self: *const StatefulShufflePartitionState,
        alloc: std.mem.Allocator,
        job_store: *JoinJobStore,
        job_id: ?u64,
        partition_count: usize,
    ) !JoinPartitionExecutionResult {
        var result = try buildJoinPartitionExecutionResultAlloc(
            alloc,
            self.joined_hits.items,
            self.stats,
            self.groupsQueried(),
            &self.matched_right_ids,
            job_id,
            if (job_id != null) .finalizing else null,
            partition_count,
            self.completed_partitions,
            if (job_id != null) job_store.joinJobExpiryForPhase(.finalizing, job_store.nowMillis()) else 0,
            self.worker_retries,
            self.worker_attempts.items,
        );
        result.imported_owner_group_id = self.imported_owner_group_id;
        result.imported_partial_state = self.imported_partial_state;
        result.imported_cached_result = self.imported_cached_result;
        return result;
    }
};

const DistributedJoinPartitionDispatch = struct {
    result: ?JoinPartitionExecutionResult = null,
    retry_delta: usize = 0,
};

// Both inputs can return an owner-side policy rejection. Preserve the table
// query contract before classifying transport failures or retrying admission.
pub fn normalizeJoinPolicyError(err: anyerror) ?public_table_http.TableApi.ExecuteQueryError {
    return switch (err) {
        error.Forbidden, error.RowPolicyDenied, error.RowPolicyAuthenticationRequired => error.RowPolicyAuthenticationRequired,
        error.RowPolicyCatalogChanged, error.RowPolicyReadersActive => error.RowPolicyCatalogChanged,
        error.RowPolicyUnsupported, error.RowPolicyMutationUnsupported, error.RowPolicyTopologyUnsupported => error.RowPolicyUnsupported,
        error.RowPolicyAuthorityUnavailable => error.RowPolicyAuthorityUnavailable,
        else => null,
    };
}

fn normalizeDistributedJoinBindingError(err: anyerror) (public_table_http.TableApi.ExecuteQueryError || error{ OutOfMemory, DocIdentityNamespaceMismatch, Timeout, Cancelled }) {
    if (normalizeJoinPolicyError(err)) |policy| return policy;
    return switch (err) {
        error.OutOfMemory => error.OutOfMemory,
        error.Timeout, error.CatalogRoutingSnapshotTimeout, error.DeadlineExceeded => error.Timeout,
        error.Canceled, error.Cancelled => error.Cancelled,
        error.TopologyChanged, error.CatalogProjectionRefreshRequired => error.TopologyChanged,
        else => error.DistributedQueryUnavailable,
    };
}

const JoinReadBinding = struct {
    view: ?*table_reads.JoinReadView = null,
    cancellation_scope: ?*CancellationScope = null,
    ctx: JoinContext,
    source: table_reads.TableReadSource,

    const CancellationScope = struct {
        alloc: std.mem.Allocator,
        request: CancellationToken,
        admission: CancellationToken,
        fn check(ptr: *const anyopaque) !void {
            const self: *const @This() = @ptrCast(@alignCast(ptr));
            try self.request.check();
            try self.admission.check();
        }
    };

    fn init(ctx: JoinContext, alloc: std.mem.Allocator, source: table_reads.TableReadSource) !JoinReadBinding {
        var result = JoinReadBinding{ .ctx = ctx, .source = source };
        errdefer result.deinit();
        if (source.route_fence) |fence| if (fence.admission_cancellation.ptr != null) {
            if (ctx.cancellation) |request| {
                const scope = try alloc.create(CancellationScope);
                scope.* = .{ .alloc = alloc, .request = request, .admission = fence.admission_cancellation };
                result.cancellation_scope = scope;
                result.ctx.cancellation = .{ .ptr = scope, .check_fn = CancellationScope.check };
            } else result.ctx.cancellation = fence.admission_cancellation;
        };
        if (source.route_fence) |fence| if (fence.admission_deadline_ns != null) {
            const admitted = ctx.withDeadlineFrom(.{ .deadline_ns = fence.admission_deadline_ns, .io = fence.admission_deadline_io }).execution_deadline_ns.?;
            result.ctx.execution_deadline_ns = if (ctx.execution_deadline_ns) |current| @min(current, admitted) else admitted;
        };
        try result.ctx.ensureExecutionDeadline();
        if (ctx.routing_session != null) return result;
        if (try source.acquireJoinView(alloc, .{ .clock = .{ .deadline_ns = result.ctx.nativeExecutionDeadline() }, .cancellation = result.ctx.cancellation })) |view| {
            errdefer view.deinit();
            const routing_session: *table_catalog.RoutingSession = @ptrCast(@alignCast(view.routing_session orelse return error.TopologyChanged));
            // A finalizer may fan out further, but cannot upgrade the topology
            // admitted by its coordinator to a newer split/rename generation.
            if (source.route_fence) |expected| {
                const catalog = routing_session.catalog();
                const actual = (try catalog.vtable.route_fence.?(catalog.ptr, expected.route.group_id)) orelse return error.TopologyChanged;
                if (actual.metadata_group_id != expected.metadata_group_id or
                    !std.meta.eql(actual.metadata_incarnation, expected.metadata_incarnation) or
                    actual.table_id != expected.table_id or actual.topology_epoch != expected.topology_epoch or
                    !std.meta.eql(actual.route, expected.route)) return error.TopologyChanged;
            }
            result.view = view;
            result.ctx.routing_session = routing_session;
            result.source = view.source;
        }
        return result;
    }
    pub fn deinit(self: *JoinReadBinding) void {
        if (self.view) |view| view.deinit();
        if (self.cancellation_scope) |scope| scope.alloc.destroy(scope);
    }
};

const DistributedRightJoinGroups = struct {
    planning: ?*join_planning.Generation = null,
    table: join_planning.Table,
    alloc: ?std.mem.Allocator = null,
    routing: ?*table_catalog.RoutingSession = null,
    group_ids: []const u64,

    fn init(ctx: JoinContext, alloc: std.mem.Allocator, table_name: []const u8, min_group_count: usize) !?DistributedRightJoinGroups {
        if (ctx.routing_session) |session| {
            try ctx.ensureExecutionDeadline();
            const index = session.table_indexes.get(table_name) orelse return error.TableNotFound;
            const record = session.snapshot.value.tables[index];
            const refs = (session.table_range_refs.get(record.table_id) orelse return null).ranges;
            if (refs.len < min_group_count) return null;
            const ids = try alloc.alloc(u64, refs.len);
            for (refs, ids) |range, *id| id.* = range.group_id;
            return .{ .table = .{ .table_id = record.table_id, .name = record.name }, .group_ids = ids, .alloc = alloc, .routing = session };
        }
        // Backends without an authoritative routing capability use their
        // ordinary table query path. Advisory observations cannot select shards.
        if (ctx.require_authoritative_routing) return null;
        const planning = (try ctx.acquirePlanning(alloc)) orelse return null;
        errdefer planning.release();
        const table = planning.findTable(table_name) orelse {
            planning.release();
            return null;
        };
        if (table.group_ids.len < min_group_count) {
            planning.release();
            return null;
        }
        try table.validateIdentity();
        return .{ .planning = planning, .table = table, .group_ids = table.group_ids };
    }

    pub fn deinit(self: *DistributedRightJoinGroups) void {
        if (self.planning) |planning| planning.release();
        if (self.alloc) |alloc| alloc.free(self.group_ids);
        self.* = undefined;
    }

    fn groupForKey(self: @This(), key: []const u8) ?u64 {
        const session = self.routing orelse return self.table.groupForKey(key);
        const refs = (session.table_range_refs.get(self.table.table_id) orelse return null).ranges;
        var low: usize = 0;
        var high = refs.len;
        while (low < high) {
            const mid = low + (high - low) / 2;
            if (std.mem.order(u8, refs[mid].start_key, key) != .gt) low = mid + 1 else high = mid;
        }
        if (low == 0) return null;
        const range = refs[low - 1];
        if (range.end_key) |end| if (std.mem.order(u8, key, end) != .lt) return null;
        return range.group_id;
    }
};

fn joinRuntimeDocIdentityMatchesRange(
    stats: metadata_table_manager.RuntimeDocIdentityStatusReport,
    range: metadata_table_manager.RangeRecord,
) bool {
    if (!joinRuntimeDocIdentityHasNamespace(stats)) return true;
    return stats.namespace_table_id == range.table_id and
        stats.namespace_shard_id == metadata_table_manager.rangeDocIdentityShardId(range) and
        stats.namespace_range_id == metadata_table_manager.rangeDocIdentityRangeId(range);
}

fn joinRuntimeDocIdentityHasNamespace(stats: metadata_table_manager.RuntimeDocIdentityStatusReport) bool {
    return stats.namespace_table_id != 0 or
        stats.namespace_shard_id != 0 or
        stats.namespace_range_id != 0;
}

fn joinRuntimeDocIdentityHasOrdinalRows(stats: metadata_table_manager.RuntimeDocIdentityStatusReport) bool {
    return stats.next_ordinal != 1 or
        stats.allocated_ordinals != 0 or
        stats.state_rows != 0 or
        stats.live_ordinals != 0 or
        stats.tombstone_ordinals != 0;
}

const StatefulShufflePreparedJob = union(enum) {
    cached_result: JoinPartitionExecutionResult,
    resume_state: JoinShuffleResumeState,
    fresh: void,

    pub fn deinit(self: *StatefulShufflePreparedJob, alloc: std.mem.Allocator) void {
        switch (self.*) {
            .cached_result => |*result| result.deinit(alloc),
            .resume_state => |*resume_state| resume_state.deinit(alloc),
            .fresh => {},
        }
        self.* = undefined;
    }
};

const StatefulShuffleJobLifecycle = struct {
    ctx: ?JoinContext = null,
    job_store: *JoinJobStore,
    alloc: std.mem.Allocator,
    source: table_reads.TableReadSource,
    table_name: []const u8,
    finalizer_group_id: u64,
    job_id: ?u64,

    fn prepareAlloc(
        self: StatefulShuffleJobLifecycle,
        join: SupportedJoinRequest,
        shuffle_partitions: usize,
        handoff_owner_group_id: ?u64,
    ) !StatefulShufflePreparedJob {
        const job_id = self.job_id orelse return .fresh;
        if (try self.job_store.loadJoinJobCachedResult(self.alloc, job_id)) |result| {
            return .{ .cached_result = result };
        }

        if (try self.job_store.loadJoinJobResumeState(self.alloc, job_id)) |resume_state| {
            return .{ .resume_state = resume_state };
        }

        if (handoff_owner_group_id) |handoff_group_id| {
            if (handoff_group_id != 0 and handoff_group_id != self.finalizer_group_id) {
                if (try tryImportRemoteJoinJobState(self.ctx, self.job_store, self.alloc, self.source, handoff_group_id, join.right_table, job_id)) {
                    if (try self.job_store.loadJoinJobCachedResult(self.alloc, job_id)) |result_value| {
                        var result = result_value;
                        result.imported_owner_group_id = handoff_group_id;
                        result.imported_cached_result = true;
                        return .{ .cached_result = result };
                    }
                    if (try self.job_store.loadJoinJobResumeState(self.alloc, job_id)) |resume_state_value| {
                        var resume_state = resume_state_value;
                        resume_state.result.imported_owner_group_id = handoff_group_id;
                        resume_state.result.imported_partial_state = true;
                        return .{ .resume_state = resume_state };
                    }
                }
            }
        }

        try self.job_store.recordJoinJobStart(
            job_id,
            if (self.finalizer_group_id != 0) self.finalizer_group_id else null,
            shuffle_partitions,
        );
        return .fresh;
    }

    fn recordFailure(self: StatefulShuffleJobLifecycle, err: anyerror) !void {
        const job_id = self.job_id orelse return;
        try self.job_store.recordJoinJobFailed(job_id, err);
    }

    fn finalizeSucceeded(
        self: StatefulShuffleJobLifecycle,
        result: *JoinPartitionExecutionResult,
        shuffle_partitions: usize,
    ) !void {
        result.execution_mode = if (self.job_id != null) .durable else .transient;
        result.job_id = self.job_id;
        result.job_phase = if (self.job_id != null) .finalizing else null;
        result.total_partitions = shuffle_partitions;
        result.expires_at_millis = if (self.job_id != null)
            self.job_store.joinJobExpiryForPhase(.finalizing, self.job_store.nowMillis())
        else
            0;
        if (self.finalizer_group_id != 0) result.finalizer_group_id = self.finalizer_group_id;
        if (self.job_id) |job_id| {
            const encoded = try self.job_store.encodeJoinPartitionResponse(self.alloc, result.*);
            defer self.alloc.free(encoded);
            if (self.ctx) |ctx| try ctx.ensureExecutionDeadline();
            try self.job_store.recordJoinJobSucceeded(
                job_id,
                result.finalizer_group_id,
                result.finalizer_retries,
                result.coordinator_finalized,
                encoded,
            );
            self.job_store.syncSharedJoinShuffleLease(job_id, result.finalizer_group_id, .succeeded);
            result.job_phase = .succeeded;
            result.completed_partitions = result.total_partitions;
            result.expires_at_millis = self.job_store.joinJobExpiryForPhase(.succeeded, self.job_store.nowMillis());
            if (self.ctx) |ctx| {
                ctx.reachLifecycle(.{
                    .phase = .finalizer_result_persisted,
                    .job_id = job_id,
                    .owner_group_id = self.finalizer_group_id,
                }) catch return error.FinalizerAcknowledgementUnavailable;
            }
        }
    }
};

const PlannedRightJoinExecutionCoordinator = struct {
    ctx: JoinContext,
    job_store: *JoinJobStore,
    alloc: std.mem.Allocator,
    source: table_reads.TableReadSource,
    join: SupportedJoinRequest,
    left_hits: []const std.json.Value,
    plan: PlannedJoinExecution,
    foreign_sources: foreign_mod.PostgresSourceMap,
    allow_distributed: bool,

    fn execute(self: PlannedRightJoinExecutionCoordinator) !RightJoinQueryResult {
        if (!self.allow_distributed and join_model.joinSupportsIndexLookup(self.join)) {
            return try executeRightJoinLookupQuery(self.ctx, self.alloc, self.source, self.join, self.left_hits);
        }
        return switch (self.plan.strategy) {
            .index_lookup => try self.executeIndexLookup(),
            .shuffle => try self.executeShuffle(),
            .broadcast => try self.executeBroadcast(),
        };
    }

    fn executeIndexLookup(self: PlannedRightJoinExecutionCoordinator) !RightJoinQueryResult {
        if (self.allow_distributed) {
            if (try executeRightJoinDistributedLookupQuery(self.ctx, self.alloc, self.source, self.join, self.left_hits)) |distributed| {
                return distributed;
            }
        }
        return try executeRightJoinLookupQuery(self.ctx, self.alloc, self.source, self.join, self.left_hits);
    }

    fn executeShuffle(self: PlannedRightJoinExecutionCoordinator) !RightJoinQueryResult {
        if (self.allow_distributed) {
            if (try executeRightJoinDistributedShuffleQuery(self.ctx, self.alloc, self.source, self.join, self.left_hits, self.plan)) |distributed| {
                return distributed;
            }
        }
        return try executeRightJoinShuffleQuery(
            self.ctx,
            self.job_store,
            self.alloc,
            self.source,
            self.join,
            self.left_hits,
            self.plan,
            self.foreign_sources,
        );
    }

    fn executeBroadcast(self: PlannedRightJoinExecutionCoordinator) !RightJoinQueryResult {
        if (self.allow_distributed) {
            if (try executeRightJoinDistributedBroadcastQuery(self.ctx, self.alloc, self.source, self.join, self.left_hits)) |distributed| {
                return distributed;
            }
        }
        return try executeRightJoinBroadcastQueryLocal(
            self.ctx,
            self.job_store,
            self.alloc,
            self.source,
            self.join,
            self.left_hits,
            self.foreign_sources,
        );
    }
};

const StatefulDistributedShuffleEngine = struct {
    ctx: JoinContext,
    job_store: *JoinJobStore,
    alloc: std.mem.Allocator,
    source: table_reads.TableReadSource,
    join: SupportedJoinRequest,
    left_hits: []const std.json.Value,
    appended_left_field: bool,
    plan: PlannedJoinExecution,

    fn loadWorkerGroupIdsAlloc(self: StatefulDistributedShuffleEngine) !?[]u64 {
        var groups = (try DistributedRightJoinGroups.init(self.ctx, self.alloc, self.join.right_table, 2)) orelse return null;
        defer groups.deinit();
        return try self.alloc.dupe(u64, groups.group_ids);
    }

    fn stableJobIdAlloc(self: StatefulDistributedShuffleEngine) !u64 {
        return try self.job_store.stableDistributedJoinJobId(
            self.alloc,
            self.join,
            self.left_hits,
            self.appended_left_field,
            self.plan.shuffle_partitions,
        );
    }

    fn executeFinalizedAlloc(
        self: StatefulDistributedShuffleEngine,
        left_fields: []const std.json.Value,
    ) !?JoinPartitionExecutionResult {
        const worker_group_ids = (try self.loadWorkerGroupIdsAlloc()) orelse return null;
        defer self.alloc.free(worker_group_ids);

        const stable_job_id = try self.stableJobIdAlloc();
        var coordinator = StatefulShuffleFinalizerState.init(
            self.ctx,
            self.job_store,
            stable_job_id,
            self.plan,
            self.left_hits.len,
            worker_group_ids.len,
        );
        defer coordinator.deinit(self.alloc);

        if (try coordinator.maybeLoadImportedCachedResult(self.ctx, self.job_store, self.alloc, self.source, self.join.right_table)) |value| {
            var cached = value;
            errdefer cached.deinit(self.alloc);
            try self.ctx.ensureExecutionDeadline();
            return cached;
        }

        if (try self.tryRemoteFinalizerAlloc(&coordinator, stable_job_id, worker_group_ids, left_fields)) |result| {
            return result;
        }

        return try self.executeCoordinatorFinalizerFallbackAlloc(&coordinator, stable_job_id, left_fields);
    }

    fn executePartitionsAlloc(
        self: StatefulDistributedShuffleEngine,
        job_id: ?u64,
        resume_state: ?JoinShuffleResumeState,
    ) !?JoinPartitionExecutionResult {
        try self.ctx.ensureExecutionDeadline();
        const worker_group_ids = (try self.loadWorkerGroupIdsAlloc()) orelse return null;
        defer self.alloc.free(worker_group_ids);

        const partition_count = @max(@as(usize, 1), self.plan.shuffle_partitions);
        var state = StatefulShufflePartitionState.init(self.alloc);
        defer state.deinit(self.alloc);
        if (resume_state) |resume_value| {
            try state.restoreAlloc(self.alloc, resume_value);
        }

        for (state.next_partition_index..partition_count) |partition_index| {
            try self.ctx.ensureExecutionDeadline();
            const partition_left_hits = try self.collectPartitionLeftHitsAlloc(partition_index, partition_count);
            defer if (partition_left_hits.len > 0) self.alloc.free(partition_left_hits);

            if (partition_left_hits.len == 0) {
                try self.finishEmptyPartitionAlloc(&state, job_id, partition_count, partition_index);
                continue;
            }

            var dispatch = try self.dispatchPartitionAcrossWorkers(
                job_id,
                partition_index,
                partition_count,
                worker_group_ids,
                partition_left_hits,
                &state,
            );
            try self.finishDispatchedPartitionAlloc(&state, job_id, partition_count, partition_index, &dispatch);
        }

        return try state.buildResultAlloc(self.alloc, self.job_store, job_id, partition_count);
    }

    fn executeFinalizerWorkerAlloc(
        self: StatefulDistributedShuffleEngine,
        finalizer_group_id: u64,
        table_name: []const u8,
        job_id: ?u64,
        left_fields: []const std.json.Value,
        handoff_owner_group_id: ?u64,
    ) !JoinPartitionExecutionResult {
        const lifecycle: StatefulShuffleJobLifecycle = .{
            .ctx = self.ctx,
            .job_store = self.job_store,
            .alloc = self.alloc,
            .source = self.source,
            .table_name = table_name,
            .finalizer_group_id = finalizer_group_id,
            .job_id = job_id,
        };
        var prepared = try lifecycle.prepareAlloc(self.join, self.plan.shuffle_partitions, handoff_owner_group_id);
        defer switch (prepared) {
            .cached_result => {},
            .resume_state => |*value| value.deinit(self.alloc),
            .fresh => {},
        };

        switch (prepared) {
            .cached_result => |*result| {
                errdefer result.deinit(self.alloc);
                try self.ctx.ensureExecutionDeadline();
                return result.*;
            },
            else => {},
        }

        const resume_state = switch (prepared) {
            .resume_state => |value| value,
            .fresh => null,
            .cached_result => unreachable,
        };

        const result_opt = self.executePartitionsAlloc(job_id, resume_state) catch |err| {
            std.log.warn("distributed join finalizer worker execution failed table={s} finalizer_group_id={d} err={}", .{
                table_name,
                finalizer_group_id,
                err,
            });
            try lifecycle.recordFailure(err);
            return err;
        };
        var result = result_opt orelse {
            try lifecycle.recordFailure(error.UnknownGroup);
            return error.UnknownGroup;
        };
        errdefer result.deinit(self.alloc);
        return try self.completeFinalizerResultAlloc(lifecycle, &result, left_fields);
    }

    fn collectPartitionLeftHitsAlloc(
        self: StatefulDistributedShuffleEngine,
        partition_index: usize,
        partition_count: usize,
    ) ![]const std.json.Value {
        return try collectLeftHitsForJoinPartitionAlloc(
            self.alloc,
            self.left_hits,
            self.join.left_field,
            partition_index,
            partition_count,
        );
    }

    fn finishEmptyPartitionAlloc(
        self: StatefulDistributedShuffleEngine,
        state: *StatefulShufflePartitionState,
        job_id: ?u64,
        partition_count: usize,
        partition_index: usize,
    ) !void {
        state.markPartitionCompleted(partition_index);
        try state.recordProgress(self.job_store, self.alloc, job_id, partition_count);
    }

    fn dispatchPartitionAcrossWorkers(
        self: StatefulDistributedShuffleEngine,
        job_id: ?u64,
        partition_index: usize,
        partition_count: usize,
        worker_group_ids: []const u64,
        partition_left_hits: []const std.json.Value,
        state: *StatefulShufflePartitionState,
    ) !DistributedJoinPartitionDispatch {
        var out: DistributedJoinPartitionDispatch = .{};
        var last_err: ?anyerror = null;
        for (0..worker_group_ids.len) |attempt| {
            try self.ctx.ensureExecutionDeadline();
            const worker_group_id = worker_group_ids[(partition_index + attempt) % worker_group_ids.len];
            try state.seen_groups.put(self.alloc, worker_group_id, {});
            out.result = dispatchJoinPartitionToWorker(
                self.ctx,
                self.job_store,
                self.alloc,
                self.source,
                job_id,
                worker_group_id,
                worker_group_ids,
                partition_index,
                partition_count,
                self.join,
                partition_left_hits,
                self.appended_left_field,
            ) catch |err| {
                std.log.warn("distributed join partition dispatch failed partition_index={d} worker_group_id={d} err={}", .{
                    partition_index,
                    worker_group_id,
                    err,
                });
                try self.ctx.ensureExecutionDeadline();
                last_err = err;
                try state.worker_attempts.append(self.alloc, .{
                    .partition_index = partition_index,
                    .worker_group_id = worker_group_id,
                    .succeeded = false,
                });
                if (err == error.Timeout) return error.Timeout;
                if (err == error.Cancelled) return error.Cancelled;
                continue;
            };
            errdefer if (out.result) |*result| result.deinit(self.alloc);
            try self.ctx.ensureExecutionDeadline();
            try state.worker_attempts.append(self.alloc, .{
                .partition_index = partition_index,
                .worker_group_id = worker_group_id,
                .succeeded = out.result != null,
            });
            if (out.result != null) {
                out.retry_delta = attempt;
                break;
            }
        }
        if (out.result == null and last_err != null) return last_err.?;
        return out;
    }

    fn finishDispatchedPartitionAlloc(
        self: StatefulDistributedShuffleEngine,
        state: *StatefulShufflePartitionState,
        job_id: ?u64,
        partition_count: usize,
        partition_index: usize,
        dispatch: *DistributedJoinPartitionDispatch,
    ) !void {
        state.worker_retries += dispatch.retry_delta;
        var worker_result = dispatch.result orelse return;
        defer worker_result.deinit(self.alloc);

        try state.applyWorkerResultAlloc(self.alloc, &worker_result);
        state.markPartitionCompleted(partition_index);
        try state.recordProgress(self.job_store, self.alloc, job_id, partition_count);
    }

    fn tryRemoteFinalizerAlloc(
        self: StatefulDistributedShuffleEngine,
        coordinator: *StatefulShuffleFinalizerState,
        stable_job_id: u64,
        worker_group_ids: []const u64,
        left_fields: []const std.json.Value,
    ) !?JoinPartitionExecutionResult {
        const start_index = coordinator.startIndex(self.job_store, worker_group_ids);
        for (0..worker_group_ids.len) |attempt| {
            try self.ctx.ensureExecutionDeadline();
            const finalizer_group_id = worker_group_ids[(start_index + attempt) % worker_group_ids.len];
            const body = try encodeJoinFinalizeRequest(
                self.alloc,
                stable_job_id,
                coordinator.handoffOwnerGroupId(finalizer_group_id),
                self.join,
                self.left_hits,
                left_fields,
                self.appended_left_field,
                self.plan.shuffle_partitions,
                try self.ctx.remainingExecutionBudgetMs(),
            );
            defer self.alloc.free(body);
            const response_opt = self.source.joinFinalizeGroupLocalWithTimeout(
                self.alloc,
                finalizer_group_id,
                self.join.right_table,
                body,
                try internalTransportTimeoutMs(self.ctx),
            ) catch |err| {
                try self.ctx.ensureExecutionDeadline();
                if (err == error.JoinWorkerOwnedLocally) {
                    var local_result = executeJoinFinalizeWorkerLocal(
                        self.ctx,
                        self.job_store,
                        self.alloc,
                        self.source,
                        finalizer_group_id,
                        self.join.right_table,
                        body,
                    ) catch |local_err| {
                        try self.ctx.ensureExecutionDeadline();
                        try coordinator.recordAttempt(self.alloc, finalizer_group_id, false);
                        coordinator.noteFailedOwner(finalizer_group_id);
                        if (local_err == error.Timeout or local_err == error.Cancelled) return local_err;
                        if (normalizeDistributedJoinOperationalError(local_err) == error.DistributedQueryUnavailable)
                            continue;
                        return local_err;
                    };
                    errdefer local_result.deinit(self.alloc);
                    try self.ctx.ensureExecutionDeadline();
                    try coordinator.recordAttempt(self.alloc, finalizer_group_id, true);
                    try coordinator.finalizeResult(self.alloc, self.job_store, &local_result, finalizer_group_id, attempt, false);
                    return local_result;
                }
                try coordinator.recordAttempt(self.alloc, finalizer_group_id, false);
                coordinator.noteFailedOwner(finalizer_group_id);
                if (err == error.Timeout or err == error.Cancelled) return err;
                if (normalizeDistributedJoinOperationalError(err) == error.DistributedQueryUnavailable)
                    continue;
                return err;
            };
            if (response_opt) |response_value| {
                var response = response_value;
                defer response.deinit(self.alloc);
                try self.ctx.ensureExecutionDeadline();
                var result = self.job_store.parseJoinPartitionResponse(self.alloc, response.json) catch |err| {
                    std.log.err("distributed join finalizer response parse failed finalizer_group_id={d} err={} body_bytes={d}", .{
                        finalizer_group_id,
                        err,
                        response.json.len,
                    });
                    return err;
                };
                errdefer result.deinit(self.alloc);
                try self.ctx.ensureExecutionDeadline();
                try coordinator.recordAttempt(self.alloc, finalizer_group_id, true);
                try coordinator.finalizeResult(self.alloc, self.job_store, &result, finalizer_group_id, attempt, false);
                return result;
            }
            try self.ctx.ensureExecutionDeadline();
            try coordinator.recordAttempt(self.alloc, finalizer_group_id, false);
            coordinator.noteFailedOwner(finalizer_group_id);
        }
        return null;
    }

    fn executeCoordinatorFinalizerFallbackAlloc(
        self: StatefulDistributedShuffleEngine,
        coordinator: *StatefulShuffleFinalizerState,
        stable_job_id: u64,
        left_fields: []const std.json.Value,
    ) !JoinPartitionExecutionResult {
        const fallback_body = try encodeJoinFinalizeRequest(
            self.alloc,
            stable_job_id,
            coordinator.previous_owner_group_id,
            self.join,
            self.left_hits,
            left_fields,
            self.appended_left_field,
            self.plan.shuffle_partitions,
            try self.ctx.remainingExecutionBudgetMs(),
        );
        defer self.alloc.free(fallback_body);
        var result = try executeJoinFinalizeWorkerLocal(
            self.ctx,
            self.job_store,
            self.alloc,
            self.source,
            0,
            self.join.right_table,
            fallback_body,
        );
        errdefer result.deinit(self.alloc);
        try self.ctx.ensureExecutionDeadline();
        try coordinator.finalizeResult(
            self.alloc,
            self.job_store,
            &result,
            null,
            coordinator.finalizer_attempts.items.len,
            true,
        );
        return result;
    }

    fn completeFinalizerResultAlloc(
        self: StatefulDistributedShuffleEngine,
        lifecycle: StatefulShuffleJobLifecycle,
        result: *JoinPartitionExecutionResult,
        left_fields: []const std.json.Value,
    ) !JoinPartitionExecutionResult {
        try self.applyRightJoinFinalizerCompletionAlloc(result, left_fields);
        try self.ctx.ensureExecutionDeadline();
        try lifecycle.finalizeSucceeded(result, self.plan.shuffle_partitions);
        try self.ctx.ensureExecutionDeadline();
        const completed = result.*;
        result.* = undefined;
        return completed;
    }

    fn applyRightJoinFinalizerCompletionAlloc(
        self: StatefulDistributedShuffleEngine,
        result: *JoinPartitionExecutionResult,
        left_fields: []const std.json.Value,
    ) !void {
        if (self.join.join_type != .right) return;
        const left_field_names = try requestedFieldNamesAlloc(self.alloc, left_fields);
        defer self.alloc.free(left_field_names);
        try appendDistributedRightJoinUnmatchedRows(
            self.ctx,
            self.job_store,
            self.alloc,
            self.source,
            self.join,
            self.left_hits,
            left_field_names,
            self.appended_left_field,
            result,
        );
    }
};

pub fn executeSupportedRightJoinQuery(
    unbound_ctx: JoinContext,
    job_store: *JoinJobStore,
    alloc: std.mem.Allocator,
    unbound_source: table_reads.TableReadSource,
    join: SupportedJoinRequest,
    left_hits: []const std.json.Value,
    plan: PlannedJoinExecution,
    foreign_sources: foreign_mod.PostgresSourceMap,
) !RightJoinQueryResult {
    var binding = try JoinReadBinding.init(unbound_ctx, alloc, unbound_source);
    defer binding.deinit();
    const ctx = binding.ctx;
    const source = binding.source;
    try ctx.ensureExecutionDeadline();
    if (foreign_sources.get(join.right_table)) |foreign_source| {
        return try executeForeignRightJoinQuery(ctx, job_store, alloc, source, foreign_source, join, left_hits, foreign_sources);
    }
    return try executeSupportedRightJoinQueryWithMode(
        ctx,
        job_store,
        alloc,
        source,
        join,
        left_hits,
        plan,
        foreign_sources,
        true,
    );
}

pub fn executeSupportedRightJoinQueryCoordinatorOnly(
    unbound_ctx: JoinContext,
    job_store: *JoinJobStore,
    alloc: std.mem.Allocator,
    unbound_source: table_reads.TableReadSource,
    join: SupportedJoinRequest,
    left_hits: []const std.json.Value,
    plan: PlannedJoinExecution,
    foreign_sources: foreign_mod.PostgresSourceMap,
) !RightJoinQueryResult {
    var binding = try JoinReadBinding.init(unbound_ctx, alloc, unbound_source);
    defer binding.deinit();
    const ctx = binding.ctx;
    const source = binding.source;
    try ctx.ensureExecutionDeadline();
    if (foreign_sources.get(join.right_table)) |foreign_source| {
        return try executeForeignRightJoinQuery(ctx, job_store, alloc, source, foreign_source, join, left_hits, foreign_sources);
    }
    return try executeSupportedRightJoinQueryWithMode(
        ctx,
        job_store,
        alloc,
        source,
        join,
        left_hits,
        plan,
        foreign_sources,
        false,
    );
}

fn executeSupportedRightJoinQueryWithMode(
    ctx: JoinContext,
    job_store: *JoinJobStore,
    alloc: std.mem.Allocator,
    source: table_reads.TableReadSource,
    join: SupportedJoinRequest,
    left_hits: []const std.json.Value,
    plan: PlannedJoinExecution,
    foreign_sources: foreign_mod.PostgresSourceMap,
    allow_distributed: bool,
) !RightJoinQueryResult {
    return try (PlannedRightJoinExecutionCoordinator{
        .ctx = ctx,
        .job_store = job_store,
        .alloc = alloc,
        .source = source,
        .join = join,
        .left_hits = left_hits,
        .plan = plan,
        .foreign_sources = foreign_sources,
        .allow_distributed = allow_distributed,
    }).execute();
}

pub fn executeForeignRightJoinQuery(
    ctx: JoinContext,
    job_store: *JoinJobStore,
    alloc: std.mem.Allocator,
    source: table_reads.TableReadSource,
    foreign_source: foreign_mod.PostgresConfig,
    join: SupportedJoinRequest,
    left_hits: []const std.json.Value,
    foreign_sources: foreign_mod.PostgresSourceMap,
) !RightJoinQueryResult {
    try ctx.ensureExecutionDeadline();
    const registry = try ctx.ensureForeignRegistry();

    const effective_fields = try buildForeignJoinFieldListAlloc(alloc, join);
    defer freeOwnedStringSlice(alloc, effective_fields);
    const raw_filter_query_json = if (join.right_filters) |filters|
        if (filters.filter_query) |query|
            try stringifyJsonValueAlloc(alloc, query)
        else
            null
    else
        null;
    defer if (raw_filter_query_json) |query| alloc.free(query);
    const filter_query_json = try foreign_sources_api.buildEffectiveFilterQueryJsonAlloc(
        alloc,
        foreign_source,
        raw_filter_query_json,
        if (join.right_filters) |filters| filters.filter_prefix else null,
    );
    defer if (filter_query_json) |query| alloc.free(query);

    var params = try foreign_source.toQueryParams(alloc, .{
        .fields = effective_fields,
        .filter_query_json = filter_query_json,
        .limit = if (join.right_filters) |filters| filters.limit else null,
    });
    defer params.deinit(alloc);
    params.execution_deadline_ns = ctx.nativeExecutionDeadline();
    params.cancellation = ctx.cancellation;

    const source_config = try foreign_source.toSourceConfig(alloc);
    var foreign_query_source = try registry.create(alloc, source_config);
    defer foreign_query_source.deinit(alloc);

    var result = try foreign_query_source.query(alloc, params);
    defer result.deinit(alloc);
    try ctx.ensureExecutionDeadline();
    var hits = std.ArrayListUnmanaged(std.json.Value).empty;
    errdefer {
        for (hits.items) |*item| deinitJsonValue(alloc, item);
        hits.deinit(alloc);
    }

    var left_equality_index: ?EqualityJoinIndex = if (join.join_type != .right and join.operator == .eq and left_hits.len >= 16)
        try EqualityJoinIndex.init(alloc, left_hits, join.left_field, ctx.nativeExecutionDeadline(), ctx.cancellation)
    else
        null;
    defer if (left_equality_index) |*index| index.deinit(alloc);
    var deadline_poller: JoinDeadlinePoller = .{ .deadline_ns = ctx.nativeExecutionDeadline(), .cancellation = ctx.cancellation };
    for (result.rows) |row| {
        try deadline_poller.poll();
        if (row != .object) return error.UnsupportedQueryRequest;
        const match_value = extractJsonPathValue(row, join.right_field) orelse continue;
        if (join.join_type != .right) {
            const matched = if (left_equality_index) |*index|
                if (EqualityJoinIndex.supports(match_value))
                    index.lookupIndex(match_value) != null
                else blk: {
                    for (left_hits) |left_hit| {
                        try deadline_poller.poll();
                        const left_value = extractJoinValueFromHit(left_hit, join.left_field) orelse continue;
                        if (jsonValuesCompare(left_value, match_value, join.operator)) break :blk true;
                    }
                    break :blk false;
                }
            else blk: {
                for (left_hits) |left_hit| {
                    try deadline_poller.poll();
                    const left_value = extractJoinValueFromHit(left_hit, join.left_field) orelse continue;
                    if (jsonValuesCompare(left_value, match_value, join.operator)) break :blk true;
                }
                break :blk false;
            };
            if (!matched) continue;
        }
        var hit = try buildForeignRightJoinHit(alloc, foreign_source, row, match_value);
        errdefer deinitJsonValue(alloc, &hit);
        try hits.append(alloc, hit);
    }

    const owned_slice = try hits.toOwnedSlice(alloc);
    errdefer {
        for (owned_slice) |*item| deinitJsonValue(alloc, item);
        alloc.free(owned_slice);
    }
    if (join.nested_join) |nested_join| {
        try applyNestedJoinToRightHits(ctx, job_store, alloc, source, join.right_table, alloc, owned_slice, nested_join, foreign_sources);
    }
    try ctx.ensureExecutionDeadline();
    return .{
        .owned_hits = owned_slice,
        .hits = owned_slice,
        .strategy_used = .broadcast,
    };
}

fn executeRightJoinBroadcastQueryLocal(
    ctx: JoinContext,
    job_store: *JoinJobStore,
    alloc: std.mem.Allocator,
    source: table_reads.TableReadSource,
    join: SupportedJoinRequest,
    left_hits: []const std.json.Value,
    foreign_sources: foreign_mod.PostgresSourceMap,
) !RightJoinQueryResult {
    const nested_foreign_leaf_join = joinUsesNestedForeignLeafLocalFallback(join, foreign_sources);
    if (try executeNestedForeignLeafLookupFallback(ctx, job_store, alloc, source, join, left_hits, foreign_sources)) |result| {
        return result;
    }

    var query_arena = std.heap.ArenaAllocator.init(alloc);
    defer query_arena.deinit();
    var query_value = try buildLocalRightJoinQuery(query_arena.allocator(), join, left_hits, foreign_sources, nested_foreign_leaf_join);
    const loaded = try loadRightJoinQueryAlloc(ctx, job_store, alloc, source, join, &query_value, nested_foreign_leaf_join, foreign_sources);
    return .{
        .parsed = loaded.parsed,
        .hits = loaded.hits,
        .strategy_used = .broadcast,
    };
}

pub fn executeSupportedDistributedJoinPartitions(
    unbound_ctx: JoinContext,
    job_store: *JoinJobStore,
    alloc: std.mem.Allocator,
    unbound_source: table_reads.TableReadSource,
    job_id: ?u64,
    join: SupportedJoinRequest,
    left_hits: []const std.json.Value,
    appended_left_field: bool,
    plan: PlannedJoinExecution,
    resume_state: ?JoinShuffleResumeState,
) !?JoinPartitionExecutionResult {
    var binding = try JoinReadBinding.init(unbound_ctx, alloc, unbound_source);
    defer binding.deinit();
    const ctx = binding.ctx;
    const source = binding.source;
    var authorized = join;
    var admission = try prepareWorkerRead(ctx, alloc, &authorized);
    defer if (admission) |*request| request.deinit(alloc);
    const engine: StatefulDistributedShuffleEngine = .{
        .ctx = ctx,
        .job_store = job_store,
        .alloc = alloc,
        .source = source,
        .join = authorized,
        .left_hits = left_hits,
        .appended_left_field = appended_left_field,
        .plan = plan,
    };
    return try engine.executePartitionsAlloc(job_id, resume_state);
}

pub fn executeGroupJoinPartitionRequest(
    ctx: JoinContext,
    job_store: *JoinJobStore,
    alloc: std.mem.Allocator,
    source: table_reads.TableReadSource,
    group_id: u64,
    table_name: []const u8,
    body: []const u8,
) ![]u8 {
    var result = try executeJoinPartitionWorkerLocal(ctx, job_store, alloc, source, group_id, table_name, body);
    defer result.deinit(alloc);
    return try job_store.encodeJoinPartitionResponse(alloc, result);
}

pub fn executeGroupJoinRowsRequest(
    ctx: JoinContext,
    alloc: std.mem.Allocator,
    source: table_reads.TableReadSource,
    group_id: u64,
    table_name: []const u8,
    body: []const u8,
) ![]u8 {
    const hits = try executeJoinRowsLocal(ctx, alloc, source, group_id, table_name, body);
    defer {
        for (hits) |*hit| deinitJsonValue(alloc, hit);
        if (hits.len > 0) alloc.free(hits);
    }
    return try encodeJoinRowsResponse(alloc, hits);
}

pub fn executeGroupJoinUnmatchedRequest(
    ctx: JoinContext,
    alloc: std.mem.Allocator,
    source: table_reads.TableReadSource,
    group_id: u64,
    table_name: []const u8,
    body: []const u8,
) ![]u8 {
    const response = try executeJoinUnmatchedLocal(ctx, alloc, source, group_id, table_name, body);
    defer {
        for (response.hits) |*hit| deinitJsonValue(alloc, @constCast(hit));
        if (response.hits.len > 0) alloc.free(response.hits);
    }
    return try encodeJoinUnmatchedResponse(alloc, response.hits, response.right_rows_scanned);
}

pub fn executeGroupJoinFinalizeRequest(
    ctx: JoinContext,
    job_store: *JoinJobStore,
    alloc: std.mem.Allocator,
    source: table_reads.TableReadSource,
    group_id: u64,
    table_name: []const u8,
    body: []const u8,
) ![]u8 {
    var result = try executeJoinFinalizeWorkerLocal(ctx, job_store, alloc, source, group_id, table_name, body);
    defer result.deinit(alloc);
    return try job_store.encodeJoinPartitionResponse(alloc, result);
}

pub fn executeGroupJoinJobStateRequest(
    job_store: *JoinJobStore,
    alloc: std.mem.Allocator,
    body: []const u8,
) ![]u8 {
    const job_id = try parseJoinJobStateRequest(alloc, body);
    return (try job_store.loadJoinJobStateSnapshot(alloc, job_id)) orelse error.UnknownGroup;
}

pub fn executeJoinFinalizeWorkerLocal(
    ctx: JoinContext,
    job_store: *JoinJobStore,
    alloc: std.mem.Allocator,
    source: table_reads.TableReadSource,
    finalizer_group_id: u64,
    table_name: []const u8,
    body: []const u8,
) !JoinPartitionExecutionResult {
    var req = try parseJoinFinalizeRequest(alloc, body);
    defer req.deinit(alloc);
    return try executeJoinFinalizeWorkerLocalTyped(ctx, job_store, alloc, source, finalizer_group_id, table_name, req);
}

pub fn executeJoinFinalizeWorkerLocalTyped(
    ctx: JoinContext,
    job_store: *JoinJobStore,
    alloc: std.mem.Allocator,
    unbound_source: table_reads.TableReadSource,
    finalizer_group_id: u64,
    table_name: []const u8,
    req: JoinFinalizeRequest,
) !JoinPartitionExecutionResult {
    var binding = try JoinReadBinding.init(try ctx.withRemainingExecutionBudgetMs(req.remaining_timeout_ms), alloc, unbound_source);
    defer binding.deinit();
    const worker_ctx = binding.ctx;
    const source = binding.source;
    // Typed, transport-neutral callers do not pass through ApiHttpServer's
    // convenience wrappers. Bind the effective request context here so lease
    // and retention timestamps use the borrowed runtime clock as well.
    job_store.setContext(worker_ctx);
    try worker_ctx.ensureExecutionDeadline();
    if (!std.mem.eql(u8, req.join.right_table, table_name)) return error.InvalidQueryRequest;
    const engine: StatefulDistributedShuffleEngine = .{
        .ctx = worker_ctx,
        .job_store = job_store,
        .alloc = alloc,
        .source = source,
        .join = req.join,
        .left_hits = req.left_hits,
        .appended_left_field = req.appended_left_field,
        .plan = .{
            .strategy = .shuffle,
            .shuffle_partitions = req.shuffle_partitions,
        },
    };
    return try engine.executeFinalizerWorkerAlloc(
        finalizer_group_id,
        table_name,
        req.job_id,
        req.left_fields,
        req.handoff_owner_group_id,
    );
}

fn tryImportRemoteJoinJobState(
    ctx: ?JoinContext,
    job_store: *JoinJobStore,
    alloc: std.mem.Allocator,
    source: table_reads.TableReadSource,
    owner_group_id: u64,
    table_name: []const u8,
    job_id: u64,
) !bool {
    const body = try encodeJoinJobStateRequest(alloc, job_id);
    defer alloc.free(body);
    if (ctx) |active| try active.ensureExecutionDeadline();
    const reply = source.joinJobStateGroupLocal(alloc, owner_group_id, table_name, body);
    const response_value = (if (ctx) |active| try active.checkedWorkerReply(alloc, reply) else try reply) orelse return false;
    var response = response_value;
    defer response.deinit(alloc);
    try job_store.installJoinJobStateSnapshot(alloc, job_id, response.json);
    return true;
}

fn executeJoinRowsLocal(
    ctx: JoinContext,
    alloc: std.mem.Allocator,
    source: table_reads.TableReadSource,
    group_id: u64,
    table_name: []const u8,
    body: []const u8,
) ![]std.json.Value {
    var req = try parseJoinRowsRequest(alloc, body);
    defer req.deinit(alloc);
    return try executeJoinRowsLocalTyped(ctx, alloc, source, group_id, table_name, req);
}

pub fn executeJoinRowsLocalTyped(
    ctx: JoinContext,
    alloc: std.mem.Allocator,
    source: table_reads.TableReadSource,
    group_id: u64,
    table_name: []const u8,
    req: JoinRowsRequest,
) ![]std.json.Value {
    const worker_ctx = try ctx.withRemainingExecutionBudgetMs(req.remaining_timeout_ms);
    try worker_ctx.ensureExecutionDeadline();
    if (!std.mem.eql(u8, req.join.right_table, table_name)) return error.InvalidQueryRequest;
    if (req.join.nested_join != null) return error.UnsupportedQueryRequest;

    var query_value = try buildRightJoinPartitionRowsQueryValue(alloc, req.join);
    defer deinitJsonValue(alloc, &query_value);
    var owned_req = worker_ctx.buildOwnedSearchRequest(alloc, req.join.right_table, query_value) catch |err| {
        std.log.err("join rows search request build failed group_id={d} table={s} err={}", .{
            group_id,
            req.join.right_table,
            err,
        });
        return err;
    };
    defer owned_req.deinit(alloc);
    if (req.join.worker_read) |read| try read.attach(table_name, &owned_req.req);

    var hits = std.json.Array.init(alloc);
    defer {
        for (hits.items) |*item| deinitJsonValue(alloc, item);
        hits.deinit();
    }
    if (!try appendGroupLocalJoinHits(worker_ctx, alloc, source, group_id, req.join.right_table, owned_req.req, false, &hits)) return error.UnknownGroup;
    try worker_ctx.ensureExecutionDeadline();

    // Keep every row owned by hits until the partition is complete, even
    // when cancellation interrupts the scan. Only the selected prefix moves.
    var kept: usize = 0;
    for (hits.items, 0..) |*hit, i| {
        try worker_ctx.ensureExecutionDeadline();
        const right_value = extractJoinValueFromHit(hit.*, req.join.right_field) orelse continue;
        if (partitionForJoinValue(right_value, req.partition_count) != req.partition_index) continue;
        if (i != kept) std.mem.swap(std.json.Value, hit, &hits.items[kept]);
        kept += 1;
    }
    for (hits.items[kept..]) |*item| deinitJsonValue(alloc, item);
    hits.items.len = kept;
    return try hits.toOwnedSlice();
}

fn executeJoinUnmatchedLocal(
    ctx: JoinContext,
    alloc: std.mem.Allocator,
    source: table_reads.TableReadSource,
    group_id: u64,
    table_name: []const u8,
    body: []const u8,
) !EncodedJoinUnmatchedResponse {
    var req = try parseJoinUnmatchedRequest(alloc, body);
    defer req.deinit(alloc);
    return try executeJoinUnmatchedLocalTyped(ctx, alloc, source, group_id, table_name, req);
}

pub fn executeJoinUnmatchedLocalTyped(
    ctx: JoinContext,
    alloc: std.mem.Allocator,
    source: table_reads.TableReadSource,
    group_id: u64,
    table_name: []const u8,
    req: JoinUnmatchedRequest,
) !EncodedJoinUnmatchedResponse {
    const worker_ctx = try ctx.withRemainingExecutionBudgetMs(req.remaining_timeout_ms);
    try worker_ctx.ensureExecutionDeadline();
    if (!std.mem.eql(u8, req.join.right_table, table_name)) return error.InvalidQueryRequest;
    if (req.join.nested_join != null) return error.UnsupportedQueryRequest;

    var query_value = try buildRightJoinUnmatchedQueryValue(alloc, req.join, req.left_hit_count);
    defer deinitJsonValue(alloc, &query_value);
    var owned_req = try worker_ctx.buildOwnedSearchRequest(alloc, req.join.right_table, query_value);
    defer owned_req.deinit(alloc);
    if (req.join.worker_read) |read| try read.attach(table_name, &owned_req.req);

    var matched_right_ids = try loadMatchedRightIdsAlloc(alloc, req.matched_right_ids);
    defer matched_right_ids.deinit(alloc);

    var hits = std.ArrayListUnmanaged(std.json.Value).empty;
    errdefer {
        for (hits.items) |*item| deinitJsonValue(alloc, item);
        hits.deinit(alloc);
    }

    const right_rows_scanned = (try appendGroupLocalUnmatchedRightJoinHits(
        worker_ctx,
        alloc,
        source,
        group_id,
        req.join.right_table,
        owned_req.req,
        req.join,
        req.left_fields,
        req.appended_left_field,
        &matched_right_ids,
        &hits,
    )) orelse return error.UnknownGroup;
    try worker_ctx.ensureExecutionDeadline();

    return .{
        .hits = try hits.toOwnedSlice(alloc),
        .right_rows_scanned = @intCast(right_rows_scanned),
    };
}

fn buildRightJoinUnmatchedQueryValue(
    alloc: std.mem.Allocator,
    join: SupportedJoinRequest,
    left_hit_count: usize,
) !std.json.Value {
    std.debug.assert(join.join_type == .right);

    const filter_query_value = blk: {
        if (join.right_filters) |filters| {
            if (filters.filter_query) |filter_query| break :blk try cloneJsonValue(alloc, filter_query);
        }
        break :blk null;
    };

    var root = std.json.ObjectMap.empty;
    if (filter_query_value) |filter_query| {
        try root.put(alloc, try alloc.dupe(u8, "filter_query"), filter_query);
    } else {
        try root.put(alloc, try alloc.dupe(u8, "full_text_search"), try buildMatchAllQueryValue(alloc));
    }
    const requested_limit = if (join.right_filters) |filters| filters.limit else null;
    try root.put(alloc, try alloc.dupe(u8, "limit"), .{ .integer = @intCast(requested_limit orelse @max(@as(usize, 10), left_hit_count)) });
    if (join.right_filters) |filters| {
        if (filters.filter_prefix) |prefix| {
            try root.put(alloc, try alloc.dupe(u8, "filter_prefix"), .{ .string = try alloc.dupe(u8, prefix) });
        }
    }
    if (join.right_fields.len > 0 or !std.mem.eql(u8, join.right_field, "_id")) {
        var fields = std.json.Array.init(alloc);
        var saw_join_field = false;
        var saw_nested_left_field = false;
        for (join.right_fields) |field| {
            if (join.nested_join != null and std.mem.indexOfScalar(u8, field, '.') != null) continue;
            try fields.append(.{ .string = try alloc.dupe(u8, field) });
            if (std.mem.eql(u8, field, join.right_field)) saw_join_field = true;
            if (join.nested_join) |nested| {
                if (std.mem.eql(u8, field, nested.left_field)) saw_nested_left_field = true;
            }
        }
        if (!std.mem.eql(u8, join.right_field, "_id") and !saw_join_field) {
            try fields.append(.{ .string = try alloc.dupe(u8, join.right_field) });
        }
        if (join.nested_join) |nested| {
            if (!std.mem.eql(u8, nested.left_field, "_id") and !saw_nested_left_field) {
                try fields.append(.{ .string = try alloc.dupe(u8, nested.left_field) });
            }
        }
        try root.put(alloc, try alloc.dupe(u8, "fields"), .{ .array = fields });
    }
    return .{ .object = root };
}

pub fn executeJoinPartitionWorkerLocal(
    ctx: JoinContext,
    job_store: *JoinJobStore,
    alloc: std.mem.Allocator,
    source: table_reads.TableReadSource,
    worker_group_id: u64,
    table_name: []const u8,
    body: []const u8,
) !JoinPartitionExecutionResult {
    var req = parseJoinPartitionRequest(alloc, body) catch |err| {
        std.log.err("join partition request parse failed worker_group_id={d} table={s} err={} body_bytes={d}", .{
            worker_group_id,
            table_name,
            err,
            body.len,
        });
        return err;
    };
    defer req.deinit(alloc);
    return try executeJoinPartitionWorkerLocalTyped(ctx, job_store, alloc, source, worker_group_id, table_name, req);
}

pub fn executeJoinPartitionWorkerLocalTyped(
    ctx: JoinContext,
    job_store: *JoinJobStore,
    alloc: std.mem.Allocator,
    source: table_reads.TableReadSource,
    worker_group_id: u64,
    table_name: []const u8,
    req: JoinPartitionRequest,
) !JoinPartitionExecutionResult {
    const worker_ctx = try ctx.withRemainingExecutionBudgetMs(req.remaining_timeout_ms);
    try worker_ctx.ensureExecutionDeadline();
    if (!std.mem.eql(u8, req.join.right_table, table_name)) return error.InvalidQueryRequest;
    if (req.statement) |input| {
        if (req.job_id != null or req.right_group_ids.len != 0 or req.join.worker_read != null or req.join.operator != .eq or
            req.join.nested_join != null or req.join.right_filters != null or
            !std.mem.eql(u8, input.table, table_name)) return error.InvalidQueryRequest;
        // A single large matching right row can be repeated for every
        // left row. Bound that expansion independently of the input cap.
        var largest: usize = 0;
        for (input.right) |hit| {
            try worker_ctx.ensureExecutionDeadline();
            const bytes = try stringifyJsonValueAlloc(alloc, hit);
            defer alloc.free(bytes);
            largest = @max(largest, bytes.len);
        }
        if (largest *| req.left_hits.len > 4 * StatementPartition.max_bytes) return error.ResourceBudgetExceeded;
        const merged = try mergeJoinedRightHitsAllocWithContext(worker_ctx, alloc, req.left_hits, req.join, input.right, input.left_fields, req.appended_left_field);
        var output = joinPartitionExecutionResultFromShell(merged, .{});
        errdefer output.deinit(alloc);
        try worker_ctx.ensureExecutionDeadline();
        return output;
    }
    job_store.setContext(worker_ctx);
    try worker_ctx.reachLifecycle(.{
        .phase = .partition_worker_started,
        .job_id = req.job_id orelse 0,
        .owner_group_id = worker_group_id,
        .partition_index = req.partition_index,
        .cancellation = worker_ctx.cancellation,
    });
    try worker_ctx.ensureExecutionDeadline();

    var right_hits_owned: ?[]std.json.Value = null;
    defer if (right_hits_owned) |owned| {
        for (owned) |*hit| deinitJsonValue(alloc, hit);
        alloc.free(owned);
    };
    var broadcast: ?RightJoinQueryResult = null;
    defer if (broadcast) |*result| result.deinit(alloc);
    const right_hits = if (req.right_group_ids.len > 0 and req.join.nested_join == null) blk: {
        right_hits_owned = collectJoinPartitionRightRows(worker_ctx, job_store, alloc, source, worker_group_id, req) catch |err| {
            std.log.warn("join partition right-row collection failed worker_group_id={d} partition_index={d} err={}", .{
                worker_group_id,
                req.partition_index,
                err,
            });
            return err;
        };
        break :blk right_hits_owned.?;
    } else blk: {
        broadcast = try executeRightJoinBroadcastQueryLocal(worker_ctx, job_store, alloc, source, req.join, req.left_hits, .{});
        break :blk broadcast.?.hits;
    };
    try worker_ctx.ensureExecutionDeadline();

    const merged = mergeJoinedRightHitsAllocWithContext(worker_ctx, alloc, req.left_hits, req.join, right_hits, &.{}, req.appended_left_field) catch |err| {
        std.log.err("join partition merge failed worker_group_id={d} partition_index={d} err={}", .{
            worker_group_id,
            req.partition_index,
            err,
        });
        return err;
    };
    var result = joinPartitionExecutionResultFromShell(merged, .{});
    worker_ctx.ensureExecutionDeadline() catch |err| {
        result.deinit(alloc);
        return err;
    };
    worker_ctx.reachLifecycle(.{
        .phase = .partition_worker_completed,
        .job_id = req.job_id orelse 0,
        .owner_group_id = worker_group_id,
        .partition_index = req.partition_index,
        .cancellation = worker_ctx.cancellation,
    }) catch |err| {
        result.deinit(alloc);
        return err;
    };
    return result;
}

fn collectJoinPartitionRightRows(
    ctx: JoinContext,
    _: *JoinJobStore,
    alloc: std.mem.Allocator,
    source: table_reads.TableReadSource,
    worker_group_id: u64,
    req: JoinPartitionRequest,
) ![]std.json.Value {
    var out = std.json.Array.init(alloc);
    errdefer {
        for (out.items) |*item| deinitJsonValue(alloc, item);
        out.deinit();
    }

    for (req.right_group_ids) |target_group_id| {
        try ctx.ensureExecutionDeadline();
        const body = try encodeJoinRowsRequest(
            alloc,
            req.job_id,
            req.join,
            req.partition_index,
            req.partition_count,
            try ctx.remainingExecutionBudgetMs(),
        );
        defer alloc.free(body);
        const response_opt = if (target_group_id == worker_group_id) null else ctx.checkedWorkerReply(alloc, source.joinRowsGroupLocalWithTimeout(
            alloc,
            target_group_id,
            req.join.right_table,
            body,
            try internalTransportTimeoutMs(ctx),
        )) catch |err| switch (err) {
            error.JoinWorkerOwnedLocally => null,
            else => return err,
        };
        if (response_opt) |response_value| {
            var response = response_value;
            defer response.deinit(alloc);
            var parsed = try record_reader.parseFromSlice(EncodedJoinRowsResponse, alloc, response.json, .{ .ignore_unknown_fields = true });
            defer parsed.deinit();
            try ctx.appendWorkerHits(alloc, &out, parsed.value.hits);
        } else {
            const hits = try executeJoinRowsLocal(ctx, alloc, source, target_group_id, req.join.right_table, body);
            defer alloc.free(hits);
            errdefer for (hits) |*hit| deinitJsonValue(alloc, hit);
            try ctx.ensureExecutionDeadline();
            try out.appendSlice(hits);
        }
    }

    return try out.toOwnedSlice();
}

fn dispatchJoinPartitionToWorker(
    ctx: JoinContext,
    job_store: *JoinJobStore,
    alloc: std.mem.Allocator,
    source: table_reads.TableReadSource,
    job_id: ?u64,
    worker_group_id: u64,
    right_group_ids: []const u64,
    partition_index: usize,
    partition_count: usize,
    join: SupportedJoinRequest,
    left_hits: []const std.json.Value,
    appended_left_field: bool,
) !?JoinPartitionExecutionResult {
    try ctx.ensureExecutionDeadline();
    const body = try encodeJoinPartitionRequest(
        alloc,
        job_id,
        join,
        left_hits,
        appended_left_field,
        partition_index,
        partition_count,
        right_group_ids,
        try ctx.remainingExecutionBudgetMs(),
    );
    defer alloc.free(body);
    return dispatchJoinPartitionBody(ctx, job_store, alloc, source, worker_group_id, join, body);
}

fn dispatchJoinPartitionBody(
    ctx: JoinContext,
    job_store: *JoinJobStore,
    alloc: std.mem.Allocator,
    source: table_reads.TableReadSource,
    worker_group_id: u64,
    join: SupportedJoinRequest,
    body: []const u8,
) !?JoinPartitionExecutionResult {
    const partition_response_opt = ctx.checkedWorkerReply(alloc, source.joinPartitionGroupLocalWithTimeout(
        alloc,
        worker_group_id,
        join.right_table,
        body,
        try internalTransportTimeoutMs(ctx),
    )) catch |err| switch (err) {
        error.JoinWorkerOwnedLocally => null,
        else => return err,
    };
    if (partition_response_opt) |response_value| {
        var response = response_value;
        defer response.deinit(alloc);
        return job_store.parseJoinPartitionResponse(alloc, response.json) catch |err| {
            std.log.err("distributed join partition response parse failed worker_group_id={d} err={} body_bytes={d}", .{
                worker_group_id,
                err,
                response.json.len,
            });
            return err;
        };
    }

    try ctx.ensureExecutionDeadline();
    return try executeJoinPartitionWorkerLocal(ctx, job_store, alloc, source, worker_group_id, join.right_table, body);
}

fn appendDistributedRightJoinUnmatchedRows(
    ctx: JoinContext,
    job_store: *JoinJobStore,
    alloc: std.mem.Allocator,
    source: table_reads.TableReadSource,
    join: SupportedJoinRequest,
    left_hits: []const std.json.Value,
    left_fields: []const []const u8,
    appended_left_field: bool,
    distributed_join: *JoinPartitionExecutionResult,
) !void {
    const effective_matched_ids = try rightJoinMatchedIdsForUnmatchedAlloc(alloc, join, distributed_join);
    defer {
        for (effective_matched_ids) |id| alloc.free(id);
        if (effective_matched_ids.len > 0) alloc.free(effective_matched_ids);
    }
    if (try buildDistributedRightJoinUnmatchedCompletionAcrossGroupsAlloc(
        ctx,
        alloc,
        source,
        join,
        left_hits,
        left_fields,
        appended_left_field,
        effective_matched_ids,
    )) |completion_value| {
        var completion = completion_value;
        defer completion.deinit(alloc);
        try appendBuiltDistributedRightJoinUnmatchedHitsToResultAlloc(alloc, distributed_join, &completion);
        return;
    }

    var candidates = try loadDistributedRightJoinUnmatchedCandidatesAlloc(
        ctx,
        job_store,
        alloc,
        source,
        join,
        left_hits,
        effective_matched_ids,
    );
    defer candidates.deinit(alloc);

    const appended_hits = try buildDistributedRightJoinUnmatchedHitsAlloc(
        alloc,
        candidates.right_result.hits,
        join,
        left_fields,
        appended_left_field,
        &candidates.matched_right_ids,
    );
    errdefer {
        for (appended_hits) |*item| deinitJsonValue(alloc, item);
        if (appended_hits.len > 0) alloc.free(appended_hits);
    }
    var completion: DistributedRightJoinUnmatchedCompletion = .{
        .hits = appended_hits,
        .groups_queried = candidates.right_result.groups_queried,
        .right_rows_scanned = candidates.right_result.hits.len,
    };
    errdefer completion.deinit(alloc);
    try appendBuiltDistributedRightJoinUnmatchedHitsToResultAlloc(alloc, distributed_join, &completion);
}

fn rightJoinMatchedIdsForUnmatchedAlloc(
    alloc: std.mem.Allocator,
    join: SupportedJoinRequest,
    distributed_join: *const JoinPartitionExecutionResult,
) ![][]u8 {
    var ids = std.StringHashMapUnmanaged(void){};
    defer ids.deinit(alloc);
    for (distributed_join.matched_right_ids) |matched_id| {
        try ids.put(alloc, matched_id, {});
    }
    for (distributed_join.hits) |hit| {
        const left_value = extractJoinValueFromHit(hit, join.left_field) orelse continue;
        const text = switch (left_value) {
            .string => |value| value,
            else => continue,
        };
        try ids.put(alloc, text, {});
    }

    const out = try alloc.alloc([]u8, ids.count());
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |id| alloc.free(id);
        if (out.len > 0) alloc.free(out);
    }
    var iter = ids.iterator();
    while (iter.next()) |entry| {
        out[initialized] = try alloc.dupe(u8, entry.key_ptr.*);
        initialized += 1;
    }
    return out;
}

fn buildDistributedRightJoinUnmatchedCompletionAcrossGroupsAlloc(
    ctx: JoinContext,
    alloc: std.mem.Allocator,
    source: table_reads.TableReadSource,
    join: SupportedJoinRequest,
    left_hits: []const std.json.Value,
    left_fields: []const []const u8,
    appended_left_field: bool,
    matched_ids: []const []const u8,
) !?DistributedRightJoinUnmatchedCompletion {
    if (join.nested_join != null) return null;
    const explicit_right_limit = join.right_filters != null and join.right_filters.?.limit != null;
    if (explicit_right_limit) return null;

    var groups = (try DistributedRightJoinGroups.init(ctx, alloc, join.right_table, 2)) orelse return null;
    defer groups.deinit();

    var appended_hits = std.json.Array.init(alloc);
    defer {
        for (appended_hits.items) |*item| deinitJsonValue(alloc, item);
        appended_hits.deinit();
    }

    var groups_queried: usize = 0;
    var right_rows_scanned: usize = 0;
    for (groups.group_ids) |group_id| {
        try ctx.ensureExecutionDeadline();
        const body = try encodeJoinUnmatchedRequest(
            alloc,
            join,
            left_hits.len,
            left_fields,
            appended_left_field,
            matched_ids,
            try ctx.remainingExecutionBudgetMs(),
        );
        defer alloc.free(body);
        const response_opt = ctx.checkedWorkerReply(alloc, source.joinUnmatchedGroupLocalWithTimeout(
            alloc,
            group_id,
            join.right_table,
            body,
            try internalTransportTimeoutMs(ctx),
        )) catch |err| switch (err) {
            error.JoinWorkerOwnedLocally => null,
            else => return err,
        };
        const response_value = if (response_opt) |response|
            response
        else blk: {
            const local_body = executeGroupJoinUnmatchedRequest(ctx, alloc, source, group_id, join.right_table, body) catch |err| switch (err) {
                error.UnknownGroup => return null,
                else => return err,
            };
            break :blk query_api.QueryResponse{ .json = local_body };
        };
        var response = response_value;
        defer response.deinit(alloc);
        try ctx.ensureExecutionDeadline();
        var parsed = try record_reader.parseFromSlice(EncodedJoinUnmatchedResponse, alloc, response.json, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        try ctx.appendWorkerHits(alloc, &appended_hits, parsed.value.hits);
        groups_queried += 1;
        right_rows_scanned += @intCast(parsed.value.right_rows_scanned);
    }

    return .{
        .hits = try appended_hits.toOwnedSlice(),
        .groups_queried = groups_queried,
        .right_rows_scanned = right_rows_scanned,
    };
}

fn appendGroupLocalUnmatchedRightJoinHits(
    ctx: JoinContext,
    alloc: std.mem.Allocator,
    source: table_reads.TableReadSource,
    group_id: u64,
    table_name: []const u8,
    req: db_mod.types.SearchRequest,
    join: SupportedJoinRequest,
    left_fields: []const []const u8,
    appended_left_field: bool,
    matched_right_ids: *const std.StringHashMapUnmanaged(void),
    out: *std.ArrayListUnmanaged(std.json.Value),
) !?usize {
    var query_req = req;
    query_req.offset = 0;
    query_req.limit = unmatched_right_join_group_chunk_limit;

    var total_hits: ?usize = null;
    var scanned_hits: usize = 0;
    while (true) {
        if (try readGroupSearch(ctx, alloc, source, group_id, table_name, query_req)) |search_result_value| {
            var search_result = search_result_value;
            defer search_result.deinit();
            if (query_req.identity_read_generation == null) {
                query_req.identity_read_generation = search_result.identity_read_generation;
            }
            if (total_hits == null or search_result.total_hits > total_hits.?) total_hits = search_result.total_hits;
            if (search_result.hits.len == 0) break;

            _ = try join_model.appendUnmatchedRightJoinSearchHitsAlloc(
                alloc,
                out,
                search_result.hits,
                join,
                left_fields,
                appended_left_field,
                matched_right_ids,
            );

            scanned_hits += search_result.hits.len;
            if (search_result.total_hits_relation == .exact and scanned_hits >= search_result.total_hits) break;
            try requireStampedJoinFollowupRequest(query_req);
            query_req.offset = std.math.cast(u32, scanned_hits) orelse return error.UnsupportedQueryRequest;
            continue;
        }

        var parsed = (try readGroupJson(ctx, alloc, source, group_id, table_name, &query_req)) orelse return null;
        defer parsed.deinit();
        const page_total_hits = try queryHitsTotal(parsed.value);
        if (total_hits == null or page_total_hits.value > total_hits.?) total_hits = page_total_hits.value;
        const hits_ptr = try queryHitsArrayPtr(&parsed.value);
        if (hits_ptr.items.len == 0) break;

        _ = try join_model.appendUnmatchedRightJoinHitsAlloc(
            alloc,
            out,
            hits_ptr.items,
            join,
            left_fields,
            appended_left_field,
            matched_right_ids,
        );

        scanned_hits += hits_ptr.items.len;
        if (page_total_hits.relation == .exact and scanned_hits >= page_total_hits.value) break;
        try requireStampedJoinFollowupRequest(query_req);
        query_req.offset = std.math.cast(u32, scanned_hits) orelse return error.UnsupportedQueryRequest;
    }

    if (scanned_hits < (total_hits orelse 0)) return error.DistributedQueryUnavailable;
    return total_hits orelse 0;
}

fn loadDistributedRightJoinUnmatchedCandidatesAlloc(
    ctx: JoinContext,
    job_store: *JoinJobStore,
    alloc: std.mem.Allocator,
    source: table_reads.TableReadSource,
    join: SupportedJoinRequest,
    left_hits: []const std.json.Value,
    matched_ids: []const []const u8,
) !DistributedRightJoinUnmatchedCandidates {
    var right_result = try executeRightJoinDistributedBroadcastQuery(ctx, alloc, source, join, left_hits) orelse
        try executeRightJoinBroadcastQueryLocal(ctx, job_store, alloc, source, join, left_hits, .{});
    errdefer right_result.deinit(alloc);

    const matched_right_ids = try loadMatchedRightIdsAlloc(alloc, matched_ids);

    return .{
        .right_result = right_result,
        .matched_right_ids = matched_right_ids,
    };
}

fn loadMatchedRightIdsAlloc(
    alloc: std.mem.Allocator,
    matched_ids: []const []const u8,
) !std.StringHashMapUnmanaged(void) {
    var matched_right_ids = std.StringHashMapUnmanaged(void){};
    errdefer matched_right_ids.deinit(alloc);
    for (matched_ids) |matched_id| {
        try matched_right_ids.put(alloc, matched_id, {});
    }
    return matched_right_ids;
}

fn buildDistributedRightJoinUnmatchedHitsAlloc(
    alloc: std.mem.Allocator,
    right_hits: []const std.json.Value,
    join: SupportedJoinRequest,
    left_fields: []const []const u8,
    appended_left_field: bool,
    matched_right_ids: *const std.StringHashMapUnmanaged(void),
) ![]std.json.Value {
    var appended_hits = std.ArrayListUnmanaged(std.json.Value).empty;
    errdefer {
        for (appended_hits.items) |*item| deinitJsonValue(alloc, item);
        appended_hits.deinit(alloc);
    }

    _ = try join_model.appendUnmatchedRightJoinHitsAlloc(
        alloc,
        &appended_hits,
        right_hits,
        join,
        left_fields,
        appended_left_field,
        matched_right_ids,
    );
    return try appended_hits.toOwnedSlice(alloc);
}

fn requestedFieldNamesAlloc(
    alloc: std.mem.Allocator,
    left_fields: []const std.json.Value,
) ![]const []const u8 {
    const out = try alloc.alloc([]const u8, left_fields.len);
    errdefer alloc.free(out);
    for (left_fields, 0..) |field, i| {
        out[i] = switch (field) {
            .string => |value| value,
            else => return error.InvalidQueryRequest,
        };
    }
    return out;
}

fn appendBuiltDistributedRightJoinUnmatchedHitsToResultAlloc(
    alloc: std.mem.Allocator,
    distributed_join: *JoinPartitionExecutionResult,
    completion: *DistributedRightJoinUnmatchedCompletion,
) !void {
    const existing_hits = distributed_join.hits;
    if (completion.hits.len == 0) return;

    const merged_len = existing_hits.len + completion.hits.len;
    const merged_hits = try alloc.alloc(std.json.Value, merged_len);
    errdefer alloc.free(merged_hits);
    for (existing_hits, 0..) |hit, i| {
        merged_hits[i] = hit;
    }
    for (completion.hits, 0..) |hit, i| {
        merged_hits[existing_hits.len + i] = hit;
    }
    if (existing_hits.len > 0) alloc.free(existing_hits);
    alloc.free(completion.hits);
    distributed_join.hits = merged_hits;
    distributed_join.stats.right_rows_scanned += @intCast(completion.right_rows_scanned);
    distributed_join.stats.rows_unmatched_right += @intCast(completion.hits.len);
    distributed_join.groups_queried = @max(distributed_join.groups_queried, completion.groups_queried);
    completion.hits = &.{};
    completion.groups_queried = 0;
    completion.right_rows_scanned = 0;
}

fn executeRightJoinLookupQuery(
    ctx: JoinContext,
    alloc: std.mem.Allocator,
    source: table_reads.TableReadSource,
    join: SupportedJoinRequest,
    left_hits: []const std.json.Value,
) !RightJoinQueryResult {
    var seen = std.StringHashMapUnmanaged(void){};
    defer seen.deinit(alloc);

    var hits = std.json.Array.init(alloc);
    errdefer {
        for (hits.items) |*item| deinitJsonValue(alloc, item);
        hits.deinit();
    }

    for (left_hits, 0..) |hit_value, index| {
        if (index % 64 == 0) try ctx.ensureExecutionDeadline();
        const left_value = extractJoinValueFromHit(hit_value, join.left_field) orelse continue;
        if (left_value != .string) return error.UnsupportedQueryRequest;
        if (seen.contains(left_value.string)) continue;
        try seen.put(alloc, left_value.string, {});
        const reply = source.lookup(alloc, join.right_table, left_value.string, .{}, .read_index) catch |err| {
            try ctx.ensureExecutionDeadline();
            return err;
        };
        var lookup = reply orelse {
            try ctx.ensureExecutionDeadline();
            continue;
        };
        defer lookup.deinit(alloc);
        try ctx.ensureExecutionDeadline();

        var stored = ant_json.parseFromSlice(ant_json.Value, alloc, lookup.json, .{}) catch return error.InternalFailure;
        defer stored.deinit();

        var hit_obj = std.json.ObjectMap.empty;
        try hit_obj.put(alloc, try alloc.dupe(u8, "_id"), .{ .string = try alloc.dupe(u8, left_value.string) });
        try hit_obj.put(alloc, try alloc.dupe(u8, "_score"), .{ .float = 0 });
        try hit_obj.put(alloc, try alloc.dupe(u8, "_source"), try cloneJsonValue(alloc, stored.value));
        try hits.append(.{ .object = hit_obj });
    }

    try ctx.ensureExecutionDeadline();
    const owned_slice = try hits.toOwnedSlice();
    return .{
        .owned_hits = owned_slice,
        .hits = owned_slice,
        .strategy_used = .index_lookup,
    };
}

pub fn planSupportedJoinExecution(
    ctx: JoinContext,
    alloc: std.mem.Allocator,
    left_table_name: []const u8,
    join: SupportedJoinRequest,
    left_hits: []const std.json.Value,
    foreign_sources: foreign_mod.PostgresSourceMap,
) !PlannedJoinExecution {
    try ctx.ensureExecutionDeadline();
    const left_rows: u64 = @intCast(left_hits.len);
    const distinct_left_keys = join_model.countDistinctJoinKeys(alloc, left_hits, join.left_field, extractJoinValueFromHit) catch 0;
    const supported_index_lookup = join_model.joinSupportsIndexLookup(join);

    var plan: PlannedJoinExecution = .{
        .estimated_rows = left_rows,
    };

    const foreign_right_stats = if (foreign_sources.get(join.right_table)) |foreign_source|
        try estimateForeignJoinTableStats(ctx, alloc, foreign_source)
    else
        null;
    try ctx.ensureExecutionDeadline();

    const planning = (try ctx.acquirePlanning(alloc)) orelse {
        try ctx.ensureExecutionDeadline();
        const right_stats = foreign_right_stats orelse JoinTableStats{};
        plan.used_stats = right_stats.hasAny();
        if (plan.used_stats) {
            chooseJoinExecutionStrategyWithStats(&plan, join, supported_index_lookup, left_rows, distinct_left_keys, .{}, right_stats);
        } else {
            plan.strategy = join_model.chooseJoinExecutionStrategyWithoutStats(RightJoinQueryResult.StrategyUsed, join, supported_index_lookup);
        }
        estimateJoinPlanCosts(&plan, plan.strategy, left_rows, right_stats.row_count, right_stats.estimatedSizeBytes());
        return plan;
    };
    defer planning.release();
    try ctx.ensureExecutionDeadline();

    const left_table = planning.findTable(left_table_name);
    var left_stats: JoinTableStats = if (left_table) |table| table.stats else .{};
    if (!left_stats.hasAny()) {
        if (left_table) |table| if (ctx.localPlanningTableStats(table) catch null) |stats| {
            left_stats = stats;
        };
    }
    const right_table = planning.findTable(join.right_table);
    var right_stats = foreign_right_stats orelse if (right_table) |table| table.stats else JoinTableStats{};
    if (foreign_right_stats == null and !right_stats.hasAny()) {
        if (right_table) |table| if (ctx.localPlanningTableStats(table) catch null) |stats| {
            right_stats = stats;
        };
    }
    plan.used_stats = left_stats.hasAny() or right_stats.hasAny();

    if (join_model.resolveJoinStrategyHint(RightJoinQueryResult.StrategyUsed, join, supported_index_lookup)) |hint| {
        if (hint.shuffle_requested) {
            chooseStatefulShuffleStrategyOrForcedBroadcast(join, left_rows, right_stats.estimatedSizeBytes()).apply(&plan);
        } else {
            (StatefulJoinStrategyDecision{
                .strategy = hint.strategy,
                .forced_broadcast_fallback = hint.forced_broadcast_fallback,
            }).apply(&plan);
        }
        estimateJoinPlanCosts(&plan, plan.strategy, left_rows, right_stats.row_count, right_stats.estimatedSizeBytes());
        return plan;
    }

    if (!plan.used_stats) {
        plan.strategy = join_model.chooseJoinExecutionStrategyWithoutStats(RightJoinQueryResult.StrategyUsed, join, supported_index_lookup);
        estimateJoinPlanCosts(&plan, plan.strategy, left_rows, right_stats.row_count, right_stats.estimatedSizeBytes());
        return plan;
    }

    chooseJoinExecutionStrategyWithStats(&plan, join, supported_index_lookup, left_rows, distinct_left_keys, left_stats, right_stats);

    estimateJoinPlanCosts(&plan, plan.strategy, left_rows, right_stats.row_count, right_stats.estimatedSizeBytes());
    return plan;
}

fn executeRightJoinDistributedLookupQuery(
    ctx: JoinContext,
    alloc: std.mem.Allocator,
    source: table_reads.TableReadSource,
    join: SupportedJoinRequest,
    left_hits: []const std.json.Value,
) !?RightJoinQueryResult {
    if (join.right_filters != null or join.nested_join != null or !std.mem.eql(u8, join.right_field, "_id")) return null;

    var groups = (try DistributedRightJoinGroups.init(ctx, alloc, join.right_table, 1)) orelse return null;
    defer groups.deinit();

    var owned_hits = std.json.Array.init(alloc);
    defer {
        for (owned_hits.items) |*item| deinitJsonValue(alloc, item);
        owned_hits.deinit();
    }

    // Classify each left row once. Resolve all keys before dispatch so an
    // unsupported key falls back without performing a discarded partial join.
    const buckets = try partitionLookupJoinHits(ctx, alloc, groups, join.left_field, left_hits) orelse return null;
    defer {
        for (buckets) |*bucket| bucket.deinit();
        alloc.free(buckets);
    }
    var requests: std.ArrayListUnmanaged(query_api.OwnedQueryRequest) = .empty;
    defer {
        for (requests.items) |*request| request.deinit(alloc);
        requests.deinit(alloc);
    }
    var jobs: std.ArrayListUnmanaged(JoinReadJob) = .empty;
    defer jobs.deinit(alloc);
    for (groups.group_ids, buckets) |group_id, bucket| {
        if (bucket.items.len == 0) continue;
        try ctx.ensureExecutionDeadline();
        var query_value = try buildRightJoinQueryValue(alloc, join, bucket.items);
        defer deinitJsonValue(alloc, &query_value);
        var owned_req = try ctx.buildOwnedSearchRequest(alloc, join.right_table, query_value);
        requests.append(alloc, owned_req) catch |err| {
            owned_req.deinit(alloc);
            return err;
        };
        try jobs.append(alloc, .{ .group_id = group_id, .req = owned_req.req });
    }
    const groups_queried = jobs.items.len;
    if (groups_queried == 0) return null;
    if (!try appendJoinReadJobs(ctx, alloc, source, join.right_table, jobs.items, &owned_hits)) return null;
    const owned_slice = try owned_hits.toOwnedSlice();
    return .{
        .owned_hits = owned_slice,
        .hits = owned_slice,
        .strategy_used = .index_lookup,
        .distributed_execution = true,
        .groups_queried = groups_queried,
    };
}

fn executeRightJoinDistributedBroadcastQuery(
    ctx: JoinContext,
    alloc: std.mem.Allocator,
    source: table_reads.TableReadSource,
    join: SupportedJoinRequest,
    left_hits: []const std.json.Value,
) !?RightJoinQueryResult {
    if (join.nested_join != null) return null;
    const explicit_right_limit = join.right_filters != null and join.right_filters.?.limit != null;
    if (explicit_right_limit) return null;

    var groups = (try DistributedRightJoinGroups.init(ctx, alloc, join.right_table, 2)) orelse return null;
    defer groups.deinit();

    var query_value = try buildRightJoinQueryValue(alloc, join, left_hits);
    defer deinitJsonValue(alloc, &query_value);
    var owned_req = try ctx.buildOwnedSearchRequest(alloc, join.right_table, query_value);
    defer owned_req.deinit(alloc);
    if (join.worker_read) |read| try read.attach(join.right_table, &owned_req.req);

    var owned_hits = std.json.Array.init(alloc);
    defer {
        for (owned_hits.items) |*item| deinitJsonValue(alloc, item);
        owned_hits.deinit();
    }

    const groups_queried = try appendJoinHitsAcrossGroups(
        ctx,
        alloc,
        source,
        groups.group_ids,
        join.right_table,
        owned_req.req,
        &owned_hits,
    ) orelse return null;

    const owned_slice = try owned_hits.toOwnedSlice();
    return .{
        .owned_hits = owned_slice,
        .hits = owned_slice,
        .strategy_used = .broadcast,
        .distributed_execution = true,
        .groups_queried = groups_queried,
    };
}

const LocalShufflePartitionContext = struct {
    ctx: JoinContext,
    job_store: *JoinJobStore,
    source: table_reads.TableReadSource,
    join: SupportedJoinRequest,
    foreign_sources: foreign_mod.PostgresSourceMap,
};

const DistributedShufflePartitionContext = struct {
    ctx: JoinContext,
    source: table_reads.TableReadSource,
    join: SupportedJoinRequest,
    group_ids: []const u64,
};

fn appendRightJoinShufflePartitions(
    alloc: std.mem.Allocator,
    left_hits: []const std.json.Value,
    left_field: []const u8,
    partition_count: usize,
    partition_context: anytype,
    hits: *std.json.Array,
    comptime append_partition_hits: fn (@TypeOf(partition_context), std.mem.Allocator, []const std.json.Value, *std.json.Array) anyerror!?usize,
) !?usize {
    var accumulated: usize = 0;
    for (0..partition_count) |partition_index| {
        const partition_left_hits = try collectLeftHitsForJoinPartitionAlloc(
            alloc,
            left_hits,
            left_field,
            partition_index,
            partition_count,
        );
        defer if (partition_left_hits.len > 0) alloc.free(partition_left_hits);
        if (partition_left_hits.len == 0) continue;
        accumulated += (try append_partition_hits(partition_context, alloc, partition_left_hits, hits)) orelse return null;
    }
    return accumulated;
}

fn appendLocalShufflePartitionHits(
    partition_context: LocalShufflePartitionContext,
    alloc: std.mem.Allocator,
    partition_left_hits: []const std.json.Value,
    hits: *std.json.Array,
) !?usize {
    const nested_foreign_leaf_join = joinUsesNestedForeignLeafLocalFallback(partition_context.join, partition_context.foreign_sources);
    if (try executeNestedForeignLeafLookupFallback(
        partition_context.ctx,
        partition_context.job_store,
        alloc,
        partition_context.source,
        partition_context.join,
        partition_left_hits,
        partition_context.foreign_sources,
    )) |base_result_val| {
        var base_result = base_result_val;
        defer base_result.deinit(alloc);
        try appendClonedJsonHitsToArray(alloc, hits, base_result.hits);
        return 0;
    }

    var query_arena = std.heap.ArenaAllocator.init(alloc);
    defer query_arena.deinit();
    var query_value = try buildLocalRightJoinQuery(query_arena.allocator(), partition_context.join, partition_left_hits, partition_context.foreign_sources, nested_foreign_leaf_join);
    var loaded = try loadRightJoinQueryAlloc(
        partition_context.ctx,
        partition_context.job_store,
        alloc,
        partition_context.source,
        partition_context.join,
        &query_value,
        nested_foreign_leaf_join,
        partition_context.foreign_sources,
    );
    defer loaded.deinit();
    try appendClonedJsonHitsToArray(alloc, hits, loaded.hits);
    return 0;
}

fn appendDistributedShufflePartitionHits(
    partition_context: DistributedShufflePartitionContext,
    alloc: std.mem.Allocator,
    partition_left_hits: []const std.json.Value,
    hits: *std.json.Array,
) !?usize {
    var query_value = try buildRightJoinQueryValue(alloc, partition_context.join, partition_left_hits);
    defer deinitJsonValue(alloc, &query_value);
    var owned_req = try partition_context.ctx.buildOwnedSearchRequest(alloc, partition_context.join.right_table, query_value);
    defer owned_req.deinit(alloc);
    return try appendJoinHitsAcrossGroups(
        partition_context.ctx,
        alloc,
        partition_context.source,
        partition_context.group_ids,
        partition_context.join.right_table,
        owned_req.req,
        hits,
    );
}

fn executeRightJoinShuffleQuery(
    ctx: JoinContext,
    job_store: *JoinJobStore,
    alloc: std.mem.Allocator,
    source: table_reads.TableReadSource,
    join: SupportedJoinRequest,
    left_hits: []const std.json.Value,
    plan: PlannedJoinExecution,
    foreign_sources: foreign_mod.PostgresSourceMap,
) !RightJoinQueryResult {
    const partition_count = @max(@as(usize, 1), plan.shuffle_partitions);
    var owned_hits = std.json.Array.init(alloc);
    errdefer {
        for (owned_hits.items) |*item| deinitJsonValue(alloc, item);
        owned_hits.deinit();
    }

    _ = (try appendRightJoinShufflePartitions(
        alloc,
        left_hits,
        join.left_field,
        partition_count,
        LocalShufflePartitionContext{
            .ctx = ctx,
            .job_store = job_store,
            .source = source,
            .join = join,
            .foreign_sources = foreign_sources,
        },
        &owned_hits,
        appendLocalShufflePartitionHits,
    )).?;

    const owned_slice = try owned_hits.toOwnedSlice();
    return .{
        .owned_hits = owned_slice,
        .hits = owned_slice,
        .strategy_used = .shuffle,
    };
}

fn executeRightJoinDistributedShuffleQuery(
    ctx: JoinContext,
    alloc: std.mem.Allocator,
    source: table_reads.TableReadSource,
    join: SupportedJoinRequest,
    left_hits: []const std.json.Value,
    plan: PlannedJoinExecution,
) !?RightJoinQueryResult {
    if (join.nested_join != null) return null;
    const explicit_right_limit = join.right_filters != null and join.right_filters.?.limit != null;
    if (explicit_right_limit) return null;

    var groups = (try DistributedRightJoinGroups.init(ctx, alloc, join.right_table, 2)) orelse return null;
    defer groups.deinit();

    const partition_count = @max(@as(usize, 1), plan.shuffle_partitions);
    var owned_hits = std.json.Array.init(alloc);
    errdefer {
        for (owned_hits.items) |*item| deinitJsonValue(alloc, item);
        owned_hits.deinit();
    }

    const groups_queried = (try appendRightJoinShufflePartitions(
        alloc,
        left_hits,
        join.left_field,
        partition_count,
        DistributedShufflePartitionContext{
            .ctx = ctx,
            .source = source,
            .join = join,
            .group_ids = groups.group_ids,
        },
        &owned_hits,
        appendDistributedShufflePartitionHits,
    )) orelse return null;

    const owned_slice = try owned_hits.toOwnedSlice();
    return .{
        .owned_hits = owned_slice,
        .hits = owned_slice,
        .strategy_used = .shuffle,
        .distributed_execution = true,
        .groups_queried = groups_queried,
    };
}

fn executeNestedForeignLeafLookupFallback(
    ctx: JoinContext,
    job_store: *JoinJobStore,
    alloc: std.mem.Allocator,
    source: table_reads.TableReadSource,
    join: SupportedJoinRequest,
    left_hits: []const std.json.Value,
    foreign_sources: foreign_mod.PostgresSourceMap,
) !?RightJoinQueryResult {
    if (!joinUsesNestedForeignLeafLocalFallback(join, foreign_sources)) return null;
    if (join.right_filters != null or !std.mem.eql(u8, join.right_field, "_id")) return null;

    var base_join = join;
    base_join.nested_join = null;
    var result = executeRightJoinLookupQuery(ctx, alloc, source, base_join, left_hits) catch |err| {
        std.log.err("nested foreign leaf lookup failed table={s} err={}", .{ join.right_table, err });
        return err;
    };
    errdefer result.deinit(alloc);
    applyNestedJoinToRightHits(ctx, job_store, alloc, source, join.right_table, alloc, result.owned_hits, join.nested_join.?, foreign_sources) catch |err| {
        std.log.err("nested foreign leaf join fallback failed table={s} nested={s} err={}", .{ join.right_table, join.nested_join.?.right_table, err });
        return err;
    };
    return result;
}

fn loadRightJoinQueryAlloc(
    ctx: JoinContext,
    job_store: *JoinJobStore,
    alloc: std.mem.Allocator,
    source: table_reads.TableReadSource,
    join: SupportedJoinRequest,
    query_value: *std.json.Value,
    nested_foreign_leaf_join: bool,
    foreign_sources: foreign_mod.PostgresSourceMap,
) !LoadedRightJoinQuery {
    const explicit_limit = join.right_filters != null and join.right_filters.?.limit != null;
    var followup = false;
    while (true) {
        var parsed = try executeRightJoinQueryParsedAlloc(ctx, alloc, source, join, query_value.*, nested_foreign_leaf_join);
        errdefer parsed.deinit();
        const rows = try queryHitsArrayPtr(&parsed.value);
        const total = try queryExactTotalHits(parsed.value);
        if (!explicit_limit and rows.items.len < total) {
            if (followup) return error.DistributedQueryUnavailable;
            if (query_value.* != .object) return error.InternalFailure;
            const limit = query_value.object.getPtr("limit") orelse return error.InternalFailure;
            limit.* = .{ .integer = @intCast(total) };
            parsed.deinit();
            followup = true;
            continue;
        }
        if (nested_foreign_leaf_join) {
            try applyNestedJoinToRightHits(ctx, job_store, alloc, source, join.right_table, parsed.arena.allocator(), rows.items, join.nested_join.?, foreign_sources);
        }
        return .{ .parsed = parsed, .hits = rows.items };
    }
}

fn executeRightJoinQueryParsedAlloc(
    ctx: JoinContext,
    alloc: std.mem.Allocator,
    source: table_reads.TableReadSource,
    join: SupportedJoinRequest,
    query_value: std.json.Value,
    nested_foreign_leaf_join: bool,
) !std.json.Parsed(std.json.Value) {
    try ctx.ensureExecutionDeadline();
    const query_body = try stringifyJsonValueAlloc(alloc, query_value);
    defer alloc.free(query_body);

    const right_json = if (join.worker_read) |read| blk: {
        // An unmatched-row fallback still runs on behalf of the same
        // caller, even when the worker has no group-local route.
        var owned = try ctx.buildOwnedSearchRequest(alloc, join.right_table, query_value);
        defer owned.deinit(alloc);
        try read.attach(join.right_table, &owned.req);
        const result = (try source.query(alloc, join.right_table, owned.req, .read_index)) orelse return error.TableNotFound;
        break :blk result.json;
    } else if (join.nested_join != null and !nested_foreign_leaf_join)
        ctx.executeQueryDispatch(alloc, source, join.right_table, query_body, null) catch |err| {
            try ctx.ensureExecutionDeadline();
            if (err == error.Forbidden or err == error.CatalogGenerationChanged) return err;
            std.log.err("right join dispatch query failed table={s} err={}", .{ join.right_table, err });
            return err;
        }
    else blk: {
        const right_result = ctx.executePlainQuery(alloc, source, join.right_table, query_body, null) catch |err| {
            try ctx.ensureExecutionDeadline();
            if (err == error.Forbidden or err == error.CatalogGenerationChanged) return err;
            std.log.err("right join plain query failed table={s} err={}", .{ join.right_table, err });
            return err;
        };
        break :blk right_result.json;
    };
    defer alloc.free(right_json);

    try ctx.ensureExecutionDeadline();
    var parsed = ant_json.parseFromSlice(ant_json.Value, alloc, right_json, .{}) catch return error.InternalFailure;
    errdefer parsed.deinit();
    try ctx.ensureExecutionDeadline();
    return parsed;
}

fn applyNestedJoinToRightHits(
    ctx: JoinContext,
    job_store: *JoinJobStore,
    alloc: std.mem.Allocator,
    source: table_reads.TableReadSource,
    parent_table_name: []const u8,
    hit_allocator: std.mem.Allocator,
    right_hits: []std.json.Value,
    nested_join: *SupportedJoinRequest,
    foreign_sources: foreign_mod.PostgresSourceMap,
) anyerror!void {
    if (right_hits.len == 0) return;
    try ctx.ensureExecutionDeadline();
    const plan = try planSupportedJoinExecution(ctx, alloc, parent_table_name, nested_join.*, right_hits, foreign_sources);
    var nested_result = try executeSupportedRightJoinQuery(ctx, job_store, alloc, source, nested_join.*, right_hits, plan, foreign_sources);
    defer nested_result.deinit(alloc);
    try ctx.ensureExecutionDeadline();

    try mergeNestedRows(ctx, alloc, hit_allocator, right_hits, nested_join, nested_result.hits);
}

fn mergeNestedRows(ctx: JoinContext, alloc: std.mem.Allocator, hit_allocator: std.mem.Allocator, right_hits: []std.json.Value, nested_join: *SupportedJoinRequest, nested_hits: []const std.json.Value) !void {
    var equality_index: ?EqualityJoinIndex = if (nested_join.operator == .eq and nested_hits.len >= 16)
        try EqualityJoinIndex.init(alloc, nested_hits, nested_join.right_field, ctx.nativeExecutionDeadline(), ctx.cancellation)
    else
        null;
    defer if (equality_index) |*index| index.deinit(alloc);
    var deadline_poller: JoinDeadlinePoller = .{ .deadline_ns = ctx.nativeExecutionDeadline(), .cancellation = ctx.cancellation };
    for (right_hits) |*hit| {
        try deadline_poller.poll();
        const left_value = extractJoinValueFromHit(hit.*, nested_join.left_field) orelse continue;
        const matched_right = if (equality_index) |*index|
            if (EqualityJoinIndex.supports(left_value))
                if (index.lookupIndex(left_value)) |match_index| nested_hits[match_index] else null
            else
                try findFirstMatchingRightHitWithDeadline(nested_join.*, left_value, nested_hits, ctx.nativeExecutionDeadline(), ctx.cancellation)
        else
            try findFirstMatchingRightHitWithDeadline(nested_join.*, left_value, nested_hits, ctx.nativeExecutionDeadline(), ctx.cancellation);
        const effective_matched_right = matched_right orelse continue;
        const source_value = hit.object.getPtr("_source") orelse return error.InvalidQueryRequest;
        if (source_value.* != .object) return error.InvalidQueryRequest;
        try mergeRightHitIntoSource(hit_allocator, source_value, nested_join.*, effective_matched_right);
    }
    try ctx.ensureExecutionDeadline();
}

fn estimateForeignJoinTableStats(
    ctx: JoinContext,
    alloc: std.mem.Allocator,
    foreign_source: foreign_mod.PostgresConfig,
) !?JoinTableStats {
    try ctx.ensureExecutionDeadline();
    const registry = ctx.ensureForeignRegistry() catch return null;
    const source_config = foreign_source.toSourceConfig(alloc) catch return null;

    var source = registry.create(alloc, source_config) catch return null;
    defer source.deinit(alloc);

    const stats = source.statisticsWithDeadline(foreign_source.postgres_table, ctx.nativeExecutionDeadline()) catch |err| switch (err) {
        error.Timeout => return error.Timeout,
        else => return null,
    };
    return .{
        .row_count = @intCast(@max(stats.row_count, 0)),
        .size_bytes = @intCast(@max(stats.size_bytes, 0)),
        .row_count_known = true,
        .size_bytes_known = true,
    };
}

// ---------------------------------------------------------------------------
// Pure utility functions (no self/ctx/job_store)
// ---------------------------------------------------------------------------

pub fn freeSupportedJoinRequest(alloc: std.mem.Allocator, join: *const SupportedJoinRequest) void {
    var owned = join.*;
    owned.deinit(alloc);
}

pub fn joinUsesForeignSource(join: SupportedJoinRequest, foreign_sources: foreign_mod.PostgresSourceMap) bool {
    if (foreign_sources.contains(join.right_table)) return true;
    if (join.nested_join) |nested| return joinUsesForeignSource(nested.*, foreign_sources);
    return false;
}

pub fn parseSupportedJoinRequest(
    alloc: std.mem.Allocator,
    body: []const u8,
) !?ParsedSupportedJoinRequest {
    return try parseSupportedJoinRequestWithSecrets(alloc, body, null);
}

pub fn parseSupportedJoinRequestWithSecrets(
    alloc: std.mem.Allocator,
    body: []const u8,
    secret_store: ?*@import("antfly_local_sources").common_secrets.FileStore,
) !?ParsedSupportedJoinRequest {
    var parsed_request = metadata_server_openapi.server.parseQueryTableBody(alloc, body) catch return error.InvalidQueryRequest;
    defer parsed_request.deinit();
    const join = parsed_request.value.join orelse return null;
    var owned_join = try supportedJoinRequestFromOpenApi(alloc, join);
    errdefer owned_join.deinit(alloc);
    return .{
        .join = owned_join,
        .foreign_sources = foreign_sources_api.postgresSourceMapFromMetadataOpenApiResolvedWithSecrets(alloc, parsed_request.value.foreign_sources, secret_store) catch |err| switch (err) {
            error.UnsupportedSourceKind => return error.UnsupportedQueryRequest,
            else => return err,
        },
    };
}

pub fn parseSupportedJoinClauseObject(
    alloc: std.mem.Allocator,
    join_value: std.json.ArrayHashMap(std.json.Value),
) anyerror!SupportedJoinRequest {
    const encoded = try stringifyJsonValueAlloc(alloc, .{ .object = join_value.map });
    defer alloc.free(encoded);
    var parsed = record_reader.parseFromSlice(metadata_openapi.JoinClause, alloc, encoded, .{
        .ignore_unknown_fields = true,
    }) catch return error.InvalidQueryRequest;
    defer parsed.deinit();
    return try supportedJoinRequestFromOpenApi(alloc, parsed.value);
}

pub fn supportedJoinRequestFromOpenApi(
    alloc: std.mem.Allocator,
    join: metadata_openapi.JoinClause,
) !SupportedJoinRequest {
    if ((join.right_table == null) == (join.right_target == null) or join.on.left_field.len == 0 or join.on.right_field.len == 0) {
        return error.InvalidQueryRequest;
    }
    const catalog = @import("antfly_local_sources").system_catalog_domain;
    const target: catalog.Target = if (join.right_target) |target| .{
        .database = target.database orelse catalog.default_database_name,
        .namespace = target.namespace orelse catalog.default_namespace_name,
        .table = target.table,
    } else try catalog.Target.literal(join.right_table.?);
    try target.validate();
    const right_table = if (join.right_target != null) try target.resourceNameAlloc(alloc) else try alloc.dupe(u8, join.right_table.?);
    errdefer alloc.free(right_table);
    const left_field = try alloc.dupe(u8, join.on.left_field);
    errdefer alloc.free(left_field);
    const right_field = try alloc.dupe(u8, join.on.right_field);
    errdefer alloc.free(right_field);

    var right_filters = try supportedJoinFiltersFromOpenApi(alloc, join.right_filters);
    errdefer if (right_filters) |*filters| filters.deinit(alloc);
    const right_fields = try cloneFieldList(alloc, join.right_fields orelse &.{});
    errdefer freeFieldList(alloc, right_fields);
    const strategy_hint = if (join.strategy_hint) |hint|
        try alloc.dupe(u8, @tagName(hint))
    else
        null;
    errdefer if (strategy_hint) |value| alloc.free(value);

    var nested_join: ?*SupportedJoinRequest = null;
    errdefer if (nested_join) |nested| {
        nested.deinit(alloc);
        alloc.destroy(nested);
    };
    if (join.nested_join.valueOrNull()) |value| {
        const initialized_nested = blk: {
            const nested = try alloc.create(SupportedJoinRequest);
            errdefer alloc.destroy(nested);
            nested.* = try parseSupportedJoinClauseObject(alloc, value);
            break :blk nested;
        };
        nested_join = initialized_nested;
    }

    return .{
        .right_table = right_table,
        .join_type = switch (join.join_type orelse .inner) {
            .inner => .inner,
            .left => .left,
            .right => .right,
        },
        .left_field = left_field,
        .right_field = right_field,
        .right_filters = right_filters,
        .right_fields = right_fields,
        .strategy_hint = strategy_hint,
        .nested_join = nested_join,
        .operator = join.on.operator orelse .eq,
    };
}

fn supportedJoinFiltersFromOpenApi(
    alloc: std.mem.Allocator,
    filters: ?metadata_openapi.JoinFilters,
) !?SupportedJoinFilters {
    const value = filters orelse return null;
    const limit = if (value.limit) |n| std.math.cast(usize, n) orelse return error.InvalidQueryRequest else null;
    var scratch = std.heap.ArenaAllocator.init(alloc);
    defer scratch.deinit();
    const a = scratch.allocator();
    const legacy = if (value.filter_query) |query| try ant_json.parseFromSliceLeaky(ant_json.Value, a, query.bytes, .{}) else null;
    const structured = if (value.query) |query| try query_contract.joinMembershipFilter(a, query) else null;
    var filter_query: ?std.json.Value = if (structured) |filter|
        try combineFilterQueryValues(alloc, legacy, filter)
    else if (legacy) |filter|
        try cloneJsonValue(alloc, filter)
    else
        null;
    errdefer if (filter_query) |*owned| deinitJsonValue(alloc, owned);
    return .{
        .filter_query = filter_query,
        .filter_prefix = if (value.filter_prefix) |prefix| try alloc.dupe(u8, prefix) else null,
        .limit = limit,
    };
}

pub fn rewriteJoinedBaseQueryBodyAlloc(
    alloc: std.mem.Allocator,
    body: []const u8,
    join_left_field: []const u8,
) !JoinedBaseQueryRewrite {
    // A join rewrite is a wire-envelope transformation, not a typed request
    // reconstruction. Re-serializing the generated OpenAPI type materializes
    // absent nullable fields as explicit nulls; public query admission
    // intentionally distinguishes those states (notably for graph_queries).
    // Mutate the admitted JSON envelope so every unrelated presence bit is
    // preserved exactly.
    var parsed = try ant_json.parseFromSlice(ant_json.Value, alloc, body, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidQueryRequest;

    _ = parsed.value.object.orderedRemove("join");
    _ = parsed.value.object.orderedRemove("foreign_sources");
    const appended_left_field = try maybeAppendRequestedFieldValueAlloc(
        parsed.arena.allocator(),
        &parsed.value.object,
        join_left_field,
    );

    return .{
        .body = try stringifyJsonValueAlloc(alloc, parsed.value),
        .appended_left_field = appended_left_field,
    };
}

fn maybeAppendRequestedFieldValueAlloc(
    alloc: std.mem.Allocator,
    object: *std.json.ObjectMap,
    field_name: []const u8,
) !bool {
    if (std.mem.eql(u8, field_name, "_id")) return false;
    const fields = object.getPtr("fields") orelse return false;
    if (fields.* == .null) return false;
    if (fields.* != .array) return error.InvalidQueryRequest;
    for (fields.array.items) |field| {
        if (field != .string) return error.InvalidQueryRequest;
        if (std.mem.eql(u8, field.string, field_name)) return false;
    }
    try fields.array.append(.{ .string = try alloc.dupe(u8, field_name) });
    return true;
}

test "joined base rewrite preserves public envelope presence semantics" {
    const alloc = std.testing.allocator;
    const body =
        \\{"full_text_search":{"query":"body:order"},"fields":["product"],"limit":10,"join":{"right_table":"customers","on":{"left_field":"customer_id","right_field":"id"}},"foreign_sources":{"customers":{"type":"postgres","dsn":"postgres://db","postgres_table":"customers"}}}
    ;
    const rewrite = try rewriteJoinedBaseQueryBodyAlloc(alloc, body, "customer_id");
    defer alloc.free(rewrite.body);

    try std.testing.expect(rewrite.appended_left_field);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, rewrite.body, .{});
    defer parsed.deinit();
    try std.testing.expect(parsed.value == .object);
    try std.testing.expect(parsed.value.object.get("join") == null);
    try std.testing.expect(parsed.value.object.get("foreign_sources") == null);
    try std.testing.expect(parsed.value.object.get("graph_queries") == null);
    const fields = parsed.value.object.get("fields") orelse return error.TestExpectedEqual;
    try std.testing.expect(fields == .array);
    try std.testing.expectEqual(@as(usize, 2), fields.array.items.len);
    try std.testing.expectEqualStrings("product", fields.array.items[0].string);
    try std.testing.expectEqualStrings("customer_id", fields.array.items[1].string);
}

pub fn encodeJoinPartitionRequest(
    alloc: std.mem.Allocator,
    job_id: ?u64,
    join: SupportedJoinRequest,
    left_hits: []const std.json.Value,
    appended_left_field: bool,
    partition_index: usize,
    partition_count: usize,
    right_group_ids: []const u64,
    remaining_timeout_ms: ?u64,
) ![]u8 {
    var root = std.json.Value{ .object = std.json.ObjectMap.empty };
    defer deinitJsonValue(alloc, &root);
    try putTransportBudgetFields(alloc, &root.object, remaining_timeout_ms);
    if (job_id) |value| try putOwnedJsonU64Field(alloc, &root.object, "job_id", value);
    try putOwnedJsonField(alloc, &root.object, "join", try encodeSupportedJoinClauseValue(alloc, join));
    try putOwnedJsonField(alloc, &root.object, "appended_left_field", .{ .bool = appended_left_field });
    try putOwnedJsonField(alloc, &root.object, "partition_index", .{ .integer = @intCast(partition_index) });
    try putOwnedJsonField(alloc, &root.object, "partition_count", .{ .integer = @intCast(partition_count) });
    var hits_value = std.json.Value{ .array = std.json.Array.init(alloc) };
    errdefer deinitJsonValue(alloc, &hits_value);
    for (left_hits) |hit| {
        try hits_value.array.append(try cloneJsonValue(alloc, hit));
    }
    try putOwnedJsonField(alloc, &root.object, "left_hits", hits_value);
    var groups_value = std.json.Value{ .array = std.json.Array.init(alloc) };
    errdefer deinitJsonValue(alloc, &groups_value);
    for (right_group_ids) |group_id| {
        try groups_value.array.append(try jsonU64ValueAlloc(alloc, group_id));
    }
    try putOwnedJsonField(alloc, &root.object, "right_group_ids", groups_value);
    return try stringifyJsonValueAlloc(alloc, root);
}

fn putTransportBudgetFields(
    alloc: std.mem.Allocator,
    object: *std.json.ObjectMap,
    remaining_timeout_ms: ?u64,
) !void {
    const remaining_ms = remaining_timeout_ms orelse return;
    try putOwnedJsonU64Field(alloc, object, "remaining_timeout_ms", remaining_ms);
}

fn encodeJoinJobStateRequest(
    alloc: std.mem.Allocator,
    job_id: u64,
) ![]u8 {
    var root = std.json.Value{ .object = std.json.ObjectMap.empty };
    defer deinitJsonValue(alloc, &root);
    try putOwnedJsonU64Field(alloc, &root.object, "job_id", job_id);
    return try stringifyJsonValueAlloc(alloc, root);
}

pub fn parseJoinPartitionRequest(
    alloc: std.mem.Allocator,
    body: []const u8,
) !JoinPartitionRequest {
    var parsed = try record_reader.parseFromSlice(EncodedJoinPartitionRequest, alloc, body, .{
        .ignore_unknown_fields = true,
    });
    errdefer parsed.deinit();
    var clause = parsed.value.join;
    if (parsed.value.statement) |input| {
        const count = parsed.value.partition_count orelse return error.InvalidQueryRequest;
        const index = parsed.value.partition_index orelse return error.InvalidQueryRequest;
        if (clause.right_table != null or clause.worker_read != null or parsed.value.job_id != null or parsed.value.right_group_ids != null or
            body.len > StatementPartition.max_bytes or parsed.value.left_hits.len > StatementPartition.max_rows or
            input.right.len > StatementPartition.max_rows or count > StatementPartition.max_partitions or index >= count)
            return error.InvalidQueryRequest;
        for ([_][]const std.json.Value{ parsed.value.left_hits, input.right }) |rows| {
            for (rows) |row| if (row != .object or (row.object.get("_source") orelse return error.InvalidQueryRequest) != .object)
                return error.InvalidQueryRequest;
        }
        for (input.left_fields) |field| if (field != .string) return error.InvalidQueryRequest;
        clause.right_table = input.table;
    }
    return .{
        .statement = parsed.value.statement,
        .job_id = parsed.value.job_id,
        .join = try workerJoinFromWire(alloc, clause),
        .left_hits = parsed.value.left_hits,
        .appended_left_field = parsed.value.appended_left_field orelse false,
        .partition_index = if (parsed.value.partition_index) |value|
            std.math.cast(usize, value) orelse return error.InvalidQueryRequest
        else
            0,
        .partition_count = if (parsed.value.partition_count) |value|
            if (value == 0)
                return error.InvalidQueryRequest
            else
                std.math.cast(usize, value) orelse return error.InvalidQueryRequest
        else
            1,
        .right_group_ids = parsed.value.right_group_ids orelse &.{},
        .remaining_timeout_ms = parsed.value.remaining_timeout_ms,
        .parsed = parsed,
    };
}

fn encodeJoinRowsRequest(
    alloc: std.mem.Allocator,
    job_id: ?u64,
    join: SupportedJoinRequest,
    partition_index: usize,
    partition_count: usize,
    remaining_timeout_ms: ?u64,
) ![]u8 {
    var root = std.json.Value{ .object = std.json.ObjectMap.empty };
    defer deinitJsonValue(alloc, &root);
    try putTransportBudgetFields(alloc, &root.object, remaining_timeout_ms);
    if (job_id) |value| try putOwnedJsonU64Field(alloc, &root.object, "job_id", value);
    try putOwnedJsonField(alloc, &root.object, "join", try encodeSupportedJoinClauseValue(alloc, join));
    try putOwnedJsonField(alloc, &root.object, "partition_index", .{ .integer = @intCast(partition_index) });
    try putOwnedJsonField(alloc, &root.object, "partition_count", .{ .integer = @intCast(partition_count) });
    return try stringifyJsonValueAlloc(alloc, root);
}

fn encodeJoinUnmatchedRequest(
    alloc: std.mem.Allocator,
    join: SupportedJoinRequest,
    left_hit_count: usize,
    left_fields: []const []const u8,
    appended_left_field: bool,
    matched_right_ids: []const []const u8,
    remaining_timeout_ms: ?u64,
) ![]u8 {
    var root = std.json.Value{ .object = std.json.ObjectMap.empty };
    defer deinitJsonValue(alloc, &root);
    try putTransportBudgetFields(alloc, &root.object, remaining_timeout_ms);
    try putOwnedJsonField(alloc, &root.object, "join", try encodeSupportedJoinClauseValue(alloc, join));
    try putOwnedJsonField(alloc, &root.object, "appended_left_field", .{ .bool = appended_left_field });
    try putOwnedJsonField(alloc, &root.object, "left_hit_count", .{ .integer = @intCast(left_hit_count) });

    var left_fields_value = std.json.Value{ .array = std.json.Array.init(alloc) };
    errdefer deinitJsonValue(alloc, &left_fields_value);
    for (left_fields) |field| try left_fields_value.array.append(.{ .string = try alloc.dupe(u8, field) });
    try putOwnedJsonField(alloc, &root.object, "left_fields", left_fields_value);

    var matched_ids_value = std.json.Value{ .array = std.json.Array.init(alloc) };
    errdefer deinitJsonValue(alloc, &matched_ids_value);
    for (matched_right_ids) |matched_id| try matched_ids_value.array.append(.{ .string = try alloc.dupe(u8, matched_id) });
    try putOwnedJsonField(alloc, &root.object, "matched_right_ids", matched_ids_value);

    return try stringifyJsonValueAlloc(alloc, root);
}

pub fn encodeJoinFinalizeRequest(
    alloc: std.mem.Allocator,
    job_id: u64,
    handoff_owner_group_id: ?u64,
    join: SupportedJoinRequest,
    left_hits: []const std.json.Value,
    left_fields: []const std.json.Value,
    appended_left_field: bool,
    shuffle_partitions: usize,
    remaining_timeout_ms: ?u64,
) ![]u8 {
    var root = std.json.Value{ .object = std.json.ObjectMap.empty };
    defer deinitJsonValue(alloc, &root);
    try putTransportBudgetFields(alloc, &root.object, remaining_timeout_ms);
    try putOwnedJsonU64Field(alloc, &root.object, "job_id", job_id);
    if (handoff_owner_group_id) |value| try putOwnedJsonField(alloc, &root.object, "handoff_owner_group_id", .{ .integer = @intCast(value) });
    try putOwnedJsonField(alloc, &root.object, "join", try encodeSupportedJoinClauseValue(alloc, join));
    try putOwnedJsonField(alloc, &root.object, "appended_left_field", .{ .bool = appended_left_field });
    try putOwnedJsonField(alloc, &root.object, "shuffle_partitions", .{ .integer = @intCast(shuffle_partitions) });
    var hits_value = std.json.Value{ .array = std.json.Array.init(alloc) };
    errdefer deinitJsonValue(alloc, &hits_value);
    for (left_hits) |hit| {
        try hits_value.array.append(try cloneJsonValue(alloc, hit));
    }
    try putOwnedJsonField(alloc, &root.object, "left_hits", hits_value);
    var left_fields_value = std.json.Value{ .array = std.json.Array.init(alloc) };
    errdefer deinitJsonValue(alloc, &left_fields_value);
    for (left_fields) |field| {
        try left_fields_value.array.append(try cloneJsonValue(alloc, field));
    }
    try putOwnedJsonField(alloc, &root.object, "left_fields", left_fields_value);
    return try stringifyJsonValueAlloc(alloc, root);
}

pub fn parseJoinRowsRequest(
    alloc: std.mem.Allocator,
    body: []const u8,
) !JoinRowsRequest {
    var parsed = try record_reader.parseFromSlice(EncodedJoinRowsRequest, alloc, body, .{
        .ignore_unknown_fields = true,
    });
    errdefer parsed.deinit();
    return .{
        .job_id = parsed.value.job_id,
        .join = try workerJoinFromWire(alloc, parsed.value.join),
        .partition_index = if (parsed.value.partition_index) |value|
            std.math.cast(usize, value) orelse return error.InvalidQueryRequest
        else
            0,
        .partition_count = if (parsed.value.partition_count) |value|
            if (value == 0)
                return error.InvalidQueryRequest
            else
                std.math.cast(usize, value) orelse return error.InvalidQueryRequest
        else
            1,
        .remaining_timeout_ms = parsed.value.remaining_timeout_ms,
        .parsed = parsed,
    };
}

pub fn parseJoinUnmatchedRequest(
    alloc: std.mem.Allocator,
    body: []const u8,
) !JoinUnmatchedRequest {
    var parsed = try record_reader.parseFromSlice(EncodedJoinUnmatchedRequest, alloc, body, .{
        .ignore_unknown_fields = true,
    });
    errdefer parsed.deinit();
    return .{
        .join = try workerJoinFromWire(alloc, parsed.value.join),
        .left_hit_count = if (parsed.value.left_hit_count) |value|
            std.math.cast(usize, value) orelse return error.InvalidQueryRequest
        else
            0,
        .left_fields = parsed.value.left_fields orelse &.{},
        .appended_left_field = parsed.value.appended_left_field orelse false,
        .matched_right_ids = parsed.value.matched_right_ids orelse &.{},
        .remaining_timeout_ms = parsed.value.remaining_timeout_ms,
        .parsed = parsed,
    };
}

pub fn parseJoinFinalizeRequest(
    alloc: std.mem.Allocator,
    body: []const u8,
) !JoinFinalizeRequest {
    var parsed = try record_reader.parseFromSlice(EncodedJoinFinalizeRequest, alloc, body, .{
        .ignore_unknown_fields = true,
    });
    errdefer parsed.deinit();
    return .{
        .job_id = parsed.value.job_id,
        .handoff_owner_group_id = parsed.value.handoff_owner_group_id,
        .join = try workerJoinFromWire(alloc, parsed.value.join),
        .left_hits = parsed.value.left_hits,
        .left_fields = parsed.value.left_fields orelse &.{},
        .appended_left_field = parsed.value.appended_left_field orelse false,
        .shuffle_partitions = if (parsed.value.shuffle_partitions) |value|
            if (value == 0)
                return error.InvalidQueryRequest
            else
                std.math.cast(usize, value) orelse return error.InvalidQueryRequest
        else
            1,
        .remaining_timeout_ms = parsed.value.remaining_timeout_ms,
        .parsed = parsed,
    };
}

fn parseJoinJobStateRequest(
    alloc: std.mem.Allocator,
    body: []const u8,
) !u64 {
    var parsed = try record_reader.parseFromSlice(EncodedJoinJobStateRequest, alloc, body, .{
        .ignore_unknown_fields = true,
    });
    defer parsed.deinit();
    return parsed.value.job_id;
}

pub fn encodeJoinRowsResponse(
    alloc: std.mem.Allocator,
    hits: []const std.json.Value,
) ![]u8 {
    var root = std.json.Value{ .object = std.json.ObjectMap.empty };
    defer deinitJsonValue(alloc, &root);
    var hits_value = std.json.Value{ .array = std.json.Array.init(alloc) };
    errdefer deinitJsonValue(alloc, &hits_value);
    for (hits) |hit| {
        try hits_value.array.append(try cloneJsonValue(alloc, hit));
    }
    try putOwnedJsonField(alloc, &root.object, "hits", hits_value);
    return try stringifyJsonValueAlloc(alloc, root);
}

pub fn encodeJoinUnmatchedResponse(
    alloc: std.mem.Allocator,
    hits: []const std.json.Value,
    right_rows_scanned: u64,
) ![]u8 {
    var root = std.json.Value{ .object = std.json.ObjectMap.empty };
    defer deinitJsonValue(alloc, &root);
    var hits_value = std.json.Value{ .array = std.json.Array.init(alloc) };
    errdefer deinitJsonValue(alloc, &hits_value);
    for (hits) |hit| try hits_value.array.append(try cloneJsonValue(alloc, hit));
    try putOwnedJsonField(alloc, &root.object, "hits", hits_value);
    try putOwnedJsonField(alloc, &root.object, "right_rows_scanned", .{ .integer = @intCast(right_rows_scanned) });
    return try stringifyJsonValueAlloc(alloc, root);
}

pub fn encodeJoinJobState(alloc: std.mem.Allocator, job_id: u64, state: JoinShuffleJobState) ![]u8 {
    var out: std.Io.Writer.Allocating = .init(alloc);
    defer out.deinit();
    try std.json.Stringify.value(EncodedJoinJobState{
        .job_id = job_id,
        .owner_group_id = state.owner_group_id,
        .phase = phaseString(state.phase),
        .total_partitions = state.total_partitions,
        .completed_partitions = state.completed_partitions,
        .next_partition_index = state.next_partition_index,
        .worker_retries = state.worker_retries,
        .finalizer_retries = state.finalizer_retries,
        .coordinator_finalized = state.coordinator_finalized,
        .last_updated_at_millis = state.last_updated_at_millis,
        .expires_at_millis = state.expires_at_millis,
        .last_error = state.last_error,
        .partial_response = state.partial_response,
        .cached_response = state.cached_response,
    }, .{}, &out.writer);
    return try out.toOwnedSlice();
}

fn parseJoinJobState(alloc: std.mem.Allocator, body: []const u8) !JoinShuffleJobState {
    var parsed = try record_reader.parseFromSlice(EncodedJoinJobState, alloc, body, .{
        .ignore_unknown_fields = true,
    });
    defer parsed.deinit();
    const last_error = if (parsed.value.last_error) |value| try alloc.dupe(u8, value) else null;
    errdefer if (last_error) |value| alloc.free(value);
    const partial_response = if (parsed.value.partial_response) |value| try alloc.dupe(u8, value) else null;
    errdefer if (partial_response) |value| alloc.free(value);
    const cached_response = if (parsed.value.cached_response) |value| try alloc.dupe(u8, value) else null;
    errdefer if (cached_response) |value| alloc.free(value);
    return .{
        .owner_group_id = parsed.value.owner_group_id,
        .phase = try phaseFromString(parsed.value.phase),
        .total_partitions = std.math.cast(usize, parsed.value.total_partitions) orelse return error.InvalidQueryRequest,
        .completed_partitions = std.math.cast(usize, parsed.value.completed_partitions) orelse return error.InvalidQueryRequest,
        .next_partition_index = if (parsed.value.next_partition_index) |value|
            std.math.cast(usize, value) orelse return error.InvalidQueryRequest
        else
            0,
        .worker_retries = std.math.cast(usize, parsed.value.worker_retries) orelse return error.InvalidQueryRequest,
        .finalizer_retries = std.math.cast(usize, parsed.value.finalizer_retries) orelse return error.InvalidQueryRequest,
        .coordinator_finalized = parsed.value.coordinator_finalized,
        .last_updated_at_millis = parsed.value.last_updated_at_millis,
        .expires_at_millis = parsed.value.expires_at_millis,
        .last_error = last_error,
        .partial_response = partial_response,
        .cached_response = cached_response,
    };
}

// -- query helpers --

pub fn queryHitsArrayPtr(root: *std.json.Value) !*std.json.Array {
    return try join_model.queryHitsArrayPtr(root);
}

const QueryHitsTotal = struct {
    value: usize,
    relation: db_mod.types.TotalHitsRelation,
};

fn queryExactTotalHits(root: std.json.Value) !usize {
    const total = try queryHitsTotal(root);
    if (total.relation != .exact) return error.UnsupportedQueryRequest;
    return total.value;
}

fn queryHitsTotal(root: std.json.Value) !QueryHitsTotal {
    if (root != .object) return error.InvalidQueryRequest;
    const responses = root.object.get("responses") orelse return error.InvalidQueryRequest;
    if (responses != .array or responses.array.items.len == 0) return error.InvalidQueryRequest;
    const response = responses.array.items[0];
    if (response != .object) return error.InvalidQueryRequest;
    const hits = response.object.get("hits") orelse return error.InvalidQueryRequest;
    if (hits != .object) return error.InvalidQueryRequest;
    const total = hits.object.get("total") orelse return error.InvalidQueryRequest;
    if (total != .object) return error.InvalidQueryRequest;
    const value = total.object.get("value") orelse return error.InvalidQueryRequest;
    const relation = total.object.get("relation") orelse return error.InvalidQueryRequest;
    if (value != .integer or value.integer < 0) return error.InvalidQueryRequest;
    if (relation != .string) return error.InvalidQueryRequest;
    return .{
        .value = @intCast(value.integer),
        .relation = try query_contract.parseTotalHitsRelation(relation.string),
    };
}

pub fn extractJoinValueFromHit(hit: std.json.Value, field_name: []const u8) ?std.json.Value {
    if (hit != .object) return null;
    if (std.mem.eql(u8, field_name, "_id")) return hit.object.get("_id");
    const source = hit.object.get("_source") orelse return null;
    return extractJsonPathValue(source, field_name);
}

pub fn extractJsonPathValue(value: std.json.Value, path: []const u8) ?std.json.Value {
    return json_helpers.extractJsonPathValue(value, path);
}

// -- join merge/apply helpers --

const JoinDeadlinePoller = struct {
    deadline_ns: ?u64,
    cancellation: ?CancellationToken = null,
    work_until_check: u8 = 1,

    fn poll(self: *@This()) !void {
        self.work_until_check -|= 1;
        if (self.work_until_check != 0) return;
        self.work_until_check = 64;
        if (self.cancellation) |value| {
            if (value.isCancelled()) return error.Cancelled;
        }
        const deadline_ns = self.deadline_ns orelse return;
        if (platform_time.monotonicNs() >= deadline_ns) return error.Timeout;
    }
};

/// A borrowed-key index of the first right-side row for each scalar equality
/// key. Join input owns the key storage for the index lifetime.
const EqualityJoinIndex = struct {
    strings: std.StringHashMapUnmanaged(usize) = .{},
    number_strings: std.StringHashMapUnmanaged(usize) = .{},
    integers: std.AutoHashMapUnmanaged(i64, usize) = .{},
    floats: std.AutoHashMapUnmanaged(u64, usize) = .{},
    bools: [2]?usize = .{ null, null },
    null_index: ?usize = null,

    fn init(
        alloc: std.mem.Allocator,
        hits: []const std.json.Value,
        field_name: []const u8,
        deadline_ns: ?u64,
        cancellation: ?CancellationToken,
    ) !EqualityJoinIndex {
        var out: EqualityJoinIndex = .{};
        errdefer out.deinit(alloc);
        var poller: JoinDeadlinePoller = .{ .deadline_ns = deadline_ns, .cancellation = cancellation };
        for (hits, 0..) |hit, index| {
            try poller.poll();
            const value = extractJoinValueFromHit(hit, field_name) orelse continue;
            switch (value) {
                .null => if (out.null_index == null) {
                    out.null_index = index;
                },
                .bool => |item| if (out.bools[@intFromBool(item)] == null) {
                    out.bools[@intFromBool(item)] = index;
                },
                .integer => |item| {
                    const result = try out.integers.getOrPut(alloc, item);
                    if (!result.found_existing) result.value_ptr.* = index;
                },
                .float => |item| {
                    if (std.math.isNan(item)) continue;
                    const bits: u64 = if (item == 0) 0 else @bitCast(item);
                    const result = try out.floats.getOrPut(alloc, bits);
                    if (!result.found_existing) result.value_ptr.* = index;
                },
                .number_string => |item| {
                    const result = try out.number_strings.getOrPut(alloc, item);
                    if (!result.found_existing) result.value_ptr.* = index;
                },
                .string => |item| {
                    const result = try out.strings.getOrPut(alloc, item);
                    if (!result.found_existing) result.value_ptr.* = index;
                },
                .array, .object => {},
            }
        }
        return out;
    }

    pub fn deinit(self: *EqualityJoinIndex, alloc: std.mem.Allocator) void {
        self.strings.deinit(alloc);
        self.number_strings.deinit(alloc);
        self.integers.deinit(alloc);
        self.floats.deinit(alloc);
        self.* = undefined;
    }

    fn lookupIndex(self: *const EqualityJoinIndex, value: std.json.Value) ?usize {
        return switch (value) {
            .null => self.null_index,
            .bool => |item| self.bools[@intFromBool(item)],
            .integer => |item| self.integers.get(item),
            .float => |item| self.floats.get(if (item == 0) 0 else @as(u64, @bitCast(item))),
            .number_string => |item| self.number_strings.get(item),
            .string => |item| self.strings.get(item),
            .array, .object => null,
        };
    }

    fn supports(value: std.json.Value) bool {
        return switch (value) {
            .array, .object => false,
            // JSON values constructed from database rows may carry NaN even
            // though wire JSON cannot. NaN is never equal under the canonical
            // comparator, so a bit-pattern hash lookup would be incorrect.
            .float => |item| !std.math.isNan(item),
            else => true,
        };
    }
};

pub fn applyJoinedRightHitsToResponse(
    alloc: std.mem.Allocator,
    root: *std.json.Value,
    left_hits: []const std.json.Value,
    join: SupportedJoinRequest,
    right_hits: []const std.json.Value,
    requested_left_fields: anytype,
    appended_left_field: bool,
) !JoinedQueryStats {
    return try applyJoinedRightHitsToResponseWithDeadline(
        null,
        null,
        alloc,
        root,
        left_hits,
        join,
        right_hits,
        requested_left_fields,
        appended_left_field,
    );
}

pub fn applyJoinedRightHitsToResponseWithContext(
    ctx: JoinContext,
    alloc: std.mem.Allocator,
    root: *std.json.Value,
    left_hits: []const std.json.Value,
    join: SupportedJoinRequest,
    right_hits: []const std.json.Value,
    requested_left_fields: anytype,
    appended_left_field: bool,
) !JoinedQueryStats {
    return try applyJoinedRightHitsToResponseWithDeadline(
        ctx.nativeExecutionDeadline(),
        ctx.cancellation,
        alloc,
        root,
        left_hits,
        join,
        right_hits,
        requested_left_fields,
        appended_left_field,
    );
}

fn applyJoinedRightHitsToResponseWithDeadline(
    deadline_ns: ?u64,
    cancellation: ?CancellationToken,
    alloc: std.mem.Allocator,
    root: *std.json.Value,
    left_hits: []const std.json.Value,
    join: SupportedJoinRequest,
    right_hits: []const std.json.Value,
    requested_left_fields: anytype,
    appended_left_field: bool,
) !JoinedQueryStats {
    var merged = try mergeJoinedRightHitsAllocWithDeadline(
        deadline_ns,
        cancellation,
        alloc,
        left_hits,
        join,
        right_hits,
        requested_left_fields,
        appended_left_field,
    );
    defer merged.deinit(alloc);
    try join_model.applyJoinShellToResponse(alloc, root, merged);
    return merged.stats;
}

pub fn mergeJoinedRightHitsAlloc(
    alloc: std.mem.Allocator,
    left_hits: []const std.json.Value,
    join: SupportedJoinRequest,
    right_hits: []const std.json.Value,
    requested_left_fields: anytype,
    appended_left_field: bool,
) !JoinedRightMergeResult {
    return try mergeJoinedRightHitsAllocWithDeadline(
        null,
        null,
        alloc,
        left_hits,
        join,
        right_hits,
        requested_left_fields,
        appended_left_field,
    );
}

fn mergeJoinedRightHitsAllocWithContext(
    ctx: JoinContext,
    alloc: std.mem.Allocator,
    left_hits: []const std.json.Value,
    join: SupportedJoinRequest,
    right_hits: []const std.json.Value,
    requested_left_fields: anytype,
    appended_left_field: bool,
) !JoinedRightMergeResult {
    return try mergeJoinedRightHitsAllocWithDeadline(
        ctx.nativeExecutionDeadline(),
        ctx.cancellation,
        alloc,
        left_hits,
        join,
        right_hits,
        requested_left_fields,
        appended_left_field,
    );
}

fn mergeJoinedRightHitsAllocWithDeadline(
    deadline_ns: ?u64,
    cancellation: ?CancellationToken,
    alloc: std.mem.Allocator,
    left_hits: []const std.json.Value,
    join: SupportedJoinRequest,
    right_hits: []const std.json.Value,
    requested_left_fields: anytype,
    appended_left_field: bool,
) !JoinedRightMergeResult {
    var stats: JoinedQueryStats = .{
        .left_rows_scanned = @intCast(left_hits.len),
        .right_rows_scanned = @intCast(right_hits.len),
    };
    var matched_right_ids = std.StringHashMapUnmanaged(void){};
    defer matched_right_ids.deinit(alloc);

    var joined_hits = std.json.Array.init(alloc);
    errdefer {
        for (joined_hits.items) |*item| deinitJsonValue(alloc, item);
        joined_hits.deinit();
    }

    var equality_index: ?EqualityJoinIndex = if (join.operator == .eq and right_hits.len >= 16)
        try EqualityJoinIndex.init(alloc, right_hits, join.right_field, deadline_ns, cancellation)
    else
        null;
    defer if (equality_index) |*index| index.deinit(alloc);
    var poller: JoinDeadlinePoller = .{ .deadline_ns = deadline_ns, .cancellation = cancellation };

    for (left_hits) |hit_value| {
        try poller.poll();
        var joined_hit = try cloneJsonValue(alloc, hit_value);
        errdefer deinitJsonValue(alloc, &joined_hit);
        const source_value = joined_hit.object.getPtr("_source") orelse return error.InvalidQueryRequest;
        if (source_value.* != .object) return error.InvalidQueryRequest;
        if (appended_left_field) removeFieldFromSourceObject(alloc, source_value, join.left_field);

        const left_value = extractJoinValueFromHit(hit_value, join.left_field) orelse {
            stats.rows_unmatched_left += 1;
            if (join.join_type == .left) {
                try joined_hits.append(joined_hit);
            } else {
                deinitJsonValue(alloc, &joined_hit);
            }
            continue;
        };
        const matched_right = if (equality_index) |*index|
            if (EqualityJoinIndex.supports(left_value))
                if (index.lookupIndex(left_value)) |match_index| right_hits[match_index] else null
            else
                try findFirstMatchingRightHitWithDeadline(join, left_value, right_hits, deadline_ns, cancellation)
        else
            try findFirstMatchingRightHitWithDeadline(join, left_value, right_hits, deadline_ns, cancellation);
        const effective_matched_right = matched_right orelse {
            stats.rows_unmatched_left += 1;
            if (join.join_type == .left) {
                try joined_hits.append(joined_hit);
            } else {
                deinitJsonValue(alloc, &joined_hit);
            }
            continue;
        };

        try mergeRightHitIntoSource(alloc, source_value, join, effective_matched_right);
        if (join_model.rightHitIdentityKey(effective_matched_right)) |matched_id| {
            try matched_right_ids.put(alloc, matched_id, {});
        }
        try joined_hits.append(joined_hit);
        stats.rows_matched += 1;
    }

    if (join.join_type == .right) {
        for (right_hits) |right_hit| {
            try poller.poll();
            const right_id = join_model.rightHitIdentityKey(right_hit) orelse continue;
            if (matched_right_ids.contains(right_id)) continue;
            var unmatched_hit = try join_model.buildUnmatchedRightJoinHitAlloc(
                alloc,
                right_hit,
                join,
                requested_left_fields,
                appended_left_field,
            );
            errdefer deinitJsonValue(alloc, &unmatched_hit);
            try joined_hits.append(unmatched_hit);
            stats.rows_unmatched_right += 1;
        }
    }

    return try join_model.adoptOwnedJoinShellAlloc(
        JoinedQueryStats,
        alloc,
        try joined_hits.toOwnedSlice(),
        stats,
        &matched_right_ids,
    );
}

// -- profiling --

pub fn maybeAttachJoinProfile(
    alloc: std.mem.Allocator,
    root: *std.json.Value,
    stats: JoinedQueryStats,
    plan: PlannedJoinExecution,
    strategy_used: RightJoinQueryResult.StrategyUsed,
    distributed_execution: bool,
    groups_queried: usize,
) !void {
    const payload: join_model.JoinProfilePayload = .{
        .strategy_used = joinStrategyUsedString(strategy_used),
        .left_rows_scanned = stats.left_rows_scanned,
        .right_rows_scanned = stats.right_rows_scanned,
        .rows_matched = stats.rows_matched,
        .rows_unmatched_left = stats.rows_unmatched_left,
        .rows_unmatched_right = stats.rows_unmatched_right,
        .estimated_cost = plan.estimated_cost,
        .estimated_rows = plan.estimated_rows,
        .estimated_memory_bytes = plan.estimated_memory_bytes,
        .planner_used_stats = plan.used_stats,
        .distributed_execution = distributed_execution,
        .groups_queried = groups_queried,
        .shuffle_partitions = plan.shuffle_partitions,
        .shuffle_candidate = plan.shuffle_candidate,
        .forced_broadcast_fallback = plan.forced_broadcast_fallback,
    };
    try join_model.applyJoinProfileToResponse(alloc, root, payload);
}

pub fn maybeAttachJoinWorkerExecution(
    alloc: std.mem.Allocator,
    root: *std.json.Value,
    result: JoinPartitionExecutionResult,
) !void {
    const join_ptr = responseJoinProfileObjectPtr(root) orelse return;
    const worker_attempts = try alloc.alloc(join_model.JoinWorkerAttemptPayload, result.worker_attempts.len);
    defer if (worker_attempts.len > 0) alloc.free(worker_attempts);
    for (result.worker_attempts, 0..) |attempt, i| {
        worker_attempts[i] = .{
            .partition_index = attempt.partition_index,
            .worker_group_id = attempt.worker_group_id,
            .succeeded = attempt.succeeded,
        };
    }

    const finalizer_attempts = try alloc.alloc(join_model.JoinFinalizerAttemptPayload, result.finalizer_attempts.len);
    defer if (finalizer_attempts.len > 0) alloc.free(finalizer_attempts);
    for (result.finalizer_attempts, 0..) |attempt, i| {
        finalizer_attempts[i] = .{
            .worker_group_id = attempt.worker_group_id,
            .succeeded = attempt.succeeded,
        };
    }

    const payload: join_model.JoinWorkerExecutionPayload = .{
        .execution_mode = joinExecutionModeString(result.execution_mode),
        .job_id = result.job_id,
        .job_phase = if (result.job_phase) |phase| phaseString(phase) else null,
        .total_partitions = result.total_partitions,
        .completed_partitions = result.completed_partitions,
        .expires_at_millis = result.expires_at_millis,
        .worker_retries = result.worker_retries,
        .finalizer_retries = result.finalizer_retries,
        .finalizer_group_id = result.finalizer_group_id,
        .coordinator_finalized = result.coordinator_finalized,
        .imported_owner_group_id = result.imported_owner_group_id,
        .imported_partial_state = result.imported_partial_state,
        .imported_cached_result = result.imported_cached_result,
        .worker_attempts = worker_attempts,
        .finalizer_attempts = finalizer_attempts,
    };
    try join_model.applyJoinWorkerExecutionPayload(alloc, &join_ptr.object, payload);
}

// -- strategy/planning helpers --

fn chooseJoinExecutionStrategyWithStats(
    plan: *PlannedJoinExecution,
    join: SupportedJoinRequest,
    supported_index_lookup: bool,
    left_rows: u64,
    distinct_left_keys: u64,
    left_stats: JoinTableStats,
    right_stats: JoinTableStats,
) void {
    chooseStatefulJoinStrategyWithStats(
        join,
        supported_index_lookup,
        left_rows,
        distinct_left_keys,
        left_stats,
        right_stats,
    ).apply(plan);
}

fn chooseStatefulJoinStrategyWithStats(
    join: SupportedJoinRequest,
    supported_index_lookup: bool,
    left_rows: u64,
    distinct_left_keys: u64,
    left_stats: JoinTableStats,
    right_stats: JoinTableStats,
) StatefulJoinStrategyDecision {
    const left_size_bytes = left_stats.estimatedSizeBytes();
    const right_size_bytes = right_stats.estimatedSizeBytes();
    const left_size_known = left_stats.hasAny();
    const right_size_known = right_stats.hasAny();
    if (right_stats.row_count_known and right_stats.row_count == 0) {
        return .{ .strategy = .broadcast };
    } else if (left_stats.row_count_known and left_stats.row_count == 0) {
        return .{ .strategy = .broadcast };
    } else if (right_size_known and join_model.joinSideBelowBroadcastThreshold(right_size_bytes)) {
        return .{ .strategy = .broadcast };
    } else if (left_size_known and join_model.joinSideBelowBroadcastThreshold(left_size_bytes)) {
        return .{ .strategy = .broadcast };
    } else if (supported_index_lookup and right_stats.row_count_known and right_stats.row_count > 0) {
        const simple_strategy = join_model.chooseBroadcastOrIndexLookupWithStats(
            RightJoinQueryResult.StrategyUsed,
            supported_index_lookup,
            distinct_left_keys,
            right_stats.row_count,
            right_size_bytes,
        );
        if (simple_strategy == .index_lookup) {
            return .{ .strategy = .index_lookup };
        } else {
            return chooseStatefulShuffleCandidateOrBroadcast(join, left_rows, left_size_bytes, right_size_bytes);
        }
    } else if (supported_index_lookup and !right_stats.row_count_known) {
        return .{ .strategy = .index_lookup };
    } else if (!left_size_known or !right_size_known) {
        return .{ .strategy = .broadcast };
    } else {
        return chooseStatefulShuffleCandidateOrBroadcast(join, left_rows, left_size_bytes, right_size_bytes);
    }
}

fn chooseStatefulShuffleCandidateOrBroadcast(
    join: SupportedJoinRequest,
    left_rows: u64,
    left_size_bytes: u64,
    right_size_bytes: u64,
) StatefulJoinStrategyDecision {
    if (join_model.joinSidesNeedShuffleCandidate(left_size_bytes, right_size_bytes)) {
        return chooseStatefulShuffleStrategyOrForcedBroadcast(join, left_rows, right_size_bytes);
    } else {
        return .{ .strategy = .broadcast };
    }
}

fn chooseStatefulShuffleStrategyOrForcedBroadcast(
    join: SupportedJoinRequest,
    left_rows: u64,
    right_size_bytes: u64,
) StatefulJoinStrategyDecision {
    if (join.join_type == .right) {
        return .{
            .strategy = .broadcast,
            .shuffle_candidate = true,
            .forced_broadcast_fallback = true,
        };
    }
    return .{
        .strategy = .shuffle,
        .shuffle_partitions = calculateShufflePartitions(left_rows, right_size_bytes),
        .shuffle_candidate = true,
    };
}

fn estimateJoinPlanCosts(
    plan: *PlannedJoinExecution,
    strategy: RightJoinQueryResult.StrategyUsed,
    left_rows: u64,
    right_rows: u64,
    right_size_bytes: u64,
) void {
    plan.estimated_rows = left_rows;
    switch (strategy) {
        .broadcast => {
            join_model.applyBroadcastJoinPlanCost(
                &plan.estimated_cost,
                &plan.estimated_memory_bytes,
                left_rows,
                right_rows,
                right_size_bytes,
            );
        },
        .index_lookup => {
            join_model.applyIndexLookupJoinPlanCostBatched(
                &plan.estimated_cost,
                &plan.estimated_memory_bytes,
                left_rows,
            );
        },
        .shuffle => {
            const total_rows = left_rows +| right_rows;
            const estimated_total_bytes = std.math.mul(u64, total_rows, join_model.join_estimated_row_bytes) catch std.math.maxInt(u64);
            plan.estimated_cost = @as(f64, @floatFromInt(total_rows)) * 2;
            plan.estimated_memory_bytes = if (plan.shuffle_partitions > 0)
                estimated_total_bytes / @as(u64, @intCast(plan.shuffle_partitions))
            else
                estimated_total_bytes;
        },
    }
}

fn calculateShufflePartitions(left_rows: u64, right_size_bytes: u64) usize {
    const target_partition_bytes: u64 = 10 * 1024 * 1024;
    const estimated_left_bytes = std.math.mul(u64, left_rows, join_model.join_estimated_row_bytes) catch std.math.maxInt(u64);
    const total_bytes = estimated_left_bytes +| right_size_bytes;
    const raw = if (total_bytes == 0) 1 else 1 + (total_bytes - 1) / target_partition_bytes;
    const bounded = @max(@as(u64, 1), @min(@as(u64, 128), raw));
    return @intCast(bounded);
}

pub fn partitionForJoinValue(value: std.json.Value, partition_count: usize) usize {
    if (partition_count <= 1) return 0;
    var hasher = std.hash.Wyhash.init(0);
    switch (value) {
        .null => hasher.update("null"),
        .bool => |flag| hasher.update(if (flag) "true" else "false"),
        .integer => |number| {
            var buf: [32]u8 = undefined;
            const text = std.fmt.bufPrint(&buf, "{d}", .{number}) catch "0";
            hasher.update(text);
        },
        .float => |number| {
            var buf: [64]u8 = undefined;
            const text = std.fmt.bufPrint(&buf, "{d}", .{number}) catch "0";
            hasher.update(text);
        },
        .number_string => |text| hasher.update(text),
        .string => |text| hasher.update(text),
        else => hasher.update("unsupported"),
    }
    return @intCast(hasher.final() % partition_count);
}

fn collectLeftHitsForJoinPartitionAlloc(
    alloc: std.mem.Allocator,
    left_hits: []const std.json.Value,
    left_field: []const u8,
    partition_index: usize,
    partition_count: usize,
) ![]std.json.Value {
    var out = std.json.Array.init(alloc);
    errdefer out.deinit();
    for (left_hits) |hit| {
        const left_value = extractJoinValueFromHit(hit, left_field) orelse continue;
        if (partitionForJoinValue(left_value, partition_count) != partition_index) continue;
        try out.append(hit);
    }
    return try out.toOwnedSlice();
}

fn appendClonedJsonHitsToArray(
    alloc: std.mem.Allocator,
    out: *std.json.Array,
    hits: []const std.json.Value,
) !void {
    try out.ensureUnusedCapacity(hits.len);
    for (hits) |hit| out.appendAssumeCapacity(try cloneJsonValue(alloc, hit));
}

// -- join query building --

fn buildRightJoinQueryValue(
    alloc: std.mem.Allocator,
    join: SupportedJoinRequest,
    left_hits: []const std.json.Value,
) !std.json.Value {
    const filter_query_value = blk: {
        if (join.join_type == .right) {
            if (join.right_filters) |filters| {
                if (filters.filter_query) |filter_query| break :blk try cloneJsonValue(alloc, filter_query);
            }
            break :blk null;
        }

        var disjuncts = std.json.Array.init(alloc);
        errdefer {
            for (disjuncts.items) |*item| deinitJsonValue(alloc, item);
            disjuncts.deinit();
        }

        for (left_hits) |hit_value| {
            const left_value = extractJoinValueFromHit(hit_value, join.left_field) orelse continue;
            try disjuncts.append(try buildJoinEqualityQuery(alloc, join.right_field, left_value));
        }

        var join_filter_obj = std.json.ObjectMap.empty;
        try join_filter_obj.put(alloc, try alloc.dupe(u8, "disjuncts"), .{ .array = disjuncts });
        if (join.right_filters) |filters| {
            break :blk try buildCombinedRightFilterQueryValue(alloc, filters, .{ .object = join_filter_obj });
        }
        break :blk std.json.Value{ .object = join_filter_obj };
    };

    var root = std.json.ObjectMap.empty;
    if (filter_query_value) |filter_query| {
        try root.put(alloc, try alloc.dupe(u8, "filter_query"), filter_query);
    }
    if (filter_query_value != null or join.join_type == .right) {
        try root.put(alloc, try alloc.dupe(u8, "full_text_search"), try buildMatchAllQueryValue(alloc));
    }
    const requested_limit = if (join.right_filters) |filters| filters.limit else null;
    try root.put(alloc, try alloc.dupe(u8, "limit"), .{ .integer = @intCast(requested_limit orelse @max(@as(usize, 10), left_hits.len)) });
    if (join.right_filters) |filters| {
        if (filters.filter_prefix) |prefix| {
            try root.put(alloc, try alloc.dupe(u8, "filter_prefix"), .{ .string = try alloc.dupe(u8, prefix) });
        }
    }
    if (join.right_fields.len > 0 or !std.mem.eql(u8, join.right_field, "_id")) {
        var fields = std.json.Array.init(alloc);
        var saw_join_field = false;
        var saw_nested_left_field = false;
        for (join.right_fields) |field| {
            if (join.nested_join != null and std.mem.indexOfScalar(u8, field, '.') != null) continue;
            try fields.append(.{ .string = try alloc.dupe(u8, field) });
            if (std.mem.eql(u8, field, join.right_field)) saw_join_field = true;
            if (join.nested_join) |nested| {
                if (std.mem.eql(u8, field, nested.left_field)) saw_nested_left_field = true;
            }
        }
        if (!std.mem.eql(u8, join.right_field, "_id") and !saw_join_field) {
            try fields.append(.{ .string = try alloc.dupe(u8, join.right_field) });
        }
        if (join.nested_join) |nested| {
            if (!std.mem.eql(u8, nested.left_field, "_id") and !saw_nested_left_field) {
                try fields.append(.{ .string = try alloc.dupe(u8, nested.left_field) });
            }
        }
        try root.put(alloc, try alloc.dupe(u8, "fields"), .{ .array = fields });
    }
    if (join.nested_join) |nested| {
        try root.put(alloc, try alloc.dupe(u8, "join"), try buildSupportedJoinClauseValue(alloc, nested.*));
    }
    return .{ .object = root };
}

fn buildRightJoinPartitionRowsQueryValue(
    alloc: std.mem.Allocator,
    join: SupportedJoinRequest,
) !std.json.Value {
    var root = std.json.ObjectMap.empty;
    var has_filter_query = false;
    if (join.right_filters) |filters| {
        if (filters.filter_query) |filter_query| {
            try root.put(alloc, try alloc.dupe(u8, "filter_query"), try cloneJsonValue(alloc, filter_query));
            has_filter_query = true;
        }
        if (filters.filter_prefix) |prefix| {
            try root.put(alloc, try alloc.dupe(u8, "filter_prefix"), .{ .string = try alloc.dupe(u8, prefix) });
        }
        if (filters.limit) |limit| {
            try root.put(alloc, try alloc.dupe(u8, "limit"), .{ .integer = @intCast(limit) });
        }
    }
    if (!has_filter_query) {
        try root.put(alloc, try alloc.dupe(u8, "full_text_search"), try buildMatchAllQueryValue(alloc));
    }
    if (join.right_fields.len > 0 or !std.mem.eql(u8, join.right_field, "_id")) {
        var fields = std.json.Array.init(alloc);
        var saw_join_field = false;
        for (join.right_fields) |field| {
            try fields.append(.{ .string = try alloc.dupe(u8, field) });
            if (std.mem.eql(u8, field, join.right_field)) saw_join_field = true;
        }
        if (!std.mem.eql(u8, join.right_field, "_id") and !saw_join_field) {
            try fields.append(.{ .string = try alloc.dupe(u8, join.right_field) });
        }
        try root.put(alloc, try alloc.dupe(u8, "fields"), .{ .array = fields });
    }
    return .{ .object = root };
}

fn buildCombinedRightFilterQueryValue(
    alloc: std.mem.Allocator,
    filters: SupportedJoinFilters,
    join_filter: std.json.Value,
) !std.json.Value {
    if (filters.filter_query) |filter_query| {
        var conjuncts = std.json.Array.init(alloc);
        errdefer {
            for (conjuncts.items) |*item| deinitJsonValue(alloc, item);
            conjuncts.deinit();
        }
        // Preserve the public query AST. QueryRequest.filter_query accepts an
        // array as an implicit conjunction and its normalizer chooses the
        // structured fast path or text-index path for each clause. Rewriting
        // here through the structured-only grammar rejects otherwise valid
        // public query nodes such as phrase, prefix, and multi-match.
        try conjuncts.append(try cloneJsonValue(alloc, filter_query));
        try conjuncts.append(join_filter);
        return .{ .array = conjuncts };
    }
    return join_filter;
}

fn buildMatchAllQueryValue(alloc: std.mem.Allocator) !std.json.Value {
    var root = std.json.ObjectMap.empty;
    try root.put(alloc, try alloc.dupe(u8, "match_all"), .{ .object = std.json.ObjectMap.empty });
    return .{ .object = root };
}

fn buildSupportedJoinClauseValue(
    alloc: std.mem.Allocator,
    join: SupportedJoinRequest,
) !std.json.Value {
    var join_obj = std.json.ObjectMap.empty;
    if (join.worker_read) |read| {
        try read.validate(join.right_table);
        const encoded = try std.json.Stringify.valueAlloc(alloc, read, .{});
        defer alloc.free(encoded);
        const parsed = try ant_json.parseFromSlice(ant_json.Value, alloc, encoded, .{});
        defer parsed.deinit();
        try putOwnedJsonField(alloc, &join_obj, "worker_read", try cloneJsonValue(alloc, parsed.value));
    } else {
        try join_obj.put(alloc, try alloc.dupe(u8, "right_table"), .{ .string = try alloc.dupe(u8, join.right_table) });
    }
    if (join.right_label) |label| try join_obj.put(alloc, try alloc.dupe(u8, "right_label"), .{ .string = try alloc.dupe(u8, label) });
    try join_obj.put(alloc, try alloc.dupe(u8, "join_type"), .{ .string = try alloc.dupe(u8, switch (join.join_type) {
        .inner => "inner",
        .left => "left",
        .right => "right",
    }) });

    var on_obj = std.json.ObjectMap.empty;
    try on_obj.put(alloc, try alloc.dupe(u8, "left_field"), .{ .string = try alloc.dupe(u8, join.left_field) });
    try on_obj.put(alloc, try alloc.dupe(u8, "right_field"), .{ .string = try alloc.dupe(u8, join.right_field) });
    try on_obj.put(alloc, try alloc.dupe(u8, "operator"), .{ .string = try alloc.dupe(u8, "eq") });
    try join_obj.put(alloc, try alloc.dupe(u8, "on"), .{ .object = on_obj });

    if (join.right_filters) |filters| {
        var filters_obj = std.json.ObjectMap.empty;
        if (filters.filter_query) |filter_query| {
            try filters_obj.put(alloc, try alloc.dupe(u8, "filter_query"), try cloneJsonValue(alloc, filter_query));
        }
        if (filters.filter_prefix) |prefix| {
            try filters_obj.put(alloc, try alloc.dupe(u8, "filter_prefix"), .{ .string = try alloc.dupe(u8, prefix) });
        }
        if (filters.limit) |limit| {
            try filters_obj.put(alloc, try alloc.dupe(u8, "limit"), .{ .integer = @intCast(limit) });
        }
        try join_obj.put(alloc, try alloc.dupe(u8, "right_filters"), .{ .object = filters_obj });
    }

    if (join.right_fields.len > 0) {
        var fields = std.json.Array.init(alloc);
        for (join.right_fields) |field| {
            try fields.append(.{ .string = try alloc.dupe(u8, field) });
        }
        try join_obj.put(alloc, try alloc.dupe(u8, "right_fields"), .{ .array = fields });
    }

    if (join.strategy_hint) |hint| {
        try join_obj.put(alloc, try alloc.dupe(u8, "strategy_hint"), .{ .string = try alloc.dupe(u8, hint) });
    }

    if (join.nested_join) |nested| {
        try join_obj.put(alloc, try alloc.dupe(u8, "nested_join"), try buildSupportedJoinClauseValue(alloc, nested.*));
    }

    return .{ .object = join_obj };
}

fn buildJoinEqualityQuery(
    alloc: std.mem.Allocator,
    field_name: []const u8,
    value: std.json.Value,
) !std.json.Value {
    var query_obj = std.json.ObjectMap.empty;
    switch (value) {
        .string => |text| {
            if (std.mem.eql(u8, field_name, "_id")) {
                var ids = std.json.Array.init(alloc);
                try ids.append(.{ .string = try alloc.dupe(u8, text) });
                var doc_id_obj = std.json.ObjectMap.empty;
                try doc_id_obj.put(alloc, try alloc.dupe(u8, "ids"), .{ .array = ids });
                try query_obj.put(alloc, try alloc.dupe(u8, "doc_id"), .{ .object = doc_id_obj });
            } else {
                var term_obj = std.json.ObjectMap.empty;
                try term_obj.put(alloc, try alloc.dupe(u8, field_name), .{ .string = try alloc.dupe(u8, text) });
                try query_obj.put(alloc, try alloc.dupe(u8, "term"), .{ .object = term_obj });
            }
        },
        .integer => |number| {
            var range_obj = std.json.ObjectMap.empty;
            try range_obj.put(alloc, try alloc.dupe(u8, "field"), .{ .string = try alloc.dupe(u8, field_name) });
            try range_obj.put(alloc, try alloc.dupe(u8, "min"), .{ .integer = number });
            try range_obj.put(alloc, try alloc.dupe(u8, "max"), .{ .integer = number });
            try range_obj.put(alloc, try alloc.dupe(u8, "inclusive_min"), .{ .bool = true });
            try range_obj.put(alloc, try alloc.dupe(u8, "inclusive_max"), .{ .bool = true });
            try query_obj.put(alloc, try alloc.dupe(u8, "numeric_range"), .{ .object = range_obj });
        },
        .float => |number| {
            var range_obj = std.json.ObjectMap.empty;
            try range_obj.put(alloc, try alloc.dupe(u8, "field"), .{ .string = try alloc.dupe(u8, field_name) });
            try range_obj.put(alloc, try alloc.dupe(u8, "min"), .{ .float = number });
            try range_obj.put(alloc, try alloc.dupe(u8, "max"), .{ .float = number });
            try range_obj.put(alloc, try alloc.dupe(u8, "inclusive_min"), .{ .bool = true });
            try range_obj.put(alloc, try alloc.dupe(u8, "inclusive_max"), .{ .bool = true });
            try query_obj.put(alloc, try alloc.dupe(u8, "numeric_range"), .{ .object = range_obj });
        },
        .bool => |flag| {
            try query_obj.put(alloc, try alloc.dupe(u8, "field"), .{ .string = try alloc.dupe(u8, field_name) });
            try query_obj.put(alloc, try alloc.dupe(u8, "bool"), .{ .bool = flag });
        },
        else => return error.UnsupportedQueryRequest,
    }
    return .{ .object = query_obj };
}

fn buildLocalRightJoinQuery(arena: std.mem.Allocator, join: SupportedJoinRequest, hits: []const std.json.Value, sources: foreign_mod.PostgresSourceMap, nested_local: bool) !std.json.Value {
    var query = try buildRightJoinQueryValue(arena, join, hits);
    if (nested_local) {
        _ = query.object.orderedRemove("join");
    } else try attachJoinForeignSourcesToQueryValue(arena, &query, join, sources);
    return query;
}

fn attachJoinForeignSourcesToQueryValue(
    alloc: std.mem.Allocator,
    query_value: *std.json.Value,
    join: SupportedJoinRequest,
    foreign_sources: foreign_mod.PostgresSourceMap,
) !void {
    if (join.nested_join == null or foreign_sources.isEmpty()) return;
    if (query_value.* != .object) return error.InvalidQueryRequest;
    try query_value.object.put(alloc, try alloc.dupe(u8, "foreign_sources"), try encodeForeignSourcesValueAlloc(alloc, foreign_sources));
}

fn joinUsesNestedForeignLeafLocalFallback(
    join: SupportedJoinRequest,
    foreign_sources: foreign_mod.PostgresSourceMap,
) bool {
    const nested = join.nested_join orelse return false;
    return nested.join_type == .left and nested.nested_join == null and foreign_sources.contains(nested.right_table);
}

fn encodeForeignSourcesValueAlloc(
    alloc: std.mem.Allocator,
    foreign_sources: foreign_mod.PostgresSourceMap,
) !std.json.Value {
    var root = std.json.ObjectMap.empty;
    for (foreign_sources.entries) |entry| {
        var source_obj = std.json.ObjectMap.empty;
        try source_obj.put(alloc, try alloc.dupe(u8, "type"), .{ .string = try alloc.dupe(u8, "postgres") });
        try source_obj.put(alloc, try alloc.dupe(u8, "dsn"), .{ .string = try alloc.dupe(u8, entry.config.dsn) });
        try source_obj.put(alloc, try alloc.dupe(u8, "postgres_table"), .{ .string = try alloc.dupe(u8, entry.config.postgres_table) });
        if (entry.config.columns.len > 0) {
            var columns = std.json.Array.init(alloc);
            for (entry.config.columns) |column| {
                var column_obj = std.json.ObjectMap.empty;
                try column_obj.put(alloc, try alloc.dupe(u8, "name"), .{ .string = try alloc.dupe(u8, column.name) });
                try column_obj.put(alloc, try alloc.dupe(u8, "type"), .{ .string = try alloc.dupe(u8, column.data_type) });
                try column_obj.put(alloc, try alloc.dupe(u8, "nullable"), .{ .bool = column.nullable });
                try columns.append(.{ .object = column_obj });
            }
            try source_obj.put(alloc, try alloc.dupe(u8, "columns"), .{ .array = columns });
        }
        try root.put(alloc, try alloc.dupe(u8, entry.name), .{ .object = source_obj });
    }
    return .{ .object = root };
}

// -- hit/source merging --

fn findFirstMatchingRightHit(
    join: SupportedJoinRequest,
    left_value: std.json.Value,
    right_hits: []const std.json.Value,
) ?std.json.Value {
    return join_model.findMatchingRightHit(
        right_hits,
        join.right_field,
        left_value,
        join.operator,
        extractJoinValueFromHit,
        struct {
            fn call(operator: metadata_openapi.JoinOperator, left: std.json.Value, right: std.json.Value) bool {
                return jsonValuesCompare(left, right, operator);
            }
        }.call,
    );
}

fn findFirstMatchingRightHitWithDeadline(
    join: SupportedJoinRequest,
    left_value: std.json.Value,
    right_hits: []const std.json.Value,
    deadline_ns: ?u64,
    cancellation: ?CancellationToken,
) !?std.json.Value {
    var poller: JoinDeadlinePoller = .{ .deadline_ns = deadline_ns, .cancellation = cancellation };
    for (right_hits) |hit_value| {
        try poller.poll();
        const right_value = extractJoinValueFromHit(hit_value, join.right_field) orelse continue;
        if (jsonValuesCompare(left_value, right_value, join.operator)) return hit_value;
    }
    return null;
}

fn mergeRightHitIntoSource(
    alloc: std.mem.Allocator,
    source_value: *std.json.Value,
    join: SupportedJoinRequest,
    right_hit: std.json.Value,
) !void {
    try join_model.mergeRightHitIntoSourceAlloc(alloc, source_value, join, right_hit);
}

fn removeFieldFromSourceObject(
    alloc: std.mem.Allocator,
    source_value: *std.json.Value,
    field_name: []const u8,
) void {
    join_model.removeFieldFromSourceObject(alloc, source_value, field_name);
}

// -- foreign hit builders --

fn freeOwnedStringSlice(alloc: std.mem.Allocator, values: [][]u8) void {
    for (values) |value| alloc.free(value);
    if (values.len > 0) alloc.free(values);
}

fn buildForeignJoinFieldListAlloc(
    alloc: std.mem.Allocator,
    join: SupportedJoinRequest,
) ![][]u8 {
    var out = std.ArrayListUnmanaged([]u8).empty;
    errdefer {
        for (out.items) |value| alloc.free(value);
        out.deinit(alloc);
    }

    if (join.right_fields.len > 0) {
        for (join.right_fields) |field| {
            if (join.nested_join != null and std.mem.indexOfScalar(u8, field, '.') != null) continue;
            try out.append(alloc, try alloc.dupe(u8, field));
        }
        var has_match_field = false;
        var has_nested_left_field = false;
        for (join.right_fields) |field| {
            if (std.mem.eql(u8, field, join.right_field)) {
                has_match_field = true;
            }
            if (join.nested_join) |nested| {
                if (std.mem.eql(u8, field, nested.left_field)) has_nested_left_field = true;
            }
        }
        if (!has_match_field) try out.append(alloc, try alloc.dupe(u8, join.right_field));
        if (join.nested_join) |nested| {
            if (!has_nested_left_field) try out.append(alloc, try alloc.dupe(u8, nested.left_field));
        }
    }

    return try out.toOwnedSlice(alloc);
}

fn scalarJsonValueStringAlloc(alloc: std.mem.Allocator, value: std.json.Value) !?[]u8 {
    return try json_helpers.scalarJsonValueStringAlloc(alloc, value);
}

fn finiteScoreOrZero(score: f32) f64 {
    return if (std.math.isFinite(score)) score else 0;
}

test "distributed join translates native and borrowed deadline boundaries" {
    const Clock = struct {
        fn now(ptr: *anyopaque) u64 {
            return @as(*u64, @ptrCast(@alignCast(ptr))).*;
        }

        fn checkNative(deadline: ?u64) !void {
            const native_now = platform_time.monotonicNs();
            try std.testing.expect(deadline.? > native_now);
            try std.testing.expect(deadline.? <= native_now + std.time.ns_per_s);
        }

        fn plain(_: *anyopaque, _: std.mem.Allocator, _: table_reads.TableReadSource, _: []const u8, _: []const u8, _: ?[]const u8, deadline: ?u64, _: ?CancellationToken) !query_api.QueryResponse {
            try checkNative(deadline);
            return error.TestDeadlineForwarded;
        }

        fn dispatch(_: *anyopaque, _: std.mem.Allocator, _: table_reads.TableReadSource, _: []const u8, _: []const u8, _: ?[]const u8, deadline: ?u64, _: ?CancellationToken) ![]u8 {
            try checkNative(deadline);
            return error.TestDeadlineForwarded;
        }

        fn build(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: std.json.Value, deadline: ?u64, _: ?CancellationToken) !query_api.OwnedQueryRequest {
            try checkNative(deadline);
            return error.TestDeadlineForwarded;
        }
    };
    var now: u64 = platform_time.monotonicNs() + 1000 * std.time.ns_per_s;
    const ctx = JoinContext{ .ptr = &now, .vtable = &.{
        .acquire_planning = undefined,
        .execute_plain_query = Clock.plain,
        .execute_query_dispatch = Clock.dispatch,
        .build_owned_search_request = Clock.build,
        .ensure_foreign_registry = undefined,
        .monotonic_now_ns = Clock.now,
    } };
    const live = ctx.withNativeExecutionDeadline(platform_time.monotonicNs() + std.time.ns_per_s);
    try live.ensureExecutionDeadline();
    try std.testing.expect(live.execution_deadline_ns.? > now);
    const native_before = platform_time.monotonicNs();
    const native_deadline = live.nativeExecutionDeadline().?;
    try std.testing.expect(native_deadline > native_before);
    try std.testing.expect(native_deadline <= platform_time.monotonicNs() + std.time.ns_per_s);
    const reads: table_reads.TableReadSource = undefined;
    try std.testing.expectError(error.TestDeadlineForwarded, live.executePlainQuery(std.testing.allocator, reads, "docs", "{}", null));
    try std.testing.expectError(error.TestDeadlineForwarded, live.executeQueryDispatch(std.testing.allocator, reads, "docs", "{}", null));
    try std.testing.expectError(error.TestDeadlineForwarded, live.buildOwnedSearchRequest(std.testing.allocator, "docs", .null));
    try std.testing.expectError(error.Timeout, ctx.withNativeExecutionDeadline(0).ensureExecutionDeadline());
    try std.testing.expect(ctx.withNativeExecutionDeadline(null).execution_deadline_ns == null);
    var source_io = try @import("vopr").vopr_io.VoprIo.init(.{ .monotonic_ns = 7 * std.time.ns_per_s });
    defer source_io.deinit();
    const borrowed = ctx.withDeadlineFrom(.initIo(8 * std.time.ns_per_s, source_io.io()));
    try std.testing.expectEqual(now + std.time.ns_per_s, borrowed.execution_deadline_ns.?);
    const limited = try borrowed.withRemainingExecutionBudgetMs(250);
    try std.testing.expectEqual(@as(?u64, 250), try limited.remainingExecutionBudgetMs());
    now += std.time.ns_per_s;
    try std.testing.expectError(error.Timeout, borrowed.ensureExecutionDeadline());
    try std.testing.expect(borrowed.nativeExecutionDeadline().? <= platform_time.monotonicNs());
}

test "distributed join context forwards one absolute deadline to every query callback" {
    const TestContext = struct {
        const expected_deadline_ns: u64 = 42;

        fn adminSnapshot(_: *anyopaque) !?metadata_api.AdminSnapshot {
            return null;
        }

        fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}

        fn executePlainQuery(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: table_reads.TableReadSource,
            _: []const u8,
            _: []const u8,
            _: ?[]const u8,
            deadline_ns: ?u64,
            _: ?CancellationToken,
        ) !query_api.QueryResponse {
            try std.testing.expectEqual(@as(?u64, expected_deadline_ns), deadline_ns);
            return error.TestDeadlineForwarded;
        }

        fn executeQueryDispatch(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: table_reads.TableReadSource,
            _: []const u8,
            _: []const u8,
            _: ?[]const u8,
            deadline_ns: ?u64,
            _: ?CancellationToken,
        ) ![]u8 {
            try std.testing.expectEqual(@as(?u64, expected_deadline_ns), deadline_ns);
            return error.TestDeadlineForwarded;
        }

        fn buildOwnedSearchRequest(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: std.json.Value,
            deadline_ns: ?u64,
            _: ?CancellationToken,
        ) !query_api.OwnedQueryRequest {
            try std.testing.expectEqual(@as(?u64, expected_deadline_ns), deadline_ns);
            return error.TestDeadlineForwarded;
        }

        fn ensureForeignRegistry(_: *anyopaque) !*const foreign_mod.Registry {
            return error.TestDeadlineForwarded;
        }

        const vtable: JoinContext.VTable = .{
            .acquire_planning = planningFixture(adminSnapshot, freeAdminSnapshot),
            .execute_plain_query = executePlainQuery,
            .execute_query_dispatch = executeQueryDispatch,
            .build_owned_search_request = buildOwnedSearchRequest,
            .ensure_foreign_registry = ensureForeignRegistry,
        };
    };

    var state: u8 = 0;
    const ctx = (JoinContext{
        .ptr = &state,
        .vtable = &TestContext.vtable,
    }).withNativeExecutionDeadline(TestContext.expected_deadline_ns);
    const source: table_reads.TableReadSource = undefined;

    try std.testing.expectError(
        error.TestDeadlineForwarded,
        ctx.executePlainQuery(std.testing.allocator, source, "left", "{}", null),
    );
    try std.testing.expectError(
        error.TestDeadlineForwarded,
        ctx.executeQueryDispatch(std.testing.allocator, source, "right", "{}", null),
    );
    try std.testing.expectError(
        error.TestDeadlineForwarded,
        ctx.buildOwnedSearchRequest(std.testing.allocator, "right", .null),
    );
}

test "distributed join transports relative budgets and rejects exhausted handoffs" {
    var state: u8 = 0;
    const ctx = JoinContext{
        .ptr = &state,
        .vtable = &.{ .acquire_planning = undefined, .execute_plain_query = undefined, .execute_query_dispatch = undefined, .build_owned_search_request = undefined, .ensure_foreign_registry = undefined },
        .execution_deadline_ns = platform_time.monotonicNs() + std.time.ns_per_s,
    };
    const remaining_ms = (try ctx.remainingExecutionBudgetMs()).?;
    try std.testing.expect(remaining_ms > 0);
    try std.testing.expect(remaining_ms <= 1_000);
    try std.testing.expectError(error.Timeout, ctx.withRemainingExecutionBudgetMs(0));

    const alloc = std.testing.allocator;
    var join = SupportedJoinRequest{
        .right_table = try alloc.dupe(u8, "customers"),
        .left_field = try alloc.dupe(u8, "customer_id"),
        .right_field = try alloc.dupe(u8, "_id"),
    };
    defer join.deinit(alloc);
    const body = try encodeJoinPartitionRequest(
        alloc,
        null,
        join,
        &.{},
        false,
        0,
        1,
        &.{1},
        remaining_ms,
    );
    defer alloc.free(body);
    try std.testing.expect(std.mem.indexOf(u8, body, "budget_started_at_unix_ms") == null);
    var parsed = try parseJoinPartitionRequest(alloc, body);
    defer parsed.deinit(alloc);
    try std.testing.expectEqual(@as(?u64, remaining_ms), parsed.remaining_timeout_ms);
    const worker_ctx = try (JoinContext{
        .ptr = &state,
        .vtable = &.{ .acquire_planning = undefined, .execute_plain_query = undefined, .execute_query_dispatch = undefined, .build_owned_search_request = undefined, .ensure_foreign_registry = undefined },
    }).withRemainingExecutionBudgetMs(parsed.remaining_timeout_ms);
    try worker_ctx.ensureExecutionDeadline();
}

test "distributed join transport passes timeout out of band without parsing payload" {
    const TestSource = struct {
        seen_timeout_ms: ?u32 = null,

        fn lookup(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: []const u8,
            _: db_mod.types.LookupOptions,
            _: raft_mod.ReadConsistency,
        ) !?table_reads.LookupResponse {
            return null;
        }

        fn scan(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: []const u8,
            _: []const u8,
            _: db_mod.types.ScanOptions,
            _: raft_mod.ReadConsistency,
        ) !?table_reads.ScanResponse {
            return null;
        }

        fn query(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: db_mod.types.SearchRequest,
            _: raft_mod.ReadConsistency,
        ) !?query_api.QueryResponse {
            return null;
        }

        fn joinPartition(
            ptr: *anyopaque,
            _: std.mem.Allocator,
            _: u64,
            _: []const u8,
            body: []const u8,
            timeout_ms: ?u32,
        ) !?query_api.QueryResponse {
            try std.testing.expectEqualStrings("not-json", body);
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.seen_timeout_ms = timeout_ms;
            return null;
        }

        fn legacyJoinPartition(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: u64,
            _: []const u8,
            _: []const u8,
        ) !?query_api.QueryResponse {
            return null;
        }

        const vtable: table_reads.TableReadSource.VTable = .{
            .lookup = lookup,
            .scan = scan,
            .query = query,
            .join_partition_group_local_with_timeout = joinPartition,
        };
        const legacy_vtable: table_reads.TableReadSource.VTable = .{
            .lookup = lookup,
            .scan = scan,
            .query = query,
            .join_partition_group_local = legacyJoinPartition,
        };
    };

    var state = TestSource{};
    const source = table_reads.TableReadSource{
        .ptr = &state,
        .vtable = &TestSource.vtable,
    };
    try std.testing.expect(
        try source.joinPartitionGroupLocalWithTimeout(
            std.testing.allocator,
            1,
            "users",
            "not-json",
            37,
        ) == null,
    );
    try std.testing.expectEqual(@as(?u32, 37), state.seen_timeout_ms);

    const legacy_source = table_reads.TableReadSource{
        .ptr = &state,
        .vtable = &TestSource.legacy_vtable,
    };
    try std.testing.expectError(
        error.UnsupportedDeadline,
        legacy_source.joinPartitionGroupLocalWithTimeout(
            std.testing.allocator,
            1,
            "users",
            "not-json",
            37,
        ),
    );
    try std.testing.expect(
        try legacy_source.joinPartitionGroupLocalWithTimeout(
            std.testing.allocator,
            1,
            "users",
            "not-json",
            null,
        ) == null,
    );
}

fn appendSearchHitAsJsonHit(
    alloc: std.mem.Allocator,
    hits: *std.json.Array,
    hit: db_mod.types.SearchHit,
) !void {
    var hit_obj = std.json.ObjectMap.empty;
    errdefer {
        var it = hit_obj.iterator();
        while (it.next()) |entry| {
            alloc.free(@constCast(entry.key_ptr.*));
            deinitJsonValue(alloc, entry.value_ptr);
        }
        hit_obj.deinit(alloc);
    }

    try hit_obj.put(alloc, try alloc.dupe(u8, "_id"), .{ .string = try alloc.dupe(u8, hit.id) });
    if (hit.doc_ordinal) |ordinal| {
        try hit_obj.put(alloc, try alloc.dupe(u8, join_model.internal_doc_identity_key_field), .{ .string = try std.fmt.allocPrint(alloc, "o:{d}", .{ordinal}) });
    }
    try hit_obj.put(alloc, try alloc.dupe(u8, "_score"), .{ .float = if (hit.score) |score| finiteScoreOrZero(score) else 0 });
    const source_value = if (hit.stored_data) |stored_data| blk: {
        var parsed = try json_helpers.parseJsonValueAlloc(alloc, stored_data);
        defer parsed.deinit();
        break :blk try cloneJsonValue(alloc, parsed.value);
    } else std.json.Value{ .object = std.json.ObjectMap.empty };
    try hit_obj.put(alloc, try alloc.dupe(u8, "_source"), source_value);
    try hits.append(.{ .object = hit_obj });
}

fn appendSearchHitsAsJsonHits(
    alloc: std.mem.Allocator,
    hits: *std.json.Array,
    search_hits: []const db_mod.types.SearchHit,
) !void {
    for (search_hits) |hit| {
        try appendSearchHitAsJsonHit(alloc, hits, hit);
    }
}

test "distributed join search hit JSON normalizes non-finite scores" {
    const alloc = std.testing.allocator;
    var hits = std.json.Array.init(alloc);
    defer {
        for (hits.items) |*hit| deinitJsonValue(alloc, hit);
        hits.deinit();
    }

    const id = try alloc.dupe(u8, "doc:nonfinite");
    defer alloc.free(id);
    const stored_data = try alloc.dupe(u8, "{\"customer_id\":\"cust:a\"}");
    defer alloc.free(stored_data);

    try appendSearchHitAsJsonHit(alloc, &hits, .{
        .id = id,
        .score = std.math.nan(f32),
        .stored_data = stored_data,
    });

    var root = std.json.Value{ .object = std.json.ObjectMap.empty };
    defer deinitJsonValue(alloc, &root);
    try putOwnedJsonField(alloc, &root.object, "hits", .{ .array = hits });
    hits = std.json.Array.init(alloc);

    const encoded = try stringifyJsonValueAlloc(alloc, root);
    defer alloc.free(encoded);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "nan") == null);

    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, encoded, .{});
    defer parsed.deinit();
    const parsed_hits = parsed.value.object.get("hits").?.array.items;
    switch (parsed_hits[0].object.get("_score").?) {
        .integer => |score| try std.testing.expectEqual(@as(i64, 0), score),
        .float => |score| try std.testing.expectEqual(@as(f64, 0), score),
        else => return error.TestUnexpectedResult,
    }
}

fn buildForeignRightJoinHit(
    alloc: std.mem.Allocator,
    foreign_source: foreign_mod.PostgresConfig,
    row: std.json.Value,
    match_value: std.json.Value,
) !std.json.Value {
    var hit_obj = std.json.ObjectMap.empty;
    errdefer {
        var it = hit_obj.iterator();
        while (it.next()) |entry| {
            alloc.free(@constCast(entry.key_ptr.*));
            deinitJsonValue(alloc, entry.value_ptr);
        }
        hit_obj.deinit(alloc);
    }

    if ((try foreign_sources_api.deriveSearchIdAlloc(alloc, foreign_source, row)) orelse try scalarJsonValueStringAlloc(alloc, match_value)) |text| {
        try hit_obj.put(alloc, try alloc.dupe(u8, "_id"), .{ .string = text });
    }
    try hit_obj.put(alloc, try alloc.dupe(u8, "_score"), .{ .float = 0 });
    try hit_obj.put(alloc, try alloc.dupe(u8, "_source"), try cloneJsonValue(alloc, row));
    return .{ .object = hit_obj };
}

// -- group-local query helpers --

fn readGroupSearch(ctx: JoinContext, alloc: std.mem.Allocator, source: table_reads.TableReadSource, group_id: u64, table: []const u8, req: db_mod.types.SearchRequest) !?db_mod.types.SearchResult {
    try ctx.ensureExecutionDeadline();
    var result = source.searchResultGroupLocal(alloc, group_id, table, req, .read_index) catch |err| {
        try ctx.ensureExecutionDeadline();
        return err;
    };
    errdefer if (result) |*owned| owned.deinit();
    try ctx.ensureExecutionDeadline();
    return result;
}

fn readGroupJson(ctx: JoinContext, alloc: std.mem.Allocator, source: table_reads.TableReadSource, group_id: u64, table: []const u8, req: *db_mod.types.SearchRequest) !?std.json.Parsed(std.json.Value) {
    try ctx.ensureExecutionDeadline();
    var response = (try ctx.checkedWorkerReply(alloc, source.queryGroupLocal(alloc, group_id, table, req.*, .read_index))) orelse return null;
    defer response.deinit(alloc);
    if (req.identity_read_generation == null) req.identity_read_generation = response.identity_read_generation;
    return ant_json.parseFromSlice(ant_json.Value, alloc, response.json, .{}) catch error.InternalFailure;
}

fn appendGroupLocalJoinHits(
    ctx: JoinContext,
    alloc: std.mem.Allocator,
    source: table_reads.TableReadSource,
    group_id: u64,
    table_name: []const u8,
    req: db_mod.types.SearchRequest,
    explicit_limit: bool,
    hits: *std.json.Array,
) !bool {
    var query_req = req;
    var followup = false;
    while (try readGroupSearch(ctx, alloc, source, group_id, table_name, query_req)) |value| {
        var result = value;
        defer result.deinit();
        if (!explicit_limit and result.total_hits_relation != .exact) return error.UnsupportedQueryRequest;
        if (!explicit_limit and result.hits.len < result.total_hits) {
            if (followup) return error.DistributedQueryUnavailable;
            if (query_req.identity_read_generation == null) query_req.identity_read_generation = result.identity_read_generation;
            try requireStampedJoinFollowupRequest(query_req);
            query_req.limit = result.total_hits;
            followup = true;
            continue;
        }
        try appendSearchHitsAsJsonHits(alloc, hits, result.hits);
        return true;
    }
    if (followup) return false;

    while (try readGroupJson(ctx, alloc, source, group_id, table_name, &query_req)) |value| {
        var parsed = value;
        defer parsed.deinit();
        const rows = try queryHitsArrayPtr(&parsed.value);
        const total = try queryExactTotalHits(parsed.value);
        if (!explicit_limit and rows.items.len < total) {
            if (followup) return error.DistributedQueryUnavailable;
            try requireStampedJoinFollowupRequest(query_req);
            query_req.limit = std.math.cast(u32, total) orelse return error.UnsupportedQueryRequest;
            followup = true;
            continue;
        }
        try appendClonedJsonHitsToArray(alloc, hits, rows.items);
        return true;
    }
    return false;
}

fn requireStampedJoinFollowupRequest(req: db_mod.types.SearchRequest) !void {
    if (req.identity_read_generation == null) return error.UnsupportedQueryRequest;
}

const JoinReadJob = struct {
    group_id: u64,
    req: db_mod.types.SearchRequest,
};

/// Bounded fanout owns isolated result arenas. Request preparation and output
/// publication stay on the caller, in catalog order; all launched I/O is drained
/// before any arena or request-scoped routing lease can be released.
fn appendJoinReadJobs(ctx: JoinContext, alloc: std.mem.Allocator, source: table_reads.TableReadSource, table_name: []const u8, jobs: []const JoinReadJob, hits: *std.json.Array) !bool {
    // Match ordinary query fanout: graph phases share request-wide retained
    // state budgets and need completion-aware admission before parallelizing.
    const has_graph = for (jobs) |job| {
        if (job.req.graph_queries.len > 0 or job.req.graph_query_transport != null) break true;
    } else false;
    if (ctx.fanout_io == null or jobs.len < 2 or has_graph) {
        for (jobs) |job| {
            try ctx.ensureExecutionDeadline();
            if (!try appendGroupLocalJoinHits(ctx, alloc, source, job.group_id, table_name, job.req, false, hits)) return false;
        }
        try ctx.ensureExecutionDeadline();
        return true;
    }
    const Slot = struct {
        arena: std.heap.ArenaAllocator,
        hits: ?std.json.Array = null,
        failure: ?anyerror = null,
        supported: bool = false,
        fn run(slot: *@This(), request: JoinContext, src: table_reads.TableReadSource, table: []const u8, job: JoinReadJob) void {
            const owned = slot.arena.allocator();
            slot.hits = std.json.Array.init(owned);
            slot.supported = appendGroupLocalJoinHits(request, owned, src, job.group_id, table, job.req, false, &slot.hits.?) catch |err| {
                slot.failure = err;
                return;
            };
        }
    };
    var receiver = try ctx.fanout_io.?.receive();
    const io = receiver.io();
    var scratch = @import("antfly_platform").allocator.SynchronizedAllocator.forScratch(alloc);
    const width = 8;
    var start: usize = 0;
    while (start < jobs.len) : (start += width) {
        try ctx.ensureExecutionDeadline();
        var slots: [width]Slot = undefined;
        for (&slots) |*slot| slot.* = .{ .arena = .init(scratch.allocator()) };
        defer for (&slots) |*slot| slot.arena.deinit();
        const batch = jobs[start..@min(start + width, jobs.len)];
        var tasks: std.Io.Group = .init;
        for (batch, 0..) |job, index| tasks.async(io, Slot.run, .{ &slots[index], ctx, source, table_name, job });
        tasks.await(io) catch return error.Cancelled;
        try ctx.ensureExecutionDeadline();
        for (slots[0..batch.len]) |slot| if (slot.failure) |err| {
            return err;
        };
        for (slots[0..batch.len]) |slot| if (!slot.supported) {
            return false;
        };
        for (slots[0..batch.len]) |slot| try appendClonedJsonHitsToArray(alloc, hits, slot.hits.?.items);
    }
    try ctx.ensureExecutionDeadline();
    return true;
}

fn partitionLookupJoinHits(ctx: JoinContext, alloc: std.mem.Allocator, groups: DistributedRightJoinGroups, field: []const u8, left_hits: []const std.json.Value) !?[]std.json.Array {
    const buckets = try alloc.alloc(std.json.Array, groups.group_ids.len);
    for (buckets) |*bucket| bucket.* = std.json.Array.init(alloc);
    var transferred = false;
    defer if (!transferred) {
        for (buckets) |*bucket| bucket.deinit();
        alloc.free(buckets);
    };
    var indexes: std.AutoHashMapUnmanaged(u64, usize) = .empty;
    defer indexes.deinit(alloc);
    try indexes.ensureTotalCapacity(alloc, @intCast(groups.group_ids.len));
    for (groups.group_ids, 0..) |id, index| indexes.putAssumeCapacity(id, index);
    for (left_hits, 0..) |hit, row_index| {
        if (row_index % 256 == 0) try ctx.ensureExecutionDeadline();
        const value = extractJoinValueFromHit(hit, field) orelse continue;
        if (value != .string) return null;
        const group_id = groups.groupForKey(value.string) orelse return null;
        const index = indexes.get(group_id) orelse return error.InvalidCatalogProjection;
        try buckets[index].append(hit);
    }
    transferred = true;
    return buckets;
}

fn appendJoinHitsAcrossGroups(
    ctx: JoinContext,
    alloc: std.mem.Allocator,
    source: table_reads.TableReadSource,
    group_ids: []const u64,
    table_name: []const u8,
    req: db_mod.types.SearchRequest,
    hits: *std.json.Array,
) !?usize {
    const jobs = try alloc.alloc(JoinReadJob, group_ids.len);
    defer alloc.free(jobs);
    for (group_ids, jobs) |id, *job| job.* = .{ .group_id = id, .req = req };
    if (!try appendJoinReadJobs(ctx, alloc, source, table_name, jobs, hits)) return null;
    return jobs.len;
}

// -- response metadata helpers --

fn firstResponseObjectPtr(root: *std.json.Value) !*std.json.Value {
    return try join_model.firstResponseObjectPtr(root);
}

fn responseProfileObjectPtr(root: *std.json.Value) ?*std.json.Value {
    return join_model.responseProfileObjectPtr(root);
}

fn responseJoinProfileObjectPtr(root: *std.json.Value) ?*std.json.Value {
    const profile_ptr = responseProfileObjectPtr(root) orelse return null;
    const join_ptr = profile_ptr.object.getPtr("join") orelse return null;
    if (join_ptr.* != .object) return null;
    return join_ptr;
}

fn computeJsonHitMaxScore(hits: []const std.json.Value) f64 {
    return join_model.computeJsonHitMaxScore(hits);
}

fn buildJoinPartitionExecutionResultAlloc(
    alloc: std.mem.Allocator,
    hits: []const std.json.Value,
    stats: JoinedQueryStats,
    groups_queried: usize,
    matched_right_ids: *const std.StringHashMapUnmanaged(void),
    job_id: ?u64,
    job_phase: ?JoinShuffleJobPhase,
    total_partitions: usize,
    completed_partitions: usize,
    expires_at_millis: u64,
    worker_retries: usize,
    worker_attempts: []const JoinPartitionExecutionResult.WorkerAttempt,
) !JoinPartitionExecutionResult {
    const shell = try join_model.cloneJoinShellAlloc(JoinedQueryStats, alloc, hits, stats, matched_right_ids);
    errdefer {
        var owned_shell = shell;
        owned_shell.deinit(alloc);
    }

    const owned_worker_attempts = try alloc.dupe(JoinPartitionExecutionResult.WorkerAttempt, worker_attempts);
    errdefer alloc.free(owned_worker_attempts);

    return joinPartitionExecutionResultFromShell(shell, .{
        .groups_queried = groups_queried,
        .job_id = job_id,
        .job_phase = job_phase,
        .total_partitions = total_partitions,
        .completed_partitions = completed_partitions,
        .expires_at_millis = expires_at_millis,
        .worker_retries = worker_retries,
        .worker_attempts = owned_worker_attempts,
    });
}

fn joinPartitionExecutionResultFromShell(
    shell: JoinedRightMergeResult,
    extra: struct {
        groups_queried: usize = 0,
        job_id: ?u64 = null,
        job_phase: ?JoinShuffleJobPhase = null,
        total_partitions: usize = 0,
        completed_partitions: usize = 0,
        expires_at_millis: u64 = 0,
        worker_retries: usize = 0,
        worker_attempts: []JoinPartitionExecutionResult.WorkerAttempt = &.{},
    },
) JoinPartitionExecutionResult {
    return .{
        .hits = shell.hits,
        .stats = shell.stats,
        .groups_queried = extra.groups_queried,
        .matched_right_ids = shell.matched_right_ids,
        .job_id = extra.job_id,
        .job_phase = extra.job_phase,
        .total_partitions = extra.total_partitions,
        .completed_partitions = extra.completed_partitions,
        .expires_at_millis = extra.expires_at_millis,
        .worker_retries = extra.worker_retries,
        .worker_attempts = extra.worker_attempts,
    };
}

// -- string helpers --

fn containsString(items: []const []const u8, needle: []const u8) bool {
    for (items) |item| {
        if (std.mem.eql(u8, item, needle)) return true;
    }
    return false;
}

fn joinStrategyUsedString(strategy: RightJoinQueryResult.StrategyUsed) []const u8 {
    return switch (strategy) {
        .index_lookup => "index_lookup",
        .broadcast => "broadcast",
        .shuffle => "shuffle",
    };
}

fn joinExecutionModeString(mode: JoinShuffleExecutionMode) []const u8 {
    return switch (mode) {
        .transient => "distributed_transient",
        .durable => "distributed_durable",
    };
}

// -- phase/encode helpers --

pub fn phaseString(phase: JoinShuffleJobPhase) []const u8 {
    return switch (phase) {
        .preparing => "preparing",
        .dispatching => "dispatching",
        .finalizing => "finalizing",
        .succeeded => "succeeded",
        .failed => "failed",
    };
}

pub fn phaseFromString(text: []const u8) !JoinShuffleJobPhase {
    if (std.mem.eql(u8, text, "preparing")) return .preparing;
    if (std.mem.eql(u8, text, "dispatching")) return .dispatching;
    if (std.mem.eql(u8, text, "finalizing")) return .finalizing;
    if (std.mem.eql(u8, text, "succeeded")) return .succeeded;
    if (std.mem.eql(u8, text, "failed")) return .failed;
    return error.InvalidQueryRequest;
}

fn joinJobKey(alloc: std.mem.Allocator, job_id: u64) ![]u8 {
    return try std.fmt.allocPrint(alloc, "__api_join_jobs__:{d}", .{job_id});
}

fn putOwnedJsonField(
    alloc: std.mem.Allocator,
    obj: *std.json.ObjectMap,
    key: []const u8,
    value: std.json.Value,
) !void {
    try obj.put(alloc, try alloc.dupe(u8, key), value);
}

fn putOwnedJsonU64Field(
    alloc: std.mem.Allocator,
    obj: *std.json.ObjectMap,
    key: []const u8,
    value: u64,
) !void {
    try putOwnedJsonField(alloc, obj, key, try jsonU64ValueAlloc(alloc, value));
}

fn jsonU64ValueAlloc(
    alloc: std.mem.Allocator,
    value: u64,
) !std.json.Value {
    if (std.math.cast(i64, value)) |signed| {
        return .{ .integer = signed };
    }
    return .{ .number_string = try std.fmt.allocPrint(alloc, "{d}", .{value}) };
}

pub fn encodeSupportedJoinClauseValue(
    alloc: std.mem.Allocator,
    join: SupportedJoinRequest,
) !std.json.Value {
    return try buildSupportedJoinClauseValue(alloc, join);
}

fn jsonObjectInteger(obj: std.json.ObjectMap, key: []const u8) !i64 {
    const value = obj.get(key) orelse return error.InvalidQueryRequest;
    return switch (value) {
        .integer => value.integer,
        else => error.InvalidQueryRequest,
    };
}

// ---------------------------------------------------------------------------
// JSON utility functions
// ---------------------------------------------------------------------------

pub fn stringifyJsonValueAlloc(alloc: std.mem.Allocator, value: std.json.Value) ![]u8 {
    return try json_helpers.stringifyJsonValueAlloc(alloc, value);
}

pub fn cloneJsonValue(alloc: std.mem.Allocator, value: std.json.Value) !std.json.Value {
    return try json_helpers.cloneJsonValue(alloc, value);
}

pub fn deinitJsonValue(alloc: std.mem.Allocator, value: *std.json.Value) void {
    json_helpers.deinitJsonValue(alloc, value);
}

pub fn jsonValuesEqual(lhs: std.json.Value, rhs: std.json.Value) bool {
    return json_helpers.jsonValuesEqual(lhs, rhs);
}

test "distributed join filters accept the structured query" {
    const alloc = std.testing.allocator;
    const leaf = try std.json.parseFromSlice(std.json.Value, alloc, "{\"term\":{\"field\":\"tier\",\"value\":\"premium\"}}", .{});
    defer leaf.deinit();
    var only = (try supportedJoinFiltersFromOpenApi(alloc, .{ .query = leaf.value })).?;
    defer only.deinit(alloc);
    const json = try stringifyJsonValueAlloc(alloc, only.filter_query.?);
    defer alloc.free(json);
    try std.testing.expectEqualStrings("{\"term\":{\"field\":\"tier\",\"value\":\"premium\"}}", json);

    // Both spellings constrain the right table.
    var both = (try supportedJoinFiltersFromOpenApi(alloc, .{
        .query = leaf.value,
        .filter_query = .{ .bytes = "{\"term\":{\"field\":\"tenant\",\"value\":\"acme\"}}" },
    })).?;
    defer both.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 2), both.filter_query.?.object.get("conjuncts").?.array.items.len);

    try std.testing.expectError(error.InvalidQueryRequest, supportedJoinFiltersFromOpenApi(alloc, .{
        .filter_prefix = "docs:",
        .query = leaf.value,
        .limit = -1,
    }));
    try std.testing.expectError(error.UnexpectedEndOfInput, supportedJoinFiltersFromOpenApi(alloc, .{
        .filter_query = .{ .bytes = "{\"term\": {" },
    }));

    // Joins have no exclusion stage.
    const exclusion = try std.json.parseFromSlice(std.json.Value, alloc, "{\"bool\":{\"must_not\":[{\"term\":{\"field\":\"tier\",\"value\":\"free\"}}]}}", .{});
    defer exclusion.deinit();
    try std.testing.expectError(error.UnsupportedQueryRequest, supportedJoinFiltersFromOpenApi(alloc, .{ .query = exclusion.value }));
}

test "distributed join applies auth row filter to right table filter query" {
    const alloc = std.testing.allocator;
    var existing = std.json.parseFromSlice(std.json.Value, alloc, "{\"term\":{\"tier\":\"premium\"}}", .{}) catch unreachable;
    defer existing.deinit();
    var join = SupportedJoinRequest{
        .right_table = try alloc.dupe(u8, "customers"),
        .left_field = try alloc.dupe(u8, "customer_id"),
        .right_field = try alloc.dupe(u8, "id"),
        .right_filters = .{
            .filter_query = try cloneJsonValue(alloc, existing.value),
        },
    };
    defer join.deinit(alloc);

    try applyRightTableRowFilterJson(alloc, &join, "{\"term\":{\"tenant_id\":\"acme\"}}");
    const filter_query = join.right_filters.?.filter_query orelse return error.TestExpectedEqual;
    const json = try stringifyJsonValueAlloc(alloc, filter_query);
    defer alloc.free(json);

    try std.testing.expect(filter_query == .object);
    try std.testing.expect(filter_query.object.get("conjuncts") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"tier\":\"premium\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"tenant_id\":\"acme\"") != null);

    const columns = [_]foreign_mod.Column{
        .{ .name = @constCast("tier"), .data_type = @constCast("text"), .nullable = false },
        .{ .name = @constCast("tenant_id"), .data_type = @constCast("text"), .nullable = false },
    };
    var translated = try foreign_mod.filter.translateAlloc(
        alloc,
        foreign_mod.postgresDialect(),
        json,
        &columns,
    );
    defer translated.deinit(alloc);
    try std.testing.expectEqualStrings("(\"tier\" = $1) AND (\"tenant_id\" = $2)", translated.where_sql);
    try std.testing.expectEqual(@as(usize, 2), translated.args.len);
}

test "distributed join preserves native public filters when adding join predicates" {
    const alloc = std.testing.allocator;
    var public_filter = try std.json.parseFromSlice(
        std.json.Value,
        alloc,
        \\{"match_phrase":"paid receipt","field":"body"}
    ,
        .{},
    );
    defer public_filter.deinit();
    var join_filter = try std.json.parseFromSlice(
        std.json.Value,
        alloc,
        \\{"term":{"customer_id":"cust:a"}}
    ,
        .{},
    );
    defer join_filter.deinit();

    var combined = try buildCombinedRightFilterQueryValue(
        alloc,
        .{ .filter_query = public_filter.value },
        try cloneJsonValue(alloc, join_filter.value),
    );
    defer deinitJsonValue(alloc, &combined);

    try std.testing.expect(combined == .array);
    try std.testing.expectEqual(@as(usize, 2), combined.array.items.len);
    const json = try stringifyJsonValueAlloc(alloc, combined);
    defer alloc.free(json);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"match_phrase\":\"paid receipt\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"customer_id\":\"cust:a\"") != null);
}

test "distributed join uses the native document identity query for _id equality" {
    const alloc = std.testing.allocator;

    var id_query = try buildJoinEqualityQuery(alloc, "_id", .{ .string = "cust:a" });
    defer deinitJsonValue(alloc, &id_query);
    const id_json = try stringifyJsonValueAlloc(alloc, id_query);
    defer alloc.free(id_json);
    try std.testing.expectEqualStrings("{\"doc_id\":{\"ids\":[\"cust:a\"]}}", id_json);

    var field_query = try buildJoinEqualityQuery(alloc, "customer_id", .{ .string = "cust:a" });
    defer deinitJsonValue(alloc, &field_query);
    const field_json = try stringifyJsonValueAlloc(alloc, field_query);
    defer alloc.free(field_json);
    try std.testing.expectEqualStrings("{\"term\":{\"customer_id\":\"cust:a\"}}", field_json);
}

test "distributed inner join releases cloned unmatched rows" {
    const alloc = std.testing.allocator;

    var join = SupportedJoinRequest{
        .right_table = try alloc.dupe(u8, "customers"),
        .join_type = .inner,
        .left_field = try alloc.dupe(u8, "id"),
        .right_field = try alloc.dupe(u8, "_id"),
    };
    defer join.deinit(alloc);

    var left_hit = try testJoinHitAlloc(alloc, "doc:a", 1, "cust:missing");
    defer deinitJsonValue(alloc, &left_hit);
    var result = try mergeJoinedRightHitsAlloc(alloc, &.{left_hit}, join, &.{}, &.{}, false);
    defer result.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 0), result.hits.len);
    try std.testing.expectEqual(@as(i64, 1), result.stats.rows_unmatched_left);
}

test "distributed equality join index preserves first-match semantics" {
    const alloc = std.testing.allocator;
    var join = SupportedJoinRequest{
        .right_table = try alloc.dupe(u8, "customers"),
        .join_type = .inner,
        .left_field = try alloc.dupe(u8, "id"),
        .right_field = try alloc.dupe(u8, "id"),
    };
    defer join.deinit(alloc);

    var left_hit = try testJoinHitAlloc(alloc, "left", 1, "shared");
    defer deinitJsonValue(alloc, &left_hit);
    const right_hits = try alloc.alloc(std.json.Value, 20);
    var initialized: usize = 0;
    errdefer {
        for (right_hits[0..initialized]) |*hit| deinitJsonValue(alloc, hit);
        alloc.free(right_hits);
    }
    defer {
        for (right_hits) |*hit| deinitJsonValue(alloc, hit);
        alloc.free(right_hits);
    }
    for (right_hits, 0..) |*hit, index| {
        hit.* = try testJoinHitAlloc(
            alloc,
            if (index == 0) "right:first" else "right:later",
            1,
            if (index < 2) "shared" else "other",
        );
        initialized += 1;
        const source = hit.object.getPtr("_source").?;
        try source.object.put(
            alloc,
            try alloc.dupe(u8, "name"),
            .{ .string = try alloc.dupe(u8, if (index == 0) "first" else "later") },
        );
    }

    var result = try mergeJoinedRightHitsAlloc(alloc, &.{left_hit}, join, right_hits, &.{}, false);
    defer result.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), result.hits.len);
    try std.testing.expectEqualStrings(
        "first",
        extractJoinValueFromHit(result.hits[0], "customers.name").?.string,
    );
    try std.testing.expect(!EqualityJoinIndex.supports(.{ .float = std.math.nan(f64) }));
}

test "distributed join merge rejects an expired deadline before scanning" {
    const alloc = std.testing.allocator;
    var join = SupportedJoinRequest{
        .right_table = try alloc.dupe(u8, "customers"),
        .join_type = .inner,
        .left_field = try alloc.dupe(u8, "id"),
        .right_field = try alloc.dupe(u8, "id"),
    };
    defer join.deinit(alloc);
    var left_hit = try testJoinHitAlloc(alloc, "left", 1, "shared");
    defer deinitJsonValue(alloc, &left_hit);
    try std.testing.expectError(
        error.Timeout,
        mergeJoinedRightHitsAllocWithDeadline(
            platform_time.monotonicNs(),
            null,
            alloc,
            &.{left_hit},
            join,
            &.{},
            &.{},
            false,
        ),
    );
}

test "distributed join apply context cancels a linear non-equality merge" {
    const alloc = std.testing.allocator;

    var join = SupportedJoinRequest{
        .right_table = try alloc.dupe(u8, "customers"),
        .join_type = .inner,
        .operator = .neq,
        .left_field = try alloc.dupe(u8, "id"),
        .right_field = try alloc.dupe(u8, "id"),
    };
    defer join.deinit(alloc);
    var left_hit = try testJoinHitAlloc(alloc, "left", 1, "shared");
    defer deinitJsonValue(alloc, &left_hit);
    var right_hit = try testJoinHitAlloc(alloc, "right", 1, "shared");
    defer deinitJsonValue(alloc, &right_hit);
    var response = try std.json.parseFromSlice(
        std.json.Value,
        alloc,
        "{\"responses\":[{\"hits\":{\"hits\":[]}}]}",
        .{},
    );
    defer response.deinit();
    var cancellation = std.atomic.Value(bool).init(true);
    var state: u8 = 0;
    const ctx = JoinContext{
        .ptr = &state,
        .vtable = undefined,
        .cancellation = .fromAtomic(&cancellation),
    };

    try std.testing.expectError(
        error.Cancelled,
        applyJoinedRightHitsToResponseWithContext(
            ctx,
            alloc,
            &response.value,
            &.{left_hit},
            join,
            &.{right_hit},
            &.{},
            false,
        ),
    );
}

/// Ordered comparison of two JSON values. Returns -1 (less), 0 (equal), or
/// 1 (greater). Handles cross-type integer/float coercion to match Go's
/// evaluator.CompareOrdered semantics.
pub fn jsonValuesOrdered(lhs: std.json.Value, rhs: std.json.Value) i8 {
    // Numeric types (integer and float) with cross-type coercion.
    const lhs_f64 = jsonNumericToF64(lhs);
    const rhs_f64 = jsonNumericToF64(rhs);
    if (lhs_f64) |l| {
        if (rhs_f64) |r| return orderF64(l, r);
    }

    // String vs string (lexicographic).
    if (lhs == .string and rhs == .string) {
        return orderSlice(lhs.string, rhs.string);
    }

    // number_string vs number_string (lexicographic).
    if (lhs == .number_string and rhs == .number_string) {
        return orderSlice(lhs.number_string, rhs.number_string);
    }

    // Incomparable types — treat as equal (consistent with Go returning 0 for
    // unhandled types).
    return 0;
}

fn jsonNumericToF64(v: std.json.Value) ?f64 {
    return switch (v) {
        .integer => |i| @floatFromInt(i),
        .float => |f| f,
        else => null,
    };
}

fn orderF64(l: f64, r: f64) i8 {
    if (l < r) return -1;
    if (l > r) return 1;
    return 0;
}

fn orderSlice(l: []const u8, r: []const u8) i8 {
    return switch (std.mem.order(u8, l, r)) {
        .lt => -1,
        .gt => 1,
        .eq => 0,
    };
}

/// Operator-aware comparison of two JSON values using a JoinOperator.
pub fn jsonValuesCompare(
    lhs: std.json.Value,
    rhs: std.json.Value,
    operator: metadata_openapi.JoinOperator,
) bool {
    return switch (operator) {
        .eq => jsonValuesEqual(lhs, rhs),
        .neq => !jsonValuesEqual(lhs, rhs),
        .lt => jsonValuesOrdered(lhs, rhs) < 0,
        .lte => jsonValuesOrdered(lhs, rhs) <= 0,
        .gt => jsonValuesOrdered(lhs, rhs) > 0,
        .gte => jsonValuesOrdered(lhs, rhs) >= 0,
    };
}

// ---------------------------------------------------------------------------
// File-level helpers (originally at file scope in http_server.zig)
// ---------------------------------------------------------------------------

pub fn cloneFieldList(alloc: std.mem.Allocator, raw_fields: []const []const u8) ![][]const u8 {
    const fields = try alloc.alloc([]const u8, raw_fields.len);
    var field_index: usize = 0;
    errdefer {
        for (fields[0..field_index]) |field| alloc.free(field);
        alloc.free(fields);
    }
    for (raw_fields) |field| {
        fields[field_index] = try alloc.dupe(u8, field);
        field_index += 1;
    }
    return fields;
}

pub fn freeFieldList(alloc: std.mem.Allocator, fields: [][]const u8) void {
    for (fields) |field| alloc.free(field);
    if (fields.len > 0) alloc.free(fields);
}

// ---------------------------------------------------------------------------
// Private helpers
// ---------------------------------------------------------------------------

fn lockAtomic(mutex: *std.atomic.Mutex) void {
    platform_sync.lockYielding(mutex);
}

pub fn joinJobNowMillis() u64 {
    // Persisted expirations and shared ownership records cross process and
    // machine clock domains, so they must be Unix-time values rather than
    // absolute monotonic timestamps.
    return platform_clock.Clock.real().nowRealtimeMs();
}

pub fn preferredFinalizerStartIndex(job_id: u64, worker_group_ids: []const u64) usize {
    if (worker_group_ids.len == 0) return 0;
    return @intCast(job_id % worker_group_ids.len);
}

fn indexOfWorkerGroup(worker_group_ids: []const u64, group_id: u64) ?usize {
    for (worker_group_ids, 0..) |candidate, index| {
        if (candidate == group_id) return index;
    }
    return null;
}

test "distributed join buildJoinPartitionExecutionResultAlloc clones owned inputs" {
    const alloc = std.testing.allocator;

    const original_hits = try alloc.alloc(std.json.Value, 1);
    errdefer alloc.free(original_hits);
    original_hits[0] = try testJoinHitAlloc(alloc, "doc:1", 3.5, "1");

    var matched_right_ids = std.StringHashMapUnmanaged(void){};
    defer matched_right_ids.deinit(alloc);
    try matched_right_ids.put(alloc, "right:1", {});

    const worker_attempts = [_]JoinPartitionExecutionResult.WorkerAttempt{
        .{
            .partition_index = 2,
            .worker_group_id = 42,
            .succeeded = true,
        },
    };

    var result = try buildJoinPartitionExecutionResultAlloc(
        alloc,
        original_hits,
        .{
            .left_rows_scanned = 1,
            .right_rows_scanned = 2,
            .rows_matched = 1,
        },
        3,
        &matched_right_ids,
        123,
        .dispatching,
        4,
        2,
        999,
        1,
        &worker_attempts,
    );
    defer result.deinit(alloc);

    json_helpers.deinitJsonValue(alloc, &original_hits[0]);
    alloc.free(original_hits);

    try std.testing.expectEqual(@as(usize, 1), result.hits.len);
    try std.testing.expectEqualStrings("doc:1", result.hits[0].object.get("_id").?.string);
    try std.testing.expectEqual(@as(usize, 1), result.matched_right_ids.len);
    try std.testing.expectEqualStrings("right:1", result.matched_right_ids[0]);
    try std.testing.expectEqual(@as(usize, 1), result.worker_attempts.len);
    try std.testing.expectEqual(@as(usize, 2), result.worker_attempts[0].partition_index);
    try std.testing.expectEqual(@as(u64, 42), result.worker_attempts[0].worker_group_id);
    try std.testing.expectEqual(@as(?u64, 123), result.job_id);
    try std.testing.expectEqual(@as(?JoinShuffleJobPhase, .dispatching), result.job_phase);
    try std.testing.expectEqual(@as(usize, 4), result.total_partitions);
    try std.testing.expectEqual(@as(usize, 2), result.completed_partitions);
}

test "distributed right join unmatched completion appends hits and updates stats" {
    const alloc = std.testing.allocator;

    const existing_hits = try alloc.alloc(std.json.Value, 1);
    errdefer alloc.free(existing_hits);
    existing_hits[0] = try testJoinHitAlloc(alloc, "doc:left", 1.0, "left");

    var result = JoinPartitionExecutionResult{
        .hits = existing_hits,
        .stats = .{
            .left_rows_scanned = 1,
            .right_rows_scanned = 2,
            .rows_matched = 1,
        },
        .groups_queried = 1,
    };
    defer result.deinit(alloc);

    var join = try testSupportedJoinRequestAlloc(alloc);
    defer join.deinit(alloc);
    join.join_type = .right;

    const right_hits = try alloc.alloc(std.json.Value, 2);
    defer {
        for (right_hits) |*item| deinitJsonValue(alloc, item);
        alloc.free(right_hits);
    }
    right_hits[0] = try testJoinHitAlloc(alloc, "doc:matched", 0.0, "matched");
    right_hits[1] = try testJoinHitAlloc(alloc, "doc:right", 0.0, "right");

    var matched_right_ids = std.StringHashMapUnmanaged(void){};
    defer matched_right_ids.deinit(alloc);
    try matched_right_ids.put(alloc, "doc:matched", {});

    const completion_hits = try buildDistributedRightJoinUnmatchedHitsAlloc(
        alloc,
        right_hits,
        join,
        &.{},
        false,
        &matched_right_ids,
    );
    var completion: DistributedRightJoinUnmatchedCompletion = .{
        .hits = completion_hits,
        .groups_queried = 4,
        .right_rows_scanned = right_hits.len,
    };
    defer completion.deinit(alloc);
    try appendBuiltDistributedRightJoinUnmatchedHitsToResultAlloc(alloc, &result, &completion);

    try std.testing.expectEqual(@as(usize, 2), result.hits.len);
    try std.testing.expectEqualStrings("doc:left", result.hits[0].object.get("_id").?.string);
    try std.testing.expectEqualStrings("doc:right", result.hits[1].object.get("_id").?.string);
    try std.testing.expectEqual(@as(i64, 4), result.stats.right_rows_scanned);
    try std.testing.expectEqual(@as(i64, 1), result.stats.rows_unmatched_right);
    try std.testing.expectEqual(@as(usize, 4), result.groups_queried);
}

test "distributed join unmatched worker returns only unmatched synthetic hits" {
    const FakeCtx = struct {
        fn adminSnapshot(_: *anyopaque) !?metadata_api.AdminSnapshot {
            return null;
        }
        fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
        fn getJoinShuffleLease(_: *anyopaque, _: u64) !?metadata_table_manager.ShuffleJoinLeaseRecord {
            return null;
        }
        fn upsertJoinShuffleLease(_: *anyopaque, _: metadata_table_manager.ShuffleJoinLeaseRecord) !void {}
        fn removeJoinShuffleLease(_: *anyopaque, _: u64) !void {}
        fn executePlainQuery(_: *anyopaque, _: std.mem.Allocator, _: table_reads.TableReadSource, _: []const u8, _: []const u8, _: ?[]const u8, _: ?u64, _: ?CancellationToken) !query_api.QueryResponse {
            return error.UnsupportedOperation;
        }
        fn executeQueryDispatch(_: *anyopaque, _: std.mem.Allocator, _: table_reads.TableReadSource, _: []const u8, _: []const u8, _: ?[]const u8, _: ?u64, _: ?CancellationToken) ![]u8 {
            return error.UnsupportedOperation;
        }
        fn buildOwnedSearchRequest(_: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, query_value: std.json.Value, _: ?u64, _: ?CancellationToken) !query_api.OwnedQueryRequest {
            const body = try stringifyJsonValueAlloc(alloc, query_value);
            defer alloc.free(body);
            return try query_api.parseQueryRequest(alloc, null, table_name, body);
        }
        fn ensureForeignRegistry(_: *anyopaque) !*const foreign_mod.Registry {
            return error.UnsupportedOperation;
        }

        fn ctx(self: *@This()) JoinContext {
            return .{
                .require_authoritative_routing = false,
                .ptr = self,
                .vtable = &.{
                    .acquire_planning = comptime planningFixture(adminSnapshot, freeAdminSnapshot),
                    .get_join_shuffle_lease = getJoinShuffleLease,
                    .upsert_join_shuffle_lease = upsertJoinShuffleLease,
                    .remove_join_shuffle_lease = removeJoinShuffleLease,
                    .execute_plain_query = executePlainQuery,
                    .execute_query_dispatch = executeQueryDispatch,
                    .build_owned_search_request = buildOwnedSearchRequest,
                    .ensure_foreign_registry = ensureForeignRegistry,
                },
            };
        }
    };

    const FakeReads = struct {
        fn source(self: *@This()) table_reads.TableReadSource {
            return .{
                .ptr = self,
                .vtable = &.{
                    .lookup = lookup,
                    .scan = scan,
                    .query = query,
                    .query_group_local = queryGroupLocal,
                },
            };
        }

        fn lookup(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: db_mod.types.LookupOptions, _: raft_mod.ReadConsistency) !?table_reads.LookupResponse {
            return error.UnsupportedOperation;
        }

        fn scan(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: []const u8, _: db_mod.types.ScanOptions, _: raft_mod.ReadConsistency) !?table_reads.ScanResponse {
            return error.UnsupportedOperation;
        }

        fn query(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db_mod.types.SearchRequest, _: raft_mod.ReadConsistency) !?query_api.QueryResponse {
            return error.UnsupportedOperation;
        }

        fn queryGroupLocal(_: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, _: db_mod.types.SearchRequest, _: raft_mod.ReadConsistency) !?query_api.QueryResponse {
            try std.testing.expectEqual(@as(u64, 201), group_id);
            try std.testing.expectEqualStrings("customers", table_name);
            return .{ .json = try alloc.dupe(u8, "{\"responses\":[{\"hits\":{\"total\":{\"value\":2,\"relation\":\"exact\"},\"max_score\":0,\"hits\":[{\"_id\":\"cust:a\",\"_score\":0,\"_source\":{\"name\":\"Alice\"}},{\"_id\":\"cust:z\",\"_score\":0,\"_source\":{\"name\":\"Zoe\"}}]}}]}") };
        }
    };

    const alloc = std.testing.allocator;
    var ctx_source = FakeCtx{};
    var reads = FakeReads{};

    var join = try testSupportedJoinRequestAlloc(alloc);
    defer join.deinit(alloc);
    join.join_type = .right;

    const left_hits = try alloc.alloc(std.json.Value, 1);
    defer {
        for (left_hits) |*item| deinitJsonValue(alloc, item);
        alloc.free(left_hits);
    }
    left_hits[0] = try testJoinHitAlloc(alloc, "doc:left", 1.0, "cust:a");

    const left_fields = [_][]const u8{"title"};
    const body = try encodeJoinUnmatchedRequest(alloc, join, left_hits.len, &left_fields, false, &.{"cust:a"}, null);
    defer alloc.free(body);

    const response = try executeJoinUnmatchedLocal(ctx_source.ctx(), alloc, reads.source(), 201, "customers", body);
    defer {
        for (@constCast(response.hits)) |*item| deinitJsonValue(alloc, item);
        if (response.hits.len > 0) alloc.free(response.hits);
    }

    try std.testing.expectEqual(@as(usize, 1), response.hits.len);
    try std.testing.expectEqual(@as(u64, 2), response.right_rows_scanned);
    try std.testing.expectEqualStrings("cust:z", response.hits[0].object.get("_id").?.string);
    try std.testing.expect(extractJoinValueFromHit(response.hits[0], "title").? == .null);
    const customer_name = extractJoinValueFromHit(response.hits[0], "customers.name").?;
    try std.testing.expectEqualStrings("Zoe", customer_name.string);
}

test "distributed join unmatched worker pages group-local right hits" {
    const FakeCtx = struct {
        fn adminSnapshot(_: *anyopaque) !?metadata_api.AdminSnapshot {
            return null;
        }
        fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
        fn getJoinShuffleLease(_: *anyopaque, _: u64) !?metadata_table_manager.ShuffleJoinLeaseRecord {
            return null;
        }
        fn upsertJoinShuffleLease(_: *anyopaque, _: metadata_table_manager.ShuffleJoinLeaseRecord) !void {}
        fn removeJoinShuffleLease(_: *anyopaque, _: u64) !void {}
        fn executePlainQuery(_: *anyopaque, _: std.mem.Allocator, _: table_reads.TableReadSource, _: []const u8, _: []const u8, _: ?[]const u8, _: ?u64, _: ?CancellationToken) !query_api.QueryResponse {
            return error.UnsupportedOperation;
        }
        fn executeQueryDispatch(_: *anyopaque, _: std.mem.Allocator, _: table_reads.TableReadSource, _: []const u8, _: []const u8, _: ?[]const u8, _: ?u64, _: ?CancellationToken) ![]u8 {
            return error.UnsupportedOperation;
        }
        fn buildOwnedSearchRequest(_: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, query_value: std.json.Value, _: ?u64, _: ?CancellationToken) !query_api.OwnedQueryRequest {
            const body = try json_helpers.stringifyJsonValueAlloc(alloc, query_value);
            defer alloc.free(body);
            return try query_api.parseQueryRequest(alloc, null, table_name, body);
        }
        fn ensureForeignRegistry(_: *anyopaque) !*const foreign_mod.Registry {
            return error.UnsupportedOperation;
        }

        fn ctx(self: *@This()) JoinContext {
            return .{
                .require_authoritative_routing = false,
                .ptr = self,
                .vtable = &.{
                    .acquire_planning = comptime planningFixture(adminSnapshot, freeAdminSnapshot),
                    .get_join_shuffle_lease = getJoinShuffleLease,
                    .upsert_join_shuffle_lease = upsertJoinShuffleLease,
                    .remove_join_shuffle_lease = removeJoinShuffleLease,
                    .execute_plain_query = executePlainQuery,
                    .execute_query_dispatch = executeQueryDispatch,
                    .build_owned_search_request = buildOwnedSearchRequest,
                    .ensure_foreign_registry = ensureForeignRegistry,
                },
            };
        }
    };

    const FakeReads = struct {
        calls: usize = 0,
        truncate: bool = false,

        fn source(self: *@This()) table_reads.TableReadSource {
            return .{
                .ptr = self,
                .vtable = &.{
                    .lookup = lookup,
                    .scan = scan,
                    .query = query,
                    .query_group_local = queryGroupLocal,
                    .search_result_group_local = searchResultGroupLocal,
                },
            };
        }

        fn lookup(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: db_mod.types.LookupOptions, _: raft_mod.ReadConsistency) !?table_reads.LookupResponse {
            return error.UnsupportedOperation;
        }

        fn scan(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: []const u8, _: db_mod.types.ScanOptions, _: raft_mod.ReadConsistency) !?table_reads.ScanResponse {
            return error.UnsupportedOperation;
        }

        fn query(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db_mod.types.SearchRequest, _: raft_mod.ReadConsistency) !?query_api.QueryResponse {
            return error.UnsupportedOperation;
        }

        fn queryGroupLocal(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: db_mod.types.SearchRequest, _: raft_mod.ReadConsistency) !?query_api.QueryResponse {
            _ = ptr;
            _ = alloc;
            _ = group_id;
            _ = table_name;
            _ = req;
            return error.UnsupportedOperation;
        }

        fn searchResultGroupLocal(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: db_mod.types.SearchRequest, _: raft_mod.ReadConsistency) !?db_mod.types.SearchResult {
            var self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(u64, 201), group_id);
            try std.testing.expectEqualStrings("customers", table_name);
            if (self.calls == 0) {
                try std.testing.expectEqual(@as(?u64, null), req.identity_read_generation);
            } else {
                try std.testing.expectEqual(@as(?u64, 7), req.identity_read_generation);
            }
            self.calls += 1;

            const total_hits: usize = unmatched_right_join_group_chunk_limit + 2;
            const start: usize = req.offset;
            const end: usize = if (self.truncate and start > 0) start else @min(total_hits, start + req.limit);

            const hits = try alloc.alloc(db_mod.types.SearchHit, end - start);
            var initialized: usize = 0;
            errdefer {
                for (hits[0..initialized]) |*hit| hit.deinit(alloc);
                alloc.free(hits);
            }
            for (start..end, 0..) |i, out_idx| {
                hits[out_idx] = .{
                    .id = try std.fmt.allocPrint(alloc, "cust:{d}", .{i}),
                    .score = 0,
                    .stored_data = try std.fmt.allocPrint(alloc, "{{\"name\":\"User {d}\"}}", .{i}),
                };
                initialized += 1;
            }

            return .{
                .alloc = alloc,
                .hits = hits,
                .total_hits = @intCast(total_hits),
                .identity_read_generation = 7,
            };
        }
    };

    const alloc = std.testing.allocator;
    var ctx_source = FakeCtx{};
    var reads = FakeReads{};

    var join = try testSupportedJoinRequestAlloc(alloc);
    defer join.deinit(alloc);
    join.join_type = .right;

    const left_fields = [_][]const u8{"title"};
    const body = try encodeJoinUnmatchedRequest(alloc, join, 1, &left_fields, false, &.{"cust:0"}, null);
    defer alloc.free(body);

    const response = try executeJoinUnmatchedLocal(ctx_source.ctx(), alloc, reads.source(), 201, "customers", body);
    defer {
        for (@constCast(response.hits)) |*item| json_helpers.deinitJsonValue(alloc, item);
        if (response.hits.len > 0) alloc.free(response.hits);
    }

    try std.testing.expect(reads.calls >= 2);
    try std.testing.expectEqual(@as(u64, unmatched_right_join_group_chunk_limit + 2), response.right_rows_scanned);
    try std.testing.expectEqual(@as(usize, unmatched_right_join_group_chunk_limit + 1), response.hits.len);
    try std.testing.expectEqualStrings("cust:1", response.hits[0].object.get("_id").?.string);
    try std.testing.expectEqualStrings(
        "User 129",
        extractJoinValueFromHit(response.hits[response.hits.len - 1], "customers.name").?.string,
    );
    reads = .{ .truncate = true };
    try std.testing.expectError(error.DistributedQueryUnavailable, executeJoinUnmatchedLocal(ctx_source.ctx(), alloc, reads.source(), 201, "customers", body));
    try std.testing.expectEqual(@as(usize, 2), reads.calls);
}

test "distributed join follow-up pagination requires stamped identity request" {
    try std.testing.expectError(error.UnsupportedQueryRequest, requireStampedJoinFollowupRequest(.{}));
    try requireStampedJoinFollowupRequest(.{ .identity_read_generation = 7 });
}

test "distributed join group-local hit pagination reuses structured search generation" {
    const FakeReads = struct {
        calls: usize = 0,
        fail_followup: bool = false,
        short_followup: bool = false,
        query_fallback_called: bool = false,

        fn source(self: *@This()) table_reads.TableReadSource {
            return .{
                .ptr = self,
                .vtable = &.{
                    .lookup = lookup,
                    .scan = scan,
                    .query = query,
                    .query_group_local = queryGroupLocal,
                    .search_result_group_local = searchResultGroupLocal,
                },
            };
        }

        fn lookup(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: db_mod.types.LookupOptions, _: raft_mod.ReadConsistency) !?table_reads.LookupResponse {
            return error.UnsupportedOperation;
        }

        fn scan(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: []const u8, _: db_mod.types.ScanOptions, _: raft_mod.ReadConsistency) !?table_reads.ScanResponse {
            return error.UnsupportedOperation;
        }

        fn query(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db_mod.types.SearchRequest, _: raft_mod.ReadConsistency) !?query_api.QueryResponse {
            return error.UnsupportedOperation;
        }

        fn queryGroupLocal(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.SearchRequest, _: raft_mod.ReadConsistency) !?query_api.QueryResponse {
            var self: *@This() = @ptrCast(@alignCast(ptr));
            self.query_fallback_called = true;
            return error.UnsupportedOperation;
        }

        fn searchResultGroupLocal(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: db_mod.types.SearchRequest, _: raft_mod.ReadConsistency) !?db_mod.types.SearchResult {
            var self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(u64, 301), group_id);
            try std.testing.expectEqualStrings("customers", table_name);
            if (self.calls == 0) {
                try std.testing.expectEqual(@as(?u64, null), req.identity_read_generation);
                try std.testing.expectEqual(@as(u32, 10), req.limit);
            } else {
                try std.testing.expectEqual(@as(?u64, 9), req.identity_read_generation);
                try std.testing.expectEqual(@as(u32, 12), req.limit);
                if (self.fail_followup) return error.ReadFailed;
            }
            self.calls += 1;

            const total_hits: usize = 12;
            const count: usize = if (req.limit >= total_hits and !self.short_followup) total_hits else 10;
            const hits = try alloc.alloc(db_mod.types.SearchHit, count);
            var initialized: usize = 0;
            errdefer {
                for (hits[0..initialized]) |*hit| hit.deinit(alloc);
                alloc.free(hits);
            }
            for (0..count) |i| {
                hits[i] = .{
                    .id = try std.fmt.allocPrint(alloc, "cust:{d}", .{i}),
                    .score = 0,
                    .stored_data = try std.fmt.allocPrint(alloc, "{{\"name\":\"User {d}\"}}", .{i}),
                };
                initialized += 1;
            }

            return .{
                .alloc = alloc,
                .hits = hits,
                .total_hits = @intCast(total_hits),
                .identity_read_generation = 9,
            };
        }
    };

    const alloc = std.testing.allocator;
    var reads = FakeReads{};
    var hits = std.json.Array.init(alloc);
    defer {
        for (hits.items) |*hit| json_helpers.deinitJsonValue(alloc, hit);
        hits.deinit();
    }

    try std.testing.expect(try appendGroupLocalJoinHits(
        .{ .ptr = &reads, .vtable = undefined },
        alloc,
        reads.source(),
        301,
        "customers",
        .{},
        false,
        &hits,
    ));
    try std.testing.expectEqual(@as(usize, 2), reads.calls);
    try std.testing.expect(!reads.query_fallback_called);
    try std.testing.expectEqual(@as(usize, 12), hits.items.len);
    try std.testing.expectEqualStrings("cust:11", hits.items[11].object.get("_id").?.string);
    try std.testing.expectEqualStrings("User 11", hits.items[11].object.get("_source").?.object.get("name").?.string);
    reads = .{ .fail_followup = true };
    try std.testing.expectError(error.ReadFailed, appendGroupLocalJoinHits(.{ .ptr = &reads, .vtable = undefined }, alloc, reads.source(), 301, "customers", .{}, false, &hits));
    reads = .{ .short_followup = true };
    try std.testing.expectError(error.DistributedQueryUnavailable, appendGroupLocalJoinHits(.{ .ptr = &reads, .vtable = undefined }, alloc, reads.source(), 301, "customers", .{}, false, &hits));
    try std.testing.expectEqual(@as(usize, 12), hits.items.len);
}

test "distributed join group-local hit pagination releases partial JSON on a failed follow-up" {
    const Fixture = struct {
        calls: usize = 0,
        short_followup: bool = false,
        fn query(raw: *anyopaque, a: std.mem.Allocator, _: u64, _: []const u8, req: db_mod.types.SearchRequest, _: raft_mod.ReadConsistency) !?query_api.QueryResponse {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            if (self.calls > 1) {
                try std.testing.expectEqual(@as(?u64, 9), req.identity_read_generation);
                try std.testing.expectEqual(@as(u32, 12), req.limit);
                if (!self.short_followup) return .{ .json = try a.dupe(u8, "{") };
            }
            return .{
                .identity_read_generation = 9,
                .json = try a.dupe(u8,
                    \\{"responses":[{"hits":{"total":{"value":12,"relation":"exact"},"hits":[{}]}}]}
                ),
            };
        }
    };
    const a = std.testing.allocator;
    var fixture: Fixture = .{};
    const source: table_reads.TableReadSource = .{ .ptr = &fixture, .vtable = &.{ .lookup = undefined, .scan = undefined, .query = undefined, .query_group_local = Fixture.query } };
    var hits = std.json.Array.init(a);
    defer hits.deinit();
    try std.testing.expectError(error.InternalFailure, appendGroupLocalJoinHits(.{ .ptr = &fixture, .vtable = undefined }, a, source, 1, "right", .{}, false, &hits));
    try std.testing.expectEqual(@as(usize, 2), fixture.calls);
    fixture = .{ .short_followup = true };
    try std.testing.expectError(error.DistributedQueryUnavailable, appendGroupLocalJoinHits(.{ .ptr = &fixture, .vtable = undefined }, a, source, 1, "right", .{}, false, &hits));
    try std.testing.expectEqual(@as(usize, 2), fixture.calls);
    try std.testing.expectEqual(@as(usize, 0), hits.items.len);
}

test "distributed right join unmatched tracking uses ordinal identity keys" {
    const alloc = std.testing.allocator;

    var join = try testSupportedJoinRequestAlloc(alloc);
    defer join.deinit(alloc);
    join.join_type = .right;

    var left_source = std.json.Value{ .object = std.json.ObjectMap.empty };
    defer if (left_source != .null) deinitJsonValue(alloc, &left_source);
    try putOwnedJsonField(alloc, &left_source.object, "customer_id", .{ .string = try alloc.dupe(u8, "cust:alias-a") });
    var left_hit = std.json.Value{ .object = std.json.ObjectMap.empty };
    defer if (left_hit != .null) deinitJsonValue(alloc, &left_hit);
    try putOwnedJsonField(alloc, &left_hit.object, "_id", .{ .string = try alloc.dupe(u8, "order:1") });
    try putOwnedJsonField(alloc, &left_hit.object, "_source", left_source);
    left_source = .null;

    var matched_source = std.json.Value{ .object = std.json.ObjectMap.empty };
    defer if (matched_source != .null) deinitJsonValue(alloc, &matched_source);
    try putOwnedJsonField(alloc, &matched_source.object, "name", .{ .string = try alloc.dupe(u8, "Ada") });
    var matched_right = std.json.Value{ .object = std.json.ObjectMap.empty };
    defer if (matched_right != .null) deinitJsonValue(alloc, &matched_right);
    try putOwnedJsonField(alloc, &matched_right.object, "_id", .{ .string = try alloc.dupe(u8, "cust:alias-a") });
    try putOwnedJsonField(alloc, &matched_right.object, join_model.internal_doc_identity_key_field, .{ .string = try alloc.dupe(u8, "o:7") });
    try putOwnedJsonField(alloc, &matched_right.object, "_source", matched_source);
    matched_source = .null;

    var alias_source = std.json.Value{ .object = std.json.ObjectMap.empty };
    defer if (alias_source != .null) deinitJsonValue(alloc, &alias_source);
    try putOwnedJsonField(alloc, &alias_source.object, "name", .{ .string = try alloc.dupe(u8, "Ada alias") });
    var alias_right = std.json.Value{ .object = std.json.ObjectMap.empty };
    defer if (alias_right != .null) deinitJsonValue(alloc, &alias_right);
    try putOwnedJsonField(alloc, &alias_right.object, "_id", .{ .string = try alloc.dupe(u8, "cust:alias-b") });
    try putOwnedJsonField(alloc, &alias_right.object, join_model.internal_doc_identity_key_field, .{ .string = try alloc.dupe(u8, "o:7") });
    try putOwnedJsonField(alloc, &alias_right.object, "_source", alias_source);
    alias_source = .null;

    const left_hits = [_]std.json.Value{left_hit};
    const right_hits = [_]std.json.Value{ matched_right, alias_right };
    var result = try mergeJoinedRightHitsAlloc(alloc, &left_hits, join, &right_hits, &.{}, false);
    defer result.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 1), result.hits.len);
    try std.testing.expectEqual(@as(i64, 1), result.stats.rows_matched);
    try std.testing.expectEqual(@as(i64, 0), result.stats.rows_unmatched_right);
    try std.testing.expectEqual(@as(usize, 1), result.matched_right_ids.len);
    try std.testing.expectEqualStrings("o:7", result.matched_right_ids[0]);
}

test "distributed join unmatched worker prefers local search results over query envelopes" {
    const FakeCtx = struct {
        fn adminSnapshot(_: *anyopaque) !?metadata_api.AdminSnapshot {
            return null;
        }
        fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
        fn getJoinShuffleLease(_: *anyopaque, _: u64) !?metadata_table_manager.ShuffleJoinLeaseRecord {
            return null;
        }
        fn upsertJoinShuffleLease(_: *anyopaque, _: metadata_table_manager.ShuffleJoinLeaseRecord) !void {}
        fn removeJoinShuffleLease(_: *anyopaque, _: u64) !void {}
        fn executePlainQuery(_: *anyopaque, _: std.mem.Allocator, _: table_reads.TableReadSource, _: []const u8, _: []const u8, _: ?[]const u8, _: ?u64, _: ?CancellationToken) !query_api.QueryResponse {
            return error.UnsupportedOperation;
        }
        fn executeQueryDispatch(_: *anyopaque, _: std.mem.Allocator, _: table_reads.TableReadSource, _: []const u8, _: []const u8, _: ?[]const u8, _: ?u64, _: ?CancellationToken) ![]u8 {
            return error.UnsupportedOperation;
        }
        fn buildOwnedSearchRequest(_: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, query_value: std.json.Value, _: ?u64, _: ?CancellationToken) !query_api.OwnedQueryRequest {
            const body = try json_helpers.stringifyJsonValueAlloc(alloc, query_value);
            defer alloc.free(body);
            var owned = try query_api.parseQueryRequest(alloc, null, table_name, body);
            owned.req.identity_read_generation = 7;
            return owned;
        }
        fn ensureForeignRegistry(_: *anyopaque) !*const foreign_mod.Registry {
            return error.UnsupportedOperation;
        }

        fn ctx(self: *@This()) JoinContext {
            return .{
                .require_authoritative_routing = false,
                .ptr = self,
                .vtable = &.{
                    .acquire_planning = comptime planningFixture(adminSnapshot, freeAdminSnapshot),
                    .get_join_shuffle_lease = getJoinShuffleLease,
                    .upsert_join_shuffle_lease = upsertJoinShuffleLease,
                    .remove_join_shuffle_lease = removeJoinShuffleLease,
                    .execute_plain_query = executePlainQuery,
                    .execute_query_dispatch = executeQueryDispatch,
                    .build_owned_search_request = buildOwnedSearchRequest,
                    .ensure_foreign_registry = ensureForeignRegistry,
                },
            };
        }
    };

    const FakeReads = struct {
        calls: usize = 0,

        fn source(self: *@This()) table_reads.TableReadSource {
            return .{
                .ptr = self,
                .vtable = &.{
                    .lookup = lookup,
                    .scan = scan,
                    .query = query,
                    .query_group_local = queryGroupLocal,
                    .search_result_group_local = searchResultGroupLocal,
                },
            };
        }

        fn lookup(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: db_mod.types.LookupOptions, _: raft_mod.ReadConsistency) !?table_reads.LookupResponse {
            return error.UnsupportedOperation;
        }

        fn scan(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: []const u8, _: db_mod.types.ScanOptions, _: raft_mod.ReadConsistency) !?table_reads.ScanResponse {
            return error.UnsupportedOperation;
        }

        fn query(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db_mod.types.SearchRequest, _: raft_mod.ReadConsistency) !?query_api.QueryResponse {
            return error.UnsupportedOperation;
        }

        fn queryGroupLocal(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.SearchRequest, _: raft_mod.ReadConsistency) !?query_api.QueryResponse {
            return error.TestUnexpectedResult;
        }

        fn searchResultGroupLocal(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: db_mod.types.SearchRequest, _: raft_mod.ReadConsistency) !?db_mod.types.SearchResult {
            var self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(u64, 201), group_id);
            try std.testing.expectEqualStrings("customers", table_name);
            self.calls += 1;

            const total_hits: usize = unmatched_right_join_group_chunk_limit + 2;
            const start: usize = req.offset;
            const end: usize = @min(total_hits, start + req.limit);
            const hits = try alloc.alloc(db_mod.types.SearchHit, end - start);
            errdefer alloc.free(hits);
            for (start..end, 0..) |i, out_index| {
                hits[out_index] = .{
                    .id = try std.fmt.allocPrint(alloc, "cust:{d}", .{i}),
                    .score = 0,
                    .stored_data = try std.fmt.allocPrint(alloc, "{{\"name\":\"User {d}\"}}", .{i}),
                };
            }
            return .{
                .alloc = alloc,
                .hits = hits,
                .total_hits = @intCast(total_hits),
            };
        }
    };

    const alloc = std.testing.allocator;
    var ctx_source = FakeCtx{};
    var reads = FakeReads{};

    var join = try testSupportedJoinRequestAlloc(alloc);
    defer join.deinit(alloc);
    join.join_type = .right;

    const left_fields = [_][]const u8{"title"};
    const body = try encodeJoinUnmatchedRequest(alloc, join, 1, &left_fields, false, &.{"cust:0"}, null);
    defer alloc.free(body);

    const response = try executeJoinUnmatchedLocal(ctx_source.ctx(), alloc, reads.source(), 201, "customers", body);
    defer {
        for (@constCast(response.hits)) |*item| json_helpers.deinitJsonValue(alloc, item);
        if (response.hits.len > 0) alloc.free(response.hits);
    }

    try std.testing.expect(reads.calls >= 2);
    try std.testing.expectEqual(@as(u64, unmatched_right_join_group_chunk_limit + 2), response.right_rows_scanned);
    try std.testing.expectEqual(@as(usize, unmatched_right_join_group_chunk_limit + 1), response.hits.len);
    try std.testing.expectEqualStrings("cust:1", response.hits[0].object.get("_id").?.string);
    try std.testing.expectEqualStrings(
        "User 129",
        extractJoinValueFromHit(response.hits[response.hits.len - 1], "customers.name").?.string,
    );
}

test "distributed join rejects doc identity rebuild before right-table fanout" {
    const FakeCtx = struct {
        statuses: []metadata_reconciler.MergedGroupStatus,

        const tables = [_]metadata_table_manager.TableRecord{.{
            .table_id = 42,
            .name = "customers",
        }};
        const ranges = [_]metadata_table_manager.RangeRecord{
            .{
                .group_id = 201,
                .range_id = 9001,
                .table_id = 42,
                .start_key = "",
                .end_key = "m",
            },
            .{
                .group_id = 202,
                .range_id = 9002,
                .table_id = 42,
                .start_key = "m",
                .end_key = null,
                .doc_identity_shard_id = 201,
                .doc_identity_range_id = 9001,
            },
        };

        fn adminSnapshot(ptr: *anyopaque) !?metadata_api.AdminSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return .{
                .status = .{
                    .metadata_group_id = 1,
                    .metrics = .{},
                },
                .tables = @constCast(tables[0..]),
                .ranges = @constCast(ranges[0..]),
                .stores = &.{},
                .placement_intents = &.{},
                .split_transitions = &.{},
                .merge_transitions = &.{},
                .merged_group_statuses = self.statuses,
            };
        }

        fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
        fn executePlainQuery(_: *anyopaque, _: std.mem.Allocator, _: table_reads.TableReadSource, _: []const u8, _: []const u8, _: ?[]const u8, _: ?u64, _: ?CancellationToken) !query_api.QueryResponse {
            return error.UnsupportedOperation;
        }
        fn executeQueryDispatch(_: *anyopaque, _: std.mem.Allocator, _: table_reads.TableReadSource, _: []const u8, _: []const u8, _: ?[]const u8, _: ?u64, _: ?CancellationToken) ![]u8 {
            return error.UnsupportedOperation;
        }
        fn buildOwnedSearchRequest(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: std.json.Value, _: ?u64, _: ?CancellationToken) !query_api.OwnedQueryRequest {
            return error.UnsupportedOperation;
        }
        fn ensureForeignRegistry(_: *anyopaque) !*const foreign_mod.Registry {
            return error.UnsupportedOperation;
        }

        fn ctx(self: *@This()) JoinContext {
            return .{
                .require_authoritative_routing = false,
                .ptr = self,
                .vtable = &.{
                    .acquire_planning = comptime planningFixture(adminSnapshot, freeAdminSnapshot),
                    .execute_plain_query = executePlainQuery,
                    .execute_query_dispatch = executeQueryDispatch,
                    .build_owned_search_request = buildOwnedSearchRequest,
                    .ensure_foreign_registry = ensureForeignRegistry,
                },
            };
        }
    };

    const alloc = std.testing.allocator;
    var statuses = [_]metadata_reconciler.MergedGroupStatus{
        .{
            .group_id = 201,
            .doc_identity = .{
                .namespace_table_id = 42,
                .namespace_shard_id = 201,
                .namespace_range_id = 9001,
                .next_ordinal = 3,
                .allocated_ordinals = 2,
                .state_rows = 2,
                .live_ordinals = 2,
                .complete = true,
            },
        },
        .{
            .group_id = 202,
            .doc_identity = .{
                .namespace_table_id = 42,
                .namespace_shard_id = 201,
                .namespace_range_id = 9001,
                .next_ordinal = 3,
                .allocated_ordinals = 2,
                .state_rows = 2,
                .live_ordinals = 2,
                .complete = true,
            },
        },
    };
    var ctx_source = FakeCtx{ .statuses = statuses[0..] };

    var groups = (try DistributedRightJoinGroups.init(ctx_source.ctx(), alloc, "customers", 2)) orelse return error.TestUnexpectedResult;
    defer groups.deinit();
    try std.testing.expectEqual(@as(usize, 2), groups.group_ids.len);

    statuses[1].doc_identity.rebuild_required = true;
    try std.testing.expectError(
        error.DocIdentityNamespaceMismatch,
        DistributedRightJoinGroups.init(ctx_source.ctx(), alloc, "customers", 2),
    );
    statuses[1].doc_identity.rebuild_required = false;

    statuses[0].doc_identity_reassignment_active = true;
    try std.testing.expectError(
        error.DocIdentityNamespaceMismatch,
        DistributedRightJoinGroups.init(ctx_source.ctx(), alloc, "customers", 2),
    );
    statuses[0].doc_identity_reassignment_active = false;

    statuses[1].doc_identity = .{
        .namespace_table_id = 42,
        .namespace_shard_id = 202,
        .namespace_range_id = 9002,
        .complete = true,
    };
    try std.testing.expectError(
        error.DocIdentityNamespaceMismatch,
        DistributedRightJoinGroups.init(ctx_source.ctx(), alloc, "customers", 2),
    );
}

test "distributed join stateful shuffle rejects doc identity rebuild before worker dispatch" {
    const FakeCtx = struct {
        statuses: []metadata_reconciler.MergedGroupStatus,

        const tables = [_]metadata_table_manager.TableRecord{.{
            .table_id = 42,
            .name = "customers",
        }};
        const ranges = [_]metadata_table_manager.RangeRecord{
            .{
                .group_id = 201,
                .range_id = 9001,
                .table_id = 42,
                .start_key = "",
                .end_key = "m",
            },
            .{
                .group_id = 202,
                .range_id = 9002,
                .table_id = 42,
                .start_key = "m",
                .end_key = null,
            },
        };

        fn adminSnapshot(ptr: *anyopaque) !?metadata_api.AdminSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return .{
                .status = .{
                    .metadata_group_id = 1,
                    .metrics = .{},
                },
                .tables = @constCast(tables[0..]),
                .ranges = @constCast(ranges[0..]),
                .stores = &.{},
                .placement_intents = &.{},
                .split_transitions = &.{},
                .merge_transitions = &.{},
                .merged_group_statuses = self.statuses,
            };
        }

        fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
        fn executePlainQuery(_: *anyopaque, _: std.mem.Allocator, _: table_reads.TableReadSource, _: []const u8, _: []const u8, _: ?[]const u8, _: ?u64, _: ?CancellationToken) !query_api.QueryResponse {
            return error.UnsupportedOperation;
        }
        fn executeQueryDispatch(_: *anyopaque, _: std.mem.Allocator, _: table_reads.TableReadSource, _: []const u8, _: []const u8, _: ?[]const u8, _: ?u64, _: ?CancellationToken) ![]u8 {
            return error.UnsupportedOperation;
        }
        fn buildOwnedSearchRequest(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: std.json.Value, _: ?u64, _: ?CancellationToken) !query_api.OwnedQueryRequest {
            return error.UnsupportedOperation;
        }
        fn ensureForeignRegistry(_: *anyopaque) !*const foreign_mod.Registry {
            return error.UnsupportedOperation;
        }

        fn ctx(self: *@This()) JoinContext {
            return .{
                .require_authoritative_routing = false,
                .ptr = self,
                .vtable = &.{
                    .acquire_planning = comptime planningFixture(adminSnapshot, freeAdminSnapshot),
                    .execute_plain_query = executePlainQuery,
                    .execute_query_dispatch = executeQueryDispatch,
                    .build_owned_search_request = buildOwnedSearchRequest,
                    .ensure_foreign_registry = ensureForeignRegistry,
                },
            };
        }
    };

    const FakeReads = struct {
        fn source(self: *@This()) table_reads.TableReadSource {
            return .{
                .ptr = self,
                .vtable = &.{
                    .lookup = lookup,
                    .scan = scan,
                    .query = query,
                },
            };
        }

        fn lookup(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: db_mod.types.LookupOptions, _: raft_mod.ReadConsistency) !?table_reads.LookupResponse {
            return error.UnsupportedOperation;
        }
        fn scan(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: []const u8, _: db_mod.types.ScanOptions, _: raft_mod.ReadConsistency) !?table_reads.ScanResponse {
            return error.UnsupportedOperation;
        }
        fn query(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db_mod.types.SearchRequest, _: raft_mod.ReadConsistency) !?query_api.QueryResponse {
            return error.UnsupportedOperation;
        }
    };

    const alloc = std.testing.allocator;
    var statuses = [_]metadata_reconciler.MergedGroupStatus{
        .{
            .group_id = 201,
            .doc_identity = .{
                .namespace_table_id = 42,
                .namespace_shard_id = 201,
                .namespace_range_id = 9001,
                .next_ordinal = 3,
                .allocated_ordinals = 2,
                .state_rows = 2,
                .live_ordinals = 2,
                .complete = true,
            },
        },
        .{
            .group_id = 202,
            .doc_identity = .{
                .namespace_table_id = 42,
                .namespace_shard_id = 202,
                .namespace_range_id = 9002,
                .next_ordinal = 3,
                .allocated_ordinals = 2,
                .state_rows = 2,
                .live_ordinals = 2,
                .complete = true,
            },
        },
    };
    var ctx_source = FakeCtx{ .statuses = statuses[0..] };
    var job_store = JoinJobStore.init(alloc, .{});
    defer job_store.deinit();
    var reads = FakeReads{};
    const join = SupportedJoinRequest{
        .right_table = @constCast("customers"),
        .join_type = .right,
        .left_field = @constCast("customer_id"),
        .right_field = @constCast("_id"),
    };
    const engine = StatefulDistributedShuffleEngine{
        .ctx = ctx_source.ctx(),
        .job_store = &job_store,
        .alloc = alloc,
        .source = reads.source(),
        .join = join,
        .left_hits = &.{},
        .appended_left_field = false,
        .plan = .{ .strategy = .shuffle, .shuffle_partitions = 2 },
    };

    const healthy_groups = (try engine.loadWorkerGroupIdsAlloc()) orelse return error.TestUnexpectedResult;
    defer alloc.free(healthy_groups);
    try std.testing.expectEqual(@as(usize, 2), healthy_groups.len);

    statuses[0].doc_identity.rebuild_required = true;
    try std.testing.expectError(error.DocIdentityNamespaceMismatch, engine.loadWorkerGroupIdsAlloc());
}

test "distributed join partition state restores applies worker result and builds result" {
    const alloc = std.testing.allocator;

    var state = StatefulShufflePartitionState.init(alloc);
    defer state.deinit(alloc);

    const resume_hits = try alloc.alloc(std.json.Value, 1);
    errdefer alloc.free(resume_hits);
    resume_hits[0] = try testJoinHitAlloc(alloc, "doc:resume", 1.25, "resume");

    const resume_ids = try alloc.alloc([]u8, 1);
    errdefer alloc.free(resume_ids);
    resume_ids[0] = try alloc.dupe(u8, "right:resume");

    const resume_attempts = try alloc.alloc(JoinPartitionExecutionResult.WorkerAttempt, 1);
    errdefer alloc.free(resume_attempts);
    resume_attempts[0] = .{
        .partition_index = 0,
        .worker_group_id = 11,
        .succeeded = true,
    };

    var resume_state = JoinShuffleResumeState{
        .result = .{
            .hits = resume_hits,
            .stats = .{
                .left_rows_scanned = 2,
                .right_rows_scanned = 4,
                .rows_matched = 1,
            },
            .matched_right_ids = resume_ids,
            .completed_partitions = 1,
            .worker_retries = 2,
            .worker_attempts = resume_attempts,
        },
        .next_partition_index = 1,
    };
    defer resume_state.deinit(alloc);

    try state.restoreAlloc(alloc, resume_state);
    try std.testing.expectEqual(@as(usize, 1), state.joined_hits.items.len);
    try std.testing.expectEqual(@as(usize, 1), state.groupsQueried());
    try std.testing.expectEqual(@as(usize, 1), state.next_partition_index);
    try std.testing.expectEqual(@as(usize, 2), state.worker_retries);

    const worker_hits = try alloc.alloc(std.json.Value, 1);
    errdefer alloc.free(worker_hits);
    worker_hits[0] = try testJoinHitAlloc(alloc, "doc:new", 3.5, "new");

    const worker_ids = try alloc.alloc([]u8, 1);
    errdefer alloc.free(worker_ids);
    worker_ids[0] = try alloc.dupe(u8, "right:new");

    var worker_result = JoinPartitionExecutionResult{
        .hits = worker_hits,
        .stats = .{
            .left_rows_scanned = 3,
            .right_rows_scanned = 6,
            .rows_matched = 2,
            .rows_unmatched_left = 1,
        },
        .matched_right_ids = worker_ids,
    };
    defer worker_result.deinit(alloc);

    try state.applyWorkerResultAlloc(alloc, &worker_result);
    try state.worker_attempts.append(alloc, .{
        .partition_index = 1,
        .worker_group_id = 77,
        .succeeded = true,
    });
    try state.seen_groups.put(alloc, 77, {});
    state.markPartitionCompleted(1);

    var job_store = JoinJobStore.init(alloc, .{});
    defer job_store.deinit();

    var result = try state.buildResultAlloc(alloc, &job_store, null, 3);
    defer result.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 2), result.hits.len);
    try std.testing.expectEqual(@as(i64, 5), result.stats.left_rows_scanned);
    try std.testing.expectEqual(@as(i64, 10), result.stats.right_rows_scanned);
    try std.testing.expectEqual(@as(i64, 3), result.stats.rows_matched);
    try std.testing.expectEqual(@as(i64, 1), result.stats.rows_unmatched_left);
    try std.testing.expectEqual(@as(usize, 2), result.groups_queried);
    try std.testing.expectEqual(@as(usize, 2), result.worker_retries);
    try std.testing.expectEqual(@as(usize, 2), result.completed_partitions);
    try std.testing.expectEqual(@as(usize, 2), result.worker_attempts.len);
    try std.testing.expect(testContainsString(result.matched_right_ids, "right:resume"));
    try std.testing.expect(testContainsString(result.matched_right_ids, "right:new"));
}

test "distributed join finalizer state applies attempts and metadata" {
    const alloc = std.testing.allocator;

    var finalizer = StatefulShuffleFinalizerState{
        .stable_job_id = 41,
        .durable = false,
        .durable_job_id = 41,
        .previous_owner_group_id = 7,
        .execution_mode = .durable,
    };
    defer finalizer.deinit(alloc);

    try finalizer.recordAttempt(alloc, 7, false);
    try finalizer.recordAttempt(alloc, 9, true);

    const old_attempts = try alloc.alloc(JoinPartitionExecutionResult.FinalizerAttempt, 1);
    errdefer alloc.free(old_attempts);
    old_attempts[0] = .{ .worker_group_id = 1, .succeeded = false };

    var result = JoinPartitionExecutionResult{
        .hits = &.{},
        .finalizer_retries = 1,
        .finalizer_attempts = old_attempts,
    };
    defer result.deinit(alloc);

    var job_store = JoinJobStore.init(alloc, .{});
    defer job_store.deinit();

    try finalizer.finalizeResult(alloc, &job_store, &result, 9, 2, true);

    try std.testing.expectEqual(@as(?u64, 41), result.job_id);
    try std.testing.expectEqual(@as(?u64, 9), result.finalizer_group_id);
    try std.testing.expectEqual(@as(usize, 3), result.finalizer_retries);
    try std.testing.expectEqual(JoinShuffleExecutionMode.durable, result.execution_mode);
    try std.testing.expect(result.coordinator_finalized);
    try std.testing.expectEqual(@as(usize, 2), result.finalizer_attempts.len);
    try std.testing.expectEqual(@as(u64, 7), result.finalizer_attempts[0].worker_group_id);
    try std.testing.expect(!result.finalizer_attempts[0].succeeded);
    try std.testing.expectEqual(@as(u64, 9), result.finalizer_attempts[1].worker_group_id);
    try std.testing.expect(result.finalizer_attempts[1].succeeded);
    try std.testing.expectEqual(@as(?u64, 7), finalizer.handoffOwnerGroupId(9));
    try std.testing.expectEqual(@as(?u64, null), finalizer.handoffOwnerGroupId(7));
}

fn testSupportedJoinRequestAlloc(alloc: std.mem.Allocator) !SupportedJoinRequest {
    return .{
        .right_table = try alloc.dupe(u8, "customers"),
        .join_type = .inner,
        .left_field = try alloc.dupe(u8, "customer_id"),
        .right_field = try alloc.dupe(u8, "_id"),
    };
}

test "distributed join lifecycle prepare returns fresh and records start when no durable state exists" {
    const alloc = std.testing.allocator;

    var job_store = JoinJobStore.init(alloc, .{});
    defer job_store.deinit();

    const lifecycle: StatefulShuffleJobLifecycle = .{
        .ctx = null,
        .job_store = &job_store,
        .alloc = alloc,
        .source = undefined,
        .table_name = "customers",
        .finalizer_group_id = 17,
        .job_id = 101,
    };

    var join = try testSupportedJoinRequestAlloc(alloc);
    defer join.deinit(alloc);

    var prepared = try lifecycle.prepareAlloc(join, 4, null);
    defer prepared.deinit(alloc);

    switch (prepared) {
        .fresh => {},
        else => return error.TestUnexpectedResult,
    }

    const snapshot = (try job_store.loadJoinJobStateSnapshot(alloc, 101)).?;
    defer alloc.free(snapshot);
    try std.testing.expect(std.mem.indexOf(u8, snapshot, "\"phase\":\"dispatching\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, snapshot, "\"owner_group_id\":17") != null);
}

test "distributed join lifecycle prepare reuses persisted resume state" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const alloc = std.testing.allocator;
    const store_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/lifecycle-resume-state.txt", .{tmp.sub_path});
    defer alloc.free(store_path);

    var job_store = try JoinJobStore.initWithStore(alloc, .{ .join_job_store_path = store_path });
    defer job_store.deinit();

    try job_store.recordJoinJobStart(102, 21, 3);

    const hits = try alloc.alloc(std.json.Value, 1);
    errdefer alloc.free(hits);
    hits[0] = try testJoinHitAlloc(alloc, "doc:resume", 1.0, "resume");

    var partial = JoinPartitionExecutionResult{
        .hits = hits,
        .stats = .{
            .left_rows_scanned = 2,
            .right_rows_scanned = 4,
            .rows_matched = 1,
        },
        .job_id = 102,
        .job_phase = .finalizing,
        .total_partitions = 3,
        .completed_partitions = 1,
    };
    defer partial.deinit(alloc);
    try job_store.recordJoinJobProgress(102, 2, partial);

    const lifecycle: StatefulShuffleJobLifecycle = .{
        .ctx = null,
        .job_store = &job_store,
        .alloc = alloc,
        .source = undefined,
        .table_name = "customers",
        .finalizer_group_id = 21,
        .job_id = 102,
    };

    var join = try testSupportedJoinRequestAlloc(alloc);
    defer join.deinit(alloc);

    var prepared = try lifecycle.prepareAlloc(join, 3, null);
    defer prepared.deinit(alloc);

    switch (prepared) {
        .resume_state => |resume_state| {
            try std.testing.expectEqual(@as(usize, 2), resume_state.next_partition_index);
            try std.testing.expectEqual(@as(usize, 1), resume_state.result.hits.len);
            try std.testing.expectEqualStrings("doc:resume", resume_state.result.hits[0].object.get("_id").?.string);
        },
        else => return error.TestUnexpectedResult,
    }
}

test "distributed join lifecycle prepare reuses persisted cached result" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const alloc = std.testing.allocator;
    const store_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/lifecycle-cached-result.txt", .{tmp.sub_path});
    defer alloc.free(store_path);

    var job_store = try JoinJobStore.initWithStore(alloc, .{ .join_job_store_path = store_path });
    defer job_store.deinit();

    try job_store.recordJoinJobStart(103, 31, 2);

    const hits = try alloc.alloc(std.json.Value, 1);
    errdefer alloc.free(hits);
    hits[0] = try testJoinHitAlloc(alloc, "doc:cached", 2.0, "cached");

    var completed = JoinPartitionExecutionResult{
        .hits = hits,
        .stats = .{
            .left_rows_scanned = 3,
            .right_rows_scanned = 5,
            .rows_matched = 1,
        },
        .job_id = 103,
        .job_phase = .succeeded,
        .total_partitions = 2,
        .completed_partitions = 2,
    };
    defer completed.deinit(alloc);

    const encoded = try job_store.encodeJoinPartitionResponse(alloc, completed);
    defer alloc.free(encoded);
    try job_store.recordJoinJobSucceeded(103, 31, 0, false, encoded);

    const lifecycle: StatefulShuffleJobLifecycle = .{
        .ctx = null,
        .job_store = &job_store,
        .alloc = alloc,
        .source = undefined,
        .table_name = "customers",
        .finalizer_group_id = 31,
        .job_id = 103,
    };

    var join = try testSupportedJoinRequestAlloc(alloc);
    defer join.deinit(alloc);

    var prepared = try lifecycle.prepareAlloc(join, 2, null);
    defer prepared.deinit(alloc);

    switch (prepared) {
        .cached_result => |result| {
            try std.testing.expectEqual(@as(?u64, 103), result.job_id);
            try std.testing.expectEqual(@as(?JoinShuffleJobPhase, .succeeded), result.job_phase);
            try std.testing.expectEqual(@as(usize, 1), result.hits.len);
            try std.testing.expectEqualStrings("doc:cached", result.hits[0].object.get("_id").?.string);
        },
        else => return error.TestUnexpectedResult,
    }
}

test "distributed join chooses stateful shuffle or forced broadcast from stats" {
    const left_join = SupportedJoinRequest{
        .right_table = @constCast("right"),
        .join_type = .left,
        .left_field = @constCast("left_id"),
        .right_field = @constCast("right_id"),
    };
    const right_join = SupportedJoinRequest{
        .right_table = @constCast("right"),
        .join_type = .right,
        .left_field = @constCast("left_id"),
        .right_field = @constCast("right_id"),
    };

    const left_decision = chooseStatefulJoinStrategyWithStats(
        left_join,
        false,
        50_000,
        50_000,
        .{ .row_count = 50_000, .size_bytes = join_model.join_broadcast_threshold_bytes * 2, .row_count_known = true, .size_bytes_known = true },
        .{ .row_count = 50_000, .size_bytes = join_model.join_broadcast_threshold_bytes * 2, .row_count_known = true, .size_bytes_known = true },
    );
    try std.testing.expectEqual(RightJoinQueryResult.StrategyUsed.shuffle, left_decision.strategy);
    try std.testing.expect(left_decision.shuffle_candidate);
    try std.testing.expect(!left_decision.forced_broadcast_fallback);
    try std.testing.expect(left_decision.shuffle_partitions > 0);

    const right_decision = chooseStatefulJoinStrategyWithStats(
        right_join,
        false,
        50_000,
        50_000,
        .{ .row_count = 50_000, .size_bytes = join_model.join_broadcast_threshold_bytes * 2, .row_count_known = true, .size_bytes_known = true },
        .{ .row_count = 50_000, .size_bytes = join_model.join_broadcast_threshold_bytes * 2, .row_count_known = true, .size_bytes_known = true },
    );
    try std.testing.expectEqual(RightJoinQueryResult.StrategyUsed.broadcast, right_decision.strategy);
    try std.testing.expect(right_decision.shuffle_candidate);
    try std.testing.expect(right_decision.forced_broadcast_fallback);
    try std.testing.expectEqual(@as(usize, 0), right_decision.shuffle_partitions);

    const lookup_decision = chooseStatefulJoinStrategyWithStats(
        left_join,
        true,
        50_000,
        100,
        .{ .row_count = 50_000, .size_bytes = join_model.join_broadcast_threshold_bytes * 2, .row_count_known = true, .size_bytes_known = true },
        .{ .row_count = 100_000, .size_bytes = join_model.join_broadcast_threshold_bytes * 2, .row_count_known = true, .size_bytes_known = true },
    );
    try std.testing.expectEqual(RightJoinQueryResult.StrategyUsed.index_lookup, lookup_decision.strategy);
    try std.testing.expect(!lookup_decision.shuffle_candidate);
    try std.testing.expect(!lookup_decision.forced_broadcast_fallback);
}

test "distributed join uses row estimates when byte statistics are unavailable" {
    const join = SupportedJoinRequest{
        .right_table = @constCast("right"),
        .join_type = .inner,
        .left_field = @constCast("left_id"),
        .right_field = @constCast("_id"),
    };
    const row_only = JoinTableStats{
        .row_count = 3,
        .row_count_known = true,
    };
    try std.testing.expectEqual(@as(u64, 3 * join_model.join_estimated_row_bytes), row_only.estimatedSizeBytes());
    const decision = chooseStatefulJoinStrategyWithStats(
        join,
        true,
        2,
        2,
        .{},
        row_only,
    );
    try std.testing.expectEqual(RightJoinQueryResult.StrategyUsed.broadcast, decision.strategy);

    const overflowing = JoinTableStats{
        .row_count = std.math.maxInt(u64),
        .row_count_known = true,
    };
    try std.testing.expectEqual(std.math.maxInt(u64), overflowing.estimatedSizeBytes());
}

test "distributed join preserves no-stat strategy when one side is unknown" {
    const join = SupportedJoinRequest{
        .right_table = @constCast("right"),
        .join_type = .inner,
        .left_field = @constCast("left_id"),
        .right_field = @constCast("_id"),
    };
    const large = JoinTableStats{
        .row_count = 100_000,
        .size_bytes = join_model.join_broadcast_threshold_bytes * 2,
        .row_count_known = true,
        .size_bytes_known = true,
    };

    const unknown_left = chooseStatefulJoinStrategyWithStats(
        join,
        true,
        50_000,
        100,
        .{},
        large,
    );
    try std.testing.expectEqual(RightJoinQueryResult.StrategyUsed.index_lookup, unknown_left.strategy);

    const unknown_right = chooseStatefulJoinStrategyWithStats(
        join,
        true,
        50_000,
        100,
        large,
        .{},
    );
    try std.testing.expectEqual(RightJoinQueryResult.StrategyUsed.index_lookup, unknown_right.strategy);

    const size_only_right = chooseStatefulJoinStrategyWithStats(
        join,
        true,
        50_000,
        100,
        large,
        .{
            .size_bytes = join_model.join_broadcast_threshold_bytes * 2,
            .size_bytes_known = true,
        },
    );
    try std.testing.expectEqual(RightJoinQueryResult.StrategyUsed.index_lookup, size_only_right.strategy);

    const unsupported_lookup = chooseStatefulJoinStrategyWithStats(
        join,
        false,
        50_000,
        100,
        large,
        .{},
    );
    try std.testing.expectEqual(RightJoinQueryResult.StrategyUsed.broadcast, unsupported_lookup.strategy);
}

test "distributed join stable job id is deterministic and changes with inputs" {
    const alloc = std.testing.allocator;

    var job_store = JoinJobStore.init(alloc, .{});
    defer job_store.deinit();

    const hits_a = try alloc.alloc(std.json.Value, 2);
    defer {
        for (hits_a) |*hit| json_helpers.deinitJsonValue(alloc, hit);
        alloc.free(hits_a);
    }
    hits_a[0] = try testJoinHitAlloc(alloc, "doc:1", 1.0, "1");
    hits_a[1] = try testJoinHitAlloc(alloc, "doc:2", 2.0, "2");

    const hits_b = try alloc.alloc(std.json.Value, 2);
    defer {
        for (hits_b) |*hit| json_helpers.deinitJsonValue(alloc, hit);
        alloc.free(hits_b);
    }
    hits_b[0] = try testJoinHitAlloc(alloc, "doc:1", 9.0, "1");
    hits_b[1] = try testJoinHitAlloc(alloc, "doc:2", 8.0, "2");

    const join = SupportedJoinRequest{
        .right_table = @constCast("right_table"),
        .join_type = .left,
        .left_field = @constCast("left_id"),
        .right_field = @constCast("_id"),
    };

    const first = try job_store.stableDistributedJoinJobId(alloc, join, hits_a, false, 8);
    const second = try job_store.stableDistributedJoinJobId(alloc, join, hits_b, false, 8);
    const appended_variant = try job_store.stableDistributedJoinJobId(alloc, join, hits_a, true, 8);
    const partition_variant = try job_store.stableDistributedJoinJobId(alloc, join, hits_a, false, 16);

    try std.testing.expect(first != 0);
    try std.testing.expectEqual(first, second);
    try std.testing.expect(first != appended_variant);
    try std.testing.expect(first != partition_variant);
}

test "distributed join job expiry uses lease ttl for active phases and retention for terminal phases" {
    const alloc = std.testing.allocator;

    var job_store = JoinJobStore.init(alloc, .{
        .join_job_lease_ttl_ms = 1_000,
        .join_job_retention_ms = 9_000,
    });
    defer job_store.deinit();

    try std.testing.expectEqual(@as(u64, 6_000), job_store.joinJobExpiryForPhase(.preparing, 5_000));
    try std.testing.expectEqual(@as(u64, 6_000), job_store.joinJobExpiryForPhase(.dispatching, 5_000));
    try std.testing.expectEqual(@as(u64, 6_000), job_store.joinJobExpiryForPhase(.finalizing, 5_000));
    try std.testing.expectEqual(@as(u64, 14_000), job_store.joinJobExpiryForPhase(.succeeded, 5_000));
    try std.testing.expectEqual(@as(u64, 14_000), job_store.joinJobExpiryForPhase(.failed, 5_000));
}

test "distributed join shared finalizer start index prefers live lease owner and falls back deterministically" {
    const FakeLeaseSource = struct {
        lease: ?metadata_table_manager.ShuffleJoinLeaseRecord = null,
        last_upsert: ?metadata_table_manager.ShuffleJoinLeaseRecord = null,

        fn adminSnapshot(_: *anyopaque) !?metadata_api.AdminSnapshot {
            return null;
        }

        fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}

        fn getJoinShuffleLease(ptr: *anyopaque, job_id: u64) !?metadata_table_manager.ShuffleJoinLeaseRecord {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const lease = self.lease orelse return null;
            if (lease.job_id != job_id) return null;
            return lease;
        }

        fn upsertJoinShuffleLease(ptr: *anyopaque, record: metadata_table_manager.ShuffleJoinLeaseRecord) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.last_upsert = record;
            self.lease = record;
        }

        fn removeJoinShuffleLease(_: *anyopaque, _: u64) !void {}
        fn executePlainQuery(_: *anyopaque, _: std.mem.Allocator, _: table_reads.TableReadSource, _: []const u8, _: []const u8, _: ?[]const u8, _: ?u64, _: ?CancellationToken) !query_api.QueryResponse {
            return error.UnsupportedOperation;
        }
        fn executeQueryDispatch(_: *anyopaque, _: std.mem.Allocator, _: table_reads.TableReadSource, _: []const u8, _: []const u8, _: ?[]const u8, _: ?u64, _: ?CancellationToken) ![]u8 {
            return error.UnsupportedOperation;
        }
        fn buildOwnedSearchRequest(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: std.json.Value, _: ?u64, _: ?CancellationToken) !query_api.OwnedQueryRequest {
            return error.UnsupportedOperation;
        }
        fn ensureForeignRegistry(_: *anyopaque) !*const foreign_mod.Registry {
            return error.UnsupportedOperation;
        }

        fn ctx(self: *@This()) JoinContext {
            return .{
                .require_authoritative_routing = false,
                .ptr = self,
                .vtable = &.{
                    .acquire_planning = comptime planningFixture(adminSnapshot, freeAdminSnapshot),
                    .get_join_shuffle_lease = getJoinShuffleLease,
                    .upsert_join_shuffle_lease = upsertJoinShuffleLease,
                    .remove_join_shuffle_lease = removeJoinShuffleLease,
                    .execute_plain_query = executePlainQuery,
                    .execute_query_dispatch = executeQueryDispatch,
                    .build_owned_search_request = buildOwnedSearchRequest,
                    .ensure_foreign_registry = ensureForeignRegistry,
                },
            };
        }
    };

    const alloc = std.testing.allocator;
    var job_store = JoinJobStore.init(alloc, .{});
    defer job_store.deinit();

    var source = FakeLeaseSource{
        .lease = .{
            .job_id = 41,
            .owner_group_id = 13,
            .expires_at_ms = std.math.maxInt(u64),
        },
    };
    job_store.setContext(source.ctx());

    const worker_group_ids = [_]u64{ 11, 13, 17 };
    const preferred = job_store.sharedJoinShuffleFinalizerStartIndex(41, &worker_group_ids);
    try std.testing.expectEqual(@as(usize, 1), preferred);
    try std.testing.expectEqual(@as(?u64, 13), source.last_upsert.?.owner_group_id);

    source.lease = .{
        .job_id = 41,
        .owner_group_id = 13,
        .expires_at_ms = 1,
    };
    source.last_upsert = null;
    const fallback = job_store.sharedJoinShuffleFinalizerStartIndex(41, &worker_group_ids);
    const deterministic = preferredFinalizerStartIndex(41, &worker_group_ids);
    try std.testing.expectEqual(deterministic, fallback);
    try std.testing.expectEqual(worker_group_ids[deterministic], source.last_upsert.?.owner_group_id);
}

test "distributed join durable finalizer state init reuses prior owner lease" {
    const FakeLeaseSource = struct {
        lease: ?metadata_table_manager.ShuffleJoinLeaseRecord = null,

        fn adminSnapshot(_: *anyopaque) !?metadata_api.AdminSnapshot {
            return null;
        }

        fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}

        fn getJoinShuffleLease(ptr: *anyopaque, job_id: u64) !?metadata_table_manager.ShuffleJoinLeaseRecord {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const lease = self.lease orelse return null;
            if (lease.job_id != job_id) return null;
            return lease;
        }

        fn upsertJoinShuffleLease(_: *anyopaque, _: metadata_table_manager.ShuffleJoinLeaseRecord) !void {}
        fn removeJoinShuffleLease(_: *anyopaque, _: u64) !void {}
        fn executePlainQuery(_: *anyopaque, _: std.mem.Allocator, _: table_reads.TableReadSource, _: []const u8, _: []const u8, _: ?[]const u8, _: ?u64, _: ?CancellationToken) !query_api.QueryResponse {
            return error.UnsupportedOperation;
        }
        fn executeQueryDispatch(_: *anyopaque, _: std.mem.Allocator, _: table_reads.TableReadSource, _: []const u8, _: []const u8, _: ?[]const u8, _: ?u64, _: ?CancellationToken) ![]u8 {
            return error.UnsupportedOperation;
        }
        fn buildOwnedSearchRequest(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: std.json.Value, _: ?u64, _: ?CancellationToken) !query_api.OwnedQueryRequest {
            return error.UnsupportedOperation;
        }
        fn ensureForeignRegistry(_: *anyopaque) !*const foreign_mod.Registry {
            return error.UnsupportedOperation;
        }

        fn ctx(self: *@This()) JoinContext {
            return .{
                .require_authoritative_routing = false,
                .ptr = self,
                .vtable = &.{
                    .acquire_planning = comptime planningFixture(adminSnapshot, freeAdminSnapshot),
                    .get_join_shuffle_lease = getJoinShuffleLease,
                    .upsert_join_shuffle_lease = upsertJoinShuffleLease,
                    .remove_join_shuffle_lease = removeJoinShuffleLease,
                    .execute_plain_query = executePlainQuery,
                    .execute_query_dispatch = executeQueryDispatch,
                    .build_owned_search_request = buildOwnedSearchRequest,
                    .ensure_foreign_registry = ensureForeignRegistry,
                },
            };
        }
    };

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const alloc = std.testing.allocator;
    const store_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/durable-join-store.txt", .{tmp.sub_path});
    defer alloc.free(store_path);

    var job_store = try JoinJobStore.initWithStore(alloc, .{ .join_job_store_path = store_path });
    defer job_store.deinit();

    var source = FakeLeaseSource{
        .lease = .{
            .job_id = 77,
            .owner_group_id = 19,
            .expires_at_ms = std.math.maxInt(u64),
        },
    };
    job_store.setContext(source.ctx());

    const state = StatefulShuffleFinalizerState.init(
        source.ctx(),
        &job_store,
        77,
        .{
            .strategy = .shuffle,
            .shuffle_partitions = 8,
        },
        128,
        3,
    );

    try std.testing.expect(state.durable);
    try std.testing.expectEqual(JoinShuffleExecutionMode.durable, state.execution_mode);
    try std.testing.expectEqual(@as(?u64, 77), state.durable_job_id);
    try std.testing.expectEqual(@as(?u64, 19), state.previous_owner_group_id);
}

test "distributed join durable threshold checks require shuffle shared leases and size threshold" {
    const FakeLeaseSource = struct {
        fn adminSnapshot(_: *anyopaque) !?metadata_api.AdminSnapshot {
            return null;
        }

        fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
        fn getJoinShuffleLease(_: *anyopaque, _: u64) !?metadata_table_manager.ShuffleJoinLeaseRecord {
            return null;
        }
        fn upsertJoinShuffleLease(_: *anyopaque, _: metadata_table_manager.ShuffleJoinLeaseRecord) !void {}
        fn removeJoinShuffleLease(_: *anyopaque, _: u64) !void {}
        fn executePlainQuery(_: *anyopaque, _: std.mem.Allocator, _: table_reads.TableReadSource, _: []const u8, _: []const u8, _: ?[]const u8, _: ?u64, _: ?CancellationToken) !query_api.QueryResponse {
            return error.UnsupportedOperation;
        }
        fn executeQueryDispatch(_: *anyopaque, _: std.mem.Allocator, _: table_reads.TableReadSource, _: []const u8, _: []const u8, _: ?[]const u8, _: ?u64, _: ?CancellationToken) ![]u8 {
            return error.UnsupportedOperation;
        }
        fn buildOwnedSearchRequest(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: std.json.Value, _: ?u64, _: ?CancellationToken) !query_api.OwnedQueryRequest {
            return error.UnsupportedOperation;
        }
        fn ensureForeignRegistry(_: *anyopaque) !*const foreign_mod.Registry {
            return error.UnsupportedOperation;
        }

        fn ctx(self: *@This()) JoinContext {
            return .{
                .require_authoritative_routing = false,
                .ptr = self,
                .vtable = &.{
                    .acquire_planning = comptime planningFixture(adminSnapshot, freeAdminSnapshot),
                    .get_join_shuffle_lease = getJoinShuffleLease,
                    .upsert_join_shuffle_lease = upsertJoinShuffleLease,
                    .remove_join_shuffle_lease = removeJoinShuffleLease,
                    .execute_plain_query = executePlainQuery,
                    .execute_query_dispatch = executeQueryDispatch,
                    .build_owned_search_request = buildOwnedSearchRequest,
                    .ensure_foreign_registry = ensureForeignRegistry,
                },
            };
        }
    };

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const alloc = std.testing.allocator;
    const store_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/durable-threshold-store.txt", .{tmp.sub_path});
    defer alloc.free(store_path);

    var no_store = JoinJobStore.init(alloc, .{});
    defer no_store.deinit();
    var ctx_source = FakeLeaseSource{};
    no_store.setContext(ctx_source.ctx());

    try std.testing.expect(!no_store.shouldUseDurableDistributedJoin(.{ .strategy = .broadcast }, 128, 3));
    try std.testing.expect(!no_store.shouldUseDurableDistributedJoin(.{ .strategy = .shuffle, .shuffle_partitions = 8 }, 128, 1));
    try std.testing.expect(!no_store.shouldUseDurableDistributedJoin(.{ .strategy = .shuffle, .shuffle_partitions = 8 }, 128, 3));

    var with_store = try JoinJobStore.initWithStore(alloc, .{ .join_job_store_path = store_path });
    defer with_store.deinit();
    with_store.setContext(ctx_source.ctx());

    try std.testing.expect(!with_store.shouldUseDurableDistributedJoin(.{ .strategy = .shuffle, .shuffle_partitions = 2 }, 32, 3));
    try std.testing.expect(with_store.shouldUseDurableDistributedJoin(.{ .strategy = .shuffle, .shuffle_partitions = 2 }, 64, 3));
    try std.testing.expect(with_store.shouldUseDurableDistributedJoin(.{ .strategy = .shuffle, .shuffle_partitions = 3 }, 8, 3));
}

test "distributed join finalizer start index falls back without usable shared lease" {
    const FakeLeaseSource = struct {
        lease: ?metadata_table_manager.ShuffleJoinLeaseRecord = null,
        fail_lookup: bool = false,
        last_upsert: ?metadata_table_manager.ShuffleJoinLeaseRecord = null,

        fn adminSnapshot(_: *anyopaque) !?metadata_api.AdminSnapshot {
            return null;
        }

        fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}

        fn getJoinShuffleLease(ptr: *anyopaque, job_id: u64) !?metadata_table_manager.ShuffleJoinLeaseRecord {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.fail_lookup) return error.Unexpected;
            const lease = self.lease orelse return null;
            if (lease.job_id != job_id) return null;
            return lease;
        }

        fn upsertJoinShuffleLease(ptr: *anyopaque, record: metadata_table_manager.ShuffleJoinLeaseRecord) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.last_upsert = record;
        }

        fn removeJoinShuffleLease(_: *anyopaque, _: u64) !void {}
        fn executePlainQuery(_: *anyopaque, _: std.mem.Allocator, _: table_reads.TableReadSource, _: []const u8, _: []const u8, _: ?[]const u8, _: ?u64, _: ?CancellationToken) !query_api.QueryResponse {
            return error.UnsupportedOperation;
        }
        fn executeQueryDispatch(_: *anyopaque, _: std.mem.Allocator, _: table_reads.TableReadSource, _: []const u8, _: []const u8, _: ?[]const u8, _: ?u64, _: ?CancellationToken) ![]u8 {
            return error.UnsupportedOperation;
        }
        fn buildOwnedSearchRequest(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: std.json.Value, _: ?u64, _: ?CancellationToken) !query_api.OwnedQueryRequest {
            return error.UnsupportedOperation;
        }
        fn ensureForeignRegistry(_: *anyopaque) !*const foreign_mod.Registry {
            return error.UnsupportedOperation;
        }

        fn ctx(self: *@This()) JoinContext {
            return .{
                .require_authoritative_routing = false,
                .ptr = self,
                .vtable = &.{
                    .acquire_planning = comptime planningFixture(adminSnapshot, freeAdminSnapshot),
                    .get_join_shuffle_lease = getJoinShuffleLease,
                    .upsert_join_shuffle_lease = upsertJoinShuffleLease,
                    .remove_join_shuffle_lease = removeJoinShuffleLease,
                    .execute_plain_query = executePlainQuery,
                    .execute_query_dispatch = executeQueryDispatch,
                    .build_owned_search_request = buildOwnedSearchRequest,
                    .ensure_foreign_registry = ensureForeignRegistry,
                },
            };
        }
    };

    const alloc = std.testing.allocator;
    const worker_group_ids = [_]u64{ 11, 13, 17 };
    const deterministic = preferredFinalizerStartIndex(41, &worker_group_ids);

    var no_ctx_store = JoinJobStore.init(alloc, .{});
    defer no_ctx_store.deinit();
    try std.testing.expectEqual(deterministic, no_ctx_store.sharedJoinShuffleFinalizerStartIndex(41, &worker_group_ids));

    var missing_owner_source = FakeLeaseSource{
        .lease = .{
            .job_id = 41,
            .owner_group_id = 99,
            .expires_at_ms = std.math.maxInt(u64),
        },
    };
    var missing_owner_store = JoinJobStore.init(alloc, .{});
    defer missing_owner_store.deinit();
    missing_owner_store.setContext(missing_owner_source.ctx());
    try std.testing.expectEqual(deterministic, missing_owner_store.sharedJoinShuffleFinalizerStartIndex(41, &worker_group_ids));
    try std.testing.expectEqual(worker_group_ids[deterministic], missing_owner_source.last_upsert.?.owner_group_id);

    var error_source = FakeLeaseSource{ .fail_lookup = true };
    var error_store = JoinJobStore.init(alloc, .{});
    defer error_store.deinit();
    error_store.setContext(error_source.ctx());
    try std.testing.expectEqual(deterministic, error_store.sharedJoinShuffleFinalizerStartIndex(41, &worker_group_ids));
    try std.testing.expectEqual(worker_group_ids[deterministic], error_source.last_upsert.?.owner_group_id);
}

test "distributed join persisted cached result reloads after restart" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const alloc = std.testing.allocator;
    const store_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/persisted-cached-result.txt", .{tmp.sub_path});
    defer alloc.free(store_path);

    {
        var store = try JoinJobStore.initWithStore(alloc, .{ .join_job_store_path = store_path });
        defer store.deinit();

        try store.recordJoinJobStart(55, 7, 4);

        const hits = try alloc.alloc(std.json.Value, 1);
        errdefer alloc.free(hits);
        hits[0] = try testJoinHitAlloc(alloc, "doc:cached", 2.5, "cached");

        var result = JoinPartitionExecutionResult{
            .hits = hits,
            .stats = .{
                .left_rows_scanned = 3,
                .right_rows_scanned = 5,
                .rows_matched = 1,
            },
            .finalizer_retries = 1,
        };
        defer result.deinit(alloc);

        const encoded = try store.encodeJoinPartitionResponse(alloc, result);
        defer alloc.free(encoded);
        try store.recordJoinJobSucceeded(55, 9, 2, true, encoded);
    }

    {
        var store = try JoinJobStore.initWithStore(alloc, .{ .join_job_store_path = store_path });
        defer store.deinit();

        var loaded = (try store.loadJoinJobCachedResult(alloc, 55)).?;
        defer loaded.deinit(alloc);

        try std.testing.expectEqual(@as(?u64, 55), loaded.job_id);
        try std.testing.expectEqual(@as(?JoinShuffleJobPhase, .succeeded), loaded.job_phase);
        try std.testing.expectEqual(@as(usize, 4), loaded.total_partitions);
        try std.testing.expectEqual(@as(usize, 4), loaded.completed_partitions);
        try std.testing.expectEqual(@as(usize, 2), loaded.finalizer_retries);
        try std.testing.expectEqual(@as(usize, 1), loaded.hits.len);
        try std.testing.expectEqualStrings("doc:cached", loaded.hits[0].object.get("_id").?.string);
    }
}

test "distributed join persisted resume state reloads after restart" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const alloc = std.testing.allocator;
    const store_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/persisted-resume-state.txt", .{tmp.sub_path});
    defer alloc.free(store_path);

    {
        var store = try JoinJobStore.initWithStore(alloc, .{ .join_job_store_path = store_path });
        defer store.deinit();

        try store.recordJoinJobStart(71, 11, 6);

        const hits = try alloc.alloc(std.json.Value, 1);
        errdefer alloc.free(hits);
        hits[0] = try testJoinHitAlloc(alloc, "doc:partial", 1.0, "partial");

        const matched_ids = try alloc.alloc([]u8, 1);
        errdefer alloc.free(matched_ids);
        matched_ids[0] = try alloc.dupe(u8, "right:partial");

        const worker_attempts = try alloc.alloc(JoinPartitionExecutionResult.WorkerAttempt, 1);
        errdefer alloc.free(worker_attempts);
        worker_attempts[0] = .{
            .partition_index = 0,
            .worker_group_id = 11,
            .succeeded = true,
        };

        var partial = JoinPartitionExecutionResult{
            .hits = hits,
            .stats = .{
                .left_rows_scanned = 4,
                .right_rows_scanned = 8,
                .rows_matched = 2,
            },
            .matched_right_ids = matched_ids,
            .job_id = 71,
            .job_phase = .finalizing,
            .total_partitions = 6,
            .completed_partitions = 2,
            .worker_retries = 3,
            .worker_attempts = worker_attempts,
        };
        defer partial.deinit(alloc);

        try store.recordJoinJobProgress(71, 3, partial);
    }

    {
        var store = try JoinJobStore.initWithStore(alloc, .{ .join_job_store_path = store_path });
        defer store.deinit();

        var loaded_resume = (try store.loadJoinJobResumeState(alloc, 71)).?;
        defer loaded_resume.deinit(alloc);

        try std.testing.expectEqual(@as(usize, 3), loaded_resume.next_partition_index);
        try std.testing.expectEqual(@as(usize, 1), loaded_resume.result.hits.len);
        try std.testing.expectEqualStrings("doc:partial", loaded_resume.result.hits[0].object.get("_id").?.string);
        try std.testing.expectEqual(@as(i64, 4), loaded_resume.result.stats.left_rows_scanned);
        try std.testing.expectEqual(@as(i64, 8), loaded_resume.result.stats.right_rows_scanned);
        try std.testing.expectEqual(@as(i64, 2), loaded_resume.result.stats.rows_matched);
        try std.testing.expectEqual(@as(usize, 2), loaded_resume.result.completed_partitions);
        try std.testing.expectEqual(@as(usize, 3), loaded_resume.result.worker_retries);
        try std.testing.expectEqual(@as(usize, 1), loaded_resume.result.worker_attempts.len);
        try std.testing.expectEqualStrings("right:partial", loaded_resume.result.matched_right_ids[0]);
    }
}

test "distributed join imports remote job state snapshot into local store" {
    const FakeReads = struct {
        snapshot_json: []const u8,
        requested_group_id: ?u64 = null,
        request_count: usize = 0,

        fn source(self: *@This()) table_reads.TableReadSource {
            return .{
                .ptr = self,
                .vtable = &.{
                    .lookup = lookup,
                    .scan = scan,
                    .query = query,
                    .join_job_state_group_local = joinJobStateGroupLocal,
                },
            };
        }

        fn lookup(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: db_mod.types.LookupOptions, _: raft_mod.ReadConsistency) !?table_reads.LookupResponse {
            return error.UnsupportedOperation;
        }

        fn scan(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: []const u8, _: db_mod.types.ScanOptions, _: raft_mod.ReadConsistency) !?table_reads.ScanResponse {
            return error.UnsupportedOperation;
        }

        fn query(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db_mod.types.SearchRequest, _: raft_mod.ReadConsistency) !?query_api.QueryResponse {
            return error.UnsupportedOperation;
        }

        fn joinJobStateGroupLocal(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, _: []const u8, _: []const u8) !?query_api.QueryResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.request_count += 1;
            self.requested_group_id = group_id;
            return .{
                .json = try alloc.dupe(u8, self.snapshot_json),
            };
        }
    };

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const alloc = std.testing.allocator;
    const remote_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/remote-join-store.txt", .{tmp.sub_path});
    defer alloc.free(remote_path);
    const local_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/local-join-store.txt", .{tmp.sub_path});
    defer alloc.free(local_path);

    var snapshot_json: []u8 = undefined;
    defer alloc.free(snapshot_json);
    {
        var remote_store = try JoinJobStore.initWithStore(alloc, .{ .join_job_store_path = remote_path });
        defer remote_store.deinit();

        try remote_store.recordJoinJobStart(88, 21, 5);

        const hits = try alloc.alloc(std.json.Value, 1);
        errdefer alloc.free(hits);
        hits[0] = try testJoinHitAlloc(alloc, "doc:remote", 2.0, "remote");

        var completed = JoinPartitionExecutionResult{
            .hits = hits,
            .stats = .{
                .left_rows_scanned = 7,
                .right_rows_scanned = 9,
                .rows_matched = 1,
            },
            .job_id = 88,
            .job_phase = .succeeded,
            .total_partitions = 5,
            .completed_partitions = 5,
        };
        defer completed.deinit(alloc);

        const encoded = try remote_store.encodeJoinPartitionResponse(alloc, completed);
        defer alloc.free(encoded);
        try remote_store.recordJoinJobSucceeded(88, 21, 1, false, encoded);

        snapshot_json = (try remote_store.loadJoinJobStateSnapshot(alloc, 88)).?;
    }

    var local_store = try JoinJobStore.initWithStore(alloc, .{ .join_job_store_path = local_path });
    defer local_store.deinit();

    var reads = FakeReads{ .snapshot_json = snapshot_json };
    try std.testing.expect(try tryImportRemoteJoinJobState(null, &local_store, alloc, reads.source(), 21, "customers", 88));
    try std.testing.expectEqual(@as(usize, 1), reads.request_count);
    try std.testing.expectEqual(@as(?u64, 21), reads.requested_group_id);

    var loaded = (try local_store.loadJoinJobCachedResult(alloc, 88)).?;
    defer loaded.deinit(alloc);
    try std.testing.expectEqual(@as(?u64, 88), loaded.job_id);
    try std.testing.expectEqual(@as(?JoinShuffleJobPhase, .succeeded), loaded.job_phase);
    try std.testing.expectEqual(@as(usize, 5), loaded.total_partitions);
    try std.testing.expectEqual(@as(usize, 5), loaded.completed_partitions);
    try std.testing.expectEqualStrings("doc:remote", loaded.hits[0].object.get("_id").?.string);
}

test "distributed join finalizer imports cached result from prior owner" {
    const FakeReads = struct {
        snapshot_json: []const u8,
        request_count: usize = 0,
        cancel_on_reply: ?*std.atomic.Value(bool) = null,

        fn source(self: *@This()) table_reads.TableReadSource {
            return .{
                .ptr = self,
                .vtable = &.{
                    .lookup = lookup,
                    .scan = scan,
                    .query = query,
                    .join_job_state_group_local = joinJobStateGroupLocal,
                },
            };
        }

        fn lookup(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: db_mod.types.LookupOptions, _: raft_mod.ReadConsistency) !?table_reads.LookupResponse {
            return error.UnsupportedOperation;
        }

        fn scan(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: []const u8, _: db_mod.types.ScanOptions, _: raft_mod.ReadConsistency) !?table_reads.ScanResponse {
            return error.UnsupportedOperation;
        }

        fn query(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db_mod.types.SearchRequest, _: raft_mod.ReadConsistency) !?query_api.QueryResponse {
            return error.UnsupportedOperation;
        }

        fn joinJobStateGroupLocal(ptr: *anyopaque, alloc: std.mem.Allocator, _: u64, _: []const u8, _: []const u8) !?query_api.QueryResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.request_count += 1;
            if (self.cancel_on_reply) |flag| flag.store(true, .release);
            return .{
                .json = try alloc.dupe(u8, self.snapshot_json),
            };
        }
    };

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const alloc = std.testing.allocator;
    const remote_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/remote-finalizer-store.txt", .{tmp.sub_path});
    defer alloc.free(remote_path);
    const local_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/local-finalizer-store.txt", .{tmp.sub_path});
    defer alloc.free(local_path);

    var snapshot_json: []u8 = undefined;
    defer alloc.free(snapshot_json);
    {
        var remote_store = try JoinJobStore.initWithStore(alloc, .{ .join_job_store_path = remote_path });
        defer remote_store.deinit();

        try remote_store.recordJoinJobStart(99, 201, 2);

        const hits = try alloc.alloc(std.json.Value, 1);
        errdefer alloc.free(hits);
        hits[0] = try testJoinHitAlloc(alloc, "doc:imported", 4.0, "imported");

        var completed = JoinPartitionExecutionResult{
            .hits = hits,
            .stats = .{
                .left_rows_scanned = 1,
                .right_rows_scanned = 1,
                .rows_matched = 1,
            },
            .job_id = 99,
            .job_phase = .succeeded,
            .total_partitions = 2,
            .completed_partitions = 2,
        };
        defer completed.deinit(alloc);

        const encoded = try remote_store.encodeJoinPartitionResponse(alloc, completed);
        defer alloc.free(encoded);
        try remote_store.recordJoinJobSucceeded(99, 201, 0, false, encoded);

        snapshot_json = (try remote_store.loadJoinJobStateSnapshot(alloc, 99)).?;
    }

    var local_store = try JoinJobStore.initWithStore(alloc, .{ .join_job_store_path = local_path });
    defer local_store.deinit();

    var reads = FakeReads{ .snapshot_json = snapshot_json };
    var finalizer = StatefulShuffleFinalizerState{
        .stable_job_id = 99,
        .durable = true,
        .durable_job_id = 99,
        .previous_owner_group_id = 201,
        .execution_mode = .durable,
    };
    defer finalizer.deinit(alloc);

    var canceled = std.atomic.Value(bool).init(false);
    const ctx: JoinContext = .{ .ptr = &reads, .vtable = undefined, .cancellation = CancellationToken.fromAtomic(&canceled) };
    reads.cancel_on_reply = &canceled;
    try std.testing.expectError(error.Cancelled, finalizer.maybeLoadImportedCachedResult(ctx, &local_store, alloc, reads.source(), "customers"));
    try std.testing.expect((try local_store.loadJoinJobCachedResult(alloc, 99)) == null);
    reads.cancel_on_reply = null;
    canceled.store(false, .release);
    var imported = (try finalizer.maybeLoadImportedCachedResult(ctx, &local_store, alloc, reads.source(), "customers")).?;
    defer imported.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 2), reads.request_count);
    try std.testing.expectEqual(@as(?u64, 201), imported.imported_owner_group_id);
    try std.testing.expect(imported.imported_cached_result);
    try std.testing.expectEqualStrings("doc:imported", imported.hits[0].object.get("_id").?.string);
}

fn testContainsString(values: []const []u8, needle: []const u8) bool {
    for (values) |value| {
        if (std.mem.eql(u8, value, needle)) return true;
    }
    return false;
}

fn testJoinHitAlloc(
    alloc: std.mem.Allocator,
    id: []const u8,
    score: f64,
    source_id: []const u8,
) !std.json.Value {
    var source = std.json.Value{ .object = std.json.ObjectMap.empty };
    errdefer deinitJsonValue(alloc, &source);
    try source.object.put(alloc, try alloc.dupe(u8, "id"), .{ .string = try alloc.dupe(u8, source_id) });

    var hit = std.json.Value{ .object = std.json.ObjectMap.empty };
    errdefer deinitJsonValue(alloc, &hit);
    try hit.object.put(alloc, try alloc.dupe(u8, "_id"), .{ .string = try alloc.dupe(u8, id) });
    try hit.object.put(alloc, try alloc.dupe(u8, "_score"), .{ .float = score });
    try hit.object.put(alloc, try alloc.dupe(u8, "_source"), source);
    source = undefined;
    return hit;
}

// Adapt existing in-memory test observations at the fixture boundary. The
// production JoinContext exposes only the budgeted planning capability.
fn planningFixture(comptime capture: anytype, comptime free: anytype) *const fn (*anyopaque, std.mem.Allocator, RouteBudget) anyerror!?*join_planning.Generation {
    return struct {
        fn call(ptr: *anyopaque, alloc: std.mem.Allocator, budget: RouteBudget) anyerror!?*join_planning.Generation {
            try budget.check();
            var snapshot = (try capture(ptr)) orelse return null;
            defer free(ptr, &snapshot);
            return try join_planning.Generation.create(alloc, snapshot, budget);
        }
    }.call;
}

test "join planning scope pins one generation and checks cancellation before reuse" {
    const Fixture = struct {
        calls: usize = 0,
        fn acquire(ptr: *anyopaque, alloc: std.mem.Allocator, budget: RouteBudget) !?*join_planning.Generation {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            return join_planning.Generation.create(alloc, .{
                .tables = @as([]const metadata_table_manager.TableRecord, &.{.{ .table_id = 1, .name = "docs" }}),
                .ranges = @as([]const metadata_table_manager.RangeRecord, &.{}),
                .merged_group_statuses = @as([]const metadata_reconciler.MergedGroupStatus, &.{}),
            }, budget);
        }
    };
    var fixture: Fixture = .{};
    var scope: JoinContext.PlanningScope = .{};
    defer scope.deinit();
    var cancelled = std.atomic.Value(bool).init(false);
    const ctx: JoinContext = .{
        .ptr = &fixture,
        .planning_scope = &scope,
        .cancellation = .fromAtomic(&cancelled),
        .vtable = &.{ .acquire_planning = Fixture.acquire, .execute_plain_query = undefined, .execute_query_dispatch = undefined, .build_owned_search_request = undefined, .ensure_foreign_registry = undefined },
    };
    const first = (try ctx.acquirePlanning(std.testing.allocator)).?;
    defer first.release();
    const second = (try ctx.acquirePlanning(std.testing.allocator)).?;
    second.release();
    try std.testing.expect(first == second);
    try std.testing.expectEqual(@as(usize, 1), fixture.calls);
    cancelled.store(true, .release);
    try std.testing.expectError(error.Cancelled, ctx.acquirePlanning(std.testing.allocator));
    try std.testing.expectEqual(@as(usize, 1), fixture.calls);
}

test "distributed join authoritative topology includes a split hidden by cached planning" {
    const a = std.testing.allocator;
    const tables = [_]metadata_table_manager.TableRecord{.{ .table_id = 1, .name = "customers" }};
    const before = [_]metadata_table_manager.RangeRecord{.{ .table_id = 1, .group_id = 11, .start_key = "" }};
    const after = [_]metadata_table_manager.RangeRecord{
        .{ .table_id = 1, .group_id = 11, .start_key = "", .end_key = "m" },
        .{ .table_id = 1, .group_id = 12, .start_key = "m" },
    };
    const old = try join_planning.Generation.create(a, .{ .tables = &tables, .ranges = &before, .merged_group_statuses = @as([]const metadata_reconciler.MergedGroupStatus, &.{}) }, .{});
    defer old.release();
    const authoritative = try table_catalog.RoutingGeneration.create(a, .{ .metadata_group_id = 91, .metadata_incarnation = null, .catalog_revision = 2, .tables = @constCast(&tables), .ranges = @constCast(&after) }, .{});
    var session = authoritative.session(a, undefined, true);
    defer session.deinit();
    const Fixture = struct {
        generation: *join_planning.Generation,
        fn acquire(ptr: *anyopaque, _: std.mem.Allocator, _: RouteBudget) !?*join_planning.Generation {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.generation.retain();
        }
        fn build(_: *anyopaque, alloc: std.mem.Allocator, table: []const u8, query_value: std.json.Value, _: ?u64, _: ?CancellationToken) !query_api.OwnedQueryRequest {
            const body = try stringifyJsonValueAlloc(alloc, query_value);
            defer alloc.free(body);
            return query_api.parseQueryRequest(alloc, null, table, body);
        }
        fn query(_: *anyopaque, alloc: std.mem.Allocator, group: u64, _: []const u8, _: db_mod.types.SearchRequest, _: raft_mod.ReadConsistency) !?query_api.QueryResponse {
            return .{ .json = try alloc.dupe(u8, if (group == 12)
                "{\"responses\":[{\"hits\":{\"total\":{\"value\":1,\"relation\":\"exact\"},\"hits\":[{\"_id\":\"z\",\"_source\":{}}]}}]}"
            else
                "{\"responses\":[{\"hits\":{\"total\":{\"value\":0,\"relation\":\"exact\"},\"hits\":[]}}]}") };
        }
    };
    var fixture = Fixture{ .generation = old };
    var ctx = JoinContext{ .routing_session = &session, .require_authoritative_routing = true, .ptr = &fixture, .vtable = &.{ .acquire_planning = Fixture.acquire, .build_owned_search_request = Fixture.build, .execute_plain_query = undefined, .execute_query_dispatch = undefined, .ensure_foreign_registry = undefined } };
    const source = table_reads.TableReadSource{ .ptr = &fixture, .vtable = &.{ .lookup = undefined, .scan = undefined, .query = undefined, .query_group_local = Fixture.query } };
    var join = try testSupportedJoinRequestAlloc(a);
    defer join.deinit(a);
    var left = try std.json.parseFromSlice(std.json.Value, a, "[{\"_id\":\"left\",\"_source\":{\"customer_id\":\"z\"}}]", .{});
    defer left.deinit();
    var result = (try executeRightJoinDistributedLookupQuery(ctx, a, source, join, left.value.array.items)).?;
    defer result.deinit(a);
    try std.testing.expectEqual(@as(usize, 1), result.hits.len);
    try std.testing.expectEqualStrings("z", result.hits[0].object.get("_id").?.string);
    // Production cannot silently use advisory group ownership without a route lease.
    ctx.routing_session = null;
    try std.testing.expect(try executeRightJoinDistributedLookupQuery(ctx, a, source, join, left.value.array.items) == null);
}

test "distributed join fanout bounds concurrency drains errors and preserves group order" {
    const Fixture = struct {
        active: std.atomic.Value(usize) = .init(0),
        peak: std.atomic.Value(usize) = .init(0),
        calls: std.atomic.Value(usize) = .init(0),
        fail: bool = false,
        fn query(ptr: *anyopaque, alloc: std.mem.Allocator, group: u64, _: []const u8, _: db_mod.types.SearchRequest, _: raft_mod.ReadConsistency) !?query_api.QueryResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const active = self.active.fetchAdd(1, .acq_rel) + 1;
            defer _ = self.active.fetchSub(1, .acq_rel);
            _ = self.peak.fetchMax(active, .acq_rel);
            _ = self.calls.fetchAdd(1, .acq_rel);
            // Complete out of order to test deterministic publication.
            try std.Io.sleep(std.Options.debug_io, .fromMilliseconds(@intCast(10 - group % 8)), .awake);
            if (self.fail and group == 2) return error.TopologyChanged;
            return .{ .json = try std.fmt.allocPrint(alloc, "{{\"responses\":[{{\"hits\":{{\"total\":{{\"value\":1,\"relation\":\"exact\"}},\"hits\":[{{\"_id\":\"{d}\",\"_source\":{{}}}}]}}}}]}}", .{group}) };
        }
    };
    var fixture: Fixture = .{};
    var threaded = std.Io.Threaded.init(std.testing.allocator, .{ .async_limit = .limited(8) });
    defer threaded.deinit();
    const io = threaded.io();
    var ctx = JoinContext{ .ptr = &fixture, .fanout_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&io), .vtable = undefined };
    const source = table_reads.TableReadSource{ .ptr = &fixture, .vtable = &.{ .lookup = undefined, .scan = undefined, .query = undefined, .query_group_local = Fixture.query } };
    const alloc = std.testing.allocator;
    var hits = std.json.Array.init(alloc);
    defer {
        for (hits.items) |*hit| deinitJsonValue(alloc, hit);
        hits.deinit();
    }
    var jobs: [19]JoinReadJob = undefined;
    for (&jobs, 0..) |*job, i| job.* = .{ .group_id = i, .req = .{} };
    try std.testing.expect(try appendJoinReadJobs(ctx, alloc, source, "customers", &jobs, &hits));
    try std.testing.expectEqual(@as(usize, 19), hits.items.len);
    try std.testing.expect(fixture.peak.load(.acquire) > 1);
    try std.testing.expect(fixture.peak.load(.acquire) <= 8);
    for (hits.items, 0..) |hit, i| try std.testing.expectEqual(i, try std.fmt.parseInt(usize, hit.object.get("_id").?.string, 10));
    const published = hits.items.len;
    fixture.fail = true;
    fixture.calls.store(0, .release);
    try std.testing.expectError(error.TopologyChanged, appendJoinReadJobs(ctx, alloc, source, "customers", &jobs, &hits));
    try std.testing.expectEqual(@as(usize, 0), fixture.active.load(.acquire));
    try std.testing.expectEqual(@as(usize, 8), fixture.calls.load(.acquire));
    try std.testing.expectEqual(published, hits.items.len);
    var cancelled = std.atomic.Value(bool).init(true);
    ctx.cancellation = CancellationToken.fromAtomic(&cancelled);
    try std.testing.expectError(error.Cancelled, appendJoinReadJobs(ctx, alloc, source, "customers", &jobs, &hits));
    try std.testing.expectEqual(@as(usize, 8), fixture.calls.load(.acquire));
    ctx.cancellation = null;
    fixture.fail = false;
    fixture.peak.store(0, .release);
    jobs[0].req.graph_query_transport = .{ .operations_json = "{}", .admitted_operations_ptr = &fixture, .admitted_operations_len = 0 };
    try std.testing.expect(try appendJoinReadJobs(ctx, alloc, source, "customers", jobs[0..2], &hits));
    try std.testing.expectEqual(@as(usize, 1), fixture.peak.load(.acquire));
}

test "distributed join finalizer refuses to replace an admitted split topology" {
    const alloc = std.testing.allocator;
    const tables = [_]metadata_table_manager.TableRecord{.{ .table_id = 1, .name = "customers" }};
    const before = [_]metadata_table_manager.RangeRecord{.{ .table_id = 1, .group_id = 11, .start_key = "" }};
    const after = [_]metadata_table_manager.RangeRecord{
        .{ .table_id = 1, .group_id = 11, .start_key = "", .end_key = "m" },
        .{ .table_id = 1, .group_id = 12, .start_key = "m" },
    };
    const previous = try table_catalog.RoutingGeneration.create(alloc, .{ .metadata_group_id = 91, .metadata_incarnation = null, .catalog_revision = 1, .tables = @constCast(&tables), .ranges = @constCast(&before) }, .{});
    var session = previous.session(alloc, undefined, true);
    defer session.deinit();
    const fresh = try table_catalog.RoutingGeneration.create(alloc, .{ .metadata_group_id = 91, .metadata_incarnation = null, .catalog_revision = 2, .tables = @constCast(&tables), .ranges = @constCast(&after) }, .{});
    defer fresh.release();
    const Fixture = struct {
        generation: *table_catalog.RoutingGeneration,
        released: usize = 0,
        const Holder = struct {
            view: table_reads.JoinReadView,
            session: table_catalog.RoutingSession,
            owner: *ThisFixture,
            allocator: std.mem.Allocator,
        };
        const ThisFixture = @This();
        fn acquire(ptr: *anyopaque, a: std.mem.Allocator, budget: RouteBudget) !*table_reads.JoinReadView {
            try budget.check();
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const holder = try a.create(Holder);
            self.generation.retain();
            holder.* = .{ .owner = self, .allocator = a, .session = self.generation.session(a, undefined, true), .view = .{ .source = undefined, .destroy = destroy } };
            holder.view.routing_session = @ptrCast(&holder.session);
            return &holder.view;
        }
        fn destroy(view: *table_reads.JoinReadView) void {
            const holder: *Holder = @fieldParentPtr("view", view);
            holder.session.deinit();
            holder.owner.released += 1;
            holder.allocator.destroy(holder);
        }
    };
    var fixture = Fixture{ .generation = fresh };
    const pinned = session.catalog();
    const source = table_reads.TableReadSource{ .ptr = &fixture, .route_fence = (try pinned.vtable.route_fence.?(pinned.ptr, 11)).?, .vtable = &.{ .lookup = undefined, .scan = undefined, .query = undefined, .acquire_join_view = Fixture.acquire } };
    const ctx = JoinContext{ .ptr = &fixture, .vtable = undefined };
    try std.testing.expectError(error.TopologyChanged, JoinReadBinding.init(ctx, alloc, source));
    try std.testing.expectEqual(@as(usize, 1), fixture.released);
}

test "distributed join retries only rejected admission after releasing the entire binding" {
    const Fixture = struct {
        generation: *table_catalog.RoutingGeneration,
        session: table_catalog.RoutingSession = undefined,
        view: table_reads.JoinReadView = undefined,
        acquired: usize = 0,
        released: usize = 0,
        calls: usize = 0,
        displacements: usize,
        deadline: u64,

        fn source(self: *@This()) table_reads.TableReadSource {
            return .{ .ptr = self, .vtable = &.{ .lookup = undefined, .scan = undefined, .query = undefined, .acquire_join_view = acquire } };
        }
        fn acquire(ptr: *anyopaque, a: std.mem.Allocator, budget: RouteBudget) !*table_reads.JoinReadView {
            try budget.check();
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(self.acquired, self.released);
            self.acquired += 1;
            self.generation.retain();
            self.session = self.generation.session(a, undefined, true);
            self.view = .{ .source = self.source(), .destroy = destroy, .routing_session = @ptrCast(&self.session) };
            return &self.view;
        }
        fn destroy(view: *table_reads.JoinReadView) void {
            const self: *@This() = @fieldParentPtr("view", view);
            std.debug.assert(view.join_targets.len == 0);
            self.session.deinit();
            self.released += 1;
        }
        fn plain(ptr: *anyopaque, _: std.mem.Allocator, input: table_reads.TableReadSource, _: []const u8, _: []const u8, _: ?[]const u8, deadline: ?u64, _: ?CancellationToken) !query_api.QueryResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(self.deadline, deadline.?);
            try std.testing.expect(input.joined_statement and self.view.join_targets.len == 1);
            try std.testing.expect(!self.view.admission_topology_changed);
            self.calls += 1;
            if (self.calls <= self.displacements) self.view.admission_topology_changed = true;
            // An identical public error after admission must never retry.
            return error.DistributedQueryUnavailable;
        }
    };
    const alloc = std.testing.allocator;
    const generation = try table_catalog.RoutingGeneration.create(alloc, .{ .metadata_group_id = 91, .metadata_incarnation = null, .catalog_revision = 1, .tables = &.{}, .ranges = &.{} }, .{});
    defer generation.release();
    const join = SupportedJoinRequest{ .right_table = @constCast("customers"), .left_field = @constCast("id"), .right_field = @constCast("_id"), .join_type = .left };
    for ([_]usize{ 0, 1, 8 }, [_]usize{ 1, 2, 4 }) |displacements, expected| {
        var fixture = Fixture{ .generation = generation, .displacements = displacements, .deadline = platform_time.monotonicNs() + 30 * std.time.ns_per_s };
        var jobs = JoinJobStore.init(alloc, .{});
        defer jobs.deinit();
        const ctx = JoinContext{ .ptr = &fixture, .execution_deadline_ns = fixture.deadline, .vtable = &.{
            .acquire_planning = undefined,
            .execute_plain_query = Fixture.plain,
            .execute_query_dispatch = undefined,
            .build_owned_search_request = undefined,
            .ensure_foreign_registry = undefined,
        } };
        try std.testing.expectError(error.DistributedQueryUnavailable, executeSupportedJoinedPublicTableQueryRequest(ctx, &jobs, alloc, fixture.source(), "orders", "{}", null, join, .{}));
        try std.testing.expectEqual(expected, fixture.calls);
        try std.testing.expectEqual(expected, fixture.acquired);
        try std.testing.expectEqual(expected, fixture.released);
    }
}

test "distributed join rejects delivery when the request ends during retained snapshot release" {
    const End = enum { live, cancel, expire };
    const Fixture = struct {
        generation: *table_catalog.RoutingGeneration,
        session: table_catalog.RoutingSession = undefined,
        view: table_reads.JoinReadView = undefined,
        signal: std.atomic.Value(bool) = .init(false),
        now_ns: u64 = 0,
        renewals: usize = 0,
        releases: usize = 0,
        end: End,

        const deadline = 30 * std.time.ns_per_s;
        fn now(ptr: *anyopaque) u64 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.now_ns;
        }
        fn source(self: *@This()) table_reads.TableReadSource {
            return .{ .ptr = self, .vtable = &.{ .lookup = undefined, .scan = undefined, .query = undefined, .acquire_join_view = acquire } };
        }
        fn acquire(ptr: *anyopaque, a: std.mem.Allocator, budget: RouteBudget) !*table_reads.JoinReadView {
            try budget.check();
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.generation.retain();
            self.session = self.generation.session(a, undefined, true);
            self.view = .{ .source = self.source(), .destroy = destroy, .routing_session = @ptrCast(&self.session) };
            return &self.view;
        }
        fn destroy(view: *table_reads.JoinReadView) void {
            const self: *@This() = @fieldParentPtr("view", view);
            if (view.joined_snapshot) |snapshot| snapshot.deinit();
            self.session.deinit();
        }
        fn plain(ptr: *anyopaque, a: std.mem.Allocator, _: table_reads.TableReadSource, _: []const u8, _: []const u8, _: ?[]const u8, _: ?u64, _: ?CancellationToken) !query_api.QueryResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.view.joined_snapshot = .{ .ptr = self, .vtable = &.{ .renew = renew, .open = undefined, .close = close } };
            return .{ .json = try a.dupe(u8, "{\"responses\":[{\"hits\":{\"hits\":[]}}]}") };
        }
        fn renew(ptr: *anyopaque, _: ?u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.renewals += 1;
        }
        fn close(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.releases += 1;
            switch (self.end) {
                .live => {},
                .cancel => self.signal.store(true, .release),
                .expire => self.now_ns = deadline,
            }
        }
    };
    const a = std.testing.allocator;
    const generation = try table_catalog.RoutingGeneration.create(a, .{ .metadata_group_id = 91, .metadata_incarnation = null, .catalog_revision = 1, .tables = &.{}, .ranges = &.{} }, .{});
    defer generation.release();
    const join = SupportedJoinRequest{ .right_table = @constCast("customers"), .left_field = @constCast("id"), .right_field = @constCast("_id"), .join_type = .left };
    for ([_]End{ .live, .cancel, .expire }) |end| {
        var fixture = Fixture{ .generation = generation, .end = end };
        var jobs = JoinJobStore.init(a, .{});
        defer jobs.deinit();
        const ctx = JoinContext{ .ptr = &fixture, .execution_deadline_ns = Fixture.deadline, .cancellation = .fromAtomic(&fixture.signal), .vtable = &.{
            .acquire_planning = undefined,
            .monotonic_now_ns = Fixture.now,
            .execute_plain_query = Fixture.plain,
            .execute_query_dispatch = undefined,
            .build_owned_search_request = undefined,
            .ensure_foreign_registry = undefined,
        } };
        const result = executeSupportedJoinedPublicTableQueryRequest(ctx, &jobs, a, fixture.source(), "orders", "{}", null, join, .{});
        switch (end) {
            .live => a.free(try result),
            .cancel => try std.testing.expectError(error.Cancelled, result),
            .expire => try std.testing.expectError(error.Timeout, result),
        }
        try std.testing.expectEqual(1, fixture.renewals);
        try std.testing.expectEqual(1, fixture.releases);
    }
}

test "distributed join binding preserves deadline and cancellation scopes" {
    var state: u8 = 0;
    const now = platform_time.monotonicNs();
    const deadline = now + 30 * std.time.ns_per_s;
    const ctx = JoinContext{ .ptr = &state, .execution_deadline_ns = deadline, .vtable = &.{
        .acquire_planning = undefined,
        .execute_plain_query = undefined,
        .execute_query_dispatch = undefined,
        .build_owned_search_request = undefined,
        .ensure_foreign_registry = undefined,
    } };
    var source = table_reads.TableReadSource{ .ptr = &state, .vtable = &.{ .lookup = undefined, .scan = undefined, .query = undefined }, .route_fence = .{
        .metadata_group_id = 1,
        .catalog_revision = 1,
        .table_id = 1,
        .topology_epoch = 1,
        .route = .{ .group_id = 1, .range_id = 1, .identity_namespace = .{ .table_id = 1, .shard_id = 1, .range_id = 1 } },
    } };
    for ([_]?u64{ null, deadline + std.time.ns_per_s, deadline - std.time.ns_per_s }) |admitted| {
        source.route_fence.?.admission_deadline_ns = admitted;
        var binding = try JoinReadBinding.init(ctx, std.testing.allocator, source);
        defer binding.deinit();
        try std.testing.expectEqual(@min(deadline, admitted orelse deadline), binding.ctx.execution_deadline_ns.?);
    }
    source.route_fence.?.admission_deadline_ns = now;
    try std.testing.expectError(error.Timeout, JoinReadBinding.init(ctx, std.testing.allocator, source));
    source.route_fence.?.admission_deadline_ns = null;
    var request_cancelled: std.atomic.Value(bool) = .init(false);
    var admission_cancelled: std.atomic.Value(bool) = .init(false);
    source.route_fence.?.admission_cancellation = CancellationToken.fromAtomic(&admission_cancelled);
    var binding = try JoinReadBinding.init(ctx.withCancellation(CancellationToken.fromAtomic(&request_cancelled)), std.testing.allocator, source);
    defer binding.deinit();
    try binding.ctx.ensureExecutionDeadline();
    admission_cancelled.store(true, .release);
    try std.testing.expectError(error.Cancelled, binding.ctx.ensureExecutionDeadline());
    admission_cancelled.store(false, .release);
    request_cancelled.store(true, .release);
    try std.testing.expectError(error.Cancelled, binding.ctx.ensureExecutionDeadline());
    var store = JoinJobStore.init(std.testing.allocator, .{});
    defer store.deinit();
    store.setContext(binding.ctx);
    try std.testing.expect(store.ctx.?.cancellation == null);
    try std.testing.expect(store.ctx.?.execution_deadline_ns == null);
    try std.testing.expect(store.ctx.?.routing_session == null);
}

test "distributed join lookup partition benchmark" {
    if (std.c.getenv("ANTFLY_CATALOG_JOIN_PARTITION_BENCH") == null) return;
    const alloc = std.heap.c_allocator;
    var arena: std.heap.ArenaAllocator = .init(alloc);
    defer arena.deinit();
    const setup = arena.allocator();
    const group_count = 64;
    const row_count = 20_000;
    var ranges: [group_count]metadata_table_manager.RangeRecord = undefined;
    var ids: [group_count]u64 = undefined;
    for (&ranges, &ids, 0..) |*range, *id, i| {
        id.* = i + 1;
        range.* = .{ .table_id = 1, .group_id = id.*, .start_key = try std.fmt.allocPrint(setup, "{d:0>4}", .{i}) };
    }
    for (ranges[0 .. ranges.len - 1], 1..) |*range, i| range.end_key = ranges[i].start_key;
    var tables = [_]metadata_table_manager.TableRecord{.{ .table_id = 1, .name = "customers" }};
    const generation = try table_catalog.RoutingGeneration.create(alloc, .{ .metadata_group_id = 91, .metadata_incarnation = null, .catalog_revision = 1, .tables = &tables, .ranges = &ranges }, .{});
    var session = generation.session(alloc, undefined, true);
    defer session.deinit();
    const groups = DistributedRightJoinGroups{ .table = .{ .table_id = 1, .name = "customers" }, .group_ids = &ids, .routing = &session };
    const ctx = JoinContext{ .ptr = &session, .vtable = undefined };
    var hits = std.json.Array.init(setup);
    for (0..row_count) |i| {
        var source: std.json.ObjectMap = .{};
        try source.put(setup, "customer_id", .{ .string = try std.fmt.allocPrint(setup, "{d:0>4}:customer:{d}", .{ i % group_count, i % 1000 }) });
        var hit: std.json.ObjectMap = .{};
        try hit.put(setup, "_source", .{ .object = source });
        try hits.append(.{ .object = hit });
    }
    var repeated_ns: [7]u64 = undefined;
    var partitioned_ns: [7]u64 = undefined;
    for (0..8) |sample| {
        const start = platform_time.monotonicNs();
        var classified: usize = 0;
        for (ids) |id| {
            var bucket = std.json.Array.init(alloc);
            defer bucket.deinit();
            for (hits.items) |hit| {
                const key = extractJoinValueFromHit(hit, "customer_id").?.string;
                if (groups.groupForKey(key) == id) try bucket.append(hit);
            }
            classified += bucket.items.len;
        }
        const repeated_elapsed = platform_time.monotonicNs() - start;
        try std.testing.expectEqual(row_count, classified);
        const next = platform_time.monotonicNs();
        const buckets = (try partitionLookupJoinHits(ctx, alloc, groups, "customer_id", hits.items)).?;
        classified = 0;
        for (buckets, 0..) |*bucket, index| {
            try std.testing.expectEqual((row_count + group_count - 1 - index) / group_count, bucket.items.len);
            classified += bucket.items.len;
            bucket.deinit();
        }
        alloc.free(buckets);
        const partitioned_elapsed = platform_time.monotonicNs() - next;
        try std.testing.expectEqual(row_count, classified);
        if (sample > 0) {
            repeated_ns[sample - 1] = repeated_elapsed;
            partitioned_ns[sample - 1] = partitioned_elapsed;
        }
    }
    std.debug.print("JOIN_PARTITION_BENCH rows={d} groups={d} repeated_ns={any} partitioned_ns={any}\n", .{ row_count, group_count, repeated_ns, partitioned_ns });
}

test "distributed join rejects a delayed socket worker reply after the original request ends" {
    if (@import("builtin").os.tag == .windows or @import("builtin").os.tag == .freestanding) return error.SkipZigTest;
    const httpx = @import("httpx");
    const Fixture = struct {
        const Self = @This();
        const Mode = enum { cancel, timeout };
        const partial = "{\"responses\":[{\"hits\":{\"total\":{\"value\":2,\"relation\":\"exact\"},\"hits\":[{\"_id\":\"a\",\"_source\":{}}]}}]}";
        io: std.Io,
        address: std.Io.net.IpAddress,
        entered: std.atomic.Value(bool) = .init(false),
        release: std.atomic.Value(bool) = .init(false),
        calls: std.atomic.Value(usize) = .init(0),
        now_ns: std.atomic.Value(u64) = .init(0),
        cancelled: std.atomic.Value(bool) = .init(false),

        fn handle(self: *@This(), ctx: *httpx.Context) !httpx.Response {
            _ = self.calls.fetchAdd(1, .acq_rel);
            self.entered.store(true, .release);
            while (!self.release.load(.acquire)) std.testing.io.sleep(.fromMilliseconds(1), .awake) catch {};
            return ctx.text(partial);
        }

        fn now(ptr: *anyopaque) u64 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.now_ns.load(.acquire);
        }

        fn plain(ptr: *anyopaque, alloc: std.mem.Allocator, _: table_reads.TableReadSource, _: []const u8, _: []const u8, _: ?[]const u8, deadline: ?u64, cancellation: ?CancellationToken) !query_api.QueryResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            // The adapter converts this fixture's clock to the native query
            // clock before handing the absolute deadline to transport.
            try std.testing.expect(deadline != null);
            try std.testing.expect(cancellation != null);
            var socket = try httpx.Socket.connect(self.address, self.io);
            defer socket.close();
            try socket.setRecvTimeout(5_000);
            try socket.sendAll("GET /worker HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n");
            var response: [8192]u8 = undefined;
            var used: usize = 0;
            while (true) {
                if (used == response.len) return error.TestUnexpectedResult;
                const received = try socket.recv(response[used..]);
                if (received == 0) break;
                used += received;
            }
            const start = (std.mem.indexOf(u8, response[0..used], "\r\n\r\n") orelse return error.TestUnexpectedResult) + 4;
            return .{ .json = try alloc.dupe(u8, response[start..used]) };
        }

        const Coordinator = struct {
            fixture: *Self,
            result_error: ?anyerror = null,
            published: bool = false,

            fn run(self: *@This()) void {
                const join = SupportedJoinRequest{
                    .right_table = @constCast("right"),
                    .left_field = @constCast("left_id"),
                    .right_field = @constCast("right_id"),
                };
                var query_value = std.json.Value{ .object = std.json.ObjectMap.empty };
                const ctx = JoinContext{
                    .ptr = self.fixture,
                    .vtable = &.{
                        .acquire_planning = undefined,
                        .execute_plain_query = Self.plain,
                        .execute_query_dispatch = undefined,
                        .build_owned_search_request = undefined,
                        .ensure_foreign_registry = undefined,
                        .monotonic_now_ns = Self.now,
                    },
                    .execution_deadline_ns = 100,
                    .cancellation = CancellationToken.fromAtomic(&self.fixture.cancelled),
                };
                var loaded = loadRightJoinQueryAlloc(ctx, undefined, std.testing.allocator, undefined, join, &query_value, false, .{}) catch |err| {
                    self.result_error = err;
                    return;
                };
                defer loaded.deinit();
                self.published = true;
            }
        };

        fn runMode(mode: Mode) !void {
            const alloc = std.testing.allocator;
            var server_io = std.Io.Threaded.init(alloc, .{});
            defer server_io.deinit();
            var client_io = std.Io.Threaded.init(alloc, .{});
            defer client_io.deinit();
            var server = httpx.Server.initWithConfig(alloc, server_io.io(), .{ .host = "127.0.0.1", .port = 0, .max_connections = 2, .max_request_tasks = 2 });
            defer server.deinit();
            var fixture = Self{ .io = client_io.io(), .address = undefined };
            try server.get("/worker", httpx.Handler.bind(&fixture, Self.handle));
            var listener = httpx.ListenerTask.init(&server);
            try listener.start();
            defer {
                fixture.release.store(true, .release);
                listener.requestStop();
                listener.join() catch {};
            }
            fixture.address = server.boundAddress() orelse return error.TestUnexpectedResult;
            var coordinator = Coordinator{ .fixture = &fixture };
            var future = try client_io.io().concurrent(Coordinator.run, .{&coordinator});
            var awaited = false;
            defer if (!awaited) {
                fixture.release.store(true, .release);
                future.await(client_io.io());
            };
            for (0..5_000) |_| {
                if (fixture.entered.load(.acquire)) break;
                try client_io.io().sleep(.fromMilliseconds(1), .awake);
            }
            try std.testing.expect(fixture.entered.load(.acquire));
            try std.testing.expectEqual(@as(usize, 1), fixture.calls.load(.acquire));
            switch (mode) {
                .cancel => fixture.cancelled.store(true, .release),
                .timeout => fixture.now_ns.store(100, .release),
            }
            fixture.release.store(true, .release);
            future.await(client_io.io());
            awaited = true;
            try std.testing.expectEqual(if (mode == .cancel) error.Cancelled else error.Timeout, coordinator.result_error orelse return error.TestUnexpectedResult);
            try std.testing.expect(!coordinator.published);
            try std.testing.expectEqual(@as(usize, 1), fixture.calls.load(.acquire));
            for (0..5_000) |_| {
                if (server.runtimeStats().active_connections == 0 and server.runtimeStats().active_requests == 0) break;
                try client_io.io().sleep(.fromMilliseconds(1), .awake);
            }
            try std.testing.expectEqual(@as(usize, 0), server.runtimeStats().active_connections);
            try std.testing.expectEqual(@as(usize, 0), server.runtimeStats().active_requests);
        }
    };
    try Fixture.runMode(.cancel);
    try Fixture.runMode(.timeout);
}

test "distributed join rejects a delayed partition and finalizer before recording success" {
    const a = std.testing.allocator;
    const Fixture = struct {
        cancel: std.atomic.Value(bool) = .init(false),
        calls: usize = 0,
        accept_group: ?u64 = null,
        fn reply(raw: *anyopaque, alloc: std.mem.Allocator, group_id: u64, _: []const u8, _: []const u8, _: ?u32) !?query_api.QueryResponse {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            if (self.accept_group == group_id) return .{ .json = try alloc.dupe(u8, "{\"hits\":[{\"name\":\"Ada\"}]}") };
            self.cancel.store(true, .release);
            return .{ .json = try alloc.dupe(u8, "{}") };
        }
    };
    var fixture: Fixture = .{};
    var store = JoinJobStore.init(a, .{});
    defer store.deinit();
    const engine: StatefulDistributedShuffleEngine = .{
        .ctx = .{
            .ptr = &fixture,
            .cancellation = CancellationToken.fromAtomic(&fixture.cancel),
            .vtable = &.{ .acquire_planning = undefined, .execute_plain_query = undefined, .execute_query_dispatch = undefined, .build_owned_search_request = undefined, .ensure_foreign_registry = undefined },
        },
        .alloc = a,
        .job_store = &store,
        .source = .{ .ptr = &fixture, .vtable = &.{ .lookup = undefined, .scan = undefined, .query = undefined, .join_rows_group_local_with_timeout = Fixture.reply, .join_partition_group_local_with_timeout = Fixture.reply, .join_finalize_group_local_with_timeout = Fixture.reply } },
        .join = .{ .right_table = @constCast("right"), .left_field = @constCast("id"), .right_field = @constCast("id") },
        .left_hits = &.{},
        .appended_left_field = false,
        .plan = .{ .shuffle_partitions = 1 },
    };
    var state = StatefulShufflePartitionState.init(a);
    defer state.deinit(a);
    try std.testing.expectError(error.Cancelled, engine.dispatchPartitionAcrossWorkers(null, 0, 1, &.{1}, &.{}, &state));
    try std.testing.expectEqual(@as(usize, 0), state.worker_attempts.items.len);
    fixture.cancel.store(false, .release);
    var coordinator: StatefulShuffleFinalizerState = .{ .stable_job_id = 1, .durable = false, .durable_job_id = null, .previous_owner_group_id = null, .execution_mode = .transient };
    defer coordinator.deinit(a);
    try std.testing.expectError(error.Cancelled, engine.tryRemoteFinalizerAlloc(&coordinator, 1, &.{1}, &.{}));
    try std.testing.expectEqual(@as(usize, 0), coordinator.finalizer_attempts.items.len);
    fixture.cancel.store(false, .release);
    fixture.accept_group = 2;
    // Group 2 succeeds first. A late reply from group 3 must also release
    // all rows already transferred into the accumulator.
    try std.testing.expectError(error.Cancelled, collectJoinPartitionRightRows(engine.ctx, &store, a, engine.source, 1, .{ .join = engine.join, .left_hits = &.{}, .right_group_ids = &.{ 2, 3 }, .parsed = undefined }));
    try std.testing.expectEqual(@as(usize, 4), fixture.calls);
    fixture.cancel.store(false, .release);
    const rows = try collectJoinPartitionRightRows(engine.ctx, &store, a, engine.source, 1, .{ .join = engine.join, .left_hits = &.{}, .right_group_ids = &.{2}, .parsed = undefined });
    defer {
        for (rows) |*row| deinitJsonValue(a, row);
        a.free(rows);
    }
    try std.testing.expectEqual(1, rows.len);
    try std.testing.expectEqualStrings("Ada", rows[0].object.get("name").?.string);

    const Clone = struct {
        fn run(alloc: std.mem.Allocator, ctx: JoinContext, borrowed: []const std.json.Value) !void {
            var out = std.json.Array.init(alloc);
            defer {
                for (out.items) |*item| deinitJsonValue(alloc, item);
                out.deinit();
            }
            try ctx.appendWorkerHits(alloc, &out, borrowed);
            try ctx.appendWorkerHits(alloc, &out, borrowed);
            try std.testing.expectEqual(2 * borrowed.len, out.items.len);
        }
    };
    try std.testing.checkAllAllocationFailures(a, Clone.run, .{ engine.ctx, @as([]const std.json.Value, rows) });
}

test "artifact graph expansion shuffle admission travels through finalizer partition rows and unmatched workers" {
    const a = std.testing.allocator;
    const read = WorkerRead{
        .table = "customers",
        .audience = .{ .artifacts = &.{"summary"}, .allowed_source_ids = &.{"srv:9"} },
        .fences = &.{.{ .name = "text", .incarnation = 47 }},
    };
    var join = SupportedJoinRequest{
        .right_table = @constCast("customers"),
        .join_type = .right,
        .left_field = @constCast("customer_id"),
        .right_field = @constCast("_id"),
        .worker_read = read,
    };
    var jobs = JoinJobStore.init(a, .{});
    defer jobs.deinit();
    const id = try jobs.stableDistributedJoinJobId(a, join, &.{}, false, 2);
    const message = try encodeJoinFinalizeRequest(a, id, null, join, &.{}, &.{}, false, 2, null);
    defer a.free(message);
    try std.testing.expect(std.mem.indexOf(u8, message, "\"right_table\"") == null);
    try std.testing.expectError(error.InvalidQueryRequest, parseBoundJoinRequestWithSecrets(a, message, null));
    var finalizer = try parseJoinFinalizeRequest(a, message);
    defer finalizer.deinit(a);
    try std.testing.expectEqual(id, try jobs.stableDistributedJoinJobId(a, finalizer.join, &.{}, false, 2));
    const part = try encodeJoinPartitionRequest(a, id, finalizer.join, &.{}, false, 0, 2, &.{ 1, 2 }, null);
    defer a.free(part);
    var partition = try parseJoinPartitionRequest(a, part);
    defer partition.deinit(a);
    // A materialized statement cannot also authorize an independent read.
    const mixed = try std.json.Stringify.valueAlloc(a, .{
        .statement = StatementPartition{ .table = read.table, .right = &.{}, .left_fields = &.{} },
        .join = .{ .worker_read = read, .on = partition.parsed.value.join.on },
        .left_hits = partition.left_hits,
        .partition_index = 0,
        .partition_count = 1,
    }, .{});
    defer a.free(mixed);
    try std.testing.expectError(error.InvalidQueryRequest, parseJoinPartitionRequest(a, mixed));
    const body = try encodeJoinRowsRequest(a, id, partition.join, 0, 2, null);
    defer a.free(body);
    var rows = try parseJoinRowsRequest(a, body);
    defer rows.deinit(a);
    const outer = try encodeJoinUnmatchedRequest(a, finalizer.join, 1, &.{}, false, &.{}, null);
    defer a.free(outer);
    var unmatched = try parseJoinUnmatchedRequest(a, outer);
    defer unmatched.deinit(a);
    for ([_]SupportedJoinRequest{ finalizer.join, partition.join, rows.join, unmatched.join }) |forwarded| {
        const bound = forwarded.worker_read orelse return error.TestUnexpectedResult;
        try std.testing.expectEqualDeep(read, bound);
        var request: db_mod.types.SearchRequest = .{};
        try std.testing.expectError(error.InvalidQueryRequest, bound.attach("other", &request));
        try bound.attach("customers", &request);
        try std.testing.expectEqualDeep(read.audience, request.recorded_context_audience.?);
        try std.testing.expectEqualDeep(read.fences, request.index_alias_fences);
        try std.testing.expectError(error.InvalidQueryRequest, bound.attach("customers", &request));
    }
    join.worker_read.?.audience.allowed_source_ids = &.{"srv:8"};
    try std.testing.expect(id != try jobs.stableDistributedJoinJobId(a, join, &.{}, false, 2));
    join.worker_read = null;
    try std.testing.expect(id != try jobs.stableDistributedJoinJobId(a, join, &.{}, false, 2));
}
