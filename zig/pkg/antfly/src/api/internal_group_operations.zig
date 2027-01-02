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

//! Transport-neutral operations for internal group coordination.

const storage_descriptor_errors = @import("storage_descriptor_errors.zig");
const std = @import("std");
const record_reader = @import("antfly-json").records;
const CancellationToken = @import("antfly_cancellation").CancellationToken;
const batch_api = @import("antfly_local_sources").api_internal_batch;
const distributed_txn = @import("distributed_txn.zig");
const write_outcome = @import("../replication/write_outcome.zig");
const distributed_graph = @import("distributed_graph.zig");
const db_mod = @import("antfly_source_root").antfly_sources.selected_db;
const internal_keys = @import("antfly_local_sources").storage_internal_keys;
const metadata_mod = @import("../metadata/domain.zig");
const metadata_api = @import("../metadata/api.zig");
const operation = @import("antfly_local_sources").api_operation;
const raft_mod = @import("../raft/mod.zig");
const table_reads = @import("antfly_local_sources").api_table_read_source;
const table_writes = @import("antfly_local_sources").api_table_write_source;
const query_api = @import("antfly_local_sources").api_query;
const runtime_preflight = @import("antfly_local_sources").storage_db_runtime_preflight;
const internal_batch_forwarding = @import("internal_batch_forwarding.zig");
const platform_time = @import("antfly_platform").time;

// Bound diagnostics for repeatedly retried private lifecycle operations. Never
// include request bodies, credentials, or user rows in this diagnostic.
var txn_prepare_diagnostic_gate: @import("antfly_local_sources").api_bounded_diagnostic_gate.Gate = .{};
var next_unknown_transition_log_ns: std.atomic.Value(u64) = .init(0);
var next_unknown_topology_read_log_ns: std.atomic.Value(u64) = .init(0);

var next_resolution_log_ns: std.atomic.Value(u64) = .init(0);

fn diagnosticDue(slot: *std.atomic.Value(u64)) bool {
    const now = platform_time.monotonicNs();
    const next = slot.load(.monotonic);
    return now >= next and slot.cmpxchgStrong(next, now +| 5 * std.time.ns_per_s, .monotonic, .monotonic) == null;
}

fn logUnknownTransitionFailure(group_id: u64, action: []const u8, err: anyerror) void {
    if (!diagnosticDue(&next_unknown_transition_log_ns)) return;
    // ShardOperationAdapter translates foreign failures to this unit's error
    // domain before they reach this diagnostic.
    std.log.warn("private transition failed group_id={} action={s} err={s}", .{ group_id, action, @errorName(err) });
}

pub const Error = @import("external_transaction_errors.zig").Error || @import("source_transaction_errors.zig").Error || operation.ApiError || @import("dag_errors.zig").Error || @import("relational_integrity_errors.zig").Error || @import("relational_row_errors.zig").Error || error{
    SqlRelationOwnerChanged,
    SqlTemporaryRelationNotOwned,
    SqlRelationRecoveryIncomplete,
    InvalidSqlRelationPersistence,
    ResourceBudgetExceeded,
    RetainedEffectsFull,
    HistoryFull,
    BackupDecoderUnavailable,
    AuthoritativeLookupMissing,
    TopologyChanged,
    IdentityReadGenerationChanged,
    IndexGenerationMismatch,
    CapacityUnavailable,
    IndexRebuilding,
    MetricNotReady,
    MetricStale,
    IncompletePublishedSnapshot,
    GenerationTransitionActive,
    HierarchyCursorStale,
    UnsupportedHierarchyGrouping,
    DocumentArtifactPublicationFailed,
    ArtifactPublicationPending,
    ArtifactReplayNotSubmitted,
    DocIdentityNamespaceMismatch,
    StorageReadTemporarilyUnavailable,
    ReadIndexTimeout,
    QueryCandidateBudgetExceeded,
    GraphExploredEdgesBudgetExceeded,
    GraphExploredEdgeBytesBudgetExceeded,
    GroupLeaderUnavailable,
    TransitionOperationBusy,
    TransactionTopologyBusy,
    SplitSourceProjectionNotReady,
    SplitSourceProjectionAdvanced,
    DurableRootIncarnationUnavailable,
    PreDecisionDeadlineExceeded,
    TransactionPreDecisionOutcomeUnknown,
    RaftBatchWriteOutcomeUnknown,
    IdentifiedBatchUnsupported,
    UnsupportedCommitRequirement,
    CommitRequirementUnavailable,
    RequestConflict,
    VersionConflict,
    IntentConflict,
    GraphConstraintNotReady,
    RequestExpired,
    RequestFromFuture,
    WrongRequestScope,
    OnlineMergeArtifactCatalogUncoordinated,
    DecisionConflict,
    DecisionNotProposed,
    TransactionTooLarge,
    EnrichmentWaitCanceled,
    EnrichmentWaitTimeout,
    EnrichmentRetryInProgress,
    EnrichmentWorkerFailed,
    RepairCanceled,
    InvalidRepairCancelToken,
    UnsupportedQueryRequest,
    ValueSearchLimitExceeded,
    ValueSearchRequiresScan,
};

/// A rejected primary mutation can be retried after retention catches up.
/// A resolve/acknowledgement may belong to an already committed transaction;
/// never describe its pressure as a not-written admission rejection.
fn retainedBatchPressure(input: db_mod.types.BatchRequest) Error {
    if (input.transaction) |transaction| return switch (transaction) {
        .begin, .prepare => error.RetainedEffectsFull,
        .resolve => |resolve| if (resolve.status == .committed) error.EnrichmentRetryInProgress else error.Unavailable,
        else => error.Unavailable,
    };
    return error.RetainedEffectsFull;
}

test "retained quota classification never labels committed resolve not written" {
    try std.testing.expectEqual(error.RetainedEffectsFull, retainedBatchPressure(.{}));
    try std.testing.expectEqual(error.RetainedEffectsFull, retainedBatchPressure(.{ .transaction = .{ .prepare = .{ .txn_id = @splat(7), .topology_epoch = 1 } } }));
    try std.testing.expectEqual(error.EnrichmentRetryInProgress, retainedBatchPressure(.{ .transaction = .{ .resolve = .{ .txn_id = @splat(7), .status = .committed, .commit_version = 1 } } }));
    try std.testing.expectEqual(error.Unavailable, retainedBatchPressure(.{ .transaction = .{ .resolve = .{ .txn_id = @splat(7), .status = .aborted, .commit_version = 0 } } }));
}

pub const RepairCancellationLookup = struct {
    ptr: *anyopaque,
    is_requested_fn: *const fn (*anyopaque, std.mem.Allocator, []const u8, u64, u64, ?[]const u8) anyerror!bool,

    fn isRequested(self: @This(), alloc: std.mem.Allocator, table_name: []const u8, job_id: u64, attempt_id: u64, base_uri: ?[]const u8) !bool {
        return self.is_requested_fn(self.ptr, alloc, table_name, job_id, attempt_id, base_uri);
    }
};

pub const RoutedBatchAuthority = union(enum) {
    catalog: metadata_api.CatalogRouteFence,
    /// Private 2PC records are admitted without a catalog-route header only
    /// after their replicated command proves the destination identity below.
    /// Public batch decoding cannot construct this command shape.
    transaction,
    split_replication,
    merge_replication,
    relational_topology,
};

/// Cancellation may need to revoke an exact legacy donor transition before
/// online admission exists. This grants no ordinary mutation authority: every
/// other effect must retain its empty/default value, including future fields.
fn validatePrivateMergeSourceRollback(group_id: u64, input: db_mod.types.BatchRequest) !void {
    const control = input.merge_source_transition orelse return error.InvalidArgument;
    if (control.kind != .rollback or group_id == 0 or control.transition_id == 0 or
        control.receiver_group_id == 0 or control.receiver_group_id == group_id)
        return error.InvalidArgument;
    const empty: db_mod.types.BatchRequest = .{};
    inline for (@typeInfo(db_mod.types.BatchRequest).@"struct".field_names, @typeInfo(db_mod.types.BatchRequest).@"struct".field_types) |reflected_name, field_type| {
        if (comptime !std.mem.eql(u8, reflected_name, "merge_source_transition") and
            !std.mem.eql(u8, reflected_name, "timestamp_ns") and
            !std.mem.eql(u8, reflected_name, "sync_level"))
        {
            const value = @field(input, reflected_name);
            if (comptime @typeInfo(field_type) == .pointer and @typeInfo(field_type).pointer.size == .slice) {
                if (value.len != 0) return error.InvalidArgument;
            } else if (!std.meta.eql(value, @field(empty, reflected_name))) return error.InvalidArgument;
        }
    }
}

/// The same callback receives Raft and QuePaxa participant writes. Convert
/// the sender's hop budget before dispatch so nested work cannot restart it.
pub const RoutedBatchWriter = struct {
    ptr: *anyopaque,
    write_fn: @FieldType(VTable, "write"),
    boundary_dispatch: BoundaryAbi.Dispatch = BoundaryAbi.local_dispatch,

    pub const VTable = struct {
        write: *const fn (
            *anyopaque,
            std.mem.Allocator,
            RoutedBatchAuthority,
            u64,
            []const u8,
            db_mod.types.BatchRequest,
            internal_batch_forwarding.Context,
            operation.RequestContext,
        ) anyerror!?void,
    };
    const BoundaryAbi = @import("antfly_local_sources").runtime_callback_abi.Boundary(VTable);

    pub fn write(self: @This(), alloc: std.mem.Allocator, authority: RoutedBatchAuthority, group_id: u64, table_name: []const u8, input: db_mod.types.BatchRequest, forwarding: internal_batch_forwarding.Context, request: operation.RequestContext) !?void {
        // The data runtime supplies this callback to the separately compiled
        // API runtime. Native error integers are private to each archive.
        const bounded = try boundedRequest(request, forwarding);
        if (authority == .catalog and authority.catalog.route.group_id != group_id) return error.TopologyChanged;
        return BoundaryAbi.call("write", self.boundary_dispatch, self.write_fn, .{ self.ptr, alloc, authority, group_id, table_name, input, forwarding, bounded });
    }

    pub fn boundedRequest(request: operation.RequestContext, forwarding: internal_batch_forwarding.Context) !operation.RequestContext {
        if (forwarding.remaining_ms == 0) return error.DeadlineExceeded;
        // Keep this absolute deadline on the caller's clock until a
        // platform-only consumer needs it. Converting it here and back on
        // the data runtime debits host time for a virtual-clock request.
        const now_ns = if (request.deadline_io) |borrow| blk: {
            var receiver = try borrow.receive();
            break :blk @as(u64, @intCast(@max(0, std.Io.Clock.now(.awake, receiver.io()).nanoseconds)));
        } else platform_time.monotonicNs();
        const limit = now_ns +| @as(u64, forwarding.remaining_ms) * std.time.ns_per_ms;
        var bounded = request;
        bounded.deadline_ns = @min(limit, bounded.deadline_ns orelse limit);
        try bounded.ensureActive();
        return bounded;
    }
};

pub const RoutedRaftBatchWriter = RoutedBatchWriter;

pub const BatchValidator = struct {
    ptr: *anyopaque,
    validate_fn: *const fn (*anyopaque, operation.RequestContext, []const u8, []const db_mod.types.BatchWrite) anyerror!void,

    pub fn validate(self: BatchValidator, request: operation.RequestContext, table_name: []const u8, writes: []const db_mod.types.BatchWrite) !void {
        return self.validate_fn(self.ptr, request, table_name, writes);
    }
};

pub const TxnValidator = struct {
    ptr: *anyopaque,
    validate_fn: *const fn (*anyopaque, operation.RequestContext, []const u8, []const db_mod.types.TransactionWrite) anyerror!void,

    pub fn validate(self: TxnValidator, request: operation.RequestContext, table_name: []const u8, writes: []const db_mod.types.TransactionWrite) !void {
        return self.validate_fn(self.ptr, request, table_name, writes);
    }
};

pub const LookupInput = struct {
    group_id: u64,
    table_name: []const u8,
    key: []const u8,
    options: db_mod.types.LookupOptions = .{},
    consistency: raft_mod.ReadConsistency = .read_index,
};

const UploadJournalReadiness = @import("antfly_local_sources").storage_db_dag_activation_contract.UploadJournalReadiness;

pub const GraphUploadJournalReadiness = struct {
    ptr: *anyopaque,
    check: *const fn (*anyopaque, std.mem.Allocator, operation.RequestContext, []const u8, metadata_api.CatalogRouteFence, UploadJournalReadiness.Role) anyerror!bool,
};

test "graph upload readiness requires a canonical scoped proof request" {
    const ops: Operations = .{};
    const a = std.testing.allocator;
    var input: LookupInput = .{ .group_id = 7, .table_name = "documents", .key = "" };
    input.options.relational_topology_json = "{\"mode\":\"dag_upload_journal_readiness\",\"role\":\"source\",\"ignored\":true}";
    try std.testing.expectError(error.InvalidArgument, ops.lookup(a, .{}, input));
    input.options.relational_topology_json = "{\"role\":\"source\",\"mode\":\"dag_upload_journal_readiness\"}";
    try std.testing.expectError(error.InvalidArgument, ops.lookup(a, .{}, input));
    input.options.relational_topology_json = "{\"mode\":\"dag_upload_journal_readiness\",\"role\":\"source\"}";
    input.key = "document";
    try std.testing.expectError(error.InvalidArgument, ops.lookup(a, .{}, input));
    input.key = "";
    try std.testing.expectError(error.NotFound, ops.lookup(a, .{}, input));
}

fn validateHandoffReceiptLookup(input: LookupInput, request: operation.RequestContext) Error!void {
    const identity = std.mem.eql(u8, input.options.relational_topology_json, "{\"mode\":\"generation_handoff_identity\"}");
    const hidden_scoped = input.options.restore_staging_scope != null and input.options.restore_staging_plan_id != null and request.catalog_route_fence_json.len == 0;
    const published_routed = input.options.restore_staging_scope == null and input.options.restore_staging_plan_id == null and request.catalog_route_fence_json.len != 0;
    if ((!identity and !std.mem.eql(u8, input.options.relational_topology_json, "{\"mode\":\"generation_handoff_install\"}")) or
        (!hidden_scoped and (!published_routed or identity)) or
        input.key.len != 0 or input.consistency != .read_index or
        input.options.generation_handoff_install_read_index_certified or
        input.options.include_primary_digest or input.options.include_json_null_fields or input.options.relational_integrity_catalog or input.options.relational_integrity_action or
        input.options.relational_integrity_jobs_json.len != 0 or input.options.sql_lock_query_json.len != 0 or input.options.group_source_query_json.len != 0 or input.options.relational_index_status_json.len != 0 or
        input.options.relational_activation_json.len != 0 or input.options.fields.len != 0)
        return error.InvalidArgument;
}

test "hidden generation handoff receipt requires exact scoped read-index request" {
    const input: LookupInput = .{ .group_id = 7, .table_name = "hidden", .key = "", .options = .{
        .relational_topology_json = "{\"mode\":\"generation_handoff_install\"}",
        .restore_staging_scope = @splat(1),
        .restore_staging_plan_id = @splat(2),
    } };
    try validateHandoffReceiptLookup(input, .{});
    var invalid = input;
    invalid.options.restore_staging_scope = null;
    try std.testing.expectError(error.InvalidArgument, validateHandoffReceiptLookup(invalid, .{}));
    invalid = input;
    invalid.options.restore_staging_plan_id = null;
    try std.testing.expectError(error.InvalidArgument, validateHandoffReceiptLookup(invalid, .{}));
    invalid = input;
    invalid.options.relational_topology_json = "{\"mode\":\"generation_handoff_summary\"}";
    try std.testing.expectError(error.InvalidArgument, validateHandoffReceiptLookup(invalid, .{}));
    invalid = input;
    invalid.consistency = .stale;
    try std.testing.expectError(error.InvalidArgument, validateHandoffReceiptLookup(invalid, .{}));
    try std.testing.expectError(error.InvalidArgument, validateHandoffReceiptLookup(input, .{ .catalog_route_fence_json = "{}" }));
    invalid = input;
    invalid.options.restore_staging_scope = null;
    invalid.options.restore_staging_plan_id = null;
    try validateHandoffReceiptLookup(invalid, .{ .catalog_route_fence_json = "{}" });
    try std.testing.expectError(error.InvalidArgument, validateHandoffReceiptLookup(invalid, .{}));
}

test "hidden generation handoff identity requires exact scoped read-index request" {
    const input: LookupInput = .{ .group_id = 7, .table_name = "hidden", .key = "", .options = .{
        .relational_topology_json = "{\"mode\":\"generation_handoff_identity\"}",
        .restore_staging_scope = @splat(1),
        .restore_staging_plan_id = @splat(2),
    } };
    try validateHandoffReceiptLookup(input, .{});
    var invalid = input;
    invalid.options.restore_staging_scope = null;
    try std.testing.expectError(error.InvalidArgument, validateHandoffReceiptLookup(invalid, .{}));
    invalid = input;
    invalid.options.restore_staging_plan_id = null;
    try std.testing.expectError(error.InvalidArgument, validateHandoffReceiptLookup(invalid, .{}));
    invalid = input;
    invalid.consistency = .stale;
    try std.testing.expectError(error.InvalidArgument, validateHandoffReceiptLookup(invalid, .{}));
    invalid = input;
    invalid.key = "row";
    try std.testing.expectError(error.InvalidArgument, validateHandoffReceiptLookup(invalid, .{}));
    invalid = input;
    invalid.options.relational_integrity_catalog = true;
    try std.testing.expectError(error.InvalidArgument, validateHandoffReceiptLookup(invalid, .{}));
    invalid = input;
    invalid.options.generation_handoff_install_read_index_certified = true;
    try std.testing.expectError(error.InvalidArgument, validateHandoffReceiptLookup(invalid, .{}));
    try std.testing.expectError(error.InvalidArgument, validateHandoffReceiptLookup(input, .{ .catalog_route_fence_json = "{}" }));
    invalid = input;
    invalid.options.restore_staging_scope = null;
    invalid.options.restore_staging_plan_id = null;
    try std.testing.expectError(error.InvalidArgument, validateHandoffReceiptLookup(invalid, .{ .catalog_route_fence_json = "{}" }));
}

test "distributed txn internal operations preserve the receiving clock until terminal publication" {
    const ms = std.time.ns_per_ms;
    var ingress = try @import("vopr").vopr_io.VoprIo.init(.{ .monotonic_ns = 20 * std.time.ns_per_s });
    defer ingress.deinit();
    var earlier = try @import("vopr").vopr_io.VoprIo.init(.{ .monotonic_ns = 4 * std.time.ns_per_s });
    defer earlier.deinit();
    const request = operation.RequestContext{
        .deadline_ns = @intCast(ingress.monotonic_ns + 2000 * ms),
        .deadline_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&ingress.io()),
    };
    const ctx = try Operations.terminalContext(request, .{
        .admission_deadline_ns = @as(u64, @intCast(earlier.monotonic_ns)) + 1234 * ms,
        .admission_deadline_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&earlier.io()),
    });
    try std.testing.expectEqual(@as(u64, @intCast(ingress.monotonic_ns)) + 1234 * ms, ctx.deadline_ns.?);
    try std.testing.expectEqual(request.deadline_io.?.userdata, ctx.deadline_io.?.userdata);
    ingress.monotonic_ns += 1233 * ms;
    try std.testing.expectEqual(@as(u32, 1), (try ctx.remainingTimeoutMs()).?);
    ingress.monotonic_ns += ms;
    try std.testing.expectError(error.DeadlineExceeded, ctx.ensureActive());
}

test "participant resolution separates admission from ambiguous delivery across the owner deadline" {
    const Fixture = struct {
        observed: ?u64 = null,
        calls: usize = 0,
        fn batch(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db_mod.types.BatchRequest) anyerror!?void {
            return error.UnexpectedTestCall;
        }
        fn acknowledge(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, batch_req: db_mod.types.BatchRequest, token: db_mod.types.CancellationToken) anyerror!?void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const command = batch_req.transaction orelse return error.UnexpectedTestCall;
            if (command != .acknowledge and command != .acknowledge_many) return error.UnexpectedTestCall;
            try std.testing.expect(token.ptr != null);
            try token.check();
            self.calls += 1;
            return error.RaftBatchWriteOutcomeUnknown;
        }
        fn resolve(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, input: distributed_txn.TxnResolveRequest, token: db_mod.types.CancellationToken) anyerror!?void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try token.check();
            self.calls += 1;
            self.observed = input.admission_deadline_ns;
            return error.RaftBatchWriteOutcomeUnknown;
        }
    };
    var fixture = Fixture{};
    const local = Operations{
        .reads = null,
        .shard_db_adapter = null,
        .writes = .{ .ptr = &fixture, .vtable = &.{ .batch = Fixture.batch, .batch_group_local_with_cancellation = Fixture.acknowledge, .txn_resolve_group_local_with_request = Fixture.resolve } },
    };
    const a = std.testing.allocator;
    const end = platform_time.monotonicNs() +| 30 * std.time.ns_per_s;
    var input = distributed_txn.TxnResolveRequest{ .txn_id = @splat(1), .commit_version = 10, .topology_epoch = 1, .status = .committed, .sync_level = .full_index };
    try std.testing.expectError(error.DeadlineExceeded, local.txnResolve(a, .{ .deadline_ns = 0 }, 7, "docs", input));
    input.admission_deadline_ns = 0;
    try std.testing.expectError(error.DeadlineExceeded, local.txnResolve(a, .{ .deadline_ns = end }, 7, "docs", input));
    try std.testing.expectEqual(0, fixture.calls);
    for ([_]?u64{ null, end - 1, end + 1 }) |limit| {
        input.admission_deadline_ns = limit;
        try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, local.txnResolve(a, .{ .deadline_ns = end }, 7, "docs", input));
        try std.testing.expectEqual(@min(limit orelse end, end), fixture.observed.?);
    }
    try std.testing.expectEqual(3, fixture.calls);
    const peer = "table:docs:group:42";
    var single = distributed_txn.TxnAcknowledgeRequest{ .txn_id = input.txn_id, .participant = peer, .admission_deadline_ns = 0 };
    var many = distributed_txn.TxnAcknowledgeManyRequest{ .txn_id = input.txn_id, .participants = &.{peer}, .admission_deadline_ns = 0 };
    try std.testing.expectError(error.DeadlineExceeded, local.txnAcknowledge(a, .{ .deadline_ns = end }, 7, "docs", single));
    try std.testing.expectError(error.DeadlineExceeded, local.txnAcknowledgeMany(a, .{ .deadline_ns = end }, 7, "docs", many));
    try std.testing.expectEqual(3, fixture.calls);
    single.admission_deadline_ns = end;
    many.admission_deadline_ns = end;
    try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, local.txnAcknowledge(a, .{}, 7, "docs", single));
    try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, local.txnAcknowledgeMany(a, .{}, 7, "docs", many));
    try std.testing.expectEqual(5, fixture.calls);
}

test "participant resolution separates admission from ambiguous delivery across transaction status clocks" {
    const Fixture = struct {
        observed: ?u64 = null,
        calls: usize = 0,

        fn read(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId, deadline: u64) anyerror!?db_mod.types.TxnStatus {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.observed = deadline;
            self.calls += 1;
            return .pending;
        }
    };
    var fixture: Fixture = .{};
    const local = Operations{
        .reads = null,
        .shard_db_adapter = null,
        .writes = .{ .ptr = &fixture, .vtable = &.{ .batch = undefined, .txn_status_group_authoritative_local_until = Fixture.read } },
    };
    const a = std.testing.allocator;
    const budget = 5 * std.time.ns_per_s;
    const now = platform_time.monotonicNs();
    const offset = 300 * std.time.ns_per_s;
    const epoch = if (now >= offset) now - offset else now + offset;
    var clock = try @import("vopr").vopr_io.VoprIo.init(.{ .monotonic_ns = @intCast(epoch) });
    defer clock.deinit();
    const io = clock.io();
    const request: operation.RequestContext = .{
        .deadline_ns = epoch + budget,
        .deadline_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&io),
    };
    const start = platform_time.monotonicNs();
    try std.testing.expectEqual(.pending, try local.txnStatus(a, request, 7, "docs", @splat(1)));
    try std.testing.expect(fixture.observed.? >= start + budget);
    try std.testing.expect(fixture.observed.? <= platform_time.monotonicNs() + budget);

    clock.monotonic_ns += budget;
    try std.testing.expectError(error.DeadlineExceeded, local.txnStatus(a, request, 7, "docs", @splat(1)));
    try std.testing.expectEqual(1, fixture.calls);
    const native = platform_time.monotonicNs() + budget;
    try std.testing.expectEqual(.pending, try local.txnStatus(a, .{ .deadline_ns = native }, 7, "docs", @splat(1)));
    try std.testing.expectEqual(native, fixture.observed.?);
}

test "distributed txn participant resolution separates admission from ambiguous delivery on status denial and connection failure" {
    const Fixture = struct {
        calls: usize = 0,
        failure: anyerror = error.RowPolicyDenied,
        fn status(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId, _: u64) anyerror!?db_mod.types.TxnStatus {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            return self.failure;
        }
    };
    var fixture: Fixture = .{};
    const local = Operations{
        .reads = null,
        .shard_db_adapter = null,
        .writes = .{ .ptr = &fixture, .vtable = &.{ .batch = undefined, .txn_status_group_authoritative_local_until = Fixture.status } },
    };
    try std.testing.expectError(error.Forbidden, local.txnStatus(std.testing.allocator, .{ .deadline_ns = std.math.maxInt(u64) }, 7, "docs", @splat(1)));
    try std.testing.expectEqual(1, fixture.calls);
    for ([_]anyerror{ error.AddressUnavailable, error.ConnectionResetByPeer, error.BrokenPipe }) |failure| {
        fixture.failure = failure;
        try std.testing.expectError(error.StorageReadTemporarilyUnavailable, local.txnStatus(std.testing.allocator, .{ .deadline_ns = std.math.maxInt(u64) }, 7, "docs", @splat(1)));
        for ([_]bool{ false, true }) |committed|
            try std.testing.expectEqual(error.RaftBatchWriteOutcomeUnknown, Operations.resolutionFailure(failure, committed));
        try std.testing.expectEqual(error.RaftBatchWriteOutcomeUnknown, Operations.acknowledgementFailure(failure));
    }
    try std.testing.expectEqual(4, fixture.calls);
    try std.testing.expectEqual(error.Forbidden, Operations.resolutionFailure(error.AccessDenied, true));
    try std.testing.expectEqual(error.Forbidden, Operations.acknowledgementFailure(error.Unauthorized));
}

test "participant resolution separates admission from ambiguous delivery" {
    for ([_]anyerror{ error.ReadUnavailable, error.PreDispatchDecisionAdmissionUnavailable, error.StorageOwnerAdmissionPending }) |err|
        try std.testing.expectEqual(error.StorageReadTemporarilyUnavailable, Operations.acknowledgementFailure(err));
    try std.testing.expectEqual(error.RaftBatchWriteOutcomeUnknown, Operations.acknowledgementFailure(error.RaftBatchWriteOutcomeUnknown));
    try std.testing.expectEqual(error.DecisionConflict, Operations.acknowledgementFailure(error.InvalidParticipant));
    for ([_]bool{ false, true }) |committed| {
        for ([_]anyerror{ error.Timeout, error.CatalogRoutingSnapshotTimeout, error.DeadlineExceeded }) |err|
            try std.testing.expectEqual(error.DeadlineExceeded, Operations.resolutionFailure(err, committed));
        for ([_]anyerror{ error.ReadUnavailable, error.PreDispatchDecisionAdmissionUnavailable, error.StorageOwnerAdmissionPending }) |err|
            try std.testing.expectEqual(error.StorageReadTemporarilyUnavailable, Operations.resolutionFailure(err, committed));
        try std.testing.expectEqual(error.RaftBatchWriteOutcomeUnknown, Operations.resolutionFailure(error.RaftBatchWriteOutcomeUnknown, committed));
        try std.testing.expectEqual(error.Internal, Operations.resolutionFailure(error.UnexpectedHttpStatus, committed));
    }
}

pub const Operations = struct {
    reads: ?table_reads.TableReadSource,
    shard_db_adapter: ?metadata_mod.ShardDbAdapter,
    writes: ?table_writes.TableWriteSource = null,
    shard_ops: ?raft_mod.ShardOperationAdapter = null,
    batch_validator: ?BatchValidator = null,
    reject_unrouted_batch: bool = false,
    txn_validator: ?TxnValidator = null,
    repair_cancellation_lookup: ?RepairCancellationLookup = null,
    routed_raft_batch_writer: ?RoutedRaftBatchWriter = null,
    graph_upload_journal_readiness: ?GraphUploadJournalReadiness = null,
    sql_lock_validator: ?struct {
        ptr: *anyopaque,
        check: *const fn (*anyopaque, std.mem.Allocator, operation.RequestContext, u64, []const u8, @import("antfly_local_sources").storage_pessimistic_lock_control.Command) anyerror!@import("antfly_local_sources").storage_pessimistic_lock_control.Command,
    } = null,

    fn routedReads(
        self: Operations,
        alloc: std.mem.Allocator,
        request: operation.RequestContext,
        group_id: u64,
    ) Error!table_reads.TableReadSource {
        var reads = self.reads orelse return error.NotFound;
        reads.bindCatalogRouteFenceJson(alloc, request.catalog_route_fence_json, group_id, request.deadline_ns, request.cancellation) catch |err| switch (err) {
            error.UnsupportedCatalogRouteFence => return error.Unsupported,
            else => return error.InvalidArgument,
        };
        if (reads.route_fence) |*fence| {
            // An empty wire binding preserves the caller's captured clock.
            if (request.catalog_route_fence_json.len != 0) fence.admission_deadline_io = request.deadline_io;
            // Only trusted ingress can set this field after verifying the
            // body-bound native read grant; route JSON always omits it.
            if (fence.route.execution == .native_local) if (request.sql_relation_owner) |owner| {
                fence.route.execution.native_local.requireConnectionOwner(owner) catch return error.SqlTemporaryRelationNotOwned;
                fence.admission_sql_relation_owner = owner;
            };
        }
        return reads;
    }

    fn mapCommonReadError(err: anyerror) ?Error {
        if (@import("antfly_local_sources").api_query_response.permissionFailure(err)) return error.Forbidden;
        if (@import("external_transaction_errors.zig").classify(err)) |reason| return reason;
        if (storage_descriptor_errors.isPressure(err)) return error.StorageReadTemporarilyUnavailable;
        if (@import("relational_row_errors.zig").classify(err)) |reason| return reason;
        if (@import("relational_integrity_errors.zig").classify(err)) |reason| return reason;
        return switch (err) {
            error.Timeout,
            error.DeadlineExceeded,
            error.CatalogRoutingSnapshotTimeout,
            => error.DeadlineExceeded,
            error.Cancelled, error.Canceled => error.Canceled,
            error.TopologyChanged => error.TopologyChanged,
            error.IdentityReadGenerationChanged => error.IdentityReadGenerationChanged,
            error.IndexGenerationMismatch => error.IndexGenerationMismatch,
            error.CapacityUnavailable => error.CapacityUnavailable,
            error.IndexRebuilding => error.IndexRebuilding,
            error.EnrichmentRetryInProgress => error.EnrichmentRetryInProgress,
            error.MetricNotReady => error.MetricNotReady,
            error.MetricStale => error.MetricStale,
            error.IncompletePublishedSnapshot => error.IncompletePublishedSnapshot,
            error.GenerationTransitionActive => error.GenerationTransitionActive,
            error.DocIdentityNamespaceMismatch => error.DocIdentityNamespaceMismatch,
            error.DocumentArtifactPublicationFailed => error.DocumentArtifactPublicationFailed,
            // Reads share the same leadership admission as point lookup. Do
            // not turn a leader election/routing race into an opaque 500 at
            // the internal scan boundary.
            error.NotLeader,
            error.LeaderUnavailable,
            error.GroupLeaderUnavailable,
            error.UnknownGroup,
            error.ReadUnavailable,
            => error.GroupLeaderUnavailable,
            // A cold owner can change after the routing or visibility fence,
            // including during the descriptor refresh. Retry the whole read
            // so the next attempt establishes a fresh quorum and index cut.
            error.StorageBusy,
            error.WriterLocked,
            error.LsmRootWriterAlreadyOpen,
            error.ResidentDbRetryRequired,
            error.StorageOwnerAdmissionPending,
            error.StorageKernelOwnerStaleDescriptor,
            error.ConcurrencyUnavailable,
            error.ResourceTemporarilyUnavailable,
            // Routed group-local reads can already have normalized a
            // leadership, read-index or transport interruption.
            error.DistributedQueryUnavailable,
            error.StorageReadTemporarilyUnavailable,
            => error.StorageReadTemporarilyUnavailable,
            // A bounded Raft quorum/apply wait is a retryable availability
            // outcome, independent of the caller's request deadline. Preserve
            // its identity so remote and local reads have the same contract.
            error.ReadIndexTimeout => error.ReadIndexTimeout,
            // A superseded standby role proves neither absence nor a
            // change of leader. Fail the read under its original authority.
            error.HAReadRequiresPrimary,
            error.CatalogRoutingUnavailable,
            error.CatalogProjectionRefreshRequired,
            => error.Unavailable,
            else => null,
        };
    }

    pub fn corruptEmbeddingArtifact(
        self: Operations,
        alloc: std.mem.Allocator,
        request: operation.RequestContext,
        table_name: []const u8,
        doc_key: []const u8,
        index_name: []const u8,
    ) Error!void {
        try request.ensureActive();
        const writes = self.writes orelse return error.NotFound;
        _ = (writes.corruptEmbeddingArtifact(alloc, table_name, doc_key, index_name) catch |err| switch (err) {
            error.NotFound => return error.NotFound,
            else => return error.Internal,
        }) orelse return error.NotFound;
    }

    test "transition observation preserves owner contention and failed storage proofs" {
        const expect = std.testing.expectEqual;
        for ([_][]const u8{ "observe_split", "prepare_split_source", "observe_merge", "finalize_merge" }) |action| {
            try expect(error.GroupLeaderUnavailable, transitionFailure(1, action, error.ApplyStoreGroupRetired));
            try expect(error.GroupLeaderUnavailable, transitionFailure(1, action, error.StorageBusy));
            try expect(error.SplitSourceProjectionNotReady, transitionFailure(1, action, error.SplitSourceProjectionNotReady));
            for ([_]anyerror{ error.TransitionOperationBusy, error.ReadUnavailable, error.StorageReadTemporarilyUnavailable, error.RaftApplyWriterUnavailable }) |busy|
                try expect(error.TransitionOperationBusy, transitionFailure(1, action, busy));
            try expect(error.DeadlineExceeded, transitionFailure(1, action, error.TimedOut));
            try expect(error.TopologyChanged, transitionFailure(1, action, error.TopologyChanged));
            try expect(error.Internal, transitionFailure(1, action, error.InvalidTableTransitionFence));
        }
    }

    pub fn observeSplit(
        self: Operations,
        request: operation.RequestContext,
        group_id: u64,
        record: @import("../metadata/transition_state.zig").SplitTransitionRecord,
    ) Error!@import("../metadata/transition_state.zig").SplitObservation {
        try request.ensureActive();
        const ops = self.shard_ops orelse return error.NotFound;
        if (group_id != record.source_group_id and group_id != record.destination_group_id)
            return error.InvalidArgument;
        var observation = ops.observeSplit(record) catch |err| return transitionFailure(group_id, "observe_split", err);
        if (group_id == record.source_group_id) observation.source_local_leader = true;
        if (group_id == record.destination_group_id) observation.destination_local_leader = true;
        return observation;
    }

    pub fn observeMerge(
        self: Operations,
        request: operation.RequestContext,
        group_id: u64,
        record: @import("../metadata/transition_state.zig").MergeTransitionRecord,
    ) Error!@import("../metadata/transition_state.zig").MergeObservation {
        try request.ensureActive();
        const ops = self.shard_ops orelse return error.NotFound;
        if (group_id != record.donor_group_id and group_id != record.receiver_group_id)
            return error.InvalidArgument;
        var observation = ops.observeMerge(record) catch |err| return transitionFailure(group_id, "observe_merge", err);
        if (group_id == record.donor_group_id) observation.donor_local_leader = true;
        if (group_id == record.receiver_group_id) observation.receiver_local_leader = true;
        return observation;
    }

    pub fn executeTransition(
        self: Operations,
        request: operation.RequestContext,
        group_id: u64,
        action: @import("../metadata/domain.zig").TransitionAction,
    ) Error!void {
        try request.ensureActive();
        const ops = self.shard_ops orelse return error.NotFound;
        if (!transitionActionMatchesGroup(action, group_id)) return error.InvalidArgument;
        ops.execute(action) catch |err| return transitionFailure(group_id, @tagName(action), err);
    }

    // Both observations and mutations pin the transition owner. A split
    // generation being published can block a merge observation, and vice
    // versa. Carry the same retry class over the private RPC in either case.
    fn transitionFailure(group_id: u64, action: []const u8, err: anyerror) Error {
        switch (err) {
            error.UnknownGroup,
            error.UnknownSplitRuntime,
            error.UnknownMergeRuntime,
            error.MissingSplitRuntime,
            error.MissingMergeRuntime,
            => return error.NotFound,
            error.TopologyChanged => return error.TopologyChanged,
            error.DocIdentityNamespaceMismatch => return error.DocIdentityNamespaceMismatch,
            error.UnsupportedOperation => return error.Unsupported,
            // A source transition must capture a stable applied prefix.
            // A concurrent apply can invalidate that observation before
            // append. Keep proof failures distinct from admission pressure.
            error.ReadUnavailable,
            error.RaftApplyWriterUnavailable,
            error.StorageReadTemporarilyUnavailable,
            => return error.TransitionOperationBusy,
            error.TransitionOperationBusy,
            error.TransactionTopologyBusy,
            error.SplitSourceProjectionNotReady,
            error.SplitSourceProjectionAdvanced,
            error.DurableRootIncarnationUnavailable,
            => |retry| return retry,
            error.Canceled => return error.Canceled,
            error.TimedOut, error.DeadlineExceeded => return error.DeadlineExceeded,
            error.NotLeader,
            error.LeaderUnavailable,
            error.GroupLeaderUnavailable,
            error.MetadataSnapshotUnavailable,
            error.AutoBulkIngestBusy,
            error.ApplyStoreGroupRetired,
            error.ApplyStoreShuttingDown,
            error.BackgroundOwnerClosing,
            error.BackgroundOwnerClosed,
            error.MergeTransitionNotReady,
            error.MergeReceiverProjectionNotReady,
            error.MergeSourceProjectionNotReady,
            error.MergeSourceProjectionAdvanced,
            error.StorageOwnerAdmissionPending,
            error.StorageKernelOwnerStaleDescriptor,
            error.StorageBusy,
            => {
                std.log.debug("transition temporarily unavailable group_id={} action={s} err={s}", .{
                    group_id,
                    action,
                    @errorName(err),
                });
                return error.GroupLeaderUnavailable;
            },
            else => {
                logUnknownTransitionFailure(group_id, action, err);
                return error.Internal;
            },
        }
    }

    pub fn batch(
        self: Operations,
        alloc: std.mem.Allocator,
        request: operation.RequestContext,
        group_id: u64,
        table_name: []const u8,
        input: db_mod.types.BatchRequest,
    ) Error!batch_api.BatchResult {
        return self.batchWithRoute(alloc, request, group_id, table_name, input, null);
    }

    pub fn nativeAtomicBatch(self: Operations, alloc: std.mem.Allocator, request: operation.RequestContext, group_id: u64, table_name: []const u8, input: db_mod.types.BatchRequest, fence: metadata_api.CatalogRouteFence) Error!batch_api.BatchResult {
        if (fence.route.execution != .native_local or fence.route.group_id != group_id) return error.InvalidArgument;
        if (input.activate_range_tracking) {
            // A native marker is a strict control-only request. It consumes
            // the same verified route/OwnerGrant and never accepts row work.
            @import("antfly_local_sources").storage_range_protection.validateRequest(input) catch return error.InvalidArgument;
        } else input.requireAtomicIntentShape() catch return error.InvalidArgument;
        var checked = request;
        // Native ingress has already verified the body-bound OwnerGrant and
        // attached this process-local field. Validation and owner execution
        // must use that same authenticated connection, not the empty HTTP
        // request context. This field is never accepted from route JSON.
        if (fence.admission_sql_relation_owner) |owner| {
            if (request.sql_relation_owner) |captured| if (!captured.eql(owner)) return error.SqlTemporaryRelationNotOwned;
            checked.sql_relation_owner = owner;
        }
        return self.batchWithRoute(alloc, checked, group_id, table_name, input, fence);
    }

    fn batchWithRoute(self: Operations, alloc: std.mem.Allocator, request: operation.RequestContext, group_id: u64, table_name: []const u8, input: db_mod.types.BatchRequest, fence: ?metadata_api.CatalogRouteFence) Error!batch_api.BatchResult {
        if (input.transaction) |txn| if (txn == .resolve and txn.resolve.dag_source_acceptances.len != 0) return error.InvalidArgument;
        try request.ensureActive();
        if (self.reject_unrouted_batch and fence == null) return error.Unsupported;
        var admitted = input;
        if (input.sql_lock) |command| {
            @import("antfly_local_sources").storage_pessimistic_lock_control.validateBatch(input) catch return error.InvalidArgument;
            const validator = self.sql_lock_validator orelse return error.Unavailable;
            admitted.sql_lock = validator.check(validator.ptr, alloc, request, group_id, table_name, command) catch return error.Unavailable;
        }
        const writes = self.writes orelse return error.NotFound;
        const validator = self.batch_validator orelse return error.Unavailable;
        validator.validate(request, table_name, input.writes) catch |err| switch (err) {
            error.InvalidBatchRequest => return error.InvalidArgument,
            error.RelationalCheckViolation => return error.RelationalCheckViolation,
            error.TableNotFound => return error.NotFound,
            error.ResourceTemporarilyUnavailable, error.CatalogRoutingUnavailable, error.CatalogProjectionRefreshRequired => return error.Unavailable,
            error.CatalogRoutingSnapshotTimeout, error.Timeout, error.DeadlineExceeded => return error.DeadlineExceeded,
            error.Canceled, error.Cancelled => return error.Canceled,
            else => {
                if (@import("external_transaction_errors.zig").classify(err)) |reason| return reason;
                if (@import("relational_row_errors.zig").classify(err)) |reason| return reason;
                std.log.err("group-local Raft batch validation failed group_id={} table={s} err={s}", .{
                    group_id,
                    table_name,
                    @errorName(err),
                });
                return error.Internal;
            },
        };
        _ = ((if (fence) |captured| writes.batchGroupLocalRouted(alloc, group_id, table_name, admitted, captured) else writes.batchGroupLocal(alloc, group_id, table_name, admitted)) catch |err| switch (err) {
            error.SqlRelationOwnerChanged => return error.SqlRelationOwnerChanged,
            error.SqlTemporaryRelationNotOwned => return error.SqlTemporaryRelationNotOwned,
            error.SqlRelationRecoveryIncomplete => return error.SqlRelationRecoveryIncomplete,
            error.InvalidSqlRelationPersistence => return error.InvalidSqlRelationPersistence,
            error.OnlineMergeArtifactCatalogUncoordinated => return error.OnlineMergeArtifactCatalogUncoordinated,
            error.OnlineSourcePinPending => return error.RaftBatchWriteOutcomeUnknown,
            error.RetainedEffectsFull => return retainedBatchPressure(input),
            error.HistoryFull => return if (input.transaction == null) error.HistoryFull else retainedBatchPressure(input),
            error.InvalidBatchRequest => return error.InvalidArgument,
            error.RelationalCheckViolation => return error.RelationalCheckViolation,
            error.InvalidIntegrityTopologyFence => return error.InvalidArgument,
            error.IntegrityTopologyBusy, error.TransactionTopologyBusy, error.ConstraintRetirementInProgress => return error.Unavailable,
            error.IntegrityTopologyChanged, error.IntegrityTopologyCompleted, error.IntegrityTopologyFenceMissing, error.IntegrityCatalogChanged => return error.TopologyChanged,
            error.DocIdentityNamespaceMismatch => return error.DocIdentityNamespaceMismatch,
            error.RaftBatchWriteOutcomeUnknown => return error.RaftBatchWriteOutcomeUnknown,
            error.EnrichmentWaitCanceled => return error.EnrichmentWaitCanceled,
            error.EnrichmentWaitTimeout => return error.EnrichmentWaitTimeout,
            error.EnrichmentRetryInProgress => return error.EnrichmentRetryInProgress,
            error.EnrichmentWorkerFailed => return error.EnrichmentWorkerFailed,
            error.LeaderUnavailable, error.GroupLeaderUnavailable, error.MetadataSnapshotUnavailable, error.Unavailable => return error.GroupLeaderUnavailable,
            else => {
                if (@import("external_transaction_errors.zig").classify(err)) |reason| return reason;
                if (@import("relational_row_errors.zig").classify(err)) |reason| return reason;
                if (@import("relational_integrity_errors.zig").classify(err)) |reason| return reason;
                std.log.err("group-local Raft batch failed group_id={} table={s} err={s}", .{
                    group_id,
                    table_name,
                    @errorName(err),
                });
                return error.Internal;
            },
        }) orelse return error.NotFound;
        return .{
            .inserted = @intCast(input.writes.len),
            .deleted = @intCast(input.deletes.len),
            .transformed = @intCast(input.transforms.len),
        };
    }

    pub fn routedBatch(
        self: Operations,
        alloc: std.mem.Allocator,
        request: operation.RequestContext,
        group_id: u64,
        table_name: []const u8,
        input: db_mod.types.BatchRequest,
        forwarding: internal_batch_forwarding.Context,
    ) Error!batch_api.BatchResult {
        return self.routedBatchWithReceipt(alloc, request, group_id, table_name, input, forwarding, null);
    }

    pub fn routedBatchWithReceipt(
        self: Operations,
        alloc: std.mem.Allocator,
        request: operation.RequestContext,
        group_id: u64,
        table_name: []const u8,
        input: db_mod.types.BatchRequest,
        forwarding: internal_batch_forwarding.Context,
        receipt: ?*?metadata_api.CatalogRouteFence.DecisionReceipt,
    ) Error!batch_api.BatchResult {
        if (request.batch_submission) |submission| {
            const identity = request.batch_identity orelse return error.InvalidArgument;
            if (identity.id != submission.id or identity.windowed_incarnation != null or submission.result != null)
                return error.InvalidArgument;
        }
        if (request.batch_identity) |identity| {
            if (identity.group != group_id or identity.id == 0 or request.catalog_route_fence_json.len == 0 or
                input.sync_level != .write or !input.hasOnlyIdentifiedDocumentEffects()) return error.IdentifiedBatchUnsupported;
            if (input.commit_requires == .direct_enrichments and
                (identity.windowed_incarnation != null or request.batch_submission == null or request.batch_submission.?.intent != .rows))
                return error.IdentifiedBatchUnsupported;
        }
        if (input.transaction) |txn| if (txn == .resolve and txn.resolve.dag_source_acceptances.len != 0) {
            if (!request.internal_dag_source_resolution or request.catalog_route_fence_json.len == 0 or
                txn.resolve.external_decision_owner == null or txn.resolve.status != .committed or txn.resolve.commit_version == 0)
                return error.InvalidArgument;
        };
        try request.ensureActive();
        const validator = self.batch_validator orelse return error.Unavailable;
        validator.validate(request, table_name, input.writes) catch |err| switch (err) {
            error.InvalidBatchRequest => return error.InvalidArgument,
            error.RelationalCheckViolation => return error.RelationalCheckViolation,
            // The sender's catalog can lead this replica's projection during
            // provisioning/restart. Validation has not called the writer, so
            // preserve the explicit not-proposed availability response.
            error.TableNotFound, error.MetadataSnapshotUnavailable => return error.Unavailable,
            // Validation precedes writer admission. Preserve its explicit
            // not-proposed outcome when the catalog's bounded capacity is busy.
            error.ResourceTemporarilyUnavailable, error.CatalogRoutingUnavailable, error.CatalogProjectionRefreshRequired => return error.Unavailable,
            error.CatalogRoutingSnapshotTimeout, error.Timeout, error.DeadlineExceeded => return error.DeadlineExceeded,
            error.Canceled, error.Cancelled => return error.Canceled,
            else => {
                if (@import("external_transaction_errors.zig").classify(err)) |reason| return reason;
                if (@import("relational_row_errors.zig").classify(err)) |reason| return reason;
                std.log.err("routed batch validation failed group_id={} table={s} err={s}", .{
                    group_id,
                    table_name,
                    @errorName(err),
                });
                return error.Internal;
            },
        };
        try request.ensureActive();
        const writer = self.routed_raft_batch_writer orelse return error.Unavailable;
        var parsed_fence: ?std.json.Parsed(metadata_api.CatalogRouteFence) = null;
        defer if (parsed_fence) |*fence| fence.deinit();
        const authority: RoutedBatchAuthority = if (request.catalog_route_fence_json.len != 0) fence: {
            parsed_fence = record_reader.parseFromSlice(
                metadata_api.CatalogRouteFence,
                alloc,
                request.catalog_route_fence_json,
                .{ .ignore_unknown_fields = false },
            ) catch return error.InvalidArgument;
            parsed_fence.?.value.validate() catch return error.InvalidArgument;
            if (parsed_fence.?.value.protocol == metadata_api.CatalogRouteFence.decision_protocol and
                (input.transaction == null or input.transaction.? != .resolve)) return error.InvalidArgument;
            if (parsed_fence.?.value.route.group_id != group_id) return error.InvalidArgument;
            if (request.internal_dag_source_resolution and parsed_fence.?.value.route.execution != .replicated) return error.InvalidArgument;
            if (input.transaction) |txn| if (txn.externalOwner()) |owner| {
                const route = parsed_fence.?.value;
                if (route.statement_timeline != null and
                    (route.route.execution != .replicated or !std.meta.eql(owner.metadata_incarnation, route.metadata_incarnation orelse return error.InvalidArgument)))
                    return error.InvalidArgument;
                if (txn == .resolve and txn.resolve.replication_source_permit == null and
                    (txn.resolve.statement_time != null) != (route.statement_timeline != null and txn.resolve.status == .committed))
                    return error.InvalidArgument;
            };
            if (input.transaction) |txn| if (txn.retainedOwner() != null and txn == .resolve) {
                const route = parsed_fence.?.value;
                const ordered = route.statement_timeline != null;
                if ((ordered and route.route.execution != .replicated) or
                    (txn.resolve.statement_time != null) != (ordered and txn.resolve.status == .committed))
                    return error.InvalidArgument;
            };
            if (request.batch_identity != null and (parsed_fence.?.value.route.execution != .replicated or
                parsed_fence.?.value.protocol == metadata_api.CatalogRouteFence.decision_protocol)) return error.InvalidArgument;
            parsed_fence.?.value.admission_deadline_ns = request.deadline_ns;
            parsed_fence.?.value.admission_deadline_io = request.deadline_io;
            parsed_fence.?.value.admission_cancellation = request.cancellation;
            if (input.transaction) |txn| {
                if (txn == .resolve and txn.resolve.status == .committed and input.sync_level == .write and
                    txn.resolve.external_decision_owner == null) parsed_fence.?.value.admission_decision = receipt;
            }
            break :fence .{ .catalog = parsed_fence.?.value };
        } else if (input.sql_lock != null) lock: {
            @import("antfly_local_sources").storage_pessimistic_lock_control.validateBatch(input) catch return error.InvalidArgument;
            if (input.sql_lock.?.admission.binding.namespace.group != group_id) return error.InvalidArgument;
            break :lock .transaction;
        } else if (input.merge_source_transition != null) rollback: {
            // Authenticated private cleanup only. The replicated donor state
            // remains responsible for matching this transition and receiver;
            // neither prepare/finalize nor bundled effects gain this authority.
            try validatePrivateMergeSourceRollback(group_id, input);
            break :rollback .relational_topology;
        } else if (input.online_source) |control| source: {
            @import("antfly_local_sources").storage_db_online_source_contract.validateRequest(input) catch return error.InvalidArgument;
            if (control.scope().fence.owner_group_id != group_id) return error.InvalidArgument;
            // Source retention uses the same private exact-owner authority as
            // topology lifecycle commands; it never grants public row writes.
            break :source .relational_topology;
        } else if (input.transaction) |transaction| transaction: {
            if (transaction == .resolve and transaction.resolve.statement_time != null) return error.InvalidArgument;
            // A transaction may be forwarded after the originating replica
            // validated its catalog epoch. Require every pre-decision command
            // to carry that epoch, and require the coordinator's participant
            // set to name this exact table/group. Later resolution/recovery
            // records intentionally omit the epoch so topology changes cannot
            // strand prepared intents.
            switch (transaction) {
                .begin => |begin| {
                    if (begin.topology_epoch == 0) return error.InvalidArgument;
                    var names_destination = false;
                    for (begin.participants) |participant| {
                        const ref = distributed_txn.parseParticipantRef(participant) orelse
                            return error.InvalidArgument;
                        if (ref.group_id == group_id and std.mem.eql(u8, ref.table_name, table_name))
                            names_destination = true;
                    }
                    if (!names_destination) return error.InvalidArgument;
                },
                .prepare => |prepare| if (prepare.topology_epoch == 0)
                    return error.InvalidArgument,
                .resolve => |resolve| if (resolve.status == .pending)
                    return error.InvalidArgument,
                .acknowledge => |ack| distributed_txn.validateAcknowledgementMany(.{
                    .txn_id = ack.txn_id,
                    .participants = &.{ack.participant},
                    .external_decision_owner = ack.external_decision_owner,
                    .restore_staging_scope = input.restore_staging_scope,
                    .restore_staging_plan_id = input.restore_staging_plan_id,
                }) catch return error.InvalidArgument,
                .acknowledge_many => |ack| distributed_txn.validateAcknowledgementMany(.{
                    .txn_id = ack.txn_id,
                    .participants = ack.participants,
                    .external_decision_owner = ack.external_decision_owner,
                    .restore_staging_scope = input.restore_staging_scope,
                    .restore_staging_plan_id = input.restore_staging_plan_id,
                }) catch return error.InvalidArgument,
                .publish_completion => |publication| if (publication.completion_owner.group_id != group_id) return error.InvalidArgument,
                .cleanup => {},
            }
            break :transaction .transaction;
        } else if (input.relational_topology) |control| topology: {
            if (control.fence.owner_group_id != group_id or control.fence.namespace.table_id == 0 or input.transaction != null or input.writes.len != 0 or input.deletes.len != 0 or input.transforms.len != 0 or input.predicates.len != 0 or input.graph_writes.len != 0 or input.graph_deletes.len != 0) return error.InvalidArgument;
            break :topology .relational_topology;
        } else if (input.split_replication) |split_replication| split: {
            // Publicly routed writes always carry a catalog fence. Split
            // replication is different: its destination is intentionally not
            // catalog-visible yet, and the replicated transition identity is
            // the authority checked by every destination replica. Admit only
            // that self-identifying internal batch shape without a fence.
            if (split_replication.transition_id == 0 or
                split_replication.attempt_epoch == 0 or
                split_replication.source_group_id == 0 or
                split_replication.destination_group_id != group_id or
                split_replication.source_group_id == group_id or
                input.merge_replication != null)
            {
                return error.InvalidArgument;
            }
            break :split .split_replication;
        } else if (input.merge_replication) |merge_replication| merge: {
            // Merge copy/checkpoint batches have the same private authority
            // shape as split replication: the receiver is not necessarily a
            // catalog-routable public write target while the transition is in
            // flight. Carry and validate its exact destination identity on
            // every forwarded command instead of requiring a catalog fence.
            if (merge_replication.transition_id == 0 or
                merge_replication.donor_group_id == 0 or
                merge_replication.receiver_group_id != group_id or
                merge_replication.donor_group_id == group_id or
                merge_replication.identity_namespace.table_id == 0 or
                merge_replication.identity_namespace.shard_id == 0 or
                merge_replication.identity_namespace.range_id == 0 or
                input.split_checkpoint != null or
                input.split_replication != null or
                input.split_transition != null or
                input.merge_source_transition != null or
                input.transaction != null or
                input.transforms.len != 0 or
                input.predicates.len != 0 or
                input.graph_writes.len != 0 or
                input.graph_deletes.len != 0)
            {
                return error.InvalidArgument;
            }
            if (input.merge_checkpoint) |checkpoint| {
                if (checkpoint.transition_id != merge_replication.transition_id or
                    checkpoint.donor_group_id != merge_replication.donor_group_id or
                    checkpoint.receiver_group_id != merge_replication.receiver_group_id)
                {
                    return error.InvalidArgument;
                }
            }
            break :merge .merge_replication;
        } else return error.Unavailable;
        _ = (writer.write(alloc, authority, group_id, table_name, input, forwarding, request) catch |err| switch (err) {
            error.OnlineMergeArtifactCatalogUncoordinated => return error.OnlineMergeArtifactCatalogUncoordinated,
            error.OnlineSourcePinPending => return error.RaftBatchWriteOutcomeUnknown,
            error.RetainedEffectsFull => return retainedBatchPressure(input),
            // The owner prepares direct producers before proposing the
            // batch. Preserve the same validation response as local dispatch.
            error.InvalidBatchRequest, error.CommitRequirementFailed, error.CommitRequirementTooLarge => return error.InvalidArgument,
            error.UnsupportedCommitRequirement => return error.UnsupportedCommitRequirement,
            // The direct packet is frozen before submission. A generic storage
            // observation failure carries no such guarantee.
            error.CommitRequirementUnavailable => return if (input.commit_requires == .direct_enrichments) error.CommitRequirementUnavailable else error.RaftBatchWriteOutcomeUnknown,
            error.RelationalCheckViolation => return error.RelationalCheckViolation,
            error.HistoryFull => return if (input.transaction == null) error.HistoryFull else retainedBatchPressure(input),
            // Only the backup begin preflight proves that the owner
            // declined before ordering the freeze. Keep other failures ambiguous.
            error.ApplicationDecoderUnavailable => {
                const control = input.relational_topology orelse return error.Internal;
                if (control.fence.role != .backup_snapshot or control.action != .begin) return error.Internal;
                return error.BackupDecoderUnavailable;
            },
            error.DecisionNotProposed => return error.DecisionNotProposed,
            error.InvalidIntegrityTopologyFence => return error.InvalidArgument,
            error.IntegrityTopologyBusy, error.TransactionTopologyBusy, error.ConstraintRetirementInProgress => return error.Unavailable,
            error.IntegrityTopologyChanged, error.IntegrityTopologyCompleted, error.IntegrityTopologyFenceMissing, error.IntegrityCatalogChanged => return error.TopologyChanged,
            error.TopologyChanged => return error.TopologyChanged,
            error.CatalogRoutingSnapshotTimeout, error.Timeout, error.DeadlineExceeded => return error.DeadlineExceeded,
            error.Canceled, error.Cancelled => return error.Canceled,
            error.CatalogRoutingUnavailable, error.CatalogProjectionRefreshRequired => return error.Unavailable,
            // A fenced or cold-reopening owner can reject ordinary writer
            // admission before proposal. Accepted-but-unconfirmed apply is
            // separately OutcomeUnknown. This is retryable availability,
            // not an internal defect or a proven conflict.
            error.StorageReadTemporarilyUnavailable => return error.Unavailable,
            error.DocIdentityNamespaceMismatch => return error.DocIdentityNamespaceMismatch,
            error.IdentifiedBatchUnsupported => return error.IdentifiedBatchUnsupported,
            error.RequestConflict => return error.RequestConflict,
            error.VersionConflict => return if (request.batch_submission != null) error.VersionConflict else error.Internal,
            error.IntentConflict => return if (request.batch_submission != null) error.IntentConflict else error.Internal,
            error.GraphConstraintNotReady => return error.GraphConstraintNotReady,
            error.RequestExpired => return error.RequestExpired,
            error.RequestFromFuture => return error.RequestFromFuture,
            error.WrongRequestScope => return error.WrongRequestScope,
            error.RaftBatchWriteOutcomeUnknown => return error.RaftBatchWriteOutcomeUnknown,
            error.EnrichmentWaitCanceled => return error.EnrichmentWaitCanceled,
            error.EnrichmentWaitTimeout => return error.EnrichmentWaitTimeout,
            error.EnrichmentRetryInProgress => return error.EnrichmentRetryInProgress,
            error.EnrichmentWorkerFailed => return error.EnrichmentWorkerFailed,
            error.LeaderUnavailable, error.GroupLeaderUnavailable, error.MetadataSnapshotUnavailable, error.Unavailable => return error.GroupLeaderUnavailable,
            else => {
                if (@import("external_transaction_errors.zig").classify(err)) |reason| return reason;
                if (@import("source_transaction_errors.zig").classify(err)) |reason| return reason;
                if (@import("relational_row_errors.zig").classify(err)) |reason| return reason;
                if (@import("relational_integrity_errors.zig").classify(err)) |reason| return reason;
                if (@import("dag_errors.zig").classify(err)) |reason| return reason;
                std.log.err("routed batch failed group_id={} table={s} err={s}", .{
                    group_id,
                    table_name,
                    @errorName(err),
                });
                return error.Internal;
            },
        }) orelse return error.NotFound;
        return .{
            .inserted = @intCast(input.writes.len),
            .deleted = @intCast(input.deletes.len),
            .transformed = @intCast(input.transforms.len),
        };
    }

    pub fn txnBegin(self: Operations, alloc: std.mem.Allocator, request: operation.RequestContext, group_id: u64, table_name: []const u8, input: distributed_txn.TxnBeginRequest) Error!void {
        try ensurePreDecisionRequestActive(request);
        if (input.route_fence) |fence| {
            if (fence.route.group_id != group_id or fence.topology_epoch != input.topology_epoch) return error.TopologyChanged;
        }
        const writes = self.writes orelse return error.NotFound;
        const supports_pre_decision_context =
            writes.vtable.txn_begin_group_local_with_pre_decision_context != null;
        _ = (writes.txnBeginGroupLocalWithPreDecisionContext(alloc, group_id, table_name, input.txn_id, input.begin_timestamp, input.topology_epoch, input.retain_terminal, input.participants, .{
            .external_decision_owner = input.external_decision_owner,
            .sql_locks = input.sql_locks,
            .route_fence = input.route_fence,
            .source_producer = input.source_producer,
            .restore_staging_scope = input.restore_staging_scope,
            .restore_staging_plan_id = input.restore_staging_plan_id,
            .deadline_ns = request.deadline_ns,
            .deadline_io = request.deadline_io,
            .cancellation = request.cancellation,
        }) catch |err| switch (distributed_txn.preDecisionCallbackError(err, supports_pre_decision_context)) {
            error.RetainedEffectsFull, error.HistoryFull => return error.RetainedEffectsFull,
            error.OnlineSourcePinPending => return error.TransactionPreDecisionOutcomeUnknown,
            // A raw storage refusal does not certify non-delivery. Use
            // the same unmarked 503 as a PREPARE callback failure.
            error.StorageReadTemporarilyUnavailable => return error.StorageReadTemporarilyUnavailable,
            error.InvalidBatchRequest => return error.InvalidArgument,
            error.RelationalCheckViolation => return error.RelationalCheckViolation,
            error.Canceled, error.Cancelled => return error.Canceled,
            error.Timeout, error.DeadlineExceeded, error.RaftBatchWriteOutcomeUnknown => return error.TransactionPreDecisionOutcomeUnknown,
            error.PreDecisionDeadlineExceeded => {
                if (!supports_pre_decision_context or request.deadline_ns == null)
                    return error.TransactionPreDecisionOutcomeUnknown;
                return error.PreDecisionDeadlineExceeded;
            },
            error.DecisionConflict => return error.DecisionConflict,
            error.TopologyChanged => return error.TopologyChanged,
            error.DocIdentityNamespaceMismatch => return error.DocIdentityNamespaceMismatch,
            error.UnsupportedOperation => return error.Unsupported,
            error.UnknownGroup, error.TxnNotFound => return error.NotFound,
            // Only pre-dispatch refusals can carry the HTTP not-proposed
            // marker. A lost outcome above must remain ambiguous.
            error.LeaderUnavailable,
            error.GroupLeaderUnavailable,
            error.MetadataSnapshotUnavailable,
            error.NotLeader,
            error.CatalogRoutingSnapshotTimeout,
            => return error.GroupLeaderUnavailable,
            else => {
                if (@import("external_transaction_errors.zig").classify(err)) |reason| return reason;
                if (@import("source_transaction_errors.zig").classify(err)) |reason| return reason;
                if (@import("relational_integrity_errors.zig").classify(err)) |reason| return reason;
                return error.Internal;
            },
        }) orelse return error.NotFound;
    }

    pub fn txnPrepare(self: Operations, alloc: std.mem.Allocator, request: operation.RequestContext, group_id: u64, table_name: []const u8, input: distributed_txn.TxnPrepareRequest) Error!void {
        try ensurePreDecisionRequestActive(request);
        if ((input.req.range_guards.len != 0 or input.req.dag_domains.len != 0) and input.route_fence == null) return error.InvalidArgument;
        if (input.route_fence) |fence| {
            if (fence.route.group_id != group_id or fence.topology_epoch != input.topology_epoch) return error.TopologyChanged;
        }
        const writes = self.writes orelse return error.NotFound;
        const supports_pre_decision_context =
            writes.vtable.txn_prepare_group_local_with_pre_decision_context != null;
        // Hidden restore owners are absent from public schema metadata. The
        // writer validates the exact durable owner capability before admission;
        // native prepare still validates every command against its own catalog.
        // Phase-two activation cannot acquire new effects or user authority.
        // The native transaction manager validates its already stored owner;
        // a new schema/user-vote projection would incorrectly require a live
        // TEMP connection after an immutable decision has been admitted.
        if (input.req.restore_staging_scope == null and input.req.asBatch(input.txn_id, input.topology_epoch).externalActivationOwner() == null) {
            const validator = self.txn_validator orelse return error.Unavailable;
            validator.validate(request, table_name, input.req.writes) catch |err| switch (err) {
                error.InvalidBatchRequest => return error.InvalidArgument,
                error.RelationalCheckViolation => return error.RelationalCheckViolation,
                error.StorageReadTemporarilyUnavailable => return error.StorageReadTemporarilyUnavailable,
                error.TableNotFound => return error.NotFound,
                error.ResourceTemporarilyUnavailable, error.CatalogRoutingUnavailable, error.CatalogProjectionRefreshRequired => return error.Unavailable,
                error.CatalogRoutingSnapshotTimeout, error.Timeout, error.DeadlineExceeded => return error.PreDecisionDeadlineExceeded,
                error.Canceled, error.Cancelled => return error.Canceled,
                else => {
                    if (@import("external_transaction_errors.zig").classify(err)) |reason| return reason;
                    if (@import("source_transaction_errors.zig").classify(err)) |reason| return reason;
                    if (@import("relational_row_errors.zig").classify(err)) |reason| return reason;
                    if (txn_prepare_diagnostic_gate.admit(platform_time.monotonicNs()))
                        std.log.warn("transaction prepare failed phase=validation group_id={d} err={s}", .{ group_id, @errorName(err) });
                    return error.Internal;
                },
            };
        }
        try ensurePreDecisionRequestActive(request);
        _ = (writes.txnPrepareGroupLocalWithPreDecisionContext(alloc, group_id, table_name, input.txn_id, input.topology_epoch, input.req, .{
            .route_fence = input.route_fence,
            .deadline_ns = request.deadline_ns,
            .deadline_io = request.deadline_io,
            .cancellation = request.cancellation,
        }) catch |err| switch (distributed_txn.preDecisionCallbackError(err, supports_pre_decision_context)) {
            error.RetainedEffectsFull, error.HistoryFull => return error.RetainedEffectsFull,
            error.OnlineSourcePinPending => return error.TransactionPreDecisionOutcomeUnknown,
            error.TransactionTooLarge => return error.TransactionTooLarge,
            error.InvalidBatchRequest => return error.InvalidArgument,
            error.RelationalCheckViolation => return error.RelationalCheckViolation,
            error.StorageReadTemporarilyUnavailable => return error.StorageReadTemporarilyUnavailable,
            error.Canceled, error.Cancelled => return error.Canceled,
            error.Timeout, error.DeadlineExceeded, error.RaftBatchWriteOutcomeUnknown => return error.TransactionPreDecisionOutcomeUnknown,
            error.PreDecisionDeadlineExceeded => {
                if (!supports_pre_decision_context or request.deadline_ns == null)
                    return error.TransactionPreDecisionOutcomeUnknown;
                return error.PreDecisionDeadlineExceeded;
            },
            error.TopologyChanged => return error.TopologyChanged,
            error.VersionConflict => return error.VersionConflict,
            error.IntentConflict => return error.IntentConflict,
            error.DocIdentityNamespaceMismatch => return error.DocIdentityNamespaceMismatch,
            error.UnsupportedOperation => return error.Unsupported,
            error.UnknownGroup, error.TxnNotFound => return error.NotFound,
            // Same pre-dispatch contract as BEGIN.
            error.LeaderUnavailable,
            error.GroupLeaderUnavailable,
            error.MetadataSnapshotUnavailable,
            error.NotLeader,
            error.CatalogRoutingSnapshotTimeout,
            => return error.GroupLeaderUnavailable,
            else => {
                if (@import("source_transaction_errors.zig").classify(err)) |reason| return reason;
                // One registry drives Raft terminal results and participant
                // transport; adding a lifecycle fence must not silently turn
                // its recoverable typed rejection into an HTTP 500.
                if (@import("dag_errors.zig").classify(err)) |reason| return reason;
                if (@import("external_transaction_errors.zig").classify(err)) |reason| return reason;
                if (@import("relational_row_errors.zig").classify(err)) |reason| return reason;
                if (@import("external_transaction_errors.zig").classify(err)) |reason| return reason;
                if (@import("relational_integrity_errors.zig").classify(err)) |reason| return reason;
                if (txn_prepare_diagnostic_gate.admit(platform_time.monotonicNs()))
                    std.log.warn("transaction prepare failed phase=participant group_id={d} err={s}", .{ group_id, @errorName(err) });
                return error.Internal;
            },
        }) orelse return error.NotFound;
    }

    fn resolutionFailure(err: anyerror, committed: bool) Error {
        if (@import("antfly_local_sources").api_query_response.permissionFailure(err)) return error.Forbidden;
        // The caller cannot tell which hop failed or whether the decision
        // was already durable. Require a status proof before resubmission.
        if (write_outcome.isPeerConnectionFailure(err)) return error.RaftBatchWriteOutcomeUnknown;
        return switch (err) {
            error.OnlineSourcePinPending => error.EnrichmentRetryInProgress,
            error.RetainedEffectsFull, error.HistoryFull => if (committed) error.EnrichmentRetryInProgress else error.Unavailable,
            error.DecisionNotProposed => error.DecisionNotProposed,
            error.DecisionConflict => error.DecisionConflict,
            error.TopologyChanged => error.TopologyChanged,
            error.DocIdentityNamespaceMismatch => error.DocIdentityNamespaceMismatch,
            error.EnrichmentWaitCanceled => error.EnrichmentWaitCanceled,
            error.EnrichmentWaitTimeout => error.EnrichmentWaitTimeout,
            error.EnrichmentRetryInProgress => error.EnrichmentRetryInProgress,
            error.EnrichmentWorkerFailed => error.EnrichmentWorkerFailed,
            error.LeaderUnavailable, error.NotLeader, error.GroupLeaderUnavailable => error.GroupLeaderUnavailable,
            error.DeadlineExceeded, error.Timeout, error.CatalogRoutingSnapshotTimeout => error.DeadlineExceeded,
            error.Canceled, error.Cancelled => error.Canceled,
            // Only failed admission is rediscoverable. The mounted writer
            // distinguishes a proposal with an uncertain result explicitly.
            error.ReadUnavailable,
            error.RaftApplyWriterUnavailable,
            error.StorageReadTemporarilyUnavailable,
            error.StorageOwnerAdmissionPending,
            error.PreDispatchDecisionAdmissionUnavailable,
            error.QuorumUnavailable,
            => error.StorageReadTemporarilyUnavailable,
            error.RaftBatchWriteOutcomeUnknown => error.RaftBatchWriteOutcomeUnknown,
            error.UnsupportedOperation => error.Unsupported,
            error.UnknownGroup, error.TxnNotFound => error.NotFound,
            else => @import("external_transaction_errors.zig").classify(err) orelse error.Internal,
        };
    }

    // The receiver owns the clock. Convert the executor budget once and
    // clamp it to any earlier in-process limit before entering the catalog.
    fn boundedContext(request: operation.RequestContext, local_limit: ?u64) Error!operation.RequestContext {
        var ctx = try request.platformDeadline();
        if (local_limit) |limit| {
            ctx.deadline_ns = @min(ctx.deadline_ns orelse limit, limit);
            try ctx.ensureDeadlineActive();
        }
        return ctx;
    }

    // Terminal delivery may still perform remote routing and statement
    // observations. Intersect local limits on the receiving request clock.
    fn terminalContext(request: operation.RequestContext, input: anytype) Error!operation.RequestContext {
        const Budget = @import("antfly_local_sources").api_routing_budget.RoutingBudget;
        var ctx = request;
        const clock = Budget{ .io = request.deadline_io };
        if (clock.deadlineFrom(.{ .deadline_ns = input.admission_deadline_ns, .io = input.admission_deadline_io })) |limit|
            ctx.deadline_ns = @min(ctx.deadline_ns orelse limit, limit);
        try ctx.ensureActive();
        return ctx;
    }

    pub fn txnResolve(self: Operations, alloc: std.mem.Allocator, request: operation.RequestContext, group_id: u64, table_name: []const u8, input: distributed_txn.TxnResolveRequest) Error!void {
        const ctx = try terminalContext(request, input);
        const writes = self.writes orelse return error.NotFound;
        var bounded = input;
        bounded.admission_deadline_ns = ctx.deadline_ns;
        bounded.admission_deadline_io = ctx.deadline_io;
        _ = (distributed_txn.resolveGroupLocalWithRequest(writes, alloc, group_id, table_name, bounded, ctx.deadlineCancellation()) catch |err| {
            const mapped = resolutionFailure(err, input.status == .committed);
            if ((mapped == error.Internal or mapped == error.DeadlineExceeded or mapped == error.RaftBatchWriteOutcomeUnknown) and diagnosticDue(&next_resolution_log_ns))
                std.log.warn("transaction resolution failed group_id={} sync_level={s} status={s} err={s} mapped={s}", .{ group_id, @tagName(input.sync_level), @tagName(input.status), @errorName(err), @errorName(mapped) });
            return mapped;
        }) orelse return error.NotFound;
    }

    pub fn txnStatus(self: Operations, alloc: std.mem.Allocator, request: operation.RequestContext, group_id: u64, table_name: []const u8, txn_id: db_mod.types.TxnId) Error!db_mod.types.TxnStatus {
        return self.txnStatusWithRequest(alloc, request, group_id, table_name, .{ .txn_id = txn_id });
    }

    pub fn txnStatusWithRequest(self: Operations, alloc: std.mem.Allocator, request: operation.RequestContext, group_id: u64, table_name: []const u8, input: distributed_txn.TxnStatusRequest) Error!db_mod.types.TxnStatus {
        // HTTP deadlines use the ingress Io awake clock. The authoritative
        // status port accepts only platform monotonic timestamps.
        const ctx = try request.platformDeadline();
        const writes = self.writes orelse return error.NotFound;
        const status = if (input.restore_staging_scope != null or input.restore_staging_plan_id != null or input.route_fence != null)
            writes.txnStatusGroupLocalWithRequest(alloc, group_id, table_name, input, ctx)
        else if (ctx.deadline_ns) |deadline_ns|
            writes.txnStatusGroupAuthoritativeLocalUntil(alloc, group_id, table_name, input.txn_id, deadline_ns)
        else
            writes.txnStatusGroupAuthoritativeLocal(alloc, group_id, table_name, input.txn_id);
        return (status catch |err| switch (err) {
            error.InvalidTxnRequest, error.RestoreStagingScopeChanged => return error.InvalidArgument,
            error.DocIdentityNamespaceMismatch => return error.DocIdentityNamespaceMismatch,
            error.LeaderUnavailable,
            error.NotLeader,
            error.Timeout,
            error.DeadlineAwareTxnStatusUnsupported,
            => return error.GroupLeaderUnavailable,
            error.ReadUnavailable, error.RaftApplyWriterUnavailable, error.StorageOwnerAdmissionPending, error.StorageReadTemporarilyUnavailable => return error.StorageReadTemporarilyUnavailable,
            error.DeadlineExceeded, error.CatalogRoutingSnapshotTimeout => return error.DeadlineExceeded,
            error.Canceled, error.Cancelled => return error.Canceled,
            error.UnsupportedOperation => return error.Unsupported,
            error.UnknownGroup, error.TxnNotFound => return error.NotFound,
            else => {
                // A status probe is read-only, even if its response was lost.
                if (write_outcome.isPeerConnectionFailure(err)) return error.StorageReadTemporarilyUnavailable;
                return if (@import("antfly_local_sources").api_query_response.permissionFailure(err)) error.Forbidden else error.Internal;
            },
        }) orelse error.NotFound;
    }

    fn acknowledgementFailure(err: anyerror) Error {
        return switch (err) {
            error.InvalidTxnRequest, error.RestoreStagingScopeChanged => error.InvalidArgument,
            error.InvalidParticipant => error.DecisionConflict,
            else => resolutionFailure(err, false),
        };
    }

    pub fn txnAcknowledge(self: Operations, alloc: std.mem.Allocator, request: operation.RequestContext, group_id: u64, table_name: []const u8, input: distributed_txn.TxnAcknowledgeRequest) Error!void {
        const ctx = try terminalContext(request, input);
        var bounded = input;
        bounded.admission_deadline_ns = ctx.deadline_ns;
        bounded.admission_deadline_io = ctx.deadline_io;
        const writes = self.writes orelse return error.NotFound;
        _ = (distributed_txn.acknowledgeGroupLocalWithRequest(writes, alloc, group_id, table_name, bounded, ctx.deadlineCancellation()) catch |err|
            return acknowledgementFailure(err)) orelse return error.NotFound;
    }

    pub fn txnAcknowledgeMany(self: Operations, alloc: std.mem.Allocator, request: operation.RequestContext, group_id: u64, table_name: []const u8, input: distributed_txn.TxnAcknowledgeManyRequest) Error!void {
        const ctx = try terminalContext(request, input);
        var bounded = input;
        bounded.admission_deadline_ns = ctx.deadline_ns;
        bounded.admission_deadline_io = ctx.deadline_io;
        const writes = self.writes orelse return error.NotFound;
        _ = (distributed_txn.acknowledgeManyGroupLocalWithRequest(writes, alloc, group_id, table_name, bounded, ctx.deadlineCancellation()) catch |err|
            return acknowledgementFailure(err)) orelse return error.NotFound;
    }

    pub fn updateDocumentArtifactChildRangePlacement(
        self: Operations,
        alloc: std.mem.Allocator,
        request: operation.RequestContext,
        group_id: u64,
        table_name: []const u8,
        doc_key: []const u8,
        artifact_name: []const u8,
        update: db_mod.types.DocumentArtifactChildRangePlacementUpdate,
    ) Error!void {
        try request.ensureActive();
        const writes = self.writes orelse return error.NotFound;
        const handled = (writes.updateDocumentArtifactChildRangePlacementGroupLocal(
            alloc,
            group_id,
            table_name,
            doc_key,
            artifact_name,
            update,
        ) catch |err| switch (err) {
            error.InvalidBatchRequest, error.InvalidArgument => return error.InvalidArgument,
            error.DocIdentityNamespaceMismatch => return error.DocIdentityNamespaceMismatch,
            error.UnsupportedOperation => return error.Unsupported,
            error.UnknownGroup, error.TableNotFound, error.NotFound => return error.NotFound,
            else => return error.Internal,
        }) orelse return error.NotFound;
        if (!handled) return error.NotFound;
    }

    pub fn applyDocumentArtifactChildRangeBatch(
        self: Operations,
        alloc: std.mem.Allocator,
        request: operation.RequestContext,
        group_id: u64,
        table_name: []const u8,
        doc_key: []const u8,
        artifact_name: []const u8,
        child_batch: db_mod.DocumentArtifactChildRangeApplyBatch,
    ) Error!u64 {
        try request.ensureActive();
        try validateDocumentArtifactChildRangeBatchScope(alloc, doc_key, artifact_name, child_batch);
        const writes = self.writes orelse return error.NotFound;
        return (writes.applyDocumentArtifactChildRangeBatchGroupLocal(
            alloc,
            group_id,
            table_name,
            doc_key,
            artifact_name,
            child_batch,
        ) catch |err| switch (err) {
            error.InvalidBatchRequest, error.InvalidArgument => return error.InvalidArgument,
            error.DocIdentityNamespaceMismatch => return error.DocIdentityNamespaceMismatch,
            error.UnsupportedOperation => return error.Unsupported,
            error.UnknownGroup, error.TableNotFound, error.NotFound => return error.NotFound,
            else => return error.Internal,
        }) orelse error.NotFound;
    }

    pub fn reprocessDocumentArtifact(
        self: Operations,
        alloc: std.mem.Allocator,
        request: operation.RequestContext,
        group_id: u64,
        table_name: []const u8,
        doc_key: []const u8,
        artifact_name: []const u8,
    ) Error!db_mod.types.DocumentArtifactReprocessAcceptance {
        try request.ensureActive();
        const writes = self.writes orelse return error.NotFound;
        const handled = (writes.reprocessDocumentArtifactGroupLocal(
            alloc,
            group_id,
            table_name,
            doc_key,
            artifact_name,
        ) catch |err| switch (err) {
            error.InvalidBatchRequest, error.InvalidArgument => return error.InvalidArgument,
            error.ArtifactReplayNotSubmitted => return error.ArtifactReplayNotSubmitted,
            error.ArtifactPublicationPending => return error.ArtifactPublicationPending,
            error.DocIdentityNamespaceMismatch => return error.DocIdentityNamespaceMismatch,
            error.UnsupportedOperation => return error.Unsupported,
            error.UnknownGroup, error.TableNotFound, error.NotFound => return error.NotFound,
            else => {
                std.log.warn("internal artifact replay failed group_id={d} err={s}", .{ group_id, @errorName(err) });
                return error.Internal;
            },
        }) orelse return error.NotFound;
        if (!handled.handled) return error.NotFound;
        return handled;
    }

    /// The returned result owns its nested allocations and must be deinitialized
    /// with the same allocator by the caller.
    pub fn reprocessDocumentArtifactRange(
        self: Operations,
        alloc: std.mem.Allocator,
        request: operation.RequestContext,
        group_id: u64,
        table_name: []const u8,
        artifact_name: []const u8,
        input: db_mod.types.DocumentArtifactTableReprocessRequest,
    ) Error!db_mod.types.DocumentArtifactTableReprocessResult {
        try request.ensureActive();
        const writes = self.writes orelse return error.NotFound;
        return (writes.reprocessDocumentArtifactRangeGroupLocal(
            alloc,
            group_id,
            table_name,
            artifact_name,
            input,
        ) catch |err| switch (err) {
            error.InvalidBatchRequest, error.InvalidArgument => return error.InvalidArgument,
            error.ArtifactPublicationPending => return error.ArtifactPublicationPending,
            error.DocIdentityNamespaceMismatch => return error.DocIdentityNamespaceMismatch,
            error.UnsupportedOperation => return error.Unsupported,
            error.UnknownGroup, error.TableNotFound, error.NotFound => return error.NotFound,
            else => {
                std.log.warn("internal artifact replay failed group_id={d} err={s}", .{ group_id, @errorName(err) });
                return error.Internal;
            },
        }) orelse error.NotFound;
    }

    /// The returned result owns its nested allocations and must be deinitialized
    /// with the same allocator by the caller.
    pub fn listArtifactRepairIssues(
        self: Operations,
        alloc: std.mem.Allocator,
        request: operation.RequestContext,
        group_id: u64,
        table_name: []const u8,
        input: db_mod.types.ArtifactRepairListRequest,
    ) Error!db_mod.types.ArtifactRepairListResult {
        try request.ensureActive();
        const writes = self.writes orelse return error.NotFound;
        return (writes.listArtifactRepairIssuesGroupLocal(alloc, group_id, table_name, input) catch |err| switch (err) {
            error.InvalidArgument => return error.InvalidArgument,
            error.DocIdentityNamespaceMismatch => return error.DocIdentityNamespaceMismatch,
            error.UnsupportedOperation => return error.Unsupported,
            error.UnknownGroup, error.TableNotFound, error.NotFound => return error.NotFound,
            else => return error.Internal,
        }) orelse error.NotFound;
    }

    /// The returned result owns its nested allocations and must be deinitialized
    /// with the same allocator by the caller.
    pub fn repairArtifactIssues(
        self: Operations,
        alloc: std.mem.Allocator,
        request: operation.RequestContext,
        group_id: u64,
        table_name: []const u8,
        input: db_mod.types.ArtifactRepairRunRequest,
    ) Error!db_mod.types.ArtifactRepairResult {
        try request.ensureActive();
        const writes = self.writes orelse return error.NotFound;
        var probe: RepairCancelProbe = undefined;
        var options: db_mod.types.ArtifactRepairRunOptions = .{};
        if (input.repair_job_id != null or input.repair_attempt_id != null) {
            const job_id = input.repair_job_id orelse return error.InvalidRepairCancelToken;
            const attempt_id = input.repair_attempt_id orelse return error.InvalidRepairCancelToken;
            probe = .{
                .alloc = alloc,
                .lookup = self.repair_cancellation_lookup orelse return error.Unavailable,
                .table_name = table_name,
                .job_id = job_id,
                .attempt_id = attempt_id,
                .base_uri = input.repair_cancel_base_uri,
            };
            options.cancel_check = .{ .ptr = &probe, .is_requested = RepairCancelProbe.check };
        }
        return (writes.repairArtifactIssuesGroupLocalControlled(alloc, group_id, table_name, input, options) catch |err| switch (err) {
            error.Canceled => return error.RepairCanceled,
            error.InvalidArgument => return error.InvalidArgument,
            error.DocIdentityNamespaceMismatch => return error.DocIdentityNamespaceMismatch,
            error.UnsupportedOperation => return error.Unsupported,
            error.UnknownGroup, error.TableNotFound, error.NotFound => return error.NotFound,
            else => return error.Internal,
        }) orelse error.NotFound;
    }

    fn transitionActionMatchesGroup(action: @import("../metadata/domain.zig").TransitionAction, group_id: u64) bool {
        return switch (action) {
            .none => group_id == 0,
            .prepare_split_source => |op| group_id == op.source_group_id,
            .start_split_source => |op| group_id == op.source_group_id,
            .bootstrap_split_destination => |op| group_id == op.source_group_id or group_id == op.destination_group_id,
            .catch_up_split_destination => |op| group_id == op.source_group_id or group_id == op.destination_group_id,
            .finalize_split_source => |op| group_id == op.source_group_id,
            .rollback_split => |op| group_id == op.source_group_id,
            .accept_merge_receiver => |op| group_id == op.donor_group_id,
            .catch_up_merge_receiver => |op| group_id == op.donor_group_id,
            .finalize_merge => |op| group_id == op.donor_group_id,
            .rollback_merge => |op| group_id == op.donor_group_id,
        };
    }

    pub fn lookup(
        self: Operations,
        alloc: std.mem.Allocator,
        request: operation.RequestContext,
        input: LookupInput,
    ) Error!table_reads.LookupResponse {
        try request.ensureActive();
        if (input.options.relational_topology_json.len != 0) {
            const dag_activation = @import("antfly_local_sources").storage_db_dag_activation_contract;
            const max_topology_bytes = if (dag_activation.isLookupControl(input.options.relational_topology_json)) dag_activation.max_lookup_control_bytes else 4096;
            if (input.options.relational_topology_json.len > max_topology_bytes) return error.InvalidArgument;
            const Probe = struct { transition_id: ?u64 = null, mode: ?[]const u8 = null };
            var probe = record_reader.parseFromSlice(Probe, alloc, input.options.relational_topology_json, .{ .ignore_unknown_fields = true }) catch return error.InvalidArgument;
            defer probe.deinit();
            if (probe.value.mode) |mode| {
                if (dag_activation.isLookupMode(mode)) {
                    if (!dag_activation.isLookupControl(input.options.relational_topology_json) or
                        input.key.len != 0 or input.consistency != .read_index or input.options.restore_staging_scope != null or
                        input.options.restore_staging_plan_id != null or input.options.include_primary_digest or
                        input.options.fields.len != 0 or input.options.relational_integrity_catalog or
                        input.options.relational_integrity_action or input.options.relational_integrity_jobs_json.len != 0 or
                        input.options.group_source_query_json.len != 0 or input.options.relational_index_status_json.len != 0 or
                        input.options.relational_activation_json.len != 0 or probe.value.transition_id != null) return error.InvalidArgument;
                    if (std.mem.eql(u8, mode, "dag_upload_journal_readiness")) {
                        if (input.options.sql_lock_query_json.len != 0 or input.options.include_json_null_fields) return error.InvalidArgument;
                        const parsed = record_reader.parseFromSlice(UploadJournalReadiness, alloc, input.options.relational_topology_json, .{}) catch return error.InvalidArgument;
                        defer parsed.deinit();
                        const reads = try self.routedReads(alloc, request, input.group_id);
                        const fence = reads.route_fence orelse return error.InvalidArgument;
                        if (fence.route.execution != .replicated) return error.InvalidArgument;
                        const readiness = self.graph_upload_journal_readiness orelse return error.Unsupported;
                        const ready = readiness.check(readiness.ptr, alloc, request, input.table_name, fence, parsed.value.role) catch |err|
                            return mapLookupError(err);
                        return .{ .json = std.json.Stringify.valueAlloc(alloc, ready, .{}) catch return error.Internal, .version = 0 };
                    }
                }
            }
            if (probe.value.mode) |mode| if (std.mem.eql(u8, mode, "online_source_status")) {
                const StatusRequest = struct { mode: enum { online_source_status }, scope: @import("antfly_local_sources").storage_db_online_source_contract.Scope };
                var scoped = record_reader.parseFromSlice(StatusRequest, alloc, input.options.relational_topology_json, .{}) catch return error.InvalidArgument;
                defer scoped.deinit();
                scoped.value.scope.validate() catch return error.InvalidArgument;
                if (scoped.value.scope.fence.owner_group_id != input.group_id or input.consistency != .read_index or
                    input.key.len != 0 or input.options.restore_staging_scope != null) return error.InvalidArgument;
            };
            if (probe.value.mode) |mode| if (std.mem.eql(u8, mode, "generation_handoff_install") or std.mem.eql(u8, mode, "generation_handoff_identity")) {
                // This private receipt is looked up after cutover, when the
                // fresh hidden owner intentionally has no public route fence.
                // Do not generalize the exception to other hidden reads.
                try validateHandoffReceiptLookup(input, request);
            };
            if (probe.value.transition_id != null) {
                if (input.key.len != 0 or input.consistency != .read_index or input.options.restore_staging_scope != null or
                    input.options.include_primary_digest or input.options.include_json_null_fields or input.options.relational_integrity_catalog or input.options.relational_integrity_action or
                    input.options.relational_integrity_jobs_json.len != 0 or input.options.sql_lock_query_json.len != 0 or input.options.group_source_query_json.len != 0 or input.options.relational_index_status_json.len != 0 or input.options.relational_activation_json.len != 0 or input.options.fields.len != 0) return error.InvalidArgument;
                var scoped = record_reader.parseFromSlice(@import("../raft/shard_ops.zig").TopologyReadRequest, alloc, input.options.relational_topology_json, .{}) catch return error.InvalidArgument;
                defer scoped.deinit();
                const ops = self.shard_ops orelse return error.NotFound;
                const Deadline = struct {
                    context: operation.RequestContext,
                    fn canceled(ptr: *const anyopaque) bool {
                        const deadline_context: *const @This() = @ptrCast(@alignCast(ptr));
                        return deadline_context.context.isCancellationRequested();
                    }
                };
                const deadline: Deadline = .{ .context = request };
                const json = ops.topologyRead(alloc, input.group_id, input.table_name, scoped.value, .{ .ptr = &deadline, .is_cancelled_fn = Deadline.canceled }) catch |err| {
                    try request.ensureActive();
                    const mapped = switch (err) {
                        error.IntegrityTopologyBusy, error.TransactionTopologyBusy => error.StorageReadTemporarilyUnavailable,
                        else => mapLookupError(err),
                    };
                    if (mapped == error.Internal) {
                        if (diagnosticDue(&next_unknown_topology_read_log_ns))
                            std.log.warn("private topology read failed group_id={} mode={s} err={s}", .{ input.group_id, @tagName(scoped.value.mode), @errorName(err) });
                    }
                    return mapped;
                };
                errdefer alloc.free(json);
                try request.ensureActive();
                return .{ .json = json, .version = 0 };
            }
        }
        const reads = try self.routedReads(alloc, request, input.group_id);
        var options = input.options;
        options.execution_deadline_ns = request.deadline_ns;
        options.execution_io = request.deadline_io;
        options.cancellation = request.cancellation;
        const result = reads.lookupGroupLocal(
            alloc,
            input.group_id,
            input.table_name,
            input.key,
            options,
            input.consistency,
        ) catch |err| {
            if (@import("antfly_local_sources").storage_db_dag_activation_contract.isLookupControl(options.relational_topology_json)) {
                if (@import("dag_errors.zig").classify(err)) |reason| return reason;
            }
            return mapLookupError(err);
        };
        if (result) |value| return value;
        try request.ensureActive();
        if (input.consistency == .read_index and reads.route_fence != null and reads.strict_read_index_absence) return error.AuthoritativeLookupMissing;
        return error.NotFound;
    }

    /// The returned manifest owns its nested allocations and must be
    /// deinitialized with the same allocator by the caller.
    pub fn documentArtifactManifest(
        self: Operations,
        alloc: std.mem.Allocator,
        request: operation.RequestContext,
        group_id: u64,
        table_name: []const u8,
        doc_key: []const u8,
        artifact_name: []const u8,
    ) Error!db_mod.types.DocumentArtifactManifest {
        const control = try request.platformDeadline();
        const reads = try self.routedReads(alloc, request, group_id);
        return (reads.documentArtifactManifestGroupLocalControlled(alloc, group_id, table_name, doc_key, artifact_name, .read_index, .{ .execution_deadline_ns = control.deadline_ns, .cancellation = control.cancellation }) catch |err| {
            if (mapCommonReadError(err)) |mapped| return mapped;
            return switch (err) {
                error.ResourceBudgetExceeded => error.ResourceBudgetExceeded,
                error.UnknownGroup, error.TableNotFound, error.NotFound => error.NotFound,
                else => error.Internal,
            };
        }) orelse error.NotFound;
    }

    /// The returned list owns its nested allocations and must be
    /// deinitialized with the same allocator by the caller.
    pub fn documentArtifactManifests(
        self: Operations,
        alloc: std.mem.Allocator,
        request: operation.RequestContext,
        group_id: u64,
        table_name: []const u8,
        doc_key: []const u8,
    ) Error!db_mod.types.DocumentArtifactManifestList {
        const control = try request.platformDeadline();
        const reads = try self.routedReads(alloc, control, group_id);
        return (reads.documentArtifactManifestsGroupLocalControlled(alloc, group_id, table_name, doc_key, .read_index, .{
            .execution_deadline_ns = control.deadline_ns,
            .cancellation = if (control.cancellation.ptr != null) control.cancellation else null,
        }) catch |err| {
            if (mapCommonReadError(err)) |mapped| return mapped;
            return switch (err) {
                error.UnknownGroup, error.TableNotFound, error.NotFound => error.NotFound,
                else => error.Internal,
            };
        }) orelse error.NotFound;
    }

    /// The returned NDJSON response is owned by `alloc`.
    pub fn scan(
        self: Operations,
        alloc: std.mem.Allocator,
        request: operation.RequestContext,
        group_id: u64,
        table_name: []const u8,
        from: []const u8,
        to: []const u8,
        options: db_mod.types.ScanOptions,
    ) Error!table_reads.ScanResponse {
        try request.ensureActive();
        const reads = try self.routedReads(alloc, request, group_id);
        return (reads.scanGroupLocal(alloc, group_id, table_name, from, to, options, .read_index) catch |err|
            return mapCommonReadError(err) orelse error.Internal) orelse error.NotFound;
    }

    /// Stream group-local NDJSON with transport backpressure. The source starts
    /// the sink only after route/table admission succeeds, so callers can still
    /// return a normal error response for a missing table.
    pub fn scanStream(
        self: Operations,
        alloc: std.mem.Allocator,
        request: operation.RequestContext,
        group_id: u64,
        table_name: []const u8,
        from: []const u8,
        to: []const u8,
        options: db_mod.types.ScanOptions,
        sink: table_reads.ScanStreamSink,
    ) Error!bool {
        try request.ensureActive();
        const reads = try self.routedReads(alloc, request, group_id);
        return reads.scanGroupLocalStream(alloc, group_id, table_name, from, to, options, .read_index, sink) catch |err|
            return mapCommonReadError(err) orelse error.Internal;
    }

    const AdmissionCancellation = @import("antfly_local_sources").api_routing_budget.AdmissionCancellation;

    // Typed callers may omit a catalog fence. Keep both the ingress and
    // execution controls alive through the synchronous worker callback.
    fn bindReadContext(request: operation.RequestContext, input: anytype, pair: *AdmissionCancellation) Error!operation.RequestContext {
        pair.* = .{ .request = request.cancellation, .admission = input.cancellation orelse .none };
        var combined = request;
        combined.cancellation = pair.token();
        const ctx = try boundedContext(combined, input.execution_deadline_ns);
        input.execution_deadline_ns = ctx.deadline_ns;
        input.cancellation = if (ctx.cancellation.ptr != null) ctx.cancellation else null;
        return ctx;
    }

    fn finishGroupRead(comptime Reply: type, alloc: std.mem.Allocator, request: operation.RequestContext, result: ?Reply) Error!Reply {
        var owned = result;
        errdefer if (owned) |*response| response.deinit(alloc);
        try request.ensureActive();
        return owned orelse error.NotFound;
    }

    /// Execute a schema-routed group-local query. The returned response owns
    /// its JSON buffer and must be deinitialized with `alloc`.
    pub fn query(
        self: Operations,
        alloc: std.mem.Allocator,
        request: operation.RequestContext,
        group_id: u64,
        table_name: []const u8,
        input: db_mod.types.SearchRequest,
    ) Error!query_api.QueryResponse {
        var pair: AdmissionCancellation = undefined;
        var controlled = input;
        const ctx = try bindReadContext(request, &controlled, &pair);
        const reads = try self.routedReads(alloc, ctx, group_id);
        const result = reads.queryGroupLocal(alloc, group_id, table_name, controlled, .read_index) catch |err| {
            if (mapCommonReadError(err)) |mapped| return mapped;
            return switch (err) {
                error.HierarchyCursorStale => error.HierarchyCursorStale,
                error.UnsupportedHierarchyGrouping => error.UnsupportedHierarchyGrouping,
                error.UnsupportedQueryRequest => error.UnsupportedQueryRequest,
                error.ValueSearchLimitExceeded => error.ValueSearchLimitExceeded,
                error.ValueSearchRequiresScan => error.ValueSearchRequiresScan,
                error.InvalidQueryRequest, error.InvalidArgument, error.IndexNotFound => error.InvalidArgument,
                error.UnknownGroup, error.TableNotFound => error.NotFound,
                else => {
                    if (comptime @import("builtin").mode == .debug)
                        std.log.debug("internal group query failed group={d} err={s}", .{ group_id, @errorName(err) });
                    return error.Internal;
                },
            };
        };
        return finishGroupRead(query_api.QueryResponse, alloc, ctx, result);
    }

    /// Execute a schema-routed group-local query preflight. The returned
    /// summary owns its nested allocations and must be deinitialized with
    /// `alloc`.
    pub fn queryPreflight(
        self: Operations,
        alloc: std.mem.Allocator,
        request: operation.RequestContext,
        group_id: u64,
        table_name: []const u8,
        input: db_mod.types.SearchRequest,
        max_work: u32,
    ) Error!runtime_preflight.RuntimePreflightSummary {
        var pair: AdmissionCancellation = undefined;
        var controlled = input;
        const ctx = try bindReadContext(request, &controlled, &pair);
        const reads = try self.routedReads(alloc, ctx, group_id);
        const result = reads.preflightQueryGroupLocal(alloc, group_id, table_name, controlled, .read_index, max_work) catch |err| {
            if (mapCommonReadError(err)) |mapped| return mapped;
            return switch (err) {
                error.InvalidQueryRequest, error.UnsupportedQueryRequest, error.InvalidArgument, error.IndexNotFound => error.InvalidArgument,
                error.UnknownGroup, error.TableNotFound => error.NotFound,
                else => error.Internal,
            };
        };
        return finishGroupRead(runtime_preflight.RuntimePreflightSummary, alloc, ctx, result);
    }

    fn graphRead(
        self: Operations,
        alloc: std.mem.Allocator,
        request: operation.RequestContext,
        group_id: u64,
        table_name: []const u8,
        input: anytype,
        comptime Response: type,
        comptime dispatch: anytype,
    ) Error!Response {
        // Wire requests carry a transport timeout. In-process calls may
        // also supply an earlier execution deadline or a separate lease.
        var pair: AdmissionCancellation = undefined;
        var controlled = input;
        if (distributed_graph.executionDeadlineFromTimeoutMs(input.timeout_ms)) |deadline|
            controlled.execution_deadline_ns = @min(input.execution_deadline_ns orelse deadline, deadline);
        const ctx = try bindReadContext(request, &controlled, &pair);
        const reads = try self.routedReads(alloc, ctx, group_id);
        const result = dispatch(reads, alloc, group_id, table_name, controlled, .read_index) catch |err| {
            if (mapCommonReadError(err)) |mapped| return mapped;
            return switch (err) {
                error.InvalidQueryRequest, error.UnsupportedQueryRequest, error.InvalidArgument, error.IndexNotFound => error.InvalidArgument,
                error.GraphExploredEdgesBudgetExceeded => error.GraphExploredEdgesBudgetExceeded,
                error.GraphExploredEdgeBytesBudgetExceeded => error.GraphExploredEdgeBytesBudgetExceeded,
                error.UnknownGroup, error.TableNotFound => error.NotFound,
                else => error.Internal,
            };
        };
        return finishGroupRead(Response, alloc, ctx, result);
    }

    pub fn graphExpand(self: Operations, alloc: std.mem.Allocator, request: operation.RequestContext, group_id: u64, table_name: []const u8, input: distributed_graph.GraphExpandRequest) Error!distributed_graph.GraphExpandResponse {
        return self.graphRead(alloc, request, group_id, table_name, input, distributed_graph.GraphExpandResponse, table_reads.TableReadSource.graphExpandGroupLocal);
    }

    pub fn graphHydrate(self: Operations, alloc: std.mem.Allocator, request: operation.RequestContext, group_id: u64, table_name: []const u8, input: distributed_graph.GraphHydrateRequest) Error!distributed_graph.GraphHydrateResponse {
        return self.graphRead(alloc, request, group_id, table_name, input, distributed_graph.GraphHydrateResponse, table_reads.TableReadSource.graphHydrateGroupLocal);
    }

    pub fn graphEdges(self: Operations, alloc: std.mem.Allocator, request: operation.RequestContext, group_id: u64, table_name: []const u8, input: distributed_graph.GraphEdgesRequest) Error!distributed_graph.GraphEdgesResponse {
        return self.graphRead(alloc, request, group_id, table_name, input, distributed_graph.GraphEdgesResponse, table_reads.TableReadSource.graphEdgesGroupLocal);
    }

    pub fn textStats(self: Operations, alloc: std.mem.Allocator, request: operation.RequestContext, group_id: u64, table_name: []const u8, body: []const u8) Error!query_api.QueryResponse {
        try request.ensureActive();
        const reads = try self.routedReads(alloc, request, group_id);
        const result = reads.textStatsGroupLocal(alloc, group_id, table_name, body) catch |err| {
            if (mapCommonReadError(err)) |mapped| return mapped;
            return switch (err) {
                error.InvalidQueryRequest, error.UnsupportedQueryRequest => error.InvalidArgument,
                error.TableNotFound, error.UnknownGroup => error.NotFound,
                else => error.Internal,
            };
        };
        return finishGroupRead(query_api.QueryResponse, alloc, request, result);
    }

    pub fn algebraicPartials(self: Operations, alloc: std.mem.Allocator, request: operation.RequestContext, group_id: u64, table_name: []const u8, body: []const u8) (Error || error{OutOfMemory})!query_api.QueryResponse {
        try request.ensureActive();
        const reads = try self.routedReads(alloc, request, group_id);
        const result = reads.requireAlgebraicPartialsGroupLocal(alloc, group_id, table_name, body) catch |err| {
            if (err == error.TableNotFound) try request.ensureActive();
            if (mapCommonReadError(err)) |mapped| return mapped;
            return switch (err) {
                error.InvalidQueryRequest => error.InvalidArgument,
                error.HllCardinalityUnavailable, error.UnsupportedQueryRequest => error.Unsupported,
                error.OutOfMemory => error.OutOfMemory,
                error.QueryCandidateBudgetExceeded, error.AlgebraicResultBucketLimit => error.QueryCandidateBudgetExceeded,
                error.TableNotFound, error.UnknownGroup => error.NotFound,
                else => error.Internal,
            };
        };
        return finishGroupRead(query_api.QueryResponse, alloc, request, result);
    }

    /// The returned key, when present, is owned by `alloc`.
    pub fn medianKey(
        self: Operations,
        alloc: std.mem.Allocator,
        request: operation.RequestContext,
        group_id: u64,
    ) Error!?[]u8 {
        try request.ensureActive();
        const adapter = self.shard_db_adapter orelse return error.NotFound;
        return adapter.fetchMedianKey(alloc, group_id) catch |err| switch (err) {
            error.UnknownGroup => error.NotFound,
            error.UnsupportedOperation => error.Unsupported,
            else => mapCommonReadError(err) orelse error.Internal,
        };
    }

    pub fn acceptIndexTarget(
        self: Operations,
        alloc: std.mem.Allocator,
        request: operation.RequestContext,
        group_id: u64,
        target: metadata_mod.IndexActivationTarget,
    ) Error!metadata_mod.IndexActivationProgress {
        try request.ensureActive();
        if (target.group_id != group_id or target.table_name.len == 0 or
            target.index_name.len == 0 or target.indexes_json.len == 0)
            return error.InvalidArgument;
        const adapter = self.shard_db_adapter orelse return error.NotFound;
        return adapter.activateIndex(alloc, target) catch |err| switch (err) {
            error.UnknownGroup => return error.NotFound,
            error.InvalidIndexActivationTarget => return .{
                .state = .action_required,
                .error_code = .invalid_target,
            },
            error.IndexActivationTargetConflict, error.ConflictingIndexActivationTarget => return .{
                .state = .action_required,
                .error_code = .conflicting_target,
            },
            error.UnsupportedOperation => return .{
                .state = .action_required,
                .error_code = .unsupported,
            },
            // The route and resident projection can change between dispatch
            // and admission. Keep the exact activation target retryable.
            error.GroupLeaderUnavailable, error.NotLeader, error.LeaderUnavailable => return error.GroupLeaderUnavailable,
            error.StaleIndexActivationTarget => return .{ .state = .stale },
            error.OutOfMemory,
            error.ResourceBudgetExceeded,
            error.ConcurrencyUnavailable,
            error.BackgroundOwnerClosing,
            error.RuntimeStatusPublicationFenced,
            error.StorageOwnerAdmissionPending,
            error.StorageReadTemporarilyUnavailable,
            error.StorageKernelOwnerTransitionRequired,
            error.StorageKernelOwnerUnavailable,
            error.StorageBusy,
            error.GenerationTransitionActive,
            error.CatalogRoutingUnavailable,
            error.CatalogProjectionRefreshRequired,
            error.MetadataSnapshotHeadMismatch,
            error.CatalogRoutingSnapshotTimeout,
            => return error.Unavailable,
            else => {
                std.log.warn("index activation admission failed group_id={d} err={s}", .{ group_id, @errorName(err) });
                return .{ .state = .action_required, .error_code = .internal };
            },
        };
    }
};

fn mapLookupError(err: anyerror) Error {
    return Operations.mapCommonReadError(err) orelse switch (err) {
        error.ResourceBudgetExceeded, error.GroupedSourceBaselinePending => error.StorageReadTemporarilyUnavailable,
        error.TableNotFound, error.NotFound => error.NotFound,
        else => error.Internal,
    };
}

fn ensurePreDecisionRequestActive(request: operation.RequestContext) Error!void {
    request.ensureActive() catch |err| switch (err) {
        error.Canceled => return error.Canceled,
        // This check runs before a participant callback can admit a mutation,
        // so it is safe to give the deadline failure a stronger identity.
        error.DeadlineExceeded => return error.PreDecisionDeadlineExceeded,
        else => return error.Internal,
    };
}

const RepairCancelProbe = struct {
    alloc: std.mem.Allocator,
    lookup: RepairCancellationLookup,
    table_name: []const u8,
    job_id: u64,
    attempt_id: u64,
    base_uri: ?[]const u8,
    cached_requested: bool = false,
    last_check_ns: u64 = 0,

    fn check(ptr: *anyopaque) bool {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        if (self.cached_requested) return true;
        const now_ns = platform_time.monotonicNs();
        if (self.last_check_ns != 0 and now_ns -| self.last_check_ns < 100 * std.time.ns_per_ms) return false;
        self.last_check_ns = now_ns;
        const requested = self.lookup.isRequested(self.alloc, self.table_name, self.job_id, self.attempt_id, self.base_uri) catch return false;
        self.cached_requested = requested;
        return requested;
    }
};

const DocumentArtifactChildKeyPrefixes = struct {
    unit: []u8,
    chunk: []u8,

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        alloc.free(self.unit);
        alloc.free(self.chunk);
        self.* = undefined;
    }
};

fn documentArtifactChildKeyPrefixesAlloc(alloc: std.mem.Allocator, doc_key: []const u8, artifact_name: []const u8) !DocumentArtifactChildKeyPrefixes {
    var unit = std.ArrayListUnmanaged(u8).empty;
    errdefer unit.deinit(alloc);
    try internal_keys.appendDocumentPrefix(&unit, alloc, doc_key);
    try unit.append(alloc, internal_keys.artifact_kind);
    try internal_keys.appendEncodedComponent(&unit, alloc, "asset");
    try internal_keys.appendEncodedComponent(&unit, alloc, artifact_name);
    try unit.append(alloc, internal_keys.document_unit_record_kind);

    var chunk = std.ArrayListUnmanaged(u8).empty;
    errdefer chunk.deinit(alloc);
    try internal_keys.appendDocumentPrefix(&chunk, alloc, doc_key);
    try chunk.append(alloc, internal_keys.artifact_kind);
    try internal_keys.appendEncodedComponent(&chunk, alloc, "chunk");
    try internal_keys.appendEncodedComponent(&chunk, alloc, artifact_name);
    try chunk.append(alloc, internal_keys.document_unit_record_kind);

    const owned_unit = try unit.toOwnedSlice(alloc);
    errdefer alloc.free(owned_unit);
    return .{ .unit = owned_unit, .chunk = try chunk.toOwnedSlice(alloc) };
}

fn validateDocumentArtifactChildRangeBatchScope(
    alloc: std.mem.Allocator,
    doc_key: []const u8,
    artifact_name: []const u8,
    child_batch: db_mod.DocumentArtifactChildRangeApplyBatch,
) Error!void {
    var prefixes = documentArtifactChildKeyPrefixesAlloc(alloc, doc_key, artifact_name) catch return error.Internal;
    defer prefixes.deinit(alloc);
    const matches = struct {
        fn call(p: DocumentArtifactChildKeyPrefixes, key: []const u8) bool {
            return std.mem.startsWith(u8, key, p.unit) or std.mem.startsWith(u8, key, p.chunk);
        }
    }.call;
    for (child_batch.artifact_writes) |write| if (!matches(prefixes, write.key)) return error.InvalidArgument;
    for (child_batch.artifact_delete_keys) |key| if (!matches(prefixes, key)) return error.InvalidArgument;
    for (child_batch.documents) |doc| if (!matches(prefixes, doc.key)) return error.InvalidArgument;
    for (child_batch.dense_embeddings) |embedding| if (embedding.artifact_key) |key| {
        if (!matches(prefixes, key)) return error.InvalidArgument;
    };
    for (child_batch.sparse_embeddings) |embedding| if (embedding.artifact_key) |key| {
        if (!matches(prefixes, key)) return error.InvalidArgument;
    };
}

pub const consumer_tests = consumerTests();
fn consumerTests() type {
    if (!@import("builtin").is_test) return struct {};
    const test_owner_root = @import("antfly_source_root");
    if (@hasDecl(test_owner_root, "implementation_tests_only") and test_owner_root.implementation_tests_only) return struct {};
    const Suite = struct {
        test "distributed txn internal operations preserve every semantic participant rejection" {
            const Source = struct {
                failure: anyerror,
                validation_failure: ?anyerror = null,
                fn batch(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db_mod.types.BatchRequest) anyerror!?void {
                    return error.UnexpectedTestCall;
                }
                fn prepare(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId, _: u64, _: db_mod.types.TransactionIntentRequest) anyerror!?void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    return self.failure;
                }
                pub fn validate(ptr: *anyopaque, _: operation.RequestContext, _: []const u8, _: []const db_mod.types.TransactionWrite) anyerror!void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    if (self.validation_failure) |failure| return failure;
                }
            };
            var source = Source{ .failure = error.UnexpectedTestCall };
            const operations = Operations{
                .reads = null,
                .shard_db_adapter = null,
                .writes = .{ .ptr = &source, .vtable = &.{ .batch = Source.batch, .txn_prepare_group_local = Source.prepare } },
                .txn_validator = .{ .ptr = &source, .validate_fn = Source.validate },
            };
            const errors = @import("relational_integrity_errors.zig");
            inline for (@typeInfo(errors.Error).error_set.error_names.?) |field| {
                source.failure = @field(errors.Error, field);
                try std.testing.expectError(source.failure, operations.txnPrepare(std.testing.allocator, .{}, 7, "rows", .{ .txn_id = @splat(7), .req = .{} }));
            }
            source.failure = error.StorageReadTemporarilyUnavailable;
            try std.testing.expectError(source.failure, operations.txnPrepare(std.testing.allocator, .{}, 7, "rows", .{ .txn_id = @splat(7), .req = .{} }));
            const execution_errors = @import("antfly_local_sources").schema_relational_expression_errors.Error || @import("relational_row_errors.zig").PolicyError;
            inline for (@typeInfo(execution_errors).error_set.error_names.?) |field| {
                source.failure = @field(execution_errors, field);
                try std.testing.expectError(source.failure, operations.txnPrepare(std.testing.allocator, .{}, 7, "rows", .{ .txn_id = @splat(7), .req = .{} }));
            }
            source.validation_failure = error.RelationalCheckViolation;
            try std.testing.expectError(error.RelationalCheckViolation, operations.txnPrepare(std.testing.allocator, .{}, 7, "rows", .{ .txn_id = @splat(7), .req = .{} }));
        }

        test "internal transaction operations preserve pre-decision leader unavailability" {
            const Source = struct {
                fn iface() table_writes.TableWriteSource {
                    return .{
                        .ptr = undefined,
                        .vtable = &.{
                            .batch = batch,
                            .txn_begin_group_local = txnBegin,
                            .txn_prepare_group_local = txnPrepare,
                        },
                    };
                }

                fn batch(
                    _: *anyopaque,
                    _: std.mem.Allocator,
                    _: []const u8,
                    _: db_mod.types.BatchRequest,
                ) anyerror!?void {
                    return null;
                }

                fn txnBegin(
                    _: *anyopaque,
                    _: std.mem.Allocator,
                    _: u64,
                    _: []const u8,
                    _: db_mod.types.TxnId,
                    _: u64,
                    _: u64,
                    _: bool,
                    _: []const []const u8,
                ) anyerror!?void {
                    return error.LeaderUnavailable;
                }

                fn txnPrepare(
                    _: *anyopaque,
                    _: std.mem.Allocator,
                    _: u64,
                    _: []const u8,
                    _: db_mod.types.TxnId,
                    _: u64,
                    _: db_mod.types.TransactionIntentRequest,
                ) anyerror!?void {
                    return error.MetadataSnapshotUnavailable;
                }
            };

            const LegacyDeadlineSource = struct {
                fn iface() table_writes.TableWriteSource {
                    return .{
                        .ptr = undefined,
                        .vtable = &.{
                            .batch = batch,
                            .txn_begin_group_local = txnBegin,
                            .txn_prepare_group_local = txnPrepare,
                        },
                    };
                }

                fn batch(
                    _: *anyopaque,
                    _: std.mem.Allocator,
                    _: []const u8,
                    _: db_mod.types.BatchRequest,
                ) anyerror!?void {
                    return null;
                }

                fn txnBegin(
                    _: *anyopaque,
                    _: std.mem.Allocator,
                    _: u64,
                    _: []const u8,
                    _: db_mod.types.TxnId,
                    _: u64,
                    _: u64,
                    _: bool,
                    _: []const []const u8,
                ) anyerror!?void {
                    return error.DeadlineExceeded;
                }

                fn txnPrepare(
                    _: *anyopaque,
                    _: std.mem.Allocator,
                    _: u64,
                    _: []const u8,
                    _: db_mod.types.TxnId,
                    _: u64,
                    _: db_mod.types.TransactionIntentRequest,
                ) anyerror!?void {
                    return error.Timeout;
                }
            };

            const ContextDeadlineSource = struct {
                failure: anyerror,

                fn iface(self: *@This()) table_writes.TableWriteSource {
                    return .{
                        .ptr = self,
                        .vtable = &.{
                            .batch = batch,
                            .txn_begin_group_local_with_pre_decision_context = txnBegin,
                            .txn_prepare_group_local_with_pre_decision_context = txnPrepare,
                        },
                    };
                }

                fn batch(
                    _: *anyopaque,
                    _: std.mem.Allocator,
                    _: []const u8,
                    _: db_mod.types.BatchRequest,
                ) anyerror!?void {
                    return null;
                }

                fn txnBegin(
                    ptr: *anyopaque,
                    _: std.mem.Allocator,
                    _: u64,
                    _: []const u8,
                    _: db_mod.types.TxnId,
                    _: u64,
                    _: u64,
                    _: bool,
                    _: []const []const u8,
                    _: distributed_txn.PreDecisionContext,
                ) anyerror!?void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    return self.failure;
                }

                fn txnPrepare(
                    ptr: *anyopaque,
                    _: std.mem.Allocator,
                    _: u64,
                    _: []const u8,
                    _: db_mod.types.TxnId,
                    _: u64,
                    _: db_mod.types.TransactionIntentRequest,
                    _: distributed_txn.PreDecisionContext,
                ) anyerror!?void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    return self.failure;
                }
            };

            const Validator = struct {
                pub fn validate(_: *anyopaque, _: operation.RequestContext, _: []const u8, _: []const db_mod.types.TransactionWrite) anyerror!void {}
            };

            const operations = Operations{
                .reads = null,
                .shard_db_adapter = null,
                .writes = Source.iface(),
                .txn_validator = .{ .ptr = undefined, .validate_fn = Validator.validate },
            };
            const txn_id = @as([16]u8, @splat(0x42));
            try std.testing.expectError(error.GroupLeaderUnavailable, operations.txnBegin(
                std.testing.allocator,
                .{},
                7,
                "docs",
                .{ .txn_id = txn_id, .begin_timestamp = 1, .participants = &.{"table2:docs:group:7"} },
            ));
            try std.testing.expectError(error.GroupLeaderUnavailable, operations.txnPrepare(
                std.testing.allocator,
                .{},
                7,
                "docs",
                .{ .txn_id = txn_id, .req = .{} },
            ));

            const AdmissionValidator = struct {
                pub fn validate(ptr: *anyopaque, _: operation.RequestContext, _: []const u8, _: []const db_mod.types.TransactionWrite) anyerror!void {
                    const failure: *const anyerror = @ptrCast(@alignCast(ptr));
                    return failure.*;
                }
            };
            for ([_]anyerror{ error.CatalogRoutingSnapshotTimeout, error.DeadlineExceeded, error.CatalogRoutingUnavailable, error.TableNotFound }) |failure| {
                var injected = failure;
                var admission_operations = operations;
                admission_operations.txn_validator = .{ .ptr = &injected, .validate_fn = AdmissionValidator.validate };
                const expected = switch (failure) {
                    error.CatalogRoutingUnavailable => error.Unavailable,
                    error.TableNotFound => error.NotFound,
                    else => error.PreDecisionDeadlineExceeded,
                };
                // The writer fixture would return GroupLeaderUnavailable if
                // called. Validation failure must retain its pre-proposal result.
                try std.testing.expectError(expected, admission_operations.txnPrepare(
                    std.testing.allocator,
                    .{},
                    7,
                    "docs",
                    .{ .txn_id = txn_id, .req = .{} },
                ));
            }

            const legacy_deadline_operations = Operations{
                .reads = null,
                .shard_db_adapter = null,
                .writes = LegacyDeadlineSource.iface(),
                .txn_validator = .{ .ptr = undefined, .validate_fn = Validator.validate },
            };
            try std.testing.expectError(error.TransactionPreDecisionOutcomeUnknown, legacy_deadline_operations.txnBegin(
                std.testing.allocator,
                .{},
                7,
                "docs",
                .{ .txn_id = txn_id, .begin_timestamp = 1, .participants = &.{"table2:docs:group:7"} },
            ));
            try std.testing.expectError(error.TransactionPreDecisionOutcomeUnknown, legacy_deadline_operations.txnPrepare(
                std.testing.allocator,
                .{},
                7,
                "docs",
                .{ .txn_id = txn_id, .req = .{} },
            ));

            var context_deadline_source = ContextDeadlineSource{ .failure = error.Timeout };
            const context_deadline_operations = Operations{
                .reads = null,
                .shard_db_adapter = null,
                .writes = context_deadline_source.iface(),
                .txn_validator = .{ .ptr = undefined, .validate_fn = Validator.validate },
            };
            const active_deadline = operation.RequestContext{ .deadline_ns = std.math.maxInt(u64) };
            for ([_]anyerror{ error.Timeout, error.DeadlineExceeded, error.RaftBatchWriteOutcomeUnknown, error.StorageReadTemporarilyUnavailable }) |failure| {
                context_deadline_source.failure = failure;
                const expected = if (failure == error.StorageReadTemporarilyUnavailable)
                    error.StorageReadTemporarilyUnavailable
                else
                    error.TransactionPreDecisionOutcomeUnknown;
                try std.testing.expectError(expected, context_deadline_operations.txnBegin(
                    std.testing.allocator,
                    active_deadline,
                    7,
                    "docs",
                    .{ .txn_id = txn_id, .begin_timestamp = 1, .participants = &.{"table2:docs:group:7"} },
                ));
                try std.testing.expectError(expected, context_deadline_operations.txnPrepare(
                    std.testing.allocator,
                    active_deadline,
                    7,
                    "docs",
                    .{ .txn_id = txn_id, .req = .{} },
                ));
            }
            context_deadline_source.failure = error.PreDecisionDeadlineExceeded;
            try std.testing.expectError(error.TransactionPreDecisionOutcomeUnknown, context_deadline_operations.txnBegin(
                std.testing.allocator,
                .{},
                7,
                "docs",
                .{ .txn_id = txn_id, .begin_timestamp = 1, .participants = &.{"table2:docs:group:7"} },
            ));
            try std.testing.expectError(error.PreDecisionDeadlineExceeded, context_deadline_operations.txnBegin(
                std.testing.allocator,
                active_deadline,
                7,
                "docs",
                .{ .txn_id = txn_id, .begin_timestamp = 1, .participants = &.{"table2:docs:group:7"} },
            ));
            try std.testing.expectError(error.PreDecisionDeadlineExceeded, context_deadline_operations.txnPrepare(
                std.testing.allocator,
                active_deadline,
                7,
                "docs",
                .{ .txn_id = txn_id, .req = .{} },
            ));
            try std.testing.expectError(error.PreDecisionDeadlineExceeded, operations.txnBegin(
                std.testing.allocator,
                .{ .deadline_ns = 1 },
                7,
                "docs",
                .{ .txn_id = txn_id, .begin_timestamp = 1, .participants = &.{"table2:docs:group:7"} },
            ));

            // Election, stale catalog and mounted-owner refusals all happen
            // before submission and permit another participant candidate.
            for ([_]anyerror{ error.NotLeader, error.CatalogRoutingSnapshotTimeout, error.PreDispatchDecisionAdmissionUnavailable }) |failure| {
                context_deadline_source.failure = failure;
                try std.testing.expectError(error.GroupLeaderUnavailable, context_deadline_operations.txnBegin(
                    std.testing.allocator,
                    .{},
                    7,
                    "docs",
                    .{ .txn_id = txn_id, .begin_timestamp = 1, .participants = &.{"table2:docs:group:7"} },
                ));
                try std.testing.expectError(error.GroupLeaderUnavailable, context_deadline_operations.txnPrepare(
                    std.testing.allocator,
                    .{},
                    7,
                    "docs",
                    .{ .txn_id = txn_id, .req = .{} },
                ));
            }
        }

        test "typed routed batch preserves forwarding cancellation and identity conflicts" {
            const State = struct {
                cancellation_signal: *const std.atomic.Value(bool),
                calls: usize = 0,
                fail_identity: bool = false,
                validation_error: ?anyerror = null,
                visibility_error: ?anyerror = null,
                saw_unfenced_split: bool = false,
                saw_unfenced_merge: bool = false,
                saw_unfenced_transaction: bool = false,
                saw_unfenced_source: bool = false,

                pub fn validate(ptr: *anyopaque, _: operation.RequestContext, table_name: []const u8, writes: []const db_mod.types.BatchWrite) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    if (self.validation_error) |err| return err;
                    try std.testing.expectEqualStrings("documents", table_name);
                    try std.testing.expectEqual(@as(usize, 0), writes.len);
                }

                fn write(
                    ptr: *anyopaque,
                    _: std.mem.Allocator,
                    authority: RoutedBatchAuthority,
                    group_id: u64,
                    table_name: []const u8,
                    _: db_mod.types.BatchRequest,
                    forwarding: internal_batch_forwarding.Context,
                    request: operation.RequestContext,
                ) !?void {
                    const cancellation = request.cancellation;
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.calls += 1;
                    try std.testing.expectEqual(@as(u64, 17), group_id);
                    switch (authority) {
                        .catalog => |catalog_fence| try std.testing.expectEqual(group_id, catalog_fence.route.group_id),
                        .transaction => self.saw_unfenced_transaction = true,
                        .split_replication => self.saw_unfenced_split = true,
                        .merge_replication => self.saw_unfenced_merge = true,
                        .relational_topology => self.saw_unfenced_source = true,
                    }
                    try std.testing.expectEqualStrings("documents", table_name);
                    try std.testing.expectEqual(@as(u32, 425), forwarding.remaining_ms);
                    try std.testing.expectEqual(@as(u8, 1), forwarding.forwards_remaining);
                    try std.testing.expect(!forwarding.campaign_allowed);
                    try std.testing.expect(cancellation.ptr == @as(*const anyopaque, @ptrCast(self.cancellation_signal)));
                    try std.testing.expect(!cancellation.isCancelled());
                    if (self.fail_identity) return error.DocIdentityNamespaceMismatch;
                    if (self.visibility_error) |err| return err;
                    return {};
                }
            };

            var cancelled = std.atomic.Value(bool).init(false);
            var state = State{ .cancellation_signal = &cancelled };
            const operations = Operations{
                .reads = null,
                .shard_db_adapter = null,
                .batch_validator = .{ .ptr = &state, .validate_fn = State.validate },
                .routed_raft_batch_writer = .{ .ptr = &state, .write_fn = State.write },
            };
            const forwarding: internal_batch_forwarding.Context = .{
                .remaining_ms = 425,
                .forwards_remaining = 1,
                .campaign_allowed = false,
            };
            const request: operation.RequestContext = .{
                .cancellation = CancellationToken.fromAtomic(&cancelled),
                .catalog_route_fence_json = "{\"metadata_group_id\":1,\"catalog_revision\":2,\"table_id\":3,\"topology_epoch\":4,\"route\":{\"group_id\":17,\"range_id\":5,\"identity_namespace\":{\"table_id\":3,\"shard_id\":17,\"range_id\":5}}}",
            };

            for ([_]anyerror{ error.TableNotFound, error.MetadataSnapshotUnavailable }) |err| {
                state.validation_error = err;
                try std.testing.expectError(error.Unavailable, operations.routedBatch(std.testing.allocator, request, 17, "documents", .{}, forwarding));
                try std.testing.expectEqual(@as(usize, 0), state.calls);
            }
            state.validation_error = null;
            const result = try operations.routedBatch(
                std.testing.allocator,
                request,
                17,
                "documents",
                .{},
                forwarding,
            );
            try std.testing.expectEqual(@as(u32, 0), result.inserted);
            try std.testing.expectEqual(@as(usize, 1), state.calls);

            state.validation_error = error.ResourceTemporarilyUnavailable;
            try std.testing.expectError(error.Unavailable, operations.routedBatch(std.testing.allocator, request, 17, "documents", .{}, forwarding));
            try std.testing.expectEqual(@as(usize, 1), state.calls);
            state.validation_error = null;
            for ([_]anyerror{ error.CatalogRoutingSnapshotTimeout, error.DeadlineExceeded, error.Canceled, error.CatalogRoutingUnavailable }) |failure| {
                state.validation_error = failure;
                const expected = switch (failure) {
                    error.Canceled => error.Canceled,
                    error.CatalogRoutingUnavailable => error.Unavailable,
                    else => error.DeadlineExceeded,
                };
                try std.testing.expectError(expected, operations.routedBatch(std.testing.allocator, request, 17, "documents", .{}, forwarding));
                try std.testing.expectEqual(@as(usize, 1), state.calls);
            }
            state.validation_error = null;
            var expired = request;
            expired.deadline_ns = 0;
            try std.testing.expectError(error.DeadlineExceeded, operations.routedBatch(std.testing.allocator, expired, 17, "documents", .{}, forwarding));
            try std.testing.expectEqual(@as(usize, 1), state.calls);

            state.fail_identity = true;
            try std.testing.expectError(error.DocIdentityNamespaceMismatch, operations.routedBatch(
                std.testing.allocator,
                request,
                17,
                "documents",
                .{},
                forwarding,
            ));
            try std.testing.expectEqual(@as(usize, 2), state.calls);

            state.fail_identity = false;
            state.visibility_error = error.EnrichmentRetryInProgress;
            try std.testing.expectError(error.EnrichmentRetryInProgress, operations.routedBatch(
                std.testing.allocator,
                request,
                17,
                "documents",
                .{},
                forwarding,
            ));
            state.visibility_error = error.EnrichmentWorkerFailed;
            try std.testing.expectError(error.EnrichmentWorkerFailed, operations.routedBatch(
                std.testing.allocator,
                request,
                17,
                "documents",
                .{},
                forwarding,
            ));
            try std.testing.expectEqual(@as(usize, 4), state.calls);
            state.visibility_error = null;

            const unfenced_request: operation.RequestContext = .{
                .cancellation = CancellationToken.fromAtomic(&cancelled),
            };
            try std.testing.expectError(error.Unavailable, operations.routedBatch(
                std.testing.allocator,
                unfenced_request,
                17,
                "documents",
                .{},
                forwarding,
            ));
            try std.testing.expectEqual(@as(usize, 4), state.calls);

            const txn_id = @as([16]u8, @splat(7));
            const transaction_participants = [_][]const u8{"table:documents:group:17"};
            _ = try operations.routedBatch(
                std.testing.allocator,
                unfenced_request,
                17,
                "documents",
                .{ .transaction = .{ .begin = .{
                    .txn_id = txn_id,
                    .begin_timestamp = 10,
                    .created_at_ns = 11,
                    .topology_epoch = 2,
                    .participants = &transaction_participants,
                } } },
                forwarding,
            );
            try std.testing.expectEqual(@as(usize, 5), state.calls);
            try std.testing.expect(state.saw_unfenced_transaction);

            try std.testing.expectError(error.InvalidArgument, operations.routedBatch(
                std.testing.allocator,
                unfenced_request,
                17,
                "documents",
                .{ .transaction = .{ .prepare = .{
                    .txn_id = txn_id,
                    .topology_epoch = 0,
                } } },
                forwarding,
            ));
            try std.testing.expectEqual(@as(usize, 5), state.calls);

            const split_replication: db_mod.types.SplitReplicationContext = .{
                .transition_id = 91,
                .attempt_epoch = 2,
                .source_group_id = 16,
                .destination_group_id = 17,
                .identity_namespace = .{ .table_id = 7, .shard_id = 17, .range_id = 17 },
            };
            _ = try operations.routedBatch(
                std.testing.allocator,
                unfenced_request,
                17,
                "documents",
                .{ .split_replication = split_replication },
                forwarding,
            );
            try std.testing.expectEqual(@as(usize, 6), state.calls);
            try std.testing.expect(state.saw_unfenced_split);

            var mismatched_split = split_replication;
            mismatched_split.destination_group_id = 18;
            try std.testing.expectError(error.InvalidArgument, operations.routedBatch(
                std.testing.allocator,
                unfenced_request,
                17,
                "documents",
                .{ .split_replication = mismatched_split },
                forwarding,
            ));
            try std.testing.expectEqual(@as(usize, 6), state.calls);

            const merge_replication: db_mod.types.MergeReplicationContext = .{
                .transition_id = 92,
                .donor_group_id = 16,
                .receiver_group_id = 17,
                .identity_namespace = .{ .table_id = 7, .shard_id = 17, .range_id = 17 },
            };
            _ = try operations.routedBatch(
                std.testing.allocator,
                unfenced_request,
                17,
                "documents",
                .{ .merge_replication = merge_replication },
                forwarding,
            );
            try std.testing.expectEqual(@as(usize, 7), state.calls);
            try std.testing.expect(state.saw_unfenced_merge);

            var mismatched_merge = merge_replication;
            mismatched_merge.receiver_group_id = 18;
            try std.testing.expectError(error.InvalidArgument, operations.routedBatch(
                std.testing.allocator,
                unfenced_request,
                17,
                "documents",
                .{ .merge_replication = mismatched_merge },
                forwarding,
            ));
            try std.testing.expectEqual(@as(usize, 7), state.calls);
            const source: db_mod.types.BatchRequest = .{ .online_source = .{ .admit = .{ .scope = .{
                .fence = .{ .transition_id = 92, .attempt = 1, .owner_group_id = 17, .peer_group_id = 18, .role = .merge_source, .namespace = .{ .table_id = 7, .shard_id = 17, .range_id = 17 }, .catalog_digest = @splat(1) },
                .receiver_namespace = .{ .table_id = 7, .shard_id = 18, .range_id = 18 },
                .consumer_epoch = 1,
                .copy_attempt = .{ .donor_term = 1, .sequence = 1 },
            } } } };
            _ = try operations.routedBatch(std.testing.allocator, unfenced_request, 17, "documents", source, forwarding);
            try std.testing.expect(state.saw_unfenced_source);
            try std.testing.expectEqual(@as(usize, 8), state.calls);
            try std.testing.expectError(error.InvalidArgument, operations.routedBatch(std.testing.allocator, unfenced_request, 18, "documents", source, forwarding));
            try std.testing.expectEqual(@as(usize, 8), state.calls);

            // A canceled online admission can encounter an exact legacy donor
            // preparation. Its private rollback must reach Raft without a
            // serving-catalog fence, but no other command gains that authority.
            const rollback: db_mod.types.BatchRequest = .{
                .merge_source_transition = .{ .kind = .rollback, .transition_id = 92, .receiver_group_id = 18 },
                .timestamp_ns = 123,
                .sync_level = .full_index,
            };
            _ = try operations.routedBatch(std.testing.allocator, unfenced_request, 17, "documents", rollback, forwarding);
            try std.testing.expectEqual(@as(usize, 9), state.calls);
            inline for (.{ .prepare, .finalize }) |kind| {
                var invalid = rollback;
                invalid.merge_source_transition.?.kind = kind;
                try std.testing.expectError(error.InvalidArgument, operations.routedBatch(std.testing.allocator, unfenced_request, 17, "documents", invalid, forwarding));
            }
            for ([_]u64{ 0, 18 }) |invalid_group| {
                try std.testing.expectError(error.InvalidArgument, operations.routedBatch(std.testing.allocator, unfenced_request, invalid_group, "documents", rollback, forwarding));
            }
            inline for (.{ "transition_id", "receiver_group_id" }) |field| {
                var invalid = rollback;
                @field(invalid.merge_source_transition.?, field) = 0;
                try std.testing.expectError(error.InvalidArgument, operations.routedBatch(std.testing.allocator, unfenced_request, 17, "documents", invalid, forwarding));
            }
            const unrelated = [_]db_mod.types.BatchRequest{
                .{ .deletes = &.{"victim"} },
                .{ .relational_repair = true },
                .{ .relational_schema_version = 0 },
                .{ .relational_integrity_generation_set = @splat(1) },
                .{ .restore_staging_scope = @splat(1) },
                .{ .restore_staging_plan_id = @splat(1) },
                .{ .reject_graph_transform_projections = true },
                .{ .transaction = .{ .prepare = .{ .txn_id = txn_id, .topology_epoch = 2 } } },
                .{ .online_source = source.online_source },
                .{ .merge_replication = merge_replication },
                .{ .split_replication = split_replication },
                .{ .merge_artifacts = &.{.{ .key = "artifact", .value = "value" }} },
            };
            for (unrelated) |other| {
                var invalid = other;
                invalid.merge_source_transition = rollback.merge_source_transition;
                try std.testing.expectError(error.InvalidArgument, operations.routedBatch(std.testing.allocator, unfenced_request, 17, "documents", invalid, forwarding));
            }
            // None of the rejected requests reached the proposal callback.
            try std.testing.expectEqual(@as(usize, 9), state.calls);
            const direct: db_mod.types.BatchRequest = .{ .commit_requires = .direct_enrichments };
            for ([_]anyerror{ error.CommitRequirementFailed, error.CommitRequirementTooLarge }) |failure| {
                state.visibility_error = failure;
                try std.testing.expectError(error.InvalidArgument, operations.routedBatch(std.testing.allocator, request, 17, "documents", direct, forwarding));
            }
            for ([_]anyerror{ error.UnsupportedCommitRequirement, error.CommitRequirementUnavailable, error.RaftBatchWriteOutcomeUnknown }) |failure| {
                state.visibility_error = failure;
                try std.testing.expectError(failure, operations.routedBatch(std.testing.allocator, request, 17, "documents", direct, forwarding));
            }
            for ([_]anyerror{ error.UniqueConstraintViolation, error.ForeignKeyParentMissing, error.ForeignKeyReferenced, error.PreparedReadSetChanged }) |failure| {
                state.visibility_error = failure;
                try std.testing.expectError(failure, operations.routedBatch(std.testing.allocator, request, 17, "documents", .{}, forwarding));
            }
            state.visibility_error = error.StorageReadTemporarilyUnavailable;
            try std.testing.expectError(error.Unavailable, operations.routedBatch(
                std.testing.allocator,
                request,
                17,
                "documents",
                .{},
                forwarding,
            ));
            for ([_]anyerror{ error.Unavailable, error.MetadataSnapshotUnavailable }) |failure| {
                state.visibility_error = failure;
                try std.testing.expectError(error.GroupLeaderUnavailable, operations.routedBatch(std.testing.allocator, request, 17, "documents", .{}, forwarding));
            }

            state.visibility_error = null;
            const acceptances: []const db_mod.types.DagSourceAcceptance = &.{undefined};
            const dag_resolution: db_mod.types.BatchRequest = .{ .transaction = .{ .resolve = .{
                .txn_id = @splat(1),
                .status = .committed,
                .commit_version = 10,
                .external_decision_owner = .{ .metadata_incarnation = @splat('1'), .operation_id = @splat(2), .admission_digest = @splat(3), .expires_at_unix_ns = 100 },
                .dag_source_acceptances = acceptances,
            } } };
            const prior_calls = state.calls;
            try std.testing.expectError(error.InvalidArgument, operations.routedBatch(std.testing.allocator, request, 17, "documents", dag_resolution, forwarding));
            var authenticated = request;
            authenticated.internal_dag_source_resolution = true;
            authenticated.catalog_route_fence_json = "";
            try std.testing.expectError(error.InvalidArgument, operations.routedBatch(std.testing.allocator, authenticated, 17, "documents", dag_resolution, forwarding));
            try std.testing.expectEqual(prior_calls, state.calls);
            authenticated.catalog_route_fence_json = request.catalog_route_fence_json;
            _ = try operations.routedBatch(std.testing.allocator, authenticated, 17, "documents", dag_resolution, forwarding);
            try std.testing.expectEqual(prior_calls + 1, state.calls);

            // An owned worker can forward BEGIN after losing leadership.
            // A decision fence may only resolve the transaction.
            const a = std.testing.allocator;
            var parsed = try std.json.parseFromSlice(metadata_api.CatalogRouteFence, a, request.catalog_route_fence_json, .{});
            defer parsed.deinit();
            parsed.value.protocol = metadata_api.CatalogRouteFence.decision_protocol;
            var decision = request;
            decision.catalog_route_fence_json = try std.json.Stringify.valueAlloc(a, parsed.value, .{});
            defer a.free(decision.catalog_route_fence_json);
            const before = state.calls;
            for ([_]db_mod.types.BatchRequest{
                .{ .transaction = .{ .begin = .{
                    .txn_id = txn_id,
                    .ordinary_producer = true,
                    .begin_timestamp = 10,
                    .created_at_ns = 11,
                    .topology_epoch = 4,
                    .participants = &transaction_participants,
                } } },
                .{ .transaction = .{ .prepare = .{ .txn_id = txn_id, .topology_epoch = 4, .ordinary_producer = true } } },
            }) |phase| {
                try std.testing.expectError(error.InvalidArgument, operations.routedBatch(a, decision, 17, "documents", phase, forwarding));
                _ = try operations.routedBatch(a, request, 17, "documents", phase, forwarding);
            }
            _ = try operations.routedBatch(a, decision, 17, "documents", .{
                .transaction = .{ .resolve = .{ .txn_id = txn_id, .status = .aborted, .commit_version = 12 } },
            }, forwarding);
            try std.testing.expectEqual(before + 3, state.calls);
        }

        test "typed internal query workers preserve identity generation validation and discard canceled unfenced replies" {
            const Probe = struct {
                ingress: std.atomic.Value(bool) = .init(false),
                execution: std.atomic.Value(bool) = .init(false),
                cutoff: u64,
                action: enum { cancel, cancel_execution, missing, deny, promote } = .cancel,
                calls: usize = 0,

                fn stop(self: *@This()) !void {
                    self.calls += 1;
                    if (self.action == .promote) return error.HAReadRequiresPrimary;
                    if (self.action == .cancel_execution) {
                        self.execution.store(true, .release);
                    } else self.ingress.store(true, .release);
                    if (self.action == .deny) return error.RowPolicyDenied;
                }

                fn check(self: *@This(), req: db_mod.types.SearchRequest) !void {
                    try std.testing.expectEqual(@as(?u64, 42), req.identity_read_generation);
                    try std.testing.expectEqual(@as(?u64, self.cutoff), req.execution_deadline_ns);
                    try self.stop();
                    try std.testing.expect(req.cancellation.?.isCancelled());
                }

                fn query(raw: *anyopaque, a: std.mem.Allocator, _: u64, _: []const u8, req: db_mod.types.SearchRequest, _: raft_mod.ReadConsistency) !?query_api.QueryResponse {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    try self.check(req);
                    if (self.action == .missing) return null;
                    return .{ .json = try a.dupe(u8, "{}"), .identity_read_generation = 42 };
                }

                fn preflight(raw: *anyopaque, a: std.mem.Allocator, _: u64, _: []const u8, req: db_mod.types.SearchRequest, _: raft_mod.ReadConsistency, _: u32) !?runtime_preflight.RuntimePreflightSummary {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    try self.check(req);
                    const refs = try a.alloc([]const u8, 1);
                    errdefer a.free(refs);
                    refs[0] = try a.dupe(u8, "private");
                    return .{ .result_refs = refs };
                }

                fn fragment(raw: *anyopaque, a: std.mem.Allocator, _: u64, _: []const u8, _: []const u8) !?query_api.QueryResponse {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    try self.stop();
                    if (self.action == .missing) return null;
                    return .{ .json = try a.dupe(u8, "{}") };
                }
            };
            const a = std.testing.allocator;
            var probe = Probe{ .cutoff = platform_time.monotonicNs() + 10 * std.time.ns_per_s };
            const ops = Operations{
                .reads = .{ .ptr = &probe, .vtable = &.{
                    .lookup = undefined,
                    .scan = undefined,
                    .query = undefined,
                    .query_group_local = Probe.query,
                    .preflight_query_group_local = Probe.preflight,
                    .text_stats_group_local = Probe.fragment,
                    .algebraic_partials_group_local = Probe.fragment,
                } },
                .shard_db_adapter = null,
            };
            const ctx = operation.RequestContext{ .deadline_ns = probe.cutoff, .cancellation = CancellationToken.fromAtomic(&probe.ingress) };
            const req = db_mod.types.SearchRequest{
                .identity_read_generation = 42,
                .execution_deadline_ns = probe.cutoff + std.time.ns_per_s,
                .cancellation = CancellationToken.fromAtomic(&probe.execution),
            };
            try std.testing.expectError(error.DeadlineExceeded, ops.query(a, ctx, 17, "docs", .{ .execution_deadline_ns = 0 }));
            try std.testing.expectError(error.Canceled, ops.query(a, ctx, 17, "docs", req));
            probe.ingress.store(false, .release);
            probe.action = .cancel_execution;
            try std.testing.expectError(error.Canceled, ops.queryPreflight(a, ctx, 17, "docs", req, 1));
            probe.execution.store(false, .release);
            probe.action = .cancel;
            try std.testing.expectError(error.Canceled, ops.textStats(a, ctx, 17, "docs", "{}"));
            probe.ingress.store(false, .release);
            try std.testing.expectError(error.Canceled, ops.algebraicPartials(a, ctx, 17, "docs", "{}"));
            probe.action = .missing;
            probe.ingress.store(false, .release);
            try std.testing.expectError(error.Canceled, ops.query(a, ctx, 17, "docs", req));
            probe.ingress.store(false, .release);
            try std.testing.expectError(error.Canceled, ops.algebraicPartials(a, ctx, 17, "docs", "{}"));
            probe.ingress.store(false, .release);
            probe.action = .deny;
            try std.testing.expectError(error.Forbidden, ops.query(a, ctx, 17, "docs", req));
            probe.ingress.store(false, .release);
            probe.action = .promote;
            try std.testing.expectError(error.Unavailable, ops.query(a, ctx, 17, "docs", req));
            try std.testing.expectEqual(@as(usize, 8), probe.calls);
            for ([_]anyerror{ error.Forbidden, error.Unauthorized, error.AccessDenied, error.RowPolicyAuthenticationRequired }) |denied|
                try std.testing.expectEqual(error.Forbidden, Operations.mapCommonReadError(denied).?);
        }

        test "typed internal query workers preserve identity generation validation" {
            const FakeReads = struct {
                stop: std.atomic.Value(bool) = .init(false),
                cutoff: u64,

                fn source(self: *@This()) table_reads.TableReadSource {
                    return .{ .ptr = self, .vtable = &.{
                        .lookup = lookup,
                        .scan = scan,
                        .query = publicQuery,
                        .query_group_local = groupQuery,
                        .graph_expand_group_local = graphExpand,
                        .graph_hydrate_group_local = hydrate,
                    } };
                }

                fn lookup(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: db_mod.types.LookupOptions, _: raft_mod.ReadConsistency) !?table_reads.LookupResponse {
                    return null;
                }

                fn scan(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: []const u8, _: db_mod.types.ScanOptions, _: raft_mod.ReadConsistency) !?table_reads.ScanResponse {
                    return null;
                }

                fn publicQuery(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db_mod.types.SearchRequest, _: raft_mod.ReadConsistency) !?query_api.QueryResponse {
                    return null;
                }

                fn groupQuery(_: *anyopaque, _: std.mem.Allocator, group_id: u64, table_name: []const u8, req: db_mod.types.SearchRequest, consistency: raft_mod.ReadConsistency) !?query_api.QueryResponse {
                    try std.testing.expectEqual(@as(u64, 17), group_id);
                    try std.testing.expectEqualStrings("documents", table_name);
                    try std.testing.expectEqual(raft_mod.ReadConsistency.read_index, consistency);
                    try std.testing.expectEqual(@as(?u64, 12345), req.identity_read_generation);
                    if (req.hierarchy_children) |navigation| {
                        if (std.mem.eql(u8, navigation.parent_id, "doc:failed")) return error.DocumentArtifactPublicationFailed;
                        return error.HierarchyCursorStale;
                    }
                    if (req.hierarchy_group_level == .unit) return error.UnsupportedHierarchyGrouping;
                    return error.UnsupportedQueryRequest;
                }

                fn graphExpand(ptr: *anyopaque, _: std.mem.Allocator, group_id: u64, table_name: []const u8, req: distributed_graph.GraphExpandRequest, consistency: raft_mod.ReadConsistency) !?distributed_graph.GraphExpandResponse {
                    try std.testing.expectEqual(@as(u64, 17), group_id);
                    try std.testing.expectEqualStrings("documents", table_name);
                    try std.testing.expectEqual(raft_mod.ReadConsistency.read_index, consistency);
                    try std.testing.expectEqual(@as(?u64, 12345), req.identity_read_generation);
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqual(self.cutoff, req.execution_deadline_ns.?);
                    try std.testing.expect(!req.cancellation.?.isCancelled());
                    return error.UnsupportedQueryRequest;
                }

                fn hydrate(ptr: *anyopaque, a: std.mem.Allocator, _: u64, _: []const u8, req: distributed_graph.GraphHydrateRequest, _: raft_mod.ReadConsistency) !?distributed_graph.GraphHydrateResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqual(self.cutoff, req.execution_deadline_ns.?);
                    self.stop.store(true, .release);
                    try std.testing.expect(req.cancellation.?.isCancelled());
                    return .{ .has_incoming = try a.alloc(bool, 1) };
                }
            };

            const now = platform_time.monotonicNs();
            var fake = FakeReads{ .cutoff = now + 5 * std.time.ns_per_s };
            const operations = Operations{
                .reads = fake.source(),
                .shard_db_adapter = null,
            };

            try std.testing.expectError(error.UnsupportedQueryRequest, operations.query(
                std.testing.allocator,
                .{},
                17,
                "documents",
                .{ .identity_read_generation = 12345 },
            ));
            try std.testing.expectError(error.UnsupportedHierarchyGrouping, operations.query(
                std.testing.allocator,
                .{},
                17,
                "documents",
                .{ .identity_read_generation = 12345, .return_mode = .unit, .hierarchy_group_level = .unit },
            ));
            try std.testing.expectError(error.HierarchyCursorStale, operations.query(
                std.testing.allocator,
                .{},
                17,
                "documents",
                .{
                    .identity_read_generation = 12345,
                    .hierarchy_children = .{ .parent_id = "doc:a" },
                },
            ));
            try std.testing.expectError(error.DocumentArtifactPublicationFailed, operations.query(
                std.testing.allocator,
                .{},
                17,
                "documents",
                .{
                    .identity_read_generation = 12345,
                    .hierarchy_children = .{ .parent_id = "doc:failed" },
                },
            ));

            var frontier: [0]distributed_graph.GraphFrontierItem = .{};
            var exclude_nodes: [0]distributed_graph.GraphNodeIdentity = .{};
            var exclude_edges: [0][]u8 = .{};
            const context: operation.RequestContext = .{
                .deadline_ns = fake.cutoff,
                .cancellation = CancellationToken.fromAtomic(&fake.stop),
            };
            try std.testing.expectError(error.InvalidArgument, operations.graphExpand(
                std.testing.allocator,
                context,
                17,
                "documents",
                .{
                    .name = @constCast("graph"),
                    .index_name = @constCast("graph-index"),
                    .frontier = frontier[0..],
                    .exclude_nodes = exclude_nodes[0..],
                    .exclude_edges = exclude_edges[0..],
                    .params = .{},
                    .execution_deadline_ns = fake.cutoff + std.time.ns_per_s,
                    .identity_read_generation = 12345,
                },
            ));

            // A narrower local limit wins. Cancellation while dispatch owns
            // the response must release it, even with a live input token.
            fake.cutoff -= std.time.ns_per_s;
            var live = std.atomic.Value(bool).init(false);
            try std.testing.expectError(error.Canceled, operations.graphHydrate(std.testing.allocator, context, 17, "documents", .{
                .keys = &.{},
                .execution_deadline_ns = fake.cutoff,
                .cancellation = CancellationToken.fromAtomic(&live),
            }));
            try std.testing.expect(fake.stop.load(.acquire));
            try std.testing.expectError(error.DeadlineExceeded, operations.graphEdges(std.testing.allocator, .{}, 17, "documents", .{
                .index_name = @constCast("links"),
                .key = @constCast("doc:a"),
                .direction = .out,
                .timeout_ms = 0,
            }));
        }

        test "typed internal group reads preserve retryable resident storage failures during index activation" {
            const Source = struct {
                fn median(_: *anyopaque, _: std.mem.Allocator, _: u64) anyerror!?[]u8 {
                    return error.UnexpectedTestCall;
                }
                fn ready(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: u64, _: u32, _: u32) anyerror!bool {
                    return error.UnexpectedTestCall;
                }
                fn activate(ptr: *anyopaque, _: std.mem.Allocator, _: metadata_mod.IndexActivationTarget) anyerror!metadata_mod.IndexActivationProgress {
                    const failure: *const anyerror = @ptrCast(@alignCast(ptr));
                    return failure.*;
                }
            };
            var failure: anyerror = error.ConcurrencyUnavailable;
            const operations: Operations = .{
                .reads = null,
                .writes = null,
                .shard_db_adapter = .{ .ptr = &failure, .vtable = &.{
                    .fetch_median_key = Source.median,
                    .schema_index_ready = Source.ready,
                    .activate_index = Source.activate,
                } },
            };
            const target: metadata_mod.IndexActivationTarget = .{
                .metadata_group_id = 1,
                .metadata_incarnation = @splat(1),
                .metadata_epoch = 1,
                .table_id = 2,
                .group_id = 7,
                .identity_namespace = .{ .table_id = 2, .shard_id = 7, .range_id = 7 },
                .table_name = "docs",
                .index_name = "search",
                .indexes_json = "{}",
                .indexes_digest = @splat(0),
            };
            inline for (.{ error.ConcurrencyUnavailable, error.StorageOwnerAdmissionPending, error.StorageKernelOwnerTransitionRequired, error.GenerationTransitionActive, error.MetadataSnapshotHeadMismatch, error.CatalogRoutingSnapshotTimeout }) |err| {
                failure = err;
                try std.testing.expectError(error.Unavailable, operations.acceptIndexTarget(std.testing.allocator, .{}, 7, target));
            }
            failure = error.NotLeader;
            try std.testing.expectError(error.GroupLeaderUnavailable, operations.acceptIndexTarget(std.testing.allocator, .{}, 7, target));
            failure = error.ConflictingIndexActivationTarget;
            const conflict = try operations.acceptIndexTarget(std.testing.allocator, .{}, 7, target);
            try std.testing.expectEqual(.action_required, conflict.state);
            try std.testing.expectEqual(metadata_mod.IndexActivationProgress.FailureCode.conflicting_target, conflict.error_code.?);
        }

        test "typed internal group reads discard a manifest list cancelled during owner enumeration" {
            const alloc = std.testing.allocator;
            const Probe = struct {
                cancelled: std.atomic.Value(bool) = .init(false),
                deadline: u64,
                calls: usize = 0,

                fn list(raw: *anyopaque, a: std.mem.Allocator, group: u64, table: []const u8, key: []const u8, consistency: raft_mod.ReadConsistency, opts: db_mod.types.LookupOptions) !?db_mod.types.DocumentArtifactManifestList {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    self.calls += 1;
                    try std.testing.expectEqual(@as(u64, 7), group);
                    try std.testing.expectEqualStrings("docs", table);
                    try std.testing.expectEqualStrings("doc:a", key);
                    try std.testing.expectEqual(.read_index, consistency);
                    try std.testing.expectEqual(@as(?u64, self.deadline), opts.execution_deadline_ns);
                    try std.testing.expect(opts.cancellation != null);
                    self.cancelled.store(true, .release);
                    try std.testing.expect(opts.cancellation.?.isCancelled());
                    const id = try a.dupe(u8, key);
                    errdefer a.free(id);
                    return .{ .document_id = id, .artifacts = try a.alloc(db_mod.types.DocumentArtifactManifest, 0) };
                }
            };
            var probe = Probe{ .deadline = platform_time.monotonicNs() + std.time.ns_per_s };
            const operations = Operations{
                .reads = .{ .ptr = &probe, .vtable = &.{
                    .lookup = undefined,
                    .scan = undefined,
                    .query = undefined,
                    .document_artifact_manifests_group_local = Probe.list,
                } },
                .shard_db_adapter = null,
            };
            const request = operation.RequestContext{
                .deadline_ns = probe.deadline,
                .cancellation = CancellationToken.fromAtomic(&probe.cancelled),
            };
            try std.testing.expectError(error.DeadlineExceeded, operations.documentArtifactManifests(alloc, .{ .deadline_ns = 0 }, 7, "docs", "doc:a"));
            try std.testing.expectEqual(@as(usize, 0), probe.calls);
            try std.testing.expectError(error.Canceled, operations.documentArtifactManifests(alloc, request, 7, "docs", "doc:a"));
            try std.testing.expectError(error.Canceled, operations.documentArtifactManifests(alloc, request, 7, "docs", "doc:a"));
            try std.testing.expectEqual(@as(usize, 1), probe.calls);
        }

        test "typed internal group reads preserve retryable resident storage failures" {
            const alloc = std.testing.allocator;
            try std.testing.expectEqual(error.GenerationTransitionActive, Operations.mapCommonReadError(error.GenerationTransitionActive).?);
            try std.testing.expectEqual(error.IndexGenerationMismatch, Operations.mapCommonReadError(error.IndexGenerationMismatch).?);
            try std.testing.expectEqual(
                error.DeadlineExceeded,
                Operations.mapCommonReadError(error.CatalogRoutingSnapshotTimeout).?,
            );
            try std.testing.expectEqual(
                error.Unavailable,
                Operations.mapCommonReadError(error.CatalogRoutingUnavailable).?,
            );
            const FakeReads = struct {
                artifact_error: anyerror = error.StorageReadTemporarilyUnavailable,
                scan_error: anyerror = error.StorageReadTemporarilyUnavailable,

                fn source(self: *@This()) table_reads.TableReadSource {
                    return .{ .ptr = self, .vtable = &.{
                        .lookup = lookup,
                        .lookup_group_local = groupLookup,
                        .scan = scan,
                        .query = publicQuery,
                        .query_group_local = groupQuery,
                        .preflight_query_group_local = groupPreflight,
                        .graph_edges_group_local = groupEdges,
                        .scan_group_local = groupScan,
                        .text_stats_group_local = auxiliary,
                        .algebraic_partials_group_local = auxiliary,
                        .document_artifact_manifest_group_local = artifact,
                        .document_artifact_manifest_group_local_controlled = artifactControlled,
                        .document_artifact_manifests_group_local = artifacts,
                    } };
                }

                fn lookup(raw: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: db_mod.types.LookupOptions, _: raft_mod.ReadConsistency) !?table_reads.LookupResponse {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    return self.scan_error;
                }

                fn groupLookup(raw: *anyopaque, allocator: std.mem.Allocator, _: u64, table: []const u8, key: []const u8, options: db_mod.types.LookupOptions, consistency: raft_mod.ReadConsistency) !?table_reads.LookupResponse {
                    return lookup(raw, allocator, table, key, options, consistency);
                }

                fn scan(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: []const u8, _: db_mod.types.ScanOptions, _: raft_mod.ReadConsistency) !?table_reads.ScanResponse {
                    return null;
                }

                fn publicQuery(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db_mod.types.SearchRequest, _: raft_mod.ReadConsistency) !?query_api.QueryResponse {
                    return null;
                }

                fn groupEdges(raw: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: distributed_graph.GraphEdgesRequest, _: raft_mod.ReadConsistency) !?distributed_graph.GraphEdgesResponse {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    return self.scan_error;
                }

                fn groupQuery(raw: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.SearchRequest, _: raft_mod.ReadConsistency) !?query_api.QueryResponse {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    return self.scan_error;
                }

                fn groupPreflight(raw: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.SearchRequest, _: raft_mod.ReadConsistency, _: u32) !?runtime_preflight.RuntimePreflightSummary {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    return self.scan_error;
                }

                fn groupScan(raw: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: []const u8, _: []const u8, _: db_mod.types.ScanOptions, _: raft_mod.ReadConsistency) !?table_reads.ScanResponse {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    return self.scan_error;
                }

                fn unexpectedStart(_: ?*anyopaque) !void {
                    return error.TestUnexpectedResult;
                }

                fn unexpectedWrite(_: ?*anyopaque, _: []const u8) !void {
                    return error.TestUnexpectedResult;
                }

                fn auxiliary(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: []const u8) !?query_api.QueryResponse {
                    return error.StorageReadTemporarilyUnavailable;
                }

                fn artifactControlled(raw: *anyopaque, allocator: std.mem.Allocator, group: u64, table: []const u8, key: []const u8, name: []const u8, consistency: raft_mod.ReadConsistency, _: db_mod.types.LookupOptions) !?db_mod.types.DocumentArtifactManifest {
                    return artifact(raw, allocator, group, table, key, name, consistency);
                }

                fn artifact(raw: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: []const u8, _: []const u8, _: raft_mod.ReadConsistency) !?db_mod.types.DocumentArtifactManifest {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    return self.artifact_error;
                }

                fn artifacts(raw: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: []const u8, _: raft_mod.ReadConsistency, _: db_mod.types.LookupOptions) !?db_mod.types.DocumentArtifactManifestList {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    return self.artifact_error;
                }
            };

            var fake = FakeReads{};
            const operations = Operations{ .reads = fake.source(), .shard_db_adapter = null };
            try std.testing.expectError(error.StorageReadTemporarilyUnavailable, operations.scan(alloc, .{}, 7, "docs", "", "", .{}));
            try std.testing.expectError(error.StorageReadTemporarilyUnavailable, operations.query(alloc, .{}, 7, "docs", .{}));
            try std.testing.expectError(error.StorageReadTemporarilyUnavailable, operations.queryPreflight(alloc, .{}, 7, "docs", .{}, 0));
            try std.testing.expectError(error.StorageReadTemporarilyUnavailable, operations.textStats(alloc, .{}, 7, "docs", "{}"));
            try std.testing.expectError(error.StorageReadTemporarilyUnavailable, operations.algebraicPartials(alloc, .{}, 7, "docs", "{}"));
            try std.testing.expectError(error.StorageReadTemporarilyUnavailable, operations.documentArtifactManifest(alloc, .{}, 7, "docs", "doc:a", "chunks"));
            try std.testing.expectError(error.StorageReadTemporarilyUnavailable, operations.documentArtifactManifests(alloc, .{}, 7, "docs", "doc:a"));
            var optional_reads = fake.source();
            var optional_vtable = optional_reads.vtable.*;
            optional_vtable.algebraic_partials_group_local = null;
            optional_reads.vtable = &optional_vtable;
            const optional = Operations{ .reads = optional_reads, .shard_db_adapter = null };
            try std.testing.expectError(error.Unsupported, optional.algebraicPartials(alloc, .{}, 7, "docs", "{}"));
            for ([_]anyerror{ error.ConcurrencyUnavailable, error.StorageKernelOwnerStaleDescriptor, error.StorageBusy }) |failure| {
                fake.artifact_error = failure;
                try std.testing.expectError(error.StorageReadTemporarilyUnavailable, operations.documentArtifactManifest(alloc, .{}, 7, "docs", "doc:a", "chunks"));
                try std.testing.expectError(error.StorageReadTemporarilyUnavailable, operations.documentArtifactManifests(alloc, .{}, 7, "docs", "doc:a"));
            }
            fake.artifact_error = error.ResourceBudgetExceeded;
            try std.testing.expectError(error.ResourceBudgetExceeded, operations.documentArtifactManifest(alloc, .{}, 7, "docs", "doc:a", "dense"));
            try std.testing.expectEqual(error.GroupLeaderUnavailable, mapLookupError(error.NotLeader));
            try std.testing.expectEqual(error.GroupLeaderUnavailable, mapLookupError(error.UnknownGroup));
            try std.testing.expectEqual(
                error.StorageReadTemporarilyUnavailable,
                mapLookupError(error.ResourceBudgetExceeded),
            );
            try std.testing.expectEqual(error.Internal, mapLookupError(error.CorruptInput));
            for ([_]anyerror{ error.CapacityUnavailable, error.IndexRebuilding, error.IncompletePublishedSnapshot, error.MetricNotReady, error.MetricStale, error.EnrichmentRetryInProgress }) |failure| {
                fake.scan_error = failure;
                try std.testing.expectError(failure, operations.query(alloc, .{}, 7, "docs", .{}));
                try std.testing.expectError(failure, operations.queryPreflight(alloc, .{}, 7, "docs", .{}, 0));
            }
            for (storage_descriptor_errors.failures) |failure| {
                fake.scan_error = failure;
                try std.testing.expectEqual(error.StorageReadTemporarilyUnavailable, Operations.mapCommonReadError(failure).?);
                try std.testing.expectEqual(error.StorageReadTemporarilyUnavailable, mapLookupError(failure));
                try std.testing.expectError(error.StorageReadTemporarilyUnavailable, operations.lookup(alloc, .{}, .{ .group_id = 7, .table_name = "docs", .key = "key" }));
                try std.testing.expectError(error.StorageReadTemporarilyUnavailable, operations.scan(alloc, .{}, 7, "docs", "", "", .{}));
            }
            var index_name = "links".*;
            var key = "doc:a".*;
            const edges = distributed_graph.GraphEdgesRequest{ .index_name = &index_name, .key = &key, .direction = .out };
            for ([_]anyerror{
                error.StorageBusy,
                error.WriterLocked,
                error.LsmRootWriterAlreadyOpen,
                error.ResidentDbRetryRequired,
                error.DistributedQueryUnavailable,
                error.StorageOwnerAdmissionPending,
                error.StorageKernelOwnerStaleDescriptor,
                error.ConcurrencyUnavailable,
                error.StorageReadTemporarilyUnavailable,
            }) |failure| {
                fake.scan_error = failure;
                try std.testing.expectError(error.StorageReadTemporarilyUnavailable, operations.graphEdges(alloc, .{}, 7, "docs", edges));
                try std.testing.expectError(error.StorageReadTemporarilyUnavailable, operations.query(alloc, .{}, 7, "docs", .{}));
                try std.testing.expectError(error.StorageReadTemporarilyUnavailable, operations.queryPreflight(alloc, .{}, 7, "docs", .{}, 0));
                try std.testing.expectError(error.StorageReadTemporarilyUnavailable, operations.lookup(alloc, .{}, .{ .group_id = 7, .table_name = "docs", .key = "key" }));
            }
            for ([_]anyerror{ error.GenerationTransitionActive, error.IndexGenerationMismatch, error.ReadIndexTimeout, error.RestoreStagingInProgress }) |failure| {
                fake.scan_error = failure;
                try std.testing.expectError(failure, operations.query(alloc, .{}, 7, "docs", .{}));
                try std.testing.expectError(failure, operations.lookup(alloc, .{}, .{ .group_id = 7, .table_name = "docs", .key = "key" }));
            }
            fake.scan_error = error.CorruptInput;
            try std.testing.expectError(error.Internal, operations.query(alloc, .{}, 7, "docs", .{}));
            try std.testing.expectError(error.Internal, operations.graphEdges(alloc, .{}, 7, "docs", edges));
            fake.scan_error = error.InputOutput;
            try std.testing.expectError(error.Internal, operations.query(alloc, .{}, 7, "docs", .{}));
            try std.testing.expectError(error.Internal, operations.lookup(alloc, .{}, .{ .group_id = 7, .table_name = "docs", .key = "key" }));
            try std.testing.expect(Operations.mapCommonReadError(error.InputOutput) == null);
            const sink = table_reads.ScanStreamSink{ .context = null, .start_fn = FakeReads.unexpectedStart, .write_fn = FakeReads.unexpectedWrite };
            for ([_]anyerror{ error.NotLeader, error.LeaderUnavailable, error.GroupLeaderUnavailable, error.UnknownGroup, error.ReadUnavailable }) |failure| {
                fake.scan_error = failure;
                try std.testing.expectError(error.GroupLeaderUnavailable, operations.scan(alloc, .{}, 7, "docs", "", "", .{}));
                try std.testing.expectError(error.GroupLeaderUnavailable, operations.scanStream(alloc, .{}, 7, "docs", "", "", .{}, sink));
            }
            fake.scan_error = error.CorruptInput;
            try std.testing.expectError(error.Internal, operations.scan(alloc, .{}, 7, "docs", "", "", .{}));
            try std.testing.expectError(error.Internal, operations.scanStream(alloc, .{}, 7, "docs", "", "", .{}, sink));
        }

        test "internal group reads are callable without an HTTP request" {
            const alloc = std.testing.allocator;
            const Fake = struct {
                fn reads() table_reads.TableReadSource {
                    return .{ .ptr = undefined, .vtable = &.{
                        .lookup = publicLookup,
                        .scan = scan,
                        .query = query,
                        .lookup_group_local = groupLookup,
                    } };
                }

                fn shardDb() metadata_mod.ShardDbAdapter {
                    return .{ .ptr = undefined, .vtable = &.{
                        .fetch_median_key = medianKey,
                        .schema_index_ready = schemaIndexReady,
                    } };
                }

                fn publicLookup(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: db_mod.types.LookupOptions, _: raft_mod.ReadConsistency) !?table_reads.LookupResponse {
                    return null;
                }

                fn scan(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: []const u8, _: db_mod.types.ScanOptions, _: raft_mod.ReadConsistency) !?table_reads.ScanResponse {
                    return null;
                }

                fn query(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db_mod.types.SearchRequest, _: raft_mod.ReadConsistency) !?@import("antfly_local_sources").api_query.QueryResponse {
                    return null;
                }

                fn groupLookup(_: *anyopaque, inner_alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, key: []const u8, _: db_mod.types.LookupOptions, consistency: raft_mod.ReadConsistency) !?table_reads.LookupResponse {
                    try std.testing.expectEqual(@as(u64, 7), group_id);
                    try std.testing.expectEqualStrings("documents", table_name);
                    try std.testing.expectEqualStrings("doc:a", key);
                    try std.testing.expectEqual(raft_mod.ReadConsistency.read_index, consistency);
                    return .{ .json = try inner_alloc.dupe(u8, "{\"title\":\"alpha\"}"), .version = 42 };
                }

                fn medianKey(_: *anyopaque, inner_alloc: std.mem.Allocator, group_id: u64) !?[]u8 {
                    try std.testing.expectEqual(@as(u64, 7), group_id);
                    return try inner_alloc.dupe(u8, "doc:m");
                }

                fn schemaIndexReady(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: u64, _: u32, _: u32) !bool {
                    return true;
                }
            };

            const operations = Operations{ .reads = Fake.reads(), .shard_db_adapter = Fake.shardDb() };
            var lookup = try operations.lookup(alloc, .{}, .{
                .group_id = 7,
                .table_name = "documents",
                .key = "doc:a",
            });
            defer lookup.deinit(alloc);
            try std.testing.expectEqual(@as(u64, 42), lookup.version);
            try std.testing.expectEqualStrings("{\"title\":\"alpha\"}", lookup.json);

            const median = (try operations.medianKey(alloc, .{}, 7)).?;
            defer alloc.free(median);
            try std.testing.expectEqualStrings("doc:m", median);
            try std.testing.expectError(
                error.NotFound,
                operations.corruptEmbeddingArtifact(alloc, .{}, "documents", "doc:a", "embedding"),
            );
        }
    };
    return Suite;
}
comptime {
    if (@import("builtin").is_test) _ = consumer_tests;
}
