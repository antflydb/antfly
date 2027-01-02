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

//! SQL adapter to the existing authenticated catalog and relational row APIs.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const http_server = @import("../../http_server.zig");
const catalog = @import("antfly_local_sources").sql_catalog;
const ast = @import("antfly_local_sources").sql_ast;
const system_catalog = @import("antfly_local_sources").system_catalog_domain;
const operation = @import("antfly_local_sources").api_operation;
const helpers = @import("../../http_route_helpers.zig");
const read_errors = @import("../../read_operational_errors.zig");
const wire = @import("antfly_metadata_openapi").types;
const db_types = @import("antfly_local_sources").storage_db_types;
const setting_catalog = @import("antfly_local_sources").sql_setting_catalog;

/// Debug-only numeric evidence from the original worker catch. Never resolve
/// DWARF or inspect statement data on the request thread.
pub fn diagnoseCatalogConflictTrace(err: anyerror, trace: ?*std.builtin.StackTrace) void {
    if (comptime @import("builtin").mode == .debug) {
        const bit: u8 = switch (err) {
            error.CatalogGenerationChanged => 1,
            error.PreparedGenerationChanged => 2,
            error.GenerationRetired => 4,
            error.IntegrityCatalogChanged => 8,
            error.InvalidSqlTriggerDefinition => 16,
            error.SessionLeaseLost => 32,
            else => return,
        };
        const Once = struct {
            var seen: std.atomic.Value(u8) = .init(0);
        };
        if (Once.seen.fetchOr(bit, .monotonic) & bit != 0) return;
        var pcs: [4]usize = @splat(0);
        var count: usize = 0;
        if (trace) |value| {
            count = @min(pcs.len, @min(value.index, value.instruction_addresses.len));
            for (value.instruction_addresses[0..count], 0..) |pc, index| pcs[index] = pc;
        }
        // A fixed four-PC envelope plus one same-image anchor permits offline
        // ASLR correction, with no frame walk, allocation, or symbol lookup.
        std.debug.print("SQL catalog conflict trace cause={s} count={d} anchor=0x{x:0>16} pc0=0x{x:0>16} pc1=0x{x:0>16} pc2=0x{x:0>16} pc3=0x{x:0>16}\n", .{ @errorName(err), count, @intFromPtr(&diagnoseCatalogConflictTrace), pcs[0], pcs[1], pcs[2], pcs[3] });
    }
}

const ImplicitFailureStage = enum { statement, commit, abort, abort_inspect, abort_rollback };
var implicit_failure_stages: std.atomic.Value(u8) = .init(0);
fn diagnoseImplicitFailure(stage: ImplicitFailureStage, phase: []const u8, mutation: bool, err: anyerror, _: ?*std.builtin.StackTrace) void {
    if (comptime @import("builtin").mode == .debug) {
        const bit = @as(u8, 1) << @backingInt(stage);
        if (implicit_failure_stages.fetchOr(bit, .monotonic) & bit != 0) return;
        std.debug.print("implicit SQL failure stage={s} phase={s} mutation={any} err={s}\n", .{ @tagName(stage), phase, mutation, @errorName(err) });
    }
}

test {
    _ = @import("memory_owner.zig");
    _ = @import("context_corpus.zig");
}

/// Normalize only snapshot admission failures, before the adapter publishes
/// rows or admits writes. Pure row normalization is also pre-admission; never
/// apply this classifier to an unknown mutation outcome or an advanced page.
pub fn statementReadAdmissionError(context: operation.RequestContext, err: anyerror) anyerror {
    const normalized = switch (read_errors.normalizeDistributedQueryOperationalError(err)) {
        error.ReadUnavailable, error.DistributedQueryUnavailable => error.SqlStatementReadUnavailable,
        else => |unchanged| unchanged,
    };
    return statementFailure(context, normalized);
}

/// Give scoped cancellation priority over temporary availability at the final
/// error boundary. This does not turn an admitted operation into a retryable
/// pre-admission failure: live requests retain their exact original error.
fn statementFailure(context: operation.RequestContext, err: anyerror) anyerror {
    const operational = read_errors.normalizeDistributedQueryOperationalError(err);
    switch (operational) {
        error.ReadUnavailable,
        error.DistributedQueryUnavailable,
        error.SqlStatementReadUnavailable,
        // Lock observations authorize against metadata before reading the
        // participant. Either barrier can consume the statement deadline.
        error.CatalogRoutingSnapshotTimeout,
        error.MetadataLinearizableReadTimeout,
        error.CatalogRoutingUnavailable,
        error.StorageOwnerAdmissionPending,
        => context.ensureActive() catch |expired| return expired,
        else => {},
    }
    return err;
}

fn statementNeedsReconciliation(err: anyerror) bool {
    // Include purpose-specific sequence, prepared-decision and lease outcomes,
    // not only generic mutation uncertainty. Private metadata ambiguity is
    // normalized by the owning SQL operation before it reaches the wire.
    return std.mem.eql(u8, diagnostic(err).code, "40003") or err == error.MetadataMutationOutcomeUnknown;
}

/// A bound logical table is already known to exist. Missing physical serving
/// state while opening its snapshot is availability, not SQL undefined_table.
/// This classifier must not be used during logical-name resolution, cursor
/// iteration after admission, or mutation outcome reconciliation.
fn physicalReadAdmissionError(context: operation.RequestContext, err: anyerror) anyerror {
    return statementReadAdmissionError(context, if (err == error.TableNotFound) error.ReadUnavailable else err);
}

test "SQL statement read admission distinguishes availability from corruption and unknown outcomes" {
    const live: operation.RequestContext = .{};
    const expired: operation.RequestContext = .{ .deadline_ns = 0 };
    var canceled = std.atomic.Value(bool).init(true);
    const stopped: operation.RequestContext = .{ .cancellation = operation.CancellationToken.fromAtomic(&canceled) };
    for ([_]anyerror{ error.CatalogRoutingSnapshotTimeout, error.MetadataLinearizableReadTimeout, error.CatalogRoutingUnavailable, error.StorageOwnerAdmissionPending }) |err| {
        try std.testing.expectEqual(err, statementFailure(live, err));
        try std.testing.expectEqual(error.DeadlineExceeded, statementFailure(expired, err));
        try std.testing.expectEqual(error.Canceled, statementFailure(stopped, err));
    }
    for ([_]anyerror{ error.GroupLeaderUnavailable, error.LeaderUnavailable, error.NotLeader, error.UnknownGroup, error.TopologyChanged, error.ReadIndexTimeout, error.ReadUnavailable, error.ConnectionRefused, error.AddressUnavailable, error.ConcurrencyUnavailable, error.ResourceTemporarilyUnavailable, error.StorageReadTemporarilyUnavailable, error.SqlStatementReadUnavailable }) |err| {
        try std.testing.expectEqual(err, statementFailure(live, err));
        try std.testing.expectEqual(error.DeadlineExceeded, statementFailure(expired, err));
        try std.testing.expectEqual(error.Canceled, statementFailure(stopped, err));
        try std.testing.expectEqual(error.SqlStatementReadUnavailable, statementReadAdmissionError(live, err));
        try std.testing.expectEqual(error.DeadlineExceeded, statementReadAdmissionError(expired, err));
        try std.testing.expectEqual(error.Canceled, statementReadAdmissionError(stopped, err));
    }
    for ([_]operation.RequestContext{ live, expired, stopped }) |context| {
        for ([_]anyerror{ error.TableNotFound, error.DeadlineExceeded, error.Cancelled, error.Forbidden, error.InvalidRetainedReadQuery, error.SqlRangeTrackingRequired, error.SqlMutationOutcomeUnknown, error.SqlTransactionOutcomeUnknown, error.MetadataMutationOutcomeUnknown, error.OutOfMemory, error.InternalFailure }) |err| {
            try std.testing.expectEqual(err, statementFailure(context, err));
            try std.testing.expectEqual(err, statementReadAdmissionError(context, err));
        }
    }
    try std.testing.expectEqual(error.SqlStatementReadUnavailable, physicalReadAdmissionError(live, error.TableNotFound));
    try std.testing.expectEqual(error.DeadlineExceeded, physicalReadAdmissionError(expired, error.TableNotFound));
    try std.testing.expectEqual(error.Canceled, physicalReadAdmissionError(stopped, error.TableNotFound));
}

test "SQL statement read admission calls native capture once without write authority" {
    const reads = @import("antfly_local_sources").api_table_read_source;
    const Fake = struct {
        failure: anyerror,
        captures: usize = 0,
        native_absent: bool = false,
        fn resolve(_: *anyopaque, a: std.mem.Allocator, _: operation.RequestContext, call: @import("../../../system_catalog/server_call.zig").Call) ![]u8 {
            if (call == .policy_publication_status) return a.dupe(u8, "null");
            try std.testing.expect(call == .resolve_many);
            return a.dupe(u8, "{\"revision\":3,\"tables\":[{\"table_id\":7,\"name\":\"physical\"}]}");
        }
        fn capture(raw: *anyopaque, _: std.mem.Allocator, scans: []const reads.RelationalStatementScan, consistency: @import("../../../raft/mod.zig").ReadConsistency) !reads.RelationalStatementRead {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.captures += 1;
            try std.testing.expectEqual(@as(usize, 1), scans.len);
            try std.testing.expectEqualStrings("physical", scans[0].table);
            try std.testing.expectEqual(.read_index, consistency);
            return self.failure;
        }
        fn open(raw: *anyopaque, _: std.mem.Allocator, table: []const u8, _: []const u8, _: []const u8, _: db_types.ScanOptions, consistency: @import("../../../raft/mod.zig").ReadConsistency) !?reads.RelationalReadView {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.captures += 1;
            try std.testing.expectEqualStrings("physical", table);
            try std.testing.expectEqual(.read_index, consistency);
            if (self.native_absent) return null;
            return self.failure;
        }
        fn guarded(raw: *anyopaque, _: std.mem.Allocator, scan_request: reads.RelationalStatementScan) !reads.RelationalStatementSnapshot.GuardedRead {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.captures += 1;
            try std.testing.expectEqualStrings("physical", scan_request.table);
            try std.testing.expect(scan_request.opts.include_range_proofs);
            return self.failure;
        }
    };
    for ([_]struct { failure: anyerror, expected: anyerror, native_absent: bool = false }{
        .{ .failure = error.GroupLeaderUnavailable, .expected = error.SqlStatementReadUnavailable },
        .{ .failure = error.ReadUnavailable, .expected = error.SqlStatementReadUnavailable },
        .{ .failure = error.TableNotFound, .expected = error.SqlStatementReadUnavailable },
        .{ .failure = error.SqlStatementReadUnavailable, .expected = error.SqlStatementReadUnavailable, .native_absent = true },
        .{ .failure = error.InvalidSqlBackendResponse, .expected = error.InvalidSqlBackendResponse },
        .{ .failure = error.SqlMutationOutcomeUnknown, .expected = error.SqlMutationOutcomeUnknown },
        .{ .failure = error.SqlRangeTrackingRequired, .expected = error.SqlRangeTrackingRequired },
    }) |case| {
        var fake: Fake = .{ .failure = case.failure, .native_absent = case.native_absent };
        var server = adapterTestServer();
        defer server.deinit();
        server.source = .{ .ptr = &fake, .vtable = &.{ .status = undefined, .system_catalog = Fake.resolve } };
        server.table_reads = .{ .ptr = &fake, .vtable = &.{ .lookup = undefined, .scan = undefined, .query = undefined, .open_relational_statement = Fake.capture, .open_relational_read = Fake.open } };
        server.table_writes = null;
        var identity: ?http_server.AuthenticatedIdentity = null;
        var adapter: Adapter = .{ .server = &server, .identity = &identity, .context = .{} };
        const table: catalog.Table = .{ .id = 7, .physical_name = "physical", .schema_version = 9, .columns = &.{}, .scope = .{ .database = "d", .namespace = "n", .name = "logical", .revision = 3 } };
        try std.testing.expectError(case.expected, Adapter.openStatement(&adapter, std.testing.allocator, &.{.{ .table = table, .request = .{ .fields = &.{}, .limit = 2 } }}));
        try std.testing.expectEqual(@as(usize, 1), fake.captures);
        fake.captures = 0;
        try std.testing.expectError(case.expected, Adapter.openNativeScan(&adapter, std.testing.allocator, table, .{ .fields = &.{}, .limit = 2 }));
        try std.testing.expectEqual(@as(usize, 1), fake.captures);
        fake.captures = 0;
        var observed: @import("../../transactions.zig").OwnedTransactionCommitRequest = .{};
        var snapshot: reads.RelationalStatementSnapshot = .{ .ptr = &fake, .vtable = &.{ .open = undefined, .open_guarded = Fake.guarded, .close = undefined } };
        adapter.dynamic_snapshot = &snapshot;
        adapter.dynamic_table = "physical";
        adapter.range_reads = &observed;
        try std.testing.expectError(case.expected, Adapter.openStatement(&adapter, std.testing.allocator, &.{.{ .table = table, .request = .{ .fields = &.{}, .limit = 2 } }}));
        try std.testing.expectEqual(@as(usize, 1), fake.captures);
        try std.testing.expectEqual(@as(usize, 0), observed.tables.len);
    }
}

// Parsed syntax equality excludes diagnostic positions and is charged to the
// invocation budget. Binding types are checked separately before proof reuse.
fn sameGraphSyntax(comptime T: type, left: T, right: T, budget: *@import("cypher").read_domains.Budget) anyerror!bool {
    if (!try budget.spend(1)) return false;
    return switch (@typeInfo(T)) {
        .@"struct" => blk: {
            inline for (@typeInfo(T).@"struct".field_names) |name| {
                if (comptime !std.mem.eql(u8, name, "span") and !(T == @import("cypher").ast.Query and std.mem.eql(u8, name, "source"))) {
                    if (!try sameGraphSyntax(@FieldType(T, name), @field(left, name), @field(right, name), budget)) break :blk false;
                }
            }
            break :blk true;
        },
        .@"union" => blk: {
            if (std.meta.activeTag(left) != std.meta.activeTag(right)) break :blk false;
            inline for (@typeInfo(T).@"union".field_names) |name| {
                if (std.meta.activeTag(left) == @field(std.meta.Tag(T), name))
                    break :blk try sameGraphSyntax(@FieldType(T, name), @field(left, name), @field(right, name), budget);
            }
            unreachable;
        },
        .pointer => |pointer| switch (pointer.size) {
            .one => try sameGraphSyntax(pointer.child, left.*, right.*, budget),
            .slice => blk: {
                if (left.len != right.len) break :blk false;
                for (left, right) |l, r| if (!try sameGraphSyntax(pointer.child, l, r, budget)) break :blk false;
                break :blk true;
            },
            else => @compileError("unsupported graph syntax pointer"),
        },
        .optional => if (left) |l| if (right) |r| try sameGraphSyntax(@typeInfo(T).optional.child, l, r, budget) else false else right == null,
        .array => blk: {
            for (left, right) |l, r| if (!try sameGraphSyntax(@typeInfo(T).array.child, l, r, budget)) break :blk false;
            break :blk true;
        },
        .void => true,
        else => left == right,
    };
}

const SettingOverlaySource = enum { durable_session, connection };

fn attachedSettingOverlay(source: SettingOverlaySource, caller: []const setting_catalog.OverlayEntry, durable: []const setting_catalog.OverlayEntry) ![]const setting_catalog.OverlayEntry {
    return switch (source) {
        .durable_session => durable,
        .connection => if (durable.len == 0) caller else error.SettingOverlayConflict,
    };
}

test "SQL attached setting overlay keeps HTTP durable authority separate from pgwire connection state" {
    const caller = [_]setting_catalog.OverlayEntry{.{ .identity = .{ .id = 1, .generation = 1 }, .value = .{ .integer = 99 } }};
    const durable = [_]setting_catalog.OverlayEntry{.{ .identity = .{ .id = 1, .generation = 1 }, .value = .{ .integer = 5 } }};
    const http = try attachedSettingOverlay(.durable_session, &caller, &durable);
    try std.testing.expectEqual(@as(i64, 5), http[0].value.integer);
    const pgwire = try attachedSettingOverlay(.connection, &caller, &.{});
    try std.testing.expectEqual(@as(i64, 99), pgwire[0].value.integer);
    try std.testing.expectError(error.SettingOverlayConflict, attachedSettingOverlay(.connection, &caller, &durable));
}

test "SQL attached setting overlay refresh observes a setting committed after attachment" {
    const alloc = std.testing.allocator;
    var registry = @import("../../transactions.zig").SessionRegistry.init(null);
    defer registry.deinit(alloc);
    const Fixture = struct {
        const definitions = [_]setting_catalog.Definition{.{
            .identity = .{ .id = 1, .generation = 1 },
            .name = "app.limit",
            .kind = .integer,
            .session_writable = true,
            .default = .{ .integer = 3 },
        }};
        fn load(_: *anyopaque, _: std.mem.Allocator, scope: setting_catalog.Scope) !setting_catalog.RawSnapshot {
            return .{ .scope = scope, .epoch = 1, .definitions = &definitions };
        }
    };
    var marker: u8 = 0;
    const owner: setting_catalog.Owner = .{ .ptr = &marker, .load = Fixture.load };
    const begun = try registry.beginForPrincipal(alloc, .{ .sql = .{ .database = "main", .namespace = "public", .isolation = .read_committed, .mode = .read_write } }, 7, "alice");
    const guard = try registry.mutation(alloc, begun.txn_id, 7);
    try registry.setSqlSetting(alloc, guard, "alice", owner, "app.limit", .{ .integer = 5 }, false);
    // Model an attachment that precedes another request's committed SET;
    // the lease-held read must not reuse this earlier owned snapshot.
    var attached = (try registry.getSqlState(alloc, begun.txn_id)).?;
    defer attached.deinit(alloc);
    {
        const mutation_lease = registry.tryAcquireCommitExecution(begun.txn_id) orelse return error.TestExpectedSessionLease;
        defer mutation_lease.release();
        try registry.setSqlSetting(alloc, guard, "alice", owner, "app.limit", .{ .integer = 7 }, false);
    }
    const lease = registry.tryAcquireCommitExecution(begun.txn_id) orelse return error.TestExpectedSessionLease;
    defer lease.release();
    var refreshed = try registry.admitSqlStatement(alloc, alloc, guard, "alice", null);
    defer refreshed.state.deinit(alloc);
    defer refreshed.staged.deinit(alloc);
    const overlay = try attachedSettingOverlay(.durable_session, attached.setting_active.items, refreshed.state.setting_active.items);
    try std.testing.expectEqual(@as(i64, 5), attached.setting_active.items[0].value.integer);
    try std.testing.expectEqual(@as(i64, 7), overlay[0].value.integer);
}

pub fn supportsRangeGuards(server: *const http_server.ApiHttpServer) bool {
    const reads = server.table_reads orelse return false;
    const writes = server.table_writes orelse return false;
    return reads.supports_sql_range_guards and writes.supports_sql_range_guards and
        reads.vtable.open_relational_statement != null and
        (writes.vtable.commit_transaction_with_id != null or writes.vtable.commit_transaction_with_id_with_cancellation != null);
}

fn rejectTransactionalDdl(statement: ast.Statement) !void {
    if (statement == .catalog_ddl and statement.catalog_ddl.kind == .database and statement.catalog_ddl.action == .drop) return error.SqlDdlInsideTransaction;
    if (statement == .catalog_ddl and statement.catalog_ddl.action == .maintenance and statement.catalog_ddl.maintenance.?.operation == .vacuum) return error.SqlMaintenanceInTransaction;
    if (statement == .catalog_ddl and statement.catalog_ddl.concurrently) return error.SqlConcurrentDdlInTransaction;
    // Catalog and publication operations have their own durable commit
    // boundary; a surrounding SQL ROLLBACK cannot undo them.
    if (@import("antfly_local_sources").sql_ddl_runtime.accepts(statement)) return error.SqlDdlInTransaction;
}

const ReceiptWaitBudget = @import("antfly_local_sources").sql_read_requirements.WaitBudget;

/// One completion owner for implicit mutations and lazy advisory reads. A read
/// keeps its original statement snapshot and clock when its first advisory
/// effect starts a transaction; it must not switch snapshot/staging semantics.
const ImplicitTransaction = struct {
    root: *Adapter,
    session: *@import("antfly_local_sources").sql_session.Session,
    coordinator: *@import("../session/session.zig").Coordinator,
    phase: enum { dormant, active, deciding, done } = .dormant,
    mutation: bool = false,
    owned_transaction_id: ?[16]u8 = null,
    completed_outcome: ?@import("antfly_local_sources").sql_session.CommitOutcome = null,

    pub fn transaction(self: *ImplicitTransaction) ![16]u8 {
        try self.root.context.ensureActive();
        if (self.phase == .dormant) {
            if (self.root.sequence_owner != null) {
                // nextval may precede this first advisory effect. Publish its
                // nontransactional postimage before BEGIN changes attachment.
                try @import("sequence_execution.zig").flush(self.root);
                const store = self.root.server.txn_sessions.durable orelse return error.SqlConnectionUnavailable;
                var connection = try @import("../session/connections.zig").loadWithCommand(store, self.root.server.alloc, self.root.connection_id orelse return error.SqlConnectionNotFound, self.session.scope.principal, self.root.server.localSessionNodeId(), @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms, self.root.context.sql_command_fence);
                defer connection.deinit();
                const owner: *@import("../session/session.zig").Adapter = @ptrCast(@alignCast(self.session.owner.ptr));
                owner.connection_revision = connection.value.revision;
            }
            _ = try self.session.execute(.{ .begin = .{ .isolation = .read_committed } });
            self.phase = .active;
            self.owned_transaction_id = self.session.transaction_id;
            if (self.root.sequence_owner) |owner| {
                owner.transaction = self.session.transaction_id;
                owner.flushed = false;
            }
        }
        if (self.phase != .active) return error.SqlTransactionNotActive;
        return self.session.transaction_id orelse error.SqlTransactionNotActive;
    }

    fn finish(self: *ImplicitTransaction) !void {
        if (self.phase == .dormant or self.phase == .done) return;
        std.debug.assert(self.phase == .active);
        try @import("sequence_execution.zig").flush(self.root);
        // Once decision admission starts, errors retain its reconciliation ID.
        // Never turn a lost COMMIT reply into a second, contradictory ROLLBACK.
        self.root.outcome_transaction_id = std.fmt.bytesToHex(self.session.transaction_id.?, .lower);
        self.phase = .deciding;
        const result = self.session.execute(.commit) catch |err| {
            diagnoseImplicitFailure(.commit, @tagName(self.phase), self.mutation, err, @errorReturnTrace());
            // A definite pre-seal error may still use bounded rollback. Once
            // sealed, the source and decision journal own recovery instead.
            var state = self.root.server.txn_sessions.getSqlState(self.root.server.alloc, self.session.transaction_id.?) catch return error.SqlTransactionOutcomeUnknown;
            defer if (state) |*value| value.deinit(self.root.server.alloc);
            if (state) |value| {
                if (!value.execution_started and value.terminal == null and !value.terminal_prepare and !value.terminal_abort) self.phase = .active;
            }
            return err;
        };
        const commit = result.commit orelse return error.InvalidSqlBackendResponse;
        switch (commit.outcome) {
            .committed, .committed_pending, .committed_repair_required => {
                if (self.coordinator.context.sql_command_fence != null)
                    try @import("../session/prepared_coordinator.zig").drainSessionCompletion(self.root.server, commit.reconciliation_id, self.coordinator.context);
                self.phase = .done;
                self.completed_outcome = commit.outcome;
            },
            .aborted => {
                if (self.coordinator.context.sql_command_fence != null)
                    try @import("../session/prepared_coordinator.zig").drainSessionCompletion(self.root.server, commit.reconciliation_id, self.coordinator.context);
                self.phase = .done;
                self.root.outcome_transaction_id = null;
                return @import("antfly_local_sources").sql_session.abortError(commit);
            },
            .unknown => return error.SqlTransactionOutcomeUnknown,
        }
    }

    fn retireReadLocks(self: *ImplicitTransaction) !void {
        if (self.phase == .dormant or self.phase == .done) return;
        if (self.phase != .active or self.mutation) return error.SqlTransactionOutcomeUnknown;
        const id = self.owned_transaction_id orelse return error.SqlTransactionOutcomeUnknown;
        if (self.session.transaction_id == null or !std.mem.eql(u8, &self.session.transaction_id.?, &id)) return error.SqlTransactionOutcomeUnknown;
        const guard = try @import("../session/session.zig").Adapter.admissionFor(self.session.owner, id);
        // Keep nontransactional sequence state at its existing explicit flush
        // boundary, before detaching this read-only transaction attachment.
        try @import("sequence_execution.zig").flush(self.root);
        // A terminal read still has to detach from this command. Releasing
        // here and trying again in rollback lets upkeep take the stripe in
        // between, turning a confirmed retirement into an unknown outcome.
        const lease = try self.coordinator.acquireRollbackExecution(id);
        defer lease.release();
        self.coordinator.borrowed_execution = &lease;
        defer self.coordinator.borrowed_execution = null;
        const previous_outcome = self.root.outcome_transaction_id;
        self.root.outcome_transaction_id = std.fmt.bytesToHex(id, .lower);
        self.phase = .deciding;
        const completed = @import("../session/prepared_coordinator.zig").retireReadLocks(self.root.server, self.root.identity.*, &lease, self.coordinator.context, guard) catch |err| {
            var state = self.root.server.txn_sessions.getSqlState(self.root.server.alloc, id) catch return error.SqlTransactionOutcomeUnknown;
            defer if (state) |*value| value.deinit(self.root.server.alloc);
            if (state) |value| if (!value.execution_started and value.terminal == null and !value.terminal_prepare and !value.terminal_abort) {
                self.phase = .active;
            };
            return err;
        };
        // Only canonical cancellation + complete native release can detach.
        // A lost reply retains this exact read purpose and never seals output.
        if (completed.outcome != .aborted) return error.SqlTransactionOutcomeUnknown;
        try self.finishRetiredRead(id, previous_outcome);
    }

    fn finishRetiredRead(self: *ImplicitTransaction, id: [16]u8, previous_outcome: ?[32]u8) !void {
        try rollbackOwnedSession(self.session, id);
        self.session.transaction_id = null;
        self.phase = .done;
        self.completed_outcome = .aborted;
        // Only the internal lock transaction was retired. The parent SQL
        // command still owns its original result and delivery receipt.
        self.root.outcome_transaction_id = previous_outcome;
    }

    fn abort(self: *ImplicitTransaction) !void {
        if (self.phase != .active) return;
        errdefer self.retireFailedOwner();
        // Request cancellation must not orphan an implicit transaction's
        // grants. This is bounded control work using the original command
        // fence; the accepting writer still rejects lost/expired authority.
        const previous = self.coordinator.context;
        defer self.coordinator.context = previous;
        self.coordinator.context = @import("../session/session.zig").cleanupContext(previous);
        const previous_root_context = self.root.context;
        defer self.root.context = previous_root_context;
        self.root.context = self.coordinator.context;
        const id = self.owned_transaction_id orelse self.session.transaction_id orelse return error.SqlTransactionOutcomeUnknown;
        if (self.session.transaction_id) |attached| if (!std.mem.eql(u8, &attached, &id)) return error.SqlTransactionOutcomeUnknown;
        self.root.outcome_transaction_id = std.fmt.bytesToHex(id, .lower);
        // PostgreSQL sequence session state survives statement rollback. Flush
        // it while its exact connection attachment is still present.
        try @import("sequence_execution.zig").flush(self.root);
        // The owner confirms native release before detaching a scoped
        // transaction. A later read can expire after both already succeeded.
        try rollbackOwnedSession(self.session, id);
        self.session.transaction_id = null;
        self.phase = .done;
        // The selected coordinator has proved completion and released its
        // scope. A known abort has no remaining reconciliation debt.
        self.root.outcome_transaction_id = null;
    }

    /// An inner owner may already have durably aborted this exact session.
    /// Absence is not proof: its authenticated terminal ABORT permits only
    /// idempotent owner completion, not another decision. Drain durable ACKs.
    fn rollbackOwnedSession(session: *@import("antfly_local_sources").sql_session.Session, id: [16]u8) !void {
        const current = session.owner.vtable.inspect(session.owner.ptr, session.scope, id) catch |err| {
            diagnoseImplicitFailure(.abort_inspect, "owned", true, err, null);
            return err;
        };
        if (!std.mem.eql(u8, &current.id, &id)) return error.InvalidSqlBackendResponse;
        switch (current.state) {
            // The inner coordinator may have finished ABORT already, but
            // its owner still must detach this exact durable connection ID.
            // Do not use Session.execute: active() rejects terminal states.
            .aborted => try session.owner.vtable.rollback(session.owner.ptr, session.scope, id),
            .active, .failed => {
                const attached = session.transaction_id orelse return error.SqlTransactionOutcomeUnknown;
                if (!std.mem.eql(u8, &attached, &id)) return error.SqlTransactionOutcomeUnknown;
                _ = session.execute(.rollback) catch |err| {
                    diagnoseImplicitFailure(.abort_rollback, "owned", true, err, null);
                    return err;
                };
            },
            .committed, .prepared, .committing, .uncertain => return error.SqlTransactionOutcomeUnknown,
        }
    }

    fn failure(self: *ImplicitTransaction, err: anyerror) anyerror {
        if (self.phase != .dormant) diagnoseImplicitFailure(.statement, @tagName(self.phase), self.mutation, err, @errorReturnTrace());
        // A proposed decision may never be contradicted by a fresh rollback.
        // Likewise, losing the cleanup reply cannot prove lock release. Its
        // durable receipt and source outbox retain recovery ownership.
        if (self.phase == .deciding) return error.SqlTransactionOutcomeUnknown;
        if (statementNeedsReconciliation(err)) {
            if (self.phase == .active) {
                if (self.root.outcome_transaction_id == null) {
                    if (self.session.transaction_id) |id|
                        self.root.outcome_transaction_id = std.fmt.bytesToHex(id, .lower);
                }
                self.phase = .deciding;
            }
            return if (err == error.MetadataMutationOutcomeUnknown) error.SqlTransactionOutcomeUnknown else err;
        }
        self.abort() catch |cleanup_error| {
            diagnoseImplicitFailure(.abort, @tagName(self.phase), self.mutation, cleanup_error, @errorReturnTrace());
            return error.SqlTransactionOutcomeUnknown;
        };
        // Cleanup proves transaction completion, not that a cursor never
        // advanced. Preserve the original admission/iteration distinction.
        const classified = statementFailure(self.root.context, err);
        if (!self.mutation) return classified;
        const operational = read_errors.normalizeDistributedQueryOperationalError(classified);
        if (classified == error.IntegrityCatalogUnavailable or operational == error.ReadUnavailable or
            operational == error.DistributedQueryUnavailable or operational == error.SqlStatementReadUnavailable)
        {
            self.root.context.ensureActive() catch |expired| return expired;
            // Cleanup proves no row mutation committed, not that evaluation
            // never started. Do not advertise the read-admission classifier
            // that permits automatic preparation/SQL replay.
            return error.SqlMutationNotAppliedBusy;
        }
        return @import("antfly_local_sources").sql_errors.notApplied(classified);
    }
    fn retireFailedOwner(self: *ImplicitTransaction) void {
        // An implicit transaction must not become a client-owned explicit
        // transaction after cleanup fails. Close through the existing durable
        // source outbox; native decision barriers still precede lock release.
        const store = self.root.server.txn_sessions.durable orelse return;
        const connection = self.root.connection_id orelse return;
        const fence = self.root.context.sql_command_fence orelse return;
        self.root.server.sql_connection_admission.requireRetirement(self.root.server.embedding_provider_runtime.io, .init(connection, self.session.scope.principal), fence.command);
        const cleanup = @import("../session/session.zig").cleanupContext(.{});
        for (0..8) |_| {
            var current = (producer.loadControlled(store, self.root.server.alloc, connection, cleanup) catch return) orelse return;
            defer current.deinit();
            if (current.value.ticket == null or !std.meta.eql(current.value.ticket.?.command, fence.command) or
                !current.value.registration.lease.backend.eql(fence.backend)) return;
            if (!current.value.recovery) producer.requestRecovery(store, current.value.principal, current.value, cleanup) catch |err| switch (err) {
                error.SqlConnectionChanged => continue,
                else => return,
            };
            // The durable closure intent now prevents another body from taking
            // this owner. An unsealed implicit transaction can be detached;
            // a sealed decision remains in the existing recovery graph.
            if (self.session.transaction_id) |id| if (self.root.server.txn_sessions.removeBeforeExecution(self.root.server.alloc, id)) {
                self.session.transaction_id = null;
                self.root.outcome_transaction_id = null;
            };
            return;
        }
    }
    const producer = @import("../session/command_producer.zig");
};

pub const Adapter = struct {
    const StatementCommand = struct {
        adapter: *Adapter,
        alloc: std.mem.Allocator,
        journal: @import("../session/command_mutations.zig").Journal,
        unique: ?*@import("antfly_local_sources").api_relational_integrity_commit.UniqueAdmission = null,
        unique_snapshot: ?@import("../../../metadata/api.zig").AdminSnapshot = null,
        event_view: ?[]const @import("antfly_local_sources").api_distributed_txn_contract.TableCommitRequest = null,
        targets: std.StringHashMapUnmanaged(catalog.Table) = .empty,
        scope_bound: bool = false,
        trigger_broker: ?*@import("../triggers/commit.zig").Broker = null,
        trigger_scope: ?*const usize = null,
        trigger_step_columns: std.AutoHashMapUnmanaged(usize, []const []const u8) = .empty,
        fn setTriggerScope(raw: *anyopaque, ordinal: *const usize) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.trigger_scope != null) return error.InvalidSqlBackendResponse;
            self.trigger_scope = ordinal;
        }
        fn beginTriggerStep(raw: *anyopaque, ordinal: usize, binding: @import("antfly_local_sources").sql_describe.BoundStatement, statement: ast.Statement) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const table = binding.table orelse return;
            if (!table.has_triggers and !table.has_incoming_foreign_keys and !(table.trigger_functions_active and table.incoming_foreign_keys == null)) return;
            const a = self.journal.arena.allocator();
            if (self.trigger_broker == null) self.trigger_broker = try @import("../triggers/commit.zig").Broker.create(a, self.adapter);
            const broker = self.trigger_broker.?;
            try broker.beginStatement(table, statement);
            try self.trigger_step_columns.put(a, ordinal, broker.updateNames(table.id));
        }
        fn endTriggerStep(raw: *anyopaque, _: usize, binding: @import("antfly_local_sources").sql_describe.BoundStatement, statement: ast.Statement) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const table = binding.table orelse return;
            if (!table.has_triggers and !table.has_incoming_foreign_keys and !(table.trigger_functions_active and table.incoming_foreign_keys == null)) return;
            try (self.trigger_broker orelse return error.SqlTriggerCoordinationRequired).endStatement(table, statement);
        }
        fn prepareTriggerRow(self: *@This(), table: catalog.Table, mutation: *catalog.Mutation) !bool {
            if (!table.has_triggers) return false;
            const ordinal = self.trigger_scope orelse return error.SqlTriggerCoordinationRequired;
            const columns = self.trigger_step_columns.get(ordinal.*) orelse return error.SqlTriggerCoordinationRequired;
            return (self.trigger_broker orelse return error.SqlTriggerCoordinationRequired).prepareSql(table, mutation, columns);
        }
        fn bind(raw: *anyopaque, binding: @import("antfly_local_sources").sql_describe.BoundStatement) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.scope_bound or self.unique != null) return error.InvalidSqlBackendResponse;
            const graph = binding.effect_graph orelse return error.InvalidSqlBackendResponse;
            for (graph.steps) |step| if (step.mutation) if (step.binding.table) |table| try self.noteTarget(table);
            if (graph.root.mutation) if (graph.root.binding.table) |table| try self.noteTarget(table);
            self.scope_bound = true;
        }
        fn noteTarget(self: *@This(), table: catalog.Table) !void {
            if (self.targets.getPtr(table.physical_name)) |previous| {
                if (previous.id != table.id or previous.schema_version != table.schema_version) return error.RowPolicyCatalogChanged;
                const left = previous.scope orelse return error.InvalidSqlBackendResponse;
                const right = table.scope orelse return error.InvalidSqlBackendResponse;
                if (left.revision != right.revision or !std.mem.eql(u8, left.database, right.database) or !std.mem.eql(u8, left.namespace, right.namespace) or !std.mem.eql(u8, left.name, right.name)) return error.RowPolicyCatalogChanged;
                if (self.scope_bound and table.sql_required_privileges & ~previous.sql_required_privileges != 0) return error.RowPolicyCatalogChanged;
                previous.sql_required_privileges |= table.sql_required_privileges;
                previous.sql_native_rights |= table.sql_native_rights;
                previous.sql_select_required = previous.sql_select_required or table.sql_select_required;
                return;
            }
            if (self.scope_bound) return error.RowPolicyCatalogChanged;
            try self.adapter.requireUnprotectedMutation(self.alloc, table);
            try self.targets.put(self.journal.arena.allocator(), table.physical_name, table);
        }
        fn integrityRead(raw: *anyopaque, a: std.mem.Allocator, physical: []const u8) !?operation.RowPolicyIntegrityRead.Proof {
            const self: *@This() = @ptrCast(@alignCast(raw));
            var table = self.targets.get(physical) orelse return error.RowPolicyCatalogChanged;
            table.row_policy_purpose = .integrity;
            const token = try self.adapter.rowPolicyProof(a, table) orelse return null;
            return .{ .token = token, .database = (table.scope orelse return error.InvalidSqlBackendResponse).database };
        }
        fn uniqueOwner(self: *@This()) !*@import("antfly_local_sources").api_relational_integrity_commit.UniqueAdmission {
            if (self.unique) |value| return value;
            const adapter = self.adapter;
            var snapshot = (try adapter.server.source.adminSnapshot()) orelse return error.IntegrityCatalogUnavailable;
            errdefer adapter.server.source.freeAdminSnapshot(&snapshot);
            const previous = if (adapter.staged) |staged| try staged.distributedTables(self.alloc) else null;
            defer if (previous) |view| view.deinit();
            var control = adapter.context;
            var targets = self.targets.valueIterator();
            while (targets.next()) |table| if (try @import("../catalog/relation_lifetimes.zig").ownerMinterForRelation(adapter.server, control, table.sql_persistence)) |minter| {
                control.sql_relation_owner_minter = minter;
            };
            control.row_policy_integrity_read = .{ .ptr = self, .authorize = integrityRead };
            self.unique = try @import("antfly_local_sources").api_relational_integrity_commit.UniqueAdmission.create(self.alloc, adapter.server.table_reads orelse return error.UnsupportedSqlExecution, snapshot.tables, snapshot.ranges, if (previous) |view| view.tables else &.{}, control, if (adapter.staged) |staged| staged.constraint_timing.items else &.{});
            self.unique_snapshot = snapshot;
            return self.unique.?;
        }
        fn finish(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const adapter = self.adapter;
            const id = adapter.active_transaction orelse return error.SqlTransactionNotActive;
            if (self.journal.events.items.len == 0 and self.trigger_broker == null) return;
            const a = self.journal.arena.allocator();
            var statement = try self.journal.folded(a);
            if (self.trigger_broker) |broker| try @import("../../relational_session_statement.zig").enlistStatementTables(a, &statement, try broker.statementTables(a));
            if (statement.tables.len == 0) return;
            self.event_view = try self.journal.distributedEvents(a);
            _ = (try adapter.server.txn_sessions.stageValidated(adapter.server.alloc, adapter.admitted_mutation orelse return error.SqlTransactionNotActive, &statement, .{ .ptr = adapter, .validate = validateStaged })) orelse return error.SqlTransactionNotActive;
            adapter.ranges_staged = true;
            adapter.outcome_transaction_id = std.fmt.bytesToHex(id, .lower);
        }
        fn abort(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.adapter.command = null;
            const a = self.alloc;
            if (self.unique) |unique| unique.deinit();
            if (self.unique_snapshot) |*snapshot| self.adapter.server.source.freeAdminSnapshot(snapshot);
            if (self.trigger_broker) |broker| broker.deinit();
            self.trigger_step_columns.deinit(self.journal.arena.allocator());
            self.journal.deinit();
            a.destroy(self);
        }
    };
    /// A join and all its subqueries share a single policy read set. The
    /// arena belongs to the HTTP operation, never to the plan cache.
    pub const TenantPolicies = struct {
        const Stamp = @import("antfly_local_sources").system_catalog_policies.PublicationStamp;
        const Cut = struct { generation: u64, epoch: u64, schema: u32, whole_tenant: bool = false, portable: bool = false, writer_version: u8 = 0 };
        allocator: std.mem.Allocator,
        cuts: std.AutoHashMapUnmanaged(u64, Cut) = .empty,
        owners: std.AutoHashMapUnmanaged(u64, @import("tenant_routing.zig").Pin) = .empty,

        pub fn record(self: *TenantPolicies, id: u64, observed: Cut) !void {
            const entry = try self.cuts.getOrPut(self.allocator, id);
            if (entry.found_existing and !std.meta.eql(entry.value_ptr.*, observed)) return error.Forbidden;
            entry.value_ptr.* = observed;
        }

        pub fn validate(self: *TenantPolicies, root: *Adapter) !void {
            var pins = self.owners.valueIterator();
            while (pins.next()) |pin| try pin.validate(self.allocator, root);
            var internal = root.context;
            internal.row_policy_install_authority = true;
            var it = self.cuts.iterator();
            while (it.next()) |entry| {
                try internal.ensureActive();
                const id = entry.key_ptr.*;
                const bytes = try root.server.source.systemCatalog(self.allocator, internal, .{ .policy_publication_status = id });
                const stamp = record_reader.parseFromSliceLeaky(Stamp, self.allocator, bytes, .{ .ignore_unknown_fields = true }) catch return error.Forbidden;
                try stamp.validateShape();
                if (stamp.table_id != id or stamp.phase != .active) return error.Forbidden;
                const current = try stamp.servingAuthority() orelse return error.Forbidden;
                const expected = entry.value_ptr.*;
                if (stamp.schema_version != expected.schema or current.generation != expected.generation or current.catalog_epoch != expected.epoch) return error.Forbidden;
            }
        }
    };
    /// Set exclusively by the fixed retrieval projection in the HTTP worker.
    tenant_retrieval: bool = false,
    binding_partition: ?u64 = null,
    partition_resource: ?[]const u8 = null,
    copying_root: ?u64 = null,
    tenant_index_table: ?u64 = null,
    tenant_policies: ?*TenantPolicies = null,
    tenant_commit: ?*@import("tenant_block.zig").Commit = null,

    sql_authority: ?@import("antfly_local_sources").system_catalog_privileges.Authority = null,
    /// Once a native read is retained, statistics attachment is cache-only.
    statistics_reads_started: bool = false,
    /// COPY input retains ordinary write authority but cannot target active RLS.
    copy_input: bool = false,
    copy_freeze_requested: bool = false,
    copy_freeze_description: bool = false,
    copy_has_active_cursor: bool = false,
    copy_freeze_origin: ?@import("../copy/frozen_births.zig").Origin = null,
    /// Exact non-DML table intent supplied by a trusted SQL producer. Zero
    /// keeps ordinary admin-only DDL admission; this is never client input.
    table_privileges: u16 = 0,
    copy_filter: ?catalog.CopyFilter = null,
    statement_instant: ?catalog.Clock.Instant = null,
    lake_visibility: enum { committed, accepted } = .committed,
    read_requirements: @import("antfly_local_sources").sql_read_requirements.Requirements = .{},
    receipt_wait_budget: ReceiptWaitBudget = .{},
    shared_receipt_wait_budget: ?*ReceiptWaitBudget = null,
    /// Optional output owned by one synchronous context source read. Only
    /// the actual execution binding can identify its membership table.
    context_corpus_id: ?*?u64 = null,
    /// A transport may consume borrowed result columns within the same policy,
    /// settings and snapshot scope as ordinary execution. Mutation and active
    /// transaction paths continue to own their acknowledgement result.
    read_delivery: ?struct {
        /// Internal sinks may consume under the live transaction execution
        /// lease. Public delivery keeps its existing post-stage contract.
        in_transaction: bool = false,
        ptr: *anyopaque,
        deliver: *const fn (*anyopaque, std.mem.Allocator, *@import("antfly_local_sources").sql_read_stream.Stream) anyerror!@import("antfly_local_sources").sql_runtime.Result,
    } = null,
    server: *http_server.ApiHttpServer,
    backend_pid: i32 = 0,
    notification_interest: ?*bool = null,
    identity: *?http_server.AuthenticatedIdentity,
    context: operation.RequestContext,
    /// The stream owns this slot for as long as its linked cursors. Only
    /// the active, synchronous pull borrows a request. Keep the original
    /// statement's identity, grants and hard deadline intact on suspension.
    page_request: ?*const PageRequest = null,
    database: []const u8 = "default",
    namespace: []const u8 = "public",
    /// Borrowed from the pinned connection request, never retained by a plan.
    ddl_guard: ?@import("../catalog/ddl_binding.zig").Guard = null,
    /// Ordered lookup shared by reads, mutations and DDL. Borrowed from the
    /// pinned request/session or owned_lookup_path, never retained by a plan.
    ddl_search_path: ?*const @import("../../../pgwire/search_path.zig").Path = null,
    owned_lookup_path: ?@import("../../../pgwire/search_path.zig").Path = null,
    decision_provider: ?@import("antfly_local_sources").functions_decisions.DecisionProvider = null,
    sequence_state: ?@import("antfly_local_sources").sql_sequence_session.Borrowed = null,
    sequence_owner: ?*@import("sequence_execution.zig").Owner = null,
    routine_owner: ?*@import("routine_execution.zig").Owner = null,
    notice_sink: ?catalog.notices.Sink = null,
    /// Canonical accepted DDL notices; never delivered by the predecision VM.
    result_ddl_notices: []const catalog.notices.Notice = &.{},
    /// Pgwire retains the original durable owner scope independently of its
    /// mutable, freshly authorized lookup namespace. HTTP leaves this null.
    session_namespace: ?[]const u8 = null,
    inherit_session_database: bool = false,
    inherit_session_namespace: bool = false,
    revision: ?u64 = null,
    missing_target_epoch: ?@import("antfly_local_sources").system_catalog_relation_reconciliation.Epoch = null,
    target: ?system_catalog.Target = null,
    managed_read: @import("managed_relation.zig").ReadRequirements = .{},
    managed_point_write: ?@import("managed_relation.zig").PointWrite = null,
    managed_operation: ?@import("managed_relation.zig").TrackedExecution = null,
    managed_operation_affected: ?u8 = null,
    outcome_transaction_id: ?[32]u8 = null,
    reports_existing_commit: bool = false,
    durable_http_session: bool = false,
    session_id: ?[]const u8 = null,
    /// Durable idle HTTP connection identity, never an alias for session_id.
    connection_id: ?[32]u8 = null,
    connection_revision: ?u64 = null,
    connection_generation: ?u64 = null,
    result_session_id: ?[32]u8 = null,
    transaction_status: @import("antfly_local_sources").sql_session.Status = .idle,
    active_transaction: ?[16]u8 = null,
    active_private_mutation: bool = false,
    active_catalog_generations: ?*const @import("../../../metadata/sql/relation_lifecycle/generation_intents.zig").Pending = null,
    /// Borrowed only while an autocommit read is executing. Bound routines,
    /// operators and casts reach the same provider as direct SQL calls.
    implicit_advisory: ?*ImplicitTransaction = null,
    read_lock_completion: ?*ReadLockCompletion = null,
    data_lock_owner: ?*@import("../session/table_lock_execution.zig").Owner = null,
    lock_provider: @import("antfly_local_sources").sql_locking.Provider = .{
        .ptr = undefined,
        .authorize_table = @import("../session/table_lock_execution.zig").authorize,
        .authorize_rows = @import("../session/table_lock_execution.zig").authorizeRows,
        .require_explicit_transaction = @import("../session/table_lock_execution.zig").explicit,
        .table = @import("../session/table_lock_execution.zig").table,
        .row = @import("../session/table_lock_execution.zig").row,
    },
    active_subtransaction: u64 = 0,
    active_write_version: ?u64 = null,
    connection_mutation: ?@import("../../transactions.zig").Mutation = null,
    admitted_mutation: ?@import("../../transactions.zig").Mutation = null,
    accepted_lake_repeatable: bool = false,
    staged: ?*@import("../../transactions.zig").OwnedTransactionCommitRequest = null,
    command: ?*StatementCommand = null,
    range_reads: ?*@import("../../transactions.zig").OwnedTransactionCommitRequest = null,
    dynamic_snapshot: ?*@import("antfly_local_sources").api_table_read_source.RelationalStatementSnapshot = null,
    // Binding must authorize every source before a transaction contacts owners.
    // The slot belongs to the execution lease and retains the published cut.
    pending_transaction_cut: ?struct { id: db_types.TxnId, slot: *?*@import("retained_snapshot.zig").Shared, stream_execution: ?@import("../../transactions.zig").SessionRegistry.CommitExecution = null } = null,
    dynamic_table: ?[]const u8 = null,
    ranges_staged: bool = false,
    inserting: bool = false,
    refresh_definition_view: ?u64 = null,
    index_attribution_sink: ?@import("cypher").backend.IndexObserver = null,
    prepared_bindings: ?[]const @import("../session/prepared.zig").Binding = null,
    setting_overlay: []const setting_catalog.OverlayEntry = &.{},
    setting_baseline: ?[]const setting_catalog.OverlayEntry = null,
    /// Pgwire supplies its own connection-owned overlay. HTTP attached
    /// sessions always read the durable transaction overlay instead.
    setting_overlay_source: SettingOverlaySource = .durable_session,
    expected_setting_epoch: ?u64 = null,
    collect_prepared_bindings: ?*std.ArrayListUnmanaged(@import("../session/prepared.zig").Binding) = null,
    collect_view_authorities: ?*std.ArrayListUnmanaged(*const @import("read_authority.zig").Context) = null,
    /// Statement-owned proofs retain table/schema/authority/purpose identity.
    /// Ordinary and normalization reads share an absent publication; signed
    /// tokens stay purpose-specific. Owners fence every scan against the exact
    /// serving generation, including a publication changed mid-read.
    policy_proofs: ?std.AutoHashMapUnmanaged(@import("read_authority.zig").ProofKey, ?[]u8) = null,
    /// All graph inputs of one SQL execution reuse the first catalog cut for
    /// each immutable table ID. Owned separately from transient bind arenas.
    statement_index_catalogs: ?std.AutoHashMapUnmanaged(u64, []u8) = null,
    graph_parameters: []const std.json.Value = &.{},
    graph_parameter_cells: ?[]const @import("antfly_local_sources").sql_scalar.Datum = null,
    /// Materialize only arguments actually crossing into a graph expression;
    /// ordinary SQL retains its native parameter frame without a JSON copy.
    fn graphParameter(self: *Adapter, a: std.mem.Allocator, index: usize) !std.json.Value {
        if (index == 0) return error.InvalidSqlParameters;
        if (self.graph_parameter_cells) |cells| {
            if (index > cells.len) return error.InvalidSqlParameters;
            const cell = cells[index - 1];
            if (cell.sql_null) return .null;
            if (cell.array) |array| return @import("antfly_local_sources").sql_array_wire.toJsonLeaky(a, array.*, .{});
            if (cell.numeric) |number| {
                const numeric = @import("antfly_local_sources").sql_numeric_value;
                var context: numeric.Context = .{ .alloc = a };
                return .{ .number_string = try numeric.format(&context, number.*) };
            }
            return cell.value;
        }
        if (index > self.graph_parameters.len) return error.InvalidSqlParameters;
        return self.graph_parameters[index - 1];
    }

    fn bindIndexAttribution(ptr: *anyopaque, sink: ?@import("cypher").backend.IndexObserver) void {
        const self: *Adapter = @ptrCast(@alignCast(ptr));
        self.index_attribution_sink = sink;
    }
    pub fn decisionRuntime(self: *Adapter) !?@import("antfly_local_sources").functions_runtime.Runtime {
        if (self.server.cfg.node_config) |config| {
            if (config.registry.decider_configs.count() > 0) {
                const normalized = try self.context.platformDeadline();
                return .{
                    .registry = &config.registry,
                    .provider_runtime = &self.server.embedding_provider_runtime,
                    .limits = self.server.embedding_provider_runtime.limits,
                    .io = self.server.embedding_provider_runtime.io,
                    .http = try self.server.embedding_provider_runtime.assetHttpClient(),
                    .context = .{ .io = self.server.embedding_provider_runtime.io, .deadline_ns = normalized.deadline_ns, .cancellation = normalized.cancellation },
                    .secret_store = self.server.cfg.secret_store,
                    .antfly_provider = self.server.antfly_provider,
                    .antfly_url = config.inference.api_url,
                    .antfly_api_key = config.inference.api_key,
                    .inference_connections = &config.connections,
                    .attribution_principal = if (self.identity.*) |identity| identity.username else null,
                    .attribution_metadata_json = if (self.identity.*) |identity| identity.metadata_json else "",
                };
            }
        }
        return null;
    }

    pub fn execute(self: *Adapter, alloc: std.mem.Allocator, compiled: *const @import("antfly_local_sources").sql_compiler.Compiled, parameters: []const std.json.Value, request_limits: @import("antfly_local_sources").sql_runtime.Limits, guarded_backend: ?catalog.Backend) !@import("antfly_local_sources").sql_runtime.Result {
        const limits = self.server.cfg.sqlLimits(request_limits);
        self.admitted_mutation = null;
        self.managed_operation_affected = null;
        if (@import("../session/ephemeral_command.zig").needed(self, compiled.statement))
            return @import("../session/ephemeral_command.zig").execute(self, alloc, compiled, parameters, limits, guarded_backend);
        const previous_graph_parameters = self.graph_parameters;
        self.graph_parameters = parameters;
        defer self.graph_parameters = previous_graph_parameters;
        const previous_graph_cells = self.graph_parameter_cells;
        self.graph_parameter_cells = limits.parameter_cells;
        defer self.graph_parameter_cells = previous_graph_cells;
        if (@import("../copy/server.zig").target(compiled.statement) != null)
            return @import("../copy/server.zig").execute(self, alloc, compiled, parameters, limits, guarded_backend);
        self.result_ddl_notices = &.{};
        defer self.releaseExecutionOwners();
        var result = (self.executeInner(alloc, compiled, parameters, limits, guarded_backend) catch |err| {
            return self.finishFailure(err);
        }) orelse {
            // Only the pre-execution binding probe can request a command.
            // Unwind its catalog and policy owners before binding under the
            // loan. An execution failure can never cause statement replay.
            self.releaseExecutionOwners();
            return @import("../session/ephemeral_command.zig").execute(self, alloc, compiled, parameters, limits, guarded_backend);
        };
        errdefer result.deinit();
        if (self.managed_operation_affected) |count| {
            result.output.rows_affected = count;
            result.output.completion_rows = count;
        }
        try @import("sequence_execution.zig").flush(self);
        if (self.result_ddl_notices.len != 0) result.output.notices = self.result_ddl_notices;
        if (self.routine_owner) |owner| {
            result.retainExecution(&owner.lease);
            self.routine_owner = null;
        }
        return result;
    }

    fn finishFailure(self: *Adapter, err: anyerror) anyerror {
        // Sequence effects survive known statement failures. An unresolved
        // decision forbids another state write, which could also mask its
        // original diagnostic or reconciliation identity.
        if (statementNeedsReconciliation(err)) {
            // Explicit statements may lose a native lock reply before reaching
            // COMMIT. Keep their existing session receipt, never a fresh ID.
            if (self.outcome_transaction_id == null)
                self.outcome_transaction_id = self.result_session_id;
        } else @import("sequence_execution.zig").flush(self) catch |flush_err| return flush_err;
        // Native lock admission can fail outside a physical row cursor.
        // Recheck after cleanup without reclassifying a live admitted error.
        return statementFailure(self.context, err);
    }

    pub fn releaseExecutionOwners(self: *Adapter) void {
        if (self.data_lock_owner) |owner| owner.deinit();
        self.data_lock_owner = null;
        if (self.sequence_owner) |owner| owner.deinit();
        self.sequence_owner = null;
        if (self.routine_owner) |owner| owner.deinit();
        self.routine_owner = null;
    }

    fn executeInner(self: *Adapter, alloc: std.mem.Allocator, compiled: *const @import("antfly_local_sources").sql_compiler.Compiled, parameters: []const std.json.Value, limits: @import("antfly_local_sources").sql_runtime.Limits, guarded_backend: ?catalog.Backend) !?@import("antfly_local_sources").sql_runtime.Result {
        // One statement cut precedes cursor selection, snapshot admission and
        // materializing fallback. The source remains borrowed from this owner.
        const statement_source: catalog.Clock.Source = .{ .io = self.server.embedding_provider_runtime.io };
        const statement_instant = if (self.statement_instant) |value| try catalog.Clock.Instant.init(value.micros) else try statement_source.sample();
        const previous_receipt_wait_budget = self.receipt_wait_budget;
        self.receipt_wait_budget = .{};
        defer self.receipt_wait_budget = previous_receipt_wait_budget;
        const previous_visibility = self.lake_visibility;
        try self.read_requirements.validate(.sql);
        if (self.read_requirements.visibility) |visibility| self.lake_visibility = if (visibility == .accepted) .accepted else .committed;
        const previous_context = self.context;
        var integrity_reads = @import("policy_integrity_reads.zig").Cache.init(self.server, self.context);
        defer integrity_reads.deinit();
        self.context = integrity_reads.attach(self.context);
        self.context.sql_transaction_micros = statement_instant.micros;
        self.context.column_sequences = .{ .ptr = self, .allocate = @import("sequence_execution.zig").allocateColumn };
        defer self.lake_visibility = previous_visibility;
        defer self.context = previous_context;
        var zig017_return_error: ?anyerror = null;
        var decision_runtime: ?@import("antfly_local_sources").functions_runtime.Runtime = null;
        const previous_provider = self.decision_provider;
        defer self.decision_provider = previous_provider;
        decision_runtime = try self.decisionRuntime();
        defer if (decision_runtime) |*active| active.deinit();
        if (decision_runtime) |*active| self.decision_provider = active.provider();
        if (self.policy_proofs != null) return zig017_failure: {
            zig017_return_error = error.InvalidSqlBackendResponse;
            break :zig017_failure error.InvalidSqlBackendResponse;
        };
        if (self.statement_index_catalogs != null) return error.InvalidSqlBackendResponse;
        self.statement_index_catalogs = .empty;
        defer self.releaseIndexCatalogs();
        self.policy_proofs = .empty;
        defer {
            var proofs = &self.policy_proofs.?;
            var values = proofs.valueIterator();
            while (values.next()) |value| if (value.*) |token| self.server.alloc.free(token);
            proofs.deinit(self.server.alloc);
            self.policy_proofs = null;
        }
        const session_api = @import("../session/session.zig");
        const sessions = @import("antfly_local_sources").sql_session;
        const previous_database = self.database;
        const previous_namespace = self.namespace;
        const previous_setting_overlay = self.setting_overlay;
        const previous_path = self.ddl_search_path;
        var inherited: ?@import("../../transactions.zig").SessionRegistry.SqlState = null;
        defer {
            self.database = previous_database;
            self.namespace = previous_namespace;
            self.setting_overlay = previous_setting_overlay;
            self.ddl_search_path = previous_path;
            if (inherited) |*state| state.deinit(self.server.alloc);
        }
        if (self.session_id) |encoded| {
            const id = @import("../../distributed_txn.zig").parseTxnIdHex(encoded) catch return zig017_failure: {
                zig017_return_error = error.SqlTransactionNotActive;
                break :zig017_failure error.SqlTransactionNotActive;
            };
            const admission = self.server.txn_sessions.admitSql(self.server.alloc, id, http_server.transactionPrincipal(self.identity.*), self.server.localSessionNodeId(), self.connection_id, self.connection_mutation) catch |err| {
                if (err == error.SessionLeaseLost) self.outcome_transaction_id = std.fmt.bytesToHex(id, .lower);
                return err;
            };
            self.admitted_mutation = admission.guard;
            inherited = admission.state;
            if (inherited.?.metadata.accepted_lake_reads) self.lake_visibility = .accepted;
            if (self.inherit_session_database) self.database = inherited.?.metadata.database;
            if (self.inherit_session_namespace) self.namespace = inherited.?.metadata.namespace;
            if (self.connection_id != null and self.prepared_bindings == null)
                self.ddl_search_path = if (inherited.?.metadata.search_path_active) |*path| path else null;
            self.setting_overlay = (attachedSettingOverlay(self.setting_overlay_source, self.setting_overlay, inherited.?.setting_active.items) catch |zig017_err| {
                zig017_return_error = zig017_err;
                return zig017_err;
            });
        }
        const ephemeral = @import("../session/ephemeral_command.zig");
        var ephemeral_scope: ephemeral.Scope = .{};
        defer ephemeral_scope.deinit();
        var ephemeral_binding: ?ephemeral.Scope.Binding = null;
        defer if (ephemeral_binding) |binding| binding.restore(self);
        var coordinator = session_api.Coordinator{ .tenant_commit = self.tenant_commit, .server = self.server, .identity = self.identity, .context = self.context, .sync_level = if (self.setting_overlay_source == .connection) try setting_catalog.mutationSyncLevel(self.setting_overlay) else null };
        var owner = session_api.Adapter{ .begin_context = &self.context, .admitted = self.admitted_mutation, .command_fence = self.context.sql_command_fence, .begin_prepared_completion_only = self.durable_http_session and self.server.txn_sessions.durable != null, .alloc = self.server.alloc, .registry = &self.server.txn_sessions, .node_id = self.server.localSessionNodeId(), .commit_context = &coordinator, .commit_fn = session_api.Coordinator.commit, .rollback_fn = session_api.Coordinator.rollback, .savepoint_fn = if (self.context.sql_command_fence != null) session_api.Coordinator.savepoint else null, .failed_fn = if (self.context.sql_command_fence != null) session_api.Coordinator.failedAdmitted else null, .supports_range_guards = supportsRangeGuards(self.server), .connection_id = self.connection_id, .connection_revision = self.connection_revision, .connection_overlay = if (self.setting_overlay_source == .durable_session) self.setting_overlay else &.{}, .connection_search_path = if (self.connection_id != null and self.ddl_search_path != null) self.ddl_search_path.?.* else null };
        var session = sessions.Session{ .owner = owner.owner(), .scope = .{ .principal = http_server.transactionPrincipal(self.identity.*) orelse "", .database = self.database, .namespace = self.session_namespace orelse self.namespace } };
        if (inherited) |state| {
            if (!std.mem.eql(u8, state.metadata.database, session.scope.database) or !std.mem.eql(u8, state.metadata.namespace, session.scope.namespace)) return error.SqlTransactionNotActive;
            const id = self.admitted_mutation.?.id;
            try session.attachInspected(id, session_api.Adapter.inspected(id, state));
        }
        // A request only borrows the durable session. Dropping an HTTP request
        // must not abandon it; pgwire disconnect is the explicit owner release.
        defer {
            self.transaction_status = session.status() catch .failed;
            self.admitted_mutation = owner.admitted;
            self.result_session_id = if (session.transaction_id) |id| std.fmt.bytesToHex(id, .lower) else null;
        }
        var statement_failure_handled = false;
        errdefer if (!statement_failure_handled) if (zig017_return_error) |err| if (err != error.SqlWriteCapacityUnavailable) session.statementFailed() catch {};
        if ((compiled.statement == .select or compiled.statement == .copy_to or compiled.statement == .explain) and self.read_requirements.visibility == .committed and inherited != null and inherited.?.metadata.accepted_lake_reads) return zig017_failure: {
            zig017_return_error = error.ReadSnapshotTooOld;
            break :zig017_failure error.ReadSnapshotTooOld;
        };
        if (compiled.statement == .prepared_transaction) {
            if (parameters.len != 0) return error.InvalidSqlParameters;
            return @import("../session/prepared_coordinator.zig").execute(self, &session, &coordinator, alloc, compiled.statement.prepared_transaction) catch |err| {
                zig017_return_error = err;
                return err;
            };
        }
        if (compiled.statement == .set_transaction) {
            if (parameters.len != 0) return error.InvalidSqlParameters;
            var result = try @import("antfly_local_sources").sql_runtime.Result.empty(alloc, "SET");
            errdefer result.deinit();
            if (compiled.statement.set_transaction.snapshot) |snapshot| {
                const id = session.transaction_id orelse return error.SqlSnapshotIsolationMismatch;
                const held = self.server.txn_sessions.tryAcquireCommitExecution(id) orelse return error.SqlWriteCapacityUnavailable;
                defer held.release();
                self.importSnapshot(id, snapshot) catch |err| {
                    zig017_return_error = err;
                    return err;
                };
                return result;
            }
            // Like PostgreSQL, SET TRANSACTION outside a transaction has no
            // lasting effect. It must never silently change connection defaults.
            if (session.transaction_id) |id| {
                const held = self.server.txn_sessions.tryAcquireCommitExecution(id) orelse return error.SqlWriteCapacityUnavailable;
                defer held.release();
                owner.setCharacteristics(session.scope, id, compiled.statement.set_transaction) catch |err| {
                    zig017_return_error = err;
                    return err;
                };
            }
            return result;
        }
        if (compiled.statement == .set_constraints) {
            if (parameters.len != 0) return zig017_failure: {
                zig017_return_error = error.InvalidSqlParameters;
                break :zig017_failure error.InvalidSqlParameters;
            };
            const guard = owner.admitted orelse return zig017_failure: {
                zig017_return_error = error.SqlTransactionNotActive;
                break :zig017_failure error.SqlTransactionNotActive;
            };
            var result = (@import("antfly_local_sources").sql_runtime.Result.empty(alloc, "SET CONSTRAINTS") catch |zig017_err| {
                zig017_return_error = zig017_err;
                return zig017_err;
            });
            errdefer result.deinit();
            const timing = compiled.statement.set_constraints;
            (@import("../session/constraint_timing.zig").set(self.server, alloc, self.identity.*, self.context, session.scope, self.namespace, guard, timing.names, timing.deferred) catch |zig017_err| {
                zig017_return_error = zig017_err;
                return zig017_err;
            });
            return result;
        }
        const control: ?sessions.Control = switch (compiled.statement) {
            .begin => |options| .{ .begin = options.options() },
            .commit => .commit,
            .rollback => .rollback,
            .savepoint => |name| .{ .savepoint = name },
            .rollback_to_savepoint => |name| .{ .rollback_to = name },
            .release_savepoint => |name| .{ .release = name },
            else => null,
        };
        if (control) |command| {
            if (parameters.len != 0) return zig017_failure: {
                zig017_return_error = error.InvalidSqlParameters;
                break :zig017_failure error.InvalidSqlParameters;
            };
            const control_lease: ?@import("../../transactions.zig").SessionRegistry.CommitExecution = lease: {
                const id = session.transaction_id orelse break :lease null;
                if (command == .commit) break :lease null;
                // A failed session keeps its locks until ROLLBACK completes.
                // Unrelated transactions can briefly own the same execution stripe.
                if (command == .rollback) {
                    break :lease coordinator.acquireRollbackExecution(id) catch |err| {
                        zig017_return_error = err;
                        return err;
                    };
                }
                break :lease self.server.txn_sessions.tryAcquireCommitExecution(id) orelse {
                    zig017_return_error = error.SqlWriteCapacityUnavailable;
                    return error.SqlWriteCapacityUnavailable;
                };
            };
            defer if (control_lease) |held| held.release();
            const prior_execution = coordinator.borrowed_execution;
            defer coordinator.borrowed_execution = prior_execution;
            coordinator.borrowed_execution = if (control_lease) |*held| held else null;
            const tag: []const u8 = switch (command) {
                .begin => compiled.statement.begin.commandTag(),
                .commit => "COMMIT",
                .rollback, .rollback_to => "ROLLBACK",
                .savepoint => "SAVEPOINT",
                .release => "RELEASE",
            };
            // Allocate the acknowledgement before mutating durable state.
            var result = (@import("antfly_local_sources").sql_runtime.Result.empty(alloc, tag) catch |zig017_err| {
                zig017_return_error = zig017_err;
                return zig017_err;
            });
            errdefer result.deinit();
            const already_failed = command == .commit and ((session.status() catch |zig017_err| {
                zig017_return_error = zig017_err;
                return zig017_err;
            })) == .failed;
            if (command == .commit) {
                owner.rollback_for_commit = true;
                owner.failed_commit_completion = self.context.sql_completion;
            }
            const outcome = (session.execute(command) catch |zig017_err| {
                if (zig017_err == error.SqlTransactionOutcomeUnknown) {
                    self.reports_existing_commit = command == .commit and owner.observed_execution_started;
                    if (session.transaction_id) |id| self.outcome_transaction_id = std.fmt.bytesToHex(id, .lower);
                }
                zig017_return_error = zig017_err;
                return zig017_err;
            });
            if (outcome.commit) |commit| {
                self.outcome_transaction_id = std.fmt.bytesToHex(commit.reconciliation_id, .lower);
                if (commit.outcome == .unknown) return zig017_failure: {
                    zig017_return_error = error.SqlTransactionOutcomeUnknown;
                    break :zig017_failure error.SqlTransactionOutcomeUnknown;
                };
                if (commit.outcome == .aborted and !already_failed) return zig017_failure: {
                    const failure = sessions.abortError(commit);
                    zig017_return_error = failure;
                    break :zig017_failure failure;
                };
                if (commit.outcome == .aborted) result.output.command_tag = "ROLLBACK";
                result.output.mutation_outcome = switch (commit.outcome) {
                    .committed => .committed,
                    .committed_pending => .committed_pending,
                    .committed_repair_required => .committed_repair_required,
                    .aborted, .unknown => null,
                };
            }
            return result;
        }
        // The source binding, not just writable-WITH syntax, determines
        // whether this command needs the existing transaction-owned read set.
        // Resolve through the same authenticated/prepared-name backend used
        // by describe; no candidate/default/VM effect occurs before admission.
        const discover_command_scope = ephemeral.eligible(self) and self.server.txn_sessions.durable != null;
        const mutation_admission = admission: {
            var probe = std.heap.ArenaAllocator.init(alloc);
            defer probe.deinit();
            const previous_target = self.target;
            const previous_authority = self.sql_authority;
            const previous_collector = self.collect_prepared_bindings;
            // Probe bindings are consumed here. Real binding retains any
            // prepared dependencies in the statement's own allocation scope.
            self.collect_prepared_bindings = null;
            const private_mutation = supportsPrivateMutation(compiled.statement);
            const previous_transaction = self.active_transaction;
            const previous_private = self.active_private_mutation;
            const previous_generations = self.active_catalog_generations;
            if (private_mutation) {
                self.active_transaction = session.transaction_id;
                self.active_private_mutation = true;
                self.active_catalog_generations = if (inherited) |*state| &state.metadata.catalog_generations else null;
            }
            defer {
                self.active_transaction = previous_transaction;
                self.active_private_mutation = previous_private;
                self.active_catalog_generations = previous_generations;
                self.target = previous_target;
                self.sql_authority = previous_authority;
                self.collect_prepared_bindings = previous_collector;
            }
            break :admission @import("antfly_local_sources").sql_describe.mutationAdmission(probe.allocator(), guarded_backend orelse self.backend(), compiled.statement, discover_command_scope) catch |err| {
                zig017_return_error = err;
                return err;
            };
        };
        const protected_mutation = mutation_admission.guarded;
        const managed_point_mutation = mutation_admission.managed_relational and self.managed_point_write != null and session.transaction_id == null;
        const captured_conflict = compiled.statement == .insert and compiled.statement.insert.conflict != null and compiled.statement.insert.conflict.?.capture_count != 0;
        const deferred_conflict = compiled.statement == .insert and compiled.statement.insert.conflict != null and compiled.statement.insert.conflict.?.deferred_count != 0;
        const versioned_returning = ast.returningWriteVersion(compiled.statement);
        const scoped_mutation = self.context.sql_command_fence != null and !managed_point_mutation and switch (compiled.statement) {
            .insert, .update, .delete, .merge, .effect_block => true,
            else => false,
        };
        const implicit_guarded = (protected_mutation or scoped_mutation or compiled.statement == .effect_block or compiled.statement == .merge or captured_conflict or deferred_conflict or versioned_returning) and session.transaction_id == null;
        // A native participant cannot be the durable decision owner for
        // multi-table integrity work. Borrow the metadata coordinator before
        // BEGIN, retaining direct owner writes for simple native statements.
        if (mutation_admission.native and (implicit_guarded or mutation_admission.outgoing_fk) and
            @import("../session/ephemeral_command.zig").eligible(self)) return null;
        if (implicit_guarded) {
            if (!supportsRangeGuards(self.server)) return zig017_failure: {
                zig017_return_error = error.SqlRangeTrackingRequired;
                break :zig017_failure error.SqlRangeTrackingRequired;
            };
            if (mutation_admission.command_scope) {
                try ephemeral_scope.start(self, alloc, compiled.statement, parameters);
                ephemeral_binding = ephemeral_scope.attach(self);
                coordinator.context = self.context;
                owner.command_fence = self.context.sql_command_fence;
                owner.connection_id = self.connection_id;
                owner.connection_revision = self.connection_revision;
                owner.connection_search_path = if (self.ddl_search_path) |path| path.* else null;
                owner.failed_fn = session_api.Coordinator.failedAdmitted;
                owner.savepoint_fn = session_api.Coordinator.savepoint;
            }
            // This is a SQL implicit transaction, so use the SQL frontend's
            // default characteristics. The lower-level Session default is
            // serializable and would pin/activate every database table,
            // including unrelated retained PREPARED participants.
            _ = (session.execute(.{ .begin = (ast.Begin{}).options() }) catch |zig017_err| {
                zig017_return_error = zig017_err;
                return zig017_err;
            });
        }
        if (session.transaction_id != null) {
            var implicit_scope: ImplicitTransaction = .{
                .root = self,
                .session = &session,
                .coordinator = &coordinator,
                .phase = if (implicit_guarded) .active else .dormant,
                .owned_transaction_id = session.transaction_id,
                .mutation = true,
            };
            self.admitted_mutation = try @import("../session/session.zig").Adapter.admissionFor(session.owner, session.transaction_id.?);
            var result = self.executeTransaction(alloc, compiled, parameters, limits, guarded_backend, .{
                .session = &session,
                .implicit = if (implicit_guarded) &implicit_scope else null,
                .statement_source = statement_source,
                .statement_instant = statement_instant,
                .previous_setting_overlay = previous_setting_overlay,
                .protected_mutation = protected_mutation,
                .captured_conflict = captured_conflict,
                .deferred_conflict = deferred_conflict,
            }) catch |err| {
                // Own failure completion once. An unproved cleanup cannot
                // become a retry-safe statement error or another abort.
                statement_failure_handled = true;
                var failure = err;
                if (implicit_guarded) {
                    failure = implicit_scope.failure(err);
                    if (ephemeral_binding != null) ephemeral_scope.failed(self.identity.*, failure);
                } else if (err != error.SqlWriteCapacityUnavailable) {
                    failure = transactionStatementFailure(&session, err);
                }
                zig017_return_error = failure;
                return failure;
            };
            errdefer result.deinit();
            if (ephemeral_binding != null) ephemeral_scope.finish() catch return error.SqlMutationOutcomeUnknown;
            return result;
        }
        // Allocate no transaction until a transaction-scoped effect actually
        // executes. Parser flags cannot see effects hidden inside bound routines
        // and would start unnecessary transactions for untaken CASE branches.
        var advisory_scope: ImplicitTransaction = .{ .root = self, .session = &session, .coordinator = &coordinator };
        std.debug.assert(self.implicit_advisory == null);
        self.implicit_advisory = &advisory_scope;
        defer self.implicit_advisory = null;
        var statement_backend = guarded_backend orelse self.backend();
        statement_backend.statement_clock = .{ .source = statement_source, .statement = statement_instant, .transaction = statement_instant };
        statement_backend.transaction_start = statement_instant;
        statement_backend.decision_provider = self.decision_provider;
        if (compiled.uses_current_setting and statement_backend.setting_capture == null) statement_backend.setting_capture = self.settingCapture();
        var corpus: @import("context_corpus.zig").Observer = undefined;
        if (self.context_corpus_id) |id| {
            if (self.session_id == null and self.connection_id == null and !self.server.tenantTraffic(self.identity.*))
                corpus.install(&statement_backend, compiled, self.database, self.namespace, id);
        }
        var statement_limits = limits;
        if (managed_point_mutation) statement_limits.spill_bytes = 0;
        return self.executeImplicit(alloc, compiled, parameters, statement_limits, statement_backend, &advisory_scope) catch |err| {
            // This owner has either proved cleanup or retained its exact
            // uncertain decision. Do not run a second statement-failure effect.
            statement_failure_handled = true;
            const failure = advisory_scope.failure(err);
            zig017_return_error = failure;
            return failure;
        };
    }

    fn transactionStatementFailure(session: *@import("antfly_local_sources").sql_session.Session, err: anyerror) anyerror {
        if (err == error.SqlWriteCapacityUnavailable) return err;
        session.statementFailed() catch |cleanup_err| {
            if (comptime @import("builtin").mode == .debug)
                std.debug.print("SQL transaction failure unconfirmed statement={s} cleanup={s}\n", .{ @errorName(err), @errorName(cleanup_err) });
            return error.SqlTransactionOutcomeUnknown;
        };
        if (comptime @import("builtin").mode == .debug) {
            if (statementNeedsReconciliation(err))
                std.debug.print("SQL transaction statement requires reconciliation err={s}\n", .{@errorName(err)});
        }
        return err;
    }

    const TransactionExecution = struct {
        session: *@import("antfly_local_sources").sql_session.Session,
        implicit: ?*ImplicitTransaction,
        statement_source: catalog.Clock.Source,
        statement_instant: catalog.Clock.Instant,
        previous_setting_overlay: []const setting_catalog.OverlayEntry,
        protected_mutation: bool,
        captured_conflict: bool,
        deferred_conflict: bool,
    };

    fn executeTransaction(self: *Adapter, alloc: std.mem.Allocator, compiled: *const @import("antfly_local_sources").sql_compiler.Compiled, parameters: []const std.json.Value, limits: @import("antfly_local_sources").sql_runtime.Limits, guarded_backend: ?catalog.Backend, run: TransactionExecution) !@import("antfly_local_sources").sql_runtime.Result {
        const session = run.session;
        const implicit_guarded = run.implicit != null;
        const statement_source = run.statement_source;
        const statement_instant = run.statement_instant;
        const previous_setting_overlay = run.previous_setting_overlay;
        const captured_conflict = run.captured_conflict;
        const deferred_conflict = run.deferred_conflict;
        const transaction = (session.statement(switch (compiled.statement) {
            .select, .copy_to, .explain, .call, .notification => false,
            else => true,
        }) catch |zig017_err| {
            return zig017_err;
        });
        const statement_guards = run.protected_mutation or compiled.statement == .effect_block or compiled.statement == .merge or captured_conflict or deferred_conflict;
        if (statement_guards and !supportsRangeGuards(self.server)) return zig017_failure: {
            break :zig017_failure error.SqlRangeTrackingRequired;
        };
        // CREATE can enter the dedicated private producer. That callback
        // still rejects definitions outside its transaction-owned contract.
        const private_ddl = self.server.cfg.sql_catalog_session_authority and self.context.sql_command_fence != null and switch (compiled.statement) {
            .create_table => true,
            .catalog_ddl => |value| value.action == .truncate,
            else => false,
        };
        if (!private_ddl) try rejectTransactionalDdl(compiled.statement);
        const id = session.transaction_id.?;
        var result = statement: {
            const execution_lease = self.server.txn_sessions.tryAcquireCommitExecution(id) orelse return zig017_failure: {
                break :zig017_failure error.SqlWriteCapacityUnavailable;
            };
            defer execution_lease.release();
            var transaction_cut: ?*@import("retained_snapshot.zig").Shared = null;
            self.pending_transaction_cut = if (transaction.isolation != .read_committed) .{ .id = id, .slot = &transaction_cut } else null;
            defer {
                self.pending_transaction_cut = null;
                if (transaction_cut) |cut| cut.release();
            }
            if (transaction.isolation != .read_committed) {
                // An earlier statement may already retain a cut. Binding
                // must never start statistics maintenance behind that cut.
                self.statistics_reads_started = true;
            }
            const guard = self.admitted_mutation orelse return error.SqlTransactionNotActive;
            var admitted = try self.server.txn_sessions.admitSqlStatement(self.server.alloc, alloc, guard, http_server.transactionPrincipal(self.identity.*), self.connection_id);
            const leased_settings = &admitted.state;
            defer leased_settings.deinit(self.server.alloc);
            var staged = admitted.staged;
            defer staged.deinit(alloc);
            if (self.session_id != null and (compiled.uses_current_setting or self.connection_id != null))
                self.setting_overlay = try attachedSettingOverlay(self.setting_overlay_source, previous_setting_overlay, leased_settings.setting_active.items);
            if (self.connection_id != null and self.prepared_bindings == null)
                self.ddl_search_path = if (leased_settings.metadata.search_path_active) |*path| path else null;
            var read_guards: @import("../../transactions.zig").OwnedTransactionCommitRequest = .{};
            defer read_guards.deinit(self.server.alloc);
            self.range_reads = if (transaction.isolation != .read_committed or statement_guards) &read_guards else null;
            self.ranges_staged = false;
            self.active_transaction = id;
            self.active_private_mutation = supportsPrivateMutation(compiled.statement);
            self.active_catalog_generations = &leased_settings.metadata.catalog_generations;
            self.active_subtransaction = leased_settings.current_subtransaction;
            self.active_write_version = transaction.write_version;
            self.accepted_lake_repeatable = self.lake_visibility == .accepted and (transaction.isolation != .serializable or transaction.mode == .read_only);
            self.staged = &staged;
            self.inserting = switch (compiled.statement) {
                .insert => |insert| insert.conflict == null,
                .merge => |merge| for (merge.arms) |arm| {
                    if (arm.action == .insert) break true;
                } else false,
                else => false,
            };
            defer {
                self.active_transaction = null;
                self.active_private_mutation = false;
                self.active_catalog_generations = null;
                self.active_subtransaction = 0;
                self.active_write_version = null;
                self.accepted_lake_repeatable = false;
                self.staged = null;
                self.range_reads = null;
                self.ranges_staged = false;
                self.inserting = false;
                self.dynamic_snapshot = null;
                self.dynamic_table = null;
            }
            var dynamic: ?@import("antfly_local_sources").api_table_read_source.RelationalStatementSnapshot = null;
            defer if (dynamic) |snapshot| snapshot.deinit();
            var dynamic_scratch = std.heap.ArenaAllocator.init(alloc);
            defer dynamic_scratch.deinit();
            if (deferred_conflict and self.pending_transaction_cut == null) {
                const table = (resolve(self, dynamic_scratch.allocator(), compiled.statement.insert.table, .read_write) catch |zig017_err| {
                    return zig017_err;
                });
                if (table.storage_mode != .relational) return zig017_failure: {
                    break :zig017_failure error.UnsupportedSqlExecution;
                };
                const reads = self.server.table_reads orelse return zig017_failure: {
                    break :zig017_failure error.SqlStatementSnapshotRequired;
                };
                // The immutable cut is captured before INSERT-source and
                // conflict-owner reads. Unsupported distributed ownership
                // refuses this capability rather than mixing snapshots.
                dynamic = (self.captureOneStatementSnapshot(alloc, reads, table) catch |zig017_err| {
                    const read_err = statementReadAdmissionError(self.context, zig017_err);

                    return read_err;
                });
                if (dynamic.?.vtable.open_guarded == null) return zig017_failure: {
                    break :zig017_failure error.SqlRangeTrackingRequired;
                };
                self.dynamic_snapshot = &dynamic.?;
                self.dynamic_table = table.physical_name;
            }
            var active_backend = guarded_backend orelse self.backend();
            // Guarded backends can predate the execution lease. Chain
            // their bound-authority checks with this statement's cut.
            var bound_guard: BoundExecutionGuard = .{
                .root = self,
                .prior = active_backend.execution_binding_validator,
                // READ COMMITTED takes a fresh cut per statement, but the first
                // admitted query still fixes the transaction's isolation.
                .lock_characteristics = if (!implicit_guarded and transaction.isolation == .read_committed and !leased_settings.metadata.characteristics_locked) guard else null,
            };
            if (self.pending_transaction_cut != null or bound_guard.lock_characteristics != null)
                active_backend.execution_binding_validator = .{ .ptr = &bound_guard, .validate = BoundExecutionGuard.validate };
            active_backend.statement_mutations = if (self.range_reads != null) .{ .ptr = self, .begin = beginCommand } else null;
            active_backend.write_version = transaction.write_version;
            // Internal guarded autocommit is still one implicit SQL
            // transaction. Explicit sessions retain their durable start.
            active_backend.transaction_start = if (implicit_guarded) statement_instant else transaction.started_at orelse return zig017_failure: {
                break :zig017_failure error.InvalidTransactionClock;
            };
            active_backend.statement_clock = .{ .source = statement_source, .statement = statement_instant, .transaction = active_backend.transaction_start.? };
            self.context.sql_transaction_micros = active_backend.transaction_start.?.micros;
            active_backend.decision_provider = self.decision_provider;
            if (compiled.uses_current_setting and active_backend.setting_capture == null) active_backend.setting_capture = self.settingCapture();
            if (guarded_backend != null) {
                active_backend.supports_expression_access_hints = active_backend.supports_expression_access_hints and staged.tables.len == 0;
                active_backend.atomic_statement_read_set = self.range_reads != null;
                active_backend.coordinated_point_reads = self.range_reads != null;
                active_backend.coordinated_index_reads = self.dynamic_snapshot == null and self.pending_transaction_cut == null and self.range_reads != null and staged.tables.len == 0;
                active_backend.dynamic_statement_read_set = self.dynamic_snapshot != null or self.pending_transaction_cut != null;
            }
            var output = (delivered: {
                if (self.read_delivery) |delivery| if (delivery.in_transaction and (compiled.statement == .select or compiled.statement == .copy_to)) {
                    if (try @import("antfly_local_sources").sql_read_stream.Stream.openOwned(try @import("memory_owner.zig").create(self.server.alloc, alloc, self.server.shared_resource_manager orelse &self.server.local_resource_manager), active_backend, compiled, parameters, limits)) |stream| {
                        defer stream.close();
                        break :delivered try delivery.deliver(delivery.ptr, alloc, stream);
                    }
                };
                break :delivered @import("antfly_local_sources").sql_runtime.executeOwned(try @import("memory_owner.zig").create(self.server.alloc, alloc, self.server.shared_resource_manager orelse &self.server.local_resource_manager), active_backend, compiled, parameters, limits);
            } catch |zig017_err| {
                return zig017_err;
            });
            errdefer output.deinit();
            if (!self.ranges_staged and read_guards.tables.len != 0) {
                _ = ((self.server.txn_sessions.stage(self.server.alloc, guard, &read_guards) catch |zig017_err| {
                    return zig017_err;
                })) orelse return zig017_failure: {
                    break :zig017_failure error.SqlTransactionNotActive;
                };
            }
            output.output.mutation_outcome = null;
            break :statement output;
        };
        errdefer result.deinit();
        if (run.implicit) |scope| {
            // Execution leases and retained read views have been released.
            // Reads and writes share the exact decision/scope/ACK barrier.
            try scope.finish();
            result.output.mutation_outcome = switch (scope.completed_outcome orelse return error.InvalidSqlBackendResponse) {
                .committed => .committed,
                .committed_pending => .committed_pending,
                .committed_repair_required => .committed_repair_required,
                .aborted, .unknown => return error.InvalidSqlBackendResponse,
            };
        }
        return result;
    }

    fn executeImplicit(self: *Adapter, alloc: std.mem.Allocator, compiled: *const @import("antfly_local_sources").sql_compiler.Compiled, parameters: []const std.json.Value, limits: @import("antfly_local_sources").sql_runtime.Limits, statement_backend: catalog.Backend, advisory_scope: *ImplicitTransaction) !@import("antfly_local_sources").sql_runtime.Result {
        // ACCESS SHARE can start a lazy transaction even for a plain SELECT.
        // Keep its native locks through evaluation and delivery. An actual
        // transactional effect, even in a bound routine, disables retirement.
        const prior = self.read_lock_completion;
        const implicit_select = compiled.statement == .select and prior == null and self.connection_id != null and
            self.context.sql_command_fence != null and self.active_transaction == null and advisory_scope.phase == .dormant;
        var read: ReadLockCompletion = .{ .root = self, .scope = advisory_scope, .eligible = .init(implicit_select) };
        if (implicit_select) self.read_lock_completion = &read;
        defer self.read_lock_completion = prior;
        if (self.read_delivery) |delivery| if (self.session_id == null and compiled.statement == .select) {
            if (try @import("antfly_local_sources").sql_read_stream.Stream.openOwned(try @import("memory_owner.zig").create(self.server.alloc, alloc, self.server.shared_resource_manager orelse &self.server.local_resource_manager), statement_backend, compiled, parameters, limits)) |stream| {
                defer stream.close();
                var result = try delivery.deliver(delivery.ptr, alloc, stream);
                errdefer result.deinit();
                try read.finishStatement(advisory_scope);
                return result;
            }
        };
        var result = try @import("antfly_local_sources").sql_runtime.executeOwned(try @import("memory_owner.zig").create(self.server.alloc, alloc, self.server.shared_resource_manager orelse &self.server.local_resource_manager), statement_backend, compiled, parameters, limits);
        errdefer result.deinit();
        try read.finishStatement(advisory_scope);
        return result;
    }

    // Both tables have static storage. Runtime fields inside an address-of
    // literal would instead return a dangling pointer to this call's stack.
    const view_vtable: catalog.Backend.VTable = .{ .resolve_read = resolveRead, .resolve_conflict_owners = resolveConflictOwners, .generate_row_id = generateRowId, .resolve = resolve, .resolve_graph = resolveGraph, .scan = scan, .supports_scan_order = true, .open_scan = openScan, .aggregate_partials = openAggregatePartials, .open_statement = openStatement, .estimate_scans = estimateScans, .mutate = mutate, .mutate_prepared = mutatePrepared, .prepare_mutations = prepareMutations, .assign_document_revisions = assignDocumentRevisions, .open_mutation_preparation = openMutationPreparation, .ddl = ddl, .checkpoint = checkpoint };
    const table_vtable: catalog.Backend.VTable = blk: {
        var value = view_vtable;
        value.resolve_read = null;
        break :blk value;
    };

    pub fn setLookupPath(self: *Adapter, path: ?@import("../../../pgwire/search_path.zig").Path) void {
        self.owned_lookup_path = path;
        self.ddl_search_path = if (self.owned_lookup_path) |*value| value else null;
    }

    const direct_view_vtable: catalog.Backend.VTable = blk: {
        var value = view_vtable;
        value.resolve = resolveDirect;
        value.resolve_read = resolveReadDirect;
        break :blk value;
    };
    const direct_table_vtable: catalog.Backend.VTable = blk: {
        var value = direct_view_vtable;
        value.resolve_read = null;
        break :blk value;
    };
    fn pathBackend(self: *Adapter) catalog.Backend {
        // Name lookup uses only these callbacks. Do not begin a new execution
        // scope or reset the request's receipt budget for each candidate.
        return .{ .temporary_relation_owner = self.temporaryLookupOwner(), .ptr = self, .vtable = if (self.server.source.supports(.sql_views)) &direct_view_vtable else &direct_table_vtable };
    }
    fn temporaryLookupOwner(self: *const Adapter) ?@import("../catalog/relation_lifetimes.zig").Owner {
        if (@import("../../../metadata/topology_protocol.zig").current_version < @import("../../../metadata/topology_protocol.zig").sql_relation_persistence_version) return null;
        return self.context.sql_relation_owner;
    }

    fn preparedName(self: *Adapter, input: ast.Name) !ast.Name {
        if (input.namespace != null or input.database != null) return input;
        const bindings = self.prepared_bindings orelse return input;
        var result: ?ast.Name = null;
        for (bindings) |binding| {
            if ((binding.kind != .table and binding.kind != .view) or !std.mem.eql(u8, binding.name, input.table) or !std.mem.eql(u8, binding.database, self.database)) continue;
            if (result) |prior| if (!std.mem.eql(u8, prior.namespace.?, binding.namespace)) return error.CatalogGenerationChanged;
            result = .{ .database = binding.database, .namespace = binding.namespace, .table = input.table };
        }
        return result orelse error.CatalogGenerationChanged;
    }

    pub fn backend(self: *Adapter) catalog.Backend {
        // Each new backend starts an execution scope; binding, cursor selection
        // and fallback execution within that scope share the receipt budget.
        self.receipt_wait_budget = .{};
        self.lock_provider.ptr = self;
        return .{ .managed_read_authorizer = .{ .ptr = self, .authorize = @import("managed_relation.zig").authorizeManagedRead }, .index_attribution = .{ .ptr = self, .bind = bindIndexAttribution }, .distributed_join = self.server.cfg.distributed_sql_join, .distributed_context = self.context, .notification_provider = if (self.context.sql_command_fence != null) .{ .ptr = self, .stage = @import("../notifications/execution.zig").stage } else null, .locking_provider = if (self.context.sql_command_fence != null) &self.lock_provider else null, .prepare_definition_copy = .{ .ptr = self, .prepare = @import("../catalog/definition_copy.zig").prepare }, .named_type_resolver = if (self.server.source.supports(.sql_types)) .{ .ptr = self, .resolve = @import("../catalog/type_schema.zig").bindCast } else null, .resolve_declared_types = if (self.server.source.supports(.sql_types)) .{ .ptr = self, .resolve = @import("../catalog/type_schema.zig").bindDeclaredColumns } else null, .validate_persisted_expressions = .{ .ptr = self, .validate = @import("persisted_expressions.zig").validate }, .copy_filter = self.copy_filter, .notice_sink = self.notice_sink, .procedure_resolver = if (self.server.source.supports(.sql_routines)) .{ .ptr = self, .resolve = @import("routine_execution.zig").bindProcedure } else null, .routine_resolver = if (self.server.source.supports(.sql_routines)) .{ .ptr = self, .resolve = @import("routine_execution.zig").bind, .resolve_operator = @import("routine_execution.zig").bindOperator, .resolve_aggregate = @import("routine_execution.zig").bindAggregate, .resolve_cast = @import("routine_execution.zig").bindCast } else null, .sequence_resolver = if (self.server.source.supports(.sql_sequences)) .{ .ptr = self, .resolve = @import("sequence_execution.zig").bind } else null, .advisory_provider = if (self.context.sql_command_fence != null) .{ .ptr = self, .invoke = @import("../session/advisory_execution.zig").invoke } else null, .sequence_provider = if (self.server.source.supports(.sql_sequences)) .{ .ptr = self, .invoke = @import("sequence_execution.zig").invoke, .flush = @import("sequence_execution.zig").flush } else null, .write_version = self.active_write_version, .execution_binding_validator = if (self.read_requirements.after_write != null or self.pending_transaction_cut != null) .{ .ptr = self, .validate = validatePreparedExecution } else null, .scalar_control = .{ .ptr = self, .checkpoint = scalarCheckpoint }, .execution_io = self.server.embedding_provider_runtime.io, .ptr = self, .decision_provider = self.decision_provider, .temporary_relation_owner = self.temporaryLookupOwner(), .supports_managed_table_enrollment = self.server.cfg.sql_catalog_session_authority and self.server.cfg.managed_grant_secret != null, .supports_native_partition_membership = true, .supports_native_relation_lifetimes = @import("../../../metadata/topology_protocol.zig").current_version >= @import("../../../metadata/topology_protocol.zig").sql_relation_persistence_version, .supports_graph_relations = true, .supports_text_predicates = true, .supports_expression_access_hints = self.staged == null or self.staged.?.tables.len == 0, .predicate_only_mutations = true, .statement_mutations = if (self.active_transaction != null and self.range_reads != null) .{ .ptr = self, .begin = beginCommand } else null, .atomic_statement_read_set = self.active_transaction != null and self.range_reads != null, .coordinated_point_reads = self.active_transaction != null and self.range_reads != null, .coordinated_index_reads = self.dynamic_snapshot == null and self.pending_transaction_cut == null and self.active_transaction != null and self.range_reads != null and (self.staged == null or self.staged.?.tables.len == 0), .dynamic_statement_read_set = self.dynamic_snapshot != null or self.pending_transaction_cut != null, .vtable = if (self.server.source.supports(.sql_views)) &view_vtable else &table_vtable };
    }

    pub fn lockingFrame(self: *Adapter) !@import("../session/advisory_execution.zig").Frame {
        const fence = self.context.sql_command_fence orelse return error.SqlConnectionBusy;
        return .{
            .source = self.server.txn_sessions.durable orelse return error.SqlConnectionUnavailable,
            .connection = self.connection_id orelse return error.SqlConnectionNotFound,
            .principal = http_server.transactionPrincipal(self.identity.*) orelse "",
            .instance = try self.server.sql_connection_admission.executionInstance(self.server.embedding_provider_runtime.io),
            .fence = fence.*,
            .actor = try @import("../recovery/authorization_recovery.zig").lockActor(self.server, self.identity.*),
        };
    }
    pub fn lockingTransaction(self: *Adapter) ![16]u8 {
        return self.lockingTransactionMode(false);
    }
    pub fn lockingReadTransaction(self: *Adapter) ![16]u8 {
        return self.lockingTransactionMode(true);
    }
    fn lockingTransactionMode(self: *Adapter, read_only_allowed: bool) ![16]u8 {
        const id = if (self.active_transaction) |active| active else if (self.implicit_advisory) |scope| try scope.transaction() else return error.SqlTransactionNotActive;
        var state = (try self.server.txn_sessions.readSqlStateControlled(self.server.alloc, id, null, self.context)) orelse return error.SqlTransactionNotActive;
        defer state.deinit(self.server.alloc);
        if (!read_only_allowed and state.metadata.mode == .read_only) return error.SqlReadOnlyTransaction;
        return id;
    }
    pub fn lockingReadCommitted(self: *Adapter) !bool {
        const id = self.effectTransaction() orelse return error.SqlTransactionNotActive;
        var state = (try self.server.txn_sessions.readSqlStateControlled(self.server.alloc, id, null, self.context)) orelse return error.SqlTransactionNotActive;
        defer state.deinit(self.server.alloc);
        return state.metadata.isolation == .read_committed;
    }
    pub fn lockingCurrentRow(self: *Adapter, a: std.mem.Allocator, table: catalog.Table, key: []const u8, fields: []const []const u8) !?catalog.Row {
        // READ COMMITTED's post-wait refresh opens a new native cut while
        // retaining the original SQL/RLS authority and statement clock.
        var fresh = self.*;
        fresh.dynamic_snapshot = null;
        fresh.pending_transaction_cut = null;
        fresh.range_reads = null;
        const cursor = (try openScan(&fresh, a, table, .{ .fields = fields, .primary_key = key, .include_primary_digest = true, .limit = 1 })) orelse return error.SqlStatementSnapshotRequired;
        defer cursor.close(cursor.ptr);
        var page = try cursor.next(cursor.ptr, a, 1);
        defer page.deinit();
        if (page.rows.len == 0) return null;
        if (page.rows.len != 1 or !std.mem.eql(u8, page.rows[0].id, key)) return error.InvalidSqlBackendResponse;
        return try page.rows[0].cloneOwned(a);
    }

    /// Effect providers follow lazy advisory attachment without changing the
    /// row-read/staging path midway through the statement.
    pub fn effectTransaction(self: *const Adapter) ?[16]u8 {
        if (self.active_transaction) |id| return id;
        if (self.implicit_advisory) |scope| return scope.session.transaction_id;
        return null;
    }

    fn settingScope(self: *const Adapter) setting_catalog.Scope {
        const role: ?[]const u8 = if (self.identity.*) |identity| if (std.mem.startsWith(u8, identity.credential_principal, "api-key:")) identity.username else null else null;
        return .{ .principal = http_server.transactionPrincipal(self.identity.*) orelse "", .database = self.database, .role_principal = role };
    }

    pub fn settingCapture(self: *Adapter) @FieldType(catalog.Backend, "setting_capture") {
        const scope = self.settingScope();
        return .{ .owner = .{ .ptr = self, .load = loadSettings, .baseline = self.setting_baseline, .role_principal = scope.role_principal }, .scope = scope, .sql_user = if (self.identity.*) |identity| identity.username else null, .overlay = self.setting_overlay };
    }

    fn loadSettings(ptr: *anyopaque, alloc: std.mem.Allocator, scope: setting_catalog.Scope) !setting_catalog.RawSnapshot {
        const self: *Adapter = @ptrCast(@alignCast(ptr));
        if (!scope.matchesRequest(self.settingScope())) return error.Forbidden;
        if (scope.principal.len == 0) {
            // Runtime-owned controls remain available when authentication is
            // disabled. This grants no access to administrator/policy settings.
            if (self.server.cfg.auth_enabled) return error.Forbidden;
            if (self.expected_setting_epoch) |epoch| if (epoch != 1) return error.SettingCatalogChanged;
            return .{ .scope = scope, .epoch = 1, .definitions = &.{} };
        }
        var context = self.context;
        context.setting_read_principal = scope.principal;
        const bytes = try self.server.source.systemCatalog(alloc, context, .{ .setting_snapshot = scope });
        defer alloc.free(bytes);
        const snapshot = try record_reader.parseFromSliceLeaky(setting_catalog.RawSnapshot, alloc, bytes, .{ .allocate = .alloc_always });
        if (!snapshot.scope.matchesRequest(scope)) return error.InvalidSettingCatalogSnapshot;
        if (self.expected_setting_epoch) |epoch| if (snapshot.epoch != epoch) return error.SettingCatalogChanged;
        return http_server.authorizeSqlRoleDefaults(self.server, alloc, snapshot);
    }

    fn generateRowId(ptr: *anyopaque, alloc: std.mem.Allocator) ![]const u8 {
        const self: *Adapter = @ptrCast(@alignCast(ptr));
        try self.context.ensureActive();
        return @import("antfly_local_sources").storage_row_identity.generate(alloc, self.server.sharedApiIo() orelse return error.UnsupportedSqlExecution);
    }

    fn resolveConflictOwners(ptr: *anyopaque, alloc: std.mem.Allocator, scratch_alloc: std.mem.Allocator, table: catalog.Table, target: catalog.ConflictTarget, mutations: []const catalog.Mutation) ![]const catalog.ConflictOwner {
        const self: *Adapter = @ptrCast(@alignCast(ptr));
        try self.verify(alloc, table);
        try self.requireUnprotectedMutation(alloc, table);
        const integrity = @import("antfly_local_sources").api_relational_integrity_commit;
        const predicates = try @import("antfly_local_sources").sql_conflict_predicate.toNative(alloc, target.conditions);
        const keys = try @import("antfly_local_sources").sql_conflict_predicate.expressionsToNative(alloc, target.expressions);
        if (self.command) |command| {
            try command.noteTarget(table);
            const owner = try command.uniqueOwner();
            const writes = try @import("antfly_local_sources").sql_mutation_images.writes(db_types.BatchWrite, alloc, mutations);
            const observations = try owner.resolve(alloc, table.physical_name, table.schema_version, .{ .columns = target.columns, .expressions = keys, .predicate = predicates, .constraint_name = target.constraint_name }, writes);
            try self.verify(alloc, table);
            const result = try alloc.alloc(catalog.ConflictOwner, observations.len);
            for (observations, result) |*observation, *out| out.* = .{ .key = observation.key, .identity = observation.identity, .identities = observation.identities, .guard = observation };
            return result;
        }
        var snapshot = (try self.server.source.adminSnapshot()) orelse return error.IntegrityCatalogUnavailable;
        defer self.server.source.freeAdminSnapshot(&snapshot);
        const writes = try @import("antfly_local_sources").sql_mutation_images.writes(db_types.BatchWrite, alloc, mutations);
        const previous_view = if (self.staged) |staged| try staged.distributedTables(alloc) else null;
        defer if (previous_view) |view| view.deinit();
        const previous = if (previous_view) |view| view.tables else &.{};
        const owners = try integrity.resolveConflictTargetOwnersWithScratch(alloc, scratch_alloc, self.server.table_reads orelse return error.UnsupportedSqlExecution, snapshot.tables, snapshot.ranges, table.physical_name, table.schema_version, .{ .columns = target.columns, .expressions = keys, .predicate = predicates, .constraint_name = target.constraint_name }, writes, previous, self.context);
        try self.verify(alloc, table);
        const result = try alloc.alloc(catalog.ConflictOwner, owners.len);
        for (owners, result) |*owner, *out| out.* = .{ .key = owner.key, .identity = owner.identity, .identities = owner.identities, .guard = owner };
        return result;
    }

    fn conflictGuards(alloc: std.mem.Allocator, mutations: []const catalog.Mutation) !?@import("../../transactions.zig").TableCommitRequest.ConflictGuards {
        const integrity = @import("antfly_local_sources").api_relational_integrity_commit;
        const Command = @import("antfly_local_sources").storage_db_relational_integrity_contract.Command;
        var generation: ?[32]u8 = null;
        var commands: std.ArrayList(Command) = .empty;
        for (mutations) |mutation| if (mutation.conflict_guard) |proof| {
            const owner: *const integrity.ConflictOwner = @ptrCast(@alignCast(proof));
            if (generation) |previous| if (!std.mem.eql(u8, &previous, &owner.generation_set)) return error.PreparedGenerationChanged;
            generation = owner.generation_set;
            try commands.appendSlice(alloc, owner.guards);
        };
        return if (generation) |version| .{ .generation_set = version, .commands = commands.items } else null;
    }

    const ReadLockCompletion = struct {
        root: *Adapter,
        scope: ?*ImplicitTransaction,
        eligible: std.atomic.Value(bool),

        fn finishStatement(self: *@This(), scope: *ImplicitTransaction) !void {
            if (self.eligible.load(.acquire) and scope.phase == .active) {
                const id = scope.owned_transaction_id orelse return error.SqlTransactionOutcomeUnknown;
                if (self.root.data_lock_owner) |owner| {
                    if (owner.onlyAccessShare(id)) try complete(self);
                }
            }
            // A retired lock scope is already done. Otherwise use the normal
            // coordinator, including every write or non-table lock effect.
            try scope.finish();
        }

        fn complete(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const scope = self.scope orelse return;
            if (self.root.implicit_advisory != scope) return error.SqlTransactionOutcomeUnknown;
            if (!self.eligible.load(.acquire) or scope.mutation or self.root.active_transaction != null) return;
            if (scope.phase == .dormant or scope.phase == .done) return;
            if (scope.phase != .active) return; // existing sealed decision keeps its completion owner
            const id = scope.owned_transaction_id orelse return error.SqlTransactionOutcomeUnknown;
            if (scope.session.transaction_id == null or !std.mem.eql(u8, &scope.session.transaction_id.?, &id)) return error.SqlTransactionOutcomeUnknown;
            const durable = self.root.server.txn_sessions.durable orelse return error.SqlConnectionUnavailable;
            var state = (try durable.loadIntoControlled(self.root.server.alloc, id, self.root.context)) orelse return error.SqlTransactionNotActive;
            defer state.deinit(self.root.server.alloc);
            if (!std.mem.eql(u8, &state.txn_id, &id) or !std.meta.eql(state.connection_id, self.root.connection_id)) return error.SqlTransactionOutcomeUnknown;
            // A lazy table-lock-only read has no row/effect capsule. Never
            // commit unrelated staged effects early merely because it SELECTed.
            if (!try hasOnlyReadLocks(self.root.server.alloc, state)) return;
            try scope.retireReadLocks();
        }
    };

    pub fn hasOnlyReadLocks(a: std.mem.Allocator, state: @import("../../transactions.zig").Session) !bool {
        if (state.staged != null or state.volatile_payload != null or !state.volatile_payload_available or state.commit_execution_started or
            state.commit_body_digest != null or state.execution_plan != null or state.external_preparation != null or
            state.external_preparation_prepared or state.terminal_abort or state.terminal_commit != null or state.savepoints.count() != 0) return false;
        const metadata = state.sql orelse return false;
        if (metadata.failed or metadata.isolation != .read_committed or state.native_sql_cut != null or
            metadata.catalog_generations.entries.items.len != 0 or metadata.notifications.commands.items.len != 0 or
            !std.meta.eql(metadata.search_path_active, metadata.search_path_committed)) return false;
        // Existing connection baselines are allowed. Compare values, not their
        // independently owned JSON string/slice addresses.
        const active = try std.json.Stringify.valueAlloc(a, state.setting_active.items, .{});
        defer a.free(active);
        const committed = try std.json.Stringify.valueAlloc(a, state.setting_committed.items, .{});
        defer a.free(committed);
        return std.mem.eql(u8, active, committed);
    }

    /// Actual effect providers call this only when invoked (including through
    /// routines and untaken syntax is irrelevant). Their original execution
    /// and outer completion remain unchanged; only early read completion stops.
    pub fn noteTransactionalEffect(self: *Adapter) void {
        if (self.read_lock_completion) |completion| completion.eligible.store(false, .release);
    }

    fn ddl(ptr: *anyopaque, allocators: catalog.DdlAllocators, input: catalog.Ddl) !catalog.DdlOutcome {
        const self: *Adapter = @ptrCast(@alignCast(ptr));
        // Catalog jobs are not transaction participants yet. Never commit
        // their namespace change independently of an explicit SQL transaction.
        if (input == .catalog_ddl and input.catalog_ddl.kind == .database and input.catalog_ddl.action == .drop and self.active_transaction != null) return error.SqlDdlInsideTransaction;
        if ((input == .populate or (input == .catalog_ddl and input.catalog_ddl.action == .setting_default)) and self.active_transaction != null) return error.UnsupportedSqlExecution;
        if (input == .catalog_ddl and input.catalog_ddl.action == .security_label) {
            if (self.active_transaction != null) return error.SqlDdlInsideTransaction;
            return @import("../catalog/security_labels.zig").execute(self.server, self.identity.*, self.context, self.database, self.namespace, allocators, input.catalog_ddl, self.ddl_search_path);
        }
        if (input == .catalog_ddl and input.catalog_ddl.action == .truncate) {
            if (self.active_transaction != null and self.server.cfg.sql_catalog_session_authority)
                return @import("private_relation.zig").truncate(self, allocators.result, input.catalog_ddl);
            var guard_arena = std.heap.ArenaAllocator.init(allocators.scratch);
            defer guard_arena.deinit();
            const tables = if (self.ddl_guard) |guard| (try guard.objects(guard_arena.allocator())).tables else null;
            return @import("../catalog/truncate.zig").executeWithAdapterBound(self, allocators.result, input.catalog_ddl, tables);
        }
        if (input == .catalog_ddl and input.catalog_ddl.action == .maintenance) return @import("../catalog/maintenance.zig").execute(self, allocators, input.catalog_ddl);
        if (input == .catalog_ddl and input.catalog_ddl.kind == .named_type) return @import("../catalog/type_ddl.zig").execute(self, allocators, input.catalog_ddl);
        if (input == .catalog_ddl and input.catalog_ddl.kind == .cast) return @import("../catalog/cast_ddl.zig").execute(self, allocators, input.catalog_ddl);
        if (input == .catalog_ddl and (input.catalog_ddl.kind == .function or input.catalog_ddl.kind == .procedure or input.catalog_ddl.kind == .operator or input.catalog_ddl.kind == .aggregate))
            return @import("../catalog/routine_ddl.zig").execute(self, allocators, input.catalog_ddl);
        if (input == .populate) {
            if (self.read_lock_completion) |outer| outer.eligible.store(false, .release);
            const scope = self.implicit_advisory;
            var completion: ReadLockCompletion = .{ .root = self, .scope = scope, .eligible = .init(self.read_lock_completion == null and self.active_transaction == null and (scope == null or scope.?.phase == .dormant)) };
            const prior = self.read_lock_completion;
            self.read_lock_completion = &completion;
            defer self.read_lock_completion = prior;
            var source: @import("population_delivery.zig").SourceCompletion = .{ .owner = &completion, .complete = ReadLockCompletion.complete };
            const bound = try source.bind(input.populate);
            if (bound.intent.operation == .refresh_materialized_view)
                return @import("population.zig").executeRefresh(self, allocators, bound);
            return @import("../catalog/catalog.zig").executeWithAllocators(self.server, self.identity.*, self.context, self.database, self.namespace, allocators, .{ .populate = bound }, self.ddl_search_path);
        }
        if (input == .create_table and input.create_table.managed_enrollment and self.active_transaction != null)
            return error.SqlDdlInsideTransaction;
        if (input == .create_table and self.active_transaction != null) {
            return (try @import("private_relation.zig").create(self, allocators, input.create_table)) orelse return error.SqlDdlInTransaction;
        }
        if (input == .catalog_ddl and input.catalog_ddl.kind == .collation) return @import("../catalog/collation_ddl.zig").execute(self, allocators, input.catalog_ddl);
        if (input == .catalog_ddl and input.catalog_ddl.replication != null) return @import("../catalog/replication_ddl.zig").execute(self, allocators, input.catalog_ddl);
        return @import("../catalog/catalog.zig").executeBound(self.server, self.identity.*, self.context, self.database, self.namespace, allocators, input, self.ddl_search_path, self.ddl_guard);
    }

    fn checkpoint(ptr: *anyopaque) !void {
        const self: *Adapter = @ptrCast(@alignCast(ptr));
        try self.context.ensureActive();
    }

    fn scalarCheckpoint(ptr: ?*anyopaque) !void {
        // Explicitly non-suspending: only cancellation/deadline inspection.
        try checkpoint(ptr.?);
    }

    pub fn recordPreparedBinding(self: *Adapter, alloc: std.mem.Allocator, table: catalog.Table) !void {
        if (self.prepared_bindings) |bindings| try @import("../session/prepared.zig").Binding.verify(bindings, table);
        if (self.collect_prepared_bindings) |bindings| {
            const current = try @import("../session/prepared.zig").Binding.from(table);
            const existing = for (bindings.items) |entry| {
                if (entry.kind == current.kind and entry.graph_pattern_hash == current.graph_pattern_hash and std.mem.eql(u8, entry.database, current.database) and std.mem.eql(u8, entry.namespace, current.namespace) and std.mem.eql(u8, entry.name, current.name)) {
                    try @import("../session/prepared.zig").Binding.verify(&.{entry}, table);
                    break true;
                }
            } else false;
            if (!existing) {
                if (bindings.items.len >= 64) return error.SqlProgramLimitExceeded;
                try bindings.append(alloc, current);
            }
        }
    }

    fn resolveGraph(ptr: *anyopaque, alloc: std.mem.Allocator, definition: ast.GraphTable) !catalog.Table {
        const self: *Adapter = @ptrCast(@alignCast(ptr));
        try self.context.ensureActive();
        if (self.server.tenantTraffic(self.identity.*)) return error.Forbidden;
        const database = definition.name.database orelse self.database;
        const namespace = definition.name.namespace orelse self.namespace;
        // Graph catalog resources currently belong to default.public. A
        // qualified name must never silently select that graph in another scope.
        if (!std.mem.eql(u8, database, system_catalog.default_database_name) or !std.mem.eql(u8, namespace, system_catalog.default_namespace_name)) return error.CatalogNotFound;
        if (!try http_server.resourcePermissionCurrentlyAllowed(self.identity.*, .graph, definition.name.table, .read)) return error.Forbidden;
        const bytes = try self.server.source.systemCatalog(alloc, self.context, .{ .read = .{ .kind = .graph, .name = definition.name.table } });
        const state = try record_reader.parseFromSliceLeaky(system_catalog.State, alloc, bytes, .{ .allocate = .alloc_always });
        // Resolve the label tables at the same logical cut as the mapping.
        if (self.revision) |revision| if (revision != state.revision) return error.CatalogGenerationChanged;
        self.revision = state.revision;
        const record = state.find(.graph, 0, definition.name.table) orelse return error.CatalogNotFound;
        const cypher = @import("cypher");
        var graph = try system_catalog.graphForExecution(alloc, record);
        const logical = try cypher.catalog.parseDefinition(alloc, record.name, graph.incarnation, graph.revision, record.source_json);
        var targets: std.ArrayList(system_catalog.Target) = .empty;
        const positions = try alloc.alloc(usize, logical.labels.len);
        for (logical.labels, positions, 0..) |label, *position, index| {
            const target = try system_catalog.graphLabelTarget(state, record.graph_tables[index], label);
            position.* = for (targets.items, 0..) |prior, prior_index| {
                if (std.mem.eql(u8, prior.database, target.database) and std.mem.eql(u8, prior.namespace, target.namespace) and std.mem.eql(u8, prior.table, target.table)) break prior_index;
            } else append: {
                const next = targets.items.len;
                try targets.append(alloc, target);
                break :append next;
            };
        }
        const dependencies = try self.resolveMany(alloc, targets.items, .read);
        const resolved_record = try @import("../../../system_catalog/graph_bindings.zig").resolveAliases(alloc, record, dependencies);
        graph = try system_catalog.graphForExecution(alloc, resolved_record);
        for (@constCast(graph.labels), positions) |*physical, position| {
            const target = targets.items[position];
            const table = dependencies[position];
            physical.logical_table = target.table;
            physical.database = target.database;
            physical.namespace = target.namespace;
            if (table.id != physical.table_id or !std.mem.eql(u8, table.physical_name, physical.table)) return error.CatalogGenerationChanged;
        }
        try cypher.binder.validate(alloc, graph, definition.query);
        const binding = try alloc.create(catalog.graph_relation.Binding);
        binding.* = .{ .definition = definition, .graph = graph, .catalog_json = try std.json.Stringify.valueAlloc(alloc, resolved_record, .{}), .dependencies = dependencies };
        const table: catalog.Table = .{ .id = record.id, .physical_name = record.name, .schema_version = 1, .storage_mode = .document, .columns = try catalog.graph_relation.columns(alloc, binding.*), .scope = .{ .database = database, .namespace = namespace, .name = record.name, .revision = state.revision }, .graph = binding };
        try self.recordPreparedBinding(alloc, table);
        return table;
    }

    // A signed gateway grant identifies one logical relation. Project it
    // only while resolving the operator-pinned name, then check its ID
    // before installing any physical alias. Local users need both grants.
    fn resourceForBinding(self: *Adapter, alloc: std.mem.Allocator, target: system_catalog.Target, id: ?u64) ![]const u8 {
        if (self.partition_resource) |logical| {
            const expected = self.binding_partition orelse return error.Forbidden;
            const entry = try self.server.tenantProfile().?.lookup(expected);
            const part = entry.partition orelse return error.Forbidden;
            if ((id != null and id != expected) or !std.mem.eql(u8, target.database, "default") or
                !std.mem.eql(u8, target.namespace, "public") or !std.mem.eql(u8, target.table, part.name)) return error.Forbidden;
            return logical;
        }
        return try target.resourceNameAlloc(alloc);
    }

    /// Bind unique targets in one metadata epoch. Admission checks every logical
    /// target before projecting its physical permission alias.
    pub fn resolveMany(self: *Adapter, alloc: std.mem.Allocator, targets: []const system_catalog.Target, action: catalog.Action) ![]catalog.Table {
        return self.resolveManyImpl(alloc, targets, action, null);
    }

    /// A buffered join retains the private inputs of each scan, including
    /// keys and expressions absent from the output. Resolve all their roles
    /// in one catalog read without applying one table's columns to another.
    pub fn resolveManagedReads(self: *Adapter, alloc: std.mem.Allocator, targets: []const system_catalog.Target, projections: []const []const ast.Projection) ![]catalog.Table {
        if (targets.len != projections.len) return error.InvalidSqlBackendResponse;
        return self.resolveManyImpl(alloc, targets, .read, projections);
    }

    fn resolveManyImpl(self: *Adapter, alloc: std.mem.Allocator, targets: []const system_catalog.Target, action: catalog.Action, retained: ?[]const []const ast.Projection) ![]catalog.Table {
        const access = @import("authorization_runtime.zig");
        const sql_principal = try access.principal(self);
        for (targets) |target| {
            try target.validate();
            const logical = try self.resourceForBinding(alloc, target, null);
            const permission: @import("../../../usermgr/mod.zig").PermissionType = switch (action) {
                .read => .read,
                .write, .read_write => .write,
                .admin => .admin,
            };
            if (self.identity.*) |identity| {
                if (!http_server.permissionsAllow(identity.permissions, .table, logical, permission) and sql_principal == null) return error.Forbidden;
                if (action == .read_write and !http_server.permissionsAllow(identity.permissions, .table, logical, .read) and sql_principal == null) return error.Forbidden;
            }
        }
        if (!self.server.source.supports(.query_definitions)) return error.UnsupportedSqlExecution;
        const lookup: system_catalog.ResolveMany = .{ .targets = targets, .include_query_definitions = true, .expected_revision = self.revision, .sql_principal = sql_principal, .include_source_epoch = self.context.bound_catalog_incarnation != null };
        var private = self.context;
        if (sql_principal != null) private.setting_admin = true;
        const bytes = try self.server.source.systemCatalog(alloc, private, .{ .resolve_many = lookup });
        const snapshot = try record_reader.parseFromSliceLeaky(system_catalog.ResolvedMany, alloc, bytes, .{ .allocate = .alloc_always });
        try snapshot.validateAuthority(alloc, lookup);
        if (snapshot.sql_authority) |authority| self.sql_authority = authority;
        try self.context.checkCatalogIncarnation(snapshot.source_epoch);
        if (self.revision) |revision| if (revision != snapshot.revision) return error.CatalogGenerationChanged;
        if (self.missing_target_epoch) |epoch| if (snapshot.source_epoch == null or !epoch.eql(snapshot.source_epoch.?)) return error.CatalogGenerationChanged;
        if (snapshot.tables.len != targets.len) return error.InvalidSqlBackendResponse;
        // An absent higher-priority search-path candidate is part of this read cut.
        self.revision = snapshot.revision;
        const bindings = try alloc.alloc(catalog.Table, targets.len);
        for (targets, snapshot.tables, bindings, 0..) |target, resolved, *binding, i| {
            const table = resolved orelse {
                // Legacy default.public physical tables can change without
                // changing the logical namespace revision.
                self.missing_target_epoch = snapshot.source_epoch;
                return error.TableNotFound;
            };
            if (table.managed_relational != null) {
                const original = self.managed_read;
                defer self.managed_read = original;
                // A retained policy already names physical protected inputs.
                // Never reinterpret them through a prior query's aliases.
                if (retained) |projections| self.managed_read = .{ .projections = projections[i] };
                binding.* = try self.bindResolvedTable(alloc, target, table, snapshot.revision, action);
                continue;
            }
            if (retained != null) return error.CatalogGenerationChanged;
            const logical = try self.resourceForBinding(alloc, target, table.table_id);
            const native_rights = @import("authorization_runtime.zig").admittedNativeRights(self.identity.*, logical);
            const privileges = @import("antfly_local_sources").system_catalog_privileges.Access;
            const granted = table.sql_access;
            if (action == .read or action == .read_write) {
                if (native_rights & privileges.bit(.select) == 0 and (granted == null or !granted.?.allows(.select))) return error.Forbidden;
            }
            if (action != .read) {
                // Batch graph dependencies currently only read. Other actions
                // retain the complete ordinary SQL mutation admission path.
                binding.* = try resolveDirect(self, alloc, .{ .database = target.database, .namespace = target.namespace, .table = target.table }, action);
                continue;
            }
            binding.* = try self.bindResolvedTable(alloc, target, table, snapshot.revision, action);
        }
        return bindings;
    }

    fn releaseIndexCatalogs(self: *Adapter) void {
        if (self.statement_index_catalogs) |*cuts| {
            var values = cuts.valueIterator();
            while (values.next()) |bytes| self.server.alloc.free(bytes.*);
            cuts.deinit(self.server.alloc);
            self.statement_index_catalogs = null;
        }
    }
    fn bindIndexCatalog(self: *Adapter, out: std.mem.Allocator, table_id: u64, indexes_json: []const u8) ![]const u8 {
        if (self.statement_index_catalogs) |*cuts| if (cuts.get(table_id)) |cut| return out.dupe(u8, cut);
        const projected = if (std.mem.indexOf(u8, indexes_json, "_index_aliases") != null or std.mem.indexOfScalar(u8, indexes_json, '\\') != null)
            try self.server.index_alias_cache.project(self.server.alloc, out, indexes_json)
        else
            try out.dupe(u8, "{}");
        errdefer out.free(projected);
        if (self.statement_index_catalogs) |*cuts| {
            const owned = try self.server.alloc.dupe(u8, projected);
            errdefer self.server.alloc.free(owned);
            try cuts.put(self.server.alloc, table_id, owned);
        }
        return projected;
    }

    fn resolveRead(ptr: *anyopaque, alloc: std.mem.Allocator, input: ast.Name) !catalog.ReadRelation {
        const self: *Adapter = @ptrCast(@alignCast(ptr));
        const name = try self.preparedName(input);
        return @import("lookup_path.zig").resolveReadOnPath(self.pathBackend(), alloc, name, self.ddl_search_path);
    }

    fn resolveReadDirect(ptr: *anyopaque, alloc: std.mem.Allocator, name: ast.Name) !catalog.ReadRelation {
        const self: *Adapter = @ptrCast(@alignCast(ptr));
        if (self.prepared_bindings) |bindings| {
            for (bindings) |binding| {
                if (binding.kind != .view or !std.mem.eql(u8, binding.database, name.database orelse self.database) or
                    !std.mem.eql(u8, binding.namespace, name.namespace orelse self.namespace) or
                    !std.mem.eql(u8, binding.name, name.table)) continue;
                // A prepared root is already bound. A rename/name reuse may
                // change the spelling, never the stored identity being read.
                const bytes = try self.server.source.systemCatalog(alloc, self.context, .{ .resolve_many = .{
                    .sql_sources = &.{.{ .view_id = binding.id }},
                    .expected_revision = self.revision,
                    .include_query_definitions = true,
                } });
                const snapshot = try record_reader.parseFromSliceLeaky(system_catalog.ResolvedMany, alloc, bytes, .{ .allocate = .alloc_always });
                if (!snapshot.sql_sources_resolved or snapshot.sql_sources.len != 1) return error.UnsupportedSqlExecution;
                if (self.revision) |revision| if (revision != snapshot.revision) return error.CatalogGenerationChanged;
                self.revision = snapshot.revision;
                const source = snapshot.sql_sources[0] orelse return error.CatalogGenerationChanged;
                if (source.value != .view or source.value.view.id != binding.id) return error.CatalogGenerationChanged;
                return @import("view_execution.zig").prepare(self, alloc, source.target, source.value.view, null);
            }
        }
        const table = resolveDirect(ptr, alloc, name, .read) catch |err| switch (err) {
            error.TableNotFound => {
                const views = @import("view_execution.zig");
                const target: system_catalog.Target = .{ .database = name.database orelse self.database, .namespace = name.namespace orelse self.namespace, .table = name.table };
                const snapshot = try views.lookup(self, alloc, target);
                const source = snapshot.sql_sources[0] orelse return error.TableNotFound;
                return switch (source.value) {
                    .view => |resource| views.prepare(self, alloc, source.target, resource, null),
                    .table => |value| .{ .table = try self.bindResolvedTable(alloc, source.target, value.binding, snapshot.revision, .read) },
                };
            },
            else => return err,
        };
        return .{ .table = table };
    }

    fn resolve(ptr: *anyopaque, alloc: std.mem.Allocator, input: ast.Name, action: catalog.Action) !catalog.Table {
        const self: *Adapter = @ptrCast(@alignCast(ptr));
        const name = try self.preparedName(input);
        return @import("lookup_path.zig").resolveOnPath(self.pathBackend(), alloc, name, action, self.ddl_search_path);
    }

    fn resolveDirect(ptr: *anyopaque, alloc: std.mem.Allocator, name: ast.Name, action: catalog.Action) !catalog.Table {
        const self: *Adapter = @ptrCast(@alignCast(ptr));
        const target: system_catalog.Target = .{ .database = name.database orelse self.database, .namespace = name.namespace orelse self.namespace, .table = name.table };
        try target.validate();
        if (try @import("private_relation.zig").resolve(self, alloc, target, action)) |binding| return binding;
        const logical = try target.resourceNameAlloc(alloc);
        const permission: @import("../../../usermgr/mod.zig").PermissionType = switch (action) {
            .read => .read,
            .write, .read_write => .write,
            .admin => .admin,
        };
        const access = @import("authorization_runtime.zig");
        const native_allowed = if (self.identity.*) |identity| http_server.permissionsAllow(identity.permissions, .table, logical, permission) and (action != .read_write or http_server.permissionsAllow(identity.permissions, .table, logical, .read)) else true;
        const sql_principal = try access.principal(self);
        var temporary_namespace: [72]u8 = undefined;
        const own_temporary_candidate = if (self.temporaryLookupOwner()) |owner|
            std.mem.eql(u8, target.namespace, try owner.namespace(&temporary_namespace))
        else
            false;
        // A missing private namespace is the implicit TEMP search-path miss,
        // not a request to read an unauthorized ordinary namespace. A present
        // relation still requires the full credential/SQL-rights checks below.
        if (!native_allowed and !own_temporary_candidate and (sql_principal == null or (action == .admin and self.table_privileges == 0))) return error.Forbidden;
        // A narrow definition read pins schema and physical identity in one
        // catalog epoch; never enumerate/clone every table on a SQL request.
        if (!self.server.source.supports(.query_definitions)) return error.UnsupportedSqlExecution;
        const lookup: system_catalog.ResolveMany = .{ .targets = &.{target}, .include_query_definitions = true, .expected_revision = self.revision, .sql_principal = sql_principal, .include_source_epoch = self.context.bound_catalog_incarnation != null };
        var private = self.context;
        if (sql_principal != null) private.setting_admin = true;
        const bytes = try self.server.source.systemCatalog(alloc, private, .{ .resolve_many = lookup });
        const snapshot = try record_reader.parseFromSliceLeaky(system_catalog.ResolvedMany, alloc, bytes, .{ .allocate = .alloc_always });
        try snapshot.validateAuthority(alloc, lookup);
        if (snapshot.sql_authority) |authority| self.sql_authority = authority;
        try self.context.checkCatalogIncarnation(snapshot.source_epoch);
        if (self.revision) |revision| if (revision != snapshot.revision) return error.CatalogGenerationChanged;
        if (self.missing_target_epoch) |epoch| if (snapshot.source_epoch == null or !epoch.eql(snapshot.source_epoch.?)) return error.CatalogGenerationChanged;
        if (snapshot.tables.len != 1) return error.InvalidSqlBackendResponse;
        // Keep the revision of the actual binding, including a search-path miss.
        self.revision = snapshot.revision;
        const table = snapshot.tables[0] orelse {
            self.missing_target_epoch = snapshot.source_epoch;
            if (!native_allowed and !own_temporary_candidate) return error.Forbidden;
            if (action != .read) {
                const resolved = try @import("view_execution.zig").lookup(self, alloc, target);
                if (resolved.sql_sources[0]) |source| switch (source.value) {
                    .view => |view| {
                        const record = try record_reader.parseFromSliceLeaky(@import("../../../system_catalog/views.zig").Record, alloc, view.source_json, .{});
                        if (record.materialization != null) return error.MaterializedViewReadOnly;
                        return error.UnsupportedSqlExecution;
                    },
                    else => {},
                };
            }
            return error.TableNotFound;
        };
        if (!native_allowed and table.managed_relational == null) {
            const granted = table.sql_access orelse return error.Forbidden;
            if (self.table_privileges != 0) {
                if (granted.rights & self.table_privileges != self.table_privileges) return error.Forbidden;
            } else {
                const writes = @import("antfly_local_sources").system_catalog_privileges.Access.bit(.insert) | @import("antfly_local_sources").system_catalog_privileges.Access.bit(.update) | @import("antfly_local_sources").system_catalog_privileges.Access.bit(.delete);
                if ((action == .read or action == .read_write) and !granted.allows(.select)) return error.Forbidden;
                if ((action == .write or action == .read_write) and granted.rights & writes == 0) return error.Forbidden;
            }
        }
        return self.bindResolvedTable(alloc, target, table, snapshot.revision, action);
    }

    pub fn bindResolvedTable(self: *Adapter, alloc: std.mem.Allocator, target: system_catalog.Target, table: system_catalog.ResolvedTable, revision: u64, action: catalog.Action) !catalog.Table {
        return self.bindResolvedTableImpl(alloc, target, table, revision, action, true);
    }
    pub fn bindViewSource(self: *Adapter, alloc: std.mem.Allocator, target: system_catalog.Target, table: system_catalog.ResolvedTable, revision: u64) !catalog.Table {
        return self.bindResolvedTableImpl(alloc, target, table, revision, .read, false);
    }
    fn capturePartitionFamily(self: *Adapter, a: std.mem.Allocator, target: system_catalog.Target, revision: u64, id: u64, schema_json: []const u8) !*const system_catalog.ResolvedPartitionFamily {
        const qualified: system_catalog.RelationTarget = .{ .database = target.database, .namespace = target.namespace, .name = target.table };
        const lookup: system_catalog.ResolveMany = .{ .relations = &.{qualified}, .include_query_definitions = true, .include_partition_families = true, .include_source_epoch = self.context.bound_catalog_incarnation != null, .expected_revision = revision };
        const bytes = try self.server.source.systemCatalog(a, self.context, .{ .resolve_many = lookup });
        defer a.free(bytes);
        const snapshot = try record_reader.parseFromSliceLeaky(system_catalog.ResolvedMany, a, bytes, .{ .allocate = .alloc_always });
        try snapshot.validateRelations(lookup);
        try self.context.checkCatalogIncarnation(snapshot.source_epoch);
        if (snapshot.revision != revision or snapshot.relations.len != 1) return error.PartitionCatalogChanged;
        const resolved = snapshot.relations[0] orelse return error.PartitionCatalogChanged;
        if (resolved.table.table_id != id or !std.mem.eql(u8, (resolved.table.query_definition orelse return error.PartitionCatalogChanged).schema_json, schema_json))
            return error.PartitionCatalogChanged;
        const family = resolved.table.partition_family orelse return error.PartitionCatalogChanged;
        try family.validate(resolved.table);
        return family;
    }

    fn bindPartitionFamily(self: *Adapter, a: std.mem.Allocator, parent: *catalog.Table, native: *const system_catalog.ResolvedPartitionFamily, revision: u64) !void {
        const core = @import("antfly_local_sources").system_catalog_table_partitions;
        const descriptor_digest = try native.descriptor.digest();
        const policy_digest = try native.descriptor.policy.digest();
        const authority = try a.create(catalog.Table);
        authority.* = parent.*;
        parent.indexes = &.{};
        parent.index_definitions = &.{};
        const leaves = try a.alloc(catalog.Table, native.leaves.len);
        const family = try a.create(catalog.PartitionFamily);
        family.* = .{ .descriptor = native.descriptor, .parent_guard = native.parent_guard, .leaves = leaves };
        for (native.leaves, native.descriptor.members, leaves) |member, declaration, *leaf| {
            try member.table.requireRequestAccess(self.context.native_service, self.context.sql_relation_owner);
            const definition = member.table.query_definition orelse return error.PartitionCatalogChanged;
            leaf.* = try self.server.sql_schema_cache.resolve(self.server.sqlPlanCacheIo(), a, definition.schema_json, member.table.table_id, member.table.name);
            leaf.schema_json = definition.schema_json;
            leaf.logical_relation_id = member.table.logical_relation_id;
            leaf.sql_persistence = definition.sql_persistence;
            leaf.scope = .{ .database = member.guard.target.database, .namespace = member.guard.target.namespace, .name = member.guard.logical_table, .revision = revision };
            leaf.partition_parent = authority;
            leaf.partition_guard = &family.parent_guard;
            leaf.partition_route = .{ .parent_id = parent.id, .parent_revision = native.descriptor.revision, .parent_descriptor = descriptor_digest, .child_id = member.table.table_id, .child_schema_version = declaration.relation.schema_version, .membership_generation = declaration.membership_generation, .policy = policy_digest, .inherited = try core.inheritanceDigest(declaration.inherited) };
        }
        try family.validate();
        parent.partition_family = family;
    }

    fn requireTenantBoundary(self: *Adapter, alloc: std.mem.Allocator, database: []const u8, table: catalog.Table) !void {
        const classification = try self.server.tenantProfile().?.lookup(table.id);
        if (classification.shared_reference) return;
        if (classification.exclusive_tenant) |owner| {
            const identity = self.identity.* orelse return error.Forbidden;
            const scope = @import("../../../usermgr/mod.zig").row_policy_authority.tenant_scope;
            const tenant = try scope.selected(alloc, identity.metadata_json) orelse return error.Forbidden;
            if (!std.mem.eql(u8, owner, tenant)) return error.Forbidden;
        }
        const ordinal = for (table.columns, 0..) |column, i| {
            if (column.type == .string and std.mem.eql(u8, column.name, classification.tenant_column)) break i;
        } else return error.Forbidden;
        const caller = (self.identity.* orelse return error.Forbidden).username;
        var context = self.context;
        context.setting_read_principal = caller;
        const bytes = try self.server.source.systemCatalog(alloc, context, .{ .policy_snapshot = .{ .table_id = table.id, .principal = caller, .database = database } });
        defer alloc.free(bytes);
        const policies = @import("antfly_local_sources").system_catalog_policies;
        var parsed = try record_reader.parseFromSlice(policies.Snapshot, alloc, bytes, .{});
        defer parsed.deinit();
        const snapshot = parsed.value;
        if (snapshot.table_id != table.id or snapshot.schema_version != table.schema_version or
            !std.mem.eql(u8, snapshot.principal, caller) or !std.mem.eql(u8, database, snapshot.database)) return error.Forbidden;
        try classification.requireServing(snapshot.policy_generation, snapshot.catalog_epoch);
        // Replication treats missing keys as tombstones. Require evidence
        // of complete visibility on both sides before permitting that use.
        var boundary = false;
        var writer_version: u8 = 0;
        var allows_all = false;
        var filtered = false;
        var portable = true;
        for (snapshot.records) |record| {
            if (record.table_id != table.id) return error.Forbidden;
            if (record.isTenantBoundaryOn(ordinal, table.storage_mode == .document, classification.tenant_column)) {
                boundary = true;
                writer_version = @max(writer_version, record.tenant_writer_version);
                continue;
            }
            const fence = @import("../catalog/tenant_fence.zig");
            if (!record.permissive or record.roles.len != 1 or !std.mem.eql(u8, record.roles[0], "PUBLIC") or
                !record.commands.select or !record.commands.insert or !record.commands.update or !record.commands.delete or
                !fence.unconditional(record.using) or !fence.unconditional(record.with_check)) portable = false;
            if (!record.commands.select) continue;
            if (!record.permissive) filtered = true else if (record.roles.len == 1 and std.mem.eql(u8, record.roles[0], "PUBLIC") and @import("../catalog/tenant_fence.zig").unconditional(record.using)) allows_all = true;
        }
        if (!boundary or (classification.online_rekey and writer_version != 1)) return error.Forbidden;
        if (self.tenant_policies) |cuts| {
            try cuts.record(table.id, .{ .generation = snapshot.policy_generation, .epoch = snapshot.catalog_epoch, .schema = snapshot.schema_version, .writer_version = writer_version, .whole_tenant = allows_all and !filtered, .portable = allows_all and portable });
        } else if (classification.follow_policy) return error.Forbidden;
    }

    fn bindResolvedTableImpl(self: *Adapter, alloc: std.mem.Allocator, target: system_catalog.Target, table: system_catalog.ResolvedTable, revision: u64, action: catalog.Action, capture_prepared: bool) !catalog.Table {
        if (table.managed_relational != null) {
            // The managed point reader has no tenant row-policy scan. Only
            // explicitly shared references can use its ordinary grant checks.
            if (self.server.tenantTraffic(self.identity.*)) {
                const entry = try self.server.tenantProfile().?.lookup(table.table_id);
                if (action != .read or !entry.shared_reference or self.tenant_retrieval) return error.Forbidden;
            }
            if (!capture_prepared or self.copy_input or action == .admin or
                (action != .read and self.managed_point_write == null)) return error.UnsupportedSqlExecution;
            return @import("managed_relation.zig").bind(self, alloc, target, table, revision, action);
        }
        try table.requireRequestAccess(self.context.native_service, self.context.sql_relation_owner);
        const logical = try self.resourceForBinding(alloc, target, table.table_id);
        const definition = table.query_definition orelse return error.InvalidSqlBackendResponse;
        if (table.table_id == 0 or definition.table_id != table.table_id) return error.InvalidSqlBackendResponse;
        var binding = try self.server.sql_schema_cache.resolve(self.server.sqlPlanCacheIo(), alloc, definition.schema_json, table.table_id, table.name);
        if (self.server.tenantTraffic(self.identity.*)) {
            const classification = try self.server.tenantProfile().?.lookup(table.table_id);
            if (self.tenant_index_table) |id| if (table.table_id != id) return error.Forbidden;
            if (classification.audience_scoped != self.tenant_retrieval) return error.Forbidden;
            if (action != .read or self.copy_input or binding.is_partition_parent or binding.external_base_source != null or
                (classification.tenant_keys and binding.storage_mode != .document and !classification.native_sql_writes)) return error.Forbidden;
            try self.requireTenantBoundary(alloc, target.database, binding);
        }
        if (binding.is_partition_parent and (action == .admin or self.copy_input)) return error.SqlPartitionRoutingRequired;
        binding.schema_json = definition.schema_json;
        binding.logical_relation_id = table.logical_relation_id;
        binding.sql_persistence = definition.sql_persistence;
        if (binding.sql_persistence) |persistence| if (persistence.kind == .temporary) {
            // Binding inside an explicit transaction counts even for SQL
            // PREPARE/Describe. A plan cached before BEGIN does not count.
            const transaction_id = self.active_transaction orelse if (self.session_id) |encoded|
                try @import("../../distributed_txn.zig").parseTxnIdHex(encoded)
            else
                null;
            if (transaction_id) |id| {
                const guard = self.admitted_mutation orelse blk: {
                    // Describe can bind before execution admission. Authenticate
                    // the connection and preserve its existing tenure here too.
                    var admission = try self.server.txn_sessions.admitSql(self.server.alloc, id, http_server.transactionPrincipal(self.identity.*), self.server.localSessionNodeId(), self.connection_id, self.connection_mutation);
                    defer admission.state.deinit(self.server.alloc);
                    self.admitted_mutation = admission.guard;
                    break :blk admission.guard;
                };
                if (!std.mem.eql(u8, &guard.id, &id)) return error.SessionLeaseLost;
                try self.server.txn_sessions.markSqlTemporaryAccess(self.server.alloc, guard);
            }
        };
        binding.sql_access = table.sql_access;
        binding.trigger_functions_active = table.sql_trigger_functions_active;
        binding.publication_capture = table.sql_publication_capture;
        binding.incoming_foreign_keys = table.sql_incoming_foreign_keys;
        if (binding.incoming_foreign_keys) |proof| {
            if (!binding.trigger_functions_active) return error.InvalidSqlBackendResponse;
            try proof.validate();
            binding.has_incoming_foreign_keys = proof.stamp.active_count != 0;
        } else binding.has_incoming_foreign_keys = false;
        binding.sql_native_rights = @import("authorization_runtime.zig").admittedNativeRights(self.identity.*, logical);
        binding.sql_required_privileges = self.table_privileges;
        if (self.copy_input) binding.sql_required_privileges = @import("antfly_local_sources").system_catalog_privileges.Access.bit(.insert);
        binding.index_catalog_json = try self.bindIndexCatalog(alloc, table.table_id, definition.indexes_json);
        if (binding.external_base_source != null and action != .read and action != .admin) return error.ExternalLakeReadOnly;
        if (binding.external_base_source != null) binding.external_indexes = .{
            .catalog_json = definition.lake_index_catalog_json,
            .object_generation = definition.object_storage_generation,
            .indexes_json = definition.indexes_json,
            .schema_json = definition.schema_json,
            .desired = try @import("antfly_local_sources").metadata_lake_index_catalog.desiredFingerprint(alloc, .{
                .table_id = table.table_id,
                .name = table.name,
                .schema_json = definition.schema_json,
                .read_schema_json = definition.read_schema_json,
                .indexes_json = definition.indexes_json,
            }),
        };
        binding.scope = .{ .database = try alloc.dupe(u8, target.database), .namespace = try alloc.dupe(u8, target.namespace), .name = try alloc.dupe(u8, target.table), .revision = revision };
        if (binding.is_partition_parent) {
            const family = try self.capturePartitionFamily(alloc, target, revision, binding.id, binding.schema_json);
            try self.bindPartitionFamily(alloc, &binding, family, revision);
        }
        self.target = target;
        if (self.identity.*) |*identity| try http_server.projectCatalogIdentity(self.server.alloc, identity, logical, table.name);
        if (self.server.tenantTraffic(self.identity.*)) {
            const entry = try self.server.tenantProfile().?.lookup(binding.id);
            if (try @import("tenant_routing.zig").destination(self, alloc, binding, entry)) |dest| return dest;
        }
        if (capture_prepared) try self.recordPreparedBinding(alloc, binding);
        if (binding.partition_family == null and !self.copy_input and action != .admin) try @import("../catalog/maintenance.zig").prepareStatistics(self, binding);
        if (self.copy_input) {
            const proof = if (binding.sql_access != null) try self.normalizationProof(alloc, binding) else try self.server.rowPolicyMutationReadProof(alloc, if (self.identity.*) |*identity| identity else null, self.context, binding.id, binding.physical_name, target.database, binding.schema_version, .normalize);
            defer if (proof) |bytes| alloc.free(bytes);
            if (proof != null) return error.UnsupportedSqlShape;
        }
        return binding;
    }

    pub fn verify(self: *Adapter, alloc: std.mem.Allocator, table: catalog.Table) !void {
        try self.context.ensureActive();
        if (self.server.tenantTraffic(self.identity.*)) {
            if (table.partition_route != null or table.partition_family != null or table.materialized_view_id != null or
                table.graph != null or table.external_base_source != null or table.private_generation != null)
                return error.Forbidden;
            if (self.tenant_index_table) |id| if (table.id != id) return error.Forbidden;
            const entry = try self.server.tenantProfile().?.lookup(table.id);
            if (entry.audience_scoped != self.tenant_retrieval) return error.Forbidden;
            if (entry.partitioned or entry.partition != null) {
                try @import("tenant_routing.zig").verify(self, alloc, entry);
            }
            if (self.tenant_policies) |cuts| {
                if (!entry.shared_reference and !cuts.cuts.contains(table.id))
                    try self.requireTenantBoundary(alloc, (table.scope orelse return error.Forbidden).database, table);
            } else if (entry.follow_policy) return error.Forbidden;
        }
        if (table.private_generation != null) return @import("private_relation.zig").verifyRead(self, alloc, table);
        if (table.partition_route != null)
            return self.authorizePartitionRead(alloc, (table.partition_parent orelse return error.PartitionCatalogChanged).*);
        if (table.graph) |binding| {
            var scratch = std.heap.ArenaAllocator.init(alloc);
            defer scratch.deinit();
            const a = scratch.allocator();
            var checks: std.ArrayList(http_server.GraphPermissionCheck) = .empty;
            try checks.append(a, .{ .resource_type = .graph, .resource = binding.graph.name, .permission_type = .read });
            for (binding.dependencies) |dependency| try checks.append(a, .{ .resource_type = .table, .resource = dependency.physical_name, .permission_type = .read });
            if (!try http_server.resourcePermissionsCurrentlyAllowed(a, self.identity.*, checks.items)) return error.Forbidden;
            if (self.server.source.supports(.graph_authority_probe)) {
                const bytes = try self.server.source.systemCatalog(a, self.context, .{ .graph_authority = .{ .name = binding.graph.name, .graph_id = binding.graph.incarnation } });
                const reply = try record_reader.parseFromSliceLeaky(@import("../../../system_catalog/server_call.zig").GraphAuthorityResult, a, bytes, .{});
                if (!reply.present) return error.CatalogGenerationChanged;
            } else {
                const bytes = try self.server.source.systemCatalog(a, self.context, .{ .read = .{ .kind = .graph, .name = binding.graph.name } });
                const state = try record_reader.parseFromSliceLeaky(system_catalog.State, a, bytes, .{});
                const record = state.find(.graph, 0, binding.graph.name) orelse return error.CatalogGenerationChanged;
                if (record.id != binding.graph.incarnation) return error.CatalogGenerationChanged;
            }
            // One linearizable revision-fenced batch for every logical binding.
            // The revision fences schemas and policy publications as well as IDs.
            const targets = try a.alloc(system_catalog.Target, binding.dependencies.len);
            const revision = (table.scope orelse return error.InvalidSqlBackendResponse).revision;
            for (binding.dependencies, targets) |dependency, *target| {
                const scope = dependency.scope orelse return error.InvalidSqlBackendResponse;
                if (revision != scope.revision) return error.CatalogGenerationChanged;
                target.* = .{ .database = scope.database, .namespace = scope.namespace, .table = scope.name };
            }
            const bytes = try self.server.source.systemCatalog(a, self.context, .{ .resolve_many = .{ .targets = targets, .expected_revision = revision, .include_source_epoch = self.context.bound_catalog_incarnation != null } });
            const snapshot = try record_reader.parseFromSliceLeaky(system_catalog.ResolvedMany, a, bytes, .{});
            try self.context.checkCatalogIncarnation(snapshot.source_epoch);
            if (snapshot.revision != revision or snapshot.tables.len != binding.dependencies.len) return error.CatalogGenerationChanged;
            for (snapshot.tables, binding.dependencies) |maybe_current, dependency| {
                const current = maybe_current orelse return error.CatalogGenerationChanged;
                if (current.table_id != dependency.id or !std.mem.eql(u8, current.name, dependency.physical_name)) return error.CatalogGenerationChanged;
            }
            return;
        }
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const temporary = arena.allocator();
        // A renamed/reused logical name never silently retargets a prepared
        // statement. The coordinator still applies its own durable auth fence.
        const scope = table.scope orelse return error.InvalidSqlBackendResponse;
        const target: system_catalog.Target = .{ .database = scope.database, .namespace = scope.namespace, .table = scope.name };
        if (table.partition_family) |family| {
            const current = try self.capturePartitionFamily(temporary, target, scope.revision, table.id, table.schema_json);
            if (!std.mem.eql(u8, &try current.descriptor.digest(), &try family.descriptor.digest()) or
                !std.mem.eql(u8, &current.parent_guard.incarnation, &family.parent_guard.incarnation))
                return error.PartitionCatalogChanged;
            return self.authorizePartitionRead(temporary, table);
        }
        if (table.materialized_view_id) |view_id| {
            const bytes = try self.server.source.systemCatalog(temporary, self.context, .{ .resolve_many = .{ .sql_sources = &.{.{ .view_id = view_id }}, .expected_revision = scope.revision } });
            const snapshot = try record_reader.parseFromSliceLeaky(system_catalog.ResolvedMany, temporary, bytes, .{});
            if (snapshot.revision != scope.revision or snapshot.sql_sources.len != 1) return error.CatalogGenerationChanged;
            const found = snapshot.sql_sources[0] orelse return error.CatalogGenerationChanged;
            if (found.value != .view) return error.CatalogGenerationChanged;
            const record = try @import("../../../system_catalog/views.zig").Record.decode(temporary, found.value.view.source_json);
            const backing = record.value.materialization orelse return error.CatalogGenerationChanged;
            if (!backing.populated or backing.table_id != table.id or !std.mem.eql(u8, backing.storage_name, table.physical_name)) return error.CatalogGenerationChanged;
            return;
        }
        const observed_bytes = try self.server.source.systemCatalog(temporary, self.context, .{ .resolve_many = .{ .targets = &.{target}, .include_source_epoch = self.context.bound_catalog_incarnation != null, .expected_revision = scope.revision } });
        const snapshot = try record_reader.parseFromSliceLeaky(system_catalog.ResolvedMany, temporary, observed_bytes, .{});
        try self.context.checkCatalogIncarnation(snapshot.source_epoch);
        if (snapshot.revision != scope.revision or snapshot.tables.len != 1) return error.CatalogGenerationChanged;
        const current = snapshot.tables[0] orelse return error.CatalogGenerationChanged;
        if (current.table_id != table.id or !std.mem.eql(u8, current.name, table.physical_name)) return error.CatalogGenerationChanged;
        if (!std.meta.eql(current.sql_persistence, table.sql_persistence)) return error.CatalogGenerationChanged;
        if (current.effectiveLogicalRelationId() != table.effectiveLogicalRelationId()) return error.CatalogGenerationChanged;
        try current.requireRequestAccess(self.context.native_service, self.context.sql_relation_owner);
        try @import("authorization_runtime.zig").authorize(self, temporary, table);
    }

    /// Read-only serializable lake transactions serialize immediately before
    /// validation starts. Monotone WAL heads and exact metadata bytes prove
    /// every captured table was unchanged from its read through that point.
    /// Mixed native writes need a lake participant in distributed prepare;
    /// they cannot safely use this read-only validation protocol.
    pub fn validateAcceptedSerializable(self: *Adapter, a: std.mem.Allocator, id: db_types.TxnId) !void {
        var state = (try self.server.txn_sessions.readSqlStateControlled(a, id, null, self.context)) orelse return error.SqlTransactionNotActive;
        defer state.deinit(a);
        if (state.metadata.isolation != .serializable or !state.metadata.accepted_lake_reads) return;
        if (state.metadata.mode != .read_only) return error.UnsupportedSqlExecution;
        const entries = try self.server.txn_sessions.cloneLakeCuts(a, id);
        defer {
            for (entries) |*entry| entry.deinit(a);
            a.free(entries);
        }
        if (entries.len == 0) return;
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const scratch = arena.allocator();
        var store = try @import("../../lake_index_store.zig").Store.openNativeWithTransport(scratch, self.server.cfg.node_config, self.server.cfg.secret_store, false, self.server.cfg.deployment_mode, self.server.cfg.native_lake_artifact_base_dir, try self.server.lakeProviderTransport());
        defer store.deinit();
        var artifacts = store.artifactStore();
        const identity = try @import("../../native_retained_cut.zig").storeIdentity(scratch, store.locator);
        const normalized = try self.context.platformDeadline();
        const context: @import("antfly_local_sources").serverless_query_lake_read_context.Context = .{ .io = self.server.embedding_provider_runtime.io, .deadline_ns = normalized.deadline_ns, .cancellation = @import("antfly_local_sources").storage_object_storage.CancellationToken.fromCallback(normalized.cancellation.ptr, normalized.cancellation.is_cancelled_fn) };
        for (entries) |entry| {
            try self.context.ensureActive();
            const token = try std.json.parseFromSliceLeaky([]const u8, scratch, entry.document_json orelse return error.CatalogGenerationChanged, .{});
            const cut = try @import("../../lake_sql_retained_cut.zig").loadDescriptor(scratch, &artifacts, identity, token, entry.version, @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms, self.context.cancellation);
            const table = try resolve(self, scratch, cut.name orelse return error.CatalogGenerationChanged, .read);
            if (table.id != cut.table_id or table.schema_version != cut.schema_version or !std.mem.eql(u8, table.physical_name, entry.table_name) or (if (table.external_indexes) |indexes| indexes.object_generation else 0) != cut.object_generation) return error.SqlWriteConflict;
            const binding = (table.external_base_source orelse return error.SqlWriteConflict).binding;
            const options: @import("../../../serverless/configured_object_store_support.zig").BindingObjectStoreOpenOptions = .{ .io = (try self.server.lakeProviderTransport()).io, .requests = (try self.server.lakeProviderTransport()).requests, .node_config = self.server.cfg.node_config, .secret_store = self.server.cfg.secret_store, .native_owner_resolver = .{ .ptr = self.server, .resolve = @import("../../lake_source_owner.zig").resolve }, .catalog_table_id = table.id, .catalog_generation = cut.object_generation };
            var current = try @import("../../../serverless/configured_object_store_support.zig").executeLakeCatalogAlloc(scratch, binding, options, context, .load);
            defer current.deinit(scratch);
            if (!std.mem.eql(u8, current.table.metadata_location, cut.metadata_location) or !std.mem.eql(u8, current.table.metadata_json, cut.metadata_json) or try @import("../../../serverless/lake_ingestion.zig").watermark(scratch, binding, options, context) != cut.pending.lsn) return error.SqlWriteConflict;
        }
    }

    /// Select the paired graph/primary read only when SQL policy requires
    /// actual primary-row authorization. Unprotected graph-node identities
    /// retain the ordinary native graph contract.
    pub fn graphRequiresPrimaryAuthorization(self: *Adapter, alloc: std.mem.Allocator, table: catalog.Table) !bool {
        const proof = try self.rowPolicyProof(alloc, table);
        defer if (self.policy_proofs == null) if (proof) |token| alloc.free(token);
        return proof != null;
    }

    fn authorizePartitionRead(self: *Adapter, a: std.mem.Allocator, table: catalog.Table) !void {
        try self.context.ensureActive();
        if (table.read_authority != null) return @import("read_authority.zig").check(table);
        if (table.sql_access != null) return @import("authorization_runtime.zig").authorize(self, a, table);
        const scope = table.scope orelse return error.PartitionCatalogChanged;
        const name = try (system_catalog.Target{ .database = scope.database, .namespace = scope.namespace, .table = scope.name }).resourceNameAlloc(a);
        defer a.free(name);
        if (!try http_server.tablePermissionCurrentlyAllowed(self.identity.*, name, .read)) return error.Forbidden;
    }

    fn partitionReadProof(self: *Adapter, a: std.mem.Allocator, leaf: catalog.Table) ![]const u8 {
        const route = leaf.partition_route orelse return error.PartitionCatalogChanged;
        const parent = leaf.partition_parent orelse return error.PartitionCatalogChanged;
        const scope = parent.scope orelse return error.PartitionCatalogChanged;
        if (leaf.row_policy_purpose != .ordinary or route.parent_id != parent.id or route.child_id != leaf.id or route.child_schema_version != leaf.schema_version)
            return error.PartitionCatalogChanged;
        try self.authorizePartitionRead(a, parent.*);
        const key = try @import("../recovery/preparation_authority_keys.zig").configured(self.server.cfg);
        const now: i64 = @intCast(@divFloor(self.server.internalAuthRealtimeNs(), std.time.ns_per_s));
        const principal = if (self.identity.*) |identity| identity.username else if (!self.server.cfg.auth_enabled) "__sql_public__" else return error.Forbidden;
        const authority = @import("../../../usermgr/mod.zig").row_policy_authority;
        return authority.sign(a, key.secret, key.issuer, .{ .principal = principal, .roles = &.{}, .auth_revision = 1 }, .{
            .table_id = leaf.id,
            .table = leaf.physical_name,
            .database = scope.database,
            .policy_generation = route.membership_generation,
            .catalog_epoch = route.membership_generation,
            .partition = route,
        }, now);
    }

    pub fn rowPolicyProof(self: *Adapter, alloc: std.mem.Allocator, table: catalog.Table) !?[]const u8 {
        if (table.partition_route != null) return try self.partitionReadProof(alloc, table);
        const authority_api = @import("read_authority.zig");
        try authority_api.check(table);
        const key = try authority_api.ProofKey.from(table);
        var absence_key = key;
        if (key.purpose == .normalize) absence_key.purpose = .ordinary;
        if (self.policy_proofs) |*proofs| {
            if (proofs.get(key)) |cached| return cached;
            // Publication absence is shared by ordinary and normalization
            // reads. Signed tokens remain purpose-specific; native owners
            // still fence every read against their serving generation.
            if (key.purpose == .normalize) if (proofs.get(absence_key)) |cached| if (cached == null) return null;
        }
        const scope = table.scope orelse return error.InvalidSqlBackendResponse;
        const identity: ?*const http_server.AuthenticatedIdentity = if (self.identity.*) |*value| value else null;
        const proof_alloc = if (self.policy_proofs != null) self.server.alloc else alloc;
        const signed = if (table.sql_access != null and table.read_authority == null) try @import("authorization_runtime.zig").policyProof(self, proof_alloc, table) else if (table.row_policy_purpose != .ordinary) try self.server.rowPolicyMutationReadProof(proof_alloc, identity, self.context, table.id, table.physical_name, scope.database, table.schema_version, table.row_policy_purpose) else if (authority_api.context(table)) |authority| delegated: {
            const caller = identity orelse return error.Forbidden;
            if (authority.delegation) |grant| {
                if (!std.mem.eql(u8, authority.effective.username, grant.owner) or !std.mem.eql(u8, &authority.instance, &grant.owner_instance)) return error.Forbidden;
                const logical = try (system_catalog.Target{ .database = scope.database, .namespace = scope.namespace, .table = scope.name }).resourceNameAlloc(alloc);
                defer alloc.free(logical);
                break :delegated try self.server.rowPolicyViewReadProof(proof_alloc, caller, self.context, table.id, table.physical_name, scope.database, table.schema_version, .{ .grant = grant, .logical_source = logical });
            }
            if (!std.mem.eql(u8, caller.username, authority.effective.username)) return error.Forbidden;
            break :delegated try self.server.rowPolicyReadProof(proof_alloc, caller, self.context, table.id, table.physical_name, scope.database, table.schema_version);
        } else try self.server.rowPolicyReadProof(
            if (self.policy_proofs != null) self.server.alloc else alloc,
            identity,
            self.context,
            table.id,
            table.physical_name,
            scope.database,
            table.schema_version,
        );
        if (self.policy_proofs) |*proofs| {
            errdefer if (signed) |token| self.server.alloc.free(token);
            // A publication may disappear after another purpose was signed.
            // Keep that earlier token owned until statement teardown.
            const cache_key = if (signed == null and proofs.get(absence_key) == null) absence_key else key;
            try proofs.put(self.server.alloc, cache_key, signed);
            return signed;
        }
        return signed;
    }

    fn openSessionOverlay(self: *Adapter, alloc: std.mem.Allocator, native: catalog.Cursor, staged: *const @import("../../transactions.zig").OwnedTransactionCommitRequest, table: catalog.Table, request: catalog.Scan, row_filter: ?[]const u8) !catalog.Cursor {
        const overlay = @import("../session/session_overlay.zig");
        const proof = try self.rowPolicyProof(alloc, table);
        defer if (self.policy_proofs == null) if (proof) |token| alloc.free(token);
        const token = proof orelse return overlay.openAtVersion(alloc, native, staged, table, request, row_filter, null, self.active_write_version);
        // Policy/current_user identity is the username; durable sessions are
        // separately bound to their API-key credential principal.
        const caller = if (self.identity.*) |identity| identity.username else return error.RowPolicyAuthenticationRequired;
        const evaluation = try @import("policy_evaluation.zig").Evaluation.init(alloc, self.server, self.context, table, caller, token, self.setting_overlay);
        defer evaluation.deinit();
        return overlay.openAtVersion(alloc, native, staged, table, request, row_filter, evaluation.overlayPolicy(), self.active_write_version);
    }

    fn normalizationProof(self: *Adapter, alloc: std.mem.Allocator, table: catalog.Table) !?[]const u8 {
        var normalizing = table;
        normalizing.row_policy_purpose = .normalize;
        return self.rowPolicyProof(alloc, normalizing);
    }

    fn supportsPrivateMutation(statement: ast.Statement) bool {
        return switch (statement) {
            .insert => |insert| insert.conflict == null and insert.source == null,
            .update, .delete => true,
            else => false,
        };
    }

    fn requireUnprotectedMutation(self: *Adapter, alloc: std.mem.Allocator, table: catalog.Table) !void {
        // New SQL declarations have no published privacy policy.
        if (table.private_generation != null) return;
        const source = self.server.table_reads orelse return;
        if (source.vtable.privacy_policy_version == null) return;
        const request = self.context;
        try request.ensureActive();
        const version = try source.privacyPolicyVersionWithBudget(alloc, table.physical_name, .{ .deadline_ns = request.deadline_ns, .io = request.deadline_io });
        if (!std.mem.allEqual(u8, &version, 0)) return error.UnsupportedSqlExecution;
    }

    fn prepareScan(self: *Adapter, alloc: std.mem.Allocator, table: catalog.Table, request: catalog.Scan) !helpers.OwnedScanKeysRequest {
        try self.verify(alloc, table);
        if (request.text_predicate != null and (table.storage_mode != .document or table.external_base_source != null or self.dynamic_snapshot != null or self.range_reads != null or (self.staged != null and self.staged.?.tables.len != 0) or request.primary_order or request.index_equality != null or request.primary_key != null)) return error.UnsupportedSqlExecution;
        if (request.include_document or request.include_primary_digest) try self.requireUnprotectedMutation(alloc, table);
        if (request.index_equality) |probe| {
            if (self.range_reads == null or request.primary_key != null or request.after != null or request.primary_order or
                probe.name.len == 0 or probe.values.len == 0 or probe.values.len > 32) return error.UnsupportedSqlExecution;
        }
        if (table.partition_route == null) {
            if (table.read_authority != null) {
                try @import("read_authority.zig").check(table);
            } else if (table.sql_access != null) {
                try @import("authorization_runtime.zig").authorize(self, alloc, table);
            } else if (self.identity.*) |identity| {
                if (!scanPermissionsAllow(identity.permissions, table)) return error.Forbidden;
            }
        }
        const classification = if (self.server.tenantTraffic(self.identity.*)) try self.server.tenantProfile().?.lookup(table.id) else null;
        const partitioned = classification != null and (classification.?.tenant_keys or
            (classification.?.online_rekey and try @import("tenant_rekey.zig").ready(alloc, self, table)));
        const automatic = request.primary_key == null and request.index_equality == null and !request.primary_order;
        // The mandatory owner equality is also a useful leading index key.
        // Keep every user predicate (including contradictory equalities) and
        // leave the full 256-condition envelope available to existing queries.
        const scoped = classification != null and !classification.?.shared_reference and table.storage_mode == .relational and
            automatic and request.after == null and request.conditions.len < 256;
        const offset: usize = @intFromBool(scoped);
        const conditions = try alloc.alloc(db_types.RelationalRowQuery.Condition, request.conditions.len + offset);
        for (request.conditions, conditions[offset..]) |condition, *output| output.* = .{
            .column = condition.column,
            .op = switch (condition.op) {
                .neq => .ne,
                inline else => |tag| @field(@FieldType(db_types.RelationalRowQuery.Condition, "op"), @tagName(tag)),
            },
            .value = condition.value,
        };
        // Borrow the already validated typed plan through the native call.
        // Archive/network adapters alone encode it at their actual boundary.
        const fields = try request.physicalFields(alloc, table);
        var scan_request = helpers.OwnedScanKeysRequest{
            .from = if (request.primary_key == null) request.after orelse "" else "",
            .opts = .{
                .required_sql_indexes = table.required_indexes,
                .include_range_proofs = self.range_reads != null,
                .sql_document_preimage = request.needsDocument(table),
                .include_content_hashes = request.include_primary_digest,
                .exclusive_to = true,
                .include_documents = true,
                .include_all_fields = false,
                .fields = fields,
                .limit = request.limit,
                .relational_query = .{
                    .page_bytes = 256 * 1024,
                    .text_filter = if (request.text_predicate) |text| .{ .query = text.query orelse return error.InvalidSqlParameters } else null,
                    .fields = fields,
                    .conditions = conditions,
                    .expression_equalities = request.expression_equalities,
                    .index = if (request.index_equality) |probe| probe.name else null,
                    .lower = if (request.index_equality) |probe| .{ .values = probe.values } else null,
                    .upper = if (request.index_equality) |probe| .{ .values = probe.values } else null,
                    .auto_index = automatic,
                    .schema_version = table.schema_version,
                },
            },
        };
        scan_request.opts.relation_owner_minter = try @import("../catalog/relation_lifetimes.zig").ownerMinterForRelation(self.server, self.context, table.sql_persistence);
        scan_request.opts.execution_deadline_ns = (try self.context.platformDeadline()).deadline_ns;
        scan_request.opts.cancellation = self.context.cancellation;
        const scope = table.scope orelse return error.InvalidSqlBackendResponse;
        if (try self.rowPolicyProof(alloc, table)) |proof| {
            scan_request.opts.row_policy_principal_proof = proof;
            scan_request.opts.row_policy_database = scope.database;
        }
        if (request.primary_key != null) {
            scan_request.opts.inclusive_from = true;
            scan_request.opts.exclusive_to = true;
        }
        if (try @import("read_authority.zig").filter(alloc, table, self.identity.*)) |filter| {
            try http_server.injectRowFilterIntoScanRequest(alloc, &scan_request, filter);
        }
        // Routing spans are half-open. [key, key + NUL) includes exactly the
        // byte key even when a shard starts at key, without its descendants.
        if (request.primary_key) |key| {
            scan_request.from = key;
            scan_request.to = try pointUpperBound(alloc, key);
        }
        if (partitioned or scoped) {
            // A range only prunes work. The owner must still verify every
            // image against the original signed proof on every page.
            if (scan_request.opts.row_policy_principal_proof.len == 0)
                return error.Forbidden;
            const module = @import("../../../usermgr/mod.zig").row_policy_authority.tenant_scope;
            const tenant = try module.selected(alloc, (self.identity.* orelse return error.Forbidden).metadata_json) orelse return error.Forbidden;
            defer alloc.free(tenant);
            if (scoped) conditions[0] = .{
                .column = classification.?.tenant_column,
                .op = .eq,
                .value = .{ .string = try alloc.dupe(u8, tenant) },
                .collation = "binary",
            };
            if (!partitioned) return scan_request;
            const bounds = try module.Range.init(alloc, tenant, request.primary_key orelse request.after);
            if (request.primary_key == null) {
                scan_request.from = bounds.from;
                scan_request.opts.inclusive_from = bounds.inclusive;
                scan_request.to = bounds.to;
            } else alloc.free(bounds.to);
        }
        return scan_request;
    }

    pub const PageRequest = struct {
        active: ?*const operation.RequestContext = null,

        pub fn current(slot: ?*const PageRequest, base: operation.RequestContext) !operation.RequestContext {
            const owner = slot orelse return base;
            const active_pull = owner.active orelse return base;
            // Individual scans can have narrower policy or deadline than
            // the root adapter. Only borrow the normalized pull controls.
            std.debug.assert(active_pull.deadline_io == null);
            var page = base;
            page.cancellation = active_pull.cancellation;
            if (page.deadline_io != null) page = try page.platformDeadline();
            if (active_pull.deadline_ns) |cutoff| page.deadline_ns = @min(page.deadline_ns orelse cutoff, cutoff);
            return page;
        }
    };

    const ReadCursor = struct {
        alloc: std.mem.Allocator,
        adapter: *Adapter,
        schema_version: u32,
        origin_table_id: ?u64 = null,
        require_primary_digest: bool = false,
        allow_stale_frozen: bool = false,
        frozen_archive: bool = false,
        projection: @import("antfly_local_sources").sql_document_row.Projection,
        view: @import("antfly_local_sources").api_table_read_source.RelationalReadView,
        failed: bool = false,
        column_page: ?catalog.Page = null,
        statistics_arena: ?std.heap.ArenaAllocator = null,
        fn retireStatistics(self: *@This()) void {
            if (self.statistics_arena) |*arena| arena.deinit();
            self.statistics_arena = null;
        }
        fn retireColumns(self: *@This()) void {
            if (self.column_page) |*page| page.deinit();
            self.column_page = null;
        }
        fn countRows(ptr: *anyopaque) !?u64 {
            const self: *ReadCursor = @ptrCast(@alignCast(ptr));
            const request = try PageRequest.current(self.adapter.page_request, self.adapter.context);
            try request.ensureActive();
            if (self.failed) return error.InvalidSqlCursor;
            if (self.require_primary_digest or self.frozen_archive) return null;
            const count = try self.view.countRows();
            try request.ensureActive();
            return count;
        }
        fn nextColumns(ptr: *anyopaque, _: std.mem.Allocator, limit: u32) !catalog.ColumnPage {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            // Mutation reads need per-row version/digest metadata, which the
            // native column-page interface does not carry.
            if (self.require_primary_digest) return error.UnsupportedSqlExecution;
            self.column_page = try next(ptr, @import("antfly_local_sources").sql_memory_budget.reclaimingAllocator(self.alloc), limit);
            errdefer self.retireColumns();
            const a = self.column_page.?.storage_page.?.arena.allocator();
            const Reader = struct {
                rows: []const catalog.Row,
                columns: []const catalog.Column,
                document_envelope: bool,
                fn cell(raw: *anyopaque, _: std.mem.Allocator, row: usize, column: usize) !catalog.Row.Cell {
                    const view_: *@This() = @ptrCast(@alignCast(raw));
                    var item = view_.rows[row];
                    item.document_envelope = view_.document_envelope;
                    return item.cell(if (column == view_.columns.len) "_id" else view_.columns[column].name);
                }
                fn frozen(raw: *anyopaque, row: usize, column: usize) !?@import("antfly_local_sources").sql_execution_batch.FrozenJson {
                    const view_: *@This() = @ptrCast(@alignCast(raw));
                    if (column == view_.columns.len or view_.columns[column].type != .json) return null;
                    return view_.rows[row].frozenJson(view_.columns[column].name);
                }
                fn json(raw: *anyopaque, row: usize, column: usize) !?[]const u8 {
                    const view_: *@This() = @ptrCast(@alignCast(raw));
                    if (column == view_.columns.len or view_.columns[column].type != .json) return null;
                    return view_.rows[row].encodedJson(view_.columns[column].name);
                }
            };
            const reader = try a.create(Reader);
            reader.* = .{ .rows = self.column_page.?.rows, .columns = self.projection.columns, .document_envelope = self.projection.document_root };
            const values = try a.create(@import("antfly_local_sources").sql_execution_batch.Batch);
            values.* = .{ .reader = .{ .ptr = reader, .read = Reader.cell, .read_json = Reader.json, .read_frozen = Reader.frozen, .count = reader.rows.len, .width = reader.columns.len + 1 } };
            const names = try a.alloc([]const u8, values.width());
            for (self.projection.columns, names[0..self.projection.columns.len]) |column, *name| name.* = column.name;
            names[names.len - 1] = "_id";
            const selection = try a.alloc(usize, values.len());
            for (selection, 0..) |*position, i| position.* = i;
            return .{ .native = .{ .values = values, .names = names }, .selection = selection, .after = self.column_page.?.after };
        }

        fn next(ptr: *anyopaque, alloc: std.mem.Allocator, limit: u32) !catalog.Page {
            const self: *ReadCursor = @ptrCast(@alignCast(ptr));
            self.retireColumns();
            if (self.failed) return error.InvalidSqlCursor;
            const request = try PageRequest.current(self.adapter.page_request, self.adapter.context);
            // Foreign callbacks may have advanced even if a late completion
            // had to be discarded. Never retry a partially consumed cursor.
            errdefer self.failed = true;
            var page = try self.view.nextControlled(alloc, limit, &request);
            errdefer page.deinit();
            if (page.rows.len > limit) return error.InvalidSqlBackendResponse;
            const rows = try page.arena.allocator().alloc(catalog.Row, page.rows.len);
            const layout = try self.projection.pageLayout(page.arena.allocator());
            for (page.rows, rows) |row, *out| {
                if (row.schema_version != self.schema_version) return error.CatalogGenerationChanged;
                if (row.stale_frozen_birth and !self.allow_stale_frozen) return error.SqlSerializationFailure;
                if (self.require_primary_digest and row.expected_content_digest == null and !row.stale_frozen_birth) return error.InvalidSqlBackendResponse;
                out.* = try self.projection.adaptBorrowed(page.arena.allocator(), layout, row.sqlRow());
                out.origin_table_id = self.origin_table_id;
                if (self.frozen_archive) {
                    const keys = @import("antfly_local_sources").storage_db_relational_population_contract.frozen_key;
                    const birth = try keys.decode(row.id);
                    out.frozen_order_key = row.id;
                    out.superseded_frozen_birth = birth.lineage == .superseded;
                    out.id = try birth.logicalAlloc(page.arena.allocator());
                }
            }
            try request.ensureActive();
            return .{ .rows = rows, .after = page.after, .storage_page = page };
        }

        fn close(ptr: *anyopaque) void {
            const self: *ReadCursor = @ptrCast(@alignCast(ptr));
            self.retireColumns();
            self.view.deinit();
            self.retireStatistics();
            self.projection.deinit(self.alloc);
            self.alloc.destroy(self);
        }
    };

    fn openScan(ptr: *anyopaque, alloc: std.mem.Allocator, table: catalog.Table, request: catalog.Scan) !?catalog.Cursor {
        const self: *Adapter = @ptrCast(@alignCast(ptr));
        if (table.private_generation != null) return try @import("private_relation.zig").openRead(self, alloc, table, request);
        if (table.graph != null) {
            const statement = try self.openGraphStatement(alloc, &.{.{ .table = table, .request = request }});
            errdefer statement.close(statement.ptr);
            const wrapper = try alloc.create(SingleStatementCursor);
            wrapper.* = .{ .alloc = alloc, .statement = statement };
            return .{ .ptr = wrapper, .next = SingleStatementCursor.next, .close = SingleStatementCursor.close };
        }
        if (table.external_base_source != null) return try self.openLakeScan(alloc, table, request);
        if (table.managed_relational != null or table.partition_family != null or self.range_reads != null) {
            const statement = try openStatement(ptr, alloc, &.{.{ .table = table, .request = request }});
            errdefer statement.close(statement.ptr);
            const wrapper = try alloc.create(SingleStatementCursor);
            wrapper.* = .{ .alloc = alloc, .statement = statement };
            return wrapper.asCursor();
        }
        // Predicate-only entries and writes to unrelated physical tables do
        // not require merging this scan. Preserve native index selection
        // while fencing matching schema epochs even on read-only entries.
        // Guarded isolation above still owns its separate proof admission.
        if (self.staged != null and try @import("../session/session_overlay.zig").needsMerge(self.staged.?, table)) {
            const staged = self.staged.?;
            // A session SELECT needs one native statement snapshot. Multi-owner
            // sources without that guarantee remain explicitly unsupported.
            const row_filter = try @import("read_authority.zig").filter(alloc, table, self.identity.*);
            defer if (row_filter) |filter| alloc.free(filter);
            var ordered = request;
            ordered.primary_order = true;
            const native_cursor = (try openNativeScan(ptr, alloc, table, ordered)) orelse return error.UnsupportedSqlExecution;
            errdefer native_cursor.close(native_cursor.ptr);
            return try self.openSessionOverlay(alloc, native_cursor, staged, table, ordered, row_filter);
        }
        const native_cursor = try openNativeScan(ptr, alloc, table, request);
        // Empty overlays still need one retained statement view. A session
        // must never fall back to stateless pages from multiple visibility
        // cuts merely because it has not staged its first write yet.
        if (self.staged != null and native_cursor == null) return error.UnsupportedSqlExecution;
        return native_cursor;
    }

    const AggregateArtifactCursor = struct {
        a: std.mem.Allocator,
        adapter: *Adapter,
        table: catalog.Table,
        store: @import("../../lake_index_store.zig").Store,
        reader_lease: ?*@import("../../lake_index_reader_lease.zig").Handle = null,
        arena: std.heap.ArenaAllocator,
        artifacts: []const @import("antfly_local_sources").serverless_manifest_artifact_ref.ArtifactRef,
        recipe: @import("antfly_local_sources").sql_aggregate_materialization.Recipe,
        read_context: @import("antfly_local_sources").serverless_query_lake_read_context.Context,
        child: catalog.AggregatePartialCursor,
        fused: [256]bool = @splat(false),
        composition: ?*@import("../../lake_index_aggregate_composition.zig").Composition = null,
        transferred: bool = false,
        started: bool = false,
        final_request: ?catalog.FinalGroupRequest = null,
        final_page: std.heap.ArenaAllocator,
        final_rows: []const @import("antfly_local_sources").sql_operators.GroupResult = &.{},
        final_positions: []const usize = &.{},
        final_position: usize = 0,
        scan_quota: catalog.ScanQuota = .{ .capacity = 4096, .row_limit = std.math.maxInt(usize), .page_limit = std.math.maxInt(usize) },
        final_ordered: bool = false,
        fn canceled(raw: *const anyopaque) bool {
            const self: *const @This() = @ptrCast(@alignCast(raw));
            return self.adapter.context.isCancellationRequested();
        }
        fn next(raw: *anyopaque, a: std.mem.Allocator, maximum: u32) !?[]const @import("antfly_local_sources").sql_operators.GroupResult {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.started = true;
            try self.adapter.verify(a, self.table);
            const cursor = self.child;
            const result = cursor.next(cursor.ptr, a, maximum) catch |err| {
                try self.adapter.context.ensureActive();
                return err;
            };
            try self.adapter.context.ensureActive();
            return result;
        }
        fn closeCursor(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (!self.transferred) close(raw);
        }
        fn adoptFinal(raw: *anyopaque, grouped: *@import("antfly_local_sources").sql_operators.Grouped, request: catalog.FinalGroupRequest) anyerror!bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.started or self.transferred) return error.InvalidSqlBackendResponse;
            const first = if (self.composition) |composition| try composition.prime() else self.child;
            const proof = first.final_group_proof orelse return false;
            if (proof.slots.len != self.recipe.inputs.len or grouped.specs.len != self.recipe.inputs.len) return false;
            var covered: [256]bool = @splat(false);
            for (proof.slots) |slot| {
                if (slot >= self.recipe.inputs.len or covered[slot]) return error.InvalidSqlBackendResponse;
                covered[slot] = true;
            }
            for (grouped.specs, self.recipe.inputs) |spec, input| if (!std.meta.eql(spec, input.spec)) return error.InvalidSqlBackendResponse;
            try self.adapter.verify(self.a, self.table);
            if (request.point) |point| if (first.select_point) |select| try select(first.ptr, point);
            var selection = request.selection;
            selection.row_limit = request.row_limit;
            selection.page_limit = request.page_limit;
            selection.batch_rows = request.batch_rows;
            const ordered = if (first.select_keys) |select| try select(first.ptr, selection) else false;
            self.final_ordered = ordered;
            self.final_request = request;
            self.scan_quota = .{ .capacity = request.batch_rows, .row_limit = request.row_limit, .page_limit = request.page_limit };
            try grouped.adoptFinalized(.{ .ptr = self, .count = std.math.cast(usize, proof.count) orelse return error.SqlProgramLimitExceeded, .exact_count = request.predicate == null and request.point == null and !ordered, .ordered = ordered, .batch_rows = request.batch_rows, .next = nextFinal, .close = close }, request.page_limit);
            self.transferred = true;
            return true;
        }
        fn nextFinal(raw: *anyopaque, a: std.mem.Allocator, maximum: usize, exact: bool) anyerror!?@import("antfly_local_sources").sql_operators.GroupBatch {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const local = @import("antfly_local_sources");
            const request = self.final_request.?;
            // Retain one bounded provider page while small result pulls consume it.
            // Scan credit counts logical batches, independent of result framing.
            var scratch = std.heap.ArenaAllocator.init(self.a);
            defer scratch.deinit();
            while (self.final_position == self.final_positions.len) {
                _ = self.final_page.reset(.free_all);
                const pa = self.final_page.allocator();
                const rows = (try next(raw, pa, if ((self.final_ordered and request.selection.maximum_groups == null) or (request.selection.unordered_prefix and request.predicate == null and request.selection.maximum_groups != null)) @intCast(@min(maximum, request.batch_rows)) else request.batch_rows)) orelse return null;
                try self.scan_quota.admit(rows.len, false);
                const positions = try pa.alloc(usize, rows.len);
                var accepted: usize = 0;
                for (rows, 0..) |row, index| {
                    if (row.keys.len != self.recipe.keys.len or try local.sql_aggregate_partial.partialCount(row) != self.recipe.inputs.len) return error.InvalidSqlBackendResponse;
                    _ = scratch.reset(.free_all);
                    if (request.predicate) |predicate| if (!try predicate.matches(predicate.ptr, scratch.allocator(), row.keys)) continue;
                    positions[accepted] = index;
                    accepted += 1;
                }
                self.final_rows = rows;
                self.final_positions = positions[0..accepted];
                self.final_position = 0;
            }
            const count = @min(maximum, self.final_positions.len - self.final_position);
            const keys = try a.alloc([]const local.sql_scalar.Datum, count);
            const values = try a.alloc([]const local.sql_scalar.Datum, self.recipe.inputs.len);
            for (values) |*column| column.* = try a.alloc(local.sql_scalar.Datum, count);
            const ordinals = try a.alloc(u64, count);
            for (self.final_positions[self.final_position..][0..count], 0..) |index, output| {
                const row = self.final_rows[index];
                var populated: [256]bool = @splat(false);
                _ = scratch.reset(.free_all);
                for (0..values.len) |logical| {
                    const slot = if (row.aggregate_slots) |map| map[logical] else logical;
                    if (slot >= values.len or populated[slot]) return error.InvalidSqlBackendResponse;
                    populated[slot] = true;
                    @constCast(values[slot])[output] = if (exact) try local.sql_aggregate_partial.cell(a, try local.sql_aggregate_partial.read(scratch.allocator(), row, logical, self.recipe.inputs[slot].spec)) else try local.sql_aggregate_partial.finish(a, scratch.allocator(), row, logical, self.recipe.inputs[slot].spec);
                }
                const key_cells = try a.alloc(local.sql_scalar.Datum, row.keys.len);
                for (key_cells, row.keys) |*cell, input| cell.* = try local.sql_operators.cloneDatum(a, input);
                keys[output] = key_cells;
                ordinals[output] = row.ordinal;
            }
            self.final_position += count;
            return .{ .keys = .{ .rows = keys }, .aggregates = .{ .vectors = .{ .values = values, .count = count } }, .ordinals = ordinals };
        }

        fn close(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const cursor = self.child;
            cursor.close(cursor.ptr);
            self.store.deinit();
            self.destroyControl();
        }
        /// Both failed opens and completed cursors release dependent owners
        /// before freeing the descriptor that holds those owners.
        fn destroyControl(self: *@This()) void {
            const a = self.a;
            if (self.reader_lease) |lease| lease.deinit();
            self.final_page.deinit();
            self.arena.deinit();
            a.destroy(self);
        }
        fn openMember(raw: *anyopaque, slot: usize) !catalog.AggregatePartialCursor {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try self.adapter.verify(self.a, self.table);
            const recipe: @import("antfly_local_sources").sql_aggregate_materialization.Recipe = .{ .keys = self.recipe.keys, .inputs = self.recipe.inputs[slot .. slot + 1] };
            const reader = try @import("../../lake_index_aggregate_artifact.zig").Reader.openWithCache(self.a, self.store.artifactStore(), self.artifacts[slot], recipe, .{ .ptr = self, .is_cancelled_fn = canceled }, .{ .cache = &self.adapter.server.lake_read_cache, .scope = self.store.cache_identity, .context = self.read_context });
            errdefer reader.cursor().close(reader);
            if (self.recipe.inputs.len > 1) {
                try reader.setOutputSlot(@intCast(slot));
                self.fused[slot] = true;
                for (self.artifacts[slot + 1 ..], slot + 1..) |artifact, index| {
                    if (self.fused[index]) continue;
                    const input_recipe: @import("antfly_local_sources").sql_aggregate_materialization.Recipe = .{ .keys = self.recipe.keys, .inputs = self.recipe.inputs[index .. index + 1] };
                    const candidate = try @import("../../lake_index_aggregate_artifact.zig").Reader.openWithCache(self.a, self.store.artifactStore(), artifact, input_recipe, .{ .ptr = self, .is_cancelled_fn = canceled }, .{ .cache = &self.adapter.server.lake_read_cache, .scope = self.store.cache_identity, .context = self.read_context });
                    defer candidate.cursor().close(candidate);
                    if (try reader.fuse(candidate, @intCast(index))) self.fused[index] = true;
                }
            }
            return reader.cursor();
        }
    };
    fn openAggregatePartials(raw: *anyopaque, a: std.mem.Allocator, table: catalog.Table, recipe: @import("antfly_local_sources").sql_aggregate_materialization.Recipe) !?catalog.AggregatePartialCursor {
        const self: *Adapter = @ptrCast(@alignCast(raw));
        if (self.read_requirements.after_write != null or self.lake_visibility == .accepted or table.external_base_source == null or table.external_indexes == null) return null;
        const local = @import("antfly_local_sources");
        const artifact_api = @import("../../lake_index_aggregate_artifact.zig");
        var scratch = std.heap.ArenaAllocator.init(a);
        defer scratch.deinit();
        const sa = scratch.allocator();
        var state = try local.metadata_lake_index_catalog.parse(sa, table.external_indexes.?.catalog_json);
        defer state.deinit();
        const publication = state.value.published orelse return null;
        if (recipe.inputs.len == 0 or recipe.inputs.len > 256) return null;
        const identities = try sa.alloc([]const u8, recipe.inputs.len);
        for (identities, 0..) |*identity, slot| identity.* = try @import("../../lake_index_native_aggregates.zig").recipeIdentity(sa, .{ .keys = recipe.keys, .inputs = recipe.inputs[slot .. slot + 1] });
        const eligible = for (identities) |identity| {
            const present = for (publication.declarations) |decl| {
                if (decl.artifact.kind == .algebraic_segment and artifact_api.supportsMetadataVersion(decl.artifact.metadata_version) and std.mem.eql(u8, decl.binding.index_config_hash, identity)) break true;
            } else false;
            if (!present) break false;
        } else true;
        if (!eligible and publication.directory == null) return null;
        try self.verify(sa, table);
        try self.checkLakeRead(sa, table);
        try self.server.prepareLakeCache();
        const normalized = try self.context.platformDeadline();
        var context: local.serverless_query_lake_read_context.Context = .{ .io = self.server.embedding_provider_runtime.io, .deadline_ns = normalized.deadline_ns, .cancellation = local.storage_object_storage.CancellationToken.fromCallback(normalized.cancellation.ptr, normalized.cancellation.is_cancelled_fn) };
        const options: @import("../../../serverless/configured_object_store_support.zig").BindingObjectStoreOpenOptions = .{ .io = (try self.server.lakeProviderTransport()).io, .requests = (try self.server.lakeProviderTransport()).requests, .node_config = self.server.cfg.node_config, .secret_store = self.server.cfg.secret_store, .native_owner_resolver = .{ .ptr = self.server, .resolve = @import("../../lake_source_owner.zig").resolve } };
        var source = try @import("../../lake_published_navigation.zig").open(a, self.server, table.id, if (table.external_indexes) |indexes| indexes.catalog_json else "", .{ .storage_mode = .relational, .external_base_source = table.external_base_source }, options.lakeOptions(), context, self.context, null);
        defer source.deinit();
        const owner = try a.create(AggregateArtifactCursor);
        owner.a = a;
        owner.reader_lease = null;
        owner.arena = .init(a);
        owner.final_page = .init(a);
        var keep_owner = false;
        defer if (!keep_owner) owner.destroyControl();
        owner.store = @import("../../lake_index_store.zig").Store.openNativeWithTransport(a, self.server.cfg.node_config, self.server.cfg.secret_store, true, self.server.cfg.deployment_mode, self.server.cfg.native_lake_artifact_base_dir, try self.server.lakeProviderTransport()) catch |err| {
            try context.ensureActive();
            if (err == error.OutOfMemory) return err;
            return null;
        };
        var keep_store = false;
        defer if (!keep_store) owner.store.deinit();
        if (self.server.source.lakeIndexLifecycleAuthority(self.context)) |authority| {
            owner.reader_lease = self.server.lake_reader_leases.acquire(self.server.embedding_provider_runtime.io, authority, table.id, publication.generation, context) catch |err| {
                try context.ensureActive();
                if (err == error.OutOfMemory or err == error.MetadataMutationOutcomeUnknown) return err;
                return null;
            };
            context = owner.reader_lease.?.readContext();
        }
        var selected = (try @import("../../lake_index_selection.zig").selectCachedWithLease(sa, table, &source, &owner.store, context, .automatic, &self.server.lake_read_cache, owner.reader_lease)) orelse return null;
        defer selected.deinit();
        const owned = owner.arena.allocator();
        const references = try owned.alloc(local.serverless_manifest_artifact_ref.ArtifactRef, identities.len);
        for (references, identities) |*reference, identity| {
            const declaration = for (selected.publication().declarations) |decl| {
                if (decl.artifact.kind == .algebraic_segment and artifact_api.supportsMetadataVersion(decl.artifact.metadata_version) and std.mem.eql(u8, decl.binding.index_config_hash, identity)) break decl;
            } else return null;
            reference.* = declaration.artifact;
            reference.name = try owned.dupe(u8, reference.name);
            reference.artifact_id = try owned.dupe(u8, reference.artifact_id);
            reference.checksum = try owned.dupe(u8, reference.checksum);
        }
        try self.verify(sa, table);
        // From this point errors propagate: selected immutable state cannot be
        // replaced with a fresh scan halfway through consumption.
        owner.fused = @splat(false);
        owner.composition = null;
        owner.transferred = false;
        owner.started = false;
        owner.final_request = null;
        owner.final_rows = &.{};
        owner.final_positions = &.{};
        owner.final_position = 0;
        owner.scan_quota = .{ .capacity = 4096, .row_limit = std.math.maxInt(usize), .page_limit = std.math.maxInt(usize) };
        owner.final_ordered = false;
        owner.a = a;
        owner.adapter = self;
        owner.table = table;
        owner.artifacts = references;
        owner.recipe = recipe;
        owner.read_context = context;
        owner.child = (if (recipe.inputs.len == 1) AggregateArtifactCursor.openMember(owner, 0) else composed: {
            const composition = try @import("../../lake_index_aggregate_composition.zig").Composition.create(a, recipe, .{ .ptr = owner, .open = AggregateArtifactCursor.openMember });
            owner.composition = composition;
            break :composed composition.cursor();
        }) catch |err| {
            try self.context.ensureActive();
            return err;
        };
        keep_store = true;
        keep_owner = true;
        return .{ .ptr = owner, .next = AggregateArtifactCursor.next, .close = AggregateArtifactCursor.closeCursor, .adopt_final_groups = AggregateArtifactCursor.adoptFinal };
    }

    pub fn openLakeScan(self: *Adapter, alloc: std.mem.Allocator, table: catalog.Table, request: catalog.Scan) !catalog.Cursor {
        if (table.required_indexes.len != 0) return error.UnsupportedSqlExecution;
        const statement = try self.openLakeStatement(alloc, &.{.{ .table = table, .request = request }});
        errdefer statement.close(statement.ptr);
        const owner = try alloc.create(SingleStatementCursor);
        owner.* = .{ .alloc = alloc, .statement = statement };
        return owner.asCursor();
    }

    fn checkLakeRead(self: *Adapter, alloc: std.mem.Allocator, table: catalog.Table) !void {
        // External snapshots cannot provide native serializable range proofs
        // or join a pinned native cut. Repeatable accepted reads are the
        // exception: the transaction retains each lake cut and validates it
        // against the WAL head at commit, independent of the native cut.
        if (!self.accepted_lake_repeatable and (self.range_reads != null or self.dynamic_snapshot != null)) return error.UnsupportedSqlExecution;
        if (try self.rowPolicyProof(alloc, table)) |proof| {
            if (self.policy_proofs == null) alloc.free(proof);
            return error.RowPolicyUnsupported;
        }
        if (try @import("read_authority.zig").filter(alloc, table, self.identity.*)) |filter| {
            alloc.free(filter);
            return error.RowPolicyUnsupported;
        }
    }

    const DistributedCut = struct {
        adapter: *Adapter,
        table: catalog.Table,
        source: *@import("antfly_local_sources").serverless_query_lake_serving.ServingSource,
        pending: ?@import("../../../serverless/lake_ingestion.zig").Pending,
        fn capture(raw: *anyopaque, a: std.mem.Allocator) !?catalog.ReadCapability {
            const self: *DistributedCut = @ptrCast(@alignCast(raw));
            const adapter = self.adapter;
            try adapter.context.ensureActive();
            const binding = self.table.external_base_source.?.binding;
            if (binding.catalog == null or binding.catalog.?.type != .managed or binding.write_policy != .iceberg_writer) return null;
            const estimates = self.source.estimates() orelse return null;
            const metadata = self.source.catalog_metadata orelse return null;
            const lake = @import("antfly_local_sources").serverless_external_source_mod.lake_catalog;
            const root = try lake.metadata.parse(a, metadata.metadata_json);
            const base = try @import("../../lake_search_overlay.zig").snapshotCoverage(root, self.source.inventory.snapshot_id);
            const pending = self.pending orelse @import("../../../serverless/lake_ingestion.zig").Pending{ .lsn = base, .base_lsn = base, .key_fields = &.{} };
            const now: u64 = @intCast(@import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms);
            const expires = now + 60 * 60 * 1000;
            const options: @import("../../../serverless/configured_object_store_support.zig").BindingObjectStoreOpenOptions = .{ .io = (try adapter.server.lakeProviderTransport()).io, .requests = (try adapter.server.lakeProviderTransport()).requests, .node_config = adapter.server.cfg.node_config, .secret_store = adapter.server.cfg.secret_store, .native_owner_resolver = .{ .ptr = adapter.server, .resolve = @import("../../lake_source_owner.zig").resolve }, .catalog_table_id = self.table.id, .catalog_generation = if (self.table.external_indexes) |indexes| indexes.object_generation else 0 };
            var opened = try @import("../../../serverless/lake_ingestion.zig").openQueue(a, binding, options);
            defer opened.deinit();
            const pins = @import("../../../serverless/lake_snapshot_pins.zig");
            const normalized = try adapter.context.platformDeadline();
            const pin: pins.Store = .{ .client = opened.client, .bucket = opened.bucket, .prefix = try pins.namespace(a, opened.prefix, binding, try lake.metadata.str(try lake.metadata.get(root, "table-uuid"))), .context = .{ .io = adapter.server.embedding_provider_runtime.io, .deadline_ns = normalized.deadline_ns, .cancellation = @import("antfly_local_sources").storage_object_storage.CancellationToken.fromCallback(normalized.cancellation.ptr, normalized.cancellation.is_cancelled_fn) } };
            _ = try pin.acquireFor(a, self.source.inventory.snapshot_id, now * std.time.ns_per_ms, (expires - now) * std.time.ns_per_ms);
            var store = try @import("../../lake_index_store.zig").Store.openNative(a, adapter.server.cfg.node_config, adapter.server.cfg.secret_store, false, adapter.server.cfg.deployment_mode, adapter.server.cfg.native_lake_artifact_base_dir);
            defer store.deinit();
            try adapter.server.retainLakeQueryStore(a, &store, self.table.id, adapter.context);
            var artifacts = store.artifactStore();
            const token = try @import("../../lake_sql_retained_cut.zig").saveDistributed(a, &artifacts, try @import("../../native_retained_cut.zig").storeIdentity(a, store.locator), adapter.server.embedding_provider_runtime.io, .{ .table_id = self.table.id, .schema_version = self.table.schema_version, .object_generation = options.catalog_generation, .expires_ms = expires, .metadata_location = metadata.metadata_location, .metadata_json = metadata.metadata_json, .table_uuid = try lake.metadata.str(try lake.metadata.get(root, "table-uuid")), .snapshot_id = self.source.inventory.snapshot_id, .pending = pending, .authorization = if (adapter.server.cfg.distributed_sql_scope_seed) |seed| .{ .scope = @import("../../../serverless/sql/bridge.zig").principalScope(seed, adapter.context), .table = @import("../../lake_sql_retained_cut.zig").ReadTable.from(self.table) } else null }, adapter.context.cancellation);
            return .{ .token = token.token, .min_splits = token.minimumSplits(), .schema = try @import("../../../serverless/sql/lake_source.zig").Host.fingerprint(a, self.table), .snapshot = try a.dupe(u8, self.source.inventory.snapshot_id), .wal_cut = pending.lsn, .expires_ms = expires, .estimated_bytes = estimates.bytes +| token.bytes, .estimated_rows = estimates.rows +| token.rows, .bucket = if (token.paged) null else try @import("../../../serverless/sql/lake_source.zig").Host.bucketLayout(a, self.source, pin.context) };
        }
    };

    const LakeStatement = struct {
        alloc: std.mem.Allocator,
        cursors: []catalog.Cursor,
        sources: std.AutoHashMapUnmanaged(u64, *@import("antfly_local_sources").serverless_query_lake_serving.ServingSource) = .empty,
        raw_pending: std.AutoHashMapUnmanaged(u64, @import("../../../serverless/lake_ingestion.zig").Pending) = .empty,
        opened: usize = 0,
        overlays: std.AutoHashMapUnmanaged(u64, *const @import("../../lake_sql_overlay.zig").Cut) = .empty,
        overlay_arena: ?std.heap.ArenaAllocator = null,
        native: ?catalog.StatementRead = null,
        fn close(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            for (self.cursors[0..self.opened]) |cursor| cursor.close(cursor.ptr);
            if (self.native) |value| value.close(value.ptr);
            var values = self.sources.valueIterator();
            while (values.next()) |source| {
                source.*.deinit();
                self.alloc.destroy(source.*);
            }
            self.sources.deinit(self.alloc);
            self.raw_pending.deinit(self.alloc);
            self.overlays.deinit(self.alloc);
            if (self.overlay_arena) |*arena| arena.deinit();
            self.alloc.free(self.cursors);
            self.alloc.destroy(self);
        }
    };

    fn openLakeStatement(self: *Adapter, alloc: std.mem.Allocator, requests: []const catalog.StatementScan) !catalog.StatementRead {
        if (requests.len == 0 or requests.len > 64) return error.SqlProgramLimitExceeded;
        for (requests) |request| if (request.table.managed_relational != null)
            return error.SqlStatementSnapshotRequired;
        const owner = try alloc.create(LakeStatement);
        const cursors = alloc.alloc(catalog.Cursor, requests.len) catch |err| {
            alloc.destroy(owner);
            return err;
        };
        owner.* = .{ .alloc = alloc, .cursors = cursors };
        // owner owns cursors after allocation; avoid double free on failure.
        return self.fillLakeStatement(alloc, owner, requests) catch |err| {
            LakeStatement.close(owner);
            return err;
        };
    }

    fn loadSqlLakeCut(self: *Adapter, a: std.mem.Allocator, table: catalog.Table) !?@import("../../lake_sql_retained_cut.zig").Descriptor {
        const id = self.active_transaction orelse return null;
        var held = (try self.server.txn_sessions.getLakeCut(self.server.alloc, id, table.physical_name)) orelse return null;
        defer held.deinit(self.server.alloc);
        if (held.version != table.id or held.document_json == null) return error.CatalogGenerationChanged;
        const token = try std.json.parseFromSliceLeaky([]const u8, a, held.document_json.?, .{ .allocate = .alloc_always });
        var store = try @import("../../lake_index_store.zig").Store.openNativeWithTransport(a, self.server.cfg.node_config, self.server.cfg.secret_store, false, self.server.cfg.deployment_mode, self.server.cfg.native_lake_artifact_base_dir, try self.server.lakeProviderTransport());
        defer store.deinit();
        var artifacts = store.artifactStore();
        const cut = try @import("../../lake_sql_retained_cut.zig").load(a, &artifacts, try @import("../../native_retained_cut.zig").storeIdentity(a, store.locator), token, table, @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms, self.context.cancellation);
        var normalized = try self.context.platformDeadline();
        const time = @import("antfly_platform").time;
        const wall_now = time.realtimeNs() / std.time.ns_per_ms;
        if (wall_now >= cut.expires_ms) return error.CatalogGenerationChanged;
        const expiry_deadline = time.monotonicNs() +| (cut.expires_ms - wall_now) * std.time.ns_per_ms;
        normalized.deadline_ns = @min(normalized.deadline_ns orelse expiry_deadline, expiry_deadline);
        self.context = normalized;
        const options: @import("../../../serverless/configured_object_store_support.zig").BindingObjectStoreOpenOptions = .{ .io = (try self.server.lakeProviderTransport()).io, .requests = (try self.server.lakeProviderTransport()).requests, .node_config = self.server.cfg.node_config, .secret_store = self.server.cfg.secret_store, .native_owner_resolver = .{ .ptr = self.server, .resolve = @import("../../lake_source_owner.zig").resolve }, .catalog_table_id = table.id, .catalog_generation = cut.object_generation };
        var current = try @import("../../../serverless/configured_object_store_support.zig").executeLakeCatalogAlloc(a, table.external_base_source.?.binding, options, .{ .io = self.server.embedding_provider_runtime.io, .deadline_ns = normalized.deadline_ns, .cancellation = @import("antfly_local_sources").storage_object_storage.CancellationToken.fromCallback(normalized.cancellation.ptr, normalized.cancellation.is_cancelled_fn) }, .load);
        defer current.deinit(a);
        const root = try @import("antfly_local_sources").serverless_external_source_mod.lake_catalog.metadata.parse(a, current.table.metadata_json);
        const metadata = @import("antfly_local_sources").serverless_external_source_mod.lake_catalog.metadata;
        if (!std.mem.eql(u8, try metadata.str(try metadata.get(root, "table-uuid")), cut.table_uuid)) return error.CatalogGenerationChanged;
        return cut;
    }
    fn saveSqlLakeCut(self: *Adapter, a: std.mem.Allocator, table: catalog.Table, cut: @import("../../lake_sql_retained_cut.zig").Descriptor, options: @import("../../../serverless/configured_object_store_support.zig").BindingObjectStoreOpenOptions, context: @import("antfly_local_sources").serverless_query_lake_read_context.Context) !void {
        const guard = self.admitted_mutation orelse return error.SqlTransactionNotActive;
        var opened = try @import("../../../serverless/lake_ingestion.zig").openQueue(a, table.external_base_source.?.binding, options);
        defer opened.deinit();
        const pins = @import("../../../serverless/lake_snapshot_pins.zig");
        const pin: pins.Store = .{ .client = opened.client, .bucket = opened.bucket, .prefix = try pins.namespace(a, opened.prefix, table.external_base_source.?.binding, cut.table_uuid), .context = context };
        const now = @import("antfly_platform").time.realtimeNs();
        if (cut.expires_ms <= now / std.time.ns_per_ms) return error.CatalogGenerationChanged;
        _ = try pin.acquireFor(a, cut.snapshot_id, now, (cut.expires_ms - now / std.time.ns_per_ms) * std.time.ns_per_ms);
        var store = try @import("../../lake_index_store.zig").Store.openNativeWithTransport(a, self.server.cfg.node_config, self.server.cfg.secret_store, false, self.server.cfg.deployment_mode, self.server.cfg.native_lake_artifact_base_dir, try self.server.lakeProviderTransport());
        defer store.deinit();
        try self.server.retainLakeQueryStore(a, &store, table.id, self.context);
        var artifacts = store.artifactStore();
        const token = try @import("../../lake_sql_retained_cut.zig").save(a, &artifacts, try @import("../../native_retained_cut.zig").storeIdentity(a, store.locator), self.server.embedding_provider_runtime.io, cut, self.context.cancellation);
        try self.server.txn_sessions.bindLakeCut(self.server.alloc, guard, table.physical_name, table.id, try std.json.Stringify.valueAlloc(a, token, .{}));
    }

    /// Wait before opening or persisting a new snapshot. A retained transaction
    /// cut is immutable and is checked separately without retrying execution.
    fn awaitSqlReceipt(self: *Adapter, a: std.mem.Allocator, polling_alloc: std.mem.Allocator, table: catalog.Table) !?@import("antfly_local_sources").serverless_external_source_mod.lake_catalog.types.Table {
        const receipt = self.read_requirements.after_write orelse return null;
        const generation = if (table.external_indexes) |indexes| indexes.object_generation else 0;
        if (receipt.table_id != table.id) return null;
        if (receipt.object_generation != generation) return error.ReadReceiptGenerationMismatch;
        const binding = table.external_base_source.?.binding;
        if (binding.write_policy != .iceberg_writer) return error.UnsupportedReadVisibility;
        const options: @import("../../../serverless/configured_object_store_support.zig").BindingObjectStoreOpenOptions = .{ .io = (try self.server.lakeProviderTransport()).io, .requests = (try self.server.lakeProviderTransport()).requests, .node_config = self.server.cfg.node_config, .secret_store = self.server.cfg.secret_store, .native_owner_resolver = .{ .ptr = self.server, .resolve = @import("../../lake_source_owner.zig").resolve }, .catalog_table_id = table.id, .catalog_generation = generation };
        const normalized = try self.context.platformDeadline();
        const time = @import("antfly_platform").time;
        const wait_ms = self.read_requirements.wait_ms orelse 5000;
        const budget = self.shared_receipt_wait_budget orelse &self.receipt_wait_budget;
        const wait_deadline = budget.deadline(time.monotonicNs(), wait_ms);
        const deadline = @min(wait_deadline, normalized.deadline_ns orelse wait_deadline);
        // Zero permits one readiness check under the statement's I/O budget.
        // Positive budgets also bound catalog and WAL I/O, not just sleeps.
        const context: @import("antfly_local_sources").serverless_query_lake_read_context.Context = .{ .io = self.server.embedding_provider_runtime.io, .deadline_ns = if (wait_ms == 0) normalized.deadline_ns else deadline, .cancellation = @import("antfly_local_sources").storage_object_storage.CancellationToken.fromCallback(normalized.cancellation.ptr, normalized.cancellation.is_cancelled_fn) };
        var first = true;
        while (true) {
            try normalized.ensureActive();
            if (!first and time.monotonicNs() >= deadline) return error.ReadRequirementNotReady;
            first = false;
            context.ensureActive() catch |err| return receiptPollingError(normalized, deadline, err);
            var attempt = std.heap.ArenaAllocator.init(polling_alloc);
            defer attempt.deinit();
            const scratch = attempt.allocator();
            var current = @import("../../../serverless/configured_object_store_support.zig").executeLakeCatalogAlloc(scratch, binding, options, context, .load) catch |err| return receiptPollingError(normalized, deadline, err);
            defer current.deinit(scratch);
            const coverage = try @import("../../../serverless/lake_ingestion.zig").coverage(scratch, current.table);
            const covered = if (self.lake_visibility == .accepted) (@import("../../../serverless/lake_ingestion.zig").pending(scratch, binding, options, context, coverage) catch |err| return receiptPollingError(normalized, deadline, err)).lsn else coverage;
            context.ensureActive() catch |err| return receiptPollingError(normalized, deadline, err);
            if (covered >= receipt.wal_lsn) return try record_reader.parseFromSliceLeaky(@import("antfly_local_sources").serverless_external_source_mod.lake_catalog.types.Table, a, try std.json.Stringify.valueAlloc(scratch, current.table, .{}), .{ .allocate = .alloc_always });
            const now = time.monotonicNs();
            if (now >= deadline) return error.ReadRequirementNotReady;
            try context.io.?.sleep(.fromNanoseconds(@intCast(@min(deadline - now, 50 * std.time.ns_per_ms))), .awake);
        }
    }

    fn receiptPollingError(request: operation.RequestContext, deadline: u64, err: anyerror) anyerror {
        // Caller cancellation and statement expiration retain their SQLSTATE.
        request.ensureActive() catch |request_err| return request_err;
        if (@import("antfly_platform").time.monotonicNs() >= deadline) switch (err) {
            error.DeadlineExceeded, error.Canceled, error.Timeout => return error.ReadRequirementNotReady,
            else => {},
        };
        return err;
    }

    const BoundExecutionGuard = struct {
        root: *Adapter,
        lock_characteristics: ?@import("../../transactions.zig").Mutation,
        prior: @FieldType(catalog.Backend, "execution_binding_validator"),
        fn validate(raw: *anyopaque, alloc: std.mem.Allocator, binding: @import("antfly_local_sources").sql_describe.BoundStatement) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.prior) |prior| {
                const own: @FieldType(catalog.Backend, "execution_binding_validator") = .{ .ptr = self.root, .validate = validatePreparedExecution };
                // The ordinary backend already carries this callback. A guard
                // captured before session attachment may carry another one.
                if (prior.ptr != own.?.ptr or prior.validate != own.?.validate)
                    try prior.validate(prior.ptr, alloc, binding);
            }
            try validatePreparedExecution(self.root, alloc, binding);
            if (self.lock_characteristics) |guard| {
                try self.root.server.txn_sessions.lockSqlCharacteristics(self.root.server.alloc, guard);
                self.lock_characteristics = null;
            }
        }
    };

    fn validatePreparedExecution(raw: *anyopaque, alloc: std.mem.Allocator, binding: @import("antfly_local_sources").sql_describe.BoundStatement) !void {
        const self: *Adapter = @ptrCast(@alignCast(raw));
        try validateReadReceiptBinding(raw, alloc, binding);
        if (self.pending_transaction_cut) |pending| {
            if (pending.slot.* == null) pending.slot.* = try self.pinTransactionSnapshot(pending.id);
            self.dynamic_snapshot = &pending.slot.*.?.snapshot;
            self.dynamic_table = null;
        }
    }

    fn validateReadReceiptBinding(raw: *anyopaque, alloc: std.mem.Allocator, binding: @import("antfly_local_sources").sql_describe.BoundStatement) !void {
        const self: *Adapter = @ptrCast(@alignCast(raw));
        const receipt = self.read_requirements.after_write orelse return;
        if (try @import("antfly_local_sources").sql_describe.findPhysicalTable(binding, receipt.table_id)) |table| return self.validateReceiptTable(alloc, table);
        return error.ReadReceiptGenerationMismatch;
    }

    fn validateReceiptTable(self: *Adapter, alloc: std.mem.Allocator, table: catalog.Table) !void {
        const source = table.external_base_source orelse return error.UnsupportedReadVisibility;
        if (source.binding.write_policy != .iceberg_writer) return error.UnsupportedReadVisibility;
        const generation = if (table.external_indexes) |indexes| indexes.object_generation else 0;
        if (self.read_requirements.after_write.?.object_generation != generation) return error.ReadReceiptGenerationMismatch;
        // A zero-row plan can finish without opening any scan. Enforce the
        // receipt here too; actual scans still verify their selected read cut.
        var scratch = std.heap.ArenaAllocator.init(alloc);
        defer scratch.deinit();
        const a = scratch.allocator();
        try self.checkLakeRead(a, table);
        if (self.lake_visibility == .accepted and self.active_transaction != null) {
            if (try self.loadSqlLakeCut(a, table)) |cut| {
                try self.read_requirements.requireCoverage(table.id, cut.object_generation, cut.pending.lsn, true);
                return;
            }
        }
        _ = try self.awaitSqlReceipt(a, alloc, table);
    }

    fn fillLakeStatement(self: *Adapter, alloc: std.mem.Allocator, owner: *LakeStatement, requests: []const catalog.StatementScan) !catalog.StatementRead {
        var scratch = std.heap.ArenaAllocator.init(alloc);
        defer scratch.deinit();
        var native: std.ArrayList(catalog.StatementScan) = .empty;
        // Pin every external table once; repeated aliases share the inventory.
        for (requests) |request| {
            if (request.table.external_base_source != null) {
                try self.verify(scratch.allocator(), request.table);
                try self.checkLakeRead(scratch.allocator(), request.table);
                try self.server.prepareLakeCache();
                if (owner.sources.contains(request.table.id)) continue;
                const source = try alloc.create(@import("antfly_local_sources").serverless_query_lake_serving.ServingSource);
                errdefer alloc.destroy(source);
                const schema: @import("antfly_local_sources").storage_schema.TableSchema = .{ .storage_mode = .relational, .external_base_source = request.table.external_base_source };
                var retained: ?@import("../../lake_sql_retained_cut.zig").Descriptor = null;
                if (self.lake_visibility == .accepted and self.active_transaction != null) {
                    if (owner.overlay_arena == null) owner.overlay_arena = .init(alloc);
                    retained = try self.loadSqlLakeCut(owner.overlay_arena.?.allocator(), request.table);
                }
                if (retained) |cut| if (self.read_requirements.after_write) |receipt| if (receipt.table_id == request.table.id) try self.read_requirements.requireCoverage(request.table.id, cut.object_generation, cut.pending.lsn, true);
                const ready_metadata = if (retained == null) try self.awaitSqlReceipt(scratch.allocator(), alloc, request.table) else null;
                const normalized = try self.context.platformDeadline();
                const lake_options: @import("../../../serverless/configured_object_store_support.zig").BindingObjectStoreOpenOptions = .{ .io = (try self.server.lakeProviderTransport()).io, .requests = (try self.server.lakeProviderTransport()).requests, .retained_catalog_metadata = if (retained) |cut| .{ .metadata_location = @constCast(cut.metadata_location), .metadata_json = @constCast(cut.metadata_json) } else ready_metadata, .node_config = self.server.cfg.node_config, .secret_store = self.server.cfg.secret_store, .native_owner_resolver = .{ .ptr = self.server, .resolve = @import("../../lake_source_owner.zig").resolve }, .catalog_table_id = request.table.id, .catalog_generation = if (request.table.external_indexes) |indexes| indexes.object_generation else 0 };
                source.* = try @import("../../lake_published_navigation.zig").open(alloc, self.server, request.table.id, if (request.table.external_indexes) |indexes| indexes.catalog_json else "", schema, lake_options.lakeOptions(), .{ .io = self.server.embedding_provider_runtime.io, .deadline_ns = normalized.deadline_ns, .cancellation = @import("antfly_local_sources").storage_object_storage.CancellationToken.fromCallback(normalized.cancellation.ptr, normalized.cancellation.is_cancelled_fn) }, self.context, null);
                errdefer source.deinit();
                try source.attachCache(&self.server.lake_read_cache, schema.external_base_source.?.binding, .{ .io = self.server.embedding_provider_runtime.io, .deadline_ns = normalized.deadline_ns, .cancellation = @import("antfly_local_sources").storage_object_storage.CancellationToken.fromCallback(normalized.cancellation.ptr, normalized.cancellation.is_cancelled_fn) });
                if (retained) |cut| {
                    if (!std.mem.eql(u8, source.inventory.snapshot_id, cut.snapshot_id)) return error.CatalogGenerationChanged;
                    const oa = owner.overlay_arena.?.allocator();
                    try owner.raw_pending.put(alloc, request.table.id, cut.pending);
                    const overlay = try oa.create(@import("../../lake_sql_overlay.zig").Cut);
                    overlay.* = try @import("../../lake_sql_overlay.zig").Cut.initForTable(oa, cut.pending, request.table);
                    if (cut.pending.count() != 0) try owner.overlays.put(alloc, request.table.id, overlay);
                } else if (self.lake_visibility == .accepted and schema.external_base_source.?.binding.write_policy == .iceberg_writer) {
                    if (owner.overlay_arena == null) owner.overlay_arena = .init(alloc);
                    const oa = owner.overlay_arena.?.allocator();
                    const binding = schema.external_base_source.?.binding;
                    const context: @import("antfly_local_sources").serverless_query_lake_read_context.Context = .{ .io = self.server.embedding_provider_runtime.io, .deadline_ns = normalized.deadline_ns, .cancellation = @import("antfly_local_sources").storage_object_storage.CancellationToken.fromCallback(normalized.cancellation.ptr, normalized.cancellation.is_cancelled_fn) };
                    var current = try @import("../../../serverless/configured_object_store_support.zig").executeLakeCatalogAlloc(alloc, binding, lake_options, context, .load);
                    defer current.deinit(alloc);
                    const pinned_metadata = source.catalog_metadata orelse return error.InvalidLakeMetadata;
                    const metadata_uri = pinned_metadata.metadata_location;
                    const source_metadata = pinned_metadata.metadata_json;
                    const root = try @import("antfly_local_sources").serverless_external_source_mod.lake_catalog.metadata.parse(oa, source_metadata);
                    const current_root = try @import("antfly_local_sources").serverless_external_source_mod.lake_catalog.metadata.parse(oa, current.table.metadata_json);
                    const uuid = try @import("antfly_local_sources").serverless_external_source_mod.lake_catalog.metadata.str(try @import("antfly_local_sources").serverless_external_source_mod.lake_catalog.metadata.get(root, "table-uuid"));
                    if (!std.mem.eql(u8, uuid, try @import("antfly_local_sources").serverless_external_source_mod.lake_catalog.metadata.str(try @import("antfly_local_sources").serverless_external_source_mod.lake_catalog.metadata.get(current_root, "table-uuid")))) return error.CatalogGenerationChanged;
                    const cut = try @import("../../lake_search_overlay.zig").snapshotCoverage(root, source.inventory.snapshot_id);
                    const pending = try @import("../../../serverless/lake_ingestion.zig").pending(oa, binding, lake_options, context, cut);
                    if (self.read_requirements.after_write) |receipt| if (receipt.table_id == request.table.id) try self.read_requirements.requireCoverage(request.table.id, lake_options.catalog_generation, pending.lsn, false);
                    const overlay = try oa.create(@import("../../lake_sql_overlay.zig").Cut);
                    if (pending.count() != 0) try @import("../../lake_search_overlay.zig").requireNativeAncestry(current_root, source.inventory.snapshot_id);
                    // Persist the unmodified physical WAL before SQL converts
                    // timestamp values to its logical representation.
                    if (self.active_transaction != null) try self.saveSqlLakeCut(oa, request.table, .{
                        .name = if (request.table.scope) |scope| .{ .database = scope.database, .namespace = scope.namespace, .table = scope.name } else null,
                        .table_id = request.table.id,
                        .schema_version = request.table.schema_version,
                        .object_generation = if (request.table.external_indexes) |indexes| indexes.object_generation else 0,
                        .expires_ms = @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms +| @import("../../lake_sql_retained_cut.zig").ttl_ms,
                        .metadata_location = metadata_uri,
                        .metadata_json = source_metadata,
                        .table_uuid = uuid,
                        .snapshot_id = source.inventory.snapshot_id,
                        .pending = pending,
                    }, lake_options, context);
                    try owner.raw_pending.put(alloc, request.table.id, pending);
                    overlay.* = try @import("../../lake_sql_overlay.zig").Cut.initForTable(oa, pending, request.table);
                    if (pending.count() != 0) try owner.overlays.put(alloc, request.table.id, overlay);
                }
                try owner.sources.put(alloc, request.table.id, source);
            } else try native.append(scratch.allocator(), request);
        }
        if (native.items.len != 0) owner.native = try openStatement(self, alloc, native.items);
        var native_index: usize = 0;
        for (requests, owner.cursors) |request, *cursor| {
            if (request.table.external_base_source != null) {
                cursor.* = if (owner.overlays.get(request.table.id)) |cut| overlay: {
                    const physical = try @import("../../lake_sql_overlay.zig").physicalRequest(owner.overlay_arena.?.allocator(), request.request, cut.*);
                    const child = (try @import("../../lake_index_sql_rows.zig").tryOpenAuto(alloc, self.server, request.table, physical, self.context, owner.sources.get(request.table.id).?)) orelse try @import("../../lake_sql_cursor.zig").openPinned(alloc, request.table, physical, self.context, owner.sources.get(request.table.id).?);
                    errdefer child.close(child.ptr);
                    break :overlay try @import("../../lake_sql_overlay.zig").wrap(alloc, child, request.table, request.request, cut, self.context);
                } else if (request.request.index_range != null)
                    try @import("../../lake_index_sql_rows.zig").openPinned(alloc, self.server, request.table, request.request, self.context, owner.sources.get(request.table.id).?)
                else
                    (try @import("../../lake_index_sql_rows.zig").tryOpenAuto(alloc, self.server, request.table, request.request, self.context, owner.sources.get(request.table.id).?)) orelse fallback: {
                        var physical_scan = request.request;
                        physical_scan.index_equality = null;
                        break :fallback try @import("../../lake_sql_cursor.zig").openPinned(alloc, request.table, physical_scan, self.context, owner.sources.get(request.table.id).?);
                    };
                errdefer cursor.close(cursor.ptr);
                if (!owner.overlays.contains(request.table.id)) cursor.* = try @import("../../lake_index_sql_rows.zig").wrapDynamic(alloc, self.server, request.table, request.request, self.context, owner.sources.get(request.table.id).?, cursor.*);
                if (self.server.cfg.distributed_sql_join != null) {
                    if (owner.overlay_arena == null) owner.overlay_arena = .init(alloc);
                    const export_owner = try owner.overlay_arena.?.allocator().create(DistributedCut);
                    export_owner.* = .{ .adapter = self, .table = request.table, .source = owner.sources.get(request.table.id).?, .pending = owner.raw_pending.get(request.table.id) };
                    cursor.export_snapshot = .{ .ptr = export_owner, .export_cut = DistributedCut.capture };
                    if (owner.raw_pending.get(request.table.id)) |pending| {
                        if (cursor.estimated_bytes) |*bytes| bytes.* +|= try @import("../../../serverless/sql/lake_source.zig").overlayBytes(pending);
                    }
                }
                try self.verify(scratch.allocator(), request.table);
            } else {
                cursor.* = owner.native.?.cursors[native_index];
                cursor.close = StatementRead.borrowedClose;
                native_index += 1;
            }
            owner.opened += 1;
        }
        return .{ .ptr = owner, .cursors = owner.cursors, .close = LakeStatement.close };
    }

    const SingleStatementCursor = struct {
        alloc: std.mem.Allocator,
        statement: catalog.StatementRead,
        fn asCursor(self: *@This()) catalog.Cursor {
            const child = self.statement.cursors[0];
            return child.wrappedBy(.{
                .ptr = self,
                .next = next,
                .close = close,
                .next_columns = if (child.next_columns != null) nextColumns else null,
                .set_dynamic_filter = if (child.set_dynamic_filter != null) setDynamicFilter else null,
                .wants_exact_filter = if (child.wants_exact_filter != null) wantsExactFilter else null,
                .count_rows = if (child.count_rows != null) countRows else null,
                .enable_weights = if (child.enable_weights != null) enableWeights else null,
                .enable_groups = if (child.enable_groups != null) enableGroups else null,
                .enable_aggregate_weights = if (child.enable_aggregate_weights != null) enableAggregateWeights else null,
                // Cursor's contract keeps children inside their parent's lifetime.
                // The statement therefore pins their shared source until close.
                .split_scan = if (child.split_scan != null) splitScan else null,
                .split_ordered = if (child.split_ordered != null) splitOrdered else null,
            });
        }
        fn countRows(raw: *anyopaque) !?u64 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const child = self.statement.cursors[0];
            return child.count_rows.?(child.ptr);
        }
        fn enableWeights(raw: *anyopaque, multiplicity: catalog.Multiplicity) !bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const child = self.statement.cursors[0];
            return child.enable_weights.?(child.ptr, multiplicity);
        }
        fn enableGroups(raw: *anyopaque, requests: []const catalog.AggregateWeight, orders: []const @import("cypher").runtime.NodeCursor.GroupOrder, grouped: *@import("antfly_local_sources").sql_operators.Grouped) !bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const child = self.statement.cursors[0];
            return child.enable_groups.?(child.ptr, requests, orders, grouped);
        }
        fn enableAggregateWeights(raw: *anyopaque, requests: []const catalog.AggregateWeight) !bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const child = self.statement.cursors[0];
            return child.enable_aggregate_weights.?(child.ptr, requests);
        }
        fn splitScan(raw: *anyopaque, alloc: std.mem.Allocator, maximum: usize) !?[]catalog.Cursor {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const child = self.statement.cursors[0];
            return child.split_scan.?(child.ptr, alloc, maximum);
        }
        fn splitOrdered(raw: *anyopaque, alloc: std.mem.Allocator, maximum: usize) !?[]catalog.Cursor {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const child = self.statement.cursors[0];
            return child.split_ordered.?(child.ptr, alloc, maximum);
        }
        fn next(raw: *anyopaque, alloc: std.mem.Allocator, limit: u32) !catalog.Page {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const cursor = self.statement.cursors[0];
            return cursor.next(cursor.ptr, alloc, limit);
        }
        fn wantsExactFilter(raw: *anyopaque, columns: []const @import("antfly_local_sources").sql_dynamic_filter.Column) !bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const cursor = self.statement.cursors[0];
            return cursor.wants_exact_filter.?(cursor.ptr, columns);
        }
        fn setDynamicFilter(raw: *anyopaque, filter: *const @import("antfly_local_sources").sql_dynamic_filter.Filter) !bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const cursor = self.statement.cursors[0];
            return if (cursor.set_dynamic_filter) |install| try install(cursor.ptr, filter) else false;
        }
        fn nextColumns(raw: *anyopaque, alloc: std.mem.Allocator, limit: u32) !catalog.ColumnPage {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const cursor = self.statement.cursors[0];
            return (cursor.next_columns orelse return error.UnsupportedSqlExecution)(cursor.ptr, alloc, limit);
        }
        fn close(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.statement.close(self.statement.ptr);
            self.alloc.destroy(self);
        }
    };

    fn verifyReadProofs(table: catalog.Table, request: catalog.Scan, view: @import("antfly_local_sources").api_table_read_source.RelationalReadView) !void {
        try catalog.view_index_requirements.requireDigest(table.required_indexes, view.required_indexes_digest);
        if (request.text_predicate) |text| {
            var expected: [32]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(text.query orelse return error.InvalidSqlParameters, &expected, .{});
            if (view.text_filter_digest == null or !std.mem.eql(u8, &expected, &view.text_filter_digest.?)) return error.UnsupportedSqlExecution;
        } else if (view.text_filter_digest != null) return error.InvalidSqlBackendResponse;
    }

    fn openNativeScan(ptr: *anyopaque, alloc: std.mem.Allocator, table: catalog.Table, request: catalog.Scan) !?catalog.Cursor {
        const self: *Adapter = @ptrCast(@alignCast(ptr));
        if (self.context.sql_command_fence != null and (self.active_transaction != null or self.implicit_advisory != null)) try @import("../session/table_lock_execution.zig").table(self, alloc, table, .access_share, .block);
        if (request.index_equality != null) return error.SqlRangeTrackingRequired;
        const source = self.server.table_reads orelse return error.SqlStatementReadUnavailable;
        if (source.vtable.open_relational_read == null or source.route_fence != null) return null;
        var scratch = std.heap.ArenaAllocator.init(alloc);
        defer scratch.deinit();
        const scan_request = try self.prepareScan(scratch.allocator(), table, request);
        // The provider owns all request data it retains; only page values use
        // short-lived arenas. Closing the cursor releases its snapshot first.
        // A native provider is advertised and the logical table is bound.
        // Missing physical serving state is availability, never permission
        // to fall back to pages from a different visibility cut.
        self.statistics_reads_started = true;
        const view = (source.openRelationalRead(alloc, table.physical_name, scan_request.from, scan_request.to, scan_request.opts, .read_index) catch |read_err| return physicalReadAdmissionError(self.context, read_err)) orelse return error.SqlStatementReadUnavailable;
        errdefer view.deinit();
        try verifyReadProofs(table, request, view);
        // Tie the acquired physical snapshot to the SQL binding, not merely
        // the provider's independently resolved routing fence. Replacement or
        // restore under the same physical name must fail before publication.
        try self.verify(scratch.allocator(), table);
        const projection = try @import("antfly_local_sources").sql_document_row.Projection.init(alloc, table, request.fields);
        errdefer projection.deinit(alloc);
        const cursor = try alloc.create(ReadCursor);
        errdefer alloc.destroy(cursor);
        cursor.* = .{ .alloc = alloc, .adapter = self, .schema_version = table.schema_version, .origin_table_id = if (table.partition_route != null) table.id else null, .require_primary_digest = request.include_primary_digest, .view = view, .projection = projection };
        var result: catalog.Cursor = .{ .ptr = cursor, .next = ReadCursor.next, .count_rows = ReadCursor.countRows, .next_columns = if (request.include_primary_digest) null else ReadCursor.nextColumns, .close = ReadCursor.close };
        cursor.statistics_arena = try @import("../catalog/maintenance.zig").attachStatistics(self, alloc, table, &result);
        return result;
    }

    const StatementRead = struct {
        alloc: std.mem.Allocator,
        native: @import("antfly_local_sources").api_table_read_source.RelationalStatementRead,
        wrappers: []ReadCursor,
        cursors: []catalog.Cursor,
        overlays: bool,

        fn borrowedClose(_: *anyopaque) void {}

        fn close(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.overlays) for (self.cursors) |cursor| cursor.close(cursor.ptr);
            for (self.wrappers) |*wrapper| wrapper.retireColumns();
            self.native.deinit();
            for (self.wrappers) |*wrapper| {
                wrapper.retireColumns();
                wrapper.retireStatistics();
                wrapper.projection.deinit(self.alloc);
            }
            self.alloc.free(self.cursors);
            self.alloc.free(self.wrappers);
            self.alloc.destroy(self);
        }
    };

    const DynamicStatementRead = struct {
        alloc: std.mem.Allocator,
        views: []@import("antfly_local_sources").api_table_read_source.RelationalReadView,
        view_count: usize = 0,
        opened: usize = 0,
        wrappers: []ReadCursor,
        cursors: []catalog.Cursor,
        overlays: bool,

        fn close(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.overlays) for (self.cursors[0..self.opened]) |cursor| cursor.close(cursor.ptr);
            for (self.wrappers[0..self.opened]) |*wrapper| wrapper.retireColumns();
            for (self.views[0..self.view_count]) |view| view.deinit();
            for (self.wrappers) |*wrapper| {
                wrapper.retireColumns();
                wrapper.retireStatistics();
                wrapper.projection.deinit(self.alloc);
            }
            self.alloc.free(self.cursors);
            self.alloc.free(self.wrappers);
            self.alloc.free(self.views);
            self.alloc.destroy(self);
        }
    };

    /// A connection owns a namespace, but only a captured TEMP relation
    /// requires its signing authority. Bind activation and snapshot capture
    /// to the same descriptor and never carry a previous table's minter.
    fn activateRangeTracking(
        self: *Adapter,
        a: std.mem.Allocator,
        writes: @import("antfly_local_sources").api_table_write_source.TableWriteSource,
        table: []const u8,
        persistence: ?@import("../catalog/relation_lifetimes.zig").Descriptor,
    ) !?@import("antfly_local_sources").common_relation_owner_authority.Minter {
        var context = self.context;
        try context.ensureActive();
        context.sql_relation_owner_minter = try @import("../catalog/relation_lifetimes.zig").ownerMinterForRelation(self.server, context, persistence);
        try writes.activateRangeTracking(a, table, context);
        return context.sql_relation_owner_minter;
    }

    fn captureOneStatementSnapshot(self: *Adapter, a: std.mem.Allocator, reads: @import("antfly_local_sources").api_table_read_source.TableReadSource, table: catalog.Table) !@import("antfly_local_sources").api_table_read_source.RelationalStatementSnapshot {
        const context = try self.context.platformDeadline();
        if (table.sql_persistence) |persistence| if (persistence.kind == .temporary) {
            const targets = [_]@import("antfly_local_sources").api_table_read_source.RelationalSnapshotTarget{.{
                .table = table.physical_name,
                .schema_version = table.schema_version,
                .table_id = table.id,
                .relation_owner_minter = try @import("../catalog/relation_lifetimes.zig").ownerMinterForRelation(self.server, context, table.sql_persistence),
            }};
            return reads.openRelationalSnapshotCohort(a, &targets, .read_index, context.cancellation, context.deadline_ns);
        };
        return reads.openRelationalStatementSnapshot(a, table.physical_name, table.schema_version, .read_index, context.cancellation, context.deadline_ns);
    }

    fn snapshotGuard(self: *Adapter, id: db_types.TxnId) !@import("../../transactions.zig").Mutation {
        const guard = self.admitted_mutation orelse return error.SqlTransactionNotActive;
        if (!std.mem.eql(u8, &guard.id, &id)) return error.SessionLeaseLost;
        return guard;
    }

    fn importSnapshot(self: *Adapter, id: db_types.TxnId, name: []const u8) !void {
        const guard = try self.snapshotGuard(id);
        const token = try @import("snapshot_exports.zig").parse(name);
        const registry = &self.server.txn_sessions;
        var private = self.context;
        private.setting_admin = true;
        const a = self.server.alloc;
        const bytes = try self.server.source.systemCatalog(a, private, .{ .sql_publication_capture_work = .{ .slot = .{ .database = self.database } } });
        defer a.free(bytes);
        const scope = try record_reader.parseFromSliceLeaky(@import("../../../system_catalog/replication/installation.zig").PublisherView, a, bytes, .{});
        const cut = try registry.snapshot_exports.acquire(token, scope.realm);
        defer cut.release();
        try cut.renew((try self.context.platformDeadline()).deadline_ns);
        try registry.installImportedSqlCut(a, guard, cut);
    }

    /// Called under the session execution lease before its first query is
    /// acknowledged. Even a scalar query fixes the cut for later table reads.
    pub fn pinTransactionSnapshot(self: *Adapter, id: db_types.TxnId) !*@import("retained_snapshot.zig").Shared {
        const registry = &self.server.txn_sessions;
        const guard = try self.snapshotGuard(id);
        const state = try registry.nativeSqlCut(self.server.alloc, id);
        if (state.cut) |cut| return cut;
        if (state.locked) return error.RetainedReadRestartRequired;
        const shared = try self.captureDatabaseSnapshot(false);
        errdefer shared.release();
        try registry.installNativeSqlCut(self.server.alloc, guard, shared);
        return shared;
    }

    pub fn captureDatabaseSnapshot(self: *Adapter, exporting: bool) !*@import("retained_snapshot.zig").Shared {
        var scratch = std.heap.ArenaAllocator.init(self.server.alloc);
        defer scratch.deinit();
        const a = scratch.allocator();
        var cohort_context = self.context;
        if (cohort_context.sql_relation_owner != null) cohort_context.setting_admin = true;
        const bytes = try self.server.source.systemCatalog(a, cohort_context, .{ .sql_snapshot_cohort = .{ .database = self.database, .owner = cohort_context.sql_relation_owner } });
        if (bytes.len > @import("../../../system_catalog/server_call.zig").SqlSnapshotCohort.max_encoded_bytes) return error.SqlProgramLimitExceeded;
        const cohort = try record_reader.parseFromSliceLeaky(@import("../../../system_catalog/server_call.zig").SqlSnapshotCohort, a, bytes, .{ .allocate = .alloc_always });
        if (cohort.tables.len > @import("../../../system_catalog/server_call.zig").SqlSnapshotCohort.max_tables) return error.SqlProgramLimitExceeded;
        if (self.revision) |revision| if (revision != cohort.revision) return error.CatalogGenerationChanged;
        self.revision = cohort.revision;
        var native_tables: usize = 0;
        for (cohort.tables) |table| {
            // External reads retain their existing committed/accepted token
            // admission. They are never opened from this native root vector.
            if (table.external) {
                if (exporting) return error.SqlStatementSnapshotRequired;
                continue;
            }
            if (exporting and table.sql_persistence != null) continue;
            native_tables += 1;
        }
        // A database of only external tables has no native rows to pin; its
        // cut rejects native scans exactly as a cohort that omits the table.
        if (native_tables == 0) {
            try self.context.ensureActive();
            self.statistics_reads_started = true;
            return @import("retained_snapshot.zig").Shared.create(self.server.alloc, EmptyNativeCohort.snapshot(), &self.server.txn_sessions.snapshot_retirement);
        }
        const reads = self.server.table_reads orelse return error.SqlStatementSnapshotRequired;
        const writes = self.server.table_writes orelse return error.SqlRangeTrackingRequired;
        var targets = try std.ArrayList(@import("antfly_local_sources").api_table_read_source.RelationalSnapshotTarget).initCapacity(a, native_tables);
        for (cohort.tables) |table| {
            if (table.external or (exporting and table.sql_persistence != null)) continue;
            const minter = try self.activateRangeTracking(a, writes, table.table, table.sql_persistence);
            targets.appendAssumeCapacity(.{ .relation_owner_minter = minter, .table = table.table, .schema_version = table.schema_version, .table_id = table.id });
        }
        self.statistics_reads_started = true;
        const snapshot = reads.openRelationalSnapshotCohort(self.server.alloc, targets.items, .read_index, self.context.cancellation, (try self.context.platformDeadline()).deadline_ns) catch |err| return physicalReadAdmissionError(self.context, err);
        const shared = @import("retained_snapshot.zig").Shared.create(self.server.alloc, snapshot, &self.server.txn_sessions.snapshot_retirement) catch |err| {
            snapshot.deinit();
            return err;
        };
        return shared;
    }

    const EmptyNativeCohort = struct {
        const Snapshot = @import("antfly_local_sources").api_table_read_source.RelationalStatementSnapshot;
        const Scan = @import("antfly_local_sources").api_table_read_source.RelationalStatementScan;
        var context: u8 = 0;
        fn contains(_: *anyopaque, _: u64) bool {
            return false;
        }
        fn open(_: *anyopaque, _: std.mem.Allocator, _: Scan) anyerror!@import("antfly_local_sources").api_table_read_source.RelationalReadView {
            return error.SqlStatementSnapshotRequired;
        }
        fn openGuarded(_: *anyopaque, _: std.mem.Allocator, _: Scan) anyerror!Snapshot.GuardedRead {
            return error.SqlStatementSnapshotRequired;
        }
        fn graphPage(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: u64, _: Snapshot.GraphRead.Request) anyerror!Snapshot.GraphRead.Page {
            return error.SqlStatementSnapshotRequired;
        }
        fn close(_: *anyopaque) void {}
        fn snapshot() Snapshot {
            return .{ .ptr = &context, .vtable = &.{ .contains_table = contains, .open = open, .open_guarded = openGuarded, .graph_page = graphPage, .close = close } };
        }
    };

    const FrozenCutRead = struct {
        const Read = @import("antfly_local_sources").api_table_read_source.RelationalReadView;

        fn nextEmpty(_: *anyopaque, alloc: std.mem.Allocator, _: u32) !Read.Page {
            return .{ .arena = .init(alloc), .rows = &.{}, .after = null };
        }

        fn closeEmpty(_: *anyopaque) void {}
        var empty_context: u8 = 0;

        fn empty() Read {
            return .{ .ptr = &empty_context, .vtable = &.{ .next = nextEmpty, .close = closeEmpty } };
        }
    };

    fn openFrozenCut(self: *Adapter, alloc: std.mem.Allocator, scratch: std.mem.Allocator, snapshot: @import("antfly_local_sources").api_table_read_source.RelationalStatementSnapshot, input: @import("antfly_local_sources").api_table_read_source.RelationalStatementScan) !?FrozenCutRead.Read {
        const pending = self.pending_transaction_cut orelse return null;
        if (self.context.sql_command_fence == null) {
            // Streaming pgwire holds the admitted transaction's execution
            // lease instead of a durable command fence while opening a view.
            const execution_lease = pending.stream_execution orelse return null;
            const guard = self.admitted_mutation orelse return null;
            if (!execution_lease.matches(&self.server.txn_sessions, pending.id) or
                !std.mem.eql(u8, &guard.id, &pending.id)) return null;
        }
        const table_id = input.table_id orelse return null;
        const table_catalog = @import("../../table_catalog.zig");
        const stages = @import("../../../metadata/restore_staging.zig");
        var context = self.context;
        context.setting_admin = true;
        const routing_source = self.server.catalogSource();
        const deadline = routing_source.deadlineFrom(.{ .deadline_ns = input.opts.execution_deadline_ns });
        var routing = (try table_catalog.authoritativeTableRoutingSnapshot(scratch, routing_source, input.table, deadline)) orelse return null;
        defer routing.deinit(scratch);
        if (routing.table_id != table_id or routing.ranges.len == 0 or routing.ranges.len > 256) return error.CatalogGenerationChanged;
        var bindings: std.ArrayList(@import("antfly_local_sources").api_table_read_source.FrozenBinding) = .empty;
        var predecessor: ?u64 = null;
        for (routing.ranges) |range| {
            try context.ensureActive();
            const raw = try self.server.source.systemCatalog(scratch, context, .{ .sql_population_lineage = .{ .table_id = table_id, .owner_group_id = range.group_id } });
            const lineage = (try record_reader.parseFromSliceLeaky(?stages.SqlPopulationLineage, scratch, raw, .{})) orelse return null;
            const prior = lineage.predecessor_table_id orelse return null;
            if (lineage.table_id != table_id or (predecessor != null and predecessor.? != prior)) return error.CatalogGenerationChanged;
            if (predecessor == null and !snapshot.containsTable(prior)) return null;
            predecessor = prior;
            if (lineage.frozen) |binding| try bindings.append(scratch, binding);
        }
        if (input.opts.sql_document_preimage) return error.SqlSerializationFailure;
        if (bindings.items.len == 0) return FrozenCutRead.empty();
        if (bindings.items.len != routing.ranges.len) return error.CatalogGenerationChanged;
        const reads = self.server.table_reads orelse return error.SqlStatementSnapshotRequired;
        var scan_input = input;
        scan_input.opts.include_range_proofs = false;
        scan_input.opts.include_content_hashes = input.opts.include_content_hashes or self.active_private_mutation;
        return try reads.openFrozenRelationalSpan(alloc, scan_input, bindings.items);
    }

    pub fn openDynamicStatement(self: *Adapter, alloc: std.mem.Allocator, requests: []const catalog.StatementScan) !catalog.StatementRead {
        const snapshot = self.dynamic_snapshot orelse return error.SqlStatementSnapshotRequired;
        const observed = self.range_reads;
        if (observed == null and (self.active_transaction != null or self.command != null)) return error.SqlRangeTrackingRequired;
        if (requests.len == 0 or requests.len > 64) return error.SqlProgramLimitExceeded;
        const retained = try alloc.create(DynamicStatementRead);
        errdefer alloc.destroy(retained);
        const views = try alloc.alloc(@import("antfly_local_sources").api_table_read_source.RelationalReadView, requests.len);
        errdefer alloc.free(views);
        const wrappers = try alloc.alloc(ReadCursor, requests.len);
        errdefer alloc.free(wrappers);
        var projected: usize = 0;
        errdefer for (wrappers[0..projected]) |*wrapper| {
            wrapper.retireStatistics();
            wrapper.projection.deinit(alloc);
        };
        for (requests, wrappers) |request, *wrapper| {
            wrapper.statistics_arena = null;
            wrapper.projection = try @import("antfly_local_sources").sql_document_row.Projection.init(alloc, request.table, request.request.fields);
            projected += 1;
        }
        const cursors = try alloc.alloc(catalog.Cursor, requests.len);
        errdefer alloc.free(cursors);
        const overlay_staged = self.staged != null and self.staged.?.tables.len != 0;
        retained.* = .{ .alloc = alloc, .views = views, .wrappers = wrappers, .cursors = cursors, .overlays = overlay_staged };
        errdefer {
            if (overlay_staged) for (cursors[0..retained.opened]) |cursor| cursor.close(cursor.ptr);
            for (views[0..retained.view_count]) |view| view.deinit();
        }
        var scratch = std.heap.ArenaAllocator.init(alloc);
        defer scratch.deinit();
        const temporary = scratch.allocator();
        for (requests, views, wrappers, cursors) |request, *view, *wrapper, *cursor| {
            try self.context.ensureActive();
            const bound_table = request.table.physical_name;
            if (self.dynamic_table) |single| if (!std.mem.eql(u8, bound_table, single)) return error.SqlStatementSnapshotRequired;
            try self.verify(temporary, request.table);
            var query = request.request;
            // Dynamic retained cuts currently prove primary-key intervals.
            // Never let a planner's opportunistic auto-index selection turn
            // an owner-fenced read into an unproved secondary membership read.
            if (query.index_equality != null) return error.SqlStatementSnapshotRequired;
            query.primary_order = true;
            var scan_request = try self.prepareScan(temporary, request.table, query);
            scan_request.opts.include_range_proofs = observed != null;
            var historical = false;
            const input: @import("antfly_local_sources").api_table_read_source.RelationalStatementScan = .{ .table = bound_table, .table_id = request.table.id, .from = scan_request.from, .to = scan_request.to, .opts = scan_request.opts };
            const guarded: @import("antfly_local_sources").api_table_read_source.RelationalStatementSnapshot.GuardedRead = if (observed == null)
                .{ .view = snapshot.open(alloc, .{ .table = bound_table, .table_id = request.table.id, .from = scan_request.from, .to = scan_request.to, .opts = scan_request.opts }) catch |err| return physicalReadAdmissionError(self.context, err), .owner_proofs = &.{} }
            else
                snapshot.openGuarded(alloc, input) catch |err| blk: {
                    if (err == error.SqlStatementSnapshotRequired and self.dynamic_table == null and !snapshot.containsTable(request.table.id)) {
                        if (try self.openFrozenCut(alloc, temporary, snapshot.*, input)) |archive| {
                            historical = true;
                            break :blk .{ .view = archive, .owner_proofs = &.{} };
                        }
                    }
                    if (self.dynamic_table == null or err != error.SqlRangeTrackingRequired or retained.view_count != 0 or observed == null or observed.?.tables.len != 0) return physicalReadAdmissionError(self.context, err);
                    // Activate the capability before any row or absence has been
                    // observed, then replace the stale cut. Once a view exists we
                    // must never silently mix two cuts within one SQL statement.
                    const writes = self.server.table_writes orelse return err;
                    _ = try self.activateRangeTracking(temporary, writes, bound_table, request.table.sql_persistence);
                    const reads = self.server.table_reads orelse return error.SqlStatementSnapshotRequired;
                    const replacement = self.captureOneStatementSnapshot(alloc, reads, request.table) catch |read_err| return physicalReadAdmissionError(self.context, read_err);
                    snapshot.deinit();
                    snapshot.* = replacement;
                    break :blk snapshot.openGuarded(alloc, .{ .table = bound_table, .table_id = request.table.id, .from = scan_request.from, .to = scan_request.to, .opts = scan_request.opts }) catch |read_err| return physicalReadAdmissionError(self.context, read_err);
                };
            defer {
                for (guarded.owner_proofs) |owner| alloc.free(owner.proofs);
                alloc.free(guarded.owner_proofs);
            }
            view.* = guarded.view;
            retained.view_count += 1;
            try verifyReadProofs(request.table, request.request, view.*);
            if (self.staged) |staged| for (staged.tables) |old| {
                if (!std.mem.eql(u8, staged.physicalName(old.table_name), bound_table)) continue;
                if (old.schema_version != null and old.schema_version != request.table.schema_version) return error.CatalogGenerationChanged;
                if (old.range_guards) |guards| {
                    var checked = try @import("antfly_local_sources").api_range_read_guards.merge(temporary, guards.value, guarded.owner_proofs);
                    checked.deinit();
                }
            };
            const scope = request.table.scope orelse return error.InvalidSqlBackendResponse;
            const logical = try (system_catalog.Target{ .database = scope.database, .namespace = scope.namespace, .table = scope.name }).resourceNameAlloc(temporary);
            if (if (historical) null else observed) |read_set| {
                try read_set.bindWithPersistence(self.server.alloc, logical, bound_table, request.table.sql_persistence);
                try read_set.observeRanges(self.server.alloc, logical, bound_table, request.table.schema_version, guarded.owner_proofs);
                try @import("authorization_runtime.zig").retainObservedIntent(self, read_set, request.table);
            }
            wrapper.* = .{ .alloc = alloc, .adapter = self, .schema_version = request.table.schema_version, .origin_table_id = if (request.table.partition_route != null) request.table.id else null, .require_primary_digest = request.request.include_primary_digest, .allow_stale_frozen = historical and self.active_private_mutation, .frozen_archive = historical, .view = view.*, .projection = wrapper.projection };
            cursor.* = .{ .ptr = wrapper, .next = ReadCursor.next, .count_rows = ReadCursor.countRows, .next_columns = if (request.request.include_primary_digest) null else ReadCursor.nextColumns, .close = StatementRead.borrowedClose };
            wrapper.statistics_arena = try @import("../catalog/maintenance.zig").attachStatistics(self, alloc, request.table, cursor);
            if (if (overlay_staged) self.staged else null) |staged| {
                const row_filter = try @import("read_authority.zig").filter(temporary, request.table, self.identity.*);
                cursor.* = try self.openSessionOverlay(alloc, cursor.*, staged, request.table, query, row_filter);
            }
            retained.opened += 1;
        }
        return .{ .ptr = retained, .cursors = cursors, .close = DynamicStatementRead.close };
    }

    const GraphStatement = struct {
        a: std.mem.Allocator,
        adapter: *Adapter,
        guard_tables: []const catalog.Table,
        arena: std.heap.ArenaAllocator,
        read: @import("antfly_local_sources").storage_statement_read_fence.GraphRead,
        cursors: []catalog.Cursor,
        opened: usize = 0,
        authority: @import("../../graph_execution.zig").AuthorityChannel = undefined,
        fn validateCatalog(ptr: *anyopaque, a: std.mem.Allocator) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            var checks: std.ArrayList(http_server.GraphPermissionCheck) = .empty;
            defer checks.deinit(a);
            for (self.guard_tables) |table| if (table.graph == null) {
                try checks.append(a, .{ .resource_type = .table, .resource = table.physical_name, .permission_type = .read });
            };
            if (checks.items.len != 0 and !try http_server.resourcePermissionsCurrentlyAllowed(a, self.adapter.identity.*, checks.items)) return error.Forbidden;
            for (self.guard_tables) |table| try self.adapter.verify(a, table);
        }
        fn close(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            for (self.cursors[0..self.opened]) |cursor| cursor.close(cursor.ptr);
            self.read.deinit();
            self.arena.deinit();
            self.a.destroy(self);
        }
    };
    const GraphStatementCursor = struct {
        a: std.mem.Allocator,
        adapter: *Adapter,
        table: catalog.Table,
        child: catalog.Cursor,
        owner: *GraphStatement,
        fn validate(self: *@This(), a: std.mem.Allocator) !void {
            if (self.table.graph) |binding| {
                const authority = &self.owner.authority;
                authority.guarded_operation = false;
                authority.name = binding.graph.name;
                authority.record_id = binding.graph.incarnation;
                try authority.validateAuthority(true);
                const request = try std.json.Stringify.valueAlloc(a, @import("cypher").rpc.Request{ .operation = .validate, .graph_incarnation = binding.graph.incarnation, .graph_revision = binding.graph.revision }, .{});
                defer a.free(request);
                const response = try self.owner.read.invoke(a, request);
                a.free(response);
            } else try self.adapter.verify(a, self.table);
        }
        fn next(ptr: *anyopaque, a: std.mem.Allocator, limit: u32) !catalog.Page {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.validate(a);
            self.owner.authority.guarded_operation = true;
            defer self.owner.authority.guarded_operation = false;
            const page = try self.child.next(self.child.ptr, a, limit);
            errdefer page.deinit();
            self.owner.authority.guarded_operation = false;
            try self.validate(a);
            return page;
        }
        fn enableWeights(ptr: *anyopaque, multiplicity: catalog.Multiplicity) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const enable = self.child.enable_weights orelse return false;
            var arena = std.heap.ArenaAllocator.init(self.a);
            defer arena.deinit();
            try self.validate(arena.allocator());
            self.owner.authority.guarded_operation = true;
            defer self.owner.authority.guarded_operation = false;
            const enabled = try enable(self.child.ptr, multiplicity);
            self.owner.authority.guarded_operation = false;
            try self.validate(arena.allocator());
            return enabled;
        }
        fn checkGroups(ptr: *anyopaque, a: std.mem.Allocator) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.validate(a);
        }
        fn enableGroups(ptr: *anyopaque, requests: []const catalog.AggregateWeight, orders: []const @import("cypher").runtime.NodeCursor.GroupOrder, grouped: *@import("antfly_local_sources").sql_operators.Grouped) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const enable = self.child.enable_groups orelse return false;
            var arena = std.heap.ArenaAllocator.init(self.a);
            defer arena.deinit();
            try self.validate(arena.allocator());
            self.owner.authority.guarded_operation = true;
            defer self.owner.authority.guarded_operation = false;
            const enabled = try enable(self.child.ptr, requests, orders, grouped);
            if (enabled) try @import("group_guard.zig").wrap(self.a, grouped, .{ .ptr = self, .call = checkGroups });
            self.owner.authority.guarded_operation = false;
            try self.validate(arena.allocator());
            return enabled;
        }
        fn enableAggregateWeights(ptr: *anyopaque, requests: []const catalog.AggregateWeight) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const enable = self.child.enable_aggregate_weights orelse return false;
            var arena = std.heap.ArenaAllocator.init(self.a);
            defer arena.deinit();
            try self.validate(arena.allocator());
            self.owner.authority.guarded_operation = true;
            defer self.owner.authority.guarded_operation = false;
            const enabled = try enable(self.child.ptr, requests);
            self.owner.authority.guarded_operation = false;
            try self.validate(arena.allocator());
            return enabled;
        }
        fn countRows(ptr: *anyopaque) !?u64 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const count_rows = self.child.count_rows orelse return null;
            var arena = std.heap.ArenaAllocator.init(self.a);
            defer arena.deinit();
            try self.validate(arena.allocator());
            self.owner.authority.guarded_operation = true;
            defer self.owner.authority.guarded_operation = false;
            const count = try count_rows(self.child.ptr);
            self.owner.authority.guarded_operation = false;
            try self.validate(arena.allocator());
            return count;
        }
        fn close(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.child.close(self.child.ptr);
            self.a.destroy(self);
        }
    };
    fn projectGraphSqlRow(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, key: []const u8, document: std.json.Value, json_null_fields: []const []const u8) !bool {
        const client: *@import("cypher").rpc.Client = @ptrCast(@alignCast(ptr));
        return (try client.projectDocument(a, .{ .table = table, .key = key }, document, json_null_fields, false)).node != null;
    }
    const GraphParameterKey = struct { index: usize, kind: ?ast.ColumnType };
    const GraphParameterCache = std.AutoHashMapUnmanaged(GraphParameterKey, @import("cypher").value.Value);
    fn graphParametersForScan(self: *Adapter, a: std.mem.Allocator, binding: *const catalog.graph_relation.Binding, request: catalog.Scan, cache: *GraphParameterCache) ![]const @import("cypher").value.Entry {
        const cypher = @import("cypher");
        const parameters = try a.alloc(cypher.value.Entry, binding.definition.parameters.len);
        for (binding.definition.parameters, parameters) |name, *parameter| {
            const index = std.fmt.parseUnsigned(usize, name, 10) catch return error.InvalidSqlParameters;
            const cache_kind = if (index > 0 and index <= request.graph_parameter_types.len) request.graph_parameter_types[index - 1] else null;
            const slot = try cache.getOrPut(a, .{ .index = index, .kind = cache_kind });
            if (slot.found_existing) {
                parameter.* = .{ .name = name, .value = slot.value_ptr.* };
                continue;
            }
            var value = try self.graphParameter(a, index);
            if (index <= request.graph_parameter_types.len) if (request.graph_parameter_types[index - 1]) |kind| {
                if (value == .string) {
                    const text = value.string;
                    value = switch (kind) {
                        .integer => .{ .integer = std.fmt.parseInt(i64, text, 10) catch return error.InvalidSqlParameters },
                        .number => .{ .float = std.fmt.parseFloat(f64, text) catch return error.InvalidSqlParameters },
                        .boolean => if (std.ascii.eqlIgnoreCase(text, "true")) .{ .bool = true } else if (std.ascii.eqlIgnoreCase(text, "false")) .{ .bool = false } else return error.InvalidSqlParameters,
                        else => value,
                    };
                }
            };
            slot.value_ptr.* = try cypher.value.Value.fromJson(a, value);
            parameter.* = .{ .name = name, .value = slot.value_ptr.* };
        }
        return parameters;
    }
    /// Projection and cohort planning use the same physical read dependencies.
    fn graphReadsTable(graph: @import("cypher").catalog.Graph, needed: ?[]const []const u8, table: []const u8) bool {
        if (!@import("cypher").dependencies.contains(needed, table)) return false;
        for (graph.labels) |label| if (std.mem.eql(u8, label.table, table)) return true;
        return false;
    }
    fn openGraphStatement(self: *Adapter, a: std.mem.Allocator, requests: []const catalog.StatementScan) !catalog.StatementRead {
        const cypher = @import("cypher");
        const port = @import("antfly_local_sources").storage_statement_read_fence;
        if (requests.len == 0 or requests.len > 64) return error.SqlProgramLimitExceeded;
        if (self.dynamic_snapshot != null) return error.UnsupportedSqlExecution;
        var first: ?*const catalog.graph_relation.Binding = null;
        for (requests) |request| {
            if (request.table.external_base_source != null) return error.UnsupportedSqlExecution;
            if (request.table.graph) |binding| {
                if (first == null) first = binding;
            }
        }
        const graph = first orelse return error.InvalidSqlGraphTable;
        const owner = try a.create(GraphStatement);
        errdefer a.destroy(owner);
        var arena = std.heap.ArenaAllocator.init(a);
        errdefer arena.deinit();
        const owned = arena.allocator();
        const needed_rows = try owned.alloc(?[]const []const u8, requests.len);
        for (requests, needed_rows) |request, *needed| needed.* = if (request.table.graph) |binding| try cypher.dependencies.required(owned, binding.definition.query, binding.graph) else null;
        const prune_cohort = self.range_reads == null;
        var records: std.ArrayList(system_catalog.Resource) = .empty;
        for (requests) |request| if (request.table.graph) |binding| {
            var duplicate = false;
            for (records.items) |record| if (record.id == binding.graph.incarnation) {
                duplicate = true;
                break;
            };
            if (!duplicate) try records.append(owned, try record_reader.parseFromSliceLeaky(system_catalog.Resource, owned, binding.catalog_json, .{ .allocate = .alloc_always }));
        };
        var tables: std.ArrayList(catalog.Table) = .empty;
        for (requests, needed_rows) |request, needed| {
            const dependencies = if (request.table.graph) |binding| binding.dependencies else &.{request.table};
            for (dependencies) |table| {
                if (!cypher.dependencies.contains(needed, table.physical_name)) continue;
                var found = false;
                for (tables.items) |prior| if (prior.id == table.id) {
                    if (prior.schema_version != table.schema_version or !std.mem.eql(u8, prior.physical_name, table.physical_name)) return error.CatalogGenerationChanged;
                    found = true;
                    break;
                };
                if (!found) try tables.append(owned, table);
            }
        }
        if (self.range_reads != null) {
            const writes = self.server.table_writes orelse return error.SqlRangeTrackingRequired;
            for (tables.items) |table| {
                try self.verify(owned, table);
                _ = try self.activateRangeTracking(owned, writes, table.physical_name, table.sql_persistence);
            }
        }
        // Resolve physical capture requirements before spending proof work.
        // A staged or ordinary SQL input already requires a full key cohort.
        var staged_tables: cypher.read_domains.TableSet = .empty;
        if (self.staged) |staged| for (staged.tables) |entry| {
            const batch = entry.batch;
            if (batch.writes.len != 0 or batch.deletes.len != 0 or batch.graph_writes.len != 0 or batch.graph_deletes.len != 0)
                try staged_tables.put(owned, staged.physicalName(entry.table_name), {});
        };
        var prunable_tables: cypher.read_domains.TableSet = .empty;
        if (prune_cohort) for (tables.items) |table| {
            if (staged_tables.contains(table.physical_name)) continue;
            const ordinary_scan = for (requests) |request| {
                if (request.table.graph == null and request.table.id == table.id) break true;
            } else false;
            if (!ordinary_scan) try prunable_tables.put(owned, table.physical_name, {});
        };
        const role_revision = try @import("../../graph_execution.zig").captureRoleRevision(self.identity.*);
        // Bind once before cohort planning, then reuse those exact values in
        // each graph cursor. A prepared SQL query never stores bound domains.
        const parameter_rows = try owned.alloc([]const cypher.value.Entry, requests.len);
        const domain_plans = try owned.alloc(?cypher.read_domains.Plan, requests.len);
        var parameter_cache: GraphParameterCache = .empty;
        var proof_budget: cypher.read_domains.Budget = .{ .checkpoint = .{ .ptr = &self.context, .call = struct {
            fn check(ptr: *const anyopaque) !void {
                const context: *const operation.RequestContext = @ptrCast(@alignCast(ptr));
                try context.ensureActive();
            }
        }.check } };
        for (requests, parameter_rows, domain_plans, 0..) |request, *parameters, *domains, request_index| {
            parameters.* = &.{};
            domains.* = null;
            if (request.table.graph) |binding| {
                try self.verify(owned, request.table);
                parameters.* = try self.graphParametersForScan(owned, binding, request.request, &parameter_cache);
                const needs_proof = for (binding.dependencies) |table| {
                    if (cypher.dependencies.contains(needed_rows[request_index], table.physical_name) and prunable_tables.contains(table.physical_name)) break true;
                } else false;
                if (needs_proof) {
                    for (requests[0..request_index], domain_plans[0..request_index]) |prior, prior_plan| {
                        const previous = prior.table.graph orelse continue;
                        if (prior_plan == null or previous.graph.incarnation != binding.graph.incarnation or previous.graph.revision != binding.graph.revision) continue;
                        if (!std.mem.eql(?ast.ColumnType, prior.request.graph_parameter_types, request.request.graph_parameter_types)) continue;
                        if (try sameGraphSyntax(cypher.ast.Query, previous.definition.query, binding.definition.query, &proof_budget)) {
                            domains.* = prior_plan;
                            break;
                        }
                    }
                    if (domains.* == null) domains.* = try @import("../../graph_execution.zig").readDomainsForTables(owned, binding.graph, binding.definition.query, parameters.*, self.context, &proof_budget, &prunable_tables);
                }
            }
        }
        const inputs = try owned.alloc(port.GraphTable, tables.items.len);
        for (tables.items, inputs) |table, *input| input.* = .{ .name = table.physical_name, .table_id = table.id, .schema_version = table.schema_version, .principal_proof = (try self.rowPolicyProof(owned, table)) orelse "", .database = table.scope.?.database, .filter_query_json = (try http_server.resolveEffectiveRowFilterJson(owned, self.identity.*, table.physical_name)) orelse "" };
        for (inputs) |*input| {
            if (!prune_cohort or staged_tables.contains(input.name)) {
                input.indexes = null;
                continue;
            }
            var selected: ?[]const []const u8 = &.{};
            for (requests) |request| {
                const binding = request.table.graph orelse continue;
                const indexes = try cypher.dependencies.indexesForTable(owned, binding.definition.query, binding.graph, input.name);
                if (indexes == null) {
                    selected = null;
                    break;
                }
                var unioned: std.ArrayList([]const u8) = .empty;
                try unioned.appendSlice(owned, selected.?);
                for (indexes.?) |name| {
                    if (!cypher.dependencies.contains(selected, name)) try unioned.append(owned, name);
                }
                selected = unioned.items;
            }
            input.indexes = selected;
            for (requests) |request| if (request.table.graph) |binding| {
                if (cypher.dependencies.filtersNodes(binding.definition.query)) input.drain = true;
            };
            if (prunable_tables.contains(input.name)) {
                var keys: std.StringHashMapUnmanaged(void) = .empty;
                var full = false;
                var observed = false;
                var seen_domains: std.AutoHashMapUnmanaged(usize, void) = .empty;
                for (requests, domain_plans) |request, domains| {
                    if (request.table.graph == null) {
                        if (request.table.id == input.table_id) full = true;
                        continue;
                    }
                    const domain = if (domains) |plan| plan.table(input.name) else null;
                    if (domain) |d| {
                        observed = true;
                        if (d.keys == null) {
                            full = true;
                            break;
                        }
                        const seen = try seen_domains.getOrPut(owned, @intFromPtr(d.keys.?.ptr));
                        if (seen.found_existing) continue;
                        for (d.keys.?) |key| {
                            if (!try proof_budget.spend(1 + key.len / 64)) {
                                full = true;
                                break;
                            }
                            try keys.put(owned, key, {});
                        }
                        if (full) break;
                        if (keys.count() > cypher.read_domains.max_keys) {
                            full = true;
                            break;
                        }
                    }
                }
                if (observed and !full and keys.count() != 0) {
                    const names = try owned.alloc([]const u8, keys.count());
                    var iterator = keys.keyIterator();
                    for (names) |*name| {
                        if (!try proof_budget.spend(1)) {
                            full = true;
                            break;
                        }
                        name.* = iterator.next().?.*;
                    }
                    if (!full) {
                        input.keys = names;
                        input.drain = false;
                    }
                }
            }
        }
        var nonce: [32]u8 = undefined;
        try self.server.embedding_provider_runtime.io.randomSecure(&nonce);
        const now = @import("antfly_platform").time.realtimeNs();
        const context = try self.context.platformDeadline();
        const read = try (self.server.table_reads orelse return error.TableNotFound).openCypherStatement(a, .{ .catalog_json = graph.catalog_json, .catalogs_json = try std.json.Stringify.valueAlloc(owned, records.items, .{}), .tables = inputs, .partial_graph = true, .cut_id = std.fmt.bytesToHex(nonce, .lower), .expires_ms = now / std.time.ns_per_ms + 30_000, .ttl_now_ns = now, .deadline_ns = context.deadline_ns, .cancellation = context.cancellation });
        errdefer read.deinit();
        var guard_tables: std.ArrayList(catalog.Table) = .empty;
        for (requests) |request| {
            const duplicate = for (guard_tables.items) |prior| {
                if (request.table.graph) |binding| {
                    if (prior.graph) |old| if (old.graph.incarnation == binding.graph.incarnation) break true;
                } else if (prior.graph == null and prior.id == request.table.id) break true;
            } else false;
            if (!duplicate) try guard_tables.append(owned, request.table);
        }
        owner.* = .{ .a = a, .adapter = self, .guard_tables = guard_tables.items, .arena = arena, .read = read, .cursors = try owned.alloc(catalog.Cursor, requests.len) };
        errdefer for (owner.cursors[0..owner.opened]) |cursor| cursor.close(cursor.ptr);
        owner.authority = .{ .server = self.server, .identity = self.identity, .context = self.context, .name = graph.graph.name, .record_id = graph.graph.incarnation, .index_catalogs = tables.items, .attribution_sink = self.index_attribution_sink, .attribution_allocator = owned, .tables = inputs, .writes = false, .read = &owner.read, .role_revision = role_revision };
        owner.authority.catalog_guard = .{ .ptr = owner, .call = GraphStatement.validateCatalog };
        const authority = &owner.authority;
        var client: cypher.rpc.Client = .{ .channel = authority.rpcChannel(), .incarnation = graph.graph.incarnation, .revision = graph.graph.revision, .row_filtered = try @import("../../graph_execution.zig").policedTables(owned, inputs) };
        if (self.range_reads) |observed| {
            const body = try std.json.Stringify.valueAlloc(owned, cypher.rpc.Request{ .operation = .observe_ranges, .graph_incarnation = graph.graph.incarnation, .graph_revision = graph.graph.revision }, .{});
            const bytes = try client.channel.call(client.channel.ptr, owned, body);
            const observations = try record_reader.parseFromSliceLeaky([]const @import("antfly_local_sources").storage_db_cypher_write_observation.Owner, owned, bytes, .{});
            for (tables.items) |table| {
                var proofs: std.ArrayList(@import("antfly_local_sources").api_range_read_guards.OwnerRangeProof) = .empty;
                for (observations) |observation| {
                    if (!std.mem.eql(u8, observation.table, table.physical_name)) continue;
                    if (observation.fence.table_id != table.id) return error.CatalogGenerationChanged;
                    try proofs.append(owned, .{ .fence = observation.fence, .proofs = observation.proofs });
                }
                if (proofs.items.len == 0) return error.SqlRangeTrackingRequired;
                if (self.staged) |staged| for (staged.tables) |old| {
                    if (!std.mem.eql(u8, staged.physicalName(old.table_name), table.physical_name)) continue;
                    if (old.schema_version != null and old.schema_version != table.schema_version) return error.CatalogGenerationChanged;
                    if (old.range_guards) |guards| {
                        var checked = try @import("antfly_local_sources").api_range_read_guards.merge(owned, guards.value, proofs.items);
                        checked.deinit();
                    }
                };
                const scope = table.scope orelse return error.InvalidSqlBackendResponse;
                const logical = try (system_catalog.Target{ .database = scope.database, .namespace = scope.namespace, .table = scope.name }).resourceNameAlloc(owned);
                try observed.observeRanges(self.server.alloc, logical, table.physical_name, table.schema_version, proofs.items);
            }
        }

        const graph_overlay = @import("graph_overlay.zig");
        var staged_rows: std.ArrayList(graph_overlay.Row) = .empty;
        var staged_effects: std.ArrayList(graph_overlay.Effects) = .empty;
        if (self.staged) |staged| for (staged.tables) |entry| {
            const physical = staged.physicalName(entry.table_name);
            if (entry.batch.graph_writes.len != 0 or entry.batch.graph_deletes.len != 0) try staged_effects.append(owned, .{ .table = physical, .writes = entry.batch.graph_writes, .deletes = entry.batch.graph_deletes });
            for (entry.batch.deletes) |key| try staged_rows.append(owned, .{ .identity = .{ .table = physical, .key = key }, .document_json = null });
            for (entry.batch.writes) |write| try staged_rows.append(owned, .{ .identity = .{ .table = physical, .key = write.key }, .document_json = write.value, .json_null_fields = write.json_null_fields });
        };
        // Cursor construction can eagerly execute a non-streaming graph plan.
        // Its internal RPCs share the same bounded guard as later page pulls.
        try authority.validateAuthority(true);
        authority.guarded_operation = true;
        defer authority.guarded_operation = false;
        for (requests, owner.cursors, 0..) |request, *out, request_index| {
            try self.verify(owned, request.table);
            const child: catalog.Cursor = if (request.table.graph) |binding| blk: {
                const graph_client = try owned.create(cypher.rpc.Client);
                // Graph identity is carried by each RPC client/request. Keep
                // the authority channel shared so every alias observes the
                // statement's operation boundary and completed guard time.
                graph_client.* = client;
                graph_client.incarnation = binding.graph.incarnation;
                graph_client.revision = binding.graph.revision;
                const parameters = parameter_rows[request_index];
                const needed = needed_rows[request_index];
                var changed = for (staged_rows.items) |row| {
                    if (graphReadsTable(binding.graph, needed, row.identity.table)) break true;
                } else false;
                for (staged_effects.items) |effects| if (graphReadsTable(binding.graph, needed, effects.table)) {
                    changed = true;
                };
                const graph_limits = @import("../../graph_execution.zig").limits(self.server);
                const overlay = try owned.create(graph_overlay.View);
                overlay.* = .{ .client = graph_client, .rows = staged_rows.items, .effects = staged_effects.items, .read_tables = needed, .limits = graph_limits };
                break :blk try catalog.graph_relation.Cursor.open(a, binding.*, if (changed) overlay.backend() else graph_client.backend(), parameters, request.request, graph_limits);
            } else blk: {
                var demanded = request.request;
                demanded.primary_order = true;
                const scan_request = try self.prepareScan(owned, request.table, demanded);
                const view = try owner.read.openSql(a, request.table.physical_name, scan_request.from, scan_request.to, scan_request.opts);
                errdefer view.deinit();
                const cursor = try a.create(ReadCursor);
                errdefer a.destroy(cursor);
                cursor.* = .{ .alloc = a, .adapter = self, .schema_version = request.table.schema_version, .origin_table_id = if (request.table.partition_route != null) request.table.id else null, .require_primary_digest = request.request.include_primary_digest, .view = view, .projection = try @import("antfly_local_sources").sql_document_row.Projection.init(a, request.table, request.request.fields) };
                var base_cursor: catalog.Cursor = .{ .ptr = cursor, .next = ReadCursor.next, .close = ReadCursor.close };
                if (self.staged) |staged| if (try @import("../session/session_overlay.zig").needsMerge(staged, request.table)) {
                    const row_filter = try http_server.resolveEffectiveRowFilterJson(owned, self.identity.*, request.table.physical_name);
                    base_cursor = try @import("../session/session_overlay.zig").openWithProjection(a, base_cursor, staged, request.table, demanded, row_filter, .{ .ptr = &client, .permits = projectGraphSqlRow });
                };
                break :blk base_cursor;
            };
            errdefer child.close(child.ptr);
            const wrapper = try a.create(GraphStatementCursor);
            wrapper.* = .{ .a = a, .adapter = self, .table = request.table, .child = child, .owner = owner };
            out.* = .{ .order_satisfied = child.order_satisfied, .ptr = wrapper, .next = GraphStatementCursor.next, .close = GraphStatementCursor.close, .count_rows = if (child.count_rows != null) GraphStatementCursor.countRows else null, .enable_weights = if (child.enable_weights != null) GraphStatementCursor.enableWeights else null, .enable_groups = if (child.enable_groups != null) GraphStatementCursor.enableGroups else null, .enable_aggregate_weights = if (child.enable_aggregate_weights != null) GraphStatementCursor.enableAggregateWeights else null };
            owner.opened += 1;
        }
        authority.guarded_operation = false;
        try authority.validateAuthority(true);
        // All allocations through the local arena must finish before its
        // final state moves into the statement owner.
        owner.arena = arena;
        return .{ .ptr = owner, .cursors = owner.cursors, .close = GraphStatement.close };
    }

    fn estimateScans(ptr: *anyopaque, alloc: std.mem.Allocator, requests: []const catalog.StatementScan) ![]const catalog.ScanEstimate {
        const self: *Adapter = @ptrCast(@alignCast(ptr));
        try self.context.ensureActive();
        if (requests.len > 64) return error.SqlProgramLimitExceeded;
        const result = try alloc.alloc(catalog.ScanEstimate, requests.len);
        errdefer alloc.free(result);
        @memset(result, .{});
        if (requests.len == 0) return result;
        // Reuse the bounded optimizer planning generation. This is status
        // metadata, never a native statement read or a row/search operation.
        const generation = (try self.server.source.acquireJoinPlanning(.{ .clock = .{ .deadline_ns = self.context.deadline_ns, .io = self.context.deadline_io }, .cancellation = self.context.cancellation })) orelse return result;
        defer generation.release();
        for (requests, result) |request, *estimate| {
            try self.context.ensureActive();
            if (request.table.managed_relational != null) continue;
            try self.verify(alloc, request.table);
            // Native status cannot price a lake inventory or a ranked search.
            if (request.table.external_base_source != null or request.request.search != null or request.request.graph != null) continue;
            const table = generation.tables.get(request.table.physical_name) orelse continue;
            if (!table.identity_ready or table.table_id != request.table.id) continue;
            estimate.* = .{
                .estimated_rows = if (table.stats.row_count_known) table.stats.row_count else null,
                .estimated_bytes = if (table.stats.size_bytes_known) table.stats.size_bytes else null,
            };
        }
        return result;
    }

    pub fn openStatement(ptr: *anyopaque, alloc: std.mem.Allocator, requests: []const catalog.StatementScan) anyerror!catalog.StatementRead {
        const self: *Adapter = @ptrCast(@alignCast(ptr));
        for (requests) |request| if (request.table.managed_relational != null) {
            return @import("managed_relation.zig").openStatement(self, alloc, requests);
        };
        if (try @import("private_relation.zig").openStatement(self, alloc, requests)) |read| return read;
        const has_family = for (requests) |request| {
            if (request.table.partition_family != null) break true;
        } else false;
        if (!has_family) return openPhysicalStatement(ptr, alloc, requests);
        for (requests) |request| if (request.table.partition_family != null) try self.verify(alloc, request.table);
        const fanout = @import("partition_scan.zig");
        const expansion = try fanout.expand(alloc, requests);
        const physical = if (expansion.physical.len == 0) null else openPhysicalStatement(ptr, alloc, expansion.physical) catch |err| {
            var failed = expansion;
            failed.deinit();
            return err;
        };
        for (requests) |request| if (request.table.partition_family != null) self.verify(alloc, request.table) catch |err| {
            if (physical) |read| read.close(read.ptr);
            var failed = expansion;
            failed.deinit();
            return err;
        };
        return fanout.compose(alloc, expansion, physical);
    }

    fn openPhysicalStatement(ptr: *anyopaque, alloc: std.mem.Allocator, requests: []const catalog.StatementScan) anyerror!catalog.StatementRead {
        const self: *Adapter = @ptrCast(@alignCast(ptr));
        // Retain ACCESS SHARE through the SQL transaction, including streamed
        // autocommit delivery. A preflight conflict probe cannot protect a
        // cursor against an ACCESS EXCLUSIVE grant admitted after its snapshot.
        if (self.context.sql_command_fence != null and (self.active_transaction != null or self.implicit_advisory != null)) for (requests) |request| {
            if (request.table.external_base_source == null and request.table.graph == null) try @import("../session/table_lock_execution.zig").table(self, alloc, request.table, .access_share, .block);
        };
        for (requests) |request| if (request.table.graph != null) return self.openGraphStatement(alloc, requests);
        if (try @import("graph_execution.zig").open(self, alloc, requests)) |read| return read;
        for (requests) |request| if (request.table.external_base_source != null) return self.openLakeStatement(alloc, requests);
        if (self.dynamic_snapshot != null) return self.openDynamicStatement(alloc, requests);
        if (requests.len == 0 or requests.len > 64) return error.SqlProgramLimitExceeded;
        const read_source = self.server.table_reads orelse return error.SqlStatementReadUnavailable;
        var scratch = std.heap.ArenaAllocator.init(alloc);
        defer scratch.deinit();
        const temporary = scratch.allocator();
        const scans = try temporary.alloc(@import("antfly_local_sources").api_table_read_source.RelationalStatementScan, requests.len);
        const overlay_staged = self.staged != null and self.staged.?.tables.len != 0;
        for (requests, scans) |request, *input| {
            var query_request = request.request;
            if (overlay_staged) query_request.primary_order = true;
            const scan_request = try self.prepareScan(temporary, request.table, query_request);
            input.* = .{ .table = request.table.physical_name, .from = scan_request.from, .to = scan_request.to, .opts = scan_request.opts };
        }
        const retained = try alloc.create(StatementRead);
        errdefer alloc.destroy(retained);
        const wrappers = try alloc.alloc(ReadCursor, requests.len);
        errdefer alloc.free(wrappers);
        var projected: usize = 0;
        errdefer for (wrappers[0..projected]) |*wrapper| {
            wrapper.retireStatistics();
            wrapper.projection.deinit(alloc);
        };
        for (requests, wrappers) |request, *wrapper| {
            wrapper.statistics_arena = null;
            wrapper.projection = try @import("antfly_local_sources").sql_document_row.Projection.init(alloc, request.table, request.request.fields);
            projected += 1;
        }
        const cursors = try alloc.alloc(catalog.Cursor, requests.len);
        errdefer alloc.free(cursors);
        self.statistics_reads_started = true;
        const native = read_source.openRelationalStatement(alloc, scans, .read_index) catch |err| blk: {
            if (@import("builtin").mode == .debug and err != error.SqlRangeTrackingRequired)
                std.log.warn("managed_read_failure stage=admission class={s}", .{@errorName(err)});
            if (err != error.SqlRangeTrackingRequired or self.range_reads == null) return physicalReadAdmissionError(self.context, err);
            const writes = self.server.table_writes orelse return error.SqlRangeTrackingRequired;
            // Activation is a replicated, idempotent capability transition.
            // Try native capture first: an already active table needs no new
            // Raft proposal or additional catalog/control round trip.
            var activated: std.StringHashMapUnmanaged(void) = .empty;
            for (requests) |request| {
                if ((try activated.getOrPut(temporary, request.table.physical_name)).found_existing) continue;
                try self.verify(temporary, request.table);
                _ = try self.activateRangeTracking(temporary, writes, request.table.physical_name, request.table.sql_persistence);
            }
            break :blk read_source.openRelationalStatement(alloc, scans, .read_index) catch |read_err| return physicalReadAdmissionError(self.context, read_err);
        };
        errdefer native.deinit();
        if (native.views.len != requests.len) return error.InvalidSqlBackendResponse;
        var wrapped: usize = 0;
        errdefer if (overlay_staged) for (cursors[0..wrapped]) |cursor| cursor.close(cursor.ptr);
        for (requests, native.views, wrappers, cursors) |request, view, *wrapper, *cursor| {
            try verifyReadProofs(request.table, request.request, view);
            try self.verify(temporary, request.table);
            if (self.range_reads) |observed| {
                const proofs = try native.rangeProofs(temporary, wrapped);
                if (proofs.len == 0) return error.InvalidSqlBackendResponse;
                if (request.request.index_equality != null) {
                    for (proofs) |owner| {
                        if (owner.proofs.len != 1 or owner.proofs[0].index == null) return error.InvalidSqlBackendResponse;
                    }
                }
                // Validate against every earlier statement before publishing
                // buffered output. Staged writes have not changed storage yet.
                if (self.staged) |staged| for (staged.tables) |old| {
                    if (!std.mem.eql(u8, staged.physicalName(old.table_name), request.table.physical_name)) continue;
                    if (old.schema_version != null and old.schema_version != request.table.schema_version) return error.CatalogGenerationChanged;
                    if (old.range_guards) |guards| {
                        var checked = try @import("antfly_local_sources").api_range_read_guards.merge(temporary, guards.value, proofs);
                        checked.deinit();
                    }
                };
                const scope = request.table.scope orelse return error.InvalidSqlBackendResponse;
                const logical = try (system_catalog.Target{ .database = scope.database, .namespace = scope.namespace, .table = scope.name }).resourceNameAlloc(temporary);
                try observed.bindWithPersistence(self.server.alloc, logical, request.table.physical_name, request.table.sql_persistence);
                try observed.observeRanges(self.server.alloc, logical, request.table.physical_name, request.table.schema_version, proofs);
                try @import("authorization_runtime.zig").retainObservedIntent(self, observed, request.table);
            }
            wrapper.* = .{ .alloc = alloc, .adapter = self, .schema_version = request.table.schema_version, .origin_table_id = if (request.table.partition_route != null) request.table.id else null, .require_primary_digest = request.request.include_primary_digest, .view = view, .projection = wrapper.projection };
            cursor.* = .{ .ptr = wrapper, .next = ReadCursor.next, .count_rows = ReadCursor.countRows, .next_columns = if (request.request.include_primary_digest) null else ReadCursor.nextColumns, .close = StatementRead.borrowedClose };
            wrapper.statistics_arena = try @import("../catalog/maintenance.zig").attachStatistics(self, alloc, request.table, cursor);
            if (if (overlay_staged) self.staged else null) |staged| {
                const row_filter = try @import("read_authority.zig").filter(temporary, request.table, self.identity.*);
                var ordered = request.request;
                ordered.primary_order = true;
                cursor.* = try self.openSessionOverlay(alloc, cursor.*, staged, request.table, ordered, row_filter);
            }
            wrapped += 1;
        }
        retained.* = .{ .alloc = alloc, .native = native, .wrappers = wrappers, .cursors = cursors, .overlays = overlay_staged };
        return .{ .ptr = retained, .cursors = cursors, .close = StatementRead.close };
    }

    fn scan(ptr: *anyopaque, alloc: std.mem.Allocator, table: catalog.Table, request: catalog.Scan) !catalog.Page {
        // SQL execution requires retained typed pages. Public HTTP/NDJSON
        // scans have no statement snapshot or native-cell ownership contract;
        // do not silently choose that transport when a provider lacks SQL.
        _ = ptr;
        _ = alloc;
        if (table.storage_mode == .document or request.include_primary_digest) return error.UnsupportedSqlExecution;
        return error.SqlStatementSnapshotRequired;
    }

    fn assignDocumentRevisions(ptr: *anyopaque, alloc: std.mem.Allocator, table: catalog.Table, input: []const catalog.Mutation, output: []?catalog.DocumentRevision) !void {
        const self: *Adapter = @ptrCast(@alignCast(ptr));
        try @import("../session/table_lock_execution.zig").documentRevisions(self, alloc, table, input, output);
    }

    fn prepareMutations(ptr: *anyopaque, alloc: std.mem.Allocator, table: catalog.Table, input: []const catalog.Mutation) ![]const catalog.Mutation {
        return prepareMutationsWithVisibility(ptr, alloc, table, input, true);
    }

    const MutationPreparation = struct {
        adapter: *Adapter,
        table: catalog.Table,
        view: ?@import("antfly_local_sources").api_table_read_source.RelationalReadView = null,
        filter: ?@import("antfly_local_sources").search_pattern_filter.PreparedPatternFilter = null,
        allocator: std.mem.Allocator,
        validator: ?@import("schema_cache.zig").Cache.ValidatorLease = null,
        candidate_input: bool = false,

        fn prepare(raw: *anyopaque, alloc: std.mem.Allocator, input: []const catalog.Mutation) ![]const catalog.Mutation {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.candidate_input) {
                self.candidate_input = false;
                return self.normalizeLocal(alloc, input, false);
            }
            if (self.validator == null and self.table.has_triggers) {
                self.validator = try self.adapter.server.sql_schema_cache.pinValidator(self.adapter.server.sqlPlanCacheIo(), self.allocator, self.table.schema_json);
                if (self.validator.?.validator().schema.version != self.table.schema_version) return error.CatalogGenerationChanged;
            }
            if (self.validator == null) for (self.table.columns) |column| {
                if (column.domain_view == null and column.sequence_default == null) continue;
                self.validator = try self.adapter.server.sql_schema_cache.pinValidator(self.adapter.server.sqlPlanCacheIo(), self.allocator, self.table.schema_json);
                if (self.validator.?.validator().schema.version != self.table.schema_version) return error.CatalogGenerationChanged;
                break;
            };
            if (self.validator == null) return self.normalize(alloc, input);
            // The shared typed preparation pipeline owns defaults, generated
            // expressions and row constraints. Complete one row before any
            // effect of the next; cached validators do not mean cached rows.
            const result = try alloc.alloc(catalog.Mutation, input.len);
            for (input, result) |mutation, *out| {
                const owned = try ownCandidate(alloc, mutation);
                const candidate = try self.normalizeLocal(alloc, &.{owned}, true);
                const normalized = try self.normalizeLocal(alloc, candidate, false);
                if (normalized.len != 1) return error.InvalidSqlBackendResponse;
                out.* = normalized[0];
            }
            return result;
        }
        fn candidates(raw: *anyopaque, alloc: std.mem.Allocator, input: []const catalog.Mutation) ![]const catalog.Mutation {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.table.schema_json.len == 0) return error.UnsupportedSqlExecution;
            if (self.validator == null) self.validator = try self.adapter.server.sql_schema_cache.pinValidator(self.adapter.server.sqlPlanCacheIo(), self.allocator, self.table.schema_json);
            if (self.validator.?.validator().schema.version != self.table.schema_version) return error.CatalogGenerationChanged;
            const owned = try alloc.dupe(catalog.Mutation, input);
            for (owned) |*mutation| mutation.* = try ownCandidate(alloc, mutation.*);
            const prepared = try self.normalizeLocal(alloc, owned, true);
            self.candidate_input = true;
            return prepared;
        }
        fn ownCandidate(alloc: std.mem.Allocator, mutation: catalog.Mutation) !catalog.Mutation {
            var owned = mutation;
            if (mutation.row) |row| {
                // Conflict and RETURNING guards may retain the input image.
                // Normalization can also change nested arrays and objects.
                const value = try @import("antfly_local_sources").sql_operators.cloneDatum(alloc, .json(row));
                if (value.value != .object) return error.InvalidSqlBackendResponse;
                owned.row = value.value;
            }
            return owned;
        }
        fn allocateSequence(raw: *anyopaque, alloc: std.mem.Allocator, scope: @import("antfly_local_sources").system_catalog_column_sequences.Scope, column: []const u8, binding: @import("antfly_local_sources").system_catalog_column_sequences.Binding) !i64 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (scope.table_id != self.table.id or scope.schema_version != self.table.schema_version or !std.mem.eql(u8, scope.storage_name, self.table.physical_name)) return error.CatalogGenerationChanged;
            return @import("sequence_execution.zig").allocateTableColumn(self.adapter, alloc, self.table, column, binding);
        }
        fn normalizeLocal(self: *@This(), alloc: std.mem.Allocator, input: []const catalog.Mutation, candidate: bool) ![]const catalog.Mutation {
            try self.adapter.context.ensureActive();
            const io = self.adapter.server.sharedApiIo() orelse return error.UnsupportedSqlExecution;
            const validator = self.validator.?.validator().forPreparation(.{ .io = io, .sequences = .{ .ptr = self, .allocate = allocateSequence }, .sequence_scope = .{ .table_id = self.table.id, .schema_version = self.table.schema_version, .storage_name = self.table.physical_name }, .transaction_start = if (self.adapter.context.sql_transaction_micros) |micros| .{ .micros = micros } else null });
            const result = try alloc.dupe(catalog.Mutation, input);
            const prepared_contract = if (!candidate) validator.preparedDomainContract() else null;
            const prepared_owner = if (prepared_contract) |contract| owner: {
                const owned = try alloc.create(@TypeOf(contract));
                owned.* = contract;
                break :owner owned;
            } else null;
            for (result) |*mutation| {
                if (mutation.predicate_only or (candidate and mutation.prepared_trigger != null)) continue;
                if (!candidate and self.table.has_triggers) {
                    if (try (self.adapter.command orelse return error.SqlTriggerCoordinationRequired).prepareTriggerRow(self.table, mutation)) {
                        mutation.trigger_suppressed = true;
                        mutation.predicate_only = true;
                        mutation.row = null;
                        continue;
                    }
                    if (mutation.row) |row| {
                        mutation.prepared_domain = prepared_owner;
                        if (self.filter) |*filter| if (!try filter.matchesJson(alloc, mutation.key, row)) return error.Forbidden;
                    }
                    continue;
                }
                if (mutation.row) |*row| {
                    const row_validator = validator.forDomainAdmission(mutation.domain_admission);
                    mutation.prepared_domain = null;
                    if (!candidate and self.table.storage_mode == .document) for (self.table.columns) |column| {
                        if (!column.document_null_is_absent) continue;
                        const value = if (column.document_path.len != 0) @import("antfly_local_sources").sql_document_path.get(row.*, column.document_path) else row.object.get(column.path);
                        if (value == null or value.? != .null) continue;
                        const explicit = for (mutation.json_null_fields) |field| {
                            if (std.mem.eql(u8, column.path, field)) break true;
                        } else false;
                        if (!explicit) try column.assignStorageValue(alloc, &row.object, .null, true);
                    };
                    const nulls = if (candidate) try row_validator.prepareCandidateValueWithNulls(alloc, row, mutation.json_null_fields) else try row_validator.prepareSelectedValueWithNulls(alloc, row, mutation.json_null_fields);
                    mutation.json_null_fields = nulls.fields;
                    if (!candidate) mutation.prepared_domain = prepared_owner;
                    if (!candidate) if (self.filter) |*filter| if (!try filter.matchesJson(alloc, mutation.key, row.*)) return error.Forbidden;
                }
            }
            return result;
        }
        fn normalize(self: *@This(), alloc: std.mem.Allocator, input: []const catalog.Mutation) ![]const catalog.Mutation {
            const images = @import("antfly_local_sources").sql_mutation_images;
            const writes = try images.writes(db_types.BatchWrite, alloc, input);
            if (writes.len == 0) return input;
            const normalized = (self.view orelse return error.InvalidSqlBackendResponse).normalize(alloc, writes) catch |err| return statementReadAdmissionError(self.adapter.context, err);
            const result = try images.merge(alloc, input, normalized);
            if (self.filter) |*filter| for (result) |mutation| if (mutation.row) |row| {
                if (!try filter.matchesJson(alloc, mutation.key, row)) return error.Forbidden;
            };
            return result;
        }
        fn finish(raw: *anyopaque, alloc: std.mem.Allocator) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try self.adapter.verify(alloc, self.table);
        }
        fn close(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.validator) |*validator| validator.deinit();
            if (self.view) |view| view.deinit();
            if (self.filter) |*filter| filter.deinit();
            self.allocator.destroy(self);
        }
    };

    // The document dispatcher has no general SQL transaction or session.
    // Normalize RETURNING images with the pinned schema. The data owner
    // still verifies every statement intent and both row policy images.
    pub fn prepareTenantMutations(self: *Adapter, alloc: std.mem.Allocator, table: catalog.Table, input: []const catalog.Mutation) ![]const catalog.Mutation {
        if (table.has_triggers or table.read_authority != null or self.tenant_policies == null) return error.Forbidden;
        for (table.columns) |column| if (column.sequence_default != null) return error.Forbidden;
        try self.verify(alloc, table);
        try self.requireUnprotectedMutation(alloc, table);
        var preparation: MutationPreparation = .{ .adapter = self, .table = table, .allocator = alloc };
        preparation.validator = try self.server.sql_schema_cache.pinValidator(self.server.sqlPlanCacheIo(), alloc, table.schema_json);
        defer preparation.validator.?.deinit();
        if (preparation.validator.?.validator().schema.version != table.schema_version) return error.CatalogGenerationChanged;
        return preparation.normalizeLocal(alloc, input, false);
    }

    fn openMutationPreparation(ptr: *anyopaque, alloc: std.mem.Allocator, table: catalog.Table, key: []const u8, require_visible: bool) !catalog.MutationPreparation {
        return openMutationPreparationWithVisibility(ptr, alloc, table, key, require_visible);
    }
    fn openMutationPreparationWithVisibility(ptr: *anyopaque, alloc: std.mem.Allocator, table: catalog.Table, key: []const u8, require_visible: bool) !catalog.MutationPreparation {
        if (table.read_authority != null) return error.Forbidden;
        const self: *Adapter = @ptrCast(@alignCast(ptr));
        try self.verify(alloc, table);
        try self.requireUnprotectedMutation(alloc, table);
        if (table.private_generation != null) {
            const owner = try alloc.create(MutationPreparation);
            errdefer alloc.destroy(owner);
            owner.* = .{ .adapter = self, .table = table, .allocator = alloc };
            owner.validator = try self.server.sql_schema_cache.pinValidator(self.server.sqlPlanCacheIo(), alloc, table.schema_json);
            errdefer owner.validator.?.deinit();
            if (owner.validator.?.validator().schema.version != table.schema_version) return error.CatalogGenerationChanged;
            if (try @import("read_authority.zig").filter(alloc, table, self.identity.*)) |filter| {
                defer alloc.free(filter);
                owner.filter = try @import("antfly_local_sources").search_pattern_filter.PreparedPatternFilter.init(alloc, filter);
            }
            return .{ .ptr = owner, .candidates = MutationPreparation.candidates, .prepare = MutationPreparation.prepare, .finish = MutationPreparation.finish, .close = MutationPreparation.close };
        }
        const source = self.server.table_reads orelse return error.UnsupportedSqlExecution;
        if (source.route_fence != null or source.vtable.open_relational_read == null) return error.UnsupportedSqlExecution;
        const upper = try pointUpperBound(alloc, key);
        const scope = table.scope orelse return error.InvalidSqlBackendResponse;
        const policy_proof = try self.normalizationProof(alloc, table);
        defer if (self.policy_proofs == null) if (policy_proof) |proof| alloc.free(proof);
        const mandatory_filter = try http_server.resolveEffectiveRowFilterJson(alloc, self.identity.*, table.physical_name);
        defer if (mandatory_filter) |filter| alloc.free(filter);
        const owner = try alloc.create(MutationPreparation);
        errdefer alloc.destroy(owner);
        self.statistics_reads_started = true;
        const view = (source.openRelationalRead(alloc, table.physical_name, key, upper, .{
            .limit = 1,
            .inclusive_from = true,
            .exclusive_to = true,
            .relational_query = .{ .fields = &.{}, .schema_version = table.schema_version, .require_normalized_visibility = require_visible, .normalization_transaction_micros = self.context.sql_transaction_micros },
            .relation_owner_minter = try @import("../catalog/relation_lifetimes.zig").ownerMinterForRelation(self.server, self.context, table.sql_persistence),
            .row_policy_principal_proof = policy_proof orelse "",
            .row_policy_database = if (policy_proof != null) scope.database else "",
            .filter_query_json = mandatory_filter orelse "",
            .execution_deadline_ns = (try self.context.platformDeadline()).deadline_ns,
            .cancellation = self.context.cancellation,
        }, .read_index) catch |read_err| return physicalReadAdmissionError(self.context, read_err)) orelse return error.SqlStatementReadUnavailable;
        errdefer view.deinit();
        owner.* = .{ .adapter = self, .table = table, .view = view, .allocator = alloc };
        if (mandatory_filter) |json| {
            owner.filter = try @import("antfly_local_sources").search_pattern_filter.PreparedPatternFilter.init(alloc, json);
        }
        return .{ .ptr = owner, .candidates = MutationPreparation.candidates, .prepare = MutationPreparation.prepare, .finish = MutationPreparation.finish, .close = MutationPreparation.close };
    }
    fn prepareMutationsWithVisibility(ptr: *anyopaque, alloc: std.mem.Allocator, table: catalog.Table, input: []const catalog.Mutation, require_visible: bool) ![]const catalog.Mutation {
        const self: *Adapter = @ptrCast(@alignCast(ptr));
        try self.requireUnprotectedMutation(alloc, table);
        const key = for (input) |mutation| {
            if (mutation.row != null or (table.has_triggers and !mutation.predicate_only)) break mutation.key;
        } else return input;
        const preparation = try openMutationPreparationWithVisibility(ptr, alloc, table, key, require_visible);
        defer preparation.close(preparation.ptr);
        const result = try preparation.prepare(preparation.ptr, alloc, input);
        try preparation.finish(preparation.ptr, alloc);
        return result;
    }

    fn beginCommand(raw: *anyopaque, a: std.mem.Allocator) !catalog.Backend.StatementMutations {
        const self: *Adapter = @ptrCast(@alignCast(raw));
        if (self.command != null or self.active_transaction == null or self.range_reads == null) return error.SqlStatementSnapshotRequired;
        const owner = try a.create(StatementCommand);
        owner.* = .{ .adapter = self, .alloc = a, .journal = .init(a) };
        self.command = owner;
        return .{ .ptr = owner, .bind = StatementCommand.bind, .set_scope = StatementCommand.setTriggerScope, .begin_step = StatementCommand.beginTriggerStep, .end_step = StatementCommand.endTriggerStep, .finish = StatementCommand.finish, .abort = StatementCommand.abort };
    }

    fn mutate(ptr: *anyopaque, alloc: std.mem.Allocator, scratch: std.mem.Allocator, table: catalog.Table, input: []const catalog.Mutation) !catalog.MutationOutcome {
        return mutateInternal(ptr, alloc, scratch, table, input, false);
    }

    fn mutatePrepared(ptr: *anyopaque, alloc: std.mem.Allocator, scratch: std.mem.Allocator, table: catalog.Table, input: []const catalog.Mutation) !catalog.MutationOutcome {
        return mutateInternal(ptr, alloc, scratch, table, input, true);
    }

    fn insertPartitions(self: *Adapter, alloc: std.mem.Allocator, scratch: std.mem.Allocator, parent: catalog.Table, input: []const catalog.Mutation) anyerror!catalog.MutationOutcome {
        if (self.server.cfg.auth_enabled or parent.has_triggers or parent.has_incoming_foreign_keys or self.copy_input)
            return error.UnsupportedSqlExecution;
        try self.verify(alloc, parent);
        if (try @import("read_authority.zig").filter(alloc, parent, self.identity.*)) |filter| {
            alloc.free(filter);
            return error.RowPolicyMutationUnsupported;
        }
        const family = parent.partition_family orelse return error.PartitionCatalogChanged;
        try family.validate();
        const partition = @import("antfly_local_sources").system_catalog_table_partitions;
        var region = std.heap.ArenaAllocator.init(scratch);
        defer region.deinit();
        const a = region.allocator();
        const groups = try a.alloc(std.ArrayList(catalog.Mutation), family.leaves.len);
        @memset(groups, .empty);
        var populated: usize = 0;
        for (input) |mutation| {
            if (mutation.expected_version != 0 or !mutation.unique_absence or mutation.predicate_only or mutation.previous != null or mutation.conflict_guard != null)
                return error.UnsupportedSqlExecution;
            const row = mutation.row orelse return error.UnsupportedSqlExecution;
            if (row != .object) return error.InvalidSqlBackendResponse;
            const raw = row.object.get(family.descriptor.key_name);
            const key = if (raw) |value| if (value == .null) null else try partition.timestampKey(value) else null;
            const destination = try family.descriptor.routeIndexValidated(key);
            if (groups[destination].items.len == 0) populated += 1;
            try groups[destination].append(a, mutation);
        }
        // Multiple physical effects must share the parent command journal.
        if (populated > 1 and self.command == null) return error.SqlStatementSnapshotRequired;
        for (family.leaves, groups) |binding, group| {
            if (group.items.len == 0) continue;
            var leaf = binding;
            leaf.partition_route = null;
            leaf.partition_parent = null;
            leaf.partition_guard = null;
            const outcome = try mutateInternal(self, alloc, scratch, leaf, group.items, false);
            if (outcome != .committed) return outcome;
        }
        return .committed;
    }

    fn mutateInternal(ptr: *anyopaque, alloc: std.mem.Allocator, scratch: std.mem.Allocator, table: catalog.Table, raw_input: []const catalog.Mutation, already_prepared: bool) !catalog.MutationOutcome {
        if (table.materialized_view_id != null) return error.MaterializedViewReadOnly;
        if (table.read_authority != null) return error.Forbidden;
        const self: *Adapter = @ptrCast(@alignCast(ptr));
        if (table.managed_relational != null) {
            if (already_prepared) return error.UnsupportedSqlExecution;
            return @import("managed_relation.zig").mutatePoint(self, alloc, table, raw_input);
        }
        if (table.partition_family != null) return self.insertPartitions(alloc, scratch, table, raw_input);
        if (raw_input.len != 0) self.noteTransactionalEffect();
        try self.verify(alloc, table);
        try self.requireUnprotectedMutation(alloc, table);
        // Normalize final images before enforcing ingress row filters, even
        // for relational INSERTs without RETURNING. Unfiltered ordinary rows
        // retain their single native commit preparation. Volatile defaults
        // must observe this SQL transaction's captured time.
        const omitted_default = if (already_prepared) false else missing: {
            for (table.columns) |column| if (column.clock_defaulted or column.sequence_default != null) {
                for (raw_input) |mutation| if (mutation.row) |row| {
                    if (row != .object) return error.InvalidSqlBackendResponse;
                    if (!row.object.contains(column.path)) break :missing true;
                };
            };
            break :missing false;
        };
        const domain_preparation = for (table.columns) |column| {
            if (column.domain_view != null) break true;
        } else false;
        const prepared_here = !already_prepared and (table.private_generation != null or table.has_triggers or domain_preparation or omitted_default or http_server.hasEffectiveRowFilter(self.identity.*, table.physical_name));
        const normalized_input = if (prepared_here) try prepareMutationsWithVisibility(ptr, alloc, table, raw_input, false) else raw_input;
        const input: []const catalog.Mutation = if (table.has_triggers) selected: {
            const command = self.command orelse return error.SqlTriggerCoordinationRequired;
            const broker = command.trigger_broker orelse return error.SqlTriggerCoordinationRequired;
            var selected: std.ArrayList(catalog.Mutation) = .empty;
            for (normalized_input) |mutation| {
                if (mutation.trigger_suppressed) continue;
                try broker.selectSql(table, mutation);
                try selected.append(alloc, mutation);
            }
            break :selected try selected.toOwnedSlice(alloc);
        } else normalized_input;
        if (!table.has_triggers and (table.has_incoming_foreign_keys or (table.trigger_functions_active and table.incoming_foreign_keys == null))) {
            const command = self.command orelse return error.SqlTriggerCoordinationRequired;
            const broker = command.trigger_broker orelse return error.SqlTriggerCoordinationRequired;
            const ordinal = command.trigger_scope orelse return error.SqlTriggerCoordinationRequired;
            const updated = command.trigger_step_columns.get(ordinal.*) orelse return error.SqlTriggerCoordinationRequired;
            for (input) |mutation| try broker.observeSql(table, mutation, updated);
        }

        const guards = try conflictGuards(alloc, input);
        if (self.active_transaction) |id| {
            const txn = @import("../../transactions.zig");
            var writes: std.ArrayList(db_types.BatchWrite) = .empty;
            var deletes: std.ArrayList([]const u8) = .empty;
            const predicates = try alloc.alloc(db_types.TransactionVersionPredicate, input.len);
            for (input, predicates) |mutation, *predicate| {
                predicate.* = .{ .key = mutation.key, .expected_version = mutation.expected_version, .expected_content_digest = mutation.expected_content_digest, .expected_mutation_revision = mutation.expected_mutation_revision, .unique_absence = mutation.unique_absence, .row_policy_requirement = mutation.row_policy_requirement };
                if (mutation.predicate_only) continue;
                if (mutation.unique_absence and mutation.expected_version == 0) if (self.staged) |staged| for (staged.tables) |existing| {
                    if (!std.mem.eql(u8, staged.physicalName(existing.table_name), table.physical_name)) continue;
                    for (existing.batch.writes) |write| if (std.mem.eql(u8, write.key, mutation.key)) return error.UniqueConstraintViolation;
                    for (existing.batch.deletes) |deleted| if (std.mem.eql(u8, deleted, mutation.key)) {
                        for (existing.predicates.items) |observed| if (std.mem.eql(u8, observed.key, mutation.key)) {
                            predicate.expected_version = observed.expected_version;
                            // Reinsert after a staged DELETE checks the original
                            // row version, rather than absence in durable storage.
                            if (observed.expected_version != 0) predicate.unique_absence = false;
                            break;
                        };
                        break;
                    };
                };
                if (mutation.row) |row| {
                    try writes.append(alloc, .{ .key = mutation.key, .value = try std.json.Stringify.valueAlloc(alloc, row, .{}), .json_null_fields = if (table.storage_mode == .document) &.{} else mutation.json_null_fields, .prepared_domain = mutation.prepared_domain });
                } else try deletes.append(alloc, mutation.key);
            }
            // Document mutations always cross preparation in the executor;
            // their physical JSON already encodes SQL-NULL-as-absence. Do not
            // interpret the stripped native metadata a second time.
            const normalized = if (!already_prepared and !prepared_here and writes.items.len != 0 and table.storage_mode == .relational) blk: {
                const source = self.server.table_reads orelse return error.UnsupportedSqlExecution;
                if (source.route_fence != null or source.vtable.open_relational_read == null) return error.UnsupportedSqlExecution;
                const scope = table.scope orelse return error.InvalidSqlBackendResponse;
                const policy_proof = try self.normalizationProof(alloc, table);
                const first_key = writes.items[0].key;
                const upper = try pointUpperBound(alloc, first_key);
                self.statistics_reads_started = true;
                const view = (source.openRelationalRead(alloc, table.physical_name, first_key, upper, .{
                    .limit = 1,
                    .inclusive_from = true,
                    .exclusive_to = true,
                    .relational_query = .{ .fields = &.{}, .schema_version = table.schema_version, .normalization_transaction_micros = self.context.sql_transaction_micros },
                    .relation_owner_minter = try @import("../catalog/relation_lifetimes.zig").ownerMinterForRelation(self.server, self.context, table.sql_persistence),
                    .row_policy_principal_proof = policy_proof orelse "",
                    .row_policy_database = if (policy_proof != null) scope.database else "",
                    .execution_deadline_ns = (try self.context.platformDeadline()).deadline_ns,
                    .cancellation = self.context.cancellation,
                }, .read_index) catch |read_err| return physicalReadAdmissionError(self.context, read_err)) orelse return error.SqlStatementReadUnavailable;
                defer view.deinit();
                try self.verify(alloc, table);
                break :blk view.normalize(alloc, writes.items) catch |err| return statementReadAdmissionError(self.context, err);
            } else writes.items;
            const scope = table.scope orelse return error.InvalidSqlBackendResponse;
            const logical = try (system_catalog.Target{ .database = scope.database, .namespace = scope.namespace, .table = scope.name }).resourceNameAlloc(alloc);
            var tables = [_]txn.TableCommitRequest{.{ .sql_authorization = try @import("authorization_runtime.zig").transactionIntent(self, table), .table_name = @constCast(logical), .schema_version = if (table.storage_mode == .document) table.schema_version else null, .relational_schema_version = if (table.storage_mode == .relational) table.schema_version else null, .batch = .{ .writes = normalized, .deletes = deletes.items }, .predicates = .{ .items = predicates, .capacity = predicates.len, .pointer_stability = .{} } }};
            defer if (tables[0].conflict_guards) |*owned| owned.deinit();
            defer if (tables[0].document_revisions) |*held| held.deinit();
            if (table.storage_mode == .document) {
                var revisions = try @import("document_revision_custody.zig").fromMutations(alloc, input);
                defer revisions.deinit();
                if (revisions.value.len != 0) try tables[0].mergeDocumentRevisions(alloc, revisions.value);
            }
            if (guards) |value| try tables[0].mergeConflictGuards(alloc, value);
            var bindings = [_]txn.CatalogBinding{.{ .logical = logical, .physical = table.physical_name, .sql_persistence = table.sql_persistence }};
            var statement = txn.OwnedTransactionCommitRequest{ .bound_catalog_incarnation = self.context.bound_catalog_incarnation, .tables = &tables, .catalog_bindings = .{ .items = &bindings, .capacity = 1, .pointer_stability = .{} } };
            defer statement.frozen_births.deinit(alloc);
            const frozen_origin = self.copy_freeze_origin orelse if (self.copy_freeze_requested)
                try @import("private_relation.zig").freezeOrigin(self, alloc, table, id)
            else
                null;
            if (frozen_origin) |origin| {
                const private = table.private_generation orelse return error.CatalogGenerationChanged;
                if (!self.copy_input or !std.mem.eql(u8, &private.transaction, &origin.transaction) or
                    !std.mem.eql(u8, &private.nonce, &origin.nonce) or table.schema_version != origin.schema_version)
                    return error.CatalogGenerationChanged;
                const Row = @import("../copy/frozen_births.zig").Row;
                const births = try alloc.alloc(Row, normalized.len);
                defer alloc.free(births);
                if (input.len != births.len or deletes.items.len != 0) return error.InvalidSqlBackendResponse;
                for (normalized, input, births) |write, mutation, *birth| {
                    if (!mutation.unique_absence or mutation.predicate_only or mutation.row == null or !std.mem.eql(u8, write.key, mutation.key))
                        return error.InvalidSqlBackendResponse;
                    birth.* = .{ .key = write.key, .document = write.value, .json_null_fields = write.json_null_fields };
                }
                try statement.frozen_births.append(alloc, origin, births);
            }
            var authorization = try @import("authorization_runtime.zig").TransactionScope.init(self.server, self.identity.*, self.context, alloc, statement);
            defer if (authorization) |*authority_owner| authority_owner.deinit();
            // Private authority is the session declaration checked by verify,
            // since a published-resource lookup cannot resolve its incarnation.
            if (table.private_generation == null and !(try self.server.transactionRequestAuthorizedWithSql(self.identity.*, statement, if (authorization) |*authority_scope| authority_scope else null))) return error.Forbidden;
            if (self.command) |command| {
                try command.noteTarget(table);
                try command.journal.append(&statement);
                // Admission borrows the journal's owned postimages, never the
                // per-row serialization arena. FK actions remain end-of-command.
                const admitted_event = &command.journal.events.items[command.journal.events.items.len - 1];
                const event = try admitted_event.distributedTables(alloc);
                defer event.deinit();
                if (table.private_generation == null) try (try command.uniqueOwner()).admitPrepared(event.tables);
                return .committed;
            }
            _ = (try self.server.txn_sessions.stageValidated(self.server.alloc, self.admitted_mutation orelse return error.SqlTransactionNotActive, &statement, .{ .ptr = self, .validate = validateStaged })) orelse return error.SqlTransactionNotActive;
            self.ranges_staged = true;
            self.outcome_transaction_id = std.fmt.bytesToHex(id, .lower);
            return .committed;
        }
        var writes: std.ArrayList(db_types.BatchWrite) = .empty;
        var deletes: std.ArrayList([]const u8) = .empty;
        const predicates = try alloc.alloc(db_types.TransactionVersionPredicate, input.len);
        for (input, predicates) |mutation, *predicate| {
            predicate.* = .{ .key = mutation.key, .expected_version = mutation.expected_version, .expected_content_digest = mutation.expected_content_digest, .expected_mutation_revision = mutation.expected_mutation_revision, .unique_absence = mutation.unique_absence, .row_policy_requirement = mutation.row_policy_requirement };
            if (mutation.predicate_only) continue;
            if (mutation.row) |row| {
                try writes.append(alloc, .{ .key = mutation.key, .value = try std.json.Stringify.valueAlloc(alloc, row, .{}), .json_null_fields = if (table.storage_mode == .document) &.{} else mutation.json_null_fields, .prepared_domain = mutation.prepared_domain });
            } else try deletes.append(alloc, mutation.key);
        }
        var sql_write_scope: ?@import("authorization_runtime.zig").WriteScope = if (table.sql_access != null) try @import("authorization_runtime.zig").WriteScope.init(self, alloc, table) else null;
        defer if (sql_write_scope) |*authority_owner| authority_owner.deinit();
        const commit_context = if (sql_write_scope) |*scope| scope.context() else self.context;
        var response = @import("../../public_table_http.zig").handleNativeTableBatch(scratch, table.physical_name, .{ .sync_level = try setting_catalog.mutationSyncLevel(self.setting_overlay), .schema_version = if (table.storage_mode == .document) table.schema_version else null, .relational_schema_version = if (table.storage_mode == .relational) table.schema_version else null, .writes = writes.items, .deletes = deletes.items, .predicates = predicates, .integrity_commands = if (guards) |value| value.commands else &.{}, .relational_integrity_generation_set = if (guards) |value| value.generation_set else null }, self.server.tableApi(commit_context)) catch |err| {
            std.log.debug("native SQL write failed without a receipt err={s}", .{@errorName(err)});
            return error.SqlMutationOutcomeUnknown;
        };
        defer response.deinit(scratch);
        self.outcome_transaction_id = mutationTransactionId(response.body);
        if (response.status == 200 or response.status == 201) return .committed;
        if (response.status == 202) return try committedMutationOutcome(response.body);
        // Preserve ambiguity: a transport/API failure after native admission
        // is never converted into a retryable, definitely-aborted SQL result.
        const failure = classifyMutationFailure(response.status, response.body);
        self.outcome_transaction_id = failure.transaction_id;
        if (failure.err == error.SqlMutationOutcomeUnknown)
            std.log.debug("native SQL write outcome unknown status={d} has_transaction_id={}", .{ response.status, failure.transaction_id != null });
        return failure.err;
    }

    fn validateStaged(ptr: *anyopaque, alloc: std.mem.Allocator, previous: ?*const @import("../../transactions.zig").OwnedTransactionCommitRequest, candidate: *@import("../../transactions.zig").OwnedTransactionCommitRequest, statement: *const @import("../../transactions.zig").OwnedTransactionCommitRequest) !void {
        const self: *Adapter = @ptrCast(@alignCast(ptr));
        // Persist read dependencies and writes in the same durable session CAS.
        // A failed second staging operation must never leave unfenced writes.
        if (self.range_reads) |guards| try candidate.retainRangeGuards(alloc, guards);
        try @import("../../transactions.zig").SessionRegistry.normalizeSqlStage(ptr, alloc, previous, candidate, statement);
        var authorization = try @import("authorization_runtime.zig").TransactionScope.init(self.server, self.identity.*, self.context, alloc, candidate.*);
        defer if (authorization) |*authority_owner| authority_owner.deinit();
        var request = if (authorization) |*scope| scope.context() else self.context;
        for (candidate.catalog_bindings.items) |binding| if (try @import("../catalog/relation_lifetimes.zig").ownerMinterForRelation(self.server, request, binding.sql_persistence)) |minter| {
            request.sql_relation_owner_minter = minter;
        };
        if (self.command) |command| {
            if (command.trigger_broker) |broker| request = broker.attachSql(request);
            try @import("../../relational_session_statement.zig").validateWithGenerations(self.server, alloc, previous, candidate, statement, command.event_view orelse return error.InvalidTransactionCommitRequest, request, self.active_catalog_generations);
            if (command.trigger_broker) |broker| {
                const statement_tables = try broker.statementTables(alloc);
                defer alloc.free(statement_tables);
                try @import("../../relational_session_statement.zig").enlistStatementTables(alloc, candidate, statement_tables);
                const physical = try candidate.distributedTables(alloc);
                defer physical.deinit();
                try broker.bindPhysicalPredicates(physical.tables);
                try broker.finish();
                var receipt_arena = std.heap.ArenaAllocator.init(alloc);
                defer receipt_arena.deinit();
                for (try broker.receipts(receipt_arena.allocator())) |receipt| {
                    const entry = broker.entries.get(receipt.program.table.id) orelse return error.InvalidSqlTriggerManifest;
                    const target = for (candidate.tables) |*table| {
                        if (std.mem.eql(u8, candidate.physicalName(table.table_name), entry.binding.physical_name)) break table;
                    } else return error.InvalidSqlTriggerManifest;
                    try target.mergeTriggerReceipts(alloc, &.{receipt});
                }
            }
        } else try @import("../../relational_session_statement.zig").validateWithGenerations(self.server, alloc, previous, candidate, statement, &.{}, request, self.active_catalog_generations);
        try self.completeDocumentRevisions(alloc, candidate);
    }

    /// Integrity actions may add rows after the SQL RETURNING images were
    /// prepared. Reserve only those additional keys, without evaluating their
    /// defaults/triggers or decoding their prepared payloads a second time.
    fn completeDocumentRevisions(self: *Adapter, alloc: std.mem.Allocator, candidate: *@import("../../transactions.zig").OwnedTransactionCommitRequest) !void {
        const custody = @import("document_revision_custody.zig");
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const a = arena.allocator();
        for (candidate.tables) |*entry| {
            const held = entry.document_revisions orelse continue;
            const physical = candidate.physicalName(entry.table_name);
            var missing: std.ArrayList(catalog.Mutation) = .empty;
            var predicates: std.StringHashMapUnmanaged(db_types.TransactionVersionPredicate) = .empty;
            for (entry.predicates.items) |predicate| try predicates.put(a, predicate.key, predicate);
            for (entry.batch.writes) |write| {
                if (custody.lookup(held.value, write.key) != null) continue;
                const fence = predicates.get(write.key) orelse return error.InvalidTransactionCommitRequest;
                try missing.append(a, .{ .key = write.key, .expected_version = fence.expected_version, .expected_content_digest = fence.expected_content_digest, .expected_mutation_revision = fence.expected_mutation_revision, .unique_absence = fence.unique_absence, .row = null });
            }
            for (entry.batch.deletes) |key| {
                if (custody.lookup(held.value, key) != null) continue;
                const fence = predicates.get(key) orelse return error.InvalidTransactionCommitRequest;
                try missing.append(a, .{ .key = key, .expected_version = fence.expected_version, .expected_content_digest = fence.expected_content_digest, .expected_mutation_revision = fence.expected_mutation_revision, .unique_absence = fence.unique_absence, .row = null });
            }
            if (missing.items.len == 0) continue;
            const command = self.command orelse return error.InvalidTransactionCommitRequest;
            const target = command.targets.get(physical) orelse return error.RowPolicyCatalogChanged;
            const assignments = try a.alloc(?catalog.DocumentRevision, missing.items.len);
            @memset(assignments, null);
            try @import("../session/table_lock_execution.zig").documentRevisions(self, a, target, missing.items, assignments);
            for (missing.items, assignments) |*mutation, assignment| mutation.document_revision = assignment orelse return error.InvalidSqlBackendResponse;
            var extra = try custody.fromMutations(a, missing.items);
            defer extra.deinit();
            try entry.mergeDocumentRevisions(alloc, extra.value);
        }
    }
};

fn scanPermissionsAllow(permissions: []const @import("../../../usermgr/mod.zig").Permission, table: catalog.Table) bool {
    return switch (table.row_policy_purpose) {
        .ordinary => http_server.permissionsAllow(permissions, .table, table.physical_name, .read),
        .update, .delete => http_server.permissionsAllow(permissions, .table, table.physical_name, .write),
        .update_select, .delete_select => http_server.permissionsAllow(permissions, .table, table.physical_name, .write) and http_server.permissionsAllow(permissions, .table, table.physical_name, .read),
        // Private normalization and integrity observation never emit SQL rows.
        .normalize, .normalize_select, .integrity, .sql_write, .tenant_sql_v1 => false,
    };
}

test "SQL scan permissions preserve write-only commands without granting read authority" {
    const usermgr = @import("../../../usermgr/mod.zig");
    const a = std.testing.allocator;
    var read = try usermgr.Permission.initOwned(a, .table, "docs", .read);
    defer read.deinit(a);
    var write = try usermgr.Permission.initOwned(a, .table, "docs", .write);
    defer write.deinit(a);
    var admin = try usermgr.Permission.initOwned(a, .table, "*", .admin);
    defer admin.deinit(a);
    var table: catalog.Table = .{ .id = 7, .physical_name = "docs", .schema_version = 1, .columns = &.{} };
    const Purpose = @import("../../../usermgr/mod.zig").row_policy_authority.Purpose;
    for (std.enums.values(Purpose)) |purpose| {
        table.row_policy_purpose = purpose;
        const selects = purpose == .ordinary;
        const writes = purpose == .update or purpose == .delete;
        const both = purpose == .update_select or purpose == .delete_select;
        try std.testing.expectEqual(selects, scanPermissionsAllow(&.{read}, table));
        try std.testing.expectEqual(writes, scanPermissionsAllow(&.{write}, table));
        try std.testing.expectEqual(selects or writes or both, scanPermissionsAllow(&.{ read, write }, table));
        try std.testing.expectEqual(selects or writes or both, scanPermissionsAllow(&.{admin}, table));
        try std.testing.expect(!scanPermissionsAllow(&.{}, table));
    }
}

pub fn sqlState(err: anyerror) []const u8 {
    return diagnostic(err).code;
}

pub const diagnostic = @import("antfly_local_sources").sql_errors.describe;
pub const diagnosticMessage = @import("antfly_local_sources").sql_errors.message;

const MutationFailure = struct { err: anyerror, transaction_id: ?[32]u8 = null };

fn mutationTransactionId(body: []const u8) ?[32]u8 {
    var storage: [2048]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&storage);
    const Receipt = struct { transaction_id: ?[]const u8 = null };
    var parsed = record_reader.parseFromSlice(Receipt, fixed.allocator(), body, .{ .ignore_unknown_fields = true, .allocate = .alloc_if_needed }) catch return null;
    defer parsed.deinit();
    return copyTransactionId(parsed.value.transaction_id);
}

fn copyTransactionId(value: ?[]const u8) ?[32]u8 {
    const id = value orelse return null;
    if (id.len != 32) return null;
    for (id) |byte| if (!std.ascii.isHex(byte)) return null;
    var owned: [32]u8 = undefined;
    @memcpy(&owned, id);
    return owned;
}

fn pointUpperBound(alloc: std.mem.Allocator, key: []const u8) ![]u8 {
    return std.mem.concat(alloc, u8, &.{ key, &.{0} });
}

fn committedMutationOutcome(body: []const u8) !catalog.MutationOutcome {
    var storage: [2048]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&storage);
    const Receipt = struct { status: []const u8, failure: ?struct { code: []const u8 } = null };
    var parsed = record_reader.parseFromSlice(Receipt, fixed.allocator(), body, .{ .ignore_unknown_fields = true, .allocate = .alloc_if_needed }) catch return error.SqlMutationOutcomeUnknown;
    defer parsed.deinit();
    if (std.mem.eql(u8, parsed.value.status, "committed_pending")) return .committed_pending;
    if (std.mem.eql(u8, parsed.value.status, "committed_repair_required")) {
        if (parsed.value.failure) |failure| {
            if (std.mem.eql(u8, failure.code, "graph_metric_materialization_rejected")) return .committed_graph_metric_materialization_rejected;
        }
        return .committed_repair_required;
    }
    return error.SqlMutationOutcomeUnknown;
}

/// Receipt handling must not depend on heap headroom after a native commit.
/// Typed native definite conflicts remain definite; unrecognized outcomes do
/// not invite unsafe mutation replay.
fn classifyMutationFailure(status: u16, body: []const u8) MutationFailure {
    var storage: [2048]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&storage);
    const Receipt = struct {
        code: ?[]const u8 = null,
        @"error": ?[]const u8 = null,
        status: ?[]const u8 = null,
        transaction_id: ?[]const u8 = null,
        retryable: ?bool = null,
    };
    var parsed = record_reader.parseFromSlice(Receipt, fixed.allocator(), body, .{ .ignore_unknown_fields = true, .allocate = .alloc_if_needed }) catch {
        // Legacy plain text has only a deliberately small exact whitelist.
        // A malformed/oversized JSON receipt must not lose an unknown-outcome
        // marker and become a definitely-aborted result from its status alone.
        if (std.mem.startsWith(u8, std.mem.trimStart(u8, body, " \t\r\n"), "{")) return .{ .err = error.SqlMutationOutcomeUnknown };
        return .{ .err = definiteMutationFailure(status, body) orelse error.SqlMutationOutcomeUnknown };
    };
    defer parsed.deinit();
    const id = copyTransactionId(parsed.value.transaction_id);
    if (parsed.value.code) |code| {
        if (std.mem.eql(u8, code, "transaction_outcome_unknown") or std.mem.eql(u8, code, "write_outcome_unknown"))
            return .{ .err = error.SqlMutationOutcomeUnknown, .transaction_id = id };
    }
    // A commit/unknown receipt contradicts any definite-abort error field.
    if (parsed.value.status) |state| if (std.mem.startsWith(u8, state, "committed") or std.mem.eql(u8, state, "unknown"))
        return .{ .err = error.SqlMutationOutcomeUnknown, .transaction_id = id };
    if (status == 409 and parsed.value.transaction_id == null and parsed.value.status == null) {
        if (parsed.value.code) |code| if (std.mem.eql(u8, code, "integrity_topology_busy"))
            return .{ .err = error.SqlStatementReadUnavailable };
    }
    if (status == 503) if (parsed.value.code) |code| {
        if (parsed.value.transaction_id == null and (parsed.value.retryable orelse true)) {
            if (parsed.value.status == null and std.mem.eql(u8, code, "constraint_activation_pending"))
                return .{ .err = error.SqlWriteCapacityUnavailable };
            if (parsed.value.status == null and std.mem.eql(u8, code, "transaction_precommit_read_unavailable"))
                return .{ .err = error.SqlStatementReadUnavailable };
            if (std.mem.eql(u8, code, "transaction_precommit_aborted")) {
                const aborted = if (parsed.value.status) |state|
                    (parsed.value.retryable orelse false) and std.mem.eql(u8, state, "aborted")
                else
                    true;
                if (aborted) return .{ .err = error.SqlStatementReadUnavailable };
            }
        }
    };
    return .{ .err = definiteMutationFailure(status, parsed.value.@"error" orelse "") orelse error.SqlMutationOutcomeUnknown, .transaction_id = id };
}

fn definiteMutationFailure(status: u16, native: []const u8) ?anyerror {
    if (status == 409) {
        if (std.mem.eql(u8, native, "batch transaction conflicted") or std.mem.eql(u8, native, "PreparedReadSetChanged") or std.mem.eql(u8, native, "VersionConflict")) return error.SqlWriteConflict;
        if (std.mem.eql(u8, native, "UniqueConstraintViolation")) return error.DuplicateSqlRow;
        if (std.mem.eql(u8, native, "ForeignKeyParentMissing") or std.mem.eql(u8, native, "ForeignKeyReferenced") or std.mem.eql(u8, native, "ForeignKeyMatchFullViolation")) return error.ForeignKeyViolation;
        if (std.mem.eql(u8, native, "standby is read-only")) return error.HAReadOnlyStandby;
        if (std.mem.eql(u8, native, "promoted standby requires primary open")) return error.HAPromotedStandbyRequiresPrimaryOpen;
        if (std.mem.eql(u8, native, "fenced primary rejects writes")) return error.HAFencedPrimary;
    }
    if (status == 400 or status == 409) {
        if (std.mem.eql(u8, native, "RelationalCheckViolation")) return error.RelationalCheckViolation;
        if (std.mem.eql(u8, native, "TemporalOverlapViolation")) return error.TemporalOverlapViolation;
        if (std.mem.eql(u8, native, "TemporalEmptyRange")) return error.TemporalEmptyRange;
        if (std.mem.eql(u8, native, "RelationalExpressionOverflow")) return error.RelationalExpressionOverflow;
        if (std.mem.eql(u8, native, "RelationalExpressionDivisionByZero")) return error.RelationalExpressionDivisionByZero;
        if (std.mem.eql(u8, native, "SqlInvalidPowerArgument")) return error.SqlInvalidPowerArgument;
        if (std.mem.eql(u8, native, "SqlFeatureNotSupported")) return error.SqlFeatureNotSupported;
    }
    if (status == 400) return error.SqlTypeMismatch;
    if (status == 403) return error.Forbidden;
    if (status == 404) return error.TableNotFound;
    if (status == 429) return error.SqlWriteCapacityUnavailable;
    if (status == 413 and std.mem.eql(u8, native, "RelationalIndexKeyTooLarge")) return error.RelationalIndexKeyTooLarge;
    return null;
}

pub fn httpStatus(err: anyerror) u16 {
    return diagnostic(err).httpStatus();
}

pub fn characterPosition(statement: []const u8, byte_offset: usize) ?i64 {
    const count = std.unicode.utf8CountCodepoints(statement[0..@min(byte_offset, statement.len)]) catch return null;
    return @intCast(count + 1);
}

test "SQL diagnostics preserve SQLSTATE and Unicode character positions" {
    try std.testing.expectEqualStrings("42601", sqlState(error.InvalidSqlSyntax));
    try std.testing.expectEqualStrings("0A000", sqlState(error.SqlFeatureNotSupported));
    try std.testing.expectEqual(error.SqlFeatureNotSupported, definiteMutationFailure(400, "SqlFeatureNotSupported").?);
    try std.testing.expectEqual(error.SqlInvalidPowerArgument, definiteMutationFailure(400, "SqlInvalidPowerArgument").?);
    try std.testing.expectEqualStrings("2201F", sqlState(error.SqlInvalidPowerArgument));
    try std.testing.expectEqual(@as(u16, 501), httpStatus(error.UnsupportedSqlShape));
    try std.testing.expectEqual(@as(u16, 409), httpStatus(error.SqlMutationOutcomeUnknown));
    try std.testing.expectEqual(@as(?i64, 4), characterPosition("éé x", 5));
}

test "SQL transaction rejects policy definition and publication DDL before dispatch" {
    for ([_][]const u8{
        "CREATE POLICY visible ON accounts FOR SELECT USING (id > 0)",
        "ALTER POLICY visible ON accounts USING (id > 1)",
        "DROP POLICY visible ON accounts",
        "ALTER TABLE accounts ENABLE ROW LEVEL SECURITY",
        "ALTER TABLE accounts DISABLE ROW LEVEL SECURITY",
    }) |sql| {
        var compiled = try @import("antfly_local_sources").sql_compiler.compile(std.testing.allocator, sql, .{});
        defer compiled.deinit();
        try std.testing.expectError(error.SqlDdlInTransaction, rejectTransactionalDdl(compiled.statement));
    }
}

test "SQL point bound is half-open and excludes all byte-key descendants" {
    const key = "a\xff";
    const upper = try pointUpperBound(std.testing.allocator, key);
    defer std.testing.allocator.free(upper);
    try std.testing.expectEqualStrings("a\xff\x00", upper);
    try std.testing.expect(std.mem.order(u8, key, upper) == .lt);
    for (0..256) |next| {
        const descendant = [_]u8{ 'a', 0xff, @intCast(next) };
        try std.testing.expect(std.mem.order(u8, &descendant, upper) != .lt);
    }
}

test "SQL pgwire search path retains the catalog revision of a missing candidate" {
    const Lookup = struct {
        calls: usize = 0,
        fn resolve(ptr: *anyopaque, alloc: std.mem.Allocator, _: operation.RequestContext, call: @import("../../../system_catalog/server_call.zig").Call) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            const revision = call.resolve_many.expected_revision;
            if (self.calls == 1) {
                try std.testing.expect(revision == null);
                return alloc.dupe(u8, "{\"revision\":7,\"tables\":[null]}");
            }
            try std.testing.expectEqual(@as(?u64, 7), revision);
            return alloc.dupe(u8, "{\"revision\":8,\"tables\":[null]}");
        }
    };
    var lookup: Lookup = .{};
    var server: http_server.ApiHttpServer = undefined;
    server.source = .{ .ptr = &lookup, .vtable = &.{ .status = undefined, .system_catalog = Lookup.resolve, .supports_query_definitions = true } };
    var identity: ?http_server.AuthenticatedIdentity = null;
    var adapter: Adapter = .{ .server = &server, .identity = &identity, .context = .{} };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    try std.testing.expectError(error.TableNotFound, adapter.resolveMany(arena.allocator(), &.{.{ .database = "default", .namespace = "first", .table = "events" }}, .read));
    try std.testing.expectError(error.CatalogGenerationChanged, adapter.resolveMany(arena.allocator(), &.{.{ .database = "default", .namespace = "second", .table = "events" }}, .read));
}

test "SQL require-index equality uses exact native bounds only inside a guarded statement" {
    const Fake = struct {
        fn resolve(ptr: *anyopaque, alloc: std.mem.Allocator, context: operation.RequestContext, call: @import("../../../system_catalog/server_call.zig").Call) ![]u8 {
            if (call == .policy_publication_status) {
                try std.testing.expect(context.row_policy_install_authority);
                const mode: *u8 = @ptrCast(@alignCast(ptr));
                if (mode.* == 0) return alloc.dupe(u8, "null");
                const policies = @import("antfly_local_sources").system_catalog_policies;
                const owner: policies.Publication.OwnerIdentity = .{ .group_id = 1, .descriptor_digest = std.mem.zeroes([32]u8) };
                const ack: policies.Publication.OwnerAck = .{ .owner = owner, .catalog_epoch = 1, .phase = if (mode.* == 3) .pending_disable else .pending_install, .applied_term = 1, .applied_index = 1, .bundle_digest = std.mem.zeroes([32]u8) };
                const serving_ack: policies.Publication.OwnerAck = .{ .owner = owner, .catalog_epoch = 1, .phase = if (mode.* == 3) .serving_disable else .serving_install, .applied_term = 1, .applied_index = 2, .bundle_digest = std.mem.zeroes([32]u8) };
                return std.json.Stringify.valueAlloc(alloc, policies.Publication{
                    .table_id = 7,
                    .schema_version = 9,
                    .schema_digest = std.mem.zeroes([32]u8),
                    .generation = 1,
                    .catalog_epoch = 1,
                    .phase = switch (mode.*) {
                        1 => .active,
                        2 => .pending_install,
                        3 => .disabled,
                        else => return error.TestUnexpectedPublicationMode,
                    },
                    .required_owners = &.{owner},
                    .acknowledged_owners = if (mode.* == 2) &.{} else &.{ack},
                    .serving_acknowledged_owners = if (mode.* == 2) &.{} else &.{serving_ack},
                }, .{});
            }
            return alloc.dupe(u8, "{\"revision\":3,\"tables\":[{\"table_id\":7,\"name\":\"physical\"}]}");
        }
    };
    var fake: u8 = 0;
    var server = adapterTestServer();
    defer server.deinit();
    server.source = .{ .ptr = &fake, .vtable = &.{ .status = undefined, .system_catalog = Fake.resolve } };
    var identity: ?http_server.AuthenticatedIdentity = null;
    var guarded: @import("../../transactions.zig").OwnedTransactionCommitRequest = .{};
    var adapter: Adapter = .{ .server = &server, .identity = &identity, .context = .{}, .range_reads = &guarded };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    const table: catalog.Table = .{ .id = 7, .physical_name = "physical", .schema_version = 9, .columns = &.{}, .scope = .{ .database = "d", .namespace = "n", .name = "logical", .revision = 3 } };
    const values = [_]std.json.Value{.{ .string = "ready" }};
    const request: catalog.Scan = .{ .fields = &.{}, .index_equality = .{ .name = "label_idx", .values = &values }, .limit = 17 };
    const scan = try adapter.prepareScan(alloc, table, request);
    try std.testing.expectEqualStrings("", scan.from);
    try std.testing.expectEqualStrings("", scan.to);
    try std.testing.expectEqualStrings("label_idx", scan.opts.relational_query.?.index.?);
    try std.testing.expectEqualDeep(&values, scan.opts.relational_query.?.lower.?.values);
    try std.testing.expectEqualDeep(&values, scan.opts.relational_query.?.upper.?.values);
    try std.testing.expect(!scan.opts.relational_query.?.auto_index);
    try std.testing.expectEqualStrings("", scan.opts.row_policy_principal_proof);
    try std.testing.expectEqualStrings("", scan.opts.row_policy_database);
    const composite_values = [_]std.json.Value{ .{ .string = "ready" }, .{ .integer = 7 } };
    const composite = try adapter.prepareScan(alloc, table, .{ .fields = &.{}, .index_equality = .{ .name = "label_tenant_idx", .values = &composite_values }, .limit = 17 });
    try std.testing.expectEqualDeep(&composite_values, composite.opts.relational_query.?.lower.?.values);
    try std.testing.expectEqualDeep(&composite_values, composite.opts.relational_query.?.upper.?.values);
    adapter.active_transaction = @splat(1);
    adapter.staged = &guarded;
    try std.testing.expect(adapter.backend().coordinated_point_reads);
    try std.testing.expect(adapter.backend().coordinated_index_reads);
    var staged_table: @import("../../transactions.zig").TableCommitRequest = .{ .table_name = @constCast("physical") };
    guarded.tables = (&staged_table)[0..1];
    try std.testing.expect(adapter.backend().coordinated_point_reads);
    try std.testing.expect(!adapter.backend().coordinated_index_reads);
    adapter.range_reads = null;
    try std.testing.expectError(error.UnsupportedSqlExecution, adapter.prepareScan(alloc, table, request));
    adapter.range_reads = &guarded;
    fake = 1;
    try std.testing.expectError(error.RowPolicyAuthenticationRequired, adapter.prepareScan(alloc, table, request));
    fake = 2;
    try std.testing.expectError(error.RowPolicyCatalogChanged, adapter.prepareScan(alloc, table, request));
    fake = 3;
    const disabled = try adapter.prepareScan(alloc, table, request);
    try std.testing.expectEqualStrings("", disabled.opts.row_policy_principal_proof);
    try std.testing.expectEqualStrings("", disabled.opts.row_policy_database);
}

// Test authorities fail through typed callbacks instead of undefined server
// memory. Backend construction may inspect capabilities before authorization.
fn adapterTestServer() http_server.ApiHttpServer {
    const Poison = struct {
        var token: u8 = 0;
        fn status(_: *anyopaque) !@import("../../../metadata/api.zig").MetadataStatus {
            return error.TestUnexpectedAuthorityAccess;
        }
        fn resolve(_: *anyopaque, _: std.mem.Allocator, _: operation.RequestContext, _: @import("../../../system_catalog/server_call.zig").Call) ![]u8 {
            return error.TestUnexpectedAuthorityAccess;
        }
    };
    return http_server.ApiHttpServer.init(std.testing.allocator, .{}, .{ .ptr = &Poison.token, .vtable = &.{ .status = Poison.status, .system_catalog = Poison.resolve } }, null, null);
}

test "SQL implicit lock cleanup preserves uncertain receipts and never contradicts proposed decisions" {
    const sql = @import("antfly_local_sources").sql_session;
    const Fake = struct {
        coordinator: *@import("../session/session.zig").Coordinator,
        root: *Adapter,
        failed_requests: usize = 0,
        failure: ?anyerror = null,
        rollback_failure: ?anyerror = null,
        aborted_inspection: bool = false,
        outcome: sql.CommitOutcome = .committed,
        commits: usize = 0,
        rollbacks: usize = 0,
        fn begin(_: *anyopaque, _: sql.Scope, _: sql.Begin) !sql.Transaction {
            return error.TestUnexpectedAuthorityAccess;
        }
        fn inspect(raw: *anyopaque, _: sql.Scope, id: sql.Id) !sql.Transaction {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return .{ .id = id, .state = if (self.aborted_inspection) .aborted else .active, .isolation = .read_committed, .mode = .read_write };
        }
        fn commit(raw: *anyopaque, _: sql.Scope, id: sql.Id) !sql.CommitResult {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.commits += 1;
            return .{ .outcome = self.outcome, .reconciliation_id = id };
        }
        fn rollback(raw: *anyopaque, _: sql.Scope, _: sql.Id) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.rollbacks += 1;
            // The canceled statement cannot cancel its bounded cleanup loan.
            try self.coordinator.context.ensureActive();
            try self.root.context.ensureActive();
            if (self.rollback_failure) |err| return err;
        }
        fn named(_: *anyopaque, _: sql.Scope, _: sql.Id, _: []const u8) !void {
            return error.TestUnexpectedAuthorityAccess;
        }
        fn fail(raw: *anyopaque, _: sql.Scope, _: sql.Id) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.failed_requests += 1;
            if (self.failure) |err| return err;
        }
        fn abandon(_: *anyopaque, _: sql.Scope, _: sql.Id) void {}
        fn owner(self: *@This()) sql.Owner {
            return .{ .ptr = self, .vtable = &.{ .begin = begin, .inspect = inspect, .commit = commit, .rollback = rollback, .savepoint = named, .rollback_to = named, .release = named, .mark_failed = fail, .abandon = abandon } };
        }
    };
    var server = adapterTestServer();
    defer server.deinit();
    var identity: ?http_server.AuthenticatedIdentity = null;
    var canceled = std.atomic.Value(bool).init(true);
    const fence: @import("../../../system_catalog/command_fence.zig").Fence = .{
        .backend = .{ .incarnation = @splat(1), .id = @splat(2), .fence = 3 },
        .command = .{ .sequence = 4, .nonce = @splat(5), .executor = @splat(6) },
        .database = 7,
        .principal = @splat(8),
        .standalone = true,
    };
    const context: operation.RequestContext = .{ .deadline_ns = 0, .cancellation = operation.CancellationToken.fromAtomic(&canceled), .sql_command_fence = &fence };
    var root: Adapter = .{ .server = &server, .identity = &identity, .context = context };
    var coordinator: @import("../session/session.zig").Coordinator = .{ .server = &server, .identity = &identity, .context = context };
    var fake: Fake = .{ .coordinator = &coordinator, .root = &root };
    var session: sql.Session = .{ .owner = fake.owner(), .scope = .{ .principal = "alice" } };
    var scope: ImplicitTransaction = .{ .root = &root, .session = &session, .coordinator = &coordinator };
    try std.testing.expectEqual(error.Canceled, scope.failure(error.ReadIndexTimeout));
    try std.testing.expectEqual(error.Forbidden, scope.failure(error.Forbidden));
    root.context = .{};
    for ([_]anyerror{ error.ReadIndexTimeout, error.GroupLeaderUnavailable, error.SqlStatementReadUnavailable }) |err|
        try std.testing.expectEqual(err, scope.failure(err));
    scope.mutation = true;
    try std.testing.expectEqual(error.SqlMutationNotAppliedBusy, scope.failure(error.StorageBusy));
    try std.testing.expectEqual(error.SqlMutationNotAppliedBusy, scope.failure(error.IntegrityCatalogUnavailable));
    try std.testing.expectEqual(error.SqlMutationNotAppliedBusy, scope.failure(error.SqlStatementReadUnavailable));
    try std.testing.expectEqual(error.SqlMutationNotAppliedBusy, scope.failure(error.ReadIndexTimeout));
    root.context = context;
    try std.testing.expectEqual(error.Canceled, scope.failure(error.IntegrityCatalogUnavailable));
    root.context = .{};
    try std.testing.expectEqual(error.Forbidden, scope.failure(error.Forbidden));
    scope.mutation = false;
    root.context = context;
    try std.testing.expectEqual(@as(usize, 0), fake.rollbacks);
    const id: sql.Id = @splat(0x42);
    const receipt = std.fmt.bytesToHex(id, .lower);
    // A successful unscoped rollback is the completion authority: that path
    // deliberately removes its unexecuted session and owns no external ACK.
    var unscoped_context = context;
    unscoped_context.sql_command_fence = null;
    coordinator.context = unscoped_context;
    root.context = unscoped_context;
    session.transaction_id = id;
    scope.phase = .active;
    try std.testing.expectEqual(error.SqlDivisionByZero, scope.failure(error.SqlDivisionByZero));
    try std.testing.expectEqual(@as(?sql.Id, null), session.transaction_id);
    try std.testing.expectEqual(@as(?[32]u8, null), root.outcome_transaction_id);
    try std.testing.expectEqual(.done, scope.phase);
    const already_completed = fake.commits;
    try scope.finish();
    try std.testing.expectEqual(already_completed, fake.commits);
    try std.testing.expectEqual(@as(usize, 1), fake.rollbacks);
    coordinator.context = context;
    root.context = context;
    // A successful fenced owner has already drained native release and
    // detached the connection. The adapter must not demand a second ACK.
    session.transaction_id = id;
    scope.phase = .active;
    try std.testing.expectEqual(error.Canceled, scope.failure(error.ReadIndexTimeout));
    try std.testing.expectEqual(@as(?sql.Id, null), session.transaction_id);
    try std.testing.expectEqual(@as(?[32]u8, null), root.outcome_transaction_id);
    try std.testing.expectEqual(.done, scope.phase);
    try std.testing.expectEqual(@as(usize, 2), fake.rollbacks);
    fake.rollbacks = 0;
    for ([_]anyerror{ error.InjectedSessionStoreFailure, error.SqlTransactionOutcomeUnknown }) |rollback_failure| {
        fake.rollback_failure = rollback_failure;
        session.transaction_id = id;
        scope.phase = .active;
        root.outcome_transaction_id = null;
        // Both a failed decision and the owner's missing delivery ACK
        // (pending_abort_cleanup) retain the attached recovery identity.
        try std.testing.expectEqual(error.SqlTransactionOutcomeUnknown, scope.failure(error.ReadIndexTimeout));
        try std.testing.expectEqualSlices(u8, &receipt, &root.outcome_transaction_id.?);
        try std.testing.expectError(error.Canceled, coordinator.context.ensureActive());
        try std.testing.expectError(error.Canceled, root.context.ensureActive());
        try std.testing.expectEqual(@as(?sql.Id, id), session.transaction_id);
    }
    try std.testing.expectEqual(@as(usize, 2), fake.rollbacks);
    fake.rollback_failure = null;
    scope.phase = .deciding;
    try std.testing.expectEqual(error.SqlTransactionOutcomeUnknown, scope.failure(error.StorageBusy));
    const uncertain = [_]anyerror{ error.SqlMutationOutcomeUnknown, error.SqlTransactionOutcomeUnknown, error.SqlSequenceOutcomeUnknown, error.RaftBatchWriteOutcomeUnknown, error.InvalidPreparedTransactionPhase, error.ExternalTransactionDecisionChanged, error.OutcomeUnknown, error.WriteOutcomeUnknown, error.CommitDecisionUnknown, error.DurabilityOutcomeUnknown, error.SessionLeaseLost, error.MetadataMutationOutcomeUnknown };
    for ([_]bool{ false, true }) |mutation| {
        scope.mutation = mutation;
        for (uncertain) |err| {
            const distinct_receipt = std.fmt.bytesToHex(@as(sql.Id, @splat(0x71)), .lower);
            for ([_]bool{ false, true }) |has_receipt| {
                session.transaction_id = id;
                scope.phase = .active;
                root.outcome_transaction_id = if (has_receipt) distinct_receipt else null;
                try std.testing.expectEqual(if (err == error.MetadataMutationOutcomeUnknown) error.SqlTransactionOutcomeUnknown else err, scope.failure(err));
                try std.testing.expectEqualSlices(u8, if (has_receipt) &distinct_receipt else &receipt, &root.outcome_transaction_id.?);
                try std.testing.expectEqual(@as(usize, 2), fake.rollbacks);
            }
        }
    }
    scope.mutation = false;
    for ([_]sql.CommitOutcome{ .committed, .committed_pending, .committed_repair_required, .aborted, .unknown }) |outcome| {
        fake.outcome = outcome;
        session.transaction_id = id;
        scope.phase = .active;
        root.outcome_transaction_id = null;
        scope.finish() catch |err| {
            // A missing decision ACK must not be reported as cancellation,
            // nor turn a committed/aborted proposal into another rollback.
            try std.testing.expectEqual(error.SqlTransactionOutcomeUnknown, scope.failure(err));
            try std.testing.expectEqualSlices(u8, &receipt, &root.outcome_transaction_id.?);
            try std.testing.expectEqual(@as(usize, 2), fake.rollbacks);
            continue;
        };
        return error.TestUnexpectedResult;
    }
    try std.testing.expectEqual(@as(usize, 5), fake.commits);

    session.transaction_id = id;
    fake.failure = error.InjectedSessionStoreFailure;
    try std.testing.expectEqual(error.SqlTransactionOutcomeUnknown, Adapter.transactionStatementFailure(&session, error.IntegrityCatalogUnavailable));
    try std.testing.expectEqual(@as(?sql.Id, id), session.transaction_id);
    try std.testing.expectEqual(@as(usize, 1), fake.failed_requests);
    fake.failure = null;
    try std.testing.expectEqual(error.Forbidden, Adapter.transactionStatementFailure(&session, error.Forbidden));
    try std.testing.expectEqual(@as(usize, 2), fake.failed_requests);
    try std.testing.expectEqual(error.SqlWriteCapacityUnavailable, Adapter.transactionStatementFailure(&session, error.SqlWriteCapacityUnavailable));
    try std.testing.expectEqual(@as(usize, 2), fake.failed_requests);

    // A real sequence owner with dirty state and a missing native transaction
    // would fail its flush. Unknown outcomes must not call it or replace their
    // distinct receipt; known failures must still attempt sequence persistence.
    // A canceled internal source is a known ABORT, not the DDL outcome.
    // Detach its exact owned ID before suppressing it; never emit a second
    // decision or clear the actual read ID after a failed detach reply.
    coordinator.context = .{};
    root.context = .{};
    fake.aborted_inspection = true;
    const commits_before_read = fake.commits;
    const parent_receipt = std.fmt.bytesToHex(@as(sql.Id, @splat(0x73)), .lower);
    for ([_]?([32]u8){ null, parent_receipt }) |previous_outcome| {
        session.transaction_id = id;
        scope.phase = .deciding;
        root.outcome_transaction_id = receipt;
        try scope.finishRetiredRead(id, previous_outcome);
        try std.testing.expectEqual(previous_outcome, root.outcome_transaction_id);
        try std.testing.expect(session.transaction_id == null and scope.phase == .done);
        try std.testing.expectEqual(sql.CommitOutcome.aborted, scope.completed_outcome.?);
        try scope.finish();
        try std.testing.expectEqual(commits_before_read, fake.commits);
    }
    fake.rollback_failure = error.InjectedSessionStoreFailure;
    session.transaction_id = id;
    scope.phase = .deciding;
    root.outcome_transaction_id = receipt;
    try std.testing.expectError(error.InjectedSessionStoreFailure, scope.finishRetiredRead(id, null));
    try std.testing.expectEqual(@as(?sql.Id, id), session.transaction_id);
    try std.testing.expectEqual(.deciding, scope.phase);
    try std.testing.expectEqualSlices(u8, &receipt, &root.outcome_transaction_id.?);
    var sequence_state: @import("antfly_local_sources").sql_sequence_session.State = .{ .dirty = true };
    defer sequence_state.deinit(std.testing.allocator);
    const sequence_owner = try std.testing.allocator.create(@import("sequence_execution.zig").Owner);
    sequence_owner.* = .{ .root = &root, .arena = .init(std.testing.allocator), .state = &sequence_state, .state_allocator = std.testing.allocator, .transaction = id };
    root.sequence_owner = sequence_owner;
    defer root.releaseExecutionOwners();
    for (uncertain) |err| {
        root.outcome_transaction_id = receipt;
        try std.testing.expectEqual(err, root.finishFailure(err));
        try std.testing.expectEqualSlices(u8, &receipt, &root.outcome_transaction_id.?);
        try std.testing.expect(sequence_state.dirty and !sequence_owner.flushed);
    }
    try std.testing.expectEqual(error.SqlSequenceOutcomeUnknown, root.finishFailure(error.Forbidden));
}

/// Immutable fixture cuts use copied data, independent per-cursor iteration,
/// and frozen owner proofs. Fault/counter instrumentation stays on the source.
fn AdapterTestSnapshot(comptime Provider: type) type {
    const reads = @import("antfly_local_sources").api_table_read_source;
    return struct {
        const Self = @This();
        const Item = struct { table: []u8, data: Provider.SnapshotState };
        alloc: std.mem.Allocator,
        source: *Provider,
        items: []Item,
        cursors: usize = 0,
        const Cursor = struct {
            owner: *Self,
            data: Provider.SnapshotState,
            fn next(ptr: *anyopaque, a: std.mem.Allocator, limit: u32) !reads.RelationalReadView.Page {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                return Provider.snapshotNext(self.owner.source, &self.data, a, limit);
            }
            fn close(ptr: *anyopaque) void {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                const owner = self.owner;
                std.debug.assert(owner.cursors != 0);
                owner.cursors -= 1;
                Provider.snapshotCursorClosed(owner.source);
                owner.alloc.destroy(self);
            }
        };
        fn capture(ptr: *anyopaque, a: std.mem.Allocator, targets: []const reads.RelationalSnapshotTarget, consistency: @import("../../../raft/read_gate.zig").ReadConsistency, _: ?@import("antfly_cancellation").CancellationToken, _: ?u64) !reads.RelationalStatementSnapshot {
            try std.testing.expectEqual(.read_index, consistency);
            const source: *Provider = @ptrCast(@alignCast(ptr));
            const self = try a.create(Self);
            errdefer a.destroy(self);
            const items = try a.alloc(Item, targets.len);
            errdefer a.free(items);
            var initialized: usize = 0;
            errdefer for (items[0..initialized]) |item| a.free(item.table);
            for (targets, items) |target, *item| {
                const data = try Provider.snapshotData(source, target);
                item.* = .{ .table = try a.dupe(u8, target.table), .data = data };
                initialized += 1;
            }
            self.* = .{ .alloc = a, .source = source, .items = items };
            Provider.snapshotCaptured(source);
            return .{ .ptr = self, .vtable = &.{ .open = open, .open_guarded = guarded, .close = close } };
        }
        fn stateForScan(self: *Self, scan: reads.RelationalStatementScan) !Provider.SnapshotState {
            for (self.items) |entry| if (std.mem.eql(u8, entry.table, scan.table)) return entry.data;
            return error.TableNotFound;
        }
        fn cursor(self: *Self, data: Provider.SnapshotState, scan: reads.RelationalStatementScan) !reads.RelationalReadView {
            const result = try self.alloc.create(Cursor);
            errdefer self.alloc.destroy(result);
            result.* = .{ .owner = self, .data = data };
            try Provider.snapshotOpened(self.source, &result.data, scan);
            self.cursors += 1;
            return .{ .ptr = result, .vtable = &.{ .next = Cursor.next, .close = Cursor.close } };
        }
        fn open(ptr: *anyopaque, _: std.mem.Allocator, scan: reads.RelationalStatementScan) !reads.RelationalReadView {
            const self: *Self = @ptrCast(@alignCast(ptr));
            return self.cursor(try self.stateForScan(scan), scan);
        }
        fn guarded(ptr: *anyopaque, a: std.mem.Allocator, scan: reads.RelationalStatementScan) !reads.RelationalStatementSnapshot.GuardedRead {
            const self: *Self = @ptrCast(@alignCast(ptr));
            const data = try self.stateForScan(scan);
            const proofs = try Provider.snapshotProofs(self.source, a, data);
            errdefer {
                for (proofs) |proof| a.free(proof.proofs);
                a.free(proofs);
            }
            return .{ .view = try self.cursor(data, scan), .owner_proofs = proofs };
        }
        fn close(ptr: *anyopaque) void {
            const self: *Self = @ptrCast(@alignCast(ptr));
            std.debug.assert(self.cursors == 0);
            const a = self.alloc;
            for (self.items) |entry| a.free(entry.table);
            a.free(self.items);
            a.destroy(self);
        }
    };
}

test "SQL API empty transaction overlays preserve native index planning" {
    const reads = @import("antfly_local_sources").api_table_read_source;
    const Fake = struct {
        auto_index: bool = true,
        opens: usize = 0,
        closes: usize = 0,
        fn resolve(_: *anyopaque, alloc: std.mem.Allocator, _: operation.RequestContext, call: @import("../../../system_catalog/server_call.zig").Call) ![]u8 {
            if (call == .policy_publication_status) return alloc.dupe(u8, "null");
            return alloc.dupe(u8, "{\"revision\":3,\"tables\":[{\"table_id\":7,\"name\":\"physical\"}]}");
        }
        fn open(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: []const u8, opts: db_types.ScanOptions, _: @import("../../../raft/read_gate.zig").ReadConsistency) !?reads.RelationalReadView {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(self.auto_index, opts.relational_query.?.auto_index);
            self.opens += 1;
            return .{ .ptr = ptr, .vtable = &.{ .next = unexpectedNext, .close = close } };
        }
        fn unexpectedNext(_: *anyopaque, _: std.mem.Allocator, _: u32) !reads.RelationalReadView.Page {
            return error.UnexpectedRead;
        }
        fn close(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.closes += 1;
        }
    };
    var fake: Fake = .{};
    var server = adapterTestServer();
    defer server.deinit();
    server.alloc = std.testing.allocator;
    server.source = .{ .ptr = &fake, .vtable = &.{ .status = undefined, .system_catalog = Fake.resolve } };
    server.table_reads = .{ .ptr = &fake, .vtable = &.{ .lookup = undefined, .scan = undefined, .query = undefined, .open_relational_read = Fake.open } };
    var identity: ?http_server.AuthenticatedIdentity = null;
    var adapter: Adapter = .{ .server = &server, .identity = &identity, .context = .{} };
    const table: catalog.Table = .{ .id = 7, .physical_name = "physical", .schema_version = 9, .columns = &.{.{ .name = "id", .path = "id", .type = .string }}, .scope = .{ .database = "d", .namespace = "n", .name = "logical", .revision = 3 } };
    const request: catalog.Scan = .{ .fields = &.{"id"}, .limit = 8 };
    var staged: @import("../../transactions.zig").OwnedTransactionCommitRequest = .{};
    var staged_table: @import("../../transactions.zig").TableCommitRequest = .{ .table_name = @constCast("physical") };
    for (0..5) |step| {
        adapter.staged = if (step == 0) null else &staged;
        if (step >= 2) staged.tables = (&staged_table)[0..1];
        if (step == 3) {
            staged_table.table_name = @constCast("other");
            staged_table.batch.deletes = @constCast(&[_][]const u8{"a"});
        }
        if (step == 4) staged_table.table_name = @constCast("physical");
        fake.auto_index = step != 4;
        const cursor = (try Adapter.openScan(&adapter, std.testing.allocator, table, request)) orelse return error.MissingSqlCursor;
        cursor.close(cursor.ptr);
    }
    try std.testing.expectEqual(@as(usize, 5), fake.opens);
    try std.testing.expectEqual(fake.opens, fake.closes);
    staged_table.batch.deletes = &.{};
    staged_table.schema_version = 8;
    try std.testing.expectError(error.CatalogGenerationChanged, Adapter.openScan(&adapter, std.testing.allocator, table, request));
    try std.testing.expectEqual(@as(usize, 5), fake.opens);
    staged.tables = &.{};
    adapter.staged = &staged;
    server.table_reads.?.vtable = &.{ .lookup = undefined, .scan = undefined, .query = undefined };
    try std.testing.expectError(error.UnsupportedSqlExecution, Adapter.openScan(&adapter, std.testing.allocator, table, request));
    adapter.staged = null;
    try std.testing.expect((try Adapter.openScan(&adapter, std.testing.allocator, table, request)) == null);
}

test "SQL API document preparation uses native normalization and retains mutation fences" {
    const read_source = @import("antfly_local_sources").api_table_read_source;
    const View = read_source.RelationalReadView;
    const Fake = struct {
        normalized: bool = false,
        closed: bool = false,
        failure: ?anyerror = null,
        fn resolve(_: *anyopaque, alloc: std.mem.Allocator, _: operation.RequestContext, call: @import("../../../system_catalog/server_call.zig").Call) ![]u8 {
            if (call == .policy_publication_status) return alloc.dupe(u8, "null");
            return alloc.dupe(u8, "{\"revision\":3,\"tables\":[{\"table_id\":7,\"name\":\"physical\"}]}");
        }
        fn open(ptr: *anyopaque, _: std.mem.Allocator, name: []const u8, from: []const u8, to: []const u8, options: db_types.ScanOptions, _: @import("../../../raft/read_gate.zig").ReadConsistency) !?View {
            try std.testing.expectEqualStrings("physical", name);
            try std.testing.expectEqualStrings("a", from);
            try std.testing.expectEqualStrings("a\x00", to);
            try std.testing.expectEqual(@as(?u32, 9), options.relational_query.?.schema_version);
            try std.testing.expectEqual(@as(?i64, 123456789), options.relational_query.?.normalization_transaction_micros);
            return .{ .ptr = ptr, .vtable = &.{ .next = undefined, .normalize = normalize, .close = close } };
        }
        fn normalize(ptr: *anyopaque, alloc: std.mem.Allocator, writes: []const db_types.BatchWrite) ![]db_types.BatchWrite {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(usize, 1), writes.len);
            try std.testing.expectEqual(@as(usize, 1), writes[0].json_null_fields.len);
            try std.testing.expectEqualStrings("j", writes[0].json_null_fields[0]);
            self.normalized = true;
            if (self.failure) |err| return err;
            return alloc.dupe(db_types.BatchWrite, &.{.{ .key = "a", .value = "{\"j\":null,\"undeclared\":9007199254740993}", .json_null_fields = &.{"j"} }});
        }
        fn close(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.closed = true;
        }
    };
    var fake: Fake = .{};
    var server = adapterTestServer();
    defer server.deinit();
    server.source = .{ .ptr = &fake, .vtable = &.{ .status = undefined, .system_catalog = Fake.resolve } };
    server.table_reads = .{ .ptr = &fake, .vtable = &.{ .lookup = undefined, .scan = undefined, .query = undefined, .open_relational_read = Fake.open } };
    var identity: ?http_server.AuthenticatedIdentity = null;
    var adapter: Adapter = .{ .server = &server, .identity = &identity, .context = .{ .sql_transaction_micros = 123456789 } };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    const table: catalog.Table = .{ .id = 7, .physical_name = "physical", .schema_version = 9, .storage_mode = .document, .columns = &.{.{ .name = "j", .path = "j", .type = .json }}, .scope = .{ .database = "d", .namespace = "n", .name = "logical", .revision = 3 } };
    const input: catalog.Mutation = .{ .key = "a", .row = try std.json.parseFromSliceLeaky(std.json.Value, alloc, "{\"j\":null}", .{}), .json_null_fields = &.{"j"}, .expected_version = 42, .expected_content_digest = @splat(8) };
    const output = try Adapter.prepareMutations(&adapter, alloc, table, &.{input});
    try std.testing.expect(fake.normalized and fake.closed);
    try std.testing.expectEqual(input.expected_version, output[0].expected_version);
    try std.testing.expectEqual(input.expected_content_digest, output[0].expected_content_digest);
    try std.testing.expect(output[0].row.?.object.contains("undeclared"));
    try std.testing.expectEqualStrings("j", output[0].json_null_fields[0]);
    const Failure = struct { native: anyerror, expected: anyerror };
    for ([_]Failure{
        .{ .native = error.ReadUnavailable, .expected = error.SqlStatementReadUnavailable },
        .{ .native = error.RelationalCheckViolation, .expected = error.RelationalCheckViolation },
        .{ .native = error.OutOfMemory, .expected = error.OutOfMemory },
        .{ .native = error.Cancelled, .expected = error.Cancelled },
        .{ .native = error.CrcMismatch, .expected = error.CrcMismatch },
        .{ .native = error.SqlMutationOutcomeUnknown, .expected = error.SqlMutationOutcomeUnknown },
    }) |failure| {
        fake.failure = failure.native;
        fake.closed = false;
        try std.testing.expectError(failure.expected, Adapter.prepareMutations(&adapter, alloc, table, &.{input}));
        try std.testing.expect(fake.closed);
    }
}

test "SQL API guarded sessions retain reads and atomic MERGE writes across transaction boundaries" {
    const reads = @import("antfly_local_sources").api_table_read_source;
    const contract = @import("antfly_local_sources").api_distributed_txn_contract;
    const metadata = @import("../../../metadata/api.zig");
    const compiler = @import("antfly_local_sources").sql_compiler;
    const View = reads.RelationalReadView;
    const Fake = struct {
        const schema = "{\"version\":7,\"storage_mode\":\"relational\",\"default_type\":\"row\",\"document_schemas\":{\"row\":{\"schema\":{\"type\":\"object\",\"properties\":{\"n\":{\"type\":\"integer\"}},\"additionalProperties\":false}}}}";
        active: bool = false,
        generation: u64 = 1,
        activations: usize = 0,
        commits: usize = 0,
        pages: usize = 0,
        closes: usize = 0,
        normalizations: usize = 0,
        emit_row: bool = false,
        point_absent: bool = false,
        expect_delete: bool = false,
        expect_insert: bool = false,
        expect_update: bool = false,
        apply_default: bool = false,
        concurrent_insert: bool = false,
        proof_calls: usize = 0,
        fail_proof_call: ?usize = null,
        point_scans: usize = 0,
        full_scans: usize = 0,
        unknown_commit: bool = false,
        views: [2]View = undefined,
        records: [1]@import("antfly_local_sources").common_topology_records.TableRecord = .{.{ .table_id = 3, .name = "physical", .schema_json = schema }},
        snapshots: usize = 0,
        last_rows: usize = 0,
        const SnapshotState = struct { generation: u64, emit_row: bool, absent: bool = false, done: bool = false };
        fn snapshotData(self: *@This(), target: reads.RelationalSnapshotTarget) !SnapshotState {
            try std.testing.expectEqualStrings("physical", target.table);
            try std.testing.expectEqual(@as(u32, 7), target.schema_version);
            return .{ .generation = self.generation, .emit_row = self.emit_row };
        }
        fn snapshotCaptured(self: *@This()) void {
            self.snapshots += 1;
        }
        fn snapshotOpened(self: *@This(), data: *SnapshotState, scan: reads.RelationalStatementScan) !void {
            if (!self.active) return error.SqlRangeTrackingRequired;
            if (scan.from.len == 0) self.full_scans += 1 else self.point_scans += 1;
            data.absent = std.mem.eql(u8, scan.from, "b");
        }
        fn snapshotNext(self: *@This(), data: *SnapshotState, a: std.mem.Allocator, _: u32) !View.Page {
            self.pages += 1;
            var arena = std.heap.ArenaAllocator.init(a);
            errdefer arena.deinit();
            if (data.done or !data.emit_row or data.absent) return .{ .arena = arena, .rows = &.{}, .after = null };
            data.done = true;
            const rows = try arena.allocator().alloc(View.Row, 1);
            rows[0] = .{ .id = "a", .version = 42, .schema_version = 7, .value = try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(), "{\"n\":1}", .{}), .expected_content_digest = @splat(9) };
            return .{ .arena = arena, .rows = rows, .after = null };
        }
        fn snapshotProofs(self: *@This(), a: std.mem.Allocator, data: SnapshotState) ![]reads.RelationalStatementRead.OwnerRangeProof {
            self.proof_calls += 1;
            if (self.fail_proof_call == self.proof_calls) return error.TestProofUnavailable;
            const observations = try a.dupe(@import("antfly_local_sources").api_range_read_guards.Proof, &.{.{ .bucket = 98, .generation = data.generation }});
            errdefer a.free(observations);
            return a.dupe(reads.RelationalStatementRead.OwnerRangeProof, &.{.{ .fence = .{ .metadata_group_id = 1, .metadata_incarnation = @splat('1'), .catalog_revision = 2, .table_id = 3, .topology_epoch = 4, .route = .{ .group_id = 5, .range_id = 6, .identity_namespace = .{ .table_id = 3, .shard_id = 5, .range_id = 6 } } }, .proofs = observations }});
        }
        fn snapshotCursorClosed(self: *@This()) void {
            self.closes += 1;
        }
        fn status(_: *anyopaque) !metadata.MetadataStatus {
            return .{ .metadata_group_id = 1, .metrics = .{} };
        }
        fn resolve(_: *anyopaque, alloc: std.mem.Allocator, _: operation.RequestContext, call: @import("../../../system_catalog/server_call.zig").Call) ![]u8 {
            if (call == .sql_snapshot_cohort) return std.json.Stringify.valueAlloc(alloc, @import("../../../system_catalog/server_call.zig").SqlSnapshotCohort{ .revision = 2, .tables = &.{.{ .id = 3, .table = "physical", .schema_version = 7, .external = false }} }, .{});
            if (call == .write_validation) return std.json.Stringify.valueAlloc(alloc, .{ .schema_json = schema }, .{});
            if (call == .policy_publication_status) return alloc.dupe(u8, "null");
            const binding = .{ .table_id = 3, .name = "physical", .query_definition = .{ .table_id = 3, .schema_json = schema, .read_schema_json = "", .indexes_json = "{}" } };
            // Current metadata answers a reverse physical lookup with the
            // bindings themselves when the caller asks for them.
            if (call == .resolve_many and call.resolve_many.include_storage_bindings)
                return std.json.Stringify.valueAlloc(alloc, .{ .revision = 2, .tables = .{binding}, .logical_names = .{"docs"}, .storage_tables = .{binding} }, .{});
            return std.json.Stringify.valueAlloc(alloc, .{ .revision = 2, .tables = .{binding}, .logical_names = .{"docs"} }, .{});
        }
        fn snapshot(ptr: *anyopaque) !metadata.AdminSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return .{ .status = try status(ptr), .tables = &self.records, .ranges = &.{}, .stores = &.{}, .placement_intents = &.{}, .split_transitions = &.{}, .merge_transitions = &.{} };
        }
        fn freeSnapshot(_: *anyopaque, _: *metadata.AdminSnapshot) void {}
        fn activate(ptr: *anyopaque, _: std.mem.Allocator, table: []const u8, _: operation.RequestContext) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqualStrings("physical", table);
            self.active = true;
            self.activations += 1;
        }
        fn open(ptr: *anyopaque, _: std.mem.Allocator, scans: []const reads.RelationalStatementScan, _: @import("../../../raft/read_gate.zig").ReadConsistency) !reads.RelationalStatementRead {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expect(scans.len == 1 or scans.len == 2);
            for (scans) |scan_request| {
                if (scan_request.from.len == 0) self.full_scans += 1 else self.point_scans += 1;
            }
            self.point_absent = scans.len == 1 and std.mem.eql(u8, scans[0].from, "b");
            for (scans) |scan_request| try std.testing.expect(scan_request.opts.include_range_proofs);
            if (!self.active) return error.SqlRangeTrackingRequired;
            for (self.views[0..scans.len]) |*view| view.* = .{ .ptr = ptr, .vtable = &.{ .next = next, .close = close } };
            return .{ .ptr = ptr, .views = self.views[0..scans.len], .vtable = &.{ .close = close, .range_proofs = proofs } };
        }
        fn proofs(ptr: *anyopaque, alloc: std.mem.Allocator, scan_index: usize) ![]reads.RelationalStatementRead.OwnerRangeProof {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = scan_index;
            self.proof_calls += 1;
            if (self.fail_proof_call == self.proof_calls) return error.TestProofUnavailable;
            const observations = try alloc.dupe(@import("antfly_local_sources").api_range_read_guards.Proof, &.{.{ .bucket = 98, .generation = self.generation }});
            return alloc.dupe(reads.RelationalStatementRead.OwnerRangeProof, &.{.{ .fence = .{ .metadata_group_id = 1, .metadata_incarnation = @splat('1'), .catalog_revision = 2, .table_id = 3, .topology_epoch = 4, .route = .{ .group_id = 5, .range_id = 6, .identity_namespace = .{ .table_id = 3, .shard_id = 5, .range_id = 6 } } }, .proofs = observations }});
        }
        fn next(ptr: *anyopaque, alloc: std.mem.Allocator, _: u32) !View.Page {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.pages += 1;
            if (self.emit_row and !self.point_absent) {
                var arena = std.heap.ArenaAllocator.init(alloc);
                errdefer arena.deinit();
                const rows = try arena.allocator().alloc(View.Row, 1);
                rows[0] = .{ .id = "a", .version = 42, .schema_version = 7, .value = try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(), "{\"n\":1}", .{}), .expected_content_digest = @splat(9) };
                return .{ .arena = arena, .rows = rows, .after = null };
            }
            return .{ .arena = std.heap.ArenaAllocator.init(alloc), .rows = &.{}, .after = null };
        }
        fn openNormalize(ptr: *anyopaque, _: std.mem.Allocator, table: []const u8, from: []const u8, to: []const u8, opts: db_types.ScanOptions, _: @import("../../../raft/read_gate.zig").ReadConsistency) !?View {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqualStrings("physical", table);
            const key: []const u8 = if (self.expect_update) "a" else "b";
            try std.testing.expectEqualStrings(key, from);
            try std.testing.expectEqualStrings(if (self.expect_update) "a\x00" else "b\x00", to);
            try std.testing.expectEqual(@as(?u32, 7), opts.relational_query.?.schema_version);
            return .{ .ptr = ptr, .vtable = &.{ .next = undefined, .normalize = normalize, .close = close } };
        }
        fn normalize(ptr: *anyopaque, alloc: std.mem.Allocator, writes: []const db_types.BatchWrite) ![]db_types.BatchWrite {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(usize, 1), writes.len);
            try std.testing.expectEqualStrings(if (self.expect_update) "a" else "b", writes[0].key);
            self.normalizations += 1;
            if (self.apply_default) {
                try std.testing.expectEqualStrings("{}", writes[0].value);
                return alloc.dupe(db_types.BatchWrite, &.{.{ .key = writes[0].key, .value = "{\"n\":5}" }});
            }
            if (self.expect_update) return alloc.dupe(db_types.BatchWrite, &.{.{ .key = "a", .value = "{\"n\":3}" }});
            return alloc.dupe(db_types.BatchWrite, writes);
        }
        fn close(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.closes += 1;
        }
        fn commit(ptr: *anyopaque, _: std.mem.Allocator, _: db_types.TxnId, _: u64, tables: []const contract.TableCommitRequest, _: db_types.SyncLevel) !?contract.CommitOutcome {
            for (tables) |table| try std.testing.expectEqual(.ordinary, table.source_producer);
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.unknown_commit) return error.TestTransportFailure;
            try std.testing.expectEqual(@as(usize, 1), tables.len);
            try std.testing.expectEqualStrings("physical", tables[0].table_name);
            try std.testing.expectEqual(@as(usize, if (self.expect_insert or self.expect_update) 1 else 0), tables[0].writes.len);
            try std.testing.expectEqual(@as(usize, if (self.expect_delete) 1 else 0), tables[0].deletes.len);
            if (self.expect_insert) {
                try std.testing.expectEqualStrings("b", tables[0].writes[0].key);
                if (self.apply_default) try std.testing.expectEqualStrings("{\"n\":5}", tables[0].writes[0].value);
                try std.testing.expectEqual(@as(usize, 1), tables[0].predicates.len);
                try std.testing.expectEqualStrings("b", tables[0].predicates[0].key);
                try std.testing.expectEqual(@as(u64, 0), tables[0].predicates[0].expected_version);
            }
            if (self.expect_update) {
                try std.testing.expectEqualStrings("a", tables[0].writes[0].key);
                try std.testing.expectEqualStrings(if (self.apply_default) "{\"n\":5}" else "{\"n\":3}", tables[0].writes[0].value);
                try std.testing.expectEqual(@as(usize, 1), tables[0].predicates.len);
                try std.testing.expectEqual(@as(u64, 42), tables[0].predicates[0].expected_version);
            }
            if (self.expect_delete) {
                try std.testing.expectEqualStrings("a", tables[0].deletes[0]);
                try std.testing.expectEqual(@as(usize, 1), tables[0].predicates.len);
                try std.testing.expectEqual(@as(u64, 42), tables[0].predicates[0].expected_version);
                try std.testing.expectEqual(@as(?[32]u8, @splat(9)), tables[0].predicates[0].expected_content_digest);
            }
            try std.testing.expectEqual(@as(usize, 1), tables[0].range_guards.len);
            try std.testing.expectEqual(@as(?u64, 1), tables[0].range_guards[0].proofs[0].generation);
            if (self.concurrent_insert) return .{ .conflict = .{ .table_name = "physical", .key = "b", .message = "concurrent insert", .retryable = true } };
            self.commits += 1;
            return .{ .committed = .{ .participant_count = 1 } };
        }
        fn run(adapter: *Adapter, text: []const u8) !void {
            var compiled = try compiler.compile(std.testing.allocator, text, .{});
            defer compiled.deinit();
            // Model HTTP/pgwire guards copied before session attachment.
            const guarded = adapter.backend();
            var result = try adapter.execute(std.testing.allocator, &compiled, &.{}, .{}, guarded);
            defer result.deinit();
            const self: *@This() = @ptrCast(@alignCast(adapter.server.source.ptr));
            self.last_rows = result.output.rows.len;
        }
    };
    var fake: Fake = .{};
    var server = http_server.ApiHttpServer.init(std.testing.allocator, .{}, .{ .ptr = &fake, .vtable = &.{ .status = Fake.status, .system_catalog = Fake.resolve, .supports_query_definitions = true, .admin_snapshot = Fake.snapshot, .free_admin_snapshot = Fake.freeSnapshot } }, .{ .ptr = &fake, .supports_sql_range_guards = true, .vtable = &.{ .lookup = undefined, .scan = undefined, .query = undefined, .open_relational_statement = Fake.open, .open_relational_read = Fake.openNormalize, .open_relational_snapshot_cohort = AdapterTestSnapshot(Fake).capture } }, .{ .ptr = &fake, .supports_sql_range_guards = true, .supports_transaction_producers = true, .vtable = &.{ .batch = undefined, .activate_range_tracking = Fake.activate, .commit_transaction_with_id = Fake.commit } });
    defer server.deinit();
    var identity: ?http_server.AuthenticatedIdentity = null;
    var adapter: Adapter = .{ .server = &server, .identity = &identity, .context = .{} };
    // A provider flag is necessary; merely having callbacks is insufficient.
    server.table_writes.?.supports_sql_range_guards = false;
    try std.testing.expectError(error.SqlRangeTrackingRequired, Fake.run(&adapter, "BEGIN ISOLATION LEVEL SERIALIZABLE"));
    try std.testing.expectError(error.SqlRangeTrackingRequired, Fake.run(&adapter, "MERGE INTO docs d USING docs s ON d._id=s._id WHEN MATCHED THEN DELETE"));
    try std.testing.expect(adapter.result_session_id == null);
    server.table_writes.?.supports_sql_range_guards = true;
    try Fake.run(&adapter, "BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY");
    var session = adapter.result_session_id.?;
    adapter.session_id = &session;
    // Pgwire's mutable lookup path must not rewrite the durable transaction
    // owner scope, including native timing and savepoint commands.
    adapter.session_namespace = "public";
    adapter.namespace = "analytics";
    try Fake.run(&adapter, "SELECT 1");
    try std.testing.expectEqual(@as(usize, 1), fake.snapshots);
    try Fake.run(&adapter, "SET CONSTRAINTS ALL DEFERRED");
    try Fake.run(&adapter, "SAVEPOINT before_read");
    try Fake.run(&adapter, "SET CONSTRAINTS ALL IMMEDIATE");
    try Fake.run(&adapter, "SELECT n FROM docs");
    try Fake.run(&adapter, "ROLLBACK TO before_read");
    {
        const id = try @import("../../distributed_txn.zig").parseTxnIdHex(&session);
        var staged = try server.txn_sessions.cloneSqlStaged(std.testing.allocator, id);
        defer staged.deinit(std.testing.allocator);
        try std.testing.expect(staged.constraint_timing.items[0].deferred);
    }
    // Read observations cannot be erased by rolling back a savepoint.
    try Fake.run(&adapter, "COMMIT");
    try std.testing.expectEqual(@as(usize, 1), fake.commits);
    try std.testing.expectEqual(@as(usize, 1), fake.activations);
    adapter.session_id = null;
    try Fake.run(&adapter, "BEGIN ISOLATION LEVEL READ COMMITTED");
    session = adapter.result_session_id.?;
    adapter.session_id = &session;
    // READ COMMITTED MERGE now uses the coordinated statement-read path.
    try Fake.run(&adapter, "MERGE INTO docs d USING docs s ON d._id=s._id WHEN MATCHED THEN DELETE");
    try Fake.run(&adapter, "ROLLBACK");
    adapter.session_id = null;
    adapter.session_namespace = null;
    adapter.namespace = "public";
    try Fake.run(&adapter, "BEGIN ISOLATION LEVEL REPEATABLE READ");
    session = adapter.result_session_id.?;
    adapter.session_id = &session;
    fake.emit_row = true;
    try Fake.run(&adapter, "SELECT n FROM docs");
    try std.testing.expectEqual(@as(usize, 1), fake.last_rows);
    const before = fake.pages;
    const captures = fake.snapshots;
    fake.generation += 1;
    fake.emit_row = false;
    // REPEATABLE READ forks its original immutable cut after live data changes.
    try Fake.run(&adapter, "SELECT n FROM docs");
    try std.testing.expectEqual(@as(usize, 1), fake.last_rows);
    try std.testing.expect(fake.pages > before);
    try std.testing.expectEqual(captures, fake.snapshots);
    try Fake.run(&adapter, "ROLLBACK");
    try std.testing.expectEqual(@as(usize, 1), fake.commits);
    adapter.session_id = null;
    fake.generation = 1;
    fake.emit_row = true;
    fake.expect_delete = true;
    try Fake.run(&adapter, "BEGIN ISOLATION LEVEL SERIALIZABLE");
    session = adapter.result_session_id.?;
    adapter.session_id = &session;
    try Fake.run(&adapter, "DELETE FROM docs WHERE n = 1 RETURNING n");
    try Fake.run(&adapter, "COMMIT");
    try std.testing.expectEqual(@as(usize, 2), fake.commits);
    adapter.session_id = null;
    try Fake.run(&adapter, "BEGIN ISOLATION LEVEL SERIALIZABLE");
    session = adapter.result_session_id.?;
    adapter.session_id = &session;
    try Fake.run(&adapter, "MERGE INTO docs d USING docs s ON d._id=s._id WHEN MATCHED THEN DELETE");
    try Fake.run(&adapter, "COMMIT");
    try std.testing.expectEqual(@as(usize, 3), fake.commits);
    adapter.session_id = null;
    try Fake.run(&adapter, "MERGE INTO docs d USING docs s ON d._id=s._id WHEN MATCHED THEN DELETE");
    try std.testing.expectEqual(@as(usize, 4), fake.commits);
    try std.testing.expect(adapter.result_session_id == null);
    try std.testing.expectError(error.SqlDivisionByZero, Fake.run(&adapter, "MERGE INTO docs d USING docs s ON d._id=s._id WHEN MATCHED THEN UPDATE SET n=d.n/0"));
    try std.testing.expect(adapter.result_session_id == null);
    try std.testing.expectEqual(@as(usize, 4), fake.commits);
    fake.expect_delete = false;
    fake.expect_insert = true;
    const points_before_insert = fake.point_scans;
    const full_before_insert = fake.full_scans;
    try Fake.run(&adapter, "MERGE INTO docs d USING (SELECT 'b' AS _id, 2 AS n) s ON d._id=s._id WHEN NOT MATCHED THEN INSERT (_id,n) VALUES (s._id,s.n)");
    try std.testing.expectEqual(points_before_insert + 1, fake.point_scans);
    try std.testing.expectEqual(full_before_insert, fake.full_scans);
    try std.testing.expectEqual(@as(usize, 5), fake.commits);
    {
        var compiled = try compiler.compile(std.testing.allocator, "MERGE INTO docs d USING (SELECT 'b' AS _id, 2 AS n) s ON d._id=s._id WHEN NOT MATCHED THEN INSERT (_id,n) VALUES (s._id,s.n) RETURNING d._id, d.n, s.n AS source_n", .{});
        defer compiled.deinit();
        var result = try adapter.execute(std.testing.allocator, &compiled, &.{}, .{}, null);
        defer result.deinit();
        try std.testing.expectEqual(@as(usize, 3), result.output.columns.len);
        try std.testing.expectEqual(@as(usize, 1), result.output.rows.len);
        try std.testing.expectEqualStrings("b", result.output.rows[0][0].string);
        try std.testing.expectEqualStrings("2", result.output.rows[0][1].string);
        try std.testing.expectEqualStrings("2", result.output.rows[0][2].string);
        try std.testing.expectEqual(@as(u64, 1), result.output.rows_affected);
    }
    try std.testing.expectEqual(@as(usize, 6), fake.commits);
    try std.testing.expectError(error.SqlDivisionByZero, Fake.run(&adapter, "MERGE INTO docs d USING (SELECT 'b' AS _id, 2 AS n) s ON d._id=s._id WHEN NOT MATCHED THEN INSERT (_id,n) VALUES (s._id,s.n) RETURNING d.n/0 AS invalid_result"));
    try std.testing.expectEqual(@as(usize, 6), fake.commits);
    try std.testing.expect(adapter.result_session_id == null);
    fake.expect_insert = false;
    fake.expect_update = true;
    const before_returning_normalization = fake.normalizations;
    {
        var compiled = try compiler.compile(std.testing.allocator, "MERGE INTO docs d USING docs s ON d._id=s._id WHEN MATCHED THEN UPDATE SET n=d.n+1 RETURNING d.n AS updated_n, s.n AS source_n", .{});
        defer compiled.deinit();
        var result = try adapter.execute(std.testing.allocator, &compiled, &.{}, .{}, null);
        defer result.deinit();
        try std.testing.expectEqual(@as(usize, 1), result.output.rows.len);
        try std.testing.expectEqualStrings("3", result.output.rows[0][0].string);
        try std.testing.expectEqualStrings("1", result.output.rows[0][1].string);
    }
    try std.testing.expectEqual(before_returning_normalization + 1, fake.normalizations);
    try std.testing.expectEqual(@as(usize, 7), fake.commits);
    fake.expect_update = false;
    fake.expect_delete = true;
    {
        var compiled = try compiler.compile(std.testing.allocator, "MERGE INTO docs d USING docs s ON d._id=s._id WHEN MATCHED THEN DELETE RETURNING d.n AS deleted_n, s.n AS source_n", .{});
        defer compiled.deinit();
        var result = try adapter.execute(std.testing.allocator, &compiled, &.{}, .{}, null);
        defer result.deinit();
        try std.testing.expectEqual(@as(usize, 1), result.output.rows.len);
        try std.testing.expectEqualStrings("1", result.output.rows[0][0].string);
        try std.testing.expectEqualStrings("1", result.output.rows[0][1].string);
    }
    try std.testing.expectEqual(@as(usize, 8), fake.commits);
    fake.expect_delete = false;
    fake.expect_update = true;
    fake.apply_default = true;
    {
        var compiled = try compiler.compile(std.testing.allocator, "MERGE INTO docs d USING docs s ON d._id=s._id WHEN MATCHED THEN UPDATE SET n=DEFAULT RETURNING d.n AS defaulted_n, s.n AS source_n", .{});
        defer compiled.deinit();
        var result = try adapter.execute(std.testing.allocator, &compiled, &.{}, .{}, null);
        defer result.deinit();
        try std.testing.expectEqualStrings("5", result.output.rows[0][0].string);
        try std.testing.expectEqualStrings("1", result.output.rows[0][1].string);
    }
    try std.testing.expectEqual(@as(usize, 9), fake.commits);
    fake.expect_update = false;
    fake.expect_insert = true;
    {
        var compiled = try compiler.compile(std.testing.allocator, "MERGE INTO docs d USING (SELECT 'b' AS _id) s ON d._id=s._id WHEN NOT MATCHED THEN INSERT (_id,n) VALUES (s._id,DEFAULT) RETURNING d.n AS defaulted_n", .{});
        defer compiled.deinit();
        var result = try adapter.execute(std.testing.allocator, &compiled, &.{}, .{}, null);
        defer result.deinit();
        try std.testing.expectEqualStrings("5", result.output.rows[0][0].string);
    }
    try std.testing.expectEqual(@as(usize, 10), fake.commits);
    fake.apply_default = false;
    fake.concurrent_insert = true;
    try std.testing.expectError(error.SqlWriteConflict, Fake.run(&adapter, "MERGE INTO docs d USING (SELECT 'b' AS _id, 2 AS n) s ON d._id=s._id WHEN NOT MATCHED THEN INSERT (_id,n) VALUES (s._id,s.n)"));
    try std.testing.expectEqual(@as(usize, 10), fake.commits);
    fake.concurrent_insert = false;
    fake.expect_insert = false;
    fake.fail_proof_call = fake.proof_calls + 2;
    const closes_before_failed_capture = fake.closes;
    // An unavailable read proof fails the statement before its decision, so
    // it is reported as not applied (`errors.notApplied`).
    try std.testing.expectError(error.SqlMutationNotApplied, Fake.run(&adapter, "MERGE INTO docs d USING docs s ON d._id=s._id WHEN MATCHED THEN DELETE"));
    try std.testing.expect(fake.closes > closes_before_failed_capture);
    try std.testing.expectEqual(@as(usize, 10), fake.commits);
    try std.testing.expect(adapter.result_session_id == null);
    fake.fail_proof_call = null;
    fake.unknown_commit = true;
    try std.testing.expectError(error.SqlTransactionOutcomeUnknown, Fake.run(&adapter, "MERGE INTO docs d USING docs s ON d._id=s._id WHEN MATCHED THEN DELETE"));
    try std.testing.expect(adapter.outcome_transaction_id != null);
    try std.testing.expect(adapter.result_session_id != null);
}

test "SQL API cross-table MERGE retains both source and target range proofs" {
    const reads = @import("antfly_local_sources").api_table_read_source;
    const contract = @import("antfly_local_sources").api_distributed_txn_contract;
    const metadata = @import("../../../metadata/api.zig");
    const compiler = @import("antfly_local_sources").sql_compiler;
    const View = reads.RelationalReadView;
    const Fake = struct {
        const Self = @This();
        const schema = "{\"version\":1,\"storage_mode\":\"relational\",\"default_type\":\"row\",\"document_schemas\":{\"row\":{\"schema\":{\"type\":\"object\",\"properties\":{\"id\":{\"type\":\"keyword\"},\"status\":{\"type\":\"keyword\"}},\"additionalProperties\":false}}}}";
        const State = struct {
            table_id: u64,
            expression_case: bool = false,
            conditional_case: bool = false,
            skip_case: bool = false,
            delete_case: bool = false,
            insert_returning_case: bool = false,
            expression_predicate_case: bool = false,
            grouped_predicate_case: bool = false,
            cte_case: bool = false,
            done: bool = false,
        };
        states: [2]State = undefined,
        views: [2]View = undefined,
        records: [3]@import("antfly_local_sources").common_topology_records.TableRecord = .{
            .{ .table_id = 3, .name = "physical_usage", .schema_json = schema },
            .{ .table_id = 4, .name = "physical_source", .schema_json = schema },
            .{ .table_id = 5, .name = "physical_archive", .schema_json = schema },
        },
        captures: usize = 0,
        commits: usize = 0,
        commit_attempts: usize = 0,
        source_conflict: bool = false,
        unknown_commit: bool = false,
        fail_source_proof: bool = false,
        fail_merge_proof: bool = false,
        proof_failures: usize = 0,
        expression_case: bool = false,
        conditional_case: bool = false,
        skip_case: bool = false,
        delete_case: bool = false,
        returning_case: bool = false,
        insert_returning_case: bool = false,
        expression_predicate_case: bool = false,
        grouped_predicate_case: bool = false,
        cte_case: bool = false,
        prepared_cte_insert_case: bool = false,
        prepared_cte_merge_case: bool = false,
        single_table_graph_case: bool = false,
        prepared_cte_batches: usize = 0,
        archive_id: u64 = 5,
        target_guard: bool = false,
        source_guard: bool = false,
        const SnapshotState = State;
        fn snapshotData(self: *Self, target: reads.RelationalSnapshotTarget) !State {
            try std.testing.expectEqual(@as(u32, 1), target.schema_version);
            const id = target.table_id orelse return error.TestUnexpectedTable;
            return .{ .table_id = id, .expression_case = self.expression_case, .conditional_case = self.conditional_case, .skip_case = self.skip_case, .delete_case = self.delete_case, .insert_returning_case = self.insert_returning_case, .expression_predicate_case = self.expression_predicate_case, .grouped_predicate_case = self.grouped_predicate_case, .cte_case = self.cte_case };
        }
        fn snapshotCaptured(self: *Self) void {
            self.captures += 1;
        }
        fn snapshotOpened(_: *Self, _: *State, _: reads.RelationalStatementScan) !void {}
        fn snapshotNext(_: *Self, data: *State, a: std.mem.Allocator, limit: u32) !View.Page {
            return next(data, a, limit);
        }
        fn snapshotCursorClosed(_: *Self) void {}
        fn activate(_: *anyopaque, _: std.mem.Allocator, _: []const u8, context: operation.RequestContext) !void {
            try context.ensureActive();
        }
        fn checkProofAvailability(self: *Self, table_id: u64) !void {
            if ((table_id != 3 and self.fail_source_proof) or (table_id == 3 and self.prepared_cte_merge_case and self.fail_merge_proof)) {
                self.proof_failures += 1;
                return error.TestProofUnavailable;
            }
        }
        fn snapshotProofs(self: *Self, a: std.mem.Allocator, data: State) ![]reads.RelationalStatementRead.OwnerRangeProof {
            const table_id = data.table_id;
            try self.checkProofAvailability(table_id);
            const group_id: u64 = if (table_id == 3) 5 else if (table_id == 4) 7 else 9;
            const range_id: u64 = if (table_id == 3) 6 else if (table_id == 4) 8 else 10;
            const observations = try a.dupe(@import("antfly_local_sources").api_range_read_guards.Proof, &.{.{ .bucket = @intCast(table_id), .generation = 1 }});
            errdefer a.free(observations);
            return a.dupe(reads.RelationalStatementRead.OwnerRangeProof, &.{.{ .fence = .{ .metadata_group_id = 1, .metadata_incarnation = @splat('1'), .catalog_revision = 2, .table_id = table_id, .topology_epoch = 4, .route = .{ .group_id = group_id, .range_id = range_id, .identity_namespace = .{ .table_id = table_id, .shard_id = group_id, .range_id = range_id } } }, .proofs = observations }});
        }
        fn status(_: *anyopaque) !metadata.MetadataStatus {
            return .{ .metadata_group_id = 1, .metrics = .{} };
        }
        const logical_names = [_][]const u8{ "usage_records", "source_records", "archived_records" };

        fn binding(self: *const Self, index: usize, include_query_definitions: bool) system_catalog.ResolvedTable {
            const record = self.records[index];
            const id = if (index == 2) self.archive_id else record.table_id;
            return .{
                .table_id = id,
                .name = record.name,
                .query_definition = if (include_query_definitions) .{ .table_id = id, .schema_json = schema, .read_schema_json = "", .indexes_json = "{}" } else null,
            };
        }

        fn resolve(ptr: *anyopaque, alloc: std.mem.Allocator, _: operation.RequestContext, call: @import("../../../system_catalog/server_call.zig").Call) ![]u8 {
            const self: *Self = @ptrCast(@alignCast(ptr));
            if (call == .sql_snapshot_cohort) return std.json.Stringify.valueAlloc(alloc, @import("../../../system_catalog/server_call.zig").SqlSnapshotCohort{ .revision = 2, .tables = &.{ .{ .id = 3, .table = "physical_usage", .schema_version = 1, .external = false }, .{ .id = 4, .table = "physical_source", .schema_version = 1, .external = false }, .{ .id = self.archive_id, .table = "physical_archive", .schema_version = 1, .external = false } } }, .{});
            if (call == .write_validation) return std.json.Stringify.valueAlloc(alloc, .{ .schema_json = schema }, .{});
            if (call == .policy_publication_status) return alloc.dupe(u8, "null");
            if (call != .resolve_many) return error.TestUnexpectedCatalogCall;
            const request = call.resolve_many;
            if (request.expected_revision) |revision| try std.testing.expectEqual(@as(u64, 2), revision);
            if (request.storage_names.len != 0) {
                const logical = try alloc.alloc(?[]const u8, request.storage_names.len);
                const storage = if (request.include_storage_bindings) try alloc.alloc(?system_catalog.ResolvedTable, request.storage_names.len) else null;
                for (request.storage_names, logical, 0..) |physical, *out, i| {
                    const index = for (self.records, 0..) |record, index| {
                        if (std.mem.eql(u8, physical, record.name)) break index;
                    } else return error.TestUnexpectedTable;
                    out.* = try (system_catalog.Target{ .table = logical_names[index] }).resourceNameAlloc(alloc);
                    if (storage) |bindings| bindings[i] = self.binding(index, request.include_query_definitions);
                }
                return std.json.Stringify.valueAlloc(alloc, system_catalog.ResolvedMany{ .revision = 2, .tables = &.{}, .logical_names = logical, .storage_tables = storage orelse &.{} }, .{});
            }
            const tables = try alloc.alloc(?system_catalog.ResolvedTable, request.targets.len);
            for (request.targets, tables) |target, *out| {
                const index = for (logical_names, 0..) |name, index| {
                    if (std.mem.eql(u8, target.table, name)) break index;
                } else return error.TestUnexpectedTable;
                out.* = self.binding(index, request.include_query_definitions);
            }
            return std.json.Stringify.valueAlloc(alloc, system_catalog.ResolvedMany{ .revision = 2, .tables = tables }, .{});
        }
        fn snapshot(ptr: *anyopaque) !metadata.AdminSnapshot {
            const self: *Self = @ptrCast(@alignCast(ptr));
            return .{ .status = try status(ptr), .tables = &self.records, .ranges = &.{}, .stores = &.{}, .placement_intents = &.{}, .split_transitions = &.{}, .merge_transitions = &.{} };
        }
        fn freeSnapshot(_: *anyopaque, _: *metadata.AdminSnapshot) void {}
        fn open(ptr: *anyopaque, _: std.mem.Allocator, scans: []const reads.RelationalStatementScan, _: @import("../../../raft/read_gate.zig").ReadConsistency) !reads.RelationalStatementRead {
            const self: *Self = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(usize, if (self.prepared_cte_insert_case or self.single_table_graph_case) 1 else 2), scans.len);
            self.captures += 1;
            for (scans, self.states[0..scans.len], self.views[0..scans.len]) |scan_request, *state, *view| {
                try std.testing.expectEqual(!self.prepared_cte_insert_case, scan_request.opts.include_range_proofs);
                const table_id: u64 = if (std.mem.eql(u8, scan_request.table, "physical_usage")) 3 else if (std.mem.eql(u8, scan_request.table, "physical_source")) 4 else if (std.mem.eql(u8, scan_request.table, "physical_archive")) 5 else return error.TestUnexpectedTable;
                state.* = .{ .table_id = table_id, .expression_case = self.expression_case, .conditional_case = self.conditional_case, .skip_case = self.skip_case, .delete_case = self.delete_case, .insert_returning_case = self.insert_returning_case, .expression_predicate_case = self.expression_predicate_case, .grouped_predicate_case = self.grouped_predicate_case, .cte_case = self.cte_case };
                view.* = .{ .ptr = state, .vtable = &.{ .next = next, .close = close } };
            }
            return .{ .ptr = self, .views = self.views[0..scans.len], .vtable = &.{ .close = close, .range_proofs = proofs } };
        }
        fn proofs(ptr: *anyopaque, alloc: std.mem.Allocator, index: usize) ![]reads.RelationalStatementRead.OwnerRangeProof {
            const self: *Self = @ptrCast(@alignCast(ptr));
            const table_id = self.states[index].table_id;
            try self.checkProofAvailability(table_id);
            const group_id: u64 = if (table_id == 3) 5 else if (table_id == 4) 7 else 9;
            const range_id: u64 = if (table_id == 3) 6 else if (table_id == 4) 8 else 10;
            const observations = try alloc.dupe(@import("antfly_local_sources").api_range_read_guards.Proof, &.{.{ .bucket = @intCast(table_id), .generation = 1 }});
            return alloc.dupe(reads.RelationalStatementRead.OwnerRangeProof, &.{.{ .fence = .{ .metadata_group_id = 1, .metadata_incarnation = @splat('1'), .catalog_revision = 2, .table_id = table_id, .topology_epoch = 4, .route = .{ .group_id = group_id, .range_id = range_id, .identity_namespace = .{ .table_id = table_id, .shard_id = group_id, .range_id = range_id } } }, .proofs = observations }});
        }
        fn next(ptr: *anyopaque, alloc: std.mem.Allocator, _: u32) !View.Page {
            const state: *State = @ptrCast(@alignCast(ptr));
            if (state.done) return .{ .arena = std.heap.ArenaAllocator.init(alloc), .rows = &.{}, .after = null };
            state.done = true;
            var arena = std.heap.ArenaAllocator.init(alloc);
            errdefer arena.deinit();
            const count: usize = if (state.table_id == 3) 1 else 2;
            const rows = try arena.allocator().alloc(View.Row, count);
            for (rows, 0..) |*row, index| {
                const id = if (index == 0) "a" else "b";
                const row_status = if (state.table_id == 3) (if (state.skip_case) "locked" else if (state.expression_predicate_case) "MiXeD" else if (state.conditional_case) "open" else "old") else if (state.cte_case) (if (index == 0) "ready" else "ignored") else if (state.delete_case) (if (index == 0) "deleted" else "new") else if (state.insert_returning_case) (if (index == 0) "ignored" else "ready") else if (state.expression_predicate_case) (if (index == 0) "mixed" else "ready") else if (state.grouped_predicate_case) (if (index == 0) "ready" else "new") else if (state.expression_case) (if (index == 0) "MiXeD" else "ready") else if (state.skip_case) (if (index == 0) "updated" else "ignored") else if (state.conditional_case) (if (index == 0) "updated" else "ready") else if (index == 0) "updated" else "new";
                const value = try std.fmt.allocPrint(arena.allocator(), "{{\"id\":\"{s}\",\"status\":\"{s}\"}}", .{ id, row_status });
                row.* = .{ .id = if (state.table_id == 3) "row-a" else id, .version = 42, .schema_version = 1, .value = try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(), value, .{}), .expected_content_digest = @splat(9) };
            }
            return .{ .arena = arena, .rows = rows, .after = null };
        }
        fn lookupPrimary(_: *anyopaque, alloc: std.mem.Allocator, table: []const u8, key: []const u8, options: db_types.LookupOptions, _: @import("../../../raft/read_gate.zig").ReadConsistency) !?reads.LookupResponse {
            try std.testing.expect(options.include_primary_digest);
            try std.testing.expect(!options.include_all_fields);
            try std.testing.expectEqualStrings("physical_usage", table);
            if (!std.mem.eql(u8, key, "row-a")) return null;
            return .{ .json = try alloc.dupe(u8, "{}"), .version = 42, .expected_content_digest = @splat(9) };
        }
        fn openNormalize(ptr: *anyopaque, _: std.mem.Allocator, table: []const u8, _: []const u8, _: []const u8, _: db_types.ScanOptions, _: @import("../../../raft/read_gate.zig").ReadConsistency) !?View {
            const self: *Self = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqualStrings(if (self.prepared_cte_insert_case) "physical_archive" else "physical_usage", table);
            return .{ .ptr = ptr, .vtable = &.{ .next = undefined, .normalize = normalize, .close = close } };
        }
        fn normalize(ptr: *anyopaque, alloc: std.mem.Allocator, writes: []const db_types.BatchWrite) ![]db_types.BatchWrite {
            const self: *Self = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(usize, if (self.skip_case or self.delete_case) 0 else if (self.returning_case or self.insert_returning_case or self.cte_case or self.prepared_cte_insert_case or self.prepared_cte_merge_case) 1 else 2), writes.len);
            return alloc.dupe(db_types.BatchWrite, writes);
        }
        fn close(_: *anyopaque) void {}
        fn commitBatch(ptr: *anyopaque, alloc: std.mem.Allocator, tables: []const contract.TableCommitRequest, _: db_types.SyncLevel) !?contract.CommitOutcome {
            const self: *Self = @ptrCast(@alignCast(ptr));
            try std.testing.expect(self.prepared_cte_insert_case);
            try std.testing.expectEqual(@as(usize, 1), tables.len);
            const table = tables[0];
            try std.testing.expectEqualStrings("physical_archive", table.table_name);
            try std.testing.expectEqual(@as(usize, 1), table.writes.len);
            try std.testing.expectEqual(@as(usize, 0), table.deletes.len);
            try std.testing.expect(self.states[0].done);
            const row = try std.json.parseFromSlice(std.json.Value, alloc, table.writes[0].value, .{});
            defer row.deinit();
            try std.testing.expectEqualStrings("a", row.value.object.get("id").?.string);
            self.prepared_cte_batches += 1;
            return .{ .committed = .{ .participant_count = 1 } };
        }
        fn commit(ptr: *anyopaque, alloc: std.mem.Allocator, _: db_types.TxnId, _: u64, tables: []const contract.TableCommitRequest, _: db_types.SyncLevel) !?contract.CommitOutcome {
            for (tables) |table| try std.testing.expectEqual(.ordinary, table.source_producer);
            const self: *Self = @ptrCast(@alignCast(ptr));
            if (self.prepared_cte_merge_case) {
                try std.testing.expectEqual(@as(usize, 1), tables.len);
                const table = tables[0];
                try std.testing.expectEqualStrings("physical_usage", table.table_name);
                try std.testing.expect(table.range_guards.len != 0);
                for (table.range_guards) |guard| {
                    try std.testing.expectEqual(@as(u64, 3), guard.fence.table_id);
                    try std.testing.expectEqual(@as(u64, 3), guard.fence.route.identity_namespace.table_id);
                    try std.testing.expectEqual(@as(?u64, 1), guard.proofs[0].generation);
                }
                try std.testing.expectEqual(@as(usize, 1), table.writes.len);
                try std.testing.expectEqual(@as(usize, 1), table.predicates.len);
                try std.testing.expectEqualStrings("row-a", table.writes[0].key);
                try std.testing.expectEqual(@as(u64, 42), table.predicates[0].expected_version);
                const row = try std.json.parseFromSlice(std.json.Value, alloc, table.writes[0].value, .{});
                defer row.deinit();
                try std.testing.expectEqualStrings("old", row.value.object.get("status").?.string);
                self.commit_attempts += 1;
                if (self.source_conflict) return .{ .conflict = .{ .table_name = "physical_usage", .key = "row-a", .message = "self-read range changed", .retryable = true } };
                if (self.unknown_commit) return error.TestTransportFailure;
                self.commits += 1;
                return .{ .committed = .{ .participant_count = 1 } };
            }
            try std.testing.expectEqual(@as(usize, 2), tables.len);
            for (tables) |table| {
                if (std.mem.eql(u8, table.table_name, "physical_usage")) {
                    self.target_guard = table.range_guards.len != 0;
                    for (table.range_guards) |guard| {
                        try std.testing.expectEqual(@as(u64, 3), guard.fence.table_id);
                        try std.testing.expectEqual(@as(u64, 3), guard.fence.route.identity_namespace.table_id);
                        try std.testing.expectEqual(@as(u64, 5), guard.fence.route.group_id);
                        try std.testing.expectEqual(@as(u64, 6), guard.fence.route.range_id);
                        try std.testing.expectEqual(@as(?u64, 1), guard.proofs[0].generation);
                    }
                    try std.testing.expectEqual(@as(usize, if (self.skip_case or self.delete_case) 0 else if (self.returning_case or self.insert_returning_case or self.cte_case) 1 else 2), table.writes.len);
                    try std.testing.expectEqual(@as(usize, if (self.skip_case) 0 else if (self.returning_case or self.delete_case or self.insert_returning_case or self.cte_case) 1 else 2), table.predicates.len);
                    try std.testing.expectEqual(@as(usize, @intFromBool(self.delete_case)), table.deletes.len);
                    if (self.delete_case) try std.testing.expectEqualStrings("row-a", table.deletes[0]);
                    var matched = false;
                    var inserted = false;
                    for (table.predicates) |predicate| {
                        if (std.mem.eql(u8, predicate.key, "row-a")) {
                            try std.testing.expectEqual(@as(u64, 42), predicate.expected_version);
                            try std.testing.expectEqual(@as(?[32]u8, @splat(9)), predicate.expected_content_digest);
                            matched = true;
                        } else {
                            try std.testing.expectEqual(@as(u64, 0), predicate.expected_version);
                            inserted = true;
                        }
                    }
                    if (self.returning_case or self.delete_case or self.cte_case) {
                        try std.testing.expect(matched and !inserted);
                    } else if (self.insert_returning_case) {
                        try std.testing.expect(!matched and inserted);
                    } else if (!self.skip_case) try std.testing.expect(matched and inserted);
                    for (table.writes) |write| {
                        const parsed = try std.json.parseFromSlice(std.json.Value, alloc, write.value, .{});
                        defer parsed.deinit();
                        const id = parsed.value.object.get("id").?.string;
                        const status_value = parsed.value.object.get("status").?.string;
                        if (std.mem.eql(u8, id, "a")) {
                            try std.testing.expectEqualStrings("row-a", write.key);
                            try std.testing.expectEqualStrings(if (self.expression_case or self.expression_predicate_case) "mixed" else if (self.grouped_predicate_case or self.cte_case) "ready" else "updated", status_value);
                        } else {
                            try std.testing.expectEqualStrings("b", id);
                            try std.testing.expectEqualStrings(if (self.expression_case) "READY" else if (self.conditional_case or self.insert_returning_case or self.expression_predicate_case) "ready" else "new", status_value);
                        }
                    }
                } else if (std.mem.eql(u8, table.table_name, "physical_source") or std.mem.eql(u8, table.table_name, "physical_archive")) {
                    const source_id: u64 = if (self.cte_case) 5 else 4;
                    const source_group: u64 = if (self.cte_case) 9 else 7;
                    const source_range: u64 = if (self.cte_case) 10 else 8;
                    try std.testing.expectEqualStrings(if (self.cte_case) "physical_archive" else "physical_source", table.table_name);
                    self.source_guard = table.range_guards.len != 0;
                    for (table.range_guards) |guard| {
                        try std.testing.expectEqual(source_id, guard.fence.table_id);
                        try std.testing.expectEqual(source_id, guard.fence.route.identity_namespace.table_id);
                        try std.testing.expectEqual(source_group, guard.fence.route.group_id);
                        try std.testing.expectEqual(source_range, guard.fence.route.range_id);
                        try std.testing.expectEqual(@as(?u64, 1), guard.proofs[0].generation);
                    }
                    try std.testing.expectEqual(@as(usize, 0), table.writes.len);
                } else return error.TestUnexpectedTable;
            }
            self.commit_attempts += 1;
            if (self.source_conflict) return .{ .conflict = .{ .table_name = if (self.cte_case) "physical_archive" else "physical_source", .key = "b", .message = "source range changed", .retryable = true } };
            if (self.unknown_commit) return error.TestTransportFailure;
            self.commits += 1;
            return .{ .committed = .{ .participant_count = 2 } };
        }
    };
    const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, @import("antfly_local_sources").sql_parity_fixtures.inventory, .{});
    defer parsed.deinit();
    const sql = for (parsed.value.object.get("entries").?.array.items) |entry| {
        if (std.mem.eql(u8, entry.object.get("id").?.string, "sql-0579")) break entry.object.get("sql").?.string;
    } else return error.TestMissingCorpusCase;
    const expression_sql = for (parsed.value.object.get("entries").?.array.items) |entry| {
        if (std.mem.eql(u8, entry.object.get("id").?.string, "sql-0585")) break entry.object.get("sql").?.string;
    } else return error.TestMissingCorpusCase;
    const conditional_sql = for (parsed.value.object.get("entries").?.array.items) |entry| {
        if (std.mem.eql(u8, entry.object.get("id").?.string, "sql-0581")) break entry.object.get("sql").?.string;
    } else return error.TestMissingCorpusCase;
    const returning_sql = for (parsed.value.object.get("entries").?.array.items) |entry| {
        if (std.mem.eql(u8, entry.object.get("id").?.string, "sql-0584")) break entry.object.get("sql").?.string;
    } else return error.TestMissingCorpusCase;
    var fake: Fake = .{};
    var backend_runtime = try @import("antfly_local_sources").storage_background_runtime.BackendRuntimeHandle.init(std.testing.allocator, .{ .backend = .io_threaded });
    defer backend_runtime.deinit();
    var prepared_backend = @import("antfly_local_sources").storage_mem_backend.Backend.init(std.testing.allocator, .{});
    defer prepared_backend.close();
    var prepared_store = try prepared_backend.runtimeStore(std.testing.allocator, .{ .name = "merge-prepared-test" });
    defer prepared_store.deinit();
    var prepared_durable = @import("../../transactions.zig").DurableSessionStore.initRuntime(std.testing.allocator, &prepared_store);
    var server = http_server.ApiHttpServer.init(std.testing.allocator, .{ .backend_runtime = backend_runtime.ptr(), .session_store = &prepared_durable }, .{ .ptr = &fake, .vtable = &.{ .status = Fake.status, .system_catalog = Fake.resolve, .supports_query_definitions = true, .admin_snapshot = Fake.snapshot, .free_admin_snapshot = Fake.freeSnapshot } }, .{ .ptr = &fake, .supports_sql_range_guards = true, .vtable = &.{ .lookup = Fake.lookupPrimary, .scan = undefined, .query = undefined, .open_relational_statement = Fake.open, .open_relational_read = Fake.openNormalize, .open_relational_snapshot_cohort = AdapterTestSnapshot(Fake).capture } }, .{ .ptr = &fake, .supports_sql_range_guards = true, .supports_transaction_producers = true, .vtable = &.{ .batch = undefined, .activate_range_tracking = Fake.activate, .commit_batch = Fake.commitBatch, .commit_transaction_with_id = Fake.commit } });
    defer server.deinit();
    var permissions = [_]@import("../../../usermgr/mod.zig").Permission{
        .{ .resource = @constCast("*"), .resource_type = .table, .type = .read },
        .{ .resource = @constCast("*"), .resource_type = .table, .type = .write },
    };
    var identity = try http_server.cloneCatalogIdentity(std.testing.allocator, .{ .username = @constCast("merge_writer"), .permissions = &permissions });
    defer if (identity) |*owned| owned.deinit(std.testing.allocator);
    var adapter: Adapter = .{ .server = &server, .identity = &identity, .context = .{} };
    var compiled = try compiler.compile(std.testing.allocator, sql, .{});
    defer compiled.deinit();
    {
        var result = try adapter.execute(std.testing.allocator, &compiled, &.{}, .{}, null);
        defer result.deinit();
        try std.testing.expectEqual(@as(u64, 2), result.output.rows_affected);
    }
    try std.testing.expectEqual(@as(usize, 1), fake.captures);
    try std.testing.expectEqual(@as(usize, 1), fake.commits);
    try std.testing.expectEqual(@as(usize, 1), fake.commit_attempts);
    try std.testing.expect(fake.target_guard and fake.source_guard);
    fake.source_conflict = true;
    try std.testing.expectError(error.SqlWriteConflict, adapter.execute(std.testing.allocator, &compiled, &.{}, .{}, null));
    try std.testing.expectEqual(@as(usize, 2), fake.captures);
    try std.testing.expectEqual(@as(usize, 2), fake.commit_attempts);
    try std.testing.expectEqual(@as(usize, 1), fake.commits);
    fake.source_conflict = false;
    fake.unknown_commit = true;
    try std.testing.expectError(error.SqlTransactionOutcomeUnknown, adapter.execute(std.testing.allocator, &compiled, &.{}, .{}, null));
    try std.testing.expectEqual(@as(usize, 3), fake.captures);
    try std.testing.expectEqual(@as(usize, 3), fake.commit_attempts);
    try std.testing.expectEqual(@as(usize, 1), fake.commits);
    fake.unknown_commit = false;
    {
        const Replicated = struct {
            const Erased = @import("antfly_local_sources").storage_backend_erased;
            const records = @import("../../../metadata/transaction_session_record.zig");
            const group: u64 = 7;
            store: *Erased.Store,
            lose_ack_at: ?usize = null,
            writes: usize = 0,
            apply_lost_write: bool = false,

            fn read(ptr: *anyopaque, _: std.mem.Allocator) !Erased.ReadTxn {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                return self.store.beginRead();
            }

            fn term(_: *anyopaque, context: operation.RequestContext) !?u64 {
                try context.ensureActive();
                return 1;
            }

            fn propose(ptr: *anyopaque, bytes: []const u8, expected: u64, submitted: *bool, context: operation.RequestContext) !bool {
                if ((try term(ptr, context)) != expected) return error.NotLeader;
                const self: *@This() = @ptrCast(@alignCast(ptr));
                submitted.* = true;
                self.writes += 1;
                const lose_ack = self.lose_ack_at == self.writes;
                if (lose_ack and !self.apply_lost_write) return error.TestLostAcknowledgement;
                var write = try self.store.beginWrite();
                var active = true;
                defer if (active) write.abort();
                const applied = try records.apply(&write, std.testing.allocator, group, bytes);
                try write.commit();
                active = false;
                if (lose_ack) return error.TestLostAcknowledgement;
                return applied;
            }
        };
        const a = std.testing.allocator;
        var physical = try prepared_backend.runtimeStore(a, .{ .name = "merge-session-lost-ack" });
        defer physical.deinit();
        var host: Replicated = .{ .store = &physical };
        var replicated: @import("../../../metadata/transaction_session_store.zig").Store = .{
            .host = .{ .ptr = &host, .read = Replicated.read, .term = Replicated.term, .propose = Replicated.propose },
            .group = Replicated.group,
        };
        var logical = replicated.runtime(a);
        defer logical.deinit();
        var durable = @import("../../transactions.zig").DurableSessionStore.initRuntime(a, &logical);
        const previous_store = server.txn_sessions.durable;
        const previous_scope = server.txn_sessions.durable_scope;
        server.txn_sessions.durable = &durable;
        server.txn_sessions.durable_scope = .cluster_shared;
        defer {
            server.txn_sessions.durable = previous_store;
            server.txn_sessions.durable_scope = previous_scope;
        }
        var begin = try compiler.compile(a, "BEGIN ISOLATION LEVEL SERIALIZABLE", .{});
        defer begin.deinit();
        var commit = try compiler.compile(a, "COMMIT", .{});
        defer commit.deinit();
        const attempts = fake.commit_attempts;
        const previous_fake = fake;
        defer fake = previous_fake;
        for ([_]usize{ 1, 2, 2 }, [_]bool{ true, false, true }) |write_number, apply_lost_write| {
            var client: Adapter = .{ .server = &server, .identity = &identity, .context = .{} };
            var begun = try client.execute(a, &begin, &.{}, .{}, null);
            defer begun.deinit();
            const encoded_id = client.result_session_id.?;
            const id = try @import("../../distributed_txn.zig").parseTxnIdHex(&encoded_id);
            client.session_id = &encoded_id;
            var staged = try client.execute(a, &compiled, &.{}, .{}, null);
            defer staged.deinit();
            host.lose_ack_at = host.writes + write_number;
            host.apply_lost_write = apply_lost_write;
            try std.testing.expectError(error.SqlTransactionOutcomeUnknown, client.execute(a, &commit, &.{}, .{}, null));
            try std.testing.expectEqual(encoded_id, client.outcome_transaction_id.?);
            try std.testing.expectEqual(attempts, fake.commit_attempts);
            var persisted = (try durable.load(id)).?;
            defer persisted.deinit(a);
            try std.testing.expect(persisted.commit_body_digest != null);
            try std.testing.expectEqual(write_number == 2 and apply_lost_write, persisted.commit_execution_started);
            if (persisted.commit_execution_started) {
                client.outcome_transaction_id = null;
                try std.testing.expectError(error.SqlTransactionOutcomeUnknown, client.execute(a, &commit, &.{}, .{}, null));
                try std.testing.expectEqual(encoded_id, client.outcome_transaction_id.?);
            }
        }
    }
    fake.fail_source_proof = true;
    try std.testing.expectError(error.SqlMutationNotApplied, adapter.execute(std.testing.allocator, &compiled, &.{}, .{}, null));
    try std.testing.expectEqual(@as(usize, 1), fake.proof_failures);
    try std.testing.expectEqual(@as(usize, 4), fake.captures);
    try std.testing.expectEqual(@as(usize, 3), fake.commit_attempts);
    try std.testing.expectEqual(@as(usize, 1), fake.commits);
    fake.fail_source_proof = false;
    const target_resource = try (system_catalog.Target{ .table = "usage_records" }).resourceNameAlloc(std.testing.allocator);
    defer std.testing.allocator.free(target_resource);
    var target_only = [_]@import("../../../usermgr/mod.zig").Permission{
        .{ .resource = target_resource, .resource_type = .table, .type = .read },
        .{ .resource = target_resource, .resource_type = .table, .type = .write },
    };
    if (identity) |*owned| owned.deinit(std.testing.allocator);
    identity = null;
    identity = try http_server.cloneCatalogIdentity(std.testing.allocator, .{ .username = @constCast("merge_writer"), .permissions = &target_only });
    try std.testing.expectError(error.Forbidden, adapter.execute(std.testing.allocator, &compiled, &.{}, .{}, null));
    try std.testing.expectEqual(@as(usize, 4), fake.captures);
    try std.testing.expectEqual(@as(usize, 1), fake.commits);
    try std.testing.expectEqual(@as(usize, 3), fake.commit_attempts);
    const httpx = @import("httpx");
    var handler = @import("../../httpx_handler.zig").AntflyApiHandler{ .api_server = &server };
    for ([_]struct { id: []const u8, node: []const u8, source: []const u8 }{
        .{ .id = "sql-0068", .node = "Update", .source = "archived_records" },
        .{ .id = "sql-0069", .node = "Merge", .source = "source_records" },
    }) |case| {
        // The exact two-table UPDATE-with-subquery and MERGE plans bind both
        // catalog identities through HTTP without opening a statement capture
        // or entering the distributed commit path.
        const explain_sql = for (parsed.value.object.get("entries").?.array.items) |entry| {
            if (std.mem.eql(u8, entry.object.get("id").?.string, case.id)) break entry.object.get("sql").?.string;
        } else return error.TestMissingCorpusCase;
        const explain_body = try std.json.Stringify.valueAlloc(std.testing.allocator, .{ .statement = explain_sql }, .{});
        defer std.testing.allocator.free(explain_body);
        var explain_request = try httpx.Request.init(std.testing.allocator, .POST, "http://127.0.0.1/db/v1/sql");
        defer explain_request.deinit();
        explain_request.body = explain_body;
        var explain_context = httpx.Context.init(std.testing.allocator, std.testing.io, &explain_request);
        defer explain_context.deinit();
        var explain_response = try handler.executeSQL(&explain_context);
        defer explain_response.deinit();
        if (explain_response.status.code != 200) std.debug.print("{s}: {s}\n", .{ case.id, explain_response.body orelse "" });
        try std.testing.expectEqual(@as(u16, 200), explain_response.status.code);
        const explained = try std.json.parseFromSlice(wire.SQLResponse, std.testing.allocator, explain_response.body.?, .{});
        defer explained.deinit();
        try std.testing.expectEqualStrings("EXPLAIN", explained.value.command_tag);
        try std.testing.expect(std.mem.indexOf(u8, explained.value.rows[0][0].string, case.node) != null);
        try std.testing.expect(std.mem.indexOf(u8, explained.value.rows[0][0].string, case.source) != null);
        try std.testing.expectEqual(@as(usize, 4), fake.captures);
        try std.testing.expectEqual(@as(usize, 3), fake.commit_attempts);
    }
    const body = try std.json.Stringify.valueAlloc(std.testing.allocator, .{ .statement = sql }, .{});
    defer std.testing.allocator.free(body);
    var request = try httpx.Request.init(std.testing.allocator, .POST, "http://127.0.0.1/db/v1/sql");
    defer request.deinit();
    request.body = body;
    var context = httpx.Context.init(std.testing.allocator, std.testing.io, &request);
    defer context.deinit();
    var response = try handler.executeSQL(&context);
    defer response.deinit();
    try std.testing.expectEqual(@as(u16, 200), response.status.code);
    const output = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, response.body.?, .{});
    defer output.deinit();
    try std.testing.expectEqual(@as(i64, 2), output.value.object.get("rows_affected").?.integer);
    try std.testing.expectEqual(@as(usize, 5), fake.captures);
    try std.testing.expectEqual(@as(usize, 4), fake.commit_attempts);
    try std.testing.expectEqual(@as(usize, 2), fake.commits);
    for ([_]struct { conflict: bool, code: []const u8, retryable: bool }{
        .{ .conflict = true, .code = "40001", .retryable = true },
        .{ .conflict = false, .code = "40003", .retryable = false },
    }) |fault| {
        fake.source_conflict = fault.conflict;
        fake.unknown_commit = !fault.conflict;
        var fault_request = try httpx.Request.init(std.testing.allocator, .POST, "http://127.0.0.1/db/v1/sql");
        defer fault_request.deinit();
        fault_request.body = body;
        var fault_context = httpx.Context.init(std.testing.allocator, std.testing.io, &fault_request);
        defer fault_context.deinit();
        var fault_response = try handler.executeSQL(&fault_context);
        defer fault_response.deinit();
        try std.testing.expectEqual(@as(u16, 409), fault_response.status.code);
        const parsed_fault = try std.json.parseFromSlice(wire.SQLDiagnostic, std.testing.allocator, fault_response.body.?, .{});
        defer parsed_fault.deinit();
        try std.testing.expectEqualStrings(fault.code, parsed_fault.value.code);
        try std.testing.expectEqual(@as(?bool, fault.retryable), parsed_fault.value.retryable);
        if (!fault.conflict) try std.testing.expectEqual(@as(usize, 32), parsed_fault.value.transaction_id.?.len);
    }
    try std.testing.expectEqual(@as(usize, 7), fake.captures);
    try std.testing.expectEqual(@as(usize, 6), fake.commit_attempts);
    try std.testing.expectEqual(@as(usize, 2), fake.commits);
    fake.unknown_commit = false;
    var prepare_request = try httpx.Request.init(std.testing.allocator, .POST, "http://127.0.0.1/db/v1/sql/prepared");
    defer prepare_request.deinit();
    prepare_request.body = body;
    var prepare_context = httpx.Context.init(std.testing.allocator, std.testing.io, &prepare_request);
    defer prepare_context.deinit();
    var prepare_response = try handler.prepareSQL(&prepare_context);
    defer prepare_response.deinit();
    try std.testing.expectEqual(@as(u16, 200), prepare_response.status.code);
    const prepared = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, prepare_response.body.?, .{});
    defer prepared.deinit();
    const prepared_id = prepared.value.object.get("prepared_id").?.string;
    var durable_prepared = try @import("../session/prepared.zig").load(&prepared_durable, std.testing.allocator, prepared_id, "", server.localSessionNodeId(), 0);
    defer durable_prepared.deinit();
    try std.testing.expectEqual(@as(usize, 2), durable_prepared.value.bindings.len);
    try std.testing.expectEqualStrings("usage_records", durable_prepared.value.bindings[0].name);
    try std.testing.expectEqualStrings("source_records", durable_prepared.value.bindings[1].name);
    try std.testing.expectEqual(@as(u64, 3), durable_prepared.value.bindings[0].id);
    try std.testing.expectEqual(@as(u64, 4), durable_prepared.value.bindings[1].id);
    try std.testing.expectEqual(@as(usize, 7), fake.captures);
    try std.testing.expectEqual(@as(usize, 6), fake.commit_attempts);
    const execute_url = try std.fmt.allocPrint(std.testing.allocator, "http://127.0.0.1/db/v1/sql/prepared/{s}/execute", .{prepared_id});
    defer std.testing.allocator.free(execute_url);
    var execute_request = try httpx.Request.init(std.testing.allocator, .POST, execute_url);
    defer execute_request.deinit();
    execute_request.body = "{}";
    var execute_context = httpx.Context.init(std.testing.allocator, std.testing.io, &execute_request);
    defer execute_context.deinit();
    var execute_response = try handler.executePreparedSQL(&execute_context, prepared_id);
    defer execute_response.deinit();
    try std.testing.expectEqual(@as(u16, 200), execute_response.status.code);
    const executed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, execute_response.body.?, .{});
    defer executed.deinit();
    try std.testing.expectEqual(@as(i64, 2), executed.value.object.get("rows_affected").?.integer);
    try std.testing.expectEqual(@as(usize, 8), fake.captures);
    try std.testing.expectEqual(@as(usize, 7), fake.commit_attempts);
    try std.testing.expectEqual(@as(usize, 3), fake.commits);
    fake.expression_case = true;
    const expression_body = try std.json.Stringify.valueAlloc(std.testing.allocator, .{ .statement = expression_sql }, .{});
    defer std.testing.allocator.free(expression_body);
    var expression_request = try httpx.Request.init(std.testing.allocator, .POST, "http://127.0.0.1/db/v1/sql");
    defer expression_request.deinit();
    expression_request.body = expression_body;
    var expression_context = httpx.Context.init(std.testing.allocator, std.testing.io, &expression_request);
    defer expression_context.deinit();
    var expression_response = try handler.executeSQL(&expression_context);
    defer expression_response.deinit();
    try std.testing.expectEqual(@as(u16, 200), expression_response.status.code);
    const expression_output = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, expression_response.body.?, .{});
    defer expression_output.deinit();
    try std.testing.expectEqual(@as(i64, 2), expression_output.value.object.get("rows_affected").?.integer);
    try std.testing.expectEqual(@as(usize, 9), fake.captures);
    try std.testing.expectEqual(@as(usize, 8), fake.commit_attempts);
    try std.testing.expectEqual(@as(usize, 4), fake.commits);
    fake.expression_case = false;
    fake.conditional_case = true;
    const conditional_body = try std.json.Stringify.valueAlloc(std.testing.allocator, .{ .statement = conditional_sql }, .{});
    defer std.testing.allocator.free(conditional_body);
    var conditional_request = try httpx.Request.init(std.testing.allocator, .POST, "http://127.0.0.1/db/v1/sql");
    defer conditional_request.deinit();
    conditional_request.body = conditional_body;
    var conditional_context = httpx.Context.init(std.testing.allocator, std.testing.io, &conditional_request);
    defer conditional_context.deinit();
    var conditional_response = try handler.executeSQL(&conditional_context);
    defer conditional_response.deinit();
    try std.testing.expectEqual(@as(u16, 200), conditional_response.status.code);
    const conditional_output = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, conditional_response.body.?, .{});
    defer conditional_output.deinit();
    try std.testing.expectEqual(@as(i64, 2), conditional_output.value.object.get("rows_affected").?.integer);
    try std.testing.expectEqual(@as(usize, 10), fake.captures);
    try std.testing.expectEqual(@as(usize, 9), fake.commit_attempts);
    try std.testing.expectEqual(@as(usize, 5), fake.commits);
    fake.skip_case = true;
    var skipped_request = try httpx.Request.init(std.testing.allocator, .POST, "http://127.0.0.1/db/v1/sql");
    defer skipped_request.deinit();
    skipped_request.body = conditional_body;
    var skipped_context = httpx.Context.init(std.testing.allocator, std.testing.io, &skipped_request);
    defer skipped_context.deinit();
    var skipped_response = try handler.executeSQL(&skipped_context);
    defer skipped_response.deinit();
    try std.testing.expectEqual(@as(u16, 200), skipped_response.status.code);
    const skipped_output = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, skipped_response.body.?, .{});
    defer skipped_output.deinit();
    try std.testing.expectEqual(@as(i64, 0), skipped_output.value.object.get("rows_affected").?.integer);
    try std.testing.expectEqual(@as(usize, 11), fake.captures);
    try std.testing.expectEqual(@as(usize, 10), fake.commit_attempts);
    try std.testing.expectEqual(@as(usize, 6), fake.commits);
    fake.conditional_case = false;
    fake.skip_case = false;
    fake.returning_case = true;
    const returning_body = try std.json.Stringify.valueAlloc(std.testing.allocator, .{ .statement = returning_sql }, .{});
    defer std.testing.allocator.free(returning_body);
    var returning_request = try httpx.Request.init(std.testing.allocator, .POST, "http://127.0.0.1/db/v1/sql");
    defer returning_request.deinit();
    returning_request.body = returning_body;
    var returning_context = httpx.Context.init(std.testing.allocator, std.testing.io, &returning_request);
    defer returning_context.deinit();
    var returning_response = try handler.executeSQL(&returning_context);
    defer returning_response.deinit();
    try std.testing.expectEqual(@as(u16, 200), returning_response.status.code);
    const returning_output = try std.json.parseFromSlice(wire.SQLResponse, std.testing.allocator, returning_response.body.?, .{});
    defer returning_output.deinit();
    try std.testing.expectEqual(@as(i64, 1), returning_output.value.rows_affected);
    try std.testing.expectEqual(@as(usize, 1), returning_output.value.rows.len);
    try std.testing.expectEqualStrings("a", returning_output.value.rows[0][0].string);
    try std.testing.expectEqualStrings("updated", returning_output.value.rows[0][1].string);
    try std.testing.expectEqual(@as(usize, 12), fake.captures);
    try std.testing.expectEqual(@as(usize, 11), fake.commit_attempts);
    try std.testing.expectEqual(@as(usize, 7), fake.commits);
    fake.returning_case = false;
    fake.insert_returning_case = true;
    const insert_returning_sql = for (parsed.value.object.get("entries").?.array.items) |entry| {
        if (std.mem.eql(u8, entry.object.get("id").?.string, "sql-0590")) break entry.object.get("sql").?.string;
    } else return error.TestMissingCorpusCase;
    const insert_returning_body = try std.json.Stringify.valueAlloc(std.testing.allocator, .{ .statement = insert_returning_sql }, .{});
    defer std.testing.allocator.free(insert_returning_body);
    const captures_before_insert_returning = fake.captures;
    const attempts_before_insert_returning = fake.commit_attempts;
    const commits_before_insert_returning = fake.commits;
    fake.target_guard = false;
    fake.source_guard = false;
    var insert_returning_request = try httpx.Request.init(std.testing.allocator, .POST, "http://127.0.0.1/db/v1/sql");
    defer insert_returning_request.deinit();
    insert_returning_request.body = insert_returning_body;
    var insert_returning_context = httpx.Context.init(std.testing.allocator, std.testing.io, &insert_returning_request);
    defer insert_returning_context.deinit();
    var insert_returning_response = try handler.executeSQL(&insert_returning_context);
    defer insert_returning_response.deinit();
    try std.testing.expectEqual(@as(u16, 200), insert_returning_response.status.code);
    const insert_returning_output = try std.json.parseFromSlice(wire.SQLResponse, std.testing.allocator, insert_returning_response.body.?, .{});
    defer insert_returning_output.deinit();
    try std.testing.expectEqual(@as(i64, 1), insert_returning_output.value.rows_affected);
    try std.testing.expectEqual(@as(usize, 1), insert_returning_output.value.rows.len);
    try std.testing.expectEqualStrings("b", insert_returning_output.value.rows[0][0].string);
    try std.testing.expectEqualStrings("ready", insert_returning_output.value.rows[0][1].string);
    try std.testing.expectEqual(captures_before_insert_returning + 1, fake.captures);
    try std.testing.expectEqual(attempts_before_insert_returning + 1, fake.commit_attempts);
    try std.testing.expectEqual(commits_before_insert_returning + 1, fake.commits);
    try std.testing.expect(fake.target_guard and fake.source_guard);
    fake.insert_returning_case = false;
    var predicate_sql: [2][]const u8 = undefined;
    for ([_][]const u8{ "sql-0587", "sql-0588" }, 0..) |case_id, case_index| {
        predicate_sql[case_index] = for (parsed.value.object.get("entries").?.array.items) |entry| {
            if (std.mem.eql(u8, entry.object.get("id").?.string, case_id)) break entry.object.get("sql").?.string;
        } else return error.TestMissingCorpusCase;
        fake.expression_predicate_case = case_index == 0;
        fake.grouped_predicate_case = case_index == 1;
        const predicate_body = try std.json.Stringify.valueAlloc(std.testing.allocator, .{ .statement = predicate_sql[case_index] }, .{});
        defer std.testing.allocator.free(predicate_body);
        const captures_before_predicate = fake.captures;
        const attempts_before_predicate = fake.commit_attempts;
        const commits_before_predicate = fake.commits;
        fake.target_guard = false;
        fake.source_guard = false;
        var predicate_request = try httpx.Request.init(std.testing.allocator, .POST, "http://127.0.0.1/db/v1/sql");
        defer predicate_request.deinit();
        predicate_request.body = predicate_body;
        var predicate_context = httpx.Context.init(std.testing.allocator, std.testing.io, &predicate_request);
        defer predicate_context.deinit();
        var predicate_response = try handler.executeSQL(&predicate_context);
        defer predicate_response.deinit();
        try std.testing.expectEqual(@as(u16, 200), predicate_response.status.code);
        const predicate_output = try std.json.parseFromSlice(wire.SQLResponse, std.testing.allocator, predicate_response.body.?, .{});
        defer predicate_output.deinit();
        try std.testing.expectEqual(@as(i64, 2), predicate_output.value.rows_affected);
        try std.testing.expectEqual(captures_before_predicate + 1, fake.captures);
        try std.testing.expectEqual(attempts_before_predicate + 1, fake.commit_attempts);
        try std.testing.expectEqual(commits_before_predicate + 1, fake.commits);
        try std.testing.expect(fake.target_guard and fake.source_guard);
    }
    fake.expression_predicate_case = false;
    fake.grouped_predicate_case = false;
    fake.cte_case = true;
    const cte_sql = for (parsed.value.object.get("entries").?.array.items) |entry| {
        if (std.mem.eql(u8, entry.object.get("id").?.string, "sql-0623")) break entry.object.get("sql").?.string;
    } else return error.TestMissingCorpusCase;
    const cte_body = try std.json.Stringify.valueAlloc(std.testing.allocator, .{ .statement = cte_sql }, .{});
    defer std.testing.allocator.free(cte_body);
    const captures_before_cte = fake.captures;
    const attempts_before_cte = fake.commit_attempts;
    const commits_before_cte = fake.commits;
    fake.target_guard = false;
    fake.source_guard = false;
    var cte_request = try httpx.Request.init(std.testing.allocator, .POST, "http://127.0.0.1/db/v1/sql");
    defer cte_request.deinit();
    cte_request.body = cte_body;
    var cte_context = httpx.Context.init(std.testing.allocator, std.testing.io, &cte_request);
    defer cte_context.deinit();
    var cte_response = try handler.executeSQL(&cte_context);
    defer cte_response.deinit();
    try std.testing.expectEqual(@as(u16, 200), cte_response.status.code);
    const cte_output = try std.json.parseFromSlice(wire.SQLResponse, std.testing.allocator, cte_response.body.?, .{});
    defer cte_output.deinit();
    try std.testing.expectEqual(@as(i64, 1), cte_output.value.rows_affected);
    try std.testing.expectEqual(captures_before_cte + 1, fake.captures);
    try std.testing.expectEqual(attempts_before_cte + 1, fake.commit_attempts);
    try std.testing.expectEqual(commits_before_cte + 1, fake.commits);
    try std.testing.expect(fake.target_guard and fake.source_guard);
    var cte_prepare_request = try httpx.Request.init(std.testing.allocator, .POST, "http://127.0.0.1/db/v1/sql/prepared");
    defer cte_prepare_request.deinit();
    cte_prepare_request.body = cte_body;
    var cte_prepare_context = httpx.Context.init(std.testing.allocator, std.testing.io, &cte_prepare_request);
    defer cte_prepare_context.deinit();
    var cte_prepare_response = try handler.prepareSQL(&cte_prepare_context);
    defer cte_prepare_response.deinit();
    try std.testing.expectEqual(@as(u16, 200), cte_prepare_response.status.code);
    const cte_prepared = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, cte_prepare_response.body.?, .{});
    defer cte_prepared.deinit();
    const cte_prepared_id = cte_prepared.value.object.get("prepared_id").?.string;
    var cte_manifest = try @import("../session/prepared.zig").load(&prepared_durable, std.testing.allocator, cte_prepared_id, "", server.localSessionNodeId(), 0);
    defer cte_manifest.deinit();
    try std.testing.expectEqual(@as(usize, 2), cte_manifest.value.bindings.len);
    try std.testing.expectEqualStrings("usage_records", cte_manifest.value.bindings[0].name);
    try std.testing.expectEqual(@as(u64, 3), cte_manifest.value.bindings[0].id);
    try std.testing.expectEqualStrings("archived_records", cte_manifest.value.bindings[1].name);
    try std.testing.expectEqual(@as(u64, 5), cte_manifest.value.bindings[1].id);
    const cte_execute_url = try std.fmt.allocPrint(std.testing.allocator, "http://127.0.0.1/db/v1/sql/prepared/{s}/execute", .{cte_prepared_id});
    defer std.testing.allocator.free(cte_execute_url);
    var cte_execute_request = try httpx.Request.init(std.testing.allocator, .POST, cte_execute_url);
    defer cte_execute_request.deinit();
    cte_execute_request.body = "{}";
    var cte_execute_context = httpx.Context.init(std.testing.allocator, std.testing.io, &cte_execute_request);
    defer cte_execute_context.deinit();
    var cte_execute_response = try handler.executePreparedSQL(&cte_execute_context, cte_prepared_id);
    defer cte_execute_response.deinit();
    try std.testing.expectEqual(@as(u16, 200), cte_execute_response.status.code);
    const cte_executed = try std.json.parseFromSlice(wire.SQLResponse, std.testing.allocator, cte_execute_response.body.?, .{});
    defer cte_executed.deinit();
    try std.testing.expectEqual(@as(i64, 1), cte_executed.value.rows_affected);
    try std.testing.expectEqual(captures_before_cte + 2, fake.captures);
    try std.testing.expectEqual(attempts_before_cte + 2, fake.commit_attempts);
    fake.archive_id = 6;
    fake.records[2].table_id = 6;
    var cte_stale_request = try httpx.Request.init(std.testing.allocator, .POST, cte_execute_url);
    defer cte_stale_request.deinit();
    cte_stale_request.body = "{}";
    var cte_stale_context = httpx.Context.init(std.testing.allocator, std.testing.io, &cte_stale_request);
    defer cte_stale_context.deinit();
    var cte_stale_response = try handler.executePreparedSQL(&cte_stale_context, cte_prepared_id);
    defer cte_stale_response.deinit();
    try std.testing.expectEqual(@as(u16, 409), cte_stale_response.status.code);
    try std.testing.expectEqual(captures_before_cte + 2, fake.captures);
    try std.testing.expectEqual(attempts_before_cte + 2, fake.commit_attempts);
    fake.archive_id = 5;
    fake.records[2].table_id = 5;
    var cte_compiled = try compiler.compile(std.testing.allocator, cte_sql, .{});
    defer cte_compiled.deinit();
    try std.testing.expectError(error.Forbidden, adapter.execute(std.testing.allocator, &cte_compiled, &.{}, .{}, null));
    try std.testing.expectEqual(captures_before_cte + 2, fake.captures);
    try std.testing.expectEqual(attempts_before_cte + 2, fake.commit_attempts);
    fake.cte_case = false;
    fake.skip_case = true;
    // Exact sql-0583 and sql-0589 keep a serializable read decision even
    // when ordered DO NOTHING arms produce no writes.
    for ([_][]const u8{ "sql-0583", "sql-0589" }) |case_id| {
        const exact_sql = for (parsed.value.object.get("entries").?.array.items) |entry| {
            if (std.mem.eql(u8, entry.object.get("id").?.string, case_id)) break entry.object.get("sql").?.string;
        } else return error.TestMissingCorpusCase;
        const no_op_body = try std.json.Stringify.valueAlloc(std.testing.allocator, .{ .statement = exact_sql }, .{});
        defer std.testing.allocator.free(no_op_body);
        const captures_before = fake.captures;
        const attempts_before = fake.commit_attempts;
        const commits_before = fake.commits;
        fake.target_guard = false;
        fake.source_guard = false;
        var no_op_request = try httpx.Request.init(std.testing.allocator, .POST, "http://127.0.0.1/db/v1/sql");
        defer no_op_request.deinit();
        no_op_request.body = no_op_body;
        var no_op_context = httpx.Context.init(std.testing.allocator, std.testing.io, &no_op_request);
        defer no_op_context.deinit();
        var no_op_response = try handler.executeSQL(&no_op_context);
        defer no_op_response.deinit();
        try std.testing.expectEqual(@as(u16, 200), no_op_response.status.code);
        const no_op_output = try std.json.parseFromSlice(wire.SQLResponse, std.testing.allocator, no_op_response.body.?, .{});
        defer no_op_output.deinit();
        try std.testing.expectEqual(@as(i64, 0), no_op_output.value.rows_affected);
        try std.testing.expectEqual(captures_before + 1, fake.captures);
        try std.testing.expectEqual(attempts_before + 1, fake.commit_attempts);
        try std.testing.expectEqual(commits_before + 1, fake.commits);
        try std.testing.expect(fake.target_guard and fake.source_guard);
    }
    fake.skip_case = false;
    fake.delete_case = true;
    // Exact sql-0582 deletes only the matched target row. The source range
    // remains a read participant in the same guarded transaction.
    const delete_sql = for (parsed.value.object.get("entries").?.array.items) |entry| {
        if (std.mem.eql(u8, entry.object.get("id").?.string, "sql-0582")) break entry.object.get("sql").?.string;
    } else return error.TestMissingCorpusCase;
    const delete_body = try std.json.Stringify.valueAlloc(std.testing.allocator, .{ .statement = delete_sql }, .{});
    defer std.testing.allocator.free(delete_body);
    const captures_before_delete = fake.captures;
    const attempts_before_delete = fake.commit_attempts;
    const commits_before_delete = fake.commits;
    fake.target_guard = false;
    fake.source_guard = false;
    var delete_request = try httpx.Request.init(std.testing.allocator, .POST, "http://127.0.0.1/db/v1/sql");
    defer delete_request.deinit();
    delete_request.body = delete_body;
    var delete_context = httpx.Context.init(std.testing.allocator, std.testing.io, &delete_request);
    defer delete_context.deinit();
    var delete_response = try handler.executeSQL(&delete_context);
    defer delete_response.deinit();
    try std.testing.expectEqual(@as(u16, 200), delete_response.status.code);
    const delete_output = try std.json.parseFromSlice(wire.SQLResponse, std.testing.allocator, delete_response.body.?, .{});
    defer delete_output.deinit();
    try std.testing.expectEqual(@as(i64, 1), delete_output.value.rows_affected);
    try std.testing.expectEqual(captures_before_delete + 1, fake.captures);
    try std.testing.expectEqual(attempts_before_delete + 1, fake.commit_attempts);
    try std.testing.expectEqual(commits_before_delete + 1, fake.commits);
    try std.testing.expect(fake.target_guard and fake.source_guard);
    fake.delete_case = false;
    // Each exact source shape must retain the same no-replay error contract
    // after its own candidate binding and image preparation, not only the
    // base MERGE statement's fault path.
    for ([_]struct { statement: []const u8, expression: bool = false, conditional: bool = false, returning: bool = false, insert_returning: bool = false, expression_predicate: bool = false, grouped_predicate: bool = false, cte: bool = false }{
        .{ .statement = sql },
        .{ .statement = conditional_sql, .conditional = true },
        .{ .statement = returning_sql, .returning = true },
        .{ .statement = expression_sql, .expression = true },
        .{ .statement = insert_returning_sql, .insert_returning = true },
        .{ .statement = predicate_sql[0], .expression_predicate = true },
        .{ .statement = predicate_sql[1], .grouped_predicate = true },
        .{ .statement = cte_sql, .cte = true },
    }) |case| {
        fake.expression_case = case.expression;
        fake.conditional_case = case.conditional;
        fake.returning_case = case.returning;
        fake.insert_returning_case = case.insert_returning;
        fake.expression_predicate_case = case.expression_predicate;
        fake.grouped_predicate_case = case.grouped_predicate;
        fake.cte_case = case.cte;
        const fault_body = try std.json.Stringify.valueAlloc(std.testing.allocator, .{ .statement = case.statement }, .{});
        defer std.testing.allocator.free(fault_body);
        for ([_]struct { conflict: bool, code: []const u8, retryable: bool }{
            .{ .conflict = true, .code = "40001", .retryable = true },
            .{ .conflict = false, .code = "40003", .retryable = false },
        }) |fault| {
            fake.source_conflict = fault.conflict;
            fake.unknown_commit = !fault.conflict;
            fake.target_guard = false;
            fake.source_guard = false;
            const captures_before_fault = fake.captures;
            const attempts_before_fault = fake.commit_attempts;
            const commits_before_fault = fake.commits;
            var fault_request = try httpx.Request.init(std.testing.allocator, .POST, "http://127.0.0.1/db/v1/sql");
            defer fault_request.deinit();
            fault_request.body = fault_body;
            var fault_context = httpx.Context.init(std.testing.allocator, std.testing.io, &fault_request);
            defer fault_context.deinit();
            var fault_response = try handler.executeSQL(&fault_context);
            defer fault_response.deinit();
            try std.testing.expectEqual(@as(u16, 409), fault_response.status.code);
            const fault_diagnostic = try std.json.parseFromSlice(wire.SQLDiagnostic, std.testing.allocator, fault_response.body.?, .{});
            defer fault_diagnostic.deinit();
            try std.testing.expectEqualStrings(fault.code, fault_diagnostic.value.code);
            try std.testing.expectEqual(@as(?bool, fault.retryable), fault_diagnostic.value.retryable);
            if (!fault.conflict) try std.testing.expectEqual(@as(usize, 32), fault_diagnostic.value.transaction_id.?.len);
            try std.testing.expectEqual(captures_before_fault + 1, fake.captures);
            try std.testing.expectEqual(attempts_before_fault + 1, fake.commit_attempts);
            try std.testing.expectEqual(commits_before_fault, fake.commits);
            try std.testing.expect(fake.target_guard and fake.source_guard);
        }
    }
    fake.source_conflict = false;
    fake.unknown_commit = false;
    fake.insert_returning_case = false;
    fake.expression_predicate_case = false;
    fake.grouped_predicate_case = false;
    fake.cte_case = false;
    // sql-0005: the exact prepared CTE INSERT body reads usage_records while
    // writing archived_records through one target batch after the captured
    // read-committed source snapshot. PREPARE must not read or mutate.
    if (identity) |*owned| owned.deinit(std.testing.allocator);
    identity = null;
    identity = try http_server.cloneCatalogIdentity(std.testing.allocator, .{ .username = @constCast("merge_writer"), .permissions = &permissions });
    fake.prepared_cte_insert_case = true;
    const original_cte_insert = for (parsed.value.object.get("entries").?.array.items) |entry| {
        if (std.mem.eql(u8, entry.object.get("id").?.string, "sql-0005")) break entry.object.get("sql").?.string;
    } else return error.TestMissingCorpusCase;
    const separator = std.mem.indexOf(u8, original_cte_insert, " AS ") orelse return error.TestInvalidCorpusCase;
    const insert_statement = original_cte_insert[separator + " AS ".len ..];
    const insert_body = try std.json.Stringify.valueAlloc(std.testing.allocator, .{ .statement = insert_statement }, .{});
    defer std.testing.allocator.free(insert_body);
    const captures_before_insert = fake.captures;
    const batches_before_insert = fake.prepared_cte_batches;
    var insert_prepare_request = try httpx.Request.init(std.testing.allocator, .POST, "http://127.0.0.1/db/v1/sql/prepared");
    defer insert_prepare_request.deinit();
    insert_prepare_request.body = insert_body;
    var insert_prepare_context = httpx.Context.init(std.testing.allocator, std.testing.io, &insert_prepare_request);
    defer insert_prepare_context.deinit();
    var insert_prepare_response = try handler.prepareSQL(&insert_prepare_context);
    defer insert_prepare_response.deinit();
    try std.testing.expectEqual(@as(u16, 200), insert_prepare_response.status.code);
    try std.testing.expectEqual(captures_before_insert, fake.captures);
    try std.testing.expectEqual(batches_before_insert, fake.prepared_cte_batches);
    const insert_prepared = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, insert_prepare_response.body.?, .{});
    defer insert_prepared.deinit();
    const insert_prepared_id = insert_prepared.value.object.get("prepared_id").?.string;
    var insert_execute_request = try httpx.Request.init(std.testing.allocator, .POST, "http://127.0.0.1/db/v1/sql/prepared/execute");
    defer insert_execute_request.deinit();
    insert_execute_request.body = "{}";
    var insert_execute_context = httpx.Context.init(std.testing.allocator, std.testing.io, &insert_execute_request);
    defer insert_execute_context.deinit();
    var insert_execute_response = try handler.executePreparedSQL(&insert_execute_context, insert_prepared_id);
    defer insert_execute_response.deinit();
    if (insert_execute_response.status.code != 200) std.debug.print("sql-0005: {s}\n", .{insert_execute_response.body orelse ""});
    try std.testing.expectEqual(@as(u16, 200), insert_execute_response.status.code);
    const insert_result = try std.json.parseFromSlice(wire.SQLResponse, std.testing.allocator, insert_execute_response.body.?, .{});
    defer insert_result.deinit();
    try std.testing.expectEqualStrings("INSERT", insert_result.value.command_tag);
    try std.testing.expectEqual(@as(i64, 1), insert_result.value.rows_affected);
    try std.testing.expectEqual(captures_before_insert + 1, fake.captures);
    try std.testing.expectEqual(batches_before_insert + 1, fake.prepared_cte_batches);
    // sql-0008: the original CTE-backed self-MERGE must carry the source and
    // target range decision into one guarded native commit. This mounted API
    // fixture uses an owner-proof fake; the actual owner validation remains a
    // separate release gate.
    fake.prepared_cte_insert_case = false;
    fake.prepared_cte_merge_case = true;
    const original_cte_merge = for (parsed.value.object.get("entries").?.array.items) |entry| {
        if (std.mem.eql(u8, entry.object.get("id").?.string, "sql-0008")) break entry.object.get("sql").?.string;
    } else return error.TestMissingCorpusCase;
    const merge_separator = std.mem.indexOf(u8, original_cte_merge, " AS ") orelse return error.TestInvalidCorpusCase;
    const merge_body = try std.json.Stringify.valueAlloc(std.testing.allocator, .{ .statement = original_cte_merge[merge_separator + " AS ".len ..] }, .{});
    defer std.testing.allocator.free(merge_body);
    const captures_before_merge = fake.captures;
    const attempts_before_merge = fake.commit_attempts;
    var merge_prepare_request = try httpx.Request.init(std.testing.allocator, .POST, "http://127.0.0.1/db/v1/sql/prepared");
    defer merge_prepare_request.deinit();
    merge_prepare_request.body = merge_body;
    var merge_prepare_context = httpx.Context.init(std.testing.allocator, std.testing.io, &merge_prepare_request);
    defer merge_prepare_context.deinit();
    var merge_prepare_response = try handler.prepareSQL(&merge_prepare_context);
    defer merge_prepare_response.deinit();
    try std.testing.expectEqual(@as(u16, 200), merge_prepare_response.status.code);
    try std.testing.expectEqual(captures_before_merge, fake.captures);
    try std.testing.expectEqual(attempts_before_merge, fake.commit_attempts);
    const merge_prepared = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, merge_prepare_response.body.?, .{});
    defer merge_prepared.deinit();
    const merge_prepared_id = merge_prepared.value.object.get("prepared_id").?.string;
    var merge_execute_request = try httpx.Request.init(std.testing.allocator, .POST, "http://127.0.0.1/db/v1/sql/prepared/execute");
    defer merge_execute_request.deinit();
    merge_execute_request.body = "{}";
    var merge_execute_context = httpx.Context.init(std.testing.allocator, std.testing.io, &merge_execute_request);
    defer merge_execute_context.deinit();
    var merge_execute_response = try handler.executePreparedSQL(&merge_execute_context, merge_prepared_id);
    defer merge_execute_response.deinit();
    if (merge_execute_response.status.code != 200) std.debug.print("sql-0008: {s}\n", .{merge_execute_response.body orelse ""});
    try std.testing.expectEqual(@as(u16, 200), merge_execute_response.status.code);
    const merge_result = try std.json.parseFromSlice(wire.SQLResponse, std.testing.allocator, merge_execute_response.body.?, .{});
    defer merge_result.deinit();
    try std.testing.expectEqualStrings("MERGE", merge_result.value.command_tag);
    try std.testing.expectEqual(@as(i64, 1), merge_result.value.rows_affected);
    try std.testing.expectEqual(captures_before_merge + 1, fake.captures);
    try std.testing.expectEqual(attempts_before_merge + 1, fake.commit_attempts);
    for ([_]struct { conflict: bool, code: []const u8, retryable: bool }{
        .{ .conflict = true, .code = "40001", .retryable = true },
        .{ .conflict = false, .code = "40003", .retryable = false },
    }) |fault| {
        fake.source_conflict = fault.conflict;
        fake.unknown_commit = !fault.conflict;
        const captures_before_fault = fake.captures;
        const attempts_before_fault = fake.commit_attempts;
        const commits_before_fault = fake.commits;
        var fault_request = try httpx.Request.init(std.testing.allocator, .POST, "http://127.0.0.1/db/v1/sql/prepared/execute");
        defer fault_request.deinit();
        fault_request.body = "{}";
        var fault_context = httpx.Context.init(std.testing.allocator, std.testing.io, &fault_request);
        defer fault_context.deinit();
        var fault_response = try handler.executePreparedSQL(&fault_context, merge_prepared_id);
        defer fault_response.deinit();
        try std.testing.expectEqual(@as(u16, 409), fault_response.status.code);
        const fault_diagnostic = try std.json.parseFromSlice(wire.SQLDiagnostic, std.testing.allocator, fault_response.body.?, .{});
        defer fault_diagnostic.deinit();
        try std.testing.expectEqualStrings(fault.code, fault_diagnostic.value.code);
        try std.testing.expectEqual(@as(?bool, fault.retryable), fault_diagnostic.value.retryable);
        try std.testing.expectEqual(captures_before_fault + 1, fake.captures);
        try std.testing.expectEqual(attempts_before_fault + 1, fake.commit_attempts);
        try std.testing.expectEqual(commits_before_fault, fake.commits);
    }
    fake.source_conflict = false;
    fake.unknown_commit = false;
    fake.fail_merge_proof = true;
    const attempts_before_proof_failure = fake.commit_attempts;
    const proof_failures_before_merge = fake.proof_failures;
    var failed_proof = try compiler.compile(std.testing.allocator, original_cte_merge[merge_separator + " AS ".len ..], .{});
    defer failed_proof.deinit();
    try std.testing.expectError(error.SqlMutationNotApplied, adapter.execute(std.testing.allocator, &failed_proof, &.{}, .{}, null));
    try std.testing.expectEqual(proof_failures_before_merge + 1, fake.proof_failures);
    try std.testing.expectEqual(attempts_before_proof_failure, fake.commit_attempts);
    // The unchanged original data-modifying WITH body executes through the
    // public adapter and durable SQL-session machinery. Its MERGE tries to
    // update the exact tuple already changed by its producer: PostgreSQL 21000.
    fake.fail_merge_proof = false;
    const original_graph = for (parsed.value.object.get("entries").?.array.items) |entry| {
        if (std.mem.eql(u8, entry.object.get("id").?.string, "sql-0015")) break entry.object.get("sql").?.string;
    } else return error.TestMissingCorpusCase;
    const graph_commits = fake.commits;
    const graph_attempts = fake.commit_attempts;
    const graph_captures = fake.captures;
    var graph_compiled = try compiler.compile(std.testing.allocator, original_graph, .{});
    defer graph_compiled.deinit();
    try std.testing.expectError(error.SqlMutationCardinalityViolation, adapter.execute(std.testing.allocator, &graph_compiled, &.{}, .{}, null));
    try std.testing.expectEqual(graph_commits, fake.commits);
    try std.testing.expectEqual(graph_attempts, fake.commit_attempts);
    try std.testing.expectEqual(graph_captures + 1, fake.captures);
    try std.testing.expect(adapter.command == null);
    try std.testing.expect(adapter.result_session_id == null);
    const graph_body = try std.json.Stringify.valueAlloc(std.testing.allocator, .{ .statement = original_graph }, .{});
    defer std.testing.allocator.free(graph_body);
    var graph_request = try httpx.Request.init(std.testing.allocator, .POST, "http://127.0.0.1/db/v1/sql");
    defer graph_request.deinit();
    graph_request.body = graph_body;
    var graph_context = httpx.Context.init(std.testing.allocator, std.testing.io, &graph_request);
    defer graph_context.deinit();
    var graph_response = try handler.executeSQL(&graph_context);
    defer graph_response.deinit();
    try std.testing.expect(graph_response.status.code >= 400);
    const graph_diagnostic = try std.json.parseFromSlice(wire.SQLDiagnostic, std.testing.allocator, graph_response.body.?, .{});
    defer graph_diagnostic.deinit();
    try std.testing.expectEqualStrings("21000", graph_diagnostic.value.code);
    try std.testing.expectEqual(graph_attempts, fake.commit_attempts);
    try std.testing.expectEqual(graph_commits, fake.commits);
    // Prepared HTTP execution owns the same write lane and command boundary.
    var graph_prepare_request = try httpx.Request.init(std.testing.allocator, .POST, "http://127.0.0.1/db/v1/sql/prepared");
    defer graph_prepare_request.deinit();
    graph_prepare_request.body = graph_body;
    var graph_prepare_context = httpx.Context.init(std.testing.allocator, std.testing.io, &graph_prepare_request);
    defer graph_prepare_context.deinit();
    var graph_prepare_response = try handler.prepareSQL(&graph_prepare_context);
    defer graph_prepare_response.deinit();
    try std.testing.expectEqual(@as(u16, 200), graph_prepare_response.status.code);
    const graph_prepared = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, graph_prepare_response.body.?, .{});
    defer graph_prepared.deinit();
    var graph_execute_request = try httpx.Request.init(std.testing.allocator, .POST, "http://127.0.0.1/db/v1/sql/prepared/execute");
    defer graph_execute_request.deinit();
    graph_execute_request.body = "{}";
    var graph_execute_context = httpx.Context.init(std.testing.allocator, std.testing.io, &graph_execute_request);
    defer graph_execute_context.deinit();
    var graph_execute_response = try handler.executePreparedSQL(&graph_execute_context, graph_prepared.value.object.get("prepared_id").?.string);
    defer graph_execute_response.deinit();
    try std.testing.expect(graph_execute_response.status.code >= 400);
    const graph_execute_error = try std.json.parseFromSlice(wire.SQLDiagnostic, std.testing.allocator, graph_execute_response.body.?, .{});
    defer graph_execute_error.deinit();
    try std.testing.expectEqualStrings("21000", graph_execute_error.value.code);
    try std.testing.expectEqual(graph_attempts, fake.commit_attempts);
    try std.testing.expectEqual(graph_commits, fake.commits);
    // A successful graph publishes once through that same guarded session.
    fake.single_table_graph_case = true;
    var positive_graph = try compiler.compile(std.testing.allocator, "WITH changed AS (UPDATE usage_records SET status=status RETURNING id,status) SELECT id,status FROM changed", .{});
    defer positive_graph.deinit();
    var graph_result = try adapter.execute(std.testing.allocator, &positive_graph, &.{}, .{}, null);
    defer graph_result.deinit();
    try std.testing.expectEqualStrings("SELECT", graph_result.output.command_tag);
    try std.testing.expectEqual(@as(usize, 1), graph_result.output.rowCount());
    try std.testing.expectEqualStrings("old", graph_result.output.rows[0][1].string);
    try std.testing.expectEqual(graph_commits + 1, fake.commits);
    try std.testing.expectEqual(graph_attempts + 1, fake.commit_attempts);
    try std.testing.expect(adapter.command == null);
    // Publication failures retain the existing no-replay contract even when
    // the root is SELECT and every write came from a private WITH producer.
    const positive_body = try std.json.Stringify.valueAlloc(std.testing.allocator, .{ .statement = "WITH changed AS (UPDATE usage_records SET status=status RETURNING id,status) SELECT id,status FROM changed" }, .{});
    defer std.testing.allocator.free(positive_body);
    for ([_]struct { conflict: bool, code: []const u8, retryable: bool }{
        .{ .conflict = true, .code = "40001", .retryable = true },
        .{ .conflict = false, .code = "40003", .retryable = false },
    }) |fault| {
        fake.source_conflict = fault.conflict;
        fake.unknown_commit = !fault.conflict;
        const attempts = fake.commit_attempts;
        const commits = fake.commits;
        const captures = fake.captures;
        var fault_request = try httpx.Request.init(std.testing.allocator, .POST, "http://127.0.0.1/db/v1/sql");
        defer fault_request.deinit();
        fault_request.body = positive_body;
        var fault_context = httpx.Context.init(std.testing.allocator, std.testing.io, &fault_request);
        defer fault_context.deinit();
        var fault_response = try handler.executeSQL(&fault_context);
        defer fault_response.deinit();
        try std.testing.expectEqual(@as(u16, 409), fault_response.status.code);
        const fault_detail = try std.json.parseFromSlice(wire.SQLDiagnostic, std.testing.allocator, fault_response.body.?, .{});
        defer fault_detail.deinit();
        try std.testing.expectEqualStrings(fault.code, fault_detail.value.code);
        try std.testing.expectEqual(@as(?bool, fault.retryable), fault_detail.value.retryable);
        if (!fault.conflict) try std.testing.expectEqual(@as(usize, 32), fault_detail.value.transaction_id.?.len);
        try std.testing.expectEqual(attempts + 1, fake.commit_attempts);
        try std.testing.expectEqual(commits, fake.commits);
        try std.testing.expectEqual(captures + 1, fake.captures);
    }
}

test "SQL stateless fallback rejects JSON scans before transport" {
    var identity: ?http_server.AuthenticatedIdentity = null;
    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{});
    defer io_impl.deinit();
    var server = adapterTestServer();
    defer server.deinit();
    // Capability inspection is valid; attempting catalog or transport work
    // reaches a typed poison callback and fails the authorization regression.
    server.embedding_provider_runtime.io = io_impl.io();
    var adapter = Adapter{ .server = &server, .identity = &identity, .context = .{} };
    try std.testing.expectError(error.SqlStatementSnapshotRequired, Adapter.scan(&adapter, std.testing.allocator, .{ .id = 1, .physical_name = "rows", .schema_version = 1, .storage_mode = .relational, .columns = &.{} }, .{ .fields = &.{}, .limit = 1 }));
    try std.testing.expectError(error.UnsupportedSqlExecution, Adapter.scan(&adapter, std.testing.allocator, .{
        .id = 1,
        .physical_name = "docs",
        .schema_version = 1,
        .storage_mode = .document,
        .columns = &.{},
    }, .{ .fields = &.{}, .limit = 1 }));
    try std.testing.expectError(error.UnsupportedSqlExecution, Adapter.scan(&adapter, std.testing.allocator, .{
        .id = 1,
        .physical_name = "rows",
        .schema_version = 1,
        .columns = &.{},
    }, .{ .fields = &.{}, .include_primary_digest = true, .limit = 1 }));
}

test "SQL no-op mutations authorize read and write before consulting catalog" {
    var permission = [_]@import("../../../usermgr/mod.zig").Permission{.{ .resource = @constCast("*"), .resource_type = .table, .type = .write }};
    var identity: ?http_server.AuthenticatedIdentity = .{ .username = @constCast("writer"), .permissions = &permission };
    // Reaching server/catalog would be invalid: denied read-and-write bindings
    // must fail before metadata access, including contradictory/no-op writes.
    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{});
    defer io_impl.deinit();
    var server = adapterTestServer();
    defer server.deinit();
    // Capability inspection is valid; attempting catalog or transport work
    // reaches a typed poison callback and fails the authorization regression.
    server.embedding_provider_runtime.io = io_impl.io();
    var adapter = Adapter{ .server = &server, .identity = &identity, .context = .{} };
    const compiler = @import("antfly_local_sources").sql_compiler;
    const runtime = @import("antfly_local_sources").sql_runtime;
    for ([_][]const u8{ "DELETE FROM docs WHERE _id = NULL", "UPDATE docs SET name = 'x' WHERE _id = 'a' AND _id = 'b'" }) |statement| {
        var compiled = try compiler.compile(std.testing.allocator, statement, .{});
        defer compiled.deinit();
        try std.testing.expectError(error.Forbidden, runtime.execute(std.testing.allocator, adapter.backend(), &compiled, &.{}, .{}));
    }
}

test "SQL statement read admission preserves an unknown mutation receipt without allocation" {
    const committed_id = mutationTransactionId("{\"status\":\"committed_pending\",\"transaction_id\":\"0123456789abcdef0123456789abcdef\"}");
    try std.testing.expectEqualStrings("0123456789abcdef0123456789abcdef", &committed_id.?);
    try std.testing.expectEqual(null, mutationTransactionId("{\"transaction_id\":\"invalid\"}"));
    const receipt = classifyMutationFailure(409, "{\"code\":\"transaction_outcome_unknown\",\"retryable\":false,\"transaction_id\":\"0123456789abcdef0123456789abcdef\"}");
    try std.testing.expectEqual(error.SqlMutationOutcomeUnknown, receipt.err);
    try std.testing.expectEqualStrings("0123456789abcdef0123456789abcdef", &receipt.transaction_id.?);
    try std.testing.expectEqual(error.DuplicateSqlRow, classifyMutationFailure(409, "{\"error\":\"UniqueConstraintViolation\"}").err);
    try std.testing.expectEqual(error.SqlMutationOutcomeUnknown, classifyMutationFailure(503, "write unavailable").err);
    try std.testing.expectEqual(error.SqlStatementReadUnavailable, classifyMutationFailure(409, "{\"code\":\"integrity_topology_busy\"}").err);
    try std.testing.expectEqual(error.SqlMutationOutcomeUnknown, classifyMutationFailure(409, "{\"code\":\"integrity_topology_busy\",\"status\":\"unknown\"}").err);
    try std.testing.expectEqual(error.SqlStatementReadUnavailable, classifyMutationFailure(503, "{\"code\":\"transaction_precommit_read_unavailable\"}").err);
    try std.testing.expectEqual(error.SqlStatementReadUnavailable, classifyMutationFailure(503, "{\"code\":\"transaction_precommit_aborted\"}").err);
    try std.testing.expectEqual(error.SqlStatementReadUnavailable, classifyMutationFailure(503, "{\"status\":\"aborted\",\"error\":\"transaction_precommit_aborted\",\"code\":\"transaction_precommit_aborted\",\"retryable\":true}").err);
    inline for (.{
        "{\"code\":\"transaction_precommit_read_unavailable\",\"status\":\"committed_pending\"}",
        "{\"code\":\"transaction_precommit_read_unavailable\",\"transaction_id\":\"0123456789abcdef0123456789abcdef\"}",
        "{\"code\":\"transaction_precommit_read_unavailable\",\"transaction_id\":\"invalid\"}",
    }) |body| try std.testing.expectEqual(error.SqlMutationOutcomeUnknown, classifyMutationFailure(503, body).err);
    try std.testing.expectEqual(error.SqlMutationOutcomeUnknown, classifyMutationFailure(500, "{\"code\":\"transaction_precommit_read_unavailable\"}").err);
    inline for (.{
        "{\"code\":\"constraint_activation_pending\",\"transaction_id\":\"invalid\"}",
        "{\"code\":\"constraint_activation_pending\",\"retryable\":false}",
        "{\"code\":\"constraint_activation_pending\",\"status\":\"pending\"}",
    }) |body| try std.testing.expectEqual(error.SqlMutationOutcomeUnknown, classifyMutationFailure(503, body).err);
    const contradictory = classifyMutationFailure(503, "{\"code\":\"constraint_activation_pending\",\"retryable\":true,\"transaction_id\":\"0123456789abcdef0123456789abcdef\"}");
    try std.testing.expectEqual(error.SqlMutationOutcomeUnknown, contradictory.err);
    try std.testing.expectEqualStrings("0123456789abcdef0123456789abcdef", &contradictory.transaction_id.?);
    try std.testing.expectEqual(error.SqlWriteCapacityUnavailable, classifyMutationFailure(503, "{\"code\":\"constraint_activation_pending\"}").err);
    inline for (.{
        "{\"code\":\"transaction_precommit_aborted\",\"status\":\"committed_pending\"}",
        "{\"code\":\"transaction_precommit_aborted\",\"status\":\"unknown\"}",
        "{\"code\":\"transaction_precommit_aborted\",\"status\":\"aborted\",\"retryable\":false}",
        "{\"code\":\"transaction_precommit_aborted\",\"status\":\"aborted\"}",
        "{\"code\":\"transaction_precommit_aborted\",\"status\":\"aborted\",\"retryable\":true,\"transaction_id\":\"0123456789abcdef0123456789abcdef\"}",
        "{\"code\":\"transaction_precommit_aborted\",\"transaction_id\":\"0123456789abcdef0123456789abcdef\"}",
        "{\"code\":\"transaction_precommit_aborted\",\"transaction_id\":\"invalid\"}",
    }) |body| try std.testing.expectEqual(error.SqlMutationOutcomeUnknown, classifyMutationFailure(503, body).err);
    try std.testing.expectEqual(error.SqlMutationOutcomeUnknown, classifyMutationFailure(500, "{\"code\":\"transaction_precommit_aborted\"}").err);
    try std.testing.expectEqual(error.SqlMutationOutcomeUnknown, classifyMutationFailure(503, "{\"code\":\"constraint_activation_pending\",\"status\":\"committed_pending\"}").err);
    try std.testing.expectEqual(error.SqlMutationOutcomeUnknown, classifyMutationFailure(503, "write committed locally; standby durability acknowledgment pending").err);
    try std.testing.expectEqual(catalog.MutationOutcome.committed_pending, try committedMutationOutcome("{\"status\":\"committed_pending\"}"));
    try std.testing.expectEqual(catalog.MutationOutcome.committed_repair_required, try committedMutationOutcome("{\"status\":\"committed_repair_required\"}"));
    try std.testing.expectEqual(catalog.MutationOutcome.committed_graph_metric_materialization_rejected, try committedMutationOutcome("{\"status\":\"committed_repair_required\",\"failure\":{\"code\":\"graph_metric_materialization_rejected\"}}"));
    try std.testing.expectError(error.SqlMutationOutcomeUnknown, committedMutationOutcome("{\"status\":\"unknown\"}"));
}

test "SQL direct conflict scalar uses one guarded native cut through owner and commit" {
    const alloc = std.testing.allocator;
    const reads = @import("antfly_local_sources").api_table_read_source;
    const contract = @import("antfly_local_sources").api_distributed_txn_contract;
    const metadata = @import("../../../metadata/api.zig");
    const compiler = @import("antfly_local_sources").sql_compiler;
    const integrity = @import("antfly_local_sources").api_relational_integrity_commit;
    const activation = @import("antfly_local_sources").storage_db_relational_integrity_activation_contract;
    const native_catalog = @import("antfly_local_sources").storage_db_relational_integrity_catalog;
    const View = reads.RelationalReadView;
    const Fake = struct {
        const Self = @This();
        const schema =
            \\{"version":1,"storage_mode":"relational","default_type":"row","unique_constraints":[{"name":"pk","columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"keyword"},"status":{"type":"keyword","nullable":true},"quantity":{"type":"integer"},"amount":{"type":"integer"}},"additionalProperties":false}}}}
        ;
        const State = struct { point: bool = false, absent: bool = false, done: bool = false };
        envelope: []const u8,
        digest: [32]u8,
        generation_set: [32]u8,
        tuple: []const u8 = "",
        claim: bool = false,
        captures: usize = 0,
        point_reads: usize = 0,
        publication_reads: usize = 0,
        dynamic_opens: usize = 0,
        commits: usize = 0,
        expect_status: bool = false,
        phantom_on_commit: bool = false,
        absence_case: bool = false,
        views: [2]View = undefined,
        states: [2]State = undefined,
        records: [1]@import("antfly_local_sources").common_topology_records.TableRecord = .{.{ .table_id = 3, .name = "physical_usage", .schema_json = schema }},
        ranges: [1]@import("antfly_local_sources").common_topology_records.RangeRecord = .{.{ .group_id = 5, .table_id = 3, .start_key = "" }},
        fn status(_: *anyopaque) !metadata.MetadataStatus {
            return .{ .metadata_group_id = 1, .metrics = .{} };
        }
        fn resolve(ptr: *anyopaque, allocator: std.mem.Allocator, context: operation.RequestContext, call: @import("../../../system_catalog/server_call.zig").Call) ![]u8 {
            if (call == .write_validation) return std.json.Stringify.valueAlloc(allocator, .{ .schema_json = schema }, .{});
            if (call == .policy_publication_status) {
                try std.testing.expect(context.row_policy_install_authority);
                const self: *Self = @ptrCast(@alignCast(ptr));
                self.publication_reads += 1;
                return allocator.dupe(u8, "null");
            }
            if (call == .sql_snapshot_cohort) return std.json.Stringify.valueAlloc(allocator, @import("../../../system_catalog/server_call.zig").SqlSnapshotCohort{
                .revision = 2,
                .tables = &.{.{ .id = 3, .table = "physical_usage", .schema_version = 1, .external = false }},
            }, .{});
            if (call != .resolve_many) return error.TestUnexpectedCatalogCall;
            const request = call.resolve_many;
            if (request.storage_names.len != 0) {
                const names = try allocator.alloc(?[]const u8, request.storage_names.len);
                // Current metadata answers a reverse physical lookup with the
                // bindings themselves when the caller asks for them.
                const bindings = try allocator.alloc(?system_catalog.ResolvedTable, if (request.include_storage_bindings) request.storage_names.len else 0);
                for (request.storage_names, names, 0..) |physical, *name, index| {
                    try std.testing.expectEqualStrings("physical_usage", physical);
                    name.* = try (system_catalog.Target{ .table = "usage_records" }).resourceNameAlloc(allocator);
                    if (bindings.len != 0) bindings[index] = .{ .table_id = 3, .name = physical, .query_definition = if (request.include_query_definitions) .{ .table_id = 3, .schema_json = schema, .read_schema_json = "", .indexes_json = "{}" } else null };
                }
                return std.json.Stringify.valueAlloc(allocator, system_catalog.ResolvedMany{ .revision = 2, .tables = &.{}, .logical_names = names, .storage_tables = bindings }, .{});
            }
            const tables = try allocator.alloc(?system_catalog.ResolvedTable, request.targets.len);
            for (request.targets, tables) |target, *table| {
                try std.testing.expectEqualStrings("usage_records", target.table);
                table.* = .{ .table_id = 3, .name = "physical_usage", .query_definition = if (request.include_query_definitions) .{ .table_id = 3, .schema_json = schema, .read_schema_json = "", .indexes_json = "{}" } else null };
            }
            return std.json.Stringify.valueAlloc(allocator, system_catalog.ResolvedMany{ .revision = 2, .tables = tables }, .{});
        }
        fn snapshot(ptr: *anyopaque) !metadata.AdminSnapshot {
            const self: *Self = @ptrCast(@alignCast(ptr));
            return .{ .status = try status(ptr), .tables = &self.records, .ranges = &self.ranges, .stores = &.{}, .placement_intents = &.{}, .split_transitions = &.{}, .merge_transitions = &.{} };
        }
        fn freeSnapshot(_: *anyopaque, _: *metadata.AdminSnapshot) void {}
        fn lookup(ptr: *anyopaque, allocator: std.mem.Allocator, _: []const u8, key: []const u8, opts: db_types.LookupOptions, _: @import("../../../raft/read_gate.zig").ReadConsistency) !?reads.LookupResponse {
            const self: *Self = @ptrCast(@alignCast(ptr));
            if (opts.relational_integrity_catalog) return .{ .json = try allocator.dupe(u8, self.envelope), .version = 0 };
            if (opts.relational_integrity_jobs_json.len != 0) {
                if (!self.claim) return null;
                const request = try std.json.parseFromSliceLeaky(struct { address: @import("antfly_local_sources").storage_db_relational_integrity_contract.Address }, allocator, opts.relational_integrity_jobs_json, .{ .ignore_unknown_fields = true });
                const owner: @import("antfly_local_sources").storage_db_relational_integrity_contract.Claim = .{ .tuple = self.tuple, .parent_table = "physical_usage", .parent_key = "stored-1", .schema_version = 1 };
                return .{ .json = try std.json.Stringify.valueAlloc(allocator, .{ .address = request.address, .claim = owner, .references = &[_]@import("antfly_local_sources").storage_db_relational_integrity_contract.Reference{} }, .{}), .version = 0 };
            }
            if (opts.relational_activation_json.len == 0) {
                if (std.mem.eql(u8, key, "stored-1")) return .{ .json = try allocator.dupe(u8, "{\"id\":\"u1\",\"status\":\"ready\",\"quantity\":8,\"amount\":5}"), .version = 9, .expected_content_digest = @splat(9) };
                return null;
            }
            try std.testing.expectEqualStrings("{\"mode\":\"status\"}", opts.relational_activation_json);
            const coverage = .{ .schema_version = @as(u32, 1), .schema_digest = self.digest, .generation_set = self.generation_set, .owner = @as([32]u8, @splat(1)), .range_start = @as([]const u8, ""), .range_end = @as([]const u8, ""), .unique_covered = true, .state = activation.State.validating, .phase = activation.Phase.foreign_key, .rows_scanned = @as(u64, 1), .failure = @as([]const u8, "") };
            try std.testing.expectEqualStrings("", key);
            return .{ .json = try std.json.Stringify.valueAlloc(allocator, coverage, .{}), .version = 0 };
        }
        fn open(ptr: *anyopaque, _: std.mem.Allocator, scans: []const reads.RelationalStatementScan, _: @import("../../../raft/read_gate.zig").ReadConsistency) !reads.RelationalStatementRead {
            const self: *Self = @ptrCast(@alignCast(ptr));
            try std.testing.expect(scans.len <= self.views.len);
            self.captures += 1;
            for (scans, self.states[0..scans.len], self.views[0..scans.len]) |scan, *state, *view| {
                try std.testing.expectEqualStrings("physical_usage", scan.table);
                state.* = .{ .point = std.mem.eql(u8, scan.from, "stored-1") };
                if (state.point) self.point_reads += 1;
                view.* = .{ .ptr = state, .vtable = &.{ .next = next, .close = close } };
            }
            return .{ .ptr = self, .views = self.views[0..scans.len], .vtable = &.{ .close = close, .range_proofs = proofs } };
        }
        const SnapshotState = struct { absent: bool, cursor: State = .{} };
        fn snapshotData(self: *Self, target: reads.RelationalSnapshotTarget) !SnapshotState {
            try std.testing.expectEqualStrings("physical_usage", target.table);
            try std.testing.expectEqual(@as(?u64, 3), target.table_id);
            try std.testing.expectEqual(@as(u32, 1), target.schema_version);
            return .{ .absent = self.absence_case };
        }
        fn snapshotCaptured(self: *Self) void {
            self.captures += 1;
        }
        fn snapshotCursorClosed(_: *Self) void {}
        fn snapshotOpened(self: *Self, data: *SnapshotState, scan: reads.RelationalStatementScan) !void {
            try std.testing.expect(scan.opts.include_range_proofs);
            self.dynamic_opens += 1;
            data.cursor = .{ .point = std.mem.eql(u8, scan.from, "stored-1"), .absent = data.absent and !std.mem.eql(u8, scan.from, "stored-1") };
            if (data.cursor.point) self.point_reads += 1;
        }
        fn snapshotNext(_: *Self, data: *SnapshotState, a: std.mem.Allocator, limit: u32) !View.Page {
            return next(&data.cursor, a, limit);
        }
        fn snapshotProofs(_: *Self, a: std.mem.Allocator, data: SnapshotState) ![]reads.RelationalStatementRead.OwnerRangeProof {
            const Proof = @import("antfly_local_sources").api_range_read_guards.Proof;
            const observations = try a.dupe(Proof, if (data.absent) &.{ .{ .bucket = 98, .generation = 1 }, .{ .bucket = 99, .generation = 1 } } else &.{.{ .bucket = 98, .generation = 1 }});
            errdefer a.free(observations);
            return a.dupe(reads.RelationalStatementRead.OwnerRangeProof, &.{.{ .fence = .{ .metadata_group_id = 1, .metadata_incarnation = @splat('1'), .catalog_revision = 2, .table_id = 3, .topology_epoch = 4, .route = .{ .group_id = 5, .range_id = 6, .identity_namespace = .{ .table_id = 3, .shard_id = 5, .range_id = 6 } } }, .proofs = observations }});
        }
        fn activate(_: *anyopaque, _: std.mem.Allocator, table: []const u8, context: operation.RequestContext) !void {
            try context.ensureActive();
            try std.testing.expectEqualStrings("physical_usage", table);
        }
        fn openSnapshot(ptr: *anyopaque, _: std.mem.Allocator, table: []const u8, _: u32, _: @import("../../../raft/read_gate.zig").ReadConsistency, _: ?@import("antfly_cancellation").CancellationToken, _: ?u64) !reads.RelationalStatementSnapshot {
            const self: *Self = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqualStrings("physical_usage", table);
            self.captures += 1;
            return .{ .ptr = self, .vtable = &.{ .open = openSnapshotView, .open_guarded = openSnapshotGuarded, .close = close } };
        }
        fn openSnapshotView(ptr: *anyopaque, _: std.mem.Allocator, scan: reads.RelationalStatementScan) !View {
            const self: *Self = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqualStrings("physical_usage", scan.table);
            try std.testing.expect(scan.opts.include_range_proofs);
            self.dynamic_opens += 1;
            const state = &self.states[0];
            state.* = .{ .point = std.mem.eql(u8, scan.from, "stored-1"), .absent = self.absence_case and !std.mem.eql(u8, scan.from, "stored-1") };
            if (state.point) self.point_reads += 1;
            return .{ .ptr = state, .vtable = &.{ .next = next, .close = close } };
        }
        fn openSnapshotGuarded(ptr: *anyopaque, allocator: std.mem.Allocator, scan: reads.RelationalStatementScan) !reads.RelationalStatementSnapshot.GuardedRead {
            const view = try openSnapshotView(ptr, allocator, scan);
            return .{ .view = view, .owner_proofs = try proofs(ptr, allocator, 0) };
        }
        fn proofs(ptr: *anyopaque, allocator: std.mem.Allocator, index: usize) ![]reads.RelationalStatementRead.OwnerRangeProof {
            const self: *Self = @ptrCast(@alignCast(ptr));
            const observations = try allocator.dupe(@import("antfly_local_sources").api_range_read_guards.Proof, &.{.{ .bucket = if (self.states[index].absent) 99 else 98, .generation = 1 }});
            return allocator.dupe(reads.RelationalStatementRead.OwnerRangeProof, &.{.{ .fence = .{ .metadata_group_id = 1, .metadata_incarnation = @splat('1'), .catalog_revision = 2, .table_id = 3, .topology_epoch = 4, .route = .{ .group_id = 5, .range_id = 6, .identity_namespace = .{ .table_id = 3, .shard_id = 5, .range_id = 6 } } }, .proofs = observations }});
        }
        fn next(ptr: *anyopaque, allocator: std.mem.Allocator, _: u32) !View.Page {
            const state: *State = @ptrCast(@alignCast(ptr));
            var arena = std.heap.ArenaAllocator.init(allocator);
            errdefer arena.deinit();
            if (state.done or state.absent) return .{ .arena = arena, .rows = &.{}, .after = null };
            state.done = true;
            const rows = try arena.allocator().alloc(View.Row, 1);
            rows[0] = .{ .id = "stored-1", .version = 9, .schema_version = 1, .value = try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(), "{\"id\":\"u1\",\"status\":\"ready\",\"quantity\":8,\"amount\":5}", .{}), .expected_content_digest = @splat(9) };
            return .{ .arena = arena, .rows = rows, .after = null };
        }
        fn normalize(_: *anyopaque, allocator: std.mem.Allocator, writes: []const db_types.BatchWrite) ![]db_types.BatchWrite {
            return allocator.dupe(db_types.BatchWrite, writes);
        }
        fn openNormalize(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: []const u8, _: db_types.ScanOptions, _: @import("../../../raft/read_gate.zig").ReadConsistency) !?View {
            return .{ .ptr = ptr, .vtable = &.{ .next = undefined, .normalize = normalize, .close = close } };
        }
        fn close(_: *anyopaque) void {}
        fn commit(ptr: *anyopaque, allocator: std.mem.Allocator, _: db_types.TxnId, _: u64, tables: []const contract.TableCommitRequest, _: db_types.SyncLevel) !?contract.CommitOutcome {
            for (tables) |table| try std.testing.expectEqual(.ordinary, table.source_producer);
            const self: *Self = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(usize, 1), tables.len);
            const table = tables[0];
            try std.testing.expectEqualStrings("physical_usage", table.table_name);
            try std.testing.expectEqual(@as(usize, 1), table.writes.len);
            try std.testing.expectEqualStrings("stored-1", table.writes[0].key);
            try std.testing.expect(table.range_guards.len != 0);
            if (self.absence_case) {
                var saw_absence = false;
                for (table.range_guards) |guard| for (guard.proofs) |proof| if (proof.bucket == 99) {
                    saw_absence = true;
                };
                try std.testing.expect(saw_absence);
            }
            try std.testing.expect(table.integrity_commands.len != 0);
            try std.testing.expectEqualDeep(self.generation_set, table.relational_integrity_generation_set.?);
            var saw_owner = false;
            for (table.integrity_commands) |command| switch (command.operation) {
                .compare_claim => |maybe_owner| if (maybe_owner) |owner| {
                    try std.testing.expectEqualStrings("stored-1", owner.parent_key);
                    try std.testing.expectEqualStrings("physical_usage", owner.parent_table);
                    saw_owner = true;
                },
                else => {},
            };
            try std.testing.expect(saw_owner);
            const row = try std.json.parseFromSlice(std.json.Value, allocator, table.writes[0].value, .{});
            defer row.deinit();
            if (self.expect_status) {
                try std.testing.expectEqualStrings("ready", row.value.object.get("status").?.string);
            } else if (self.absence_case) {
                try std.testing.expect(row.value.object.get("status").? == .null);
            } else try std.testing.expectEqual(@as(i64, 8), row.value.object.get("quantity").?.integer);
            if (self.phantom_on_commit) return .{ .conflict = .{ .table_name = "physical_usage", .key = "stored-1", .message = "range generation advanced", .retryable = true } };
            self.commits += 1;
            return .{ .committed = .{ .participant_count = 1 } };
        }
    };
    const envelope = try integrity.testCatalogEnvelope(alloc, 3, Fake.schema);
    defer alloc.free(envelope);
    const parsed = try std.json.parseFromSlice(struct { catalog: []const u8 }, alloc, envelope, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    const decoded = try alloc.alloc(u8, try std.base64.standard.Decoder.calcSizeForSlice(parsed.value.catalog));
    defer alloc.free(decoded);
    try std.base64.standard.Decoder.decode(decoded, parsed.value.catalog);
    var native = try native_catalog.decode(alloc, decoded);
    defer native.deinit();
    var fake: Fake = .{ .envelope = envelope, .digest = native.schema_digest, .generation_set = activation.generationSet(native) };
    const source: reads.TableReadSource = .{ .ptr = &fake, .supports_sql_range_guards = true, .vtable = &.{ .lookup = Fake.lookup, .scan = undefined, .query = undefined, .open_relational_statement = Fake.open, .open_relational_statement_snapshot = Fake.openSnapshot, .open_relational_snapshot_cohort = AdapterTestSnapshot(Fake).capture, .open_relational_read = Fake.openNormalize } };
    var tuple_arena = std.heap.ArenaAllocator.init(alloc);
    defer tuple_arena.deinit();
    fake.tuple = try alloc.dupe(u8, try integrity.testConflictTuple(tuple_arena.allocator(), source, &fake.records, "physical_usage", &.{"id"}, .{ .key = "proposed-1", .value = "{\"id\":\"u1\",\"status\":\"ready\",\"quantity\":1}" }));
    defer alloc.free(fake.tuple);
    fake.claim = true;
    var backend_runtime = try @import("antfly_local_sources").storage_background_runtime.BackendRuntimeHandle.init(alloc, .{ .backend = .io_threaded });
    defer backend_runtime.deinit();
    var prepared_backend = @import("antfly_local_sources").storage_mem_backend.Backend.init(alloc, .{});
    defer prepared_backend.close();
    var prepared_store = try prepared_backend.runtimeStore(alloc, .{ .name = "native-conflict-capture-test" });
    defer prepared_store.deinit();
    var durable = @import("../../transactions.zig").DurableSessionStore.initRuntime(alloc, &prepared_store);
    var server = http_server.ApiHttpServer.init(alloc, .{ .backend_runtime = backend_runtime.ptr(), .session_store = &durable }, .{ .ptr = &fake, .vtable = &.{ .status = Fake.status, .system_catalog = Fake.resolve, .supports_query_definitions = true, .admin_snapshot = Fake.snapshot, .free_admin_snapshot = Fake.freeSnapshot } }, source, .{ .ptr = &fake, .supports_sql_range_guards = true, .supports_transaction_producers = true, .vtable = &.{ .batch = undefined, .activate_range_tracking = Fake.activate, .commit_transaction_with_id = Fake.commit } });
    defer server.deinit();
    var permissions = [_]@import("../../../usermgr/mod.zig").Permission{ .{ .resource = @constCast("*"), .resource_type = .table, .type = .read }, .{ .resource = @constCast("*"), .resource_type = .table, .type = .write } };
    var identity = try http_server.cloneCatalogIdentity(alloc, .{ .username = @constCast("native_conflict_writer"), .permissions = &permissions });
    defer if (identity) |*owned| owned.deinit(alloc);
    var adapter: Adapter = .{ .server = &server, .identity = &identity, .context = .{} };
    const corpus = try std.json.parseFromSlice(std.json.Value, alloc, @import("antfly_local_sources").sql_parity_fixtures.inventory, .{});
    defer corpus.deinit();
    const sql = for (corpus.value.object.get("entries").?.array.items) |entry| {
        if (std.mem.eql(u8, entry.object.get("id").?.string, "sql-1411")) break entry.object.get("sql").?.string;
    } else return error.TestMissingCorpusCase;
    var compiled = try compiler.compile(alloc, sql, .{});
    defer compiled.deinit();
    var result = try adapter.execute(alloc, &compiled, &.{}, .{}, null);
    defer result.deinit();
    try std.testing.expectEqual(@as(usize, 1), fake.captures);
    try std.testing.expectEqual(@as(usize, 1), fake.point_reads);
    try std.testing.expectEqual(@as(usize, 1), fake.publication_reads);
    try std.testing.expectEqual(@as(usize, 2), fake.dynamic_opens);
    try std.testing.expectEqual(@as(usize, 1), fake.commits);
    try std.testing.expectEqualStrings("u1", result.output.rows[0][0].string);
    const select_sql = for (corpus.value.object.get("entries").?.array.items) |entry| {
        if (std.mem.eql(u8, entry.object.get("id").?.string, "sql-1440")) break entry.object.get("sql").?.string;
    } else return error.TestMissingCorpusCase;
    fake.expect_status = true;
    var select_compiled = try compiler.compile(alloc, select_sql, .{});
    defer select_compiled.deinit();
    var select_result = try adapter.execute(alloc, &select_compiled, &.{}, .{}, null);
    defer select_result.deinit();
    try std.testing.expectEqual(@as(usize, 2), fake.captures);
    try std.testing.expectEqual(@as(usize, 2), fake.point_reads);
    try std.testing.expectEqual(@as(usize, 2), fake.publication_reads);
    try std.testing.expectEqual(@as(usize, 5), fake.dynamic_opens);
    try std.testing.expectEqual(@as(usize, 2), fake.commits);
    try std.testing.expectEqualStrings("u1", select_result.output.rows[0][0].string);
    try std.testing.expectEqualStrings("ready", select_result.output.rows[0][1].string);
    fake.phantom_on_commit = true;
    try std.testing.expectError(error.SqlWriteConflict, adapter.execute(alloc, &select_compiled, &.{}, .{}, null));
    try std.testing.expectEqual(@as(usize, 2), fake.commits);
    fake.expect_status = false;
    fake.absence_case = true;
    var absent_compiled = try compiler.compile(alloc, "INSERT INTO usage_records (id, status, quantity) VALUES ('u1', 'ready', 1) ON CONFLICT (id) DO UPDATE SET status = (SELECT status FROM usage_records WHERE id = 'missing')", .{});
    defer absent_compiled.deinit();
    try std.testing.expectError(error.SqlWriteConflict, adapter.execute(alloc, &absent_compiled, &.{}, .{}, null));
    try std.testing.expectEqual(@as(usize, 2), fake.commits);
}

test "SQL mutation classification preserves wrapped definite conflicts and constraints" {
    const cases = [_]struct { status: u16, body: []const u8, expected: anyerror }{
        .{ .status = 409, .body = "{\"error\":\"batch transaction conflicted\"}", .expected = error.SqlWriteConflict },
        .{ .status = 409, .body = "{\"error\":\"ForeignKeyReferenced\"}", .expected = error.ForeignKeyViolation },
        .{ .status = 409, .body = "{\"error\":\"ForeignKeyMatchFullViolation\"}", .expected = error.ForeignKeyViolation },
        .{ .status = 400, .body = "{\"error\":\"RelationalCheckViolation\"}", .expected = error.RelationalCheckViolation },
        .{ .status = 413, .body = "{\"error\":\"RelationalIndexKeyTooLarge\"}", .expected = error.RelationalIndexKeyTooLarge },
        .{ .status = 409, .body = "{\"error\":\"standby is read-only\"}", .expected = error.HAReadOnlyStandby },
        .{ .status = 409, .body = "{\"code\":\"transaction_outcome_unknown\",\"error\":\"UniqueConstraintViolation\"}", .expected = error.SqlMutationOutcomeUnknown },
        .{ .status = 429, .body = "{\"code\":\"transaction_outcome_unknown\"}", .expected = error.SqlMutationOutcomeUnknown },
        .{ .status = 409, .body = "{\"status\":\"committed_pending\",\"error\":\"UniqueConstraintViolation\"}", .expected = error.SqlMutationOutcomeUnknown },
        .{ .status = 500, .body = "{\"error\":\"UniqueConstraintViolation\"}", .expected = error.SqlMutationOutcomeUnknown },
        .{ .status = 400, .body = "{malformed receipt", .expected = error.SqlMutationOutcomeUnknown },
    };
    for (cases) |case| try std.testing.expectEqual(case.expected, classifyMutationFailure(case.status, case.body).err);
    for ([_]anyerror{ error.TemporalOverlapViolation, error.TemporalEmptyRange }) |failure| {
        const a = std.testing.allocator;
        const definite = try std.json.Stringify.valueAlloc(a, .{ .@"error" = @errorName(failure) }, .{});
        defer a.free(definite);
        try std.testing.expectEqual(failure, classifyMutationFailure(409, definite).err);
        const unknown = try std.json.Stringify.valueAlloc(a, .{ .@"error" = @errorName(failure), .status = "committed_pending" }, .{});
        defer a.free(unknown);
        try std.testing.expectEqual(error.SqlMutationOutcomeUnknown, classifyMutationFailure(409, unknown).err);
        try std.testing.expectEqual(error.SqlMutationOutcomeUnknown, classifyMutationFailure(500, definite).err);
    }
}

test "SQL lake statement wrapper preserves ordering counts estimates and split source lifetime" {
    const a = std.testing.allocator;
    const Fixture = struct {
        statement_closed: bool = false,
        children: usize = 0,
        fn next(_: *anyopaque, _: std.mem.Allocator, _: u32) !catalog.Page {
            return .{ .rows = &.{} };
        }
        fn count(raw: *anyopaque) !?u64 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expect(!self.statement_closed);
            return 12345;
        }
        fn childClose(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            std.debug.assert(!self.statement_closed);
            self.children -= 1;
        }
        fn split(raw: *anyopaque, alloc: std.mem.Allocator, maximum: usize) !?[]catalog.Cursor {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expect(!self.statement_closed);
            const children = try alloc.alloc(catalog.Cursor, @min(maximum, 2));
            for (children) |*child| child.* = .{ .ptr = self, .next = next, .close = childClose, .count_rows = count };
            self.children += children.len;
            return children;
        }
        fn close(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            std.debug.assert(self.children == 0);
            self.statement_closed = true;
        }
    };
    var fixture: Fixture = .{};
    const physical: catalog.Cursor = .{ .ptr = &fixture, .next = Fixture.next, .close = Fixture.close, .order_satisfied = true, .row_upper_bound = 20000, .managed_access = .{ .path = .sparse, .public_conditions = 2, .private_cells_per_row = 1 }, .estimated_rows = 12345, .estimated_bytes = 98765, .ordered_split_bytes = 64, .count_rows = Fixture.count, .split_scan = Fixture.split, .split_ordered = Fixture.split };
    const owner = try a.create(Adapter.SingleStatementCursor);
    owner.* = .{ .alloc = a, .statement = .{ .ptr = &fixture, .cursors = &.{physical}, .close = Fixture.close } };
    const wrapped = owner.asCursor();
    try std.testing.expect(wrapped.order_satisfied);
    try std.testing.expectEqual(physical.managed_access, wrapped.managed_access);
    try std.testing.expectEqual(physical.row_upper_bound, wrapped.row_upper_bound);
    try std.testing.expectEqual(physical.estimated_rows, wrapped.estimated_rows);
    try std.testing.expectEqual(physical.estimated_bytes, wrapped.estimated_bytes);
    try std.testing.expectEqual(physical.ordered_split_bytes, wrapped.ordered_split_bytes);
    try std.testing.expect(wrapped.next_columns == null and wrapped.set_dynamic_filter == null);
    try std.testing.expectEqual(@as(?u64, 12345), try wrapped.count_rows.?(wrapped.ptr));
    for ([_]*const fn (*anyopaque, std.mem.Allocator, usize) anyerror!?[]catalog.Cursor{ wrapped.split_scan.?, wrapped.split_ordered.? }) |split| {
        const children = (try split(wrapped.ptr, a, 4)).?;
        for (children) |child| {
            try std.testing.expectEqual(@as(?u64, 12345), try child.count_rows.?(child.ptr));
            child.close(child.ptr);
        }
        a.free(children);
    }
    wrapped.close(wrapped.ptr);
    try std.testing.expect(fixture.statement_closed);
}

test "lake SQL failed aggregate admission releases control before its descriptor" {
    const FailedOpen = struct {
        fn open(a: std.mem.Allocator) !void {
            const owner = try a.create(Adapter.AggregateArtifactCursor);
            owner.a = a;
            owner.reader_lease = null;
            owner.arena = .init(a);
            owner.final_page = .init(a);
            defer owner.destroyControl();
            _ = try owner.arena.allocator().alloc(u8, 128);
            return error.NativeArtifactStorageRequired;
        }
    };
    try std.testing.expectError(error.NativeArtifactStorageRequired, FailedOpen.open(std.testing.allocator));
}

test "SQL receipt polling expiration preserves caller cancellation and statement deadlines" {
    try std.testing.expectEqual(error.ReadRequirementNotReady, Adapter.receiptPollingError(.{}, 0, error.DeadlineExceeded));
    try std.testing.expectEqual(error.DeadlineExceeded, Adapter.receiptPollingError(.{ .deadline_ns = 0 }, 0, error.DeadlineExceeded));
    var signal = std.atomic.Value(bool).init(true);
    try std.testing.expectEqual(error.Canceled, Adapter.receiptPollingError(.{ .cancellation = operation.CancellationToken.fromAtomic(&signal) }, 0, error.DeadlineExceeded));
    try std.testing.expectEqual(error.LakeCatalogForbidden, Adapter.receiptPollingError(.{}, 0, error.LakeCatalogForbidden));
}

test "SQL receipt readiness shares one deadline across preflight and scan checks" {
    var budget: ReceiptWaitBudget = .{};
    const start: u64 = 100 * std.time.ns_per_ms;
    const deadline = budget.deadline(start, 10);
    try std.testing.expectEqual(start + 10 * std.time.ns_per_ms, deadline);
    // Time spent obtaining the preflight result remains spent when the scan
    // checks readiness again, including after the original deadline expires.
    try std.testing.expectEqual(deadline, budget.deadline(start + 9 * std.time.ns_per_ms, 10));
    try std.testing.expectEqual(deadline, budget.deadline(start + 11 * std.time.ns_per_ms, 10));
    budget = .{};
    try std.testing.expectEqual(start + 30 * std.time.ns_per_ms, budget.deadline(start + 20 * std.time.ns_per_ms, 10));
    budget = .{};
    try std.testing.expectEqual(start, budget.deadline(start, 0));
    try std.testing.expect(budget.deadline_ns == null);
    try std.testing.expectEqual(std.math.maxInt(u64), budget.deadline(std.math.maxInt(u64) - 1, 10));
}

test "SQL pgwire graph verification checks the bound catalog incarnation for empty and populated graphs" {
    const Probe = struct {
        incarnation: [16]u8 = @splat(1),
        fn call(raw: *anyopaque, a: std.mem.Allocator, _: operation.RequestContext, input: @import("../../../system_catalog/server_call.zig").Call) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return switch (input) {
                .graph_authority => a.dupe(u8, "{\"present\":true}"),
                .resolve_many => |request| blk: {
                    try std.testing.expect(request.include_source_epoch);
                    try std.testing.expectEqual(@as(?u64, 7), request.expected_revision);
                    const rows = [_]?system_catalog.ResolvedTable{.{ .table_id = 8, .name = "docs" }};
                    break :blk std.json.Stringify.valueAlloc(a, system_catalog.ResolvedMany{ .revision = 7, .source_epoch = .{ .revision = 1, .incarnation = self.incarnation }, .tables = rows[0..request.targets.len] }, .{});
                },
                else => error.UnexpectedCatalogCall,
            };
        }
    };
    const a = std.testing.allocator;
    var probe: Probe = .{};
    var server = http_server.ApiHttpServer.init(a, .{}, .{ .ptr = &probe, .vtable = &.{ .status = undefined, .supports_graph_authority_probe = true, .system_catalog = Probe.call } }, null, null);
    defer server.deinit();
    var identity: ?http_server.AuthenticatedIdentity = null;
    var adapter: Adapter = .{ .server = &server, .identity = &identity, .context = .{ .bound_catalog_incarnation = @splat(1) } };
    const deps = [_]catalog.Table{.{ .id = 8, .physical_name = "docs", .columns = &.{}, .schema_version = 1, .scope = .{ .database = "default", .namespace = "public", .name = "docs", .revision = 7 } }};
    var binding: catalog.graph_relation.Binding = .{ .graph = .{ .name = "g", .incarnation = 9, .revision = 1, .labels = &.{}, .relationships = &.{} }, .catalog_json = "", .definition = undefined, .dependencies = &.{} };
    const table: catalog.Table = .{ .id = 9, .physical_name = "g", .columns = &.{}, .schema_version = 1, .graph = &binding, .scope = .{ .database = "default", .namespace = "public", .name = "g", .revision = 7 } };
    for (0..2) |count| {
        binding.dependencies = deps[0..count];
        probe.incarnation = @splat(1);
        try adapter.verify(a, table);
        probe.incarnation = @splat(2);
        try std.testing.expectError(error.CatalogGenerationChanged, adapter.verify(a, table));
    }
}

test "lake SQL GRAPH_TABLE shared graph joins release every provider allocation" {
    const cypher = @import("cypher");
    const port = @import("antfly_local_sources").storage_statement_read_fence;
    const Fake = struct {
        const Self = @This();
        mixed: bool = false,
        wide: bool = false,
        captures: usize = 0,
        points: bool = false,
        expect_full_overlay: bool = false,
        full_overlays: usize = 0,
        releases: usize = 0,
        catalog_reads: usize = 0,
        guard_batches: usize = 0,
        const graph: cypher.catalog.Graph = .{ .name = "knowledge", .incarnation = 1, .revision = 1, .labels = &.{ .{ .name = "Document", .table = "docs", .table_id = 7 }, .{ .name = "Unused", .table = "other", .table_id = 8 } }, .relationships = &.{} };
        const nodes = [_]cypher.value.Node{
            .{ .identity = .{ .table = "docs", .key = "a" }, .labels = &.{"Document"}, .properties = &.{.{ .name = "id", .value = .{ .string = "a" } }} },
            .{ .identity = .{ .table = "docs", .key = "b" }, .labels = &.{"Document"}, .properties = &.{.{ .name = "id", .value = .{ .string = "b" } }} },
        };
        const record: system_catalog.Resource = .{ .kind = .graph, .id = 1, .name = "knowledge", .source_json = "{\"labels\":[{\"name\":\"Document\",\"table\":\"docs\"},{\"name\":\"Unused\",\"table\":\"other\"}]}", .graph_tables = &.{ .{ .label_index = 0, .table_id = 7, .storage_name = "docs" }, .{ .label_index = 1, .table_id = 8, .storage_name = "other" } } };
        fn status(_: *anyopaque, a: std.mem.Allocator) ![]u8 {
            return a.dupe(u8, "{}");
        }
        fn resolve(ptr: *anyopaque, a: std.mem.Allocator, _: operation.RequestContext, call: @import("../../../system_catalog/server_call.zig").Call) ![]u8 {
            const self: *Self = @ptrCast(@alignCast(ptr));
            return switch (call) {
                .read => read: {
                    self.catalog_reads += 1;
                    break :read std.json.Stringify.valueAlloc(a, system_catalog.State{ .revision = 1, .resources = &.{record} }, .{});
                },
                .graph_authority => |request| std.json.Stringify.valueAlloc(a, .{ .present = request.graph_id == 1 and std.mem.eql(u8, request.name, "knowledge") }, .{}),
                .policy_publication_status => a.dupe(u8, "null"),
                .resolve_many => |request| resolve: {
                    try std.testing.expectEqual(@as(usize, 2), request.targets.len);
                    if (!request.include_query_definitions) self.guard_batches += 1;
                    const tables = try a.alloc(?system_catalog.ResolvedTable, request.targets.len);
                    for (request.targets, tables) |target, *out| {
                        const id: u64 = if (std.mem.eql(u8, target.table, "docs")) 7 else 8;
                        out.* = .{ .table_id = id, .name = target.table, .query_definition = .{ .table_id = id, .schema_json = "{\"version\":1,\"storage_mode\":\"document\",\"default_type\":\"Document\",\"document_schemas\":{\"Document\":{\"schema\":{\"type\":\"object\",\"properties\":{\"id\":{\"type\":\"string\"}}}}}}", .read_schema_json = "", .indexes_json = "{}" } };
                    }
                    break :resolve std.json.Stringify.valueAlloc(a, system_catalog.ResolvedMany{ .revision = 1, .tables = tables }, .{});
                },
                else => error.UnexpectedCatalogCall,
            };
        }
        fn bind(_: *anyopaque, _: std.mem.Allocator, _: cypher.catalog.Graph) !void {}
        fn checkpoint(_: *anyopaque) !void {}
        fn scan(_: *anyopaque, a: std.mem.Allocator, _: []const u8, after: ?[]const u8, _: usize) !cypher.backend.Page(*const cypher.value.Node) {
            return .{ .items = if (after == null) try a.dupe(*const cypher.value.Node, &.{ &nodes[0], &nodes[1] }) else &.{} };
        }
        fn get(_: *anyopaque, _: std.mem.Allocator, id: cypher.value.Identity) !?*const cypher.value.Node {
            for (&nodes) |*node| if (std.mem.eql(u8, id.table, node.identity.table) and std.mem.eql(u8, id.key, node.identity.key)) return node;
            return null;
        }
        fn expand(_: *anyopaque, _: std.mem.Allocator, _: cypher.catalog.Relationship, _: cypher.value.Identity, _: cypher.ast.Direction, _: ?[]const u8, _: usize) !cypher.backend.Page(*const cypher.value.Relationship) {
            return .{ .items = &.{} };
        }
        const Cut = struct {
            a: std.mem.Allocator,
            fake: *Self,
            fn invoke(ptr: *anyopaque, a: std.mem.Allocator, body: []const u8) ![]u8 {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                const backend: cypher.backend.Backend = .{ .ptr = self.fake, .vtable = &.{ .bind = bind, .checkpoint = checkpoint, .scan = scan, .get = get, .expand = expand } };
                return (cypher.rpc.Owner{ .backend = backend, .graph = graph, .table = "docs" }).execute(a, body);
            }
            fn release(ptr: *anyopaque) void {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                self.fake.releases += 1;
                self.a.destroy(self);
            }
        };
        fn open(ptr: *anyopaque, a: std.mem.Allocator, input: port.GraphStatement) !port.GraphRead {
            const self: *Self = @ptrCast(@alignCast(ptr));
            try std.testing.expect(input.partial_graph);
            if (self.mixed) {
                try std.testing.expectEqual(@as(usize, 2), input.tables.len);
                for (input.tables) |table| {
                    if (std.mem.eql(u8, table.name, "docs")) {
                        try std.testing.expectEqual(@as(usize, if (self.wide) 4096 else 1), table.keys.?.len);
                        if (self.wide) {
                            for (table.keys.?) |key| try std.testing.expectEqual(@as(usize, 224), key.len);
                        } else try std.testing.expectEqualStrings("a", table.keys.?[0]);
                        try std.testing.expectEqual(@as(usize, 0), table.indexes.?.len);
                    } else {
                        try std.testing.expectEqualStrings("other", table.name);
                        try std.testing.expect(table.keys == null and table.indexes == null);
                    }
                }
                return error.CypherObservationsUnavailable;
            }
            try std.testing.expectEqual(@as(usize, 1), input.tables.len);
            try std.testing.expectEqualStrings("docs", input.tables[0].name);
            if (self.expect_full_overlay) {
                try std.testing.expect(input.tables[0].keys == null);
                try std.testing.expect(input.tables[0].indexes == null);
                self.full_overlays += 1;
                return error.CypherObservationsUnavailable;
            }
            try std.testing.expect(input.tables[0].indexes != null);
            try std.testing.expectEqual(@as(usize, 0), input.tables[0].indexes.?.len);
            if (self.points) {
                const keys = input.tables[0].keys orelse return error.TestUnexpectedResult;
                try std.testing.expectEqual(@as(usize, 2), keys.len);
                var a_key = false;
                var b_key = false;
                for (keys) |key| {
                    a_key = a_key or std.mem.eql(u8, key, "a");
                    b_key = b_key or std.mem.eql(u8, key, "b");
                }
                try std.testing.expect(a_key and b_key);
            } else try std.testing.expect(input.tables[0].keys == null);
            const cut = try a.create(Cut);
            cut.* = .{ .a = a, .fake = self };
            self.captures += 1;
            return .{ .ptr = cut, .vtable = &.{ .invoke = Cut.invoke, .release = Cut.release } };
        }
    };
    const a = std.testing.allocator;
    var fake: Fake = .{};
    var server = http_server.ApiHttpServer.init(a, .{}, .{ .ptr = &fake, .vtable = &.{ .status = undefined, .system_catalog = Fake.resolve, .supports_query_definitions = true, .supports_graph_authority_probe = true } }, .{ .ptr = &fake, .vtable = &.{ .lookup = undefined, .scan = undefined, .query = undefined, .open_cypher_statement = Fake.open } }, null);
    defer server.deinit();
    var identity: ?http_server.AuthenticatedIdentity = null;
    var adapter: Adapter = .{ .server = &server, .identity = &identity, .context = .{} };
    var compiled = try @import("antfly_local_sources").sql_compiler.compile(a, "SELECT g.key,h.key FROM GRAPH_TABLE(knowledge MATCH (n IS Document) WHERE n.id='a' COLUMNS (antfly.documentKey(n) AS key)) g JOIN GRAPH_TABLE(knowledge MATCH (n IS Document) WHERE n.id='b' COLUMNS (antfly.documentKey(n) AS key)) h ON true", .{});
    defer compiled.deinit();
    var result = try adapter.execute(a, &compiled, &.{}, .{}, null);
    defer result.deinit();
    try std.testing.expectEqual(@as(usize, 1), result.output.rows.len);
    try std.testing.expectEqualStrings("a", result.output.rows[0][0].string);
    try std.testing.expectEqualStrings("b", result.output.rows[0][1].string);
    try std.testing.expectEqual(@as(usize, 1), fake.captures);
    try std.testing.expectEqual(fake.captures, fake.releases);
    // Two graph aliases admit the full schema once each. Page guards never
    // fetch graph JSON and still fence the uncaptured table in one batch.
    try std.testing.expectEqual(@as(usize, 2), fake.catalog_reads);
    try std.testing.expect(fake.guard_batches >= 2);
    fake.points = true;
    var point_query = try @import("antfly_local_sources").sql_compiler.compile(a, "SELECT g.key,h.key FROM GRAPH_TABLE(knowledge MATCH (n IS Document) WHERE antfly.documentKey(n)=$1 COLUMNS (antfly.documentKey(n) AS key)) g JOIN GRAPH_TABLE(knowledge MATCH (n IS Document) WHERE antfly.documentKey(n)=$2 COLUMNS (antfly.documentKey(n) AS key)) h ON true", .{});
    defer point_query.deinit();
    // Both graph relations share one physical table. The cohort must union
    // their separately bound keys, and reuse those bindings in both cursors.
    for (0..2) |iteration| {
        const first_key: []const u8 = if (iteration == 0) "a" else "b";
        const second_key: []const u8 = if (iteration == 0) "b" else "a";
        var points = try adapter.execute(a, &point_query, &.{ .{ .string = first_key }, .{ .string = second_key } }, .{}, null);
        defer points.deinit();
        try std.testing.expectEqual(@as(usize, 1), points.output.rows.len);
        try std.testing.expectEqualStrings(first_key, points.output.rows[0][0].string);
        try std.testing.expectEqualStrings(second_key, points.output.rows[0][1].string);
    }
    try std.testing.expectEqual(@as(usize, 3), fake.captures);
    try std.testing.expectEqual(fake.captures, fake.releases);
    // READ COMMITTED has staged writes without range guards. Verify the
    // descriptor presented to capture before eager overlay projection.
    var deletes = [_][]const u8{"a"};
    var staged_tables = [_]@import("../../transactions.zig").TableCommitRequest{.{ .table_name = @constCast("logical-docs"), .batch = .{ .deletes = &deletes } }};
    var bindings = [_]@import("../../transactions.zig").CatalogBinding{.{ .logical = "logical-docs", .physical = "docs" }};
    var staged: @import("../../transactions.zig").OwnedTransactionCommitRequest = .{ .tables = &staged_tables, .catalog_bindings = .{ .items = &bindings, .capacity = bindings.len, .pointer_stability = .{} } };
    adapter.staged = &staged;
    adapter.range_reads = null;
    fake.expect_full_overlay = true;
    try std.testing.expectError(error.CypherObservationsUnavailable, adapter.execute(a, &point_query, &.{ .{ .string = "a" }, .{ .string = "b" } }, .{}, null));
    try std.testing.expectEqual(@as(usize, 1), fake.full_overlays);
    fake.expect_full_overlay = false;
    // Neither an unrelated table nor an unreferenced label of this graph
    // broadens capture. The fake requires the original bounded key union.
    for (0..3) |step| {
        if (step < 2) staged_tables[0].table_name = @constCast(if (step == 0) "unrelated" else "other") else {
            staged_tables[0].table_name = @constCast("logical-docs");
            staged_tables[0].batch.deletes = &.{};
        }
        var unaffected = try adapter.execute(a, &point_query, &.{ .{ .string = "a" }, .{ .string = "b" } }, .{}, null);
        defer unaffected.deinit();
        try std.testing.expectEqual(@as(usize, 1), unaffected.output.rows.len);
    }
    try std.testing.expectEqual(@as(usize, 6), fake.captures);
    try std.testing.expectEqual(fake.captures, fake.releases);
    staged_tables[0].table_name = @constCast("other");
    staged_tables[0].batch.deletes = &deletes;
    fake.mixed = true;
    var mixed = try @import("antfly_local_sources").sql_compiler.compile(a, "SELECT g.key,h.key FROM GRAPH_TABLE(knowledge MATCH(n IS Document) WHERE antfly.documentKey(n)=$1 COLUMNS(antfly.documentKey(n) AS key)) g JOIN GRAPH_TABLE(knowledge MATCH(n IS Unused) WHERE antfly.documentKey(n)=$1 COLUMNS(antfly.documentKey(n) AS key)) h ON true", .{});
    defer mixed.deinit();
    try std.testing.expectError(error.CypherObservationsUnavailable, adapter.execute(a, &mixed, &.{.{ .string = "a" }}, .{}, null));
    // A staged-only relation must not consume another wide-domain proof. A
    // mixed relation must still prove its unstaged physical dependency.
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    const sa = scratch.allocator();
    var keys = std.json.Array.init(sa);
    for (0..4096) |i| try keys.append(.{ .string = try std.fmt.allocPrint(sa, "{d:0>224}", .{i}) });
    fake.wide = true;
    for ([_][]const u8{
        "SELECT g.key,h.key FROM GRAPH_TABLE(knowledge MATCH(o IS Unused) WHERE antfly.documentKey(o) IN $1 COLUMNS(antfly.documentKey(o) AS key)) h JOIN GRAPH_TABLE(knowledge MATCH(n IS Document) WHERE antfly.documentKey(n) IN $1 COLUMNS(antfly.documentKey(n) AS key)) g ON true",
        "SELECT g.key FROM GRAPH_TABLE(knowledge MATCH(n IS Document),(o IS Unused) WHERE antfly.documentKey(n) IN $1 AND antfly.documentKey(o) IN $1 COLUMNS(antfly.documentKey(n) AS key)) g",
    }) |text| {
        var wide = try @import("antfly_local_sources").sql_compiler.compile(a, text, .{});
        defer wide.deinit();
        try std.testing.expectError(error.CypherObservationsUnavailable, adapter.execute(a, &wide, &.{.{ .array = keys }}, .{}, null));
    }
}

test "SQL pgwire native graph arguments borrow scalars without materializing unrelated parameters" {
    const scalar = @import("antfly_local_sources").sql_scalar;
    const numeric = @import("antfly_local_sources").sql_numeric_value;
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var context: numeric.Context = .{ .alloc = a };
    var number = try numeric.parse(&context, "12345678901234567890.125");
    defer number.deinit();
    var adapter: Adapter = undefined;
    adapter.graph_parameters = &.{.{ .integer = 99 }};
    adapter.graph_parameter_cells = &.{ scalar.Datum.json(.{ .integer = 7 }), scalar.Datum{}, scalar.Datum.typedNumeric(&number.value) };
    try std.testing.expectEqual(@as(i64, 7), (try adapter.graphParameter(a, 1)).integer);
    try std.testing.expect((try adapter.graphParameter(a, 2)) == .null);
    try std.testing.expectEqualStrings("12345678901234567890.125", (try adapter.graphParameter(a, 3)).number_string);
    try std.testing.expectError(error.InvalidSqlParameters, adapter.graphParameter(a, 4));
    adapter.graph_parameter_cells = null;
    try std.testing.expectEqual(@as(i64, 99), (try adapter.graphParameter(a, 1)).integer);
}

test "SQL pgwire native read cursor keeps transported JSON encoded through column pages and retires cache owners" {
    const Sources = @import("antfly_local_sources");
    const View = Sources.storage_relational_read_view.View;
    const Payload = @import("../../retained_read_page.zig");
    const Fixture = struct {
        bytes: []const u8,
        delivered: bool = false,
        fn next(raw: *anyopaque, a: std.mem.Allocator, _: u32) !View.Page {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.delivered) return .{ .arena = .init(a), .rows = &.{}, .after = null };
            self.delivered = true;
            return Payload.decode(a, self.bytes, 1, 3, 1);
        }
        fn close(_: *anyopaque) void {}
    };
    const a = std.testing.allocator;
    var source = std.heap.ArenaAllocator.init(a);
    defer source.deinit();
    const sa = source.allocator();
    const json = try std.json.parseFromSliceLeaky(std.json.Value, sa, "{\"x\":[9007199254740993]}", .{ .parse_numbers = false });
    const layout = try catalog.Row.TypedLayout.init(sa, &.{"j"});
    const encoded_page = try Payload.encode(sa, 1, &.{.{ .id = "key", .version = 1, .schema_version = 3, .value = .null, .typed_cells = .{ .layout = layout, .values = &.{Sources.sql_scalar.Datum.json(json)} } }}, null);
    var fixture: Fixture = .{ .bytes = encoded_page };
    var adapter: Adapter = undefined;
    adapter.context = .{};
    adapter.page_request = null;
    const table: catalog.Table = .{ .id = 1, .physical_name = "docs", .schema_version = 3, .columns = &.{.{ .name = "j", .path = "j", .type = .json }} };
    var projection = try Sources.sql_document_row.Projection.init(a, table, &.{"j"});
    defer projection.deinit(a);
    var budget: Sources.sql_memory_budget = .{ .backing = a, .limit = 1 << 20 };
    var cursor: Adapter.ReadCursor = .{ .alloc = budget.allocator(), .adapter = &adapter, .schema_version = 3, .projection = projection, .view = .{ .ptr = &fixture, .vtable = &.{ .next = Fixture.next, .close = Fixture.close } } };
    defer cursor.retireColumns();
    cursor.require_primary_digest = true;
    try std.testing.expectError(error.UnsupportedSqlExecution, Adapter.ReadCursor.nextColumns(&cursor, a, 1));
    try std.testing.expect(!fixture.delivered);
    cursor.require_primary_digest = false;
    const columns = try Adapter.ReadCursor.nextColumns(&cursor, a, 1);
    try std.testing.expectEqualStrings("{\"x\":[9007199254740993]}", (try columns.encodedJson(0, "j")).?);
    try std.testing.expectEqualStrings("key", (try columns.cell(sa, 0, "_id")).value.string);
    const page_row = cursor.column_page.?.rows[0];
    const columnar = page_row.typed_cells.?.columnar.?.blocks[0];
    const range = (try columnar.frozenJson(0, 0, false)).?;
    const frozen = columnar.json_owner.?.cached.get(@intFromPtr(range.bytes.ptr)).?;
    try std.testing.expect(frozen.value == null);
    const end = try Adapter.ReadCursor.nextColumns(&cursor, a, 1);
    try std.testing.expectEqual(@as(usize, 0), end.selection.len);
    cursor.retireColumns();
    try std.testing.expectEqual(@as(usize, 0), budget.live);
}

test "public execution SQL estimates use planning metadata without row authority" {
    const a = std.testing.allocator;
    const planning = @import("../../join_planning.zig");
    const generation = try a.create(planning.Generation);
    generation.* = .{ .alloc = a, .arena = .init(a) };
    defer generation.release();
    try generation.tables.put(generation.arena.allocator(), "physical", .{ .table_id = 7, .name = "physical", .stats = .{ .row_count = 100, .row_count_known = true, .size_bytes = 4096, .size_bytes_known = true } });
    const Fake = struct {
        generation: *planning.Generation,
        captures: usize = 0,
        fail: bool = false,
        fn capture(raw: *anyopaque, budget: @import("../../table_router.zig").RouteBudget) !?*planning.Generation {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try budget.check();
            self.captures += 1;
            if (self.fail) return error.MockMetadataFailure;
            return self.generation.retain();
        }
        fn resolve(_: *anyopaque, alloc: std.mem.Allocator, _: operation.RequestContext, call: @import("../../../system_catalog/server_call.zig").Call) ![]u8 {
            try std.testing.expect(call == .resolve_many);
            return alloc.dupe(u8, "{\"revision\":3,\"tables\":[{\"table_id\":7,\"name\":\"physical\"}]}");
        }
    };
    var fake: Fake = .{ .generation = generation };
    // All row, search, mutation and tracking authorities remain poisoned.
    var server = adapterTestServer();
    defer server.deinit();
    server.source = .{ .ptr = &fake, .vtable = &.{ .status = undefined, .system_catalog = Fake.resolve, .acquire_join_planning = Fake.capture } };
    var identity: ?http_server.AuthenticatedIdentity = null;
    var adapter: Adapter = .{ .server = &server, .identity = &identity, .context = .{} };
    const table: catalog.Table = .{ .id = 7, .physical_name = "physical", .schema_version = 9, .columns = &.{}, .scope = .{ .database = "d", .namespace = "n", .name = "logical", .revision = 3 } };
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scans = [_]catalog.StatementScan{.{ .table = table, .request = .{ .fields = &.{}, .limit = 1 } }};
    const estimates = try Adapter.estimateScans(&adapter, arena.allocator(), &scans);
    try std.testing.expectEqual(@as(?u64, 100), estimates[0].estimated_rows);
    try std.testing.expectEqual(@as(?u64, 4096), estimates[0].estimated_bytes);
    try std.testing.expectEqual(@as(usize, 1), fake.captures);
    generation.tables.getPtr("physical").?.stats.row_count_known = false;
    const unknown = try Adapter.estimateScans(&adapter, arena.allocator(), &scans);
    try std.testing.expect(unknown[0].estimated_rows == null);
    fake.fail = true;
    try std.testing.expectError(error.MockMetadataFailure, Adapter.estimateScans(&adapter, a, &scans));
}

test "SQL concurrent index DDL rejects transaction blocks before catalog dispatch" {
    for ([_][]const u8{
        "CREATE INDEX CONCURRENTLY by_status ON items(status) WHERE status='pending'",
        "CREATE UNIQUE INDEX CONCURRENTLY by_status ON items(status)",
        "DROP INDEX CONCURRENTLY by_status",
    }) |query| {
        var compiled = try @import("antfly_local_sources").sql_compiler.compile(std.testing.allocator, query, .{});
        defer compiled.deinit();
        try std.testing.expectError(error.SqlConcurrentDdlInTransaction, rejectTransactionalDdl(compiled.statement));
        try std.testing.expectEqualStrings("25001", @import("antfly_local_sources").sql_errors.describe(error.SqlConcurrentDdlInTransaction).code);
    }
}

test "distributed txn SQL command owner requires a native session and retires without publication" {
    var server = adapterTestServer();
    defer server.deinit();
    var identity: ?http_server.AuthenticatedIdentity = null;
    var adapter: Adapter = .{ .server = &server, .identity = &identity, .context = .{} };
    try std.testing.expectError(error.SqlStatementSnapshotRequired, Adapter.beginCommand(&adapter, std.testing.allocator));
    var guards: @import("../../transactions.zig").OwnedTransactionCommitRequest = .{};
    defer guards.deinit(std.testing.allocator);
    adapter.active_transaction = @splat(7);
    adapter.range_reads = &guards;
    const command = try Adapter.beginCommand(&adapter, std.testing.allocator);
    defer command.abort(command.ptr);
    try std.testing.expect(adapter.command != null);
    try std.testing.expectError(error.SqlStatementSnapshotRequired, Adapter.beginCommand(&adapter, std.testing.allocator));
    try command.finish(command.ptr);
    try std.testing.expect(!adapter.ranges_staged);
    try std.testing.expect(adapter.outcome_transaction_id == null);
}

test "distributed txn SQL reusable preparation owns fallback validators beyond row scratch" {
    const a = std.testing.allocator;
    var server = adapterTestServer();
    defer server.deinit();
    var identity: ?http_server.AuthenticatedIdentity = null;
    var adapter: Adapter = .{ .server = &server, .identity = &identity, .context = .{} };
    const schema = "{\"version\":7,\"storage_mode\":\"relational\",\"default_type\":\"row\",\"document_schemas\":{\"row\":{\"schema\":{\"type\":\"object\",\"properties\":{\"id\":{\"type\":\"integer\"}},\"additionalProperties\":false}}}}";
    // The shared cache deliberately falls back to a lease-owned validator for
    // schema bytes above its entry budget. Exercise that actual owner path.
    const json = try a.alloc(u8, (1 << 20) + schema.len);
    defer a.free(json);
    @memset(json, ' ');
    @memcpy(json[0..schema.len], schema);
    var row = std.heap.ArenaAllocator.init(a);
    defer row.deinit();
    var owner: Adapter.MutationPreparation = .{ .adapter = &adapter, .allocator = a, .view = undefined, .table = .{ .id = 19, .physical_name = "things", .schema_version = 7, .schema_json = json, .columns = &.{} } };
    defer if (owner.validator) |*validator| validator.deinit();
    _ = Adapter.MutationPreparation.candidates(&owner, row.allocator(), &.{}) catch |err| {
        if (err != error.UnsupportedSqlExecution) return err;
    };
    try std.testing.expect(owner.validator != null);
    try std.testing.expect(owner.validator.?.standalone != null);
    try std.testing.expectEqual(a.ptr, owner.validator.?.allocator.ptr);
    try std.testing.expect(row.reset(.free_all));
    try std.testing.expectEqual(@as(u32, 7), owner.validator.?.validator().schema.version);
}

test "SQL implicit abort rejoins exact owned terminal abort without contradicting unknown decisions" {
    const sql = @import("antfly_local_sources").sql_session;
    const Probe = struct {
        state: sql.State = .active,
        rollbacks: usize = 0,
        abort_decisions: usize = 0,
        connection_active: bool = true,
        lose_detach: bool = false,
        mismatch: bool = false,
        missing: bool = false,
        fn inspect(raw: *anyopaque, _: sql.Scope, id: sql.Id) !sql.Transaction {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.missing) return error.SqlTransactionNotActive;
            return .{ .id = if (self.mismatch) @splat(9) else id, .state = self.state, .isolation = .read_committed, .mode = .read_write };
        }
        fn rollback(raw: *anyopaque, _: sql.Scope, _: sql.Id) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.rollbacks += 1;
            if (self.state != .aborted) self.abort_decisions += 1;
            self.state = .aborted;
            if (self.lose_detach) return error.MetadataMutationOutcomeUnknown;
            self.connection_active = false;
        }
    };
    var probe: Probe = .{};
    const id: sql.Id = @splat(1);
    var session: sql.Session = .{ .owner = .{ .ptr = &probe, .vtable = &.{ .begin = undefined, .inspect = Probe.inspect, .commit = undefined, .rollback = Probe.rollback, .savepoint = undefined, .rollback_to = undefined, .release = undefined, .mark_failed = undefined, .abandon = undefined } }, .scope = .{ .principal = "alice" }, .transaction_id = id };
    try ImplicitTransaction.rollbackOwnedSession(&session, id);
    try std.testing.expectEqual(@as(usize, 1), probe.rollbacks);
    try std.testing.expectEqual(@as(usize, 1), probe.abort_decisions);
    try std.testing.expect(!probe.connection_active);
    // An inner ABORT can leave only connection detachment outstanding.
    // Repeat the owner callback, never a second canonical abort decision.
    probe.connection_active = true;
    session.transaction_id = null;
    try ImplicitTransaction.rollbackOwnedSession(&session, id);
    try std.testing.expectEqual(@as(usize, 2), probe.rollbacks);
    try std.testing.expectEqual(@as(usize, 1), probe.abort_decisions);
    try std.testing.expect(!probe.connection_active);
    session.transaction_id = id;
    probe.connection_active = true;
    probe.lose_detach = true;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, ImplicitTransaction.rollbackOwnedSession(&session, id));
    try std.testing.expect(probe.connection_active);
    try std.testing.expectEqual(@as(?sql.Id, id), session.transaction_id);
    probe.lose_detach = false;
    try ImplicitTransaction.rollbackOwnedSession(&session, id);
    try std.testing.expect(!probe.connection_active);
    try std.testing.expectEqual(@as(usize, 1), probe.abort_decisions);
    for ([_]sql.State{ .committed, .prepared, .committing, .uncertain }) |state| {
        probe.state = state;
        try std.testing.expectError(error.SqlTransactionOutcomeUnknown, ImplicitTransaction.rollbackOwnedSession(&session, id));
        try std.testing.expectEqual(@as(?sql.Id, id), session.transaction_id);
    }
    probe.state = .aborted;
    probe.mismatch = true;
    try std.testing.expectError(error.InvalidSqlBackendResponse, ImplicitTransaction.rollbackOwnedSession(&session, id));
    probe.mismatch = false;
    probe.missing = true;
    try std.testing.expectError(error.SqlTransactionNotActive, ImplicitTransaction.rollbackOwnedSession(&session, id));
    try std.testing.expectEqual(@as(usize, 4), probe.rollbacks);
    try std.testing.expectEqual(@as(?sql.Id, id), session.transaction_id);
}

test "privacy SQL effect target and typed preparation reject before preimages or trigger VM" {
    const Reads = @import("antfly_local_sources").api_table_read_source;
    const Fake = struct {
        captures: usize = 0,
        fn capture(raw: *anyopaque, _: std.mem.Allocator, table: []const u8, _: @import("antfly_local_sources").api_routing_budget.RoutingBudget) anyerror![64]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqualStrings("physical", table);
            self.captures += 1;
            return @splat('a');
        }
    };
    const a = std.testing.allocator;
    var fake: Fake = .{};
    // Only the privacy admission port is initialized: an accidental row,
    // normalization, catalog or VM dispatch must not occur in this negative.
    var server: http_server.ApiHttpServer = undefined;
    server.table_reads = Reads.TableReadSource{ .ptr = &fake, .vtable = &.{ .lookup = undefined, .scan = undefined, .query = undefined, .privacy_policy_version = Fake.capture } };
    var adapter: Adapter = undefined;
    adapter.server = &server;
    adapter.context = .{};
    const table: catalog.Table = .{ .id = 7, .physical_name = "physical", .schema_version = 1, .columns = &.{}, .has_triggers = true };
    var command: Adapter.StatementCommand = .{ .adapter = &adapter, .alloc = a, .journal = .init(a) };
    defer command.journal.deinit();
    try std.testing.expectError(error.UnsupportedSqlExecution, command.noteTarget(table));
    try std.testing.expectEqual(@as(usize, 0), command.targets.count());
    try std.testing.expectError(error.UnsupportedSqlExecution, Adapter.prepareMutationsWithVisibility(&adapter, a, table, &.{}, false));
    try std.testing.expectError(error.UnsupportedSqlExecution, Adapter.prepareMutations(&adapter, a, table, &.{}));
    try std.testing.expectEqual(@as(usize, 3), fake.captures);
}

test "SQL implicit lock cleanup population read completion excludes demanded and retained transaction effects" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    var state: @import("../../transactions.zig").Session = .{ .txn_id = @splat(1), .owner_node_id = 0, .begin_timestamp = 1, .last_touched_timestamp = 1, .sync_level = .write, .sql = .{ .database = "default", .namespace = "public", .isolation = .read_committed, .mode = .read_write } };
    try std.testing.expect(try Adapter.hasOnlyReadLocks(a, state));
    state.sql.?.isolation = .repeatable_read;
    try std.testing.expect(!try Adapter.hasOnlyReadLocks(a, state));
    state.sql.?.isolation = .read_committed;
    state.staged = .{};
    try std.testing.expect(!try Adapter.hasOnlyReadLocks(a, state));
    state.staged = null;
    state.commit_execution_started = true;
    try std.testing.expect(!try Adapter.hasOnlyReadLocks(a, state));
    state.commit_execution_started = false;
    state.external_preparation = @constCast("sealed-owner");
    try std.testing.expect(!try Adapter.hasOnlyReadLocks(a, state));
    state.external_preparation = null;
    try state.sql.?.notifications.commands.append(scratch, .unlisten_all);
    try std.testing.expect(!try Adapter.hasOnlyReadLocks(a, state));
    state.sql.?.notifications.commands.clearRetainingCapacity();
    const baseline: setting_catalog.OverlayEntry = .{ .identity = .{ .id = 7, .generation = 2 }, .value = .{ .string = "captured-value" } };
    try state.setting_active.append(scratch, baseline);
    var copied = baseline;
    copied.value.string = try scratch.dupe(u8, baseline.value.string);
    try state.setting_committed.append(scratch, copied);
    try std.testing.expect(try Adapter.hasOnlyReadLocks(a, state));
    state.setting_active.items[0].value.string = "changed";
    try std.testing.expect(!try Adapter.hasOnlyReadLocks(a, state));
    var root: Adapter = undefined;
    root.read_lock_completion = null;
    // A requested effect outside a read completion keeps its existing behavior.
    root.noteTransactionalEffect();
    var owner: Adapter.ReadLockCompletion = .{ .root = &root, .scope = null, .eligible = .init(true) };
    root.read_lock_completion = &owner;
    try std.testing.expect(owner.eligible.load(.acquire));
    root.noteTransactionalEffect();
    try std.testing.expect(!owner.eligible.load(.acquire));
}

test "lake SQL GRAPH_TABLE guards ordinary joined table privileges before metadata" {
    var permissions = [_]@import("../../../usermgr/mod.zig").Permission{.{ .resource = @constCast("g"), .resource_type = .graph, .type = .read }};
    var identity: ?http_server.AuthenticatedIdentity = .{ .username = @constCast("graph_reader"), .permissions = &permissions };
    var adapter: Adapter = undefined;
    adapter.identity = &identity;
    var statement: Adapter.GraphStatement = undefined;
    statement.adapter = &adapter;
    statement.guard_tables = &.{.{ .id = 99, .physical_name = "joined", .schema_version = 1, .columns = &.{} }};
    // Denial must precede catalog access. Graph grants cannot authorize an
    // ordinary SQL table through the shared statement authority channel.
    try std.testing.expectError(error.Forbidden, Adapter.GraphStatement.validateCatalog(&statement, std.testing.allocator));
}

test "lake SQL GRAPH_TABLE shared graph joins reuse typed bindings and bounded syntax proofs" {
    const cypher = @import("cypher");
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var adapter: Adapter = undefined;
    adapter.graph_parameters = &.{.{ .string = "42" }};
    adapter.graph_parameter_cells = null;
    var binding: catalog.graph_relation.Binding = undefined;
    binding.definition.parameters = &.{"1"};
    var cache: Adapter.GraphParameterCache = .empty;
    const first = try adapter.graphParametersForScan(a, &binding, .{ .fields = &.{}, .limit = 1 }, &cache);
    const again = try adapter.graphParametersForScan(a, &binding, .{ .fields = &.{}, .limit = 1 }, &cache);
    try std.testing.expectEqual(first[0].value.string.ptr, again[0].value.string.ptr);
    const typed = try adapter.graphParametersForScan(a, &binding, .{ .graph_parameter_types = &.{.integer}, .fields = &.{}, .limit = 1 }, &cache);
    try std.testing.expectEqual(@as(i64, 42), typed[0].value.integer);
    try std.testing.expectEqual(@as(usize, 2), cache.count());
    var graph_diagnostic: cypher.compiler.Diagnostic = .{};
    var one = try cypher.compiler.compile(a, "MATCH(n:D) WHERE antfly.documentKey(n)=$1 RETURN n", .{}, &graph_diagnostic);
    defer one.deinit();
    var two = try cypher.compiler.compile(a, "  MATCH (n:D) WHERE antfly.documentKey(n) = $1 RETURN n", .{}, &graph_diagnostic);
    defer two.deinit();
    var different = try cypher.compiler.compile(a, "MATCH(n:D) WHERE antfly.documentKey(n)=$2 RETURN n", .{}, &graph_diagnostic);
    defer different.deinit();
    var budget: cypher.read_domains.Budget = .{};
    try std.testing.expect(try sameGraphSyntax(cypher.ast.Query, one.query, two.query, &budget));
    try std.testing.expect(!try sameGraphSyntax(cypher.ast.Query, one.query, different.query, &budget));
    budget.remaining = 0;
    try std.testing.expect(!try sameGraphSyntax(cypher.ast.Query, one.query, one.query, &budget));
}

test "index alias SQL statement retains one table catalog across graph binding arenas" {
    const a = std.testing.allocator;
    const aliases = @import("antfly_local_sources").api_index_metadata.aliases;
    var recipes = std.heap.ArenaAllocator.init(a);
    defer recipes.deinit();
    const r = recipes.allocator();
    const ready = try std.json.parseFromSliceLeaky(std.json.Value, r, "{\"complete\":true}", .{});
    const first = try aliases.put(r, "{\"a\":{\"type\":\"full_text\"},\"b\":{\"type\":\"full_text\"}}", "live", .{ .index = "a", .idempotency_key = "1" }, ready, 1);
    const second = try aliases.put(r, first, "live", .{ .index = "b", .expected_index = "a", .idempotency_key = "2" }, ready, 2);
    var server: http_server.ApiHttpServer = undefined;
    server.alloc = a;
    server.index_alias_cache = .{};
    defer server.index_alias_cache.deinit(a);
    var identity: ?http_server.AuthenticatedIdentity = null;
    var adapter = Adapter{ .server = &server, .identity = &identity, .context = .{}, .statement_index_catalogs = .empty };
    defer adapter.releaseIndexCatalogs();
    {
        var scratch = std.heap.ArenaAllocator.init(a);
        defer scratch.deinit();
        const cut = try adapter.bindIndexCatalog(scratch.allocator(), 7, first);
        const expected = try aliases.queryProjection(r, first);
        try std.testing.expectEqualStrings(expected, cut);
    }
    const repeated = try adapter.bindIndexCatalog(a, 7, second);
    defer a.free(repeated);
    try std.testing.expectEqualStrings(try aliases.queryProjection(r, first), repeated);
    const distinct = try adapter.bindIndexCatalog(a, 8, second);
    defer a.free(distinct);
    try std.testing.expectEqualStrings(try aliases.queryProjection(r, second), distinct);
    adapter.releaseIndexCatalogs();
    adapter.statement_index_catalogs = .empty;
    const next_statement = try adapter.bindIndexCatalog(a, 7, second);
    defer a.free(next_statement);
    try std.testing.expectEqualStrings(distinct, next_statement);
}
