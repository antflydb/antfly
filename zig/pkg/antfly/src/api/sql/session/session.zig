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

//! Shared SQL protocol/HTTP control adapter. All state belongs to the durable
//! transaction registry; commit is the native coordinator, never HTTP replay.
const std = @import("std");
const sql = @import("antfly_local_sources").sql_session;
const transactions = @import("../../transactions.zig");
const clock = @import("antfly_local_sources").sql_catalog.Clock;
const http = @import("antfly_source_root").antfly_sources.http_server;
const operation = @import("antfly_local_sources").api_operation;
const connections = @import("connections.zig");
const platform_time = @import("antfly_platform").time;

// A timed-out statement may still need a quorum publication, a native
// lock observation and release, and a durable acknowledgement. Give the
// entire cleanup one budget, even when the statement clock has expired.
pub const cleanup_timeout_ns = 10 * std.time.ns_per_s;

pub fn constraintFailure(reason: ?transactions.CommitConflictReason) ?sql.ConstraintFailure {
    return switch (reason orelse return null) {
        .unique_constraint_violation => .unique_constraint_violation,
        .foreign_key_parent_missing => .foreign_key_parent_missing,
        .foreign_key_referenced => .foreign_key_referenced,
    };
}

fn cleanupDeadline(now: u64, live_deadline: ?u64) u64 {
    const fallback = now +| cleanup_timeout_ns;
    const deadline = live_deadline orelse return fallback;
    // A NOWAIT conflict can arrive early in a statement. Don't shorten a
    // still-live request to the emergency cleanup window mid-transaction.
    // Cap borrowed time at one normal statement and leave room for delivery.
    const cap = (@import("../../../pgwire/protocol.zig").Limits{}).statement_timeout_ms;
    return @max(fallback, @min(deadline, now +| @as(u64, cap) * std.time.ns_per_ms) -| std.time.ns_per_s);
}

pub fn cleanupContext(original: operation.RequestContext) operation.RequestContext {
    const live = original.platformDeadline() catch null;
    var result = original;
    result.cancellation = .none;
    result.deadline_io = null;
    result.deadline_ns = cleanupDeadline(platform_time.monotonicNs(), if (live) |valid| valid.deadline_ns else null);
    return result;
}

/// A client's sealed transaction can own multiple lock-release steps.
/// Use the remaining statement budget for this work, with time to report
/// its outcome. Unlike emergency cleanup, never disregard cancellation or
/// extend a short client deadline.
pub fn completionContext(original: operation.RequestContext) !operation.RequestContext {
    var bounded = try original.platformDeadline();
    const limit = cleanupDeadline(platform_time.monotonicNs(), bounded.deadline_ns);
    // A caller can supply an I/O clock without a deadline. The fallback
    // is always measured on the platform clock, even in that case.
    bounded.deadline_io = null;
    bounded.deadline_ns = @min(bounded.deadline_ns orelse limit, limit);
    return bounded;
}

fn connectionEditContext(original: operation.RequestContext, action: std.meta.Tag(connections.Action)) operation.RequestContext {
    return switch (action) {
        // Opening and binding still belong to the requesting statement.
        .begin, .bind => original,
        // After a decision or failed BEGIN, record the outcome even on
        // disconnect. Bound the mutation lock and durable write together
        // so a stalled detach cannot hold the execution stripe forever.
        .abort_begin, .terminal, .uncertain => cleanupContext(original),
        else => unreachable,
    };
}

test "SQL command producer native cleanup preserves one bounded live budget and an expired fallback" {
    const now: u64 = 200 * std.time.ns_per_s;
    for ([_]?u64{ null, now - 1, now, now + std.time.ns_per_s }) |deadline| {
        try std.testing.expectEqual(now + cleanup_timeout_ns, cleanupDeadline(now, deadline));
    }
    try std.testing.expectEqual(now + 18 * std.time.ns_per_s, cleanupDeadline(now, now + 19 * std.time.ns_per_s));
    try std.testing.expectEqual(now + 29 * std.time.ns_per_s, cleanupDeadline(now, std.math.maxInt(u64)));

    const start = platform_time.monotonicNs();
    const short = start + 2 * std.time.ns_per_s;
    const live = start + 20 * std.time.ns_per_s;
    try std.testing.expectEqual(short, (try completionContext(.{ .deadline_ns = short })).deadline_ns.?);
    try std.testing.expectEqual(live - std.time.ns_per_s, (try completionContext(.{ .deadline_ns = live })).deadline_ns.?);
    const fallback = (try completionContext(.{})).deadline_ns.?;
    try std.testing.expect(fallback >= start + cleanup_timeout_ns);
    try std.testing.expect(fallback <= platform_time.monotonicNs() + cleanup_timeout_ns);
    try std.testing.expectError(error.DeadlineExceeded, completionContext(.{ .deadline_ns = start }));
    var canceled: std.atomic.Value(bool) = .init(true);
    try std.testing.expectError(error.Canceled, completionContext(.{ .cancellation = operation.CancellationToken.fromAtomic(&canceled) }));
    const disconnected: operation.RequestContext = .{ .cancellation = .fromAtomic(&canceled), .deadline_ns = start };
    for ([_]std.meta.Tag(connections.Action){ .begin, .bind }) |action| {
        try std.testing.expectError(error.Canceled, connectionEditContext(disconnected, action).ensureActive());
        try std.testing.expectEqual(short, connectionEditContext(.{ .deadline_ns = short }, action).deadline_ns.?);
    }
    for ([_]std.meta.Tag(connections.Action){ .terminal, .uncertain, .abort_begin }) |action| {
        const cleanup = connectionEditContext(disconnected, action);
        try cleanup.ensureActive();
        try std.testing.expect(cleanup.deadline_io == null);
        try std.testing.expect(cleanup.deadline_ns.? >= start + cleanup_timeout_ns);
        try std.testing.expect(cleanup.deadline_ns.? <= platform_time.monotonicNs() + cleanup_timeout_ns);
        try std.testing.expectEqual(live - std.time.ns_per_s, connectionEditContext(.{ .deadline_ns = live }, action).deadline_ns.?);
    }
}

pub const Coordinator = struct {
    tenant_commit: ?*@import("../execution/tenant_block.zig").Commit = null,
    server: *http.ApiHttpServer,
    identity: *?http.AuthenticatedIdentity,
    context: operation.RequestContext,
    /// Pgwire owns its connection overlay; HTTP instead resolves the durable
    /// session's current value inside the commit body's atomic publication.
    sync_level: ?@import("antfly_local_sources").storage_db_types.SyncLevel = null,
    /// The outer SQL control or PREPARE owner may lend its execution lease.
    /// Only that exact registry and transaction may reuse it; this coordinator
    /// never releases a borrowed lease or silently treats a busy lock as owned.
    borrowed_execution: ?*const transactions.SessionRegistry.CommitExecution = null,

    fn execution(self: *Coordinator, id: sql.Id) !?transactions.SessionRegistry.CommitExecution {
        if (self.borrowed_execution) |held| {
            if (!held.matches(&self.server.txn_sessions, id)) return error.InvalidSqlBackendResponse;
            return null;
        }
        return self.server.txn_sessions.tryAcquireCommitExecution(id) orelse error.SqlWriteCapacityUnavailable;
    }

    /// Both explicit ROLLBACK and private read retirement detach a durable
    /// connection after native cleanup. Acquire once before sealing and keep
    /// the same stripe until detachment, even when maintenance is running.
    pub fn acquireRollbackExecution(self: *Coordinator, id: sql.Id) !transactions.SessionRegistry.CommitExecution {
        if (self.borrowed_execution != null) return error.InvalidSqlBackendResponse;
        try self.context.ensureActive();
        if (self.server.sharedApiNetworkIo()) |io| {
            var cleanup = try self.context.platformDeadline();
            const limit = platform_time.monotonicNs() +| 5 * std.time.ns_per_s;
            cleanup.deadline_io = null;
            cleanup.deadline_ns = @min(cleanup.deadline_ns orelse limit, limit);
            return self.server.txn_sessions.acquireCommitExecutionControlled(id, io, cleanup);
        }
        return self.server.txn_sessions.tryAcquireCommitExecution(id) orelse error.SqlWriteCapacityUnavailable;
    }

    /// Rollback must cross the same durable scope/decision barrier as commit.
    /// An existing sealed decision cannot be replaced by a local abort.
    pub fn rollback(ptr: *anyopaque, _: sql.Scope, guard: transactions.Mutation) !void {
        const id = guard.id;
        const self: *Coordinator = @ptrCast(@alignCast(ptr));
        try self.context.ensureActive();
        const lease = try self.execution(id);
        defer if (lease) |held| held.release();
        var state = (try self.server.txn_sessions.getSqlState(self.server.alloc, id)) orelse return error.SqlTransactionNotActive;
        defer state.deinit(self.server.alloc);
        if (state.terminal_abort) {
            // The decision can precede physical release. Rejoin only its
            // durable outbox before allowing the adapter to detach, including
            // for an earlier statement or a recovered abort.
            return @import("prepared_coordinator.zig").drainSessionCompletion(self.server, id, self.context);
        }
        if (state.execution_started or state.terminal != null or state.terminal_prepare) return error.SqlTransactionOutcomeUnknown;
        const result = try @import("prepared_coordinator.zig").commitScoped(self.server, self.identity.*, self.context, guard, &.{}, true);
        if (result.outcome != .aborted or result.pending_abort_cleanup) return error.SqlTransactionOutcomeUnknown;
    }

    /// Publish SQL metadata and native control intent together. Recovery only
    /// drains native control; it never evaluates this SQL operation again.
    const SavepointPhase = enum { admission, session, source, executing, renewal, plan, publication, drain };

    pub fn savepoint(ptr: *anyopaque, scope: sql.Scope, id: sql.Id, name: []const u8, action: transactions.SessionRegistry.SqlSavepointAction) !void {
        var phase: SavepointPhase = .admission;
        return savepointChecked(ptr, scope, id, name, action, &phase) catch |err| {
            if (comptime @import("builtin").mode == .debug) {
                const Once = struct {
                    var reported: std.atomic.Value(bool) = .init(false);
                };
                if (!Once.reported.swap(true, .monotonic)) {
                    const coordinator: *Coordinator = @ptrCast(@alignCast(ptr));
                    std.debug.print("native SQL savepoint phase={s} owner={} err={s}\n", .{ @tagName(phase), coordinator.context.sql_relation_owner != null, @errorName(err) });
                }
            }
            return err;
        };
    }

    fn savepointChecked(ptr: *anyopaque, scope: sql.Scope, id: sql.Id, name: []const u8, action: transactions.SessionRegistry.SqlSavepointAction, phase: *SavepointPhase) !void {
        const self: *Coordinator = @ptrCast(@alignCast(ptr));
        try self.context.ensureActive();
        const fence = self.context.sql_command_fence orelse return error.SqlConnectionBusy;
        const store = self.server.txn_sessions.durable orelse return error.SqlConnectionUnavailable;
        phase.* = .session;
        var state = (try self.server.txn_sessions.readSqlStateControlled(self.server.alloc, id, null, self.context)) orelse return error.SqlTransactionNotActive;
        defer state.deinit(self.server.alloc);
        const connection = state.connection_id orelse return error.SqlConnectionNotFound;
        const producer = @import("command_producer.zig");
        const io = self.server.embedding_provider_runtime.io;
        phase.* = .source;
        const instance = try self.server.sql_connection_admission.executionInstance(io);
        const frame: @import("advisory_execution.zig").Frame = .{ .source = store, .connection = connection, .principal = scope.principal, .instance = instance, .fence = fence.*, .actor = try @import("../recovery/authorization_recovery.zig").lockActor(self.server, self.identity.*) };
        var native: producer.NativePort = .{ .server = self.server, .context = self.context };
        for (0..8) |_| {
            phase.* = .executing;
            var owned = try frame.loadExecuting(self.server.alloc, platform_time.realtimeNs() / std.time.ns_per_ms, self.context);
            defer owned.deinit();
            var nonce: [16]u8 = undefined;
            try io.randomSecure(&nonce);
            if (owned.value.pending != null and owned.value.pending.?.operation == .renew) {
                phase.* = .renewal;
                producer.advance(store, self.server.alloc, scope.principal, owned.value, instance, platform_time.realtimeNs() / std.time.ns_per_ms, nonce, native.port()) catch |err| switch (err) {
                    error.MetadataMutationOutcomeUnknown, error.SqlConnectionChanged => {},
                    else => return err,
                };
                continue;
            }
            phase.* = .plan;
            var plan = try producer.observeControlPlan(self.server.alloc, owned.value, instance, id, platform_time.realtimeNs() / std.time.ns_per_ms, nonce, native.port());
            try self.context.ensureActive();
            plan.now_ms = platform_time.realtimeNs() / std.time.ns_per_ms;
            phase.* = .publication;
            _ = (self.server.txn_sessions.changeSqlSavepoint(self.server.alloc, id, name, action, plan, self.context) catch |err| switch (err) {
                // A failed source CAS aborts the whole SQL publication. Only
                // that proven pre-publication failure permits replanning.
                error.SqlConnectionChanged => continue,
                else => return err,
            }) orelse return error.SqlSavepointNotFound;
            phase.* = .drain;
            try self.drainControl(scope.principal, connection, instance, owned.value.ticket.?);
            return;
        }
        return error.SqlConnectionBusy;
    }

    /// Publish failure and rollback intent together, then drain only control
    /// work under a bounded cleanup budget. The failed SQL shell stays attached.
    pub fn failed(ptr: *anyopaque, scope: sql.Scope, id: sql.Id) !void {
        const self: *Coordinator = @ptrCast(@alignCast(ptr));
        return self.failedWithCleanup(scope, id, cleanupContext(self.context));
    }

    pub fn failedWithCleanup(self: *Coordinator, scope: sql.Scope, id: sql.Id, cleanup: operation.RequestContext) !void {
        const guard = try self.server.txn_sessions.mutationControlled(self.server.alloc, id, self.server.localSessionNodeId(), cleanup);
        return self.failGuarded(scope, guard, cleanup);
    }

    pub fn failedAdmitted(ptr: *anyopaque, scope: sql.Scope, guard: transactions.Mutation) !void {
        const self: *Coordinator = @ptrCast(@alignCast(ptr));
        return self.failGuarded(scope, guard, cleanupContext(self.context));
    }

    fn failGuarded(self: *Coordinator, scope: sql.Scope, guard: transactions.Mutation, cleanup: operation.RequestContext) !void {
        var stage: enum { inspect, command, snapshot, cancel, publish, drain } = .inspect;
        errdefer if (comptime @import("builtin").mode == .debug) {
            std.debug.print("SQL failure cleanup stage={s}\n", .{@tagName(stage)});
        };
        const id = guard.id;
        const old = self.context;
        defer self.context = old;
        self.context = cleanup;
        const fence = self.context.sql_command_fence orelse return error.SqlConnectionBusy;
        const store = self.server.txn_sessions.durable orelse return error.SqlConnectionUnavailable;
        var state = (try self.server.txn_sessions.readSqlStateControlled(self.server.alloc, id, null, self.context)) orelse return error.SqlTransactionNotActive;
        defer state.deinit(self.server.alloc);
        if (state.execution_started or state.terminal != null or state.terminal_prepare or state.terminal_abort) return error.TransactionCommitSealed;
        const connection = state.connection_id orelse return error.SqlConnectionNotFound;
        const producer = @import("command_producer.zig");
        const io = self.server.embedding_provider_runtime.io;
        const instance = try self.server.sql_connection_admission.executionInstance(io);
        const frame: @import("advisory_execution.zig").Frame = .{ .source = store, .connection = connection, .principal = scope.principal, .instance = instance, .fence = fence.*, .actor = try @import("../recovery/authorization_recovery.zig").lockActor(self.server, self.identity.*) };
        var native: producer.NativePort = .{ .server = self.server, .context = self.context };
        while (true) {
            stage = .command;
            try self.context.ensureActive();
            const now = platform_time.realtimeNs() / std.time.ns_per_ms;
            // Authorize the exact command revision that we will compare in
            // failSqlWithControl. A second load can cross a ticket change.
            var owned = try frame.loadExecuting(self.server.alloc, now, self.context);
            defer owned.deinit();
            var nonce: [16]u8 = undefined;
            try io.randomSecure(&nonce);
            if (owned.value.pending != null and owned.value.pending.?.operation == .renew) {
                producer.advance(store, self.server.alloc, scope.principal, owned.value, instance, now, nonce, native.port()) catch |err| switch (err) {
                    error.MetadataMutationOutcomeUnknown, error.SqlConnectionChanged => {},
                    else => return err,
                };
                continue;
            }
            stage = .snapshot;
            const control = producer.observeFailureControl(self.server.alloc, owned.value, instance, id, now, nonce, native.port()) catch |err| switch (err) {
                // A renewal can move the lease between loading the command
                // and reading its metadata. Revalidate both under the same
                // cleanup deadline before issuing any effect.
                error.SqlConnectionChanged => continue,
                else => return err,
            };
            try self.context.ensureActive();
            var plan = switch (control) {
                .cancel => |request| {
                    stage = .cancel;
                    _ = try native.port().submit(self.server.alloc, request);
                    continue;
                },
                .plan => |value| value,
            };
            plan.now_ms = platform_time.realtimeNs() / std.time.ns_per_ms;
            stage = .publish;
            self.server.txn_sessions.failSqlWithControl(self.server.alloc, guard, plan, self.context) catch |err| switch (err) {
                error.SqlConnectionChanged => continue,
                else => return err,
            };
            // stageSavepointTxn atomically marks the transaction failed and
            // stages rollback only for a bound native lock transaction.
            if (plan.transaction == null) return;
            stage = .drain;
            try self.drainControl(scope.principal, connection, instance, owned.value.ticket.?);
            return;
        }
    }

    /// Metadata-first DISCARD: reset the logical connection and its resources
    /// together with a durable unlock-all intent, then drain native control.
    pub fn discard(self: *Coordinator, connection: [32]u8, expected_revision: u64) !void {
        try self.context.ensureActive();
        const fence = self.context.sql_command_fence orelse return error.SqlConnectionBusy;
        const store = self.server.txn_sessions.durable orelse return error.SqlConnectionUnavailable;
        const producer = @import("command_producer.zig");
        const io = self.server.embedding_provider_runtime.io;
        const principal = http.transactionPrincipal(self.identity.*) orelse "";
        const instance = try self.server.sql_connection_admission.executionInstance(io);
        const frame: @import("advisory_execution.zig").Frame = .{ .source = store, .connection = connection, .principal = principal, .instance = instance, .fence = fence.*, .actor = try @import("../recovery/authorization_recovery.zig").lockActor(self.server, self.identity.*) };
        var native: producer.NativePort = .{ .server = self.server, .context = self.context };
        for (0..8) |_| {
            var owned = try frame.loadExecuting(self.server.alloc, platform_time.realtimeNs() / std.time.ns_per_ms, self.context);
            defer owned.deinit();
            var nonce: [16]u8 = undefined;
            try io.randomSecure(&nonce);
            if (owned.value.pending != null and owned.value.pending.?.operation == .renew) {
                producer.advance(store, self.server.alloc, principal, owned.value, instance, platform_time.realtimeNs() / std.time.ns_per_ms, nonce, native.port()) catch |err| switch (err) {
                    error.MetadataMutationOutcomeUnknown, error.SqlConnectionChanged => {},
                    else => return err,
                };
                continue;
            }
            var plan = try producer.observeControlPlan(self.server.alloc, owned.value, instance, null, platform_time.realtimeNs() / std.time.ns_per_ms, nonce, native.port());
            try self.context.ensureActive();
            plan.now_ms = platform_time.realtimeNs() / std.time.ns_per_ms;
            _ = connections.mutateWithCommand(store, .{ .discard_scoped = .{ .id = connection, .expected_revision = expected_revision, .plan = plan } }, principal, self.server.localSessionNodeId(), plan.now_ms, fence) catch |err| switch (err) {
                error.SqlConnectionChanged => {
                    // A different connection revision is not a heartbeat CAS
                    // race. Never overwrite another logical metadata change.
                    var logical = try connections.loadWithCommand(store, self.server.alloc, connection, principal, self.server.localSessionNodeId(), plan.now_ms, fence);
                    defer logical.deinit();
                    if (logical.value.revision != expected_revision) return err;
                    continue;
                },
                else => return err,
            };
            try self.drainControl(principal, connection, instance, owned.value.ticket.?);
            return;
        }
        return error.SqlConnectionBusy;
    }

    fn drainControl(self: *Coordinator, principal: []const u8, connection: [32]u8, instance: [16]u8, ticket: @import("command_producer.zig").Ticket) !void {
        const producer = @import("command_producer.zig");
        const store = self.server.txn_sessions.durable orelse return error.SqlConnectionUnavailable;
        const io = self.server.embedding_provider_runtime.io;
        const bounded = if (self.context.deadline_ns == null) try completionContext(self.context) else self.context;
        var native: producer.NativePort = .{ .server = self.server, .context = bounded };
        var quanta: u8 = 0;
        while (true) {
            try bounded.ensureActive();
            var nonce: [16]u8 = undefined;
            try io.randomSecure(&nonce);
            if (try producer.advancePublishedControl(store, self.server.alloc, principal, connection, instance, ticket, nonce, native.port())) return;
            quanta += 1;
            if (quanta == 8) {
                try io.sleep(.fromMilliseconds(1), .awake);
                quanta = 0;
            }
        }
    }

    fn retire(self: *Coordinator, guard: transactions.Mutation, version: transactions.DurableSessionStore.Version, commit_settings: bool) !sql.CommitResult {
        const retired = self.server.txn_sessions.finishSqlCommitBeforeExecution(self.server.alloc, guard, version, commit_settings) catch |err| switch (err) {
            error.SessionLeaseLost => return err,
            else => false,
        };
        return .{ .outcome = if (!retired) .unknown else if (commit_settings) .committed else .aborted, .reconciliation_id = guard.id };
    }

    pub fn commit(ptr: *anyopaque, _: sql.Scope, guard: transactions.Mutation) !sql.CommitResult {
        const id = guard.id;
        const self: *Coordinator = @ptrCast(@alignCast(ptr));
        const server = self.server;
        const alloc = server.alloc;
        try self.context.ensureActive();
        const lease = try self.execution(id);
        defer if (lease) |held| held.release();
        const info = (try server.txn_sessions.readMutationInfoControlled(guard, self.context)) orelse return error.SqlTransactionNotActive;
        if (info.version.owner != server.localSessionNodeId()) return error.SessionLeaseLost;
        if (info.terminal_abort) return .{ .outcome = .aborted, .reconciliation_id = id };
        // The owner must know the completion reference before any COMMIT
        // write can leave its outcome uncertain, including session retirement.
        if (self.context.sql_completion) |completion| try completion.prepare_transaction(completion.ptr, id);
        var lake_validation: @import("../execution/execution.zig").Adapter = .{ .server = server, .identity = self.identity, .context = self.context };
        lake_validation.validateAcceptedSerializable(alloc, id) catch |err| {
            if (err != error.SqlWriteConflict) return err;
            if (self.context.sql_command_fence != null) return @import("prepared_coordinator.zig").commitScoped(server, self.identity.*, self.context, guard, &.{}, true);
            return self.retire(guard, info.version, false);
        };
        var request = (if (self.context.sql_command_fence != null) try server.txn_sessions.cloneScopedSqlCommitRequest(alloc, guard, self.sync_level, self.context) else server.txn_sessions.cloneOwnedCommitRequest(alloc, guard, null, self.context) catch |err| switch (err) {
            error.SessionWriteOutcomeUnknown => return .{ .outcome = .unknown, .reconciliation_id = id },
            else => return err,
        }) orelse {
            if (self.context.sql_command_fence != null) return @import("prepared_coordinator.zig").commitScoped(server, self.identity.*, self.context, guard, &.{}, false);
            return self.retire(guard, info.version, true);
        };
        defer request.deinit(alloc);
        const frozen = (try server.txn_sessions.readMutationInfoControlled(guard, self.context)) orelse return error.SqlTransactionNotActive;
        var authorization_arena = std.heap.ArenaAllocator.init(alloc);
        defer authorization_arena.deinit();
        if (self.tenant_commit) |tenant| try tenant.bind(authorization_arena.allocator());
        var sql_scope = try @import("../execution/authorization_runtime.zig").TransactionScope.init(server, self.identity.*, self.context, authorization_arena.allocator(), request);
        defer if (sql_scope) |*authority_owner| authority_owner.deinit();
        if (!(try server.transactionRequestAuthorizedWithSql(self.identity.*, request, if (sql_scope) |*scope| scope else null))) return error.Forbidden;
        const commit_context = if (sql_scope) |*scope| scope.context() else self.context;
        const tables_view = try request.distributedTables(alloc);
        defer tables_view.deinit();
        const tables = if (self.tenant_commit != null)
            try @import("../execution/tenant_block.zig").Commit.finalImages(authorization_arena.allocator(), tables_view.tables)
        else
            tables_view.tables;
        try server.validateCommitTablesAgainstSchema(self.context, tables);
        if (try server.validateCommitReadSetControlled(request, commit_context)) |conflict| {
            if (self.context.sql_command_fence != null) {
                var outcome = try @import("prepared_coordinator.zig").commitScoped(server, self.identity.*, commit_context, guard, &.{}, true);
                if (outcome.outcome == .aborted and conflict.reason == .unique_constraint_violation) outcome.constraint_failure = .unique_constraint_violation;
                return outcome;
            }
            var outcome = try self.retire(guard, request.session_version.?, false);
            if (outcome.outcome == .aborted and conflict.reason == .unique_constraint_violation) outcome.constraint_failure = .unique_constraint_violation;
            return outcome;
        }
        if (tables.len == 0) {
            if (self.context.sql_command_fence != null) return @import("prepared_coordinator.zig").commitScoped(server, self.identity.*, commit_context, guard, &.{}, false);
            return self.retire(guard, request.session_version.?, true);
        }
        const source = server.table_writes orelse return error.UnsupportedSqlExecution;
        var prepared = try server.preparePublicCommitWithIntegrity(alloc, tables, commit_context);
        defer prepared.deinit();
        var proof_arena = std.heap.ArenaAllocator.init(alloc);
        defer proof_arena.deinit();
        const participants = try server.signCurrentRowPolicyMutationParticipants(proof_arena.allocator(), prepared.tables, commit_context);
        const signed = if (self.tenant_commit) |tenant| try tenant.seal(proof_arena.allocator(), participants) else participants;
        if (self.context.sql_command_fence != null) return @import("prepared_coordinator.zig").commitScoped(server, self.identity.*, commit_context, guard, signed, false);
        if (self.tenant_commit) |tenant| {
            if (server.cfg.deployment_mode != .standalone and signed.len >= 2) {
                for (tenant.bound) |access| {
                    if (access.table.storage_mode != .relational) continue;
                    if (try @import("prepared_coordinator.zig").commitMixedTenant(commit_context, guard, signed, tenant)) |result|
                        return result;
                    break;
                }
            }
        }
        var plan = (server.txn_sessions.sealExecutionPlan(alloc, guard, signed) catch |err| switch (err) {
            error.SessionWriteOutcomeUnknown => return .{ .outcome = .unknown, .reconciliation_id = id },
            else => return err,
        }) orelse return error.SqlTransactionNotActive;
        defer plan.deinit();
        // Once the durable plan is sealed, no error is safe to turn into a
        // replay invitation. Maintenance owns completion under this same id.
        const owner_tables = try @import("../catalog/relation_lifetimes.zig").attachOwnerMinters(server, proof_arena.allocator(), commit_context, plan.value);
        const execution_tables = try @import("../triggers/authority.zig").attachMinters(server, proof_arena.allocator(), commit_context, owner_tables);
        const outcome = (source.commitTransactionAttempt(alloc, id, info.begin_timestamp, execution_tables, frozen.sync_level, plan.firstAttempt(), self.context.cancellation) catch |err| {
            const rejection = transactions.classifyCommitRejection(plan.firstAttempt(), err);
            if (rejection == .fresh or rejection == .confirmed) {
                _ = (server.txn_sessions.recordSqlAttemptAbort(alloc, guard, if (rejection == .fresh) plan.publication else null, transactions.SqlAbortAcknowledgement.fromCause(transactions.abortCause(err)), null) catch return .{ .outcome = .unknown, .reconciliation_id = id }) orelse return .{ .outcome = .unknown, .reconciliation_id = id };
                return .{ .outcome = .aborted, .abort_cause = transactions.abortCause(err), .reconciliation_id = id };
            }
            if (err == error.EnrichmentWorkerFailed) {
                // Persist terminal repair debt before exposing it. The legacy
                // error lacks coordinator metadata; maintenance retains the
                // sealed plan and recovers that acknowledgement under this id.
                _ = (server.txn_sessions.recordTerminalCommitForMutation(alloc, guard, .committed, true, null, null) catch return .{ .outcome = .committed_pending, .reconciliation_id = id }) orelse return .{ .outcome = .committed_pending, .reconciliation_id = id };
                return .{ .outcome = .committed_repair_required, .reconciliation_id = id };
            }
            return .{ .outcome = switch (err) {
                error.CommitVisibilityNotSatisfied, error.EnrichmentWaitCanceled, error.EnrichmentWaitTimeout, error.EnrichmentRetryInProgress, error.CommitPropagationIncomplete => .committed_pending,
                else => .unknown,
            }, .reconciliation_id = id };
        }) orelse return .{ .outcome = .unknown, .reconciliation_id = id };
        switch (outcome) {
            .conflict => |conflict| {
                // The storage coordinator has proved a definite abort, but
                // connection detachment is a separate fallible publication.
                // Persist the abort before responding so a lost detach can be
                // reconciled without treating a missing txn as an abort.
                const unknown: sql.CommitResult = .{ .outcome = .unknown, .reconciliation_id = id };
                const persisted = server.txn_sessions.recordSqlAttemptAbort(alloc, guard, plan.publication, .conflict, conflict.reason);
                _ = (persisted catch return unknown) orelse return unknown;
                return .{ .outcome = .aborted, .reconciliation_id = id, .constraint_failure = constraintFailure(conflict.reason) };
            },
            .committed => |committed| {
                const status = transactions.terminalCommitStatusForOutcome(committed.propagation_pending, committed.visibility_pending, committed.visibility_retry_pending, committed.visibility_repair_required);
                _ = (server.txn_sessions.recordTerminalResult(alloc, id, status, committed.visibility_repair_required, committed, guard) catch return .{ .outcome = .committed_pending, .reconciliation_id = id }) orelse return .{ .outcome = .committed_pending, .reconciliation_id = id };
                if (status == .committed) {
                    if (committed.coordinator_group_id) |group| {
                        const table = committed.coordinator_table_name orelse return .{ .outcome = .committed_pending, .reconciliation_id = id };
                        _ = (source.acknowledgeTransactionCommitWithLineage(alloc, id, group, table, committed.coordinator_lineage) catch return .{ .outcome = .committed_pending, .reconciliation_id = id }) orelse return .{ .outcome = .committed_pending, .reconciliation_id = id };
                        _ = (server.txn_sessions.markTerminalCoordinatorAcknowledgedForMutation(alloc, guard) catch return .{ .outcome = .committed_pending, .reconciliation_id = id }) orelse return .{ .outcome = .committed_pending, .reconciliation_id = id };
                    }
                }
                return .{ .outcome = if (committed.visibility_repair_required) .committed_repair_required else if (status == .committed) .committed else .committed_pending, .reconciliation_id = id };
            },
        }
    }
};

pub const Adapter = struct {
    alloc: std.mem.Allocator,
    registry: *transactions.SessionRegistry,
    node_id: u64,
    admitted: ?transactions.Mutation = null,
    commit_context: *anyopaque,
    commit_fn: *const fn (*anyopaque, sql.Scope, transactions.Mutation) anyerror!sql.CommitResult,
    rollback_fn: ?*const fn (*anyopaque, sql.Scope, transactions.Mutation) anyerror!void = null,
    savepoint_fn: ?*const fn (*anyopaque, sql.Scope, sql.Id, []const u8, transactions.SessionRegistry.SqlSavepointAction) anyerror!void = null,
    failed_fn: ?*const fn (*anyopaque, sql.Scope, transactions.Mutation) anyerror!void = null,
    supports_range_guards: bool = false,
    observed_execution_started: bool = false,
    begin_prepared_completion_only: bool = false,
    begin_context: ?*const operation.RequestContext = null,
    rollback_for_commit: bool = false,
    failed_commit_completion: @FieldType(operation.RequestContext, "sql_completion") = null,
    connection_id: ?[32]u8 = null,
    connection_revision: ?u64 = null,
    command_fence: ?*const @import("../../../system_catalog/command_fence.zig").Fence = null,
    connection_overlay: []const @import("antfly_local_sources").sql_setting_catalog.OverlayEntry = &.{},
    connection_search_path: ?@import("../../../pgwire/search_path.zig").Path = null,

    fn connectionMutation(self: *Adapter, scope: sql.Scope, action: connections.Action) !void {
        const store = self.registry.durable orelse return error.SqlConnectionUnavailable;
        const control = connectionEditContext(if (self.begin_context) |context| context.* else .{}, std.meta.activeTag(action));
        _ = try connections.mutateCommandControlled(store, action, scope.principal, self.node_id, platform_time.realtimeNs() / std.time.ns_per_ms, self.command_fence, control);
    }

    pub fn owner(self: *Adapter) sql.Owner {
        return .{ .ptr = self, .vtable = &vtable };
    }

    pub fn admissionFor(owner_handle: sql.Owner, id: sql.Id) !transactions.Mutation {
        if (owner_handle.vtable != &vtable) return error.SqlTransactionNotActive;
        const admitted = cast(owner_handle.ptr).admitted orelse return error.SqlTransactionNotActive;
        if (!std.mem.eql(u8, &admitted.id, &id)) return error.SessionLeaseLost;
        return admitted;
    }

    fn cast(ptr: *anyopaque) *Adapter {
        return @ptrCast(@alignCast(ptr));
    }

    fn check(self: *Adapter, scope: sql.Scope, id: sql.Id) !transactions.SessionRegistry.SqlState {
        const principal: ?[]const u8 = if (scope.principal.len == 0) null else scope.principal;
        var admission = try self.registry.admitSql(self.alloc, id, principal, self.node_id, self.connection_id, self.admitted);
        errdefer admission.state.deinit(self.alloc);
        self.admitted = admission.guard;
        const state = admission.state;
        if (!std.mem.eql(u8, state.metadata.database, scope.database) or !std.mem.eql(u8, state.metadata.namespace, scope.namespace)) return error.SqlTransactionNotActive;
        return state;
    }

    pub fn setCharacteristics(self: *Adapter, scope: sql.Scope, id: sql.Id, changes: sql.Characteristics) !void {
        var state = try self.check(scope, id);
        defer state.deinit(self.alloc);
        if ((changes.isolation orelse state.metadata.isolation) != .read_committed and !self.supports_range_guards) return error.SqlRangeTrackingRequired;
        try self.registry.setSqlCharacteristics(self.alloc, self.admitted.?, changes);
    }

    fn begin(ptr: *anyopaque, scope: sql.Scope, options: sql.Begin) !sql.Transaction {
        const self = cast(ptr);
        // Stronger isolation requires native retained snapshots + range
        // validation, not a label on an ordinary staged transaction.
        if (options.isolation != .read_committed and !self.supports_range_guards) return error.SqlRangeTrackingRequired;
        if (options.deferrable and options.isolation == .serializable and options.mode == .read_only) return error.UnsupportedSqlShape;
        const txn_id = transactions.newSessionTxnId(self.node_id);
        // The connection fence is admission. A failed read here has not
        // started a transaction, but a missing compare reply is ambiguous.
        if (self.connection_id) |connection| self.connectionMutation(scope, .{ .begin = .{
            .id = connection,
            .expected_revision = self.connection_revision orelse return error.SqlConnectionChanged,
            .txn_id = txn_id,
        } }) catch |err| return @import("antfly_local_sources").sql_errors.commandAdmissionError(err);
        const opened = self.registry.beginAdmittedControlled(self.alloc, .{ .prepared_completion_only = self.begin_prepared_completion_only, .sql = .{
            .database = scope.database,
            .namespace = scope.namespace,
            .isolation = options.isolation,
            .mode = options.mode,
            .deferrable = options.deferrable,
            .search_path_active = self.connection_search_path,
            .search_path_committed = self.connection_search_path,
        } }, self.node_id, if (scope.principal.len == 0) null else scope.principal, self.connection_overlay, self.connection_id, txn_id, if (self.begin_context) |context| context.* else .{}) catch |err| {
            if (self.connection_id) |connection| self.connectionMutation(scope, .{ .abort_begin = .{ .id = connection, .txn_id = txn_id } }) catch {};
            // The replicated registry rejected admission before BEGIN. Use
            // the shared retryable capacity diagnostic for both SQL frontends.
            if (err == error.SessionLimitExceeded) return error.SqlWriteCapacityUnavailable;
            return err;
        };
        const info = opened.info;
        if (self.connection_id) |connection| self.connectionMutation(scope, .{ .bind = .{ .id = connection, .txn_id = info.txn_id } }) catch |err| {
            // No transaction ID has escaped to the caller. A proven local
            // rollback permits release; otherwise retain the beginning fence
            // for explicit recovery instead of allowing DISCARD to race it.
            self.registry.rollbackConnectionBeforeExecution(info.txn_id, connection, info.version, .beginning) catch {};
            return err;
        };
        self.admitted = opened.guard;
        return .{ .id = info.txn_id, .state = .active, .isolation = options.isolation, .mode = options.mode, .started_at = try clock.Instant.fromUnixMicroseconds(@divFloor(@as(i128, info.begin_timestamp), 1000)), .write_version = try @import("../../distributed_txn.zig").commitVersion(info.begin_timestamp) };
    }

    fn inspect(ptr: *anyopaque, scope: sql.Scope, id: sql.Id) !sql.Transaction {
        const self = cast(ptr);
        var state = try self.check(scope, id);
        defer state.deinit(self.alloc);
        self.observed_execution_started = state.execution_started;
        return inspected(id, state);
    }

    pub fn inspected(id: sql.Id, state: transactions.SessionRegistry.SqlState) sql.Transaction {
        return .{ .id = id, .isolation = state.metadata.isolation, .mode = state.metadata.mode, .savepoints = state.savepoints, .started_at = clock.Instant.fromUnixMicroseconds(@divFloor(@as(i128, state.begin_timestamp), 1000)) catch unreachable, .write_version = @import("../../distributed_txn.zig").commitVersion(state.begin_timestamp) catch unreachable, .state = if (state.terminal_prepare) .prepared else if (state.terminal_abort) .aborted else if (state.terminal != null) .committed else if (state.execution_started) .uncertain else if (state.metadata.failed) .failed else .active };
    }

    fn commit(ptr: *anyopaque, scope: sql.Scope, id: sql.Id) !sql.CommitResult {
        const self = cast(ptr);
        var state = try self.check(scope, id);
        defer state.deinit(self.alloc);
        if (state.terminal_abort) {
            return .{ .outcome = .aborted, .reconciliation_id = id, .constraint_failure = constraintFailure(state.terminal_abort_reason) };
        }
        if (state.execution_started or state.terminal != null) {
            self.observed_execution_started = state.execution_started;
            return error.SqlTransactionOutcomeUnknown;
        }
        if (state.metadata.failed) return error.SqlTransactionAborted;
        const result = try self.commit_fn(self.commit_context, scope, self.admitted.?);
        if (self.connection_id) |connection| {
            const action: connections.Action = if (result.outcome == .unknown or result.pending_abort_cleanup)
                .{ .uncertain = .{ .id = connection, .guard = self.admitted.? } }
            else
                .{ .terminal = .{ .id = connection, .txn_id = id } };
            // A committed decision must not turn into an apparent retryable
            // error merely because detachment failed. Retain the fence for
            // recovery; the caller still receives the proven decision.
            if (self.connectionMutation(scope, action)) |_| {
                if (action == .terminal) self.registry.evictDetachedSqlSession(id);
            } else |_| {}
        }
        return result;
    }

    fn rollback(ptr: *anyopaque, scope: sql.Scope, id: sql.Id) !void {
        const self = cast(ptr);
        var phase: enum { admission, decision, detach, retire } = .admission;
        errdefer if (comptime @import("builtin").mode == .debug) {
            std.log.debug("SQL rollback failed phase={s} scoped={}", .{ @tagName(phase), self.command_fence != null });
        };
        var state = try self.check(scope, id);
        defer state.deinit(self.alloc);
        if (self.command_fence != null) {
            phase = .decision;
            const callback = self.rollback_fn orelse return error.SqlTransactionOutcomeUnknown;
            callback(self.commit_context, scope, self.admitted.?) catch |err| {
                if (err == error.SqlTransactionOutcomeUnknown) if (self.connection_id) |connection|
                    self.connectionMutation(scope, .{ .uncertain = .{ .id = connection, .guard = self.admitted.? } }) catch {};
                return err;
            };
            // A known ABORT is not complete at this SQL boundary until
            // its exact connection attachment is durably detached. A lost
            // detach reply retains same-ID reconciliation ownership.
            phase = .detach;
            if (self.connection_id) |connection| try self.connectionMutation(scope, .{ .terminal = .{ .id = connection, .txn_id = id } });
            return;
        }
        phase = .retire;
        if (self.failed_commit_completion) |completion| try completion.prepare_transaction(completion.ptr, id);
        const retirement = if (self.rollback_for_commit)
            self.registry.finishSqlCommitBeforeExecution(self.alloc, self.admitted.?, state.version, false)
        else
            self.registry.retireBeforeExecution(self.alloc, self.admitted.?, state.version, false);
        const retired = retirement catch |err| switch (err) {
            error.SessionWriteOutcomeUnknown => if (self.rollback_for_commit) return error.SqlTransactionOutcomeUnknown else return err,
            else => return err,
        };
        if (!retired)
            return error.SqlTransactionOutcomeUnknown;
    }

    fn savepoint(ptr: *anyopaque, scope: sql.Scope, id: sql.Id, name: []const u8) !void {
        const self = cast(ptr);
        var state = try self.check(scope, id);
        defer state.deinit(self.alloc);
        if (self.savepoint_fn) |callback| return callback(self.commit_context, scope, id, name, .create);
        _ = (try self.registry.createNamedSavepoint(self.alloc, self.admitted.?, name)) orelse return error.SqlTransactionNotActive;
    }

    fn rollbackTo(ptr: *anyopaque, scope: sql.Scope, id: sql.Id, name: []const u8) !void {
        const self = cast(ptr);
        var state = try self.check(scope, id);
        defer state.deinit(self.alloc);
        if (self.savepoint_fn) |callback| return callback(self.commit_context, scope, id, name, .rollback);
        _ = (try self.registry.rollbackToNamedSavepoint(self.alloc, self.admitted.?, name)) orelse return error.SqlSavepointNotFound;
    }

    fn release(ptr: *anyopaque, scope: sql.Scope, id: sql.Id, name: []const u8) !void {
        const self = cast(ptr);
        var state = try self.check(scope, id);
        defer state.deinit(self.alloc);
        if (self.savepoint_fn) |callback| return callback(self.commit_context, scope, id, name, .release);
        _ = (try self.registry.releaseNamedSavepoint(self.alloc, self.admitted.?, name)) orelse return error.SqlSavepointNotFound;
    }

    fn failed(ptr: *anyopaque, scope: sql.Scope, id: sql.Id) !void {
        const self = cast(ptr);
        var state = try self.check(scope, id);
        defer state.deinit(self.alloc);
        if (self.failed_fn) |callback| return callback(self.commit_context, scope, self.admitted.?);
        try self.registry.setSqlFailed(self.alloc, self.admitted.?, true);
    }

    fn abandon(ptr: *anyopaque, scope: sql.Scope, id: sql.Id) void {
        rollback(ptr, scope, id) catch {};
    }

    const vtable: sql.Owner.VTable = .{ .begin = begin, .inspect = inspect, .commit = commit, .rollback = rollback, .savepoint = savepoint, .rollback_to = rollbackTo, .release = release, .mark_failed = failed, .abandon = abandon };
};

test "SQL native session owns durable savepoint and failure state" {
    const alloc = std.testing.allocator;
    var registry = transactions.SessionRegistry.init(null);
    defer registry.deinit(alloc);
    var ignored: u8 = 0;
    const Commit = struct {
        fn run(_: *anyopaque, _: sql.Scope, guard: transactions.Mutation) !sql.CommitResult {
            return .{ .outcome = .unknown, .reconciliation_id = guard.id };
        }
    };
    var adapter = Adapter{ .alloc = alloc, .registry = &registry, .node_id = 1, .commit_context = &ignored, .commit_fn = Commit.run };
    var session = sql.Session{ .owner = adapter.owner(), .scope = .{ .principal = "alice" } };
    defer session.deinit();
    try std.testing.expectError(error.SqlRangeTrackingRequired, session.execute(.{ .begin = .{} }));
    _ = try session.execute(.{ .begin = .{ .isolation = .read_committed } });
    const started = (try session.statement(false)).started_at.?;
    try std.testing.expectEqual(@as(?i128, @as(i128, registry.getInfo(session.transaction_id.?).?.begin_timestamp / 1000) * 1000), started.unixNanoseconds());
    _ = try session.execute(.{ .savepoint = "one" });
    try session.statementFailed();
    try std.testing.expectEqual(sql.Status.failed, try session.status());
    _ = try session.execute(.{ .rollback_to = "one" });
    try std.testing.expectEqual(sql.Status.in_transaction, try session.status());
    _ = try session.execute(.{ .release = "one" });
    var state = (try registry.getSqlState(alloc, session.transaction_id.?)).?;
    defer state.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 0), state.savepoints);
    try std.testing.expectEqual(started.micros, (try session.statement(false)).started_at.?.micros);
    var other = sql.Session{ .owner = adapter.owner(), .scope = .{ .principal = "bob" } };
    try std.testing.expectError(error.SqlTransactionNotActive, other.attach(session.transaction_id.?));
    _ = try session.execute(.rollback);
    try std.testing.expectEqual(sql.Status.idle, try session.status());
}
