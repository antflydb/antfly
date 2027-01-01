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

//! Durable source ownership for metadata command scopes. Control delivery may
//! resume after a crash; SQL execution may not. A ready command issues exactly
//! one execution permit through a local native CAS before any SQL is evaluated.
//! This is an outbox, not a transaction decision or an SQL replay log.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const authority = @import("../../../system_catalog/lock_authority.zig");
const connections = @import("connection_record.zig");
const transactions = @import("../../transactions.zig");
const RequestContext = @import("antfly_local_sources").api_operation.RequestContext;
const Call = @import("../../../system_catalog/server_call.zig").Call;
const A = std.mem.Allocator;
pub const execution_lease_ms: u64 = 60000;
pub const renew_before_ms: u64 = execution_lease_ms * 2 / 3;
pub const Id = [16]u8;
const prefix = "\x00sql-command-producer-v1/";
const work_prefix = "\x00sql-command-producer-work-v1/";
const max_bytes = 32768;
pub const Phase = enum { registering, idle, beginning, ready, executing, finishing, fencing, closing, retired };

pub const Ticket = struct {
    instance: Id,
    command: authority.scopes.Command,
    body: [32]u8,
    /// Bind the existing body digest to this dispatcher's private FINISH
    /// nonce. The execution ticket is written atomically with TAKE. Two
    /// dispatchers holding the same READY record cannot claim one another's
    /// cleanup, even if one of them loses its compare reply.
    pub fn forExecution(self: Ticket, nonce: Id) Ticket {
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly/sql-command-take/v1\x00");
        hash.update(&self.body);
        hash.update(&nonce);
        var taken = self;
        hash.final(&taken.body);
        return taken;
    }
    fn validate(self: Ticket) !void {
        try self.command.validate();
        if (zero(self.instance) or zero(self.body)) return error.InvalidSqlConnection;
    }
};
pub const TemporaryOwner = @import("../catalog/relation_lifetimes.zig").Owner;
pub const TemporaryJob = struct {
    nonce: [16]u8,
    database_id: u64,
    namespace_id: u64,
};
pub const TemporaryRetirement = struct {
    owner: TemporaryOwner,
    after: ?u64 = null,
    job: ?TemporaryJob = null,
};
pub const TemporaryProgress = union(enum) { pending, advanced: TemporaryRetirement, complete };

pub const Record = struct {
    temporary_owner: ?TemporaryOwner = null,
    temporary_retirement: ?TemporaryRetirement = null,
    notification_generation: ?u64 = null,
    revision: u64 = 1,
    registration: authority.scopes.Registration,
    actor: authority.prepared.Actor,
    principal: []const u8,
    instance: Id,
    phase: Phase = .registering,
    next_command: u64 = 1,
    ticket: ?Ticket = null,
    pending: ?authority.Request = null,
    /// SQL metadata is already durable. Resume its exact native control only.
    control_effect: ?authority.scopes.ledger.Effect = null,
    /// Published atomically with this failed SQL shell, never from a caller flag.
    failure_control: ?Id = null,
    /// No execution permit was taken. Recovery may finish begin/finish only.
    body_skipped: bool = false,
    recovery: bool = false,
    /// A rollover attempt ended without creating its native scope.
    registration_absent: bool = false,
    failure: ?authority.outcomes.Rejection = null,

    pub fn retiredNativeBackend(self: Record) @FieldType(authority.scopes.Registration, "replaces") {
        std.debug.assert(self.phase == .retired);
        if (self.registration_absent) return self.registration.replaces;
        return self.registration.lease.backend;
    }

    pub fn requiresWork(self: Record) bool {
        return self.phase != .retired or self.temporary_owner != null or self.temporary_retirement != null;
    }
    pub fn temporaryRetirementComplete(self: Record) bool {
        return self.temporary_owner == null and self.temporary_retirement == null;
    }
    fn requireTemporaryOwner(self: Record, owner: TemporaryOwner) !void {
        try owner.validate();
        var principal: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(self.principal, &principal, .{});
        if (owner.issuer_node_id != self.registration.lease.node or
            !std.mem.eql(u8, &owner.connection_id, &self.registration.connection) or
            !std.mem.eql(u8, &owner.execution_instance, &self.instance) or
            !std.mem.eql(u8, &owner.principal_digest, &principal)) return error.InvalidSqlConnection;
    }
    fn retireTemporaryOwner(self: *Record) !void {
        const owner = self.temporary_owner orelse return;
        if (self.temporary_retirement != null) return error.SqlConnectionBusy;
        self.temporary_retirement = .{ .owner = owner };
        self.temporary_owner = null;
    }
    pub fn validate(self: Record, a: A) !void {
        if (self.temporary_owner) |owner| try self.requireTemporaryOwner(owner);
        if (self.temporary_retirement) |pending| {
            try self.requireTemporaryOwner(pending.owner);
            if (self.temporary_owner != null or pending.after == @as(?u64, 0)) return error.InvalidSqlConnection;
            if (pending.job) |job| {
                if (std.mem.allEqual(u8, &job.nonce, 0) or job.namespace_id == 0 or job.database_id != self.registration.lease.database) return error.InvalidSqlConnection;
            }
        }
        try self.registration.validate(.{ .home = .metadata, .group = self.registration.group, .incarnation = self.registration.lease.backend.incarnation });
        try self.actor.validate();
        if (self.revision == 0 or self.next_command == 0 or zero(self.instance) or self.principal.len > 4096 or !std.unicode.utf8ValidateSlice(self.principal) or
            !std.mem.eql(u8, &self.registration.lease.principal, &try authority.principalDigest(a, self.actor.session_user))) return error.InvalidSqlConnection;
        if (self.ticket) |ticket| {
            try ticket.validate();
            if (!std.mem.eql(u8, &ticket.instance, &self.instance) or ticket.command.sequence != self.next_command) return error.InvalidSqlConnection;
        }
        switch (self.phase) {
            .registering, .idle, .retired => if (self.ticket != null) return error.InvalidSqlConnection,
            .beginning, .ready, .executing, .finishing => if (self.ticket == null) return error.InvalidSqlConnection,
            .fencing, .closing => {},
        }
        if (self.control_effect) |effect| {
            try effect.validate();
            if (!effect.backend.eql(self.registration.lease.backend) or self.ticket == null or self.pending == null or
                (self.phase != .executing and self.phase != .finishing) or effect.action != .control) return error.InvalidSqlConnection;
            switch (effect.action.control) {
                .rollback => |value| if (value.first_aborted == 0 and !std.meta.eql(self.failure_control, @as(?Id, value.transaction))) return error.InvalidSqlConnection,
                .release_savepoint, .unlock_all => {},
                else => return error.InvalidSqlConnection,
            }
        }
        if (self.failure_control) |transaction| {
            const effect = self.control_effect orelse return error.InvalidSqlConnection;
            if (effect.action != .control or effect.action.control != .rollback or !std.mem.eql(u8, &transaction, &effect.action.control.rollback.transaction)) return error.InvalidSqlConnection;
        }
        if (self.body_skipped and (self.ticket == null or (self.phase != .beginning and self.phase != .finishing and self.phase != .fencing and self.phase != .closing))) return error.InvalidSqlConnection;
        if (self.failure != null and !self.recovery) return error.InvalidSqlConnection;
        if (self.registration_absent and (self.phase != .retired or self.registration.replaces == null)) return error.InvalidSqlConnection;
        if (self.phase == .retired and (!self.recovery or self.pending != null)) return error.InvalidSqlConnection;
        if ((self.phase == .fencing or self.phase == .closing) and !self.recovery) return error.InvalidSqlConnection;
        if (self.pending) |request| {
            try request.validate();
            if (!request.backend.eql(self.registration.lease.backend) or request.database != self.registration.lease.database or
                request.standalone != self.registration.standalone or request.admission.command_fence != null or
                !std.meta.eql(request.actor.session_user, self.actor.session_user) or
                !std.meta.eql(request.actor.current_role, self.actor.current_role) or
                !std.mem.eql(u8, request.actor.credential, self.actor.credential)) return error.InvalidSqlConnection;
            switch (request.operation) {
                .register => |registration| if (self.phase != .registering or !std.meta.eql(registration, self.registration)) return error.InvalidSqlConnection,
                .begin => |command| if (self.phase != .beginning or !std.meta.eql(command, self.ticket.?.command)) return error.InvalidSqlConnection,
                .finish => |command| if (self.phase != .finishing or !std.meta.eql(command, self.ticket.?.command)) return error.InvalidSqlConnection,
                .effect => |input| if (self.control_effect == null or !std.meta.eql(input.effect, self.control_effect.?) or !std.meta.eql(input.command, self.ticket.?.command)) return error.InvalidSqlConnection,
                .cancel, .step => |input| {
                    if (!std.meta.eql(input.command, self.ticket.?.command)) return error.InvalidSqlConnection;
                    if (self.phase != .finishing and (self.phase != .executing or self.control_effect == null or !std.meta.eql(input.effect, self.control_effect.?))) return error.InvalidSqlConnection;
                },
                .fence => if (self.phase != .fencing) return error.InvalidSqlConnection,
                .renew => |renewal| if ((self.phase != .idle and self.phase != .ready and self.phase != .executing and self.phase != .finishing) or renewal.expected_expiry != self.registration.lease.expires_at_ms or renewal.expires_at_ms <= renewal.expected_expiry) return error.InvalidSqlConnection,
                .release => |transaction| {
                    if (self.phase != .closing and self.phase != .finishing) return error.InvalidSqlConnection;
                    // A normal completion can only deliver an independently
                    // sealed decision, never abandon a live transaction.
                    if (self.phase == .finishing and transaction.decision == null) return error.InvalidSqlConnection;
                },
                .close_step => if (self.phase != .closing) return error.InvalidSqlConnection,
                else => return error.InvalidSqlConnection,
            }
        } else switch (self.phase) {
            .registering, .beginning, .finishing, .fencing, .closing => return error.InvalidSqlConnection,
            else => {},
        }
    }
    pub fn jsonStringify(self: Record, writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(Record).@"struct".field_names) |field| {
            if (comptime std.mem.eql(u8, field, "registration_absent")) {
                if (self.registration_absent) {
                    try writer.objectField(field);
                    try writer.write(self.registration_absent);
                }
            } else if (comptime std.mem.eql(u8, field, "notification_generation") or std.mem.eql(u8, field, "temporary_owner") or std.mem.eql(u8, field, "temporary_retirement")) {
                if (@field(self, field) != null) {
                    try writer.objectField(field);
                    try writer.write(@field(self, field));
                }
            } else {
                try writer.objectField(field);
                try writer.write(@field(self, field));
            }
        }
        try writer.endObject();
    }
    fn controlRequest(self: Record, head: u64, nonce: Id, operation: @FieldType(authority.Request, "operation")) authority.Request {
        return .{ .notification_generation = if (operation == .finish) self.notification_generation else null, .admission = .{ .head = head, .nonce = nonce }, .incarnation = self.registration.lease.backend.incarnation, .standalone = self.registration.standalone, .database = self.registration.lease.database, .actor = self.actor, .backend = self.registration.lease.backend, .operation = operation };
    }
    pub fn fence(self: Record) authority.scopes.CommandFence {
        return .{ .group = self.registration.group, .backend = self.registration.lease.backend, .command = self.ticket.?.command, .database = self.registration.lease.database, .principal = self.registration.lease.principal, .standalone = self.registration.standalone };
    }
};
fn zero(bytes: anytype) bool {
    return std.mem.allEqual(u8, &bytes, 0);
}
fn key(comptime start: []const u8, id: [32]u8) [start.len + 32]u8 {
    var result: [start.len + 32]u8 = undefined;
    @memcpy(result[0..start.len], start);
    @memcpy(result[start.len..], &id);
    return result;
}
pub fn sourceKey(id: [32]u8) [prefix.len + 32]u8 {
    return key(prefix, id);
}
pub fn workKey(id: [32]u8) [work_prefix.len + 32]u8 {
    return key(work_prefix, id);
}
/// Read-only native observation captured by the executing SQL owner.
/// The existing source writer publishes it atomically with SQL metadata.
pub const ControlPlan = struct {
    prior: Record,
    head: u64,
    next_effect: u64,
    nonce: Id,
    now_ms: u64,
    transaction: ?Id,
    failure: bool = false,
};
pub fn observeControlPlan(a: A, prior: Record, instance: Id, transaction: ?Id, now_ms: u64, nonce: Id, port: Port) !ControlPlan {
    return (try observeControl(a, prior, instance, transaction, now_ms, nonce, port, false)).plan;
}

pub const FailureControl = union(enum) { cancel: authority.Request, plan: ControlPlan };

/// One read determines whether to cancel a waiter or stage rollback. After
/// cancellation the caller must reload the command and observe a fresh head.
pub fn observeFailureControl(a: A, prior: Record, instance: Id, transaction: Id, now_ms: u64, nonce: Id, port: Port) !FailureControl {
    return observeControl(a, prior, instance, transaction, now_ms, nonce, port, true);
}

fn observeControl(a: A, prior: Record, instance: Id, transaction: ?Id, now_ms: u64, nonce: Id, port: Port, comptime failure: bool) !FailureControl {
    try prior.validate(a);
    if (prior.phase != .executing or prior.pending != null or prior.recovery or prior.control_effect != null or
        prior.registration.lease.expires_at_ms <= now_ms or !std.mem.eql(u8, &prior.instance, &instance)) return error.SqlConnectionBusy;
    var observed = try port.snapshotMode(a, prior, if (failure) .admission else .strict);
    defer observed.deinit();
    const scope = observed.value.scope orelse return error.SqlConnectionNotFound;
    const owner = observed.value.owner orelse return error.InvalidSqlBackendResponse;
    if (scope.state != .active or scope.releasing or scope.registration.lease.expires_at_ms <= now_ms or
        !std.meta.eql(scope.command, @as(?authority.scopes.Command, prior.ticket.?.command)) or owner.state != .active or owner.job != null) return error.SqlConnectionBusy;
    if (scope.transaction) |bound| if (bound.decision != null or transaction == null or !std.mem.eql(u8, &bound.id, &transaction.?)) return error.InvalidLockScope;
    // The metadata ledger owns advisory references; a transaction with
    // only native data locks legitimately has no advisory transaction there.
    if (owner.transaction) |bound| {
        if (scope.transaction == null or !std.mem.eql(u8, &bound, &scope.transaction.?.id)) return error.InvalidLockScope;
    } else if (owner.transaction_resources != 0) return error.InvalidLockScope;
    if (owner.waiting) |waiting| {
        if (!failure) return error.SqlConnectionBusy;
        const registration = prior.registration;
        return .{ .cancel = .{
            .admission = .{ .head = observed.value.head, .nonce = nonce },
            .incarnation = registration.lease.backend.incarnation,
            .standalone = registration.standalone,
            .database = registration.lease.database,
            .actor = prior.actor,
            .backend = registration.lease.backend,
            .operation = .{ .cancel = .{ .command = prior.ticket.?.command, .effect = waiting } },
        } };
    }
    return .{ .plan = .{ .failure = failure, .prior = prior, .head = observed.value.head, .next_effect = owner.next_effect, .nonce = nonce, .now_ms = now_ms, .transaction = if (scope.transaction) |bound| bound.id else null } };
}

pub fn stageSavepointTxn(a: A, txn: anytype, plan: ControlPlan, connection: [32]u8, transaction: Id, control: ?authority.scopes.ledger.Control) !void {
    try stageControlTxn(a, txn, plan, connection, .{ .transaction = transaction }, control);
}

/// DISCARD changes connection metadata without retiring this backend. Retain
/// unlock-all in the same source transaction; completion/recovery owns delivery.
pub fn stageDiscardTxn(a: A, txn: anytype, plan: ControlPlan, connection: [32]u8) !void {
    try stageControlTxn(a, txn, plan, connection, .idle, .unlock_all);
}

fn stageControlTxn(a: A, txn: anytype, plan: ControlPlan, connection: [32]u8, scope: union(enum) { transaction: Id, idle }, control: ?authority.scopes.ledger.Control) !void {
    try plan.prior.validate(a);
    const prior = plan.prior;
    if (prior.phase != .executing or prior.pending != null or prior.recovery or prior.control_effect != null or
        !std.mem.eql(u8, &prior.registration.connection, &connection) or prior.registration.lease.expires_at_ms <= plan.now_ms or zero(plan.nonce)) return error.SqlConnectionBusy;
    if (plan.transaction) |bound| {
        if (scope != .transaction) return error.ActiveSqlTransaction;
        if (!std.mem.eql(u8, &bound, &scope.transaction)) return error.InvalidLockScope;
    }
    var live = (try readTxn(a, txn, connection)) orelse return error.SqlConnectionNotFound;
    defer live.deinit();
    if (live.value.revision != prior.revision or !std.mem.eql(u8, &try digest(a, live.value), &try digest(a, prior))) return error.SqlConnectionChanged;
    var attached = try connections.loadTxn(txn, a, &connection);
    defer attached.deinit();
    try attached.value.requireOwner(&connection, prior.principal, prior.registration.lease.node, 0);
    switch (scope) {
        .transaction => |transaction| if (attached.value.state != .active or !std.meta.eql(attached.value.active_txn, @as(?Id, transaction))) return error.SqlTransactionNotActive,
        .idle => if (attached.value.state != .idle) return error.ActiveSqlTransaction,
    }
    if (control) |action| {
        switch (action) {
            .rollback => |value| if (scope != .transaction or (value.first_aborted == 0 and !plan.failure) or !std.mem.eql(u8, &value.transaction, &scope.transaction)) return error.InvalidLockScope,
            .release_savepoint => |value| if (scope != .transaction or !std.mem.eql(u8, &value.transaction, &scope.transaction)) return error.InvalidLockScope,
            .unlock_all => if (scope != .idle) return error.InvalidLockScope,
            else => return error.InvalidLockScope,
        }
        // A SQL transaction without native binding has no transaction grants.
        // Session unlock-all still needs a native effect in an idle connection.
        if (scope == .transaction and plan.transaction == null) return;
        const effect: authority.scopes.ledger.Effect = .{ .backend = prior.registration.lease.backend, .sequence = plan.next_effect, .nonce = plan.nonce, .action = .{ .control = action } };
        try effect.validate();
        var next = prior;
        if (scope == .idle and action == .unlock_all) try next.retireTemporaryOwner();
        if (scope == .idle and attached.value.notification_pid != null) next.notification_generation = std.math.add(u64, attached.value.generation, 1) catch return error.SqlProgramLimitExceeded;
        next.control_effect = effect;
        next.failure_control = if (plan.failure) scope.transaction else null;
        next.pending = next.controlRequest(plan.head, plan.nonce, .{ .effect = .{ .command = prior.ticket.?.command, .effect = effect } });
        next.revision = std.math.add(u64, prior.revision, 1) catch return error.SqlProgramLimitExceeded;
        try putTxn(a, txn, next);
    }
}

pub const FailedRootProof = struct {
    registration: authority.scopes.Registration,
    transaction: Id,
    command: authority.scopes.Command,
    nonce: Id,

    pub fn validate(self: FailedRootProof) !void {
        try self.registration.validate(.{
            .home = .metadata,
            .group = self.registration.group,
            .incarnation = self.registration.lease.backend.incarnation,
        });
        try self.command.validate();
        if (std.mem.allEqual(u8, &self.transaction, 0) or std.mem.allEqual(u8, &self.nonce, 0)) return error.InvalidLockEffect;
    }

    pub fn read(self: FailedRootProof, store: *transactions.DurableSessionStore, a: A, context: RequestContext) !bool {
        try context.ensureActive();
        return switch (store.backend) {
            .docstore => |backend| blk: {
                var txn = try backend.beginReadTxn();
                defer txn.abort();
                break :blk try self.verifyTxn(a, &txn);
            },
            .runtime => |backend| blk: {
                var attempt: usize = 0;
                while (true) : (attempt += 1) {
                    // The shell can occupy a whole response. Read it through
                    // the same cut as the prefetched control intent.
                    var txn = try store.beginRoutingReadForKeys(backend, context, &.{&sourceKey(self.registration.connection)});
                    defer txn.abort();
                    break :blk self.verifyTxn(a, &txn) catch |err| {
                        if (transactions.DurableSessionStore.retrySessionCompare(err, attempt)) continue;
                        return err;
                    };
                }
            },
        };
    }

    /// The failed shell and exact control intent are published in one writer
    /// transaction. Read them from the same snapshot.
    pub fn verifyTxn(self: FailedRootProof, a: A, txn: anytype) !bool {
        const key_bytes = try transactions.makeSessionKey(a, self.transaction);
        defer a.free(key_bytes);
        const raw = txn.get(key_bytes) catch |err| switch (err) {
            error.NotFound => return false,
            else => return err,
        };
        var session = try transactions.decodeSessionRecord(a, self.transaction, raw);
        defer session.deinit(a);
        const sql = session.sql orelse return false;
        if (!sql.failed or session.current_subtransaction != 0 or session.external_preparation != null or session.commit_execution_started or
            session.connection_id == null or !std.mem.eql(u8, &session.connection_id.?, &self.registration.connection)) return false;
        var intent = (try readTxn(a, txn, self.registration.connection)) orelse return false;
        defer intent.deinit();
        if (!sameRegistration(self.registration, intent.value.registration)) return false;
        const effect = intent.value.control_effect orelse return false;
        return std.meta.eql(intent.value.failure_control, @as(?Id, self.transaction)) and
            intent.value.ticket != null and std.meta.eql(intent.value.ticket.?.command, self.command) and
            std.mem.eql(u8, &effect.nonce, &self.nonce) and effect.action == .control and
            effect.action.control == .rollback and effect.action.control.rollback.first_aborted == 0;
    }
};

pub fn readTxn(a: A, txn: anytype, id: [32]u8) !?std.json.Parsed(Record) {
    const raw = txn.get(&key(prefix, id)) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    return try parseRecord(a, raw, id);
}

fn parseRecord(a: A, raw: []const u8, id: [32]u8) !std.json.Parsed(Record) {
    if (raw.len > max_bytes) return error.InvalidSqlConnection;
    var parsed = try record_reader.parseFromSlice(Record, a, raw, .{ .allocate = .alloc_always });
    errdefer parsed.deinit();
    try parsed.value.validate(a);
    if (!std.mem.eql(u8, &parsed.value.registration.connection, &id)) return error.InvalidSqlConnection;
    return parsed;
}
/// Retirement must consult native ownership, even when the HTTP idle TTL has
/// expired. The native scope/binding remains the authoritative replay fence.
pub fn retirementReadyTxn(a: A, txn: anytype, id: [32]u8) !bool {
    var found = (try readTxn(a, txn, id)) orelse return true;
    defer found.deinit();
    return found.value.phase == .retired and found.value.temporaryRetirementComplete();
}
/// Connection reconciliation has independent begin/terminal proof. It may
/// publish only while this source has no executing SQL body. Finishing owns
/// control delivery only and cannot mint another body execution permit.
pub fn reconciliationReadyTxn(a: A, txn: anytype, id: [32]u8) !bool {
    var found = (try readTxn(a, txn, id)) orelse return true;
    defer found.deinit();
    if (found.value.phase == .finishing) return true;
    return (found.value.phase == .idle or found.value.phase == .retired) and found.value.pending == null and found.value.ticket == null;
}
pub fn requireUnusedTxn(a: A, txn: anytype, id: [32]u8) !void {
    var found = (try readTxn(a, txn, id)) orelse return;
    defer found.deinit();
    return error.SqlConnectionAlreadyExists;
}
/// Once native retirement is proven, reclaim the source outbox in the same
/// transaction that removes its connection. Native scope/binding fences remain;
/// no auxiliary per-connection tombstone must accumulate in the source store.
pub fn forgetRetiredTxn(a: A, txn: anytype, id: [32]u8) !void {
    var found = (try readTxn(a, txn, id)) orelse return;
    defer found.deinit();
    if (found.value.phase != .retired or !found.value.temporaryRetirementComplete()) return error.SqlConnectionBusy;
    try eraseTxn(txn, id);
}
fn eraseTxn(txn: anytype, id: [32]u8) !void {
    txn.delete(&key(work_prefix, id)) catch |err| switch (err) {
        error.NotFound => {},
        else => return err,
    };
    try txn.delete(&key(prefix, id));
}
pub fn requireCommandTxn(a: A, txn: anytype, id: [32]u8, fence: ?*const authority.scopes.CommandFence, now_ms: u64) !void {
    var owned = (try readTxn(a, txn, id)) orelse {
        if (fence != null) return error.InvalidSqlConnection;
        return;
    };
    defer owned.deinit();
    const value = owned.value;
    if (value.phase == .retired) return error.SqlConnectionNotFound;
    if (value.phase != .executing or value.recovery or value.control_effect != null or value.registration.lease.expires_at_ms <= now_ms) return error.SqlConnectionBusy;
    const supplied = (fence orelse return error.SqlConnectionBusy).*;
    try supplied.validate();
    if (!std.meta.eql(value.fence(), supplied)) return error.SqlConnectionBusy;
}
/// Join a private transaction write to both the active producer ticket and
/// the transaction currently attached to the connection under the same writer.
pub fn requireTransactionCommandTxn(a: A, txn: anytype, id: [32]u8, transaction: Id, principal: ?[]const u8, node: u64, fence: *const authority.scopes.CommandFence, now_ms: u64) !void {
    try requireCommandTxn(a, txn, id, fence, now_ms);
    var attached = try connections.loadTxn(txn, a, &id);
    defer attached.deinit();
    try attached.value.requireOwner(&id, principal orelse "", node, now_ms);
    if (attached.value.state != .active or !std.meta.eql(attached.value.active_txn, @as(?Id, transaction))) return error.SqlTransactionNotActive;
}

fn putTxn(a: A, txn: anytype, value: Record) !void {
    try value.validate(a);
    const bytes = try std.json.Stringify.valueAlloc(a, value, .{});
    defer a.free(bytes);
    if (bytes.len > max_bytes) return error.SqlProgramLimitExceeded;
    const id = value.registration.connection;
    try txn.put(&key(prefix, id), bytes);
    if (!value.requiresWork()) {
        txn.delete(&key(work_prefix, id)) catch |err| switch (err) {
            error.NotFound => {},
            else => return err,
        };
    } else try txn.put(&key(work_prefix, id), "");
}
pub fn load(store: *transactions.DurableSessionStore, a: A, id: [32]u8) !?std.json.Parsed(Record) {
    return loadControlled(store, a, id, .{});
}

pub fn loadControlled(store: *transactions.DurableSessionStore, a: A, id: [32]u8, context: @import("antfly_local_sources").api_operation.RequestContext) !?std.json.Parsed(Record) {
    return loadModeControlled(store, a, id, false, context);
}
fn readIndexedTxn(a: A, txn: anytype, id: [32]u8) !?std.json.Parsed(Record) {
    var found = try readTxn(a, txn, id);
    errdefer if (found) |*value| value.deinit();
    const indexed = if (txn.get(&key(work_prefix, id))) |bytes| blk: {
        if (bytes.len != 0) return error.InvalidSqlConnection;
        break :blk true;
    } else |err| switch (err) {
        error.NotFound => false,
        else => return err,
    };
    if (indexed != (found != null and found.?.value.requiresWork())) return error.InvalidSqlConnection;
    return found;
}
fn uncertainConnectionTxn(store: *transactions.DurableSessionStore, a: A, txn: anytype, id: [32]u8) !bool {
    var found = connections.loadTxn(txn, a, &id) catch |err| switch (err) {
        error.SqlConnectionNotFound => return false,
        else => return err,
    };
    defer found.deinit();
    // An interrupted BEGIN can precede session/header publication. Finishing
    // has no live body, so its normal connection reconciliation owns aborting
    // that exact beginning attachment before admission can proceed.
    if (found.value.state == .uncertain or found.value.state == .beginning) return true;
    const transaction = found.value.active_txn orelse return false;
    // Sealing and native delivery precede the best-effort connection marker.
    // A failed marker write cannot let FINISH invalidate a still-arriving
    // admission. The compact fact and connection share this native read cut.
    return store.connectionExecutionPendingTxn(txn, transaction, id, found.value.principal, found.value.owner_node_id);
}
fn uncertainConnection(store: *transactions.DurableSessionStore, a: A, id: [32]u8, context: RequestContext) !bool {
    try context.ensureActive();
    return switch (store.backend) {
        .docstore => |backend| blk: {
            var txn = try backend.beginReadTxn();
            defer txn.abort();
            break :blk try uncertainConnectionTxn(store, a, &txn, id);
        },
        .runtime => |backend| blk: {
            var attempt: usize = 0;
            while (true) : (attempt += 1) {
                // The issuing connection can survive a catalog handoff.
                // Keep its state and execution fact on one journal cut.
                const logical = try connections.key(&id);
                var txn = try store.beginRoutingReadForKeys(backend, context, &.{&logical});
                defer txn.abort();
                break :blk uncertainConnectionTxn(store, a, &txn, id) catch |err| {
                    if (transactions.DurableSessionStore.retrySessionCompare(err, attempt)) continue;
                    return err;
                };
            }
        },
    };
}
test "SQL command producer native scoped rollback checks the routed connection before releasing the command" {
    const local = @import("antfly_local_sources");
    const Erased = local.storage_backend_erased;
    const Route = struct {
        current: *Erased.Store,
        reads: usize = 0,

        fn read(raw: *anyopaque, _: A, ctx: RequestContext, keys: []const []const u8) !Erased.ReadTxn {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(@as(?u64, std.math.maxInt(u64)), ctx.deadline_ns);
            const connection: [32]u8 = @splat('a');
            if (self.reads == 0) {
                try std.testing.expectEqual(@as(usize, 1), keys.len);
                try std.testing.expectEqualSlices(u8, &try connections.key(&connection), keys[0]);
            } else {
                try std.testing.expectEqual(@as(usize, 2), keys.len);
                try std.testing.expectEqualSlices(u8, &sourceKey(connection), keys[0]);
                try std.testing.expectEqualSlices(u8, &workKey(connection), keys[1]);
            }
            self.reads += 1;
            return self.current.beginRead();
        }

        fn write(_: *anyopaque, _: A, _: RequestContext, _: []const []const u8) !Erased.WriteTxn {
            return error.TestUnexpectedResult;
        }
    };
    const a = std.testing.allocator;
    var backend = local.storage_mem_backend.Backend.init(a, .{});
    defer backend.close();
    var previous = try backend.runtimeStore(a, .{ .name = "former" });
    defer previous.deinit();
    var current = try backend.runtimeStore(a, .{ .name = "successor" });
    defer current.deinit();
    var routed: Route = .{ .current = &current };
    var store = transactions.DurableSessionStore.initRuntime(a, &previous);
    defer store.deinitVolatilePayloads();
    store.routing_access = .{ .ptr = &routed, .vtable = &.{ .read = Route.read, .write = Route.write } };
    const id: [32]u8 = @splat('a');
    const ctx: RequestContext = .{ .deadline_ns = std.math.maxInt(u64) };
    // The former journal has no connection. A pending successor must
    // prevent FINISH even when no command can be found on this replica.
    {
        var txn = try current.beginWrite();
        errdefer txn.abort();
        try connections.putTxn(&txn, a, .{
            .id = id,
            .owner_node_id = 1,
            .principal = "alice",
            .database = "default",
            .namespace = "public",
            .expires_at_ms = 1000,
            .state = .uncertain,
            .active_txn = @splat(7),
        });
        try txn.commit();
    }
    try std.testing.expect(try uncertainConnection(&store, a, id, ctx));
    try std.testing.expectError(error.DeadlineExceeded, uncertainConnection(&store, a, id, .{ .deadline_ns = 1 }));
    try std.testing.expectEqual(1, routed.reads);
    try std.testing.expect(try loadModeControlled(&store, a, id, true, ctx) == null);
    {
        var txn = try current.beginWrite();
        errdefer txn.abort();
        try txn.put(&workKey(id), "");
        try txn.commit();
    }
    // A stale or orphaned marker must never pass the indexed read.
    try std.testing.expectError(error.InvalidSqlConnection, loadModeControlled(&store, a, id, true, ctx));
    try std.testing.expectEqual(3, routed.reads);
}

fn loadModeControlled(store: *transactions.DurableSessionStore, a: A, id: [32]u8, comptime indexed: bool, context: @import("antfly_local_sources").api_operation.RequestContext) !?std.json.Parsed(Record) {
    try context.ensureActive();
    return switch (store.backend) {
        .docstore => |backend| blk: {
            var txn = try backend.beginReadTxn();
            defer txn.abort();
            break :blk if (indexed) try readIndexedTxn(a, &txn, id) else try readTxn(a, &txn, id);
        },
        .runtime => |backend| blk: {
            // A renewal can update the command record during a lock wait.
            // Reopen the entire read (including its work index) before the
            // caller checks the ticket. No command has been submitted here.
            var attempt: usize = 0;
            while (true) : (attempt += 1) {
                if (!indexed) if (store.routing_access) |access| {
                    const result = access.getOwned(a, context, &key(prefix, id)) catch |err| {
                        if (transactions.DurableSessionStore.retrySessionCompare(err, attempt)) continue;
                        return err;
                    };
                    const raw = result orelse return null;
                    defer a.free(raw);
                    return try parseRecord(a, raw, id);
                };
                // Capture the source and the empty index marker together.
                // A separate probe for each can lose the cut to a renewal.
                var txn = try store.beginRoutingReadForKeys(backend, context, &.{ &sourceKey(id), &workKey(id) });
                defer txn.abort();
                const loaded = if (indexed) readIndexedTxn(a, &txn, id) else readTxn(a, &txn, id);
                break :blk loaded catch |err| {
                    if (transactions.DurableSessionStore.retrySessionCompare(err, attempt)) continue;
                    return err;
                };
            }
        },
    };
}
const Change = union(enum) {
    create: struct { value: Record, now_ms: u64 },
    replace: struct { revision: u64, prior_digest: [32]u8, next: Record },
    begin_observed: struct { revision: u64, prior_digest: [32]u8, next: Record, now_ms: u64, native_transaction: ?Id },
    handoff_renewal: struct { revision: u64, active_txn: ?Id, instance: Id, now_ms: u64, head: u64, nonce: Id },
    take: struct { revision: u64, prior_digest: [32]u8, ticket: Ticket, finish_nonce: ?Id },
    temporary_owner: struct { owner: TemporaryOwner, fence: authority.scopes.CommandFence, database: []const u8, now_ms: u64 },
    temporary_progress: struct { revision: u64, prior_digest: [32]u8, retirement: ?TemporaryRetirement },
};
fn changeControlled(store: *transactions.DurableSessionStore, id: [32]u8, principal: []const u8, node: u64, action: Change, context: RequestContext) !void {
    if (!store.supportsSharedMutations()) return error.SqlConnectionUnavailable;
    const mutex = try @import("connections.zig").lockMutation(store, context);
    defer mutex.unlock();
    if (store.fail_writes_for_test) return error.InjectedSessionStoreFailure;
    switch (store.backend) {
        .docstore => |backend| {
            var txn = try backend.beginWriteTxn();
            errdefer txn.abort();
            try changeTxn(store, &txn, id, principal, node, action);
            try context.ensureActive();
            try txn.commit();
        },
        .runtime => |backend| {
            // A background renewal can win the compare between reading
            // the source and publishing its next state. Recheck the same
            // ticket and predecessor without executing the SQL command.
            var attempt: usize = 0;
            while (true) : (attempt += 1) {
                // Authorize the logical owner and compare its command source
                // and work marker at one cut. This avoids three serial RPCs
                // per control step while the failed statement owns locks.
                const logical = try @import("connection_record.zig").key(&id);
                var txn = try store.beginRoutingWriteForKeys(backend, context, &.{
                    &logical, &sourceKey(id), &workKey(id),
                });
                errdefer txn.abort();
                changeTxn(store, &txn, id, principal, node, action) catch |err| {
                    if (transactions.DurableSessionStore.retryRejectedSessionEdit(&txn, action != .create, attempt, err)) continue;
                    return err;
                };
                try context.ensureActive();
                if (try transactions.DurableSessionStore.commitSessionCompare(&txn, action != .create, attempt)) break;
            }
        },
    }
}
fn changeTxn(store: *transactions.DurableSessionStore, txn: anytype, id: [32]u8, principal: []const u8, node: u64, action: Change) !void {
    const a = store.alloc;
    var connection = connections.loadTxn(txn, a, &id) catch |err| switch (err) {
        error.SqlConnectionNotFound => null,
        else => return err,
    };
    defer if (connection) |*value| value.deinit();
    // Internal recovery may pass the idle TTL. This never grants public use.
    if (connection) |value| try value.value.requireOwner(&id, principal, node, 0);
    var previous = try readTxn(a, txn, id);
    defer if (previous) |*value| value.deinit();
    if (previous) |value| if (value.value.registration.lease.node != node or !std.mem.eql(u8, value.value.principal, principal)) return error.SqlConnectionNotFound;
    const next = switch (action) {
        .create => |input| blk: {
            const value = input.value;
            const live = (connection orelse return error.SqlConnectionNotFound).value;
            try live.requireOwner(&id, principal, node, input.now_ms);
            if (value.registration.lease.expires_at_ms <= input.now_ms) return error.SqlConnectionNotFound;
            if (previous) |owned| {
                const old = owned.value;
                if (old.phase != .retired) return error.SqlConnectionAlreadyExists;
                if (!isDurableIdleHttp(live, input.now_ms) or live.active_txn != null or
                    !old.temporaryRetirementComplete() or (!old.registration_absent and old.registration.lease.expires_at_ms > input.now_ms) or
                    !std.meta.eql(old.retiredNativeBackend(), value.registration.replaces) or
                    old.registration.lease.database != value.registration.lease.database or
                    value.revision != old.revision + 1) return error.SqlConnectionChanged;
            } else if (value.registration.replaces != null or value.revision != 1) return error.SqlConnectionChanged;
            if (live.state != .idle or value.registration.lease.node != node or
                !std.mem.eql(u8, &value.registration.connection, &id) or value.phase != .registering) return error.InvalidSqlConnection;
            break :blk value;
        },
        .replace => |update| blk: {
            const old = if (previous) |value| value.value else return error.SqlConnectionNotFound;
            if (old.temporary_retirement != null and !std.meta.eql(old.temporary_retirement, update.next.temporary_retirement)) return error.InvalidSqlConnection;
            if (old.temporary_owner) |owner| {
                const preserved = if (update.next.temporary_owner) |next_owner| owner.eql(next_owner) else false;
                const retiring = if (update.next.temporary_retirement) |pending| owner.eql(pending.owner) else false;
                if (!preserved and !retiring) return error.InvalidSqlConnection;
            }
            if (old.revision != update.revision or !std.mem.eql(u8, &try digest(a, old), &update.prior_digest)) return error.SqlConnectionChanged;
            if (connection == null and !update.next.recovery) return error.SqlConnectionNotFound;
            if (update.next.phase == .beginning) {
                const live = (connection orelse return error.SqlConnectionNotFound).value;
                if (live.state == .beginning or live.state == .uncertain) return error.SqlConnectionBusy;
            }
            // The metadata owner and source boot identity never change in place.
            if (!sameRegistration(old.registration, update.next.registration) or update.next.registration.lease.expires_at_ms < old.registration.lease.expires_at_ms or !std.mem.eql(u8, &old.instance, &update.next.instance) or
                update.next.revision != old.revision + 1) return error.InvalidSqlConnection;
            break :blk update.next;
        },
        .begin_observed => |update| blk: {
            const live = (connection orelse return error.SqlConnectionNotFound).value;
            const old = if (previous) |value| value.value else return error.SqlConnectionNotFound;
            if (!std.meta.eql(old.temporary_owner, update.next.temporary_owner) or !std.meta.eql(old.temporary_retirement, update.next.temporary_retirement)) return error.InvalidSqlConnection;
            if (old.revision != update.revision or !std.mem.eql(u8, &try digest(a, old), &update.prior_digest)) return error.SqlConnectionChanged;
            if (old.phase != .idle or old.pending != null or old.temporary_retirement != null or old.recovery or live.state == .beginning or live.state == .uncertain) return error.SqlConnectionBusy;
            try live.requireOwner(&id, principal, node, update.now_ms);
            // A new process adopts an open transaction with its durable grants,
            // provided the native scope holds only that transaction.
            if (!std.mem.eql(u8, &old.instance, &update.next.instance) and live.wire_epoch != null and
                (!canHandOffResumable(live, old, update.now_ms) or
                    (update.native_transaction != null and !std.meta.eql(update.native_transaction, live.active_txn)) or
                    !try store.sqlConnectionTransactionOpenTxn(txn, live, .restart))) return error.SqlConnectionNotFound;
            if (update.next.phase != .beginning or !std.meta.eql(old.registration, update.next.registration) or
                old.next_command != update.next.next_command or update.next.revision != old.revision + 1) return error.InvalidSqlConnection;
            break :blk update.next;
        },
        .handoff_renewal => |update| blk: {
            const live = (connection orelse return error.SqlConnectionNotFound).value;
            var next = if (previous) |value| value.value else return error.SqlConnectionNotFound;
            if (next.revision != update.revision or !std.meta.eql(live.active_txn, update.active_txn)) return error.SqlConnectionChanged;
            if (!canHandOffResumable(live, next, update.now_ms) or !try store.sqlConnectionTransactionOpenTxn(txn, live, .restart)) return error.SqlConnectionBusy;
            next.instance = update.instance;
            next.revision = std.math.add(u64, next.revision, 1) catch return error.SqlProgramLimitExceeded;
            next.pending = next.controlRequest(update.head, update.nonce, .{ .renew = .{
                .expected_expiry = next.registration.lease.expires_at_ms,
                .expires_at_ms = update.now_ms +| execution_lease_ms,
                .observed_at_ms = update.now_ms,
            } });
            break :blk next;
        },
        .temporary_progress => |update| blk: {
            var old = if (previous) |value| value.value else return error.SqlConnectionNotFound;
            if (old.revision != update.revision or !std.mem.eql(u8, &try digest(a, old), &update.prior_digest)) return error.SqlConnectionChanged;
            const pending = old.temporary_retirement orelse return error.InvalidSqlConnection;
            if (update.retirement) |next| {
                if (!next.owner.eql(pending.owner) or (pending.after != null and (next.after == null or next.after.? < pending.after.?))) return error.InvalidSqlConnection;
            }
            old.temporary_retirement = update.retirement;
            old.revision = std.math.add(u64, old.revision, 1) catch return error.SqlProgramLimitExceeded;
            break :blk old;
        },
        .temporary_owner => |input| blk: {
            const live = (connection orelse return error.SqlConnectionNotFound).value;
            var old = if (previous) |value| value.value else return error.SqlConnectionNotFound;
            try requireCommandTxn(a, txn, id, &input.fence, input.now_ms);
            if (!std.mem.eql(u8, live.database, input.database)) return error.UnsupportedSqlShape;
            const captured = try @import("../catalog/relation_lifetimes.zig").ownerFromConnection(live, old.instance, node);
            if (!captured.eql(input.owner)) return error.SqlTemporaryRelationNotOwned;
            if (old.temporary_retirement != null) return error.SqlConnectionBusy;
            if (old.temporary_owner) |owner| {
                if (!owner.eql(captured)) return error.SqlTemporaryRelationNotOwned;
                return;
            }
            old.temporary_owner = captured;
            old.revision = std.math.add(u64, old.revision, 1) catch return error.SqlProgramLimitExceeded;
            break :blk old;
        },
        .take => |claim| blk: {
            if (connection == null) return error.SqlConnectionNotFound;
            var old = if (previous) |value| value.value else return error.SqlConnectionNotFound;
            if (old.revision != claim.revision or !std.mem.eql(u8, &try digest(a, old), &claim.prior_digest) or old.pending != null or old.phase != .ready or old.recovery or old.body_skipped or !std.meta.eql(old.ticket, @as(?Ticket, claim.ticket))) return error.SqlConnectionBusy;
            if (claim.finish_nonce) |nonce| old.ticket = claim.ticket.forExecution(nonce);
            old.phase = .executing;
            old.revision = std.math.add(u64, old.revision, 1) catch return error.SqlProgramLimitExceeded;
            break :blk old;
        },
    };
    if (!std.mem.eql(u8, next.principal, principal) or next.registration.lease.node != node) return error.InvalidSqlConnection;
    if (connection == null and !next.requiresWork()) try eraseTxn(txn, id) else try putTxn(a, txn, next);
}
fn digest(a: A, record: Record) ![32]u8 {
    const bytes = try std.json.Stringify.valueAlloc(a, record, .{});
    defer a.free(bytes);
    var result: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(bytes, &result, .{});
    return result;
}

const Publication = enum { confirmed, unchanged, unknown };

/// After the failed writer unwinds, read the command and its work marker
/// together on a fresh journal cut. Only the exact expected record proves
/// this control step is durable, including its revision, owner, ticket,
/// request nonce and pending operation. This never grants a TAKE permit.
fn checkPublication(store: *transactions.DurableSessionStore, expected: Record, prior_digest: ?[32]u8, context: RequestContext) Publication {
    if (expected.recovery or expected.body_skipped) return .unknown;
    switch (expected.phase) {
        .registering, .beginning, .finishing => {},
        .idle, .ready => if (expected.pending != null) return .unknown,
        else => return .unknown,
    }
    context.ensureActive() catch return .unknown;
    const a = store.alloc;
    const id = expected.registration.connection;
    // A failover may interrupt both a FINISH reply and its first probe.
    // Reopen the coherent record and work-index read once. Missing or
    // conflicting evidence must never authorize a second submission.
    var observed = (loadModeControlled(store, a, id, true, context) catch |err| retry: {
        if (expected.phase != .finishing or !retryHandoffRead(err)) return .unknown;
        break :retry loadModeControlled(store, a, id, true, context) catch return .unknown;
    }) orelse return .unknown;
    defer observed.deinit();
    const wanted = digest(a, expected) catch return .unknown;
    const actual = digest(a, observed.value) catch return .unknown;
    if (std.mem.eql(u8, &wanted, &actual)) return .confirmed;
    if (prior_digest) |prior| if (std.mem.eql(u8, &prior, &actual)) return .unchanged;
    return .unknown;
}

/// Only for an interrupted journal observation. Submitted control writes
/// preserve their typed unknown outcome until the exact receipt is found.
pub fn retryHandoffRead(err: anyerror) bool {
    if (err != error.QuorumUnavailable and !@import("antfly_local_sources").sql_errors.catalogReadUnavailable(err)) return false;
    @import("antfly_platform").time.yieldBriefly();
    return true;
}

fn observedPublication(store: *transactions.DurableSessionStore, expected: Record, context: RequestContext) bool {
    return checkPublication(store, expected, null, context) == .confirmed;
}

/// Only a staged or acknowledged renewal may race idle admission. Expiry in
/// the native outcome journal can require a fresh admission nonce and head
/// before delivery. Each refresh also advances the local revision. Compare
/// the complete idle record, including the backend, executor and next command,
/// and use the revision delta only as a lower bound on these durable steps.
pub fn idleRenewalOf(a: A, prior: Record, current: Record) !bool {
    if (prior.phase != .idle or prior.pending != null or prior.recovery) return false;
    return renewalOf(a, prior, current, null);
}

// A renewal stages one request, then acknowledges it in one more source
// revision. A finishing command regains its exact FINISH with a fresh nonce
// and head. Compare the full record after accounting for only these changes.
fn renewalOf(a: A, prior: Record, current: Record, observed_expiry: ?u64) !bool {
    const advances = current.revision -| prior.revision;
    if (advances == 0) return false;
    var normalized = current;
    if (current.pending != null and current.pending.?.operation == .renew) {
        const renewal = current.pending.?.operation.renew;
        const previous_expiry = prior.registration.lease.expires_at_ms;
        const acknowledged_expiry = current.registration.lease.expires_at_ms;
        if (renewal.expected_expiry != acknowledged_expiry or renewal.expires_at_ms <= acknowledged_expiry) return false;
        if (acknowledged_expiry != previous_expiry) {
            // A slow admission read can span the stage and acknowledgement
            // of one renewal, then the staging of another. The pending
            // request must start at exactly the last acknowledged expiry.
            if (advances < 3 or acknowledged_expiry < previous_expiry) return false;
            normalized.registration.lease.expires_at_ms = previous_expiry;
        }
        if (observed_expiry) |expiry| {
            // During FINISH the native cut must prove either the exact
            // acknowledged renewal or the one still in the outbox.
            if (expiry != renewal.expires_at_ms and expiry != acknowledged_expiry) return false;
        }
    } else {
        if (advances < 2 or
            current.registration.lease.expires_at_ms <= prior.registration.lease.expires_at_ms) return false;
        if (observed_expiry) |expiry| if (current.registration.lease.expires_at_ms != expiry) return false;
        if ((current.pending == null) != (prior.pending == null)) return false;
        if (current.pending) |request| if (!std.meta.eql(request.operation, prior.pending.?.operation)) return false;
        normalized.registration.lease.expires_at_ms = prior.registration.lease.expires_at_ms;
    }
    normalized.pending = prior.pending;
    normalized.revision = prior.revision;
    return std.mem.eql(u8, &try digest(a, normalized), &try digest(a, prior));
}

fn replace(store: *transactions.DurableSessionStore, principal: []const u8, prior: Record, next_value: Record) !void {
    return replaceControlled(store, principal, prior, next_value, .{});
}

// A lost FINISH can leave the next command facing an EXECUTING owner.
// Keep part of the existing cleanup budget for a fresh journal cut and,
// only for the exact unchanged predecessor, a guarded redelivery.
fn finishCompareContext(context: RequestContext) RequestContext {
    var attempt = context.platformDeadline() catch return context;
    const deadline = attempt.deadline_ns orelse return context;
    const remaining = deadline -| @import("antfly_platform").time.monotonicNs();
    attempt.deadline_ns = deadline - @min(remaining / 3, 2 * std.time.ns_per_s);
    return attempt;
}

fn replaceControlled(store: *transactions.DurableSessionStore, principal: []const u8, prior: Record, next_value: Record, context: RequestContext) !void {
    var next = next_value;
    if (next.recovery) try next.retireTemporaryOwner();
    next.revision = std.math.add(u64, prior.revision, 1) catch return error.SqlProgramLimitExceeded;
    const edit: Change = .{ .replace = .{ .revision = prior.revision, .prior_digest = try digest(store.alloc, prior), .next = next } };
    const id = prior.registration.connection;
    const node = prior.registration.lease.node;
    const finishing = prior.phase == .executing and next.phase == .finishing;
    const attempt = if (finishing) finishCompareContext(context) else context;
    changeControlled(store, id, principal, node, edit, attempt) catch |err| {
        if (err != error.SessionWriteOutcomeUnknown and !(finishing and err == error.DeadlineExceeded)) return err;
        // These transitions only acknowledge control already visible in
        // the native scope. READY still requires a separate, single-use
        // TAKE. Never grant a permit by observing EXECUTING.
        if ((prior.phase == .registering or prior.phase == .finishing) and next.phase == .idle or
            prior.phase == .beginning and next.phase == .ready)
        {
            if (observedPublication(store, next, context)) return;
            return err;
        }
        if (!finishing) return err;
        switch (checkPublication(store, next, edit.replace.prior_digest, context)) {
            .confirmed => return,
            .unknown => return err,
            .unchanged => {
                // FINISH only. If the first proposal is still in flight, the
                // same revision and digest let only one copy replace EXECUTING.
                changeControlled(store, id, principal, node, edit, finishCompareContext(context)) catch {
                    if (!observedPublication(store, next, context)) return err;
                };
            },
        }
    };
}
/// Persist the exact session owner before publishing even an empty namespace.
/// The native source writer checks the logical connection and taken command
/// together, so generation change or a failed source write has no metadata effect.
pub fn markTemporaryOwner(store: *transactions.DurableSessionStore, owner: TemporaryOwner, fence: authority.scopes.CommandFence, database: []const u8, now_ms: u64, request: RequestContext) !void {
    try owner.validate();
    try fence.validate();
    const context = controlJournalContext(request);
    var prior = (try loadControlled(store, store.alloc, owner.connection_id, context)) orelse return error.SqlConnectionNotFound;
    defer prior.deinit();
    try changeControlled(store, owner.connection_id, prior.value.principal, owner.issuer_node_id, .{ .temporary_owner = .{ .owner = owner, .fence = fence, .database = database, .now_ms = now_ms } }, context);
}

pub fn create(store: *transactions.DurableSessionStore, principal: []const u8, registration: authority.scopes.Registration, actor: authority.prepared.Actor, instance: Id, head: u64, nonce: Id, now_ms: u64, previous_revision: u64) !void {
    return createControlled(store, principal, registration, actor, instance, head, nonce, now_ms, previous_revision, .{});
}

pub fn createControlled(store: *transactions.DurableSessionStore, principal: []const u8, registration: authority.scopes.Registration, actor: authority.prepared.Actor, instance: Id, head: u64, nonce: Id, now_ms: u64, previous_revision: u64, context: RequestContext) !void {
    var value: Record = .{ .revision = std.math.add(u64, previous_revision, 1) catch return error.SqlProgramLimitExceeded, .registration = registration, .actor = actor, .principal = principal, .instance = instance };
    value.pending = value.controlRequest(head, nonce, .{ .register = registration });
    changeControlled(store, registration.connection, principal, registration.lease.node, .{ .create = .{ .value = value, .now_ms = now_ms } }, context) catch |err| {
        // Registration binds both the new backend fence and the native
        // request nonce. An older occupant of this connection is not proof.
        if (err != error.SessionWriteOutcomeUnknown or !observedPublication(store, value, context)) return err;
    };
}
pub fn begin(store: *transactions.DurableSessionStore, principal: []const u8, prior: Record, instance: Id, command: authority.scopes.Command, body: [32]u8, head: u64, nonce: Id, now_ms: u64) !Ticket {
    try prior.validate(store.alloc);
    if (prior.pending != null or prior.temporary_retirement != null or prior.phase != .idle or prior.recovery or prior.registration.lease.expires_at_ms <= now_ms or command.sequence != prior.next_command) return error.SqlConnectionBusy;
    const ticket: Ticket = .{ .instance = instance, .command = command, .body = body };
    try ticket.validate();
    var next = prior;
    next.ticket = ticket;
    next.phase = .beginning;
    next.pending = next.controlRequest(head, nonce, .{ .begin = command });
    try replace(store, principal, prior, next);
    return ticket;
}
/// Observe the native idle scope and stage the next command in one local CAS.
/// This permits HTTP facade handoff without a separate adoption WAL commit.
/// An active/ready command is never reassigned, and the backend remains fixed.
pub fn beginObserved(store: *transactions.DurableSessionStore, a: A, principal: []const u8, prior: Record, instance: Id, command: authority.scopes.Command, body: [32]u8, nonce: Id, now_ms: u64, port: Port) !Ticket {
    try prior.validate(a);
    if (!store.supportsSharedMutations()) return error.SqlConnectionUnavailable;
    if (prior.phase != .idle or prior.pending != null or prior.recovery or prior.registration.lease.expires_at_ms <= now_ms or command.sequence != prior.next_command) return error.SqlConnectionBusy;
    const ticket: Ticket = .{ .instance = instance, .command = command, .body = body };
    try ticket.validate();
    var observed = try port.snapshotMode(a, prior, .admission);
    defer observed.deinit();
    // The replicated lock scope can retire before the API owner has drained
    // its local connection record. Report the authoritative closed state.
    const scope = observed.value.scope orelse return error.SqlConnectionNotFound;
    if (scope.state == .retired) return error.SqlConnectionNotFound;
    const owner = observed.value.owner orelse return error.InvalidSqlBackendResponse;
    if (scope.state != .active or scope.command != null or scope.releasing or scope.next_command != prior.next_command or
        owner.state != .active or owner.waiting != null or owner.job != null) return error.SqlConnectionBusy;
    if (scope.transaction) |transaction| if (transaction.decision != null) return error.SqlConnectionBusy;
    var next = prior;
    next.instance = instance;
    next.ticket = ticket;
    next.phase = .beginning;
    next.pending = next.controlRequest(observed.value.head, nonce, .{ .begin = command });
    next.revision = std.math.add(u64, prior.revision, 1) catch return error.SqlProgramLimitExceeded;
    const context = port.journalContext();
    changeControlled(store, prior.registration.connection, principal, prior.registration.lease.node, .{ .begin_observed = .{
        .revision = prior.revision,
        .prior_digest = try digest(a, prior),
        .next = next,
        .now_ms = now_ms,
        .native_transaction = if (scope.transaction) |transaction| transaction.id else null,
    } }, context) catch |err| {
        // A recovered reservation still has to reach READY and win its
        // one-shot TAKE. Never infer permission from an executing record.
        if (err != error.SessionWriteOutcomeUnknown or !observedPublication(store, next, context)) return err;
    };
    return ticket;
}
/// Persist execution-start before returning authority. Neither retrying this
/// call nor reopening the source store can issue a second permit.
pub fn take(store: *transactions.DurableSessionStore, principal: []const u8, prior: Record, instance: Id, ticket: Ticket, now_ms: u64) !authority.scopes.CommandFence {
    return takeForDelivery(store, principal, prior, instance, ticket, null, now_ms, .{});
}

pub fn takeForDelivery(store: *transactions.DurableSessionStore, principal: []const u8, prior: Record, instance: Id, ticket: Ticket, finish_nonce: ?Id, now_ms: u64, context: RequestContext) !authority.scopes.CommandFence {
    try prior.validate(store.alloc);
    try ticket.validate();
    if (finish_nonce) |nonce| if (zero(nonce)) return error.InvalidSqlConnection;
    if (!std.mem.eql(u8, &instance, &ticket.instance) or prior.registration.lease.expires_at_ms <= now_ms) return error.SqlConnectionBusy;
    try changeControlled(store, prior.registration.connection, principal, prior.registration.lease.node, .{ .take = .{ .revision = prior.revision, .prior_digest = try digest(store.alloc, prior), .ticket = ticket, .finish_nonce = finish_nonce } }, context);
    return prior.fence();
}
/// Cancellation before take cannot justify dropping an existing session's
/// locks. Persist a body-free begin/finish handoff instead of retiring it.
pub fn skipBeforeTake(store: *transactions.DurableSessionStore, principal: []const u8, prior: Record, instance: Id, ticket: Ticket, nonce: Id, context: RequestContext) !void {
    try prior.validate(store.alloc);
    if (!std.mem.eql(u8, &instance, &ticket.instance) or prior.recovery or !std.meta.eql(prior.ticket, @as(?Ticket, ticket)) or
        (prior.phase != .beginning and prior.phase != .ready)) return error.SqlConnectionBusy;
    var next = prior;
    next.body_skipped = true;
    if (prior.phase == .ready) {
        next.phase = .finishing;
        next.pending = if (prior.pending != null and prior.pending.?.operation == .renew) prior.pending else next.controlRequest(0, nonce, .{ .finish = ticket.command });
    }
    try replaceControlled(store, principal, prior, next, context);
}

pub fn finish(store: *transactions.DurableSessionStore, principal: []const u8, prior: Record, instance: Id, ticket: Ticket, head: u64, nonce: Id) !void {
    return finishControlled(store, principal, prior, instance, ticket, head, nonce, .{});
}

pub fn finishControlled(store: *transactions.DurableSessionStore, principal: []const u8, prior: Record, instance: Id, ticket: Ticket, head: u64, nonce: Id, context: RequestContext) !void {
    if (store.fail_command_finish_for_test.load(.acquire)) return error.InjectedSessionStoreFailure;
    try prior.validate(store.alloc);
    if (!std.mem.eql(u8, &instance, &ticket.instance) or (prior.pending != null and prior.control_effect == null and prior.pending.?.operation != .renew) or prior.phase != .executing or prior.recovery or !std.meta.eql(prior.ticket, @as(?Ticket, ticket))) return error.SqlConnectionBusy;
    var next = prior;
    next.phase = .finishing;
    // A renewal may already have escaped. Preserve its exact expiry proof
    // across cancellation; the worker drains it before the saved control.
    next.pending = if (prior.pending != null and prior.pending.?.operation == .renew) prior.pending else next.controlRequest(head, nonce, .{ .finish = ticket.command });
    try replaceControlled(store, principal, prior, next, context);
}
pub fn renew(store: *transactions.DurableSessionStore, principal: []const u8, prior: Record, instance: Id, expires_at_ms: u64, head: u64, nonce: Id, now_ms: u64) !void {
    return renewControlled(store, principal, prior, instance, expires_at_ms, head, nonce, now_ms, .{});
}

fn renewControlled(store: *transactions.DurableSessionStore, principal: []const u8, prior: Record, instance: Id, expires_at_ms: u64, head: u64, nonce: Id, now_ms: u64, context: RequestContext) !void {
    try prior.validate(store.alloc);
    // Replacing a control admission never replaces its immutable effect.
    // Its native receipt/job remains the authority after renewal completes.
    const replaceable = if (prior.pending) |pending| switch (pending.operation) {
        .effect => prior.control_effect != null,
        .step => prior.control_effect != null or prior.phase == .finishing,
        .finish, .cancel => prior.phase == .finishing,
        else => false,
    } else true;
    if (!replaceable or prior.recovery or (prior.phase != .idle and prior.phase != .ready and prior.phase != .executing and prior.phase != .finishing) or
        !std.mem.eql(u8, &prior.instance, &instance) or now_ms >= prior.registration.lease.expires_at_ms or expires_at_ms <= prior.registration.lease.expires_at_ms) return error.SqlConnectionBusy;
    var next = prior;
    next.pending = next.controlRequest(head, nonce, .{ .renew = .{ .expected_expiry = prior.registration.lease.expires_at_ms, .expires_at_ms = expires_at_ms, .observed_at_ms = now_ms } });
    try replaceControlled(store, principal, prior, next, context);
}

/// Local liveness is deliberately separate from durable native authority.
/// An admitted request without its exact taken command is not a heartbeat.
pub const Liveness = union(enum) {
    idle,
    command: authority.scopes.Command,
    control,

    fn permits(self: Liveness, prior: Record) bool {
        return switch (self) {
            .idle => prior.phase == .idle,
            .command => |command| prior.phase == .executing and prior.ticket != null and std.meta.eql(command, prior.ticket.?.command),
            .control => prior.phase == .finishing,
        };
    }
};

/// One observation and at most one delivery. Stage the exact renewal before
/// sending it; a lost reply or crash is resumed by advance, never by SQL replay.
/// Deliver in this quantum so a full directory sweep need not elapse between
/// staging a renewal and extending the native lease.
pub fn maintain(store: *transactions.DurableSessionStore, a: A, prior: Record, instance: Id, now_ms: u64, nonce: Id, port: Port, liveness: ?Liveness) !void {
    const eligible = liveness != null and liveness.?.permits(prior) and !prior.recovery and
        std.mem.eql(u8, &prior.instance, &instance) and prior.registration.lease.expires_at_ms > now_ms;
    const due = prior.registration.lease.expires_at_ms -| now_ms <= renew_before_ms;
    if (eligible and due and (prior.pending == null or prior.pending.?.operation != .renew)) {
        // A source CAS cannot revive an expired or fenced native owner. Observe
        // its incarnation and registration before retaining a new admission.
        var observed = try port.snapshot(a, prior);
        defer observed.deinit();
        const scope = observed.value.scope orelse return error.SqlConnectionNotFound;
        if (scope.state != .active or scope.registration.lease.expires_at_ms <= now_ms) {
            // Native fencing is authoritative even while the local expiry is
            // still in the future. Stop local SQL immediately; the next
            // quantum drains native retirement instead of retrying renewal.
            try requestRecovery(store, prior.principal, prior, port.journalContext());
            return;
        }
        const expires_at_ms = now_ms +| execution_lease_ms;
        try renewControlled(store, prior.principal, prior, instance, expires_at_ms, observed.value.head, nonce, now_ms, port.journalContext());
        const pending = prior.controlRequest(observed.value.head, nonce, .{ .renew = .{
            .expected_expiry = prior.registration.lease.expires_at_ms,
            .expires_at_ms = expires_at_ms,
            .observed_at_ms = now_ms,
        } });
        if (try port.deliver(a, pending) == null) try acknowledgeRenewal(store, a, prior.principal, prior.registration.connection, pending, port.journalContext());
        return;
    }
    try advance(store, a, prior.principal, prior, instance, now_ms, nonce, port);
}

/// An exact successful native receipt already proves this renewal. Publish
/// that proof locally without another native snapshot. Control/FINISH owners
/// retain their outbox and use the existing observation path to resume it.
fn acknowledgeRenewal(store: *transactions.DurableSessionStore, a: A, principal: []const u8, connection: [32]u8, request: authority.Request, context: RequestContext) !void {
    var owned = (try loadControlled(store, a, connection, context)) orelse return;
    defer owned.deinit();
    const prior = owned.value;
    if (prior.recovery or prior.control_effect != null or (prior.phase != .idle and prior.phase != .executing) or prior.pending == null or prior.pending.?.operation != .renew) return;
    if (!std.mem.eql(u8, principal, prior.principal) or !std.mem.eql(u8, &try authority.commandDigest(a, prior.pending.?), &try authority.commandDigest(a, request))) return;
    if (prior.registration.lease.expires_at_ms != request.operation.renew.expected_expiry) return error.InvalidSqlBackendResponse;
    var next = prior;
    next.registration.lease.expires_at_ms = request.operation.renew.expires_at_ms;
    next.pending = null;
    try replaceControlled(store, principal, prior, next, context);
}

fn sameRegistration(left: authority.scopes.Registration, right: authority.scopes.Registration) bool {
    var normalized = left;
    normalized.lease.expires_at_ms = right.lease.expires_at_ms;
    return std.meta.eql(normalized, right);
}

pub fn requestRecovery(store: *transactions.DurableSessionStore, principal: []const u8, prior: Record, context: RequestContext) !void {
    if (store.fail_command_recovery_once_for_test.swap(false, .acq_rel)) return error.InjectedSessionStoreFailure;
    try prior.validate(store.alloc);
    if (prior.recovery or prior.phase == .retired) return;
    var next = prior;
    next.recovery = true;
    try next.retireTemporaryOwner();
    try replaceControlled(store, principal, prior, next, context);
}

// Control owns its own compare. It cannot submit the caller's SQL.
fn controlJournalContext(request: RequestContext) RequestContext {
    var context = request;
    context.sql_completion = null;
    context.sql_completion_submission = null;
    return context;
}

pub const Port = struct {
    ptr: *anyopaque,
    call: *const fn (*anyopaque, A, Call) anyerror![]u8,
    journal_context: ?*const RequestContext = null,
    retire_temporary: ?*const fn (*anyopaque, A, Record) anyerror!TemporaryProgress = null,
    pub fn journalContext(self: Port) RequestContext {
        return controlJournalContext(if (self.journal_context) |source| source.* else .{});
    }
    pub fn snapshot(self: Port, a: A, value: Record) !std.json.Parsed(authority.Snapshot) {
        return self.snapshotMode(a, value, .strict);
    }
    const SnapshotMode = union(enum) { strict, admission, progress: *transactions.DurableSessionStore };

    fn snapshotMode(self: Port, a: A, value: Record, mode: SnapshotMode) !std.json.Parsed(authority.Snapshot) {
        const bytes = try self.call(self.ptr, a, .{ .sql_lock_read = .{ .incarnation = value.registration.lease.backend.incarnation, .standalone = value.registration.standalone, .actor = value.actor, .database = value.registration.lease.database, .backend = value.registration.lease.backend, .effect = value.control_effect } });
        defer a.free(bytes);
        if (bytes.len > max_bytes) return error.InvalidSqlBackendResponse;
        var parsed = try record_reader.parseFromSlice(authority.Snapshot, a, bytes, .{ .allocate = .alloc_always });
        errdefer parsed.deinit();
        if (!std.mem.eql(u8, &parsed.value.incarnation, &value.registration.lease.backend.incarnation) or parsed.value.standalone != value.registration.standalone or parsed.value.group != value.registration.group) return error.CatalogGenerationChanged;
        if (parsed.value.scope) |scope| {
            try scope.validate(.{ .home = .metadata, .group = value.registration.group, .incarnation = parsed.value.incarnation });
            if (!sameRegistration(scope.registration, value.registration)) return error.InvalidSqlBackendResponse;
            if (scope.registration.lease.expires_at_ms < value.registration.lease.expires_at_ms) return error.InvalidSqlBackendResponse;
            // Recovery is irreversible. A renewal that was already in flight
            // may win after its pending delivery was replaced by closure. Its
            // observed expiry changes no backend identity and cannot strand
            // the source's unconditional fence behind a stale local lease.
            const owner = parsed.value.owner orelse return error.InvalidSqlBackendResponse;
            try owner.validate(.{ .home = .metadata, .group = value.registration.group, .incarnation = parsed.value.incarnation });
            if (!std.meta.eql(owner.lease, scope.registration.lease)) return error.InvalidSqlBackendResponse;
        } else if (parsed.value.owner != null) return error.InvalidSqlBackendResponse;
        if (parsed.value.next_work != null) return error.InvalidSqlBackendResponse;
        if (parsed.value.scope) |scope| {
            if (scope.registration.lease.expires_at_ms != value.registration.lease.expires_at_ms and !value.recovery) {
                // A supervisor can renew between loading the source and
                // reading its native scope, including while the next request
                // assists FINISH. Only the matching renewal outbox proves
                // the new expiry. Discard every other stale cut and reload
                // the source before delivering any control. Identity and
                // backwards expiry mismatches above remain hard failures.
                if (mode == .admission) return error.SqlConnectionChanged;
                const pending = value.pending orelse return error.InvalidSqlBackendResponse;
                if (mode == .progress and value.phase == .finishing and pending.operation == .finish) {
                    // Upkeep may have renewed while the next request helped
                    // FINISH. Discard this cut only for a proven renewal of
                    // this exact command. The controller reloads before acting.
                    var current = (try loadControlled(mode.progress, a, value.registration.connection, self.journalContext())) orelse return error.InvalidSqlBackendResponse;
                    defer current.deinit();
                    if (try renewalOf(a, value, current.value, scope.registration.lease.expires_at_ms)) return error.SqlConnectionChanged;
                }
                if (pending.operation != .renew or scope.registration.lease.expires_at_ms != pending.operation.renew.expires_at_ms) return error.InvalidSqlBackendResponse;
            }
        }
        return parsed;
    }
    fn readOutcome(self: Port, a: A, input: Call) !?authority.outcomes.Outcome {
        const bytes = try self.call(self.ptr, a, input);
        defer a.free(bytes);
        if (bytes.len > authority.outcomes.max_record_bytes) return error.InvalidSqlBackendResponse;
        var parsed = try record_reader.parseFromSlice(?authority.outcomes.Outcome, a, bytes, .{});
        defer parsed.deinit();
        if (parsed.value) |outcome| switch (outcome) {
            .success => |result| try result.validate(),
            .pending => return error.CatalogPublicationProofPending,
            .rejected => {},
        };
        return parsed.value;
    }
    pub fn submit(self: Port, a: A, request: authority.Request) !authority.outcomes.Result {
        const outcome = try self.readOutcome(a, .{ .sql_lock_mutate = request }) orelse return error.MetadataMutationOutcomeUnknown;
        return outcome.result();
    }
    /// Observe the original PID reservation by nonce and full command digest.
    /// Unlike delivery, an absent receipt must never issue another mutation.
    pub fn notificationBindCommitted(self: Port, a: A, request: authority.Request) !bool {
        if (request.operation != .notification_bind) return error.InvalidCatalogMutation;
        const outcome = try self.readOutcome(a, .{ .sql_lock_outcome = request }) orelse return false;
        if (outcome != .success) return false;
        const result = outcome.success;
        return result.identity == null and result.removed == 0 and result.lock_effect == null and result.cascade_notice == null and !result.no_op;
    }
    fn deliverOutcome(self: Port, a: A, request: authority.Request) !authority.outcomes.Outcome {
        if (try self.readOutcome(a, .{ .sql_lock_outcome = request })) |outcome| return outcome;
        return try self.readOutcome(a, .{ .sql_lock_mutate = request }) orelse error.MetadataMutationOutcomeUnknown;
    }
    pub fn deliver(self: Port, a: A, request: authority.Request) !?authority.outcomes.Rejection {
        const found = try self.deliverOutcome(a, request);
        if (found == .rejected) return found.rejected;
        _ = try found.result();
        return null;
    }
};

/// One native observation, at most one exact control delivery, and one local
/// CAS. Control progress never returns permission to evaluate SQL. Another
/// instance may deliver immutable control but cannot take an execution permit.
/// Only expiry or explicit recovery requests fence before decision-gated
/// cleanup; a different local facade is not proof that its owner is dead.
fn advanceTemporary(store: *transactions.DurableSessionStore, a: A, principal: []const u8, prior: Record, port: Port) !void {
    const pending = prior.temporary_retirement orelse return error.InvalidSqlConnection;
    const retire = port.retire_temporary orelse return error.CatalogPublicationProofPending;
    var next = prior;
    switch (try retire(port.ptr, a, prior)) {
        .pending => return,
        .advanced => |progress| {
            if (!progress.owner.eql(pending.owner) or (pending.after != null and (progress.after == null or progress.after.? < pending.after.?))) return error.InvalidSqlConnection;
            if (std.meta.eql(progress, pending)) return;
            next.temporary_retirement = progress;
        },
        .complete => next.temporary_retirement = null,
    }
    try changeControlled(store, prior.registration.connection, principal, prior.registration.lease.node, .{ .temporary_progress = .{ .revision = prior.revision, .prior_digest = try digest(a, prior), .retirement = next.temporary_retirement } }, port.journalContext());
}

/// Both a retained outcome and the immediate mutation result carry the
/// ledger's receipt. Bind it to this exact effect before advancing the
/// outbox. A pending control has already installed a ledger job.
fn acceptControlReceipt(next: *Record, receipt: authority.scopes.ledger.Receipt, head: u64, nonce: Id) !void {
    const effect = next.control_effect orelse return error.InvalidSqlConnection;
    const command = next.ticket.?.command;
    try receipt.requireFor(.{ .home = .metadata, .group = next.registration.group, .incarnation = next.registration.lease.backend.incarnation }, effect);
    switch (receipt.outcome) {
        .pending => next.pending = next.controlRequest(head, nonce, .{ .step = .{ .command = command, .effect = effect } }),
        .completed => {
            next.control_effect = null;
            next.failure_control = null;
            next.pending = if (next.phase == .finishing) next.controlRequest(head, nonce, .{ .finish = command }) else null;
        },
        else => return error.InvalidSqlBackendResponse,
    }
}

/// Only after durable publication. Re-read the command record before every
/// step, including after an uncertain native reply or source comparison.
/// The SQL mutation and savepoint publication are never re-entered here.
pub fn advancePublishedControl(store: *transactions.DurableSessionStore, a: A, principal: []const u8, connection: [32]u8, instance: Id, ticket: Ticket, nonce: Id, port: Port) !bool {
    return stepPublishedControl(store, a, principal, connection, instance, ticket, nonce, port) catch |err| switch (err) {
        error.ReadUnavailable, error.CatalogRoutingSnapshotTimeout, error.MetadataMutationOutcomeUnknown, error.SessionWriteOutcomeUnknown, error.SqlConnectionChanged => false,
        else => err,
    };
}

fn stepPublishedControl(store: *transactions.DurableSessionStore, a: A, principal: []const u8, connection: [32]u8, instance: Id, ticket: Ticket, nonce: Id, port: Port) !bool {
    const context = port.journalContext();
    var current = (try loadControlled(store, a, connection, context)) orelse return error.SqlConnectionNotFound;
    defer current.deinit();
    const value = current.value;
    if (value.recovery or value.phase != .executing or !std.meta.eql(value.ticket, @as(?Ticket, ticket)) or
        !std.mem.eql(u8, &value.instance, &instance) or !std.mem.eql(u8, value.principal, principal)) return error.SqlConnectionBusy;
    if (value.control_effect == null) return true;
    const now_ms = @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms;
    const pending = value.pending orelse return error.InvalidSqlConnection;
    if (pending.operation != .renew and value.registration.lease.expires_at_ms > now_ms and value.registration.lease.expires_at_ms - now_ms <= renew_before_ms) {
        try renewControlled(store, principal, value, instance, now_ms +| execution_lease_ms, pending.admission.head, nonce, now_ms, context);
    } else {
        var acknowledged = false;
        try advanceOnce(store, a, principal, value, instance, now_ms, nonce, port, &acknowledged);
        return acknowledged;
    }
    return false;
}

pub fn advance(store: *transactions.DurableSessionStore, a: A, principal: []const u8, prior: Record, instance: Id, now_ms: u64, nonce: Id, port: Port) !void {
    return advanceOnce(store, a, principal, prior, instance, now_ms, nonce, port, null);
}

// A completed receipt and a successful compare against the original source
// revision prove the outbox was cleared. A lost compare reply still requires
// a fresh observation of the executing ticket on the next quantum.
fn persistControlReceipt(store: *transactions.DurableSessionStore, principal: []const u8, prior: Record, next: *Record, receipt: authority.scopes.ledger.Receipt, head: u64, nonce: Id, context: RequestContext, acknowledged: ?*bool) !void {
    try acceptControlReceipt(next, receipt, head, nonce);
    try replaceControlled(store, principal, prior, next.*, context);
    if (acknowledged) |complete| complete.* = next.phase == .executing and !next.recovery and next.control_effect == null and next.pending == null;
}

fn advanceOnce(store: *transactions.DurableSessionStore, a: A, principal: []const u8, prior: Record, instance: Id, now_ms: u64, nonce: Id, port: Port, acknowledged: ?*bool) !void {
    const context = port.journalContext();
    try context.ensureActive();
    try prior.validate(a);
    if (prior.phase == .retired) {
        if (prior.temporary_retirement != null) try advanceTemporary(store, a, principal, prior, port);
        return;
    }
    if (zero(instance) or zero(nonce)) return error.InvalidSqlConnection;
    var next = prior;
    next.recovery = prior.recovery or prior.registration.lease.expires_at_ms <= now_ms;
    if (next.recovery) try next.retireTemporaryOwner();
    // Live idle/executing commands need no metadata round trip per worker tick.
    if (!next.recovery and prior.pending == null and (prior.phase == .idle or prior.phase == .ready or prior.phase == .executing)) return;
    var observed = try port.snapshotMode(a, prior, .{ .progress = store });
    defer observed.deinit();
    const cut = observed.value;
    if (prior.temporary_retirement != null) {
        const ready = if (cut.scope) |scope|
            !next.recovery and scope.state == .active and scope.transaction == null and prior.phase == .finishing and prior.control_effect == null and prior.pending != null and prior.pending.?.operation == .finish
        else
            prior.phase == .retired;
        if (ready) return advanceTemporary(store, a, principal, prior, port);
    }
    if (cut.scope) |scope| {
        next.registration = scope.registration;
        next.recovery = prior.recovery or scope.registration.lease.expires_at_ms <= now_ms;
        if (scope.state == .retired) {
            next.phase = .retired;
            next.body_skipped = false;
            next.control_effect = null;
            next.failure_control = null;
            next.recovery = true;
            next.ticket = null;
            next.pending = null;
        } else if (scope.state == .fenced) {
            next.phase = .closing;
            next.control_effect = null;
            next.failure_control = null;
            next.recovery = true;
            // Each successful quantum gets a fresh admission; replaying an
            // earlier journal result must never count as another close step.
            if (prior.phase == .closing and prior.pending != null and !expired(prior.pending.?, cut.head)) if (try port.deliver(a, prior.pending.?)) |failure| {
                if (next.failure == null) next.failure = failure;
            };
            next.pending = next.controlRequest(cut.head, nonce, if (scope.transaction) |transaction| .{ .release = transaction } else .close_step);
        } else if (next.recovery) {
            next.phase = .fencing;
            next.control_effect = null;
            next.failure_control = null;
            if (prior.phase == .fencing and prior.pending != null and !expired(prior.pending.?, cut.head)) if (try port.deliver(a, prior.pending.?)) |failure| {
                if (next.failure == null) next.failure = failure;
            };
            next.pending = next.controlRequest(cut.head, nonce, .{ .fence = .close });
        } else if (prior.pending != null and prior.pending.?.operation == .renew) {
            if (scope.registration.lease.expires_at_ms == prior.pending.?.operation.renew.expires_at_ms) {
                next.pending = if (prior.control_effect) |effect| next.controlRequest(cut.head, nonce, .{ .effect = .{ .command = prior.ticket.?.command, .effect = effect } }) else if (prior.phase == .finishing) next.controlRequest(cut.head, nonce, .{ .finish = prior.ticket.?.command }) else null;
            } else if (expired(prior.pending.?, cut.head)) {
                next.pending = next.controlRequest(cut.head, nonce, prior.pending.?.operation);
            } else {
                if (try port.deliver(a, prior.pending.?)) |failure| {
                    next.failure = failure;
                    next.recovery = true;
                    try replaceControlled(store, principal, prior, next, context);
                } else if (prior.control_effect == null) try acknowledgeRenewal(store, a, principal, prior.registration.connection, prior.pending.?, context);
                return;
            }
        } else if (prior.control_effect) |effect| {
            if (!std.meta.eql(scope.command, @as(?authority.scopes.Command, prior.ticket.?.command))) return error.InvalidSqlBackendResponse;
            const owner = cut.owner orelse return error.InvalidSqlBackendResponse;
            if (cut.receipt) |receipt| {
                if (receipt.outcome == .completed) {
                    return persistControlReceipt(store, principal, prior, &next, receipt, cut.head, nonce, context, acknowledged);
                }
                try receipt.requireFor(.{ .home = .metadata, .group = prior.registration.group, .incarnation = cut.incarnation }, effect);
                if (receipt.outcome != .pending) return error.InvalidSqlBackendResponse;
            }
            if (owner.next_effect != effect.sequence or owner.waiting != null) return error.InvalidSqlBackendResponse;
            if (owner.job) |job| if (!std.meta.eql(job.effect, effect)) return error.InvalidSqlBackendResponse;
            const operation: @FieldType(authority.Request, "operation") = if (owner.job != null)
                .{ .step = .{ .command = prior.ticket.?.command, .effect = effect } }
            else
                .{ .effect = .{ .command = prior.ticket.?.command, .effect = effect } };
            if (std.meta.eql(prior.pending.?.operation, operation) and !expired(prior.pending.?, cut.head)) {
                const delivered = try port.deliverOutcome(a, prior.pending.?);
                if (delivered == .rejected) {
                    if (delivered.rejected != .CatalogPublicationProofPending) {
                        next.failure = delivered.rejected;
                        next.recovery = true;
                    }
                } else {
                    const proof = (try delivered.result()).lock_effect orelse return error.InvalidSqlBackendResponse;
                    if (proof.wait_resource != null) return error.InvalidSqlBackendResponse;
                    return persistControlReceipt(store, principal, prior, &next, proof.receipt, cut.head, nonce, context, acknowledged);
                }
            }
            next.pending = next.controlRequest(cut.head, nonce, operation);
        } else switch (prior.phase) {
            .registering => {
                next.phase = .idle;
                next.pending = null;
                next.next_command = scope.next_command;
            },
            .beginning => {
                if (!std.meta.eql(scope.command, @as(?authority.scopes.Command, prior.ticket.?.command))) {
                    if (expired(prior.pending.?, cut.head)) {
                        next.pending = next.controlRequest(cut.head, nonce, prior.pending.?.operation);
                        try replaceControlled(store, principal, prior, next, context);
                    } else if (try port.deliver(a, prior.pending.?)) |failure| {
                        next.failure = failure;
                        next.recovery = true;
                        try replaceControlled(store, principal, prior, next, context);
                    }
                    return;
                }
                next.phase = if (prior.body_skipped) .finishing else .ready;
                next.pending = if (prior.body_skipped) next.controlRequest(cut.head, nonce, .{ .finish = prior.ticket.?.command }) else null;
            },
            .finishing => {
                // A returned SQL body may still await an independent durable
                // decision. Do not complete its command and admit a new body
                // merely because no native decision has been installed yet.
                if (try uncertainConnection(store, a, prior.registration.connection, context)) return;
                if (!std.meta.eql(scope.completed, @as(?authority.scopes.Command, prior.ticket.?.command))) {
                    // A terminal SQL receipt can precede native lock cleanup.
                    // Deliver one decision-gated release quantum through this
                    // source's exact outbox, independently of the work scanner.
                    // The accepting writer validates the sealed decision; a
                    // finishing command must never fence away session grants.
                    if (scope.transaction) |transaction| if (transaction.decision != null) {
                        if (!std.meta.eql(scope.command, @as(?authority.scopes.Command, prior.ticket.?.command))) return error.InvalidSqlBackendResponse;
                        const operation: @FieldType(authority.Request, "operation") = .{ .release = transaction };
                        if (std.meta.eql(prior.pending.?.operation, operation) and !expired(prior.pending.?, cut.head)) {
                            if (try port.deliver(a, prior.pending.?)) |failure| {
                                if (failure != .CatalogPublicationProofPending) {
                                    next.failure = failure;
                                    next.recovery = true;
                                }
                            }
                        }
                        next.pending = next.controlRequest(cut.head, nonce, operation);
                        try replaceControlled(store, principal, prior, next, context);
                        return;
                    };
                    if (scope.releasing) return error.InvalidSqlBackendResponse;
                    if (!std.meta.eql(scope.command, @as(?authority.scopes.Command, prior.ticket.?.command))) return error.InvalidSqlBackendResponse;
                    // Completion owns abandoned effect cleanup, not SQL replay.
                    // Each observation stages/delivers at most one exact native
                    // waiter cancellation or bounded control quantum. Earlier
                    // session grants survive cancellation of this command.
                    const owner = cut.owner orelse return error.InvalidSqlBackendResponse;
                    const cleanup: ?@FieldType(authority.Request, "operation") = if (owner.waiting) |waiting|
                        .{ .cancel = .{ .command = prior.ticket.?.command, .effect = waiting } }
                    else if (owner.job) |job|
                        .{ .step = .{ .command = prior.ticket.?.command, .effect = job.effect } }
                    else
                        null;
                    if (cleanup) |operation| {
                        if (std.meta.eql(prior.pending.?.operation, operation) and !expired(prior.pending.?, cut.head)) {
                            if (try port.deliver(a, prior.pending.?)) |failure| {
                                if (failure != .CatalogPublicationProofPending) {
                                    next.failure = failure;
                                    next.recovery = true;
                                }
                            }
                        }
                        next.pending = next.controlRequest(cut.head, nonce, operation);
                        try replaceControlled(store, principal, prior, next, context);
                        return;
                    }
                    if (prior.pending.?.operation != .finish) {
                        next.pending = next.controlRequest(cut.head, nonce, .{ .finish = prior.ticket.?.command });
                        try replaceControlled(store, principal, prior, next, context);
                        return;
                    }
                    if (expired(prior.pending.?, cut.head)) {
                        next.pending = next.controlRequest(cut.head, nonce, prior.pending.?.operation);
                        try replaceControlled(store, principal, prior, next, context);
                    } else if (try port.deliver(a, prior.pending.?)) |failure| {
                        if (failure == .CatalogPublicationProofPending) {
                            // A busy result is retained under its original
                            // nonce. Retry only this idempotent control with a
                            // fresh admission after the next native observation.
                            next.pending = next.controlRequest(cut.head, nonce, prior.pending.?.operation);
                            try replaceControlled(store, principal, prior, next, context);
                            return;
                        }
                        next.failure = failure;
                        next.recovery = true;
                        try replaceControlled(store, principal, prior, next, context);
                    }
                    return;
                }
                next.phase = .idle;
                next.notification_generation = null;
                next.body_skipped = false;
                next.ticket = null;
                next.pending = null;
                next.next_command = scope.next_command;
            },
            else => return error.InvalidSqlConnection,
        }
    } else {
        if (prior.phase != .registering) return error.InvalidSqlBackendResponse;
        // Scope records are retained. Absence beyond the admission window
        // proves an old registration can no longer arrive and create one.
        if (expired(prior.pending.?, cut.head)) {
            // Other connections can advance the shared outcome window while
            // this live enrollment waits. Absence at this cut proves that
            // resubmitting the same registration cannot duplicate a scope.
            if (!next.recovery and std.mem.eql(u8, &instance, &prior.instance)) {
                next.pending = next.controlRequest(cut.head, nonce, .{ .register = prior.registration });
                return replaceControlled(store, principal, prior, next, context);
            }
            next.registration_absent = prior.registration.replaces != null;
            next.phase = .retired;
            next.recovery = true;
            next.pending = null;
        } else {
            if (try port.deliver(a, prior.pending.?)) |failure| {
                next.registration_absent = prior.registration.replaces != null;
                next.phase = .retired;
                next.recovery = true;
                next.failure = failure;
                next.pending = null;
            }
            if (next.recovery != prior.recovery or next.phase != prior.phase) try replaceControlled(store, principal, prior, next, context);
            return;
        }
    }
    try replaceControlled(store, principal, prior, next, context);
}

fn expired(request: authority.Request, head: u64) bool {
    return head >= request.admission.head and head - request.admission.head >= authority.outcomes.retained;
}

pub const WorkPage = struct { ids: [][32]u8, next_after: ?[32]u8 };
pub fn scanWork(store: *transactions.DurableSessionStore, a: A, after: ?[32]u8, limit: usize) !WorkPage {
    return scanPage(store, a, after, limit, null);
}

// The socket's issuer can outlive its local catalog assignment. Follow the
// current journal for hints only. advanceConnection reloads each record and
// checks the issuing node and execution instance before renewing anything.
pub fn scanUpkeep(store: *transactions.DurableSessionStore, a: A, after: ?[32]u8, limit: usize, context: RequestContext) !WorkPage {
    return scanPage(store, a, after, limit, context);
}

fn scanPage(store: anytype, a: A, after: ?[32]u8, limit: usize, issuer: ?RequestContext) !WorkPage {
    if (limit > 128) return error.SqlProgramLimitExceeded;
    var ids: std.ArrayListUnmanaged([32]u8) = .empty;
    errdefer ids.deinit(a);
    if (limit == 0) return .{ .ids = try ids.toOwnedSlice(a), .next_after = null };
    const Visitor = struct {
        a: A,
        ids: *@TypeOf(ids),
        limit: usize,
        fn run(raw: *anyopaque, address: []const u8, value: []const u8) anyerror!bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (address.len != work_prefix.len + 32 or value.len != 0) return error.InvalidSqlConnection;
            const id: [32]u8 = address[work_prefix.len..][0..32].*;
            try self.ids.append(self.a, id);
            return self.ids.items.len < self.limit;
        }
    };
    var visitor: Visitor = .{ .a = a, .ids = &ids, .limit = limit };
    const start = if (after) |id| key(work_prefix, id) else null;
    var interrupted = false;
    const bound: ?[]const u8 = if (start) |*address| address else null;
    const scan = if (issuer) |context|
        store.scanIssuerPrefix(context, work_prefix, bound, &visitor, Visitor.run)
    else
        store.scanPrefixFromWithContext(work_prefix, bound, &visitor, Visitor.run);
    scan catch |err| {
        // A remote cursor may cost one round trip per hint. Discarding a
        // partial page on its time limit can starve the same tail forever.
        // Only upkeep reloads every candidate under a fresh authority check.
        if (issuer == null or ids.items.len == 0) return err;
        switch (err) {
            error.SessionLeaseLost, error.DeadlineExceeded, error.Timeout => try issuer.?.cancellation.check(),
            else => return err,
        }
        interrupted = true;
    };
    const next_after = if (interrupted or ids.items.len == limit) ids.items[ids.items.len - 1] else null;
    return .{ .ids = try ids.toOwnedSlice(a), .next_after = next_after };
}

test "SQL command producer native failure control advances only from the exact rollback receipt" {
    const storage = @import("../../../metadata/storage/apply_store.zig");
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/rollback-receipt", .{tmp.sub_path});
    defer a.free(path);
    var metadata = try storage.ApplyStore.init(a, .{ .root_dir = path });
    defer metadata.deinit();
    var store = transactions.DurableSessionStore.init(a, &metadata.store);
    const connection: connections.Record = .{ .id = @splat('a'), .wire_epoch = @splat(1), .principal = "alice", .owner_node_id = 0, .expires_at_ms = 1000, .database = "main", .namespace = "public" };
    const transaction: Id = @splat(8);
    var prior: Record = .{
        .principal = connection.principal,
        .instance = @splat(1),
        .actor = .{ .session_user = .bootstrap, .credential = "" },
        .registration = .{ .connection = connection.id, .nonce = @splat(2), .standalone = true, .lease = .{ .backend = .{ .incarnation = @splat(3), .id = @splat(4), .fence = 1 }, .node = 0, .database = 1, .principal = try authority.principalDigest(a, .bootstrap), .expires_at_ms = 1000 } },
        .phase = .executing,
        .ticket = .{ .instance = @splat(1), .command = .{ .sequence = 1, .nonce = @splat(5), .executor = @splat(1) }, .body = @splat(6) },
        .failure_control = transaction,
    };
    const effect: authority.scopes.ledger.Effect = .{ .backend = prior.registration.lease.backend, .sequence = 1, .nonce = @splat(7), .action = .{ .control = .{ .rollback = .{ .transaction = transaction, .first_aborted = 0 } } } };
    prior.control_effect = effect;
    prior.pending = prior.controlRequest(0, @splat(9), .{ .effect = .{ .command = prior.ticket.?.command, .effect = effect } });
    {
        var writer = try metadata.store.beginWriteTxn();
        errdefer writer.abort();
        try connections.putTxn(&writer, a, connection);
        try putTxn(a, &writer, prior);
        try writer.commit();
    }
    const Ledger = struct {
        snapshot: authority.Snapshot,
        proof: authority.scopes.ledger.Receipt,
        submitted: ?authority.Request = null,
        submissions: usize = 0,
        fn call(ptr: *anyopaque, alloc: A, input: Call) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            switch (input) {
                .sql_lock_read => return std.json.Stringify.valueAlloc(alloc, self.snapshot, .{}),
                .sql_lock_outcome => |request| if (!std.meta.eql(self.submitted, @as(?authority.Request, request))) return alloc.dupe(u8, "null"),
                .sql_lock_mutate => |request| {
                    self.submissions += 1;
                    self.submitted = request;
                    if (self.submissions == 1) return error.MetadataMutationOutcomeUnknown;
                    try std.testing.expect(request.operation == .step);
                },
                else => return error.UnexpectedCall,
            }
            const outcome: authority.outcomes.Outcome = .{ .success = .{ .revision = 1, .identity = null, .removed = 0, .lock_effect = .{ .receipt = self.proof } } };
            return std.json.Stringify.valueAlloc(alloc, outcome, .{});
        }
    };
    var ledger: Ledger = .{
        .snapshot = .{
            .incarnation = effect.backend.incarnation,
            .standalone = true,
            .head = 0,
            .scope = .{ .registration = prior.registration, .command = prior.ticket.?.command, .transaction = .{ .id = transaction } },
            .owner = .{ .lease = prior.registration.lease },
            .next_work = null,
        },
        .proof = .{
            .sequence = effect.sequence,
            .nonce = effect.nonce,
            .digest = try effect.digest(.{ .home = .metadata, .group = prior.registration.group, .incarnation = effect.backend.incarnation }),
            .outcome = .pending,
        },
    };
    const port: Port = .{ .ptr = &ledger, .call = Ledger.call };
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, advance(&store, a, prior.principal, prior, prior.instance, 1, @splat(10), port));
    ledger.proof.nonce = @splat(12);
    try std.testing.expectError(error.LockEffectChanged, advance(&store, a, prior.principal, prior, prior.instance, 2, @splat(11), port));
    ledger.proof.nonce = effect.nonce;
    try advance(&store, a, prior.principal, prior, prior.instance, 3, @splat(13), port);
    try std.testing.expectEqual(@as(usize, 1), ledger.submissions);
    var pending = (try load(&store, a, connection.id)).?;
    defer pending.deinit();
    try std.testing.expect(pending.value.pending.?.operation == .step);
    try std.testing.expectEqual(transaction, pending.value.failure_control.?);
    ledger.snapshot.owner.?.job = .{ .effect = effect, .total = 0 };
    ledger.proof.outcome = .completed;
    try advance(&store, a, prior.principal, pending.value, prior.instance, 4, @splat(14), port);
    var done = (try load(&store, a, connection.id)).?;
    defer done.deinit();
    try std.testing.expectEqual(@as(usize, 2), ledger.submissions);
    try std.testing.expectEqual(prior.revision + 2, done.value.revision);
    try std.testing.expect(done.value.pending == null and done.value.control_effect == null and done.value.failure_control == null);
    try std.testing.expectEqualDeep(prior.ticket, done.value.ticket);
}

test "SQL command producer native upkeep resumes after a changed session cut" {
    const Mock = struct {
        failure: anyerror = error.SessionLeaseLost,
        empty: bool = false,
        fn scanIssuerPrefix(self: *@This(), context: RequestContext, prefix_bytes: []const u8, after: ?[]const u8, ctx: *anyopaque, visit: *const fn (*anyopaque, []const u8, []const u8) anyerror!bool) !void {
            try context.ensureActive();
            return self.scanPrefixFromWithContext(prefix_bytes, after, ctx, visit);
        }
        fn scanPrefixFromWithContext(self: *@This(), work_keys: []const u8, after: ?[]const u8, ctx: *anyopaque, visit: *const fn (*anyopaque, []const u8, []const u8) anyerror!bool) anyerror!void {
            try std.testing.expectEqualStrings(work_prefix, work_keys);
            const first = key(work_prefix, @splat(1));
            if (after) |address| {
                try std.testing.expectEqualSlices(u8, &first, address);
                _ = try visit(ctx, &key(work_prefix, @splat(2)), "");
                return;
            }
            if (!self.empty) _ = try visit(ctx, &first, "");
            return self.failure;
        }
    };
    var mock = Mock{};
    const a = std.testing.allocator;
    for ([_]anyerror{ error.SessionLeaseLost, error.DeadlineExceeded, error.Timeout }) |err| {
        mock = .{ .failure = err };
        const page = try scanPage(&mock, a, null, 128, .{});
        defer a.free(page.ids);
        try std.testing.expectEqual(@as(usize, 1), page.ids.len);
        try std.testing.expectEqual(@as([32]u8, @splat(1)), page.ids[0]);
        try std.testing.expectEqual(page.ids[0], page.next_after.?);
        const rest = try scanPage(&mock, a, page.next_after, 128, .{});
        defer a.free(rest.ids);
        try std.testing.expectEqual(@as(usize, 1), rest.ids.len);
        try std.testing.expectEqual(@as([32]u8, @splat(2)), rest.ids[0]);
        try std.testing.expect(rest.next_after == null);
        try std.testing.expectError(err, scanPage(&mock, a, null, 128, null));
        mock.empty = true;
        try std.testing.expectError(err, scanPage(&mock, a, null, 128, .{}));
    }
    for ([_]anyerror{ error.InvalidSqlConnection, error.Canceled, error.Forbidden }) |err| {
        mock = .{ .failure = err };
        try std.testing.expectError(err, scanPage(&mock, a, null, 128, .{}));
    }
}

/// Both standalone and routed metadata use the existing authenticated catalog
/// transport. It binds the frozen request body; this adapter never evaluates SQL.
/// Finish only an already persisted command. This grants no execution permit.
pub fn settleCompletion(server: *@import("antfly_source_root").antfly_sources.http_server.ApiHttpServer, a: A, context: @import("antfly_local_sources").api_operation.RequestContext, connection: [32]u8, principal: []const u8) !?std.json.Parsed(Record) {
    const store = server.txn_sessions.durable orelse return error.SqlConnectionUnavailable;
    var native: NativePort = .{ .server = server, .context = context };
    const instance = try server.sql_connection_admission.executionInstance(server.embedding_provider_runtime.io);
    for (0..16) |_| {
        try context.ensureActive();
        var source = (try loadControlled(store, a, connection, context)) orelse return null;
        if (!std.mem.eql(u8, source.value.principal, principal)) {
            source.deinit();
            return error.Forbidden;
        }
        if (source.value.phase != .finishing or source.value.recovery) return source;
        defer source.deinit();
        var nonce: [16]u8 = undefined;
        try server.embedding_provider_runtime.io.randomSecure(&nonce);
        // Resume only persisted completion control, never a SQL permit.
        advance(store, a, principal, source.value, instance, @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms, nonce, native.port()) catch |err| switch (err) {
            error.SqlConnectionChanged => {},
            else => return err,
        };
    }
    return error.SqlConnectionBusy;
}

pub const NativePort = struct {
    server: *@import("antfly_source_root").antfly_sources.http_server.ApiHttpServer,
    context: @import("antfly_local_sources").api_operation.RequestContext,
    pub fn port(self: *NativePort) Port {
        return .{ .ptr = self, .call = call, .journal_context = &self.context, .retire_temporary = retireTemporary };
    }
    fn retireTemporary(raw: *anyopaque, a: A, prior: Record) anyerror!TemporaryProgress {
        const self: *NativePort = @ptrCast(@alignCast(raw));
        return @import("../catalog/temporary_lifecycle.zig").advance(self.server, self.context, a, prior);
    }
    fn call(raw: *anyopaque, a: A, input: Call) anyerror![]u8 {
        const self: *NativePort = @ptrCast(@alignCast(raw));
        var context = self.context;
        context.setting_admin = true;
        // Scope control cannot start a public SQL completion. Only the SQL
        // execution path, after taking its permit, may publish that admission.
        context.sql_completion = null;
        context.sql_completion_submission = null;
        try context.ensureActive();
        if (input == .sql_lock_mutate) if (!try @import("data_locks.zig").beforeMetadataMutation(self.server, a, context, input.sql_lock_mutate)) return error.MetadataMutationOutcomeUnknown;
        return self.server.source.systemCatalog(a, context, input);
    }
};

/// One source owner per quantum. The caller retains an exclusive keyset cursor
/// and a time budget, so pending external decisions cannot starve other owners.
pub fn advanceWork(server: *@import("antfly_source_root").antfly_sources.http_server.ApiHttpServer, after: *?[32]u8) !bool {
    const store = server.txn_sessions.durable orelse return false;
    var arena = std.heap.ArenaAllocator.init(server.alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const page = try scanWork(store, a, after.*, 1);
    after.* = page.next_after;
    if (page.ids.len == 0) return false;
    try advanceConnection(server, a, page.ids[0], .none);
    return true;
}

/// Shutdown owns ingress and has joined requests before calling this drain.
/// Close only this live issuer's durable sources through the ordinary recovery
/// state machine; retained prepared decisions and unknown outcomes keep their
/// custody. No request body or connection owner is reconstructed here.
pub fn drainCurrentProcess(server: *@import("antfly_source_root").antfly_sources.http_server.ApiHttpServer, deadline: @import("../../../common/runtime_lifecycle.zig").ShutdownDeadline) !void {
    drainIssuer(server, deadline) catch |err| {
        if ((err == error.Canceled or err == error.DeadlineExceeded) and deadline.expired()) return error.SqlRelationRecoveryIncomplete;
        return err;
    };
}

fn drainIssuer(server: *@import("antfly_source_root").antfly_sources.http_server.ApiHttpServer, deadline: @import("../../../common/runtime_lifecycle.zig").ShutdownDeadline) !void {
    const store = server.txn_sessions.durable orelse return;
    const io = server.embedding_provider_runtime.io;
    const instance = try server.sql_connection_admission.executionInstance(io);
    const node = server.localSessionNodeId();
    const Cancel = struct {
        fn expired(raw: *const anyopaque) bool {
            const bound: *const @import("../../../common/runtime_lifecycle.zig").ShutdownDeadline = @ptrCast(@alignCast(raw));
            return bound.expired();
        }
    };
    // Share the shutdown deadline with the journal reads and compares.
    // A busy writer can hold the mutex long after the local scan finished.
    const context: RequestContext = .{
        .deadline_ns = deadline.deadline_ns,
        .deadline_io = if (deadline.io) |*clock| @import("antfly_runtime_abi").io_abi.Borrow.init(clock) else null,
        .cancellation = .{ .ptr = &deadline, .is_cancelled_fn = Cancel.expired },
    };
    var reported_failure = false;
    while (!deadline.expired()) {
        var pending = false;
        var after: ?[32]u8 = null;
        while (true) {
            // Exhausting the budget before the first page or between pages
            // cannot certify the unvisited suffix as free of pending sources.
            if (deadline.expired()) return error.SqlRelationRecoveryIncomplete;
            var arena = std.heap.ArenaAllocator.init(server.alloc);
            defer arena.deinit();
            const a = arena.allocator();
            const page = try scanWork(store, a, after, 128);
            for (page.ids) |id| {
                if (deadline.expired()) return error.SqlRelationRecoveryIncomplete;
                var retained = (try loadModeControlled(store, a, id, true, context)) orelse continue;
                defer retained.deinit();
                const prior = retained.value;
                if (prior.registration.lease.node != node or !std.mem.eql(u8, &prior.instance, &instance)) continue;
                if (prior.phase == .retired and prior.temporaryRetirementComplete()) continue;
                if (try canRetainHttpSession(server, store, a, prior, @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms, context)) continue;
                pending = true;
                requestRecovery(store, prior.principal, prior, context) catch |err| switch (err) {
                    error.SqlConnectionChanged => continue,
                    else => return err,
                };
                // A failed or ambiguous quantum never proves retirement. The
                // next pass reads its durable result before making progress.
                advanceConnectionWithContext(server, a, id, context) catch |err| {
                    if (comptime @import("builtin").mode == .debug) if (!reported_failure) {
                        reported_failure = true;
                        std.debug.print("native SQL shutdown scope cleanup deferred reason={s}\n", .{@errorName(err)});
                    };
                };
            }
            after = page.next_after;
            if (after == null) break;
        }
        if (!pending) return;
        io.sleep(.fromMilliseconds(1), .awake) catch return error.SqlRelationRecoveryIncomplete;
    }
    return error.SqlRelationRecoveryIncomplete;
}

fn canResumeHttpControl(prior: Record, now_ms: u64) bool {
    if (prior.recovery or prior.temporary_owner != null or prior.temporary_retirement != null or
        prior.registration.lease.expires_at_ms <= now_ms) return false;
    return switch (prior.phase) {
        .idle => prior.pending == null or prior.pending.?.operation == .renew,
        // The foreground has returned its execution permit. A replacement
        // facade can deliver the exact control receipt without evaluating SQL.
        .finishing => prior.control_effect == null and prior.pending != null and
            (prior.pending.?.operation == .finish or prior.pending.?.operation == .renew),
        else => false,
    };
}

fn isDurableIdleHttp(connection: connections.Record, now_ms: u64) bool {
    return connection.durable_http and connection.state == .idle and connection.expires_at_ms > now_ms;
}

/// A durable connection stays resumable with its transaction still open: the
/// transaction's row, table and advisory grants are durable, so a restarted
/// process adopts the connection rather than fencing it away. Only
/// `beginning` (mid native BEGIN) and `uncertain` (commit outcome undecided)
/// still force the source through fence and close.
fn isDurableResumableHttp(connection: connections.Record, now_ms: u64) bool {
    return connection.durable_http and (connection.state == .idle or connection.state == .active) and connection.expires_at_ms > now_ms;
}

fn canHandOffResumable(connection: connections.Record, prior: Record, now_ms: u64) bool {
    return isDurableResumableHttp(connection, now_ms) and canResumeHttpControl(prior, now_ms) and
        prior.phase == .idle and prior.pending == null;
}

/// Between commands, a connection's open transaction is renewable while its
/// session is bound to this connection and owner, undecided and not executing.
fn openTransactionResumable(store: *transactions.DurableSessionStore, registry: *transactions.SessionRegistry, a: A, connection: connections.Record, use: transactions.DurableSessionStore.SqlConnectionTransactionUse) !bool {
    const txn_id = connection.active_txn orelse return true;
    if (!try store.sqlConnectionTransactionOpen(connection, use)) return false;
    registry.validateSqlLease(a, txn_id, connection.owner_node_id) catch |err| switch (err) {
        error.SessionLeaseLost => return false,
        else => return err,
    };
    return true;
}

/// A native scope may hold only the connection's own undecided transaction.
fn scopeTransactionResumable(bound: ?authority.scopes.Transaction, active_txn: ?Id) bool {
    const scoped = bound orelse return true;
    const expected = active_txn orelse return false;
    return scoped.decision == null and std.mem.eql(u8, &scoped.id, &expected);
}

fn handOffRenewal(store: *transactions.DurableSessionStore, a: A, prior: Record, active_txn: ?Id, instance: Id, now_ms: u64, nonce: Id, port: Port) !void {
    var observed = try port.snapshot(a, prior);
    defer observed.deinit();
    const scope = observed.value.scope orelse return error.SqlConnectionNotFound;
    const owner = observed.value.owner orelse return error.InvalidSqlBackendResponse;
    if (scope.state != .active or scope.registration.lease.expires_at_ms <= now_ms or scope.releasing or scope.command != null or
        !scopeTransactionResumable(scope.transaction, active_txn) or
        owner.state != .active or owner.waiting != null or owner.job != null)
    {
        try requestRecovery(store, prior.principal, prior, port.journalContext());
        return;
    }
    try changeControlled(store, prior.registration.connection, prior.principal, prior.registration.lease.node, .{ .handoff_renewal = .{
        .revision = prior.revision,
        .active_txn = active_txn,
        .instance = instance,
        .now_ms = now_ms,
        .head = observed.value.head,
        .nonce = nonce,
    } }, port.journalContext());
    const pending = prior.controlRequest(observed.value.head, nonce, .{ .renew = .{
        .expected_expiry = prior.registration.lease.expires_at_ms,
        .expires_at_ms = now_ms +| execution_lease_ms,
        .observed_at_ms = now_ms,
    } });
    if (try port.deliver(a, pending) == null) try acknowledgeRenewal(store, a, prior.principal, prior.registration.connection, pending, port.journalContext());
}

fn canRetainHttpSession(server: *@import("antfly_source_root").antfly_sources.http_server.ApiHttpServer, store: *transactions.DurableSessionStore, a: A, prior: Record, now_ms: u64, context: RequestContext) !bool {
    if (!canResumeHttpControl(prior, now_ms)) return false;
    var connection = @import("connections.zig").loadControlled(store, a, prior.registration.connection, prior.principal, prior.registration.lease.node, now_ms, null, context) catch |err| switch (err) {
        error.SqlConnectionNotFound => return false,
        else => return err,
    };
    defer connection.deinit();
    return isDurableResumableHttp(connection.value, now_ms) and try openTransactionResumable(store, &server.txn_sessions, a, connection.value, .restart);
}

/// Only a still-live local connection can lend its existing TEMP capsule to
/// pending command control. Restart/retirement recovery deliberately stays on
/// its independent sealed/retirement authority and never recreates that Owner.
fn backgroundControlOwner(store: *transactions.DurableSessionStore, a: A, prior: Record, instance: Id, node: u64, now_ms: u64, context: RequestContext) !?TemporaryOwner {
    const retained = prior.temporary_owner orelse return null;
    if (prior.recovery or prior.registration.lease.expires_at_ms <= now_ms or
        prior.registration.lease.node != node or !std.mem.eql(u8, &prior.instance, &instance) or
        prior.pending == null or (prior.phase != .executing and prior.phase != .finishing) or
        (prior.phase == .executing and prior.control_effect == null)) return null;
    var current = @import("connections.zig").loadControlled(store, a, prior.registration.connection, prior.principal, node, now_ms, null, context) catch |err| switch (err) {
        error.SqlConnectionNotFound, error.SqlConnectionWrongOwner => return null,
        else => return err,
    };
    defer current.deinit();
    if (current.value.expires_at_ms <= now_ms or current.value.state == .beginning or current.value.state == .uncertain or current.value.wire_epoch == null or
        (!current.value.durable_http and !std.mem.eql(u8, &current.value.wire_epoch.?, &instance))) return null;
    const actual = try @import("../catalog/relation_lifetimes.zig").ownerFromConnection(current.value, instance, node);
    if (!actual.eql(retained)) return null;
    return actual;
}

/// The shared upkeep lane claims keys independently, then executes each owner
/// outside its cursor mutex. No request/credential storage is borrowed here.
pub fn advanceConnection(server: *@import("antfly_source_root").antfly_sources.http_server.ApiHttpServer, a: A, connection_id: [32]u8, cancellation: @import("antfly_local_sources").api_operation.CancellationToken) !void {
    return advanceConnectionWithContext(server, a, connection_id, .{
        .deadline_ns = @import("antfly_platform").time.monotonicNs() +| std.time.ns_per_s,
        .cancellation = cancellation,
    });
}

pub fn advanceConnectionWithContext(server: *@import("antfly_source_root").antfly_sources.http_server.ApiHttpServer, a: A, connection_id: [32]u8, context: RequestContext) !void {
    const store = server.txn_sessions.durable orelse return;
    // The index scan and record read can straddle legitimate retirement. Read
    // the record and its index membership together before calling it corrupt.
    var owned = (try loadModeControlled(store, a, connection_id, true, context)) orelse return;
    defer owned.deinit();
    const prior = owned.value;
    const io_for_signal = server.embedding_provider_runtime.io;
    const signal_command = if (prior.ticket) |ticket| if (server.sql_connection_admission.hasSignal(io_for_signal, .init(connection_id, prior.principal), ticket.command)) ticket.command else null else null;
    var signal_invalid = false;
    defer if (signal_command) |command| {
        if (signal_invalid) server.sql_connection_admission.publish(io_for_signal, .init(connection_id, prior.principal), command, null);
        if (loadControlled(store, a, connection_id, context)) |maybe| {
            if (maybe) |value| {
                var current = value;
                defer current.deinit();
                const live = !signal_invalid and current.value.phase == .executing and !current.value.recovery and current.value.ticket != null and std.meta.eql(current.value.ticket.?.command, command);
                server.sql_connection_admission.publish(io_for_signal, .init(connection_id, prior.principal), command, if (live) current.value.registration.lease.expires_at_ms else null);
            } else server.sql_connection_admission.publish(io_for_signal, .init(connection_id, prior.principal), command, null);
        } else |_| {}
    };
    // A shared physical session store does not confer another issuer's source
    // ownership. A different facade also isn't evidence of process death.
    if (prior.registration.lease.node != server.localSessionNodeId()) return;
    if (prior.recovery) {
        // This durable owner cannot admit another body. Discard unsealed local
        // staging independently of the request; sealed decisions remain owned
        // by the existing coordinator. Failed I/O retries on a later quantum.
        var connection = @import("connections.zig").loadControlled(store, a, connection_id, prior.principal, prior.registration.lease.node, 0, null, context) catch |err| switch (err) {
            error.SqlConnectionNotFound => null,
            else => return err,
        };
        defer if (connection) |*value| value.deinit();
        if (connection) |value| {
            if (value.value.active_txn) |id| _ = server.txn_sessions.removeBeforeExecution(server.alloc, id);
        }
    }
    const time = @import("antfly_platform").time;
    if (prior.phase == .finishing and try uncertainConnection(store, a, prior.registration.connection, context)) {
        var reconciled = try @import("connections.zig").loadReconciled(store, &server.txn_sessions, a, prior.registration.connection, prior.principal, prior.registration.lease.node, time.realtimeNs() / std.time.ns_per_ms);
        reconciled.deinit();
    }
    const io = server.embedding_provider_runtime.io;
    const instance = try server.sql_connection_admission.executionInstance(io);
    var nonce: Id = undefined;
    try io.randomSecure(&nonce);
    var native: NativePort = .{ .server = server, .context = context };
    const now_ms = time.realtimeNs() / std.time.ns_per_ms;
    native.context.sql_relation_owner = try backgroundControlOwner(store, a, prior, instance, server.localSessionNodeId(), now_ms, context);
    const due = prior.registration.lease.expires_at_ms > now_ms and prior.registration.lease.expires_at_ms - now_ms <= renew_before_ms;
    if (!prior.recovery and (due or !std.mem.eql(u8, &prior.instance, &instance))) {
        var connection = @import("connections.zig").loadControlled(store, a, connection_id, prior.principal, prior.registration.lease.node, 0, null, context) catch |err| switch (err) {
            error.SqlConnectionNotFound => null,
            else => return err,
        };
        defer if (connection) |*value| value.deinit();
        if (connection) |value| if (value.value.wire_epoch) |epoch| {
            const process = if (value.value.durable_http) prior.instance else epoch;
            if (!std.mem.eql(u8, &process, &instance)) {
                if (isDurableResumableHttp(value.value, now_ms) and canResumeHttpControl(prior, now_ms)) {
                    if (prior.pending != null) {
                        // Replay only the recorded control. It cannot evaluate SQL.
                        try advance(store, a, prior.principal, prior, instance, now_ms, nonce, native.port());
                        return;
                    }
                    // An idle source needs no transaction read until an
                    // actual renewal or foreground command claims it.
                    if (!due) return;
                    if (try openTransactionResumable(store, &server.txn_sessions, a, value.value, .restart)) {
                        try handOffRenewal(store, a, prior, value.value.active_txn, instance, now_ms, nonce, native.port());
                        return;
                    }
                }
                try requestRecovery(store, prior.principal, prior, native.port().journalContext());
                return;
            }
            if (!value.value.durable_http and prior.phase == .idle) try @import("connections.zig").keepWireAliveControlled(store, a, connection_id, prior.principal, prior.registration.lease.node, instance, now_ms, server.cfg.session_ttl_ns, native.port().journalContext());
        };
    }
    const live: ?Liveness = if (!due or !std.mem.eql(u8, &prior.instance, &instance) or prior.recovery or (prior.pending != null and prior.pending.?.operation == .renew)) null else switch (prior.phase) {
        .executing => if (try server.sql_connection_admission.executing(io, .init(prior.registration.connection, prior.principal), prior.ticket.?.command)) .{ .command = prior.ticket.?.command } else null,
        .finishing => .control,
        .idle => blk: {
            var connection = @import("connections.zig").loadControlled(store, a, prior.registration.connection, prior.principal, prior.registration.lease.node, now_ms, null, context) catch |err| switch (err) {
                error.SqlConnectionNotFound => break :blk null,
                else => return err,
            };
            defer connection.deinit();
            break :blk if (try openTransactionResumable(store, &server.txn_sessions, a, connection.value, .local)) .idle else null;
        },
        else => null,
    };
    maintain(store, a, prior, instance, now_ms, nonce, native.port(), live) catch |err| {
        signal_invalid = switch (err) {
            error.CatalogGenerationChanged, error.Forbidden, error.InvalidSqlBackendResponse, error.SqlConnectionNotFound => true,
            else => false,
        };
        return err;
    };
    return;
}

test "SQL command producer native outbox aborts every staged write before WAL publication" {
    const native = @import("../../../metadata/storage/apply_store.zig");
    const DocStore = @import("antfly_local_sources").storage_docstore.DocStore;
    const Fault = struct {
        txn: *DocStore.Txn,
        remaining: usize,
        pub fn put(self: *@This(), address: []const u8, bytes: []const u8) !void {
            if (self.remaining == 0) return error.InjectedStorageFailure;
            self.remaining -= 1;
            try self.txn.put(address, bytes);
        }
        pub fn delete(self: *@This(), address: []const u8) !void {
            if (self.remaining == 0) return error.InjectedStorageFailure;
            self.remaining -= 1;
            try self.txn.delete(address);
        }
    };
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/source-outbox-abort", .{tmp.sub_path});
    defer a.free(path);
    const connection: [32]u8 = @splat('a');
    const baseline: Record = .{
        .principal = "alice",
        .instance = @splat(1),
        .actor = .{ .session_user = .bootstrap, .credential = "" },
        .registration = .{ .connection = connection, .nonce = @splat(2), .standalone = true, .lease = .{ .backend = .{ .incarnation = @splat(3), .id = @splat(4), .fence = 1 }, .node = 0, .database = 1, .principal = try authority.principalDigest(a, .bootstrap), .expires_at_ms = 1000 } },
        .phase = .ready,
        .ticket = .{ .instance = @splat(1), .command = .{ .sequence = 1, .nonce = @splat(5), .executor = @splat(6) }, .body = @splat(7) },
    };
    {
        var metadata = try native.ApplyStore.init(a, .{ .root_dir = path });
        defer metadata.deinit();
        var txn = try metadata.store.beginWriteTxn();
        errdefer txn.abort();
        try putTxn(a, &txn, baseline);
        try txn.commit();
    }
    const Target = enum { executing, retired, erased };
    for ([_]Target{ .executing, .retired, .erased }) |target| for (0..2) |cut| {
        {
            var metadata = try native.ApplyStore.init(a, .{ .root_dir = path });
            defer metadata.deinit();
            var txn = try metadata.store.beginWriteTxn();
            var fault: Fault = .{ .txn = &txn, .remaining = cut };
            var next = baseline;
            next.phase = if (target == .executing) .executing else .retired;
            next.revision += 1;
            if (target != .executing) {
                next.ticket = null;
                next.recovery = true;
            }
            const result = if (target == .erased) eraseTxn(&fault, connection) else putTxn(a, &fault, next);
            txn.abort();
            try std.testing.expectError(error.InjectedStorageFailure, result);
        }
        // Abort means no permit or retirement can escape into the WAL, even
        // when the record write succeeded before the work-index write failed.
        var reopened = try native.ApplyStore.init(a, .{ .root_dir = path });
        defer reopened.deinit();
        var txn = try reopened.store.beginReadTxn();
        defer txn.abort();
        var found = (try readTxn(a, &txn, connection)).?;
        defer found.deinit();
        try std.testing.expectEqualStrings(try std.json.Stringify.valueAlloc(found.arena.allocator(), baseline, .{}), try std.json.Stringify.valueAlloc(found.arena.allocator(), found.value, .{}));
        try std.testing.expectEqualStrings("", try txn.get(&key(work_prefix, connection)));
    };
}

test "SQL command producer native lost BEGIN and FINISH replies require the exact control record and work marker" {
    const a = std.testing.allocator;
    var backend = @import("antfly_local_sources").storage_mem_backend.Backend.init(a, .{});
    defer backend.close();
    var runtime = try backend.runtimeStore(a, .{ .name = "publication-receipt" });
    defer runtime.deinit();
    var store = transactions.DurableSessionStore.initRuntime(a, &runtime);
    const ticket: Ticket = .{ .instance = @splat(1), .command = .{ .sequence = 1, .nonce = @splat(5), .executor = @splat(1) }, .body = @splat(6) };
    for ([_]Phase{ .beginning, .finishing }) |phase| {
        var record: Record = .{
            .principal = "alice",
            .instance = ticket.instance,
            .actor = .{ .session_user = .bootstrap, .credential = "" },
            .registration = .{ .connection = @splat('a'), .nonce = @splat(2), .standalone = true, .lease = .{ .backend = .{ .incarnation = @splat(3), .id = @splat(4), .fence = 1 }, .node = 0, .database = 1, .principal = try authority.principalDigest(a, .bootstrap), .expires_at_ms = 1000 } },
            .phase = phase,
            .ticket = ticket,
        };
        record.pending = record.controlRequest(0, @splat(7), if (phase == .beginning) .{ .begin = ticket.command } else .{ .finish = ticket.command });
        {
            var writer = try runtime.beginWrite();
            errdefer writer.abort();
            try putTxn(a, &writer, record);
            try writer.commit();
        }
        try std.testing.expect(observedPublication(&store, record, .{}));
        try std.testing.expect(!observedPublication(&store, record, .{ .deadline_ns = 1 }));
        var other = record;
        other.ticket.?.body[0] ^= 1;
        try std.testing.expect(!observedPublication(&store, other, .{}));
        other = record;
        other.registration.nonce[0] ^= 1;
        try std.testing.expect(!observedPublication(&store, other, .{}));
        other = record;
        other.pending.?.admission.nonce[0] ^= 1;
        try std.testing.expect(!observedPublication(&store, other, .{}));
        other = record;
        other.revision += 1;
        try std.testing.expect(!observedPublication(&store, other, .{}));
        other = record;
        other.phase = .executing;
        other.pending = null;
        try std.testing.expect(!observedPublication(&store, other, .{}));
        {
            var writer = try runtime.beginWrite();
            errdefer writer.abort();
            try writer.delete(&key(work_prefix, record.registration.connection));
            try writer.commit();
        }
        try std.testing.expect(!observedPublication(&store, record, .{}));
    }
}

test "SQL command producer native begin observation cannot erase TEMP namespace cleanup ownership" {
    const native = @import("../../../metadata/storage/apply_store.zig");
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/source-owned-begin", .{tmp.sub_path});
    defer a.free(path);
    var metadata = try native.ApplyStore.init(a, .{ .root_dir = path });
    defer metadata.deinit();
    const connection: connections.Record = .{ .id = @splat('a'), .wire_epoch = @splat(1), .principal = "alice", .owner_node_id = 0, .expires_at_ms = 1000, .database = "main", .namespace = "public" };
    var store = transactions.DurableSessionStore.init(a, &metadata.store);
    const owner = try @import("../catalog/relation_lifetimes.zig").ownerFromConnection(connection, @splat(1), 0);
    const baseline: Record = .{
        .principal = "alice",
        .instance = @splat(1),
        .actor = .{ .session_user = .bootstrap, .credential = "" },
        .registration = .{ .connection = connection.id, .nonce = @splat(2), .standalone = true, .lease = .{ .backend = .{ .incarnation = @splat(3), .id = @splat(4), .fence = 1 }, .node = 0, .database = 1, .principal = try authority.principalDigest(a, .bootstrap), .expires_at_ms = 1000 } },
        .phase = .idle,
        .temporary_owner = owner,
    };
    var write = try metadata.store.beginWriteTxn();
    defer write.abort();
    try connections.putTxn(&write, a, connection);
    try putTxn(a, &write, baseline);
    var next = baseline;
    next.phase = .beginning;
    next.revision += 1;
    next.ticket = .{ .instance = baseline.instance, .command = .{ .sequence = 1, .nonce = @splat(5), .executor = @splat(6) }, .body = @splat(7) };
    next.pending = next.controlRequest(0, @splat(8), .{ .begin = next.ticket.?.command });
    next.temporary_owner = null;
    try std.testing.expectError(error.InvalidSqlConnection, changeTxn(&store, &write, connection.id, "alice", 0, .{ .begin_observed = .{ .revision = baseline.revision, .prior_digest = try digest(a, baseline), .next = next, .now_ms = 2, .native_transaction = null } }));
    next.temporary_owner = owner;
    try changeTxn(&store, &write, connection.id, "alice", 0, .{ .begin_observed = .{ .revision = baseline.revision, .prior_digest = try digest(a, baseline), .next = next, .now_ms = 2, .native_transaction = null } });
    var retained = (try readTxn(a, &write, connection.id)).?;
    defer retained.deinit();
    try std.testing.expect(retained.value.temporary_owner.?.eql(owner));
    try std.testing.expectEqual(Phase.beginning, retained.value.phase);
}

test "SQL command producer native restarted process adopts a durable connection with its open transaction" {
    const native = @import("../../../metadata/storage/apply_store.zig");
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/source-open-transaction-handoff", .{tmp.sub_path});
    defer a.free(path);
    var metadata = try native.ApplyStore.init(a, .{ .root_dir = path });
    defer metadata.deinit();
    const open_txn: Id = @splat(9);
    const missing_txn: Id = @splat(12);
    const connection: connections.Record = .{ .id = @splat('a'), .wire_epoch = @splat(1), .principal = "alice", .owner_node_id = 0, .expires_at_ms = 1000, .database = "main", .namespace = "public", .durable_http = true, .state = .active, .active_txn = open_txn };
    var store = transactions.DurableSessionStore.init(a, &metadata.store);
    var registry = transactions.SessionRegistry.init(&store);
    defer registry.deinit(a);
    {
        var write = try metadata.store.beginWriteTxn();
        errdefer write.abort();
        var beginning = connection;
        beginning.state = .beginning;
        try connections.putTxn(&write, a, beginning);
        try write.commit();
    }
    _ = try registry.beginForPrincipalWithSettingsAndId(a, .{ .sql = .{ .database = "main", .namespace = "public", .isolation = .read_committed, .mode = .read_write } }, 0, "alice", &.{}, connection.id, open_txn);
    const baseline: Record = .{
        .principal = "alice",
        .instance = @splat(1),
        .actor = .{ .session_user = .bootstrap, .credential = "" },
        .registration = .{ .connection = connection.id, .nonce = @splat(2), .standalone = true, .lease = .{ .backend = .{ .incarnation = @splat(3), .id = @splat(4), .fence = 1 }, .node = 0, .database = 1, .principal = try authority.principalDigest(a, .bootstrap), .expires_at_ms = 1000 } },
        .phase = .idle,
    };
    var next = baseline;
    next.instance = @splat(11);
    next.phase = .beginning;
    next.revision += 1;
    next.ticket = .{ .instance = next.instance, .command = .{ .sequence = 1, .nonce = @splat(5), .executor = @splat(6) }, .body = @splat(7) };
    next.pending = next.controlRequest(0, @splat(8), .{ .begin = next.ticket.?.command });
    const Case = struct { state: connections.State, native: ?Id, active: Id = open_txn, adopted: bool };
    for ([_]Case{
        // The native scope holds nothing yet, or exactly the open transaction.
        .{ .state = .active, .native = null, .adopted = true },
        .{ .state = .active, .native = open_txn, .adopted = true },
        // A scope bound to another transaction is not this connection's.
        .{ .state = .active, .native = @splat(10), .adopted = false },
        .{ .state = .active, .native = missing_txn, .active = missing_txn, .adopted = false },
        // Mid-BEGIN or an undecided commit still goes through recovery.
        .{ .state = .uncertain, .native = open_txn, .adopted = false },
    }) |case| {
        var write = try metadata.store.beginWriteTxn();
        defer write.abort();
        var live = connection;
        live.state = case.state;
        live.active_txn = case.active;
        try connections.putTxn(&write, a, live);
        try putTxn(a, &write, baseline);
        const observed = changeTxn(&store, &write, connection.id, "alice", 0, .{ .begin_observed = .{ .revision = baseline.revision, .prior_digest = try digest(a, baseline), .next = next, .now_ms = 2, .native_transaction = case.native } });
        if (case.adopted) {
            try observed;
            var retained = (try readTxn(a, &write, connection.id)).?;
            defer retained.deinit();
            try std.testing.expectEqual(Phase.beginning, retained.value.phase);
            try std.testing.expectEqualSlices(u8, &next.instance, &retained.value.instance);
        } else if (case.state == .active) {
            try std.testing.expectError(error.SqlConnectionNotFound, observed);
        } else try std.testing.expectError(error.SqlConnectionBusy, observed);
    }
    {
        var write = try metadata.store.beginWriteTxn();
        defer write.abort();
        try connections.putTxn(&write, a, connection);
        try putTxn(a, &write, baseline);
        var renewal: Change = .{ .handoff_renewal = .{ .revision = baseline.revision, .active_txn = missing_txn, .instance = next.instance, .now_ms = 2, .head = 0, .nonce = @splat(13) } };
        try std.testing.expectError(error.SqlConnectionChanged, changeTxn(&store, &write, connection.id, "alice", 0, renewal));
        renewal.handoff_renewal.active_txn = open_txn;
        try changeTxn(&store, &write, connection.id, "alice", 0, renewal);
        var retained = (try readTxn(a, &write, connection.id)).?;
        defer retained.deinit();
        try std.testing.expectEqual(next.instance, retained.value.instance);
        try std.testing.expect(retained.value.pending.?.operation == .renew);
    }
}

test "SQL relation lifetime background pending controls rejoin only the current live TEMP owner" {
    const storage = @import("../../../metadata/storage/apply_store.zig");
    const lifetimes = @import("../catalog/relation_lifetimes.zig");
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/background-control-owner", .{tmp.sub_path});
    defer a.free(path);
    var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
    defer metadata.deinit();
    var store = transactions.DurableSessionStore.init(a, &metadata.store);
    const connection: connections.Record = .{ .id = @splat('a'), .wire_epoch = @splat(1), .principal = "alice", .owner_node_id = 0, .expires_at_ms = 1000, .database = "main", .namespace = "public" };
    const owner = try lifetimes.ownerFromConnection(connection, @splat(1), 0);
    var prior: Record = .{
        .principal = "alice",
        .instance = @splat(1),
        .actor = .{ .session_user = .bootstrap, .credential = "" },
        .registration = .{ .connection = connection.id, .nonce = @splat(2), .standalone = true, .lease = .{ .backend = .{ .incarnation = @splat(3), .id = @splat(4), .fence = 1 }, .node = 0, .database = 1, .principal = try authority.principalDigest(a, .bootstrap), .expires_at_ms = 1000 } },
        .phase = .executing,
        .temporary_owner = owner,
        .ticket = .{ .instance = @splat(1), .command = .{ .sequence = 1, .nonce = @splat(5), .executor = @splat(1) }, .body = @splat(6) },
    };
    {
        var writer = try metadata.store.beginWriteTxn();
        defer writer.abort();
        const txid: Id = @splat(8);
        var attached = connection;
        attached.state = .active;
        attached.active_txn = txid;
        try connections.putTxn(&writer, a, attached);
        try putTxn(a, &writer, prior);
        const fence = prior.fence();
        try requireTransactionCommandTxn(a, &writer, attached.id, txid, "alice", 0, &fence, 2);
        try std.testing.expectError(error.SqlTransactionNotActive, requireTransactionCommandTxn(a, &writer, attached.id, @splat(9), "alice", 0, &fence, 2));
        try std.testing.expectError(error.SqlConnectionWrongOwner, requireTransactionCommandTxn(a, &writer, attached.id, txid, "alice", 1, &fence, 2));
        try std.testing.expectError(error.SqlConnectionBusy, requireTransactionCommandTxn(a, &writer, attached.id, txid, "alice", 0, &fence, 1000));
    }
    const effect: authority.scopes.ledger.Effect = .{ .backend = prior.registration.lease.backend, .sequence = 1, .nonce = @splat(7), .action = .{ .control = .{ .rollback = .{ .transaction = @splat(8), .first_aborted = 1 } } } };
    prior.control_effect = effect;
    prior.pending = prior.controlRequest(0, @splat(9), .{ .effect = .{ .command = prior.ticket.?.command, .effect = effect } });
    {
        var writer = try metadata.store.beginWriteTxn();
        errdefer writer.abort();
        try connections.putTxn(&writer, a, connection);
        try putTxn(a, &writer, prior);
        try writer.commit();
    }
    try std.testing.expect(prior.requiresWork());
    try std.testing.expectError(error.DeadlineExceeded, loadModeControlled(&store, a, connection.id, true, .{ .deadline_ns = 1 }));
    var stored = (try loadModeControlled(&store, a, connection.id, true, .{})).?;
    defer stored.deinit();
    try std.testing.expect((try backgroundControlOwner(&store, a, stored.value, @splat(1), 0, 2, .{})).?.eql(owner));
    try std.testing.expect(try backgroundControlOwner(&store, a, stored.value, @splat(2), 0, 2, .{}) == null);
    try std.testing.expect(try backgroundControlOwner(&store, a, stored.value, @splat(1), 9, 2, .{}) == null);
    try std.testing.expect(try backgroundControlOwner(&store, a, stored.value, @splat(1), 0, 1000, .{}) == null);
    var refused = stored.value;
    refused.principal = "mallory";
    try std.testing.expect(try backgroundControlOwner(&store, a, refused, @splat(1), 0, 2, .{}) == null);
    refused = stored.value;
    refused.recovery = true;
    try std.testing.expect(try backgroundControlOwner(&store, a, refused, @splat(1), 0, 2, .{}) == null);
    refused = stored.value;
    refused.control_effect = null;
    try std.testing.expect(try backgroundControlOwner(&store, a, refused, @splat(1), 0, 2, .{}) == null);
    // A valid logical successor cannot donate its new generation to old work.
    var next = connection;
    next.generation += 1;
    {
        var writer = try metadata.store.beginWriteTxn();
        errdefer writer.abort();
        try connections.putTxn(&writer, a, next);
        try writer.commit();
    }
    try std.testing.expect(try backgroundControlOwner(&store, a, stored.value, @splat(1), 0, 2, .{}) == null);
    next = connection;
    next.wire_epoch = @splat(2);
    {
        var writer = try metadata.store.beginWriteTxn();
        errdefer writer.abort();
        try connections.putTxn(&writer, a, next);
        try writer.commit();
    }
    try std.testing.expect(try backgroundControlOwner(&store, a, stored.value, @splat(1), 0, 2, .{}) == null);
}
