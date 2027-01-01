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

//! Shared ingress command ownership. Control can resume; an execution permit
//! is taken once and never reissued by recovery or a fresh request.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const source = @import("command_producer.zig");
const authority = @import("../../../system_catalog/lock_authority.zig");
const admission = @import("connection_admission.zig");
const A = std.mem.Allocator;
const RequestContext = @import("antfly_local_sources").api_operation.RequestContext;
pub const Runtime = @import("advisory_execution.zig").Runtime;
var admission_conflict_gate: @import("antfly_local_sources").api_bounded_diagnostic_gate.Gate = .{};

pub const Controller = struct {
    store: *@import("../../transactions.zig").DurableSessionStore,
    connection: [32]u8,
    principal: []const u8,
    actor: authority.prepared.Actor,
    instance: [16]u8,
    node: u64,
    standalone: bool,
    port: source.Port,
    runtime: Runtime,
    /// Borrowed only by a request-local Native port. Connection validation
    /// publishes its authenticated capsule before assisting earlier controls,
    /// which can precede the new SQL body's Request.attach call.
    request_context: ?*RequestContext = null,

    fn readRecord(self: Controller, a: A) !?std.json.Parsed(source.Record) {
        return source.loadControlled(self.store, a, self.connection, if (self.request_context) |context| context.* else .{});
    }

    fn nonce(self: Controller) ![16]u8 {
        return self.runtime.nonce(self.runtime.ptr);
    }
    fn now(self: Controller) u64 {
        return self.runtime.now_ms(self.runtime.ptr);
    }
    fn check(self: Controller) !void {
        try self.runtime.active(self.runtime.ptr);
    }
    fn load(self: Controller, a: A) !std.json.Parsed(source.Record) {
        return self.loadWithContext(a, if (self.request_context) |context| context.* else .{});
    }
    fn loadWithContext(self: Controller, a: A, context: RequestContext) !std.json.Parsed(source.Record) {
        var owned = (try source.loadControlled(self.store, a, self.connection, context)) orelse return error.SqlConnectionNotFound;
        errdefer owned.deinit();
        const record = owned.value;
        if (record.registration.lease.node != self.node or record.registration.standalone != self.standalone or
            !std.mem.eql(u8, record.principal, self.principal) or !std.meta.eql(record.actor.session_user, self.actor.session_user) or
            !std.mem.eql(u8, record.actor.credential, self.actor.credential) or !std.meta.eql(record.actor.current_role, self.actor.current_role)) return error.SqlConnectionChanged;
        return owned;
    }
    fn validateConnection(self: Controller, a: A, database: ?[]const u8) !?@import("../catalog/relation_lifetimes.zig").Owner {
        if (self.request_context) |context| context.sql_relation_owner = null;
        var connection = try @import("connections.zig").loadControlled(self.store, a, self.connection, self.principal, self.node, self.now(), null, if (self.request_context) |context| context.* else self.port.journalContext());
        defer connection.deinit();
        if (database) |name| if (!std.mem.eql(u8, connection.value.database, name)) return error.SqlConnectionChanged;
        if (connection.value.state == .beginning or connection.value.state == .uncertain) return error.SqlConnectionBusy;
        // Connections predating a process-bound wire identity retain their
        // ordinary SQL behavior, but cannot lend authority for TEMP storage.
        if (connection.value.wire_epoch == null) return null;
        const owner = try @import("../catalog/relation_lifetimes.zig").ownerFromConnection(connection.value, self.instance, self.node);
        if (self.request_context) |context| context.sql_relation_owner = owner;
        return owner;
    }
    fn advance(self: Controller, a: A, record: source.Record) !void {
        source.advance(self.store, a, self.principal, record, self.instance, self.now(), try self.nonce(), self.port) catch |err| switch (err) {
            error.MetadataMutationOutcomeUnknown, error.SqlConnectionChanged => {},
            else => return err,
        };
    }
    /// The supplied logical connection already exists. Discovery point-reads
    /// the database and capability anchor instead of scanning owners/jobs.
    pub fn enroll(self: Controller, a: A, database: []const u8) !void {
        try self.check();
        _ = try self.validateConnection(a, database);
        if (!self.store.supportsSharedMutations()) return error.SqlConnectionUnavailable;
        var existing = try self.readRecord(a);
        defer if (existing) |*owned| owned.deinit();
        const now_ms = self.now();
        if (existing) |owned| {
            const prior = owned.value;
            if (prior.registration.lease.expires_at_ms <= now_ms and prior.phase != .retired) {
                // Drive retirement only. No body from an expired execution is adopted.
                for (0..16) |_| {
                    var current = try self.load(a);
                    defer current.deinit();
                    if (current.value.phase == .retired or current.value.registration.lease.expires_at_ms > self.now()) break;
                    try self.advance(a, current.value);
                }
                existing.?.deinit();
                existing = null;
                existing = try self.readRecord(a);
            }
        }
        const predecessor = if (existing) |owned| if (owned.value.phase == .retired) owned.value else null else null;
        if (existing == null or predecessor != null) {
            const bytes = try self.port.call(self.port.ptr, a, .{ .sql_lock_read = .{ .incarnation = @splat(0), .standalone = self.standalone, .actor = self.actor, .database = 0, .discovery = database } });
            defer a.free(bytes);
            if (bytes.len > 4096) return error.InvalidSqlBackendResponse;
            var observed = try record_reader.parseFromSlice(authority.Snapshot, a, bytes, .{});
            defer observed.deinit();
            const cut = observed.value;
            if (cut.group == 0 or cut.standalone != self.standalone or std.mem.allEqual(u8, &cut.incarnation, 0) or cut.database_id == null or cut.database_id.? == 0 or
                cut.scope != null or cut.owner != null or cut.next_work != null or cut.receipt != null or cut.wait_resource != null) return error.InvalidSqlBackendResponse;
            if (predecessor) |prior| {
                // A retired connection can resume only within its original database.
                if (prior.registration.lease.database != cut.database_id.?) return error.SqlConnectionNotFound;
                if (cut.idle_session_reenrollment != true) return error.SqlConnectionUnavailable;
            }
            try self.check();
            const replaces = if (predecessor) |prior| prior.retiredNativeBackend() else null;
            const backend: @FieldType(authority.Request, "backend") = if (replaces) |prior| .{
                .incarnation = cut.incarnation,
                .id = prior.id,
                .fence = std.math.add(u64, prior.fence, 1) catch return error.SqlProgramLimitExceeded,
            } else .{ .incarnation = cut.incarnation, .id = try self.nonce(), .fence = 1 };
            const registration: authority.scopes.Registration = .{ .group = cut.group, .connection = self.connection, .nonce = try self.nonce(), .standalone = self.standalone, .replaces = replaces, .lease = .{
                .backend = backend,
                .database = cut.database_id.?,
                .node = self.node,
                .principal = try authority.principalDigest(a, self.actor.session_user),
                .expires_at_ms = self.now() +| source.execution_lease_ms,
            } };
            source.createControlled(self.store, self.principal, registration, self.actor, self.instance, cut.head, try self.nonce(), self.now(), if (predecessor) |prior| prior.revision else 0, self.port.journalContext()) catch |err| switch (err) {
                error.SqlConnectionAlreadyExists => {},
                else => return err,
            };
        }
        for (0..16) |_| {
            try self.check();
            var owned = try self.load(a);
            defer owned.deinit();
            if (owned.value.recovery or owned.value.phase == .retired) {
                if (owned.value.failure) |failure| return switch (failure) {
                    inline else => |tag| @field(anyerror, @tagName(tag)),
                };
                return error.SqlConnectionNotFound;
            }
            if (owned.value.phase == .idle and owned.value.pending == null) return;
            if (owned.value.phase != .registering and !(owned.value.body_skipped and (owned.value.phase == .beginning or owned.value.phase == .finishing)) and !(owned.value.phase == .idle and owned.value.pending != null and owned.value.pending.?.operation == .renew)) return error.SqlConnectionBusy;
            try self.advance(a, owned.value);
        }
        return error.SqlConnectionBusy;
    }
    /// Assist only control that cannot evaluate a body. An old ready or
    /// executing command is never adopted, even for byte-identical SQL.
    pub fn take(self: Controller, a: A, body: [32]u8) !Loan {
        // Keep the failure boundary observable without another authority
        // read or exposing the connection, command identity or SQL body.
        var progress: AdmissionProgress = .{};
        return self.takeCommand(a, body, &progress) catch |err| {
            if (err == error.SqlConnectionBusy and admission_conflict_gate.admit(@import("antfly_platform").time.monotonicNs()))
                std.log.warn("SQL command busy stage={s} phase={s} pending={s}", .{ @tagName(progress.stage), progress.phase, progress.pending });
            return err;
        };
    }
    const AdmissionProgress = struct {
        stage: enum { connection, predecessor, begin, assist, ticket, permit } = .connection,
        phase: []const u8 = "none",
        pending: []const u8 = "none",
        retried_control: bool = false,

        fn assist(self: *AdmissionProgress, owner: Controller, a: A, record: source.Record) !void {
            owner.advance(a, record) catch |err| {
                if (err != error.MetadataMutationNotApplied or self.retried_control) return err;
                const request = record.pending orelse return err;
                if (request.operation != .begin and request.operation != .finish) return err;
                // Retry only the admission loop. It rereads both the command
                // journal and the native scope before redelivering a durable
                // control. Neither TAKE nor the SQL body runs here.
                self.retried_control = true;
                try owner.check();
                try owner.runtime.pause(owner.runtime.ptr, 1);
            };
        }
    };
    fn takeCommand(self: Controller, a: A, body: [32]u8, progress: *AdmissionProgress) !Loan {
        try self.check();
        var relation_owner = try self.validateConnection(a, null);
        // Completion remains publishable after request/task cancellation.
        const finish_nonce = try self.nonce();
        const ticket = admission_loop: for (0..16) |_| {
            try self.check();
            var owned = try self.load(a);
            defer owned.deinit();
            const prior = owned.value;
            progress.stage = .predecessor;
            progress.phase = @tagName(prior.phase);
            progress.pending = if (prior.pending) |request| @tagName(request.operation) else "none";
            if (prior.recovery or prior.phase == .retired) return error.SqlConnectionNotFound;
            if (prior.phase == .idle and prior.pending == null) {
                progress.stage = .begin;
                const command: authority.scopes.Command = .{ .sequence = prior.next_command, .nonce = try self.nonce(), .executor = self.instance };
                break :admission_loop source.beginObserved(self.store, a, self.principal, prior, self.instance, command, body, try self.nonce(), self.now(), self.port) catch |err| {
                    // A lost reservation reply can coincide with a failed
                    // confirmation read. No ticket escaped to the caller.
                    // Only the original command nonce may skip this body.
                    if (err == error.SessionWriteOutcomeUnknown) {
                        self.abandon(a, .{ .instance = self.instance, .command = command, .body = body }, finish_nonce) catch {};
                        return err;
                    }
                    // No ticket was installed by a failed CAS. Assist only a
                    // proven renewal, never retry an unknown result or SQL.
                    if (err != error.SqlConnectionChanged) return err;
                    var current = try self.load(a);
                    defer current.deinit();
                    if (!try source.idleRenewalOf(a, prior, current.value)) {
                        if (admission_conflict_gate.admit(@import("antfly_platform").time.monotonicNs()))
                            std.log.warn("SQL command admission changed phase={s} revisions={} pending={s} renewed={} recovery={} advanced={}", .{
                                @tagName(current.value.phase),
                                current.value.revision -| prior.revision,
                                if (current.value.pending) |pending| @tagName(pending.operation) else "none",
                                current.value.registration.lease.expires_at_ms > prior.registration.lease.expires_at_ms,
                                current.value.recovery,
                                current.value.next_command != prior.next_command,
                            });
                        return err;
                    }
                    if (current.value.pending != null) try self.advance(a, current.value);
                    relation_owner = try self.validateConnection(a, null);
                    continue;
                };
            }
            if (prior.phase != .finishing and !(prior.phase == .beginning and prior.body_skipped) and !(prior.phase == .idle and prior.pending != null and prior.pending.?.operation == .renew)) return error.SqlConnectionBusy;
            progress.stage = .assist;
            try self.check();
            try progress.assist(self, a, prior);
            // Assisting an earlier DISCARD can advance the connection's
            // generation. Its successor command must pin the successor owner.
            relation_owner = try self.validateConnection(a, null);
        } else return error.SqlConnectionBusy;
        errdefer self.abandon(a, ticket, finish_nonce) catch {};
        for (0..16) |_| {
            try self.check();
            var owned = try self.load(a);
            defer owned.deinit();
            progress.stage = .ticket;
            progress.phase = @tagName(owned.value.phase);
            progress.pending = if (owned.value.pending) |request| @tagName(request.operation) else "none";
            if (owned.value.recovery or !std.meta.eql(owned.value.ticket, @as(?source.Ticket, ticket))) return error.SqlConnectionBusy;
            if (owned.value.phase == .ready) {
                progress.stage = .permit;
                const fence = try source.takeForDelivery(self.store, self.principal, owned.value, self.instance, ticket, finish_nonce, self.now(), self.port.journalContext());
                // Cancellation may race the durable compare. The errdefer
                // still owns this permit until the loan reaches the caller.
                try self.check();
                return .{ .controller = self, .ticket = ticket.forExecution(finish_nonce), .fence = fence, .finish_nonce = finish_nonce, .relation_owner = relation_owner };
            }
            if (owned.value.phase != .beginning) return error.SqlConnectionBusy;
            try progress.assist(self, a, owned.value);
        }
        return error.SqlConnectionBusy;
    }
    fn abandon(self: Controller, a: A, ticket: source.Ticket, nonce_value: [16]u8) !void {
        const Budget = @import("../../../replication/read_admission.zig").LookupBudget;
        const cleanup = try Budget.start(Budget.catalog_timeout_ms).bind(.{});
        for (0..8) |_| {
            // The request may already have timed out during BEGIN. As with
            // Loan.finish, cleanup must still be able to read the journal.
            // Bound all probes together, including a brief authority gap
            // immediately after the lost reply.
            try cleanup.ensureActive();
            var owned = self.loadWithContext(a, cleanup) catch |err| {
                if (!source.retryHandoffRead(err)) return err;
                continue;
            };
            defer owned.deinit();
            if (owned.value.recovery or owned.value.body_skipped) return;
            const saved = if (owned.value.phase == .executing) blk: {
                // This errdefer runs only before a Loan could escape. A lost
                // TAKE reply may have consumed the permit. Surrender only
                // this attempt's permit, never grant one from a readback.
                const taken = ticket.forExecution(nonce_value);
                if (!std.meta.eql(owned.value.ticket, @as(?source.Ticket, taken)) or owned.value.control_effect != null) return;
                break :blk source.finishControlled(self.store, self.principal, owned.value, self.instance, taken, 0, nonce_value, cleanup);
            } else blk: {
                if (!std.meta.eql(owned.value.ticket, @as(?source.Ticket, ticket))) return;
                if (owned.value.phase != .beginning and owned.value.phase != .ready) return;
                break :blk source.skipBeforeTake(self.store, self.principal, owned.value, self.instance, ticket, nonce_value, cleanup);
            };
            // The guarded writer must open its own snapshot. If that
            // observation fails, recheck the ticket before the next CAS.
            saved catch |err| switch (err) {
                error.SqlConnectionChanged, error.SessionWriteOutcomeUnknown, error.MetadataMutationOutcomeUnknown => continue,
                else => {
                    if (!source.retryHandoffRead(err)) return err;
                    continue;
                },
            };
            return;
        }
        return error.SqlConnectionBusy;
    }
    pub const RetirementProgress = enum { complete, pending };
    /// Pending denotes only unfinished retirement, never a connection guard
    /// refusal or failed child control. One slice retains the bounded quantum.
    pub fn retireSlice(self: Controller, a: A) !RetirementProgress {
        const time = @import("antfly_platform").time;
        const started = time.monotonicNs();
        var stage: enum { connection, producer, recovery, advance, temporary } = .connection;
        var last = started;
        defer {
            const now_ns = time.monotonicNs();
            if (now_ns -| started >= std.time.ns_per_s) std.log.debug("SQL retirement slice elapsed_ms={} last={s} last_ms={}", .{
                (now_ns -| started) / std.time.ns_per_ms, @tagName(stage), (now_ns -| last) / std.time.ns_per_ms,
            });
        }
        try self.check();
        var connection = try @import("connections.zig").loadControlled(self.store, a, self.connection, self.principal, self.node, self.now(), null, if (self.request_context) |context| context.* else .{});
        defer connection.deinit();
        if (connection.value.state != .idle) return error.SqlConnectionBusy;
        var attempted_temporary_revision: ?u64 = null;
        for (0..16) |_| {
            try self.check();
            stage = .producer;
            last = time.monotonicNs();
            var owned = try self.load(a);
            defer owned.deinit();
            if (owned.value.phase == .retired and owned.value.temporaryRetirementComplete()) return .complete;
            // A retained temporary job may require a different metadata
            // owner to advance it. Repeating the same linearizable probe
            // within this slice only competes with that worker. A changed
            // revision can still advance immediately within the quantum.
            if (owned.value.phase == .retired) {
                if (attempted_temporary_revision == owned.value.revision) return .pending;
                attempted_temporary_revision = owned.value.revision;
            }
            stage = if (!owned.value.recovery) .recovery else if (owned.value.phase == .retired) .temporary else .advance;
            last = time.monotonicNs();
            if (!owned.value.recovery) {
                source.requestRecovery(self.store, self.principal, owned.value, self.port.journalContext()) catch |err| switch (err) {
                    error.SqlConnectionChanged => continue,
                    else => return err,
                };
            } else self.advance(a, owned.value) catch |err| switch (err) {
                // The retired session still owns an exact TEMP child. A
                // concurrent lifecycle transition can block this quantum.
                // Reobserve the retained job after yielding to its worker.
                error.TableTransitionActive, error.ConstraintActivationPending, error.ConstraintRetirementInProgress => {
                    if (owned.value.phase != .retired or owned.value.temporary_retirement == null) return err;
                    return .pending;
                },
                else => return err,
            };
        }
        return .pending;
    }
    pub fn retireAndWait(self: Controller, a: A) !void {
        if (try self.retireSlice(a) == .pending) return error.SqlConnectionBusy;
    }
    /// Native foreground use supplies an absolute request deadline. Yield
    /// between slices so workers and the metadata owner can make progress.
    pub fn awaitRetirement(self: Controller, a: A) !void {
        var delay: u32 = 2;
        while (true) {
            const result = self.retireSlice(a) catch |err| switch (err) {
                // A concurrent cleanup worker can advance the scope between
                // observation and apply. The next slice reads the same
                // connection's retained retirement before taking any action.
                error.ScopeRetirementChanged, error.CatalogRoutingSnapshotTimeout, error.MetadataLinearizableReadTimeout, error.StorageReadTemporarilyUnavailable, error.DeadlineExceeded => {
                    try self.check();
                    try self.runtime.pause(self.runtime.ptr, delay);
                    delay = @min(delay * 2, 100);
                    continue;
                },
                else => return err,
            };
            if (result == .complete) return;
            try self.check();
            // Keep the normal foreground poll responsive while bounding
            // sustained pressure on the catalog during a slow retirement.
            delay = @min(delay, 20);
            try self.runtime.pause(self.runtime.ptr, delay);
            delay = @min(delay * 2, 20);
        }
    }
    pub fn retire(self: Controller, a: A) !void {
        var owned = try self.load(a);
        defer owned.deinit();
        try source.requestRecovery(self.store, self.principal, owned.value, self.port.journalContext());
    }
};
pub const Loan = struct {
    controller: Controller,
    ticket: source.Ticket,
    fence: authority.scopes.CommandFence,
    finish_nonce: [16]u8,
    relation_owner: ?@import("../catalog/relation_lifetimes.zig").Owner = null,
    finished: std.atomic.Value(bool) = .init(false),
    /// Bind liveness after durable take and before executing any SQL. A pool
    /// entry by itself is never proof that this particular command is live.
    pub fn bind(self: *Loan, io: std.Io, lease: *admission.Lease) !void {
        if (!std.meta.eql(lease.key, admission.Key.init(self.controller.connection, self.controller.principal))) return error.SqlConnectionChanged;
        if (self.finished.load(.acquire)) return error.SqlConnectionBusy;
        const owner = self.controller;
        try owner.check();
        var owned = try owner.load(owner.store.alloc);
        defer owned.deinit();
        const prior = owned.value;
        if (!std.mem.eql(u8, &owner.instance, &self.ticket.instance) or !prior.registration.lease.backend.eql(self.fence.backend) or
            prior.recovery or prior.phase != .executing or !std.meta.eql(prior.ticket, @as(?source.Ticket, self.ticket)) or
            prior.registration.lease.expires_at_ms <= owner.now()) return error.SqlConnectionBusy;
        try lease.bindCommand(io, self.ticket.command);
    }
    /// A heartbeat borrows the exact admission, never merely a connection ID.
    /// The source CAS serializes renewal with completion/savepoint publication.
    pub fn keepAlive(self: *const Loan, a: A, io: std.Io, pool: *admission.Pool) !u64 {
        if (self.finished.load(.acquire)) return error.SqlConnectionBusy;
        const owner = self.controller;
        try owner.check();
        if (!try pool.executing(io, .init(owner.connection, owner.principal), self.ticket.command)) return error.SqlConnectionBusy;
        var owned = try owner.load(a);
        defer owned.deinit();
        if (!std.mem.eql(u8, &owner.instance, &self.ticket.instance) or !std.meta.eql(owned.value.ticket, @as(?source.Ticket, self.ticket)) or owned.value.phase != .executing or owned.value.recovery) return error.SqlConnectionBusy;
        try source.maintain(owner.store, a, owned.value, owner.instance, owner.now(), try owner.nonce(), owner.port, .{ .command = self.ticket.command });
        var refreshed = try owner.load(a);
        defer refreshed.deinit();
        if (!std.meta.eql(refreshed.value.ticket, @as(?source.Ticket, self.ticket)) or refreshed.value.phase != .executing or refreshed.value.recovery) return error.SqlConnectionBusy;
        return refreshed.value.registration.lease.expires_at_ms;
    }
    /// Retirement is independent of the canceled statement.
    /// Independent maintenance subsequently owns all remaining control work.
    /// Retire this exact owner after failed cleanup. An old copied loan can
    /// never retire a newer command or a replacement backend.
    fn retire(self: *Loan, a: A, cleanup: RequestContext) !bool {
        for (0..8) |_| {
            try cleanup.ensureActive();
            var owned = try self.controller.loadWithContext(a, cleanup);
            defer owned.deinit();
            const prior = owned.value;
            if (!prior.registration.lease.backend.eql(self.fence.backend)) return error.SqlConnectionChanged;
            if (prior.recovery) {
                self.finished.store(true, .release);
                return true;
            }
            if (self.finished.load(.acquire) or prior.next_command > self.ticket.command.sequence) return false;
            if (!std.meta.eql(prior.ticket, @as(?source.Ticket, self.ticket))) return error.SqlConnectionChanged;
            source.requestRecovery(self.controller.store, self.controller.principal, prior, cleanup) catch |err| switch (err) {
                error.SqlConnectionChanged => continue,
                else => return err,
            };
            self.finished.store(true, .release);
            return true;
        }
        return error.SqlConnectionBusy;
    }
    pub fn finish(self: *Loan, a: A) !void {
        if (self.finished.load(.acquire)) return;
        // A dispatched statement may outlive its request. Bound the entire
        // handoff independently of the client's cancellation and SQL result.
        const cleanup = @import("session.zig").cleanupContext(.{});
        const max_attempts = 8;
        for (0..max_attempts) |attempt| {
            try cleanup.ensureActive();
            // The initial read and the guarded writer's opening snapshot
            // can both lose authority during handoff. Reopen the journal
            // under the same deadline and validate this exact loan again.
            var owned = self.controller.loadWithContext(a, cleanup) catch |err| {
                if (attempt + 1 == max_attempts or !source.retryHandoffRead(err)) return err;
                continue;
            };
            defer owned.deinit();
            const prior = owned.value;
            if (!prior.registration.lease.backend.eql(self.fence.backend)) return error.SqlConnectionChanged;
            // Native completion can already have advanced the sequence. A
            // delayed copied loan must neither fail cleanup nor finish the
            // newer command admitted on this same logical connection.
            if (prior.next_command > self.ticket.command.sequence and !prior.recovery) {
                self.finished.store(true, .release);
                return;
            }
            if (!std.meta.eql(prior.ticket, @as(?source.Ticket, self.ticket))) return error.SqlConnectionChanged;
            if (prior.phase == .finishing) {
                self.finished.store(true, .release);
                return;
            }
            const head = if (prior.pending) |pending| pending.admission.head else 0;
            source.finishControlled(self.controller.store, self.controller.principal, prior, self.controller.instance, self.ticket, head, self.finish_nonce, cleanup) catch |err| switch (err) {
                // Heartbeats and savepoint cleanup share this source CAS.
                // Retry local publication using the same reserved nonce.
                error.SqlConnectionChanged => continue,
                // A submitted compare with no reply is reconciled by the
                // producer. Never replay it here based on a failed read.
                else => {
                    if (attempt + 1 == max_attempts or !source.retryHandoffRead(err)) return err;
                    continue;
                },
            };
            self.finished.store(true, .release);
            return;
        }
        return error.SqlConnectionBusy;
    }
};

/// Borrowed production hooks; callers initialize this at its final address.
pub const Native = struct {
    server: *@import("antfly_source_root").antfly_sources.http_server.ApiHttpServer,
    context: @import("antfly_local_sources").api_operation.RequestContext,
    pub fn enroll(self: *Native, a: A, owner: Controller, database: []const u8) !void {
        const prior_context = self.context;
        defer self.context = prior_context;
        self.context = try foregroundContext(prior_context);
        try owner.enroll(a, database);
    }

    pub fn awaitRetirement(self: *Native, a: A, controller_value: Controller) !void {
        const prior_context = self.context;
        defer self.context = prior_context;
        self.context = try foregroundContext(prior_context);
        try controller_value.awaitRetirement(a);
    }
    fn foregroundContext(request: @import("antfly_local_sources").api_operation.RequestContext) !@import("antfly_local_sources").api_operation.RequestContext {
        var context = try request.platformDeadline();
        context.deadline_io = null;
        // Normalize once for the whole foreground operation; individual child RPCs cannot
        // renew this budget. Requests without a deadline get a bounded fallback.
        context.deadline_ns = context.deadline_ns orelse
            (@import("antfly_platform").time.monotonicNs() +|
                @as(u64, (@import("../../../pgwire/protocol.zig").Limits{}).statement_timeout_ms) * std.time.ns_per_ms);
        return context;
    }
    pub fn controller(self: *Native, connection: [32]u8, identity: ?@import("antfly_source_root").antfly_sources.http_server.AuthenticatedIdentity) !Controller {
        const server = self.server;
        const store = server.txn_sessions.durable orelse return error.SqlConnectionUnavailable;
        var owned = try source.loadControlled(store, server.alloc, connection, self.context);
        defer if (owned) |*value| value.deinit();
        return self.controllerForRegistration(connection, identity, if (owned) |value| value.value.registration.standalone else server.cfg.deployment_mode == .standalone);
    }

    pub fn controllerForRegistration(self: *Native, connection: [32]u8, identity: ?@import("antfly_source_root").antfly_sources.http_server.AuthenticatedIdentity, standalone: bool) !Controller {
        const server = self.server;
        const store = server.txn_sessions.durable orelse return error.SqlConnectionUnavailable;
        return .{
            .store = store,
            .connection = connection,
            .principal = @import("antfly_source_root").antfly_sources.http_server.transactionPrincipal(identity) orelse "",
            .actor = try @import("../recovery/authorization_recovery.zig").lockActor(server, identity),
            .instance = try server.sql_connection_admission.executionInstance(server.embedding_provider_runtime.io),
            .node = server.localSessionNodeId(),
            .standalone = standalone,
            .port = .{ .ptr = self, .call = call, .journal_context = &self.context, .retire_temporary = retireTemporary },
            .runtime = .{ .ptr = self, .now_ms = now, .nonce = nonce, .active = active, .pause = pause },
            .request_context = &self.context,
        };
    }
    fn call(raw: *anyopaque, a: A, input: @import("../../../system_catalog/server_call.zig").Call) anyerror![]u8 {
        const self: *Native = @ptrCast(@alignCast(raw));
        var port: source.NativePort = .{ .server = self.server, .context = try self.controlContext() };
        return port.port().call(port.port().ptr, a, input);
    }
    fn controlContext(self: *Native) !@import("antfly_local_sources").api_operation.RequestContext {
        var context = try self.context.platformDeadline();
        // Enrollment and retirement already own an absolute deadline. A child
        // lock admission queues on that same budget under concurrent opens.
        context.deadline_ns = context.deadline_ns orelse (@import("antfly_platform").time.monotonicNs() +| std.time.ns_per_s);
        return context;
    }
    fn retireTemporary(raw: *anyopaque, a: A, prior: source.Record) anyerror!source.TemporaryProgress {
        const self: *Native = @ptrCast(@alignCast(raw));
        var port: source.NativePort = .{ .server = self.server, .context = try self.controlContext() };
        const control = port.port();
        return control.retire_temporary.?(control.ptr, a, prior);
    }
    fn now(_: *anyopaque) u64 {
        return @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms;
    }
    fn nonce(raw: *anyopaque) ![16]u8 {
        const self: *Native = @ptrCast(@alignCast(raw));
        var value: [16]u8 = undefined;
        try self.server.embedding_provider_runtime.io.randomSecure(&value);
        return value;
    }
    fn active(raw: *anyopaque) !void {
        const self: *Native = @ptrCast(@alignCast(raw));
        try self.context.ensureActive();
    }
    fn pause(raw: *anyopaque, ms: u32) !void {
        const self: *Native = @ptrCast(@alignCast(raw));
        try active(raw);
        try self.server.embedding_provider_runtime.io.sleep(.fromMilliseconds(ms), .awake);
        try active(raw);
    }
};

test "SQL relation lifetime foreground close retains an absolute inherited deadline and bounds missing budgets" {
    const time = @import("antfly_platform").time;
    const before = time.monotonicNs();
    const inherited = before +| 5 * std.time.ns_per_s;
    const request = try Native.foregroundContext(.{ .deadline_ns = inherited });
    try std.testing.expectEqual(@as(?u64, inherited), request.deadline_ns);
    var native: Native = .{ .server = undefined, .context = request };
    try std.testing.expectEqual(request.deadline_ns, (try native.controlContext()).deadline_ns);
    const io = std.testing.io;
    const fallback = try Native.foregroundContext(.{ .deadline_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&io) });
    try std.testing.expect(fallback.deadline_io == null);
    const budget = @as(u64, (@import("../../../pgwire/protocol.zig").Limits{}).statement_timeout_ms) * std.time.ns_per_ms;
    try std.testing.expect(fallback.deadline_ns.? >= before +| budget);
    try std.testing.expect(fallback.deadline_ns.? <= time.monotonicNs() +| budget);
}

/// One request borrows the connection's durable command authority. The pool
/// releases its signal before this stack frame or the request context expires.
pub const Request = struct {
    native: Native = undefined,
    loan: ?Loan = null,
    signal: admission.Signal = .{},

    pub fn start(self: *Request, server: *@import("antfly_source_root").antfly_sources.http_server.ApiHttpServer, context: @import("antfly_local_sources").api_operation.RequestContext, identity: ?@import("antfly_source_root").antfly_sources.http_server.AuthenticatedIdentity, lease: *admission.Lease, body: anytype) !bool {
        return self.startBeforeExecution(server, context, identity, lease, body) catch |err| return @import("antfly_local_sources").sql_errors.commandAdmissionError(err);
    }
    fn startBeforeExecution(self: *Request, server: *@import("antfly_source_root").antfly_sources.http_server.ApiHttpServer, context: @import("antfly_local_sources").api_operation.RequestContext, identity: ?@import("antfly_source_root").antfly_sources.http_server.AuthenticatedIdentity, lease: *admission.Lease, body: anytype) !bool {
        if (self.loan != null) return error.InvalidSqlConnection;
        const store = server.txn_sessions.durable orelse return false;
        var enrolled = try source.loadControlled(store, server.alloc, lease.key.connection, context);
        defer if (enrolled) |*value| value.deinit();
        if (enrolled == null and !server.source.supports(.sql_command_ownership)) return false;
        self.native = .{ .server = server, .context = context };
        const owner = try self.native.controllerForRegistration(lease.key.connection, identity, if (enrolled) |value| value.value.registration.standalone else server.cfg.deployment_mode == .standalone);
        if (enrolled == null or enrolled.?.value.phase == .registering or enrolled.?.value.phase == .retired or enrolled.?.value.registration.lease.expires_at_ms <= owner.now()) {
            var connection = try @import("connections.zig").loadControlled(store, server.alloc, lease.key.connection, owner.principal, server.localSessionNodeId(), owner.now(), null, context);
            defer connection.deinit();
            // Publish registration before taking a body. Lost registration
            // replies may resume only native control, never execute SQL twice.
            try self.native.enroll(server.alloc, owner, connection.value.database);
        }
        try server.ensureSqlCommandUpkeep();
        var writer = std.Io.Writer.Hashing(std.crypto.hash.Blake3).initHasher(std.crypto.hash.Blake3.init(.{}), &.{});
        try writer.writer.writeAll("antfly/sql-command-request/v1\x00");
        try std.json.Stringify.value(body, .{}, &writer.writer);
        var digest: [32]u8 = undefined;
        writer.hasher.final(&digest);
        const taken = try owner.take(server.alloc, digest);
        try self.bindTaken(server.alloc, server.embedding_provider_runtime.io, lease, taken);
        return true;
    }

    /// TAKE has consumed the permit. Until liveness is bound, this call
    /// alone owns FINISH. A caller's deferred cleanup must never repeat a
    /// lost publication or mark a statement failed before it was admitted.
    pub fn bindTaken(self: *Request, a: A, io: std.Io, lease: *admission.Lease, taken: Loan) !void {
        std.debug.assert(self.loan == null);
        var loan = taken;
        self.bindSignal(a, io, lease, &loan) catch |err| {
            loan.finish(a) catch |finish_err| {
                if (@import("antfly_local_sources").sql_errors.isUnknownOutcome(finish_err) or finish_err == error.SourceOutcomeUnresolved) return finish_err;
            };
            return err;
        };
        self.loan = loan;
    }

    fn bindSignal(self: *Request, a: A, io: std.Io, lease: *admission.Lease, loan: *Loan) !void {
        try loan.bind(io, lease);
        var current = try loan.controller.load(a);
        defer current.deinit();
        if (current.value.recovery or current.value.phase != .executing or !std.meta.eql(current.value.ticket, @as(?source.Ticket, loan.ticket))) return error.SqlConnectionBusy;
        self.signal.expires_at_ms.store(current.value.registration.lease.expires_at_ms, .release);
        try lease.bindSignal(io, loan.ticket.command, &self.signal);
    }
    pub fn attach(self: *Request, context: @import("antfly_local_sources").api_operation.RequestContext) @import("antfly_local_sources").api_operation.RequestContext {
        std.debug.assert(self.loan != null);
        var result = context;
        result.sql_command_fence = &self.loan.?.fence;
        result.sql_relation_owner = self.loan.?.relation_owner;
        result.cancellation = .{ .ptr = self, .is_cancelled_fn = cancelled };
        return result;
    }
    fn cancelled(raw: *const anyopaque) bool {
        const self: *const Request = @ptrCast(@alignCast(raw));
        return self.native.context.cancellation.isCancelled() or self.signal.lost.load(.acquire) or
            @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms >= self.signal.expires_at_ms.load(.acquire);
    }
    /// Parse/bind and result-adaptation errors cross the same failure boundary
    /// as execution errors. Never run a statement to clean up its resources.
    pub fn failed(self: *Request, identity: ?@import("antfly_source_root").antfly_sources.http_server.AuthenticatedIdentity, failure: ?anyerror) !bool {
        if (failure) |err| if (err == error.SqlWriteCapacityUnavailable) return false;
        const loan = if (self.loan) |*value| value else return false;
        errdefer self.signal.retire_required.store(true, .release);
        const server = self.native.server;
        const store = loan.controller.store;
        const cleanup = @import("session.zig").cleanupContext(self.attach(self.native.context));
        var connection = try @import("connections.zig").loadControlled(store, server.alloc, loan.controller.connection, loan.controller.principal, loan.controller.node, 0, null, cleanup);
        defer connection.deinit();
        const id = connection.value.active_txn orelse return false;
        var session = (try store.loadIntoControlled(server.alloc, id, cleanup)) orelse return false;
        defer session.deinit(server.alloc);
        if (session.commit_execution_started or session.terminal_commit != null or session.terminal_abort or session.external_preparation != null) return false;
        const metadata = session.sql orelse return false;
        if (metadata.failed) return true;
        var authenticated = identity;
        var coordinator: @import("session.zig").Coordinator = .{ .server = server, .identity = &authenticated, .context = cleanup };
        coordinator.failedWithCleanup(.{ .principal = loan.controller.principal, .database = metadata.database, .namespace = metadata.namespace }, id, cleanup) catch |err| {
            std.log.warn("SQL failure cleanup requires connection retirement err={s}", .{@errorName(err)});
            return err;
        };
        return true;
    }

    pub fn finish(self: *Request) !void {
        if (self.loan) |*loan| {
            const server = self.native.server;
            if (self.signal.retire_required.load(.acquire)) {
                const cleanup = @import("session.zig").cleanupContext(.{});
                if (try loan.retire(server.alloc, cleanup)) {
                    // Retirement is now durable. Only an unsealed session can
                    // be detached; decided work stays in its recovery graph.
                    if (@import("connections.zig").loadControlled(loan.controller.store, server.alloc, loan.controller.connection, loan.controller.principal, loan.controller.node, 0, null, cleanup)) |value| {
                        var connection = value;
                        defer connection.deinit();
                        if (connection.value.active_txn) |id| _ = server.txn_sessions.removeBeforeExecution(server.alloc, id);
                    } else |_| {}
                }
                return error.SqlMutationOutcomeUnknown;
            }
            try loan.finish(server.alloc);
        }
    }
};
