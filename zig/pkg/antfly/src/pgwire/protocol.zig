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

//! PostgreSQL v3 framing and simple/extended-query state machine. Storage and
//! query/expression binding belong behind backend.zig. Connection commands own
//! prepared lifetimes here; this module never interpolates or rewrites SQL.
const std = @import("std");
pub const backend = @import("backend.zig");
const values = @import("values.zig");
const WorkContext = @import("antfly_local_sources").sql_numeric_value.Context;
const formatting = @import("formatting.zig");
const commands = @import("session_commands.zig");
const replication_commands = backend.replication_commands;
const replication_input = @import("replication_input.zig");
const pgoutput = backend.pgoutput;
const settings_catalog = @import("antfly_local_sources").sql_setting_catalog;
const Spool = @import("cursor_spool.zig").Store;
const SharedSpool = @import("cursor_spool.zig").Shared;
const Pool = @import("transaction_pool.zig").Pool;
const Budget = @import("budget.zig").Budget;

// A pgoutput message occupies one XLogData frame. Use the producer's limit.
const replication_frame_bytes: u32 = pgoutput.max_message_bytes + pgoutput.wal_header_bytes;

pub const Limits = struct {
    frame_bytes: u32 = 1024 * 1024,
    connection_bytes: usize = 32 * 1024 * 1024,
    prepared_statements: u16 = 64,
    portals: u16 = 16,
    parameters: u16 = 256,
    /// Cumulative admission for one Bind, not a fresh quota per parameter.
    parameter_work: u64 = 8 * 1024 * 1024,
    columns: u16 = 1024,
    result_rows: u32 = 4096,
    cursor_rows: u32 = 65536,
    cursor_bytes: usize = 8 << 20,
    startup_timeout_ms: u32 = 5000,
    idle_timeout_ms: u32 = 60000,
    /// An omitted transaction limit inherits the embedder's ordinary idle limit.
    idle_transaction_timeout_ms: ?u32 = null,
    statement_timeout_ms: u32 = 30000,
    replication_timeout_ms: u32 = 60000,
    replication_keepalive_ms: u32 = 10000,
    replication_poll_ms: u32 = 50,
    replication_callback_ms: u32 = 500,
    replication_write_ms: u32 = 5000,

    fn idleTimeout(self: Limits, in_transaction: bool) u32 {
        if (!in_transaction) return self.idle_timeout_ms;
        return @min(self.idle_timeout_ms, self.idle_transaction_timeout_ms orelse self.idle_timeout_ms);
    }

    fn executionBudget(self: Limits, hint: ?u32) u32 {
        const cap = self.statement_timeout_ms;
        // Leave the last 5% (at most a second) for cancellation, joining
        // execution and sending the outcome before the socket watchdog fires.
        const budget = cap - @min(cap / 20, 1000);
        const requested = hint orelse return budget;
        return if (requested == 0) budget else @min(requested, budget);
    }
};

test "pgwire cooperative deadline leaves delivery time without extending a client limit" {
    const limits: Limits = .{};
    try std.testing.expectEqual(29000, limits.executionBudget(null));
    try std.testing.expectEqual(29000, limits.executionBudget(0));
    try std.testing.expectEqual(29000, limits.executionBudget(60000));
    try std.testing.expectEqual(30, limits.executionBudget(30));
    try std.testing.expectEqual(950, (Limits{ .statement_timeout_ms = 1000 }).executionBudget(null));
    try std.testing.expectEqual(1, (Limits{ .statement_timeout_ms = 1 }).executionBudget(null));
}

test "pgwire omitted transaction idle timeout inherits the listener idle policy" {
    var limits: Limits = .{ .idle_timeout_ms = 120000 };
    try std.testing.expectEqual(@as(u32, 120000), limits.idleTimeout(true));
    limits.idle_transaction_timeout_ms = 500;
    try std.testing.expectEqual(@as(u32, 500), limits.idleTimeout(true));
    try std.testing.expectEqual(@as(u32, 120000), limits.idleTimeout(false));
    limits.idle_timeout_ms = 100;
    try std.testing.expectEqual(@as(u32, 100), limits.idleTimeout(true));
}

pub const CancelHooks = struct {
    context: *anyopaque,
    register: *const fn (*anyopaque, *Session) anyerror!void,
    unregister: *const fn (*anyopaque, *Session) void,
    rekey: ?*const fn (*anyopaque, *Session) anyerror!void = null,
    cancel: *const fn (*anyopaque, i32, i32) void,
};

const Prepared = struct {
    refreshed: ?std.heap.ArenaAllocator = null,
    arena: std.heap.ArenaAllocator,
    statement: []const u8,
    parameter_oids: []const u32,
    description: backend.Description,
    namespace: []const u8,
    search_path: ?commands.SearchPath = null,

    fn deinit(self: *Prepared) void {
        if (self.refreshed) |*arena| arena.deinit();
        self.arena.deinit();
    }
};

const Portal = struct {
    creation_epoch: u64 = 0,
    arena: std.heap.ArenaAllocator,
    statement: []const u8,
    parameters: []const std.json.Value,
    parameter_cells: ?[]const @import("antfly_local_sources").sql_scalar.Datum = null,
    parameter_owner: ?*@import("antfly_local_sources").sql_parameter_frame.Ingress = null,
    types: []const backend.Type,
    formats: []const u16,
    description: backend.Description,
    describe_stamp: ?backend.DescriptionStamp = null,
    namespace: ?[]const u8 = null,
    search_path: ?commands.SearchPath = null,
    result: ?backend.Result = null,
    stream: ?backend.ReadStream = null,
    session_id: ?[]const u8 = null,
    stream_opened: bool = false,
    stream_complete: bool = false,
    offset: usize = 0,
    failed: bool = false,
    cursor_command: ?commands.Command = null,
    cursor_rows: u64 = 0,
    cursor_complete: bool = false,
    cursor_capture: ?CapturedFetch = null,
};

/// A FETCH is one utility statement: PostgreSQL advances the cursor for its
/// whole requested range before Execute emits the first continuation page.
/// Keep an immutable range over typed pages, independent of cursor position or
/// CLOSE, instead of reparsing/reexecuting or copying an existing scroll spool.
const CapturedFetch = struct {
    rows: ?*SharedSpool = null,
    first: usize = 0,
    backward: bool = false,
    count: usize = 0,
    fn deinit(self: *CapturedFetch) void {
        if (self.rows) |rows| rows.release();
        self.* = .{};
    }
    fn index(self: CapturedFetch, offset: usize) usize {
        return if (self.backward) self.first - offset else self.first + offset;
    }
};

const SqlCursor = struct {
    arena: std.heap.ArenaAllocator,
    statement: []const u8,
    description: backend.Description,
    authority: ?backend.CursorAuthority = null,
    stream: ?backend.ReadStream,
    session_id: []const u8,
    fetched: u64 = 0,
    exhausted: bool = false,
    spool: ?*SharedSpool = null,
    scroll: bool = false,
    hold: bool = false,
    binary: bool = false,
    committed: bool = false,
    database: ?[]const u8 = null,
    namespace: ?[]const u8 = null,
    search_path: ?commands.SearchPath = null,
    creation_epoch: u64 = 0,
};

pub const StartupHeader = union(enum) { login: u32, cancel: struct { pid: i32, key: i32 } };

// Both the normal listener and its bounded cancellation path negotiate the
// same startup protocol. Cancellation never needs a full connection arena.
pub fn readStartupHeader(reader: *std.Io.Reader, writer: *std.Io.Writer, limit: u32) !StartupHeader {
    var negotiations: usize = 0;
    while (true) {
        const len = try reader.takeInt(u32, .big);
        if (len < 8 or len > limit) return error.ProtocolViolation;
        switch (try reader.takeInt(u32, .big)) {
            80877103, 80877104 => {
                if (len != 8 or negotiations == 2) return error.ProtocolViolation;
                negotiations += 1;
                try writer.writeByte('N');
                try writer.flush();
            },
            80877102 => {
                if (len != 16) return error.ProtocolViolation;
                return .{ .cancel = .{ .pid = try reader.takeInt(i32, .big), .key = try reader.takeInt(i32, .big) } };
            },
            196608 => return .{ .login = len - 8 },
            else => return error.ProtocolViolation,
        }
    }
}

pub fn writeErrorResponse(writer: *std.Io.Writer, limit: u32, code: []const u8, message_text: []const u8) !void {
    const fields = .{ "SERROR\x00C", code, "\x00M", message_text, "\x00\x00" };
    var length: usize = 4;
    inline for (fields) |field| length += field.len;
    if (length > limit) return error.ProgramLimitExceeded;
    try writer.writeByte('E');
    try writer.writeInt(u32, @intCast(length), .big);
    inline for (fields) |field| try writer.writeAll(field);
}

pub const Session = struct {
    selinux_ingress: ?backend.SelinuxIngress = null,
    logical: ?@import("logical_replication_frontend.zig").Port = null,
    fatal_stream_error: bool = false,
    alloc: std.mem.Allocator,
    io: std.Io,
    source: backend.Backend,
    reader: *std.Io.Reader,
    writer: *std.Io.Writer,
    limits: Limits = .{},
    pool: ?*Pool = null,
    slot: Pool.Slot = .{},
    stream: ?std.Io.net.Stream = null,
    // Only the protocol task writes frames. The shutdown owner wakes a read
    // only if it wins the race at an idle ReadyForQuery boundary.
    drain_flags: std.atomic.Value(u8) = .init(0),
    idle_boundary: bool = false,
    hooks: ?CancelHooks = null,
    identity: ?backend.Identity = null,
    replication_mode: replication_commands.StartupMode = .normal,
    replication: ?backend.ReplicationSession = null,
    database: ?[]u8 = null,
    namespace: ?[]u8 = null,
    session_id: ?[]u8 = null,
    status: backend.TransactionStatus = .idle,
    snapshot_import_allowed: bool = false,
    prepared: std.StringHashMapUnmanaged(Prepared) = .empty,
    // Results borrow their portal allocator until release. Registry growth and
    // removal must never move that allocator.
    portals: std.StringArrayHashMapUnmanaged(*Portal) = .empty,
    sql_cursors: std.StringHashMapUnmanaged(SqlCursor) = .empty,
    cursor_budget: ?*Budget = null,
    cursor_epoch: u64 = 0,
    rollback_portal_epoch: ?u64 = null,
    statement_timeout: ?u32 = null,
    statement_timeout_default: ?u32 = null,
    application_name: commands.ApplicationName = .{},
    lake_visibility: commands.ReadRequirements = .{},
    read_receipt_budget: @import("antfly_local_sources").sql_read_requirements.WaitBudget = .{},
    namespace_setting: ?commands.SearchPath = null,
    sequence_state: @import("antfly_local_sources").sql_sequence_session.State = .{},
    catalog_settings: ?settings_catalog.OverlayState = null,
    login_defaults: ?settings_catalog.Baseline = null,
    request_namespace: ?[]const u8 = null,
    request_search_path: ?commands.SearchPath = null,
    transaction_namespace: ?commands.Namespace = null,
    timeout_transaction: ?struct { before: ?u32, committed: ?u32, namespace_before: ?commands.SearchPath, namespace_committed: ?commands.SearchPath, application_before: commands.ApplicationName, application_committed: commands.ApplicationName, lake_before: commands.ReadRequirements, lake_committed: commands.ReadRequirements } = null,
    savepoints: std.ArrayList(struct { name: []const u8, epoch: u64, timeout: ?u32, committed_timeout: ?u32, namespace: ?commands.SearchPath, committed_namespace: ?commands.SearchPath, application: commands.ApplicationName, committed_application: commands.ApplicationName, lake: commands.ReadRequirements, committed_lake: commands.ReadRequirements, catalog: ?settings_catalog.OverlayState.Savepoint = null }) = .empty,
    skip_until_sync: bool = false,
    notification_backlog: bool = false,
    backend_pid: i32 = 0,
    cancel_key: i32 = 0,
    cancel_requested: std.atomic.Value(bool) = .init(false),
    executing: std.atomic.Value(bool) = .init(false),
    // SQL and queue waits end before the hard transport deadline. A client
    // hint can shorten them further without arming an earlier socket close.
    statement_deadline_ns: ?i64 = null,
    deadline_ns: std.atomic.Value(i64) = .init(0),
    connection_budget: ?*Budget = null,
    retained_allocator: ?std.mem.Allocator = null,
    retained_values: ?@import("antfly_local_sources").sql_memory_budget = null,
    retaining_result: bool = false,
    timer: ?*@import("deadlines.zig").Timer = null,
    diagnostic: backend.Diagnostic = .{},
    mutation_ack_pending: bool = false,
    replication_administration: bool = false,
    replication_copy_active: bool = false,
    discard_after_reply: bool = false,
    copy_running: bool = false,
    copy_source_statement: ?[]const u8 = null,
    copy_source_inputs: []const @import("antfly_local_sources").sql_parameter_frame.Input = &.{},
    copy_source_descriptors: []const backend.Parameter = &.{},
    copy_instant: ?@import("antfly_local_sources").sql_statement_clock.Instant = null,
    discard_copy_data: bool = false,
    copy_sync_received: bool = false,
    completion_safe: bool = true,
    completion: @import("completion.zig").Completion = .{},
    completion_destination: ?*@import("completion.zig").Completion = null,

    const reading_idle: u8 = 1;
    const drain_requested: u8 = 2;

    fn addCompletion(self: *Session, transaction: ?[]const u8, ddl: ?[]const u8) void {
        self.completion.add(self.alloc, transaction, ddl);
        if (self.identity) |identity| if (identity.renewable) {
            if (self.source.vtable.pin_completion) |pin| pin(self.source.context, self.alloc, &self.completion) else self.completion.unknown = true;
        };
    }

    pub fn deinit(self: *Session) void {
        defer if (self.pool) |pool| pool.release(self.io, &self.slot);
        if (self.logical) |logical| {
            if (!logical.vtable.close(logical.ptr)) self.completion.unknown = true;
            self.logical = null;
        }
        self.diagnostic.clearNotices();
        if (self.hooks) |hooks| hooks.unregister(hooks.context, self);
        // Retained readers may still reference the authenticated credential.
        // Close them before disconnecting/releasing that credential.
        self.clearPortals();
        self.clearSqlCursors();
        self.sequence_state.deinit(self.alloc);
        self.clearCursorSavepoints();
        self.savepoints.deinit(self.alloc);
        if (self.catalog_settings) |*state| state.deinit();
        if (self.login_defaults) |*baseline| baseline.deinit();
        if (self.cursor_budget) |budget| self.alloc.destroy(budget);
        if (self.replication) |owner| {
            owner.close(owner.context);
            self.replication = null;
        }
        if (self.identity) |identity| {
            self.source.vtable.disconnect(self.source.context, identity, self.session_id);
            if (self.source.vtable.completion_safe) |check| if (!check(self.source.context, identity)) self.addCompletion(self.session_id, null);
            identity.release(identity.context, self.alloc);
        }
        if (self.completion_destination) |destination| {
            destination.* = self.completion;
            self.completion = .{};
        }
        self.completion.deinit(self.alloc);
        self.portals.deinit(self.retainedAllocator());
        self.sql_cursors.deinit(self.retainedAllocator());
        self.clearPrepared();
        self.prepared.deinit(self.retainedAllocator());
        if (self.retained_values) |*owner| std.debug.assert(owner.live == 0);
        if (self.database) |value| self.alloc.free(value);
        if (self.namespace) |value| self.alloc.free(value);
        if (self.session_id) |value| self.alloc.free(value);
    }

    fn retainedAllocator(self: *Session) std.mem.Allocator {
        return self.retained_allocator orelse self.alloc;
    }

    // Parse and Bind must survive independent frontend messages, including
    // a Close of the originating statement while a portal is suspended. Wipe
    // every arena block at its own lifetime boundary, including partial
    // decodes, without changing connection or listener admission.
    fn retainedValuesAllocator(self: *Session) std.mem.Allocator {
        if (self.retained_values == null) self.retained_values = .{
            .backing = self.retainedAllocator(),
            .limit = std.math.maxInt(usize),
            .erase_on_free = true,
        };
        return self.retained_values.?.allocator();
    }

    fn cleanupCredit(self: *Session, enabled: bool) void {
        if (self.connection_budget) |budget| budget.control.store(enabled, .release);
    }

    pub fn setDeadline(self: *Session, ms: u32) void {
        self.armDeadline(ms, .execution);
    }

    pub fn armDeadline(self: *Session, ms: u32, phase: @import("deadlines.zig").Phase) void {
        const now: i64 = @intCast(std.Io.Clock.awake.now(self.io).nanoseconds);
        const ns = now +| @as(i64, ms) * std.time.ns_per_ms;
        self.statement_deadline_ns = null;
        self.deadline_ns.store(ns, .release);
        if (self.timer) |timer| timer.arm(self.io, ns, phase);
    }

    fn setAbsoluteDeadline(self: *Session, ns: i64) void {
        self.statement_deadline_ns = null;
        self.deadline_ns.store(ns, .release);
        if (self.timer) |timer| timer.update(self.io, ns);
    }

    fn startStatementDeadline(self: *Session) void {
        const cap = self.limits.statement_timeout_ms;
        self.setDeadline(cap);
        const budget = self.limits.executionBudget(self.statement_timeout);
        self.statement_deadline_ns = self.deadline_ns.load(.acquire) - @as(i64, cap - budget) * std.time.ns_per_ms;
    }

    fn executionDeadline(self: *Session) i64 {
        return self.statement_deadline_ns orelse self.deadline_ns.load(.acquire);
    }

    fn checkConnection(self: *Session) error{Canceled}!void {
        if (self.timer) |timer| if (timer.finished.isSet()) return error.Canceled;
    }

    fn checkEnrollment(self: *Session, enrollment: backend.Request) !void {
        // The listener marks the socket finished before canceling its task.
        // A live socket can instead have a canceled SQL request.
        try self.checkConnection();
        try enrollment.check();
    }

    pub fn requestDrain(self: *Session) void {
        if (self.drain_flags.fetchOr(drain_requested, .acq_rel) & reading_idle != 0) {
            if (self.stream) |stream| stream.shutdown(self.io, .recv) catch {};
        }
    }

    fn shutdownResponse(self: *Session) !void {
        try self.message('E', "SFATAL\x00C57P01\x00Mserver shutting down; reconnect\x00\x00");
        try self.writer.flush();
    }

    fn nextFrontendTag(self: *Session) !u8 {
        if (self.stream == null or !self.idle_boundary) return self.readTag();
        if (self.drain_flags.fetchOr(reading_idle, .acq_rel) & drain_requested != 0) return error.AdminShutdown;
        const result = self.readTag();
        if (self.drain_flags.fetchAnd(~reading_idle, .acq_rel) & drain_requested != 0) return error.AdminShutdown;
        return result;
    }

    var startup_diagnostic_gate: @import("antfly_local_sources").api_bounded_diagnostic_gate.Gate = .{};

    fn classifyEnrollmentFailure(self: *Session, err: anyerror) void {
        const errors = @import("antfly_local_sources").sql_errors;
        const mapped = errors.commandAdmissionError(err);
        // A worker may already have supplied a statement diagnostic. Its
        // presence does not resolve a submitted connection or command write.
        // Lease loss also uses 40003. A receipt or an explicit unknown
        // outcome takes precedence over a more general transport error.
        const has_unknown_receipt = self.diagnostic.transaction_id != null and self.diagnostic.code != null and
            std.mem.eql(u8, &self.diagnostic.code.?, "40003");
        if (has_unknown_receipt or errors.isUnknownOutcome(mapped) or mapped == error.SourceOutcomeUnresolved) {
            self.completion_safe = false;
            self.completion.unknown = true;
            if (self.diagnostic.transaction_id) |*id| self.addCompletion(id, null);
            if (has_unknown_receipt) {
                self.diagnostic.retryable = false;
            } else {
                self.diagnostic.set("40003", "The connection enrollment outcome is unknown.", self.diagnostic.transaction_id, false);
            }
            return;
        }

        // A direct quorum refusal and a normalized catalog or admission
        // refusal have distinct wire contracts. Never replace a receipt or
        // turn a specific backend rejection into a retryable connection error.
        const generic = if (self.diagnostic.code) |*code| std.mem.eql(u8, code, "XX000") and self.diagnostic.retryable == null else true;
        if (!generic or self.diagnostic.transaction_id != null) return;
        switch (mapped) {
            error.QuorumUnavailable => self.diagnostic.set("57P03", "The database is temporarily unavailable for new connections.", null, true),
            error.SqlCommandAdmissionUnavailable, error.SqlStatementReadUnavailable => {
                const safe = errors.describe(mapped);
                self.diagnostic.set(safe.code, safe.message, null, safe.retryable);
            },
            else => {},
        }
    }

    fn sendStartupError(self: *Session, err: anyerror) !void {
        if (self.identity != null and self.replication_mode == .normal) self.classifyEnrollmentFailure(err);
        const code: []const u8 = if (self.diagnostic.code) |*value| value else sqlstate(err);
        if (!@import("builtin").is_test and self.identity != null and std.mem.eql(u8, code, "XX000")) {
            switch (err) {
                error.EndOfStream, error.ReadFailed, error.WriteFailed => {},
                else => if (startup_diagnostic_gate.admit(@import("antfly_platform").time.monotonicNs()))
                    std.log.err("pgwire startup failed internally err={s}", .{@errorName(err)}),
            }
        }
        if (self.diagnostic.code != null) return self.sendDiagnostic('E', self.diagnostic, null);
        try self.sendError(code, sqlMessage(err));
    }

    pub fn run(self: *Session) !void {
        self.armDeadline(self.limits.startup_timeout_ms, .startup);
        const started = self.startup() catch |err| {
            if (err == error.AdminShutdown) return self.shutdownResponse();
            if (err == error.Canceled) return err;
            try self.sendStartupError(err);
            try self.writer.flush();
            return err;
        };
        if (!started) return;
        self.armDeadline(self.limits.idle_timeout_ms, .idle);
        while (true) {
            const tag = self.nextFrontendTag() catch |err| switch (err) {
                error.AdminShutdown => return self.shutdownResponse(),
                error.EndOfStream => return,
                else => return err,
            };
            self.cleanupCredit(tag == 'C' or tag == 'S');
            defer self.cleanupCredit(false);
            // Renewal is a private control frame, independent of the
            // extended-query cycle and any pending COPY drain.
            if (tag == 'p') {
                try self.receiveRenewal();
                continue;
            }
            var local: [512]u8 = undefined;
            const received = try self.readFrontendPayload(&local);
            const payload = received orelse local[0..0];
            defer self.releaseFrontendPayload(payload, local.len);
            const rollback = tag == 'Q' and payload.len <= local.len and payload.len > 1 and payload[payload.len - 1] == 0 and commands.isRollback(payload[0 .. payload.len - 1]);
            if (rollback) self.cleanupCredit(true);
            try self.checkConnection();
            if (tag == 'X') {
                if (received == null or payload.len != 0) return error.ProtocolViolation;
                return;
            }
            if (self.discard_copy_data) {
                if (tag == 'd' or tag == 'c' or tag == 'f') {
                    if (tag != 'd') self.discard_copy_data = false;
                    continue;
                }
                self.discard_copy_data = false;
            }
            if (self.replication_mode == .logical and tag != 'Q') {
                try self.sendError("08P01", "logical replication connections require simple query protocol");
                try self.writer.flush();
                return error.ProtocolViolation;
            }
            if (self.skip_until_sync and tag != 'S') continue;
            if (tag != 'H') self.idle_boundary = false;
            self.startStatementDeadline();
            self.diagnostic.clearNotices();
            self.diagnostic = .{ .notice_allocator = self.alloc };
            self.mutation_ack_pending = false;
            self.replication_administration = false;
            const status_before_frame = self.status;
            const dispatched = if (received != null) self.dispatch(tag, payload) else error.OutOfMemory;
            dispatched catch |failure| {
                if (failure == error.AdminShutdown) return self.shutdownResponse();
                self.cleanupCredit(true);
                if (self.fatal_stream_error) return failure;
                if (self.replication_copy_active) {
                    // Cancelled reads may have consumed a partial frontend
                    // frame. Close after the error, never resume SQL framing
                    // from an unknown byte boundary or acknowledge delivery.
                    if (failure != error.Canceled and failure != error.EndOfStream) {
                        self.sendError(sqlstate(failure), @errorName(failure)) catch {};
                        self.writer.flush() catch {};
                    }
                    return failure;
                }
                const completion_code: []const u8 = if (self.diagnostic.code) |*code| code else sqlstate(failure);
                if (std.mem.eql(u8, completion_code, "40003") and !self.mutation_ack_pending and !self.replication_administration) {
                    self.completion_safe = false;
                    self.addCompletion(if (self.diagnostic.transaction_id) |*id| id else null, null);
                }
                const err = if (failure == error.Canceled) canceled: {
                    // The listener marks the connection finished before it cancels
                    // this task, even if a callback consumes the cancellation.
                    // A backend can also cancel work while the socket is healthy.
                    if (self.timer == null) return failure;
                    try self.checkConnection();
                    try self.io.checkCancel();
                    break :canceled error.QueryCanceled;
                } else failure;
                const copied_sync = self.copy_sync_received;
                self.copy_sync_received = false;
                self.skip_until_sync = tag != 'Q' and !copied_sync;
                // The socket no longer owns this transaction. Drop its local
                // attachment before error handling or disconnect can mutate it.
                if (err == error.SessionLeaseLost) self.diagnostic.transaction_status = .idle;
                if (self.diagnostic.transaction_status) |status| {
                    self.status = status;
                    if (status == .idle) {
                        if (self.catalog_settings) |*state| state.finish(false);
                        self.detachTransaction();
                        if (self.timeout_transaction) |settings| {
                            self.statement_timeout = settings.before;
                            self.namespace_setting = settings.namespace_before;
                            self.application_name = settings.application_before;
                            self.lake_visibility = settings.lake_before;
                        }
                        self.timeout_transaction = null;
                        self.transaction_namespace = null;
                        self.clearCursorSavepoints();
                    }
                } else if (self.status == .in_transaction) {
                    self.markTransactionFailed("");
                    self.status = .failed;
                }
                if (self.status == .idle) self.finishSqlCursors(false);
                if (self.mutation_ack_pending) self.diagnostic.set("40003", if (self.replication_administration) "replication command committed but acknowledgement failed; inspect slot state" else "mutation committed but its acknowledgement failed; do not replay this statement", self.diagnostic.transaction_id, false);
                if (self.diagnostic.code != null) try self.sendDiagnostic('E', self.diagnostic, null) else try self.sendError(sqlstate(err), sqlMessage(err));
                if (tag == 'Q' or copied_sync) try self.ready();
            };
            // An extended Execute can finish a transaction before Sync. Its
            // portal owns the response until dispatch returns.
            if (status_before_frame != .idle and self.status == .idle) {
                self.finishIdleCycle();
            } else if (self.rollback_portal_epoch) |epoch| {
                var i = self.portals.count();
                while (i != 0) {
                    i -= 1;
                    if (self.portals.values()[i].creation_epoch > epoch) self.removePortalAt(i);
                }
            }
            self.rollback_portal_epoch = null;
            if (self.pool) |pool| if (self.slot.held) {
                pool.observeTransaction(self.io, &self.slot, self.status != .idle);
            };
            try self.writer.flush();
            // An extended cycle can hold its transaction slot until Sync even
            // while the explicit SQL transaction status is idle.
            const holds_slot = self.status != .idle or self.slot.held;
            self.armDeadline(self.limits.idleTimeout(holds_slot), if (holds_slot) .idle_transaction else .idle);
        }
    }

    fn startup(self: *Session) !bool {
        const length = switch (try readStartupHeader(self.reader, self.writer, self.limits.frame_bytes)) {
            .cancel => |cancel| {
                if (self.hooks) |hooks| hooks.cancel(hooks.context, cancel.pid, cancel.key);
                return false;
            },
            .login => |length| length,
        };
        const payload = try self.reader.readAlloc(self.alloc, length);
        defer self.alloc.free(payload);
        var cursor = Cursor{ .bytes = payload };
        var username: ?[]const u8 = null;
        var database: ?[]const u8 = null;
        var replication_seen = false;
        while (true) {
            const key = try cursor.string();
            if (key.len == 0) break;
            const value = try cursor.string();
            if (std.mem.eql(u8, key, "user")) {
                if (username != null) return error.ProtocolViolation;
                username = value;
            } else if (std.mem.eql(u8, key, "database")) {
                if (database != null) return error.ProtocolViolation;
                database = value;
            } else if (std.mem.eql(u8, key, "replication")) {
                if (replication_seen) return error.ProtocolViolation;
                replication_seen = true;
                self.replication_mode = try replication_commands.startupMode(value);
            } else if (std.mem.eql(u8, key, "client_encoding")) {
                formatting.validateEncoding(value) catch |err| {
                    self.diagnostic.set("22021", "unsupported startup parameter client_encoding; only UTF8 is supported", null, null);
                    return err;
                };
            } else if (std.mem.eql(u8, key, "application_name")) {
                self.application_name = try commands.ApplicationName.init(value);
            } else if (formatting.lookup(key)) |setting| {
                setting.validate(value) catch |err| {
                    var buffer: [256]u8 = undefined;
                    const startup_message = std.fmt.bufPrint(&buffer, "unsupported value for startup parameter {s}; effective value is {s}", .{ setting.name(), setting.value() }) catch "unsupported startup parameter value";
                    self.diagnostic.set("0A000", startup_message, null, null);
                    return err;
                };
            } else {
                var buffer: [256]u8 = undefined;
                const startup_message = std.fmt.bufPrint(&buffer, "unsupported startup parameter: {s}", .{key}) catch "unsupported startup parameter";
                self.diagnostic.set("0A000", startup_message, null, null);
                // Never accept unchecked search_path/options that
                // could silently change resolution or permissions.
                return error.UnsupportedStartupOption;
            }
        }
        try cursor.finish();
        const user = username orelse return error.AuthenticationFailed;
        if (user.len == 0) return error.AuthenticationFailed;
        const sasl = self.source.oauth_issuer != null and std.mem.eql(u8, user, "__antfly_oauth_sasl__");
        if (sasl) try self.message('R', "\x00\x00\x00\x0aOAUTHBEARER\x00\x00") else try self.message('R', &.{ 0, 0, 0, 3 });
        try self.writer.flush();
        if (try self.reader.takeByte() != 'p') return error.ProtocolViolation;
        const password_payload = try self.readPassword();
        defer {
            std.crypto.secureZero(u8, password_payload);
            self.alloc.free(password_payload);
        }
        var password_cursor = Cursor{ .bytes = password_payload };
        const password = if (sasl) try oauthBearer(&password_cursor) else try password_cursor.string();
        try password_cursor.finish();
        if (sasl and password.len == 0) {
            // libpq opens a separate discovery connection before device login.
            const uri = try std.fmt.allocPrint(self.alloc, "{s}/.well-known/openid-configuration", .{std.mem.trimEnd(u8, self.source.oauth_issuer.?, "/")});
            defer self.alloc.free(uri);
            const response = try std.json.Stringify.valueAlloc(self.alloc, .{ .status = "invalid_token", .@"openid-configuration" = uri, .scope = "openid" }, .{});
            defer self.alloc.free(response);
            const frame = try std.mem.concat(self.alloc, u8, &.{ "\x00\x00\x00\x0b", response });
            defer self.alloc.free(frame);
            try self.message('R', frame);
            try self.writer.flush();
            if (try self.reader.takeByte() != 'p' or try self.reader.takeInt(u32, .big) != 5 or try self.reader.takeByte() != 1) return error.ProtocolViolation;
            try self.sendError("28000", "OAuth discovery complete");
            try self.writer.flush();
            return false;
        }
        self.identity = self.source.vtable.authenticate(self.source.context, self.alloc, user, password) catch |err| {
            if (err == error.OutOfMemory or err == error.Canceled) return err;
            switch (err) {
                error.StaleAuthorization => try self.sendError("28A01", "authorization changed, refresh access token"),
                error.KeyRefreshUnavailable => try self.sendError("57P03", "signing keys temporarily unavailable"),
                else => try self.sendError("28P01", "authentication failed"),
            }
            try self.writer.flush();
            return false;
        };
        self.slot.principal = self.identity.?.principal;
        // Credentials and startup frames are complete. Settings and
        // backend enrollment run on the authenticated execution budget.
        self.startStatementDeadline();
        // Authenticate first; database is only an untrusted
        // resolution hint carried to the authorized backend.
        if (database) |value| self.database = try self.alloc.dupe(u8, value);
        self.captureLoginDefaults() catch |err|
            return self.startupFailure(@import("antfly_local_sources").sql_errors.catalogReadError(err));
        if (self.replication_mode == .logical and self.source.vtable.open_replication_session != null) {
            self.replication = try self.source.openReplicationSession(self.alloc, self.identity.?, self.request("", &.{}, &.{}));
            const owner = self.replication.?;
            try owner.authorizeRequest(self.alloc, self.request("", &.{}, &.{}), null);
        }
        if (self.hooks) |hooks| try hooks.register(hooks.context, self);
        // Logical startup already authorized its replication owner.
        // Native SQL connection enrollment belongs to SQL sessions.
        if (self.replication_mode == .normal) {
            if (self.source.vtable.start_connection) |start_connection| {
                if (self.backend_pid <= 0) {
                    var pid_bytes: [4]u8 = undefined;
                    try self.io.randomSecure(&pid_bytes);
                    self.backend_pid = @intCast(1 + std.mem.readInt(u32, &pid_bytes, .little) % std.math.maxInt(i32));
                }
                const max_attempts = 8;
                for (0..max_attempts) |attempt| {
                    const enrollment = self.request("", &.{}, &.{});
                    start_connection(self.source.context, self.alloc, self.identity.?, enrollment) catch |err| {
                        // A storage checkpoint reports Canceled for the request
                        // token. Check only cancellation errors here, so a late
                        // cancel cannot replace an uncertain write outcome.
                        if (err == error.Canceled or err == error.DeadlineExceeded) {
                            if (self.diagnostic.transaction_id != null) return self.startupFailure(error.SqlMutationOutcomeUnknown);
                            try self.checkEnrollment(enrollment);
                            if (err == error.DeadlineExceeded) return error.QueryCanceled;
                        }
                        if (err != error.SqlBackendPidInUse)
                            return self.startupFailure(@import("antfly_local_sources").sql_errors.commandAdmissionError(err));
                        // A collision must never discard an unresolved receipt.
                        if (self.diagnostic.transaction_id != null) return self.startupFailure(error.SqlMutationOutcomeUnknown);
                        if (attempt + 1 == max_attempts) return self.startupFailure(err);
                        self.diagnostic.clearNotices();
                        self.diagnostic = .{ .notice_allocator = self.alloc };
                        try self.checkEnrollment(enrollment);
                        if (self.hooks) |hooks| {
                            try (hooks.rekey orelse return err)(hooks.context, self);
                        } else {
                            var pid_bytes: [4]u8 = undefined;
                            try self.io.randomSecure(&pid_bytes);
                            self.backend_pid = @intCast(1 + std.mem.readInt(u32, &pid_bytes, .little) % std.math.maxInt(i32));
                        }
                        continue;
                    };
                    // The backend joins its durable cleanup even after the
                    // socket deadline. Never acknowledge a canceled startup.
                    try self.checkEnrollment(enrollment);
                    break;
                }
            }
        }
        if (self.replication_mode == .logical and self.replication == null) {
            const open = self.source.vtable.open_replication orelse return error.UnsupportedReplicationMode;
            self.logical = try open(self.source.context, self.alloc, self.identity.?, self.request("", &.{}, &.{}));
        }
        try self.message('R', &.{ 0, 0, 0, 0 });
        if (self.identity.?.renewable) {
            try self.parameterStatus("antfly_trusted_principal_refresh", "1");
            if (self.source.vtable.completion_safe != null) {
                const check_ready = self.source.vtable.completion_ready orelse return error.SqlWriteCapacityUnavailable;
                if (!check_ready(self.source.context)) return error.SqlWriteCapacityUnavailable;
                if (self.source.vtable.reserve_completion) |reserve| try reserve(self.source.context, &self.completion, 3);
                try self.parameterStatus("antfly_session_completion", "12");
            }
        }
        try self.parameterStatus("server_version", @import("antfly_local_sources").sql_scalar.postgres_compat_version ++ "-antfly");
        try self.parameterStatus("server_encoding", "UTF8");
        try self.parameterStatus("client_encoding", "UTF8");
        inline for (std.meta.tags(formatting.Setting)) |setting| try self.parameterStatus(setting.name(), setting.value());
        try self.parameterStatus("integer_datetimes", "on");
        var key: [8]u8 = undefined;
        std.mem.writeInt(i32, key[0..4], self.backend_pid, .big);
        std.mem.writeInt(i32, key[4..8], self.cancel_key, .big);
        try self.message('K', &key);
        try self.ready();
        try self.writer.flush();
        return true;
    }

    fn payloadLength(self: *Session, minimum: u32) !u32 {
        const len = try self.reader.takeInt(u32, .big);
        if (len < minimum or len > self.limits.frame_bytes) return error.ProtocolViolation;
        return len - 4;
    }

    fn readPassword(self: *Session) ![]u8 {
        const size = try self.payloadLength(5);
        if (size > backend.max_renewal_payload) return error.ProtocolViolation;
        const bytes = try self.alloc.alloc(u8, size);
        errdefer {
            std.crypto.secureZero(u8, bytes);
            self.alloc.free(bytes);
        }
        try self.reader.readSliceAll(bytes);
        return bytes;
    }

    fn receiveRenewal(self: *Session) !void {
        // A failed renewal ends the connection even inside COPY. Never
        // continue consuming data under the previous gateway authority.
        errdefer self.fatal_stream_error = true;
        if (!self.identity.?.renewable) return error.Unauthorized;
        const payload = try self.readPassword();
        defer {
            std.crypto.secureZero(u8, payload);
            self.alloc.free(payload);
        }
        try self.checkConnection();
        try self.applyRenewal(payload);
    }

    fn applyRenewal(self: *Session, payload: []const u8) !void {
        if (!self.identity.?.renewable) return error.Unauthorized;
        if (payload.len < 2 or payload.len > backend.max_renewal_payload or payload[payload.len - 1] != 0) return error.ProtocolViolation;
        const token = payload[0 .. payload.len - 1];
        if (std.mem.indexOfScalar(u8, token, 0) != null) return error.ProtocolViolation;
        const renew = self.source.vtable.refresh orelse return error.Unauthorized;
        try renew(self.source.context, self.alloc, self.identity.?, token);
    }

    fn readFrontendPayload(self: *Session, local: []u8) !?[]u8 {
        const len = try self.payloadLength(4);
        const payload = if (len <= local.len) local[0..len] else self.alloc.alloc(u8, len) catch {
            // Consume the complete frame so Sync and rollback can still arrive.
            try self.reader.discardAll(len);
            return null;
        };
        errdefer self.releaseFrontendPayload(payload, local.len);
        try self.reader.readSliceAll(payload);
        return payload;
    }

    fn releaseFrontendPayload(self: *Session, payload: []u8, local_capacity: usize) void {
        std.crypto.secureZero(u8, payload);
        // Pass the erased bytes directly to the allocator. Allocator.free
        // may overwrite the slice with undefined bytes in safety builds.
        if (payload.len > local_capacity) self.alloc.rawFree(payload, .of(u8), @returnAddress());
    }

    fn effectiveNamespace(self: *const Session) []const u8 {
        if (self.namespace_setting) |*value| {
            if (value.len != 0) return value.first();
        }
        return self.namespace orelse "public";
    }

    fn effectiveSearchPath(self: *const Session) ?commands.SearchPath {
        // An explicit Parse/DECLARE scope pins even the absence of an
        // override. Null must not fall through to a later session SET.
        return if (self.request_namespace != null) self.request_search_path else self.namespace_setting;
    }

    fn notificationsEnabled(self: *const Session) bool {
        if (self.status != .idle or self.identity == null or self.source.vtable.notifications == null) return false;
        if (self.source.vtable.has_notifications) |active| return active(self.source.context, self.identity.?);
        return true;
    }
    fn deliverNotifications(self: *Session) !void {
        if (!self.notificationsEnabled()) return;
        const poll = self.source.vtable.notifications.?;
        var arena = std.heap.ArenaAllocator.init(self.alloc);
        defer arena.deinit();
        const a = arena.allocator();
        self.notification_backlog = false;
        // An idle CancelRequest must not poison subsequent notification ticks.
        self.cancel_requested.store(false, .release);
        try self.checkConnection();
        const page = poll(self.source.context, a, self.identity.?, self.request("", &.{}, &.{}), .{ .poll = 128 }) catch |err| switch (err) {
            error.SqlConnectionBusy, error.CatalogPublicationProofPending, error.MetadataMutationOutcomeUnknown, error.SqlWriteCapacityUnavailable, error.DeadlineExceeded, error.Canceled => return,
            else => return err,
        };
        self.notification_backlog = page.pending and !page.waiting;
        if (!page.subscribed or @import("antfly_local_sources").sql_ast.notifications.Cursor.order(page.cursor, page.acknowledged) != .gt) return;
        for (page.events) |event| {
            const payload = try a.alloc(u8, 4 + event.channel.len + 1 + event.payload.len + 1);
            std.mem.writeInt(i32, payload[0..4], event.sender_pid, .big);
            @memcpy(payload[4..][0..event.channel.len], event.channel);
            payload[4 + event.channel.len] = 0;
            @memcpy(payload[5 + event.channel.len ..][0..event.payload.len], event.payload);
            payload[payload.len - 1] = 0;
            try self.message('A', payload);
        }
        // A failed or cancelled flush leaves the offered prefix unacknowledged.
        try self.writer.flush();
        _ = try poll(self.source.context, a, self.identity.?, self.request("", &.{}, &.{}), .{ .acknowledge = page.cursor });
    }
    fn notificationTick(io: std.Io, backlog: bool) std.Io.Cancelable!void {
        try std.Io.sleep(io, .fromMilliseconds(if (backlog) 1 else 100), .awake);
    }
    fn nextTag(reader: *std.Io.Reader) anyerror!u8 {
        return reader.takeByte();
    }
    fn readTag(self: *Session) !u8 {
        if (!self.notificationsEnabled()) return self.reader.takeByte();
        try self.deliverNotifications();
        if (!self.notificationsEnabled()) return self.reader.takeByte();
        const Outcome = union(enum) { tag: anyerror!u8, tick: std.Io.Cancelable!void };
        var outcomes: [2]Outcome = undefined;
        var select = std.Io.Select(Outcome).init(self.io, &outcomes);
        defer select.cancelDiscard();
        // Keep one reader alive across timer ticks. Cancelling and restarting
        // it can discard a byte that completed concurrently with the timer.
        try select.concurrent(.tag, nextTag, .{self.reader});
        try select.concurrent(.tick, notificationTick, .{ self.io, self.notification_backlog });
        while (true) switch (try select.await()) {
            .tag => |result| return result,
            .tick => |result| {
                try result;
                try self.deliverNotifications();
                if (self.notificationsEnabled()) try select.concurrent(.tick, notificationTick, .{ self.io, self.notification_backlog });
            },
        };
    }

    fn request(self: *Session, statement: []const u8, parameters: []const std.json.Value, types: []const backend.Type) backend.Request {
        return .{
            .selinux_ingress = self.selinux_ingress,
            .backend_pid = self.backend_pid,
            .statement = statement,
            .scratch_allocator = self.alloc,
            .retained_result_allocator = if (self.retaining_result) self.retainedAllocator() else null,
            .parameters = parameters,
            .statement_instant = if (self.copy_running) self.copy_instant else null,
            .copy_source_statement = if (self.copy_running) self.copy_source_statement else null,
            .copy_source_inputs = if (self.copy_running) self.copy_source_inputs else &.{},
            .copy_source_descriptors = if (self.copy_running) self.copy_source_descriptors else &.{},
            .parameter_types = types,
            .database = self.database,
            .namespace = self.request_namespace orelse self.effectiveNamespace(),
            .search_path = self.effectiveSearchPath(),
            .session_namespace = if (self.transaction_namespace) |*value| value.slice() else null,
            .session_id = self.session_id,
            .lake_visibility = if (self.lake_visibility.visibility == .accepted) .accepted else .committed,
            .read_requirements = self.lake_visibility,
            .read_receipt_budget = &self.read_receipt_budget,
            .sequence_state = .{ .state = &self.sequence_state, .allocator = self.alloc },
            .setting_overlay = if (self.catalog_settings) |*state| state.values() else &.{},
            .setting_baseline = if (self.login_defaults) |baseline| baseline.entries else null,
            .limit = self.limits.result_rows,
            .io = self.io,
            .deadline = .{ .clock = .awake, .raw = .{ .nanoseconds = self.executionDeadline() } },
            .cancel_requested = &self.cancel_requested,
            .diagnostics = &self.diagnostic,
        };
    }

    fn describe(self: *Session, alloc: std.mem.Allocator, statement: []const u8, types: []const backend.Type) !backend.Description {
        return self.describeTyped(alloc, statement, types, &.{});
    }

    fn describeTyped(self: *Session, alloc: std.mem.Allocator, statement: []const u8, types: []const backend.Type, descriptors: []const backend.Parameter) !backend.Description {
        return self.describeTypedOids(alloc, statement, types, descriptors, &.{});
    }
    fn describeTypedOids(self: *Session, alloc: std.mem.Allocator, statement: []const u8, types: []const backend.Type, descriptors: []const backend.Parameter, declared_oids: []const u32) !backend.Description {
        if (try commands.settingCommand(alloc, statement)) |setting| {
            if (types.len != 0) return error.InvalidParameter;
            return .{ .columns = switch (setting) {
                .search_path => |value| if (value == .show) &.{.{ .name = "search_path", .type = .string }} else &.{},
                .statement_timeout => |value| if (value == .show) &.{.{ .name = "statement_timeout", .type = .string }} else &.{},
                .lake_visibility => |value| if (value == .show) &.{.{ .name = "antfly.lake_visibility", .type = .string }} else &.{},
                .read_visibility => |value| if (value == .show) &.{.{ .name = "antfly.read_visibility", .type = .string }} else &.{},
                .read_requirements => |value| if (value == .show) &.{.{ .name = "antfly.read_requirements", .type = .string }} else &.{},
                .application_name => |value| if (value == .show) &.{.{ .name = "application_name", .type = .string }} else &.{},
                .formatting => |value| if (value.action == .show) try alloc.dupe(backend.Column, &.{.{ .name = value.kind.name(), .type = .string }}) else &.{},
                .client_encoding => |value| if (value == .show) &.{.{ .name = "client_encoding", .type = .string }} else &.{},
                .catalog => |value| if (value == .show) &.{.{ .name = value.show, .type = .string }} else &.{},
                .wal_level => &.{.{ .name = "wal_level", .type = .string }},
                .transaction_snapshot, .transaction_options => &.{},
                .reset_all => &.{},
                .discard_all, .discard_sequences => &.{},
            } };
        }
        if (try commands.parse(alloc, statement, self.limits.parameters)) |command_| switch (command_) {
            .fetch_cursor => |fetch| {
                if (types.len != 0) return error.InvalidParameter;
                const opened = self.sql_cursors.getPtr(fetch.name) orelse return error.InvalidCursorName;
                const columns = try cloneColumns(alloc, if (fetch.move) &.{} else opened.description.columns);
                return .{ .columns = columns };
            },
            .declare_cursor => |declaration| {
                if (types.len != 0) return error.InvalidParameter;
                const body = try self.describeNative(alloc, declaration.statement, &.{}, &.{});
                if (!body.cursor_readable or body.copy_out != null) return error.InvalidSqlSyntax;
                if (body.parameter_types.len != 0) return error.InvalidParameter;
                return .{ .columns = &.{} };
            },
            .close_cursor => {
                if (types.len != 0) return error.InvalidParameter;
                return .{ .columns = &.{} };
            },
            else => {},
        };
        return self.describeNativeOids(alloc, statement, types, descriptors, declared_oids);
    }

    fn describeNative(self: *Session, alloc: std.mem.Allocator, statement: []const u8, types: []const backend.Type, descriptors: []const backend.Parameter) !backend.Description {
        return self.describeNativeOids(alloc, statement, types, descriptors, &.{});
    }
    fn describeNativeOids(self: *Session, alloc: std.mem.Allocator, statement: []const u8, types: []const backend.Type, descriptors: []const backend.Parameter, declared_oids: []const u32) !backend.Description {
        var req = self.request(statement, &.{}, types);
        req.parameter_descriptors = descriptors;
        req.parameter_oids = declared_oids;
        try req.check();
        const result = try self.source.vtable.describe(self.source.context, alloc, self.identity orelse return error.AuthenticationFailed, req);
        if (result.columns.len > self.limits.columns or result.parameter_types.len > self.limits.parameters) return error.ProgramLimitExceeded;
        if (result.parameter_descriptors.len != 0) {
            if (result.parameter_descriptors.len != result.parameter_types.len) return error.InvalidParameter;
            for (result.parameter_descriptors, result.parameter_types) |descriptor, kind| {
                if (try values.parameterKind(descriptor) != kind) return error.InvalidParameter;
            }
        }
        return result;
    }

    fn cachedPlanChanged(self: *Session) anyerror {
        self.diagnostic.set("0A000", "cached plan must not change result type", null, null);
        return error.CachedPlanResultTypeChanged;
    }

    fn descriptionCurrent(self: *Session, alloc: std.mem.Allocator, statement: []const u8, description: backend.Description) !bool {
        const check = self.source.vtable.description_current orelse return false;
        const stamp = description.stamp orelse return false;
        if (!stamp.reusable) return false;
        const req = self.request(statement, &.{}, description.parameter_types);
        try req.check();
        return check(self.source.context, alloc, self.identity orelse return error.AuthenticationFailed, req, description);
    }

    fn preparedDescription(self: *Session, prepared: *Prepared, scratch: std.mem.Allocator) !backend.Description {
        const namespace = self.request_namespace orelse self.effectiveNamespace();
        const path = self.effectiveSearchPath();
        if (std.mem.eql(u8, namespace, prepared.namespace) and std.meta.eql(path, prepared.search_path) and
            try self.descriptionCurrent(scratch, prepared.statement, prepared.description)) return prepared.description;

        // Replace the entire generation only after validation succeeds. Portals
        // own their copies, including when the originating statement is closed.
        var fresh = std.heap.ArenaAllocator.init(self.retainedValuesAllocator());
        errdefer fresh.deinit();
        const current = try self.rebindCached(fresh.allocator(), prepared.statement, prepared.description);
        const owned_namespace = try fresh.allocator().dupe(u8, namespace);
        if (prepared.refreshed) |*old| old.deinit();
        prepared.refreshed = fresh;
        prepared.namespace = owned_namespace;
        prepared.search_path = path;
        prepared.description = current;
        return current;
    }

    fn openPortalStream(self: *Session, portal: *Portal, expected_columns: ?[]const backend.Column) !void {
        const open = self.source.vtable.open_stream orelse return;
        var req = self.request(portal.statement, portal.parameters, portal.types);
        req.parameter_cells = portal.parameter_cells;
        req.parameter_owner = if (portal.parameter_owner) |owner| owner.lease() else null;
        req.parameter_descriptors = portal.description.parameter_descriptors;
        req.binding_guard = portal.description.binding_guard;
        req.setting_epoch = portal.description.setting_epoch;
        req.expected_stream_columns = expected_columns;
        portal.stream = try open(self.source.context, self.retainedAllocator(), self.identity orelse return error.AuthenticationFailed, req);
        if (portal.stream) |stream| {
            // A SELECT barred from SQL cursors can serve this portal without
            // detaching. Execution closes it at exhaustion.
            const close_at_exhaustion = portal.description.is_select and !portal.description.cursor_readable;
            if (stream.validate == null or (stream.detach == null and !close_at_exhaustion)) return error.UnsupportedSqlExecution;
            self.snapshot_import_allowed = false;
        }
        try req.check();
    }

    const GuardedSelect = enum { opened, declined, recheck, stale };

    fn tryOpenGuardedSelect(self: *Session, portal: *Portal) !GuardedSelect {
        const description = portal.description;
        const stamp = description.stamp orelse return .recheck;
        if (!self.source.vtable.guarded_select_stream or self.status != .idle or
            !description.is_select or description.copy_out != null or description.copy_in != null or
            !stamp.reusable or stamp.catalog == null or description.binding_guard == null) return .recheck;
        self.openPortalStream(portal, description.columns) catch |err| switch (err) {
            error.CachedPlanResultTypeChanged => return self.cachedPlanChanged(),
            error.CatalogGenerationChanged, error.SettingCatalogChanged => {
                self.diagnostic.clearNotices();
                self.diagnostic = .{ .notice_allocator = self.alloc };
                return .stale;
            },
            else => return err,
        };
        const stream = portal.stream orelse return .declined;
        if (stream.copy_out != null or !columnsEqual(description.columns, stream.columns)) return self.cachedPlanChanged();
        return .opened;
    }

    fn checkedPortalDescription(self: *Session, alloc: std.mem.Allocator, portal: *Portal, describe_only: bool, known_stale: bool) !backend.Description {
        const bound = portal.description;
        var probe = bound;
        if (describe_only) probe.stamp = portal.describe_stamp orelse bound.stamp;
        if (!known_stale and try self.descriptionCurrent(alloc, portal.statement, probe)) return probe;
        const current = try self.rebindCached(alloc, portal.statement, bound);
        if (bound.binding_guard) |before| {
            if (if (bound.stamp) |s| s.catalog else null) |previous| {
                const stamp = (current.stamp orelse return error.CatalogGenerationChanged).catalog orelse return error.CatalogGenerationChanged;
                if (!std.mem.eql(u8, &previous.relation_epoch.incarnation, &stamp.relation_epoch.incarnation))
                    return error.CatalogGenerationChanged;
            }
            const after = current.binding_guard orelse return error.CatalogGenerationChanged;
            const same = if (self.source.vtable.same_binding_targets) |check| check(before, after) else std.mem.eql(u8, before, after);
            if (!same) return error.CatalogGenerationChanged;
        } else if (current.binding_guard != null) return error.CatalogGenerationChanged;
        return current;
    }

    fn rebindCached(self: *Session, alloc: std.mem.Allocator, statement: []const u8, original: backend.Description) !backend.Description {
        // Backends may return the input hints as part of the new description.
        const types = try alloc.dupe(backend.Type, original.parameter_types);
        const descriptors = try backend.cloneParametersLeaky(alloc, original.parameter_descriptors);
        const current = try self.describeTyped(alloc, statement, types, descriptors);
        if (!columnsEqual(original.columns, current.columns) or
            (original.copy_out == null) != (current.copy_out == null) or
            (original.copy_in == null) != (current.copy_in == null) or
            original.parameter_types.len != current.parameter_types.len)
            return self.cachedPlanChanged();
        for (original.parameter_types, current.parameter_types, 0..) |before, after, i| {
            const before_oid = if (original.parameter_descriptors.len == original.parameter_types.len)
                try values.parameterOid(original.parameter_descriptors[i])
            else
                try values.oid(before);
            const after_oid = if (current.parameter_descriptors.len == current.parameter_types.len)
                try values.parameterOid(current.parameter_descriptors[i])
            else
                try values.oid(after);
            if (before_oid != after_oid) return self.cachedPlanChanged();
        }
        return current;
    }

    fn execute(self: *Session, alloc: std.mem.Allocator, statement: []const u8, parameters: []const std.json.Value, types: []const backend.Type, binding_guard: ?[]const u8, setting_epoch: ?u64) !backend.Result {
        return self.executeTyped(alloc, statement, parameters, types, &.{}, binding_guard, setting_epoch);
    }

    fn executeTyped(self: *Session, alloc: std.mem.Allocator, statement: []const u8, parameters: []const std.json.Value, types: []const backend.Type, descriptors: []const backend.Parameter, binding_guard: ?[]const u8, setting_epoch: ?u64) !backend.Result {
        return self.executeCells(alloc, statement, parameters, types, descriptors, null, null, binding_guard, setting_epoch, .none);
    }

    fn executeCells(self: *Session, alloc: std.mem.Allocator, statement: []const u8, parameters: []const std.json.Value, types: []const backend.Type, descriptors: []const backend.Parameter, native_cells: ?[]const @import("antfly_local_sources").sql_scalar.Datum, parameter_owner: ?*@import("antfly_local_sources").sql_parameter_frame.Ingress, binding_guard: ?[]const u8, setting_epoch: ?u64, capture: backend.CursorCapture) anyerror!backend.Result {
        if (self.identity) |identity| if (identity.renewable) {
            if (!commands.isRollback(statement)) {
                if (self.source.vtable.reserve_completion) |reserve| reserve(self.source.context, &self.completion, 3) catch {
                    self.diagnostic.set("54000", "pending completion capacity exhausted; retry after existing work completes", null, false);
                    return error.ProgramLimitExceeded;
                };
            }
            self.completion.reserveExecution(self.alloc) catch |err| {
                // ROLLBACK cannot admit a new mutation. Keep it available while
                // the remaining reserved slots cover any teardown diagnostic.
                if (err != error.ProgramLimitExceeded or !commands.isRollback(statement)) {
                    if (err == error.ProgramLimitExceeded) self.diagnostic.set("54000", "pending completion capacity exhausted; close this session before executing more work", null, false);
                    return err;
                }
            };
        };
        if (try commands.settingCommand(alloc, statement)) |setting| {
            if (parameters.len != 0 or types.len != 0) return error.InvalidParameter;
            return switch (setting) {
                .search_path => |value| self.executeSearchPathSetting(alloc, statement, value),
                .statement_timeout => |value| self.executeTimeoutSetting(alloc, value),
                .lake_visibility => |value| self.executeLakeVisibilitySetting(alloc, value, "antfly.lake_visibility"),
                .read_visibility => |value| self.executeLakeVisibilitySetting(alloc, value, "antfly.read_visibility"),
                .read_requirements => |value| self.executeReadRequirementsSetting(alloc, value),
                .application_name => |value| self.executeApplicationNameSetting(alloc, value),
                .formatting => |value| self.executeFormattingSetting(alloc, value),
                .client_encoding => |value| self.executeEncodingSetting(alloc, value),
                .catalog => |value| self.executeCatalogSetting(alloc, statement, value),
                .wal_level => self.showWalLevel(alloc),
                .transaction_snapshot => |name| self.importSnapshot(alloc, statement, name),
                .transaction_options => |options| self.setTransactionOptions(statement, options),
                .reset_all => self.executeResetAll(),
                .discard_all => self.executeDiscardAll(),
                .discard_sequences => blk: {
                    if (self.status == .failed) return error.InFailedSqlTransaction;
                    self.sequence_state.discard();
                    break :blk .{ .command_tag = "DISCARD SEQUENCES", .transaction_status = self.status, .session_id = self.session_id };
                },
            };
        }
        var req = self.request(statement, parameters, types);
        req.copy_input = self.copy_running;
        if (self.copy_running) req.scratch_allocator = alloc;
        if (self.sql_cursors.count() != 0 or self.portals.count() != 0) req.copy_has_active_cursor = self.hasActiveCopyCursor();
        if (self.identity.?.renewable) {
            req.completion = &self.completion;
            req.completion_allocator = self.alloc;
        }
        req.capture_cursor_authority = capture;
        req.parameter_descriptors = descriptors;
        req.parameter_cells = native_cells;
        req.parameter_owner = if (parameter_owner) |owner| owner.lease() else null;
        req.binding_guard = binding_guard;
        req.setting_epoch = setting_epoch;
        try req.check();
        const control = try commands.control(alloc, statement);
        var savepoint_name: ?[]const u8 = null;
        defer if (savepoint_name) |name| self.alloc.free(name);
        if (control) |value| if (value == .savepoint) {
            if (self.savepoints.items.len >= 64) return error.ProgramLimitExceeded;
            savepoint_name = try self.alloc.dupe(u8, value.savepoint);
            try self.savepoints.ensureUnusedCapacity(self.alloc, 1);
        };
        if (self.status == .in_transaction and commands.isPrepareTransaction(statement)) {
            var cursors = self.sql_cursors.valueIterator();
            const held = while (cursors.next()) |cursor| {
                if (cursor.hold and !cursor.committed) break true;
            } else false;
            if (held) {
                // Syntax errors retain their normal failed-transaction shape;
                // only an executable PREPARE boundary performs this rollback.
                var scratch = std.heap.ArenaAllocator.init(alloc);
                defer scratch.deinit();
                _ = try self.describeTyped(scratch.allocator(), statement, &.{}, &.{});
                var rolled_back = try self.execute(alloc, "ROLLBACK", &.{}, &.{}, null, null);
                defer rolled_back.deinit();
                return error.PreparedTransactionWithHeldCursor;
            }
        }
        if (commands.isCommit(statement)) try self.materializeHeldCursors();
        const previous_status = self.status;
        defer if (self.identity.?.renewable) {
            if (self.source.vtable.pin_completion) |pin| pin(self.source.context, self.alloc, &self.completion);
        };
        self.snapshot_import_allowed = false;
        var result = try self.source.vtable.execute(self.source.context, alloc, self.identity orelse return error.AuthenticationFailed, req);
        errdefer result.deinit();
        if (!result.resumable_managed_create and (result.mutation_outcome == .committed_pending or result.mutation_outcome == .committed_repair_required or
            (result.ddl_receipt_json != null and std.mem.eql(u8, result.command_tag, "DDL PENDING"))))
        {
            self.completion_safe = false;
            self.addCompletion(if (result.transaction_id) |*id| id else null, result.ddl_receipt_json);
        }
        if (result.mutation_outcome != null or std.ascii.eqlIgnoreCase(result.command_tag, "PREPARE TRANSACTION")) {
            self.mutation_ack_pending = true;
            self.diagnostic.transaction_id = result.transaction_id;
        }
        // Do not turn a cancellation arriving after a mutation committed into
        // a misleading safe-abort response; the backend owns that boundary.
        if (result.continuation != null) return error.UnsupportedContinuation;
        if (result.rowCount() > self.limits.result_rows or result.columns.len > self.limits.columns) return error.ProgramLimitExceeded;
        if (result.cells) |cells| if (cells.width != result.columns.len or result.rows.len != 0 or result.sql_nulls != null) return error.InvalidResult;
        for (result.rows) |row| if (row.len != result.columns.len) return error.InvalidResult;
        const session = if (result.session_id) |id| try self.alloc.dupe(u8, id) else null;
        if (self.session_id) |old| self.alloc.free(old);
        self.session_id = session;
        self.status = result.transaction_status;
        if (previous_status == .idle and self.status == .in_transaction) {
            self.snapshot_import_allowed = true;
            try self.settingsState().begin();
            self.timeout_transaction = .{ .before = self.statement_timeout, .committed = self.statement_timeout, .namespace_before = self.namespace_setting, .namespace_committed = self.namespace_setting, .application_before = self.application_name, .application_committed = self.application_name, .lake_before = self.lake_visibility, .lake_committed = self.lake_visibility };
            self.transaction_namespace = try commands.Namespace.init(req.namespace orelse "public");
        }
        if (control) |value| switch (value) {
            .savepoint => {
                self.savepoints.appendAssumeCapacity(.{ .name = savepoint_name.?, .epoch = self.cursor_epoch, .timeout = self.statement_timeout, .committed_timeout = if (self.timeout_transaction) |settings| settings.committed else self.statement_timeout, .namespace = self.namespace_setting, .committed_namespace = if (self.timeout_transaction) |settings| settings.namespace_committed else self.namespace_setting, .application = self.application_name, .committed_application = if (self.timeout_transaction) |settings| settings.application_committed else self.application_name, .lake = self.lake_visibility, .committed_lake = if (self.timeout_transaction) |settings| settings.lake_committed else self.lake_visibility, .catalog = if (self.catalog_settings) |*state| try state.savepoint() else null });
                savepoint_name = null;
            },
            .release, .rollback_to => |name| {
                var index = self.savepoints.items.len;
                while (index != 0) {
                    index -= 1;
                    if (std.mem.eql(u8, name, self.savepoints.items[index].name)) {
                        if (value == .rollback_to) {
                            if (self.catalog_settings) |*state| if (self.savepoints.items[index].catalog) |snapshot| try state.rollbackTo(snapshot);
                            const epoch = self.savepoints.items[index].epoch;
                            self.discardCursorsAfter(epoch);
                            self.rollback_portal_epoch = @min(self.rollback_portal_epoch orelse epoch, epoch);
                            self.statement_timeout = self.savepoints.items[index].timeout;
                            self.namespace_setting = self.savepoints.items[index].namespace;
                            self.application_name = self.savepoints.items[index].application;
                            self.lake_visibility = self.savepoints.items[index].lake;
                            if (self.timeout_transaction) |*settings| {
                                settings.committed = self.savepoints.items[index].committed_timeout;
                                settings.namespace_committed = self.savepoints.items[index].committed_namespace;
                                settings.application_committed = self.savepoints.items[index].committed_application;
                                settings.lake_committed = self.savepoints.items[index].committed_lake;
                            }
                        }
                        const keep = index + @as(usize, if (value == .rollback_to) 1 else 0);
                        for (self.savepoints.items[keep..]) |*point| {
                            self.alloc.free(point.name);
                            if (point.catalog) |*snapshot| snapshot.deinit(self.alloc);
                        }
                        self.savepoints.shrinkRetainingCapacity(keep);
                        break;
                    }
                }
            },
        };
        if (self.status == .idle) {
            if (self.catalog_settings) |*state| state.finish((std.ascii.eqlIgnoreCase(result.command_tag, "COMMIT") or std.ascii.eqlIgnoreCase(result.command_tag, "PREPARE TRANSACTION")));
            self.clearCursorSavepoints();
        }
        if (self.status == .idle) if (self.timeout_transaction) |settings| {
            self.statement_timeout = if ((std.ascii.eqlIgnoreCase(result.command_tag, "COMMIT") or std.ascii.eqlIgnoreCase(result.command_tag, "PREPARE TRANSACTION"))) settings.committed else settings.before;
            self.namespace_setting = if ((std.ascii.eqlIgnoreCase(result.command_tag, "COMMIT") or std.ascii.eqlIgnoreCase(result.command_tag, "PREPARE TRANSACTION"))) settings.namespace_committed else settings.namespace_before;
            self.application_name = if ((std.ascii.eqlIgnoreCase(result.command_tag, "COMMIT") or std.ascii.eqlIgnoreCase(result.command_tag, "PREPARE TRANSACTION"))) settings.application_committed else settings.application_before;
            self.lake_visibility = if ((std.ascii.eqlIgnoreCase(result.command_tag, "COMMIT") or std.ascii.eqlIgnoreCase(result.command_tag, "PREPARE TRANSACTION"))) settings.lake_committed else settings.lake_before;
            self.timeout_transaction = null;
            self.transaction_namespace = null;
        };
        if (self.status == .idle) self.finishSqlCursors(std.ascii.eqlIgnoreCase(result.command_tag, "COMMIT"));
        return result;
    }

    fn showWalLevel(self: *Session, alloc: std.mem.Allocator) !backend.Result {
        if (self.status == .failed) return error.InFailedSqlTransaction;
        const level = if (self.source.vtable.open_replication_session != null or self.source.vtable.open_replication != null) "logical" else "minimal";
        const row = try alloc.dupe(std.json.Value, &.{.{ .string = level }});
        return .{
            .columns = &.{.{ .name = "wal_level", .type = .string }},
            .rows = try alloc.dupe([]const std.json.Value, &.{row}),
            .command_tag = "SHOW",
            .transaction_status = self.status,
            .session_id = self.session_id,
        };
    }

    fn setTransactionOptions(self: *Session, statement: []const u8, options: backend.TransactionOptions) !backend.Result {
        if (self.status == .failed) return error.InFailedSqlTransaction;
        if (self.status != .in_transaction or self.session_id == null) return error.NoActiveSqlTransaction;
        if (!self.snapshot_import_allowed) return error.ActiveSqlTransaction;
        const update = self.source.vtable.set_transaction_options orelse return error.UnsupportedSqlExecution;
        const identity = self.identity orelse return error.AuthenticationFailed;
        const req = self.request(statement, &.{}, &.{});
        try req.check();
        try update(self.source.context, identity, req, options);
        return .{ .command_tag = "SET", .transaction_status = self.status, .session_id = self.session_id };
    }

    fn importSnapshot(self: *Session, alloc: std.mem.Allocator, statement: []const u8, name: []const u8) !backend.Result {
        if (self.status == .failed) return error.InFailedSqlTransaction;
        if (self.status != .in_transaction or self.session_id == null) return error.NoActiveSqlTransaction;
        if (!self.snapshot_import_allowed) return error.ActiveSqlTransaction;
        const attach = self.source.vtable.import_snapshot orelse return error.UnsupportedReplicationOption;
        const identity = self.identity orelse return error.AuthenticationFailed;
        const req = self.request(statement, &.{}, &.{});
        try req.check();
        try attach(self.source.context, alloc, identity, req, name);
        self.snapshot_import_allowed = false;
        return .{ .command_tag = "SET", .transaction_status = self.status, .session_id = self.session_id };
    }

    fn executeSearchPathSetting(self: *Session, alloc: std.mem.Allocator, statement: []const u8, setting: commands.SearchPathSetting) !backend.Result {
        if (self.status == .failed) return error.InFailedSqlTransaction;
        var result: backend.Result = .{ .command_tag = if (setting == .show) "SHOW" else if (setting == .reset) "RESET" else "SET", .transaction_status = self.status, .session_id = self.session_id };
        if (setting == .show) {
            result.columns = &.{.{ .name = "search_path", .type = .string }};
            const row = try alloc.alloc(std.json.Value, 1);
            row[0] = .{ .string = if (self.namespace_setting) |*path| try path.display(alloc) else try alloc.dupe(u8, self.namespace orelse "public") };
            const rows = try alloc.alloc([]const std.json.Value, 1);
            rows[0] = row;
            result.rows = rows;
            return result;
        }
        const update = if (setting == .reset) (commands.SearchPathSetting{ .set = .{ .local = false, .path = null } }).set else setting.set;
        if (update.local and self.status != .in_transaction) return error.NoActiveSqlTransaction;
        const validate = self.source.vtable.validate_namespace orelse return error.UnsupportedSqlExecution;
        var request_value = self.request(statement, &.{}, &.{});
        request_value.namespace = if (update.path) |*value| value.first() else self.namespace orelse "public";
        request_value.search_path = update.path;
        try request_value.check();
        if (update.path) |path| {
            for (path.entries[0..path.len]) |*entry| {
                request_value.namespace = entry.slice();
                try validate(self.source.context, alloc, self.identity orelse return error.AuthenticationFailed, request_value);
            }
        } else try validate(self.source.context, alloc, self.identity orelse return error.AuthenticationFailed, request_value);
        self.namespace_setting = update.path;
        if (!update.local) if (self.timeout_transaction) |*settings| {
            settings.namespace_committed = update.path;
        };
        return result;
    }

    fn executeTimeoutSetting(self: *Session, alloc: std.mem.Allocator, setting: commands.TimeoutSetting) !backend.Result {
        if (self.status == .failed) return error.InFailedSqlTransaction;
        var result: backend.Result = .{ .command_tag = if (setting == .show) "SHOW" else if (setting == .reset) "RESET" else "SET", .transaction_status = self.status, .session_id = self.session_id };
        if (setting == .show) {
            result.columns = &.{.{ .name = "statement_timeout", .type = .string }};
            const row = try alloc.alloc(std.json.Value, 1);
            row[0] = .{ .string = try std.fmt.allocPrint(alloc, "{d}ms", .{self.statement_timeout orelse self.limits.statement_timeout_ms}) };
            const rows = try alloc.alloc([]const std.json.Value, 1);
            rows[0] = row;
            result.rows = rows;
            return result;
        }
        var update = if (setting == .reset) (commands.TimeoutSetting{ .set = .{ .local = false, .milliseconds = null } }).set else setting.set;
        if (update.milliseconds == null) update.milliseconds = self.statement_timeout_default;
        if (update.local and self.status != .in_transaction) return error.NoActiveSqlTransaction;
        // A client may shorten its deadline or request zero, but cannot remove
        // the operator-configured hard statement timeout.
        self.statement_timeout = update.milliseconds;
        if (!update.local) if (self.timeout_transaction) |*settings| {
            settings.committed = update.milliseconds;
        };
        return result;
    }

    fn executeReadRequirementsSetting(self: *Session, alloc: std.mem.Allocator, setting: commands.ReadRequirementsSetting) !backend.Result {
        if (self.status == .failed) return error.InFailedSqlTransaction;
        var result: backend.Result = .{ .command_tag = if (setting == .show) "SHOW" else if (setting == .reset) "RESET" else "SET", .transaction_status = self.status, .session_id = self.session_id };
        if (setting == .show) {
            result.columns = &.{.{ .name = "antfly.read_requirements", .type = .string }};
            const row = try alloc.alloc(std.json.Value, 1);
            row[0] = .{ .string = try std.json.Stringify.valueAlloc(alloc, self.lake_visibility, .{ .emit_null_optional_fields = false }) };
            const rows = try alloc.alloc([]const std.json.Value, 1);
            rows[0] = row;
            result.rows = rows;
            return result;
        }
        const update = if (setting == .reset) (commands.ReadRequirementsSetting{ .set = .{ .local = false, .value = .{} } }).set else setting.set;
        if (update.local and self.status != .in_transaction) return error.NoActiveSqlTransaction;
        try update.value.validate(.sql);
        self.lake_visibility = update.value;
        if (!update.local) if (self.timeout_transaction) |*settings| {
            settings.lake_committed = update.value;
        };
        return result;
    }

    fn executeLakeVisibilitySetting(self: *Session, alloc: std.mem.Allocator, setting: commands.LakeVisibilitySetting, name: []const u8) !backend.Result {
        if (self.status == .failed) return error.InFailedSqlTransaction;
        var result: backend.Result = .{ .command_tag = if (setting == .show) "SHOW" else if (setting == .reset) "RESET" else "SET", .transaction_status = self.status, .session_id = self.session_id };
        if (setting == .show) {
            const columns = try alloc.alloc(backend.Column, 1);
            columns[0] = .{ .name = name, .type = .string };
            result.columns = columns;
            const row = try alloc.alloc(std.json.Value, 1);
            row[0] = .{ .string = try alloc.dupe(u8, @tagName(self.lake_visibility.visibility orelse .committed)) };
            const rows = try alloc.alloc([]const std.json.Value, 1);
            rows[0] = row;
            result.rows = rows;
            return result;
        }
        const update = if (setting == .reset) (commands.LakeVisibilitySetting{ .set = .{ .local = false, .value = .committed } }).set else setting.set;
        if (update.local and self.status != .in_transaction) return error.NoActiveSqlTransaction;
        self.lake_visibility.visibility = if (update.value == .accepted) .accepted else .committed;
        if (!update.local) if (self.timeout_transaction) |*settings| {
            settings.lake_committed.visibility = self.lake_visibility.visibility;
        };
        return result;
    }

    fn executeApplicationNameSetting(self: *Session, alloc: std.mem.Allocator, setting: commands.ApplicationNameSetting) !backend.Result {
        if (self.status == .failed) return error.InFailedSqlTransaction;
        var result: backend.Result = .{ .command_tag = if (setting == .show) "SHOW" else if (setting == .reset) "RESET" else "SET", .transaction_status = self.status, .session_id = self.session_id };
        if (setting == .show) {
            result.columns = &.{.{ .name = "application_name", .type = .string }};
            const row = try alloc.alloc(std.json.Value, 1);
            row[0] = .{ .string = try alloc.dupe(u8, self.application_name.slice()) };
            const rows = try alloc.alloc([]const std.json.Value, 1);
            rows[0] = row;
            result.rows = rows;
            return result;
        }
        const update = if (setting == .reset) (commands.ApplicationNameSetting{ .set = .{ .local = false, .value = .{} } }).set else setting.set;
        if (update.local and self.status != .in_transaction) return error.NoActiveSqlTransaction;
        self.application_name = update.value;
        if (!update.local) if (self.timeout_transaction) |*settings| {
            settings.application_committed = update.value;
        };
        return result;
    }

    fn executeEncodingSetting(self: *Session, alloc: std.mem.Allocator, setting: commands.EncodingSetting) !backend.Result {
        if (self.status == .failed) return error.InFailedSqlTransaction;
        var result: backend.Result = .{ .command_tag = if (setting == .show) "SHOW" else if (setting == .reset) "RESET" else "SET", .transaction_status = self.status, .session_id = self.session_id };
        if (setting == .show) {
            result.columns = &.{.{ .name = "client_encoding", .type = .string }};
            const row = try alloc.alloc(std.json.Value, 1);
            row[0] = .{ .string = "UTF8" };
            const rows = try alloc.alloc([]const std.json.Value, 1);
            rows[0] = row;
            result.rows = rows;
        } else if (setting == .set and setting.set.local and self.status != .in_transaction) return error.NoActiveSqlTransaction;
        return result;
    }

    fn executeFormattingSetting(self: *Session, alloc: std.mem.Allocator, setting: commands.FormattingSetting) !backend.Result {
        if (self.status == .failed) return error.InFailedSqlTransaction;
        if (setting.local and self.status != .in_transaction) return error.NoActiveSqlTransaction;
        var result: backend.Result = .{ .command_tag = switch (setting.action) {
            .show => "SHOW",
            .set => "SET",
            .reset => "RESET",
        }, .transaction_status = self.status, .session_id = self.session_id };
        if (setting.action == .show) {
            result.columns = try alloc.dupe(backend.Column, &.{.{ .name = setting.kind.name(), .type = .string }});
            const row = try alloc.dupe(std.json.Value, &.{.{ .string = setting.kind.value() }});
            result.rows = try alloc.dupe([]const std.json.Value, &.{row});
        }
        return result;
    }

    fn startupFailure(self: *Session, err: anyerror) anyerror {
        // Before ReadyForQuery there may be no statement job to attach a
        // diagnostic. Preserve any more specific one supplied by the backend.
        if (self.diagnostic.code == null) {
            const safe = @import("antfly_local_sources").sql_errors.describe(err);
            if (safe.retryable != null) self.diagnostic.set(safe.code, safe.message, self.diagnostic.transaction_id, safe.retryable);
        }
        return err;
    }

    fn captureLoginDefaults(self: *Session) !void {
        const load = self.source.vtable.load_settings orelse return;
        const identity = self.identity orelse return error.AuthenticationFailed;
        var scratch = std.heap.ArenaAllocator.init(self.alloc);
        defer scratch.deinit();
        const login = self.request("", &.{}, &.{});
        var retries: u8 = 0;
        const raw = while (true) : (retries += 1) {
            break load(self.source.context, scratch.allocator(), identity, login) catch |err| {
                _ = scratch.reset(.free_all);
                try login.waitForCatalogReadRetry(err, retries);
                continue;
            };
        };
        var baseline = try settings_catalog.Baseline.init(self.alloc, raw);
        errdefer baseline.deinit();
        var timeout: ?u32 = null;
        for (raw.definitions, baseline.entries) |definition, entry| {
            if (std.ascii.eqlIgnoreCase(definition.name, "statement_timeout")) {
                if (entry.value != .integer) return error.InvalidSettingCatalogSnapshot;
                timeout = std.math.cast(u32, entry.value.integer) orelse return error.InvalidSettingCatalogSnapshot;
            }
        }
        self.statement_timeout_default = timeout;
        self.statement_timeout = timeout;
        self.login_defaults = baseline;
    }

    fn settingsState(self: *Session) *settings_catalog.OverlayState {
        if (self.catalog_settings == null) self.catalog_settings = settings_catalog.OverlayState.init(self.alloc);
        return &self.catalog_settings.?;
    }

    fn executeCatalogSetting(self: *Session, alloc: std.mem.Allocator, statement: []const u8, setting: commands.CatalogSetting) !backend.Result {
        if (self.status == .failed) return error.InFailedSqlTransaction;
        const load = self.source.vtable.load_settings orelse return error.UnsupportedSqlExecution;
        const identity = self.identity orelse return error.AuthenticationFailed;
        const request_ = self.request(statement, &.{}, &.{});
        try request_.check();
        const raw = try load(self.source.context, alloc, identity, request_);
        const snapshot = struct {
            pub fn read(ptr: *anyopaque, _: std.mem.Allocator, _: settings_catalog.Scope) !settings_catalog.RawSnapshot {
                return @as(*settings_catalog.RawSnapshot, @ptrCast(@alignCast(ptr))).*;
            }
        };
        var captured = raw;
        const owner: settings_catalog.Owner = .{ .ptr = &captured, .load = snapshot.read, .baseline = if (self.login_defaults) |baseline| baseline.entries else null };
        const state = self.settingsState();
        switch (setting) {
            .set => |value| {
                try state.set(owner, raw.scope, value.name, value.value, value.local);
                return .{ .command_tag = "SET", .transaction_status = self.status, .session_id = self.session_id, .notices = if (value.local and self.status != .in_transaction) &.{.{ .code = "25P01", .severity = .warning, .message = "SET LOCAL can only be used in transaction blocks" }} else &.{} };
            },
            .reset => |name| {
                try state.reset(owner, raw.scope, name);
                return .{ .command_tag = "RESET", .transaction_status = self.status, .session_id = self.session_id };
            },
            .reset_local => |name| {
                try state.resetLocal(owner, raw.scope, name);
                return .{ .command_tag = "SET", .transaction_status = self.status, .session_id = self.session_id, .notices = if (self.status != .in_transaction) &.{.{ .code = "25P01", .severity = .warning, .message = "SET LOCAL can only be used in transaction blocks" }} else &.{} };
            },
            .show => |name| {
                var view = try settings_catalog.View.capture(alloc, owner, raw.scope, state.values());
                defer view.deinit();
                const item = try view.resolve(name);
                const rendered = switch (item.value) {
                    .string => |value| try alloc.dupe(u8, value),
                    .integer => |value| try std.fmt.allocPrint(alloc, "{d}", .{value}),
                    .boolean => |value| try alloc.dupe(u8, if (value) "on" else "off"),
                };
                const row = try alloc.alloc(std.json.Value, 1);
                row[0] = .{ .string = rendered };
                const rows = try alloc.alloc([]const std.json.Value, 1);
                rows[0] = row;
                const columns = try alloc.alloc(backend.Column, 1);
                columns[0] = .{ .name = name, .type = .string };
                return .{ .command_tag = "SHOW", .transaction_status = self.status, .session_id = self.session_id, .columns = columns, .rows = rows };
            },
        }
    }

    fn executeResetAll(self: *Session) !backend.Result {
        if (self.status == .failed) return error.InFailedSqlTransaction;
        self.statement_timeout = self.statement_timeout_default;
        self.namespace_setting = null;
        self.application_name = .{};
        self.lake_visibility = .{};
        if (self.catalog_settings) |*state| state.resetAll();
        // RESET ALL is a session-level change even inside a transaction.
        // Savepoint snapshots can still roll it back locally; a committed
        // transaction publishes the reset values.
        if (self.timeout_transaction) |*settings| {
            settings.committed = null;
            settings.namespace_committed = null;
            settings.application_committed = .{};
            settings.lake_committed = .{};
        }
        return .{ .command_tag = "RESET", .transaction_status = self.status, .session_id = self.session_id };
    }

    fn executeDiscardAll(self: *Session) !backend.Result {
        if (self.status == .failed) return error.InFailedSqlTransaction;
        if (self.status != .idle) return error.ActiveSqlTransaction;
        if (self.source.vtable.discard_connection) |discard| {
            try discard(self.source.context, self.alloc, self.identity orelse return error.AuthenticationFailed, self.request("DISCARD ALL", &.{}, &.{}));
        }
        _ = try self.executeResetAll();
        // The current extended-protocol portal may own the statement and
        // result being serialized. Release resources only after CommandComplete.
        self.sequence_state.discard();
        self.discard_after_reply = true;
        return .{ .command_tag = "DISCARD ALL", .transaction_status = .idle, .session_id = self.session_id };
    }

    fn finishDiscardAll(self: *Session) void {
        if (!self.discard_after_reply) return;
        self.discard_after_reply = false;
        self.clearPortals();
        self.clearSqlCursors();
        self.clearPrepared();
    }

    fn replicationNow(self: *Session) i64 {
        return @intCast(std.Io.Clock.awake.now(self.io).nanoseconds);
    }
    fn replicationRequest(self: *Session, statement: []const u8, deadline: i64) backend.Request {
        var request_value = self.request(statement, &.{}, &.{});
        request_value.deadline.raw.nanoseconds = @min(deadline, self.replicationNow() +| @as(i64, self.limits.replication_callback_ms) * std.time.ns_per_ms);
        return request_value;
    }
    fn replicationTick(io: std.Io, ms: u32) std.Io.Cancelable!void {
        try io.sleep(.fromMilliseconds(ms), .awake);
    }
    fn replicationWrite(self: *Session, bytes: []const u8, deadline: i64) !void {
        self.setAbsoluteDeadline(@min(deadline, self.replicationNow() +| @as(i64, self.limits.replication_write_ms) * std.time.ns_per_ms));
        try self.writer.writeAll(bytes);
        try self.writer.flush();
        self.setAbsoluteDeadline(deadline);
    }
    fn replicationKeepalive(self: *Session, a: std.mem.Allocator, end: pgoutput.Lsn, reply: bool, deadline: i64) !void {
        const bytes = try pgoutput.copyData(a, .{ .keepalive = .{ .end = end, .server_time = try pgoutput.postgresTime(std.Io.Clock.real.now(self.io).nanoseconds), .request_reply = reply } }, replication_frame_bytes);
        defer a.free(bytes);
        try self.replicationWrite(bytes, deadline);
    }
    fn replicationCopy(self: *Session, a: std.mem.Allocator, statement: []const u8, owner: backend.ReplicationSession, command_value: replication_commands.Command) !void {
        // Another connection can drop or resume this slot as soon as it
        // receives CopyDone. Drain publication and run the lease release
        // before exposing that completion, including on unbuffered writers.
        const deadline = try self.runReplicationStream(a, statement, owner, command_value);
        self.setAbsoluteDeadline(@min(deadline, self.replicationNow() +| @as(i64, self.limits.replication_write_ms) * std.time.ns_per_ms));
        try self.message('c', "");
        try self.command("COPY 0");
        try self.command("START_REPLICATION");
        try self.writer.flush();
        self.replication_copy_active = false;
    }

    fn runReplicationStream(self: *Session, a: std.mem.Allocator, statement: []const u8, owner: backend.ReplicationSession, command_value: replication_commands.Command) !i64 {
        const limits = self.limits;
        if (limits.replication_timeout_ms == 0 or limits.replication_keepalive_ms == 0 or limits.replication_keepalive_ms >= limits.replication_timeout_ms or limits.replication_poll_ms == 0 or limits.replication_callback_ms == 0 or limits.replication_write_ms == 0) return error.InvalidParameter;
        var deadline = self.replicationNow() +| @as(i64, limits.replication_timeout_ms) * std.time.ns_per_ms;
        var request_value = self.replicationRequest(statement, deadline);
        const stream = try owner.openStream(a, request_value, command_value.start);
        defer stream.close(stream.context);
        if (@backingInt(stream.initial_lsn) == 0 or @backingInt(stream.resume_lsn) < @backingInt(stream.initial_lsn) or @backingInt(stream.resume_lsn) > @backingInt(stream.initial_end_lsn)) return error.InvalidResult;
        try owner.authorizeRequest(a, request_value, command_value);
        var sent = stream.initial_lsn;
        var observed_end = stream.initial_end_lsn;
        var feedback_ceiling = stream.resume_lsn;
        var last_keepalive = self.replicationNow();
        var idle_poll_ms = limits.replication_poll_ms;
        var deferred_poll_ms = limits.replication_poll_ms;
        const max_idle_poll_ms = @max(limits.replication_poll_ms, 1000);
        const Outcome = union(enum) { input: anyerror!replication_input.Input, tick: std.Io.Cancelable!void };
        var outcomes: [2]Outcome = undefined;
        var select = std.Io.Select(Outcome).init(self.io, &outcomes);
        defer while (select.cancel()) |remaining| switch (remaining) {
            .input => |result| {
                var value = result catch continue;
                value.deinit(self.alloc);
            },
            .tick => {},
        };
        try select.concurrent(.input, replication_input.read, .{ self.alloc, self.reader, self.identity.?.renewable });
        try select.concurrent(.tick, replicationTick, .{ self.io, @as(u32, 0) });
        self.replication_copy_active = true;
        self.setAbsoluteDeadline(deadline);
        // Text format, no ordinary COPY column descriptors.
        try self.message('W', &.{ 0, 0, 0 });
        try self.writer.flush();
        while (true) {
            request_value = self.replicationRequest(statement, deadline);
            try request_value.check();
            const outcome = try select.await();
            request_value = self.replicationRequest(statement, deadline);
            try request_value.check();
            switch (outcome) {
                .input => |result| {
                    var input_value = try result;
                    defer input_value.deinit(self.alloc);
                    switch (input_value) {
                        .done => break,
                        .terminate => return error.EndOfStream,
                        .abort => return error.QueryCanceled,
                        .renew => |bytes| {
                            try self.applyRenewal(bytes);
                            try owner.authorizeRequest(a, request_value, command_value);
                        },
                        .feedback => |feedback| {
                            // LSNs are untrusted peer claims. Do not pass a
                            // future position to a slot which may already have
                            // reserved a larger, still-unsent transaction.
                            if (@backingInt(feedback.flushed) > @backingInt(feedback_ceiling) or @backingInt(feedback.written) > @backingInt(feedback_ceiling) or @backingInt(feedback.applied) > @backingInt(feedback_ceiling)) return error.ProtocolViolation;
                            var scratch = std.heap.ArenaAllocator.init(self.alloc);
                            defer scratch.deinit();
                            self.setAbsoluteDeadline(deadline);
                            try owner.authorizeRequest(scratch.allocator(), request_value, command_value);
                            stream.applyFeedback(scratch.allocator(), self.replicationRequest(statement, deadline), feedback) catch |err| {
                                if (err != error.ReplicationFeedbackDeferred or self.cancel_requested.load(.acquire) or self.replicationNow() >= deadline) return err;
                                try select.concurrent(.input, replication_input.read, .{ self.alloc, self.reader, self.identity.?.renewable });
                                continue;
                            };
                            try owner.authorizeRequest(scratch.allocator(), self.replicationRequest(statement, deadline), command_value);
                            deadline = self.replicationNow() +| @as(i64, limits.replication_timeout_ms) * std.time.ns_per_ms;
                            self.setAbsoluteDeadline(deadline);
                            if (feedback.request_reply) {
                                try self.replicationKeepalive(scratch.allocator(), sent, false, deadline);
                                last_keepalive = self.replicationNow();
                            }
                        },
                    }
                    try select.concurrent(.input, replication_input.read, .{ self.alloc, self.reader, self.identity.?.renewable });
                },
                .tick => |result| {
                    try result;
                    var scratch = std.heap.ArenaAllocator.init(self.alloc);
                    defer scratch.deinit();
                    // The read has a cooperative callback budget. Timing it
                    // out must not trigger the connection watchdog before the
                    // reader can report a retryable result.
                    self.setAbsoluteDeadline(deadline);
                    try owner.authorizeRequest(scratch.allocator(), request_value, command_value);
                    var poll = stream.readMessage(scratch.allocator(), self.replicationRequest(statement, deadline), sent, pgoutput.max_message_bytes) catch |err| {
                        if (err == error.ReplicationReadDeferred and !self.cancel_requested.load(.acquire) and self.replicationNow() < deadline) {
                            // The backend guarantees that this failure moved
                            // no cursor. Require a fresh authorized read before
                            // emitting data or a keepalive for this position.
                            self.setAbsoluteDeadline(deadline);
                            try select.concurrent(.tick, replicationTick, .{ self.io, deferred_poll_ms });
                            deferred_poll_ms = @min(deferred_poll_ms *| 2, max_idle_poll_ms);
                            continue;
                        }
                        std.log.debug("PostgreSQL replication poll failed err={s}", .{@errorName(err)});
                        return err;
                    };
                    defer poll.deinit();
                    deferred_poll_ms = limits.replication_poll_ms;
                    if (@backingInt(poll.end_lsn) < @backingInt(observed_end)) return error.InvalidResult;
                    observed_end = poll.end_lsn;
                    try owner.authorizeRequest(scratch.allocator(), self.replicationRequest(statement, deadline), command_value);
                    self.setAbsoluteDeadline(deadline);
                    if (poll.chunk != null and poll.chunks.len != 0) return error.InvalidResult;
                    const chunks = if (poll.chunk) |chunk| &[_]backend.ReplicationChunk{chunk} else poll.chunks;
                    for (chunks) |chunk| {
                        if (@backingInt(chunk.start_lsn) != @backingInt(sent) or chunk.bytes.len == 0 or chunk.bytes.len > pgoutput.max_message_bytes) return error.InvalidResult;
                        const next = std.math.add(u64, @backingInt(sent), chunk.bytes.len) catch return error.InvalidResult;
                        if (next > @backingInt(observed_end)) return error.InvalidResult;
                        const header = try pgoutput.walHeader(.{ .start = chunk.start_lsn, .end = observed_end, .server_time = try pgoutput.postgresTime(std.Io.Clock.real.now(self.io).nanoseconds), .payload = chunk.bytes });
                        self.setAbsoluteDeadline(@min(deadline, self.replicationNow() +| @as(i64, limits.replication_write_ms) * std.time.ns_per_ms));
                        try self.writer.writeAll(&header);
                        try self.writer.writeAll(chunk.bytes);
                        try self.writer.flush();
                        self.setAbsoluteDeadline(deadline);
                        sent = @fromBackingInt(next);
                        if (next > @backingInt(feedback_ceiling)) feedback_ceiling = sent;
                    }
                    if (self.replicationNow() - last_keepalive >= @as(i64, limits.replication_keepalive_ms) * std.time.ns_per_ms) {
                        // Logical clients can acknowledge the keepalive LSN.
                        // Pending spool bytes are not yet eligible for feedback.
                        try self.replicationKeepalive(scratch.allocator(), sent, true, deadline);
                        last_keepalive = self.replicationNow();
                    }
                    const elapsed_ms: u32 = @intCast(@min(@as(i64, limits.replication_keepalive_ms), @divTrunc(@max(0, self.replicationNow() - last_keepalive), std.time.ns_per_ms)));
                    const delay: u32 = if (chunks.len != 0) 0 else @min(idle_poll_ms, @max(1, limits.replication_keepalive_ms - elapsed_ms));
                    idle_poll_ms = if (chunks.len != 0) limits.replication_poll_ms else @min(idle_poll_ms *| 2, max_idle_poll_ms);
                    try select.concurrent(.tick, replicationTick, .{ self.io, delay });
                },
            }
        }
        // The input task stopped exactly at CopyDone. Deferred cancellation
        // joins the timer before the stream closes and leaves pipelined input
        // for the next command.
        return deadline;
    }

    fn replicationCommand(self: *Session, a: std.mem.Allocator, statement: []const u8, command_value: replication_commands.Command) !void {
        const owner = self.replication orelse return error.UnsupportedReplicationMode;
        if (self.status != .idle or self.session_id != null) return error.ActiveSqlTransaction;
        self.replication_administration = true;
        const request_value = self.request(statement, &.{}, &.{});
        try request_value.check();
        try owner.authorizeRequest(a, request_value, command_value);
        if (command_value == .start) {
            try self.replicationCopy(a, statement, owner, command_value);
            return;
        }
        const mutates = command_value != .identify_system;
        // Logical slot administration does not create a SQL transaction
        // completion receipt. The replication owner handles uncertain outcomes.
        var result = try owner.executeCommand(a, request_value, command_value);
        defer result.deinit();
        self.mutation_ack_pending = mutates and result.mutation_outcome == .committed;
        const expected: []const u8 = switch (command_value) {
            .identify_system => "IDENTIFY_SYSTEM",
            .create_slot => "CREATE_REPLICATION_SLOT",
            .drop_slot => "DROP_REPLICATION_SLOT",
            .start => unreachable,
        };
        const columns: []const []const u8 = switch (command_value) {
            .identify_system => &.{ "systemid", "timeline", "xlogpos", "dbname" },
            .create_slot => &.{ "slot_name", "consistent_point", "snapshot_name", "output_plugin" },
            .drop_slot => &.{},
            .start => unreachable,
        };
        if (!std.mem.eql(u8, result.command_tag, expected) or result.transaction_status != .idle or result.session_id != null or result.continuation != null or result.transaction_id != null or result.ddl_receipt_json != null or result.rows_affected != 0 or result.columns.len != columns.len or result.rowCount() != @as(usize, if (command_value == .drop_slot) 0 else 1) or (if (mutates) result.mutation_outcome != .committed else result.mutation_outcome != null)) return error.InvalidResult;
        if (result.columns.len > self.limits.columns or result.rowCount() > self.limits.result_rows) return error.ProgramLimitExceeded;
        for (result.rows) |row| if (row.len != columns.len) return error.InvalidResult;
        for (result.columns, columns, 0..) |column, name, index| {
            const kind: backend.Type = if (command_value == .identify_system and index == 1) .integer else .string;
            if (!std.mem.eql(u8, column.name, name) or column.type != kind or column.element_type != null or column.numeric_modifier != null) return error.InvalidResult;
        }
        if (command_value == .create_slot) {
            const create = command_value.create_slot;
            // Administration results are one materialized row. Validate the
            // exact values that will go on the wire before sending metadata.
            if (result.cells != null) return error.InvalidResult;
            const name = try result.cell(a, 0, 0);
            const point = try result.cell(a, 0, 1);
            const snapshot = try result.cell(a, 0, 2);
            const plugin = try result.cell(a, 0, 3);
            if (name.sql_null or name.value != .string or !std.mem.eql(u8, name.value.string, create.slot)) return error.InvalidResult;
            if (point.sql_null or point.value != .string) return error.InvalidResult;
            const lsn = replication_commands.parseLsn(point.value.string) catch return error.InvalidResult;
            if (@backingInt(lsn) == 0) return error.InvalidResult;
            if (plugin.sql_null or plugin.value != .string or !std.mem.eql(u8, plugin.value.string, "pgoutput")) return error.InvalidResult;
            switch (create.snapshot) {
                .export_snapshot => if (snapshot.sql_null or snapshot.value != .string or snapshot.value.string.len == 0 or std.mem.indexOfScalar(u8, snapshot.value.string, 0) != null) return error.InvalidResult,
                .use_snapshot, .nothing => if (!snapshot.sql_null) return error.InvalidResult,
            }
        }
        owner.authorizeRequest(a, request_value, command_value) catch |err| {
            if (mutates) self.diagnostic.set("40003", "replication command committed; authorization changed before reply; inspect slot state", null, null);
            return err;
        };
        if (result.columns.len != 0) try self.rowDescription(result.columns, &.{});
        try self.dataResult(result, &.{});
        try self.complete(result);
    }

    fn acquireTransactionSlot(self: *Session) !void {
        const pool = self.pool orelse return;
        if (self.slot.held) return;
        if (try pool.tryAcquire(self.io, &self.slot)) return;
        const hard = self.deadline_ns.load(.acquire);
        const deadline = self.executionDeadline();
        const queue_deadline = @min(deadline, std.Io.Clock.awake.now(self.io).nanoseconds + @as(i96, pool.wait_timeout_ms) * std.time.ns_per_ms);
        // Bound the watchdog by the effective wait and one output deadline.
        // A large configured queue timeout must not pin a failed response.
        if (self.timer) |timer| timer.update(self.io, @as(i64, @intCast(queue_deadline)) +| @as(i64, self.limits.statement_timeout_ms) * std.time.ns_per_ms);
        try pool.wait(self.io, &self.slot, &self.cancel_requested, .{ .clock = .awake, .raw = .{ .nanoseconds = queue_deadline } });
        if (std.Io.Clock.awake.now(self.io).nanoseconds >= deadline) {
            pool.release(self.io, &self.slot);
            return error.QueryCanceled;
        }
        if (self.timer) |timer| timer.update(self.io, hard);
    }

    fn dispatch(self: *Session, tag: u8, payload: []const u8) !void {
        if (tag == 'Q' or tag == 'E') if (self.logical) |logical| if (logical.vtable.command_boundary) |boundary| boundary(logical.ptr);
        var cursor = Cursor{ .bytes = payload };
        // Only the session thread dispatches frames. Keep CancelRequest live
        // through binding, opening a reader, materializing and sending pages.
        const active = tag == 'Q' or tag == 'P' or tag == 'B' or tag == 'D' or tag == 'E';
        if (active) {
            self.cancel_requested.store(false, .release);
            try self.checkConnection();
            self.executing.store(true, .release);
        }
        defer if (active) self.executing.store(false, .release);
        if (active and tag != 'Q') try self.acquireTransactionSlot();
        switch (tag) {
            'Q' => {
                self.read_receipt_budget = .{};
                const statement = try cursor.string();
                try cursor.finish();
                self.removePortal("");
                self.removePrepared("");
                if (try commands.isEmptyQuery(statement)) {
                    try self.message('I', "");
                } else {
                    // SQL EXECUTE also carries parameter expressions on the
                    // simple-query path. Their decoded values are per call.
                    var transient: @import("antfly_local_sources").sql_memory_budget = .{
                        .backing = self.alloc,
                        .limit = std.math.maxInt(usize),
                        .erase_on_free = true,
                    };
                    var arena = std.heap.ArenaAllocator.init(transient.allocator());
                    defer arena.deinit();
                    if (self.logical) |logical| {
                        if (try @import("logical_replication_commands.zig").parse(arena.allocator(), statement)) |replication_command| {
                            if (self.status != .idle) {
                                self.diagnostic.set("25001", "Logical replication commands cannot run inside a transaction block.", null, false);
                                return error.SqlDdlInsideTransaction;
                            }
                            const result = try logical.vtable.command(logical.ptr, arena.allocator(), self.request(statement, &.{}, &.{}), replication_command);
                            try @import("logical_replication_frontend.zig").reply(arena.allocator(), self.writer, result);
                            if (result == .started) try self.logicalCopyBoth(logical);
                            try self.ready();
                            return;
                        }
                    }
                    const sql = std.mem.trim(u8, statement, " \t\r\n");
                    const clear_path = std.ascii.eqlIgnoreCase(sql, "SELECT pg_catalog.set_config('search_path', '', false);");
                    const directory_mode = std.ascii.eqlIgnoreCase(sql, "SHOW data_directory_mode");
                    if ((self.replication != null or self.logical != null) and self.status == .idle and (clear_path or directory_mode)) {
                        // These commands expose only connection-local settings.
                        // Both logical backends have authorized startup.
                        if (self.replication) |owner|
                            try owner.authorizeRequest(arena.allocator(), self.request(statement, &.{}, &.{}), null);
                        if (clear_path) self.namespace_setting = .{};
                        const result: backend.Result = if (clear_path) .{
                            .columns = &.{.{ .name = "set_config", .type = .string }},
                            .rows = &.{&.{.{ .string = "" }}},
                            .command_tag = "SELECT 1",
                        } else .{
                            // PostgreSQL tools use this value to set the
                            // client output umask. Report owner-only access.
                            .columns = &.{.{ .name = "data_directory_mode", .type = .string }},
                            .rows = &.{&.{.{ .string = "0700" }}},
                            .command_tag = "SHOW",
                        };
                        try self.rowDescription(result.columns, &.{});
                        try self.dataResult(result, &.{});
                        try self.complete(result);
                        try self.ready();
                        return;
                    }
                    if (replication_commands.recognizes(statement)) {
                        if (self.replication_mode != .logical) return error.UnsupportedReplicationMode;
                        var parsed = (try replication_commands.parse(arena.allocator(), statement)) orelse return error.PgReplicationSyntax;
                        defer parsed.deinit();
                        try self.replicationCommand(arena.allocator(), statement, parsed.command);
                        try self.ready();
                        return;
                    }
                    try self.acquireTransactionSlot();
                    if (try self.sessionCommand(arena.allocator(), statement)) {
                        if (self.status == .idle) {
                            self.finishSqlCursors(false);
                        }
                        try self.ready();
                        return;
                    }
                    if (commands.isCopy(statement)) {
                        const description = try self.describeTyped(arena.allocator(), statement, &.{}, &.{});
                        if (description.copy_in != null) {
                            try self.copyIn(arena.allocator(), description, &.{}, null);
                            self.copy_sync_received = false;
                            try self.ready();
                            return;
                        }
                    }
                    if (try self.simpleStream(statement)) {
                        try self.ready();
                        return;
                    }
                    var result = try self.executeCells(arena.allocator(), statement, &.{}, &.{}, &.{}, null, null, null, null, .if_select);
                    defer result.deinit();
                    try self.deliverSimpleResult(result, self.request(statement, &.{}, &.{}));
                    self.finishDiscardAll();
                }
                if (self.status == .idle) {
                    self.finishSqlCursors(false);
                }
                try self.ready();
            },
            'P' => {
                const name = try cursor.string();
                const statement = try cursor.string();
                const count = try cursor.int(u16);
                if (count > self.limits.parameters) return error.ProgramLimitExceeded;
                if (name.len != 0 and self.prepared.contains(name)) return error.DuplicatePreparedStatement;
                if (!self.prepared.contains(name)) try self.requirePreparedSlot();
                var arena = std.heap.ArenaAllocator.init(self.retainedValuesAllocator());
                var transferred = false;
                errdefer if (!transferred) arena.deinit();
                const a = arena.allocator();
                const declared = try a.alloc(u32, count);
                const types = try a.alloc(backend.Type, count);
                const descriptors = try a.alloc(backend.Parameter, count);
                for (declared, types, descriptors) |*oid, *kind, *descriptor| {
                    oid.* = try cursor.int(u32);
                    if (oid.* >= 16386 and oid.* % 2 == 0 and self.source.vtable.native_parameters) {
                        kind.* = .unknown;
                        descriptor.* = .{};
                    } else {
                        kind.* = try values.fromOid(oid.*);
                        descriptor.* = try values.parameterFromOid(oid.*);
                    }
                }
                try cursor.finish();
                const owned_statement = try a.dupe(u8, statement);
                const description = try self.describeTypedOids(a, owned_statement, types, descriptors, declared);
                if (count > description.parameter_types.len) return error.InvalidParameter;
                const oids = try a.alloc(u32, description.parameter_types.len);
                for (oids, description.parameter_types, 0..) |*oid, kind, index| {
                    if (index < declared.len and declared[index] >= 16386) {
                        if (description.parameter_descriptors.len != oids.len or try values.parameterOid(description.parameter_descriptors[index]) != declared[index]) return error.InvalidParameter;
                    }
                    oid.* = if (index < declared.len and declared[index] != 0) declared[index] else if (description.parameter_descriptors.len == oids.len) try values.parameterOid(description.parameter_descriptors[index]) else try values.oid(kind);
                }
                const owned_name = try self.retainedAllocator().dupe(u8, name);
                errdefer if (!transferred) self.retainedAllocator().free(owned_name);
                self.removePrepared(name);
                if (name.len == 0) self.removePortal("");
                const namespace = try a.dupe(u8, self.request_namespace orelse self.effectiveNamespace());
                try self.prepared.put(self.retainedAllocator(), owned_name, .{ .arena = arena, .statement = owned_statement, .parameter_oids = oids, .description = description, .namespace = namespace, .search_path = self.effectiveSearchPath() });
                transferred = true;
                try self.message('1', "");
            },
            'B' => {
                const name = try cursor.string();
                const statement_name = try cursor.string();
                const statement = self.prepared.getPtr(statement_name) orelse return error.InvalidStatementName;
                if (name.len != 0 and self.portals.contains(name)) return error.DuplicatePortal;
                if (!self.portals.contains(name) and self.portals.count() >= self.limits.portals) return error.ProgramLimitExceeded;
                // Decoded JSON arrays retain their allocator. Initialize the
                // portal's arena at its final address before any decoding.
                const portal = try self.retainedAllocator().create(Portal);
                var transferred = false;
                errdefer if (!transferred) self.retainedAllocator().destroy(portal);
                portal.* = .{ .arena = .init(self.retainedValuesAllocator()), .statement = "", .parameters = &.{}, .types = &.{}, .formats = &.{}, .description = .{ .columns = &.{} } };
                errdefer if (!transferred) portal.arena.deinit();
                const a = portal.arena.allocator();
                const current = description: {
                    var scratch = std.heap.ArenaAllocator.init(self.alloc);
                    defer scratch.deinit();
                    break :description try self.preparedDescription(statement, scratch.allocator());
                };
                var admission_request = self.request(statement.statement, &.{}, &.{});
                const Admission = struct {
                    fn check(raw: ?*anyopaque) anyerror!void {
                        const request_: *backend.Request = @ptrCast(@alignCast(raw.?));
                        try request_.check();
                    }
                };
                var parameter_work: @import("antfly_local_sources").sql_numeric_value.Context = .{
                    .alloc = a,
                    .remaining = self.limits.parameter_work,
                    .checkpoint = Admission.check,
                    .ptr = &admission_request,
                };
                try parameter_work.charge(0);
                const format_count = try cursor.int(u16);
                if (format_count > self.limits.parameters) return error.ProgramLimitExceeded;
                const formats = try a.alloc(u16, format_count);
                for (formats) |*format| {
                    format.* = try cursor.int(u16);
                    if (format.* > 1) return error.UnsupportedParameterFormat;
                }
                const count = try cursor.int(u16);
                if (count != statement.parameter_oids.len or (formats.len > 1 and formats.len != count)) return error.InvalidParameter;
                const parameters = try a.alloc(std.json.Value, count);
                const types = try a.alloc(backend.Type, count);
                const frames = @import("antfly_local_sources").sql_parameter_frame;
                const input_descriptors = try a.alloc(backend.Parameter, count);
                for (input_descriptors, statement.parameter_oids, 0..) |*descriptor, type_oid, index| {
                    descriptor.* = if (current.parameter_descriptors.len == count) current.parameter_descriptors[index] else try values.parameterFromOid(type_oid);
                    if (try values.parameterOid(descriptor.*) != type_oid) return error.InvalidParameter;
                    if ((descriptor.enum_view != null or descriptor.domainView() != null) and !self.source.vtable.native_parameters) return error.UnsupportedParameterType;
                }
                const needs_owner = self.source.vtable.native_parameters and for (input_descriptors) |descriptor| {
                    if (descriptor.kind == .array or descriptor.kind == .json) break true;
                } else false;
                // Ordinary scalars need no extra region/refcount. Compact
                // arrays and managed JSON containers require a stable owner.
                const parameter_owner = if (needs_owner) try frames.Ingress.create(self.retainedAllocator(), (frames.Limits{}).bytes) else null;
                if (parameter_owner) |owner| owner.budget.erase_on_free = true;
                errdefer if (!transferred) if (parameter_owner) |owner| owner.release();
                const parameter_alloc = if (parameter_owner) |owner| owner.allocator() else a;
                const native_cells = if (self.source.vtable.native_parameters) try parameter_alloc.alloc(@import("antfly_local_sources").sql_scalar.Datum, count) else null;
                for (parameters, types, statement.parameter_oids, 0..) |*parameter, *kind, oid, index| {
                    try parameter_work.charge(1);
                    kind.* = try values.parameterKind(input_descriptors[index]);
                    const len = try cursor.int(i32);
                    if (len == -1) {
                        parameter.* = .null;
                        if (native_cells) |cells| cells[index] = .{};
                        continue;
                    }
                    if (len < 0) return error.ProtocolViolation;
                    const parameter_bytes = try cursor.take(@intCast(len));
                    if (native_cells) |cells| {
                        cells[index] = values.decodeNativeDescriptor(parameter_alloc, input_descriptors[index], formatAt(formats, index), parameter_bytes, &parameter_work) catch |err| {
                            if (parameter_owner) |owner| if (owner.budget.isExhausted()) return error.ProgramLimitExceeded;
                            return err;
                        };
                        parameter.* = .null;
                    } else parameter.* = try values.decodeWithContext(a, oid, formatAt(formats, index), parameter_bytes, &parameter_work);
                }
                const result_count = try cursor.int(u16);
                if (result_count > self.limits.columns or (result_count > 1 and result_count != statement.description.columns.len)) return error.UnsupportedResultFormat;
                const result_formats = try a.alloc(u16, result_count);
                for (result_formats) |*format| {
                    format.* = try cursor.int(u16);
                    if (format.* > 1) return error.UnsupportedResultFormat;
                }
                try cursor.finish();
                const text = try a.dupe(u8, statement.statement);
                const description = backend.Description{
                    .cursor_readable = current.cursor_readable,
                    .copy_out = if (current.copy_out) |options| try options.clone(a) else null,
                    .copy_in = if (current.copy_in) |input| try input.cloneLeaky(a) else null,
                    .stamp = current.stamp,
                    .is_select = current.is_select,
                    .columns = try cloneColumns(a, current.columns),
                    .parameter_types = types,
                    .parameter_descriptors = try backend.cloneParametersLeaky(a, current.parameter_descriptors),
                    .binding_guard = if (current.binding_guard) |guard| try a.dupe(u8, guard) else null,
                    .setting_epoch = current.setting_epoch,
                };
                const owned_name = try self.retainedAllocator().dupe(u8, name);
                errdefer if (!transferred) self.retainedAllocator().free(owned_name);
                const namespace = try a.dupe(u8, statement.namespace);
                self.cursor_epoch = try self.nextCursorEpoch();
                portal.creation_epoch = self.cursor_epoch;
                portal.statement = text;
                portal.parameters = parameters;
                portal.parameter_cells = native_cells;
                portal.parameter_owner = parameter_owner;
                portal.types = types;
                portal.formats = result_formats;
                portal.description = description;
                portal.namespace = namespace;
                portal.search_path = statement.search_path;
                if (try commands.parse(a, text, self.limits.parameters)) |command_| switch (command_) {
                    .fetch_cursor, .declare_cursor, .close_cursor => portal.cursor_command = command_,
                    else => {},
                };
                // Complete every fallible preparation before retiring an
                // existing unnamed portal. Publication itself cannot allocate.
                try self.portals.ensureUnusedCapacity(self.retainedAllocator(), 1);
                self.removePortal(name);
                self.portals.putAssumeCapacityNoClobber(owned_name, portal);
                transferred = true;
                try self.message('2', "");
            },
            'D' => {
                const target = try cursor.int(u8);
                const name = try cursor.string();
                try cursor.finish();
                switch (target) {
                    'S' => {
                        const prepared = self.prepared.getPtr(name) orelse return error.InvalidStatementName;
                        var arena = std.heap.ArenaAllocator.init(self.alloc);
                        defer arena.deinit();
                        const description = try self.preparedDescription(prepared, arena.allocator());
                        var bytes = std.Io.Writer.Allocating.init(self.alloc);
                        defer bytes.deinit();
                        try bytes.writer.writeInt(u16, @intCast(prepared.parameter_oids.len), .big);
                        for (prepared.parameter_oids) |oid| try bytes.writer.writeInt(u32, oid, .big);
                        try self.message('t', bytes.written());
                        if (description.copy_out != null or description.copy_in != null) try self.message('n', "") else try self.rowDescription(description.columns, &.{});
                    },
                    'P' => {
                        const portal = self.portals.get(name) orelse return error.InvalidPortalName;
                        if (portal.failed) return error.PortalExecutionFailed;
                        const previous_namespace = self.request_namespace;
                        const previous_path = self.request_search_path;
                        self.request_namespace = portal.namespace;
                        self.request_search_path = portal.search_path;
                        defer self.request_namespace = previous_namespace;
                        defer self.request_search_path = previous_path;
                        var scratch = std.heap.ArenaAllocator.init(self.alloc);
                        defer scratch.deinit();
                        const current = try self.checkedPortalDescription(scratch.allocator(), portal, true, false);
                        var req = self.request(portal.statement, portal.parameters, portal.types);
                        req.binding_guard = portal.description.binding_guard;
                        req.setting_epoch = portal.description.setting_epoch;
                        if (portal.stream_opened) req.session_id = portal.session_id;
                        if (portal.stream) |stream| {
                            const check = stream.validate orelse return error.UnsupportedSqlExecution;
                            try check(stream.context, scratch.allocator(), req);
                        } else if (portal.result) |result| {
                            if (result.cursor_authority) |authority| {
                                try authority.validate(authority.ptr, scratch.allocator(), self.identity orelse return error.AuthenticationFailed, req, false);
                            }
                        }
                        try req.check();
                        // Only the value stamp is reusable. The original guard
                        // belongs to the captured reader and lives in its arena.
                        portal.describe_stamp = current.stamp;
                        if (portal.description.copy_out != null or portal.description.copy_in != null) try self.message('n', "") else try self.rowDescription(portal.description.columns, portal.formats);
                    },
                    else => return error.ProtocolViolation,
                }
            },
            'E' => {
                const name = try cursor.string();
                const requested = try cursor.int(i32);
                if (requested < 0) return error.ProtocolViolation;
                try cursor.finish();
                const portal = self.portals.get(name) orelse return error.InvalidPortalName;
                const previous_namespace = self.request_namespace;
                const previous_search_path = self.request_search_path;
                self.request_namespace = portal.namespace;
                defer self.request_namespace = previous_namespace;
                self.request_search_path = portal.search_path;
                defer self.request_search_path = previous_search_path;
                if (portal.failed) return error.PortalExecutionFailed;
                portal.failed = true;
                errdefer if (portal.stream) |stream| {
                    stream.close(stream.context);
                    portal.stream = null;
                };
                if (portal.cursor_command != null) {
                    try self.executeCursorPortal(portal, @intCast(requested));
                    portal.failed = false;
                    return;
                }
                if (!portal.stream_opened) {
                    self.read_receipt_budget = .{};
                    const guarded = try self.tryOpenGuardedSelect(portal);
                    if (guarded != .opened)
                        portal.description = try self.checkedPortalDescription(portal.arena.allocator(), portal, false, guarded == .stale);
                    portal.describe_stamp = portal.description.stamp;
                    portal.stream_opened = true;
                    if (portal.description.copy_in != null) {
                        try self.copyIn(portal.arena.allocator(), portal.description, portal.parameters, portal.parameter_cells);
                        portal.stream_complete = true;
                        portal.failed = false;
                        if (self.copy_sync_received) {
                            self.copy_sync_received = false;
                            try self.ready();
                        }
                        return;
                    }
                    if (self.session_id) |id| portal.session_id = try portal.arena.allocator().dupe(u8, id);
                    if ((guarded == .recheck or guarded == .stale) and self.source.vtable.open_stream != null and
                        try commands.settingCommand(portal.arena.allocator(), portal.statement) == null)
                        try self.openPortalStream(portal, null);
                }
                if (portal.description.copy_in != null and portal.stream_complete) return error.PortalExecutionFailed;
                if (portal.stream != null or portal.stream_complete) {
                    try self.executeStream(portal, requested, false);
                    portal.failed = false;
                    return;
                }
                const first_delivery = portal.result == null;
                if (first_delivery) {
                    const previous = self.retaining_result;
                    self.retaining_result = true;
                    defer self.retaining_result = previous;
                    portal.result = try self.executeCells(portal.arena.allocator(), portal.statement, portal.parameters, portal.types, portal.description.parameter_descriptors, portal.parameter_cells, portal.parameter_owner, portal.description.binding_guard, portal.description.setting_epoch, if (portal.description.is_select) .require_select else .none);
                    const result = portal.result.?;
                    if (!columnsEqual(portal.description.columns, result.columns)) return error.ResultShapeChanged;
                }
                const result = portal.result.?;
                if (result.mutation_outcome != null) {
                    self.mutation_ack_pending = true;
                    self.diagnostic.transaction_id = result.transaction_id;
                }
                const count = if (requested == 0) result.rowCount() - portal.offset else @min(@as(usize, @intCast(requested)), result.rowCount() - portal.offset);
                if (result.sql_nulls) |flags| if (flags.len != result.rows.len) return error.InvalidResult;
                if (portal.description.is_select or result.cursor_authority != null) {
                    var req = self.request(portal.statement, portal.parameters, portal.types);
                    req.binding_guard = portal.description.binding_guard;
                    req.setting_epoch = portal.description.setting_epoch;
                    req.session_id = portal.session_id;
                    try self.deliverSelect(result, portal.formats, req, &portal.offset, count, first_delivery, false);
                } else {
                    try self.dataResult(try result.view(portal.offset, count), portal.formats);
                    portal.offset += count;
                }
                if (portal.offset < result.rowCount()) try self.message('s', "") else try self.complete(result);
                if ((result.ddl_receipt_json != null or result.catalog_receipt_json != null) and std.mem.eql(u8, result.command_tag, "DDL PENDING")) {
                    self.skip_until_sync = true;
                    return;
                }
                portal.failed = false;
                self.finishDiscardAll();
            },
            'C' => {
                const target = try cursor.int(u8);
                const name = try cursor.string();
                try cursor.finish();
                switch (target) {
                    'S' => self.removePrepared(name),
                    'P' => self.removePortal(name),
                    else => return error.ProtocolViolation,
                }
                try self.message('3', "");
            },
            'S' => {
                try cursor.finish();
                self.skip_until_sync = false;
                try self.ready();
            },
            'H' => {
                try cursor.finish();
                try self.writer.flush();
            },
            else => return error.UnsupportedProtocolMessage,
        }
    }

    fn sessionCommand(self: *Session, alloc: std.mem.Allocator, text: []const u8) !bool {
        const parsed_command = (try @import("session_commands.zig").parse(alloc, text, self.limits.parameters)) orelse return false;
        if (self.status == .failed) return error.InFailedSqlTransaction;
        switch (parsed_command) {
            .prepare => |prepare| {
                if (self.prepared.contains(prepare.name)) return error.DuplicatePreparedStatement;
                try self.requirePreparedSlot();
                var arena = std.heap.ArenaAllocator.init(self.retainedValuesAllocator());
                errdefer arena.deinit();
                const a = arena.allocator();
                const sql = try a.dupe(u8, prepare.statement);
                const types = try a.dupe(backend.Type, prepare.types);
                const descriptors = try a.dupe(backend.Parameter, prepare.descriptors);
                const description = try self.describeTyped(a, sql, types, descriptors);
                if (description.copy_out != null) return error.InvalidSqlSyntax;
                if (prepare.types.len > description.parameter_types.len) return error.InvalidParameter;
                const oids = try a.alloc(u32, description.parameter_types.len);
                for (oids, description.parameter_types, 0..) |*oid, kind, index| oid.* = if (description.parameter_descriptors.len == oids.len) try values.parameterOid(description.parameter_descriptors[index]) else try values.oid(kind);
                const name = try self.retainedAllocator().dupe(u8, prepare.name);
                errdefer self.retainedAllocator().free(name);
                const namespace = try a.dupe(u8, self.request_namespace orelse self.effectiveNamespace());
                try self.prepared.put(self.retainedAllocator(), name, .{ .arena = arena, .statement = sql, .parameter_oids = oids, .description = description, .namespace = namespace, .search_path = self.effectiveSearchPath() });
                // Map ownership has transferred before writing an acknowledgement.
                // A failed socket is handled by connection cleanup, never replay.
            },
            .deallocate => |name| {
                if (name) |named| {
                    if (!self.prepared.contains(named)) return error.InvalidStatementName;
                    self.removePrepared(named);
                } else {
                    self.clearPrepared();
                }
            },
            .execute => |execute_command| {
                const prepared = self.prepared.getPtr(execute_command.name) orelse return error.InvalidStatementName;
                const description = try self.preparedDescription(prepared, alloc);
                if (execute_command.expressions.len != description.parameter_types.len) return error.InvalidParameter;
                var req = self.request(prepared.statement, &.{}, description.parameter_types);
                req.parameter_descriptors = description.parameter_descriptors;
                try req.check();
                var native_cells: ?[]const @import("antfly_local_sources").sql_scalar.Datum = null;
                const parameters = if (self.source.vtable.evaluate_parameter_cells) |evaluate| native: {
                    native_cells = try evaluate(self.source.context, alloc, self.identity orelse return error.AuthenticationFailed, req, execute_command.expressions);
                    const placeholders = try alloc.alloc(std.json.Value, native_cells.?.len);
                    @memset(placeholders, .null);
                    break :native placeholders;
                } else try (self.source.vtable.evaluate_parameters orelse return error.UnsupportedSqlExecution)(self.source.context, alloc, self.identity orelse return error.AuthenticationFailed, req, execute_command.expressions);
                if (parameters.len != description.parameter_types.len) return error.InvalidParameter;
                if (try self.simpleStreamCells(prepared.statement, parameters, description.parameter_types, description.parameter_descriptors, native_cells, description.binding_guard, description.setting_epoch)) return true;
                var result = try self.executeCells(alloc, prepared.statement, parameters, description.parameter_types, description.parameter_descriptors, native_cells, null, description.binding_guard, description.setting_epoch, if (description.is_select) .require_select else .if_select);
                defer result.deinit();
                var delivery = self.request(prepared.statement, parameters, description.parameter_types);
                delivery.binding_guard = description.binding_guard;
                delivery.setting_epoch = description.setting_epoch;
                try self.deliverSimpleResult(result, delivery);
                return true;
            },
            .declare_cursor => |declaration| {
                try self.declareCursor(declaration.name, declaration.statement, declaration.scroll, declaration.hold, declaration.binary);
                return true;
            },
            .fetch_cursor => |fetch| {
                _ = self.fetchCursor(fetch, .{}) catch |err| {
                    self.removeSqlCursor(fetch.name);
                    return err;
                };
                return true;
            },
            .close_cursor => |name| {
                if (name) |cursor_name| {
                    if (!self.sql_cursors.contains(cursor_name)) return error.InvalidCursorName;
                    self.removeSqlCursor(cursor_name);
                } else self.clearSqlCursors();
                try self.command("CLOSE CURSOR");
                return true;
            },
        }
        try self.complete(.{ .command_tag = switch (parsed_command) {
            .prepare => "PREPARE",
            .deallocate => "DEALLOCATE",
            else => unreachable,
        }, .transaction_status = self.status });
        return true;
    }

    fn declareCursor(self: *Session, name: []const u8, statement: []const u8, scroll: bool, hold: bool, binary: bool) !void {
        if (self.status == .failed) return error.SqlTransactionAborted;
        if (!hold and (self.status != .in_transaction or self.session_id == null)) return error.CursorMustBeInTransaction;
        if (self.sql_cursors.contains(name)) return error.DuplicateCursorName;
        if (self.sql_cursors.count() >= self.limits.portals) return error.ProgramLimitExceeded;
        var arena = std.heap.ArenaAllocator.init(self.retainedValuesAllocator());
        var arena_moved = false;
        defer if (!arena_moved) arena.deinit();
        const description = try self.describe(arena.allocator(), statement, &.{});
        if (!description.cursor_readable or description.copy_out != null) return error.InvalidSqlSyntax;
        if (description.parameter_types.len != 0) return error.InvalidParameter;
        var req = self.request(statement, &.{}, &.{});
        req.binding_guard = description.binding_guard;
        req.setting_epoch = description.setting_epoch;
        try req.check();
        const identity = self.identity orelse return error.AuthenticationFailed;
        self.snapshot_import_allowed = false;
        const stream = if (self.source.vtable.open_stream) |open| try open(self.source.context, self.retainedAllocator(), identity, req) else null;
        var stream_moved = false;
        defer if (!stream_moved) if (stream) |opened| opened.close(opened.context);
        var spool: ?*SharedSpool = null;
        var spool_moved = false;
        defer if (!spool_moved) if (spool) |owned| owned.release();
        if (stream) |opened| {
            if (!columnsEqual(description.columns, opened.columns)) return error.InvalidResult;
            if (opened.validate == null or opened.detach == null) return error.UnsupportedSqlExecution;
        }
        if (stream == null or scroll or hold) spool = try self.newCursorSpool();
        var buffered_authority: ?backend.CursorAuthority = null;
        if (stream == null) {
            // Blocking sorts/aggregates decline pull execution. Materialize
            // once under the statement row cap, then copy into the shared
            // cursor byte/row budget before exposing a cursor name.
            req.capture_cursor_authority = .require_select;
            req.retained_result_allocator = self.retainedAllocator();
            var result = try self.source.vtable.execute(self.source.context, arena.allocator(), identity, req);
            defer result.deinit();
            const authority = result.cursor_authority orelse return error.UnsupportedSqlExecution;
            try authority.validate(authority.ptr, arena.allocator(), identity, req, true);
            buffered_authority = authority;
            const same_session = if (self.session_id) |id|
                if (result.session_id) |observed| std.mem.eql(u8, id, observed) else false
            else
                result.session_id == null;
            if (!columnsEqual(description.columns, result.columns) or !std.mem.startsWith(u8, result.command_tag, "SELECT") or
                result.mutation_outcome != null or result.ddl_receipt_json != null or result.catalog_receipt_json != null or result.continuation != null or
                result.transaction_status != self.status or !same_session or result.rowCount() > self.limits.result_rows) return error.InvalidResult;
            spool.?.store.appendChecked(result, self.limits.cursor_rows, &req) catch |err| return if (err == error.OutOfMemory) error.ProgramLimitExceeded else err;
        }
        const owned_statement = try arena.allocator().dupe(u8, statement);
        const session_id = try arena.allocator().dupe(u8, self.session_id orelse "");
        const key = try self.retainedAllocator().dupe(u8, name);
        var key_moved = false;
        defer if (!key_moved) self.retainedAllocator().free(key);
        const database = if (self.database) |value| try arena.allocator().dupe(u8, value) else null;
        const namespace = try arena.allocator().dupe(u8, self.request_namespace orelse self.effectiveNamespace());
        self.cursor_epoch = try self.nextCursorEpoch();
        try self.sql_cursors.put(self.retainedAllocator(), key, .{ .arena = arena, .statement = owned_statement, .description = description, .authority = buffered_authority, .stream = stream, .session_id = session_id, .scroll = scroll, .hold = hold, .binary = binary, .committed = hold and self.status == .idle, .spool = spool, .exhausted = stream == null, .database = database, .namespace = namespace, .search_path = self.effectiveSearchPath(), .creation_epoch = self.cursor_epoch });
        key_moved = true;
        arena_moved = true;
        stream_moved = true;
        spool_moved = true;
        errdefer self.removeSqlCursor(name);
        if (hold and self.status == .idle) try self.fillCursor(self.sql_cursors.getPtr(name).?, std.math.maxInt(usize));
        try self.command("DECLARE CURSOR");
    }

    const FetchOutput = struct {
        /// null means simple-query formatting follows DECLARE BINARY. Bind's
        /// explicit (even empty/text) vector always overrides the declaration.
        formats: ?[]const u16 = null,
        describe: bool = true,
        command: bool = true,
        capture: ?*CapturedFetch = null,
    };

    fn newCursorSpool(self: *Session) !*SharedSpool {
        if (self.cursor_budget == null) {
            const budget = try self.alloc.create(Budget);
            budget.* = .{ .child = self.retainedAllocator(), .limit = @min(self.limits.cursor_bytes, self.limits.connection_bytes) };
            self.cursor_budget = budget;
        }
        return SharedSpool.create(self.cursor_budget.?) catch |err| return if (err == error.OutOfMemory) error.ProgramLimitExceeded else err;
    }

    fn executeCursorPortal(self: *Session, portal: *Portal, requested: u32) !void {
        if (self.status == .failed) return error.SqlTransactionAborted;
        const command_ = portal.cursor_command.?;
        if (command_ != .fetch_cursor) {
            if (!portal.cursor_complete) {
                _ = try self.sessionCommand(portal.arena.allocator(), portal.statement);
                portal.cursor_complete = true;
            } else try self.command(if (command_ == .declare_cursor) "DECLARE CURSOR" else "CLOSE CURSOR");
            return;
        }
        const fetch = command_.fetch_cursor;
        if (!portal.cursor_complete) {
            const opened = self.sql_cursors.getPtr(fetch.name) orelse return error.InvalidCursorName;
            if (!fetch.move and !columnsEqual(portal.description.columns, opened.description.columns)) return error.ResultShapeChanged;
            var capture: CapturedFetch = .{};
            errdefer capture.deinit();
            portal.cursor_rows = self.fetchCursor(fetch, .{ .describe = false, .command = false, .capture = if (fetch.move) null else &capture }) catch |err| {
                self.removeSqlCursor(fetch.name);
                return err;
            };
            portal.cursor_capture = capture;
            portal.cursor_complete = true;
        }
        var tag: [64]u8 = undefined;
        if (fetch.move) return self.command(try std.fmt.bufPrint(&tag, "MOVE {d}", .{portal.cursor_rows}));
        const capture = portal.cursor_capture.?;
        const count = if (requested == 0) capture.count - portal.offset else @min(requested, capture.count - portal.offset);
        const req = self.request(portal.statement, &.{}, &.{});
        var row_bytes = std.Io.Writer.Allocating.init(self.alloc);
        defer row_bytes.deinit();
        for (0..count) |i| {
            try req.check();
            try self.cursorRow(&row_bytes, portal.description.columns, portal.formats, &capture.rows.?.store, capture.index(portal.offset + i));
            if ((i + 1) % 256 == 0) try self.writer.flush();
        }
        portal.offset += count;
        if (portal.offset < capture.count) return self.message('s', "");
        // PostgreSQL's utility portal reports the rows emitted by this Execute,
        // including FETCH 0 when an already exhausted portal is executed again.
        try self.command(try std.fmt.bufPrint(&tag, "FETCH {d}", .{count}));
    }

    fn cursorRow(self: *Session, bytes: *std.Io.Writer.Allocating, columns: []const backend.Column, formats: []const u16, spool: *Spool, row: usize) !void {
        bytes.writer.end = 0;
        try bytes.writer.writeInt(u16, @intCast(columns.len), .big);
        const req = self.request("", &.{}, &.{});
        var work = req.workContext(self.alloc);
        for (columns, 0..) |column, i| try self.appendDataCell(bytes, &work, column, formatAt(formats, i), try spool.cell(row, i), columns.len - i);
        if (bytes.written().len > self.limits.frame_bytes -| 4) return error.ProgramLimitExceeded;
        try self.message('D', bytes.written());
        self.trimRowBuffer(bytes);
    }

    fn fetchCursor(self: *Session, fetch: commands.Fetch, output: FetchOutput) !u64 {
        if (self.status == .failed) return error.SqlTransactionAborted;
        const cursor = self.sql_cursors.getPtr(fetch.name) orelse return error.InvalidCursorName;
        if (!cursor.committed and (self.status != .in_transaction or self.session_id == null or !std.mem.eql(u8, cursor.session_id, self.session_id.?))) return error.CursorMustBeInTransaction;
        const req = self.cursorRequest(cursor);
        try req.check();
        if (cursor.spool != null) {
            return self.fetchSpooled(cursor, fetch, req, output) catch |err| {
                self.removeSqlCursor(fetch.name);
                return err;
            };
        }
        if (fetch.direction != .forward) return error.CursorNotScrollable;
        if (output.capture) |capture| capture.rows = try self.newCursorSpool();
        var completed = false;
        const fetched_before = cursor.fetched;
        errdefer if (!completed) {
            if (cursor.stream) |stream| {
                cursor.stream = null;
                stream.close(stream.context);
            }
        };
        const formats: []const u16 = output.formats orelse if (cursor.binary) &.{1} else &.{};
        var pulled = false;
        var remaining: usize = if (fetch.count == std.math.maxInt(u32)) std.math.maxInt(usize) else fetch.count;
        while (!cursor.exhausted and remaining != 0) {
            try req.check();
            const stream = cursor.stream orelse {
                cursor.exhausted = true;
                break;
            };
            {
                var page_arena = std.heap.ArenaAllocator.init(self.alloc);
                defer page_arena.deinit();
                const wanted: u32 = @intCast(@min(remaining, @min(self.limits.result_rows, 256)));
                var page = stream.next(stream.context, page_arena.allocator(), req, wanted) catch |err| {
                    cursor.stream = null;
                    stream.close(stream.context);
                    return err;
                };
                defer page.result.deinit();
                try req.check();
                if (page.result.mutation_outcome != null or page.result.continuation != null or page.result.session_id != null or page.result.rowCount() > wanted or !columnsEqual(cursor.description.columns, page.result.columns)) return error.InvalidResult;
                if (page.result.rowCount() == 0 and !page.exhausted) return error.InvalidResult;
                if (page.result.sql_nulls) |flags| if (flags.len != page.result.rowCount()) return error.InvalidResult;
                if (output.capture) |capture| {
                    capture.rows.?.store.appendChecked(page.result, self.limits.cursor_rows, &req) catch |err| return if (err == error.OutOfMemory) error.ProgramLimitExceeded else err;
                    capture.count += page.result.rowCount();
                } else if (!fetch.move) {
                    if (!pulled and output.describe) try self.rowDescription(cursor.description.columns, formats);
                    try self.dataResult(page.result, formats);
                }
                pulled = true;
                cursor.fetched += page.result.rowCount();
                remaining -= page.result.rowCount();
                cursor.exhausted = page.exhausted;
                try self.writer.flush();
            }
            // Native pages borrow the stream's memory admission. Release the
            // page before releasing the exhausted stream and its snapshots.
            if (cursor.exhausted) stream.detach.?(stream.context);
        }
        if (!pulled) {
            const stream = cursor.stream orelse return error.InvalidCursorName;
            var validation = std.heap.ArenaAllocator.init(self.alloc);
            defer validation.deinit();
            try stream.validate.?(stream.context, validation.allocator(), req);
            try req.check();
            if (!fetch.move and output.describe) try self.rowDescription(cursor.description.columns, formats);
        }
        var tag: [64]u8 = undefined;
        const emitted = cursor.fetched - fetched_before;
        if (output.command) try self.command(try std.fmt.bufPrint(&tag, "{s} {d}", .{ if (fetch.move) "MOVE" else "FETCH", emitted }));
        completed = true;
        return emitted;
    }

    fn markTransactionFailed(self: *Session, statement: []const u8) void {
        const fail = self.source.vtable.fail_transaction orelse return;
        const identity = self.identity orelse return;
        fail(self.source.context, identity, self.request(statement, &.{}, &.{})) catch {};
    }

    fn cursorRequest(self: *Session, cursor: *SqlCursor) backend.Request {
        var req = self.request(cursor.statement, &.{}, &.{});
        req.database = cursor.database;
        req.namespace = cursor.namespace;
        req.search_path = cursor.search_path;
        req.session_id = if (cursor.committed or cursor.session_id.len == 0) null else cursor.session_id;
        req.binding_guard = cursor.description.binding_guard;
        req.setting_epoch = cursor.description.setting_epoch;
        return req;
    }

    fn fillCursor(self: *Session, cursor: *SqlCursor, through: usize) !void {
        const spool = &cursor.spool.?.store;
        const req = self.cursorRequest(cursor);
        while (!cursor.exhausted and spool.row_count < through) {
            try req.check();
            const stream = cursor.stream orelse return error.InvalidResult;
            {
                var arena = std.heap.ArenaAllocator.init(self.alloc);
                defer arena.deinit();
                const wanted: u32 = @intCast(@min(through - spool.row_count, @min(self.limits.result_rows, 256)));
                var page = try stream.next(stream.context, arena.allocator(), req, wanted);
                defer page.result.deinit();
                try req.check();
                if (page.result.mutation_outcome != null or page.result.continuation != null or page.result.session_id != null or page.result.rowCount() > wanted or !columnsEqual(cursor.description.columns, page.result.columns)) return error.InvalidResult;
                if (page.result.rowCount() == 0 and !page.exhausted) return error.InvalidResult;
                spool.appendChecked(page.result, self.limits.cursor_rows, &req) catch |err| return if (err == error.OutOfMemory) error.ProgramLimitExceeded else err;
                cursor.exhausted = page.exhausted;
            }
            if (cursor.exhausted) stream.detach.?(stream.context);
        }
    }

    fn materializeHeldCursors(self: *Session) !void {
        if (self.status != .in_transaction) return;
        var iterator = self.sql_cursors.valueIterator();
        while (iterator.next()) |cursor| if (cursor.hold and !cursor.committed) try self.fillCursor(cursor, std.math.maxInt(usize));
    }

    fn fetchSpooled(self: *Session, cursor: *SqlCursor, fetch: commands.Fetch, req: backend.Request, output: FetchOutput) !u64 {
        if (!cursor.scroll and fetch.direction != .forward) return error.CursorNotScrollable;
        var validation = std.heap.ArenaAllocator.init(self.alloc);
        defer validation.deinit();
        try self.validateSpooledCursor(cursor, validation.allocator(), req);
        try req.check();
        const spool = &cursor.spool.?.store;
        if (fetch.direction == .absolute and fetch.offset < 0) try self.fillCursor(cursor, std.math.maxInt(usize));
        var target: i64 = switch (fetch.direction) {
            .forward => spool.position +| @as(i64, if (fetch.count == 0) 0 else 1),
            .backward => spool.position -| @as(i64, if (fetch.count == 0) 0 else 1),
            .absolute => if (fetch.offset < 0) @as(i64, @intCast(spool.row_count)) + 1 +| fetch.offset else fetch.offset,
            .relative => spool.position +| fetch.offset,
        };
        const single = fetch.direction == .absolute or fetch.direction == .relative or fetch.count == 0;
        var remaining: u64 = if (single) 1 else fetch.count;
        const formats: []const u16 = output.formats orelse if (cursor.binary) &.{1} else &.{};
        if (!fetch.move and output.describe) try self.rowDescription(cursor.description.columns, formats);
        if (output.capture) |capture| {
            capture.rows = cursor.spool.?.retain();
            capture.backward = fetch.direction == .backward;
        }
        var emitted: u64 = 0;
        var row_bytes = std.Io.Writer.Allocating.init(self.alloc);
        defer row_bytes.deinit();
        while (remaining != 0) : (remaining -= 1) {
            try req.check();
            if (target > 0 and @as(u64, @intCast(target)) > spool.row_count and !cursor.exhausted) {
                const wanted: usize = @intCast(@min(@as(u64, @intCast(target)) +| @min(remaining - 1, 255), std.math.maxInt(usize)));
                try self.fillCursor(cursor, wanted);
            }
            const end: i64 = @intCast(spool.row_count + 1);
            spool.position = std.math.clamp(target, 0, end);
            if (target <= 0 or target >= end) break;
            if (emitted != 0 and emitted % 256 == 0) {
                _ = validation.reset(.retain_capacity);
                try self.validateSpooledCursor(cursor, validation.allocator(), req);
                try req.check();
            }
            if (output.capture) |capture| {
                if (capture.count == 0) capture.first = @intCast(target - 1);
                capture.count += 1;
            } else if (!fetch.move) try self.cursorRow(&row_bytes, cursor.description.columns, formats, spool, @intCast(target - 1));
            emitted += 1;
            if (emitted % 256 == 0) try self.writer.flush();
            if (single) break;
            target += if (fetch.direction == .backward) @as(i64, -1) else 1;
        }
        var tag: [64]u8 = undefined;
        if (output.command) try self.command(try std.fmt.bufPrint(&tag, "{s} {d}", .{ if (fetch.move) "MOVE" else "FETCH", emitted }));
        return emitted;
    }

    fn validateSpooledCursor(self: *Session, cursor: *SqlCursor, alloc: std.mem.Allocator, req: backend.Request) !void {
        if (cursor.stream) |stream| return stream.validate.?(stream.context, alloc, req);
        if (!cursor.exhausted) return error.InvalidCursorName;
        const identity = self.identity orelse return error.AuthenticationFailed;
        const authority = cursor.authority orelse return error.InvalidCursorName;
        try authority.validate(authority.ptr, alloc, identity, req, false);
    }

    fn finishSqlCursors(self: *Session, committed: bool) void {
        if (committed) {
            var values_it = self.sql_cursors.valueIterator();
            while (values_it.next()) |cursor| if (cursor.hold and cursor.exhausted) {
                cursor.committed = true;
            };
        }
        while (true) {
            var iterator = self.sql_cursors.iterator();
            const remove = while (iterator.next()) |entry| {
                if (!entry.value_ptr.committed) break entry.key_ptr.*;
            } else break;
            self.removeSqlCursor(remove);
        }
    }

    fn clearCursorSavepoints(self: *Session) void {
        for (self.savepoints.items) |*point| {
            self.alloc.free(point.name);
            if (point.catalog) |*snapshot| snapshot.deinit(self.alloc);
        }
        self.savepoints.clearRetainingCapacity();
    }

    fn nextCursorEpoch(self: *Session) !u64 {
        return std.math.add(u64, self.cursor_epoch, 1) catch error.ProgramLimitExceeded;
    }

    fn discardCursorsAfter(self: *Session, epoch: u64) void {
        while (true) {
            var iterator = self.sql_cursors.iterator();
            const remove = while (iterator.next()) |entry| {
                if (!entry.value_ptr.committed and entry.value_ptr.creation_epoch > epoch) break entry.key_ptr.*;
            } else break;
            self.removeSqlCursor(remove);
        }
    }

    fn removeSqlCursor(self: *Session, name: []const u8) void {
        if (self.sql_cursors.fetchRemove(name)) |entry| {
            self.retainedAllocator().free(entry.key);
            var cursor = entry.value;
            if (cursor.stream) |stream| stream.close(stream.context);
            if (cursor.spool) |spool| spool.release();
            cursor.arena.deinit();
        }
    }

    fn clearSqlCursors(self: *Session) void {
        var iterator = self.sql_cursors.iterator();
        while (iterator.next()) |entry| {
            self.retainedAllocator().free(entry.key_ptr.*);
            if (entry.value_ptr.stream) |stream| stream.close(stream.context);
            if (entry.value_ptr.spool) |spool| spool.release();
            entry.value_ptr.arena.deinit();
        }
        self.sql_cursors.clearRetainingCapacity();
    }

    // SQL PREPARE and protocol Parse share a session quota. An Execute
    // error does not deallocate a successfully parsed named statement.
    fn requirePreparedSlot(self: *Session) !void {
        if (self.prepared.count() < self.limits.prepared_statements) return;
        self.diagnostic.set("54000", "Prepared statement limit reached for this session. Close or deallocate an existing statement before preparing another.", null, false);
        return error.ProgramLimitExceeded;
    }

    fn removePrepared(self: *Session, name: []const u8) void {
        if (self.prepared.fetchRemove(name)) |entry| {
            self.retainedAllocator().free(entry.key);
            var value = entry.value;
            value.deinit();
        }
    }

    fn clearPrepared(self: *Session) void {
        var it = self.prepared.iterator();
        while (it.next()) |entry| {
            self.retainedAllocator().free(entry.key_ptr.*);
            entry.value_ptr.deinit();
        }
        self.prepared.clearRetainingCapacity();
    }

    fn removePortal(self: *Session, name: []const u8) void {
        if (self.portals.getIndex(name)) |i| self.removePortalAt(i);
    }

    fn removePortalAt(self: *Session, i: usize) void {
        const name = self.portals.keys()[i];
        const portal = self.portals.values()[i];
        self.portals.swapRemoveAt(i);
        self.retainedAllocator().free(name);
        if (portal.stream) |stream| stream.close(stream.context);
        if (portal.result) |*result| result.deinit();
        if (portal.parameter_owner) |owner| owner.release();
        if (portal.cursor_capture) |*capture| capture.deinit();
        portal.arena.deinit();
        self.retainedAllocator().destroy(portal);
    }

    fn clearPortals(self: *Session) void {
        while (self.portals.count() != 0) self.removePortalAt(self.portals.count() - 1);
    }

    const CopyWriter = struct {
        writer: std.Io.Writer,
        session: *Session,
        request: backend.Request,
        failure: ?anyerror = null,

        fn emit(self: *@This(), bytes: []const u8) std.Io.Writer.Error!void {
            var rest = bytes;
            while (rest.len != 0) {
                const count = @min(rest.len, self.writer.buffer.len);
                self.request.check() catch |err| {
                    self.failure = err;
                    return error.WriteFailed;
                };
                self.session.message('d', rest[0..count]) catch |err| {
                    self.failure = err;
                    return error.WriteFailed;
                };
                rest = rest[count..];
            }
        }

        fn drain(w: *std.Io.Writer, data: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
            const self: *@This() = @alignCast(@fieldParentPtr("writer", w));
            try self.emit(w.buffered());
            w.end = 0;
            var count: usize = 0;
            for (data[0 .. data.len - 1]) |part| {
                try self.emit(part);
                count += part.len;
            }
            for (0..splat) |_| {
                try self.emit(data[data.len - 1]);
                count += data[data.len - 1].len;
            }
            return count;
        }
    };

    fn copyIn(self: *Session, a: std.mem.Allocator, description: backend.Description, source_parameters: []const std.json.Value, source_cells: ?[]const @import("antfly_local_sources").sql_scalar.Datum) !void {
        const input = description.copy_in orelse return error.InvalidResult;
        if (source_parameters.len != description.parameter_descriptors.len) return error.SqlUndefinedCopyParameter;
        const filter_inputs = try a.alloc(@import("antfly_local_sources").sql_parameter_frame.Input, source_parameters.len);
        for (filter_inputs, source_parameters, 0..) |*out, value, i| out.* = .{ .datum = if (source_cells) |cells| cells[i] else @import("antfly_local_sources").sql_scalar.Datum.fromJson(value) };
        self.copy_source_statement = input.source_statement;
        self.copy_source_descriptors = description.parameter_descriptors;
        self.copy_source_inputs = filter_inputs;
        defer {
            self.copy_source_statement = null;
            self.copy_source_inputs = &.{};
            self.copy_source_descriptors = &.{};
        }
        const width = input.columns.len;
        if (width == 0 or width > self.limits.columns or width > self.limits.parameters) return error.ProgramLimitExceeded;
        if (self.status == .failed) return error.InFailedSqlTransaction;
        self.copy_running = true;
        defer {
            self.copy_running = false;
            self.copy_instant = null;
        }
        self.copy_instant = try (@import("antfly_local_sources").sql_statement_clock.Source{ .io = self.io }).sample();
        const implicit = self.status == .idle;
        if (input.options.freeze and implicit) return error.SqlCopyFreezeGenerationRequired;
        if (implicit) {
            var begin = try self.execute(a, "BEGIN", &.{}, &.{}, null, null);
            defer begin.deinit();
            if (self.status != .in_transaction or self.session_id == null) return error.InvalidResult;
        }
        errdefer {
            // Do not wait for a client to finish sending after reporting an
            // error. The outer loop discards its queued COPY frames.
            self.discard_copy_data = true;
            self.cleanupCredit(true);
            if (implicit) self.abortCopy(a) else {
                self.markTransactionFailed("");
                self.status = .failed;
                self.diagnostic.transaction_status = .failed;
            }
        }
        if (input.options.freeze) {
            if (self.hasActiveCopyCursor()) return error.SqlCopyFreezeActiveCursor;
            var scratch: std.heap.ArenaAllocator = .init(self.alloc);
            defer scratch.deinit();
            var preflight = self.request(input.source_statement orelse return error.InvalidResult, &.{}, description.parameter_types);
            preflight.copy_freeze_admission = true;
            preflight.scratch_allocator = scratch.allocator();
            preflight.binding_guard = description.binding_guard;
            preflight.parameter_descriptors = description.parameter_descriptors;
            try preflight.check();
            const checked = try self.source.vtable.describe(self.source.context, scratch.allocator(), self.identity orelse return error.AuthenticationFailed, preflight);
            if (checked.copy_in == null or !checked.copy_in.?.freeze_admitted) return error.SqlCopyFreezeGenerationRequired;
        }
        var decoder = try @import("copy_in.zig").Decoder.init(self.alloc, input.options, width, self.limits.frame_bytes);
        defer decoder.deinit();
        const names = try a.alloc([]const u8, width);
        for (input.columns, names) |column, *name| name.* = column.name;
        try decoder.setColumns(names);
        var batch: CopyBatch = .{ .alloc = self.alloc, .driver = .{ .ptr = self, .check = CopyDriver.check, .execute = CopyDriver.execute, .notice = CopyDriver.notice, .diagnostic = CopyDriver.diagnostic, .sqlstate = sqlstate }, .description = description, .arena = .init(self.alloc), .row_arena = .init(self.alloc), .max_rows = @min(@as(usize, 128), self.limits.parameters / width) };
        defer batch.deinit();
        try batch.initColumns(a);
        var response: std.Io.Writer.Allocating = .init(self.alloc);
        defer response.deinit();
        const format: u16 = if (input.options.format == .binary) 1 else 0;
        try response.writer.writeByte(@intCast(format));
        try response.writer.writeInt(u16, @intCast(width), .big);
        for (input.columns) |_| try response.writer.writeInt(u16, format, .big);
        try self.message('G', response.written());
        try self.writer.flush();
        self.receiveCopy(&decoder, &batch) catch |err| {
            if (self.fatal_stream_error) return err;
            const code = sqlstate(err);
            if (!batch.admission_started and (std.mem.startsWith(u8, code, "22") or err == error.ProtocolViolation or err == error.CopyAborted or err == error.EndOfStream)) {
                // Earlier accepted input precedes this framing/conversion error.
                // Validate it once before rollback, preserving first-error order
                // and nontransactional defaults such as sequence allocation.
                // An attempted native mutation is never retried here.
                const diagnostic = self.diagnostic;
                try batch.flush();
                self.diagnostic = diagnostic;
            }
            return err;
        };
        try batch.flush();
        try batch.report();
        if (implicit) {
            var committed = try self.execute(a, "COMMIT", &.{}, &.{}, null, null);
            defer committed.deinit();
            if (self.status != .idle) return error.InvalidResult;
        }
        var tag: [64]u8 = undefined;
        try self.command(try std.fmt.bufPrint(&tag, "COPY {d}", .{batch.total}));
    }

    fn hasActiveCopyCursor(self: *Session) bool {
        if (self.sql_cursors.count() != 0) return true;
        for (self.portals.values()) |portal| {
            if ((portal.stream != null and !portal.stream_complete) or
                portal.cursor_capture != null or
                (portal.result != null and portal.offset < portal.result.?.rows.len))
                return true;
        }
        return false;
    }

    fn receiveCopy(self: *Session, decoder: *@import("copy_in.zig").Decoder, batch: *CopyBatch) !void {
        while (true) {
            try self.request("", &.{}, &.{}).check();
            const tag = try self.reader.takeByte();
            if (tag == 'p') {
                try self.receiveRenewal();
                continue;
            }
            var local: [512]u8 = undefined;
            const bytes = try self.readFrontendPayload(&local) orelse return error.OutOfMemory;
            defer self.releaseFrontendPayload(bytes, local.len);
            switch (tag) {
                'd' => {
                    var remaining: []const u8 = bytes;
                    while (try decoder.next(&remaining)) |row| try batch.row(row, decoder.defaults.items);
                },
                'c' => {
                    if (bytes.len != 0) return error.ProtocolViolation;
                    if (try decoder.finish()) |row| try batch.row(row, decoder.defaults.items);
                    break;
                },
                'f' => {
                    var cursor: Cursor = .{ .bytes = bytes };
                    _ = try cursor.string();
                    try cursor.finish();
                    return error.CopyAborted;
                },
                'S' => {
                    if (bytes.len != 0) return error.ProtocolViolation;
                    self.copy_sync_received = true;
                },
                'H' => {
                    if (bytes.len != 0) return error.ProtocolViolation;
                    try self.writer.flush();
                },
                else => return error.ProtocolViolation,
            }
        }
    }

    // Keep the protocol and credential in sync when an error detaches
    // an existing transaction without returning a successful SQL result.
    fn detachTransaction(self: *Session) void {
        const id = self.session_id orelse return;
        if (self.identity) |identity| {
            if (identity.detach_transaction) |detach| detach(identity.context);
        }
        self.alloc.free(id);
        self.session_id = null;
    }

    fn abortCopy(self: *Session, a: std.mem.Allocator) void {
        const diagnostic = self.diagnostic;
        defer {
            self.diagnostic = diagnostic;
            self.diagnostic.transaction_status = self.status;
        }
        self.cancel_requested.store(false, .release);
        self.setDeadline(5000);
        var rolled = self.execute(a, "ROLLBACK", &.{}, &.{}, null, null) catch {
            // Shared cleanup retains any already admitted commit decision.
            self.source.vtable.disconnect(self.source.context, self.identity.?, self.session_id);
            self.detachTransaction();
            self.status = .idle;
            if (self.catalog_settings) |*state| state.finish(false);
            if (self.timeout_transaction) |settings| {
                self.statement_timeout = settings.before;
                self.namespace_setting = settings.namespace_before;
                self.application_name = settings.application_before;
                self.lake_visibility = settings.lake_before;
            }
            self.timeout_transaction = null;
            self.transaction_namespace = null;
            self.clearCursorSavepoints();
            return;
        };
        rolled.deinit();
    }

    const CopyBatch = @import("../api/sql/copy/input_batch.zig").Batch;
    const CopyDriver = struct {
        fn check(ptr: *anyopaque) !void {
            const session: *Session = @ptrCast(@alignCast(ptr));
            try session.request("", &.{}, &.{}).check();
        }
        fn execute(ptr: *anyopaque, a: std.mem.Allocator, sql: []const u8, parameters: []const std.json.Value, types: []const backend.Type, descriptors: []const backend.Parameter, cells: []const @import("antfly_local_sources").sql_scalar.Datum, guard: ?[]const u8, epoch: ?u64) !backend.Result {
            const session: *Session = @ptrCast(@alignCast(ptr));
            return session.executeCells(a, sql, parameters, types, descriptors, cells, null, guard, epoch, .none);
        }
        fn notice(ptr: *anyopaque, text: []const u8) !void {
            const session: *Session = @ptrCast(@alignCast(ptr));
            var bytes: std.Io.Writer.Allocating = .init(session.alloc);
            defer bytes.deinit();
            try bytes.writer.writeAll("SNOTICE\x00C00000\x00M");
            try bytes.writer.writeAll(text);
            try bytes.writer.writeAll("\x00\x00");
            try session.message('N', bytes.written());
        }
        fn diagnostic(ptr: *anyopaque, code: []const u8, text: []const u8) void {
            const session: *Session = @ptrCast(@alignCast(ptr));
            session.diagnostic.set(code, text, null, false);
        }
    };

    fn executeCopyOut(self: *Session, portal: *Portal) !void {
        // Admission already cleared cancellation before opening this stream.
        // Do not erase a cancel received between open and the first COPY page.
        var req = self.request(portal.statement, portal.parameters, portal.types);
        req.parameter_cells = portal.parameter_cells;
        req.parameter_owner = if (portal.parameter_owner) |owner| owner.lease() else null;
        req.parameter_descriptors = portal.description.parameter_descriptors;
        req.binding_guard = portal.description.binding_guard;
        req.setting_epoch = portal.description.setting_epoch;
        const stream = portal.stream orelse return error.InvalidResult;
        const options = stream.copy_out orelse return error.InvalidResult;
        if (!columnsEqual(portal.description.columns, stream.columns)) return error.CatalogGenerationChanged;
        var arena: std.heap.ArenaAllocator = .init(self.alloc);
        defer arena.deinit();
        const Copy = @import("copy_out.zig");
        var encoder = try Copy.Encoder.init(self.alloc, arena.allocator(), stream.columns, options, self.limits.connection_bytes);
        defer encoder.deinit();
        if (self.limits.frame_bytes <= 4 or self.limits.result_rows == 0) return error.ProgramLimitExceeded;
        try req.check();
        var response: std.Io.Writer.Allocating = .init(self.alloc);
        defer response.deinit();
        try response.writer.writeByte(if (options.format == .binary) 1 else 0);
        try response.writer.writeInt(i16, @intCast(stream.columns.len), .big);
        for (stream.columns) |_| try response.writer.writeInt(i16, if (options.format == .binary) 1 else 0, .big);
        try self.message('H', response.written());
        var buffer: [16 * 1024]u8 = undefined;
        var output: CopyWriter = .{
            .writer = .{ .vtable = &.{ .drain = CopyWriter.drain }, .buffer = buffer[0..@min(buffer.len, self.limits.frame_bytes - 4)] },
            .session = self,
            .request = req,
        };
        encoder.start(&output.writer) catch |err| return output.failure orelse err;
        var scratch: std.heap.ArenaAllocator = .init(self.alloc);
        defer scratch.deinit();
        while (!portal.stream_complete) {
            try req.check();
            var page_arena: std.heap.ArenaAllocator = .init(self.alloc);
            defer page_arena.deinit();
            const wanted = @min(self.limits.result_rows, 256);
            var page = try stream.next(stream.context, page_arena.allocator(), req, wanted);
            defer page.result.deinit();
            const result = page.result;
            if (result.rowCount() > wanted or !columnsEqual(stream.columns, result.columns) or
                result.mutation_outcome != null or result.continuation != null or result.session_id != null or
                (!page.exhausted and result.rowCount() == 0)) return error.InvalidResult;
            if (result.sql_nulls) |flags| if (flags.len != result.rowCount()) return error.InvalidResult;
            for (0..result.rowCount()) |row_index| {
                try req.check();
                if (!scratch.reset(.{ .retain_with_limit = 64 * 1024 })) _ = scratch.reset(.free_all);
                encoder.row(scratch.allocator(), &output.writer, result, row_index) catch |err| return output.failure orelse err;
            }
            portal.offset = std.math.add(usize, portal.offset, result.rowCount()) catch return error.ProgramLimitExceeded;
            portal.stream_complete = page.exhausted;
            output.writer.flush() catch |err| return output.failure orelse err;
            try self.writer.flush();
        }
        encoder.finish(&output.writer) catch |err| return output.failure orelse err;
        output.writer.flush() catch |err| return output.failure orelse err;
        try req.check();
        stream.close(stream.context);
        portal.stream = null;
        try self.message('c', "");
        var tag: [64]u8 = undefined;
        try self.command(try std.fmt.bufPrint(&tag, "COPY {d}", .{portal.offset}));
    }

    fn executeStream(self: *Session, portal: *Portal, requested: i32, describe_rows: bool) !void {
        if (portal.stream) |stream| if (stream.copy_out != null) return self.executeCopyOut(portal);
        if (portal.stream_complete and portal.description.copy_out != null) {
            var tag: [64]u8 = undefined;
            return self.command(try std.fmt.bufPrint(&tag, "COPY {d}", .{portal.offset}));
        }
        var req = self.request(portal.statement, portal.parameters, portal.types);
        req.parameter_cells = portal.parameter_cells;
        req.parameter_owner = if (portal.parameter_owner) |owner| owner.lease() else null;
        req.parameter_descriptors = portal.description.parameter_descriptors;
        req.binding_guard = portal.description.binding_guard;
        req.setting_epoch = portal.description.setting_epoch;
        const previously_complete = portal.stream_complete;
        if (!describe_rows and portal.stream_opened) req.session_id = portal.session_id;
        try req.check();
        if (previously_complete) if (portal.stream) |stream| {
            if (stream.validate) |check| {
                var scratch = std.heap.ArenaAllocator.init(self.alloc);
                defer scratch.deinit();
                try check(stream.context, scratch.allocator(), req);
                try req.check();
            }
        };
        var remaining: usize = if (requested == 0) std.math.maxInt(usize) else @intCast(requested);
        while (!portal.stream_complete and remaining != 0) {
            try req.check();
            var arena = std.heap.ArenaAllocator.init(self.alloc);
            defer arena.deinit();
            const stream = portal.stream orelse return error.InvalidResult;
            const wanted: u32 = @intCast(@min(remaining, @min(self.limits.result_rows, 256)));
            var page = try stream.next(stream.context, arena.allocator(), req, wanted);
            defer page.result.deinit();
            try req.check();
            const result = page.result;
            if (result.rowCount() > wanted or !columnsEqual(portal.description.columns, result.columns) or
                result.mutation_outcome != null or result.continuation != null or result.session_id != null)
                return error.InvalidResult;
            if (!page.exhausted and result.rowCount() == 0) return error.InvalidResult;
            if (result.sql_nulls) |flags| if (flags.len != result.rowCount()) return error.InvalidResult;
            if (describe_rows and portal.offset == 0) try self.rowDescription(result.columns, portal.formats);
            try self.dataResult(result, portal.formats);
            remaining -= result.rowCount();
            portal.offset += result.rowCount();
            portal.stream_complete = page.exhausted;
            // Flush every bounded page. Slow clients exert backpressure before
            // another storage page is read, rather than buffering the result.
            try self.writer.flush();
        }
        if (portal.stream_complete) {
            if (!previously_complete) if (portal.stream) |stream| {
                if (!describe_rows and stream.detach != null and stream.validate != null) {
                    // Release the execution plan and storage cut. Describe and
                    // repeated Execute still need this portal's reader tenure.
                    stream.detach.?(stream.context);
                } else {
                    stream.close(stream.context);
                    portal.stream = null;
                }
            };
            var tag: [64]u8 = undefined;
            try self.command(try std.fmt.bufPrint(&tag, "SELECT {d}", .{portal.offset}));
        } else try self.message('s', "");
    }

    fn simpleStream(self: *Session, statement: []const u8) !bool {
        return self.simpleStreamParameters(statement, &.{}, &.{}, &.{}, null, null);
    }

    fn simpleStreamParameters(self: *Session, statement: []const u8, parameters: []const std.json.Value, types: []const backend.Type, descriptors: []const backend.Parameter, binding_guard: ?[]const u8, setting_epoch: ?u64) !bool {
        return self.simpleStreamCells(statement, parameters, types, descriptors, null, binding_guard, setting_epoch);
    }

    fn simpleStreamCells(self: *Session, statement: []const u8, parameters: []const std.json.Value, types: []const backend.Type, descriptors: []const backend.Parameter, native_cells: ?[]const @import("antfly_local_sources").sql_scalar.Datum, binding_guard: ?[]const u8, setting_epoch: ?u64) !bool {
        var settings_arena = std.heap.ArenaAllocator.init(self.alloc);
        defer settings_arena.deinit();
        if (try commands.settingCommand(settings_arena.allocator(), statement) != null) return false;
        const open = self.source.vtable.open_stream orelse return false;
        var req = self.request(statement, parameters, types);
        req.parameter_descriptors = descriptors;
        req.parameter_cells = native_cells;
        req.binding_guard = binding_guard;
        req.setting_epoch = setting_epoch;
        const stream = (try open(self.source.context, self.alloc, self.identity orelse return error.AuthenticationFailed, req)) orelse return false;
        self.snapshot_import_allowed = false;
        var portal = Portal{
            .arena = std.heap.ArenaAllocator.init(self.alloc),
            .statement = statement,
            .parameters = parameters,
            .parameter_cells = native_cells,
            .types = types,
            .formats = &.{},
            .description = .{ .copy_out = stream.copy_out, .columns = stream.columns, .parameter_types = types, .parameter_descriptors = descriptors, .binding_guard = binding_guard, .setting_epoch = setting_epoch },
            .stream = stream,
            .stream_opened = true,
        };
        defer portal.arena.deinit();
        defer if (portal.stream) |remaining| remaining.close(remaining.context);
        if (stream.columns.len > self.limits.columns) return error.ProgramLimitExceeded;
        try self.executeStream(&portal, 0, true);
        return true;
    }

    const LogicalFrame = struct { tag: u8, body: []u8 };
    fn logicalFrame(reader: *std.Io.Reader, buffer: []u8) !LogicalFrame {
        const tag = try reader.takeByte();
        const size = try reader.takeInt(u32, .big);
        const limit = if (tag == 'p') buffer.len else 4097;
        if (size < 4 or size - 4 > limit) return error.ProtocolViolation;
        const body = buffer[0 .. size - 4];
        try reader.readSliceAll(body);
        return .{ .tag = tag, .body = body };
    }
    fn logicalTick(io: std.Io, backlog: bool) std.Io.Cancelable!void {
        try io.sleep(.fromMilliseconds(if (backlog) 1 else 250), .awake);
    }
    fn logicalCopyBoth(self: *Session, logical: @import("logical_replication_frontend.zig").Port) !void {
        // One reader survives timer ticks, including fragmented headers and
        // feedback payloads. Only this coordinator writes or mutates the sender.
        errdefer {
            self.fatal_stream_error = true;
            self.setDeadline(self.limits.statement_timeout_ms);
            var cleanup: std.heap.ArenaAllocator = .init(self.alloc);
            defer cleanup.deinit();
            logical.vtable.stop(logical.ptr, cleanup.allocator(), self.request("", &.{}, &.{})) catch {};
        }
        try self.writer.flush();
        // Keep one bounded buffer off the stack. The next read starts only
        // after the coordinator consumes the frame, and cancellation joins
        // the reader before the buffer is cleared and freed.
        const buffer = try self.alloc.alloc(u8, if (self.identity.?.renewable) backend.max_renewal_payload else 4097);
        defer {
            std.crypto.secureZero(u8, buffer);
            self.alloc.free(buffer);
        }
        const Outcome = union(enum) { frame: anyerror!LogicalFrame, tick: std.Io.Cancelable!void };
        var outcomes: [2]Outcome = undefined;
        var select = std.Io.Select(Outcome).init(self.io, &outcomes);
        defer select.cancelDiscard();
        try select.concurrent(.frame, logicalFrame, .{ self.reader, buffer });
        try select.concurrent(.tick, logicalTick, .{ self.io, true });
        while (true) switch (try select.await()) {
            .tick => |outcome| {
                try outcome;
                self.setDeadline(self.limits.statement_timeout_ms);
                var arena: std.heap.ArenaAllocator = .init(self.alloc);
                defer arena.deinit();
                const backlog = try logical.vtable.poll(logical.ptr, arena.allocator(), self.request("", &.{}, &.{}), self.writer);
                try select.concurrent(.tick, logicalTick, .{ self.io, backlog });
            },
            .frame => |outcome| {
                const frame = try outcome;
                var arena: std.heap.ArenaAllocator = .init(self.alloc);
                defer arena.deinit();
                self.setDeadline(self.limits.statement_timeout_ms);
                switch (frame.tag) {
                    'd' => try logical.vtable.feedback(logical.ptr, arena.allocator(), self.request("", &.{}, &.{}), frame.body, self.writer),
                    'c' => {
                        if (frame.body.len != 0) return error.ProtocolViolation;
                        try logical.vtable.stop(logical.ptr, arena.allocator(), self.request("", &.{}, &.{}));
                        try self.message('c', "");
                        try self.message('C', "COPY 0\x00");
                        return;
                    },
                    'p' => {
                        defer std.crypto.secureZero(u8, frame.body);
                        try self.applyRenewal(frame.body);
                    },
                    'f' => {
                        if (frame.body.len == 0 or frame.body[frame.body.len - 1] != 0) return error.ProtocolViolation;
                        try logical.vtable.stop(logical.ptr, arena.allocator(), self.request("", &.{}, &.{}));
                        try self.sendError("57014", "Logical replication was canceled by the client.");
                        return;
                    },
                    'X' => {
                        if (frame.body.len != 0) return error.ProtocolViolation;
                        return error.EndOfStream;
                    },
                    else => return error.ProtocolViolation,
                }
                try select.concurrent(.frame, logicalFrame, .{ self.reader, buffer });
            },
        };
    }

    fn message(self: *Session, tag: u8, payload: []const u8) !void {
        if (payload.len > self.limits.frame_bytes - 4) return error.ProgramLimitExceeded;
        try self.writer.writeByte(tag);
        try self.writer.writeInt(u32, @intCast(payload.len + 4), .big);
        try self.writer.writeAll(payload);
    }

    fn parameterStatus(self: *Session, name: []const u8, value: []const u8) !void {
        const payload = try std.mem.concat(self.alloc, u8, &.{ name, &.{0}, value, &.{0} });
        defer self.alloc.free(payload);
        try self.message('S', payload);
    }

    pub fn sendError(self: *Session, code: []const u8, message_text: []const u8) !void {
        try self.flushNotices();
        try writeErrorResponse(self.writer, self.limits.frame_bytes, code, message_text);
    }

    fn sendDiagnostic(self: *Session, tag: u8, diagnostic: backend.Diagnostic, outcome: ?backend.MutationOutcome) !void {
        if (tag == 'E') try self.flushNotices();
        var bytes = std.Io.Writer.Allocating.init(self.alloc);
        defer bytes.deinit();
        try bytes.writer.writeAll(if (tag == 'N') "SNOTICE\x00C" else "SERROR\x00C");
        try bytes.writer.writeAll(&diagnostic.code.?);
        try bytes.writer.writeAll("\x00M");
        try bytes.writer.writeAll(diagnostic.message[0..diagnostic.message_len]);
        try bytes.writer.writeAll("\x00D");
        try std.json.Stringify.value(.{
            .mutation_outcome = if (outcome) |value| @tagName(value) else null,
            .transaction_id = if (diagnostic.transaction_id) |*id| @as([]const u8, id) else null,
            .retryable = diagnostic.retryable,
        }, .{ .emit_null_optional_fields = false }, &bytes.writer);
        try bytes.writer.writeAll("\x00\x00");
        try self.message(tag, bytes.written());
    }

    fn flushNotices(self: *Session) !void {
        const buffer = self.diagnostic.notices_buffer orelse return;
        while (buffer.sent < buffer.count) : (buffer.sent += 1) try self.sendNotice(buffer.get(buffer.sent));
    }
    fn sendNotice(self: *Session, notice: backend.Notice) !void {
        var bytes: std.Io.Writer.Allocating = .init(self.alloc);
        defer bytes.deinit();
        try bytes.writer.writeAll(if (notice.severity == .warning) "SWARNING\x00C" else "SNOTICE\x00C");
        try bytes.writer.writeAll(notice.code);
        try bytes.writer.writeAll("\x00M");
        try bytes.writer.writeAll(notice.message);
        try bytes.writer.writeAll("\x00\x00");
        try self.message('N', bytes.written());
    }
    fn complete(self: *Session, result: backend.Result) !void {
        try self.flushNotices();
        for (result.notices) |notice| try self.sendNotice(notice);
        const pending = std.mem.eql(u8, result.command_tag, "DDL PENDING");
        const unknown = pending and result.mutation_outcome == null;
        // Catalog admission and constraint activation have separate recovery
        // receipts. Prefer admission for an unknown outcome and activation
        // after commit. Emit the other receipt as a notice so both survive.
        const first = if (unknown) result.catalog_receipt_json else result.ddl_receipt_json;
        const second = if (unknown) result.ddl_receipt_json else result.catalog_receipt_json;
        if (first != null) if (second) |receipt| {
            try self.sendDdlReceipt('N', "SNOTICE\x00C01000\x00MAdditional DDL recovery receipt\x00D", receipt);
        };
        if (first orelse second) |receipt| {
            try self.sendDdlReceipt(if (pending) 'E' else 'N', if (unknown)
                "SERROR\x00C40003\x00MDDL admission outcome is unknown; do not replay; inspect receipt\x00D"
            else if (pending and result.resumable_managed_create)
                "SERROR\x00C55000\x00MManaged table enrollment is pending; repeat the exact CREATE TABLE with the same enrollment ID to resume\x00D"
            else if (pending)
                "SERROR\x00C55000\x00MDDL operation was durably admitted but is not ready; do not replay; inspect receipt\x00D"
            else
                "SNOTICE\x00C01000\x00MDDL operation committed; inspect receipt for validation readiness\x00D", receipt);
            if (pending) return;
        }
        if (result.mutation_outcome) |outcome| {
            if (outcome != .committed or result.transaction_id != null) {
                var receipt = backend.Diagnostic{};
                receipt.set("01000", "mutation committed; receipt records asynchronous completion state", result.transaction_id, false);
                try self.sendDiagnostic('N', receipt, outcome);
            }
        }
        try self.command(result.command_tag);
    }

    fn sendDdlReceipt(self: *Session, tag: u8, prefix: []const u8, receipt: []const u8) !void {
        const bytes = try std.mem.concat(self.alloc, u8, &.{ prefix, receipt, "\x00\x00" });
        defer self.alloc.free(bytes);
        try self.message(tag, bytes);
    }

    fn finishIdleCycle(self: *Session) void {
        self.clearPortals();
        if (self.pool) |pool| pool.release(self.io, &self.slot);
    }

    fn ready(self: *Session) !void {
        try self.message('Z', &.{@backingInt(self.status)});
        self.idle_boundary = self.status == .idle;
        // Simple queries (including errors), Sync, and Sync consumed by COPY
        // end an implicit transaction. Flush and PortalSuspended do not.
        if (self.status == .idle) self.finishIdleCycle();
    }

    fn command(self: *Session, tag: []const u8) !void {
        if (std.mem.indexOfScalar(u8, tag, 0) != null) return error.InvalidResult;
        const payload = try std.mem.concat(self.alloc, u8, &.{ tag, &.{0} });
        defer self.alloc.free(payload);
        try self.message('C', payload);
    }

    fn rowDescription(self: *Session, columns: []const backend.Column, formats: []const u16) !void {
        if (columns.len == 0) return self.message('n', "");
        var size: usize = 2;
        for (columns) |column| {
            size += column.name.len + 19;
            if (size > self.limits.frame_bytes - 4) return error.ProgramLimitExceeded;
        }
        var bytes = try std.Io.Writer.Allocating.initCapacity(self.alloc, size);
        defer bytes.deinit();
        try bytes.writer.writeInt(u16, @intCast(columns.len), .big);
        for (columns, 0..) |column, index| {
            if (std.mem.indexOfScalar(u8, column.name, 0) != null) return error.InvalidResult;
            try bytes.writer.writeAll(column.name);
            try bytes.writer.writeByte(0);
            try bytes.writer.writeInt(u32, 0, .big);
            try bytes.writer.writeInt(u16, 0, .big);
            try bytes.writer.writeInt(u32, try values.columnOid(column), .big);
            try bytes.writer.writeInt(i16, values.columnTypeSize(column), .big);
            try bytes.writer.writeInt(i32, try values.columnModifier(column), .big);
            try bytes.writer.writeInt(u16, formatAt(formats, index), .big);
        }
        try self.message('T', bytes.written());
    }

    fn trimRowBuffer(self: *Session, bytes: *std.Io.Writer.Allocating) void {
        if (bytes.writer.buffer.len > 64 * 1024) {
            bytes.deinit();
            bytes.* = std.Io.Writer.Allocating.init(self.alloc);
        }
    }
    fn encodeDataRow(self: *Session, bytes: *std.Io.Writer.Allocating, work: *WorkContext, columns: []const backend.Column, formats: []const u16, row: []const std.json.Value, null_flags: ?[]const bool) !void {
        if (row.len != columns.len) return error.InvalidResult;
        if (null_flags) |flags| if (flags.len != row.len) return error.InvalidResult;
        bytes.writer.writeInt(u16, @intCast(row.len), .big) catch return error.OutOfMemory;
        for (row, columns, 0..) |value, column, index| {
            try work.pollCheckpoint(1);
            const payload_limit = self.limits.frame_bytes -| 4;
            const remaining_headers = (row.len - index) * 4;
            if (bytes.written().len > payload_limit or remaining_headers > payload_limit - bytes.written().len) return error.ProgramLimitExceeded;
            const cell_limit = payload_limit - bytes.written().len - remaining_headers;
            const sql_null = if (null_flags) |flags| flags[index] else value == .null;
            if (sql_null) {
                if (value != .null) return error.InvalidResult;
                bytes.writer.writeInt(i32, -1, .big) catch return error.OutOfMemory;
                continue;
            }
            const position = bytes.written().len;
            bytes.writer.writeInt(i32, 0, .big) catch return error.OutOfMemory;
            values.encodeColumnWithContext(self.alloc, &bytes.writer, column, formatAt(formats, index), value, cell_limit, work) catch |err| return if (err == error.WriteFailed) error.OutOfMemory else err;
            const length = bytes.written().len - position - 4;
            if (length > self.limits.frame_bytes -| 4 or length > std.math.maxInt(i32)) return error.ProgramLimitExceeded;
            std.mem.writeInt(i32, bytes.writer.buffer[position..][0..4], @intCast(length), .big);
        }
        if (bytes.written().len > self.limits.frame_bytes -| 4) return error.ProgramLimitExceeded;
    }
    fn appendDataCell(self: *Session, bytes: *std.Io.Writer.Allocating, work: *WorkContext, column: backend.Column, format: u16, value: backend.Cell, remaining_columns: usize) !void {
        try work.pollCheckpoint(1);
        const payload_limit = self.limits.frame_bytes -| 4;
        const remaining_headers = std.math.mul(usize, remaining_columns, 4) catch return error.ProgramLimitExceeded;
        if (bytes.written().len > payload_limit or remaining_headers > payload_limit - bytes.written().len) return error.ProgramLimitExceeded;
        const cell_limit = payload_limit - bytes.written().len - remaining_headers;
        if (value.sql_null) {
            if (value.value != .null or value.array != null or value.numeric != null or value.json_bytes != null or value.frozen_json != null) return error.InvalidResult;
            bytes.writer.writeInt(i32, -1, .big) catch return error.OutOfMemory;
            return;
        }
        const position = bytes.written().len;
        bytes.writer.writeInt(i32, 0, .big) catch return error.OutOfMemory;
        values.encodeCellWithContext(work.alloc, &bytes.writer, column, format, value, cell_limit, work) catch |err| return if (err == error.WriteFailed) error.OutOfMemory else err;
        const length = bytes.written().len - position - 4;
        if (length > std.math.maxInt(i32)) return error.ProgramLimitExceeded;
        std.mem.writeInt(i32, bytes.writer.buffer[position..][0..4], @intCast(length), .big);
    }
    fn deliverSelect(self: *Session, result: backend.Result, formats: []const u16, req: backend.Request, offset: *usize, count: usize, first_delivery: bool, describe_rows: bool) !void {
        const authority = result.cursor_authority orelse return error.InvalidSqlBackendResponse;
        var remaining = count;
        var materialized = first_delivery;
        while (true) {
            var scratch = std.heap.ArenaAllocator.init(self.alloc);
            defer scratch.deinit();
            try req.check();
            try authority.validate(authority.ptr, scratch.allocator(), self.identity orelse return error.AuthenticationFailed, req, materialized);
            try req.check();
            if (describe_rows and materialized and result.columns.len != 0) try self.rowDescription(result.columns, formats);
            const page = @min(remaining, 256);
            try self.dataResult(try result.view(offset.*, page), formats);
            offset.* += page;
            remaining -= page;
            if (remaining == 0) break;
            try self.writer.flush();
            materialized = false;
        }
    }

    fn deliverSimpleResult(self: *Session, result: backend.Result, req: backend.Request) !void {
        if (result.cursor_authority != null or std.mem.eql(u8, result.command_tag, "SELECT") or std.mem.startsWith(u8, result.command_tag, "SELECT ")) {
            var offset: usize = 0;
            try self.deliverSelect(result, &.{}, req, &offset, result.rowCount(), true, true);
        } else {
            if (result.columns.len > 0) try self.rowDescription(result.columns, &.{});
            try self.dataResult(result, &.{});
        }
        try self.complete(result);
    }

    fn dataResult(self: *Session, result: backend.Result, formats: []const u16) !void {
        const cells = result.cells orelse return self.dataRows(result.columns, formats, result.rows, result.sql_nulls);
        if (cells.width != result.columns.len or result.rows.len != 0 or result.sql_nulls != null) return error.InvalidResult;
        var bytes = std.Io.Writer.Allocating.init(self.alloc);
        defer bytes.deinit();
        var scratch = std.heap.ArenaAllocator.init(self.alloc);
        defer scratch.deinit();
        const req = self.request("", &.{}, &.{});
        var work = req.workContext(scratch.allocator());
        for (0..cells.count) |row| {
            if (!scratch.reset(.{ .retain_with_limit = 64 * 1024 })) _ = scratch.reset(.free_all);
            bytes.writer.end = 0;
            bytes.writer.writeInt(u16, @intCast(result.columns.len), .big) catch return error.OutOfMemory;
            for (result.columns, 0..) |column, index| {
                const value = try result.cell(scratch.allocator(), row, index);
                try self.appendDataCell(&bytes, &work, column, formatAt(formats, index), value, result.columns.len - index);
            }
            if (bytes.written().len > self.limits.frame_bytes -| 4) return error.ProgramLimitExceeded;
            try self.message('D', bytes.written());
            self.trimRowBuffer(&bytes);
        }
    }

    fn dataRows(self: *Session, columns: []const backend.Column, formats: []const u16, rows: []const []const std.json.Value, flags: ?[]const []const bool) !void {
        if (flags) |bits| if (bits.len != rows.len) return error.InvalidResult;
        var bytes = std.Io.Writer.Allocating.init(self.alloc);
        defer bytes.deinit();
        const req = self.request("", &.{}, &.{});
        var work = req.workContext(self.alloc);
        for (rows, 0..) |row, index| {
            bytes.writer.end = 0;
            try self.encodeDataRow(&bytes, &work, columns, formats, row, if (flags) |bits| bits[index] else null);
            try self.message('D', bytes.written());
            self.trimRowBuffer(&bytes);
        }
    }
};

fn oauthBearer(cursor: *Cursor) ![]const u8 {
    if (!std.mem.eql(u8, try cursor.string(), "OAUTHBEARER")) return error.ProtocolViolation;
    const len = try cursor.int(u32);
    // Reserve space for GS2, host, port and SASL framing independently.
    if (len > backend.max_oauth_token_bytes + 1024) return error.ProtocolViolation;
    const response = try cursor.take(len);
    if (!std.mem.startsWith(u8, response, "n,,\x01") or !std.mem.endsWith(u8, response, "\x01\x01") or response.len < 6) return error.ProtocolViolation;
    var fields = std.mem.splitScalar(u8, response[4 .. response.len - 2], 1);
    var result: ?[]const u8 = null;
    while (fields.next()) |field| {
        if (std.mem.eql(u8, field, "auth=")) {
            if (result != null) return error.ProtocolViolation;
            result = "";
        } else if (std.mem.startsWith(u8, field, "auth=Bearer ")) {
            if (result != null) return error.ProtocolViolation;
            result = field[12..];
        } else if (!std.mem.startsWith(u8, field, "host=") and !std.mem.startsWith(u8, field, "port=")) return error.ProtocolViolation;
    }
    const token = result orelse return error.ProtocolViolation;
    if (token.len > backend.max_oauth_token_bytes) return error.ProtocolViolation;
    return token;
}

pub const Cursor = struct {
    bytes: []const u8,
    offset: usize = 0,
    pub fn take(self: *Cursor, len: usize) ![]const u8 {
        if (len > self.bytes.len - self.offset) return error.ProtocolViolation;
        const value = self.bytes[self.offset..][0..len];
        self.offset += len;
        return value;
    }
    pub fn int(self: *Cursor, comptime T: type) !T {
        return std.mem.readInt(T, (try self.take(@sizeOf(T)))[0..@sizeOf(T)], .big);
    }
    pub fn string(self: *Cursor) ![]const u8 {
        const end = std.mem.indexOfScalarPos(u8, self.bytes, self.offset, 0) orelse return error.ProtocolViolation;
        const value = self.bytes[self.offset..end];
        self.offset = end + 1;
        if (!std.unicode.utf8ValidateSlice(value)) return error.ProtocolViolation;
        return value;
    }
    pub fn finish(self: Cursor) !void {
        if (self.offset != self.bytes.len) return error.ProtocolViolation;
    }
};

fn formatAt(formats: []const u16, index: usize) u16 {
    return if (formats.len == 0) 0 else if (formats.len == 1) formats[0] else formats[index];
}
fn cloneColumns(alloc: std.mem.Allocator, columns: []const backend.Column) ![]const backend.Column {
    return backend.cloneColumnsLeaky(alloc, columns);
}
fn columnsEqual(a: []const backend.Column, b: []const backend.Column) bool {
    if (a.len != b.len) return false;
    for (a, b) |left, right| if (!backend.sameColumnType(left, right) or !std.mem.eql(u8, left.name, right.name)) return false;
    return true;
}

test "pgwire retained SQL and parameter arenas wipe independently on close" {
    var bytes: [16384]u8 = @splat(0);
    var pool = std.heap.FixedBufferAllocator.init(&bytes);
    var session: Session = .{ .alloc = pool.allocator(), .io = std.testing.io, .source = undefined, .reader = undefined, .writer = undefined };
    const statement = "SELECT pgp_sym_encrypt($1, 'retained-secret')";
    const parameter = "portal-parameter";
    {
        var portal = std.heap.ArenaAllocator.init(session.retainedValuesAllocator());
        defer portal.deinit();
        const copied = blk: {
            var prepared = std.heap.ArenaAllocator.init(session.retainedValuesAllocator());
            defer prepared.deinit();
            const source = try prepared.allocator().dupe(u8, statement);
            _ = try prepared.allocator().dupe(u8, "prepared-generation");
            try std.testing.expect(std.mem.indexOf(u8, &bytes, "prepared-generation") != null);
            break :blk try portal.allocator().dupe(u8, source);
        };
        try std.testing.expect(std.mem.indexOf(u8, &bytes, "prepared-generation") == null);
        try std.testing.expectEqualStrings(statement, copied);
        _ = try portal.allocator().dupe(u8, parameter);
        try std.testing.expect(std.mem.indexOf(u8, &bytes, parameter) != null);
    }
    try std.testing.expectEqual(@as(usize, 0), session.retained_values.?.live);
    try std.testing.expect(std.mem.allEqual(u8, &bytes, 0));
}

test "pgwire truncated frontend messages wipe partial input on stack and heap" {
    var bytes: [64]u8 = @splat(0);
    var pool = std.heap.FixedBufferAllocator.init(&bytes);
    for ([_]usize{ 8, 1 }) |capacity| {
        var reader = std.Io.Reader.fixed("\x00\x00\x00\x0cdata");
        var session: Session = .{ .alloc = pool.allocator(), .io = std.testing.io, .source = undefined, .reader = &reader, .writer = undefined };
        var local: [8]u8 = @splat(1);
        try std.testing.expectError(error.EndOfStream, session.readFrontendPayload(local[0..capacity]));
        if (capacity == local.len) try std.testing.expect(std.mem.allEqual(u8, &local, 0));
        try std.testing.expect(std.mem.allEqual(u8, &bytes, 0));
    }
}

test "pgwire result shape fences array element identity across prepared and cursor pages" {
    const int4 = [_]backend.Column{.{ .name = "items", .type = .array, .element_type = .int32 }};
    const int8 = [_]backend.Column{.{ .name = "items", .type = .array, .element_type = .int64 }};
    const missing = [_]backend.Column{.{ .name = "items", .type = .array }};
    const json = [_]backend.Column{.{ .name = "items", .type = .json }};
    try std.testing.expect(columnsEqual(&int4, &int4));
    try std.testing.expect(!columnsEqual(&int4, &int8));
    try std.testing.expect(!columnsEqual(&int4, &missing));
    try std.testing.expect(!columnsEqual(&int4, &json));
    var renamed = int4;
    renamed[0].name = "renamed";
    try std.testing.expect(!columnsEqual(&int4, &renamed));
}

test "pgwire NUMERIC result identity fences precision scale and unconstrained results" {
    const scalar = [_]backend.Column{.{ .name = "n", .type = .number, .element_type = .numeric, .numeric_modifier = .{ .precision = 4, .scale = 2 } }};
    var changed = scalar;
    changed[0].numeric_modifier.?.scale = 1;
    try std.testing.expect(columnsEqual(&scalar, &scalar));
    try std.testing.expect(!columnsEqual(&scalar, &changed));
    changed[0].numeric_modifier = null;
    try std.testing.expect(!columnsEqual(&scalar, &changed));
}

test "pgwire typed parameter failures retain actionable PostgreSQL SQLSTATEs" {
    try std.testing.expectEqualStrings("25P02", sqlstate(error.SqlTransactionAborted));
    try std.testing.expectEqualStrings("42804", sqlstate(error.SqlAssignmentTypeMismatch));
    try std.testing.expectEqualStrings("0A000", sqlstate(error.SqlRangeTrackingRequired));
    try std.testing.expectEqualStrings("22P02", sqlstate(error.SqlInvalidTextRepresentation));
    try std.testing.expectEqualStrings("22P03", sqlstate(error.InvalidSqlBinaryRepresentation));
    try std.testing.expectEqualStrings("42804", sqlstate(error.SqlBinaryTypeMismatch));
    try std.testing.expectEqualStrings("22003", sqlstate(error.SqlNumericOutOfRange));
    try std.testing.expectEqualStrings("22021", sqlstate(error.SqlInvalidTextEncoding));
    try std.testing.expectEqualStrings("22P05", sqlstate(error.SqlJsonUnicodeEscape));
    try std.testing.expectEqualStrings("08P01", sqlstate(error.SqlProtocolViolation));
    try std.testing.expectEqualStrings("XX000", sqlstate(error.SqlJsonbUnsupportedVersion));
    try std.testing.expectEqualStrings("53200", sqlstate(error.OutOfMemory));
    try std.testing.expectEqualStrings("54000", sqlstate(error.SqlProgramLimitExceeded));
    try std.testing.expect(std.mem.indexOf(u8, sqlMessage(error.SqlJsonUnicodeEscape), "SqlJsonUnicodeEscape") == null);
    try std.testing.expect(std.mem.indexOf(u8, sqlMessage(error.InvalidParameter), "InvalidParameter") == null);
    try std.testing.expectEqualStrings("42P08", sqlstate(error.ConflictingSqlParameterTypes));
    try std.testing.expectEqualStrings("40001", sqlstate(error.RowPolicyCatalogChanged));
}

test "pgwire replication spool admission reports temporary unavailability" {
    try std.testing.expectEqualStrings("57P03", sqlstate(error.PgSpoolStorageUnsupported));
    try std.testing.expectEqualStrings("The replication spool is unavailable.", sqlMessage(error.PgSpoolStorageUnsupported));
}

test "pgwire transaction pool bounds error delivery after a full queue" {
    const io = std.testing.io;
    var pool: Pool = .{ .capacity = 1, .max_waiters = 0, .wait_timeout_ms = std.math.maxInt(u32) };
    var owner: Pool.Slot = .{};
    try std.testing.expect(try pool.tryAcquire(io, &owner));
    defer pool.release(io, &owner);

    const deadlines = @import("deadlines.zig");
    var queue: deadlines.Queue = .{};
    var timer: deadlines.Timer = .{ .queue = &queue };
    defer timer.remove(io);
    var session: Session = .{
        .alloc = std.testing.allocator,
        .io = io,
        .source = undefined,
        .reader = undefined,
        .writer = undefined,
        .limits = .{ .statement_timeout_ms = 5000 },
        .pool = &pool,
        .timer = &timer,
    };
    session.setDeadline(1000);
    const original = session.deadline_ns.load(.acquire);
    try std.testing.expectError(error.TransactionPoolFull, session.acquireTransactionSlot());
    try std.testing.expectEqual(original, session.deadline_ns.load(.acquire));
    try std.testing.expectEqual(original + 5000 * std.time.ns_per_ms, timer.node.key.ns);

    // Capacity can become available between the initial check and enqueue.
    // An expired request still receives the timeout and never owns the slot.
    pool.release(io, &owner);
    try std.testing.expectError(error.TransactionPoolTimeout, pool.wait(io, &session.slot, &session.cancel_requested, .{
        .raw = .{ .nanoseconds = 0 },
        .clock = .awake,
    }));
    try std.testing.expectEqual(@as(u16, 0), pool.used);
}

fn sqlstate(err: anyerror) []const u8 {
    return switch (err) {
        error.AuthenticationFailed, error.Unauthorized => "28000",
        error.InvalidPassword => "28P01",
        error.Forbidden, error.AccessDenied, error.SettingWriteForbidden => "42501",
        error.QueryCanceled, error.Timeout, error.CopyAborted => "57014",
        error.InvalidCopyData => "22P04",
        error.UniqueConstraintViolation => "23505",
        error.ForeignKeyParentMissing, error.ForeignKeyReferenced => "23503",
        error.InvalidParameter => "22P02",
        error.SqlInvalidTextRepresentation, error.InvalidSqlArrayShape => "22P02",
        error.SqlInvalidCharacterEncoding, error.SqlCharsetUntranslatableCharacter, error.InvalidSqlBinaryRepresentation, error.SqlBinaryTypeMismatch, error.SqlJsonUnicodeEscape, error.SqlUntranslatableCharacter, error.SqlProtocolViolation, error.SqlJsonbUnsupportedVersion => @import("antfly_local_sources").sql_errors.describe(err).code,
        error.SqlNumericOutOfRange => "22003",
        error.SqlInvalidTextEncoding => "22021",
        error.SqlArraySubscriptError => "2202E",
        error.ConflictingSqlParameterTypes => "42P08",
        error.UnknownSqlParameterType => "42P18",
        error.InvalidStatementName => "26000",
        error.InvalidPortalName => "34000",
        error.InvalidCursorName => "34000",
        error.InvalidCursorDefinition => "42P11",
        error.DuplicatePreparedStatement => "42P05",
        error.DuplicatePortal => "42P03",
        error.DuplicateCursorName => "42P03",
        error.ProtocolViolation => "08P01",
        error.OutOfMemory => "53200",
        error.ProgramLimitExceeded => "54000",
        error.SyntaxError => "42601",
        error.MetadataMutationOutcomeUnknown, error.CommitDecisionUnknown, error.SourceOutcomeUnresolved => "40003",
        error.ReplicationSlotActive => "55006",
        error.ReplicationSlotNotFound => "42704",
        error.ChangefeedResynchronizationRequired,
        error.ChangefeedLeaseExpired,
        error.ChangefeedConflict,
        error.HistoryResynchronizationRequired,
        error.HistoryCheckpointConflict,
        error.HistoryConsumerConflict,
        error.HistoryAuthorityRequired,
        error.HistoryPreparedTransactionsPresent,
        => "55000",
        error.ChangefeedBackpressure, error.HistoryFull, error.HistoryConsumerLimit => "53300",
        error.HistoryTooLarge, error.PgoutputMessageTooLarge, error.PgSpoolMessageTooLarge => "54000",
        error.ChangefeedCapabilityUnsupported => "0A000",
        error.PgSpoolStorageUnsupported => "57P03",
        error.ActiveSqlTransaction => "25001",
        error.PgReplicationSyntax => "42601",
        error.InvalidReplicationOption, error.DuplicateReplicationOption, error.InvalidReplicationSlotName => "22023",
        error.UnsupportedReplicationMode, error.UnsupportedReplicationOption => "0A000",
        error.InvalidSqlSyntax => "42601",
        error.DuplicateSqlColumn => "42701",
        error.SqlInvalidParameterValue => "22023",
        error.InvalidReadRequirements, error.ReadReceiptGenerationMismatch => "22023",
        error.UnsupportedReadVisibility, error.SqlPartitionUniqueKeyMissing, error.SqlPartitionRoutingRequired => "0A000",
        error.ReadRequirementNotReady => "53300",
        error.CatalogGenerationChanged, error.PartitionCatalogChanged, error.RowPolicyCatalogChanged, error.ReadSnapshotTooOld => "40001",
        error.InFailedSqlTransaction => "25P02",
        error.CursorMustBeInTransaction, error.NoActiveSqlTransaction => "25P01",
        error.CursorNotScrollable => "55000",
        error.InvalidSqlParameters, error.InvalidSqlParameter, error.InvalidSqlNumber, error.SqlTypeMismatch, error.InvalidSqlLimit, error.InvalidSettingValue => "22023",
        error.SqlSubstringError => "22011",
        error.InvalidSqlCharacterCode => "54000",
        error.SqlNotNullViolation => "23502",
        error.SqlPartitionBoundViolation, error.SqlNoPartitionForRow => "23514",
        error.SqlPartitionOverlap, error.SqlEmptyPartitionBound, error.SqlPartitionFamilyDdlRequired, error.SqlAlreadyPartition, error.SqlNotPartition, error.SqlPartitionCycle => @import("antfly_local_sources").sql_errors.describe(err).code,
        error.SqlProgramLimitExceeded, error.SqlResultTooLarge, error.SqlLimitExceeded, error.SettingLimitExceeded, error.RowPolicyLimitExceeded => "54000",
        error.UnknownSetting => "42704",
        error.SettingCatalogChanged => "55000",
        error.UnknownColumn => "42703",
        error.UnknownTable => "42P01",
        error.SqlDdlInTransaction => "25001",
        error.PreparedTransactionWithHeldCursor, error.SqlSearchUnavailable, error.UnsupportedSqlExecution, error.UnsupportedSqlShape, error.SqlStatementSnapshotRequired => "0A000",
        error.UnsupportedStartupOption, error.UnsupportedFormattingSetting => "0A000",
        error.UnsupportedEncoding => "22021",
        error.PortalExecutionFailed => "55000",
        error.TransactionPoolTimeout => "57014",
        error.TransactionPoolFull, error.TooManyConnections, error.SqlWriteCapacityUnavailable => "53300",
        error.CachedPlanResultTypeChanged, error.UnsupportedParameterType, error.UnsupportedParameterFormat, error.UnsupportedResultFormat, error.UnsupportedProtocolMessage, error.UnsupportedContinuation, error.UnsupportedResultPrecision, error.UnsupportedStatement, error.ResultShapeChanged => "0A000",
        // Native SQL failures share one diagnostic authority with HTTP. A
        // protocol-local operation (including a captured cursor continuation)
        // must not turn a native 25P02/42804/etc. into an internal error.
        else => @import("antfly_local_sources").sql_errors.describe(err).code,
    };
}

fn sqlMessage(err: anyerror) []const u8 {
    if (err == error.TransactionPoolFull) return "The pgwire listener transaction wait queue is full.";
    if (err == error.TransactionPoolTimeout) return "Timed out waiting for a pgwire listener transaction slot.";
    if (err == error.InvalidCopyData) return "Invalid COPY input: check column count, quoting, and binary framing.";
    if (err == error.CopyAborted) return "COPY input was canceled by the client.";
    switch (err) {
        error.ChangefeedResynchronizationRequired, error.HistoryResynchronizationRequired => return "The retained position is no longer available. Resume from a fresh snapshot.",
        error.ChangefeedLeaseExpired => return "The changefeed lease expired. Reopen the feed before resuming.",
        error.PgSpoolStorageUnsupported => return "The replication spool is unavailable.",
        error.ChangefeedConflict, error.HistoryCheckpointConflict, error.HistoryConsumerConflict => return "The retained replication state changed. Reopen the feed and verify the acknowledged position.",
        error.HistoryAuthorityRequired => return "The retained history owner could not authorize this request.",
        error.HistoryPreparedTransactionsPresent => return "Prepared transactions still own history required by this replication operation.",
        error.ChangefeedBackpressure, error.HistoryFull, error.HistoryConsumerLimit => return "Replication capacity is exhausted. Retry when retained history or consumer capacity becomes available.",
        error.HistoryTooLarge => return "The requested replication history exceeds the configured size limit.",
        error.MetadataMutationOutcomeUnknown, error.SourceOutcomeUnresolved => return "The replication operation outcome is unknown. Inspect its state before retrying.",
        error.HistoryCorrupt => return "The retained replication history failed an integrity check.",
        else => {},
    }
    const diagnostic = @import("antfly_local_sources").sql_errors.describe(err);
    const code = sqlstate(err);
    if (std.mem.eql(u8, diagnostic.code, code)) return diagnostic.message;
    if (std.mem.eql(u8, code, "08P01")) return "The PostgreSQL protocol message is incomplete or malformed.";
    if (std.mem.eql(u8, code, "22P02")) return "A parameter payload has invalid PostgreSQL input syntax.";
    if (std.mem.eql(u8, code, "57014")) return "The query was cancelled.";
    if (std.mem.eql(u8, code, "0A000")) return "The request requires an unsupported PostgreSQL protocol feature.";
    if (std.mem.startsWith(u8, code, "28")) return "PostgreSQL authentication failed.";
    return "The PostgreSQL protocol request could not be completed.";
}

test "pgwire cursor prepared and page identities fence all precise temporal kinds" {
    const Kind = @import("antfly_local_sources").sql_temporal_value.Kind;
    const kinds = [_]Kind{ .date, .time, .time_tz, .timestamp, .timestamp_tz, .interval };
    for (kinds) |left| for (kinds) |right| {
        const a = [_]backend.Column{.{ .name = "t", .type = .datetime, .temporal_kind = left }};
        const b = [_]backend.Column{.{ .name = "t", .type = .datetime, .temporal_kind = right }};
        try std.testing.expectEqual(left == right, columnsEqual(&a, &b));
    };
    const implicit = [_]backend.Column{.{ .name = "t", .type = .datetime }};
    const explicit = [_]backend.Column{.{ .name = "t", .type = .datetime, .temporal_kind = .timestamp_tz }};
    try std.testing.expect(columnsEqual(&implicit, &explicit));
}

test "pgwire OAUTHBEARER discovery and token frames" {
    for ([_]struct { body: []const u8, token: []const u8 }{
        .{ .body = "n,,\x01auth=\x01\x01", .token = "" },
        .{ .body = "n,,\x01host=db\x01port=5432\x01auth=Bearer abc.def.ghi\x01\x01", .token = "abc.def.ghi" },
    }) |item| {
        var bytes: [128]u8 = undefined;
        const mech = "OAUTHBEARER\x00";
        @memcpy(bytes[0..mech.len], mech);
        std.mem.writeInt(u32, bytes[mech.len..][0..4], @intCast(item.body.len), .big);
        const start = mech.len + 4;
        @memcpy(bytes[start..][0..item.body.len], item.body);
        var cursor = Cursor{ .bytes = bytes[0 .. start + item.body.len] };
        try std.testing.expectEqualStrings(item.token, try oauthBearer(&cursor));
        try cursor.finish();
    }
}
