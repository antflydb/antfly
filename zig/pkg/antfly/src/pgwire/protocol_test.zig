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
const protocol = @import("protocol.zig");
const backend = @import("backend.zig");

const Mock = struct {
    procedure_notice_failure: bool = false,
    describes: usize = 0,
    replication_enabled: bool = false,
    replication_denied: bool = false,
    replication_revoke_after_command: bool = false,
    replication_unknown: bool = false,
    replication_error: ?anyerror = null,
    replication_opens: usize = 0,
    replication_closes: usize = 0,
    replication_checks: usize = 0,
    invalid_slot_reply: enum { none, name, lsn, snapshot, plugin } = .none,
    replication_commands: usize = 0,
    replication_stream_enabled: bool = false,
    replication_large_payload: []const u8 = "",
    replication_stream_opens: usize = 0,
    replication_stream_closes: usize = 0,
    replication_close_offset: ?usize = null,
    replication_polls: usize = 0,
    replication_feedbacks: usize = 0,
    replication_ack: u64 = 0,
    replication_live_chunks: usize = 0,
    replication_revoke_after_poll: bool = false,
    replication_defer_first_poll: bool = false,
    replication_defer_first_feedback: bool = false,
    replication_wait_for_feedback: bool = false,
    catalog_rebind: bool = false,
    cached_rename: bool = false,
    probe_change_at: ?usize = null,
    compatible_revision: bool = false,
    cancel_during_validation: bool = false,
    cancel_during_pull: bool = false,
    cancel_during_open: bool = false,
    stream_without_detach: bool = false,
    session: ?*protocol.Session = null,
    replace_incarnation: bool = false,
    replace_before_setting_execute: bool = false,
    probes: usize = 0,
    catalog_revision: u64 = 1,
    cached_shape_change: bool = false,
    executions: usize = 0,
    receipt_budget_fallback: bool = false,
    receipt_budget_fallbacks: usize = 0,
    lake_log: [32]@import("session_commands.zig").LakeVisibility = undefined,
    lake_count: usize = 0,
    read_log: [64]@import("session_commands.zig").ReadRequirements = undefined,
    authentications: usize = 0,
    renewable_auth: bool = false,
    renewals: usize = 0,
    renewal_token: []const u8 = "renewed",
    disconnects: usize = 0,
    releases: usize = 0,
    fail_auth: bool = false,
    fail_execute: bool = false,
    execution_error: ?anyerror = null,
    json_null_results: bool = false,
    array_results: bool = false,
    array_parameters: bool = false,
    two_parameters: bool = false,
    native_parameters: bool = false,
    enum_view: ?*const @import("antfly_local_sources").sql_scalar.EnumValues.View = null,
    native_parameter_checks: usize = 0,
    result_override: ?backend.Result = null,
    result_override_executions: usize = 0,
    result_cells: bool = false,
    ddl_pending: bool = false,
    ddl_unknown: bool = false,
    unknown_outcome: bool = false,
    mutation_outcome: ?backend.MutationOutcome = null,
    completion_safe_after_run: bool = true,
    owned_results: bool = false,
    nested_owned_results: bool = false,
    result_releases: usize = 0,
    saw_binding_guard: bool = false,
    seen_parameter: ?i64 = null,
    expected_text_parameter: ?[]const u8 = null,
    saw_text_parameter: bool = false,
    saw_statement_unchanged: bool = false,
    entered: ?*std.Io.Event = null,
    blocked: bool = false,
    stream_rows: usize = 0,
    stream_definitions: ?[]const backend.Column = null,
    cursor_readable: bool = true,
    copy_out: ?@import("copy_out.zig").Options = null,
    copy_in: ?@import("copy_out.zig").Options = null,
    copy_predicate: bool = false,
    copy_staged: usize = 0,
    copy_committed: usize = 0,
    copy_sum: i64 = 0,
    copy_sql_nulls: usize = 0,
    copy_json_nulls: usize = 0,
    copy_instant: ?i64 = null,
    copy_batches: usize = 0,
    copy_batch_error: ?anyerror = null,
    copy_rollbacks: usize = 0,
    stream_text: ?[]const u8 = null,
    stream_cells: bool = false,
    stream_page_begin: usize = 0,
    expected_stream_statement: ?[]const u8 = null,
    expected_execute_statement: ?[]const u8 = null,
    expected_result_tag: ?[]const u8 = null,
    setting_stream_opens: usize = 0,
    stream_offset: usize = 0,
    stream_closes: usize = 0,
    stream_pulls: usize = 0,
    stream_live_pages: usize = 0,
    stream_detaches: usize = 0,
    stream_validations: usize = 0,
    revoke_after_commit: bool = false,
    transaction_detaches: usize = 0,
    unknown_commit: bool = false,
    cursor_revoked: bool = false,
    buffered_filter_changed: bool = false,
    revoke_on_buffered_resume: bool = false,
    deny_describe_at: ?usize = null,
    deny_stream_validation: bool = false,
    stream_lease_lost: bool = false,
    stream_fail_at: ?usize = null,
    failed_transactions: usize = 0,
    canceled: std.atomic.Value(bool) = .init(false),
    namespace_log: [16]@import("session_commands.zig").Namespace = undefined,
    path_log: [16]?@import("session_commands.zig").SearchPath = @splat(null),
    namespace_count: usize = 0,
    namespace_checks: usize = 0,
    track_sql_connection_start: bool = false,
    setting_load_error: ?anyerror = null,
    setting_load_error_once: bool = false,
    bare_connection_start_error: ?anyerror = null,
    sql_connection_starts: usize = 0,
    sql_connection_start_delay_ms: u32 = 0,
    sql_connection_pid_conflicts: usize = 0,
    cancel_after_sql_start: bool = false,
    shutdown_after_sql_start: bool = false,
    sql_connection_start_error: ?anyerror = null,
    sql_connection_receipt: ?[32]u8 = null,
    saw_distinct_owner_namespace: bool = false,
    expected_cursor_namespace: ?[]const u8 = null,
    setting_generation: u64 = 1,
    setting_snapshots: usize = 0,
    observed_setting: ?i64 = null,
    describe_setting_epoch: ?u64 = null,
    guarded_select_stream: bool = false,
    observed_setting_epoch: ?u64 = null,
    setting_epoch_changes_on_describe: bool = false,
    setting_changes_before_admission: bool = false,
    role_timeout_default: ?i64 = null,

    fn settingEpoch(self: *const Mock) ?u64 {
        return if (self.describe_setting_epoch) |epoch| epoch + (if (self.setting_epoch_changes_on_describe) self.describes - 1 else 0) else null;
    }

    fn checkSettingEpoch(self: *Mock, request: backend.Request) !void {
        self.observed_setting_epoch = request.setting_epoch;
        if (self.setting_epoch_changes_on_describe) {
            const expected = self.settingEpoch().? + @intFromBool(self.setting_changes_before_admission);
            if (request.setting_epoch != expected) {
                request.diagnostics.?.set("40001", "setting catalog changed before admission", null, true);
                return error.SettingCatalogChanged;
            }
        }
    }

    const source_tables: [2][2]backend.Backend.VTable = blk: {
        var tables: [2][2]backend.Backend.VTable = undefined;
        for (0..2) |native_index| for (0..2) |replication_index| {
            tables[native_index][replication_index] = .{
                .native_parameters = native_index == 1,
                .authenticate = authenticate,
                .refresh = refresh,
                .describe = describe,
                .description_current = descriptionCurrent,
                .execute = Mock.execute,
                .load_settings = loadSettings,
                .validate_namespace = validateNamespace,
                .evaluate_parameters = evaluateParameters,
                .fail_transaction = failTransaction,
                .open_stream = openStream,
                .disconnect = disconnect,
                .open_replication_session = if (replication_index == 1) openReplication else null,
            };
        };
        break :blk tables;
    };
    const guarded_source = blk: {
        var table = source_tables[0][0];
        table.guarded_select_stream = true;
        break :blk table;
    };
    const replication_source_with_sql_start = blk: {
        var table = source_tables[0][1];
        table.start_connection = startConnection;
        break :blk table;
    };
    fn source(self: *Mock) backend.Backend {
        if (self.track_sql_connection_start) return .{ .context = self, .vtable = &replication_source_with_sql_start };
        if (self.guarded_select_stream) return .{ .context = self, .vtable = &guarded_source };
        return .{ .context = self, .vtable = &source_tables[@intFromBool(self.native_parameters)][@intFromBool(self.replication_enabled)] };
    }
    fn startConnection(raw: *anyopaque, _: std.mem.Allocator, _: backend.Identity, request: backend.Request) !void {
        const self: *Mock = @ptrCast(@alignCast(raw));
        if (self.sql_connection_start_delay_ms != 0) try request.io.sleep(.fromMilliseconds(self.sql_connection_start_delay_ms), .awake);
        try request.check();
        self.sql_connection_starts += 1;
        if (self.shutdown_after_sql_start) self.session.?.timer.?.finished.set(request.io);
        if (self.cancel_after_sql_start) self.session.?.cancel_requested.store(true, .release);
        if (self.bare_connection_start_error) |err| return err;
        const err = if (self.sql_connection_starts <= self.sql_connection_pid_conflicts) error.SqlBackendPidInUse else self.sql_connection_start_error orelse return;
        // Match the native worker, including its ordinary SQL hint and any
        // preexisting transaction receipt.
        const diagnostic = request.diagnostics.?;
        if (diagnostic.code == null) {
            const errors = @import("antfly_local_sources").sql_errors;
            const safe = errors.describe(err);
            var buffer: [256]u8 = undefined;
            if (self.sql_connection_receipt) |receipt| {
                diagnostic.set("40003", "Reconcile the supplied enrollment receipt.", receipt, false);
            } else diagnostic.set(safe.code, errors.message(err, &buffer), null, safe.retryable);
        }
        return err;
    }
    fn openReplication(raw: *anyopaque, _: std.mem.Allocator, _: backend.Identity, request: backend.Request) !backend.ReplicationSession {
        const self: *Mock = @ptrCast(@alignCast(raw));
        try request.check();
        self.replication_opens += 1;
        if (self.replication_denied) return error.Forbidden;
        return .{ .context = self, .authorize = replicationAuthorize, .command = replicationCommand, .close = replicationClose, .open_stream = if (self.replication_stream_enabled) replicationStreamOpen else null };
    }
    fn replicationStreamOpen(raw: *anyopaque, _: std.mem.Allocator, request: backend.Request, start: backend.replication_commands.Start) !backend.ReplicationStream {
        const self: *Mock = @ptrCast(@alignCast(raw));
        try request.check();
        self.replication_stream_opens += 1;
        const resume_position = @max(@as(u64, 1), @backingInt(start.position));
        const end = self.replicationEnd();
        if (resume_position > end) return error.ChangefeedResynchronizationRequired;
        return .{ .context = self, .initial_lsn = @fromBackingInt(if (resume_position == end) end else @as(u64, 1)), .resume_lsn = @fromBackingInt(resume_position), .initial_end_lsn = @fromBackingInt(end), .poll = replicationPoll, .feedback = replicationFeedback, .close = replicationStreamClose };
    }
    fn replicationEnd(self: *const Mock) u64 {
        // Start LSN 1, 21-byte Begin and 26-byte Commit. A text Insert has
        // 13 bytes of framing plus the payload itself.
        return 48 + if (self.replication_large_payload.len == 0) @as(u64, 0) else @as(u64, self.replication_large_payload.len + 13);
    }

    fn replicationPoll(raw: *anyopaque, a: std.mem.Allocator, request: backend.Request, after: backend.pgoutput.Lsn, maximum: u32) !backend.ReplicationPoll {
        const self: *Mock = @ptrCast(@alignCast(raw));
        try request.check();
        self.replication_polls += 1;
        if (self.replication_defer_first_poll and self.replication_polls == 1) {
            try request.io.sleep(.fromMilliseconds(150), .awake);
            return error.ReplicationReadDeferred;
        }
        if (self.replication_revoke_after_poll) self.replication_denied = true;
        const offset = @backingInt(after);
        const end = self.replicationEnd();
        if (self.replication_wait_for_feedback and self.replication_feedbacks == 0) return .{ .end_lsn = @fromBackingInt(end) };
        if (offset == end) return .{ .end_lsn = @fromBackingInt(end) };
        const commit: backend.pgoutput.Lsn = @fromBackingInt(end - 26);
        const bytes = if (offset == 1)
            try backend.pgoutput.encode(a, .{ .begin = .{ .final_lsn = commit, .commit_time = 0, .xid = 42 } }, maximum)
        else if (offset == @backingInt(commit))
            try backend.pgoutput.encode(a, .{ .commit = .{ .commit_lsn = commit, .end_lsn = @fromBackingInt(end), .commit_time = 0 } }, maximum)
        else if (offset == 22 and self.replication_large_payload.len != 0)
            try backend.pgoutput.encode(a, .{ .insert = .{ .relation = 42, .values = &.{.{ .text = self.replication_large_payload }} } }, maximum)
        else
            return error.TestUnexpectedResult;
        self.replication_live_chunks += 1;
        return .{ .end_lsn = @fromBackingInt(end), .chunk = .{ .start_lsn = after, .bytes = bytes }, .owner = .{ .context = self, .release = replicationChunkRelease } };
    }
    fn replicationChunkRelease(raw: *anyopaque) void {
        const self: *Mock = @ptrCast(@alignCast(raw));
        self.replication_live_chunks -= 1;
    }
    fn replicationFeedback(raw: *anyopaque, _: std.mem.Allocator, request: backend.Request, feedback: backend.pgoutput.Feedback) !void {
        const self: *Mock = @ptrCast(@alignCast(raw));
        try request.check();
        self.replication_feedbacks += 1;
        if (self.replication_defer_first_feedback and self.replication_feedbacks == 1) {
            try request.io.sleep(.fromMilliseconds(150), .awake);
            return error.ReplicationFeedbackDeferred;
        }
        // The real slot authority rounds to complete issued transactions;
        // transport alone must never acknowledge a partial transaction.
        if (@backingInt(feedback.flushed) == 48) self.replication_ack = 48;
    }
    fn replicationStreamClose(raw: *anyopaque) void {
        const self: *Mock = @ptrCast(@alignCast(raw));
        std.debug.assert(self.replication_live_chunks == 0);
        self.replication_stream_closes += 1;
        if (self.session) |session| self.replication_close_offset = session.writer.end;
    }
    fn replicationAuthorize(raw: *anyopaque, _: std.mem.Allocator, request: backend.Request, _: ?backend.replication_commands.Command) !void {
        const self: *Mock = @ptrCast(@alignCast(raw));
        try request.check();
        self.replication_checks += 1;
        if (self.replication_denied or (self.replication_revoke_after_command and self.replication_commands != 0)) return error.Forbidden;
    }
    fn replicationClose(raw: *anyopaque) void {
        const self: *Mock = @ptrCast(@alignCast(raw));
        self.replication_closes += 1;
    }
    fn replicationCommand(raw: *anyopaque, a: std.mem.Allocator, request: backend.Request, command: backend.replication_commands.Command) !backend.Result {
        const self: *Mock = @ptrCast(@alignCast(raw));
        try request.check();
        self.replication_commands += 1;
        if (self.replication_unknown) return error.MetadataMutationOutcomeUnknown;
        if (self.replication_error) |err| {
            self.replication_error = null;
            return err;
        }
        const rows = try a.alloc([]const std.json.Value, if (command == .drop_slot) 0 else 1);
        if (command == .identify_system) {
            rows[0] = try a.dupe(std.json.Value, &.{ .{ .string = "123456789" }, .{ .integer = 1 }, .{ .string = "0/1" }, .{ .string = request.database orelse "db" } });
            return .{ .columns = &.{ .{ .name = "systemid", .type = .string }, .{ .name = "timeline", .type = .integer }, .{ .name = "xlogpos", .type = .string }, .{ .name = "dbname", .type = .string } }, .rows = rows, .command_tag = "IDENTIFY_SYSTEM" };
        }
        if (command == .create_slot) {
            rows[0] = try a.dupe(std.json.Value, &.{
                .{ .string = if (self.invalid_slot_reply == .name) "other-slot" else command.create_slot.slot },
                .{ .string = if (self.invalid_slot_reply == .lsn) "0/0" else "0/1" },
                if (command.create_slot.snapshot == .export_snapshot and self.invalid_slot_reply != .snapshot) .{ .string = "snapshot-fixture" } else .null,
                .{ .string = if (self.invalid_slot_reply == .plugin) "other-plugin" else "pgoutput" },
            });
            return .{ .columns = &.{ .{ .name = "slot_name", .type = .string }, .{ .name = "consistent_point", .type = .string }, .{ .name = "snapshot_name", .type = .string }, .{ .name = "output_plugin", .type = .string } }, .rows = rows, .command_tag = "CREATE_REPLICATION_SLOT", .mutation_outcome = .committed };
        }
        if (command != .drop_slot) return error.TestUnexpectedResult;
        return .{ .columns = &.{}, .rows = rows, .command_tag = "DROP_REPLICATION_SLOT", .mutation_outcome = .committed };
    }
    fn loadSettings(raw: *anyopaque, alloc: std.mem.Allocator, _: backend.Identity, request: backend.Request) !@import("antfly_local_sources").sql_setting_catalog.RawSnapshot {
        const self: *Mock = @ptrCast(@alignCast(raw));
        self.setting_snapshots += 1;
        if (self.setting_load_error) |err| {
            if (self.setting_load_error_once) self.setting_load_error = null;
            return err;
        }
        const definitions = try alloc.alloc(@import("antfly_local_sources").sql_setting_catalog.Definition, if (self.role_timeout_default != null) 4 else 3);
        definitions[0] = .{ .identity = .{ .id = 1, .generation = self.setting_generation }, .name = "app.limit", .kind = .integer, .session_writable = true, .default = .{ .integer = 3 } };
        definitions[1] = .{ .identity = .{ .id = 2, .generation = 1 }, .name = "app.tenant", .kind = .string, .policy_sensitive = true, .default = .{ .string = "owner" } };
        definitions[2] = .{ .identity = .{ .id = 3, .generation = 1 }, .name = "app.tenant_id", .kind = .string, .session_writable = true, .default = .{ .string = "unassigned" } };
        if (self.role_timeout_default) |value| definitions[3] = .{ .identity = .{ .id = 4, .generation = 1 }, .name = "statement_timeout", .kind = .integer, .session_writable = true, .default = .{ .integer = 0 }, .role_default = .{ .integer = value } };
        return .{ .scope = .{ .principal = "tester", .database = request.database orelse "db" }, .epoch = self.setting_generation, .definitions = definitions };
    }
    fn validateNamespace(raw: *anyopaque, _: std.mem.Allocator, _: backend.Identity, request: backend.Request) !void {
        const self: *Mock = @ptrCast(@alignCast(raw));
        try request.check();
        self.namespace_checks += 1;
        const name = request.namespace orelse "public";
        if (!std.mem.eql(u8, name, "public") and !std.mem.eql(u8, name, "analytics") and !std.mem.eql(u8, name, "tenant") and !std.mem.eql(u8, name, "tenant_schema")) return error.Forbidden;
    }
    fn failTransaction(raw: *anyopaque, _: backend.Identity, _: backend.Request) anyerror!void {
        const self: *Mock = @ptrCast(@alignCast(raw));
        self.failed_transactions += 1;
    }
    fn evaluateParameters(_: *anyopaque, alloc: std.mem.Allocator, _: backend.Identity, request: backend.Request, expressions: []const []const u8) ![]const std.json.Value {
        try request.check();
        const result = try alloc.alloc(std.json.Value, expressions.len);
        for (expressions, result) |expression, *value| {
            value.* = if (expression.len >= 2 and expression[0] == '\'' and expression[expression.len - 1] == '\'')
                .{ .string = expression[1 .. expression.len - 1] }
            else
                .{ .integer = try std.fmt.parseInt(i64, expression, 10) };
        }
        return result;
    }
    fn openStream(raw: *anyopaque, _: std.mem.Allocator, _: backend.Identity, request: backend.Request) !?backend.ReadStream {
        const self: *Mock = @ptrCast(@alignCast(raw));
        if (std.mem.indexOf(u8, request.statement, "application_name") != null or std.mem.indexOf(u8, request.statement, "client_encoding") != null) self.setting_stream_opens += 1;
        if (self.receipt_budget_fallback and std.mem.startsWith(u8, request.statement, "SELECT")) {
            const budget = request.read_receipt_budget orelse return error.InvalidSqlBackendResponse;
            // A failed streaming admission consumed this statement's budget.
            try std.testing.expect(budget.deadline_ns == null);
            budget.deadline_ns = 0;
            self.receipt_budget_fallbacks += 1;
            return null;
        }
        if (self.copy_out == null and (self.stream_rows == 0 or !std.mem.startsWith(u8, std.mem.trimStart(u8, request.statement, " \t\r\n"), "SELECT"))) return null;
        try self.checkSettingEpoch(request);
        self.read_log[self.lake_count] = request.read_requirements;
        self.lake_log[self.lake_count] = request.lake_visibility;
        self.lake_count += 1;
        if (self.expected_stream_statement) |expected| try std.testing.expectEqualStrings(expected, request.statement);
        try request.check();
        if (request.parameters.len > 0) self.seen_parameter = request.parameters[0].integer;
        self.saw_binding_guard = if (request.binding_guard) |guard| std.mem.eql(u8, guard, if (self.catalog_rebind) "current-catalog-binding" else "immutable-catalog-binding") else false;
        if (self.cancel_during_open) self.session.?.cancel_requested.store(true, .release);
        return .{ .context = self, .columns = self.streamColumns(), .next = nextPage, .close = closeStream, .detach = if (self.stream_without_detach) null else detachStream, .validate = validateStream, .copy_out = self.copy_out };
    }
    fn streamColumns(self: *Mock) []const backend.Column {
        if (self.stream_definitions) |columns| return columns;
        return if (self.stream_text != null) &.{.{ .name = "n", .type = .string }} else &.{.{ .name = "n", .type = .integer }};
    }
    fn detachStream(raw: *anyopaque) void {
        const self: *Mock = @ptrCast(@alignCast(raw));
        std.debug.assert(self.stream_live_pages == 0);
        self.stream_detaches += 1;
    }
    fn validateStream(raw: *anyopaque, _: std.mem.Allocator, request: backend.Request) !void {
        const self: *Mock = @ptrCast(@alignCast(raw));
        try request.check();
        if (self.expected_cursor_namespace) |expected| if (!std.mem.eql(u8, expected, request.namespace orelse "public")) return error.CatalogGenerationChanged;
        self.stream_validations += 1;
        if (self.cancel_during_validation) {
            const session = self.session.?;
            if (session.executing.load(.acquire)) session.cancel_requested.store(true, .release);
        }
        if (self.stream_lease_lost) return error.SessionLeaseLost;
        if (self.cursor_revoked or self.deny_stream_validation) return error.Forbidden;
    }
    fn nextPage(raw: *anyopaque, alloc: std.mem.Allocator, request: backend.Request, wanted: u32) !backend.StreamPage {
        const self: *Mock = @ptrCast(@alignCast(raw));
        try request.check();
        self.stream_pulls += 1;
        if (self.cancel_during_pull) self.session.?.cancel_requested.store(true, .release);
        if (self.stream_fail_at) |at| if (self.stream_offset >= at) return error.QueryCanceled;
        const count = @min(wanted, self.stream_rows - self.stream_offset);
        if (self.stream_text) |text| {
            const rows = try alloc.alloc([]const std.json.Value, count);
            for (rows) |*row| row.* = try alloc.dupe(std.json.Value, &.{.{ .string = text }});
            self.stream_offset += count;
            self.stream_live_pages += 1;
            return .{ .exhausted = self.stream_offset == self.stream_rows, .result = .{ .columns = self.streamColumns(), .rows = rows, .command_tag = "SELECT", .owner = .{ .context = self, .release = releaseStreamPage } } };
        }
        if (self.stream_cells) {
            std.debug.assert(self.stream_live_pages == 0);
            self.stream_page_begin = self.stream_offset;
            self.stream_offset += count;
            self.stream_live_pages += 1;
            return .{ .exhausted = self.stream_offset == self.stream_rows, .result = .{ .columns = self.streamColumns(), .cells = .{ .context = self, .count = count, .width = 1, .read = streamCell }, .command_tag = "SELECT", .owner = .{ .context = self, .release = releaseStreamPage } } };
        }
        const rows = try alloc.alloc([]const std.json.Value, count);
        for (rows, 0..) |*row, i| row.* = try alloc.dupe(std.json.Value, &.{.{ .integer = @intCast(self.stream_offset + i) }});
        self.stream_offset += count;
        self.stream_live_pages += 1;
        return .{ .exhausted = self.stream_offset == self.stream_rows, .result = .{ .columns = self.streamColumns(), .rows = rows, .command_tag = "SELECT", .owner = .{ .context = self, .release = releaseStreamPage } } };
    }
    fn releaseStreamPage(raw: *anyopaque) void {
        const self: *Mock = @ptrCast(@alignCast(raw));
        std.debug.assert(self.stream_live_pages > 0);
        self.stream_live_pages -= 1;
    }
    fn streamCell(raw: *anyopaque, _: std.mem.Allocator, row: usize, column: usize) !backend.Cell {
        const self: *Mock = @ptrCast(@alignCast(raw));
        std.debug.assert(self.stream_live_pages == 1 and column == 0);
        return .{ .value = .{ .integer = @intCast(self.stream_page_begin + row) }, .sql_null = false };
    }
    fn closeStream(raw: *anyopaque) void {
        const self: *Mock = @ptrCast(@alignCast(raw));
        std.debug.assert(self.releases == 0);
        std.debug.assert(self.stream_live_pages == 0);
        self.stream_closes += 1;
    }
    fn authenticate(raw: *anyopaque, _: std.mem.Allocator, user: []const u8, password: []const u8) !backend.Identity {
        const self: *Mock = @ptrCast(@alignCast(raw));
        self.authentications += 1;
        if (self.fail_auth or !std.mem.eql(u8, user, "tester") or !std.mem.eql(u8, password, "secret")) return error.Unauthorized;
        return .{ .context = self, .release = release, .detach_transaction = detachTransaction, .renewable = self.renewable_auth };
    }
    fn refresh(raw: *anyopaque, _: std.mem.Allocator, _: backend.Identity, token: []const u8) !void {
        const self: *Mock = @ptrCast(@alignCast(raw));
        if (!self.renewable_auth or !std.mem.eql(u8, token, self.renewal_token)) return error.Unauthorized;
        self.renewals += 1;
    }
    fn descriptionCurrent(raw: *anyopaque, _: std.mem.Allocator, _: backend.Identity, req: backend.Request, desc: backend.Description) !bool {
        const self: *Mock = @ptrCast(@alignCast(raw));
        try req.check();
        self.probes += 1;
        if (self.probe_change_at == self.probes) self.catalog_revision += 1;
        return desc.stamp.?.catalog.?.catalog_revision == self.catalog_revision;
    }

    fn validateBuffered(raw: *anyopaque, _: std.mem.Allocator, _: backend.Identity, req: backend.Request, materialized: bool) !void {
        const self: *const Mock = @ptrCast(@alignCast(raw));
        try req.check();
        if (self.cursor_revoked or self.buffered_filter_changed or (self.revoke_on_buffered_resume and !materialized)) return error.Forbidden;
    }
    fn describe(raw: *anyopaque, alloc: std.mem.Allocator, _: backend.Identity, request: backend.Request) !backend.Description {
        const self: *Mock = @ptrCast(@alignCast(raw));
        self.describes += 1;
        if (self.deny_describe_at == self.describes) return error.Forbidden;
        try request.check();
        if (self.enum_view) |view| {
            const columns = try alloc.alloc(backend.Column, 1);
            columns[0] = .{ .name = "state", .type = .enumeration, .enum_view = view };
            const descriptors = try alloc.alloc(backend.Parameter, 1);
            descriptors[0] = .{ .kind = .enumeration, .enum_view = view };
            return .{ .columns = columns, .parameter_types = &.{.enumeration}, .parameter_descriptors = descriptors };
        }
        if (self.replace_before_setting_execute and self.describes == 3) self.catalog_revision += 1;
        if (self.guarded_select_stream) return .{
            .stamp = .{ .catalog = .{ .catalog_revision = self.catalog_revision, .relation_epoch = .{ .incarnation = @splat(1), .revision = self.catalog_revision } }, .authority = 1, .reusable = true },
            .binding_guard = "immutable-catalog-binding",
            .columns = &.{.{ .name = "n", .type = .integer }},
            .setting_epoch = self.settingEpoch(),
            .is_select = true,
            .cursor_readable = self.cursor_readable,
        };
        if (self.probe_change_at != null or self.replace_before_setting_execute) return .{
            .stamp = .{ .catalog = .{ .catalog_revision = self.catalog_revision, .relation_epoch = .{ .incarnation = @splat(if (self.replace_incarnation) @intCast(self.catalog_revision) else 1), .revision = self.catalog_revision } }, .authority = 1, .reusable = !self.replace_before_setting_execute },
            .binding_guard = if (self.compatible_revision or self.replace_incarnation or self.catalog_revision == 1) "original table" else "replacement table",
            .columns = &.{},
        };
        if (self.cached_rename and self.describes > 1) return .{ .columns = &.{.{ .name = "renamed", .type = .integer }}, .parameter_types = &.{.integer} };
        if (self.cached_shape_change and self.describes > 1) return .{ .columns = &.{.{ .name = "n", .type = .string }}, .parameter_types = &.{.integer} };
        if (self.two_parameters) return .{ .columns = &.{.{ .name = "n", .type = .integer }}, .parameter_types = &.{ .integer, .integer } };
        if (self.array_parameters) {
            if (request.parameter_descriptors.len != 0 and request.parameter_descriptors[0].kind != null) try std.testing.expectEqual(@as(?@import("antfly_local_sources").sql_array_value.ElementType, .int64), request.parameter_descriptors[0].element_type);
            return .{ .columns = &.{.{ .name = "n", .type = .integer }}, .parameter_types = &.{.array}, .parameter_descriptors = &.{.{ .kind = .array, .element_type = .int64 }} };
        }
        if (self.result_override) |result| return .{ .columns = result.columns };
        if (self.cursor_revoked) return error.Forbidden;
        if (self.ddl_pending or self.ddl_unknown) return .{ .columns = &.{} };
        if (self.expected_result_tag != null) return .{ .columns = &.{}, .binding_guard = "immutable-catalog-binding" };
        if (self.stream_definitions) |columns| if (std.mem.startsWith(u8, request.statement, "SELECT")) return .{ .columns = columns, .cursor_readable = self.cursor_readable };
        if (std.ascii.startsWithIgnoreCase(request.statement, "ROLLBACK TO ") or std.ascii.eqlIgnoreCase(request.statement, "ROLLBACK") or std.ascii.eqlIgnoreCase(request.statement, "COMMIT")) return .{ .columns = &.{} };
        if (self.json_null_results) return .{ .is_select = true, .columns = &.{.{ .name = "j", .type = .json }} };
        if (self.array_results) return .{ .columns = &.{.{ .name = "a", .type = .array, .element_type = .jsonb }} };
        if (self.copy_in) |options| if (@import("session_commands.zig").isCopy(request.statement)) return .{ .parameter_types = if (self.copy_predicate) &.{.integer} else &.{}, .parameter_descriptors = if (self.copy_predicate) &.{.{ .kind = .integer, .element_type = .int64 }} else &.{}, .copy_in = .{ .source_statement = if (self.copy_predicate) "COPY t FROM STDIN WHERE n > $1" else null, .table = .{ .table = "t" }, .columns = self.stream_definitions orelse &.{.{ .name = "n", .type = .integer }}, .options = options }, .binding_guard = "immutable-catalog-binding" };
        return .{ .cursor_readable = self.cursor_readable, .copy_out = self.copy_out, .columns = &.{.{ .name = "n", .type = .integer }}, .parameter_types = if (std.mem.indexOf(u8, request.statement, "$1") != null) (if (std.mem.indexOf(u8, request.statement, "usage_records") != null) &.{.string} else &.{.integer}) else &.{}, .binding_guard = if (self.catalog_rebind and self.describes > 1) "current-catalog-binding" else "immutable-catalog-binding", .setting_epoch = self.settingEpoch() };
    }
    fn execute(raw: *anyopaque, alloc: std.mem.Allocator, _: backend.Identity, request: backend.Request) !backend.Result {
        var result = try executeStatement(raw, alloc, request);
        if (request.capture_cursor_authority != .none and std.mem.startsWith(u8, result.command_tag, "SELECT")) result.cursor_authority = .{ .ptr = raw, .validate = validateBuffered };
        return result;
    }
    fn executeStatement(raw: *anyopaque, alloc: std.mem.Allocator, request: backend.Request) !backend.Result {
        const self: *Mock = @ptrCast(@alignCast(raw));
        if (self.enum_view) |view| {
            self.executions += 1;
            const cells = request.parameter_cells orelse return error.ExpectedNativeEnum;
            try std.testing.expectEqual(@as(usize, 1), cells.len);
            try std.testing.expectEqual(@as(usize, 1), request.parameter_descriptors.len);
            try std.testing.expectEqual(view.record.identity.id, request.parameter_descriptors[0].enum_view.?.record.identity.id);
            if (!cells[0].sql_null) try std.testing.expectEqualStrings("z", try view.output(cells[0].enumeration().?));
            const columns = try alloc.alloc(backend.Column, 1);
            columns[0] = .{ .name = "state", .type = .enumeration, .enum_view = view };
            const rows = try alloc.alloc([]const std.json.Value, 1);
            rows[0] = try alloc.dupe(std.json.Value, &.{if (cells[0].sql_null) .null else .{ .string = "z" }});
            return .{ .columns = columns, .rows = rows, .command_tag = "SELECT 1" };
        }
        if (self.procedure_notice_failure) {
            const diagnostic = request.diagnostics orelse return error.InvalidSqlBackendResponse;
            try backend.Diagnostic.emitNotice(diagnostic, .{ .message = "before failure" });
            diagnostic.set("22012", "division by zero", null, null);
            return error.SqlDivisionByZero;
        }
        if (self.array_parameters) for (request.parameters) |parameter| try retainedAllocator(parameter, alloc);
        if (self.result_override) |result| {
            self.result_override_executions += 1;
            return result;
        }
        self.observed_setting = null;
        for (request.setting_overlay) |entry| if (entry.identity.id == 1) {
            if (entry.value != .integer) return error.InvalidSettingValue;
            self.observed_setting = entry.value.integer;
        };
        try self.checkSettingEpoch(request);
        self.executions += 1;
        if (std.mem.eql(u8, request.statement, "ALTER ROLE tester SET statement_timeout='1ms'")) {
            self.role_timeout_default = 1;
            return .{ .command_tag = "ALTER ROLE" };
        }
        if (std.mem.startsWith(u8, request.statement, "SELECT")) {
            if (self.receipt_budget_fallback) {
                const budget = request.read_receipt_budget orelse return error.InvalidSqlBackendResponse;
                try std.testing.expectEqual(@as(?u64, 0), budget.deadline_ns);
            }
            self.read_log[self.lake_count] = request.read_requirements;
            self.lake_log[self.lake_count] = request.lake_visibility;
            self.lake_count += 1;
        }
        if (std.ascii.eqlIgnoreCase(std.mem.trim(u8, request.statement, " \t\r\n;"), "begin") or std.mem.eql(u8, request.statement, "BEGIN ISOLATION LEVEL READ COMMITTED")) return .{ .command_tag = "BEGIN", .transaction_status = .in_transaction, .session_id = "0123456789abcdef0123456789abcdef" };
        if (std.ascii.eqlIgnoreCase(std.mem.trim(u8, request.statement, " \t\r\n;"), "commit")) {
            if (self.unknown_commit) {
                request.diagnostics.?.transaction_status = .idle;
                return error.SqlTransactionOutcomeUnknown;
            }
            self.copy_committed += self.copy_staged;
            self.copy_staged = 0;
            if (self.revoke_after_commit) {
                if (self.stream_rows == 0) self.buffered_filter_changed = true else self.cursor_revoked = true;
            }
            return .{ .command_tag = "COMMIT", .transaction_status = .idle };
        }
        if (std.ascii.eqlIgnoreCase(std.mem.trim(u8, request.statement, " \t\r\n;"), "rollback")) {
            self.copy_staged = 0;
            self.copy_rollbacks += 1;
            return .{ .command_tag = "ROLLBACK", .transaction_status = .idle };
        }
        if (try @import("session_commands.zig").control(alloc, request.statement)) |command| return .{ .command_tag = switch (command) {
            .savepoint => "SAVEPOINT",
            .rollback_to => "ROLLBACK",
            .release => "RELEASE",
        }, .transaction_status = .in_transaction, .session_id = "0123456789abcdef0123456789abcdef" };
        if (self.copy_in != null and std.mem.startsWith(u8, request.statement, "INSERT INTO")) {
            try std.testing.expect(request.session_id != null);
            const instant = request.statement_instant orelse return error.MissingCopyClock;
            if (self.copy_instant) |prior| try std.testing.expectEqual(prior, instant.micros) else self.copy_instant = instant.micros;
            try std.testing.expectEqualStrings("immutable-catalog-binding", request.binding_guard.?);
            try std.testing.expect(request.parameters.len <= 128);
            try std.testing.expectEqual(request.parameters.len, request.parameter_cells.?.len);
            if (self.copy_predicate) {
                try std.testing.expectEqualStrings("COPY t FROM STDIN WHERE n > $1", request.copy_source_statement.?);
                try std.testing.expectEqual(@as(usize, 1), request.copy_source_inputs.len);
                try std.testing.expectEqual(@as(i64, 10), request.copy_source_inputs[0].datum.value.integer);
                try std.testing.expectEqual(@as(usize, 1), request.copy_source_descriptors.len);
            }
            self.copy_batches += 1;
            if (self.copy_batch_error) |err| return err;
            for (request.parameter_cells.?) |cell| {
                if (cell.sql_null) self.copy_sql_nulls += 1 else if (cell.value == .null) self.copy_json_nulls += 1 else if (cell.value == .integer) self.copy_sum += cell.value.integer;
            }
            self.copy_staged += request.parameters.len;
            return .{ .command_tag = "INSERT", .rows_affected = request.parameters.len, .transaction_status = .in_transaction, .session_id = request.session_id };
        }
        if (self.expected_execute_statement) |expected| try std.testing.expectEqualStrings(expected, request.statement);
        self.saw_binding_guard = if (request.binding_guard) |guard| std.mem.eql(u8, guard, if (self.catalog_rebind) "current-catalog-binding" else "immutable-catalog-binding") else false;
        if (self.entered) |event| event.set(request.io);
        while (self.blocked) {
            request.check() catch |err| {
                self.canceled.store(true, .release);
                return err;
            };
            try request.io.sleep(.fromMilliseconds(1), .awake);
        }
        if (self.fail_execute) return error.UniqueConstraintViolation;
        if (self.execution_error) |err| return err;
        if (self.unknown_outcome) {
            request.diagnostics.?.set("40003", "transaction outcome is unknown; do not replay", "0123456789abcdef0123456789abcdef".*, false);
            return error.SqlMutationOutcomeUnknown;
        }
        try request.check();
        if (self.ddl_unknown) return .{ .command_tag = "DDL PENDING", .ddl_receipt_json = "{\"state\":\"admission_unknown\",\"restore_job_id\":\"job-1\"}" };
        if (self.ddl_pending) return .{ .command_tag = "DDL PENDING", .mutation_outcome = .committed_pending, .ddl_receipt_json = "{\"table_id\":\"17\",\"schema_version\":8,\"state\":\"pending\"}" };
        if (self.array_results) {
            const sources = @import("antfly_local_sources");
            var value = try sources.sql_array_text.decode(alloc, .jsonb, "[0:2]={\"null\",NULL,\"{\\\"x\\\":[1,2]}\"}", .{});
            defer value.deinit();
            const rows = try alloc.alloc([]const std.json.Value, 3);
            rows[0] = try alloc.dupe(std.json.Value, &.{try sources.sql_array_wire.toJsonLeaky(alloc, value.value, .{})});
            rows[1] = try alloc.dupe(std.json.Value, &.{try sources.sql_array_wire.toJsonLeaky(alloc, .{ .element_type = .jsonb, .dimensions = &.{}, .elements = &.{} }, .{})});
            rows[2] = try alloc.dupe(std.json.Value, &.{.null});
            return .{ .columns = &.{.{ .name = "a", .type = .array, .element_type = .jsonb }}, .rows = rows, .sql_nulls = &.{ &.{false}, &.{false}, &.{true} }, .command_tag = "SELECT 3" };
        }
        if (self.json_null_results) return .{
            .columns = &.{.{ .name = "j", .type = .json }},
            .rows = if (self.result_cells) &.{} else &.{ &.{.null}, &.{.null} },
            .sql_nulls = if (self.result_cells) null else &.{ &.{false}, &.{true} },
            .cells = if (self.result_cells) .{ .context = self, .count = 2, .width = 1, .read = resultCell } else null,
            .command_tag = "SELECT 2",
            .transaction_status = if (request.session_id != null) .in_transaction else .idle,
            .session_id = if (request.session_id != null) "0123456789abcdef0123456789abcdef" else null,
        };
        self.saw_statement_unchanged = std.mem.eql(u8, request.statement, "SELECT $1");
        if (self.namespace_count < self.namespace_log.len) {
            self.namespace_log[self.namespace_count] = try @import("session_commands.zig").Namespace.init(request.namespace orelse "public");
            self.path_log[self.namespace_count] = request.search_path;
            self.namespace_count += 1;
        }
        if (request.session_namespace) |owner| if (std.mem.eql(u8, owner, "public") and !std.mem.eql(u8, owner, request.namespace orelse "public")) {
            self.saw_distinct_owner_namespace = true;
        };
        if (request.parameters.len > 0) {
            if (self.array_parameters) {
                try std.testing.expectEqual(@as(usize, 1), request.parameter_descriptors.len);
                try std.testing.expectEqual(@as(?@import("antfly_local_sources").sql_array_value.ElementType, .int64), request.parameter_descriptors[0].element_type);
                if (request.parameter_cells) |cells| {
                    self.native_parameter_checks += 1;
                    try std.testing.expect(request.parameter_owner != null);
                    try std.testing.expect(request.parameters[0] == .null);
                    if (!cells[0].sql_null) {
                        const array = cells[0].array orelse return error.ExpectedNativeArray;
                        try std.testing.expectEqual(@as(i32, -1), array.dimensions[0].lower);
                        try std.testing.expectEqual(@as(i64, 9007199254740993), array.flatCell(0).value.integer);
                        try std.testing.expect(array.flatCell(1).sql_null);
                    }
                } else if (request.parameters[0] != .null) {
                    var decoded = try @import("antfly_local_sources").sql_array_wire.decode(alloc, .int64, request.parameters[0], .{});
                    defer decoded.deinit();
                    try std.testing.expectEqual(@as(i32, -1), decoded.value.dimensions[0].lower);
                    try std.testing.expectEqual(@as(i64, 9007199254740993), decoded.value.elements[0].value.integer);
                    try std.testing.expect(decoded.value.elements[1].sql_null);
                }
            } else if (self.expected_text_parameter) |expected| {
                try std.testing.expectEqualStrings(expected, request.parameters[0].string);
                self.saw_text_parameter = true;
            } else if (request.parameter_cells) |cells| {
                try std.testing.expect(request.parameter_owner == null);
                self.seen_parameter = cells[0].value.integer;
            } else self.seen_parameter = request.parameters[0].integer;
        }
        if (self.expected_result_tag) |tag| return .{ .command_tag = tag, .mutation_outcome = .committed };
        if (self.nested_owned_results) {
            // The native adapter can keep its independently owned results
            // out of the envelope arena and still charge the retained budget.
            try std.testing.expect(request.retained_result_allocator != null);
            const owner = try alloc.create(NestedResult);
            owner.* = .{ .arena = std.heap.ArenaAllocator.init(alloc), .mock = self };
            const a = owner.arena.allocator();
            const row = try a.dupe(std.json.Value, &.{.{ .integer = 1 }});
            return .{ .columns = &.{.{ .name = "n", .type = .integer }}, .rows = try a.dupe([]const std.json.Value, &.{row}), .command_tag = "SELECT 1", .transaction_status = .in_transaction, .session_id = request.session_id, .owner = .{ .context = owner, .release = NestedResult.release } };
        }
        const rows = try alloc.alloc([]const std.json.Value, 2);
        rows[0] = try alloc.dupe(std.json.Value, &.{.{ .integer = self.seen_parameter orelse 9007199254740993 }});
        rows[1] = try alloc.dupe(std.json.Value, &.{.{ .integer = 2 }});
        return .{
            .columns = &.{.{ .name = "n", .type = .integer }},
            .rows = if (self.result_cells) &.{} else rows,
            .cells = if (self.result_cells) .{ .context = self, .count = 2, .width = 1, .read = resultCell } else null,
            .command_tag = "SELECT 2",
            .transaction_status = if (request.session_id != null) .in_transaction else .idle,
            .session_id = request.session_id,
            .mutation_outcome = self.mutation_outcome,
            .transaction_id = if (self.mutation_outcome != null) "0123456789abcdef0123456789abcdef".* else null,
            .owner = if (self.owned_results) .{ .context = self, .release = releaseResult } else null,
        };
    }
    const NestedResult = struct {
        arena: std.heap.ArenaAllocator,
        mock: *Mock,
        fn release(raw: *anyopaque) void {
            const self: *NestedResult = @ptrCast(@alignCast(raw));
            const backing = self.arena.child_allocator;
            self.mock.result_releases += 1;
            self.arena.deinit();
            backing.destroy(self);
        }
    };
    fn resultCell(raw: *anyopaque, _: std.mem.Allocator, row: usize, column: usize) !backend.Cell {
        const self: *Mock = @ptrCast(@alignCast(raw));
        std.debug.assert(row < 2 and column == 0);
        if (self.json_null_results) return .{ .value = .null, .sql_null = row == 1 };
        return .{ .value = .{ .integer = if (row == 0) self.seen_parameter orelse 9007199254740993 else 2 }, .sql_null = false };
    }
    fn releaseResult(raw: *anyopaque) void {
        const self: *Mock = @ptrCast(@alignCast(raw));
        self.result_releases += 1;
    }
    fn detachTransaction(raw: *anyopaque) void {
        const self: *Mock = @ptrCast(@alignCast(raw));
        self.transaction_detaches += 1;
    }
    fn disconnect(raw: *anyopaque, _: backend.Identity, _: ?[]const u8) void {
        const self: *Mock = @ptrCast(@alignCast(raw));
        self.disconnects += 1;
    }
    fn release(raw: *anyopaque, _: std.mem.Allocator) void {
        const self: *Mock = @ptrCast(@alignCast(raw));
        self.releases += 1;
    }
    fn retainedAllocator(value: std.json.Value, alloc: std.mem.Allocator) anyerror!void {
        switch (value) {
            .array => |items| {
                try std.testing.expectEqual(alloc.ptr, items.allocator.ptr);
                try std.testing.expectEqual(alloc.vtable, items.allocator.vtable);
                for (items.items) |item| try retainedAllocator(item, alloc);
            },
            .object => |items| for (items.values()) |item| try retainedAllocator(item, alloc),
            else => {},
        }
    }
};

fn frame(out: *std.Io.Writer, tag: u8, payload: []const u8) !void {
    try out.writeByte(tag);
    try out.writeInt(u32, @intCast(payload.len + 4), .big);
    try out.writeAll(payload);
}

fn startup(out: *std.Io.Writer) !void {
    const body = "user\x00tester\x00database\x00db\x00\x00";
    try out.writeInt(u32, @intCast(body.len + 8), .big);
    try out.writeInt(u32, 196608, .big);
    try out.writeAll(body);
    try frame(out, 'p', "secret\x00");
}

fn parse(out: *std.Io.Writer, name: []const u8, statement: []const u8, parameter: bool) !void {
    var bytes = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer bytes.deinit();
    try bytes.writer.writeAll(name);
    try bytes.writer.writeByte(0);
    try bytes.writer.writeAll(statement);
    try bytes.writer.writeByte(0);
    try bytes.writer.writeInt(u16, if (parameter) 1 else 0, .big);
    if (parameter) try bytes.writer.writeInt(u32, 20, .big);
    try frame(out, 'P', bytes.written());
}

fn bind(out: *std.Io.Writer, name: []const u8, statement: []const u8, parameter: ?i64) !void {
    var bytes = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer bytes.deinit();
    try bytes.writer.writeAll(name);
    try bytes.writer.writeByte(0);
    try bytes.writer.writeAll(statement);
    try bytes.writer.writeByte(0);
    try bytes.writer.writeInt(u16, 1, .big);
    try bytes.writer.writeInt(u16, 1, .big);
    try bytes.writer.writeInt(u16, if (parameter != null) 1 else 0, .big);
    if (parameter) |value| {
        try bytes.writer.writeInt(i32, 8, .big);
        try bytes.writer.writeInt(i64, value, .big);
    }
    try bytes.writer.writeInt(u16, 1, .big);
    try bytes.writer.writeInt(u16, 1, .big);
    try frame(out, 'B', bytes.written());
}

fn execute(out: *std.Io.Writer, name: []const u8, count: i32) !void {
    var bytes = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer bytes.deinit();
    try bytes.writer.writeAll(name);
    try bytes.writer.writeByte(0);
    try bytes.writer.writeInt(i32, count, .big);
    try frame(out, 'E', bytes.written());
}

fn run(mock: *Mock, input: []const u8, limits: protocol.Limits) !std.Io.Writer.Allocating {
    var reader = std.Io.Reader.fixed(input);
    var output = std.Io.Writer.Allocating.init(std.testing.allocator);
    errdefer output.deinit();
    var session = protocol.Session{ .alloc = std.testing.allocator, .io = std.testing.io, .source = mock.source(), .reader = &reader, .writer = &output.writer, .limits = limits };
    defer {
        session.deinit();
        mock.completion_safe_after_run = session.completion_safe;
    }
    mock.session = &session;
    defer mock.session = null;
    try session.run();
    return output;
}

test "pgwire admission distinguishes temporary quorum loss from uncertain writes and duplicate leases" {
    const Case = struct {
        err: anyerror,
        mapped: ?anyerror = null,
        code: []const u8,
        detail: []const u8 = "D{\"retryable\":false}",
        settings: bool = false,
        collisions: usize = 0,
        cancel_during_start: bool = false,
        unknown: bool = false,
        receipt: ?[32]u8 = null,
    };
    const retry = "D{\"retryable\":true}";
    var input: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try frame(&input.writer, 'Q', "BEGIN\x00");
    for ([_]Case{
        .{ .err = error.QuorumUnavailable, .mapped = error.SqlStatementReadUnavailable, .code = "C53300", .detail = retry, .settings = true },
        .{ .err = error.QuorumUnavailable, .code = "C57P03", .detail = retry },
        .{ .err = error.QuorumUnavailable, .code = "C57P03", .detail = retry, .collisions = 1 },
        .{ .err = error.SessionWriteUnavailableBeforeProposal, .mapped = error.SqlCommandAdmissionUnavailable, .code = "C53300", .detail = retry },
        .{ .err = error.SessionWriteNotLeaderBeforeProposal, .mapped = error.SqlCommandAdmissionUnavailable, .code = "C53300", .detail = retry },
        .{ .err = error.SqlCommandAdmissionUnavailable, .code = "C53300", .detail = retry },
        .{ .err = error.SessionWriteOutcomeUnknown, .mapped = error.SqlMutationOutcomeUnknown, .code = "C40003", .unknown = true },
        .{ .err = error.SessionWriteOutcomeUnknown, .mapped = error.SqlMutationOutcomeUnknown, .code = "C40003", .unknown = true, .cancel_during_start = true },
        .{ .err = error.Canceled, .mapped = error.QueryCanceled, .code = "C57014", .detail = "D{}", .cancel_during_start = true },
        .{ .err = error.DeadlineExceeded, .mapped = error.QueryCanceled, .code = "C57014", .detail = "D{}" },
        .{
            .err = error.Canceled,
            .cancel_during_start = true,
            .mapped = error.SqlMutationOutcomeUnknown,
            .code = "C40003",
            .unknown = true,
            .receipt = "0123456789abcdef0123456789abcdef".*,
            .detail = "D{\"transaction_id\":\"0123456789abcdef0123456789abcdef\",\"retryable\":false}",
        },
        .{ .err = error.MetadataMutationOutcomeUnknown, .mapped = error.SqlMutationOutcomeUnknown, .code = "C40003", .unknown = true, .collisions = 1 },
        .{ .err = error.SqlMutationOutcomeUnknown, .code = "C40003", .unknown = true },
        .{ .err = error.SqlBackendPidInUse, .collisions = 7, .code = "C55006" },
        .{
            .err = error.SqlBackendPidInUse,
            .mapped = error.SqlMutationOutcomeUnknown,
            .code = "C40003",
            .unknown = true,
            .receipt = "0123456789abcdef0123456789abcdef".*,
            .detail = "D{\"transaction_id\":\"0123456789abcdef0123456789abcdef\",\"retryable\":false}",
        },
        .{
            .err = error.SqlMutationOutcomeUnknown,
            .code = "C40003",
            .unknown = true,
            .receipt = "0123456789abcdef0123456789abcdef".*,
            .detail = "D{\"transaction_id\":\"0123456789abcdef0123456789abcdef\",\"retryable\":false}",
        },
        .{
            .err = error.QuorumUnavailable,
            .code = "C40003",
            .unknown = true,
            .receipt = "0123456789abcdef0123456789abcdef".*,
            .detail = "D{\"transaction_id\":\"0123456789abcdef0123456789abcdef\",\"retryable\":false}",
        },
        .{ .err = error.SourceOutcomeUnresolved, .code = "C40003", .unknown = true },
        .{ .err = error.SessionLeaseLost, .code = "C40003" },
        .{ .err = error.SqlConnectionAlreadyExists, .code = "C42P04" },
        .{ .err = error.UnclassifiedAdmissionFailure, .code = "CXX000", .detail = "D{}" },
    }) |case| {
        var mock: Mock = .{
            .track_sql_connection_start = true,
            .sql_connection_pid_conflicts = case.collisions,
            .cancel_after_sql_start = case.cancel_during_start,
            .sql_connection_start_error = case.err,
            .setting_load_error = if (case.settings) case.err else null,
            .sql_connection_receipt = case.receipt,
        };
        var reader = std.Io.Reader.fixed(input.written());
        var output: std.Io.Writer.Allocating = .init(std.testing.allocator);
        defer output.deinit();
        {
            var session: protocol.Session = .{ .alloc = std.testing.allocator, .io = std.testing.io, .source = mock.source(), .reader = &reader, .writer = &output.writer, .limits = .{} };
            defer session.deinit();
            mock.session = &session;
            defer mock.session = null;
            try std.testing.expectError(case.mapped orelse case.err, session.run());
            try std.testing.expectEqual(case.unknown, session.completion.unknown);
            try std.testing.expectEqual(!case.unknown, session.completion_safe);
            try std.testing.expectEqual(@as(usize, @intFromBool(case.receipt != null)), session.completion.outcomes.items.len);
            if (case.receipt) |*receipt| try std.testing.expectEqualStrings(receipt, session.completion.outcomes.items[0].transaction_id.?);
        }
        try std.testing.expectEqual(@as(usize, 1), mock.authentications);
        try std.testing.expectEqual(@as(usize, if (case.settings) 3 else 1), mock.setting_snapshots);
        try std.testing.expectEqual(@as(usize, if (case.settings) 0 else case.collisions + 1), mock.sql_connection_starts);
        try std.testing.expectEqual(@as(usize, 0), mock.executions);
        try std.testing.expectEqual(@as(usize, 1), mock.disconnects);
        try std.testing.expectEqual(@as(usize, 1), mock.releases);

        // Only AuthenticationCleartextPassword and one ErrorResponse. No
        // AuthenticationOk, BackendKeyData, ReadyForQuery or statement result.
        var wire: protocol.Cursor = .{ .bytes = output.written() };
        try std.testing.expectEqualStrings("R\x00\x00\x00\x08\x00\x00\x00\x03E", try wire.take(10));
        const length = try wire.int(u32);
        var body: protocol.Cursor = .{ .bytes = try wire.take(length - 4) };
        try wire.finish();
        try std.testing.expectEqualStrings("SERROR", try body.string());
        try std.testing.expectEqualStrings(case.code, try body.string());
        const message = try body.string();
        if (case.unknown) {
            try std.testing.expectEqualStrings(if (case.receipt != null) "MReconcile the supplied enrollment receipt." else "MThe connection enrollment outcome is unknown.", message);
        } else if (std.mem.eql(u8, case.code, "C57P03")) {
            try std.testing.expectEqualStrings("MThe database is temporarily unavailable for new connections.", message);
        } else if (std.mem.eql(u8, case.code, "C53300")) {
            const primary: []const u8 = if (case.settings) "MA consistent SQL statement read is temporarily unavailable." else "MThe metadata group could not admit the SQL command.";
            try std.testing.expect(std.mem.startsWith(u8, message, primary));
        }
        for ([_][]const u8{ "secret", "tester", @errorName(case.err) }) |sensitive| try std.testing.expect(std.mem.indexOf(u8, message, sensitive) == null);
        try std.testing.expectEqualStrings(case.detail, try body.string());
        try std.testing.expectEqualStrings("", try body.string());
        try body.finish();
    }
}

test "pgwire admission cancellation during cleanup suppresses both PID retry and AuthenticationOk" {
    var input: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try frame(&input.writer, 'Q', "SELECT 1\x00");
    for (0..2) |collisions| {
        var mock: Mock = .{ .track_sql_connection_start = true, .sql_connection_pid_conflicts = collisions, .cancel_after_sql_start = true };
        var reader = std.Io.Reader.fixed(input.written());
        var output: std.Io.Writer.Allocating = .init(std.testing.allocator);
        defer output.deinit();
        var session: protocol.Session = .{ .alloc = std.testing.allocator, .io = std.testing.io, .source = mock.source(), .reader = &reader, .writer = &output.writer, .limits = .{} };
        defer session.deinit();
        mock.session = &session;
        try std.testing.expectError(error.QueryCanceled, session.run());
        try std.testing.expectEqual(@as(usize, 1), mock.sql_connection_starts);
        try std.testing.expectEqual(@as(usize, 0), mock.executions);
        try std.testing.expect(std.mem.startsWith(u8, output.written(), "R\x00\x00\x00\x08\x00\x00\x00\x03E"));
        try std.testing.expect(std.mem.indexOf(u8, output.written(), "SERROR\x00C57014\x00") != null);
    }
}

test "pgwire admission preserves executor and listener shutdown during enrollment" {
    const deadlines = @import("deadlines.zig");
    var input: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    for ([_]bool{ false, true }) |listener| {
        var mock: Mock = .{
            .track_sql_connection_start = true,
            .bare_connection_start_error = error.Canceled,
            .shutdown_after_sql_start = listener,
            .cancel_after_sql_start = listener,
        };
        var reader = std.Io.Reader.fixed(input.written());
        var output: std.Io.Writer.Allocating = .init(std.testing.allocator);
        defer output.deinit();
        var queue: deadlines.Queue = .{};
        var timer: deadlines.Timer = .{ .queue = &queue };
        defer timer.remove(std.testing.io);
        {
            var session: protocol.Session = .{ .alloc = std.testing.allocator, .io = std.testing.io, .source = mock.source(), .reader = &reader, .writer = &output.writer, .limits = .{}, .timer = &timer };
            defer session.deinit();
            mock.session = &session;
            defer mock.session = null;
            try std.testing.expectError(error.Canceled, session.run());
        }
        try std.testing.expectEqual(@as(usize, 1), mock.sql_connection_starts);
        try std.testing.expectEqual(@as(usize, 1), mock.disconnects);
        try std.testing.expectEqual(@as(usize, 1), mock.releases);
        try std.testing.expectEqualStrings("R\x00\x00\x00\x08\x00\x00\x00\x03", output.written());
    }
}

test "pgwire admission rekeys a colliding PID without reclassifying a later statement failure" {
    var input: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try frame(&input.writer, 'Q', "SELECT 1\x00");
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .track_sql_connection_start = true, .sql_connection_pid_conflicts = 1, .execution_error = error.QuorumUnavailable };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    try std.testing.expectEqual(@as(usize, 2), mock.sql_connection_starts);
    try std.testing.expectEqual(@as(usize, 1), mock.executions);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "SERROR\x00C") != null);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "C57P03") == null);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "C55006") == null);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "\"retryable\":true") == null);
}

test "pgwire role default publication affects only future logins and RESET retains login timeout" {
    const Check = struct {
        fn rows(bytes: []const u8, expected: []const []const u8) !void {
            var messages: protocol.Cursor = .{ .bytes = bytes };
            var count: usize = 0;
            while (messages.offset < messages.bytes.len) {
                const tag = try messages.int(u8);
                const length = try messages.int(u32);
                var body: protocol.Cursor = .{ .bytes = try messages.take(length - 4) };
                if (tag == 'E') return error.UnexpectedRoleDefaultProtocolError;
                if (tag == 'D') {
                    try std.testing.expect(count < expected.len);
                    try std.testing.expectEqual(@as(u16, 1), try body.int(u16));
                    const len = try body.int(i32);
                    try std.testing.expect(len >= 0);
                    try std.testing.expectEqualStrings(expected[count], try body.take(@intCast(len)));
                    try body.finish();
                    count += 1;
                }
            }
            try std.testing.expectEqual(expected.len, count);
        }
    };
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    for ([_][]const u8{
        "SHOW statement_timeout\x00",
        "ALTER ROLE tester SET statement_timeout='1ms'\x00",
        "SHOW statement_timeout\x00",
        "SET statement_timeout='5ms'\x00",
        "RESET statement_timeout\x00",
        "SHOW statement_timeout\x00",
        "RESET ALL\x00",
        "SHOW statement_timeout\x00",
    }) |sql| try frame(&input.writer, 'Q', sql);
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .role_timeout_default = 42 };
    var old = try run(&mock, input.written(), .{});
    defer old.deinit();
    try Check.rows(old.written(), &.{ "42ms", "42ms", "42ms", "42ms" });
    input.clearRetainingCapacity();
    try startup(&input.writer);
    try frame(&input.writer, 'Q', "SHOW statement_timeout\x00");
    try frame(&input.writer, 'X', "");
    var future = try run(&mock, input.written(), .{});
    defer future.deinit();
    try Check.rows(future.written(), &.{"1ms"});
}

fn tags(alloc: std.mem.Allocator, bytes: []const u8) ![]u8 {
    var cursor = protocol.Cursor{ .bytes = bytes };
    var out = std.ArrayList(u8).empty;
    errdefer out.deinit(alloc);
    while (cursor.offset < bytes.len) {
        try out.append(alloc, try cursor.int(u8));
        const len = try cursor.int(u32);
        _ = try cursor.take(len - 4);
    }
    return out.toOwnedSlice(alloc);
}

test "pgwire Bind cumulative admission rejects before publishing a partial portal" {
    const a = std.testing.allocator;
    var input: std.Io.Writer.Allocating = .init(a);
    defer input.deinit();
    try startup(&input.writer);
    var payload: std.Io.Writer.Allocating = .init(a);
    defer payload.deinit();
    try payload.writer.writeAll("q\x00SELECT $1, $2\x00");
    try payload.writer.writeInt(u16, 2, .big);
    try payload.writer.writeInt(u32, 20, .big);
    try payload.writer.writeInt(u32, 20, .big);
    try frame(&input.writer, 'P', payload.written());
    payload.writer.end = 0;
    try payload.writer.writeAll("p\x00q\x00");
    try payload.writer.writeInt(u16, 1, .big);
    try payload.writer.writeInt(u16, 1, .big);
    try payload.writer.writeInt(u16, 2, .big);
    for ([_]i64{ 1, 2 }) |value| {
        try payload.writer.writeInt(i32, 8, .big);
        try payload.writer.writeInt(i64, value, .big);
    }
    try payload.writer.writeInt(u16, 0, .big);
    try frame(&input.writer, 'B', payload.written());
    const sync_offset = input.written().len;
    try frame(&input.writer, 'S', "");
    try execute(&input.writer, "p", 0);
    try frame(&input.writer, 'S', "");
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .two_parameters = true };
    var output = try run(&mock, input.written(), .{ .parameter_work = 17 });
    defer output.deinit();
    try std.testing.expectEqual(@as(usize, 0), mock.executions);
    var messages: protocol.Cursor = .{ .bytes = output.written() };
    var errors: usize = 0;
    while (messages.offset < messages.bytes.len) {
        const tag = try messages.int(u8);
        const length = try messages.int(u32);
        const body = try messages.take(length - 4);
        try std.testing.expect(tag != '2');
        if (tag == 'E') {
            const expected = if (errors == 0) "C54000\x00" else "C34000\x00";
            try std.testing.expect(std.mem.indexOf(u8, body, expected) != null);
            errors += 1;
        }
    }
    try std.testing.expectEqual(@as(usize, 2), errors);
    // Both cells must fit exactly; neither metadata nor the second parameter
    // may renew the owner or consume work already charged by the first cell.
    var admitted: Mock = .{ .two_parameters = true };
    var success_input: std.Io.Writer.Allocating = .init(a);
    defer success_input.deinit();
    // Successful implicit-transaction portals must execute before Sync.
    try success_input.writer.writeAll(input.written()[0..sync_offset]);
    try success_input.writer.writeAll(input.written()[sync_offset + 5 ..]);
    var success = try run(&admitted, success_input.written(), .{ .parameter_work = 18 });
    defer success.deinit();
    try std.testing.expectEqual(@as(usize, 1), admitted.executions);
    var complete: protocol.Cursor = .{ .bytes = success.written() };
    var bound: usize = 0;
    while (complete.offset < complete.bytes.len) {
        const tag = try complete.int(u8);
        const length = try complete.int(u32);
        _ = try complete.take(length - 4);
        try std.testing.expect(tag != 'E');
        if (tag == '2') bound += 1;
    }
    try std.testing.expectEqual(@as(usize, 1), bound);
    // Protocol errors may legitimately consume an allocation failure and
    // continue to Sync. Sweep every cut, including portal/registry admission,
    // and require all retained regions to retire without a leak either way.
    var cut: usize = 0;
    while (true) : (cut += 1) {
        var failing: std.testing.FailingAllocator = .init(a, .{ .fail_index = cut, .resize_fail_index = 0 });
        var reader: std.Io.Reader = .fixed(success_input.written());
        var responses: std.Io.Writer.Allocating = .init(a);
        defer responses.deinit();
        var faulted: Mock = .{ .two_parameters = true };
        {
            var session: protocol.Session = .{ .alloc = failing.allocator(), .io = std.testing.io, .source = faulted.source(), .reader = &reader, .writer = &responses.writer, .limits = .{ .parameter_work = 18 } };
            defer session.deinit();
            session.run() catch |err| if (err != error.OutOfMemory) return err;
        }
        if (!failing.has_induced_failure) break;
    }
    try std.testing.expect(cut > 0);
}

test "pgwire Parse Bind Execute retain inferred and declared array parameter identity" {
    const a = std.testing.allocator;
    const sources = @import("antfly_local_sources");
    for ([_]bool{ false, true }) |native_parameters| for ([_]u32{ 0, 1016 }) |declared| for ([_]u16{ 0, 1 }) |format| for ([_]bool{ false, true }) |is_null| {
        var input: std.Io.Writer.Allocating = .init(a);
        defer input.deinit();
        try startup(&input.writer);
        var parse_payload: std.Io.Writer.Allocating = .init(a);
        defer parse_payload.deinit();
        try parse_payload.writer.writeAll("q\x00SELECT cardinality($1::bigint[])\x00");
        try parse_payload.writer.writeInt(u16, 1, .big);
        try parse_payload.writer.writeInt(u32, declared, .big);
        try frame(&input.writer, 'P', parse_payload.written());
        try frame(&input.writer, 'D', "Sq\x00");
        var source = try sources.sql_array_text.decode(a, .int64, "[-1:0]={9007199254740993,NULL}", .{});
        defer source.deinit();
        var encoded: std.Io.Writer.Allocating = .init(a);
        defer encoded.deinit();
        if (format == 0) try sources.sql_array_text.encode(a, source.value, &encoded.writer, .{}) else try sources.sql_array_binary.encode(a, source.value, &encoded.writer, .{});
        var bind_payload: std.Io.Writer.Allocating = .init(a);
        defer bind_payload.deinit();
        try bind_payload.writer.writeAll("p\x00q\x00");
        try bind_payload.writer.writeInt(u16, 1, .big);
        try bind_payload.writer.writeInt(u16, format, .big);
        try bind_payload.writer.writeInt(u16, 1, .big);
        try bind_payload.writer.writeInt(i32, if (is_null) -1 else @intCast(encoded.written().len), .big);
        if (!is_null) try bind_payload.writer.writeAll(encoded.written());
        try bind_payload.writer.writeInt(u16, 0, .big);
        try frame(&input.writer, 'B', bind_payload.written());
        // Close the prepared owner before execution: the portal owns metadata.
        try frame(&input.writer, 'C', "Sq\x00");
        try execute(&input.writer, "p", 0);
        try frame(&input.writer, 'S', "");
        try frame(&input.writer, 'X', "");
        var mock: Mock = .{ .array_parameters = true, .native_parameters = native_parameters };
        var output = try run(&mock, input.written(), .{});
        defer output.deinit();
        var messages: protocol.Cursor = .{ .bytes = output.written() };
        var descriptions: usize = 0;
        while (messages.offset < messages.bytes.len) {
            const tag = try messages.int(u8);
            const length = try messages.int(u32);
            var payload: protocol.Cursor = .{ .bytes = try messages.take(length - 4) };
            if (tag == 'E') return error.UnexpectedArrayParameterError;
            if (tag == 't') {
                descriptions += 1;
                try std.testing.expectEqual(@as(u16, 1), try payload.int(u16));
                try std.testing.expectEqual(@as(u32, 1016), try payload.int(u32));
            }
        }
        try std.testing.expectEqual(@as(usize, 1), descriptions);
        try std.testing.expectEqual(@as(usize, 1), mock.executions);
        try std.testing.expectEqual(@as(usize, @intFromBool(native_parameters)), mock.native_parameter_checks);
    };
}

test "pgwire array row descriptions and data frames preserve binary text empty and NULL values" {
    const sources = @import("antfly_local_sources");
    const a = std.testing.allocator;
    for ([_]bool{ true, false }) |simple| {
        var input: std.Io.Writer.Allocating = .init(a);
        defer input.deinit();
        try startup(&input.writer);
        if (simple) try frame(&input.writer, 'Q', "SELECT a\x00") else {
            try parse(&input.writer, "q", "SELECT a", false);
            try bind(&input.writer, "p", "q", null);
            try frame(&input.writer, 'D', "Pp\x00");
            try execute(&input.writer, "p", 0);
            try frame(&input.writer, 'S', "");
        }
        try frame(&input.writer, 'X', "");
        var mock: Mock = .{ .array_results = true };
        var output = try run(&mock, input.written(), .{});
        defer output.deinit();
        var messages: protocol.Cursor = .{ .bytes = output.written() };
        var descriptions: usize = 0;
        var rows: usize = 0;
        while (messages.offset < messages.bytes.len) {
            const tag = try messages.int(u8);
            const length = try messages.int(u32);
            var payload: protocol.Cursor = .{ .bytes = try messages.take(length - 4) };
            switch (tag) {
                'E' => return error.UnexpectedArrayProtocolError,
                'T' => {
                    descriptions += 1;
                    try std.testing.expectEqual(@as(u16, 1), try payload.int(u16));
                    try std.testing.expectEqualStrings("a", try payload.string());
                    _ = try payload.take(6);
                    try std.testing.expectEqual(@as(u32, 3807), try payload.int(u32));
                    try std.testing.expectEqual(@as(i16, -1), try payload.int(i16));
                    try std.testing.expectEqual(@as(i32, -1), try payload.int(i32));
                    try std.testing.expectEqual(@as(u16, if (simple) 0 else 1), try payload.int(u16));
                },
                'D' => {
                    try std.testing.expectEqual(@as(u16, 1), try payload.int(u16));
                    const bytes = try payload.int(i32);
                    if (rows == 2) {
                        try std.testing.expectEqual(@as(i32, -1), bytes);
                    } else {
                        try std.testing.expect(bytes >= 0);
                        const wire = try payload.take(@intCast(bytes));
                        var decoded = if (simple) try sources.sql_array_text.decode(a, .jsonb, wire, .{}) else try sources.sql_array_binary.decode(a, .jsonb, wire, .{});
                        defer decoded.deinit();
                        if (rows == 0) {
                            try std.testing.expectEqual(@as(i32, 0), decoded.value.dimensions[0].lower);
                            try std.testing.expectEqual(@as(usize, 3), decoded.value.elements.len);
                            try std.testing.expect(decoded.value.elements[0].value == .null and !decoded.value.elements[0].sql_null);
                            try std.testing.expect(decoded.value.elements[1].sql_null);
                            try std.testing.expect(decoded.value.elements[2].value == .object);
                        } else try std.testing.expectEqual(@as(usize, 0), decoded.value.elements.len);
                    }
                    try std.testing.expectEqual(payload.bytes.len, payload.offset);
                    rows += 1;
                },
                else => {},
            }
        }
        try std.testing.expectEqual(@as(usize, 1), descriptions);
        try std.testing.expectEqual(@as(usize, 3), rows);
    }
}

test "pgwire NUMERIC row descriptions preserve scalar array and negative scale modifiers" {
    const a = std.testing.allocator;
    const columns = [_]backend.Column{
        .{ .name = "n", .type = .number, .element_type = .numeric, .numeric_modifier = .{ .precision = 4, .scale = 2 } },
        .{ .name = "items", .type = .array, .element_type = .numeric, .numeric_modifier = .{ .precision = 2, .scale = -3 } },
    };
    for ([_]bool{ true, false }) |simple| {
        var input: std.Io.Writer.Allocating = .init(a);
        defer input.deinit();
        try startup(&input.writer);
        if (simple) try frame(&input.writer, 'Q', "SELECT n, items\x00") else {
            try parse(&input.writer, "q", "SELECT n, items", false);
            try bind(&input.writer, "p", "q", null);
            try frame(&input.writer, 'D', "Pp\x00");
            try execute(&input.writer, "p", 0);
            try frame(&input.writer, 'S', "");
        }
        try frame(&input.writer, 'X', "");
        var mock: Mock = .{ .result_override = .{ .columns = &columns, .rows = &.{&.{ .null, .null }}, .sql_nulls = &.{&.{ true, true }}, .command_tag = "SELECT 1" } };
        var output = try run(&mock, input.written(), .{});
        defer output.deinit();
        var messages: protocol.Cursor = .{ .bytes = output.written() };
        var descriptions: usize = 0;
        while (messages.offset < messages.bytes.len) {
            const tag = try messages.int(u8);
            const length = try messages.int(u32);
            var payload: protocol.Cursor = .{ .bytes = try messages.take(length - 4) };
            if (tag == 'E') return error.UnexpectedNumericProtocolError;
            if (tag != 'T') continue;
            descriptions += 1;
            try std.testing.expectEqual(@as(u16, 2), try payload.int(u16));
            for (columns, [_]u32{ 1700, 1231 }, [_]i32{ 262150, 133121 }) |column, oid, modifier| {
                try std.testing.expectEqualStrings(column.name, try payload.string());
                _ = try payload.take(6);
                try std.testing.expectEqual(oid, try payload.int(u32));
                try std.testing.expectEqual(@as(i16, -1), try payload.int(i16));
                try std.testing.expectEqual(modifier, try payload.int(i32));
                _ = try payload.int(u16);
            }
            try std.testing.expectEqual(payload.bytes.len, payload.offset);
        }
        try std.testing.expectEqual(@as(usize, 1), descriptions);
    }
    try std.testing.expectError(error.InvalidResult, @import("values.zig").columnModifier(.{ .name = "bad", .type = .string, .numeric_modifier = .{ .precision = 4, .scale = 2 } }));
}

test "pgwire frame admission reserves later headers and rejects wide rows before publication" {
    const a = std.testing.allocator;
    const sources = @import("antfly_local_sources");
    var owner: std.heap.ArenaAllocator = .init(a);
    defer owner.deinit();
    var cells: [40]sources.sql_array_value.Element = @splat(.{ .value = .{ .integer = 1 }, .sql_null = false });
    const envelope = try sources.sql_array_wire.toJsonLeaky(owner.allocator(), .{ .element_type = .int32, .dimensions = &.{.{ .length = cells.len }}, .elements = &cells }, .{});
    const columns = [_]backend.Column{ .{ .name = "a", .type = .array, .element_type = .int32 }, .{ .name = "b", .type = .array, .element_type = .int32 } };
    var input: std.Io.Writer.Allocating = .init(a);
    defer input.deinit();
    try startup(&input.writer);
    try frame(&input.writer, 'Q', "SELECT a,b\x00");
    try frame(&input.writer, 'X', "");
    // Each 81-byte array fits individually; their combined row exceeds the
    // 124-byte payload allowance, after column-count and length headers.
    var mock: Mock = .{ .result_override = .{ .columns = &columns, .rows = &.{&.{ envelope, envelope }}, .sql_nulls = &.{&.{ false, false }}, .command_tag = "SELECT 1" } };
    var output = try run(&mock, input.written(), .{ .frame_bytes = 128 });
    defer output.deinit();
    var frames: protocol.Cursor = .{ .bytes = output.written() };
    var rejected = false;
    while (frames.offset < frames.bytes.len) {
        const tag = try frames.int(u8);
        const length = try frames.int(u32);
        const payload = try frames.take(length - 4);
        try std.testing.expect(length <= 128);
        try std.testing.expect(tag != 'D');
        if (tag == 'E') {
            try std.testing.expect(std.mem.indexOf(u8, payload, "C54000\x00") != null);
            rejected = true;
        }
    }
    try std.testing.expect(rejected);
}

test "pgwire retained materialized views preserve exact binary integers and JSON nulls" {
    for ([_]bool{ false, true }) |json_null| for ([_]bool{ false, true }) |simple| {
        var input = std.Io.Writer.Allocating.init(std.testing.allocator);
        defer input.deinit();
        try startup(&input.writer);
        if (simple) {
            try frame(&input.writer, 'Q', "SELECT n FROM t\x00");
        } else {
            try parse(&input.writer, "q", "SELECT n FROM t", false);
            try bind(&input.writer, "p", "q", null);
            try execute(&input.writer, "p", 1);
            try execute(&input.writer, "p", 1);
            try frame(&input.writer, 'S', "");
        }
        try frame(&input.writer, 'X', "");
        var row_mock: Mock = .{ .json_null_results = json_null };
        var cell_mock: Mock = .{ .json_null_results = json_null, .result_cells = true };
        var rows = try run(&row_mock, input.written(), .{});
        defer rows.deinit();
        var cells = try run(&cell_mock, input.written(), .{});
        defer cells.deinit();
        try std.testing.expectEqualSlices(u8, rows.written(), cells.written());
        const messages = try tags(std.testing.allocator, cells.written());
        defer std.testing.allocator.free(messages);
        try std.testing.expectEqual(@as(usize, 2), std.mem.count(u8, messages, "D"));
        try std.testing.expectEqual(@as(usize, 0), std.mem.count(u8, messages, "E"));
    };
}

test "pgwire retained cells preserve wire bytes through portals and scroll spooling" {
    for ([_]u8{ 0, 1, 2 }) |mode| {
        var input = std.Io.Writer.Allocating.init(std.testing.allocator);
        defer input.deinit();
        try startup(&input.writer);
        switch (mode) {
            0 => try frame(&input.writer, 'Q', "SELECT n FROM t\x00"),
            1 => {
                try parse(&input.writer, "q", "SELECT n FROM t", false);
                try bind(&input.writer, "p", "q", null);
                try execute(&input.writer, "p", 3);
                try execute(&input.writer, "p", 0);
                try frame(&input.writer, 'S', "");
            },
            2 => {
                try frame(&input.writer, 'Q', "BEGIN\x00");
                try frame(&input.writer, 'Q', "DECLARE rows SCROLL CURSOR FOR SELECT n FROM t\x00");
                try frame(&input.writer, 'Q', "FETCH FORWARD 3 FROM rows\x00");
                try frame(&input.writer, 'Q', "FETCH BACKWARD 2 FROM rows\x00");
                try frame(&input.writer, 'Q', "FETCH ALL FROM rows\x00");
                try frame(&input.writer, 'Q', "COMMIT\x00");
            },
            else => unreachable,
        }
        try frame(&input.writer, 'X', "");
        var row_mock: Mock = .{ .stream_rows = 600 };
        var cell_mock: Mock = .{ .stream_rows = 600, .stream_cells = true };
        var rows = try run(&row_mock, input.written(), .{ .result_rows = 7 });
        defer rows.deinit();
        var cells = try run(&cell_mock, input.written(), .{ .result_rows = 7 });
        defer cells.deinit();
        try std.testing.expectEqualSlices(u8, rows.written(), cells.written());
        try std.testing.expect(cell_mock.stream_pulls > 1);
        try std.testing.expectEqual(@as(usize, 0), cell_mock.stream_live_pages);
        try std.testing.expectEqual(@as(usize, 1), cell_mock.stream_closes);
    }
}

test "pgwire pull portals stream beyond result cap without replay and release on exhaustion" {
    for ([_]bool{ false, true }) |simple| {
        var input = std.Io.Writer.Allocating.init(std.testing.allocator);
        defer input.deinit();
        try startup(&input.writer);
        if (simple) {
            try frame(&input.writer, 'Q', "SELECT n FROM t\x00");
        } else {
            try parse(&input.writer, "q", "SELECT n FROM t", false);
            try bind(&input.writer, "p", "q", null);
            try execute(&input.writer, "p", 3);
            try execute(&input.writer, "p", 0);
            try frame(&input.writer, 'S', "");
        }
        try frame(&input.writer, 'X', "");
        var mock: Mock = .{ .stream_rows = 600 };
        var output = try run(&mock, input.written(), .{ .result_rows = 7 });
        defer output.deinit();
        const messages = try tags(std.testing.allocator, output.written());
        defer std.testing.allocator.free(messages);
        try std.testing.expectEqual(@as(usize, 600), std.mem.count(u8, messages, "D"));
        try std.testing.expectEqual(@as(usize, 0), std.mem.count(u8, messages, "E"));
        try std.testing.expectEqual(@as(usize, if (simple) 0 else 1), std.mem.count(u8, messages, "s"));
        try std.testing.expectEqual(@as(usize, 0), mock.executions);
        try std.testing.expectEqual(@as(usize, 1), mock.stream_closes);
        try std.testing.expect(mock.stream_pulls > 1);
        try std.testing.expect(std.mem.indexOf(u8, output.written(), "SELECT 600") != null);
    }
}

test "pgwire COPY streams all rows in bounded pages for simple and extended protocols" {
    for ([_]bool{ false, true }) |simple| for ([_]bool{ false, true }) |native| {
        var input: std.Io.Writer.Allocating = .init(std.testing.allocator);
        defer input.deinit();
        try startup(&input.writer);
        if (simple) {
            try frame(&input.writer, 'Q', "COPY t TO STDOUT\x00");
        } else {
            try parse(&input.writer, "q", "COPY t TO STDOUT", false);
            try frame(&input.writer, 'D', "Sq\x00");
            try bind(&input.writer, "p", "q", null);
            try frame(&input.writer, 'D', "Pp\x00");
            // COPY is not a suspendable row portal; Execute's row count must
            // not truncate the stream or emit PortalSuspended.
            try execute(&input.writer, "p", 1);
            try frame(&input.writer, 'S', "");
        }
        try frame(&input.writer, 'X', "");
        var mock: Mock = .{ .stream_rows = 5000, .stream_cells = native, .copy_out = .{} };
        var output = try run(&mock, input.written(), .{ .result_rows = 73 });
        defer output.deinit();
        const messages = try tags(std.testing.allocator, output.written());
        defer std.testing.allocator.free(messages);
        try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, messages, "H"));
        try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, messages, "c"));
        try std.testing.expectEqual(@as(usize, 0), std.mem.count(u8, messages, "E"));
        try std.testing.expectEqual(@as(usize, 0), std.mem.count(u8, messages, "D"));
        try std.testing.expectEqual(@as(usize, 0), std.mem.count(u8, messages, "T"));
        try std.testing.expectEqual(@as(usize, 0), std.mem.count(u8, messages, "s"));
        try std.testing.expectEqual(@as(usize, if (simple) 0 else 2), std.mem.count(u8, messages, "n"));
        var payload: std.Io.Writer.Allocating = .init(std.testing.allocator);
        defer payload.deinit();
        var cursor: protocol.Cursor = .{ .bytes = output.written() };
        while (cursor.offset < cursor.bytes.len) {
            const tag = try cursor.int(u8);
            const size = try cursor.int(u32);
            const bytes = try cursor.take(size - 4);
            if (tag == 'd') {
                try std.testing.expect(bytes.len <= 16 * 1024);
                try payload.writer.writeAll(bytes);
            }
            if (tag == 'H') try std.testing.expectEqualSlices(u8, &.{ 0, 0, 1, 0, 0 }, bytes);
        }
        var expected: std.Io.Writer.Allocating = .init(std.testing.allocator);
        defer expected.deinit();
        for (0..5000) |row| try expected.writer.print("{d}\n", .{row});
        try std.testing.expectEqualStrings(expected.written(), payload.written());
        try std.testing.expect(std.mem.indexOf(u8, output.written(), "COPY 5000\x00") != null);
        try std.testing.expectEqual(@as(usize, 0), mock.executions);
        try std.testing.expectEqual(@as(usize, 1), mock.stream_closes);
        try std.testing.expectEqual(@as(usize, 0), mock.stream_live_pages);
        try std.testing.expectEqual(@as(usize, 69), mock.stream_pulls);
    };
}

test "pgwire COPY is not admitted as a SQL prepared statement or a declared row cursor" {
    for ([_][]const u8{ "PREPARE q AS COPY t TO STDOUT\x00", "DECLARE c CURSOR WITH HOLD FOR COPY t TO STDOUT\x00" }) |statement| {
        var input: std.Io.Writer.Allocating = .init(std.testing.allocator);
        defer input.deinit();
        try startup(&input.writer);
        try frame(&input.writer, 'Q', statement);
        try frame(&input.writer, 'X', "");
        var mock: Mock = .{ .stream_rows = 1, .copy_out = .{} };
        var output = try run(&mock, input.written(), .{});
        defer output.deinit();
        try std.testing.expect(std.mem.indexOf(u8, output.written(), "42601") != null);
        try std.testing.expectEqual(@as(usize, 0), mock.stream_pulls);
        try std.testing.expectEqual(@as(usize, 0), mock.executions);
    }
}

test "pgwire COPY splits large fields across bounded frames and validates before response" {
    const a = std.testing.allocator;
    var field_bytes: [80 * 1024]u8 = @splat('x');
    field_bytes[40000] = '\n';
    for ([_]bool{ false, true }) |invalid| {
        var input: std.Io.Writer.Allocating = .init(a);
        defer input.deinit();
        try startup(&input.writer);
        try frame(&input.writer, 'Q', "COPY t TO STDOUT (FORMAT csv)\x00");
        try frame(&input.writer, 'X', "");
        var mock: Mock = .{ .stream_rows = 1, .stream_text = &field_bytes, .copy_out = .{ .format = .csv, .force_quote_columns = if (invalid) &.{"missing"} else &.{} } };
        var output = try run(&mock, input.written(), .{ .frame_bytes = 1024 });
        defer output.deinit();
        var data: std.Io.Writer.Allocating = .init(a);
        defer data.deinit();
        var cursor: protocol.Cursor = .{ .bytes = output.written() };
        var frames: usize = 0;
        var started = false;
        var failed = false;
        while (cursor.offset < cursor.bytes.len) {
            const tag = try cursor.int(u8);
            const size = try cursor.int(u32);
            const payload = try cursor.take(size - 4);
            if (tag == 'H') started = true;
            if (tag == 'E') {
                failed = true;
                try std.testing.expect(std.mem.indexOf(u8, payload, "42703") != null);
            }
            if (tag == 'd') {
                frames += 1;
                try std.testing.expect(payload.len <= 1020);
                try data.writer.writeAll(payload);
            }
        }
        try std.testing.expectEqual(!invalid, started);
        try std.testing.expectEqual(invalid, failed);
        try std.testing.expectEqual(@as(usize, 1), mock.stream_closes);
        if (!invalid) {
            try std.testing.expect(frames > 80);
            try std.testing.expectEqual(field_bytes.len + 3, data.written().len);
            try std.testing.expectEqual(@as(u8, '"'), data.written()[0]);
            try std.testing.expectEqualSlices(u8, &field_bytes, data.written()[1..][0..field_bytes.len]);
            try std.testing.expectEqualStrings("\"\n", data.written()[field_bytes.len + 1 ..]);
        } else try std.testing.expectEqual(@as(usize, 0), mock.stream_pulls);
    }
}

test "pgwire COPY empty binary stream and canceled streams do not fabricate completion" {
    for ([_]bool{ false, true }) |cancel| {
        var input: std.Io.Writer.Allocating = .init(std.testing.allocator);
        defer input.deinit();
        try startup(&input.writer);
        try frame(&input.writer, 'Q', "COPY t TO STDOUT (FORMAT binary)\x00");
        try frame(&input.writer, 'X', "");
        var mock: Mock = .{ .stream_rows = if (cancel) 600 else 0, .copy_out = .{ .format = .binary }, .stream_fail_at = if (cancel) 256 else null };
        var output = try run(&mock, input.written(), .{});
        defer output.deinit();
        const messages = try tags(std.testing.allocator, output.written());
        defer std.testing.allocator.free(messages);
        try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, messages, "H"));
        try std.testing.expectEqual(@as(usize, if (cancel) 0 else 1), std.mem.count(u8, messages, "c"));
        try std.testing.expectEqual(@as(usize, if (cancel) 1 else 0), std.mem.count(u8, messages, "E"));
        try std.testing.expectEqual(@as(usize, 1), mock.stream_closes);
        try std.testing.expectEqual(@as(usize, 0), mock.stream_live_pages);
        if (cancel) {
            try std.testing.expect(std.mem.indexOf(u8, output.written(), "COPY ") == null);
        } else {
            var bytes: std.Io.Writer.Allocating = .init(std.testing.allocator);
            defer bytes.deinit();
            var cursor: protocol.Cursor = .{ .bytes = output.written() };
            while (cursor.offset < cursor.bytes.len) {
                const tag = try cursor.int(u8);
                const size = try cursor.int(u32);
                const data = try cursor.take(size - 4);
                if (tag == 'd') try bytes.writer.writeAll(data);
            }
            try std.testing.expectEqualStrings("PGCOPY\n\xff\r\n\x00\x00\x00\x00\x00\x00\x00\x00\x00\xff\xff", bytes.written());
            try std.testing.expect(std.mem.indexOf(u8, output.written(), "COPY 0\x00") != null);
        }
    }
}

test "pgwire forward cursors stream bounded fetches and close with transaction" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try frame(&input.writer, 'Q', "BEGIN\x00");
    try frame(&input.writer, 'Q', "DECLARE rows CURSOR FOR SELECT n FROM t\x00");
    try frame(&input.writer, 'Q', "FETCH FORWARD 2 FROM rows\x00");
    try frame(&input.writer, 'Q', "FETCH ALL FROM rows\x00");
    try frame(&input.writer, 'Q', "COMMIT\x00");
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .stream_rows = 5 };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    const messages = try tags(std.testing.allocator, output.written());
    defer std.testing.allocator.free(messages);
    try std.testing.expectEqual(@as(usize, 5), std.mem.count(u8, messages, "D"));
    try std.testing.expectEqual(@as(usize, 0), std.mem.count(u8, messages, "E"));
    try std.testing.expectEqual(@as(usize, 1), mock.stream_closes);
    try std.testing.expectEqual(@as(usize, 2), mock.stream_pulls);
    try std.testing.expectEqual(@as(usize, 2), mock.executions);
}

test "pgwire original cursor declaration and fetch retain one bounded result" {
    // sql-0048 and sql-0050: exact original SQL, exercised through the
    // PostgreSQL simple-query protocol with transaction-owned cursor state.
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try frame(&input.writer, 'Q', "BEGIN\x00");
    try frame(&input.writer, 'Q', "DECLARE usage_cursor CURSOR FOR SELECT id FROM usage_records ORDER BY id\x00");
    try frame(&input.writer, 'Q', "FETCH NEXT FROM usage_cursor\x00");
    try frame(&input.writer, 'Q', "CLOSE usage_cursor\x00");
    try frame(&input.writer, 'Q', "COMMIT\x00");
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .expected_execute_statement = "SELECT id FROM usage_records ORDER BY id" };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    const messages = try tags(std.testing.allocator, output.written());
    defer std.testing.allocator.free(messages);
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, messages, "D"));
    try std.testing.expectEqual(@as(usize, 0), std.mem.count(u8, messages, "E"));
    try std.testing.expectEqual(@as(usize, 0), mock.stream_pulls);
    try std.testing.expectEqual(@as(usize, 0), mock.stream_closes);
    try std.testing.expectEqual(@as(usize, 3), mock.executions);
}

test "pgwire original forward fetch forms and cursor close commands" {
    // sql-0051, sql-0052, sql-0053, sql-0054, sql-0061, sql-0062, sql-0063. The exact
    // original commands must consume one cursor position, not rerun SELECT.
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    for ([_][]const u8{
        "BEGIN\x00",
        "DECLARE usage_cursor CURSOR FOR SELECT id FROM usage_records ORDER BY id\x00",
        "FETCH FORWARD 10 IN usage_cursor\x00",
        "FETCH usage_cursor\x00",
        "FETCH 10 usage_cursor\x00",
        "FETCH FORWARD usage_cursor\x00",
        "FETCH ALL FROM usage_cursor\x00",
        "CLOSE usage_cursor\x00",
        "DECLARE usage_cursor CURSOR FOR SELECT id FROM usage_records ORDER BY id\x00",
        "CLOSE ALL\x00",
        "COMMIT\x00",
    }) |statement| try frame(&input.writer, 'Q', statement);
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .stream_rows = 30, .expected_stream_statement = "SELECT id FROM usage_records ORDER BY id" };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    const expected_rows = [_]usize{ 0, 0, 10, 1, 10, 1, 8, 0, 0, 0, 0 };
    var query_index: usize = 0;
    var rows: usize = 0;
    var startup_ready = false;
    var cursor: protocol.Cursor = .{ .bytes = output.written() };
    while (cursor.offset < cursor.bytes.len) {
        const tag = try cursor.int(u8);
        const length = try cursor.int(u32);
        _ = try cursor.take(length - 4);
        try std.testing.expect(tag != 'E');
        if (tag == 'D') rows += 1;
        if (tag == 'Z') {
            if (!startup_ready) {
                startup_ready = true;
            } else {
                try std.testing.expect(query_index < expected_rows.len);
                try std.testing.expectEqual(expected_rows[query_index], rows);
                query_index += 1;
                rows = 0;
            }
        }
    }
    try std.testing.expectEqual(expected_rows.len, query_index);
    try std.testing.expectEqual(@as(usize, 30), mock.stream_offset);
    try std.testing.expectEqual(@as(usize, 2), mock.stream_closes);
}

test "pgwire original directional fetch forms preserve scroll position" {
    // sql-0055, sql-0056, sql-0057, sql-0058, sql-0059, sql-0060 use the exact original FETCH statements.
    // A SCROLL declaration is required for backward and absolute motion.
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    for ([_][]const u8{
        "BEGIN\x00",
        "DECLARE usage_cursor SCROLL CURSOR FOR SELECT id FROM usage_records ORDER BY id\x00",
        "FETCH FORWARD 6 FROM usage_cursor\x00",
        "FETCH BACKWARD 5 FROM usage_cursor\x00",
        "MOVE ABSOLUTE 0 FROM usage_cursor\x00",
        "FETCH FIRST FROM usage_cursor\x00",
        "FETCH LAST FROM usage_cursor\x00",
        "FETCH ABSOLUTE 3 FROM usage_cursor\x00",
        "FETCH RELATIVE 2 FROM usage_cursor\x00",
        "FETCH PRIOR FROM usage_cursor\x00",
        "CLOSE ALL\x00",
        "COMMIT\x00",
    }) |statement| try frame(&input.writer, 'Q', statement);
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .stream_rows = 10, .expected_stream_statement = "SELECT id FROM usage_records ORDER BY id" };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    const expected = [_][]const u8{ "0", "1", "2", "3", "4", "5", "4", "3", "2", "1", "0", "0", "9", "2", "4", "3" };
    var row_index: usize = 0;
    var cursor: protocol.Cursor = .{ .bytes = output.written() };
    while (cursor.offset < cursor.bytes.len) {
        const tag = try cursor.int(u8);
        const length = try cursor.int(u32);
        var payload: protocol.Cursor = .{ .bytes = try cursor.take(length - 4) };
        try std.testing.expect(tag != 'E');
        if (tag == 'D') {
            try std.testing.expectEqual(@as(u16, 1), try payload.int(u16));
            const cell_length = try payload.int(u32);
            try std.testing.expect(row_index < expected.len);
            try std.testing.expectEqualStrings(expected[row_index], try payload.take(cell_length));
            row_index += 1;
        }
    }
    try std.testing.expectEqual(expected.len, row_index);
    try std.testing.expectEqual(@as(usize, 1), mock.stream_closes);
}

test "pgwire materialized cursor enforces quota and reauthorizes held fetch" {
    for ([_]bool{ false, true }) |revoke| {
        var input = std.Io.Writer.Allocating.init(std.testing.allocator);
        defer input.deinit();
        try startup(&input.writer);
        try frame(&input.writer, 'Q', "BEGIN\x00");
        try frame(&input.writer, 'Q', "DECLARE rows CURSOR WITH HOLD FOR SELECT id FROM usage_records ORDER BY id\x00");
        try frame(&input.writer, 'Q', "COMMIT\x00");
        try frame(&input.writer, 'Q', "FETCH NEXT FROM rows\x00");
        try frame(&input.writer, 'X', "");
        var mock: Mock = .{ .revoke_after_commit = revoke, .expected_execute_statement = "SELECT id FROM usage_records ORDER BY id" };
        var output = try run(&mock, input.written(), .{ .cursor_bytes = if (revoke) 4096 else 16 });
        defer output.deinit();
        const messages = try tags(std.testing.allocator, output.written());
        defer std.testing.allocator.free(messages);
        try std.testing.expectEqual(@as(usize, 0), std.mem.count(u8, messages, "D"));
        try std.testing.expect(std.mem.count(u8, messages, "E") >= 1);
        if (revoke) {
            try std.testing.expect(std.mem.indexOf(u8, output.written(), "42501") != null);
        } else {
            try std.testing.expect(std.mem.indexOf(u8, output.written(), "54000") != null);
        }
    }
}

test "forward cursor validates empty and exhausted fetches before describing columns" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try frame(&input.writer, 'Q', "BEGIN\x00");
    try frame(&input.writer, 'Q', "DECLARE rows CURSOR FOR SELECT n FROM t\x00");
    try frame(&input.writer, 'Q', "FETCH 0 FROM rows\x00");
    try frame(&input.writer, 'Q', "FETCH ALL FROM rows\x00");
    try frame(&input.writer, 'Q', "FETCH 1 FROM rows\x00");
    try frame(&input.writer, 'Q', "ROLLBACK\x00");
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .stream_rows = 1 };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    const messages = try tags(std.testing.allocator, output.written());
    defer std.testing.allocator.free(messages);
    try std.testing.expectEqual(@as(usize, 0), std.mem.count(u8, messages, "E"));
    try std.testing.expectEqual(@as(usize, 3), std.mem.count(u8, messages, "T"));
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, messages, "D"));
    try std.testing.expectEqual(@as(usize, 2), mock.stream_validations);
    try std.testing.expectEqual(@as(usize, 1), mock.stream_pulls);
    try std.testing.expectEqual(@as(usize, 1), mock.stream_detaches);
    try std.testing.expectEqual(@as(usize, 1), mock.stream_closes);
}

test "pgwire failed cursor fetch marks transaction aborted and releases retained stream" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try frame(&input.writer, 'Q', "BEGIN\x00");
    try frame(&input.writer, 'Q', "DECLARE rows CURSOR FOR SELECT n FROM t\x00");
    try frame(&input.writer, 'Q', "FETCH ALL FROM rows\x00");
    try frame(&input.writer, 'Q', "ROLLBACK\x00");
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .stream_rows = 5, .stream_fail_at = 0 };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    const messages = try tags(std.testing.allocator, output.written());
    defer std.testing.allocator.free(messages);
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, messages, "E"));
    try std.testing.expectEqual(@as(usize, 0), std.mem.count(u8, messages, "T"));
    try std.testing.expectEqual(@as(usize, 1), mock.failed_transactions);
    try std.testing.expectEqual(@as(usize, 1), mock.stream_closes);
    try std.testing.expectEqual(@as(usize, 2), mock.executions);
}

test "pgwire stale portal detaches without failing the current lease" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try frame(&input.writer, 'Q', "BEGIN\x00");
    try parse(&input.writer, "q", "SELECT n FROM t", false);
    try bind(&input.writer, "p", "q", null);
    try execute(&input.writer, "p", 1);
    try frame(&input.writer, 'D', "Pp\x00");
    try frame(&input.writer, 'S', "");
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .stream_rows = 2, .stream_lease_lost = true };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    try std.testing.expectEqual(@as(usize, 1), mock.transaction_detaches);
    const observed = try tags(std.testing.allocator, output.written());
    defer std.testing.allocator.free(observed);
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, observed, "E"));
    try std.testing.expectEqual(@as(usize, 0), mock.failed_transactions);
    try std.testing.expect(std.mem.endsWith(u8, output.written(), "Z\x00\x00\x00\x05I"));
}

test "pgwire scroll hold cursor materializes before commit and retains exact position" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    for ([_][]const u8{
        "BEGIN\x00",                       "DECLARE rows SCROLL CURSOR WITH HOLD FOR SELECT n FROM t\x00",
        "FETCH FORWARD 2 FROM rows\x00",   "FETCH PRIOR FROM rows\x00",
        "COMMIT\x00",                      "FETCH LAST FROM rows\x00",
        "FETCH ABSOLUTE -2 FROM rows\x00", "MOVE ABSOLUTE 0 FROM rows\x00",
        "FETCH NEXT FROM rows\x00",        "BEGIN\x00",
        "ROLLBACK\x00",                    "FETCH RELATIVE 1 FROM rows\x00",
        "CLOSE rows\x00",
    }) |statement| try frame(&input.writer, 'Q', statement);
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .stream_rows = 5 };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    const messages = try tags(std.testing.allocator, output.written());
    defer std.testing.allocator.free(messages);
    try std.testing.expectEqual(@as(usize, 0), std.mem.count(u8, messages, "E"));
    try std.testing.expectEqual(@as(usize, 7), std.mem.count(u8, messages, "D"));
    var wire_cursor: protocol.Cursor = .{ .bytes = output.written() };
    var row_index: usize = 0;
    const expected = [_][]const u8{ "0", "1", "0", "4", "3", "0", "1" };
    while (wire_cursor.offset < wire_cursor.bytes.len) {
        const tag = try wire_cursor.int(u8);
        const length = try wire_cursor.int(u32);
        var payload: protocol.Cursor = .{ .bytes = try wire_cursor.take(length - 4) };
        if (tag == 'D') {
            try std.testing.expectEqual(@as(u16, 1), try payload.int(u16));
            const cell_length = try payload.int(u32);
            try std.testing.expectEqualStrings(expected[row_index], try payload.take(cell_length));
            row_index += 1;
        }
    }
    try std.testing.expectEqual(@as(usize, 1), mock.stream_detaches);
    try std.testing.expectEqual(@as(usize, 1), mock.stream_closes);
    try std.testing.expect(mock.stream_validations >= 6);
    try std.testing.expectEqual(@as(usize, 4), mock.executions);
}

test "pgwire rollback to savepoint closes only later cursors and preserves earlier position" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    for ([_][]const u8{
        "BEGIN\x00",                                           "DECLARE earlier SCROLL CURSOR FOR SELECT n FROM t\x00",
        "SAVEPOINT \"point\"\x00",                             "FETCH NEXT FROM earlier\x00",
        "DECLARE later SCROLL CURSOR FOR SELECT n FROM t\x00", "ROLLBACK TO SAVEPOINT \"point\"\x00",
        "FETCH NEXT FROM earlier\x00",                         "RELEASE \"point\"\x00",
        "COMMIT\x00",
    }) |statement| try frame(&input.writer, 'Q', statement);
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .stream_rows = 5 };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    const messages = try tags(std.testing.allocator, output.written());
    defer std.testing.allocator.free(messages);
    try std.testing.expectEqual(@as(usize, 0), std.mem.count(u8, messages, "E"));
    try std.testing.expectEqual(@as(usize, 2), std.mem.count(u8, messages, "D"));
    try std.testing.expectEqual(@as(usize, 2), mock.stream_closes);
    try std.testing.expectEqual(@as(usize, 5), mock.executions);
}

test "pgwire held cursor commit spool quota and revoked grants fail closed" {
    for ([_]bool{ false, true }) |revoke| {
        var input = std.Io.Writer.Allocating.init(std.testing.allocator);
        defer input.deinit();
        try startup(&input.writer);
        for ([_][]const u8{ "BEGIN\x00", "DECLARE rows CURSOR WITH HOLD FOR SELECT n FROM t\x00", "COMMIT\x00", "FETCH ALL FROM rows\x00" }) |statement| try frame(&input.writer, 'Q', statement);
        try frame(&input.writer, 'X', "");
        var mock: Mock = .{ .stream_rows = 5, .revoke_after_commit = revoke };
        var output = try run(&mock, input.written(), .{ .cursor_rows = if (revoke) 5 else 2 });
        defer output.deinit();
        const messages = try tags(std.testing.allocator, output.written());
        defer std.testing.allocator.free(messages);
        try std.testing.expect(std.mem.count(u8, messages, "E") >= 1);
        try std.testing.expectEqual(@as(usize, 0), std.mem.count(u8, messages, "D"));
        try std.testing.expectEqual(@as(usize, 1), mock.stream_closes);
        try std.testing.expectEqual(@as(usize, if (revoke) 2 else 1), mock.executions);
    }
}

test "pgwire statement timeout settings preserve transaction local and savepoint semantics" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    for ([_][]const u8{
        "SET statement_timeout TO '4s'\x00", "BEGIN\x00",                  "SET LOCAL statement_timeout = 100\x00",
        "SHOW statement_timeout\x00",        "SAVEPOINT point\x00",        "SET SESSION statement_timeout = 200\x00",
        "ROLLBACK TO point\x00",             "SHOW statement_timeout\x00", "COMMIT\x00",
        "SHOW statement_timeout\x00",        "BEGIN\x00",                  "SET statement_timeout = 300\x00",
        "ROLLBACK\x00",                      "SHOW statement_timeout\x00", "RESET statement_timeout\x00",
        "SHOW statement_timeout\x00",
    }) |statement| try frame(&input.writer, 'Q', statement);
    try parse(&input.writer, "timeout", "SHOW statement_timeout", false);
    try bind(&input.writer, "timeout_portal", "timeout", null);
    try execute(&input.writer, "timeout_portal", 0);
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{};
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    const expected = [_][]const u8{ "100ms", "100ms", "4000ms", "4000ms", "30000ms", "30000ms" };
    var index: usize = 0;
    var cursor: protocol.Cursor = .{ .bytes = output.written() };
    while (cursor.offset < cursor.bytes.len) {
        const tag = try cursor.int(u8);
        const length = try cursor.int(u32);
        var payload: protocol.Cursor = .{ .bytes = try cursor.take(length - 4) };
        try std.testing.expect(tag != 'E');
        if (tag == 'D') {
            try std.testing.expectEqual(@as(u16, 1), try payload.int(u16));
            const n = try payload.int(u32);
            try std.testing.expect(index < expected.len);
            try std.testing.expectEqualStrings(expected[index], try payload.take(n));
            index += 1;
        }
    }
    try std.testing.expectEqual(expected.len, index);
    try std.testing.expectEqual(@as(usize, 6), mock.executions);
}

test "pgwire original public search path and timeout session commands" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    // sql-0037, sql-0039, sql-0041, sql-0043, sql-0046 are exact
    // original statements. The intervening change makes LOCAL rollback
    // observable instead of merely accepting its syntax.
    for ([_][]const u8{
        "SET search_path TO analytics\x00",
        "SET search_path TO public;\x00",
        "SHOW search_path;\x00",
        "SET search_path TO analytics\x00",
        "BEGIN\x00",
        "SET LOCAL search_path TO public;\x00",
        "SHOW search_path;\x00",
        "ROLLBACK\x00",
        "SHOW search_path;\x00",
        "RESET search_path;\x00",
        "SHOW search_path;\x00",
        "SET statement_timeout = '1ms';\x00",
        "SHOW statement_timeout\x00",
    }) |statement| try frame(&input.writer, 'Q', statement);
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{};
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    const expected = [_][]const u8{ "public", "public", "analytics", "public", "1ms" };
    var index: usize = 0;
    var cursor: protocol.Cursor = .{ .bytes = output.written() };
    while (cursor.offset < cursor.bytes.len) {
        const tag = try cursor.int(u8);
        const length = try cursor.int(u32);
        var payload: protocol.Cursor = .{ .bytes = try cursor.take(length - 4) };
        try std.testing.expect(tag != 'E');
        if (tag == 'D') {
            try std.testing.expectEqual(@as(u16, 1), try payload.int(u16));
            const n = try payload.int(u32);
            try std.testing.expect(index < expected.len);
            try std.testing.expectEqualStrings(expected[index], try payload.take(n));
            index += 1;
        }
    }
    try std.testing.expectEqual(expected.len, index);
}

test "pgwire application name preserves transaction local and savepoint semantics" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    for ([_][]const u8{
        "SET application_name TO 'base client'\x00",       "BEGIN\x00",
        "SET LOCAL application_name = 'local client'\x00", "SHOW application_name\x00",
        "SAVEPOINT point\x00",                             "SET SESSION application_name = 'new client'\x00",
        "ROLLBACK TO point\x00",                           "SHOW application_name\x00",
        "COMMIT\x00",                                      "SHOW application_name\x00",
        "BEGIN\x00",                                       "SET application_name = 'other client'\x00",
        "ROLLBACK\x00",                                    "SHOW application_name\x00",
        "RESET application_name\x00",                      "SHOW application_name\x00",
    }) |statement| try frame(&input.writer, 'Q', statement);
    try parse(&input.writer, "app", "SHOW application_name", false);
    try bind(&input.writer, "app_portal", "app", null);
    try execute(&input.writer, "app_portal", 0);
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{};
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    const expected = [_][]const u8{ "local client", "local client", "base client", "base client", "", "" };
    var index: usize = 0;
    var cursor: protocol.Cursor = .{ .bytes = output.written() };
    while (cursor.offset < cursor.bytes.len) {
        const tag = try cursor.int(u8);
        const length = try cursor.int(u32);
        var payload: protocol.Cursor = .{ .bytes = try cursor.take(length - 4) };
        try std.testing.expect(tag != 'E');
        if (tag == 'D') {
            try std.testing.expectEqual(@as(u16, 1), try payload.int(u16));
            const n = try payload.int(u32);
            try std.testing.expect(index < expected.len);
            try std.testing.expectEqualStrings(expected[index], try payload.take(n));
            index += 1;
        }
    }
    try std.testing.expectEqual(expected.len, index);
    try std.testing.expectEqual(@as(usize, 6), mock.executions);
    try std.testing.expectEqual(@as(usize, 0), mock.setting_stream_opens);
}

test "pgwire UTF-8 encoding setting stays connection owned in simple and extended paths" {
    // sql-0778: mounted wire proof for the original statement, including
    // simple and extended routing without a SQL storage cursor.
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    for ([_][]const u8{
        "SET client_encoding = 'UTF8';\x00", "SET NAMES 'UTF8'\x00",                     "SHOW client_encoding\x00",
        "BEGIN\x00",                         "SET LOCAL client_encoding TO 'UTF-8'\x00", "COMMIT\x00",
        "RESET client_encoding\x00",         "SHOW client_encoding\x00",
    }) |statement| try frame(&input.writer, 'Q', statement);
    try parse(&input.writer, "encoding", "SHOW client_encoding", false);
    try bind(&input.writer, "encoding_portal", "encoding", null);
    try execute(&input.writer, "encoding_portal", 0);
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{};
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    var rows: usize = 0;
    var cursor: protocol.Cursor = .{ .bytes = output.written() };
    while (cursor.offset < cursor.bytes.len) {
        const tag = try cursor.int(u8);
        const length = try cursor.int(u32);
        var payload: protocol.Cursor = .{ .bytes = try cursor.take(length - 4) };
        try std.testing.expect(tag != 'E');
        if (tag == 'D') {
            try std.testing.expectEqual(@as(u16, 1), try payload.int(u16));
            const n = try payload.int(u32);
            try std.testing.expectEqualStrings("UTF8", try payload.take(n));
            rows += 1;
        }
    }
    try std.testing.expectEqual(@as(usize, 3), rows);
    try std.testing.expectEqual(@as(usize, 0), mock.setting_stream_opens);
}

test "pgwire RESET ALL restores supported settings with transaction rollback and commit" {
    // sql-0045: exact command with current settings. Original custom app.*
    // catalog semantics still need a separate implementation and parity gate.
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    for ([_][]const u8{
        "SET application_name = 'base'\x00",
        "SET statement_timeout = 100\x00",
        "SET search_path = tenant\x00",
        "BEGIN\x00",
        "SET application_name = 'tx'\x00",
        "SAVEPOINT before_reset\x00",
        "RESET ALL;\x00",
        "SHOW application_name\x00",
        "SHOW search_path\x00",
        "ROLLBACK TO before_reset\x00",
        "SHOW application_name\x00",
        "SHOW search_path\x00",
        "RESET ALL;\x00",
        "COMMIT\x00",
        "SHOW application_name\x00",
        "SHOW statement_timeout\x00",
        "SHOW search_path\x00",
        "SET application_name = 'later'\x00",
        "BEGIN\x00",
        "RESET ALL;\x00",
        "ROLLBACK\x00",
        "SHOW application_name\x00",
    }) |statement| try frame(&input.writer, 'Q', statement);
    try parse(&input.writer, "reset", "RESET ALL;", false);
    try bind(&input.writer, "reset_portal", "reset", null);
    try execute(&input.writer, "reset_portal", 0);
    try frame(&input.writer, 'S', "");
    try frame(&input.writer, 'Q', "SHOW application_name\x00");
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{};
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    const expected = [_][]const u8{ "", "public", "tx", "tenant", "", "30000ms", "public", "later", "" };
    var index: usize = 0;
    var cursor: protocol.Cursor = .{ .bytes = output.written() };
    while (cursor.offset < cursor.bytes.len) {
        const tag = try cursor.int(u8);
        const length = try cursor.int(u32);
        var payload: protocol.Cursor = .{ .bytes = try cursor.take(length - 4) };
        try std.testing.expect(tag != 'E');
        if (tag == 'D') {
            try std.testing.expectEqual(@as(u16, 1), try payload.int(u16));
            const n = try payload.int(u32);
            try std.testing.expect(index < expected.len);
            try std.testing.expectEqualStrings(expected[index], try payload.take(n));
            index += 1;
        }
    }
    try std.testing.expectEqual(expected.len, index);
}

test "pgwire DISCARD ALL releases active portal after extended reply" {
    // sql-0047: current connection-resource lifecycle only. Original custom
    // setting and broader catalog semantics remain unresolved.
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try parse(&input.writer, "old", "SELECT n FROM t", false);
    try bind(&input.writer, "live", "old", null);
    try execute(&input.writer, "live", 1);
    try parse(&input.writer, "discard", "DISCARD ALL;", false);
    try bind(&input.writer, "command", "discard", null);
    try execute(&input.writer, "command", 0);
    // Reusing the old name proves the DISCARD reply released prepared plans.
    try parse(&input.writer, "old", "SHOW client_encoding", false);
    try bind(&input.writer, "fresh", "old", null);
    try execute(&input.writer, "fresh", 0);
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .stream_rows = 4 };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    var saw_encoding = false;
    var cursor: protocol.Cursor = .{ .bytes = output.written() };
    while (cursor.offset < cursor.bytes.len) {
        const tag = try cursor.int(u8);
        const length = try cursor.int(u32);
        var payload: protocol.Cursor = .{ .bytes = try cursor.take(length - 4) };
        try std.testing.expect(tag != 'E');
        if (tag == 'D') {
            try std.testing.expectEqual(@as(u16, 1), try payload.int(u16));
            const n = try payload.int(u32);
            if (std.mem.eql(u8, try payload.take(n), "UTF8")) saw_encoding = true;
        }
    }
    try std.testing.expect(saw_encoding);
    try std.testing.expectEqual(@as(usize, 1), mock.stream_closes);
}

test "pgwire typed catalog settings honor local savepoint reset and discard overlays" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    for ([_][]const u8{
        "SET app.limit = 5\x00",
        "SHOW app.limit\x00",
        "BEGIN\x00",
        "SET LOCAL app.limit = 7\x00",
        "SHOW app.limit\x00",
        "SAVEPOINT saved\x00",
        "SET app.limit = 9\x00",
        "ROLLBACK TO saved\x00",
        "SHOW app.limit\x00",
        "SAVEPOINT before_default\x00",
        "SET LOCAL app.limit = DEFAULT\x00",
        "SHOW app.limit\x00",
        "ROLLBACK TO before_default\x00",
        "SHOW app.limit\x00",
        "SET LOCAL app.limit = DEFAULT\x00",
        "SHOW app.limit\x00",
        "COMMIT\x00",
        "SHOW app.limit\x00",
        "RESET ALL\x00",
        "SHOW app.limit\x00",
        "SET app.limit = 6\x00",
        "DISCARD ALL\x00",
        "SHOW app.limit\x00",
        "SELECT 1\x00",
    }) |statement| try frame(&input.writer, 'Q', statement);
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{};
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    const expected = [_][]const u8{ "5", "7", "7", "3", "7", "3", "5", "3", "3", "9007199254740993", "2" };
    var index: usize = 0;
    var cursor: protocol.Cursor = .{ .bytes = output.written() };
    while (cursor.offset < cursor.bytes.len) {
        const tag = try cursor.int(u8);
        const length = try cursor.int(u32);
        var payload: protocol.Cursor = .{ .bytes = try cursor.take(length - 4) };
        try std.testing.expect(tag != 'E');
        if (tag == 'D') {
            try std.testing.expectEqual(@as(u16, 1), try payload.int(u16));
            const n = try payload.int(u32);
            try std.testing.expect(index < expected.len);
            try std.testing.expectEqualStrings(expected[index], try payload.take(n));
            index += 1;
        }
    }
    try std.testing.expectEqual(expected.len, index);
    try std.testing.expect(mock.setting_snapshots >= 9);
    try std.testing.expectEqual(@as(?i64, null), mock.observed_setting);
}

test "pgwire original app setting reset all and discard all commands are connection scoped" {
    // sql-0042, sql-0044, sql-0045, sql-0047: exact public commands use one
    // typed, authorized connection overlay rather than shared catalog writes.
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    for ([_][]const u8{
        "SET app.tenant_id = 'tenant-a';\x00",
        "SHOW app.tenant_id;\x00",
        "SHOW app.tenant;\x00",
        "RESET app.tenant_id;\x00",
        "SHOW app.tenant_id;\x00",
        "SET app.tenant_id = 'tenant-b';\x00",
        "RESET ALL;\x00",
        "SHOW app.tenant_id;\x00",
        "SET app.tenant_id = 'tenant-c';\x00",
        "DISCARD ALL;\x00",
        "SHOW app.tenant_id;\x00",
    }) |statement| try frame(&input.writer, 'Q', statement);
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{};
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    const expected = [_][]const u8{ "tenant-a", "owner", "unassigned", "unassigned", "unassigned" };
    var index: usize = 0;
    var cursor: protocol.Cursor = .{ .bytes = output.written() };
    while (cursor.offset < cursor.bytes.len) {
        const tag = try cursor.int(u8);
        const length = try cursor.int(u32);
        var payload: protocol.Cursor = .{ .bytes = try cursor.take(length - 4) };
        try std.testing.expect(tag != 'E');
        if (tag == 'D') {
            try std.testing.expectEqual(@as(u16, 1), try payload.int(u16));
            const n = try payload.int(u32);
            try std.testing.expect(index < expected.len);
            try std.testing.expectEqualStrings(expected[index], try payload.take(n));
            index += 1;
        }
    }
    try std.testing.expectEqual(expected.len, index);
    try std.testing.expectEqual(@as(usize, 0), mock.executions);
}

test "pgwire typed catalog setting writes fail closed for policy type and local scope" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    for ([_][]const u8{
        "SET app.tenant = 'other'\x00",
        "SET app.limit = nope\x00",
        "SET app.unknown = 1\x00",
        "SET LOCAL app.limit = 8\x00",
        "SET LOCAL app.limit = DEFAULT\x00",
        "SHOW app.limit\x00",
    }) |statement| try frame(&input.writer, 'Q', statement);
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{};
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    for ([_][]const u8{ "42501", "22023", "42704", "25P01" }) |state| try std.testing.expect(std.mem.indexOf(u8, output.written(), state) != null);
    try std.testing.expect(std.mem.count(u8, output.written(), "25P01") >= 2);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "3") != null);
    try std.testing.expectEqual(@as(usize, 0), mock.executions);
}

test "pgwire prepared statement carries setting catalog epoch to execution" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try parse(&input.writer, "setting_plan", "SELECT 1", false);
    try bind(&input.writer, "setting_portal", "setting_plan", null);
    try execute(&input.writer, "setting_portal", 0);
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .describe_setting_epoch = 17 };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    try std.testing.expectEqual(@as(?u64, 17), mock.observed_setting_epoch);
}

test "pgwire guarded select validates its opened shape without a second catalog probe" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try parse(&input.writer, "plan", "SELECT 1", false);
    try bind(&input.writer, "portal", "plan", null);
    try execute(&input.writer, "portal", 0);
    try frame(&input.writer, 'S', "");
    try frame(&input.writer, 'X', "");
    for ([_]bool{ true, false }) |compatible| {
        var mock: Mock = .{
            .guarded_select_stream = true,
            .stream_rows = 2,
            .stream_definitions = if (compatible) null else &.{.{ .name = "renamed", .type = .integer }},
        };
        var output = try run(&mock, input.written(), .{});
        defer output.deinit();
        try std.testing.expectEqual(@as(usize, 1), mock.probes);
        try std.testing.expectEqual(@as(usize, 0), mock.executions);
        try std.testing.expectEqual(@as(usize, if (compatible) 1 else 0), mock.stream_pulls);
        try std.testing.expectEqual(@as(usize, 1), mock.stream_closes);
    }
}

test "pgwire cached statements refresh settings guards and fence changes after rebind" {
    for ([_]bool{ false, true }) |sql_prepare| {
        for ([_]bool{ false, true }) |streaming| {
            for ([_]bool{ false, true }) |concurrent_change| {
                var input = std.Io.Writer.Allocating.init(std.testing.allocator);
                defer input.deinit();
                try startup(&input.writer);
                if (sql_prepare) {
                    try frame(&input.writer, 'Q', "PREPARE setting_plan AS SELECT 1\x00");
                    try frame(&input.writer, 'Q', "EXECUTE setting_plan\x00");
                } else {
                    try parse(&input.writer, "setting_plan", "SELECT 1", false);
                    try bind(&input.writer, "setting_portal", "setting_plan", null);
                    try frame(&input.writer, 'D', "Ssetting_plan\x00");
                    try execute(&input.writer, "setting_portal", 0);
                    try frame(&input.writer, 'S', "");
                }
                try frame(&input.writer, 'X', "");
                var mock: Mock = .{
                    .describe_setting_epoch = 17,
                    .setting_epoch_changes_on_describe = true,
                    .setting_changes_before_admission = concurrent_change,
                    .stream_rows = if (streaming) 2 else 0,
                };
                var output = try run(&mock, input.written(), .{});
                defer output.deinit();
                try std.testing.expectEqual(mock.settingEpoch(), mock.observed_setting_epoch);
                try std.testing.expect(mock.observed_setting_epoch.? > 17);
                if (concurrent_change) {
                    try std.testing.expectEqual(@as(usize, 0), mock.executions);
                    try std.testing.expectEqual(@as(usize, 0), mock.stream_pulls);
                    try std.testing.expect(std.mem.indexOf(u8, output.written(), "40001") != null);
                } else {
                    try std.testing.expect(std.mem.indexOf(u8, output.written(), "SERROR") == null);
                    try std.testing.expectEqual(@as(usize, if (streaming) 0 else 1), mock.executions);
                }
            }
        }
    }
}

test "pgwire DISCARD ALL inside a transaction leaves prepared plans intact" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try parse(&input.writer, "keep", "SHOW client_encoding", false);
    try frame(&input.writer, 'Q', "BEGIN\x00");
    try frame(&input.writer, 'Q', "DISCARD ALL;\x00");
    try frame(&input.writer, 'Q', "ROLLBACK\x00");
    try bind(&input.writer, "kept", "keep", null);
    try execute(&input.writer, "kept", 0);
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{};
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    var errors: usize = 0;
    var rows: usize = 0;
    var cursor: protocol.Cursor = .{ .bytes = output.written() };
    while (cursor.offset < cursor.bytes.len) {
        const tag = try cursor.int(u8);
        const length = try cursor.int(u32);
        var payload: protocol.Cursor = .{ .bytes = try cursor.take(length - 4) };
        if (tag == 'E') errors += 1;
        if (tag == 'D') {
            try std.testing.expectEqual(@as(u16, 1), try payload.int(u16));
            const n = try payload.int(u32);
            try std.testing.expectEqualStrings("UTF8", try payload.take(n));
            rows += 1;
        }
    }
    try std.testing.expectEqual(@as(usize, 1), errors);
    try std.testing.expectEqual(@as(usize, 1), rows);
}

test "pgwire transaction preparation rolls back newly held cursors before reporting rejection" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    for ([_][]const u8{
        "BEGIN\x00",
        "DECLARE rows SCROLL CURSOR WITH HOLD FOR SELECT n FROM t\x00",
        "PREPARE TRANSACTION 'held'\x00",
        "FETCH NEXT FROM rows\x00",
    }) |statement| try frame(&input.writer, 'Q', statement);
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .stream_rows = 5 };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    var messages: protocol.Cursor = .{ .bytes = output.written() };
    var errors: usize = 0;
    var last_status: u8 = 0;
    while (messages.offset < messages.bytes.len) {
        const tag = try messages.int(u8);
        const length = try messages.int(u32);
        const body = try messages.take(length - 4);
        try std.testing.expect(tag != 'D');
        if (tag == 'E') {
            const expected = if (errors == 0) "C0A000\x00" else "C34000\x00";
            try std.testing.expect(std.mem.indexOf(u8, body, expected) != null);
            errors += 1;
        }
        if (tag == 'Z') {
            try std.testing.expectEqual(@as(usize, 1), body.len);
            last_status = body[0];
        }
    }
    try std.testing.expectEqual(@as(usize, 2), errors);
    try std.testing.expectEqual(@as(u8, 'I'), last_status);
    try std.testing.expectEqual(@as(usize, 2), mock.executions);
    try std.testing.expectEqual(@as(usize, 1), mock.copy_rollbacks);
    try std.testing.expectEqual(@as(usize, 1), mock.stream_closes);
    try std.testing.expectEqual(@as(usize, 0), mock.stream_detaches);
}

test "pgwire unknown commit cannot publish held cursor rows" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    for ([_][]const u8{ "BEGIN\x00", "DECLARE rows SCROLL CURSOR WITH HOLD FOR SELECT n FROM t\x00", "COMMIT\x00", "FETCH NEXT FROM rows\x00" }) |statement| try frame(&input.writer, 'Q', statement);
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .stream_rows = 5, .unknown_commit = true };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    try std.testing.expectEqual(@as(usize, 1), mock.transaction_detaches);
    const messages = try tags(std.testing.allocator, output.written());
    defer std.testing.allocator.free(messages);
    try std.testing.expectEqual(@as(usize, 0), std.mem.count(u8, messages, "D"));
    try std.testing.expectEqual(@as(usize, 2), std.mem.count(u8, messages, "E"));
    try std.testing.expectEqual(@as(usize, 1), mock.stream_detaches);
    try std.testing.expectEqual(@as(usize, 1), mock.stream_closes);
}

test "pgwire simple streaming query sends metadata after its first successful pull" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try frame(&input.writer, 'Q', "SELECT n FROM t\x00");
    try frame(&input.writer, 'X', "");
    for ([_]bool{ true, false }) |fail| {
        var mock: Mock = .{ .stream_rows = 1, .stream_fail_at = if (fail) 0 else null };
        var output = try run(&mock, input.written(), .{});
        defer output.deinit();
        const messages = try tags(std.testing.allocator, output.written());
        defer std.testing.allocator.free(messages);
        try std.testing.expectEqual(@as(usize, @intFromBool(fail)), std.mem.count(u8, messages, "E"));
        try std.testing.expectEqual(@as(usize, @intFromBool(!fail)), std.mem.count(u8, messages, "T"));
        try std.testing.expectEqual(@as(usize, @intFromBool(!fail)), std.mem.count(u8, messages, "D"));
    }
}

test "pgwire pull failure and disconnect close snapshots before releasing identity" {
    for ([_]bool{ false, true }) |fail| {
        var input = std.Io.Writer.Allocating.init(std.testing.allocator);
        defer input.deinit();
        try startup(&input.writer);
        try parse(&input.writer, "q", "SELECT n FROM t", false);
        try bind(&input.writer, "p", "q", null);
        try execute(&input.writer, "p", 2);
        if (fail) try execute(&input.writer, "p", 0);
        try frame(&input.writer, 'X', "");
        var mock: Mock = .{ .stream_rows = 100, .stream_fail_at = if (fail) 2 else null };
        var output = try run(&mock, input.written(), .{});
        defer output.deinit();
        try std.testing.expectEqual(@as(usize, 1), mock.stream_closes);
        try std.testing.expectEqual(@as(usize, 0), mock.executions);
        try std.testing.expectEqual(@as(usize, 1), mock.releases);
    }
}

test "pgwire simple query and SQL EXECUTE revalidate blocking results between delivery pages" {
    const rows: [257][]const std.json.Value = @splat(&.{.{ .integer = 1 }});
    for ([_]bool{ false, true }) |prepared| {
        var input = std.Io.Writer.Allocating.init(std.testing.allocator);
        defer input.deinit();
        try startup(&input.writer);
        if (prepared) try frame(&input.writer, 'Q', "PREPARE blocking AS SELECT n FROM t ORDER BY n\x00");
        try frame(&input.writer, 'Q', if (prepared) "EXECUTE blocking\x00" else "SELECT n FROM t ORDER BY n\x00");
        try frame(&input.writer, 'X', "");
        for ([_]bool{ false, true }) |denied_at_start| {
            var mock: Mock = .{ .result_override = .{ .columns = &.{.{ .name = "n", .type = .integer }}, .rows = &rows, .command_tag = "SELECT 257" }, .revoke_on_buffered_resume = true, .cursor_revoked = denied_at_start };
            var output = try run(&mock, input.written(), .{});
            defer output.deinit();
            var cursor: protocol.Cursor = .{ .bytes = output.written() };
            var emitted: usize = 0;
            var descriptions: usize = 0;
            var forbidden = false;
            while (cursor.offset < cursor.bytes.len) {
                const tag = try cursor.int(u8);
                const length = try cursor.int(u32);
                const payload = try cursor.take(length - 4);
                if (tag == 'T') descriptions += 1;
                if (tag == 'D') emitted += 1;
                if (tag == 'E') forbidden = std.mem.indexOf(u8, payload, "42501") != null;
            }
            try std.testing.expectEqual(@as(usize, if (denied_at_start) 0 else 1), descriptions);
            try std.testing.expectEqual(@as(usize, if (denied_at_start) 0 else 256), emitted);
            try std.testing.expect(forbidden);
        }
    }
}

test "extended rollback closes a suspended transaction portal before Sync" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try frame(&input.writer, 'Q', "BEGIN\x00");
    try parse(&input.writer, "q", "SELECT j FROM t", false);
    try bind(&input.writer, "p", "q", null);
    try execute(&input.writer, "p", 1);
    try parse(&input.writer, "end", "ROLLBACK", false);
    try bind(&input.writer, "end", "end", null);
    try execute(&input.writer, "end", 0);
    try execute(&input.writer, "p", 1);
    try frame(&input.writer, 'S', "");
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .json_null_results = true };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    const messages = try tags(std.testing.allocator, output.written());
    defer std.testing.allocator.free(messages);
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, messages, "D"));
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "34000") != null);
}

test "extended rollback to savepoint closes later portals and preserves earlier bindings" {
    for ([_]bool{ false, true }) |streaming| {
        var input = std.Io.Writer.Allocating.init(std.testing.allocator);
        defer input.deinit();
        try startup(&input.writer);
        try frame(&input.writer, 'Q', "BEGIN\x00");
        try parse(&input.writer, "q", "SELECT n FROM t", false);
        try bind(&input.writer, "before", "q", null);
        try bind(&input.writer, "also_before", "q", null);
        try frame(&input.writer, 'Q', "SAVEPOINT sp\x00");
        try bind(&input.writer, "after", "q", null);
        try bind(&input.writer, "also_after", "q", null);
        try execute(&input.writer, "after", 1);
        try parse(&input.writer, "rollback", "ROLLBACK TO sp", false);
        try bind(&input.writer, "rollback", "rollback", null);
        try execute(&input.writer, "rollback", 0);
        try frame(&input.writer, 'D', "Pbefore\x00");
        try frame(&input.writer, 'D', "Palso_before\x00");
        try execute(&input.writer, "after", 1);
        try frame(&input.writer, 'S', "");
        try execute(&input.writer, "also_after", 1);
        try frame(&input.writer, 'S', "");
        try frame(&input.writer, 'X', "");
        var mock: Mock = .{ .json_null_results = !streaming, .stream_rows = if (streaming) 3 else 0 };
        var output = try run(&mock, input.written(), .{});
        defer output.deinit();
        const observed = try tags(std.testing.allocator, output.written());
        defer std.testing.allocator.free(observed);
        try std.testing.expect(std.mem.endsWith(u8, observed, "12CTTEZEZ"));
        try std.testing.expect(std.mem.indexOf(u8, output.written(), "34000") != null);
    }
}

test "Describe Portal checks authorization before returning columns or executing" {
    for ([_]bool{ false, true }) |suspended| {
        var input = std.Io.Writer.Allocating.init(std.testing.allocator);
        defer input.deinit();
        try startup(&input.writer);
        try parse(&input.writer, "q", "SELECT j FROM t", false);
        try bind(&input.writer, "p", "q", null);
        if (suspended) try execute(&input.writer, "p", 1);
        try frame(&input.writer, 'D', "Pp\x00");
        try frame(&input.writer, 'S', "");
        try frame(&input.writer, 'X', "");
        var mock: Mock = .{ .json_null_results = true, .revoke_on_buffered_resume = suspended, .deny_describe_at = if (suspended) null else 3 };
        var output = try run(&mock, input.written(), .{});
        defer output.deinit();
        const observed = try tags(std.testing.allocator, output.written());
        defer std.testing.allocator.free(observed);
        try std.testing.expectEqual(@as(usize, 0), std.mem.count(u8, observed, "T"));
        try std.testing.expectEqual(@as(usize, @intFromBool(suspended)), mock.executions);
        try std.testing.expect(std.mem.indexOf(u8, output.written(), "42501") != null);
    }
}

test "Describe Portal reuses a compatible revision across frames" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try parse(&input.writer, "q", "UPDATE t SET n = 1", false);
    try bind(&input.writer, "p", "q", null);
    for (0..3) |_| try frame(&input.writer, 'D', "Pp\x00");
    try frame(&input.writer, 'X', "");
    var mock = Mock{ .probe_change_at = 2, .compatible_revision = true };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    try std.testing.expectEqual(@as(usize, 2), mock.describes);
    try std.testing.expectEqual(@as(usize, 4), mock.probes);
}

test "FETCH checks cancellation after the final pull and zero-row validation" {
    for ([_]bool{ true, false }) |pull| {
        var input = std.Io.Writer.Allocating.init(std.testing.allocator);
        defer input.deinit();
        try startup(&input.writer);
        try frame(&input.writer, 'Q', "BEGIN\x00");
        try frame(&input.writer, 'Q', "DECLARE rows CURSOR FOR SELECT n FROM t\x00");
        try frame(&input.writer, 'Q', if (pull) "FETCH ALL FROM rows\x00" else "FETCH 0 FROM rows\x00");
        try frame(&input.writer, 'X', "");
        var mock: Mock = .{ .stream_rows = 1, .cancel_during_pull = pull, .cancel_during_validation = !pull };
        var output = try run(&mock, input.written(), .{});
        defer output.deinit();
        const observed = try tags(std.testing.allocator, output.written());
        defer std.testing.allocator.free(observed);
        try std.testing.expectEqual(@as(usize, @intFromBool(pull)), mock.stream_pulls);
        try std.testing.expect(std.mem.endsWith(u8, observed, "CZEZ"));
        try std.testing.expect(std.mem.indexOf(u8, output.written(), "57014") != null);
    }
}

test "stream handoff preserves cancellation and retained portal authority" {
    for ([_]bool{ true, false }) |extended| {
        for ([_]bool{ true, false }) |cancel| {
            var input = std.Io.Writer.Allocating.init(std.testing.allocator);
            defer input.deinit();
            try startup(&input.writer);
            if (extended) {
                try parse(&input.writer, "q", "SELECT n FROM t", false);
                try bind(&input.writer, "p", "q", null);
                try execute(&input.writer, "p", 0);
                try frame(&input.writer, 'S', "");
            } else try frame(&input.writer, 'Q', "SELECT n FROM t\x00");
            try frame(&input.writer, 'X', "");
            var mock: Mock = .{ .stream_rows = 1, .cancel_during_open = cancel, .stream_without_detach = !cancel };
            var output = try run(&mock, input.written(), .{});
            defer output.deinit();
            try std.testing.expectEqual(@as(usize, if (extended or cancel) 0 else 1), mock.stream_pulls);
            try std.testing.expectEqual(@as(usize, 1), mock.stream_closes);
            if (cancel) try std.testing.expect(std.mem.indexOf(u8, output.written(), "57014") != null);
        }
    }
}

test "repeated Execute checks cancellation after validating an exhausted portal" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try parse(&input.writer, "q", "SELECT n FROM t", false);
    try bind(&input.writer, "p", "q", null);
    try execute(&input.writer, "p", 0);
    try execute(&input.writer, "p", 0);
    try frame(&input.writer, 'S', "");
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .stream_rows = 1, .cancel_during_validation = true };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    try std.testing.expectEqual(@as(usize, 1), mock.stream_validations);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "57014") != null);
}

test "pgwire portal closes a non-detachable SELECT barred from SQL cursors" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try parse(&input.writer, "q", "SELECT 1", false);
    try bind(&input.writer, "p", "q", null);
    try execute(&input.writer, "p", 1);
    try execute(&input.writer, "p", 1);
    try execute(&input.writer, "p", 1);
    try frame(&input.writer, 'S', "");
    try frame(&input.writer, 'Q', "DECLARE held CURSOR WITH HOLD FOR SELECT 1\x00");
    try frame(&input.writer, 'X', "");

    var mock: Mock = .{
        .guarded_select_stream = true,
        .stream_rows = 2,
        .stream_without_detach = true,
        .cursor_readable = false,
    };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    const messages = try tags(std.testing.allocator, output.written());
    defer std.testing.allocator.free(messages);
    try std.testing.expectEqual(@as(usize, 2), std.mem.count(u8, messages, "D"));
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, messages, "s"));
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, messages, "E"));
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "42601") != null);
    try std.testing.expectEqual(@as(usize, 2), mock.stream_pulls);
    try std.testing.expectEqual(@as(usize, 1), mock.stream_closes);
    try std.testing.expectEqual(@as(usize, 0), mock.stream_detaches);
}

test "Describe Portal accepts cancellation during retained-reader validation" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try parse(&input.writer, "q", "SELECT n FROM t", false);
    try bind(&input.writer, "p", "q", null);
    try execute(&input.writer, "p", 1);
    try frame(&input.writer, 'D', "Pp\x00");
    try frame(&input.writer, 'S', "");
    try frame(&input.writer, 'X', "");
    var mock = Mock{ .stream_rows = 2, .cancel_during_validation = true };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    try std.testing.expectEqual(@as(usize, 1), mock.stream_validations);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "57014") != null);
}

test "Describe validates native portal authority after suspension and exhaustion" {
    for ([_]usize{ 1, 2 }) |rows| {
        var input = std.Io.Writer.Allocating.init(std.testing.allocator);
        defer input.deinit();
        try startup(&input.writer);
        try parse(&input.writer, "q", "SELECT n FROM t", false);
        try bind(&input.writer, "p", "q", null);
        try execute(&input.writer, "p", 1);
        try frame(&input.writer, 'D', "Pp\x00");
        try frame(&input.writer, 'S', "");
        try frame(&input.writer, 'X', "");
        var mock: Mock = .{ .stream_rows = rows, .deny_stream_validation = true };
        var output = try run(&mock, input.written(), .{});
        defer output.deinit();
        const observed = try tags(std.testing.allocator, output.written());
        defer std.testing.allocator.free(observed);
        try std.testing.expectEqual(@as(usize, 0), std.mem.count(u8, observed, "T"));
        try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, observed, "D"));
        try std.testing.expectEqual(@as(usize, 1), mock.stream_validations);
        try std.testing.expect(std.mem.indexOf(u8, output.written(), "42501") != null);
    }
}

test "pgwire suspended materialized SELECT rechecks authority before sending more rows" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try parse(&input.writer, "q", "SELECT j FROM t", false);
    try bind(&input.writer, "p", "q", null);
    try execute(&input.writer, "p", 1);
    try execute(&input.writer, "p", 1);
    try frame(&input.writer, 'S', "");
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .json_null_results = true, .revoke_on_buffered_resume = true };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    var cursor: protocol.Cursor = .{ .bytes = output.written() };
    var rows: usize = 0;
    var denied = false;
    while (cursor.offset < cursor.bytes.len) {
        const tag = try cursor.int(u8);
        const length = try cursor.int(u32);
        const payload = try cursor.take(length - 4);
        if (tag == 'D') rows += 1;
        if (tag == 'E') denied = std.mem.indexOf(u8, payload, "42501") != null;
    }
    try std.testing.expectEqual(@as(usize, 1), rows);
    try std.testing.expect(denied);
    try std.testing.expectEqual(@as(usize, 1), mock.executions);
}

test "pgwire distinguishes JSON null from SQL NULL in text and binary suspended portals" {
    for ([_]bool{ false, true }) |binary| {
        var input = std.Io.Writer.Allocating.init(std.testing.allocator);
        defer input.deinit();
        try startup(&input.writer);
        if (binary) {
            try parse(&input.writer, "q", "SELECT j FROM t", false);
            try bind(&input.writer, "p", "q", null);
            try execute(&input.writer, "p", 1);
            try execute(&input.writer, "p", 1);
            try frame(&input.writer, 'S', "");
        } else try frame(&input.writer, 'Q', "SELECT j FROM t\x00");
        try frame(&input.writer, 'X', "");
        var mock: Mock = .{ .json_null_results = true };
        var output = try run(&mock, input.written(), .{});
        defer output.deinit();
        var cursor: protocol.Cursor = .{ .bytes = output.written() };
        var row_index: usize = 0;
        while (cursor.offset < cursor.bytes.len) {
            const tag = try cursor.int(u8);
            const length = try cursor.int(u32);
            const payload = try cursor.take(length - 4);
            try std.testing.expect(tag != 'E');
            if (tag != 'D') continue;
            var row: protocol.Cursor = .{ .bytes = payload };
            try std.testing.expectEqual(@as(u16, 1), try row.int(u16));
            const cell_length = try row.int(i32);
            if (row_index == 0) {
                try std.testing.expectEqual(@as(i32, if (binary) 5 else 4), cell_length);
                if (binary) try std.testing.expectEqual(@as(u8, 1), try row.int(u8));
                try std.testing.expectEqualStrings("null", try row.take(4));
            } else try std.testing.expectEqual(@as(i32, -1), cell_length);
            try row.finish();
            row_index += 1;
        }
        try std.testing.expectEqual(@as(usize, 2), row_index);
        try std.testing.expectEqual(@as(usize, 1), mock.executions);
    }
}

test "pgwire preserves unknown transaction receipt and never replays queued execute" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try parse(&input.writer, "q", "UPDATE t SET n = 1", false);
    try bind(&input.writer, "p", "q", null);
    try execute(&input.writer, "p", 0);
    try execute(&input.writer, "p", 0);
    try frame(&input.writer, 'S', "");
    try frame(&input.writer, 'X', "");
    var mock = Mock{ .unknown_outcome = true };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    try std.testing.expectEqual(@as(usize, 1), mock.executions);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "40003") != null);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "\"transaction_id\":\"0123456789abcdef0123456789abcdef\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "\"retryable\":false") != null);
}

test "pgwire committed outcomes retain native owner until portal cleanup and emit receipt notice" {
    for ([_]backend.MutationOutcome{ .committed, .committed_pending, .committed_repair_required, .committed_graph_metric_materialization_rejected }) |outcome| {
        var input = std.Io.Writer.Allocating.init(std.testing.allocator);
        defer input.deinit();
        try startup(&input.writer);
        try parse(&input.writer, "q", "UPDATE t SET n = 1", false);
        try bind(&input.writer, "p", "q", null);
        try execute(&input.writer, "p", 1);
        try execute(&input.writer, "p", 1);
        try frame(&input.writer, 'C', "Pp\x00");
        try frame(&input.writer, 'S', "");
        try frame(&input.writer, 'X', "");
        var mock = Mock{ .mutation_outcome = outcome, .owned_results = true };
        var output = try run(&mock, input.written(), .{});
        defer output.deinit();
        try std.testing.expectEqual(@as(usize, 1), mock.executions);
        try std.testing.expectEqual(@as(usize, 1), mock.result_releases);
        const observed = try tags(std.testing.allocator, output.written());
        defer std.testing.allocator.free(observed);
        try std.testing.expect(std.mem.indexOfScalar(u8, observed, 'E') == null);
        try std.testing.expect(std.mem.endsWith(u8, observed, "DsDNC3Z"));
        try std.testing.expect(std.mem.indexOf(u8, output.written(), @tagName(outcome)) != null);
        try std.testing.expectEqual(outcome != .committed_pending and outcome != .committed_repair_required, mock.completion_safe_after_run);
    }
}

test "pgwire pending DDL returns error receipt without successful command completion" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try frame(&input.writer, 'Q', "CREATE UNIQUE INDEX i ON t (id)\x00");
    try frame(&input.writer, 'X', "");
    var mock = Mock{ .ddl_pending = true };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    try std.testing.expect(!mock.completion_safe_after_run);
    const observed = try tags(std.testing.allocator, output.written());
    defer std.testing.allocator.free(observed);
    try std.testing.expect(std.mem.indexOfScalar(u8, observed, 'E') != null);
    try std.testing.expect(std.mem.indexOfScalar(u8, observed, 'C') == null);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "55000") != null);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "\"schema_version\":8") != null);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "do not replay") != null);
}

test "pgwire pending managed CREATE returns an exact retry receipt" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try frame(&input.writer, 'Q', "CREATE TABLE records (notes bytea NOT NULL)\x00");
    try frame(&input.writer, 'X', "");
    const receipt = "{\"state\":\"pending\",\"table_id\":\"19\",\"idempotency_key\":\"04040404040404040404040404040404\"}";
    var mock: Mock = .{ .result_override = .{
        .command_tag = "DDL PENDING",
        .mutation_outcome = .committed_pending,
        .ddl_receipt_json = receipt,
        .resumable_managed_create = true,
    } };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    const observed = try tags(std.testing.allocator, output.written());
    defer std.testing.allocator.free(observed);
    try std.testing.expect(mock.completion_safe_after_run);
    try std.testing.expect(std.mem.indexOfScalar(u8, observed, 'E') != null);
    try std.testing.expect(std.mem.indexOfScalar(u8, observed, 'C') == null);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "55000") != null);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "repeat the exact CREATE TABLE") != null);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), receipt) != null);
}

test "pgwire original prepared DDL defers execution and preserves pending receipt" {
    const cases = [_]struct { prepare: []const u8, execute_command: []const u8, statement: []const u8 }{
        .{ .prepare = "PREPARE truncate_usage_plan AS TRUNCATE usage_records\x00", .execute_command = "EXECUTE truncate_usage_plan\x00", .statement = "TRUNCATE usage_records" }, // sql-0003
        .{ .prepare = "PREPARE create_usage_plan AS CREATE TABLE prepared_usage_records (id uuid)\x00", .execute_command = "EXECUTE create_usage_plan\x00", .statement = "CREATE TABLE prepared_usage_records (id uuid)" }, // sql-0004
    };
    for (cases) |case| {
        var input = std.Io.Writer.Allocating.init(std.testing.allocator);
        defer input.deinit();
        try startup(&input.writer);
        try frame(&input.writer, 'Q', case.prepare);
        try frame(&input.writer, 'Q', case.execute_command);
        try frame(&input.writer, 'X', "");
        var mock = Mock{ .ddl_pending = true, .expected_execute_statement = case.statement };
        var output = try run(&mock, input.written(), .{});
        defer output.deinit();
        try std.testing.expectEqual(@as(usize, 2), mock.describes);
        try std.testing.expectEqual(@as(usize, 1), mock.executions);
        const observed = try tags(std.testing.allocator, output.written());
        defer std.testing.allocator.free(observed);
        try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, observed, "C"));
        try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, observed, "E"));
        try std.testing.expect(std.mem.indexOf(u8, output.written(), "PREPARE\x00") != null);
        try std.testing.expect(std.mem.indexOf(u8, output.written(), "55000") != null);
        try std.testing.expect(std.mem.indexOf(u8, output.written(), "\"schema_version\":8") != null);
    }
}

test "pgwire unknown DDL admission never claims a committed declaration" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try frame(&input.writer, 'Q', "TRUNCATE TABLE t\x00");
    try frame(&input.writer, 'X', "");
    var mock = Mock{ .ddl_unknown = true };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    const observed = try tags(std.testing.allocator, output.written());
    defer std.testing.allocator.free(observed);
    try std.testing.expect(std.mem.indexOfScalar(u8, observed, 'E') != null);
    try std.testing.expect(std.mem.indexOfScalar(u8, observed, 'C') == null);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "40003") != null);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "committed") == null);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "job-1") != null);
}

test "pgwire emits both admission and activation receipts for table DDL" {
    const admission = "{\"recovery_token\":\"admission\"}";
    const activation = "{\"table_id\":\"activation\"}";
    for ([_]?backend.MutationOutcome{ .committed, .committed_pending, null }) |outcome| {
        const pending = outcome != .committed;
        var input = std.Io.Writer.Allocating.init(std.testing.allocator);
        defer input.deinit();
        try startup(&input.writer);
        try frame(&input.writer, 'Q', "CREATE TABLE docs (id bigint primary key)\x00");
        try frame(&input.writer, 'X', "");
        var mock: Mock = .{ .result_override = .{
            .command_tag = if (pending) "DDL PENDING" else "CREATE TABLE",
            .mutation_outcome = outcome,
            .catalog_receipt_json = admission,
            .ddl_receipt_json = activation,
        } };
        var output = try run(&mock, input.written(), .{});
        defer output.deinit();
        const observed = try tags(std.testing.allocator, output.written());
        defer std.testing.allocator.free(observed);
        try std.testing.expectEqual(@as(usize, if (pending) 0 else 1), std.mem.count(u8, observed, "C"));
        try std.testing.expectEqual(@as(usize, if (pending) 1 else 0), std.mem.count(u8, observed, "E"));
        try std.testing.expectEqual(@as(usize, if (pending) 1 else 2), std.mem.count(u8, observed, "N"));
        const admission_at = std.mem.indexOf(u8, output.written(), admission) orelse return error.TestExpectedEqual;
        const activation_at = std.mem.indexOf(u8, output.written(), activation) orelse return error.TestExpectedEqual;
        try std.testing.expectEqual(outcome == null, activation_at < admission_at);
    }
}

test "pgwire catalog recovery receipt preserves exact identity and never completes uncertain DDL" {
    for ([_]bool{ false, true }) |unknown| {
        var input = std.Io.Writer.Allocating.init(std.testing.allocator);
        defer input.deinit();
        try startup(&input.writer);
        try frame(&input.writer, 'Q', "CREATE SEQUENCE counter\x00");
        try frame(&input.writer, 'X', "");
        var mock: Mock = .{ .result_override = .{
            .command_tag = if (unknown) "DDL PENDING" else "CREATE SEQUENCE",
            .mutation_outcome = if (unknown) null else .committed,
            .catalog_receipt_json = if (unknown)
                "{\"state\":\"unknown\",\"recovery_token\":\"retained-operation\"}"
            else
                "{\"state\":\"committed\",\"recovery_token\":\"retained-operation\",\"object_id\":\"18446744073709551615\"}",
        } };
        var output = try run(&mock, input.written(), .{});
        defer output.deinit();
        const observed = try tags(std.testing.allocator, output.written());
        defer std.testing.allocator.free(observed);
        try std.testing.expect(std.mem.indexOf(u8, output.written(), "retained-operation") != null);
        try std.testing.expectEqual(@as(usize, if (unknown) 0 else 1), std.mem.count(u8, observed, "C"));
        try std.testing.expectEqual(@as(usize, if (unknown) 1 else 0), std.mem.count(u8, observed, "E"));
        if (unknown) {
            try std.testing.expect(std.mem.indexOf(u8, output.written(), "40003") != null);
            try std.testing.expect(std.mem.indexOf(u8, output.written(), "committed") == null);
        } else try std.testing.expect(std.mem.indexOf(u8, output.written(), "18446744073709551615") != null);
    }
}

test "pgwire catalog recovery receipt drains extended execution until Sync without replay" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try parse(&input.writer, "ddl", "CREATE SEQUENCE counter", false);
    try bind(&input.writer, "ddl_portal", "ddl", null);
    try execute(&input.writer, "ddl_portal", 0);
    try execute(&input.writer, "ddl_portal", 0);
    try frame(&input.writer, 'S', "");
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .result_override = .{ .command_tag = "DDL PENDING", .catalog_receipt_json = "{\"state\":\"unknown\",\"recovery_token\":\"retained-operation\"}" } };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    const observed = try tags(std.testing.allocator, output.written());
    defer std.testing.allocator.free(observed);
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, observed, "E"));
    try std.testing.expectEqual(@as(usize, 0), std.mem.count(u8, observed, "C"));
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "40003") != null);
    try std.testing.expectEqual(@as(usize, 1), mock.result_override_executions);
}

test "pgwire unknown DDL admission drains extended execution until Sync without replay" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try parse(&input.writer, "ddl", "TRUNCATE TABLE t", false);
    try bind(&input.writer, "ddl_portal", "ddl", null);
    try execute(&input.writer, "ddl_portal", 0);
    try execute(&input.writer, "ddl_portal", 0);
    try frame(&input.writer, 'S', "");
    try frame(&input.writer, 'X', "");
    var mock = Mock{ .ddl_unknown = true };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    const observed = try tags(std.testing.allocator, output.written());
    defer std.testing.allocator.free(observed);
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, observed, "E"));
    try std.testing.expectEqual(@as(usize, 0), std.mem.count(u8, observed, "C"));
    try std.testing.expectEqual(@as(usize, 1), mock.executions);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "40003") != null);
}

test "pgwire new prepared executions follow search path and restore transactional settings" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try frame(&input.writer, 'Q', "SET search_path = analytics\x00");
    try frame(&input.writer, 'Q', "PREPARE pinned AS SELECT n FROM t\x00");
    try parse(&input.writer, "wire_pinned", "SELECT n FROM t", false);
    try frame(&input.writer, 'Q', "SET search_path = public\x00");
    try frame(&input.writer, 'Q', "EXECUTE pinned\x00");
    try bind(&input.writer, "wire_portal", "wire_pinned", null);
    try execute(&input.writer, "wire_portal", 0);
    for ([_][]const u8{
        "BEGIN\x00",           "SET LOCAL search_path = analytics\x00", "SELECT n FROM t\x00",
        "SAVEPOINT point\x00", "SET search_path = tenant\x00",          "ROLLBACK TO point\x00",
        "SELECT n FROM t\x00", "COMMIT\x00",                            "SELECT n FROM t\x00",
        "BEGIN\x00",           "SET search_path = analytics\x00",       "ROLLBACK\x00",
        "SELECT n FROM t\x00", "SHOW search_path\x00",                  "RESET search_path\x00",
    }) |statement| try frame(&input.writer, 'Q', statement);
    try parse(&input.writer, "show_path", "SHOW search_path", false);
    try bind(&input.writer, "show_path_portal", "show_path", null);
    try execute(&input.writer, "show_path_portal", 0);
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{};
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    const observed = try tags(std.testing.allocator, output.written());
    defer std.testing.allocator.free(observed);
    try std.testing.expect(std.mem.indexOfScalar(u8, observed, 'E') == null);
    const expected = [_][]const u8{ "public", "public", "analytics", "analytics", "public", "public" };
    try std.testing.expectEqual(expected.len, mock.namespace_count);
    for (expected, 0..) |value, index| try std.testing.expectEqualStrings(value, mock.namespace_log[index].slice());
    try std.testing.expect(mock.saw_distinct_owner_namespace);
    try std.testing.expectEqual(@as(usize, 6), mock.namespace_checks);
}

test "pgwire ordered search path follows SET SESSION and SET LOCAL savepoint scope" {
    // sql-0038, sql-0040: the exact public commands must retain both entries,
    // and local scope must be restored by savepoint rollback and COMMIT.
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    for ([_][]const u8{
        "SET SESSION search_path TO tenant_schema, public;\x00",
        "SELECT n FROM t\x00",
        "BEGIN\x00",
        "SET LOCAL search_path TO public;\x00",
        "SELECT n FROM t\x00",
        "SAVEPOINT sp\x00",
        "SET LOCAL search_path TO tenant_schema, public;\x00",
        "SELECT n FROM t\x00",
        "ROLLBACK TO sp\x00",
        "SELECT n FROM t\x00",
        "COMMIT\x00",
        "SELECT n FROM t\x00",
        "SET search_path TO forbidden, public\x00",
        "SELECT n FROM t\x00",
        "SHOW search_path\x00",
    }) |statement| try frame(&input.writer, 'Q', statement);
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{};
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    const observed = try tags(std.testing.allocator, output.written());
    defer std.testing.allocator.free(observed);
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, observed, "E"));
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "42501") != null);
    const expected = [_][]const u8{ "tenant_schema", "public", "tenant_schema", "public", "tenant_schema", "tenant_schema" };
    try std.testing.expectEqual(expected.len, mock.namespace_count);
    for (expected, 0..) |value, index| try std.testing.expectEqualStrings(value, mock.namespace_log[index].slice());
    try std.testing.expectEqual(@as(u8, 2), mock.path_log[0].?.len);
    try std.testing.expectEqualStrings("public", mock.path_log[0].?.entries[1].slice());
    try std.testing.expectEqual(@as(u8, 1), mock.path_log[1].?.len);
    try std.testing.expectEqual(@as(u8, 2), mock.path_log[2].?.len);
    try std.testing.expectEqual(@as(usize, 6), mock.namespace_checks);
}

test "pgwire new bindings use current ordered search path and a bound portal retains it" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try frame(&input.writer, 'Q', "SET SESSION search_path TO tenant_schema, public\x00");
    try frame(&input.writer, 'Q', "PREPARE pinned AS SELECT n FROM t\x00");
    try parse(&input.writer, "wire_pinned", "SELECT n FROM t", false);
    try frame(&input.writer, 'Q', "SET search_path TO public\x00");
    try frame(&input.writer, 'Q', "EXECUTE pinned\x00");
    try frame(&input.writer, 'Q', "BEGIN\x00");
    try bind(&input.writer, "portal", "wire_pinned", null);
    try frame(&input.writer, 'Q', "SET search_path TO tenant_schema, public\x00");
    try execute(&input.writer, "portal", 0);
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{};
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    const observed = try tags(std.testing.allocator, output.written());
    defer std.testing.allocator.free(observed);
    try std.testing.expect(std.mem.indexOfScalar(u8, observed, 'E') == null);
    try std.testing.expectEqual(@as(usize, 2), mock.namespace_count);
    for ([_]usize{ 0, mock.namespace_count - 1 }) |i| {
        const path = mock.path_log[i];
        try std.testing.expectEqual(@as(u8, 1), path.?.len);
        try std.testing.expectEqualStrings("public", path.?.entries[0].slice());
    }
}

test "pgwire held cursor keeps declaration namespace after mutable search path changes" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    for ([_][]const u8{ "SET search_path = analytics\x00", "BEGIN\x00", "DECLARE rows SCROLL CURSOR WITH HOLD FOR SELECT n FROM t\x00", "COMMIT\x00", "SET search_path = public\x00", "FETCH NEXT FROM rows\x00" }) |statement| try frame(&input.writer, 'Q', statement);
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .stream_rows = 2, .expected_cursor_namespace = "analytics" };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    const observed = try tags(std.testing.allocator, output.written());
    defer std.testing.allocator.free(observed);
    try std.testing.expectEqual(@as(usize, 0), std.mem.count(u8, observed, "E"));
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, observed, "D"));
    try std.testing.expect(mock.stream_validations != 0);
}

test "pgwire denied namespace setting fails native transaction and rollback restores scope" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    for ([_][]const u8{ "BEGIN\x00", "SET LOCAL search_path = forbidden\x00", "SHOW search_path\x00", "ROLLBACK\x00", "SELECT n FROM t\x00" }) |statement| try frame(&input.writer, 'Q', statement);
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{};
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    const observed = try tags(std.testing.allocator, output.written());
    defer std.testing.allocator.free(observed);
    try std.testing.expectEqual(@as(usize, 2), std.mem.count(u8, observed, "E"));
    try std.testing.expectEqual(@as(usize, 1), mock.failed_transactions);
    try std.testing.expectEqual(@as(usize, 1), mock.namespace_count);
    try std.testing.expectEqualStrings("public", mock.namespace_log[0].slice());
}

test "pgwire simple query releases native result owner exactly once" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try frame(&input.writer, 'Q', "SELECT 1\x00");
    try frame(&input.writer, 'X', "");
    var mock = Mock{ .owned_results = true };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    try std.testing.expectEqual(@as(usize, 1), mock.result_releases);
}

test "pgwire SQL execute streams typed parameters without eager result cap" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try frame(&input.writer, 'Q', "PREPARE q(bigint) AS SELECT $1\x00");
    try frame(&input.writer, 'Q', "EXECUTE q(17)\x00");
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .stream_rows = 7 };
    var output = try run(&mock, input.written(), .{ .result_rows = 2 });
    defer output.deinit();
    try std.testing.expectEqual(@as(usize, 0), mock.executions);
    try std.testing.expectEqual(@as(usize, 7), mock.stream_offset);
    try std.testing.expectEqual(@as(usize, 1), mock.stream_closes);
    try std.testing.expect(mock.saw_binding_guard);
    try std.testing.expectEqual(@as(i64, 17), mock.seen_parameter.?);
}

test "pgwire SQL prepare execute deallocate share connection ownership with wire statements" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try frame(&input.writer, 'Q', "PREPARE Mixed(bigint) AS SELECT $1\x00");
    try frame(&input.writer, 'Q', "PREPARE mixed AS SELECT $1\x00");
    try frame(&input.writer, 'Q', "COMMIT\x00");
    try frame(&input.writer, 'Q', "EXECUTE MIXED(9007199254740993)\x00");
    try frame(&input.writer, 'Q', "DEALLOCATE PREPARE mixed\x00");
    try frame(&input.writer, 'Q', "EXECUTE mixed(1)\x00");
    try parse(&input.writer, "wire", "SELECT $1", true);
    try frame(&input.writer, 'Q', "EXECUTE wire(7)\x00");
    try frame(&input.writer, 'Q', "DEALLOCATE ALL\x00");
    try frame(&input.writer, 'Q', "EXECUTE wire(8)\x00");
    try frame(&input.writer, 'X', "");
    var mock = Mock{};
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    try std.testing.expectEqual(@as(usize, 4), mock.describes);
    try std.testing.expectEqual(@as(usize, 3), mock.executions);
    try std.testing.expect(mock.saw_statement_unchanged);
    try std.testing.expect(mock.saw_binding_guard);
    try std.testing.expectEqual(@as(i64, 7), mock.seen_parameter.?);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "42P05") != null);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "26000") != null);
    try std.testing.expectEqual(@as(usize, 1), mock.disconnects);
}

test "pgwire original prepared read executes text and deallocates connection state" {
    // sql-0001, sql-0034, sql-0035, sql-0036: exact original statements.
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try frame(&input.writer, 'Q', "PREPARE usage_plan(text) AS SELECT id FROM usage_records WHERE status = $1\x00");
    try frame(&input.writer, 'Q', "EXECUTE usage_plan('open')\x00");
    try frame(&input.writer, 'Q', "DEALLOCATE usage_plan\x00");
    try frame(&input.writer, 'Q', "EXECUTE usage_plan('open')\x00");
    try frame(&input.writer, 'Q', "PREPARE usage_plan(text) AS SELECT id FROM usage_records WHERE status = $1\x00");
    try frame(&input.writer, 'Q', "DEALLOCATE ALL\x00");
    try frame(&input.writer, 'Q', "EXECUTE usage_plan('open')\x00");
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .expected_text_parameter = "open" };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    try std.testing.expect(mock.saw_text_parameter);
    try std.testing.expectEqual(@as(usize, 1), mock.executions);
    try std.testing.expectEqual(@as(usize, 2), std.mem.count(u8, output.written(), "26000"));
    try std.testing.expectEqual(@as(usize, 1), mock.disconnects);
}

test "pgwire original prepared CTE INSERT defers mutation until execute" {
    // sql-0005: protocol session owns PREPARE; the typed runtime body is tested separately.
    const alloc = std.testing.allocator;
    const corpus = try std.json.parseFromSlice(std.json.Value, alloc, @import("antfly_local_sources").sql_parity_fixtures.inventory, .{});
    defer corpus.deinit();
    const original = for (corpus.value.object.get("entries").?.array.items) |entry| {
        if (std.mem.eql(u8, entry.object.get("id").?.string, "sql-0005")) break entry.object.get("sql").?.string;
    } else return error.TestMissingCorpusCase;
    const separator = std.mem.indexOf(u8, original, " AS ") orelse return error.TestInvalidCorpusCase;
    var input = std.Io.Writer.Allocating.init(alloc);
    defer input.deinit();
    try startup(&input.writer);
    const prepare_command = try std.fmt.allocPrint(alloc, "{s}\x00", .{original});
    defer alloc.free(prepare_command);
    try frame(&input.writer, 'Q', prepare_command);
    try frame(&input.writer, 'Q', "EXECUTE cte_insert_plan\x00");
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .expected_execute_statement = original[separator + " AS ".len ..], .expected_result_tag = "INSERT 0 2" };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    try std.testing.expectEqual(@as(usize, 2), mock.describes);
    try std.testing.expectEqual(@as(usize, 1), mock.executions);
    try std.testing.expect(mock.saw_binding_guard);
    const observed = try tags(alloc, output.written());
    defer alloc.free(observed);
    try std.testing.expectEqual(@as(usize, 2), std.mem.count(u8, observed, "C"));
    try std.testing.expect(std.mem.indexOfScalar(u8, observed, 'E') == null);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "PREPARE\x00") != null);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "INSERT 0 2\x00") != null);
}

test "pgwire original prepared CTE mutations defer UPDATE DELETE and MERGE" {
    const alloc = std.testing.allocator;
    const corpus = try std.json.parseFromSlice(std.json.Value, alloc, @import("antfly_local_sources").sql_parity_fixtures.inventory, .{});
    defer corpus.deinit();
    for ([_]struct { id: []const u8, execute: []const u8, tag: []const u8 }{
        .{ .id = "sql-0006", .execute = "EXECUTE cte_write_plan\x00", .tag = "UPDATE 2" },
        .{ .id = "sql-0007", .execute = "EXECUTE cte_delete_plan\x00", .tag = "DELETE 2" },
        .{ .id = "sql-0008", .execute = "EXECUTE cte_merge_plan\x00", .tag = "MERGE 2" },
    }) |case| {
        const original = for (corpus.value.object.get("entries").?.array.items) |entry| {
            if (std.mem.eql(u8, entry.object.get("id").?.string, case.id)) break entry.object.get("sql").?.string;
        } else return error.TestMissingCorpusCase;
        const separator = std.mem.indexOf(u8, original, " AS ") orelse return error.TestInvalidCorpusCase;
        var input = std.Io.Writer.Allocating.init(alloc);
        defer input.deinit();
        try startup(&input.writer);
        const prepare_command = try std.fmt.allocPrint(alloc, "{s}\x00", .{original});
        defer alloc.free(prepare_command);
        try frame(&input.writer, 'Q', prepare_command);
        try frame(&input.writer, 'Q', case.execute);
        try frame(&input.writer, 'X', "");
        var mock: Mock = .{ .expected_execute_statement = original[separator + " AS ".len ..], .expected_result_tag = case.tag };
        var output = try run(&mock, input.written(), .{});
        defer output.deinit();
        try std.testing.expectEqual(@as(usize, 2), mock.describes);
        try std.testing.expectEqual(@as(usize, 1), mock.executions);
        try std.testing.expect(mock.saw_binding_guard);
        const observed = try tags(alloc, output.written());
        defer alloc.free(observed);
        try std.testing.expectEqual(@as(usize, 2), std.mem.count(u8, observed, "C"));
        try std.testing.expect(std.mem.indexOfScalar(u8, observed, 'E') == null);
        try std.testing.expect(std.mem.indexOf(u8, output.written(), "PREPARE\x00") != null);
        const completion = try std.fmt.allocPrint(alloc, "{s}\x00", .{case.tag});
        defer alloc.free(completion);
        try std.testing.expect(std.mem.indexOf(u8, output.written(), completion) != null);
    }
}

test "pgwire extended typed bind describes without execution and resumes once" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try parse(&input.writer, "q", "SELECT $1", true);
    try frame(&input.writer, 'D', "Sq\x00");
    try bind(&input.writer, "p", "q", 9007199254740993);
    // Portals own their statement/description independently of Close Statement.
    try frame(&input.writer, 'C', "Sq\x00");
    try frame(&input.writer, 'D', "Pp\x00");
    try execute(&input.writer, "p", 1);
    try execute(&input.writer, "p", 1);
    try frame(&input.writer, 'S', "");
    try frame(&input.writer, 'X', "");
    for ([_]bool{ false, true }) |native| {
        var mock: Mock = .{ .native_parameters = native };
        var output = try run(&mock, input.written(), .{});
        defer output.deinit();
        try std.testing.expectEqual(@as(usize, 5), mock.describes);
        try std.testing.expectEqual(@as(usize, 1), mock.executions);
        try std.testing.expect(mock.saw_statement_unchanged);
        try std.testing.expect(mock.saw_binding_guard);
        try std.testing.expectEqual(@as(i64, 9007199254740993), mock.seen_parameter.?);
        const observed_tags = try tags(std.testing.allocator, output.written());
        defer std.testing.allocator.free(observed_tags);
        try std.testing.expect(std.mem.endsWith(u8, observed_tags, "1tT23TDsDCZ"));
        try std.testing.expectEqual(@as(usize, 1), mock.releases);
        try std.testing.expectEqual(@as(usize, 1), mock.disconnects);
    }
}

test "pgwire failed extended pipeline ignores queued execute until sync" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try execute(&input.writer, "missing", 0);
    try frame(&input.writer, 'Q', "SELECT must_not_run\x00");
    try frame(&input.writer, 'H', "");
    try frame(&input.writer, 'S', "");
    try frame(&input.writer, 'Q', "SELECT 1\x00");
    try frame(&input.writer, 'X', "");
    var mock = Mock{};
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    try std.testing.expectEqual(@as(usize, 1), mock.executions);
    const observed_tags = try tags(std.testing.allocator, output.written());
    defer std.testing.allocator.free(observed_tags);
    try std.testing.expect(std.mem.endsWith(u8, observed_tags, "EZTDDCZ"));
}

test "pgwire authentication fails before resolution and execution" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try parse(&input.writer, "q", "SELECT secret", false);
    try frame(&input.writer, 'Q', "SELECT secret\x00");
    var mock = Mock{ .fail_auth = true };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    try std.testing.expectEqual(@as(usize, 0), mock.describes);
    try std.testing.expectEqual(@as(usize, 0), mock.executions);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "28P01") != null);
}

test "pgwire prepared bound rejects growth and unnamed replacement reclaims" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try parse(&input.writer, "", "SELECT 1", false);
    try parse(&input.writer, "", "SELECT 2", false);
    try parse(&input.writer, "overflow", "SELECT 3", false);
    try frame(&input.writer, 'S', "");
    try frame(&input.writer, 'X', "");
    var mock = Mock{};
    var output = try run(&mock, input.written(), .{ .prepared_statements = 1 });
    defer output.deinit();
    try std.testing.expectEqual(@as(usize, 2), mock.describes);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "54000") != null);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "Prepared statement limit reached") != null);
}

test "pgwire prepared bound shares slots between Parse and SQL until deallocation" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try parse(&input.writer, "held", "SELECT 1", false);
    try frame(&input.writer, 'S', "");
    try frame(&input.writer, 'Q', "PREPARE second AS SELECT 2\x00");
    try frame(&input.writer, 'Q', "DEALLOCATE held\x00");
    try frame(&input.writer, 'Q', "PREPARE second AS SELECT 2\x00");
    try frame(&input.writer, 'Q', "EXECUTE second\x00");
    try frame(&input.writer, 'X', "");
    var mock = Mock{};
    var output = try run(&mock, input.written(), .{ .prepared_statements = 1 });
    defer output.deinit();
    try std.testing.expectEqual(@as(usize, 1), mock.executions);
    try std.testing.expectEqual(1, std.mem.count(u8, output.written(), "54000"));
    try std.testing.expectEqual(1, std.mem.count(u8, output.written(), "Prepared statement limit reached"));
}

test "pgwire malformed framing is bounded before payload allocation" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try input.writer.writeInt(u32, std.math.maxInt(u32), .big);
    var mock = Mock{};
    try std.testing.expectError(error.ProtocolViolation, run(&mock, input.written(), .{}));
}

fn allocationFailureTranscript(alloc: std.mem.Allocator, input: []const u8) !void {
    var mock = Mock{};
    var reader = std.Io.Reader.fixed(input);
    var buffer: [65536]u8 = undefined;
    var writer = std.Io.Writer.fixed(&buffer);
    var session = protocol.Session{ .alloc = alloc, .io = std.testing.io, .source = mock.source(), .reader = &reader, .writer = &writer };
    defer session.deinit();
    try session.run();
    // A recoverable allocation failure is reported on the wire. Surface it
    // to the injector so it can continue checking later allocation sites.
    if (std.mem.indexOf(u8, writer.buffered(), "C53200\x00") != null) return error.OutOfMemory;
}

test "pgwire allocation failures release prepared portal and result owners" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try parse(&input.writer, "q", "SELECT $1", true);
    try bind(&input.writer, "p", "q", 9007199254740993);
    try frame(&input.writer, 'D', "Pp\x00");
    try execute(&input.writer, "p", 1);
    try execute(&input.writer, "p", 1);
    try frame(&input.writer, 'C', "Pp\x00");
    try frame(&input.writer, 'C', "Sq\x00");
    try frame(&input.writer, 'S', "");
    try frame(&input.writer, 'X', "");
    try std.testing.checkAllAllocationFailures(std.testing.allocator, allocationFailureTranscript, .{input.written()});
}

test "pgwire startup read retry preserves cancellation deadline and unknown outcomes" {
    var canceled: std.atomic.Value(bool) = .init(false);
    var request: backend.Request = .{
        .statement = "",
        .io = std.testing.io,
        .limit = 1,
        .parameter_types = &.{},
        .deadline = .{ .raw = std.Io.Clock.awake.now(std.testing.io), .clock = .awake },
        .cancel_requested = &canceled,
    };
    try std.testing.expectError(error.QueryCanceled, request.waitForCatalogReadRetry(error.QuorumUnavailable, 0));
    request.deadline.raw.nanoseconds += std.time.ns_per_min;
    canceled.store(true, .release);
    try std.testing.expectError(error.QueryCanceled, request.waitForCatalogReadRetry(error.MetadataSnapshotHeadMismatch, 0));
    try std.testing.expectError(error.SqlMutationOutcomeUnknown, request.waitForCatalogReadRetry(error.SessionWriteOutcomeUnknown, 0));
    try std.testing.expectError(error.Forbidden, request.waitForCatalogReadRetry(error.Forbidden, 0));
}

test "pgwire startup retries only the login settings read before connection enrollment" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{
        .track_sql_connection_start = true,
        .setting_load_error = error.MetadataSnapshotUnavailable,
        .setting_load_error_once = true,
    };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    try std.testing.expectEqual(@as(usize, 1), mock.authentications);
    try std.testing.expectEqual(@as(usize, 2), mock.setting_snapshots);
    try std.testing.expectEqual(@as(usize, 1), mock.sql_connection_starts);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "53300") == null);
}

test "pgwire startup separates catalog read refusals from uncertain connection enrollment" {
    for ([_]struct { settings: ?anyerror = null, enrollment: ?anyerror = null, expected: anyerror, code: []const u8, retryable: bool }{
        .{ .settings = error.MetadataSnapshotUnavailable, .expected = error.SqlStatementReadUnavailable, .code = "53300", .retryable = true },
        .{ .settings = error.QuorumUnavailable, .expected = error.SqlStatementReadUnavailable, .code = "53300", .retryable = true },
        .{ .settings = error.SessionWriteOutcomeUnknown, .expected = error.SqlMutationOutcomeUnknown, .code = "40003", .retryable = false },
        .{ .settings = error.Forbidden, .expected = error.Forbidden, .code = "42501", .retryable = false },
        .{ .enrollment = error.QuorumUnavailable, .expected = error.QuorumUnavailable, .code = "57P03", .retryable = true },
        .{ .enrollment = error.SessionWriteNotLeaderBeforeProposal, .expected = error.SqlCommandAdmissionUnavailable, .code = "53300", .retryable = true },
        .{ .enrollment = error.SqlCommandAdmissionUnavailable, .expected = error.SqlCommandAdmissionUnavailable, .code = "53300", .retryable = true },
        .{ .enrollment = error.SessionWriteOutcomeUnknown, .expected = error.SqlMutationOutcomeUnknown, .code = "40003", .retryable = false },
        .{ .enrollment = error.MetadataMutationOutcomeUnknown, .expected = error.SqlMutationOutcomeUnknown, .code = "40003", .retryable = false },
        .{ .enrollment = error.SqlMutationOutcomeUnknown, .expected = error.SqlMutationOutcomeUnknown, .code = "40003", .retryable = false },
    }) |case| {
        var input: std.Io.Writer.Allocating = .init(std.testing.allocator);
        defer input.deinit();
        try startup(&input.writer);
        var reader = std.Io.Reader.fixed(input.written());
        var output: std.Io.Writer.Allocating = .init(std.testing.allocator);
        defer output.deinit();
        var mock: Mock = .{ .track_sql_connection_start = true, .setting_load_error = case.settings, .bare_connection_start_error = case.enrollment };
        var session: protocol.Session = .{ .alloc = std.testing.allocator, .io = std.testing.io, .source = mock.source(), .reader = &reader, .writer = &output.writer };
        defer session.deinit();
        try std.testing.expectError(case.expected, session.run());
        try std.testing.expectEqual(@as(usize, 1), mock.authentications);
        try std.testing.expectEqual(@as(usize, if (case.expected == error.SqlStatementReadUnavailable) 3 else 1), mock.setting_snapshots);
        try std.testing.expectEqual(@as(usize, @intFromBool(case.enrollment != null)), mock.sql_connection_starts);
        try std.testing.expectEqual(case.expected == error.SqlMutationOutcomeUnknown, session.completion.unknown);
        try std.testing.expect(std.mem.indexOf(u8, output.written(), case.code) != null);
        try std.testing.expectEqual(case.retryable, std.mem.indexOf(u8, output.written(), "\"retryable\":true") != null);
        if (case.expected == error.SqlMutationOutcomeUnknown) {
            try std.testing.expect(std.mem.indexOf(u8, output.written(), "MThe connection enrollment outcome is unknown.\x00D{\"retryable\":false}") != null);
            try std.testing.expect(std.mem.indexOf(u8, output.written(), "transaction receipt") == null);
        }
        try std.testing.expect(std.mem.indexOf(u8, output.written(), "XX000") == null);
    }
}

test "pgwire startup rejects unchecked options before authentication" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    const body = "user\x00tester\x00options\x00-c search_path=secret\x00\x00";
    try input.writer.writeInt(u32, @intCast(body.len + 8), .big);
    try input.writer.writeInt(u32, 196608, .big);
    try input.writer.writeAll(body);
    var mock = Mock{};
    try std.testing.expectError(error.UnsupportedStartupOption, run(&mock, input.written(), .{}));
    try std.testing.expectEqual(@as(usize, 0), mock.authentications);
}

test "pgwire listener validates protected transport before accepting connections" {
    const server = @import("server.zig");
    var mock = Mock{};
    try std.testing.expectError(error.PgwireRequiresProtectedTransport, server.start(std.testing.allocator, .{ .io = std.testing.io, .backend = mock.source(), .bind_host = "0.0.0.0", .bind_port = 0 }));
}

fn clientStartup(stream: std.Io.net.Stream, reader: *std.Io.Reader) !struct { pid: i32, key: i32 } {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    var writer = stream.writer(std.testing.io, &.{});
    try writer.interface.writeAll(input.written());
    try writer.interface.flush();
    var key: struct { pid: i32, key: i32 } = .{ .pid = 0, .key = 0 };
    while (true) {
        const tag = try reader.takeByte();
        const len = try reader.takeInt(u32, .big);
        const payload = try reader.readAlloc(std.testing.allocator, len - 4);
        defer std.testing.allocator.free(payload);
        if (tag == 'K') key = .{ .pid = std.mem.readInt(i32, payload[0..4], .big), .key = std.mem.readInt(i32, payload[4..8], .big) };
        if (tag == 'Z') return .{ .pid = key.pid, .key = key.key };
    }
}

fn sendQuery(stream: std.Io.net.Stream) !void {
    var writer = stream.writer(std.testing.io, &.{});
    try frame(&writer.interface, 'Q', "SELECT wait\x00");
    try writer.interface.flush();
}

test "pgwire shared deadlines expire incomplete startups while an authenticated client stays usable" {
    const io = std.testing.io;
    var mock: Mock = .{ .track_sql_connection_start = true, .sql_connection_start_delay_ms = 600 };
    var listener = try @import("server.zig").start(std.testing.allocator, .{
        .io = io,
        .backend = mock.source(),
        .bind_port = 0,
        .max_connections = 1,
        .limits = .{ .startup_timeout_ms = 300, .idle_timeout_ms = 10000 },
    });
    defer listener.deinit();
    const address = listener.address();
    const client = try address.connect(io, .{ .mode = .stream });
    defer client.close(io);
    var client_buffer: [1024]u8 = undefined;
    var reader = client.reader(io, &client_buffer);
    _ = try clientStartup(client, &reader.interface);

    var stalled: [4]std.Io.net.Stream = undefined;
    var opened: usize = 0;
    defer for (stalled[0..opened]) |stream| stream.close(io);
    for (&stalled) |*stream| {
        stream.* = try address.connect(io, .{ .mode = .stream });
        opened += 1;
    }
    for (stalled) |stream| {
        var buffer: [16]u8 = undefined;
        var stalled_reader = stream.reader(io, &buffer);
        // A canceled startup read can surface as a transport error. The
        // handshake may send one ErrorResponse before closing the socket.
        if (stalled_reader.interface.peekByte()) |_| {
            var response = try replicationRead(&stalled_reader.interface);
            defer response.deinit();
            try std.testing.expectEqual(@as(u8, 'E'), response.tag);
        } else |err| switch (err) {
            error.EndOfStream => {},
            else => return err,
        }
        try std.testing.expectError(error.EndOfStream, stalled_reader.interface.takeByte());
    }
    var writer = client.writer(io, &.{});
    try frame(&writer.interface, 'Q', "BEGIN\x00");
    try writer.interface.flush();
    try expectPoolReady(&reader.interface, 'T', null);
}

test "pgwire authentication memory exhaustion preserves its SQLSTATE" {
    var mock: Mock = .{};
    var source = mock.source();
    var vtable = source.vtable.*;
    vtable.authenticate = struct {
        fn authenticate(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8) !backend.Identity {
            return error.OutOfMemory;
        }
    }.authenticate;
    source.vtable = &vtable;
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    var reader = std.Io.Reader.fixed(input.written());
    var buffer: [1024]u8 = undefined;
    var writer = std.Io.Writer.fixed(&buffer);
    var session = protocol.Session{ .alloc = std.testing.allocator, .io = std.testing.io, .source = source, .reader = &reader, .writer = &writer };
    defer session.deinit();
    try std.testing.expectError(error.OutOfMemory, session.run());
    try std.testing.expect(std.mem.indexOf(u8, writer.buffered(), "C53200\x00") != null);
}

test "pgwire charges incomplete startup and rejects login at saturation" {
    const io = std.testing.io;
    var mock: Mock = .{};
    var listener = try @import("server.zig").start(std.testing.allocator, .{ .io = io, .backend = mock.source(), .bind_port = 0 });
    defer listener.deinit();
    {
        const pending = try listener.address().connect(io, .{ .mode = .stream });
        defer pending.close(io);
        var writer = pending.writer(io, &.{});
        try writer.interface.writeInt(u32, 8, .big);
        try writer.interface.writeInt(u32, 80877103, .big);
        try writer.interface.flush();
        var buf: [8]u8 = undefined;
        var reader = pending.reader(io, &buf);
        try std.testing.expectEqual(@as(u8, 'N'), try reader.interface.takeByte());
        const stats = listener.stats();
        try std.testing.expectEqual(@as(u32, 0), stats.connected);
        try std.testing.expect(stats.session_bytes >= @sizeOf(protocol.Session));

        const memory = &listener.state.?.memory;
        const available = memory.limit - memory.used.load(.acquire);
        try std.testing.expect(memory.reserve(available));
        defer memory.release(available);
        const rejected = try listener.address().connect(io, .{ .mode = .stream });
        defer rejected.close(io);
        var rejected_writer = rejected.writer(io, &.{});
        try rejected_writer.interface.writeInt(u32, 9, .big);
        try rejected_writer.interface.writeInt(u32, 196608, .big);
        try rejected_writer.interface.writeByte(0);
        try rejected_writer.interface.flush();
        var rejected_reader = rejected.reader(io, &buf);
        var reply = try replicationRead(&rejected_reader.interface);
        defer reply.deinit();
        try std.testing.expectEqual(@as(u8, 'E'), reply.tag);
        try std.testing.expect(std.mem.indexOf(u8, reply.bytes, "C53200\x00") != null);
        try std.testing.expectEqual(@as(usize, 0), mock.authentications);
    }
    const deadline = std.Io.Clock.awake.now(io).addDuration(.fromSeconds(3));
    while (listener.stats().session_bytes != 0) {
        if (std.Io.Clock.awake.now(io).nanoseconds >= deadline.nanoseconds) return error.StartupChargeNotReleased;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
}

test "pgwire statement timeout returns 57014 and the same connection remains usable" {
    const io = std.testing.io;
    var mock: Mock = .{ .blocked = true };
    var listener = try @import("server.zig").start(std.testing.allocator, .{
        .io = io,
        .backend = mock.source(),
        .bind_port = 0,
        .limits = .{ .statement_timeout_ms = 2000 },
    });
    defer listener.deinit();
    const client = try listener.address().connect(io, .{ .mode = .stream });
    defer client.close(io);
    var buf: [1024]u8 = undefined;
    var reader = client.reader(io, &buf);
    _ = try clientStartup(client, &reader.interface);
    var writer = client.writer(io, &.{});
    try frame(&writer.interface, 'Q', "SET statement_timeout = 40\x00");
    try writer.interface.flush();
    try expectPoolReady(&reader.interface, 'I', null);
    try sendQuery(client);
    try expectPoolReady(&reader.interface, 'I', "57014");
    try std.testing.expect(mock.canceled.load(.acquire));
    // Also exercise the listener default. With identical execution and
    // transport deadlines the hard watchdog could win and drop the socket.
    try frame(&writer.interface, 'Q', "RESET statement_timeout\x00");
    try writer.interface.flush();
    try expectPoolReady(&reader.interface, 'I', null);
    mock.canceled.store(false, .release);
    try sendQuery(client);
    try expectPoolReady(&reader.interface, 'I', "57014");
    try std.testing.expect(mock.canceled.load(.acquire));
    try frame(&writer.interface, 'Q', "SHOW statement_timeout\x00");
    try writer.interface.flush();
    try expectPoolReady(&reader.interface, 'I', null);
    try std.testing.expectEqual(@as(u64, 0), listener.stats().expired_execution_total);
}

test "pgwire retained saturation permits Close Sync and rollback and credits the peer" {
    const io = std.testing.io;
    var mock: Mock = .{};
    var listener = try @import("server.zig").start(std.testing.allocator, .{
        .io = io,
        .backend = mock.source(),
        .bind_port = 0,
        .max_connections = 65535,
        .max_session_bytes = 512 << 10,
        .max_retained_bytes = 48 << 10,
    });
    defer listener.deinit();
    const owner = try listener.address().connect(io, .{ .mode = .stream });
    defer owner.close(io);
    const peer = try listener.address().connect(io, .{ .mode = .stream });
    defer peer.close(io);
    var a: [1024]u8 = undefined;
    var b: [1024]u8 = undefined;
    var reader = owner.reader(io, &a);
    var peer_reader = peer.reader(io, &b);
    _ = try clientStartup(owner, &reader.interface);
    _ = try clientStartup(peer, &peer_reader.interface);
    var writer = owner.writer(io, &.{});
    var peer_writer = peer.writer(io, &.{});
    // Give both sessions the same map capacity before exercising contention.
    try parse(&peer_writer.interface, "warm", "SELECT n FROM t", false);
    try frame(&peer_writer.interface, 'C', "Swarm\x00");
    try frame(&peer_writer.interface, 'S', "");
    try peer_writer.interface.flush();
    try expectPoolReady(&peer_reader.interface, 'I', null);
    var sql: [8192]u8 = @splat(' ');
    @memcpy(sql[0.."SELECT n FROM t".len], "SELECT n FROM t");
    for (0..16) |i| {
        const name = [1]u8{@intCast('a' + i)};
        try parse(&writer.interface, &name, &sql, false);
        try frame(&writer.interface, 'S', "");
        try writer.interface.flush();
        var reply = try replicationRead(&reader.interface);
        defer reply.deinit();
        if (reply.tag == 'E') {
            try std.testing.expect(i > 0);
            try std.testing.expect(std.mem.indexOf(u8, reply.bytes, "53200") != null);
            try expectPoolReady(&reader.interface, 'I', null);
            break;
        }
        try std.testing.expectEqual(@as(u8, '1'), reply.tag);
        try expectPoolReady(&reader.interface, 'I', null);
    } else return error.ExpectedRetainedLimit;

    try parse(&peer_writer.interface, "p", &sql, false);
    try frame(&peer_writer.interface, 'S', "");
    try peer_writer.interface.flush();
    try expectPoolReady(&peer_reader.interface, 'I', "53200");
    const before = listener.stats();
    try std.testing.expect(before.retained_bytes <= before.retained_limit_bytes);
    try std.testing.expect(before.session_bytes >= before.retained_bytes);
    try frame(&writer.interface, 'Q', "BEGIN\x00");
    try writer.interface.flush();
    try expectPoolReady(&reader.interface, 'T', null);
    // Hold all remaining ordinary heap credit across the cleanup frames.
    // This models another connection with an in-flight response arena.
    {
        const memory = &listener.state.?.memory;
        const occupied = memory.limit - memory.used.load(.monotonic);
        try std.testing.expect(memory.reserve(occupied));
        defer memory.release(occupied);
        try parse(&writer.interface, "rejected", &sql, false);
        try frame(&writer.interface, 'S', "");
        try writer.interface.flush();
        try expectPoolReady(&reader.interface, 'E', "53200");
        try frame(&writer.interface, 'Q', "ROLLBACK\x00");
        try writer.interface.flush();
        try expectPoolReady(&reader.interface, 'I', null);
        try frame(&writer.interface, 'C', "Sa\x00");
        try frame(&writer.interface, 'S', "");
        try writer.interface.flush();
        try expectPoolReady(&reader.interface, 'I', null);
    }
    try std.testing.expect(listener.stats().retained_bytes < before.retained_bytes);
    try parse(&peer_writer.interface, "p", &sql, false);
    try frame(&peer_writer.interface, 'S', "");
    try peer_writer.interface.flush();
    try expectPoolReady(&peer_reader.interface, 'I', null);
}

test "pgwire CancelRequest interrupts plan preparation on cache misses and hits" {
    const plans = @import("../sql/plan_cache.zig");
    const Fixture = struct {
        mock: Mock = .{},
        cache: plans.Cache,
        entered: std.Io.Event = .unset,
        warm: bool,

        const Check = struct {
            owner: *FixtureType,
            request: *const backend.Request,
            stopped: bool = false,

            fn checkpoint(raw: *anyopaque) error{ QueryCanceled, Canceled }!void {
                const self: *@This() = @ptrCast(@alignCast(raw));
                try self.request.check();
                if (self.stopped) return;
                const compiling = self.owner.cache.stats(self.request.io).compiling;
                if (!self.owner.warm and compiling == 0) return;
                // Align the real CancelRequest with hashing on a hit or lexing
                // after a miss. The following checkpoint observes cancellation.
                self.stopped = true;
                self.owner.entered.set(self.request.io);
                while (!self.request.cancel_requested.load(.acquire)) {
                    try self.request.io.sleep(.fromMilliseconds(1), .awake);
                    if (self.request.deadline.raw.nanoseconds <= self.request.deadline.clock.now(self.request.io).nanoseconds) return error.QueryCanceled;
                }
            }
        };
        const FixtureType = @This();

        fn execute(raw: *anyopaque, alloc: std.mem.Allocator, identity: backend.Identity, request: backend.Request) !backend.Result {
            if (request.statement.len < 16384) return Mock.execute(raw, alloc, identity, request);
            const mock: *Mock = @ptrCast(@alignCast(raw));
            const self: *@This() = @fieldParentPtr("mock", mock);
            var diagnostic: @import("antfly_local_sources").sql_compiler.Diagnostic = .{};
            var check: Check = .{ .owner = self, .request = &request };
            var result = try self.cache.acquireControlled(request.io, .{ .statement = request.statement }, &diagnostic, .{ .ptr = &check, .checkpoint = Check.checkpoint });
            result.release(request.io);
            return error.ExpectedPreparationCancellation;
        }
    };
    const io = std.testing.io;
    const comment: [40_000]u8 = @splat('a');
    const sql = "SELECT name FROM t /*" ++ comment ++ "*/";
    for ([_]bool{ false, true }) |warm| {
        var fixture: Fixture = .{ .cache = plans.Cache.init(std.testing.allocator, .{}), .warm = warm };
        defer fixture.cache.deinit(io);
        if (warm) {
            var diagnostic: @import("antfly_local_sources").sql_compiler.Diagnostic = .{};
            var lease = try fixture.cache.acquire(io, .{ .statement = sql }, &diagnostic);
            lease.release(io);
        }
        const warm_bytes = fixture.cache.stats(io).bytes;
        var source = fixture.mock.source();
        var vtable = source.vtable.*;
        vtable.execute = Fixture.execute;
        source.vtable = &vtable;
        var listener = try @import("server.zig").start(std.testing.allocator, .{ .io = io, .backend = source, .bind_port = 0 });
        defer listener.deinit();
        const client = try listener.address().connect(io, .{ .mode = .stream });
        defer client.close(io);
        var buf: [1024]u8 = undefined;
        var reader = client.reader(io, &buf);
        const credentials = try clientStartup(client, &reader.interface);
        var writer = client.writer(io, &.{});
        try frame(&writer.interface, 'Q', sql ++ "\x00");
        try writer.interface.flush();
        try fixture.entered.waitTimeout(io, .{ .duration = .{ .clock = .awake, .raw = .fromSeconds(5) } });
        const start = std.Io.Timestamp.now(io, .awake);
        try sendCancel(listener.address(), credentials.pid, credentials.key);
        try expectPoolReady(&reader.interface, 'I', "57014");
        const elapsed = start.durationTo(std.Io.Timestamp.now(io, .awake));
        try std.testing.expect(elapsed.toMilliseconds() < 1500);
        const state = fixture.cache.stats(io);
        try std.testing.expectEqual(@as(usize, @intFromBool(warm)), state.entries);
        try std.testing.expectEqual(if (warm) warm_bytes else fixture.cache.buckets.len * @sizeOf(usize), state.bytes);
        try std.testing.expectEqual(@as(usize, 0), state.compiling);
        try std.testing.expectEqual(@as(usize, 0), state.leases);
        try frame(&writer.interface, 'Q', "SELECT 1\x00");
        try writer.interface.flush();
        try expectPoolReady(&reader.interface, 'I', null);
    }
}

test "pgwire CancelRequest interrupts a parallel SQL output wait and reuses the socket" {
    const types = @import("antfly_local_sources");
    const Fixture = struct {
        const Pipe = types.sql_parallel_output.Pipe;
        fn check(raw: *anyopaque) !void {
            const request: *const backend.Request = @ptrCast(@alignCast(raw));
            try request.check();
        }
        fn delayed(io: std.Io, pipe: *Pipe) void {
            io.sleep(.fromSeconds(2), .awake) catch return;
            pipe.finish(null);
        }
        fn execute(raw: *anyopaque, alloc: std.mem.Allocator, identity: backend.Identity, request: backend.Request) !backend.Result {
            if (!std.ascii.eqlIgnoreCase(request.statement, "SELECT wait")) return Mock.execute(raw, alloc, identity, request);
            const mock: *Mock = @ptrCast(@alignCast(raw));
            var manager: types.sql_spill.Manager = .{ .alloc = std.testing.allocator, .io = request.io, .context = @constCast(&request), .checkpoint = check };
            defer manager.deinit();
            const pipe = try Pipe.create(&manager, 8192);
            defer pipe.close();
            try pipe.append(.{ .values = &.{types.sql_scalar.Datum.json(.{ .string = "pending block" })}, .keys = &.{}, .ordinal = 0 });
            var producer = try request.io.concurrent(delayed, .{ request.io, pipe });
            defer producer.cancel(request.io);
            mock.entered.?.set(request.io);
            if (try pipe.nextBatch(1)) |view| view.deinit();
            return error.UnexpectedSqlOutput;
        }
    };
    const io = std.testing.io;
    var entered: std.Io.Event = .unset;
    var mock: Mock = .{ .entered = &entered };
    var source = mock.source();
    var vtable = source.vtable.*;
    vtable.execute = Fixture.execute;
    source.vtable = &vtable;
    var listener = try @import("server.zig").start(std.testing.allocator, .{ .io = io, .backend = source, .bind_port = 0 });
    defer listener.deinit();
    const client = try listener.address().connect(io, .{ .mode = .stream });
    defer client.close(io);
    var buf: [1024]u8 = undefined;
    var reader = client.reader(io, &buf);
    const credentials = try clientStartup(client, &reader.interface);
    var writer = client.writer(io, &.{});
    try frame(&writer.interface, 'Q', "SELECT wait\x00");
    try writer.interface.flush();
    try entered.waitTimeout(io, .{ .duration = .{ .clock = .awake, .raw = .fromSeconds(3) } });
    const start = std.Io.Timestamp.now(io, .awake);
    try sendCancel(listener.address(), credentials.pid, credentials.key);
    try expectPoolReady(&reader.interface, 'I', "57014");
    const duration = start.durationTo(std.Io.Timestamp.now(io, .awake));
    try std.testing.expect(duration.toMilliseconds() < 1500);
    std.debug.print("pgwire parallel output cancel to ReadyForQuery {d} us\n", .{@divTrunc(duration.toNanoseconds(), 1000)});
    try frame(&writer.interface, 'Q', "SELECT 1\x00");
    try writer.interface.flush();
    try expectPoolReady(&reader.interface, 'I', null);
}

test "pgwire backend cancellation returns 57014 and keeps the same connection usable" {
    const io = std.testing.io;
    inline for (.{ error.Canceled, error.Cancelled }) |failure| {
        var mock: Mock = .{};
        var source = mock.source();
        var vtable = source.vtable.*;
        vtable.execute = struct {
            fn execute(raw: *anyopaque, a: std.mem.Allocator, identity: backend.Identity, request: backend.Request) !backend.Result {
                if (std.ascii.eqlIgnoreCase(request.statement, "SELECT wait")) {
                    try request.check();
                    return failure;
                }
                return Mock.execute(raw, a, identity, request);
            }
        }.execute;
        source.vtable = &vtable;
        var listener = try @import("server.zig").start(std.testing.allocator, .{
            .io = io,
            .backend = source,
            .bind_port = 0,
        });
        defer listener.deinit();
        const client = try listener.address().connect(io, .{ .mode = .stream });
        defer client.close(io);
        var buf: [1024]u8 = undefined;
        var reader = client.reader(io, &buf);
        _ = try clientStartup(client, &reader.interface);
        var writer = client.writer(io, &.{});
        try frame(&writer.interface, 'Q', "BEGIN\x00");
        try writer.interface.flush();
        try expectPoolReady(&reader.interface, 'T', null);
        try sendQuery(client);
        try expectPoolReady(&reader.interface, 'E', "57014");
        try frame(&writer.interface, 'Q', "ROLLBACK\x00");
        try frame(&writer.interface, 'Q', "SHOW statement_timeout\x00");
        try writer.interface.flush();
        try expectPoolReady(&reader.interface, 'I', null);
        try expectPoolReady(&reader.interface, 'I', null);
    }
}

test "pgwire expiry joins a backend that translates task cancellation to a query error" {
    const io = std.testing.io;
    var entered: std.Io.Event = .unset;
    var mock: Mock = .{ .entered = &entered };
    var source = mock.source();
    var vtable = source.vtable.*;
    vtable.execute = struct {
        fn execute(raw: *anyopaque, _: std.mem.Allocator, _: backend.Identity, request: backend.Request) !backend.Result {
            const m: *Mock = @ptrCast(@alignCast(raw));
            m.entered.?.set(request.io);
            request.io.sleep(.fromSeconds(10), .awake) catch return error.QueryCanceled;
            return error.UnexpectedBackendTimeout;
        }
    }.execute;
    source.vtable = &vtable;
    var listener = try @import("server.zig").start(std.testing.allocator, .{
        .io = io,
        .backend = source,
        .bind_port = 0,
        .limits = .{ .statement_timeout_ms = 200 },
    });
    defer listener.deinit();
    const client = try listener.address().connect(io, .{ .mode = .stream });
    defer client.close(io);
    var buf: [1024]u8 = undefined;
    var reader = client.reader(io, &buf);
    _ = try clientStartup(client, &reader.interface);
    try sendQuery(client);
    try entered.waitTimeout(io, .{ .duration = .{ .raw = .fromSeconds(3), .clock = .awake } });
    const limit = std.Io.Clock.awake.now(io).addDuration(.fromSeconds(3));
    while (listener.stats().connected != 0 or listener.stats().in_use != 0) {
        if (std.Io.Clock.awake.now(io).nanoseconds >= limit.nanoseconds) return error.ConnectionDidNotRetire;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
}

test "pgwire idle transaction expiry hands off an unsynced extended cycle" {
    const io = std.testing.io;
    var mock: Mock = .{};
    var listener = try @import("server.zig").start(std.testing.allocator, .{
        .io = io,
        .backend = mock.source(),
        .bind_port = 0,
        .max_transactions = 1,
        .transaction_wait_timeout_ms = 3000,
        .limits = .{ .idle_transaction_timeout_ms = 500 },
    });
    defer listener.deinit();
    const owner = try listener.address().connect(io, .{ .mode = .stream });
    defer owner.close(io);
    const peer = try listener.address().connect(io, .{ .mode = .stream });
    defer peer.close(io);
    var a: [1024]u8 = undefined;
    var b: [1024]u8 = undefined;
    var owner_reader = owner.reader(io, &a);
    var peer_reader = peer.reader(io, &b);
    _ = try clientStartup(owner, &owner_reader.interface);
    _ = try clientStartup(peer, &peer_reader.interface);
    var owner_writer = owner.writer(io, &.{});
    try parse(&owner_writer.interface, "p", "SELECT n FROM t", false);
    try frame(&owner_writer.interface, 'H', "");
    try owner_writer.interface.flush();
    var parsed = try replicationRead(&owner_reader.interface);
    defer parsed.deinit();
    try std.testing.expectEqual(@as(u8, '1'), parsed.tag);
    var peer_writer = peer.writer(io, &.{});
    try frame(&peer_writer.interface, 'Q', "BEGIN\x00");
    try peer_writer.interface.flush();
    try waitForPoolWaiter(listener);
    try expectPoolReady(&peer_reader.interface, 'T', null);
    try std.testing.expectEqual(@as(u32, 1), listener.stats().connected);
}

fn expectAdminShutdown(reader: *std.Io.Reader) !void {
    var response = try replicationRead(reader);
    defer response.deinit();
    try std.testing.expectEqual(@as(u8, 'E'), response.tag);
    try std.testing.expect(std.mem.indexOf(u8, response.bytes, "SFATAL\x00C57P01\x00") != null);
    try std.testing.expectError(error.EndOfStream, reader.takeByte());
}

test "pgwire planned drain refuses idle and queued work while a transaction finishes" {
    const server = @import("server.zig");
    const io = std.testing.io;
    var mock: Mock = .{};
    var listener = try server.start(std.testing.allocator, .{ .io = io, .backend = mock.source(), .bind_port = 0, .max_transactions = 1 });
    defer listener.deinit();
    const address = listener.address();
    var clients: [3]std.Io.net.Stream = undefined;
    var buffers: [3][1024]u8 = undefined;
    var readers: [3]std.Io.net.Stream.Reader = undefined;
    var opened: usize = 0;
    defer for (clients[0..opened]) |client| client.close(io);
    for (&clients, &buffers, &readers) |*client, *buffer, *reader| {
        client.* = try address.connect(io, .{ .mode = .stream });
        opened += 1;
        reader.* = client.reader(io, buffer);
        _ = try clientStartup(client.*, &reader.interface);
    }
    var writer = clients[0].writer(io, &.{});
    try frame(&writer.interface, 'Q', "BEGIN\x00");
    try writer.interface.flush();
    try expectPoolReady(&readers[0].interface, 'T', null);
    try sendQuery(clients[1]);
    try waitForPoolWaiter(listener);
    var draining = try io.concurrent(server.Server.drain, .{ &listener, 5000 });
    defer draining.cancel(io);
    try expectAdminShutdown(&readers[2].interface);
    try expectAdminShutdown(&readers[1].interface);
    try frame(&writer.interface, 'Q', "COMMIT\x00");
    try frame(&writer.interface, 'Q', "BEGIN\x00");
    try writer.interface.flush();
    try expectPoolReady(&readers[0].interface, 'I', null);
    try expectAdminShutdown(&readers[0].interface);
    draining.await(io);
    try std.testing.expectEqual(@as(u16, 0), listener.stats().in_use);
}

test "pgwire planned drain permits an unsynced extended cycle to finish" {
    const io = std.testing.io;
    const server = @import("server.zig");
    var mock: Mock = .{};
    var listener = try server.start(std.testing.allocator, .{ .io = io, .backend = mock.source(), .bind_port = 0 });
    defer listener.deinit();
    const client = try listener.address().connect(io, .{ .mode = .stream });
    defer client.close(io);
    const idle = try listener.address().connect(io, .{ .mode = .stream });
    defer idle.close(io);
    var a: [1024]u8 = undefined;
    var b: [1024]u8 = undefined;
    var reader = client.reader(io, &a);
    var idle_reader = idle.reader(io, &b);
    _ = try clientStartup(client, &reader.interface);
    _ = try clientStartup(idle, &idle_reader.interface);
    var writer = client.writer(io, &.{});
    try parse(&writer.interface, "p", "SELECT n FROM t", false);
    try frame(&writer.interface, 'H', "");
    try writer.interface.flush();
    var parsed = try replicationRead(&reader.interface);
    defer parsed.deinit();
    try std.testing.expectEqual(@as(u8, '1'), parsed.tag);
    var draining = try io.concurrent(server.Server.drain, .{ &listener, 5000 });
    defer draining.cancel(io);
    try expectAdminShutdown(&idle_reader.interface);
    try bind(&writer.interface, "portal", "p", null);
    try execute(&writer.interface, "portal", 0);
    try frame(&writer.interface, 'S', "");
    try writer.interface.flush();
    try expectPoolReady(&reader.interface, 'I', null);
    try expectAdminShutdown(&reader.interface);
    draining.await(io);
}

test "pgwire structured shutdown cancels and joins active backend before releasing identity" {
    const server = @import("server.zig");
    var entered: std.Io.Event = .unset;
    var mock = Mock{ .blocked = true, .entered = &entered };
    var listener = try server.start(std.testing.allocator, .{ .io = std.testing.io, .backend = mock.source(), .bind_port = 0 });
    defer listener.deinit();
    const stream = try listener.address().connect(std.testing.io, .{ .mode = .stream });
    defer stream.close(std.testing.io);
    var buffer: [1024]u8 = undefined;
    var reader = stream.reader(std.testing.io, &buffer);
    _ = try clientStartup(stream, &reader.interface);
    try sendQuery(stream);
    try entered.waitTimeout(std.testing.io, .{ .duration = .{ .raw = .fromSeconds(3), .clock = .awake } });
    listener.drain(20);
    listener.deinit();
    try std.testing.expectEqual(@as(usize, 1), mock.disconnects);
    try std.testing.expectEqual(@as(usize, 1), mock.releases);
}

fn sendCancel(address: std.Io.net.IpAddress, pid: i32, secret: i32) !void {
    const stream = try address.connect(std.testing.io, .{ .mode = .stream });
    defer stream.close(std.testing.io);
    var writer = stream.writer(std.testing.io, &.{});
    try writer.interface.writeInt(u32, 16, .big);
    try writer.interface.writeInt(u32, 80877102, .big);
    try writer.interface.writeInt(i32, pid, .big);
    try writer.interface.writeInt(i32, secret, .big);
    try writer.interface.flush();
}

fn expectPoolReady(reader: *std.Io.Reader, status: u8, sql_state: ?[]const u8) !void {
    var saw_error = false;
    while (true) {
        var response = try replicationRead(reader);
        defer response.deinit();
        switch (response.tag) {
            'E' => {
                try std.testing.expect(!saw_error);
                const code = sql_state orelse return error.UnexpectedSqlError;
                try std.testing.expect(std.mem.indexOf(u8, response.bytes, code) != null);
                saw_error = true;
            },
            'Z' => {
                try std.testing.expectEqual(sql_state != null, saw_error);
                try std.testing.expectEqualSlices(u8, &.{status}, response.bytes);
                return;
            },
            else => {},
        }
    }
}

fn waitForPoolWaiter(listener: @import("server.zig").Server) !void {
    const io = std.testing.io;
    const deadline = std.Io.Clock.awake.now(io).addDuration(.fromSeconds(2));
    while (listener.stats().waiting != 1) {
        if (std.Io.Clock.awake.now(io).nanoseconds >= deadline.nanoseconds) return error.MissingPoolWaiter;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
}

test "pgwire transaction pool retires suspended readers on simple query error" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try parse(&input.writer, "plan", "SELECT n FROM t", false);
    try bind(&input.writer, "suspended", "plan", null);
    try execute(&input.writer, "suspended", 1);
    try frame(&input.writer, 'H', "");
    try frame(&input.writer, 'Q', "EXECUTE missing_plan\x00");
    try execute(&input.writer, "suspended", 1);
    try frame(&input.writer, 'S', "");
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .stream_rows = 3 };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "26000\x00") != null);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "34000\x00") != null);
    const messages = try tags(std.testing.allocator, output.written());
    defer std.testing.allocator.free(messages);
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, messages, "s"));
    try std.testing.expectEqual(@as(usize, 1), mock.stream_closes);
}

test "pgwire transaction pool retains extended cycles and transfers after commit rollback and disconnect" {
    const io = std.testing.io;
    var mock: Mock = .{};
    var listener = try @import("server.zig").start(std.testing.allocator, .{
        .io = io,
        .backend = mock.source(),
        .bind_port = 0,
        .max_transactions = 1,
        .max_transaction_waiters = 1,
    });
    defer listener.deinit();
    const owner = try listener.address().connect(io, .{ .mode = .stream });
    var owner_closed = false;
    defer if (!owner_closed) owner.close(io);
    const second = try listener.address().connect(io, .{ .mode = .stream });
    defer second.close(io);
    var owner_buffer: [1024]u8 = undefined;
    var owner_reader = owner.reader(io, &owner_buffer);
    var ow = owner.writer(io, &.{});
    var second_buffer: [1024]u8 = undefined;
    var second_reader = second.reader(io, &second_buffer);
    var sw = second.writer(io, &.{});
    _ = try clientStartup(owner, &owner_reader.interface);
    const key = try clientStartup(second, &second_reader.interface);
    try std.testing.expectEqual(@as(u32, 2), listener.stats().connected);
    try std.testing.expectEqual(@as(u16, 0), listener.stats().in_use);
    // A Flush lets the client inspect the prepared statement before Sync.
    try parse(&ow.interface, "plan", "SELECT n FROM t", false);
    try frame(&ow.interface, 'H', "");
    try ow.interface.flush();
    var parsed = try replicationRead(&owner_reader.interface);
    defer parsed.deinit();
    try std.testing.expectEqual(@as(u8, '1'), parsed.tag);
    try frame(&sw.interface, 'Q', "BEGIN\x00");
    try sw.interface.flush();
    try waitForPoolWaiter(listener);
    try sendCancel(listener.address(), key.pid, key.key);
    try expectPoolReady(&second_reader.interface, 'I', "57014");
    try std.testing.expectEqual(@as(u16, 1), listener.stats().in_use);
    try frame(&ow.interface, 'S', "");
    try ow.interface.flush();
    try expectPoolReady(&owner_reader.interface, 'I', null);
    for ([_][]const u8{ "COMMIT\x00", "ROLLBACK\x00", "" }) |boundary| {
        try frame(&ow.interface, 'Q', "BEGIN\x00");
        try ow.interface.flush();
        try expectPoolReady(&owner_reader.interface, 'T', null);
        try frame(&sw.interface, 'Q', "BEGIN\x00");
        try sw.interface.flush();
        try waitForPoolWaiter(listener);
        try std.testing.expectEqual(@as(u16, 1), listener.stats().open_transactions);
        if (boundary.len != 0) {
            try frame(&ow.interface, 'Q', boundary);
            try ow.interface.flush();
            try expectPoolReady(&owner_reader.interface, 'I', null);
        } else {
            owner.close(io);
            owner_closed = true;
        }
        try expectPoolReady(&second_reader.interface, 'T', null);
        try frame(&sw.interface, 'Q', "ROLLBACK\x00");
        try sw.interface.flush();
        try expectPoolReady(&second_reader.interface, 'I', null);
    }
    try std.testing.expectEqual(@as(u16, 0), listener.stats().in_use);
}

test "pgwire slot owner disconnect hands off while idle cleanup capacity is occupied" {
    const io = std.testing.io;
    var mock: Mock = .{};
    var listener = try @import("server.zig").start(std.testing.allocator, .{
        .io = io,
        .backend = mock.source(),
        .bind_port = 0,
        .max_transactions = 1,
    });
    defer listener.deinit();
    const owner = try listener.address().connect(io, .{ .mode = .stream });
    defer owner.close(io);
    const peer = try listener.address().connect(io, .{ .mode = .stream });
    defer peer.close(io);
    var owner_buffer: [1024]u8 = undefined;
    var peer_buffer: [1024]u8 = undefined;
    var owner_reader = owner.reader(io, &owner_buffer);
    var peer_reader = peer.reader(io, &peer_buffer);
    var ow = owner.writer(io, &.{});
    var pw = peer.writer(io, &.{});
    _ = try clientStartup(owner, &owner_reader.interface);
    _ = try clientStartup(peer, &peer_reader.interface);
    try frame(&ow.interface, 'Q', "BEGIN\x00");
    try ow.interface.flush();
    try expectPoolReady(&owner_reader.interface, 'T', null);
    try frame(&pw.interface, 'Q', "BEGIN\x00");
    try pw.interface.flush();
    try waitForPoolWaiter(listener);

    // Reserve the only idle cleanup permit until the waiting client has
    // received the slot. The owner's disconnect must bypass this queue.
    try listener.state.?.idle_cleanup.wait(io);
    defer listener.state.?.idle_cleanup.post(io);
    try frame(&ow.interface, 'X', "");
    try ow.interface.flush();
    try expectPoolReady(&peer_reader.interface, 'T', null);
}

test "pgwire separate cancel authenticates secret and works at connection capacity" {
    const server = @import("server.zig");
    var entered: std.Io.Event = .unset;
    var mock = Mock{ .blocked = true, .entered = &entered };
    var listener = try server.start(std.testing.allocator, .{ .io = std.testing.io, .backend = mock.source(), .bind_port = 0, .max_connections = 1 });
    defer listener.deinit();
    const stream = try listener.address().connect(std.testing.io, .{ .mode = .stream });
    defer stream.close(std.testing.io);
    var buffer: [1024]u8 = undefined;
    var reader = stream.reader(std.testing.io, &buffer);
    const key = try clientStartup(stream, &reader.interface);
    try sendQuery(stream);
    try entered.waitTimeout(std.testing.io, .{ .duration = .{ .raw = .fromSeconds(3), .clock = .awake } });
    const memory = &listener.state.?.memory;
    const occupied = memory.limit - memory.used.load(.acquire);
    try std.testing.expect(memory.reserve(occupied));
    defer memory.release(occupied);
    try sendCancel(listener.address(), key.pid, key.key ^ 1);
    try std.testing.io.sleep(.fromMilliseconds(10), .awake);
    try std.testing.expect(!mock.canceled.load(.acquire));
    try sendCancel(listener.address(), key.pid, key.key);
    try std.testing.expectEqual(@as(u8, 'E'), try reader.interface.takeByte());
    const len = try reader.interface.takeInt(u32, .big);
    const payload = try reader.interface.readAlloc(std.testing.allocator, len - 4);
    defer std.testing.allocator.free(payload);
    try std.testing.expect(std.mem.indexOf(u8, payload, "57014") != null);
    try std.testing.expect(mock.canceled.load(.acquire));
}

test "pgwire accepted lake visibility follows transaction savepoint and prepared execution scope" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    for ([_][]const u8{
        "SET antfly.lake_visibility = accepted\x00",        "SELECT n FROM t\x00",
        "BEGIN\x00",                                        "SAVEPOINT saved\x00",
        "SET LOCAL antfly.lake_visibility = committed\x00", "SELECT n FROM t\x00",
        "ROLLBACK TO saved\x00",                            "SELECT n FROM t\x00",
        "COMMIT\x00",                                       "RESET antfly.lake_visibility\x00",
        "SELECT n FROM t\x00",                              "BEGIN\x00",
        "SET antfly.lake_visibility = accepted\x00",        "ROLLBACK\x00",
        "SELECT n FROM t\x00",                              "SET antfly.lake_visibility = accepted\x00",
    }) |statement| try frame(&input.writer, 'Q', statement);
    try parse(&input.writer, "pinned", "SELECT n FROM t", false);
    try bind(&input.writer, "portal", "pinned", null);
    try execute(&input.writer, "portal", 0);
    try frame(&input.writer, 'X', "");
    for ([_]usize{ 0, 5 }) |stream_rows| {
        var mock: Mock = .{ .stream_rows = stream_rows };
        var output = try run(&mock, input.written(), .{});
        defer output.deinit();
        const observed = try tags(std.testing.allocator, output.written());
        defer std.testing.allocator.free(observed);
        try std.testing.expect(std.mem.indexOfScalar(u8, observed, 'E') == null);
        const expected: []const @import("session_commands.zig").LakeVisibility = &.{ .accepted, .committed, .accepted, .committed, .committed, .accepted };
        try std.testing.expectEqualSlices(@import("session_commands.zig").LakeVisibility, expected, mock.lake_log[0..mock.lake_count]);
    }
}

fn startupOptions(out: *std.Io.Writer, options: []const u8) !void {
    const prefix = "user\x00tester\x00database\x00db\x00";
    try out.writeInt(u32, @intCast(prefix.len + options.len + 9), .big);
    try out.writeInt(u32, 196608, .big);
    try out.writeAll(prefix);
    try out.writeAll(options);
    try out.writeByte(0);
    try frame(out, 'p', "secret\x00");
}

test "pgwire standard driver startup and simple extended SHOW share effective formatting" {
    for ([_][]const u8{
        "DateStyle\x00ISO, MDY\x00TimeZone\x00UTC\x00extra_float_digits\x003\x00client_encoding\x00UTF8\x00",
        "DateStyle\x00ISO\x00TimeZone\x00Etc/UTC\x00extra_float_digits\x003\x00application_name\x00PostgreSQL JDBC Driver\x00",
        "client_encoding\x00'utf-8'\x00datestyle\x00ISO, DMY\x00timezone\x00GMT\x00extra_float_digits\x00-15\x00IntervalStyle\x00postgres\x00standard_conforming_strings\x00on\x00",
    }) |options| {
        var input: std.Io.Writer.Allocating = .init(std.testing.allocator);
        defer input.deinit();
        try startupOptions(&input.writer, options);
        try frame(&input.writer, 'Q', "SET extra_float_digits = 2\x00");
        try frame(&input.writer, 'Q', "SHOW DateStyle\x00");
        try frame(&input.writer, 'Q', "SHOW TimeZone\x00");
        try parse(&input.writer, "format", "SHOW extra_float_digits", false);
        try bind(&input.writer, "format_portal", "format", null);
        try execute(&input.writer, "format_portal", 0);
        try frame(&input.writer, 'S', "");
        try frame(&input.writer, 'X', "");
        var mock: Mock = .{};
        var output = try run(&mock, input.written(), .{});
        defer output.deinit();
        var cursor: protocol.Cursor = .{ .bytes = output.written() };
        var rows: usize = 0;
        var statuses: usize = 0;
        const expected = [_][]const u8{ "ISO, MDY", "UTC", "3" };
        while (cursor.offset < cursor.bytes.len) {
            const tag = try cursor.int(u8);
            const length = try cursor.int(u32);
            var payload: protocol.Cursor = .{ .bytes = try cursor.take(length - 4) };
            try std.testing.expect(tag != 'E');
            if (tag == 'S') {
                const name = try payload.string();
                const value = try payload.string();
                if (@import("formatting.zig").lookup(name)) |setting| {
                    try std.testing.expectEqualStrings(setting.value(), value);
                    statuses += 1;
                }
            } else if (tag == 'D') {
                try std.testing.expectEqual(@as(u16, 1), try payload.int(u16));
                const n = try payload.int(u32);
                try std.testing.expect(rows < expected.len);
                try std.testing.expectEqualStrings(expected[rows], try payload.take(n));
                rows += 1;
            }
        }
        try std.testing.expectEqual(@as(usize, 5), statuses);
        try std.testing.expectEqual(@as(usize, 3), rows);
        try std.testing.expectEqual(@as(usize, 0), mock.executions);
        try std.testing.expectEqual(@as(usize, 0), mock.describes);
    }
}

test "pgwire unsupported startup diagnostics name parameters before authentication" {
    for ([_]struct { options: []const u8, name: []const u8, err: anyerror }{
        .{ .options = "DateStyle\x00SQL\x00", .name = "DateStyle", .err = error.UnsupportedFormattingSetting },
        .{ .options = "TimeZone\x00America/New_York\x00", .name = "TimeZone", .err = error.UnsupportedFormattingSetting },
        .{ .options = "extra_float_digits\x004\x00", .name = "extra_float_digits", .err = error.UnsupportedFormattingSetting },
        .{ .options = "options\x00-c search_path=secret\x00", .name = "options", .err = error.UnsupportedStartupOption },
        .{ .options = "role\x00admin\x00", .name = "role", .err = error.UnsupportedStartupOption },
        .{ .options = "search_path\x00secret\x00", .name = "search_path", .err = error.UnsupportedStartupOption },
    }) |case| {
        var input: std.Io.Writer.Allocating = .init(std.testing.allocator);
        defer input.deinit();
        try startupOptions(&input.writer, case.options);
        var reader = std.Io.Reader.fixed(input.written());
        var output: std.Io.Writer.Allocating = .init(std.testing.allocator);
        defer output.deinit();
        var mock: Mock = .{};
        var session: protocol.Session = .{ .alloc = std.testing.allocator, .io = std.testing.io, .source = mock.source(), .reader = &reader, .writer = &output.writer };
        defer session.deinit();
        try std.testing.expectError(case.err, session.run());
        try std.testing.expectEqual(@as(usize, 0), mock.authentications);
        try std.testing.expect(std.mem.indexOf(u8, output.written(), "0A000") != null);
        try std.testing.expect(std.mem.indexOf(u8, output.written(), case.name) != null);
    }
}

test "pgwire retained native result allocator survives portal growth removal and replacement" {
    var input: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try frame(&input.writer, 'Q', "BEGIN\x00");
    try parse(&input.writer, "q", "SELECT 1", false);
    for (0..12) |i| {
        var name_buffer: [16]u8 = undefined;
        const name = try std.fmt.bufPrint(&name_buffer, "p{d}", .{i});
        try bind(&input.writer, name, "q", null);
        try execute(&input.writer, name, 0);
    }
    try frame(&input.writer, 'C', "Pp0\x00");
    try bind(&input.writer, "", "q", null);
    try execute(&input.writer, "", 0);
    try bind(&input.writer, "", "q", null);
    try execute(&input.writer, "", 0);
    try frame(&input.writer, 'Q', "COMMIT\x00");
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .nested_owned_results = true };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    try std.testing.expectEqual(@as(usize, 14), mock.result_releases);
    const observed = try tags(std.testing.allocator, output.written());
    defer std.testing.allocator.free(observed);
    try std.testing.expect(std.mem.indexOfScalar(u8, observed, 'E') == null);
}

test "pgwire driver comment-only ping returns EmptyQueryResponse without backend execution" {
    var input: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try frame(&input.writer, 'Q', "-- ping\x00");
    try frame(&input.writer, 'Q', "/* outer /* nested */ */;\x00");
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{};
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    const observed = try tags(std.testing.allocator, output.written());
    defer std.testing.allocator.free(observed);
    try std.testing.expectEqual(@as(usize, 2), std.mem.count(u8, observed, "I"));
    try std.testing.expectEqual(@as(usize, 0), mock.executions);
    try std.testing.expectEqual(@as(usize, 0), std.mem.count(u8, observed, "E"));
}

test "pgwire read requirements retain receipts across savepoints and prepared streaming execution" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    for ([_][]const u8{
        "SET antfly.read_requirements = '{\"visibility\":\"accepted\",\"after_write\":{\"table_id\":2,\"object_generation\":3,\"wal_lsn\":10},\"wait_ms\":0}'\x00",
        "SELECT n FROM t\x00",
        "BEGIN\x00",
        "SAVEPOINT saved\x00",
        "SET LOCAL antfly.read_requirements = '{\"visibility\":\"committed\",\"wait_ms\":100}'\x00",
        "SELECT n FROM t\x00",
        "ROLLBACK TO saved\x00",
        "SELECT n FROM t\x00",
        "COMMIT\x00",
        "SHOW antfly.read_requirements\x00",
        "SHOW antfly.read_visibility\x00",
    }) |statement| try frame(&input.writer, 'Q', statement);
    try parse(&input.writer, "pinned", "SELECT n FROM t", false);
    try bind(&input.writer, "portal", "pinned", null);
    try execute(&input.writer, "portal", 0);
    try frame(&input.writer, 'Q', "RESET ALL\x00");
    try frame(&input.writer, 'Q', "SELECT n FROM t\x00");
    try frame(&input.writer, 'X', "");
    for ([_]usize{ 0, 5 }) |stream_rows| {
        var mock: Mock = .{ .stream_rows = stream_rows };
        var output = try run(&mock, input.written(), .{});
        defer output.deinit();
        const observed = try tags(std.testing.allocator, output.written());
        defer std.testing.allocator.free(observed);
        try std.testing.expect(std.mem.indexOfScalar(u8, observed, 'E') == null);
        try std.testing.expectEqual(@as(usize, 5), mock.lake_count);
        for ([_]usize{ 0, 2, 3 }) |i| {
            try std.testing.expectEqual(@as(u64, 10), mock.read_log[i].after_write.?.wal_lsn);
            try std.testing.expectEqual(@as(?u32, 0), mock.read_log[i].wait_ms);
        }
        try std.testing.expect(mock.read_log[1].after_write == null);
        try std.testing.expectEqual(@as(?u32, 100), mock.read_log[1].wait_ms);
        try std.testing.expect(mock.read_log[4].after_write == null);
        try std.testing.expect(mock.read_log[4].visibility == null);
    }
}

test "pgwire cached plans rebind before execution and reject changed row contracts before admission" {
    for ([_]bool{ false, true }) |sql_prepare| {
        for (0..3) |change| {
            var input = std.Io.Writer.Allocating.init(std.testing.allocator);
            defer input.deinit();
            try startup(&input.writer);
            if (sql_prepare) {
                try frame(&input.writer, 'Q', "PREPARE cached(bigint) AS SELECT $1\x00");
                try frame(&input.writer, 'Q', "EXECUTE cached(7)\x00");
            } else {
                try parse(&input.writer, "cached", "SELECT $1", true);
                try bind(&input.writer, "portal", "cached", 7);
                try execute(&input.writer, "portal", 0);
                try frame(&input.writer, 'S', "");
            }
            try frame(&input.writer, 'X', "");
            var mock = Mock{ .catalog_rebind = true, .cached_shape_change = change == 1, .cached_rename = change == 2 };
            var output = try run(&mock, input.written(), .{});
            defer output.deinit();
            try std.testing.expectEqual(@as(usize, if (change != 0) 0 else 1), mock.executions);
            if (change != 0) {
                try std.testing.expect(std.mem.indexOf(u8, output.written(), "0A000") != null);
                try std.testing.expect(std.mem.indexOf(u8, output.written(), "cached plan must not change result type") != null);
            } else {
                try std.testing.expect(mock.saw_binding_guard);
                try std.testing.expect(std.mem.indexOf(u8, output.written(), "SERROR") == null);
            }
        }
    }
}

test "pgwire receipt budget survives simple SQL prepared and extended streaming fallback" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try frame(&input.writer, 'Q', "SET antfly.read_requirements = '{\"visibility\":\"committed\",\"after_write\":{\"table_id\":2,\"object_generation\":3,\"wal_lsn\":10},\"wait_ms\":100}'\x00");
    try frame(&input.writer, 'Q', "SELECT n FROM t\x00");
    try frame(&input.writer, 'Q', "SELECT n FROM t\x00");
    try frame(&input.writer, 'Q', "PREPARE sql_cached AS SELECT n FROM t\x00");
    try frame(&input.writer, 'Q', "EXECUTE sql_cached\x00");
    try parse(&input.writer, "extended", "SELECT n FROM t", false);
    try bind(&input.writer, "portal", "extended", null);
    try execute(&input.writer, "portal", 0);
    try frame(&input.writer, 'S', "");
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .receipt_budget_fallback = true };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    const observed = try tags(std.testing.allocator, output.written());
    defer std.testing.allocator.free(observed);
    try std.testing.expect(std.mem.indexOfScalar(u8, observed, 'E') == null);
    try std.testing.expectEqual(@as(usize, 4), mock.receipt_budget_fallbacks);
}

test "pgwire typed cells match column-aware materialized text and binary frames" {
    const a = std.testing.allocator;
    const sources = @import("antfly_local_sources");
    var array = try sources.sql_array_text.decode(a, .int32, "[-1:1]={1,NULL,7}", .{});
    defer array.deinit();
    var numeric_context: sources.sql_numeric_value.Context = .{ .alloc = a };
    const numeric_digits: [1000]u8 = @splat('7');
    const numeric_text = numeric_digits ++ ".123456789";
    var numeric = try sources.sql_numeric_value.parse(&numeric_context, numeric_text);
    defer numeric.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const row = [_]std.json.Value{
        .{ .integer = 32767 },       .{ .integer = 2147483647 },                                                  .{ .float = 1.25 },
        .{ .string = numeric_text }, try sources.sql_array_wire.toJsonLeaky(arena.allocator(), array.value, .{}),
    };
    const columns = [_]backend.Column{
        .{ .name = "s", .type = .integer, .element_type = .int16 },
        .{ .name = "i", .type = .integer, .element_type = .int32 },
        .{ .name = "f", .type = .number, .element_type = .float32 },
        .{ .name = "n", .type = .number, .element_type = .numeric },
        .{ .name = "a", .type = .array, .element_type = .int32 },
    };
    const Reader = struct {
        row: []const std.json.Value,
        array: *const sources.sql_array_value.Value,
        numeric: *const sources.sql_numeric_value.Value,
        fn read(raw: *anyopaque, _: std.mem.Allocator, _: usize, column: usize) !backend.Cell {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return switch (column) {
                3 => .{ .numeric = self.numeric, .sql_null = false },
                4 => .{ .array = self.array, .sql_null = false },
                else => .{ .value = self.row[column], .sql_null = false },
            };
        }
    };
    var reader: Reader = .{ .row = &row, .array = &array.value, .numeric = &numeric.value };
    for ([_]bool{ false, true }) |binary| {
        var input: std.Io.Writer.Allocating = .init(a);
        defer input.deinit();
        try startup(&input.writer);
        if (!binary) try frame(&input.writer, 'Q', "SELECT cells\x00") else {
            try parse(&input.writer, "q", "SELECT cells", false);
            try bind(&input.writer, "p", "q", null);
            try execute(&input.writer, "p", 0);
            try frame(&input.writer, 'S', "");
        }
        try frame(&input.writer, 'X', "");
        var rows_mock: Mock = .{ .result_override = .{ .columns = &columns, .rows = &.{&row}, .command_tag = "SELECT 1" } };
        var cells_mock: Mock = .{ .result_override = .{ .columns = &columns, .cells = .{ .context = &reader, .count = 1, .width = columns.len, .read = Reader.read }, .command_tag = "SELECT 1" } };
        var rows = try run(&rows_mock, input.written(), .{});
        defer rows.deinit();
        var cells = try run(&cells_mock, input.written(), .{});
        defer cells.deinit();
        try std.testing.expectEqualSlices(u8, rows.written(), cells.written());
        const messages = try tags(a, cells.written());
        defer a.free(messages);
        try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, messages, "D"));
        try std.testing.expectEqual(@as(usize, 0), std.mem.count(u8, messages, "E"));
        std.debug.print("PGWIRE_TYPED_COLUMNS binary={} columns=5 identical_frames=true native_array_numeric=true\n", .{binary});
        // Both representations enforce the frame before emitting any DataRow.
        // Admit startup, RowDescription and ErrorResponse; reject the large
        // numeric DataRow in both text and binary representations.
        var small_rows = try run(&rows_mock, input.written(), .{ .frame_bytes = 256 });
        defer small_rows.deinit();
        var small_cells = try run(&cells_mock, input.written(), .{ .frame_bytes = 256 });
        defer small_cells.deinit();
        const failures = try tags(a, small_cells.written());
        defer a.free(failures);
        try std.testing.expectEqual(@as(usize, 0), std.mem.count(u8, failures, "D"));
        try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, failures, "E"));
    }
}

test "pgwire PostgreSQL cursor oracle preserves binary scroll hold and Bind format overrides" {
    const oracle = @import("cursor_reference_test_support.zig");
    const a = std.testing.allocator;
    const reference = try std.json.parseFromSlice(oracle.Reference, a, oracle.bytes, .{});
    defer reference.deinit();
    try std.testing.expectEqualStrings("sql-0049", reference.value.original_id);
    for (reference.value.profiles) |profile| {
        var input = std.Io.Writer.Allocating.init(a);
        defer input.deinit();
        try oracle.input(a, &input.writer, profile, "tester", "secret", "db");
        var mock: Mock = .{ .stream_rows = 5, .stream_definitions = &.{.{ .name = "id", .type = .integer }} };
        var output = try run(&mock, input.written(), .{ .result_rows = 2 });
        defer output.deinit();
        try oracle.verify(a, output.written(), profile);
        try std.testing.expectEqual(@as(usize, 1), mock.stream_closes);
        try std.testing.expectEqual(@as(usize, 0), mock.stream_live_pages);
        // Every profile drains its rows, releasing snapshot resources while
        // retaining cursor authority to validate the next FETCH.
        try std.testing.expectEqual(@as(usize, 1), mock.stream_detaches);
    }
}

test "pgwire extended FETCH suspends without duplicating scroll rows and MOVE ignores row limit" {
    const a = std.testing.allocator;
    for ([_]bool{ false, true }) |binary| {
        var input = std.Io.Writer.Allocating.init(a);
        defer input.deinit();
        try startup(&input.writer);
        try frame(&input.writer, 'Q', "BEGIN\x00");
        try frame(&input.writer, 'Q', if (binary) "DECLARE rows BINARY SCROLL CURSOR FOR SELECT n FROM t\x00" else "DECLARE rows SCROLL CURSOR FOR SELECT n FROM t\x00");
        try parse(&input.writer, "fetch", "FETCH FORWARD 4 FROM rows", false);
        try bind(&input.writer, "fetch_portal", "fetch", null);
        try frame(&input.writer, 'D', "Pfetch_portal\x00");
        try execute(&input.writer, "fetch_portal", 2);
        try execute(&input.writer, "fetch_portal", 1);
        try execute(&input.writer, "fetch_portal", 2);
        try parse(&input.writer, "back", "FETCH BACKWARD 3 FROM rows", false);
        try bind(&input.writer, "back_portal", "back", null);
        try execute(&input.writer, "back_portal", 1);
        try execute(&input.writer, "back_portal", 1);
        try execute(&input.writer, "back_portal", 1);
        try parse(&input.writer, "move", "MOVE FORWARD 4 FROM rows", false);
        try bind(&input.writer, "move_portal", "move", null);
        try execute(&input.writer, "move_portal", 1);
        try frame(&input.writer, 'Q', "FETCH NEXT FROM rows\x00");
        try frame(&input.writer, 'Q', "ROLLBACK\x00");
        try frame(&input.writer, 'X', "");
        var mock: Mock = .{ .stream_rows = 8 };
        var output = try run(&mock, input.written(), .{ .result_rows = 2 });
        defer output.deinit();
        var messages: protocol.Cursor = .{ .bytes = output.written() };
        const expected = [_]i64{ 0, 1, 2, 3, 2, 1, 0, 5 };
        var rows: usize = 0;
        var suspended: usize = 0;
        var fetches: usize = 0;
        var moves: usize = 0;
        while (messages.offset < messages.bytes.len) {
            const tag = try messages.int(u8);
            const size = try messages.int(u32);
            var body: protocol.Cursor = .{ .bytes = try messages.take(size - 4) };
            try std.testing.expect(tag != 'E');
            if (tag == 's') suspended += 1;
            if (tag == 'C') {
                const command = try body.string();
                if (std.mem.eql(u8, command, "FETCH 1")) fetches += 1;
                if (std.mem.eql(u8, command, "MOVE 4")) moves += 1;
            }
            if (tag == 'D') {
                try std.testing.expect(rows < expected.len);
                try std.testing.expectEqual(@as(u16, 1), try body.int(u16));
                const len = try body.int(u32);
                const value = if (rows == expected.len - 1 and !binary)
                    try std.fmt.parseInt(i64, try body.take(len), 10)
                else value: {
                    try std.testing.expectEqual(@as(u32, 8), len);
                    break :value try body.int(i64);
                };
                try std.testing.expectEqual(expected[rows], value);
                rows += 1;
            }
        }
        try std.testing.expectEqual(expected.len, rows);
        try std.testing.expectEqual(@as(usize, 4), suspended);
        try std.testing.expectEqual(@as(usize, 3), fetches);
        try std.testing.expectEqual(@as(usize, 1), moves);
    }
}

test "pgwire suspended FETCH retains evaluated rows after cursor close and name reuse" {
    const oracle = @import("cursor_reference_test_support.zig");
    const a = std.testing.allocator;
    for ([_]bool{ false, true }) |scroll| {
        var input = std.Io.Writer.Allocating.init(a);
        defer input.deinit();
        try oracle.suspendedInput(a, &input.writer, scroll, "tester", "secret", "db");
        var mock: Mock = .{ .stream_rows = 5, .stream_definitions = &.{.{ .name = "id", .type = .integer }} };
        var output = try run(&mock, input.written(), .{});
        defer output.deinit();
        try oracle.verifySuspended(output.written());
        try std.testing.expectEqual(@as(usize, 2), mock.stream_closes);
    }
}

test "pgwire binary held cursor extended FETCH preserves revocation and commit ambiguity fences" {
    const a = std.testing.allocator;
    for ([_]bool{ false, true }) |unknown| {
        var input = std.Io.Writer.Allocating.init(a);
        defer input.deinit();
        try startup(&input.writer);
        try frame(&input.writer, 'Q', "BEGIN\x00");
        try frame(&input.writer, 'Q', "DECLARE rows BINARY SCROLL CURSOR WITH HOLD FOR SELECT n FROM t\x00");
        try parse(&input.writer, "fetch", "FETCH ALL FROM rows", false);
        try frame(&input.writer, 'Q', "COMMIT\x00");
        try bind(&input.writer, "fetch_portal", "fetch", null);
        try execute(&input.writer, "fetch_portal", 1);
        try frame(&input.writer, 'S', "");
        try frame(&input.writer, 'X', "");
        var mock: Mock = .{ .stream_rows = 5, .unknown_commit = unknown, .revoke_after_commit = !unknown };
        var output = try run(&mock, input.written(), .{});
        defer output.deinit();
        const messages = try tags(a, output.written());
        defer a.free(messages);
        try std.testing.expectEqual(@as(usize, 0), std.mem.count(u8, messages, "D"));
        try std.testing.expect(std.mem.count(u8, messages, "E") >= 1);
        try std.testing.expectEqual(@as(usize, 1), mock.stream_closes);
        try std.testing.expectEqual(@as(usize, 0), mock.stream_live_pages);
    }
}

test "pgwire DECLARE rejects mutation result shapes before any execution or stream admission" {
    const a = std.testing.allocator;
    for ([_]bool{ false, true }) |extended| {
        var input = std.Io.Writer.Allocating.init(a);
        defer input.deinit();
        try startup(&input.writer);
        try frame(&input.writer, 'Q', "BEGIN\x00");
        const declaration = "DECLARE rows BINARY SCROLL CURSOR FOR DELETE FROM t RETURNING n";
        if (extended) {
            try parse(&input.writer, "bad", declaration, false);
            try bind(&input.writer, "bad_portal", "bad", null);
            try execute(&input.writer, "bad_portal", 0);
            try frame(&input.writer, 'S', "");
        } else {
            const terminated = try std.fmt.allocPrint(a, "{s}\x00", .{declaration});
            defer a.free(terminated);
            try frame(&input.writer, 'Q', terminated);
        }
        try frame(&input.writer, 'Q', "ROLLBACK\x00");
        try frame(&input.writer, 'X', "");
        var mock: Mock = .{ .cursor_readable = false };
        var output = try run(&mock, input.written(), .{});
        defer output.deinit();
        try std.testing.expect(std.mem.indexOf(u8, output.written(), "42601") != null);
        try std.testing.expectEqual(@as(usize, 2), mock.executions);
        try std.testing.expectEqual(@as(usize, 0), mock.stream_pulls);
        try std.testing.expectEqual(@as(usize, 0), mock.stream_closes);
    }
}

test "pgwire extended DECLARE and CLOSE retain native cursor ownership without replay" {
    const a = std.testing.allocator;
    var input = std.Io.Writer.Allocating.init(a);
    defer input.deinit();
    try startup(&input.writer);
    try frame(&input.writer, 'Q', "BEGIN\x00");
    try parse(&input.writer, "decl", "DECLARE rows BINARY SCROLL CURSOR FOR SELECT n FROM t", false);
    try bind(&input.writer, "declaration", "decl", null);
    try execute(&input.writer, "declaration", 0);
    try frame(&input.writer, 'S', "");
    try parse(&input.writer, "fetch", "FETCH FORWARD 2 FROM rows", false);
    try bind(&input.writer, "fetch_portal", "fetch", null);
    try execute(&input.writer, "fetch_portal", 1);
    try execute(&input.writer, "fetch_portal", 0);
    try parse(&input.writer, "close", "CLOSE rows", false);
    try bind(&input.writer, "close_portal", "close", null);
    try execute(&input.writer, "close_portal", 0);
    try frame(&input.writer, 'S', "");
    try frame(&input.writer, 'Q', "ROLLBACK\x00");
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .stream_rows = 4 };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    const messages = try tags(a, output.written());
    defer a.free(messages);
    try std.testing.expectEqual(@as(usize, 0), std.mem.count(u8, messages, "E"));
    try std.testing.expectEqual(@as(usize, 2), std.mem.count(u8, messages, "D"));
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, messages, "s"));
    try std.testing.expectEqual(@as(usize, 1), mock.stream_closes);
    try std.testing.expectEqual(@as(usize, 2), mock.executions);
}

test "pgwire extended FETCH quota failure exposes no partial rows or successful completion" {
    const a = std.testing.allocator;
    var input = std.Io.Writer.Allocating.init(a);
    defer input.deinit();
    try startup(&input.writer);
    try frame(&input.writer, 'Q', "BEGIN\x00");
    try frame(&input.writer, 'Q', "DECLARE rows BINARY NO SCROLL CURSOR FOR SELECT n FROM t\x00");
    try parse(&input.writer, "fetch", "FETCH ALL FROM rows", false);
    try bind(&input.writer, "fetch_portal", "fetch", null);
    try execute(&input.writer, "fetch_portal", 1);
    try frame(&input.writer, 'S', "");
    try frame(&input.writer, 'Q', "ROLLBACK\x00");
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .stream_rows = 100 };
    var output = try run(&mock, input.written(), .{ .cursor_rows = 3, .result_rows = 2 });
    defer output.deinit();
    const messages = try tags(a, output.written());
    defer a.free(messages);
    try std.testing.expectEqual(@as(usize, 0), std.mem.count(u8, messages, "D"));
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, messages, "E"));
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "54000") != null);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "FETCH ") == null);
    try std.testing.expectEqual(@as(usize, 1), mock.stream_closes);
    try std.testing.expectEqual(@as(usize, 0), mock.stream_live_pages);
}

test "pgwire materialized FETCH cannot emit continuation rows in a failed transaction" {
    const oracle = @import("cursor_reference_test_support.zig");
    const a = std.testing.allocator;
    for ([_]bool{ false, true }) |scroll| {
        var input = std.Io.Writer.Allocating.init(a);
        defer input.deinit();
        try oracle.failedInput(a, &input.writer, scroll, "tester", "secret", "db");
        var mock: Mock = .{ .stream_rows = 5, .stream_definitions = &.{.{ .name = "id", .type = .integer }} };
        var output = try run(&mock, input.written(), .{});
        defer output.deinit();
        try oracle.verifyFailed(output.written());
        try std.testing.expectEqual(@as(usize, 1), mock.stream_closes);
    }
}

test "pgwire COPY input batches transactional typed rows across simple and extended fragmented streams" {
    const a = std.testing.allocator;
    for ([_]bool{ true, false }) |simple| for ([_]@import("copy_out.zig").Options{ .{}, .{ .format = .csv, .header = true }, .{ .format = .binary } }) |options| {
        var input: std.Io.Writer.Allocating = .init(a);
        defer input.deinit();
        try startup(&input.writer);
        if (simple) try frame(&input.writer, 'Q', "COPY t FROM STDIN\x00") else {
            try parse(&input.writer, "q", "COPY t FROM STDIN", false);
            try bind(&input.writer, "p", "q", null);
            try frame(&input.writer, 'D', "Pp\x00");
            try execute(&input.writer, "p", 1);
            // libpq can pipeline Sync before waiting for CopyInResponse.
            try frame(&input.writer, 'S', "");
        }
        var arena: std.heap.ArenaAllocator = .init(a);
        defer arena.deinit();
        var encoder = try @import("copy_out.zig").Encoder.init(a, arena.allocator(), &.{.{ .name = "n", .type = .integer }}, options, 1024);
        defer encoder.deinit();
        var payload: std.Io.Writer.Allocating = .init(a);
        defer payload.deinit();
        try encoder.start(&payload.writer);
        for (0..300) |i| try encoder.row(arena.allocator(), &payload.writer, .{ .columns = encoder.columns, .rows = &.{&.{.{ .integer = @intCast(i) }}}, .command_tag = "SELECT" }, 0);
        try encoder.finish(&payload.writer);
        // Single-byte frames cover length words, UTF8 and row boundaries.
        for (payload.written()) |byte| try frame(&input.writer, 'd', &.{byte});
        try frame(&input.writer, 'c', "");
        try frame(&input.writer, 'X', "");
        var mock: Mock = .{ .copy_in = options };
        var output = try run(&mock, input.written(), .{});
        defer output.deinit();
        const messages = try tags(a, output.written());
        defer a.free(messages);
        if (std.mem.count(u8, messages, "E") != 0) std.debug.print("COPY input simple={} format={s} errors={d}\n", .{ simple, @tagName(options.format), std.mem.count(u8, messages, "E") });
        try std.testing.expectEqual(@as(usize, 0), std.mem.count(u8, messages, "E"));
        try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, messages, "G"));
        try std.testing.expectEqual(@as(usize, 2), std.mem.count(u8, messages, "Z"));
        try std.testing.expect(std.mem.indexOf(u8, output.written(), "COPY 300\x00") != null);
        try std.testing.expectEqual(@as(usize, 300), mock.copy_committed);
        try std.testing.expectEqual(@as(usize, 0), mock.copy_staged);
        try std.testing.expectEqual(@as(usize, 3), mock.copy_batches);
        try std.testing.expectEqual(@as(i64, 44850), mock.copy_sum);
    };
}

test "pgwire COPY FREEZE requires generation admission before the handshake" {
    const a = std.testing.allocator;
    const Reference = struct { freeze: struct { id: []const u8, sql: []const u8 } };
    const reference = try std.json.parseFromSlice(Reference, a, @embedFile("fixtures/copy_input_reference.json"), .{ .ignore_unknown_fields = true });
    defer reference.deinit();
    try std.testing.expectEqualStrings("sql-0372", reference.value.freeze.id);
    const sql = reference.value.freeze.sql;
    for ([_]bool{ true, false }) |simple| {
        var input: std.Io.Writer.Allocating = .init(a);
        defer input.deinit();
        try startup(&input.writer);
        if (simple) {
            const query = try std.fmt.allocPrintSentinel(a, "{s}", .{sql}, 0);
            defer a.free(query);
            try frame(&input.writer, 'Q', query[0 .. query.len + 1]);
        } else {
            try parse(&input.writer, "q", sql, false);
            try bind(&input.writer, "p", "q", null);
            try frame(&input.writer, 'D', "Pp\x00");
            try execute(&input.writer, "p", 0);
            try frame(&input.writer, 'S', "");
        }
        try frame(&input.writer, 'X', "");
        var mock: Mock = .{ .copy_in = .{ .freeze = true } };
        var output = try run(&mock, input.written(), .{});
        defer output.deinit();
        const messages = try tags(a, output.written());
        defer a.free(messages);
        try std.testing.expectEqual(@as(usize, 0), std.mem.count(u8, messages, "G"));
        try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, messages, "E"));
        try std.testing.expectEqual(@as(usize, 0), mock.executions);
        try std.testing.expectEqual(@as(usize, 0), mock.copy_batches);
        if (!simple) try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, messages, "n"));
    }
}

test "pgwire rejects a COPY frame at saturation and can read the next query" {
    const io = std.testing.io;
    var mock: Mock = .{ .copy_in = .{} };
    var listener = try @import("server.zig").start(std.testing.allocator, .{ .io = io, .backend = mock.source(), .bind_port = 0 });
    defer listener.deinit();
    const client = try listener.address().connect(io, .{ .mode = .stream });
    defer client.close(io);
    var buf: [1024]u8 = undefined;
    var reader = client.reader(io, &buf);
    _ = try clientStartup(client, &reader.interface);
    var writer = client.writer(io, &.{});
    try frame(&writer.interface, 'Q', "COPY t FROM STDIN\x00");
    try writer.interface.flush();
    var ready_for_copy = try replicationRead(&reader.interface);
    defer ready_for_copy.deinit();
    try std.testing.expectEqual(@as(u8, 'G'), ready_for_copy.tag);
    {
        const memory = &listener.state.?.memory;
        const available = memory.limit - memory.used.load(.acquire);
        try std.testing.expect(memory.reserve(available));
        defer memory.release(available);
        const rejected: [2048]u8 = @splat('1');
        try frame(&writer.interface, 'd', &rejected);
        try frame(&writer.interface, 'c', "");
        try writer.interface.flush();
        try expectPoolReady(&reader.interface, 'I', "53200");
    }
    try frame(&writer.interface, 'Q', "SELECT 1\x00");
    try writer.interface.flush();
    try expectPoolReady(&reader.interface, 'I', null);
}

test "pgwire trusted envelope renews inside COPY without changing a fragmented row" {
    const a = std.testing.allocator;
    const token = try a.alloc(u8, backend.max_renewal_payload);
    defer a.free(token);
    @memset(token, 'r');
    token[token.len - 1] = 0;
    for ([_]bool{ true, false }) |valid| {
        var input: std.Io.Writer.Allocating = .init(a);
        defer input.deinit();
        try startup(&input.writer);
        try frame(&input.writer, 'Q', "COPY t FROM STDIN\x00");
        for (0..128) |_| try frame(&input.writer, 'd', "1\n");
        try frame(&input.writer, 'd', "4");
        try frame(&input.writer, 'p', if (valid) token else "expired\x00");
        try frame(&input.writer, 'd', "2\n");
        try frame(&input.writer, 'c', "");
        try frame(&input.writer, 'X', "");
        var mock: Mock = .{ .copy_in = .{}, .renewable_auth = true, .renewal_token = token[0 .. token.len - 1] };
        if (!valid) {
            try std.testing.expectError(error.Unauthorized, run(&mock, input.written(), .{}));
            try std.testing.expectEqual(0, mock.copy_committed);
            try std.testing.expectEqual(1, mock.copy_rollbacks);
        } else {
            var output = try run(&mock, input.written(), .{});
            defer output.deinit();
            try std.testing.expectEqual(1, mock.renewals);
            try std.testing.expectEqual(129, mock.copy_committed);
            try std.testing.expectEqual(170, mock.copy_sum);
        }
        try std.testing.expectEqual(0, mock.copy_staged);
    }
}

test "pgwire trusted envelope checks the header before reading an oversized password" {
    const a = std.testing.allocator;
    for ([_]bool{ true, false }) |initial| {
        var input: std.Io.Writer.Allocating = .init(a);
        defer input.deinit();
        try startup(&input.writer);
        if (initial) input.writer.end -= 5 + "secret\x00".len;
        try input.writer.writeByte('p');
        try input.writer.writeInt(u32, backend.max_renewal_payload + 5, .big);
        var mock: Mock = .{ .renewable_auth = true };
        try std.testing.expectError(error.ProtocolViolation, run(&mock, input.written(), .{}));
        try std.testing.expectEqual(0, mock.renewals);
    }
}

test "pgwire COPY input aborts an implicit transaction after a staged batch and drains queued data" {
    const a = std.testing.allocator;
    for ([_]bool{ true, false }) |copy_fail| {
        var input: std.Io.Writer.Allocating = .init(a);
        defer input.deinit();
        try startup(&input.writer);
        try frame(&input.writer, 'Q', "COPY t FROM STDIN\x00");
        for (0..128) |_| try frame(&input.writer, 'd', "1\n");
        if (copy_fail) try frame(&input.writer, 'f', "client canceled\x00") else {
            try frame(&input.writer, 'd', "too\tmany\n");
            try frame(&input.writer, 'd', "already queued\n");
            try frame(&input.writer, 'c', "");
        }
        try frame(&input.writer, 'Q', "SELECT 1\x00");
        try frame(&input.writer, 'X', "");
        var mock: Mock = .{ .copy_in = .{} };
        var output = try run(&mock, input.written(), .{});
        defer output.deinit();
        const messages = try tags(a, output.written());
        defer a.free(messages);
        try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, messages, "E"));
        try std.testing.expectEqual(@as(usize, 0), mock.copy_committed);
        try std.testing.expectEqual(@as(usize, 0), mock.copy_staged);
        try std.testing.expectEqual(@as(usize, 1), mock.copy_batches);
        try std.testing.expectEqual(@as(usize, 1), mock.copy_rollbacks);
        try std.testing.expect(std.mem.indexOf(u8, output.written(), if (copy_fail) "57014" else "22P04") != null);
    }
}

test "pgwire COPY input preserves independent SQL and JSON null provenance in native batches" {
    const a = std.testing.allocator;
    var input: std.Io.Writer.Allocating = .init(a);
    defer input.deinit();
    try startup(&input.writer);
    try frame(&input.writer, 'Q', "COPY t FROM STDIN\x00");
    try frame(&input.writer, 'd', "\\N\nnull\n{\"x\":1}\n");
    try frame(&input.writer, 'c', "");
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .copy_in = .{}, .stream_definitions = &.{.{ .name = "j", .type = .json }} };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    try std.testing.expectEqual(@as(usize, 3), mock.copy_committed);
    try std.testing.expectEqual(@as(usize, 1), mock.copy_sql_nulls);
    try std.testing.expectEqual(@as(usize, 1), mock.copy_json_nulls);
}

test "pgwire COPY local input failure marks an explicit transaction failed after staged batches" {
    const a = std.testing.allocator;
    var input: std.Io.Writer.Allocating = .init(a);
    defer input.deinit();
    try startup(&input.writer);
    try frame(&input.writer, 'Q', "BEGIN\x00");
    try frame(&input.writer, 'Q', "COPY t FROM STDIN\x00");
    for (0..128) |_| try frame(&input.writer, 'd', "1\n");
    try frame(&input.writer, 'd', "too\tmany\n");
    try frame(&input.writer, 'c', "");
    try frame(&input.writer, 'Q', "ROLLBACK\x00");
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .copy_in = .{} };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    try std.testing.expectEqual(@as(usize, 1), mock.failed_transactions);
    try std.testing.expectEqual(@as(usize, 0), mock.copy_committed);
    try std.testing.expectEqual(@as(usize, 0), mock.copy_staged);
    try std.testing.expectEqual(@as(usize, 1), mock.copy_rollbacks);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "Z\x00\x00\x00\x05E") != null);
}

test "pgwire COPY input ignores only conversion failures with bounded rejection and notices" {
    const a = std.testing.allocator;
    for ([_]@import("copy_out.zig").Options{
        .{ .on_error = .ignore },
        .{ .on_error = .ignore, .log_verbosity = .verbose },
        .{ .on_error = .ignore, .log_verbosity = .silent },
        .{ .on_error = .ignore, .reject_limit = 1 },
    }) |options| {
        var input: std.Io.Writer.Allocating = .init(a);
        defer input.deinit();
        try startup(&input.writer);
        try frame(&input.writer, 'Q', "COPY t FROM STDIN\x00");
        for (0..128) |_| try frame(&input.writer, 'd', "1\n");
        try frame(&input.writer, 'd', "bad\n2\n99999999999999999999999999\n3\n");
        try frame(&input.writer, 'c', "");
        try frame(&input.writer, 'X', "");
        var mock: Mock = .{ .copy_in = options };
        var output = try run(&mock, input.written(), .{});
        defer output.deinit();
        const messages = try tags(a, output.written());
        defer a.free(messages);
        if (options.reject_limit != null) {
            try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, messages, "E"));
            try std.testing.expect(std.mem.indexOf(u8, output.written(), "REJECT_LIMIT (1)") != null);
            try std.testing.expectEqual(@as(usize, 0), mock.copy_committed);
            try std.testing.expectEqual(@as(usize, 1), mock.copy_rollbacks);
            try std.testing.expect(std.mem.indexOf(u8, output.written(), "22P02") != null);
        } else {
            try std.testing.expectEqual(@as(usize, 0), std.mem.count(u8, messages, "E"));
            try std.testing.expectEqual(@as(usize, 130), mock.copy_committed);
            try std.testing.expectEqual(@as(usize, 2), mock.copy_batches);
            try std.testing.expectEqual(@as(usize, switch (options.log_verbosity) {
                .default => 1,
                .verbose => 3,
                .silent => 0,
            }), std.mem.count(u8, messages, "N"));
        }
    }
}

test "pgwire COPY input option admission matches independent PostgreSQL contracts" {
    const a = std.testing.allocator;
    const Reference = struct { option_checks: []const struct { sql: []const u8, sqlstate: ?[]const u8 } };
    const reference = try std.json.parseFromSlice(Reference, a, @embedFile("fixtures/copy_input_reference.json"), .{ .ignore_unknown_fields = true });
    defer reference.deinit();
    const local = @import("antfly_local_sources");
    for (reference.value.option_checks) |check| {
        var compiled = local.sql_compiler.compile(a, check.sql, .{}) catch |err| {
            errdefer std.debug.print("COPY option contract sql={s} err={s}\n", .{ check.sql, @errorName(err) });
            try std.testing.expectEqualStrings(check.sqlstate orelse return error.UnexpectedCopyOptionRejection, local.sql_errors.describe(err).code);
            continue;
        };
        defer compiled.deinit();
        if (check.sqlstate != null) {
            std.debug.print("COPY option unexpectedly admitted sql={s}\n", .{check.sql});
            return error.UnexpectedCopyOptionAdmission;
        }
    }
}

test "pgwire COPY input preserves earlier native error ordering without retrying admission" {
    const a = std.testing.allocator;
    for ([_]usize{ 1, 128 }) |count| for ([_]anyerror{ error.UniqueConstraintViolation, error.SqlInvalidTextRepresentation, error.SqlMutationOutcomeUnknown }) |failure| {
        var input: std.Io.Writer.Allocating = .init(a);
        defer input.deinit();
        try startup(&input.writer);
        try frame(&input.writer, 'Q', "COPY t FROM STDIN\x00");
        for (0..count) |_| try frame(&input.writer, 'd', "1\n");
        try frame(&input.writer, 'd', "malformed\textra\n");
        try frame(&input.writer, 'c', "");
        try frame(&input.writer, 'X', "");
        var mock: Mock = .{ .copy_in = .{}, .copy_batch_error = failure };
        var output = try run(&mock, input.written(), .{});
        defer output.deinit();
        try std.testing.expectEqual(@as(usize, 1), mock.copy_batches);
        try std.testing.expectEqual(@as(usize, 1), mock.copy_rollbacks);
        try std.testing.expectEqual(@as(usize, 0), mock.copy_committed);
        try std.testing.expect(std.mem.indexOf(u8, output.written(), @import("antfly_local_sources").sql_errors.describe(failure).code) != null);
        try std.testing.expect(std.mem.indexOf(u8, output.written(), "22P04") == null);
    };
}

test "pgwire COPY prepared predicate arguments remain separate from imported row arguments" {
    const a = std.testing.allocator;
    var input: std.Io.Writer.Allocating = .init(a);
    defer input.deinit();
    try startup(&input.writer);
    try parse(&input.writer, "q", "COPY t FROM STDIN WHERE n > $1", true);
    try bind(&input.writer, "p", "q", 10);
    try execute(&input.writer, "p", 0);
    try frame(&input.writer, 'S', "");
    try frame(&input.writer, 'd', "11\n12\n");
    try frame(&input.writer, 'c', "");
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .copy_in = .{}, .copy_predicate = true, .native_parameters = true };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    const messages = try tags(a, output.written());
    defer a.free(messages);
    try std.testing.expectEqual(@as(usize, 0), std.mem.count(u8, messages, "E"));
    try std.testing.expectEqual(@as(i64, 23), mock.copy_sum);
    try std.testing.expectEqual(@as(usize, 2), mock.copy_committed);
    try std.testing.expectEqual(@as(usize, 1), mock.copy_batches);
}

test "pgwire procedure notices survive failing statement arenas and precede the error frame" {
    var input: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try frame(&input.writer, 'Q', "CALL fail()\x00");
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .procedure_notice_failure = true };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    const observed = try tags(std.testing.allocator, output.written());
    defer std.testing.allocator.free(observed);
    try std.testing.expect(std.mem.endsWith(u8, observed, "NEZ"));
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "SNOTICE\x00C00000\x00Mbefore failure\x00") != null);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "C22012\x00") != null);
}

test "SQL named enum pgwire Parse Bind close statement and execute retain exact OIDs and labels" {
    const a = std.testing.allocator;
    const scalar = @import("antfly_local_sources").sql_scalar;
    var definition = try scalar.EnumTypes.Owned.create(a, &.{ "z", "a", "" });
    defer definition.deinit();
    const record: scalar.EnumTypes.Record = .{ .identity = try scalar.EnumTypes.Identity.init(7, 2, 1, @splat(3)), .definition = definition.definition, .owner = .auth_disabled };
    var view = try scalar.EnumValues.View.init(a, record);
    defer view.deinit(a);
    for ([_]u32{ 0, record.identity.oid }) |declared| for ([_]u16{ 0, 1 }) |format| for ([_]bool{ false, true }) |is_null| {
        var input: std.Io.Writer.Allocating = .init(a);
        defer input.deinit();
        try startup(&input.writer);
        var p: std.Io.Writer.Allocating = .init(a);
        defer p.deinit();
        try p.writer.writeAll("q\x00SELECT $1\x00");
        try p.writer.writeInt(u16, 1, .big);
        try p.writer.writeInt(u32, declared, .big);
        try frame(&input.writer, 'P', p.written());
        try frame(&input.writer, 'D', "Sq\x00");
        var b: std.Io.Writer.Allocating = .init(a);
        defer b.deinit();
        try b.writer.writeAll("p\x00q\x00");
        try b.writer.writeInt(u16, 1, .big);
        try b.writer.writeInt(u16, format, .big);
        try b.writer.writeInt(u16, 1, .big);
        try b.writer.writeInt(i32, if (is_null) -1 else 1, .big);
        if (!is_null) try b.writer.writeByte('z');
        try b.writer.writeInt(u16, 1, .big);
        try b.writer.writeInt(u16, format, .big);
        try frame(&input.writer, 'B', b.written());
        try frame(&input.writer, 'C', "Sq\x00");
        try execute(&input.writer, "p", 0);
        try frame(&input.writer, 'S', "");
        try frame(&input.writer, 'X', "");
        var mock: Mock = .{ .native_parameters = true, .enum_view = &view };
        var output = try run(&mock, input.written(), .{});
        defer output.deinit();
        var messages: protocol.Cursor = .{ .bytes = output.written() };
        var descriptions: usize = 0;
        var data: usize = 0;
        while (messages.offset < messages.bytes.len) {
            const tag = try messages.int(u8);
            const length = try messages.int(u32);
            var payload: protocol.Cursor = .{ .bytes = try messages.take(length - 4) };
            if (tag == 'E') {
                std.debug.print("enum wire error={s}\n", .{payload.bytes});
                return error.UnexpectedEnumParameterError;
            }
            if (tag == 't') {
                descriptions += 1;
                try std.testing.expectEqual(@as(u16, 1), try payload.int(u16));
                try std.testing.expectEqual(record.identity.oid, try payload.int(u32));
            }
            if (tag == 'D') {
                data += 1;
                try std.testing.expectEqual(@as(u16, 1), try payload.int(u16));
                try std.testing.expectEqual(@as(i32, if (is_null) -1 else 1), try payload.int(i32));
                if (!is_null) try std.testing.expectEqualStrings("z", try payload.take(1));
            }
        }
        try std.testing.expectEqual(@as(usize, 1), descriptions);
        try std.testing.expectEqual(@as(usize, 1), data);
        try std.testing.expectEqual(@as(usize, 1), mock.executions);
    };
}

test "pgwire native sync controls preserve PostgreSQL lifetime rows command tags and warning severity" {
    const a = std.testing.allocator;
    const Reference = struct { actions: []const struct { sql: []const u8, command_tag: []const u8, rows: []const []const []const u8, notices: []const []const u8 } };
    var reference = try std.json.parseFromSlice(Reference, a, @import("antfly_local_sources").sql_parity_fixtures.sync_control_reference, .{ .ignore_unknown_fields = true });
    defer reference.deinit();
    var input = std.Io.Writer.Allocating.init(a);
    defer input.deinit();
    try startup(&input.writer);
    for (reference.value.actions) |action| {
        const text = try std.fmt.allocPrint(a, "{s}\x00", .{action.sql});
        defer a.free(text);
        try frame(&input.writer, 'Q', text);
    }
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{};
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    var ordinal: usize = 0;
    var row_count: usize = 0;
    var notice_count: usize = 0;
    var cursor: protocol.Cursor = .{ .bytes = output.written() };
    while (cursor.offset < cursor.bytes.len) {
        const tag = try cursor.int(u8);
        const length = try cursor.int(u32);
        var payload: protocol.Cursor = .{ .bytes = try cursor.take(length - 4) };
        if (tag == 'E') {
            std.debug.print("sync pgwire error ordinal={d} payload={s}\n", .{ ordinal, payload.bytes });
            return error.UnexpectedPgwireSyncError;
        }
        if (tag == 'C' or tag == 'D' or tag == 'N') {
            try std.testing.expect(ordinal < reference.value.actions.len);
            const action = reference.value.actions[ordinal];
            if (tag == 'C') {
                try std.testing.expectEqualStrings(action.command_tag, try payload.string());
                try std.testing.expectEqual(action.rows.len, row_count);
                try std.testing.expectEqual(action.notices.len, notice_count);
                ordinal += 1;
                row_count = 0;
                notice_count = 0;
            } else if (tag == 'D') {
                try std.testing.expect(row_count < action.rows.len);
                const expected = action.rows[row_count];
                try std.testing.expectEqual(@as(u16, @intCast(expected.len)), try payload.int(u16));
                for (expected) |text| try std.testing.expectEqualStrings(text, try payload.take(try payload.int(u32)));
                row_count += 1;
            } else {
                try std.testing.expect(notice_count < action.notices.len);
                var severity = false;
                var code = false;
                while (try payload.int(u8) != 0) {
                    const field = payload.bytes[payload.offset - 1];
                    const text = try payload.string();
                    if (field == 'S') {
                        try std.testing.expectEqualStrings("WARNING", text);
                        severity = true;
                    } else if (field == 'C') {
                        try std.testing.expectEqualStrings(action.notices[notice_count], text);
                        code = true;
                    }
                }
                try std.testing.expect(severity and code);
                notice_count += 1;
            }
        }
    }
    try std.testing.expectEqual(reference.value.actions.len, ordinal);
}

test "pgwire trusted renewal is private silent and preserves prepared portals" {
    const a = std.testing.allocator;
    var input: std.Io.Writer.Allocating = .init(a);
    defer input.deinit();
    try startup(&input.writer);
    try parse(&input.writer, "q", "SELECT $1", true);
    try bind(&input.writer, "p", "q", 7);
    try frame(&input.writer, 'p', "renewed\x00");
    try execute(&input.writer, "p", 0);
    try frame(&input.writer, 'S', "");
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .renewable_auth = true };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    try std.testing.expectEqual(@as(usize, 1), mock.renewals);
    try std.testing.expectEqual(@as(usize, 1), mock.authentications);
    try std.testing.expectEqual(@as(usize, 1), mock.executions);
    const message_tags = try tags(a, output.written());
    defer a.free(message_tags);
    try std.testing.expect(std.mem.indexOfScalar(u8, message_tags, 'E') == null);
    var basic: Mock = .{};
    try std.testing.expectError(error.Unauthorized, run(&basic, input.written(), .{}));
    try std.testing.expectEqual(@as(usize, 0), basic.renewals);
}

test "pgwire accepts the full trusted envelope on renewal and bounds its terminator" {
    const a = std.testing.allocator;
    const token = try a.alloc(u8, backend.max_renewal_payload + 1);
    defer a.free(token);
    for ([_]usize{ backend.max_renewal_payload, backend.max_renewal_payload + 1 }) |len| {
        @memset(token, 'x');
        token[len - 1] = 0;
        var input: std.Io.Writer.Allocating = .init(a);
        defer input.deinit();
        try startup(&input.writer);
        try frame(&input.writer, 'p', token[0..len]);
        try frame(&input.writer, 'X', "");
        var mock: Mock = .{ .renewable_auth = true, .renewal_token = token[0 .. len - 1] };
        if (len > backend.max_renewal_payload) {
            try std.testing.expectError(error.ProtocolViolation, run(&mock, input.written(), .{}));
            try std.testing.expectEqual(@as(usize, 0), mock.renewals);
        } else {
            var output = try run(&mock, input.written(), .{});
            defer output.deinit();
            try std.testing.expectEqual(@as(usize, 1), mock.renewals);
        }
    }
}

test "pgwire trusted client receives its disconnect receipt after TCP write shutdown or planned listener drain" {
    const io = std.testing.io;
    const a = std.testing.allocator;
    for ([_]bool{ false, true }) |planned| {
        var mock: Mock = .{ .renewable_auth = true, .ddl_pending = planned };
        var source = mock.source();
        var vtable = source.vtable.*;
        vtable.completion_safe = struct {
            fn safe(_: *anyopaque, _: backend.Identity) bool {
                return true;
            }
        }.safe;
        vtable.pin_completion = pinMockCompletion;
        vtable.completion_ready = mockCompletionReady;
        source.vtable = &vtable;
        var listener = try @import("server.zig").start(a, .{ .io = io, .backend = source, .bind_port = 0 });
        defer listener.deinit();
        const stream = try listener.address().connect(io, .{ .mode = .stream });
        defer stream.close(io);
        var buffer: [1024]u8 = undefined;
        var reader = stream.reader(io, &buffer);
        _ = try clientStartup(stream, &reader.interface);
        if (planned) {
            var writer = stream.writer(io, &.{});
            try frame(&writer.interface, 'Q', "CREATE INDEX i ON t (id)\x00");
            try writer.interface.flush();
            while (true) {
                var reply = try replicationRead(&reader.interface);
                defer reply.deinit();
                if (reply.tag == 'Z') break;
            }
            listener.drain(3000);
            var fatal = try replicationRead(&reader.interface);
            defer fatal.deinit();
            try std.testing.expectEqual(@as(u8, 'E'), fatal.tag);
            try std.testing.expect(std.mem.indexOf(u8, fatal.bytes, "C57P01\x00") != null);
        } else try stream.shutdown(io, .send);
        var response = try replicationRead(&reader.interface);
        defer response.deinit();
        try std.testing.expectEqual(@as(u8, 'y'), response.tag);
        const receipt = try std.json.parseFromSlice(@import("completion.zig").Receipt, a, response.bytes, .{});
        defer receipt.deinit();
        try std.testing.expect(!receipt.value.unknown);
        try std.testing.expectEqual(@as(usize, @intFromBool(planned)), receipt.value.outcomes.len);
        if (planned) try std.testing.expect(receipt.value.outcomes[0].ddl_receipt_json != null and receipt.value.outcomes[0].reference_id != null);
        try std.testing.expectError(error.EndOfStream, reader.interface.takeByte());
    }
}

test "pgwire pending work completion witness retains durable DDL owner" {
    const Fixture = struct {
        fn executeOnce(raw: *anyopaque, alloc: std.mem.Allocator, identity: backend.Identity, request: backend.Request) !backend.Result {
            const mock: *Mock = @ptrCast(@alignCast(raw));
            defer mock.ddl_pending = false;
            return Mock.execute(raw, alloc, identity, request);
        }
        fn completion(_: *anyopaque, _: backend.Identity) bool {
            return true;
        }
    };
    // TCP write-half shutdown may deliver EOF at a frame boundary or in an
    // interrupted payload. Neither path may discard joined completion evidence.
    for (0..3) |ending| {
        var input = std.Io.Writer.Allocating.init(std.testing.allocator);
        defer input.deinit();
        try startup(&input.writer);
        try frame(&input.writer, 'Q', "CREATE UNIQUE INDEX i ON t (id)\x00");
        try frame(&input.writer, 'Q', "SELECT 1\x00");
        if (ending == 0) try frame(&input.writer, 'X', "");
        if (ending == 2) {
            try input.writer.writeByte('H');
            try input.writer.writeInt(u32, 100, .big);
            try input.writer.writeAll("interrupted payload");
        }
        var mock = Mock{ .ddl_pending = true, .renewable_auth = true };
        var source = mock.source();
        var vtable = source.vtable.*;
        vtable.execute = Fixture.executeOnce;
        vtable.completion_safe = Fixture.completion;
        vtable.pin_completion = pinMockCompletion;
        vtable.completion_ready = mockCompletionReady;
        source.vtable = &vtable;
        var reader = std.Io.Reader.fixed(input.written());
        var output = std.Io.Writer.Allocating.init(std.testing.allocator);
        defer output.deinit();
        var session = protocol.Session{ .alloc = std.testing.allocator, .io = std.testing.io, .source = source, .reader = &reader, .writer = &output.writer };
        if (ending == 2) try std.testing.expectError(error.EndOfStream, session.run()) else try session.run();
        var completion: @import("completion.zig").Completion = .{};
        session.completion_destination = &completion;
        session.deinit();
        defer completion.deinit(std.testing.allocator);
        try std.testing.expectEqual(@as(usize, 2), mock.executions);
        try std.testing.expect(!mock.ddl_pending);
        try std.testing.expect(!completion.unknown);
        try std.testing.expectEqual(@as(usize, 1), completion.outcomes.items.len);
        try std.testing.expect(completion.outcomes.items[0].ddl_receipt_json != null);
    }
}

test "pgwire completion budget rejects new execution before losing known owners" {
    const a = std.testing.allocator;
    const Fixture = struct {
        fn executePending(raw: *anyopaque, alloc: std.mem.Allocator, identity: backend.Identity, request: backend.Request) !backend.Result {
            var result = try Mock.execute(raw, alloc, identity, request);
            const mock: *Mock = @ptrCast(@alignCast(raw));
            result.ddl_receipt_json = try std.fmt.allocPrint(alloc, "{{\"table_id\":\"{d}\",\"state\":\"pending\"}}", .{mock.executions});
            return result;
        }
        fn safe(_: *anyopaque, _: backend.Identity) bool {
            return true;
        }
    };
    var input = std.Io.Writer.Allocating.init(a);
    defer input.deinit();
    try startup(&input.writer);
    for (0..65) |_| try frame(&input.writer, 'Q', "CREATE TABLE pending (id INT)\x00");
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .ddl_pending = true, .renewable_auth = true };
    var source = mock.source();
    var vtable = source.vtable.*;
    vtable.execute = Fixture.executePending;
    vtable.completion_safe = Fixture.safe;
    vtable.pin_completion = pinMockCompletion;
    vtable.completion_ready = mockCompletionReady;
    source.vtable = &vtable;
    var reader = std.Io.Reader.fixed(input.written());
    var output = std.Io.Writer.Allocating.init(a);
    defer output.deinit();
    var session: protocol.Session = .{ .alloc = a, .io = std.testing.io, .source = source, .reader = &reader, .writer = &output.writer };
    var completion: @import("completion.zig").Completion = .{};
    session.completion_destination = &completion;
    try session.run();
    session.deinit();
    defer completion.deinit(a);
    try std.testing.expectEqual(@as(usize, 62), mock.executions);
    try std.testing.expectEqual(mock.executions, completion.outcomes.items.len);
    try std.testing.expect(!completion.unknown);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "54000") != null);
}

test "pgwire duplicate completion owners preserve tracking capacity and rollback stays available" {
    const a = std.testing.allocator;
    var completion: @import("completion.zig").Completion = .{};
    defer completion.deinit(a);
    for (0..100) |_| completion.add(a, "known-owner", null);
    try std.testing.expectEqual(@as(usize, 1), completion.outcomes.items.len);
    try completion.reserveExecution(a);
    try std.testing.expect(!completion.unknown);
    const commands = @import("session_commands.zig");
    try std.testing.expect(commands.isRollback("ROLLBACK WORK;"));
    try std.testing.expect(commands.isRollback("ABORT TRANSACTION"));
    try std.testing.expect(!commands.isRollback("ROLLBACK; INSERT INTO t VALUES(1)"));
    try std.testing.expect(!commands.isRollback("ROLLBACK TO SAVEPOINT p"));
}

fn pinMockCompletion(_: *anyopaque, alloc: std.mem.Allocator, completion: *@import("completion.zig").Completion) void {
    for (completion.outcomes.items, 0..) |*outcome, index| {
        if (outcome.reference_id == null) outcome.reference_id = std.fmt.allocPrint(alloc, "{x:0>32}", .{index + 1}) catch {
            completion.unknown = true;
            return;
        };
    }
}

fn mockCompletionReady(_: *anyopaque) bool {
    return true;
}

test "pgwire producer capacity rejects execution before backend and preserves rollback" {
    const a = std.testing.allocator;
    const Fixture = struct {
        fn reserve(_: *anyopaque, completion: *@import("completion.zig").Completion, _: usize) !void {
            // Startup reserves cleanup capacity; the producer fills before the
            // next statement arrives. No backend call may follow the rejection.
            if (completion.capacity.remaining != 0) return error.SessionLimitExceeded;
            completion.capacity.remaining = 3;
        }
    };
    var input = std.Io.Writer.Allocating.init(a);
    defer input.deinit();
    try startup(&input.writer);
    try frame(&input.writer, 'Q', "INSERT INTO t VALUES (1)\x00");
    try frame(&input.writer, 'Q', "ROLLBACK\x00");
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .renewable_auth = true };
    var source = mock.source();
    var vtable = source.vtable.*;
    vtable.reserve_completion = Fixture.reserve;
    vtable.completion_safe = struct {
        fn safe(_: *anyopaque, _: backend.Identity) bool {
            return true;
        }
    }.safe;
    vtable.completion_ready = mockCompletionReady;
    source.vtable = &vtable;
    var reader = std.Io.Reader.fixed(input.written());
    var output = std.Io.Writer.Allocating.init(a);
    defer output.deinit();
    var session: protocol.Session = .{ .alloc = a, .io = std.testing.io, .source = source, .reader = &reader, .writer = &output.writer };
    defer session.deinit();
    try session.run();
    try std.testing.expectEqual(@as(usize, 1), mock.executions);
    try std.testing.expect(!session.completion.unknown);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "54000") != null);
}

comptime {
    _ = @import("../api/sql/copy/io.zig");
}

test "pgwire logical startup authenticates and dispatches replication administration outside SQL" {
    var input: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer input.deinit();
    try startupOptions(&input.writer, "replication\x00database\x00");
    try frame(&input.writer, 'Q', "IDENTIFY_SYSTEM\x00");
    try frame(&input.writer, 'Q', "CREATE_REPLICATION_SLOT s LOGICAL pgoutput EXPORT_SNAPSHOT\x00");
    try frame(&input.writer, 'Q', "DROP_REPLICATION_SLOT s WAIT\x00");
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .replication_enabled = true, .track_sql_connection_start = true };
    var out = try run(&mock, input.written(), .{});
    defer out.deinit();
    try std.testing.expectEqual(@as(usize, 0), mock.sql_connection_starts);
    try std.testing.expectEqual(@as(usize, 1), mock.authentications);
    try std.testing.expectEqual(@as(usize, 1), mock.replication_opens);
    try std.testing.expectEqual(@as(usize, 1), mock.replication_closes);
    try std.testing.expectEqual(@as(usize, 7), mock.replication_checks);
    try std.testing.expectEqual(@as(usize, 3), mock.replication_commands);
    try std.testing.expectEqual(@as(usize, 0), mock.executions);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "snapshot-fixture") != null);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "CREATE_REPLICATION_SLOT") != null);
}
test "pgwire logical slot creation withholds mismatched slot results" {
    for ([_]@FieldType(Mock, "invalid_slot_reply"){ .name, .lsn, .snapshot, .plugin }) |invalid| {
        var input: std.Io.Writer.Allocating = .init(std.testing.allocator);
        defer input.deinit();
        try startupOptions(&input.writer, "replication\x00database\x00");
        try frame(&input.writer, 'Q', "CREATE_REPLICATION_SLOT s LOGICAL pgoutput EXPORT_SNAPSHOT\x00");
        try frame(&input.writer, 'X', "");
        var mock: Mock = .{ .replication_enabled = true, .invalid_slot_reply = invalid };
        var out = try run(&mock, input.written(), .{});
        defer out.deinit();
        try std.testing.expectEqual(@as(usize, 1), mock.replication_commands);
        try std.testing.expect(std.mem.indexOf(u8, out.written(), "CREATE_REPLICATION_SLOT") == null);
        try std.testing.expect(std.mem.indexOf(u8, out.written(), "40003") != null);
    }
}

test "pgwire logical startup requires backend capability and explicit live authorization" {
    for ([_]bool{ false, true }) |enabled| {
        var input: std.Io.Writer.Allocating = .init(std.testing.allocator);
        defer input.deinit();
        try startupOptions(&input.writer, "replication\x00database\x00");
        var mock: Mock = .{ .replication_enabled = enabled, .replication_denied = true };
        if (enabled) try std.testing.expectError(error.Forbidden, run(&mock, input.written(), .{})) else try std.testing.expectError(error.UnsupportedReplicationMode, run(&mock, input.written(), .{}));
        try std.testing.expectEqual(@as(usize, 1), mock.authentications);
        try std.testing.expectEqual(@as(usize, 0), mock.replication_commands);
        try std.testing.expectEqual(@as(usize, 1), mock.releases);
    }
}
test "pgwire logical mode rejects extended messages and never sends START to SQL or administration" {
    var input: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer input.deinit();
    try startupOptions(&input.writer, "replication\x00database\x00");
    try frame(&input.writer, 'Q', "START_REPLICATION SLOT s LOGICAL 0/0 (proto_version '1', publication_names 'p')\x00");
    try frame(&input.writer, 'Q', "START_REPLICATION SLOT s LOGICAL 0/0 (proto_version '2', publication_names 'p')\x00");
    try frame(&input.writer, 'Q', "IDENTIFY_SYSTEM\x00");
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .replication_enabled = true };
    var out = try run(&mock, input.written(), .{});
    defer out.deinit();
    try std.testing.expectEqual(@as(usize, 1), mock.replication_commands);
    try std.testing.expectEqual(@as(usize, 0), mock.executions);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "0A000") != null);
    input.writer.end = 0;
    try startupOptions(&input.writer, "replication\x00database\x00");
    try frame(&input.writer, 'P', "\x00SELECT 1\x00\x00\x00");
    mock = .{ .replication_enabled = true };
    try std.testing.expectError(error.ProtocolViolation, run(&mock, input.written(), .{}));
    try std.testing.expectEqual(@as(usize, 1), mock.replication_closes);
    try std.testing.expectEqual(@as(usize, 0), mock.describes);
}
test "pgwire replication results recheck authorization and uncertain slots do not become SQL completion work" {
    for ([_]bool{ false, true }) |unknown| {
        var input: std.Io.Writer.Allocating = .init(std.testing.allocator);
        defer input.deinit();
        try startupOptions(&input.writer, "replication\x00database\x00");
        try frame(&input.writer, 'Q', "CREATE_REPLICATION_SLOT s LOGICAL pgoutput\x00");
        try frame(&input.writer, 'X', "");
        var mock: Mock = .{ .replication_enabled = true, .replication_unknown = unknown, .replication_revoke_after_command = !unknown };
        var out = try run(&mock, input.written(), .{});
        defer out.deinit();
        try std.testing.expect(std.mem.indexOf(u8, out.written(), "40003") != null);
        try std.testing.expect(std.mem.indexOf(u8, out.written(), "snapshot-fixture") == null);
        try std.testing.expect(mock.completion_safe_after_run);
        try std.testing.expectEqual(@as(usize, 1), mock.replication_commands);
    }
}
test "pgwire replication owner failures preserve actionable SQLSTATEs without replay or SQL completion debt" {
    const Case = struct { failure: anyerror, code: []const u8 };
    for ([_]Case{
        .{ .failure = error.ChangefeedCapabilityUnsupported, .code = "0A000" },
        .{ .failure = error.ChangefeedResynchronizationRequired, .code = "55000" },
        .{ .failure = error.ChangefeedLeaseExpired, .code = "55000" },
        .{ .failure = error.ChangefeedConflict, .code = "55000" },
        .{ .failure = error.HistoryResynchronizationRequired, .code = "55000" },
        .{ .failure = error.HistoryCheckpointConflict, .code = "55000" },
        .{ .failure = error.HistoryConsumerConflict, .code = "55000" },
        .{ .failure = error.HistoryAuthorityRequired, .code = "55000" },
        .{ .failure = error.HistoryPreparedTransactionsPresent, .code = "55000" },
        .{ .failure = error.ChangefeedBackpressure, .code = "53300" },
        .{ .failure = error.HistoryFull, .code = "53300" },
        .{ .failure = error.HistoryConsumerLimit, .code = "53300" },
        .{ .failure = error.HistoryTooLarge, .code = "54000" },
        .{ .failure = error.MetadataMutationOutcomeUnknown, .code = "40003" },
        .{ .failure = error.CommitDecisionUnknown, .code = "40003" },
        .{ .failure = error.SourceOutcomeUnresolved, .code = "40003" },
        // Corruption remains an internal error, never a retry/capacity signal.
        .{ .failure = error.HistoryCorrupt, .code = "XX000" },
    }) |case| {
        var input: std.Io.Writer.Allocating = .init(std.testing.allocator);
        defer input.deinit();
        try startupOptions(&input.writer, "replication\x00database\x00");
        try frame(&input.writer, 'Q', "CREATE_REPLICATION_SLOT s LOGICAL pgoutput\x00");
        // A subsequent read-only command can inspect state after uncertainty.
        try frame(&input.writer, 'Q', "IDENTIFY_SYSTEM\x00");
        try frame(&input.writer, 'X', "");
        var mock: Mock = .{ .replication_enabled = true, .replication_error = case.failure };
        var out = try run(&mock, input.written(), .{});
        defer out.deinit();
        var expected: [7]u8 = undefined;
        expected[0] = 'C';
        @memcpy(expected[1..6], case.code);
        expected[6] = 0;
        try std.testing.expect(std.mem.indexOf(u8, out.written(), &expected) != null);
        try std.testing.expect(std.mem.indexOf(u8, out.written(), @errorName(case.failure)) == null);
        try std.testing.expect(std.mem.indexOf(u8, out.written(), "snapshot-fixture") == null);
        try std.testing.expectEqual(@as(usize, 2), mock.replication_commands);
        try std.testing.expectEqual(@as(usize, 0), mock.executions);
        try std.testing.expectEqual(@as(usize, 1), mock.replication_closes);
        try std.testing.expect(mock.completion_safe_after_run);
    }
}

test "pgwire replication commands require logical startup while false preserves ordinary SQL" {
    var input: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer input.deinit();
    try startupOptions(&input.writer, "replication\x00false\x00");
    try frame(&input.writer, 'Q', "IDENTIFY_SYSTEM\x00");
    try frame(&input.writer, 'Q', "SELECT 1\x00");
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .replication_enabled = true, .track_sql_connection_start = true };
    var out = try run(&mock, input.written(), .{});
    defer out.deinit();
    try std.testing.expectEqual(@as(usize, 1), mock.sql_connection_starts);
    try std.testing.expectEqual(@as(usize, 0), mock.replication_opens);
    try std.testing.expectEqual(@as(usize, 1), mock.executions);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "0A000") != null);
}

test "pgwire failed logical authorization closes the opened owner before releasing identity" {
    var input: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer input.deinit();
    try startupOptions(&input.writer, "replication\x00database\x00");
    var mock: Mock = .{ .replication_enabled = true, .replication_revoke_after_command = true, .replication_commands = 1 };
    try std.testing.expectError(error.Forbidden, run(&mock, input.written(), .{}));
    try std.testing.expectEqual(@as(usize, 1), mock.replication_opens);
    try std.testing.expectEqual(@as(usize, 1), mock.replication_closes);
    try std.testing.expectEqual(@as(usize, 1), mock.releases);
}
test "pgwire malformed replication command cannot fall back to SQL and duplicate startup is rejected" {
    var input: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer input.deinit();
    try startupOptions(&input.writer, "replication\x00database\x00");
    try frame(&input.writer, 'Q', "IDENTIFY_SYSTEM/**/\x00");
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .replication_enabled = true };
    var out = try run(&mock, input.written(), .{});
    defer out.deinit();
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "42601") != null);
    try std.testing.expectEqual(@as(usize, 0), mock.executions);
    try std.testing.expectEqual(@as(usize, 0), mock.replication_commands);
    input.writer.end = 0;
    try startupOptions(&input.writer, "replication\x00database\x00replication\x00false\x00");
    mock = .{ .replication_enabled = true };
    try std.testing.expectError(error.ProtocolViolation, run(&mock, input.written(), .{}));
    try std.testing.expectEqual(@as(usize, 0), mock.authentications);
}

const ReplicationWireFrame = struct {
    tag: u8,
    bytes: []u8,
    fn deinit(self: *@This()) void {
        std.testing.allocator.free(self.bytes);
    }
};
fn replicationRead(reader: *std.Io.Reader) !ReplicationWireFrame {
    const tag = try reader.takeByte();
    const length = try reader.takeInt(u32, .big);
    if (length < 4 or length > backend.pgoutput.max_message_bytes + backend.pgoutput.wal_header_bytes - 1) return error.ProtocolViolation;
    return .{ .tag = tag, .bytes = try reader.readAlloc(std.testing.allocator, length - 4) };
}
fn replicationClientStart(stream: std.Io.net.Stream, reader: *std.Io.Reader) !struct { pid: i32, key: i32 } {
    const value = try replicationClientStartAt(stream, reader, "0/0");
    return .{ .pid = value.pid, .key = value.key };
}
fn replicationClientStartAt(stream: std.Io.net.Stream, reader: *std.Io.Reader, position: []const u8) !struct { pid: i32, key: i32 } {
    var bytes: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer bytes.deinit();
    try startupOptions(&bytes.writer, "replication\x00database\x00");
    var writer = stream.writer(std.testing.io, &.{});
    try writer.interface.writeAll(bytes.written());
    try writer.interface.flush();
    var key: struct { pid: i32, key: i32 } = .{ .pid = 0, .key = 0 };
    while (true) {
        var response = try replicationRead(reader);
        defer response.deinit();
        if (response.tag == 'E') return error.TestUnexpectedResult;
        if (response.tag == 'K') key = .{ .pid = std.mem.readInt(i32, response.bytes[0..4], .big), .key = std.mem.readInt(i32, response.bytes[4..8], .big) };
        if (response.tag == 'Z') break;
    }
    const query = try std.fmt.allocPrint(std.testing.allocator, "START_REPLICATION SLOT s LOGICAL {s} (proto_version '1', publication_names 'p')\x00", .{position});
    defer std.testing.allocator.free(query);
    try frame(&writer.interface, 'Q', query);
    try writer.interface.flush();
    var response = try replicationRead(reader);
    defer response.deinit();
    try std.testing.expectEqual(@as(u8, 'W'), response.tag);
    try std.testing.expectEqualSlices(u8, &.{ 0, 0, 0 }, response.bytes);
    return .{ .pid = key.pid, .key = key.key };
}
fn replicationStatus(writer: *std.Io.Writer, lsn: u64, reply: bool) !void {
    var bytes: [34]u8 = @splat(0);
    bytes[0] = 'r';
    std.mem.writeInt(u64, bytes[1..9], lsn, .big);
    std.mem.writeInt(u64, bytes[9..17], lsn, .big);
    std.mem.writeInt(u64, bytes[17..25], lsn, .big);
    bytes[33] = @intFromBool(reply);
    try frame(writer, 'd', &bytes);
}
const replication_test_limits: protocol.Limits = .{ .idle_timeout_ms = 1000, .startup_timeout_ms = 3000, .statement_timeout_ms = 3000, .replication_timeout_ms = 3000, .replication_keepalive_ms = 50, .replication_poll_ms = 5, .replication_callback_ms = 1000, .replication_write_ms = 1000 };
test "pgwire CopyBoth closes the slot stream before sending CopyDone and command completion" {
    const a = std.testing.allocator;
    var input: std.Io.Writer.Allocating = .init(a);
    defer input.deinit();
    try startupOptions(&input.writer, "replication\x00database\x00");
    try frame(&input.writer, 'Q', "START_REPLICATION SLOT s LOGICAL 0/0 (proto_version '1', publication_names 'p')\x00");
    try frame(&input.writer, 'c', "");
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{ .replication_enabled = true, .replication_stream_enabled = true };
    var output = try run(&mock, input.written(), replication_test_limits);
    defer output.deinit();
    try std.testing.expectEqual(@as(usize, 1), mock.replication_stream_closes);
    const close = mock.replication_close_offset orelse return error.TestUnexpectedResult;
    const completion = try tags(a, output.written()[close..]);
    defer a.free(completion);
    try std.testing.expectEqualStrings("cCCZ", completion);
}

test "pgwire CopyBoth sends committed messages accepts duplex feedback and preserves following commands" {
    for ([_]bool{ false, true }) |acknowledge| {
        var mock: Mock = .{ .replication_enabled = true, .replication_stream_enabled = true, .renewable_auth = true, .replication_defer_first_poll = true, .replication_defer_first_feedback = true };
        var limits = replication_test_limits;
        limits.replication_callback_ms = 100;
        var listener = try @import("server.zig").start(std.testing.allocator, .{ .io = std.testing.io, .backend = mock.source(), .bind_port = 0, .limits = limits });
        defer listener.deinit();
        const socket = try listener.address().connect(std.testing.io, .{ .mode = .stream });
        defer socket.close(std.testing.io);
        var buffer: [1024]u8 = undefined;
        var reader = socket.reader(std.testing.io, &buffer);
        _ = try replicationClientStart(socket, &reader.interface);
        var received: usize = 0;
        while (received < 2) {
            var response = try replicationRead(&reader.interface);
            defer response.deinit();
            try std.testing.expectEqual(@as(u8, 'd'), response.tag);
            if (response.bytes[0] != 'w') continue;
            try std.testing.expectEqual(@as(u64, 48), std.mem.readInt(u64, response.bytes[9..17], .big));
            try std.testing.expectEqual(@as(u8, if (received == 0) 'B' else 'C'), response.bytes[25]);
            received += 1;
        }
        var writer = socket.writer(std.testing.io, &.{});
        try frame(&writer.interface, 'p', "renewed\x00");
        if (acknowledge) {
            try replicationStatus(&writer.interface, 48, true);
            try replicationStatus(&writer.interface, 48, true);
            try writer.interface.flush();
            while (true) {
                var response = try replicationRead(&reader.interface);
                defer response.deinit();
                try std.testing.expectEqual(@as(u8, 'd'), response.tag);
                if (response.bytes[0] == 'k' and response.bytes[17] == 0) break;
            }
        }
        try frame(&writer.interface, 'c', "");
        try frame(&writer.interface, 'Q', "IDENTIFY_SYSTEM\x00");
        try writer.interface.flush();
        var ready: usize = 0;
        var completions: usize = 0;
        while (ready < 2) {
            var response = try replicationRead(&reader.interface);
            defer response.deinit();
            try std.testing.expect(response.tag != 'E');
            if (response.tag == 'Z') ready += 1;
            if (response.tag == 'C') completions += 1;
        }
        try std.testing.expectEqual(@as(usize, 3), completions);
        try frame(&writer.interface, 'X', "");
        try writer.interface.flush();
        listener.deinit();
        try std.testing.expectEqual(@as(usize, 1), mock.replication_stream_opens);
        try std.testing.expectEqual(@as(usize, 1), mock.replication_stream_closes);
        try std.testing.expectEqual(@as(usize, 0), mock.replication_live_chunks);
        try std.testing.expect(mock.replication_polls >= 3);
        try std.testing.expectEqual(@as(u64, if (acknowledge) 48 else 0), mock.replication_ack);
        try std.testing.expectEqual(@as(usize, if (acknowledge) 2 else 0), mock.replication_feedbacks);
        try std.testing.expectEqual(@as(usize, 1), mock.renewals);
        try std.testing.expectEqual(@as(usize, 0), mock.executions);
    }
}
test "pgwire CopyBoth transports a pgoutput message larger than the SQL frame limit" {
    const alloc = std.testing.allocator;
    const payload = try alloc.alloc(u8, 1024 * 1024 + 1);
    defer alloc.free(payload);
    @memset(payload, 'x');
    var mock: Mock = .{ .replication_enabled = true, .replication_stream_enabled = true, .replication_large_payload = payload };
    var listener = try @import("server.zig").start(alloc, .{
        .io = std.testing.io,
        .backend = mock.source(),
        .bind_port = 0,
        .limits = replication_test_limits,
    });
    defer listener.deinit();
    const socket = try listener.address().connect(std.testing.io, .{ .mode = .stream });
    defer socket.close(std.testing.io);
    var buffer: [8192]u8 = undefined;
    var reader = socket.reader(std.testing.io, &buffer);
    _ = try replicationClientStart(socket, &reader.interface);
    var received_insert = false;
    while (true) {
        var response = try replicationRead(&reader.interface);
        defer response.deinit();
        try std.testing.expectEqual(@as(u8, 'd'), response.tag);
        if (response.bytes[0] != 'w') continue;
        switch (response.bytes[25]) {
            'B' => {},
            'I' => {
                try std.testing.expectEqual(payload.len + 13 + 25, response.bytes.len);
                try std.testing.expect(std.mem.eql(u8, payload, response.bytes[38..]));
                received_insert = true;
            },
            'C' => break,
            else => return error.TestUnexpectedResult,
        }
    }
    try std.testing.expect(received_insert);
}

test "pgwire CopyBoth rejects future feedback and authorization revocation before payload" {
    for ([_]bool{ false, true }) |revoke| {
        var mock: Mock = .{ .replication_enabled = true, .replication_stream_enabled = true, .replication_revoke_after_poll = revoke };
        var listener = try @import("server.zig").start(std.testing.allocator, .{ .io = std.testing.io, .backend = mock.source(), .bind_port = 0, .limits = replication_test_limits });
        defer listener.deinit();
        const socket = try listener.address().connect(std.testing.io, .{ .mode = .stream });
        defer socket.close(std.testing.io);
        var buffer: [1024]u8 = undefined;
        var reader = socket.reader(std.testing.io, &buffer);
        _ = try replicationClientStart(socket, &reader.interface);
        if (!revoke) {
            var writer = socket.writer(std.testing.io, &.{});
            try replicationStatus(&writer.interface, 10000, false);
            try writer.interface.flush();
        }
        while (true) {
            var response = try replicationRead(&reader.interface);
            defer response.deinit();
            if (response.tag == 'E') {
                try std.testing.expect(std.mem.indexOf(u8, response.bytes, if (revoke) "42501" else "08P01") != null);
                break;
            }
            if (revoke) return error.TestUnexpectedResult;
        }
        listener.deinit();
        try std.testing.expectEqual(@as(u64, 0), mock.replication_ack);
        try std.testing.expectEqual(@as(usize, 0), mock.replication_feedbacks);
        try std.testing.expectEqual(@as(usize, 1), mock.replication_stream_closes);
        try std.testing.expectEqual(@as(usize, 0), mock.replication_live_chunks);
    }
}

fn replicationDrainTransaction(reader: *std.Io.Reader) !void {
    while (true) {
        var response = try replicationRead(reader);
        defer response.deinit();
        try std.testing.expectEqual(@as(u8, 'd'), response.tag);
        if (response.bytes[0] == 'w' and response.bytes[25] == 'C') return;
    }
}
test "pgwire CopyBoth idle keepalives cannot extend a silent consumer deadline" {
    var mock: Mock = .{ .replication_enabled = true, .replication_stream_enabled = true };
    var limits = replication_test_limits;
    limits.replication_timeout_ms = 1200;
    limits.replication_keepalive_ms = 200;
    // Waiting for a new poll must not spend the callback's own execution
    // budget. Keepalive scheduling also precedes a longer poll interval.
    limits.replication_callback_ms = 100;
    limits.replication_poll_ms = 350;
    var listener = try @import("server.zig").start(std.testing.allocator, .{ .io = std.testing.io, .backend = mock.source(), .bind_port = 0, .limits = limits });
    defer listener.deinit();
    const socket = try listener.address().connect(std.testing.io, .{ .mode = .stream });
    defer socket.close(std.testing.io);
    var buffer: [1024]u8 = undefined;
    var reader = socket.reader(std.testing.io, &buffer);
    _ = try replicationClientStart(socket, &reader.interface);
    try replicationDrainTransaction(&reader.interface);
    var keepalive = try replicationRead(&reader.interface);
    defer keepalive.deinit();
    try std.testing.expectEqual(@as(u8, 'd'), keepalive.tag);
    try std.testing.expectEqual(@as(u8, 'k'), keepalive.bytes[0]);
    try std.testing.expectEqual(@as(u8, 1), keepalive.bytes[17]);
    while (true) {
        var response = replicationRead(&reader.interface) catch |err| switch (err) {
            error.EndOfStream, error.ReadFailed => break,
            else => return err,
        };
        defer response.deinit();
        if (response.tag == 'E') break;
        try std.testing.expectEqual(@as(u8, 'd'), response.tag);
        try std.testing.expectEqual(@as(u8, 'k'), response.bytes[0]);
    }
    listener.deinit();
    try std.testing.expectEqual(@as(usize, 1), mock.replication_stream_closes);
    try std.testing.expectEqual(@as(usize, 0), mock.replication_feedbacks);
    try std.testing.expectEqual(@as(u64, 0), mock.replication_ack);
}
test "pgwire CopyBoth cancel and shutdown join reader before releasing stream and credential" {
    for ([_]bool{ false, true }) |cancel| {
        var mock: Mock = .{ .replication_enabled = true, .replication_stream_enabled = true };
        var listener = try @import("server.zig").start(std.testing.allocator, .{ .io = std.testing.io, .backend = mock.source(), .bind_port = 0, .limits = replication_test_limits });
        defer listener.deinit();
        const socket = try listener.address().connect(std.testing.io, .{ .mode = .stream });
        defer socket.close(std.testing.io);
        var buffer: [1024]u8 = undefined;
        var reader = socket.reader(std.testing.io, &buffer);
        const key = try replicationClientStart(socket, &reader.interface);
        try replicationDrainTransaction(&reader.interface);
        if (cancel) {
            try sendCancel(listener.address(), key.pid, key.key);
            while (true) {
                var response = try replicationRead(&reader.interface);
                defer response.deinit();
                if (response.tag == 'E') {
                    try std.testing.expect(std.mem.indexOf(u8, response.bytes, "57014") != null);
                    break;
                }
            }
        }
        listener.deinit();
        try std.testing.expectEqual(@as(usize, 1), mock.replication_stream_closes);
        try std.testing.expectEqual(@as(usize, 0), mock.replication_live_chunks);
        try std.testing.expectEqual(@as(usize, 1), mock.replication_closes);
        try std.testing.expectEqual(@as(usize, 1), mock.releases);
        try std.testing.expectEqual(@as(u64, 0), mock.replication_ack);
    }
}

test "pgwire CopyBoth validated reconnect feedback can precede rewound transaction replay" {
    var mock: Mock = .{ .replication_enabled = true, .replication_stream_enabled = true, .replication_wait_for_feedback = true };
    var listener = try @import("server.zig").start(std.testing.allocator, .{ .io = std.testing.io, .backend = mock.source(), .bind_port = 0, .limits = replication_test_limits });
    defer listener.deinit();
    const socket = try listener.address().connect(std.testing.io, .{ .mode = .stream });
    defer socket.close(std.testing.io);
    var buffer: [1024]u8 = undefined;
    var reader = socket.reader(std.testing.io, &buffer);
    // 0/16 is inside the retained transaction. Its backend-approved rewind
    // starts at Begin, while old durable client feedback may still say 0/16.
    _ = try replicationClientStartAt(socket, &reader.interface, "0/16");
    var writer = socket.writer(std.testing.io, &.{});
    try replicationStatus(&writer.interface, 22, true);
    try writer.interface.flush();
    try replicationDrainTransaction(&reader.interface);
    try frame(&writer.interface, 'c', "");
    try writer.interface.flush();
    while (true) {
        var response = try replicationRead(&reader.interface);
        defer response.deinit();
        try std.testing.expect(response.tag != 'E');
        if (response.tag == 'Z') break;
    }
    listener.deinit();
    try std.testing.expectEqual(@as(usize, 1), mock.replication_feedbacks);
    try std.testing.expectEqual(@as(u64, 0), mock.replication_ack);
    try std.testing.expectEqual(@as(usize, 1), mock.replication_stream_closes);
}

test "pgwire snapshot imports dispatch only inside the current transaction" {
    const a = std.testing.allocator;
    const Fixture = struct {
        fn attach(raw: *anyopaque, _: std.mem.Allocator, _: backend.Identity, request: backend.Request, name: []const u8) !void {
            const mock: *Mock = @ptrCast(@alignCast(raw));
            try std.testing.expectEqualStrings("0123456789abcdef0123456789abcdef", request.session_id.?);
            try std.testing.expectEqualStrings("qualified-snapshot", name);
            try request.check();
            mock.setting_stream_opens += 1;
        }
    };
    var input = std.Io.Writer.Allocating.init(a);
    defer input.deinit();
    try startup(&input.writer);
    try frame(&input.writer, 'Q', "SET TRANSACTION SNAPSHOT 'qualified-snapshot'\x00");
    try frame(&input.writer, 'Q', "BEGIN\x00");
    try frame(&input.writer, 'Q', "SET TRANSACTION SNAPSHOT 'qualified-snapshot'\x00");
    try frame(&input.writer, 'Q', "ROLLBACK\x00");
    try frame(&input.writer, 'Q', "BEGIN\x00");
    try frame(&input.writer, 'Q', "SELECT 1\x00");
    try frame(&input.writer, 'Q', "SET TRANSACTION SNAPSHOT 'qualified-snapshot'\x00");
    try frame(&input.writer, 'Q', "ROLLBACK\x00");
    try frame(&input.writer, 'X', "");
    var mock: Mock = .{};
    var source = mock.source();
    var vtable = source.vtable.*;
    vtable.import_snapshot = Fixture.attach;
    source.vtable = &vtable;
    var reader = std.Io.Reader.fixed(input.written());
    var output = std.Io.Writer.Allocating.init(a);
    defer output.deinit();
    var session: protocol.Session = .{ .alloc = a, .io = std.testing.io, .source = source, .reader = &reader, .writer = &output.writer };
    defer session.deinit();
    try session.run();
    try std.testing.expectEqual(@as(usize, 1), mock.setting_stream_opens);
    try std.testing.expectEqual(@as(usize, 5), mock.executions);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "25001") != null);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "25P01") != null);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "SET\x00") != null);
}

test "pgwire setting-dependent portal retains its catalog incarnation across fresh descriptions" {
    var input = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer input.deinit();
    try startup(&input.writer);
    try parse(&input.writer, "stmt", "UPDATE t SET n = current_setting('app.value')", false);
    try bind(&input.writer, "bound", "stmt", null);
    try execute(&input.writer, "bound", 0);
    try frame(&input.writer, 'S', "");
    try frame(&input.writer, 'X', "");
    var mock = Mock{ .replace_before_setting_execute = true, .replace_incarnation = true };
    var output = try run(&mock, input.written(), .{});
    defer output.deinit();
    try std.testing.expectEqual(@as(usize, 3), mock.describes);
    try std.testing.expectEqual(@as(usize, 0), mock.probes);
    try std.testing.expectEqual(@as(usize, 0), mock.executions);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "40001") != null);
}

test "pgwire warm descriptions survive prepared close and bound writes reject a replacement before execution" {
    for ([_]usize{ 1, 3, 3, 99 }, [_]bool{ false, false, true, false }) |change_at, replace_incarnation| {
        var input = std.Io.Writer.Allocating.init(std.testing.allocator);
        defer input.deinit();
        try startup(&input.writer);
        try parse(&input.writer, "stmt", "UPDATE t SET n = 1", false);
        try frame(&input.writer, 'D', "Sstmt\x00");
        try bind(&input.writer, "bound", "stmt", null);
        try frame(&input.writer, 'C', "Sstmt\x00");
        try execute(&input.writer, "bound", 0);
        try frame(&input.writer, 'S', "");
        try frame(&input.writer, 'X', "");
        var mock = Mock{ .probe_change_at = change_at, .replace_incarnation = replace_incarnation, .expected_result_tag = "UPDATE 1" };
        var output = try run(&mock, input.written(), .{});
        defer output.deinit();
        try std.testing.expectEqual(@as(usize, 3), mock.probes);
        try std.testing.expectEqual(@as(usize, if (change_at == 99) 1 else 2), mock.describes);
        try std.testing.expectEqual(@as(usize, if (change_at == 3) 0 else 1), mock.executions);
        try std.testing.expectEqual(change_at == 3, std.mem.indexOf(u8, output.written(), "40001") != null);
    }
}

test "pgwire logical walsender authenticates before CopyBoth and serializes feedback and stop" {
    const a = std.testing.allocator;
    const frontend = @import("logical_replication_frontend.zig");
    const Fixture = struct {
        mock: Mock = .{},
        actions: usize = 0,
        feedback_seen: bool = false,
        stopped: bool = false,
        closed: bool = false,

        fn open(raw: *anyopaque, _: std.mem.Allocator, _: backend.Identity, _: backend.Request) !frontend.Port {
            const mock: *Mock = @ptrCast(@alignCast(raw));
            const self: *@This() = @fieldParentPtr("mock", mock);
            try std.testing.expectEqual(@as(usize, 1), mock.authentications);
            return .{ .ptr = self, .vtable = &.{ .command = command, .poll = poll, .feedback = acknowledge, .stop = stop, .heartbeat = heartbeat, .close = close } };
        }
        fn command(raw: *anyopaque, _: std.mem.Allocator, _: backend.Request, action: frontend.commands.Command) !frontend.Reply {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.actions += 1;
            return switch (action) {
                .identify_system => .{ .identity = .{
                    .identity = .{ .realm = .{ .group_id = 1, .database_id = 1, .incarnation = @splat('1') }, .system_identifier = 31, .timeline = 1, .database_oid = 1 },
                    .lsn = 1,
                    .database = "db",
                } },
                .start => .started,
                else => error.UnexpectedCommand,
            };
        }
        fn poll(_: *anyopaque, _: std.mem.Allocator, _: backend.Request, _: *std.Io.Writer) !bool {
            return false;
        }
        fn acknowledge(raw: *anyopaque, _: std.mem.Allocator, _: backend.Request, bytes: []const u8, _: *std.Io.Writer) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqualStrings("feedback", bytes);
            self.feedback_seen = true;
        }
        fn stop(raw: *anyopaque, _: std.mem.Allocator, _: backend.Request) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expect(self.feedback_seen);
            self.stopped = true;
        }
        fn heartbeat(_: *anyopaque, _: std.mem.Allocator, _: backend.Request) !void {}
        fn close(raw: *anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.closed = true;
            return true;
        }
    };
    var fixture: Fixture = .{};
    var source = fixture.mock.source();
    var methods = source.vtable.*;
    methods.open_replication = Fixture.open;
    source.vtable = &methods;
    var input = std.Io.Writer.Allocating.init(a);
    defer input.deinit();
    try startupOptions(&input.writer, "replication\x00database\x00");
    try frame(&input.writer, 'Q', "SELECT pg_catalog.set_config('search_path', '', false);\x00");
    try frame(&input.writer, 'Q', "SHOW data_directory_mode\x00");
    try frame(&input.writer, 'Q', "IDENTIFY_SYSTEM\x00");
    try frame(&input.writer, 'Q', "START_REPLICATION SLOT testslot LOGICAL 0/1 (proto_version '1', publication_names 'p')\x00");
    try frame(&input.writer, 'd', "feedback");
    try frame(&input.writer, 'c', "");
    try frame(&input.writer, 'X', "");
    var reader = std.Io.Reader.fixed(input.written());
    var output = std.Io.Writer.Allocating.init(a);
    defer output.deinit();
    {
        var session: protocol.Session = .{ .alloc = a, .io = std.testing.io, .source = source, .reader = &reader, .writer = &output.writer };
        defer session.deinit();
        try session.run();
    }
    try std.testing.expectEqual(@as(usize, 2), fixture.actions);
    try std.testing.expectEqual(@as(usize, 0), fixture.mock.executions);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "set_config\x00") != null);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "data_directory_mode\x00") != null);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "0700") != null);
    try std.testing.expect(fixture.stopped and fixture.closed);
    const messages = try tags(a, output.written());
    defer a.free(messages);
    try std.testing.expect(std.mem.indexOf(u8, messages, "WcCZ") != null);
}

test "pgwire rejects a session budget too small for one authenticated connection" {
    var mock: Mock = .{};
    try std.testing.expectError(error.InvalidPgwireConfig, @import("server.zig").start(std.testing.allocator, .{
        .io = std.testing.io,
        .backend = mock.source(),
        .bind_port = 0,
        .max_session_bytes = 1,
    }));
}
