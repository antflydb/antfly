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

//! Connection-scoped SQL transactions. Statements read a pinned native view
//! plus their own staged postimages. COMMIT prepares native intents and uses
//! the durable database coordinator; SQL is never replayed to commit a session.
const h = @import("handles.zig");
const api = @import("db.zig");
const sql = @import("sql.zig");
const std = h.std;
const record_reader = @import("antfly-json").records;
const d = h.antfly.capi_dependencies;
const catalog = d.sql_catalog;
const types = h.db_mod.types;
// Resolve connection context without retaining statement/parameter values. The
// independent bounded scanner can reach a trailing session_id even when the
// full request would exhaust its preparation allocator.
pub fn requestSession(handle: *h.Handle, request_json: []const u8) !?*Session {
    var storage: [64 * 1024]u8 = undefined;
    var allocator = std.heap.FixedBufferAllocator.init(&storage);
    const Envelope = struct { session_id: ?u64 = null };
    const parsed = record_reader.parseFromSlice(Envelope, allocator.allocator(), request_json, .{
        .ignore_unknown_fields = true,
        .max_value_len = 128,
    }) catch |err| {
        if (err == error.OutOfMemory) return error.SqlProgramLimitExceeded;
        return error.InvalidSqlParameters;
    };
    defer parsed.deinit();
    return if (parsed.value.session_id) |id| handle.sql_sessions.get(id) orelse return error.SqlConnectionNotFound else null;
}

const Entry = struct {
    table: catalog.Table,
    mutation: catalog.Mutation,
    // The owned postimage is serialized once. Integrity/commit reuse it;
    // readers decode into their own bounded overlay instead of retaining a
    // second DOM for every staged row. Stored mutation.row is always null.
    encoded_row: ?[]const u8 = null,
};
const Savepoint = struct { name: []const u8, length: usize };
pub const Session = struct {
    handle: *h.Handle,
    budget: d.sql_memory_budget,
    arena: std.heap.ArenaAllocator,
    entries: std.ArrayList(Entry) = .empty,
    savepoints: std.ArrayList(Savepoint) = .empty,
    active: bool = false,
    failed: bool = false,
    read_only: bool = false,
    bytes: usize = 0,

    pub fn reset(self: *Session) void {
        self.arena.deinit();
        self.budget = .{ .backing = self.handle.alloc, .limit = sql.runtime.resource_limits.default_memory_bytes };
        self.arena = std.heap.ArenaAllocator.init(self.budget.allocator());
        self.entries = .empty;
        self.savepoints = .empty;
        self.active = false;
        self.failed = false;
        self.read_only = false;
        self.bytes = 0;
    }

    pub fn stage(self: *Session, table: catalog.Table, mutations: []const catalog.Mutation) !catalog.MutationOutcome {
        return self.stageOwned(table, mutations) catch |err| {
            if ((err == error.OutOfMemory or err == error.WriteFailed) and self.budget.exhausted) return error.SqlProgramLimitExceeded;
            return err;
        };
    }

    fn stageOwned(self: *Session, table: catalog.Table, mutations: []const catalog.Mutation) !catalog.MutationOutcome {
        if (!self.active) return error.SqlTransactionNotActive;
        if (self.failed) return error.SqlTransactionAborted;
        if (self.read_only) return error.SqlReadOnlyTransaction;
        const before = self.entries.items.len;
        errdefer self.entries.items.len = before;
        const a = self.arena.allocator();
        var domain_owner: ?*@import("../schema/domain_handoff.zig").Contract = null;
        for (mutations) |mutation| {
            if (mutation.domain_admission != null and mutation.prepared_domain == null) return error.UnsupportedSqlExecution;
            // Reclaim the serialization builder's excess capacity, retaining
            // only the exact postimage shared by the overlay and commit path.
            const bytes = if (mutation.row) |row| try std.json.Stringify.valueAlloc(self.budget.allocator(), row, .{}) else "";
            defer if (mutation.row != null) self.budget.allocator().free(bytes);
            self.bytes +|= bytes.len +| mutation.key.len +| 256;
            if (self.bytes > sql.runtime.resource_limits.default_memory_bytes or self.entries.items.len >= 4096) return error.SqlProgramLimitExceeded;
            var copy = mutation;
            copy.domain_admission = null;
            if (mutation.prepared_domain) |prepared| {
                try prepared.validate();
                if (domain_owner) |prior| {
                    if (!prior.eql(prepared.*)) return error.CatalogGenerationChanged;
                } else {
                    domain_owner = try a.create(@import("../schema/domain_handoff.zig").Contract);
                    domain_owner.?.* = prepared.*;
                }
                copy.prepared_domain = domain_owner;
            }
            copy.key = try a.dupe(u8, mutation.key);
            const encoded = if (mutation.row != null) try a.dupe(u8, bytes) else null;
            copy.row = null;
            copy.json_null_fields = try a.alloc([]const u8, mutation.json_null_fields.len);
            for (mutation.json_null_fields, @constCast(copy.json_null_fields)) |field, *out| out.* = try a.dupe(u8, field);
            copy.conflict_guard = null;
            copy.previous = null;
            var saved_table = table;
            saved_table.physical_name = try a.dupe(u8, table.physical_name);
            saved_table.columns = &.{};
            try self.entries.append(a, .{ .table = saved_table, .mutation = copy, .encoded_row = encoded });
        }
        try self.validateStaged(table, before);
        return .committed;
    }

    // Enforce immediate integrity against the transaction's complete postimage
    // and retain cascades as session writes, so subsequent SELECTs see them.
    fn validateStaged(self: *Session, target: catalog.Table, statement_start: usize) !void {
        var arena = std.heap.ArenaAllocator.init(self.handle.alloc);
        defer arena.deinit();
        const a = arena.allocator();
        var adapter = sql.Adapter(h.antfly){ .handle = self.handle, .db = try @import("tables.zig").get(self.handle, target.physical_name), .table_name = target.physical_name };
        if (!try adapter.localRequiresCoordination()) return;
        const metadata = try adapter.localCatalog(a, target.schema_version);
        const requests = try self.commitRequests(a);
        const previous = try requestsForEntries(a, self.entries.items[0..statement_start]);
        const statement = try requestsForEntries(a, self.entries.items[statement_start..]);
        var prepared = try d.api_relational_integrity_commit.prepareSessionStatementWithRepairAdmission(self.handle.alloc, adapter.localSource(), metadata.table, metadata.range, previous, statement, adapter.repairAdmission(), .{});
        defer prepared.deinit();
        const owned = self.arena.allocator();
        for (prepared.tables) |request| {
            const resolved = try adapter.backend().vtable.resolve(adapter.backend().ptr, a, .{ .table = request.table_name }, .write);
            var saved_table = resolved;
            saved_table.physical_name = try owned.dupe(u8, request.table_name);
            saved_table.columns = &.{};
            for (request.writes) |write| {
                var original: ?[]const u8 = null;
                for (requests) |input| if (std.mem.eql(u8, input.table_name, request.table_name)) {
                    for (input.writes) |prior| if (std.mem.eql(u8, prior.key, write.key)) {
                        original = prior.value;
                        break;
                    };
                };
                if (original) |bytes| if (std.mem.eql(u8, bytes, write.value)) continue;
                var mutation: catalog.Mutation = .{ .expected_version = 0, .key = try owned.dupe(u8, write.key), .row = null };
                if (write.prepared_domain) |domain_descriptor| {
                    const pointer = try owned.create(@import("../schema/domain_handoff.zig").Contract);
                    pointer.* = domain_descriptor.*;
                    mutation.prepared_domain = pointer;
                }
                mutation.json_null_fields = try owned.alloc([]const u8, write.json_null_fields.len);
                for (write.json_null_fields, @constCast(mutation.json_null_fields)) |field, *out| out.* = try owned.dupe(u8, field);
                for (request.predicates) |predicate| if (std.mem.eql(u8, predicate.key, write.key)) {
                    mutation.expected_version = predicate.expected_version;
                    mutation.expected_content_digest = predicate.expected_content_digest;
                    mutation.unique_absence = predicate.unique_absence;
                    break;
                };
                if (self.entries.items.len >= 4096) return error.SqlProgramLimitExceeded;
                try self.entries.append(owned, .{ .table = saved_table, .mutation = mutation, .encoded_row = try owned.dupe(u8, write.value) });
            }
            for (request.deletes) |key| {
                const already = outer: for (requests) |input| {
                    if (!std.mem.eql(u8, input.table_name, request.table_name)) continue;
                    for (input.deletes) |prior| if (std.mem.eql(u8, prior, key)) break :outer true;
                } else false;
                if (already) continue;
                var mutation: catalog.Mutation = .{ .expected_version = 0, .key = try owned.dupe(u8, key), .row = null };
                for (request.predicates) |predicate| if (std.mem.eql(u8, predicate.key, key)) {
                    mutation.expected_version = predicate.expected_version;
                    mutation.expected_content_digest = predicate.expected_content_digest;
                    mutation.unique_absence = predicate.unique_absence;
                    break;
                };
                if (self.entries.items.len >= 4096) return error.SqlProgramLimitExceeded;
                try self.entries.append(owned, .{ .table = saved_table, .mutation = mutation });
            }
        }
    }

    pub fn merged(self: *Session, alloc: std.mem.Allocator) ![]Entry {
        return mergeEntries(alloc, self.entries.items);
    }

    fn mergeEntries(alloc: std.mem.Allocator, entries: []const Entry) ![]Entry {
        return @import("../sql/mutation_fold.zig").merge(Entry, alloc, entries);
    }

    pub fn commitRequests(self: *Session, a: std.mem.Allocator) ![]d.api_distributed_txn_contract.TableCommitRequest {
        for (self.entries.items) |entry| {
            const database = @import("tables.zig").get(self.handle, entry.table.physical_name) catch |err| switch (err) {
                error.UndefinedTable => return error.PreparedGenerationChanged,
                else => return err,
            };
            if (database.core.identity_namespace.table_id != entry.table.id) return error.PreparedGenerationChanged;
        }
        return requestsForEntries(a, self.entries.items);
    }

    fn requestsForEntries(a: std.mem.Allocator, input: []const Entry) ![]d.api_distributed_txn_contract.TableCommitRequest {
        const entries = try mergeEntries(a, input);
        defer a.free(entries);
        const Group = struct {
            table: catalog.Table,
            writes: std.ArrayList(types.TransactionWrite) = .empty,
            deletes: std.ArrayList([]const u8) = .empty,
            predicates: std.ArrayList(types.TransactionVersionPredicate) = .empty,
        };
        var names: std.StringHashMapUnmanaged(usize) = .empty;
        defer names.deinit(a);
        var groups: std.ArrayList(Group) = .empty;
        defer groups.deinit(a);
        errdefer for (groups.items) |*group| {
            for (group.writes.items) |write| a.free(write.value);
            group.writes.deinit(a);
            group.deletes.deinit(a);
            group.predicates.deinit(a);
        };
        // One visit per folded row; never rescan every row for every table.
        // First-seen table order also makes coordinator requests deterministic.
        for (entries) |entry| {
            const name = try names.getOrPut(a, entry.table.physical_name);
            if (!name.found_existing) {
                name.value_ptr.* = groups.items.len;
                try groups.append(a, .{ .table = entry.table });
            }
            const group = &groups.items[name.value_ptr.*];
            const m = entry.mutation;
            try group.predicates.append(a, .{ .key = m.key, .expected_version = m.expected_version, .expected_content_digest = m.expected_content_digest, .unique_absence = m.unique_absence });
            if (m.predicate_only) continue;
            if (entry.encoded_row != null or m.row != null) {
                const json = if (entry.encoded_row) |bytes| try a.dupe(u8, bytes) else try std.json.Stringify.valueAlloc(a, m.row.?, .{});
                errdefer a.free(json);
                try group.writes.append(a, .{ .key = m.key, .value = json, .json_null_fields = m.json_null_fields, .prepared_domain = m.prepared_domain });
            } else try group.deletes.append(a, m.key);
        }
        const requests = try a.alloc(d.api_distributed_txn_contract.TableCommitRequest, groups.items.len);
        errdefer a.free(requests);
        var transferred: usize = 0;
        errdefer for (requests[0..transferred]) |request| {
            for (request.writes) |write| a.free(write.value);
            a.free(request.writes);
            a.free(request.deletes);
            a.free(request.predicates);
        };
        for (groups.items, requests) |*group, *request| {
            const table = group.table;
            request.* = .{ .table_name = table.physical_name, .schema_version = table.schema_version, .relational_schema_version = if (table.storage_mode == .relational) table.schema_version else null };
            transferred += 1;
            request.writes = try group.writes.toOwnedSlice(a);
            request.deletes = try group.deletes.toOwnedSlice(a);
            request.predicates = try group.predicates.toOwnedSlice(a);
        }
        return requests;
    }

    pub fn commit(self: *Session, out_id: *?types.TxnId) !catalog.MutationOutcome {
        if (!self.active) return .committed;
        if (self.failed) {
            return error.SqlTransactionAborted;
        }
        var arena = std.heap.ArenaAllocator.init(self.handle.alloc);
        defer arena.deinit();
        const a = arena.allocator();
        // Everything before `sql_commit.commit` only reads and plans: a
        // failure here is "not applied", and the session stays usable for
        // ROLLBACK as with any failed statement.
        const outcomes = d.sql_errors;
        const requests = self.commitRequests(a) catch |err| return outcomes.notApplied(err);
        if (requests.len == 0) {
            self.reset();
            return .committed;
        }
        var adapter = sql.Adapter(h.antfly){ .handle = self.handle, .db = @import("tables.zig").get(self.handle, requests[0].table_name) catch |err| return outcomes.notApplied(err), .table_name = requests[0].table_name };
        const metadata = adapter.localCatalog(a, requests[0].schema_version.?) catch |err| return outcomes.notApplied(err);
        var prepared = d.api_relational_integrity_commit.prepareWithRepairAdmission(self.handle.alloc, adapter.localSource(), metadata.table, metadata.range, requests, adapter.repairAdmission(), .{}) catch |err| return outcomes.notApplied(err);
        defer prepared.deinit();
        // A multi-statement session transaction that only ever touched one
        // table on a Lite single-file store needs no cross-database
        // two-phase decision, exactly like `sql.zig`'s `mutate` single-
        // table fast path (lite-single-commit-write-path.md §3.3c): every
        // table there already shares one physical commit domain. Fused
        // (`allow_local_decision = true`) now that `commitCoordinatedLocal`
        // gives an ambiguous outcome a resolvable `transaction_id` too (the
        // retired outcome-receipt writer id, not a durable intent record --
        // see its own comment).
        if (self.handle.owned_lite_backend != null and prepared.tables.len == 1 and std.mem.eql(u8, prepared.tables[0].table_name, adapter.table_name)) {
            const outcome = adapter.commitCoordinated(a, prepared.tables[0], true) catch |err| {
                out_id.* = adapter.outcome_transaction_id;
                self.failed = true;
                return err;
            };
            out_id.* = adapter.outcome_transaction_id;
            self.reset();
            return outcome;
        }
        const outcome = @import("sql_commit.zig").commit(self.handle, prepared.tables, out_id) catch |err| {
            self.failed = true;
            return err;
        };
        self.reset();
        return outcome;
    }

    pub fn control(self: *Session, statement: d.sql_ast.Statement, out_id: *?types.TxnId) !?sql.runtime.Result {
        // An earlier COMMIT's outcome is unresolved: refuse new statements.
        // They were not applied, so this is not itself an unknown outcome.
        if (self.handle.sql_decision_uncertain) return error.SqlReconciliationRequired;
        const tag: []const u8 = switch (statement) {
            .begin => |options| blk: {
                if (self.active) return error.SqlTransactionAlreadyActive;
                if (options.isolation != .read_committed) return error.UnsupportedSqlExecution;
                self.active = true;
                self.read_only = options.mode == .read_only;
                break :blk "BEGIN";
            },
            .commit => {
                var result = try sql.runtime.Result.empty(self.handle.alloc, "COMMIT");
                errdefer result.deinit();
                const outcome = try self.commit(out_id);
                result.output.mutation_outcome = outcome;
                return result;
            },
            .rollback => blk: {
                self.reset();
                break :blk "ROLLBACK";
            },
            .savepoint => |name| blk: {
                if (!self.active) return error.SqlTransactionNotActive;
                if (self.failed) return error.SqlTransactionAborted;
                if (self.savepoints.items.len >= 64) return error.SavepointLimitExceeded;
                try self.savepoints.append(self.arena.allocator(), .{ .name = try self.arena.allocator().dupe(u8, name), .length = self.entries.items.len });
                break :blk "SAVEPOINT";
            },
            .rollback_to_savepoint, .release_savepoint => |name| blk: {
                if (!self.active) return error.SqlTransactionNotActive;
                var i = self.savepoints.items.len;
                while (i > 0) {
                    i -= 1;
                    if (std.mem.eql(u8, name, self.savepoints.items[i].name)) break;
                }
                if (self.savepoints.items.len == 0 or !std.mem.eql(u8, name, self.savepoints.items[i].name)) return error.InvalidSavepointName;
                if (statement == .rollback_to_savepoint) {
                    self.entries.items.len = self.savepoints.items[i].length;
                    self.savepoints.items.len = i + 1;
                    self.failed = false;
                    break :blk "ROLLBACK";
                }
                if (self.failed) return error.SqlTransactionAborted;
                self.savepoints.items.len = i;
                break :blk "RELEASE";
            },
            else => return null,
        };
        return try sql.runtime.Result.empty(self.handle.alloc, tag);
    }
};

test "capi SQL session fold groups requests in first-table order and owns every allocation fault" {
    const a = std.testing.allocator;
    const first: catalog.Table = .{ .id = 51, .physical_name = "first", .schema_version = 2, .columns = &.{} };
    const second: catalog.Table = .{ .id = 52, .physical_name = "second", .schema_version = 3, .columns = &.{}, .storage_mode = .document };
    const entries: []const Entry = &.{
        .{ .table = first, .mutation = .{ .key = "same", .expected_version = 7, .expected_content_digest = @splat(3), .row = .{ .integer = 1 } } },
        .{ .table = second, .mutation = .{ .key = "same", .expected_version = 9, .row = .{ .integer = 10 } } },
        .{ .table = first, .mutation = .{ .key = "same", .expected_version = 99, .row = .{ .integer = 2 }, .json_null_fields = &.{"j"} } },
        .{ .table = second, .mutation = .{ .key = "gone", .expected_version = 11, .row = null } },
        .{ .table = first, .mutation = .{ .key = "read", .expected_version = 12, .row = null, .predicate_only = true } },
    };
    const Fault = struct {
        fn run(alloc: std.mem.Allocator, input: []const Entry) !void {
            const requests = try Session.requestsForEntries(alloc, input);
            defer alloc.free(requests);
            defer for (requests) |request| {
                for (request.writes) |write| alloc.free(write.value);
                alloc.free(request.writes);
                alloc.free(request.deletes);
                alloc.free(request.predicates);
            };
            try std.testing.expectEqual(@as(usize, 2), requests.len);
            try std.testing.expectEqualStrings("first", requests[0].table_name);
            try std.testing.expectEqual(@as(?u32, 2), requests[0].relational_schema_version);
            try std.testing.expectEqual(@as(usize, 1), requests[0].writes.len);
            try std.testing.expectEqualStrings("2", requests[0].writes[0].value);
            try std.testing.expectEqualStrings("j", requests[0].writes[0].json_null_fields[0]);
            try std.testing.expectEqual(@as(usize, 2), requests[0].predicates.len);
            try std.testing.expectEqual(@as(u64, 7), requests[0].predicates[0].expected_version);
            try std.testing.expectEqual(@as(?[32]u8, @splat(3)), requests[0].predicates[0].expected_content_digest);
            try std.testing.expectEqualStrings("read", requests[0].predicates[1].key);
            try std.testing.expectEqualStrings("second", requests[1].table_name);
            try std.testing.expect(requests[1].relational_schema_version == null);
            try std.testing.expectEqualStrings("10", requests[1].writes[0].value);
            try std.testing.expectEqualStrings("gone", requests[1].deletes[0]);
            try std.testing.expectEqual(@as(usize, 2), requests[1].predicates.len);
        }
    };
    try Fault.run(a, entries);
    var no_resize = std.testing.FailingAllocator.init(a, .{ .resize_fail_index = 0 });
    try std.testing.checkAllAllocationFailures(no_resize.allocator(), Fault.run, .{entries});
}

pub fn closeAll(handle: *h.Handle) void {
    var iterator = handle.sql_sessions.valueIterator();
    while (iterator.next()) |session| {
        session.*.arena.deinit();
        handle.alloc.destroy(session.*);
    }
    handle.sql_sessions.deinit(handle.alloc);
}
pub fn antfly_db_sql_session_open(ptr: ?*anyopaque, out: *u64) callconv(.c) h.capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_sql_session_open), .{ .name = "antfly_db_sql_session_open" }), .{ ptr, out });
    h.capi.clearLastError();
    out.* = 0;
    const guard = api.enterHandleWithIntent(ptr, .exclusive, .read_only) orelse return h.capi.recordError(.invalid_argument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return h.capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    if (handle.parent_id != null) return h.capi.recordError(.invalid_argument, @src().fn_name ++ ": SQL sessions require a root database handle");
    if (handle.sql_sessions.count() >= 64) return h.capi.recordError(.busy, @src().fn_name ++ ": SQL session limit (64) exceeded");
    const session = handle.alloc.create(Session) catch |err| return h.capi.mapErrorContext(err, @src().fn_name);
    session.* = .{ .handle = handle, .budget = .{ .backing = handle.alloc, .limit = sql.runtime.resource_limits.default_memory_bytes }, .arena = undefined };
    session.arena = std.heap.ArenaAllocator.init(session.budget.allocator());
    const id = handle.next_sql_session_id;
    handle.next_sql_session_id = std.math.add(u64, id, 1) catch {
        handle.alloc.destroy(session);
        return h.capi.recordError(.internal, @src().fn_name ++ ": SQL session ID counter overflow");
    };
    handle.sql_sessions.putNoClobber(handle.alloc, id, session) catch |err| {
        session.arena.deinit();
        handle.alloc.destroy(session);
        return h.capi.mapErrorContext(err, @src().fn_name ++ ": registering the SQL session");
    };
    out.* = id;
    return .ok;
}
pub fn antfly_db_sql_session_close(ptr: ?*anyopaque, id: u64) callconv(.c) h.capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_sql_session_close), .{ .name = "antfly_db_sql_session_close" }), .{ ptr, id });
    h.capi.clearLastError();
    const guard = api.enterHandlePinned(ptr, .exclusive) orelse return h.capi.recordError(.invalid_argument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return h.capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    if (handle.parent_id != null) return h.capi.recordError(.invalid_argument, @src().fn_name ++ ": SQL sessions require a root database handle");
    const entry = handle.sql_sessions.fetchRemove(id) orelse return h.capi.recordError(.invalid_argument, @src().fn_name ++ ": SQL session ID is unknown or closed");
    @import("sql_cursor.zig").closeSession(handle, id);
    entry.value.arena.deinit();
    handle.alloc.destroy(entry.value);
    return .ok;
}

comptime {
    @import("exports.zig").publish(@This(), &.{
        "antfly_db_sql_session_open",
        "antfly_db_sql_session_close",
    });
}
