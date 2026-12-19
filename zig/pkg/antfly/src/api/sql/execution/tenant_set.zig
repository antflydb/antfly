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

//! The native SQL binder, expression evaluator and cursor owner plan the
//! statement. The only publication callback is the tenant document commit.
//! Pin the stream before the scan so a competing dispatcher write (including
//! an insert into the predicate range) aborts the entire statement.
const std = @import("std");
const local = @import("antfly_local_sources");
const docs = @import("tenant_documents.zig");
const Adapter = @import("execution.zig").Adapter;
const catalog = local.sql_catalog;
const wire = @import("antfly_metadata_openapi").types;
const A = std.mem.Allocator;
const S = []const u8;

const State = struct {
    access: docs.Access,
    cuts: *Adapter.TenantPolicies,
    adapter: *Adapter,
    native: catalog.Backend,
    route: docs.Route,
    stream: docs.Stream,
    committed: ?docs.Response = null,
    sources: std.AutoArrayHashMapUnmanaged(u64, docs.Stream) = .empty,

    fn admitted(self: *const State, id: u64) bool {
        return id == self.access.table.id or self.sources.contains(id);
    }

    fn from(ptr: *anyopaque) *State {
        return @ptrCast(@alignCast(ptr));
    }
    fn check(ptr: *anyopaque) !void {
        const self = from(ptr);
        try self.native.vtable.checkpoint(self.native.ptr);
    }
    fn resolve(ptr: *anyopaque, _: A, name: local.sql_ast.Name, action: catalog.Action) !catalog.Table {
        const self = from(ptr);
        if (action == .admin or !std.mem.eql(u8, name.database orelse "default", "default") or
            !std.mem.eql(u8, name.namespace orelse "public", "public")) return error.Forbidden;
        if (!std.mem.eql(u8, name.table, self.route.table)) {
            // Pin managed join sources before opening a cursor. Delegated
            // work may use only identities captured at submission.
            if (action != .read) return error.Forbidden;
            if (self.route.attempt) |attempt| try attempt.source(name.table, null);
            const http = @import("../../http_server.zig");
            if (!try http.tablePermissionCurrentlyAllowed(self.access.caller, name.table, .read)) return error.Forbidden;
            const a = self.access.a;
            const resolved = try self.adapter.resolveMany(a, &.{.{ .database = "default", .namespace = "public", .table = name.table }}, .read);
            self.access.caller = self.adapter.identity.* orelse return error.Forbidden;
            if (resolved.len != 1 or resolved[0].storage_mode != .document or resolved[0].read_authority != null or resolved[0].id == self.access.table.id) return error.Forbidden;
            if (self.route.attempt) |attempt| try attempt.source(name.table, resolved[0].id);
            var src = self.access;
            src.table = resolved[0];
            src.entry = try src.server.tenantProfile().?.lookup(src.table.id);
            if (!src.entry.document_writes or !src.entry.tenant_keys or src.entry.audience_scoped or src.entry.shared_reference) return error.Forbidden;
            try self.adapter.verify(a, src.table);
            if (!self.sources.contains(src.table.id)) {
                if (self.sources.count() >= 8) return error.SqlProgramLimitExceeded;
                try self.sources.put(a, src.table.id, try docs.Stream.open(src));
            }
            return src.table;
        }
        var table = self.access.table;
        table.sql_select_required = true;
        return table;
    }
    fn scan(_: *anyopaque, _: A, _: catalog.Table, _: catalog.Scan) !catalog.Page {
        return error.SqlStatementSnapshotRequired;
    }
    fn cursor(ptr: *anyopaque, a: A, table: catalog.Table, request: catalog.Scan) !?catalog.Cursor {
        const self = from(ptr);
        if (!self.admitted(table.id)) return error.Forbidden;
        return self.native.vtable.open_scan.?(self.native.ptr, a, table, request);
    }
    fn statement(ptr: *anyopaque, a: A, scans: []const catalog.StatementScan) !catalog.StatementRead {
        const self = from(ptr);
        for (scans) |item| if (!self.admitted(item.table.id)) return error.Forbidden;
        return self.native.vtable.open_statement.?(self.native.ptr, a, scans);
    }
    fn prepare(ptr: *anyopaque, a: A, table: catalog.Table, input: []const catalog.Mutation) ![]const catalog.Mutation {
        const self = from(ptr);
        if (table.id != self.access.table.id) return error.Forbidden;
        for (input) |item| try self.access.key(item.key);
        return self.adapter.prepareTenantDocuments(a, table, input);
    }
    fn publish(ptr: *anyopaque, a: A, _: A, table: catalog.Table, input: []const catalog.Mutation) !catalog.MutationOutcome {
        const self = from(ptr);
        const x = self.access;
        if (self.committed != null or table.id != x.table.id or input.len > docs.sql_mutation_limit) return error.Forbidden;
        const predicates = try a.alloc(local.storage_db_types.TransactionVersionPredicate, input.len);
        var data: docs.Batch = .{};
        var deletes: std.ArrayList(S) = .empty;
        for (input, predicates) |item, *guard| {
            try x.key(item.key);
            if (item.predicate_only or item.conflict_guard != null or item.trigger_suppressed) return error.Forbidden;
            if (self.route.op == .insert) {
                if (!item.unique_absence or item.expected_version != 0 or item.row == null) return error.Forbidden;
            } else if (item.unique_absence or item.expected_version == 0 or item.expected_content_digest == null or (item.row == null) != (self.route.op == .delete)) return error.Forbidden;
            guard.* = .{ .key = item.key, .unique_absence = item.unique_absence, .expected_version = item.expected_version, .expected_content_digest = item.expected_content_digest, .expected_mutation_revision = item.expected_mutation_revision, .row_policy_requirement = switch (self.route.op) {
                .insert => .insert_select,
                .update => .update_select,
                .delete => .delete_select,
                else => unreachable,
            } };
            if (item.row) |row| {
                if (data.inserts.object.contains(item.key)) return error.VersionConflict;
                try data.inserts.object.put(a, item.key, row);
            } else try deletes.append(a, item.key);
        }
        data.deletes = deletes.items;
        self.route.source_streams = self.sources.values();
        const result = try docs.commitBatch(x, self.cuts, self.adapter, self.route, data, predicates, self.stream, input);
        self.committed = result;
        return switch (result.outcome.?) {
            .committed => .committed,
            .committed_pending => .committed_pending,
            .committed_repair_required => .committed_repair_required,
            else => unreachable,
        };
    }
    const callbacks: catalog.Backend.VTable = .{ .resolve = resolve, .scan = scan, .open_scan = cursor, .open_statement = statement, .prepare_mutations = prepare, .mutate = publish, .mutate_prepared = publish, .checkpoint = check };
};

pub fn execute(x: docs.Access, cuts: *Adapter.TenantPolicies, adapter: *Adapter, req: docs.Route) !docs.Response {
    if (x.table.has_triggers or x.table.has_incoming_foreign_keys or x.table.read_authority != null) return error.Forbidden;
    var slot = try x.server.acquireSqlExecution(true);
    defer slot.release();
    defer adapter.releaseExecutionOwners();
    var state = State{ .access = x, .cuts = cuts, .adapter = adapter, .native = adapter.backend(), .route = req, .stream = try docs.Stream.open(x) };
    const backend: catalog.Backend = .{ .ptr = &state, .vtable = &State.callbacks, .execution_io = state.native.execution_io, .supports_native_relation_lifetimes = state.native.supports_native_relation_lifetimes };
    var result = try local.sql_runtime.execute(x.a, backend, req.program.?, req.params, .{ .mutation_rows = docs.sql_mutation_limit, .result_rows = docs.sql_mutation_limit, .scan_rows = 65536 });
    defer result.deinit();
    const out = result.output;
    var response = state.committed orelse docs.Response{ .body = "" };
    if (response.affected != out.rows_affected) return error.InvalidSqlBackendResponse;
    if (req.attempt) |attempt| {
        if (state.committed == null) {
            var tx = try docs.Control.init(x);
            try tx.pin(x.a, state.stream);
            for (state.sources.values()) |src| try tx.pin(x.a, src);
            try attempt.done(state.access, &tx, 0);
            try cuts.validate(adapter);
            try tx.commit(state.access, state.stream);
        }
        return response;
    }
    const columns = try x.a.alloc(wire.SQLColumn, out.columns.len);
    for (out.columns, columns) |column, *col| col.* = .{
        .name = column.name,
        .type = switch (column.type) {
            inline else => |kind| @field(wire.SQLColumnType, @tagName(kind)),
        },
        .element_type = if (column.element_type) |element| switch (element) {
            inline else => |kind| @field(wire.SQLArrayElementType, @tagName(kind)),
        } else null,
        .numeric_modifier = if (column.numeric_modifier) |m| .{ .precision = m.precision, .scale = m.scale } else null,
        .temporal_kind = if (column.temporal_kind) |t| switch (t) {
            inline else => |kind| @field(wire.SQLTemporalKind, @tagName(kind)),
        } else null,
    };
    response.sql_result = true;
    response.body = try std.json.Stringify.valueAlloc(x.a, wire.SQLResponse{ .columns = columns, .rows = out.rows, .sql_nulls = out.sql_nulls, .rows_affected = @intCast(out.rows_affected), .command_tag = out.command_tag, .transaction_status = .idle, .mutation_outcome = response.outcome }, .{ .emit_null_optional_fields = false });
    return response;
}
