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

//! SQL binding and point operations through the enrolled relational owner.
const std = @import("std");
const local = @import("antfly_local_sources");
const catalog = local.sql_catalog;
const domain = local.system_catalog_domain;
const Adapter = @import("execution.zig").Adapter;
const A = std.mem.Allocator;
const PointRouteRequest = @import("../../../metadata/managed_table_birth.zig").PointRouteRequest;
const ManagedOperation = local.storage_managed_operation;

/// Only direct columns in one top-level exact-key SELECT can request
/// plaintext. Other statements keep the protected column outside their
/// bindings, including wildcard projections, subqueries and materialization.
pub fn plaintextProjections(statement: local.sql_ast.Statement) []const local.sql_ast.Projection {
    if (statement != .select) return &.{};
    const select = statement.select;
    if (select.table == null or select.source != null or select.ctes.len != 0 or select.distinct != null or
        select.set_operation != null or select.values_arms.len != 0 or select.windows.len != 0 or
        select.count_all or select.group_by.len != 0 or select.having != null or select.order_by.len != 0 or
        select.locking != null or select.limit != null or select.offset != null) return &.{};
    if (!exactKey(select.predicate)) return &.{};
    for (select.columns) |column| {
        if (column.field.len == 0 or column.wildcard or column.expression != null) return &.{};
    }
    return select.columns;
}

pub const PointWrite = ManagedOperation.Ticket.Action;
const api = @import("../../http_server.zig").ApiHttpServer;

pub const TrackedExecution = struct {
    ticket: api.ManagedOperationTicketInput,
    row_key: []const u8,
};

fn exactKey(predicate: ?*const local.sql_ast.Predicate) bool {
    const comparison = switch ((predicate orelse return false).*) {
        .comparison => |comparison| comparison,
        else => return false,
    };
    return comparison.op == .eq and std.mem.eql(u8, comparison.field, "_id") and
        (comparison.value == .string or comparison.value == .parameter);
}

fn constantAssignment(expression: *const local.sql_ast.Scalar) bool {
    return switch (expression.*) {
        .literal => true,
        .cast => |cast| constantAssignment(cast.operand),
        else => false,
    };
}

pub fn pointWrite(statement: local.sql_ast.Statement) ?PointWrite {
    switch (statement) {
        .delete => |delete| return if (delete.source == null and delete.returning == null and delete.ctes.len == 0 and exactKey(delete.predicate)) .delete else null,
        .update => |update| {
            if (update.source != null or update.returning != null or update.ctes.len != 0 or !exactKey(update.predicate)) return null;
            for (update.assignments) |assignment| {
                if (assignment.use_default or assignment.capture_ordinal != null or assignment.capture_expression != null or assignment.deferred_scalar) return null;
                if (assignment.expression) |expression| if (!constantAssignment(expression)) return null;
            }
            return .update;
        },
        .insert => {},
        else => return null,
    }
    const insert = statement.insert;
    if (insert.source != null or insert.rows.len != 1 or insert.conflict != null or insert.returning != null or
        insert.overriding != .none or insert.implicit_columns) return null;
    var has_key = false;
    for (insert.columns, 0..) |column, i| {
        if (insert.isDefault(0, i)) return null;
        has_key = has_key or std.mem.eql(u8, column, "_id");
    }
    return if (has_key) .insert else null;
}

pub const TrackedWrite = struct {
    binding: catalog.Table,
    lookup: PointRouteRequest,
    row_key: []const u8,
    action: PointWrite,
    intent_digest: [32]u8,

    pub fn prepare(self: TrackedWrite, root: *Adapter, a: A) !ManagedOperation.Ticket.Encoded {
        const identity = if (root.identity.*) |*value| value else return error.Forbidden;
        return root.server.prepareManagedRelationalOperation(a, identity, self.lookup, self.binding.id, self.binding.physical_name, self.binding.managed_relational.?, self.action, self.intent_digest, root.context);
    }

    pub fn observe(self: TrackedWrite, root: *Adapter, a: A, token: []const u8) !ManagedOperation.QualifiedObservation {
        const identity = if (root.identity.*) |*value| value else return error.Forbidden;
        return root.server.readManagedRelationalOperation(a, identity, self.lookup, self.binding.id, self.binding.physical_name, self.binding.managed_relational.?, self.action, .{
            .token = token,
            .intent_digest = self.intent_digest,
        }, root.context);
    }

    /// Recover an earlier result before the executor sees a changed preimage.
    /// Only an operation still inside its retained window can enter execution.
    pub fn admit(self: TrackedWrite, root: *Adapter, a: A, token: []const u8) !?ManagedOperation.Observation {
        root.managed_operation = null;
        const result = try self.observe(root, a, token);
        switch (result.observation) {
            .unknown => root.managed_operation = .{
                .ticket = .{ .token = token, .intent_digest = self.intent_digest },
                .row_key = self.row_key,
            },
            .expired => return error.ManagedOperationIdExpired,
            .intent_conflict => return error.ManagedOperationIdConflict,
            .committed => return result.observation,
        }
        return null;
    }
};

/// Preparation and receipt lookup resolve the same managed relation and
/// key without fetching a row or evaluating its mutation expressions.
pub fn bindTrackedWrite(root: *Adapter, a: A, compiled: *const local.sql_compiler.Compiled, text: []const u8, parameters: []const std.json.Value) !TrackedWrite {
    if (root.session_id != null or root.connection_id != null or root.active_transaction != null or root.staged != null or root.ddl_search_path != null)
        return error.UnsupportedSqlExecution;
    if (parameters.len != compiled.parameter_count) return error.InvalidSqlParameters;
    const action = pointWrite(compiled.statement) orelse return error.UnsupportedSqlExecution;
    const name, const value = switch (compiled.statement) {
        .insert => |insert| blk: {
            if (insert.expressions.len != 0) for (insert.expressions[0]) |cell| {
                if (cell) |expression| if (!constantAssignment(expression)) return error.UnsupportedSqlExecution;
            };
            for (insert.columns, insert.rows[0], 0..) |column, cell, i| {
                if (!std.mem.eql(u8, column, "_id")) continue;
                if (insert.expressions.len != 0 and insert.expressions[0][i] != null) return error.UnsupportedSqlExecution;
                break :blk .{ insert.table, cell };
            }
            return error.UnsupportedSqlExecution;
        },
        .update => |update| .{ update.table, update.predicate.?.comparison.value },
        .delete => |delete| .{ delete.table, delete.predicate.?.comparison.value },
        else => unreachable,
    };
    const key = switch (value) {
        .string => |key| key,
        .parameter => |position| blk: {
            if (position == 0 or position > parameters.len) return error.InvalidSqlParameters;
            const parameter = parameters[position - 1];
            if (parameter != .string) return error.InvalidSqlParameters;
            break :blk parameter.string;
        },
        else => return error.UnsupportedSqlExecution,
    };
    const target: domain.Target = .{
        .database = name.database orelse root.database,
        .namespace = name.namespace orelse root.namespace,
        .table = name.table,
    };
    const intent_digest = try trackedIntent(text, parameters);
    const key_hex = try PointRouteRequest.keyHexAlloc(a, key);
    const previous = root.managed_point_write;
    root.managed_point_write = action;
    errdefer root.managed_point_write = previous;
    const bindings = try root.resolveMany(a, &.{target}, if (action == .insert) .write else .read_write);
    if (bindings[0].managed_relational == null) return error.UnsupportedSqlExecution;
    return .{
        .binding = bindings[0],
        .lookup = .{ .target = target, .key_hex = key_hex },
        .row_key = key,
        .action = action,
        .intent_digest = intent_digest,
    };
}

fn trackedIntent(text: []const u8, parameters: []const std.json.Value) ![32]u8 {
    var writer = std.Io.Writer.Hashing(std.crypto.hash.Blake3).initHasher(std.crypto.hash.Blake3.init(.{}), &.{});
    var size: [8]u8 = undefined;
    std.mem.writeInt(u64, &size, text.len, .big);
    try writer.writer.writeAll("antfly/managed-sql-intent/json/v1\x00");
    try writer.writer.writeAll(&size);
    try writer.writer.writeAll(text);
    var json: std.json.Stringify = .{ .writer = &writer.writer };
    try json.beginArray();
    for (parameters) |value| {
        switch (value) {
            .array, .object => return error.InvalidSqlParameters,
            else => {},
        }
        try json.beginArray();
        try json.write(@tagName(value));
        try json.write(value);
        try json.endArray();
    }
    try json.endArray();
    return writer.hasher.finalResult();
}

pub fn bind(root: *Adapter, a: A, target: domain.Target, table: domain.ResolvedTable, revision: u64, action: catalog.Action) !catalog.Table {
    const definition = table.managed_relational orelse return error.InvalidSqlBackendResponse;
    const authority = root.sql_authority orelse return error.Forbidden;
    const operation = if (action == .read) null else root.managed_point_write orelse return error.UnsupportedSqlExecution;
    const reading = operation != .insert;
    if (reading) {
        for (authority.roles) |role| {
            if (std.mem.eql(u8, &role.instance, &definition.reader)) break;
        } else return error.Forbidden;
    }

    const identity = root.identity.* orelse return error.Forbidden;
    const manager = identity.live_user_manager orelse return error.Forbidden;
    const user = identity.user_instance_id orelse return error.Forbidden;
    if (identity.is_internal_service or identity.row_filter.len != 0 or manager != root.server.cfg.user_manager or
        !authority.principal.eql(.{ .kind = .user, .instance = user })) return error.Forbidden;
    const logical = try target.resourceNameAlloc(a);
    defer a.free(logical);
    const access = local.system_catalog_privileges.Access;
    const required = if (operation) |write| switch (write) {
        .insert => access.bit(.insert),
        .update => access.bit(.update) | access.bit(.select),
        .delete => access.bit(.delete) | access.bit(.select),
    } else access.bit(.select);
    if (!try manager.sqlCredentialPermits(identity.username, user, identity.credential_principal, logical, required))
        return error.Forbidden;

    const decrypt = for (root.managed_plaintext_projections) |projection| {
        const field = if (std.mem.lastIndexOfScalar(u8, projection.field, 0)) |at| projection.field[at + 1 ..] else projection.field;
        if (std.mem.eql(u8, field, definition.protected_column)) break true;
    } else false;
    if (decrypt) {
        const decryptor = definition.decryptor orelse return error.Forbidden;
        for (authority.roles) |role| {
            if (std.mem.eql(u8, &role.instance, &decryptor)) break;
        } else return error.Forbidden;
    }

    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    const schema = try local.storage_lite_protected_documents.column_schema.parse(scratch.allocator(), definition.schema_json, definition.protected_column);
    const include_private = decrypt or operation == .insert or operation == .update;
    const columns = try a.alloc(catalog.Column, schema.columns.count() - @as(usize, @intFromBool(!include_private)));
    var i: usize = 0;
    for (schema.columns.keys(), schema.columns.values()) |name, kind| {
        const column_type: local.sql_ast.ColumnType = switch (kind) {
            .keyword => .string,
            .integer => .integer,
            .boolean => .boolean,
            .blob => if (include_private) .bytea else continue,
        };
        const field = try a.dupe(u8, name);
        columns[i] = .{ .name = field, .path = field, .type = column_type, .nullable = false };
        i += 1;
    }
    const binding: catalog.Table = .{
        .managed_relational = definition.version,
        .managed_private_projection = if (decrypt) try a.dupe(u8, definition.protected_column) else null,
        .id = table.table_id,
        .physical_name = table.name,
        .schema_version = 1,
        .schema_json = definition.schema_json,
        .storage_mode = if (operation != null) .relational else .document,
        .columns = columns,
        .scope = .{ .database = target.database, .namespace = target.namespace, .name = target.table, .revision = revision },
    };
    try root.recordPreparedBinding(a, binding);
    return binding;
}

pub fn mutatePoint(root: *Adapter, a: A, table: catalog.Table, input: []const catalog.Mutation) !catalog.MutationOutcome {
    const operation = root.managed_point_write orelse return error.UnsupportedSqlExecution;
    if (root.session_id != null or root.active_transaction != null or root.staged != null or input.len > 1)
        return error.UnsupportedSqlExecution;
    if (input.len == 0) {
        const tracked = root.managed_operation orelse return .committed;
        return commitPoint(root, a, table, tracked.row_key, null, switch (operation) {
            .insert => return error.InvalidSqlBackendResponse,
            .update => .no_match_update,
            .delete => .no_match_delete,
        });
    }
    const mutation = input[0];
    if ((mutation.expected_version == 0) != (operation == .insert) or mutation.unique_absence != (operation == .insert) or
        (mutation.row == null) != (operation == .delete) or mutation.predicate_only or mutation.expected_content_digest != null or
        mutation.expected_mutation_revision != null or mutation.conflict_guard != null or mutation.previous != null)
        return error.UnsupportedSqlExecution;
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    const temp = scratch.allocator();
    var public: std.json.ObjectMap = .empty;
    var private_base64: ?[]const u8 = null;
    if (mutation.row) |body| {
        if (body != .object) return error.InvalidManagedRowCommand;
        for (table.columns) |column| {
            if (column.type == .bytea) {
                const value = body.object.get(column.path) orelse continue;
                if (value != .string or private_base64 != null) return error.InvalidManagedRowCommand;
                private_base64 = value.string;
            } else try public.put(temp, column.path, body.object.get(column.path) orelse return error.InvalidManagedRowCommand);
        }
        if (body.object.count() != public.count() + @as(usize, @intFromBool(private_base64 != null))) return error.InvalidManagedRowCommand;
    }
    if (operation == .insert and private_base64 == null) return error.InvalidManagedRowCommand;
    const private = private_base64 orelse "";
    const private_size = std.base64.standard.Decoder.calcSizeForSlice(private) catch return error.InvalidManagedRowCommand;
    if (private_size > @import("../../../data/managed_row_log.zig").max_private_value) return error.SqlProgramLimitExceeded;
    const condition: @import("../../../data/managed_row_log.zig").Condition = switch (operation) {
        .insert => .absent,
        .delete => .{ .version = mutation.expected_version },
        .update => if (private_base64 == null) .{ .preserve_private = mutation.expected_version } else .{ .version = mutation.expected_version },
    };
    return commitPoint(root, temp, table, mutation.key, if (mutation.row != null) .{
        .json = try std.json.Stringify.valueAlloc(temp, std.json.Value{ .object = public }, .{}),
        .private_base64 = @constCast(private),
    } else null, condition);
}

fn commitPoint(root: *Adapter, a: A, table: catalog.Table, key: []const u8, row: @FieldType(@import("../../managed_point_operations.zig").WriteRequest, "row"), condition: @import("../../../data/managed_row_log.zig").Condition) !catalog.MutationOutcome {
    const identity = if (root.identity.*) |*value| value else return error.Forbidden;
    const scope = table.scope orelse return error.InvalidSqlBackendResponse;
    const version = table.managed_relational orelse return error.InvalidSqlBackendResponse;
    const key_hex = try PointRouteRequest.keyHexAlloc(a, key);
    defer a.free(key_hex);
    const receipt = root.server.writeManagedRelationalPointWithOperation(a, identity, .{
        .target = .{ .database = scope.database, .namespace = scope.namespace, .table = scope.name },
        .key_hex = key_hex,
    }, table.id, table.physical_name, version, row, condition, if (root.managed_operation) |tracked| tracked.ticket else null, root.context) catch |err| switch (err) {
        error.ManagedWriteOutcomeUnknown => return error.SqlMutationOutcomeUnknown,
        error.ManagedWriteTooLarge => return error.SqlProgramLimitExceeded,
        else => return err,
    };
    root.managed_operation_affected = receipt.rows_affected;
    return .committed;
}

const Point = struct {
    alloc: A,
    result: ?@import("../../managed_point_client.zig").OwnedRow,
    key: []const u8,
    columns: []const catalog.Column,
    public_preimage: bool,
    cursor: catalog.Cursor,

    fn close(raw: *anyopaque) void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (self.result) |*result| result.deinit();
        self.alloc.free(self.key);
        self.alloc.destroy(self);
    }

    fn closeCursor(_: *anyopaque) void {}

    fn next(raw: *anyopaque, alloc: A, limit: u32) !catalog.Page {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (limit == 0 or self.result == null) return .{ .rows = &.{} };
        const row = self.result.?.row;
        var owned = std.heap.ArenaAllocator.init(alloc);
        errdefer owned.deinit();
        const a = owned.allocator();
        const value = try std.json.parseFromSliceLeaky(std.json.Value, a, row.json, .{ .allocate = .alloc_always });
        const private = row.private_value;
        const public_count = self.columns.len - @intFromBool(private != null or self.public_preimage);
        if (value != .object or value.object.count() != public_count) return error.InvalidManagedReadResult;
        for (self.columns) |column| {
            if (column.type == .bytea) {
                if ((private == null and !self.public_preimage) or value.object.contains(column.path)) return error.InvalidManagedReadResult;
                continue;
            }
            const stored = value.object.get(column.path) orelse return error.InvalidManagedReadResult;
            const valid = switch (column.type) {
                .string => stored == .string,
                .integer => stored == .integer,
                .boolean => stored == .bool,
                else => unreachable,
            };
            if (!valid) return error.InvalidManagedReadResult;
        }
        const rows = try a.alloc(catalog.Row, 1);
        rows[0] = .{ .id = try a.dupe(u8, self.key), .version = row.version orelse return error.InvalidManagedReadResult, .value = value };
        if (private) |bytes| {
            const scalar = local.sql_scalar;
            const values = try a.alloc(catalog.Row.Cell, self.columns.len);
            const names = try a.alloc([]const u8, self.columns.len);
            for (self.columns, values, names) |column, *cell, *name| {
                name.* = try a.dupe(u8, column.path);
                if (column.type == .bytea) {
                    const binary = try a.create(scalar.ByteaValue);
                    binary.* = .{ .bytes = try a.dupe(u8, bytes) };
                    cell.* = scalar.Datum.typedBytes(binary);
                } else cell.* = scalar.Datum.fromJson(value.object.get(column.path).?);
            }
            rows[0].typed_cells = .{ .values = values, .layout = try catalog.Row.TypedLayout.init(a, names) };
            rows[0].value = .null;
        }
        self.result.?.deinit();
        self.result = null;
        return .{ .rows = rows, .owned_arena = owned };
    }
};

pub fn open(root: *Adapter, a: A, entry: catalog.StatementScan) !catalog.StatementRead {
    if (root.active_transaction != null or root.staged != null or root.read_requirements.after_write != null or entry.table.read_authority != null)
        return error.SqlStatementSnapshotRequired;
    const request = entry.request;
    const key = request.primary_key orelse return error.SqlStatementSnapshotRequired;
    const mutation_preimage = request.include_primary_digest and entry.table.storage_mode == .relational and
        (root.managed_point_write == .update or root.managed_point_write == .delete);
    if (request.conditions.len != 0 or request.index_equality != null or request.index_range != null or
        request.search != null or request.graph != null or request.text_predicate != null or
        (request.include_primary_digest and !mutation_preimage) or request.include_document or request.row_refs != null or
        request.physical_selection != null or request.after != null or request.before != null)
        return error.UnsupportedSqlExecution;
    const identity = if (root.identity.*) |*value| value else return error.Forbidden;
    const scope = entry.table.scope orelse return error.InvalidSqlBackendResponse;
    const expected = entry.table.managed_relational orelse return error.InvalidSqlBackendResponse;
    const wire = @import("../../../metadata/managed_table_birth.zig").PointRouteRequest;
    const key_hex = try wire.keyHexAlloc(a, key);
    defer a.free(key_hex);
    const owned_key = try a.dupe(u8, key);
    errdefer a.free(owned_key);
    const point = try a.create(Point);
    errdefer a.destroy(point);
    const lookup: wire = .{
        .target = .{ .database = scope.database, .namespace = scope.namespace, .table = scope.name },
        .key_hex = key_hex,
    };
    const row = if (mutation_preimage) try root.server.readManagedRelationalPreimage(a, identity, lookup, entry.table.id, entry.table.physical_name, expected, if (root.managed_point_write == .update) .update else .delete, root.context) else try root.server.readManagedRelationalPoint(
        a,
        identity,
        lookup,
        entry.table.id,
        entry.table.physical_name,
        expected,
        0,
        entry.table.managed_private_projection != null,
        root.context,
    );
    point.* = .{
        .alloc = a,
        .result = row,
        .key = owned_key,
        .columns = entry.table.columns,
        .public_preimage = mutation_preimage and root.managed_point_write == .update,
        .cursor = .{ .ptr = point, .next = Point.next, .close = Point.closeCursor, .order_satisfied = true },
    };
    return .{ .ptr = point, .cursors = @as(*const [1]catalog.Cursor, &point.cursor), .close = Point.close };
}
