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

//! SQL binding and point reads through the enrolled relational owner.
const std = @import("std");
const local = @import("antfly_local_sources");
const catalog = local.sql_catalog;
const domain = local.system_catalog_domain;
const Adapter = @import("execution.zig").Adapter;
const A = std.mem.Allocator;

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
    const predicate = select.predicate orelse return &.{};
    if (predicate.* != .comparison) return &.{};
    const comparison = predicate.comparison;
    if (comparison.op != .eq or !std.mem.eql(u8, comparison.field, "_id") or
        (comparison.value != .string and comparison.value != .parameter)) return &.{};
    for (select.columns) |column| {
        if (column.field.len == 0 or column.wildcard or column.expression != null) return &.{};
    }
    return select.columns;
}

pub fn bind(root: *Adapter, a: A, target: domain.Target, table: domain.ResolvedTable, revision: u64) !catalog.Table {
    const definition = table.managed_relational orelse return error.InvalidSqlBackendResponse;
    const authority = root.sql_authority orelse return error.Forbidden;
    for (authority.roles) |role| {
        if (std.mem.eql(u8, &role.instance, &definition.reader)) break;
    } else return error.Forbidden;

    const identity = root.identity.* orelse return error.Forbidden;
    const manager = identity.live_user_manager orelse return error.Forbidden;
    const user = identity.user_instance_id orelse return error.Forbidden;
    if (identity.is_internal_service or identity.row_filter.len != 0 or manager != root.server.cfg.user_manager or
        !authority.principal.eql(.{ .kind = .user, .instance = user })) return error.Forbidden;
    const logical = try target.resourceNameAlloc(a);
    defer a.free(logical);
    if (!try manager.sqlCredentialPermits(identity.username, user, identity.credential_principal, logical, local.system_catalog_privileges.Access.bit(.select)))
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
    const columns = try a.alloc(catalog.Column, schema.columns.count() - @as(usize, @intFromBool(!decrypt)));
    var i: usize = 0;
    for (schema.columns.keys(), schema.columns.values()) |name, kind| {
        const column_type: local.sql_ast.ColumnType = switch (kind) {
            .keyword => .string,
            .integer => .integer,
            .boolean => .boolean,
            .blob => if (decrypt) .bytea else continue,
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
        .columns = columns,
        .scope = .{ .database = target.database, .namespace = target.namespace, .name = target.table, .revision = revision },
    };
    try root.recordPreparedBinding(a, binding);
    return binding;
}

const Point = struct {
    alloc: A,
    result: ?@import("../../managed_point_client.zig").OwnedRow,
    key: []const u8,
    columns: []const catalog.Column,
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
        const public_count = self.columns.len - @intFromBool(private != null);
        if (value != .object or value.object.count() != public_count) return error.InvalidManagedReadResult;
        for (self.columns) |column| {
            if (column.type == .bytea) {
                if (private == null or value.object.contains(column.path)) return error.InvalidManagedReadResult;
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
    if (request.conditions.len != 0 or request.index_equality != null or request.index_range != null or
        request.search != null or request.graph != null or request.text_predicate != null or
        request.include_primary_digest or request.include_document or request.row_refs != null or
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
    const row = try root.server.readManagedRelationalPoint(
        a,
        identity,
        .{
            .target = .{ .database = scope.database, .namespace = scope.namespace, .table = scope.name },
            .key_hex = key_hex,
        },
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
        .cursor = .{ .ptr = point, .next = Point.next, .close = Point.closeCursor, .order_satisfied = true },
    };
    return .{ .ptr = point, .cursors = @as(*const [1]catalog.Cursor, &point.cursor), .close = Point.close };
}
