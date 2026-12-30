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

//! A context statement selecting keys can disclose membership even when
//! hydration finds no rows. Only a direct primary scan has one table-wide
//! audience. Other plans keep executing under their normal authorization.
const std = @import("std");
const local = @import("antfly_local_sources");
const catalog = local.sql_catalog;
const describe = local.sql_describe;

fn directQuery(compiled: *const local.sql_compiler.Compiled) ?*const local.sql_ast.Select {
    if (compiled.statement != .select or compiled.parameter_count != 0) return null;
    const q = &compiled.statement.select;
    if (q.table == null or q.source != null or q.ctes.len != 0 or q.set_operation != null or
        q.values_arms.len != 0 or q.generated_values or q.distinct != null or q.locking != null or
        q.predicate != null or q.group_by.len != 0 or q.having != null or q.windows.len != 0 or
        q.limit != null or q.offset != null or q.count_all or q.columns.len != 1 or q.order_by.len > 1 or
        q.catalog_calls_bound or q.required_output_columns != null or q.scalar_cardinality_limit or
        q.internal_projection or q.phase_inputs or q.invocation_constants.len != 0 or
        q.selection_staged or q.selection_prefix or q.order_aliases_expanded) return null;
    const projection = q.columns[0];
    if (!std.mem.eql(u8, projection.field, "_id") or projection.alias != null or
        projection.expression != null or projection.wildcard or projection.bound_column != null) return null;
    for (q.order_by) |order| {
        if (!std.mem.eql(u8, order.field, "_id") or order.expression != null or
            order.position != null or order.descending or order.nulls_first != null) return null;
    }
    return q;
}

pub const Observer = struct {
    prior: @FieldType(catalog.Backend, "execution_binding_validator"),
    database: []const u8,
    namespace: []const u8,
    name: []const u8,
    ordered: bool,
    result: *?u64,
    observed: bool = false,

    /// Install after admission probes. Streaming and buffered execution both
    /// validate the final binding, including plans that never open a cursor.
    pub fn install(self: *Observer, backend: *catalog.Backend, compiled: *const local.sql_compiler.Compiled, database: []const u8, namespace: []const u8, result: *?u64) void {
        result.* = null;
        const query = directQuery(compiled) orelse return;
        const target = query.table.?;
        self.* = .{
            .prior = backend.execution_binding_validator,
            .database = target.database orelse database,
            .namespace = target.namespace orelse namespace,
            .name = target.table,
            .ordered = query.order_by.len != 0,
            .result = result,
        };
        backend.execution_binding_validator = .{ .ptr = self, .validate = observe };
    }

    fn observe(raw: *anyopaque, a: std.mem.Allocator, bound: describe.BoundStatement) anyerror!void {
        const self: *Observer = @ptrCast(@alignCast(raw));
        const previous = self.result.*;
        const first = !self.observed;
        self.result.* = null;
        self.observed = true;
        if (self.prior) |prior| try prior.validate(prior.ptr, a, bound);
        const id = self.tableId(bound);
        // A stream may decline in favor of buffered execution. Never let a
        // second binding replace a different or unqualified first binding.
        if (first or previous == id) self.result.* = id;
    }

    fn tableId(self: *const Observer, bound: describe.BoundStatement) ?u64 {
        if (bound.action != .read or bound.relation != null or bound.aggregate != null or
            bound.window != null or bound.locking != null or bound.effect_graph != null or
            bound.columns.len != 1 or !std.mem.eql(u8, bound.columns[0].name, "_id") or
            bound.order_keys.len != @intFromBool(self.ordered) or bound.primary_order != self.ordered or
            bound.scalars.predicate != null) return null;
        for (bound.scalars.projections) |program| if (program != null) return null;
        for (bound.scalars.orders) |program| if (program != null) return null;
        const table = bound.table orelse return null;
        const scope = table.scope orelse return null;
        if (!std.mem.eql(u8, self.database, scope.database) or !std.mem.eql(u8, self.namespace, scope.namespace) or
            !std.mem.eql(u8, self.name, scope.name)) return null;
        if (table.id == 0 or table.physical_name.len == 0 or table.graph != null or
            table.binding_scope != null or table.read_authority != null or table.virtual_columns_override != null or
            table.managed_relational != null or table.private_generation != null or table.materialized_view_id != null or
            table.external_base_source != null or table.external_indexes != null or table.is_partition_parent or
            table.partition_family != null or table.partition_parent != null or table.partition_route != null or
            table.partition_guard != null or table.row_policy_purpose != .ordinary or table.sql_persistence != null) return null;
        return table.id;
    }
};

const TestSource = struct {
    checks: usize = 0,
    scans: usize = 0,
    canceled: bool = false,
    table: catalog.Table = .{
        .id = 73,
        .physical_name = "native_memberships",
        .schema_version = 1,
        .columns = &.{},
        .storage_mode = .document,
        .scope = .{ .database = "default", .namespace = "public", .name = "memberships", .revision = 9 },
    },

    fn backend(self: *@This()) catalog.Backend {
        return .{
            .ptr = self,
            .pinned_statement_snapshot = true,
            .execution_binding_validator = .{ .ptr = self, .validate = validate },
            .vtable = &.{ .resolve = resolve, .scan = scan, .mutate = undefined, .checkpoint = checkpoint },
        };
    }

    fn validate(raw: *anyopaque, _: std.mem.Allocator, _: describe.BoundStatement) !void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        self.checks += 1;
        if (self.canceled) return error.Canceled;
    }

    fn resolve(raw: *anyopaque, _: std.mem.Allocator, name: local.sql_ast.Name, action: catalog.Action) !catalog.Table {
        const self: *@This() = @ptrCast(@alignCast(raw));
        try std.testing.expectEqual(.read, action);
        try std.testing.expectEqualStrings("memberships", name.table);
        return self.table;
    }

    fn checkpoint(_: *anyopaque) !void {}

    fn scan(raw: *anyopaque, _: std.mem.Allocator, table: catalog.Table, _: catalog.Scan) !catalog.Page {
        const self: *@This() = @ptrCast(@alignCast(raw));
        try std.testing.expectEqual(self.table.id, table.id);
        self.scans += 1;
        return .{ .rows = &.{} };
    }
};

test "statement SQL corpus observes the executed membership table on empty buffered and streamed reads" {
    const a = std.testing.allocator;
    for ([_][]const u8{ "SELECT _id FROM memberships", "SELECT _id FROM public.memberships ORDER BY _id" }, 0..) |sql, i| {
        var compiled = try local.sql_compiler.compile(a, sql, .{});
        defer compiled.deinit();
        var reader = TestSource{};
        var backend = reader.backend();
        var id: ?u64 = 99;
        var observer: Observer = undefined;
        observer.install(&backend, &compiled, "default", "public", &id);
        try std.testing.expect(id == null);
        if (i == 0) {
            var result = try local.sql_runtime.execute(a, backend, &compiled, &.{}, .{});
            defer result.deinit();
            try std.testing.expectEqual(@as(usize, 0), result.output.rowCount());
        } else {
            const stream = (try local.sql_read_stream.Stream.open(a, backend, &compiled, &.{}, .{})) orelse return error.ExpectedStream;
            defer stream.close();
            var page = try stream.next(1);
            defer page.deinit();
            try std.testing.expect(page.exhausted);
        }
        try std.testing.expectEqual(@as(?u64, 73), id);
        try std.testing.expectEqual(@as(usize, 1), reader.checks);
        try std.testing.expectEqual(@as(usize, 1), reader.scans);
    }
}

test "statement SQL corpus excludes computed outputs, filters, order expressions and multiple sources" {
    for ([_][]const u8{
        "SELECT * FROM memberships",
        "SELECT title AS _id FROM memberships",
        "SELECT _id, title FROM memberships",
        "SELECT 'a' AS _id FROM memberships",
        "SELECT DISTINCT _id FROM memberships",
        "SELECT _id FROM memberships WHERE _id = 'a'",
        "SELECT _id FROM memberships ORDER BY title",
        "SELECT _id FROM memberships ORDER BY _id DESC",
        "SELECT _id FROM memberships LIMIT 1",
        "SELECT _id FROM (SELECT _id FROM memberships) AS selected_rows",
        "SELECT m._id FROM memberships m JOIN orgs o ON m._id = o._id",
        "WITH m AS (SELECT _id FROM memberships) SELECT _id FROM m",
        "SELECT _id FROM memberships UNION ALL SELECT _id FROM orgs",
    }) |sql| {
        var compiled = try local.sql_compiler.compile(std.testing.allocator, sql, .{});
        defer compiled.deinit();
        try std.testing.expect(directQuery(&compiled) == null);
    }
}

test "statement SQL corpus preserves cancellation and rejects changed or indirect bindings" {
    const a = std.testing.allocator;
    var compiled = try local.sql_compiler.compile(a, "SELECT _id FROM memberships", .{});
    defer compiled.deinit();
    var reader = TestSource{ .canceled = true };
    var backend = reader.backend();
    var observer: Observer = undefined;
    var id: ?u64 = null;
    observer.install(&backend, &compiled, "default", "public", &id);
    try std.testing.expectError(error.Canceled, local.sql_runtime.execute(a, backend, &compiled, &.{}, .{}));
    try std.testing.expect(id == null);
    try std.testing.expectEqual(@as(usize, 0), reader.scans);

    reader.canceled = false;
    var description = try describe.describe(a, reader.backend(), &compiled, &.{});
    defer description.deinit();
    backend = reader.backend();
    observer.install(&backend, &compiled, "default", "public", &id);
    const validator = backend.execution_binding_validator.?;
    try validator.validate(validator.ptr, a, description.binding);
    try std.testing.expectEqual(@as(?u64, 73), id);
    var rebound = description.binding;
    rebound.table.?.id = 74;
    try validator.validate(validator.ptr, a, rebound);
    try std.testing.expect(id == null);
    try validator.validate(validator.ptr, a, description.binding);
    try std.testing.expect(id == null);

    var indirect = description.binding;
    indirect.table.?.scope.?.namespace = "elsewhere";
    try std.testing.expect(observer.tableId(indirect) == null);
    indirect = description.binding;
    indirect.table.?.is_partition_parent = true;
    try std.testing.expect(observer.tableId(indirect) == null);
    indirect = description.binding;
    indirect.table.?.materialized_view_id = 51;
    try std.testing.expect(observer.tableId(indirect) == null);
    indirect = description.binding;
    indirect.table.?.sql_persistence = .{ .kind = .unlogged, .owner_node_id = 1, .owner_store_id = 2, .generation_instance = @splat(3), .data_generation = 1 };
    try std.testing.expect(observer.tableId(indirect) == null);
}
