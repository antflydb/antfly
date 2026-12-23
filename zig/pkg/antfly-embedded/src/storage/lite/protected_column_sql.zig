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

//! Grant-scoped SQL projection of an enrolled encrypted-column table.
const std = @import("std");
const ast = @import("../../sql/ast.zig");
const catalog = @import("../../sql/catalog.zig");
const compiler = @import("../../sql/compiler.zig");
const runtime = @import("../../sql/runtime.zig");
const types = @import("../db/types.zig");
const Database = @FieldType(@import("connection.zig").Connection, "db");
const A = std.mem.Allocator;

/// Compile with the normal PostgreSQL frontend. All physical reads use the
/// same storage snapshot. Public reads never admit private columns.
pub fn execute(a: A, state: anytype, token: []const u8, decrypt: bool, sql: []const u8, parameters: []const std.json.Value) !runtime.Result {
    const grant = try state.admit(token, .read, decrypt);
    var compiled = try compiler.compile(a, sql, .{});
    defer compiled.deinit();
    if (compiled.statement != .select or compiled.requiresWriteAdmission() or compiled.uses_sequences or compiled.uses_advisory)
        return error.UnsupportedProtectedSql;
    const database = &state.connection.db;
    var cut = blk: {
        var fence = (try database.tryStatementReadFence()) orelse return error.SqlStatementSnapshotRequired;
        defer fence.release();
        break :blk try database.captureRelationalStatementSnapshotAtFence(&fence);
    };
    defer cut.deinit();
    var source: Adapter(@TypeOf(state)) = .{ .state = state, .grant = grant, .cut = &cut };
    var result = try runtime.execute(a, source.backend(), &compiled, parameters, .{ .spill_bytes = 0 });
    errdefer result.deinit();
    try grant.check(state);
    return result;
}

fn Adapter(comptime StatePtr: type) type {
    return struct {
        state: StatePtr,
        grant: @typeInfo(StatePtr).pointer.child.Grant,
        cut: *Database.RelationalStatementSnapshot,

        const Self = @This();

        fn backend(self: *Self) catalog.Backend {
            return .{ .ptr = self, .execution_io = self.state.io, .pinned_statement_snapshot = true, .vtable = &.{
                .resolve = resolve,
                .scan = scan,
                .open_scan = open,
                .mutate = mutate,
                .checkpoint = checkpoint,
            } };
        }

        fn from(ptr: *anyopaque) *Self {
            return @ptrCast(@alignCast(ptr));
        }

        fn checkpoint(ptr: *anyopaque) !void {
            const self = from(ptr);
            try self.grant.check(self.state);
        }

        const FieldMask = @FieldType(@typeInfo(StatePtr).pointer.child.Grant, "decrypted_fields");

        fn grantedOrdinal(self: *Self, field: []const u8) ?usize {
            const paths = self.state.config.policy.paths();
            var it = self.grant.decrypted_fields.iterator(.{});
            while (it.next()) |ordinal| {
                if (std.mem.eql(u8, paths[ordinal], field)) return ordinal;
            }
            return null;
        }

        fn resolve(ptr: *anyopaque, a: A, name: ast.Name, action: catalog.Action) !catalog.Table {
            try checkpoint(ptr);
            const self = from(ptr);
            const p = self.state.config.policy;
            if (action != .read) return error.Forbidden;
            if (!std.mem.eql(u8, name.table, p.table) or
                (name.database != null and !std.mem.eql(u8, name.database.?, p.database)) or
                (name.namespace != null and !std.mem.eql(u8, name.namespace.?, "public"))) return error.UndefinedTable;
            const columns = self.state.column_schema.?.columns;
            const private = try a.alloc([]const u8, self.grant.decrypted_fields.count());
            var ordinals = self.grant.decrypted_fields.iterator(.{});
            for (private) |*name_slot| name_slot.* = p.paths()[ordinals.next().?];
            const visible = try a.alloc(catalog.Column, columns.count() - self.state.column_schema.?.private_count + private.len);
            var i: usize = 0;
            for (columns.keys(), columns.values()) |field, kind| {
                const logical: ast.ColumnType = switch (kind) {
                    .keyword => .string,
                    .integer => .integer,
                    .boolean => .boolean,
                    .blob => if (self.grantedOrdinal(field) != null) .bytea else continue,
                };
                visible[i] = .{ .name = field, .path = field, .type = logical, .nullable = false };
                i += 1;
            }
            // Use the managed SQL residual for bytea comparisons. Tracking
            // these columns also makes the runtime erase statement memory.
            return .{
                .managed_relational = if (private.len == 0) null else .{ .policy_id = p.id, .generation = p.generation, .catalog_epoch = p.catalog_epoch },
                .managed_private_projections = private,
                .id = p.table_id,
                .physical_name = p.table,
                .schema_version = 1,
                .columns = visible,
                .scope = .{ .name = p.table, .namespace = "public", .database = p.database, .revision = p.catalog_epoch },
            };
        }

        fn scan(_: *anyopaque, _: A, _: catalog.Table, _: catalog.Scan) !catalog.Page {
            // Reopening independent paged readers would lose the statement cut.
            return error.SqlStatementSnapshotRequired;
        }

        fn mutate(_: *anyopaque, _: A, _: A, _: catalog.Table, _: []const catalog.Mutation) !catalog.MutationOutcome {
            return error.Forbidden;
        }

        const Cursor = struct {
            a: A,
            source: *Self,
            session: *Database.RelationalReadSession,
            selected: FieldMask,

            fn next(raw: *anyopaque, a: A, limit: u32) !catalog.Page {
                const c: *Cursor = @ptrCast(@alignCast(raw));
                try checkpoint(c.source);
                var page = try c.session.nextViewPage(a, @min(limit, 4096));
                errdefer page.deinit();
                const arena = page.arena.allocator();
                const rows = try arena.alloc(catalog.Row, page.rows.len);
                for (page.rows, rows) |row, *out| out.* = row.sqlRow();
                try checkpoint(c.source);
                const secrets = try c.source.state.revealSqlPage(arena, c.source.grant, c.selected, rows);
                return .{ .rows = rows, .after = page.after, .storage_page = page, .sensitive_bytes = secrets };
            }

            fn close(raw: *anyopaque) void {
                const c: *Cursor = @ptrCast(@alignCast(raw));
                c.session.deinit();
                c.a.destroy(c);
            }
        };

        fn open(raw: *anyopaque, a: A, table: catalog.Table, req: catalog.Scan) !?catalog.Cursor {
            try checkpoint(raw);
            const self = from(raw);
            if (req.search != null or req.graph != null or req.text_predicate != null or req.include_document or
                req.index_equality != null or req.index_range != null or req.after != null or req.before != null or
                req.row_refs != null or req.physical_selection != null or req.include_primary_digest)
                return error.UnsupportedProtectedSql;
            const schema = self.state.column_schema.?;
            if (table.id != self.state.config.policy.table_id or !std.mem.eql(u8, table.physical_name, self.state.config.policy.table)) return error.Forbidden;
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const temp = arena.allocator();
            const fields = try temp.alloc([]const u8, req.fields.len);
            var count: usize = 0;
            var selected: FieldMask = .empty;
            for (req.fields) |field| {
                if (std.mem.eql(u8, field, "_id")) continue;
                if ((schema.columns.get(field) orelse return error.Forbidden) == .blob)
                    selected.set(self.grantedOrdinal(field) orelse return error.Forbidden);
                fields[count] = field;
                count += 1;
            }
            const conditions = try temp.alloc(types.RelationalRowQuery.Condition, req.conditions.len);
            for (req.conditions, conditions) |condition, *target| {
                if ((schema.columns.get(condition.column) orelse return error.UnsupportedProtectedSql) == .blob) return error.Forbidden;
                target.* = .{ .column = condition.column, .value = condition.value, .op = switch (condition.op) {
                    .neq => .ne,
                    inline else => |tag| @field(@FieldType(types.RelationalRowQuery.Condition, "op"), @tagName(tag)),
                } };
            }
            const bounds = req.managed_primary_bounds;
            const from_key = req.primary_key orelse if (bounds.lower) |lo| lo.key else "";
            const to_key = req.primary_key orelse if (bounds.upper) |hi| hi.key else "";
            var allowed: [@import("protected_column_schema.zig").max_indexes][]const u8 = undefined;
            const permitted: ?[]const []const u8 = if (self.state.config.policy.index_read_roles.len == 0) null else names: {
                var i: usize = 0;
                var indexes = self.grant.readable_indexes.iterator(.{});
                while (indexes.next()) |ordinal| : (i += 1) allowed[i] = schema.indexes[ordinal].name;
                break :names allowed[0..i];
            };
            const opts: types.ScanOptions = .{
                .relational_allowed_indexes = permitted,
                .fields = fields[0..count],
                .include_all_fields = false,
                .include_documents = true,
                .inclusive_from = req.primary_key != null or (bounds.lower != null and bounds.lower.?.inclusive),
                .exclusive_to = req.primary_key == null and (bounds.upper == null or !bounds.upper.?.inclusive),
                .relational_query = .{
                    .fields = fields[0..count],
                    .conditions = conditions,
                    .auto_index = from_key.len == 0 and to_key.len == 0 and !req.primary_order,
                    .schema_version = table.schema_version,
                },
            };
            const c = try a.create(Cursor);
            errdefer a.destroy(c);
            c.* = .{ .a = a, .source = self, .selected = selected, .session = try self.state.connection.db.openRelationalReadSessionAtSnapshot(a, from_key, to_key, opts, self.cut) };
            return .{ .ptr = c, .next = Cursor.next, .close = Cursor.close };
        }
    };
}
