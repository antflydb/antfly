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
const protected = @import("protected_documents.zig");
const RangeOptions = protected.ColumnTable.RangeOptions;
const Selection = @import("managed_candidates.zig").Selection;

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
        work: catalog.ManagedReadBudget = .{},

        const Self = @This();

        fn backend(self: *Self) catalog.Backend {
            return .{
                .ptr = self,
                .execution_io = self.state.io,
                .pinned_statement_snapshot = true,
                .supports_expression_access_hints = true,
                .vtable = &.{
                    .resolve = resolve,
                    .scan = scan,
                    .open_scan = open,
                    .open_statement = openStatement,
                    // Negotiate bounded public candidates. These cursors do
                    // not attest an output order, SQL still sorts the winners.
                    .supports_scan_order = true,
                    .mutate = mutate,
                    .checkpoint = checkpoint,
                },
            };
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
                .managed_frame_bytes = protected.field_overhead,
                .managed_relational = .{ .policy_id = p.id, .generation = p.generation, .catalog_epoch = p.catalog_epoch },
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

        // All sessions borrow the single statement cut. The public scoring
        // reader carries no protected projections. Only the winning keys and
        // versions outlive each bounded page.
        const Cursor = struct {
            a: A,
            source: *Self,
            session: *Database.RelationalReadSession,
            selected: FieldMask,
            meter: catalog.ManagedMeter,
            selection: ?Selection = null,
            scores: ?*Database.RelationalReadSession = null,
            keys: []const []const u8 = &.{},
            layout: ?*const catalog.Row.TypedLayout = null,
            retained: std.heap.ArenaAllocator,
            position: usize = 0,
            failed: bool = false,

            fn next(raw: *anyopaque, a: A, limit: u32) !catalog.Page {
                const c: *Cursor = @ptrCast(@alignCast(raw));
                if (c.failed) return error.SqlStatementSnapshotRequired;
                errdefer c.failed = true;
                try checkpoint(c.source);
                if (limit == 0) return .{ .rows = &.{} };
                const page = if (c.scores != null)
                    try c.scorePage(a)
                else if (c.layout != null)
                    try c.hydratePage(a, limit)
                else
                    try c.scanPage(a, limit);
                errdefer page.deinit();
                try checkpoint(c.source);
                return page;
            }

            // A continuation in a retained SQL cursor is an opaque progress
            // marker. A filtered or scoring page can advance without output.
            fn continuation(c: *Cursor, a: A, more: bool) !?[]const u8 {
                return if (more) try a.dupe(u8, std.mem.asBytes(&c.meter.work.owner_pages)) else null;
            }

            fn scorePage(c: *Cursor, a: A) !catalog.Page {
                const scores = c.scores.?;
                const records = try c.meter.remaining.nextRecords();
                var page = try scores.nextTypedPage(a, c.source.state.io, .{
                    .rows = records,
                    .records = records,
                    .target_bytes = catalog.ManagedMeter.native_page_target,
                });
                defer page.deinit();
                try c.meter.accountNative(.{
                    .records_examined = @intCast(page.records_examined),
                    .primary_lookups = @intCast(page.primary_lookups),
                    .projected_bytes = @intCast(page.output_bytes),
                    .public_scores = @intCast(page.rows.len),
                }, 0, 0);
                const selection = &c.selection.?;
                for (page.rows) |row| {
                    try c.source.state.io.checkCancel();
                    try selection.observeRow(c.source.state.column_schema.?, row);
                }
                if (!page.more) {
                    selection.seal();
                    scores.deinit();
                    c.scores = null;
                }
                var arena = std.heap.ArenaAllocator.init(a);
                errdefer arena.deinit();
                const after = try c.continuation(arena.allocator(), page.more or selection.count != 0);
                return .{ .rows = &.{}, .after = after, .owned_arena = arena };
            }

            fn sqlRow(row: anytype) catalog.Row {
                return .{
                    .id = row.key,
                    .version = row.version,
                    .value = row.typed orelse .null,
                    .typed_cells = row.typed_cells,
                    .sql_nulls = row.sql_nulls,
                    .expected_content_digest = row.expected_content_digest,
                };
            }

            fn reveal(c: *Cursor, a: A, rows: []catalog.Row) ![]const []u8 {
                try checkpoint(c.source);
                return c.source.state.revealSqlPage(a, c.source.grant, c.selected, rows);
            }

            fn scanPage(c: *Cursor, a: A, limit: u32) !catalog.Page {
                const records = try c.meter.remaining.nextRecords();
                var page = try c.session.nextTypedPage(a, c.source.state.io, .{
                    .rows = @min(limit, records),
                    .records = records,
                    .native_cells = true,
                    .target_bytes = catalog.ManagedMeter.native_page_target,
                    .output_bytes = catalog.ManagedMeter.native_row_limit,
                });
                errdefer page.deinit();
                try c.meter.accountNative(.{
                    .records_examined = @intCast(page.records_examined),
                    .primary_lookups = @intCast(page.primary_lookups),
                    .projected_bytes = @intCast(page.output_bytes),
                }, page.rows.len, @intCast(c.selected.count()));
                const arena = page.arena.allocator();
                const rows = try arena.alloc(catalog.Row, page.rows.len);
                for (page.rows, rows) |row, *out| out.* = sqlRow(row);
                const after = try c.continuation(arena, page.more);
                const secrets = try c.reveal(arena, rows);
                // Typed cells borrow the owner's page. Transfer both its
                // native release callback and the local projection arena.
                return .{
                    .rows = rows,
                    .after = after,
                    .sensitive_bytes = secrets,
                    .storage_page = .{ .arena = page.arena, .owner_release = page.owner_release, .rows = &.{}, .after = after },
                };
            }

            fn hydratePage(c: *Cursor, a: A, limit: u32) !catalog.Page {
                const total = if (c.selection) |*s| s.count else c.keys.len;
                if (c.position == total) return .{ .rows = &.{} };
                var keys: [64][]const u8 = undefined;
                const n = @min(total - c.position, limit, keys.len, try c.meter.remaining.nextRecords());
                for (keys[0..n], c.position..) |*key, i| key.* = if (c.selection) |*s| s.keyAt(i) else c.keys[i];
                var owned = std.heap.ArenaAllocator.init(a);
                errdefer owned.deinit();
                const arena = owned.allocator();
                const layout = try c.layout.?.clone(arena);
                const batch = try c.session.lookupSqlBatch(arena, keys[0..n], layout, catalog.ManagedMeter.native_page_target);
                if (batch.consumed == 0 or batch.consumed > n or batch.rows.len != batch.consumed)
                    return error.InvalidSqlBackendResponse;
                const output = try arena.alloc(catalog.Row, batch.rows.len);
                var count: usize = 0;
                for (batch.rows, 0..) |maybe, i| {
                    const row = maybe orelse {
                        if (c.selection != null) return error.InvalidProtectedRangeCursor;
                        continue;
                    };
                    if (!std.mem.eql(u8, row.key, keys[i])) return error.InvalidSqlBackendResponse;
                    if (c.selection) |*s| try s.requireVersion(c.position + i, row.version);
                    output[count] = sqlRow(row);
                    count += 1;
                }
                try c.meter.accountNative(.{
                    .records_examined = @intCast(batch.consumed),
                    .primary_lookups = @intCast(batch.consumed),
                    .projected_bytes = @intCast(batch.output_bytes),
                }, count, @intCast(c.selected.count()));
                c.position += batch.consumed;
                const after = try c.continuation(arena, c.position < total);
                const secrets = try c.reveal(arena, output[0..count]);
                return .{ .rows = output[0..count], .after = after, .sensitive_bytes = secrets, .owned_arena = owned };
            }

            fn close(raw: *anyopaque) void {
                const c: *Cursor = @ptrCast(@alignCast(raw));
                if (c.scores) |scores| scores.deinit();
                c.session.deinit();
                c.retained.deinit();
                c.a.destroy(c);
            }
        };

        const Statement = struct {
            a: A,
            cursors: []catalog.Cursor,
            initialized: usize = 0,

            fn close(raw: *anyopaque) void {
                const set: *Statement = @ptrCast(@alignCast(raw));
                for (set.cursors[0..set.initialized]) |cursor| cursor.close(cursor.ptr);
                set.a.free(set.cursors);
                set.a.destroy(set);
            }
        };

        /// Each alias has its own projection, reader and ordering. They share
        /// only the captured statement, live grant and physical work budget.
        fn openStatement(raw: *anyopaque, a: A, scans: []const catalog.StatementScan) !catalog.StatementRead {
            if (scans.len == 0 or scans.len > 64) return error.SqlProgramLimitExceeded;
            const set = try a.create(Statement);
            const cursors = a.alloc(catalog.Cursor, scans.len) catch |err| {
                a.destroy(set);
                return err;
            };
            set.* = .{ .a = a, .cursors = cursors };
            errdefer Statement.close(set);
            for (scans, cursors) |entry, *out| {
                out.* = (try open(raw, a, entry.table, entry.request)) orelse return error.SqlStatementSnapshotRequired;
                set.initialized += 1;
            }
            try checkpoint(raw);
            return .{ .ptr = set, .cursors = cursors, .close = Statement.close };
        }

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
            const fields = try temp.alloc([]const u8, req.fields.len + 1);
            var count: usize = 0;
            var selected: FieldMask = .empty;
            for (req.fields) |field| {
                if (std.mem.eql(u8, field, "_id")) continue;
                if ((schema.columns.get(field) orelse return error.Forbidden) == .blob)
                    selected.set(self.grantedOrdinal(field) orelse return error.Forbidden);
                fields[count] = field;
                count += 1;
            }
            const bounds = req.managed_primary_bounds;
            const sparse: []const []const u8 = if (req.primary_key == null and RangeOptions.validPublicKeys(bounds.alternatives))
                bounds.alternatives
            else
                &.{};
            var retained = std.heap.ArenaAllocator.init(a);
            errdefer retained.deinit();
            const keep = retained.allocator();
            var selection: ?Selection = null;
            if (selected.count() != 0) {
                if (req.managed_candidates) |order| {
                    if (sparse.len != 0 or req.primary_key != null) return error.InvalidSqlBackendResponse;
                    switch (schema.columns.get(order.column) orelse return error.InvalidSqlBackendResponse) {
                        .integer, .boolean => {},
                        else => return error.Forbidden,
                    }
                    if (!order.validProjection(fields[0..count])) {
                        fields[count] = order.column;
                        count += 1;
                    }
                    selection = try Selection.init(keep, order);
                }
            }
            const hydrate = sparse.len != 0 or selection != null;
            const conditions = try temp.alloc(types.RelationalRowQuery.Condition, req.conditions.len);
            for (req.conditions, conditions) |condition, *target| {
                if ((schema.columns.get(condition.column) orelse return error.UnsupportedProtectedSql) == .blob) return error.Forbidden;
                target.* = .{ .column = condition.column, .value = if (condition.datum().sql_null) .null else condition.datum().value, .op = switch (condition.op) {
                    .neq => .ne,
                    inline else => |tag| @field(@FieldType(types.RelationalRowQuery.Condition, "op"), @tagName(tag)),
                } };
            }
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
                    .auto_index = !hydrate and from_key.len == 0 and to_key.len == 0 and !req.primary_order,
                    .schema_version = table.schema_version,
                },
            };
            const c = try a.create(Cursor);
            errdefer a.destroy(c);
            const database = &self.state.connection.db;
            const session = try database.openRelationalReadSessionAtSnapshot(a, from_key, to_key, opts, self.cut);
            errdefer session.deinit();
            const keys = try RangeOptions.copyPublicKeys(keep, sparse);
            const layout = if (hydrate) try (try catalog.Row.TypedLayout.init(temp, fields[0..count])).clone(keep) else null;
            const scores = if (selection) |order| blk: {
                var scoring = opts;
                scoring.fields = &.{order.column};
                scoring.relational_query.?.fields = scoring.fields;
                // The scoring session may choose a permitted public index.
                // Keep the hydration session primary-only on the same cut.
                scoring.relational_query.?.auto_index = from_key.len == 0 and to_key.len == 0 and conditions.len != 0;
                break :blk try database.openRelationalReadSessionAtSnapshot(a, from_key, to_key, scoring, self.cut);
            } else null;
            c.* = .{
                .a = a,
                .source = self,
                .selected = selected,
                .session = session,
                .retained = retained,
                .layout = layout,
                .keys = keys,
                .selection = selection,
                .scores = scores,
                .meter = .{ .remaining = &self.work },
            };
            const ceiling: ?u64 = if (req.primary_key != null) 1 else if (keys.len != 0) keys.len else if (selection) |order| order.winners.len else null;
            return .{
                .ptr = c,
                .next = Cursor.next,
                .close = Cursor.close,
                .managed_meter = &c.meter,
                .managed_access = .{
                    .path = if (req.primary_key != null) .point else if (keys.len != 0) .sparse else if (from_key.len != 0 or to_key.len != 0) .range else .scan,
                    .public_conditions = @intCast(conditions.len),
                    .public_columns_per_row = @intCast(count - selected.count()),
                    .private_cells_per_row = @intCast(selected.count()),
                    .candidate_limit_per_shard = if (selection) |order| @intCast(order.winners.len) else 0,
                },
                .row_upper_bound = ceiling,
            };
        }
    };
}
