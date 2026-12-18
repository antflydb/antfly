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

//! Exact expression-index originals through real owners and cold recovery.
const std = @import("std");
const local = @import("antfly_local_sources");
const platform = @import("antfly_platform");
const fixture = @import("../owner_test_fixture.zig");
const client = @import("../owner_test_client.zig");
const lifecycle = @import("sql_index_lifecycle_integration_test.zig");
const server = @import("../../../http_server.zig");
const wire = @import("antfly_metadata_openapi").types;

const Profile = struct { id: []const u8, namespace: []const u8, unique: bool = false, partial: bool = false, covering: bool = false, mutable: bool = false, column_key: bool = false, include_amount: bool = false };
const profiles = [_]Profile{
    .{ .id = "sql-0017", .namespace = "expr_replace_unique", .unique = true },
    .{ .id = "sql-0712", .namespace = "expr_concat", .mutable = true },
    .{ .id = "sql-0713", .namespace = "expr_concat_ws", .mutable = true },
    .{ .id = "sql-0714", .namespace = "expr_lower_wrapped" },
    .{ .id = "sql-0715", .namespace = "expr_lower_cover", .covering = true },
    .{ .id = "sql-0716", .namespace = "expr_upper" },
    .{ .id = "sql-0717", .namespace = "expr_md5" },
    .{ .id = "sql-0718", .namespace = "expr_replace" },
    .{ .id = "sql-0722", .namespace = "expr_partial_unique", .unique = true, .partial = true },
    .{ .id = "sql-0723", .namespace = "expr_partial_wrapped", .unique = true, .partial = true },
};
const Row = struct { id: u8, email: ?[]const u8, tenant: []const u8 = "tenant", status: ?[]const u8 };
const Cut = struct { generation: u64, version: u32, comparison: [32]u8 };

fn command(ctx: *fixture.Context, profile: Profile, sql: []const u8, ddl: bool) !void {
    var response = try client.executeIn(ctx, profile.namespace, sql, if (ddl) .never else .write_admission);
    defer response.deinit(ctx.alloc);
    if (response.status != 200 and !(ddl and response.status == 202)) {
        std.debug.print("expression index command case={s} status={d} sql={s} body={s}\n", .{ profile.id, response.status, sql, response.body });
        return error.ExpressionIndexCommandFailed;
    }
    if (ddl and std.mem.startsWith(u8, sql, "CREATE UNIQUE INDEX")) try lifecycle.awaitIndexPublication(ctx, profile.namespace, sql, response);
    if (ddl and std.mem.startsWith(u8, sql, "CREATE INDEX CONCURRENTLY")) {
        var result = try std.json.parseFromSlice(wire.SQLResponse, ctx.alloc, response.body, .{});
        defer result.deinit();
        try std.testing.expectEqualStrings(if (response.status == 200) "CREATE INDEX" else "DDL PENDING", result.value.command_tag);
        try std.testing.expectEqual(@as(i64, 0), result.value.rows_affected);
        try std.testing.expect(result.value.ddl_receipt != null);
        const expected: @TypeOf(result.value.ddl_receipt.?.state) = if (response.status == 200) .ready else .pending;
        try std.testing.expectEqual(expected, result.value.ddl_receipt.?.state);
    }
}
fn rejection(ctx: *fixture.Context, profile: Profile, sql: []const u8) !void {
    return failure(ctx, profile, sql, "23505", .write_admission, 400);
}
fn failure(ctx: *fixture.Context, profile: Profile, sql: []const u8, code: []const u8, retry: client.Retry, expected_status: u16) !void {
    var response = try client.executeIn(ctx, profile.namespace, sql, retry);
    defer response.deinit(ctx.alloc);
    if (response.status != expected_status) std.debug.print("expression index rejection case={s} status={d} body={s}\n", .{ profile.id, response.status, response.body });
    try std.testing.expectEqual(expected_status, response.status);
    var diagnostic = try std.json.parseFromSlice(struct { code: []const u8, retryable: bool = false }, ctx.alloc, response.body, .{ .ignore_unknown_fields = true });
    defer diagnostic.deinit();
    try std.testing.expectEqualStrings(code, diagnostic.value.code);
    try std.testing.expect(!diagnostic.value.retryable);
}
fn rows(ctx: *fixture.Context, profile: Profile, expected: []const Row) !void {
    var response = try client.executeIn(ctx, profile.namespace, "SELECT id,email,tenant_id,status FROM usage_records ORDER BY id", .read);
    defer response.deinit(ctx.alloc);
    try std.testing.expectEqual(@as(u16, 200), response.status);
    var parsed = try std.json.parseFromSlice(wire.SQLResponse, ctx.alloc, response.body, .{});
    defer parsed.deinit();
    try std.testing.expectEqual(expected.len, parsed.value.rows.len);
    try std.testing.expectEqual(@as(usize, 4), parsed.value.columns.len);
    for (parsed.value.columns, [_][]const u8{ "id", "email", "tenant_id", "status" }) |column, label| try std.testing.expectEqualStrings(label, column.name);
    for (parsed.value.rows, parsed.value.sql_nulls.?, expected) |cells, nulls, want| {
        try std.testing.expectEqual(@as(usize, 4), cells.len);
        const id = try std.fmt.allocPrint(ctx.alloc, "00000000-0000-0000-0000-{d:0>12}", .{want.id});
        defer ctx.alloc.free(id);
        for (cells, nulls, [_]?[]const u8{ id, want.email, want.tenant, want.status }) |cell, is_null, text| {
            try std.testing.expectEqual(text == null, is_null);
            if (text) |value| try std.testing.expectEqualStrings(value, cell.string) else try std.testing.expect(cell == .null);
        }
    }
}
fn indexedRows(ctx: *fixture.Context, profile: Profile, name: []const u8, expected: []const Row) !void {
    const predicate = if (profile.partial)
        "tenant_id='tenant' AND lower(email)='owner@example.com' AND status='active'"
    else if (std.mem.eql(u8, profile.id, "sql-0017") or std.mem.eql(u8, profile.id, "sql-0718"))
        "replace(status,'old','new')='new-start'"
    else if (std.mem.eql(u8, profile.id, "sql-0716"))
        "upper(email)='OWNER@EXAMPLE.COM'"
    else if (std.mem.eql(u8, profile.id, "sql-0717"))
        "md5(email)=md5('owner@example.com')"
    else
        "lower(email)='owner@example.com'";
    const query = try std.fmt.allocPrint(ctx.alloc, "SELECT id FROM usage_records WHERE {s} ORDER BY id", .{predicate});
    defer ctx.alloc.free(query);
    const explain = try std.fmt.allocPrint(ctx.alloc, "EXPLAIN {s}", .{query});
    defer ctx.alloc.free(explain);
    var plan_response = try client.executeIn(ctx, profile.namespace, explain, .read);
    defer plan_response.deinit(ctx.alloc);
    try std.testing.expectEqual(@as(u16, 200), plan_response.status);
    var plan = try std.json.parseFromSlice(wire.SQLResponse, ctx.alloc, plan_response.body, .{});
    defer plan.deinit();
    var declaration_seen = false;
    for (plan.value.rows) |row| if (row[0] == .string and std.mem.indexOf(u8, row[0].string, "index selection: snapshot-local") != null and std.mem.indexOf(u8, row[0].string, name) != null) {
        declaration_seen = true;
    };
    if (!declaration_seen) std.debug.print("expression index plan case={s} body={s}\n", .{ profile.id, plan_response.body });
    try std.testing.expect(declaration_seen);
    // A two-row table may legitimately cost less than an automatic index
    // probe. EXPLAIN must not invent a choice before native snapshot planning.
    // Independently force the exact named tuple span to prove physical index
    // contents and mutation maintenance, rather than weakening this to DDL-only
    // metadata or SQL result counts.
    const metadata = server.StatusSource.fromMetadataHttpService(ctx.metadata.server.svc);
    const domain = local.system_catalog_domain;
    const lookup: domain.ResolveMany = .{ .relations = &.{.{ .namespace = profile.namespace, .name = "usage_records" }} };
    const bytes = try metadata.systemCatalog(ctx.alloc, .{}, .{ .resolve_many = lookup });
    defer ctx.alloc.free(bytes);
    var owner = try std.json.parseFromSlice(domain.ResolvedMany, ctx.alloc, bytes, .{});
    defer owner.deinit();
    try owner.value.validateRelations(lookup);
    const table = owner.value.relations[0] orelse return error.MissingCreatedRelation;
    const reader = ctx.data.http_server.?.table_reads orelse return error.MissingOwnerReadSource;
    // Named tuple reads carry membership proofs. Admit their durable tracking
    // capability through the normal writer before pinning the read cut.
    const writer = ctx.data.http_server.?.table_writes orelse return error.MissingOwnerWriteSource;
    try writer.activateRangeTracking(ctx.alloc, table.table.name, .{});
    var md5: [16]u8 = undefined;
    std.crypto.hash.Md5.hash("owner@example.com", &md5, .{});
    const md5_text = std.fmt.bytesToHex(md5, .lower);
    const key = if (std.mem.eql(u8, profile.id, "sql-0017") or std.mem.eql(u8, profile.id, "sql-0718")) "new-start" else if (std.mem.eql(u8, profile.id, "sql-0716")) "OWNER@EXAMPLE.COM" else if (std.mem.eql(u8, profile.id, "sql-0717")) &md5_text else "owner@example.com";
    const tuple: []const std.json.Value = if (profile.partial) &.{ .{ .string = "tenant" }, .{ .string = key } } else &.{.{ .string = key }};
    var physical_page = page: {
        const deadline = platform.time.monotonicNs() +| 15 * std.time.ns_per_s;
        const physical = admitted: {
            while (true) {
                try ctx.checkDrivers();
                if (platform.time.monotonicNs() >= deadline) return error.IndexProbeAdmissionTimeout;
                const view = reader.openRelationalRead(ctx.alloc, table.table.name, "", "", .{
                    .fields = &.{"id"},
                    .include_documents = true,
                    .include_range_proofs = true,
                    .execution_deadline_ns = deadline,
                    .limit = 128,
                    .relational_query = .{
                        .index = name,
                        .schema_version = table.owner.schema_version,
                        .fields = &.{"id"},
                        .lower = .{ .values = tuple },
                        .upper = .{ .values = tuple },
                        // Exact named reads need the same typed membership
                        // predicate as SQL, not just equal key bounds.
                        .conditions = if (profile.partial) &.{.{ .column = "status", .op = .eq, .value = .{ .string = "active" } }} else &.{},
                    },
                }, .read_index) catch |err| switch (err) {
                    // No read view or row has escaped admission. Reopen the whole
                    // cut, just as the mounted SQL read client does; never retry
                    // a write, a page, or an integrity failure here.
                    error.SqlStatementReadUnavailable => {
                        try ctx.io.sleep(.fromMilliseconds(20), .awake);
                        continue;
                    },
                    else => return err,
                };
                break :admitted view orelse return error.MissingOwnerReadSource;
            }
        };
        defer physical.deinit();
        break :page try physical.next(ctx.alloc, 128);
    };
    defer physical_page.deinit();
    try std.testing.expect(physical_page.after == null);
    var response = try client.executeIn(ctx, profile.namespace, query, .read);
    defer response.deinit(ctx.alloc);
    if (response.status != 200) std.debug.print("expression index query case={s} body={s}\n", .{ profile.id, response.body });
    try std.testing.expectEqual(@as(u16, 200), response.status);
    var parsed = try std.json.parseFromSlice(wire.SQLResponse, ctx.alloc, response.body, .{});
    defer parsed.deinit();
    var count: usize = 0;
    for (expected) |row| {
        const matches = if (profile.partial)
            std.mem.eql(u8, row.tenant, "tenant") and row.status != null and std.mem.eql(u8, row.status.?, "active") and row.email != null and std.ascii.eqlIgnoreCase(row.email.?, "owner@example.com")
        else if (std.mem.eql(u8, profile.id, "sql-0017") or std.mem.eql(u8, profile.id, "sql-0718"))
            row.status != null and (std.mem.eql(u8, row.status.?, "old-start") or std.mem.eql(u8, row.status.?, "new-start"))
        else if (std.mem.eql(u8, profile.id, "sql-0717"))
            row.email != null and std.mem.eql(u8, row.email.?, "owner@example.com")
        else
            row.email != null and std.ascii.eqlIgnoreCase(row.email.?, "owner@example.com");
        if (!matches) continue;
        try std.testing.expect(count < parsed.value.rows.len);
        const id = try std.fmt.allocPrint(ctx.alloc, "00000000-0000-0000-0000-{d:0>12}", .{row.id});
        defer ctx.alloc.free(id);
        try std.testing.expectEqualStrings(id, parsed.value.rows[count][0].string);
        // Equal expression keys are ordered by physical row identity, not
        // this table's logical UUID key. Verify exact membership and unique
        // occurrence independently of the SQL ORDER BY above.
        var occurrences: usize = 0;
        for (physical_page.rows) |physical_row| {
            const physical_id = try physical_row.cell("id");
            try std.testing.expect(!physical_id.sql_null);
            if (std.mem.eql(u8, id, physical_id.value.string)) occurrences += 1;
        }
        try std.testing.expectEqual(@as(usize, 1), occurrences);
        count += 1;
    }
    try std.testing.expectEqual(count, parsed.value.rows.len);
    try std.testing.expectEqual(count, physical_page.rows.len);
}
fn ready(ctx: *fixture.Context, profile: Profile, name: []const u8, expected_id: u64) !Cut {
    const domain = local.system_catalog_domain;
    const metadata = server.StatusSource.fromMetadataHttpService(ctx.metadata.server.svc);
    const lookup: domain.ResolveMany = .{ .relations = &.{.{ .namespace = profile.namespace, .name = "usage_records" }}, .include_query_definitions = true };
    const reader = ctx.data.http_server.?.table_reads orelse return error.MissingOwnerReadSource;
    const deadline = platform.time.monotonicNs() +| 15 * std.time.ns_per_s;
    while (platform.time.monotonicNs() < deadline) {
        try ctx.checkDrivers();
        const bytes = metadata.systemCatalog(ctx.alloc, .{ .deadline_ns = deadline }, .{ .resolve_many = lookup }) catch |err| switch (err) {
            error.CatalogPublicationProofPending, error.CatalogOccupancyNotReady => {
                try ctx.io.sleep(.fromMilliseconds(20), .awake);
                continue;
            },
            else => return err,
        };
        defer ctx.alloc.free(bytes);
        var resolved = try std.json.parseFromSlice(domain.ResolvedMany, ctx.alloc, bytes, .{});
        defer resolved.deinit();
        try resolved.value.validateRelations(lookup);
        const relation = resolved.value.relations[0] orelse return error.MissingCreatedRelation;
        try std.testing.expectEqual(expected_id, relation.owner.table_id);
        var schema = try std.json.parseFromSlice(std.json.Value, ctx.alloc, relation.table.query_definition.?.schema_json, .{});
        defer schema.deinit();
        const definitions = schema.value.object.get("relational_indexes").?.array.items;
        var found = false;
        for (definitions) |definition| if (std.mem.eql(u8, name, definition.object.get("name").?.string)) {
            const keys = definition.object.get("keys").?.array.items;
            try std.testing.expectEqual(@as(usize, if (profile.partial and !profile.column_key) 2 else 1), keys.len);
            try std.testing.expectEqual(!profile.column_key, keys[keys.len - 1].object.get("expression") != null);
            if (profile.column_key) try std.testing.expectEqualStrings("status", keys[0].object.get("column").?.string);
            try std.testing.expectEqual(@as(usize, if (profile.include_amount) 2 else @intFromBool(profile.covering)), definition.object.get("include_columns").?.array.items.len);
            if (profile.include_amount) {
                const included = definition.object.get("include_columns").?.array.items;
                try std.testing.expectEqualStrings("tenant_id", included[0].string);
                try std.testing.expectEqualStrings("amount", included[1].string);
            }
            try std.testing.expectEqual(profile.partial, definition.object.get("where").?.array.items.len != 0);
            found = true;
        };
        try std.testing.expect(found);
        const native = local.storage_db_relational_index_status_contract;
        const request = try std.json.Stringify.valueAlloc(ctx.alloc, native.Request{ .name = name, .schema_version = relation.owner.schema_version }, .{});
        defer ctx.alloc.free(request);
        const observed = reader.lookup(ctx.alloc, relation.table.name, "", .{ .relational_index_status_json = request, .execution_deadline_ns = deadline }, .read_index) catch |err| switch (err) {
            error.PreparedGenerationChanged, error.GroupLeaderUnavailable, error.LeaderUnavailable, error.NotLeader, error.UnknownGroup, error.ReadIndexTimeout, error.ReadUnavailable, error.StorageReadTemporarilyUnavailable, error.IndexNotFound => null,
            else => return err,
        };
        if (observed) |value| {
            var response = value;
            defer response.deinit(ctx.alloc);
            var status = try std.json.parseFromSlice(native.Status, ctx.alloc, response.json, .{});
            defer status.deinit();
            try std.testing.expectEqual(expected_id, status.value.table_id);
            try std.testing.expectEqual(relation.owner.schema_version, status.value.schema_version);
            if (status.value.state == .failed) return error.ExpressionIndexBuildFailed;
            if (status.value.state == .ready) {
                try std.testing.expectEqual(@TypeOf(status.value.failure).none, status.value.failure);
                try std.testing.expect(status.value.generation != 0);
                try std.testing.expect(!std.mem.allEqual(u8, &status.value.comparison, 0));
                return .{ .generation = status.value.generation, .version = status.value.schema_version, .comparison = status.value.comparison };
            }
        }
        try ctx.io.sleep(.fromMilliseconds(20), .awake);
    }
    return error.ExpressionIndexBuildTimeout;
}

fn Campaign(comptime nonunique_only: bool) type {
    return struct {
        ids: [profiles.len]u64 = undefined,
        cuts: [profiles.len]?Cut = @splat(null),
        expected: [profiles.len][6]Row = undefined,
        counts: [profiles.len]usize = @splat(0),
        pub fn beforeRestart(self: *@This(), ctx: *fixture.Context) !void {
            var corpus = try local.sql_parity_fixtures.Corpus.init(ctx.alloc);
            defer corpus.deinit();
            for (profiles, 0..) |profile, position| {
                if (nonunique_only and profile.unique) continue;
                const ns = try std.fmt.allocPrint(ctx.alloc, "CREATE SCHEMA {s}", .{profile.namespace});
                defer ctx.alloc.free(ns);
                try command(ctx, .{ .id = profile.id, .namespace = "public" }, ns, true);
                try std.testing.expect((try lifecycle.relationOwner(ctx, profile.namespace)) == null);
                try command(ctx, profile, "CREATE TABLE usage_records(id UUID PRIMARY KEY,email TEXT,tenant_id TEXT,status TEXT)", true);
                self.ids[position] = try lifecycle.owner(ctx, profile.namespace);
                try fixture.waitForDonorRoute(ctx.alloc, ctx.io, ctx.metadata, ctx.data, self.ids[position]);
                try lifecycle.waitEnforced(ctx, profile.namespace);
                if (nonunique_only and std.mem.eql(u8, profile.id, "sql-0712")) {
                    for ([_][]const u8{ "COPY usage_records TO STDOUT", "COPY (SELECT 1 AS n) TO STDOUT" }) |statement|
                        try failure(ctx, profile, statement, "0A000", .never, 501);
                }
                const first_status = if (profile.partial) "active" else "old-start";
                const second_status = if (profile.partial) "active" else "old-finish";
                const seed = try std.fmt.allocPrint(ctx.alloc, "INSERT INTO usage_records(id,email,tenant_id,status) VALUES('00000000-0000-0000-0000-000000000001','Owner@Example.com','tenant','{s}'),('00000000-0000-0000-0000-000000000002','other@example.com','tenant','{s}')", .{ first_status, second_status });
                defer ctx.alloc.free(seed);
                try command(ctx, profile, seed, false);
                self.expected[position][0] = .{ .id = 1, .email = "Owner@Example.com", .status = first_status };
                self.expected[position][1] = .{ .id = 2, .email = "other@example.com", .status = second_status };
                self.counts[position] = 2;
                try rows(ctx, profile, self.expected[position][0..self.counts[position]]);
                const original = try corpus.get(profile.id);
                try std.testing.expectEqual(@as(usize, 0), original.params.len);
                var compiled = try local.sql_compiler.compile(ctx.alloc, original.sql, .{});
                defer compiled.deinit();
                const index_name = compiled.statement.catalog_ddl.schema_change.?.create_index.name;
                if (profile.mutable) {
                    const before = try lifecycle.snapshotDefinition(ctx, profile.namespace);
                    defer ctx.alloc.free(before);
                    try failure(ctx, profile, original.sql, "42P17", .never, 400);
                    const after = try lifecycle.snapshotDefinition(ctx, profile.namespace);
                    defer ctx.alloc.free(after);
                    try std.testing.expectEqualStrings(before, after);
                    try rows(ctx, profile, self.expected[position][0..self.counts[position]]);
                    continue;
                }
                try command(ctx, profile, original.sql, true);
                self.cuts[position] = try ready(ctx, profile, index_name, self.ids[position]);
                try rows(ctx, profile, self.expected[position][0..self.counts[position]]);
                try indexedRows(ctx, profile, index_name, self.expected[position][0..self.counts[position]]);
                const collision_status = if (profile.partial) "active" else "new-start";
                const collision = try std.fmt.allocPrint(ctx.alloc, "INSERT INTO usage_records(id,email,tenant_id,status) VALUES('00000000-0000-0000-0000-000000000003','owner@example.com','tenant','{s}')", .{collision_status});
                defer ctx.alloc.free(collision);
                const update = try std.fmt.allocPrint(ctx.alloc, "UPDATE usage_records SET email='OWNER@EXAMPLE.COM',status='{s}' WHERE id='00000000-0000-0000-0000-000000000002'", .{collision_status});
                defer ctx.alloc.free(update);
                if (profile.unique) {
                    try rejection(ctx, profile, collision);
                    try rows(ctx, profile, self.expected[position][0..self.counts[position]]);
                    try rejection(ctx, profile, update);
                } else {
                    try command(ctx, profile, collision, false);
                    self.expected[position][2] = .{ .id = 3, .email = "owner@example.com", .status = collision_status };
                    self.counts[position] = 3;
                    try command(ctx, profile, update, false);
                    self.expected[position][1] = .{ .id = 2, .email = "OWNER@EXAMPLE.COM", .status = collision_status };
                }
                try rows(ctx, profile, self.expected[position][0..self.counts[position]]);
                const nullable = if (profile.partial)
                    "INSERT INTO usage_records(id,email,tenant_id,status) VALUES('00000000-0000-0000-0000-000000000004','owner@example.com','tenant','inactive')"
                else
                    "INSERT INTO usage_records(id,email,tenant_id,status) VALUES('00000000-0000-0000-0000-000000000004',NULL,'tenant',NULL)";
                try command(ctx, profile, nullable, false);
                self.expected[position][self.counts[position]] = .{ .id = 4, .email = if (profile.partial) "owner@example.com" else null, .status = if (profile.partial) "inactive" else null };
                self.counts[position] += 1;
                if (profile.partial) try rejection(ctx, profile, "UPDATE usage_records SET status='active' WHERE id='00000000-0000-0000-0000-000000000004'");
                try rows(ctx, profile, self.expected[position][0..self.counts[position]]);
                try indexedRows(ctx, profile, index_name, self.expected[position][0..self.counts[position]]);
            }
        }
        pub fn afterRestart(self: *@This(), ctx: *fixture.Context) !void {
            var corpus = try local.sql_parity_fixtures.Corpus.init(ctx.alloc);
            defer corpus.deinit();
            for (profiles, 0..) |profile, position| {
                if (nonunique_only and profile.unique) continue;
                try std.testing.expectEqual(self.ids[position], try lifecycle.owner(ctx, profile.namespace));
                try fixture.waitForDonorRoute(ctx.alloc, ctx.io, ctx.metadata, ctx.data, self.ids[position]);
                const original = try corpus.get(profile.id);
                var compiled = try local.sql_compiler.compile(ctx.alloc, original.sql, .{});
                defer compiled.deinit();
                if (self.cuts[position]) |cut| try std.testing.expectEqualDeep(cut, try ready(ctx, profile, compiled.statement.catalog_ddl.schema_change.?.create_index.name, self.ids[position]));
                try rows(ctx, profile, self.expected[position][0..self.counts[position]]);
                if (!profile.mutable) try indexedRows(ctx, profile, compiled.statement.catalog_ddl.schema_change.?.create_index.name, self.expected[position][0..self.counts[position]]);
                try command(ctx, profile, "DELETE FROM usage_records WHERE id='00000000-0000-0000-0000-000000000001'", false);
                const status = if (profile.partial) "active" else "new-start";
                const insert = try std.fmt.allocPrint(ctx.alloc, "INSERT INTO usage_records(id,email,tenant_id,status) VALUES('00000000-0000-0000-0000-000000000006','owner@example.com','tenant','{s}')", .{status});
                defer ctx.alloc.free(insert);
                try command(ctx, profile, insert, false);
                for (1..self.counts[position]) |i| self.expected[position][i - 1] = self.expected[position][i];
                self.expected[position][self.counts[position] - 1] = .{ .id = 6, .email = "owner@example.com", .status = status };
                try rows(ctx, profile, self.expected[position][0..self.counts[position]]);
                if (profile.unique) {
                    const collision = try std.fmt.allocPrint(ctx.alloc, "INSERT INTO usage_records(id,email,tenant_id,status) VALUES('00000000-0000-0000-0000-000000000007','OWNER@EXAMPLE.COM','tenant','{s}')", .{status});
                    defer ctx.alloc.free(collision);
                    try rejection(ctx, profile, collision);
                    try rows(ctx, profile, self.expected[position][0..self.counts[position]]);
                }
                if (!profile.mutable) try indexedRows(ctx, profile, compiled.statement.catalog_ddl.schema_change.?.create_index.name, self.expected[position][0..self.counts[position]]);
            }
        }
    };
}

test "mounted SQL original nonunique expression indexes preserve keys mutations and cold owners" {
    // Original sql-0712, sql-0713, sql-0714, sql-0715, sql-0716,
    // sql-0717 and sql-0718. Mutable declarations retain their PostgreSQL
    // rejection; supported declarations require physical indexed reads.
    try fixture.run(Campaign(true));
}

test "mounted SQL original expression indexes build maintain partial keys and recover owners" {
    // Exact originals sql-0017, sql-0712, sql-0713, sql-0714, sql-0715,
    // sql-0716, sql-0717, sql-0718, sql-0722, sql-0723, unchanged.
    try fixture.run(Campaign(false));
}

const column_profiles = [_]Profile{
    .{ .id = "sql-0707", .namespace = "column_concurrent", .partial = true, .column_key = true },
    .{ .id = "sql-0695", .namespace = "column_partial", .partial = true, .column_key = true },
    .{ .id = "sql-0704", .namespace = "column_cover", .partial = true, .column_key = true, .covering = true, .include_amount = true },
    .{ .id = "sql-0710", .namespace = "column_conditional", .partial = true, .column_key = true },
    .{ .id = "sql-0711", .namespace = "column_negative", .partial = true, .column_key = true },
};
const ColumnRow = struct { id: u8, status: ?[]const u8, amount: ?i64 };
const column_seed = [_]ColumnRow{
    .{ .id = 1, .status = "pending", .amount = -1 },
    .{ .id = 2, .status = "done", .amount = -1 },
    .{ .id = 3, .status = "pending", .amount = 5 },
    .{ .id = 4, .status = null, .amount = null },
    .{ .id = 6, .status = null, .amount = -1 },
};
const column_changed = [_]ColumnRow{
    .{ .id = 1, .status = "done", .amount = 2 },
    .{ .id = 3, .status = "done", .amount = -1 },
    .{ .id = 4, .status = null, .amount = null },
    .{ .id = 5, .status = "pending", .amount = -1 },
    .{ .id = 6, .status = null, .amount = -1 },
};
const column_recovered = [_]ColumnRow{
    .{ .id = 1, .status = "done", .amount = 2 },
    .{ .id = 3, .status = "done", .amount = -1 },
    .{ .id = 4, .status = "pending", .amount = -1 },
    .{ .id = 5, .status = "pending", .amount = -1 },
    .{ .id = 6, .status = null, .amount = -1 },
};

fn columnMember(profile: Profile, row: ColumnRow) bool {
    return if (std.mem.eql(u8, profile.id, "sql-0711")) row.amount != null and row.amount.? == -1 else row.status != null and std.mem.eql(u8, row.status.?, "pending");
}

fn columnCells(ctx: *fixture.Context, cells: []const std.json.Value, nulls: []const bool, expected: ColumnRow) !void {
    try std.testing.expectEqual(@as(usize, 4), cells.len);
    try std.testing.expectEqual(@as(usize, 4), nulls.len);
    const id = try std.fmt.allocPrint(ctx.alloc, "00000000-0000-0000-0000-{d:0>12}", .{expected.id});
    defer ctx.alloc.free(id);
    try std.testing.expectEqualStrings(id, cells[0].string);
    try std.testing.expectEqualStrings("tenant", cells[2].string);
    try std.testing.expect(!nulls[0] and !nulls[2]);
    try std.testing.expectEqual(expected.status == null, nulls[1]);
    try std.testing.expectEqual(expected.amount == null, nulls[3]);
    if (expected.status) |status| try std.testing.expectEqualStrings(status, cells[1].string) else try std.testing.expect(cells[1] == .null);
    if (expected.amount) |amount| try std.testing.expectEqual(amount, try fixture.sqlInteger(cells[3])) else try std.testing.expect(cells[3] == .null);
}

fn columnRows(ctx: *fixture.Context, profile: Profile, name: []const u8, expected: []const ColumnRow) !void {
    const predicate = if (std.mem.eql(u8, profile.id, "sql-0711")) "amount = -1" else "status = 'pending'";
    for ([_]bool{ false, true }) |filtered| {
        const query = try std.fmt.allocPrint(ctx.alloc, "SELECT id,status,tenant_id,amount FROM usage_records {s}{s} ORDER BY id", .{ if (filtered) "WHERE " else "", if (filtered) predicate else "" });
        defer ctx.alloc.free(query);
        var response = try client.executeIn(ctx, profile.namespace, query, .read);
        defer response.deinit(ctx.alloc);
        try std.testing.expectEqual(@as(u16, 200), response.status);
        var parsed = try std.json.parseFromSlice(wire.SQLResponse, ctx.alloc, response.body, .{});
        defer parsed.deinit();
        try std.testing.expectEqual(@as(usize, 4), parsed.value.columns.len);
        for (parsed.value.columns, [_][]const u8{ "id", "status", "tenant_id", "amount" }) |column, label| try std.testing.expectEqualStrings(label, column.name);
        var count: usize = 0;
        for (expected) |row| {
            if (filtered and !columnMember(profile, row)) continue;
            try std.testing.expect(count < parsed.value.rows.len);
            try columnCells(ctx, parsed.value.rows[count], parsed.value.sql_nulls.?[count], row);
            count += 1;
        }
        try std.testing.expectEqual(count, parsed.value.rows.len);
    }
    // Prove actual partial-index membership, not only the SQL fallback scan.
    const domain = local.system_catalog_domain;
    const metadata = server.StatusSource.fromMetadataHttpService(ctx.metadata.server.svc);
    const lookup: domain.ResolveMany = .{ .relations = &.{.{ .namespace = profile.namespace, .name = "usage_records" }} };
    const bytes = try metadata.systemCatalog(ctx.alloc, .{}, .{ .resolve_many = lookup });
    defer ctx.alloc.free(bytes);
    var resolved = try std.json.parseFromSlice(domain.ResolvedMany, ctx.alloc, bytes, .{});
    defer resolved.deinit();
    try resolved.value.validateRelations(lookup);
    const table = resolved.value.relations[0] orelse return error.MissingCreatedRelation;
    const reader = ctx.data.http_server.?.table_reads orelse return error.MissingOwnerReadSource;
    const writer = ctx.data.http_server.?.table_writes orelse return error.MissingOwnerWriteSource;
    try writer.activateRangeTracking(ctx.alloc, table.table.name, .{});
    const deadline = platform.time.monotonicNs() +| 15 * std.time.ns_per_s;
    // The coordinated named-index contract carries exact equality proofs.
    // Probe every key used by the fixture, including expected nonmembers and
    // a NULL key whose non-key amount predicate can still admit the row.
    for ([_]std.json.Value{ .{ .string = "pending" }, .{ .string = "done" }, .null }) |key| {
        const tuple = [_]std.json.Value{key};
        const view = admitted: while (platform.time.monotonicNs() < deadline) {
            try ctx.checkDrivers();
            const result = reader.openRelationalRead(ctx.alloc, table.table.name, "", "", .{
                .fields = &.{ "id", "status", "tenant_id", "amount" },
                .include_documents = true,
                .include_range_proofs = true,
                .execution_deadline_ns = deadline,
                .limit = 128,
                .relational_query = .{
                    .index = name,
                    .schema_version = table.owner.schema_version,
                    .fields = &.{ "id", "status", "tenant_id", "amount" },
                    .lower = .{ .values = &tuple },
                    .upper = .{ .values = &tuple },
                    .conditions = if (std.mem.eql(u8, profile.id, "sql-0711")) &.{.{ .column = "amount", .op = .eq, .value = .{ .integer = -1 } }} else &.{.{ .column = "status", .op = .eq, .value = .{ .string = "pending" } }},
                },
            }, .read_index) catch |err| switch (err) {
                error.SqlStatementReadUnavailable => {
                    try ctx.io.sleep(.fromMilliseconds(20), .awake);
                    continue;
                },
                else => return err,
            };
            break :admitted result orelse return error.MissingOwnerReadSource;
        } else return error.IndexProbeAdmissionTimeout;
        defer view.deinit();
        var page = try view.next(ctx.alloc, 128);
        defer page.deinit();
        try std.testing.expect(page.after == null);
        var members: usize = 0;
        for (expected) |row| {
            if (!columnMember(profile, row)) continue;
            if (row.status) |status| {
                if (key != .string or !std.mem.eql(u8, status, key.string)) continue;
            } else if (key != .null) continue;
            const id = try std.fmt.allocPrint(ctx.alloc, "00000000-0000-0000-0000-{d:0>12}", .{row.id});
            defer ctx.alloc.free(id);
            var found: usize = 0;
            for (page.rows) |physical| {
                const actual_id = try physical.cell("id");
                if (actual_id.sql_null or !std.mem.eql(u8, id, actual_id.value.string)) continue;
                found += 1;
                const status = try physical.cell("status");
                const tenant = try physical.cell("tenant_id");
                const amount = try physical.cell("amount");
                try std.testing.expect(!tenant.sql_null);
                try std.testing.expectEqualStrings("tenant", tenant.value.string);
                try std.testing.expectEqual(row.status == null, status.sql_null);
                try std.testing.expectEqual(row.amount == null, amount.sql_null);
                if (row.status) |value| try std.testing.expectEqualStrings(value, status.value.string);
                if (row.amount) |value| try std.testing.expectEqual(value, try fixture.sqlInteger(amount.value));
            }
            try std.testing.expectEqual(@as(usize, 1), found);
            members += 1;
        }
        try std.testing.expectEqual(members, page.rows.len);
    }
}

const ColumnCampaign = struct {
    ids: [column_profiles.len]u64 = undefined,
    cuts: [column_profiles.len]Cut = undefined,
    pub fn beforeRestart(self: *@This(), ctx: *fixture.Context) !void {
        var corpus = try local.sql_parity_fixtures.Corpus.init(ctx.alloc);
        defer corpus.deinit();
        for (column_profiles, 0..) |profile, i| {
            const ns = try std.fmt.allocPrint(ctx.alloc, "CREATE SCHEMA {s}", .{profile.namespace});
            defer ctx.alloc.free(ns);
            try command(ctx, .{ .id = profile.id, .namespace = "public" }, ns, true);
            try std.testing.expect((try lifecycle.relationOwner(ctx, profile.namespace)) == null);
            try command(ctx, profile, "CREATE TABLE usage_records(id UUID PRIMARY KEY,status TEXT,tenant_id TEXT,amount BIGINT)", true);
            self.ids[i] = try lifecycle.owner(ctx, profile.namespace);
            try fixture.waitForDonorRoute(ctx.alloc, ctx.io, ctx.metadata, ctx.data, self.ids[i]);
            try lifecycle.waitEnforced(ctx, profile.namespace);
            try command(ctx, profile, "INSERT INTO usage_records(id,status,tenant_id,amount) VALUES('00000000-0000-0000-0000-000000000001','pending','tenant',-1),('00000000-0000-0000-0000-000000000002','done','tenant',-1),('00000000-0000-0000-0000-000000000003','pending','tenant',5),('00000000-0000-0000-0000-000000000004',NULL,'tenant',NULL),('00000000-0000-0000-0000-000000000006',NULL,'tenant',-1)", false);
            const original = try corpus.get(profile.id);
            try std.testing.expectEqual(@as(usize, 0), original.params.len);
            var compiled = try local.sql_compiler.compile(ctx.alloc, original.sql, .{});
            defer compiled.deinit();
            const name = compiled.statement.catalog_ddl.schema_change.?.create_index.name;
            try command(ctx, profile, original.sql, true);
            self.cuts[i] = try ready(ctx, profile, name, self.ids[i]);
            if (std.mem.eql(u8, profile.id, "sql-0710")) {
                try command(ctx, profile, original.sql, true);
                try std.testing.expectEqualDeep(self.cuts[i], try ready(ctx, profile, name, self.ids[i]));
            }
            try columnRows(ctx, profile, name, &column_seed);
            try command(ctx, profile, "UPDATE usage_records SET status='done',amount=2 WHERE id='00000000-0000-0000-0000-000000000001'", false);
            try command(ctx, profile, "UPDATE usage_records SET status='pending',amount=5 WHERE id='00000000-0000-0000-0000-000000000002'", false);
            try command(ctx, profile, "UPDATE usage_records SET status='done',amount=-1 WHERE id='00000000-0000-0000-0000-000000000003'", false);
            try command(ctx, profile, "INSERT INTO usage_records(id,status,tenant_id,amount) VALUES('00000000-0000-0000-0000-000000000005','pending','tenant',-1)", false);
            try command(ctx, profile, "DELETE FROM usage_records WHERE id='00000000-0000-0000-0000-000000000002'", false);
            try columnRows(ctx, profile, name, &column_changed);
        }
    }
    pub fn afterRestart(self: *@This(), ctx: *fixture.Context) !void {
        var corpus = try local.sql_parity_fixtures.Corpus.init(ctx.alloc);
        defer corpus.deinit();
        for (column_profiles, 0..) |profile, i| {
            try std.testing.expectEqual(self.ids[i], try lifecycle.owner(ctx, profile.namespace));
            try fixture.waitForDonorRoute(ctx.alloc, ctx.io, ctx.metadata, ctx.data, self.ids[i]);
            const original = try corpus.get(profile.id);
            var compiled = try local.sql_compiler.compile(ctx.alloc, original.sql, .{});
            defer compiled.deinit();
            const name = compiled.statement.catalog_ddl.schema_change.?.create_index.name;
            try std.testing.expectEqualDeep(self.cuts[i], try ready(ctx, profile, name, self.ids[i]));
            try columnRows(ctx, profile, name, &column_changed);
            if (std.mem.eql(u8, profile.id, "sql-0710")) {
                try command(ctx, profile, original.sql, true);
                try std.testing.expectEqualDeep(self.cuts[i], try ready(ctx, profile, name, self.ids[i]));
            }
            try command(ctx, profile, "UPDATE usage_records SET status='pending',amount=-1 WHERE id='00000000-0000-0000-0000-000000000004'", false);
            try columnRows(ctx, profile, name, &column_recovered);
        }
    }
};

test "mounted SQL original partial column indexes maintain NULL covering and conditional contracts across restart" {
    // Exact originals sql-0695, sql-0704, sql-0707, sql-0710, sql-0711.
    try fixture.run(ColumnCampaign);
}

const UnsupportedOwnerCampaign = struct {
    const http = @import("../../../../raft/transport/http_common.zig");
    forwarders: [4]fixture.MetadataForwarder(@This()) = undefined,
    id: u64 = 0,
    definition_digest: [32]u8 = undefined,
    rejections: std.atomic.Value(usize) = .init(0),

    pub fn configureData(self: *@This(), data: *@import("../../../../data/runtime.zig").DataServer, _: std.Io) !void {
        try fixture.installMetadataForwarders(data, self);
    }

    // Raft now supports this index. Model an older metadata owner at the
    // prepare boundary, before any work is admitted. All other calls,
    // including the post-restart reads, reach the mounted owner.
    pub fn intercept(self: *@This(), inner: http.RequestExecutor, alloc: std.mem.Allocator, request: http.HttpRequest) !http.HttpResponse {
        if (request.method == .POST and std.mem.endsWith(u8, request.uri, "/internal/v1/system-catalog") and
            std.mem.indexOf(u8, request.body, "relational_index_prepare") != null)
        {
            var parsed = try std.json.parseFromSlice(@import("../../../../system_catalog/server_call.zig").Call, alloc, request.body, .{});
            defer parsed.deinit();
            if (parsed.value == .relational_index_prepare) {
                _ = self.rejections.fetchAdd(1, .monotonic);
                return .{ .status = 501, .body = try alloc.dupe(u8, "UnsupportedNativeIndexOwner") };
            }
        }
        return inner.execute(alloc, request);
    }

    fn unchanged(self: *@This(), ctx: *fixture.Context) !void {
        const definition = try lifecycle.snapshotDefinition(ctx, profiles[0].namespace);
        defer ctx.alloc.free(definition);
        var digest: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(definition, &digest, .{});
        try std.testing.expectEqualSlices(u8, &self.definition_digest, &digest);
        try std.testing.expectEqual(self.id, try lifecycle.owner(ctx, profiles[0].namespace));
        const work = @import("../../../../metadata/relational_index/work.zig");
        const svc = ctx.metadata.server.svc;
        const store = svc.projectedStore() orelse return error.MissingMetadataStore;
        const bytes = try store.relationalIndexWorkJson(ctx.alloc, svc.metadata_group_id, .{ .discover = 0 });
        defer ctx.alloc.free(bytes);
        var observed = try std.json.parseFromSlice(work.Response, ctx.alloc, bytes, .{});
        defer observed.deinit();
        try std.testing.expect(observed.value == .discovered);
        try std.testing.expect(observed.value.discovered.head == null);
        try std.testing.expect(observed.value.discovered.exhausted);
    }
    pub fn beforeRestart(self: *@This(), ctx: *fixture.Context) !void {
        const profile = profiles[0];
        try command(ctx, .{ .id = profile.id, .namespace = "public" }, "CREATE SCHEMA expr_replace_unique", true);
        try std.testing.expect((try lifecycle.relationOwner(ctx, profile.namespace)) == null);
        try command(ctx, profile, "CREATE TABLE usage_records(id UUID PRIMARY KEY,email TEXT,tenant_id TEXT,status TEXT)", true);
        self.id = try lifecycle.owner(ctx, profile.namespace);
        try fixture.waitForDonorRoute(ctx.alloc, ctx.io, ctx.metadata, ctx.data, self.id);
        try lifecycle.waitEnforced(ctx, profile.namespace);
        try command(ctx, profile, "INSERT INTO usage_records(id,email,tenant_id,status) VALUES('00000000-0000-0000-0000-000000000001','Owner@Example.com','tenant','old-start')", false);
        const definition = try lifecycle.snapshotDefinition(ctx, profile.namespace);
        defer ctx.alloc.free(definition);
        std.crypto.hash.Blake3.hash(definition, &self.definition_digest, .{});
        var corpus = try local.sql_parity_fixtures.Corpus.init(ctx.alloc);
        defer corpus.deinit();
        const original = try corpus.get(profile.id);
        // Unsupported SQL features use HTTP 501; constraint/input errors use
        // 400. Preserve the existing public contract rather than masking it.
        try failure(ctx, profile, original.sql, "0A000", .never, 501);
        try std.testing.expectEqual(@as(usize, 1), self.rejections.load(.monotonic));
        try self.unchanged(ctx);
        try rows(ctx, profile, &.{.{ .id = 1, .email = "Owner@Example.com", .status = "old-start" }});
    }
    pub fn afterRestart(self: *@This(), ctx: *fixture.Context) !void {
        try fixture.waitForDonorRoute(ctx.alloc, ctx.io, ctx.metadata, ctx.data, self.id);
        try self.unchanged(ctx);
        try rows(ctx, profiles[0], &.{.{ .id = 1, .email = "Owner@Example.com", .status = "old-start" }});
        try command(ctx, profiles[0], "UPDATE usage_records SET status='new-start' WHERE id='00000000-0000-0000-0000-000000000001'", false);
        try rows(ctx, profiles[0], &.{.{ .id = 1, .email = "Owner@Example.com", .status = "new-start" }});
    }
};
test "mounted SQL unsupported atomic index owner preserves definite nonadmission across restart" {
    // This is an authority/diagnostic regression, not sql-0017 qualification.
    // The positive original cohort remains a separate, deliberately strict gate.
    try fixture.run(UnsupportedOwnerCampaign);
}
