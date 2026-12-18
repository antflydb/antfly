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

//! Original multi-table reads through authenticated native owners and restart.
const std = @import("std");
const local = @import("antfly_local_sources");
const fixture = @import("../owner_test_fixture.zig");
const client = @import("../owner_test_client.zig");
const compare = @import("../parity_reference.zig");
const wire = @import("antfly_metadata_openapi").types;
const Json = std.json.Value;
const Row = struct { key: []const u8, value: Json };
const Golden = struct {
    profile: struct { schema: Json, rows: []const Row, additional_tables: []const struct { name: []const u8, schema: Json, rows: []const Row } },
    entries: []const struct {
        id: []const u8,
        columns: []const []const u8,
        column_oids: []const u32,
        rows: []const []const Json,
        ordered_groups: []const compare.OrderedGroup,
    },
};
fn query(ctx: *fixture.Context, statement: []const u8, admin: bool, parameters: []const Json) !@import("../../../../raft/transport/http_common.zig").HttpResponse {
    var authenticated = ctx.*;
    authenticated.headers = if (admin) ctx.admin_headers else ctx.reader_headers;
    authenticated.base = ctx.metadata_uri;
    return client.executeParameters(&authenticated, statement, parameters, .read);
}
const Campaign = struct {
    pub const native_auth = true;
    pub const native_sessions = true;
    pub const cold_catalog = true;
    credentials: client.ApiKeyHeaders = .{},
    tenant_key: [192]u8 = undefined,
    tenant_authorization: []const u8 = "",

    pub fn configureAuth(manager: *@import("../../../../usermgr/mod.zig").UserManager) !void {
        const users = @import("../../../../usermgr/mod.zig");
        var read = try users.Permission.initOwned(manager.alloc, .table, "*", .read);
        defer read.deinit(manager.alloc);
        var tenant = try manager.createUserWithMetadata("tenant-reader", "test-only-password", &.{read}, "{\"tenant_id\":\"alpha\"}");
        defer tenant.deinit(manager.alloc);
        for ([_][]const u8{ "pk-rewriter", "pk-reader" }) |username| {
            inline for (.{ users.ResourceType.database, users.ResourceType.namespace }) |kind| {
                var permission = try users.Permission.initOwned(manager.alloc, kind, "*", .admin);
                defer permission.deinit(manager.alloc);
                try manager.addPermissionToUser(username, permission);
            }
        }
    }
    fn seed(ctx: *fixture.Context, name: []const u8, input_schema: Json, rows: []const Row) !void {
        var schema = input_schema;
        _ = schema.object.orderedRemove("version");
        const body = try std.json.Stringify.valueAlloc(ctx.alloc, .{ .schema = schema }, .{});
        defer ctx.alloc.free(body);
        const path = try std.fmt.allocPrint(ctx.alloc, "/db/v1/tables/{s}", .{name});
        defer ctx.alloc.free(path);
        var created = try fixture.request(ctx.alloc, ctx.transport, ctx.admin_headers, ctx.base, path, .POST, body);
        defer created.deinit(ctx.alloc);
        if (created.status != 201 and created.status != 200) std.debug.print("join CREATE {s}: {d} {s}\n", .{ name, created.status, created.body });
        try std.testing.expect(created.status == 201 or created.status == 200);
        _ = try fixture.waitServingSchema(ctx, name, 0);
        var inserts: std.json.ObjectMap = .empty;
        defer inserts.deinit(ctx.alloc);
        for (rows) |row| try inserts.put(ctx.alloc, row.key, row.value);
        const batch = try std.json.Stringify.valueAlloc(ctx.alloc, .{ .inserts = Json{ .object = inserts }, .sync_level = "write" }, .{});
        defer ctx.alloc.free(batch);
        var inserted = try fixture.batch(ctx.alloc, ctx.transport, ctx.admin_headers, ctx.base, name, batch);
        defer inserted.deinit(ctx.alloc);
        if (inserted.status != 201) std.debug.print("join seed {s}: {d} {s}\n", .{ name, inserted.status, inserted.body });
        try std.testing.expectEqual(@as(u16, 201), inserted.status);
    }
    fn qualify(ctx: *fixture.Context) !void {
        var golden = try std.json.parseFromSlice(Golden, ctx.alloc, local.sql_parity_fixtures.join_read_reference, .{ .ignore_unknown_fields = true });
        defer golden.deinit();
        var corpus = try local.sql_parity_fixtures.Corpus.init(ctx.alloc);
        defer corpus.deinit();
        try std.testing.expectEqual(@as(usize, 23), golden.value.entries.len);
        for (golden.value.entries) |expected| {
            const original = try corpus.get(expected.id);
            var parameter_arena = std.heap.ArenaAllocator.init(ctx.alloc);
            defer parameter_arena.deinit();
            const parameters = try local.sql_parity_fixtures.Corpus.logicalParameters(parameter_arena.allocator(), original);
            var response = try query(ctx, original.sql, true, parameters);
            defer response.deinit(ctx.alloc);
            if (response.status != 200) std.debug.print("join {s}: {d} {s}\n", .{ expected.id, response.status, response.body });
            try std.testing.expectEqual(@as(u16, 200), response.status);
            var parsed = try std.json.parseFromSlice(wire.SQLResponse, ctx.alloc, response.body, .{});
            defer parsed.deinit();
            const actual = parsed.value;
            try std.testing.expectEqualStrings("SELECT", actual.command_tag);
            try std.testing.expectEqual(@as(i64, 0), actual.rows_affected);
            try std.testing.expectEqual(expected.rows.len, actual.rows.len);
            try std.testing.expectEqual(expected.columns.len, actual.columns.len);
            for (actual.columns, expected.columns, expected.column_oids) |column, name, oid| {
                try std.testing.expectEqualStrings(name, column.name);
                try std.testing.expect(compare.postgresColumnMatches(column, oid));
            }
            if (!try compare.orderedPrefixMatches(ctx.alloc, actual, expected.ordered_groups)) {
                std.debug.print("join PostgreSQL peer frontier differs id={s} body={s}\n", .{ expected.id, response.body });
                return error.JoinReferenceMismatch;
            }
        }
        try qualifyPolicies(ctx);
        try qualifyIndependentInputs(ctx);
    }
    fn qualifyPolicies(ctx: *fixture.Context) !void {
        const api = ctx.metadata.server.owned_public_http_server orelse return error.MissingMetadataPublicApi;
        const manager = api.cfg.user_manager orelse return error.MissingUserManager;
        // Both leaves retain mandatory native filters even when a null-rejecting
        // WHERE turns the LEFT join into an inner join. One matching tenant is
        // deliberately present on both sides of the cross-tenant fixture.
        for ([_][]const u8{ "usage_records", "customer_records" }) |name|
            try manager.setRowFilter("pk-reader", name, "{\"term\":{\"tenant_id\":\"t1\"}}");
        defer {
            manager.removeRowFilter("pk-reader", "usage_records") catch {};
            manager.removeRowFilter("pk-reader", "customer_records") catch {};
        }
        var response = try query(ctx, "SELECT DISTINCT o.tenant_id AS owner_tenant, c.tenant_id AS customer_tenant FROM usage_records o LEFT JOIN customer_records c ON o.tenant_id=c.tenant_id AND o.customer_id=c.id WHERE c.kind='customer'", false, &.{});
        defer response.deinit(ctx.alloc);
        if (response.status != 200) std.debug.print("join filtered read: {d} {s}\n", .{ response.status, response.body });
        try std.testing.expectEqual(@as(u16, 200), response.status);
        var parsed = try std.json.parseFromSlice(wire.SQLResponse, ctx.alloc, response.body, .{});
        defer parsed.deinit();
        try std.testing.expectEqual(@as(usize, 1), parsed.value.rows.len);
        for (parsed.value.rows[0]) |cell| try std.testing.expectEqualStrings("t1", cell.string);
    }
    // c1 is shared by t1 and "other". c2 belongs only to t2. No tenant
    // predicate in the query can mask a missing filter on either input.
    fn qualifyIndependentInputs(ctx: *fixture.Context) !void {
        const manager = ctx.metadata.server.owned_public_http_server.?.cfg.user_manager.?;
        try manager.setRowFilter("pk-reader", "usage_records", "{\"term\":{\"tenant_id\":\"t1\"}}");
        defer manager.removeRowFilter("pk-reader", "usage_records") catch {};
        try manager.setRowFilter("pk-reader", "customer_records", "{\"term\":{\"tenant_id\":\"t1\"}}");
        defer manager.removeRowFilter("pk-reader", "customer_records") catch {};
        const sql = "SELECT o.id, c.name FROM usage_records o LEFT JOIN customer_records c ON o.customer_id=c.id WHERE o.id IN ('u1','u2') ORDER BY o.id";
        try expectPair(ctx, sql, "u1", "Ada");
        // If the right filter runs after the join, the authorized left
        // row would disappear instead of receiving NULL padding.
        try manager.setRowFilter("pk-reader", "usage_records", "{\"term\":{\"tenant_id\":\"t2\"}}");
        try expectPair(ctx, sql, "u2", null);
        try manager.setRowFilter("pk-reader", "customer_records", "{\"term\":{\"tenant_id\":\"t2\"}}");
        try expectPair(ctx, sql, "u2", "ad_user");
        // Narrow only the right table. A left row with no authorized
        // matching customer must survive, even without a left filter.
        try manager.removeRowFilter("pk-reader", "usage_records");
        try expectPair(ctx, "SELECT o.id, c.name FROM usage_records o LEFT JOIN customer_records c ON o.customer_id=c.id WHERE o.id='u1'", "u1", null);

        const users = @import("../../../../usermgr/mod.zig");
        var left_only = try users.Permission.initOwned(ctx.alloc, .table, "usage_records", .read);
        defer left_only.deinit(ctx.alloc);
        var key = try manager.createApiKey("pk-reader", "left-table-only", &.{left_only}, &.{}, null);
        defer key.deinit(manager.alloc);
        var buffer: [192]u8 = undefined;
        var narrowed = ctx.*;
        narrowed.reader_headers = &.{.{ .name = "authorization", .value = try std.fmt.bufPrint(&buffer, "ApiKey {s}", .{key.encoded}) }};
        var denied = try query(&narrowed, sql, false, &.{});
        defer denied.deinit(ctx.alloc);
        errdefer std.debug.print("left-only grant returned {d} {s}\n", .{ denied.status, denied.body });
        try std.testing.expect(denied.status != 200);
        var diagnostic = try std.json.parseFromSlice(struct { code: []const u8 }, ctx.alloc, denied.body, .{ .ignore_unknown_fields = true });
        defer diagnostic.deinit();
        try std.testing.expectEqualStrings("42501", diagnostic.value.code);
    }
    fn expectPair(ctx: *fixture.Context, sql: []const u8, id: []const u8, name: ?[]const u8) !void {
        var response = try query(ctx, sql, false, &.{});
        defer response.deinit(ctx.alloc);
        if (response.status != 200) std.debug.print("tenant read {s} returned {d} {s}\n", .{ sql, response.status, response.body });
        try std.testing.expectEqual(@as(u16, 200), response.status);
        var parsed = try std.json.parseFromSlice(wire.SQLResponse, ctx.alloc, response.body, .{});
        defer parsed.deinit();
        const rows = parsed.value.rows;
        try std.testing.expectEqual(@as(usize, 1), rows.len);
        try std.testing.expectEqual(@as(usize, 2), rows[0].len);
        try std.testing.expectEqualStrings(id, rows[0][0].string);
        if (name) |expected| {
            try std.testing.expectEqualStrings(expected, rows[0][1].string);
        } else try std.testing.expect(rows[0][1] == .null);
    }
    fn publishTenantPolicy(self: *@This(), ctx: *fixture.Context) !void {
        const users = @import("../../../../usermgr/mod.zig");
        const manager = ctx.metadata.server.owned_public_http_server.?.cfg.user_manager.?;
        var read = try users.Permission.initOwned(ctx.alloc, .table, "*", .read);
        defer read.deinit(ctx.alloc);
        var key = try manager.createApiKey("tenant-reader", "tenant-scope", &.{read}, &.{}, null);
        defer key.deinit(manager.alloc);
        self.tenant_authorization = try std.fmt.bufPrint(&self.tenant_key, "ApiKey {s}", .{key.encoded});
        var region = std.heap.ArenaAllocator.init(ctx.alloc);
        defer region.deinit();
        const a = region.allocator();
        const schema = try std.json.parseFromSliceLeaky(Json, a,
            \\{"storage_mode":"document","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"tenant_id":{"type":"string"},"label":{"type":"string"}}}}}}
        , .{});
        const rows = try std.json.parseFromSliceLeaky([]const Row, a,
            \\[{"key":"a","value":{"tenant_id":"alpha","label":"visible"}},{"key":"b","value":{"tenant_id":"beta","label":"hidden"}}]
        , .{});
        try seed(ctx, "tenant_docs", schema, rows);
        const owner = try fixture.waitServingSchema(ctx, "tenant_docs", 0);
        try fixture.waitForDonorRoute(ctx.alloc, ctx.io, ctx.metadata, ctx.data, owner.table_id);
        var admin = ctx.*;
        admin.headers = ctx.admin_headers;
        admin.base = ctx.metadata_uri;
        for ([_][]const u8{
            "CREATE POLICY app_access ON tenant_docs AS PERMISSIVE FOR ALL TO PUBLIC USING (true) WITH CHECK (true)",
            "CREATE POLICY tenant_boundary ON tenant_docs AS RESTRICTIVE FOR ALL TO PUBLIC USING (tenant_id = auth_attribute('tenant_id')) WITH CHECK (tenant_id = auth_attribute('tenant_id'))",
            "ALTER TABLE tenant_docs ENABLE ROW LEVEL SECURITY",
        }) |ddl| {
            var response = try client.execute(&admin, ddl, .write_admission);
            defer response.deinit(ctx.alloc);
            if (response.status != 200) std.debug.print("tenant policy DDL {s} returned {d} {s}\n", .{ ddl, response.status, response.body });
            try std.testing.expectEqual(@as(u16, 200), response.status);
        }
        _ = try @import("sql_policy_lifecycle_integration_test.zig").waitPublication(ctx, owner.table_id, .active, 0);
    }

    fn checkTenantPolicy(self: *@This(), ctx: *fixture.Context) !void {
        var tenant = ctx.*;
        tenant.reader_headers = &.{.{ .name = "authorization", .value = self.tenant_authorization }};
        try expectPair(&tenant, "SELECT tenant_id, label FROM tenant_docs ORDER BY label", "alpha", "visible");
        var visible = try fixture.document(ctx.alloc, ctx.transport, tenant.reader_headers, ctx.base, "tenant_docs", "a");
        defer visible.deinit(ctx.alloc);
        try std.testing.expectEqual(@as(u16, 200), visible.status);
        var hidden = try fixture.document(ctx.alloc, ctx.transport, tenant.reader_headers, ctx.base, "tenant_docs", "b");
        defer hidden.deinit(ctx.alloc);
        try std.testing.expectEqual(@as(u16, 404), hidden.status);
    }

    pub fn beforeRestart(self: *@This(), ctx: *fixture.Context) !void {
        try self.credentials.activateWithCatalog(ctx, true);
        var golden = try std.json.parseFromSlice(Golden, ctx.alloc, local.sql_parity_fixtures.join_read_reference, .{ .ignore_unknown_fields = true });
        defer golden.deinit();
        try seed(ctx, "usage_records", golden.value.profile.schema, golden.value.profile.rows);
        for (golden.value.profile.additional_tables) |table| try seed(ctx, table.name, table.schema, table.rows);
        try qualify(ctx);
        try self.publishTenantPolicy(ctx);
        try self.checkTenantPolicy(ctx);
    }
    pub fn afterRestart(self: *@This(), ctx: *fixture.Context) !void {
        _ = try fixture.waitServingSchema(ctx, "usage_records", 0);
        _ = try fixture.waitServingSchema(ctx, "customer_records", 0);
        try qualify(ctx);
        try self.checkTenantPolicy(ctx);
    }
};

test "mounted SQL original joins preserve catalog cuts policies null padding and peer pagination across restart" {
    try fixture.run(Campaign);
}
