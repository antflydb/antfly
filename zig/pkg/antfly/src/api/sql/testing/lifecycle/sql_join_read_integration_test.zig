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
    approved: ?local.common_config.TenantProfile.Table = null,
    tenant_keys: bool = false,
    native_text: bool = false,

    pub fn configureAuth(manager: *@import("../../../../usermgr/mod.zig").UserManager) !void {
        const users = @import("../../../../usermgr/mod.zig");
        var read = try users.Permission.initOwned(manager.alloc, .table, "*", .read);
        defer read.deinit(manager.alloc);
        var write = try users.Permission.initOwned(manager.alloc, .table, "tenant_docs", .write);
        defer write.deinit(manager.alloc);
        var writer = try manager.createUserWithMetadata("tenant-writer", "test-only-password", &.{ read, write }, "{\"tenant_id\":\"alpha\",\"auth_revision\":1}");
        defer writer.deinit(manager.alloc);
        var tenant = try manager.createUserWithMetadata("tenant-reader", "test-only-password", &.{read}, "{\"tenant_id\":\"alpha\",\"tenant_ids\":[\"alpha\",\"beta\"],\"auth_revision\":1}");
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
            \\{"storage_mode":"document","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"tenant_id":{"type":"string"},"label":{"type":"string"},"embedding":{"type":"string"}}}}}}
        , .{});
        const rows = try std.json.parseFromSliceLeaky([]Row, a,
            \\[{"key":"a","value":{"tenant_id":"alpha","label":"visible","embedding":"[0,1]"}},{"key":"b","value":{"tenant_id":"beta","label":"hidden","embedding":"[1,0]"}}]
        , .{});
        if (self.tenant_keys) {
            rows[0].key = "t/YWxwaGE/YQ";
            rows[1].key = "t/YmV0YQ/Yg";
        }
        try seed(ctx, "tenant_docs", schema, rows);
        if (self.native_text) {
            var index = try fixture.request(ctx.alloc, ctx.transport, ctx.admin_headers, ctx.base, "/db/v1/tables/tenant_docs/indexes/tenant_text", .POST,
                \\{"name":"tenant_text","type":"full_text"}
            );
            defer index.deinit(ctx.alloc);
            try std.testing.expect(index.status >= 200 and index.status < 300);
        }
        if (self.tenant_keys and runBenchmark()) try seedBenchmark(ctx);
        try self.activatePolicy(ctx, a);
    }

    fn activatePolicy(self: *@This(), ctx: *fixture.Context, a: std.mem.Allocator) !void {
        const owner = try fixture.waitServingSchema(ctx, "tenant_docs", 0);
        try fixture.waitForDonorRoute(ctx.alloc, ctx.io, ctx.metadata, ctx.data, owner.table_id);
        const lifecycle = @import("sql_policy_lifecycle_integration_test.zig");
        try lifecycle.command(ctx, ctx.admin_headers, "CREATE POLICY app_access ON tenant_docs AS PERMISSIVE FOR ALL TO PUBLIC USING (true) WITH CHECK (true)", null);
        const policy = try std.json.parseFromSliceLeaky(Json, a,
            \\{"name":"tenant_boundary","mode":"restrictive","operations":["select","insert","update","delete"],
            \\"using":{"term":{"tenant_id":{"$auth":"metadata.tenant_id"}}},
            \\"with_check":{"term":{"tenant_id":{"$auth":"metadata.tenant_id"}}}}
        , .{});
        var admin = ctx.*;
        admin.headers = ctx.admin_headers;
        admin.base = ctx.metadata_uri;
        var created = try client.executeParameters(&admin, "CREATE TENANT POLICY $1 ON $2", &.{ policy, .{ .string = "tenant_docs" } }, .write_admission);
        defer created.deinit(ctx.alloc);
        errdefer std.debug.print("tenant policy registration {d} {s}\n", .{ created.status, created.body });
        try std.testing.expect(created.status == 200 or created.status == 202);
        try lifecycle.command(ctx, ctx.admin_headers, "ALTER TABLE tenant_docs ENABLE ROW LEVEL SECURITY", null);
        _ = try lifecycle.waitPublication(ctx, owner.table_id, .active, 0);
        const source = @import("../../../http_server.zig").StatusSource.fromMetadataHttpService(ctx.metadata.server.svc);
        const bytes = try source.systemCatalog(a, .{ .setting_admin = true, .row_policy_install_authority = true }, .{ .policy_publication_status = owner.table_id });
        const stamp = try std.json.parseFromSliceLeaky(local.system_catalog_policies.PublicationStamp, a, bytes, .{});
        const active = (try stamp.servingAuthority()) orelse return error.RowPolicyCatalogChanged;
        self.approved = .{ .table_id = owner.table_id, .policy_generation = active.generation, .catalog_epoch = active.catalog_epoch, .tenant_keys = self.tenant_keys };
    }

    fn checkTenantPolicy(self: *@This(), ctx: *fixture.Context) !void {
        var tenant = ctx.*;
        tenant.reader_headers = &.{.{ .name = "authorization", .value = self.tenant_authorization }};
        try expectPair(&tenant, "SELECT tenant_id, label FROM tenant_docs ORDER BY label", "alpha", "visible");
        try expectPair(&tenant, "SELECT tenant_id, label FROM tenant_docs GROUP BY tenant_id, label HAVING count(*) = 1", "alpha", "visible");
        // The hidden row would win both retrievers if LIMIT or ranking
        // ran on the shared relation before the owner applied the policy.
        try expectPair(&tenant, "SELECT tenant_id, label FROM tenant_docs ORDER BY cosine_similarity(embedding::jsonb, '[1,0]') + term_coverage(label, 'hidden') DESC LIMIT 1", "alpha", "visible");
        var visible = try fixture.document(ctx.alloc, ctx.transport, tenant.reader_headers, ctx.base, "tenant_docs", "a");
        defer visible.deinit(ctx.alloc);
        errdefer std.debug.print("authorized document status={d} body={s}\n", .{ visible.status, visible.body });
        try std.testing.expectEqual(@as(u16, 200), visible.status);
        var hidden = try fixture.document(ctx.alloc, ctx.transport, tenant.reader_headers, ctx.base, "tenant_docs", "b");
        defer hidden.deinit(ctx.alloc);
        try std.testing.expectEqual(@as(u16, 404), hidden.status);
        const header = @import("../../../http_server.zig").trusted_principal_header;
        const members = [_][]const u8{ "alpha", "beta" };
        for (members, [_][]const u8{ "visible", "hidden" }) |id, label| {
            const token = try fixture.tenantToken(ctx.alloc, id, &members);
            defer ctx.alloc.free(token);
            tenant.reader_headers = &.{.{ .name = header, .value = token }};
            try expectPair(&tenant, "SELECT tenant_id, label FROM tenant_docs", id, label);
        }
        const invalid = try fixture.tenantToken(ctx.alloc, "beta", &.{"alpha"});
        defer ctx.alloc.free(invalid);
        tenant.reader_headers = &.{.{ .name = header, .value = invalid }};
        var refused = try fixture.document(ctx.alloc, ctx.transport, tenant.reader_headers, ctx.base, "tenant_docs", "b");
        defer refused.deinit(ctx.alloc);
        try std.testing.expectEqual(@as(u16, 401), refused.status);
    }

    fn checkTenantWrites(ctx: *fixture.Context) !void {
        const users = @import("../../../../usermgr/mod.zig");
        const manager = ctx.metadata.server.owned_public_http_server.?.cfg.user_manager.?;
        var write = try users.Permission.initOwned(ctx.alloc, .table, "tenant_docs", .write);
        defer write.deinit(ctx.alloc);
        var key = try manager.createApiKey("tenant-writer", "tenant-writes", &.{write}, &.{}, null);
        defer key.deinit(manager.alloc);
        const auth = try std.fmt.allocPrint(ctx.alloc, "ApiKey {s}", .{key.encoded});
        defer ctx.alloc.free(auth);
        for ([_][]const u8{
            \\{"inserts":{"a":{"tenant_id":"alpha","label":"visible","embedding":"[0,1]"}},"sync_level":"write"}
            ,
            \\{"inserts":{"b":{"tenant_id":"alpha","label":"stolen"}},"sync_level":"write"}
            ,
            \\{"inserts":{"a":{"tenant_id":"beta","label":"moved"}},"sync_level":"write"}
            ,
            \\{"inserts":{"c":{"tenant_id":"alpha","label":"partial"},"d":{"tenant_id":"beta","label":"forbidden"}},"sync_level":"write"}
            ,
            \\{"deletes":["b"],"sync_level":"write"}
            ,
        }, 0..) |body, i| {
            var response = try fixture.batch(ctx.alloc, ctx.transport, &.{.{ .name = "authorization", .value = auth }}, ctx.base, "tenant_docs", body);
            defer response.deinit(ctx.alloc);
            errdefer std.debug.print("tenant write {d} returned {d} {s}\n", .{ i, response.status, response.body });
            if (i == 0) {
                try std.testing.expectEqual(@as(u16, 201), response.status);
            } else try std.testing.expect(response.status == 403 or response.status == 404);
        }
    }

    pub fn beforeRestart(self: *@This(), ctx: *fixture.Context) !void {
        try self.credentials.activateWithCatalog(ctx, true);
        var golden = try std.json.parseFromSlice(Golden, ctx.alloc, local.sql_parity_fixtures.join_read_reference, .{ .ignore_unknown_fields = true });
        defer golden.deinit();
        try seed(ctx, "usage_records", golden.value.profile.schema, golden.value.profile.rows);
        for (golden.value.profile.additional_tables) |table| try seed(ctx, table.name, table.schema, table.rows);
        try qualify(ctx);
        try self.publishTenantPolicy(ctx);
        try checkTenantWrites(ctx);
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

const ProfileCampaign = struct {
    pub const native_auth = true;
    pub const cold_catalog = true;
    pub const configureAuth = Campaign.configureAuth;
    config: *local.common_config.Config,
    base: Campaign = .{ .tenant_keys = true },

    pub fn nodeConfig(self: *@This()) *const local.common_config.Config {
        return self.config;
    }

    pub fn beforeRestart(self: *@This(), ctx: *fixture.Context) !void {
        try self.base.publishTenantPolicy(ctx);
        var region = std.heap.ArenaAllocator.init(ctx.alloc);
        defer region.deinit();
        const a = region.allocator();
        const schema = try std.json.parseFromSliceLeaky(Json, a,
            \\{"storage_mode":"document","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"label":{"type":"string"}}}}}}
        , .{});
        const rows = try std.json.parseFromSliceLeaky([]const Row, a,
            \\[{"key":"b","value":{"label":"classified"}}]
        , .{});
        try Campaign.seed(ctx, "unclassified", schema, rows);
    }

    pub fn afterCatalogDrain(self: *@This()) !void {
        const approval = self.base.approved.?;
        const input = try std.json.Stringify.valueAlloc(std.testing.allocator, .{
            .enable_auth = true,
            .tenant_isolation = .{ .max_concurrent_requests = 1, .tables = .{approval} },
        }, .{});
        defer std.testing.allocator.free(input);
        const config = try local.common_config.Config.parseFromSlice(std.testing.allocator, input);
        self.config.deinit();
        self.config.* = config;
    }

    pub fn afterRestart(self: *@This(), ctx: *fixture.Context) !void {
        _ = try fixture.waitServingSchema(ctx, "tenant_docs", 0);
        _ = try fixture.waitServingSchema(ctx, "unclassified", 0);
        var tenant = ctx.*;
        tenant.reader_headers = &.{.{ .name = "authorization", .value = self.base.tenant_authorization }};
        try Campaign.expectPair(&tenant, "SELECT tenant_id, label FROM tenant_docs", "alpha", "visible");
        for ([_][]const u8{
            "SELECT label FROM unclassified",
            "SELECT u.label FROM tenant_docs t JOIN unclassified u ON t.label = u.label",
            "SELECT label FROM tenant_docs FOR UPDATE",
            "DELETE FROM tenant_docs",
        }) |sql| {
            var result = try query(&tenant, sql, false, &.{});
            defer result.deinit(ctx.alloc);
            errdefer std.debug.print("profile permitted {s}: {d} {s}\n", .{ sql, result.status, result.body });
            try std.testing.expect(result.status >= 400 and result.status < 500);
        }
        var raw = try fixture.document(ctx.alloc, ctx.transport, tenant.reader_headers, ctx.base, "tenant_docs", "a");
        defer raw.deinit(ctx.alloc);
        try std.testing.expectEqual(@as(u16, 403), raw.status);
        var missing = try query(ctx, "SELECT label FROM tenant_docs", false, &.{});
        defer missing.deinit(ctx.alloc);
        try std.testing.expectEqual(@as(u16, 403), missing.status);
        // Reuse the exact statement and API credential after revocation.
        // Cached plans cannot act as retained read authority.
        const manager = ctx.metadata.server.owned_public_http_server.?.cfg.user_manager.?;
        try manager.removePermissionFromUser("tenant-reader", "*", .table);
        var revoked = try query(&tenant, "SELECT tenant_id, label FROM tenant_docs", false, &.{});
        defer revoked.deinit(ctx.alloc);
        try std.testing.expect(revoked.status >= 400 and revoked.status < 500);
        if (runBenchmark()) {
            try measureHttp(ctx);
            try measureConcurrent(ctx);
        }
    }
};

test "mounted SQL original joins tenant profile pins publication after cold activation" {
    const Config = local.common_config.Config;
    var automatic = try Config.parseFromSlice(std.testing.allocator, "{\"tenant_isolation\":{\"tables\":[]}}");
    defer automatic.deinit();
    try std.testing.expect(automatic.auth_enabled);
    for ([_][]const u8{
        \\{"enable_auth":false,"tenant_isolation":{"tables":[]}}
        ,
        \\{"enable_auth":true,"tenant_isolation":{"tables":[{"table_id":1}]}}
        ,
        \\{"enable_auth":true,"tenant_isolation":{"tables":[],"unknown":true}}
        ,
        \\{"enable_auth":true,"pgwire":{"enabled":true},"tenant_isolation":{"tables":[]}}
        ,
    }) |input| try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(std.testing.allocator, input));
    var config = try Config.parseFromSlice(std.testing.allocator, "{\"enable_auth\":true}");
    defer config.deinit();
    try fixture.runWithState(ProfileCampaign, .{ .config = &config });
}

fn runBenchmark() bool {
    const flag = @import("antfly_platform").env.getenv("ANTFLY_TENANT_HTTP_BENCHMARK") orelse return false;
    return std.mem.eql(u8, flag, "1");
}

// Populate through the normal write path before publishing the policy.
// Keep the data volume fixed while varying the active identity range.
fn seedBenchmark(ctx: *fixture.Context) !void {
    const Range = @import("../../../../usermgr/mod.zig").row_policy_authority.tenant_scope.Range;
    var arena = std.heap.ArenaAllocator.init(ctx.alloc);
    defer arena.deinit();
    const a = arena.allocator();
    for (0..40) |page| {
        _ = arena.reset(.retain_capacity);
        var inserts: std.json.ObjectMap = .empty;
        for (0..250) |offset| {
            const tenant = try std.fmt.allocPrint(a, "t{d}", .{page * 250 + offset});
            const span = try Range.init(a, tenant, null);
            const key = try std.mem.concat(a, u8, &.{ span.from, "YQ" });
            var doc: std.json.ObjectMap = .empty;
            try doc.put(a, "tenant_id", .{ .string = tenant });
            try doc.put(a, "label", .{ .string = tenant });
            try doc.put(a, "embedding", .{ .string = "[1,0]" });
            try inserts.put(a, key, .{ .object = doc });
        }
        const batch = try std.json.Stringify.valueAlloc(a, .{ .inserts = Json{ .object = inserts }, .sync_level = "write" }, .{});
        var result = try fixture.batch(ctx.alloc, ctx.transport, ctx.admin_headers, ctx.base, "tenant_docs", batch);
        defer result.deinit(ctx.alloc);
        try std.testing.expectEqual(@as(u16, 201), result.status);
    }
}

// One client through the mounted HTTP coordinator and durable data owner.
// Include credential verification, SQL, routing, authorization, ranking,
// transport and response verification. Report retries as part of latency.
fn measureHttp(ctx: *fixture.Context) !void {
    const time = @import("antfly_platform").time;
    const header = @import("../../../http_server.zig").trusted_principal_header;
    var tenant = ctx.*;
    var samples: [100]u64 = undefined;
    for ([_]usize{ 10, 100, 1000, 10000 }) |count| {
        for ([_]bool{ false, true }) |hot| {
            const start = time.monotonicNs();
            for (&samples, 0..) |*elapsed, i| {
                const sample = if (hot) i / 10 else i;
                const index = if (hot and i % 10 != 0) 0 else (sample * 7919 + 17) % count;
                const id = try std.fmt.allocPrint(ctx.alloc, "t{d}", .{index});
                defer ctx.alloc.free(id);
                const token = try fixture.tenantToken(ctx.alloc, id, &.{id});
                defer ctx.alloc.free(token);
                tenant.reader_headers = &.{.{ .name = header, .value = token }};
                const before = time.monotonicNs();
                try Campaign.expectPair(&tenant, "SELECT tenant_id, label FROM tenant_docs ORDER BY cosine_similarity(embedding::jsonb, '[1,0]') DESC LIMIT 2", id, id);
                elapsed.* = time.monotonicNs() - before;
            }
            const total = time.monotonicNs() - start;
            std.mem.sort(u64, &samples, {}, std.sort.asc(u64));
            std.debug.print("tenant_http range={d} hot90={} samples={d} ops_s={d} p50_ns={d} p95_ns={d} p99_ns={d}\n", .{ count, hot, samples.len, samples.len * std.time.ns_per_s / @max(total, 1), samples[49], samples[94], samples[98] });
        }
    }
}

const GrantCampaign = struct {
    pub const native_auth = true;
    pub const cold_catalog = true;
    config: *local.common_config.Config,
    base: Campaign = .{},
    grants_id: u64 = 0,
    const grants = @import("../../execution/tenant_grant.zig");
    const search = local.sql_runtime.tenant_retrieval;

    pub fn configureAuth(manager: *@import("../../../../usermgr/mod.zig").UserManager) !void {
        try Campaign.configureAuth(manager);
        var permission = try @import("../../../../usermgr/mod.zig").Permission.initOwned(manager.alloc, .@"*", "*", .admin);
        defer permission.deinit(manager.alloc);
        try manager.addPermissionToUser("pk-rewriter", permission);
    }
    pub fn nodeConfig(self: *@This()) *const local.common_config.Config {
        return self.config;
    }
    fn key(a: std.mem.Allocator) ![]u8 {
        return grants.keyAlloc(a, "alpha", "trusted:pk-rewrite-e2e:customer");
    }
    pub fn beforeRestart(self: *@This(), ctx: *fixture.Context) !void {
        var region = std.heap.ArenaAllocator.init(ctx.alloc);
        defer region.deinit();
        const a = region.allocator();
        const grant_schema = try std.json.parseFromSliceLeaky(Json, a,
            \\{"storage_mode":"document","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"enabled":{"type":"boolean"},"audience_id":{"type":"string"},"revision":{"type":"integer"}}}}}}
        , .{});
        const grant = try std.json.parseFromSliceLeaky(Json, a,
            \\{"enabled":true,"revision":1,"audience_id":"red"}
        , .{});
        const tool_grant = try std.json.parseFromSliceLeaky(Json, a,
            \\{"enabled":true,"revision":1,"audience_id":"red","tenant_tools":true}
        , .{});
        try Campaign.seed(ctx, "tenant_grants", grant_schema, &.{
            .{ .key = try key(a), .value = grant },
            .{ .key = try grants.keyAlloc(a, "alpha", "basic:tenant-reader"), .value = tool_grant },
        });
        self.grants_id = (try fixture.waitServingSchema(ctx, "tenant_grants", 0)).table_id;
        if (@import("antfly_platform").env.getenv("ANTFLY_TENANT_SDK_PROBE") != null) {
            try Campaign.seed(ctx, "migration_docs", grant_schema, &.{.{ .key = "legacy", .value = grant }});
            const lifecycle = @import("sql_policy_lifecycle_integration_test.zig");
            const protected_schema = try std.json.parseFromSliceLeaky(Json, a,
                \\{"storage_mode":"document","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"enabled":{"type":"boolean"},"label":{"type":"string"}}}}}}
            , .{});
            const visible = try std.json.parseFromSliceLeaky(Json, a, "{\"enabled\":true,\"label\":\"red\"}", .{});
            const hidden = try std.json.parseFromSliceLeaky(Json, a, "{\"enabled\":false,\"label\":\"blue\"}", .{});
            // Migration checkpoints are unique per physical source.
            inline for (.{ "protected_docs", "filtered_docs", "occupied_docs" }) |name| {
                const item = if (comptime std.mem.eql(u8, name, "filtered_docs")) hidden else visible;
                try Campaign.seed(ctx, name, protected_schema, &.{.{ .key = "legacy", .value = item }});
                const protected = (try fixture.waitServingSchema(ctx, name, 0)).table_id;
                try lifecycle.command(ctx, ctx.admin_headers, "CREATE POLICY legacy_app ON " ++ name ++ " AS PERMISSIVE FOR ALL TO PUBLIC USING (true) WITH CHECK (true)", null);
                try lifecycle.command(ctx, ctx.admin_headers, "CREATE POLICY legacy_view ON " ++ name ++ " AS RESTRICTIVE FOR SELECT TO PUBLIC USING (label='red')", null);
                try lifecycle.command(ctx, ctx.admin_headers, "ALTER TABLE " ++ name ++ " ENABLE ROW LEVEL SECURITY", null);
                _ = try lifecycle.waitPublication(ctx, protected, .active, 0);
            }
        }
        // Live knowledge authorities are deliberately outside the SQL
        // tenant allowlist. Only the pinned publication can reach them.
        try Campaign.seed(ctx, liveInput, grant_schema, &.{.{ .key = liveKey, .value = try std.json.parseFromSliceLeaky(Json, a, liveRow, .{}) }});
        try Campaign.seed(ctx, liveCatalog, grant_schema, &.{.{ .key = liveID, .value = try std.json.parseFromSliceLeaky(Json, a, liveSource, .{}) }});
        const snapshot = try loadIndex(a);
        try write(ctx, "tenant_grants", try std.json.Stringify.valueAlloc(a, .{ .inserts = snapshot.inserts, .sync_level = "write" }, .{}));
        const schema = try std.json.parseFromSliceLeaky(Json, a,
            \\{"storage_mode":"document","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"tenant_id":{"type":"string"},"audience_id":{"type":"string"},"collection_id":{"type":"string"},"evidence_id":{"type":"string"},"entity_id":{"type":"string"},"label":{"type":"string"},"embedding":{"type":"string"},"neighbors":{"type":"string"}}}}}}
        , .{});
        const rows = try std.json.parseFromSliceLeaky([]const Row, a,
            \\[{"key":"r","value":{"tenant_id":"alpha","audience_id":"red","collection_id":"handbook","evidence_id":"r","entity_id":"root","label":"root","embedding":"[1,0]","neighbors":"[\"hidden\",\"john\"]"}},
            \\ {"key":"x","value":{"tenant_id":"alpha","audience_id":"red","evidence_id":"a","entity_id":"john","label":"red name","embedding":"[0,1]","neighbors":"[]"}},
            \\ {"key":"y","value":{"tenant_id":"alpha","audience_id":"red","evidence_id":"b","entity_id":"john","label":"red source","embedding":"[1,0]","neighbors":"[]"}},
            \\ {"key":"z","value":{"tenant_id":"alpha","audience_id":"red","evidence_id":"z","entity_id":"far","label":"unreachable","embedding":"[1,0]","neighbors":"[]"}},
            \\ {"key":"h","value":{"tenant_id":"alpha","audience_id":"blue","evidence_id":"h","entity_id":"hidden","label":"hidden","embedding":"[0,1]","neighbors":"[\"far\"]"}},
            \\ {"key":"p","value":{"tenant_id":"alpha","audience_id":"blue","evidence_id":"c","entity_id":"john","label":"blue name","embedding":"[1,0]","neighbors":"[]"}},
            \\ {"key":"q","value":{"tenant_id":"beta","audience_id":"red","evidence_id":"b","entity_id":"john","label":"other tenant","embedding":"[1,0]","neighbors":"[]"}}]
        , .{});
        try Campaign.seed(ctx, "tenant_docs", schema, rows);
        try self.base.activatePolicy(ctx, a);
    }
    pub fn afterCatalogDrain(self: *@This()) !void {
        var approval = self.base.approved.?;
        approval.audience_scoped = true;
        const a = std.testing.allocator;
        const port = @import("antfly_platform").env.getenv("ANTFLY_TENANT_ACL_TEST_PORT");
        const external: ?local.common_config.TenantProfile.ExternalACL = if (port) |value| .{ .authority_id = 17, .port = try std.fmt.parseInt(u16, value, 10), .encrypted = @import("antfly_platform").env.getenv("ANTFLY_TENANT_ACL_ENCRYPTION_KEY") != null } else null;
        const input = try std.json.Stringify.valueAlloc(a, .{ .enable_auth = true, .tenant_isolation = .{ .external_acl = external, .tenant_tools = true, .max_concurrent_requests = 1, .grants_table_id = self.grants_id, .cluster_quota = .{ .concurrent = 1, .requests_per_minute = 500 }, .tables = .{approval} } }, .{});
        defer a.free(input);
        const config = try local.common_config.Config.parseFromSlice(a, input);
        self.config.deinit();
        self.config.* = config;
    }
    fn write(ctx: *fixture.Context, table: []const u8, body: []const u8) !void {
        var response = try fixture.batch(ctx.alloc, ctx.transport, ctx.admin_headers, ctx.base, table, body);
        defer response.deinit(ctx.alloc);
        errdefer std.debug.print("control batch {s} {d} {s}\n", .{ table, response.status, response.body });
        try std.testing.expectEqual(@as(u16, 201), response.status);
    }
    const Snapshot = struct { digest: []const u8, inserts: Json };
    fn loadIndex(a: std.mem.Allocator) !Snapshot {
        return std.json.parseFromSliceLeaky(Snapshot, a, @embedFile("tenant_index_fixture.json"), .{});
    }
    fn readIndex(ctx: *fixture.Context, a: std.mem.Allocator, expected: ?[]const u8) !void {
        const params = try std.json.parseFromSliceLeaky([]const Json, a,
            \\[{"vector":[1,0],"k":1,"anchor":"root","max_depth":3},"tenant_docs"]
        , .{});
        var response = try query(ctx, search.index_statement, false, params);
        defer response.deinit(ctx.alloc);
        errdefer std.debug.print("index response {d} {s}\n", .{ response.status, response.body });
        if (expected == null) {
            try std.testing.expectEqual(@as(u16, 403), response.status);
            return;
        }
        try std.testing.expectEqual(@as(u16, 200), response.status);
        const sql = try std.json.parseFromSliceLeaky(wire.SQLResponse, a, response.body, .{});
        try std.testing.expectEqual(@as(usize, 1), sql.rows.len);
        const result = try std.json.parseFromSliceLeaky(search.Response, a, sql.rows[0][0].string, .{});
        try std.testing.expectEqual(@as(usize, 1), result.hits.len);
        try std.testing.expectEqualStrings("john", result.hits[0].entity_id);
        try std.testing.expectEqualStrings(expected.?, result.hits[0].label);
        const original = std.mem.eql(u8, expected.?, "Red handbook");
        try std.testing.expectEqual(!original, result.exact);
        try std.testing.expectEqual(@as(usize, if (original) 2 else 1), result.hits[0].evidence.len);
    }

    fn publish(self: *@This(), ctx: *fixture.Context, a: std.mem.Allocator, digest: []const u8, generation: u64, withdrawn: []const []const u8) !void {
        const publication: search.Publication = .{ .table_id = self.base.approved.?.table_id, .collection = "handbook", .generation = generation, .digest = digest };
        const body = try std.json.Stringify.valueAlloc(a, .{ .enabled = true, .audience_id = "red", .revision = 1, .publication = publication, .withdrawn = withdrawn }, .{});
        const grant_key = try grants.keyAlloc(a, "alpha", "basic:tenant-reader");
        try write(ctx, "tenant_grants", try std.fmt.allocPrint(a, "{{\"inserts\":{{\"{s}\":{s}}},\"sync_level\":\"write\"}}", .{ grant_key, body }));
    }

    fn stagePage(ctx: *fixture.Context, a: std.mem.Allocator, data: []const u8) ![]const u8 {
        var hash: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(data, &hash, .{});
        const digest = try a.dupe(u8, &std.fmt.bytesToHex(hash, .lower));
        const page = try std.json.Stringify.valueAlloc(a, .{ .index_page = data }, .{});
        try write(ctx, "tenant_grants", try std.fmt.allocPrint(a, "{{\"inserts\":{{\"p1/{s}\":{s}}},\"sync_level\":\"write\"}}", .{ digest, page }));
        return digest;
    }

    fn accessGrant(ctx: *fixture.Context, a: std.mem.Allocator, pub1: search.Publication, owner: []const u8, allow: []const u8, expires: i64) !struct { digest: []const u8, bytes: usize } {
        const raw = try std.json.Stringify.valueAlloc(a, .{ .version = 1, .grant_key = owner, .revision = 1, .expires = expires, .publication = pub1.digest, .allow = allow }, .{});
        const access = try stagePage(ctx, a, raw);
        const body = try std.json.Stringify.valueAlloc(a, .{ .enabled = true, .revision = 1, .audience_id = "red", .publication = pub1, .access_digest = access, .access_expires = expires }, .{});
        const key1 = try grants.keyAlloc(a, "alpha", "basic:tenant-reader");
        try write(ctx, "tenant_grants", try std.fmt.allocPrint(a, "{{\"inserts\":{{\"{s}\":{s}}},\"sync_level\":\"write\"}}", .{ key1, body }));
        return .{ .digest = access, .bytes = raw.len };
    }

    fn accessCampaign(self: *@This(), ctx: *fixture.Context, basic: *fixture.Context, a: std.mem.Allocator, params: []const Json) !void {
        // Table IDs are assigned at startup. Bind the same three rows as
        // the SDK fixture to this instance's actual membership relation.
        const table = self.base.approved.?.table_id;
        const block_body = try std.json.Stringify.valueAlloc(a, .{
            .scope = .{ .tenant_id = "alpha", .audience_id = "red", .collection = "handbook", .generation = 8, .table_id = table, .dimensions = 2 },
            .start = 0,
            .values = [_][]const u8{ "[1,0]", "[-1,0]", "[1,0]" },
        }, .{});
        const block = try stagePage(ctx, a, block_body);
        const page_body = try std.fmt.allocPrint(a,
            \\{{"tenant_id":"alpha","audience_id":"red","collection":"handbook","generation":8,"vectors":[{{"digest":"{s}","rows":3}}],"revisions":[1,1,1],
            \\"rows":[["a","john","Red handbook","/4A=","[]"],["b","john","Other source","AYA=","[]"],["r","root","Root","/4A=","[\"john\"]"]],
            \\"angular":[{{"bucket":14,"docs":[0,2]}}],"terms":[]}}
        , .{block});
        const page = try stagePage(ctx, a, page_body);
        const root_body = try std.json.Stringify.valueAlloc(a, .{
            .version = 3,
            .tenant_id = "alpha",
            .audience_id = "red",
            .collection = "handbook",
            .generation = 8,
            .membership_table_id = table,
            .dimensions = 2,
            .rows = 3,
            .pages = [_][]const u8{page},
            .page_rows = [_]u16{3},
            .last_ids = [_][]const u8{"r"},
        }, .{});
        const root = try stagePage(ctx, a, root_body);
        const pub1: search.Publication = .{ .table_id = table, .collection = "handbook", .generation = 8, .digest = root };
        const owner = try grants.keyAlloc(a, "alpha", "basic:tenant-reader");
        const expiry = 4102444800;
        // The legacy publisher cannot make a version 3 root readable.
        try self.publish(ctx, a, root, 8, &.{});
        try readIndex(basic, a, null);
        _ = try accessGrant(ctx, a, pub1, try key(a), "Bw==", expiry);
        try readIndex(basic, a, null);
        _ = try accessGrant(ctx, a, pub1, owner, "/w==", expiry);
        try readIndex(basic, a, null);
        _ = try accessGrant(ctx, a, pub1, owner, "Bw==", 1);
        try readIndex(basic, a, null);
        const visibility = try accessGrant(ctx, a, pub1, owner, "Bw==", expiry);
        try readIndex(basic, a, "Red handbook");
        try probe(basic, params, null);

        const metadata = ctx.metadata.server.owned_public_http_server orelse return error.MissingMetadataApi;
        // An exact read loads the entire publication. Charge the bitmap
        // to an explicit tenant limit along with all published objects.
        const index = @import("../../execution/tenant_index.zig");
        const cut: grants.Cut = .{
            .version = 1,
            .revision = 1,
            .audience_id = "red",
            .publication = pub1,
            .grant_key = owner,
            .access_digest = visibility.digest,
            .access_expires = expiry,
        };
        const permission = [_]Json{ .{ .string = "alpha" }, .{ .string = "red" }, .{ .string = "handbook" } };
        const bytes = root_body.len + visibility.bytes + page_body.len + block_body.len;
        for ([_]usize{ bytes, bytes - 1 }) |limit| {
            var fence: @import("../../execution/tenant_knowledge.zig").Fence = .{};
            const result = index.search(a, ctx.alloc, metadata, .{}, .{ .vector = &.{ 1, 0 }, .exact = true }, "alpha", cut, &.{&permission}, &fence, "basic:tenant-reader", .{ .evidence_bytes = limit });
            if (limit == bytes) {
                try std.testing.expectEqual(@as(usize, 2), (try result).hits.len);
            } else {
                try std.testing.expectError(error.SqlProgramLimitExceeded, result);
            }
        }

        // Enforce the publisher's per-object cap on the manifest itself,
        // before consulting the visibility record for that publication.
        {
            const padded = try a.alloc(u8, (512 << 10) + 1);
            @memcpy(padded[0..root_body.len], root_body);
            @memset(padded[root_body.len..], ' ');
            var oversized = cut;
            oversized.publication.?.digest = try stagePage(ctx, a, padded);
            var fence: @import("../../execution/tenant_knowledge.zig").Fence = .{};
            try std.testing.expectError(error.SqlProgramLimitExceeded, index.search(a, ctx.alloc, metadata, .{}, .{ .vector = &.{ 1, 0 }, .exact = true }, "alpha", oversized, &.{&permission}, &fence, "basic:tenant-reader", .{}));
        }

        const gate = &metadata.tenant_release_test;
        var pending = PendingProbe{ .ctx = basic, .params = params, .indexed = true };
        var group: std.Io.Group = .init;
        defer group.cancel(ctx.io);
        gate.store(1, .release);
        defer gate.store(0, .release);
        try group.concurrent(ctx.io, PendingProbe.run, .{&pending});
        const time = @import("antfly_platform").time;
        const started = time.monotonicNs();
        while (gate.load(.acquire) != 2) {
            if (time.monotonicNs() - started > 12 * std.time.ns_per_s) return error.TestReleaseTimeout;
            try ctx.io.sleep(.fromMilliseconds(5), .awake);
        }
        // Only the bitmap pointer changes between admission and release.
        _ = try accessGrant(ctx, a, pub1, owner, "Bg==", expiry);
        gate.store(0, .release);
        try group.await(ctx.io);
        if (pending.failure) |err| return err;
        try readIndex(basic, a, "Other source");
    }

    const liveInput = "knowledge_src_11111111111111111111111111111111";
    const liveCatalog = "tenant_source_catalog";
    const liveID = "11111111-1111-4111-8111-111111111111";
    const liveDigest = "1111111111111111111111111111111111111111111111111111111111111111";
    const liveKey = "source://job/" ++ liveID ++ "/records/k1/" ++ liveDigest ++ "/" ++ liveDigest;
    const liveNs = "knowledge/v1/facts/" ++ liveDigest ++ "/";
    const liveSource =
        \\{"published_revision":"approved","permissions":{"readers":["basic:tenant-reader"]},"source":{"id":"11111111-1111-4111-8111-111111111111","table":"knowledge_src_11111111111111111111111111111111","status":"searchable","published_revision":"approved","valid_until":4102444800,"acquisition_id":"1111111111111111111111111111111111111111111111111111111111111111"}}
    ;
    const liveHeader =
        \\{"source_id":"11111111-1111-4111-8111-111111111111","source":{"id":"11111111-1111-4111-8111-111111111111","revision":"v1"},"permissions":{"public":true},
    ;
    const liveRow = liveHeader ++
        \\"knowledge_permissions":{"a":{"public":true},"b":{"public":true},"r":{"public":true}}}
    ;
    const liveRestricted = liveHeader ++
        \\"knowledge_permissions":{"a":{"public":true},"b":{"readers":["basic:other"]},"r":{"public":true}}}
    ;

    fn liveRead(basic: *fixture.Context, a: std.mem.Allocator, params: []const Json, expected: usize, alias: bool) !void {
        var response = try query(basic, search.index_statement, false, params);
        defer response.deinit(basic.alloc);
        errdefer std.debug.print("live knowledge status={d} {s}\n", .{ response.status, response.body });
        try std.testing.expectEqual(@as(u16, 200), response.status);
        const sql = try std.json.parseFromSliceLeaky(wire.SQLResponse, a, response.body, .{});
        const result = try std.json.parseFromSliceLeaky(search.Response, a, sql.rows[0][0].string, .{});
        try std.testing.expectEqual(expected, result.hits.len);
        if (expected == 0) return;
        const hit = result.hits[0];
        try std.testing.expectEqualStrings("Alice", hit.label);
        try std.testing.expectEqual(@as(usize, if (alias) 2 else 1), hit.evidence.len);
        try std.testing.expectEqual(@as(usize, if (alias) 1 else 0), hit.aliases.?.len);
        if (alias) try std.testing.expectEqualStrings("Alyce", hit.aliases.?[0]);
    }

    fn liveCampaign(self: *@This(), ctx: *fixture.Context, basic: *fixture.Context, a: std.mem.Allocator) !void {
        const table = self.base.approved.?.table_id;
        const block = try stagePage(ctx, a, try std.json.Stringify.valueAlloc(a, .{
            .scope = .{ .tenant_id = "alpha", .audience_id = "red", .collection = "handbook", .generation = 9, .table_id = table, .dimensions = 2 },
            .start = 0,
            .values = [_][]const u8{ "[0,1]", "[1,0]", "[-1,0]" },
        }, .{}));
        const live = @import("../../execution/tenant_knowledge.zig");
        const owner: live.Owner = .{ .source_id = liveID, .record_key = liveKey, .revision = "v1", .local_id = "a", .explicit = true, .acquisition_id = liveDigest, .publication = "approved", .expires = 4102444800 };
        var owners = [_]live.Owner{ owner, owner, owner };
        owners[1].local_id = "b";
        owners[1].redirect = "a";
        owners[2].local_id = "r";
        owners[2].targets = &.{"b"};
        const page = try stagePage(ctx, a, try std.json.Stringify.valueAlloc(a, .{
            .tenant_id = "alpha",
            .audience_id = "red",
            .collection = "handbook",
            .generation = 9,
            .owners = owners,
            .vectors = .{.{ .digest = block, .rows = 3 }},
            .revisions = [_]u64{ 1, 1, 1 },
            .rows = [_][5][]const u8{ .{ "a", liveNs ++ "person/alice", "Alice", "gP8=", "[]" }, .{ "b", liveNs ++ "person/alyce", "Alyce", "/4A=", "[]" }, .{ "r", liveNs ++ "org/root", "Root", "AYA=", "[]" } },
            .angular = [_]u32{},
            .terms = [_]u32{},
        }, .{}));
        const policy: live.Policy = .{ .catalog_table = liveCatalog, .source_table = liveInput, .catalog_table_id = (try fixture.waitServingSchema(ctx, liveCatalog, 0)).table_id, .source_table_id = (try fixture.waitServingSchema(ctx, liveInput, 0)).table_id, .promote = true, .fuzzy = false, .curated = true, .similarity_milli = 980, .score_program = "cosine 800 mul prefix 200 mul add", .namespace = liveNs };
        const root = try stagePage(ctx, a, try std.json.Stringify.valueAlloc(a, .{
            .authority = policy,
            .version = 7,
            .tenant_id = "alpha",
            .audience_id = "red",
            .collection = "handbook",
            .generation = 9,
            .membership_table_id = table,
            .dimensions = 2,
            .rows = 3,
            .pages = [_][]const u8{page},
            .page_rows = [_]u16{3},
            .last_ids = [_][]const u8{"r"},
        }, .{}));
        _ = try accessGrant(ctx, a, .{ .table_id = table, .collection = "handbook", .generation = 9, .digest = root }, try grants.keyAlloc(a, "alpha", "basic:tenant-reader"), "Bw==", 4102444800);
        const all = try std.json.parseFromSliceLeaky([]const Json, a,
            \\[{"vector":[1,0],"k":2,"exact":true},"tenant_docs"]
        , .{});
        const linked = try std.json.parseFromSliceLeaky([]const Json, a, try std.fmt.allocPrint(a,
            \\[{{"vector":[1,0],"k":2,"exact":true,"anchor":"{s}org/root","max_depth":2}},"tenant_docs"]
        , .{liveNs}), .{});
        try liveRead(basic, a, all, 2, true);
        try liveRead(basic, a, linked, 1, true);
        // Change only an ACL on the raw primary while the promoted
        // result is held at the metadata listener. No worker is running.
        const metadata = ctx.metadata.server.owned_public_http_server orelse return error.MissingMetadataApi;
        const gate = &metadata.tenant_release_test;
        var pending = PendingProbe{ .ctx = basic, .params = linked, .indexed = true };
        var group: std.Io.Group = .init;
        defer group.cancel(ctx.io);
        gate.store(1, .release);
        defer gate.store(0, .release);
        try group.concurrent(ctx.io, PendingProbe.run, .{&pending});
        const time = @import("antfly_platform").time;
        const started = time.monotonicNs();
        while (gate.load(.acquire) != 2) {
            if (time.monotonicNs() - started > 12 * std.time.ns_per_s) return error.TestReleaseTimeout;
            try ctx.io.sleep(.fromMilliseconds(5), .awake);
        }
        try write(ctx, liveInput, try std.fmt.allocPrint(a, "{{\"inserts\":{{\"{s}\":{s}}},\"sync_level\":\"write\"}}", .{ liveKey, liveRestricted }));
        gate.store(0, .release);
        try group.await(ctx.io);
        if (pending.failure) |err| return err;
        try liveRead(basic, a, all, 2, false);
        try liveRead(basic, a, linked, 0, false);
        try write(ctx, liveCatalog, try std.fmt.allocPrint(a, "{{\"deletes\":[\"{s}\"],\"sync_level\":\"write\"}}", .{liveID}));
        try liveRead(basic, a, all, 0, false);
    }

    const PendingProbe = struct {
        ctx: *fixture.Context,
        params: []const Json,
        failure: ?anyerror = null,
        indexed: bool = false,
        fn run(self: *@This()) std.Io.Cancelable!void {
            if (self.indexed) {
                var response = query(self.ctx, search.index_statement, false, self.params) catch |err| {
                    self.failure = err;
                    return;
                };
                defer response.deinit(self.ctx.alloc);
                if (response.status != 403 or std.mem.indexOf(u8, response.body, "Red handbook") != null or std.mem.indexOf(u8, response.body, "Alyce") != null) self.failure = error.StaleAccessReleased;
                return;
            }
            probe(self.ctx, self.params, null) catch |err| {
                self.failure = err;
            };
        }
    };
    fn probe(ctx: *fixture.Context, params: []const Json, expected: ?[]const u8) !void {
        var response = try query(ctx, search.statement, false, params);
        defer response.deinit(ctx.alloc);
        errdefer std.debug.print("grant probe expected={?s} status={d} {s}\n", .{ expected, response.status, response.body });
        if (expected == null) {
            try std.testing.expectEqual(@as(u16, 403), response.status);
            for ([_][]const u8{ "red source", "red name", "blue name", "retrieval" }) |secret|
                try std.testing.expect(std.mem.indexOf(u8, response.body, secret) == null);
            return;
        }
        try std.testing.expectEqual(@as(u16, 200), response.status);
        var result = try std.json.parseFromSlice(wire.SQLResponse, ctx.alloc, response.body, .{});
        defer result.deinit();
        try std.testing.expectEqual(@as(usize, 1), result.value.rows.len);
        var found = try std.json.parseFromSlice(search.Response, ctx.alloc, result.value.rows[0][0].string, .{});
        defer found.deinit();
        try std.testing.expectEqual(@as(usize, 1), found.value.hits.len);
        const hit = found.value.hits[0];
        try std.testing.expectEqualStrings(expected.?, hit.label);
        try std.testing.expectEqualStrings("john", hit.entity_id);
        try std.testing.expectEqual(@as(usize, if (std.mem.eql(u8, expected.?, "red source")) 2 else 1), hit.evidence.len);
    }
    pub fn afterRestart(self: *@This(), ctx: *fixture.Context) !void {
        _ = try fixture.waitServingSchema(ctx, "tenant_grants", 0);
        _ = try fixture.waitServingSchema(ctx, "tenant_docs", 0);
        var region = std.heap.ArenaAllocator.init(ctx.alloc);
        defer region.deinit();
        const a = region.allocator();
        const params = try std.json.parseFromSliceLeaky([]const Json, a,
            \\[{"vector":[1,0],"text":"source","k":2,"anchor":"root","max_depth":4},"tenant_docs"]
        , .{});
        const token = try fixture.tenantToken(a, "alpha", &.{"alpha"});
        const header = @import("../../../http_server.zig").trusted_principal_header;
        var tenant = ctx.*;
        tenant.reader_headers = &.{.{ .name = header, .value = token }};
        try probe(&tenant, params, "red source");
        var basic = ctx.*;
        basic.reader_headers = &.{.{ .name = "authorization", .value = try fixture.basicAuthorization(a, "tenant-reader", "test-only-password") }};
        try probe(&basic, params, "red source");
        // Even discovery must be admitted before reading the grant or
        // materializing a JSON-RPC envelope. Occupy the sole local slot.
        const tools = "/mcp/v1/tenant";
        const ping =
            \\{"jsonrpc":"2.0","method":"ping","id":7}
        ;
        try DocumentsCampaign.check(&basic, tools, ping, 200, "\"result\":{}");
        {
            const api = &ctx.data.http_server.?;
            const slot = try api.tenant_admission.acquireRequest(api.owner_alloc, "alpha", api.tenantProfile().?);
            defer slot.release();
            try DocumentsCampaign.check(&basic, tools, ping, 429, null);
            try DocumentsCampaign.check(&basic, tools, "{", 429, null);
        }
        try DocumentsCampaign.check(&basic, tools, ping, 200, "\"result\":{}");
        const manager = ctx.metadata.server.owned_public_http_server.?.cfg.user_manager.?;
        var read = try @import("../../../../usermgr/mod.zig").Permission.initOwned(ctx.alloc, .table, "*", .read);
        defer read.deinit(ctx.alloc);
        var credential = try manager.createApiKey("tenant-reader", "grant-key", &.{read}, &.{}, null);
        defer credential.deinit(manager.alloc);
        var api_key = ctx.*;
        api_key.reader_headers = &.{.{ .name = "authorization", .value = try std.fmt.allocPrint(a, "ApiKey {s}", .{credential.encoded}) }};
        // The owner's Basic grant cannot authorize this key.
        try probe(&api_key, params, null);
        const principal = try std.fmt.allocPrint(a, "api-key:{s}", .{credential.key.key_id});
        try write(ctx, "tenant_grants", try std.fmt.allocPrint(a,
            \\{{"inserts":{{"{s}":{{"enabled":true,"revision":1,"audience_id":"red"}}}},"sync_level":"write"}}
        , .{try grants.keyAlloc(a, "alpha", principal)}));
        try probe(&api_key, params, "red source");
        var raw = try query(&tenant, "SELECT * FROM tenant_docs", false, &.{});
        defer raw.deinit(ctx.alloc);
        try std.testing.expect(raw.status >= 400 and raw.status < 500);
        const forged = try std.json.parseFromSliceLeaky([]const Json, a,
            \\[{"vector":[1,0],"audience_id":"blue"},"tenant_docs"]
        , .{});
        var rejected = try query(&tenant, search.statement, false, forged);
        defer rejected.deinit(ctx.alloc);
        try std.testing.expectEqual(@as(u16, 400), rejected.status);

        // The result with both sources is ready. Retract one contribution
        // at the data node while the receiving API holds the response.
        const metadata = ctx.metadata.server.owned_public_http_server orelse return error.MissingMetadataApi;
        const gate = &metadata.tenant_release_test;
        var pending = PendingProbe{ .ctx = &tenant, .params = params };
        var group: std.Io.Group = .init;
        defer group.cancel(ctx.io);
        gate.store(1, .release);
        defer gate.store(0, .release);
        try group.concurrent(ctx.io, PendingProbe.run, .{&pending});
        const time = @import("antfly_platform").time;
        const started = time.monotonicNs();
        while (gate.load(.acquire) != 2) {
            if (time.monotonicNs() - started > 12 * std.time.ns_per_s) return error.TestReleaseTimeout;
            try ctx.io.sleep(.fromMilliseconds(5), .awake);
        }
        // The data API has a different local limiter, yet must observe
        // the metadata worker's shared reservation for this tenant.
        var other = basic;
        other.headers = basic.reader_headers;
        var limited = try client.executeParameters(&other, search.statement, params, .read);
        defer limited.deinit(ctx.alloc);
        errdefer std.debug.print("cluster admission got {d} {s}\n", .{ limited.status, limited.body });
        try std.testing.expectEqual(@as(u16, 429), limited.status);
        try DocumentsCampaign.check(&basic, tools, ping, 429, null);
        try write(ctx, "tenant_grants", try std.fmt.allocPrint(a,
            \\{{"inserts":{{"{s}":{{"enabled":true,"revision":1,"audience_id":"red","withdrawn":["b"]}}}},"sync_level":"write"}}
        , .{try key(a)}));
        gate.store(0, .release);
        try group.await(ctx.io);
        if (pending.failure) |err| return err;
        try probe(&tenant, params, "red name");
        try probe(&basic, params, "red source");
        const update = try std.fmt.allocPrint(a,
            \\{{"inserts":{{"{s}":{{"enabled":true,"revision":2,"audience_id":"blue"}}}},"sync_level":"write"}}
        , .{try key(a)});
        try write(ctx, "tenant_grants", update);
        try probe(&tenant, params, null);
        const blue = try fixture.tenantTokenAt(a, "alpha", &.{"alpha"}, 2);
        tenant.reader_headers = &.{.{ .name = header, .value = blue }};
        const next = try std.json.parseFromSliceLeaky([]const Json, a,
            \\[{"vector":[1,0],"k":1,"exact":true},"tenant_docs"]
        , .{});
        try probe(&tenant, next, "blue name");
        try write(ctx, "tenant_grants", try std.fmt.allocPrint(a,
            \\{{"deletes":["{s}"],"sync_level":"write"}}
        , .{try key(a)}));
        try probe(&tenant, next, null);

        // Pages were staged before restart. Publication is a separate
        // operator action, so an old producer can never reactivate a grant.
        const snapshot = try loadIndex(a);
        try readIndex(&basic, a, null);
        try self.publish(ctx, a, snapshot.digest, 7, &.{});
        try readIndex(&basic, a, "Red handbook");
        try readIndex(&api_key, a, null);
        try self.publish(ctx, a, snapshot.digest, 7, &.{"a"});
        try readIndex(&basic, a, "Other source");
        try self.publish(ctx, a, snapshot.digest, 8, &.{});
        try readIndex(&basic, a, null);
        try self.publish(ctx, a, snapshot.digest, 7, &.{});
        try write(ctx, "tenant_grants", try std.fmt.allocPrint(a,
            \\{{"inserts":{{"p1/{s}":{{"index_page":"corrupted"}}}},"sync_level":"write"}}
        , .{snapshot.digest}));
        try readIndex(&basic, a, null);

        try self.accessCampaign(ctx, &basic, a, params);
        try self.liveCampaign(ctx, &basic, a);

        // Optional cross-language test using the SDK against both live
        // loopback endpoints, including real page readback and grant writes.
        if (@import("antfly_platform").env.getenv("ANTFLY_TENANT_SDK_PROBE")) |exe| {
            const id = try std.fmt.allocPrint(a, "{d}", .{self.base.approved.?.table_id});
            const env = @import("antfly_platform").env;
            const port = env.getenv("ANTFLY_TENANT_ACL_TEST_PORT");
            var probe_env = std.process.Environ.Map.init(a);
            defer probe_env.deinit();
            if (port) |value| {
                try probe_env.put("ANTFLY_TENANT_ACL_TEST_PORT", value);
                if (env.getenv("ANTFLY_TENANT_ACL_ENCRYPTION_KEY")) |encryption_key| try probe_env.put("ANTFLY_TENANT_ACL_ENCRYPTION_KEY", encryption_key);
                try probe_env.put("ANTFLY_TENANT_ACL_SECRET", env.getenv("ANTFLY_TENANT_ACL_SECRET") orelse return error.MissingTenantACLTestKey);
            }
            const run = try std.process.run(a, ctx.io, .{
                .environ_map = &probe_env,
                .argv = &.{ exe, "-test.run=^TestTenantNativeIndex$", "-test.v", "--", "tenant-fixture", ctx.base, ctx.metadata_uri, id },
            });
            std.debug.print("tenant SDK probe {any}\n{s}{s}", .{ run.term, run.stdout, run.stderr });
            try checkTenantSDKProbe(run.term, run.stdout, port != null);
        }
    }
};

fn checkTenantSDKProbe(term: std.process.Child.Term, stdout: []const u8, external_acl: bool) !void {
    // The SDK stops at the first failed subtest. Migration runs before the optional ACL probe.
    if (!term.success()) return error.TenantSDKProbeFailed;
    for ([_][]const u8{ "tenant_index rows=10000", "tenant_acl rows=10000", "tenant_live_scale rows=10000" }) |marker| {
        if (std.mem.indexOf(u8, stdout, marker) == null) return error.TenantIndexProbeFailed;
    }
    if (external_acl and std.mem.indexOf(u8, stdout, "tenant_external_acl batches=2") == null)
        return error.TenantExternalACLProbeFailed;
}

test "mounted SQL original joins report SDK termination before missing ACL output" {
    const required = "tenant_index rows=10000\ntenant_acl rows=10000\ntenant_live_scale rows=10000\n";
    const complete = required ++ "tenant_external_acl batches=2\n";
    const ok: std.process.Child.Term = .{ .exited = 0 };
    try std.testing.expectError(error.TenantSDKProbeFailed, checkTenantSDKProbe(.{ .exited = 1 }, "--- FAIL: TestTenantNativeIndex/migration", true));
    try std.testing.expectError(error.TenantSDKProbeFailed, checkTenantSDKProbe(.{ .signal = .TERM }, complete, true));
    try std.testing.expectError(error.TenantIndexProbeFailed, checkTenantSDKProbe(ok, "", true));
    try std.testing.expectError(error.TenantExternalACLProbeFailed, checkTenantSDKProbe(ok, required, true));
    try std.testing.expectError(error.TenantIndexProbeFailed, checkTenantSDKProbe(ok, "tenant_external_acl batches=2", true));
    try checkTenantSDKProbe(ok, required, false);
    try checkTenantSDKProbe(ok, complete, true);
}

test "mounted SQL original joins revoke signed grants and partition graph evidence before retrieval" {
    var config = try local.common_config.Config.parseFromSlice(std.testing.allocator, "{\"enable_auth\":true}");
    defer config.deinit();
    try fixture.runWithState(GrantCampaign, .{ .config = &config });
}

const DocumentsCampaign = struct {
    pub const native_auth = true;
    pub const cold_catalog = true;
    pub const configureAuth = GrantCampaign.configureAuth;
    config: *local.common_config.Config,
    adaptive: bool = false,
    tools_only: bool = false,
    base: Campaign = .{ .tenant_keys = true },
    grants_id: u64 = 0,
    pub fn nodeConfig(self: *@This()) *const local.common_config.Config {
        return self.config;
    }
    pub fn beforeRestart(self: *@This(), ctx: *fixture.Context) !void {
        var arena = std.heap.ArenaAllocator.init(ctx.alloc);
        defer arena.deinit();
        const a = arena.allocator();
        const schema = try std.json.parseFromSliceLeaky(Json, a,
            \\{"storage_mode":"document","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"enabled":{"type":"boolean"},"audience_id":{"type":"string"},"revision":{"type":"integer"}}}}}}
        , .{});
        const grant = try std.json.parseFromSliceLeaky(Json, a,
            \\{"enabled":true,"revision":1,"audience_id":"red"}
        , .{});
        try Campaign.seed(ctx, "tenant_grants", schema, &.{
            .{ .key = try GrantCampaign.grants.keyAlloc(a, "alpha", "basic:tenant-reader"), .value = grant },
            .{ .key = try GrantCampaign.grants.keyAlloc(a, "alpha", "basic:tenant-writer"), .value = grant },
        });
        self.grants_id = (try fixture.waitServingSchema(ctx, "tenant_grants", 0)).table_id;
        if (self.tools_only) {
            try self.base.publishTenantPolicy(ctx);
            return;
        }
        try Campaign.seed(ctx, "legacy_docs", schema, &.{.{ .key = "one", .value = grant }});
        const legacy = (try fixture.waitServingSchema(ctx, "legacy_docs", 0)).table_id;
        const lifecycle = @import("sql_policy_lifecycle_integration_test.zig");
        const inspection = try std.fmt.allocPrint(a,
            \\{{"statement":"SHOW TENANT MIGRATION FENCE $1 ON $2","parameters":["{d}","legacy_docs"]}}
        , .{legacy});
        var admin = ctx.*;
        admin.reader_headers = ctx.admin_headers;
        try check(&admin, sql, inspection, 200, "unprotected");
        try lifecycle.command(ctx, ctx.admin_headers, "CREATE POLICY antfly_migration_read_only ON legacy_docs AS PERMISSIVE FOR SELECT TO PUBLIC USING (true)", null);
        try check(&admin, sql, inspection, 200, "staged");
        try lifecycle.command(ctx, ctx.admin_headers, "ALTER TABLE legacy_docs ENABLE ROW LEVEL SECURITY", null);
        var generation = try lifecycle.waitPublication(ctx, legacy, .active, 0);
        try check(&admin, sql, inspection, 200, "fenced");
        // Activate an existing permissive writer, then fence it without
        // changing the read policy. Wait for each owner generation.
        for ([_]struct { stmt: []const u8, status: []const u8 }{
            .{ .stmt = "CREATE POLICY legacy_app ON legacy_docs AS PERMISSIVE FOR ALL TO PUBLIC USING (true) WITH CHECK (true)", .status = "protected" },
            .{ .stmt = "CREATE POLICY antfly_migration_stop_changes ON legacy_docs AS RESTRICTIVE FOR ALL TO PUBLIC USING (true) WITH CHECK (false)", .status = "changes_blocked" },
            .{ .stmt = "CREATE POLICY antfly_migration_stop_delete ON legacy_docs AS RESTRICTIVE FOR DELETE TO PUBLIC USING (false)", .status = "fenced" },
            .{ .stmt = "CREATE POLICY restrict_legacy ON legacy_docs AS RESTRICTIVE FOR SELECT TO PUBLIC USING (audience_id='red')", .status = "filtered_fenced" },
        }) |step| {
            try lifecycle.command(ctx, ctx.admin_headers, step.stmt, null);
            generation = try lifecycle.waitPublication(ctx, legacy, .active, generation);
            try check(&admin, sql, inspection, 200, step.status);
        }
        for ([_][]const u8{
            \\{"inserts":{"one":{"enabled":false}},"sync_level":"write"}
            ,
            \\{"inserts":{"two":{"enabled":true}},"sync_level":"write"}
            ,
            \\{"deletes":["one"],"sync_level":"write"}
        }) |change| {
            var result = try fixture.batch(ctx.alloc, ctx.transport, ctx.admin_headers, ctx.base, "legacy_docs", change);
            defer result.deinit(ctx.alloc);
            errdefer std.debug.print("legacy mutation {d} {s}\n", .{ result.status, result.body });
            try std.testing.expect(result.status >= 400 and result.status < 500);
        }
        try check(&admin, "/db/v1/tables/legacy_docs/documents/one", null, 200, "red");
        self.base.native_text = self.adaptive;
        try self.base.publishTenantPolicy(ctx);
    }
    pub fn afterCatalogDrain(self: *@This()) !void {
        var table = self.base.approved.?;
        table.document_api = true;
        table.follow_policy = true;
        table.document_writes = true;
        table.durable_changes = true;
        table.sql_writes = true;
        table.sql_set_writes = true;
        table.server_jobs = true;
        table.search_index = true;
        table.adaptive_search = self.adaptive;
        if (self.adaptive) {
            table.native_text_index = "tenant_text";
            table.native_vector_index = "unavailable_vector";
        }
        const a = std.testing.allocator;
        const placement: local.common_config.TenantProfile.placement_types.Policy = if (self.adaptive)
            .{ .overrides = &.{.{ .tenant_id = "alpha", .limits = .{ .maintenance_concurrency = 1 } }} }
        else
            .{};
        const quota: ?local.common_config.TenantProfile.Quota = if (self.tools_only) .{ .concurrent = 1 } else null;
        const raw = try std.json.Stringify.valueAlloc(a, .{ .enable_auth = true, .tenant_isolation = .{ .placement = placement, .pgwire_reads = true, .tenant_tools = self.tools_only, .cluster_quota = quota, .grants_table_id = self.grants_id, .tables = .{table} } }, .{});
        defer a.free(raw);
        const config = try local.common_config.Config.parseFromSlice(a, raw);
        self.config.deinit();
        self.config.* = config;
    }
    fn check(ctx: *fixture.Context, path: []const u8, body: ?[]const u8, status: u16, contains: ?[]const u8) !void {
        var result = try fixture.request(ctx.alloc, ctx.transport, ctx.reader_headers, ctx.base, path, if (body == null) .GET else .POST, body);
        defer result.deinit(ctx.alloc);
        errdefer std.debug.print("tenant docs {s} expected {d} got {d} {s} input={?s}\n", .{ path, status, result.status, result.body, body });
        try std.testing.expectEqual(status, result.status);
        if (contains) |value| try std.testing.expect(std.mem.indexOf(u8, result.body, value) != null);
        try std.testing.expect(std.mem.indexOf(u8, result.body, "hidden") == null);
    }
    fn checkToolRevocation(ctx: *fixture.Context, reader: *fixture.Context, a: std.mem.Allocator) !void {
        const Pending = struct {
            const path = "/mcp/v1/tenant";
            const lookup =
                \\{"jsonrpc":"2.0","method":"tools/call","id":1,"params":{"name":"tenant_lookup","arguments":{"table":"tenant_docs","key":"t/YWxwaGE/YQ"}}}
            ;
            const list =
                \\{"jsonrpc":"2.0","method":"tools/list","id":2}
            ;
            fn run(r: *fixture.Context, discovery: bool) !void {
                var response = try fixture.request(r.alloc, r.transport, r.reader_headers, r.base, path, .POST, if (discovery) list else lookup);
                defer response.deinit(r.alloc);
                if (discovery) {
                    try std.testing.expectEqual(@as(u16, 403), response.status);
                    try std.testing.expect(std.mem.indexOf(u8, response.body, "tenant_lookup") == null);
                    return;
                }
                try std.testing.expectEqual(@as(u16, 200), response.status);
                try std.testing.expect(std.mem.indexOf(u8, response.body, "visible") == null);
                try std.testing.expect(std.mem.indexOf(u8, response.body, "\"isError\":true") != null);
            }
        };
        const key = try GrantCampaign.grants.keyAlloc(a, "alpha", "basic:tenant-reader");
        const enable = try std.fmt.allocPrint(a,
            \\{{"inserts":{{"{s}":{{"enabled":true,"revision":1,"audience_id":"red","tenant_tools":true}}}},"sync_level":"write"}}
        , .{key});
        try GrantCampaign.write(ctx, "tenant_grants", enable);
        try check(reader, Pending.path, Pending.lookup, 200, "visible");
        try check(reader, Pending.path, Pending.list, 200, "tenant_lookup");
        const gate = &ctx.data.http_server.?.tenant_release_test;
        for ([_]bool{ false, true }) |discovery| {
            gate.store(1, .release);
            defer gate.store(0, .release);
            var request = try ctx.io.concurrent(Pending.run, .{ reader, discovery });
            defer request.cancel(ctx.io) catch {};
            const time = @import("antfly_platform").time;
            const start = time.monotonicNs();
            while (gate.load(.acquire) != 2) {
                if (time.monotonicNs() - start > 12 * std.time.ns_per_s) return error.TestReleaseTimeout;
                try ctx.io.sleep(.fromMilliseconds(5), .awake);
            }
            // The result is buffered. Withdraw the grant while the final
            // quota transaction is still in flight and verify no data escapes.
            try GrantCampaign.write(ctx, "tenant_grants", try std.fmt.allocPrint(a,
                \\{{"deletes":["{s}"],"sync_level":"write"}}
            , .{key}));
            gate.store(0, .release);
            try request.await(ctx.io);
            try GrantCampaign.write(ctx, "tenant_grants", enable);
            try check(reader, Pending.path, Pending.lookup, 200, "visible");
        }
    }
    const docs = "/db/v1/tables/tenant_docs/documents";
    const batch = "/db/v1/tables/tenant_docs/batch";
    const search = "/db/v1/tables/tenant_docs/query";
    const sql = "/db/v1/sql";
    const poll =
        \\{"statement":"POLL TENANT CHANGES $1 ON $2","parameters":[{"after":0},"tenant_docs"]}
    ;
    pub fn afterRestart(self: *@This(), ctx: *fixture.Context) !void {
        _ = try fixture.waitServingSchema(ctx, "tenant_grants", 0);
        _ = try fixture.waitServingSchema(ctx, "tenant_docs", 0);
        var arena = std.heap.ArenaAllocator.init(ctx.alloc);
        defer arena.deinit();
        const a = arena.allocator();
        var reader = ctx.*;
        var writer = ctx.*;
        reader.reader_headers = &.{.{ .name = "authorization", .value = try fixture.basicAuthorization(a, "tenant-reader", "test-only-password") }};
        writer.reader_headers = &.{.{ .name = "authorization", .value = try fixture.basicAuthorization(a, "tenant-writer", "test-only-password") }};
        if (self.tools_only) return checkToolRevocation(ctx, &reader, a);
        try check(&reader, docs ++ "/t%2FYWxwaGE%2FYQ", null, 200, "visible");
        try check(&reader, docs ++ "/t%2FYmV0YQ%2FYg", null, 403, null);
        try check(&reader, docs, "{\"fields\":[\"label\"]}", 200, "visible");
        try check(&reader, docs, "{\"from\":\"t/YmV0YQ/Yg\"}", 403, null);
        try check(&reader, search,
            \\{"text":"visible","vector":[0,1],"fields":["label"],"aggregations":{"n":{"type":"count"}}}
        , 200, "visible");
        try check(&reader, search, "{\"search_after\":[\"t/YmV0YQ/Yg\"]}", 403, null);
        const put =
            \\{"inserts":{"t/YWxwaGE/Yw":{"tenant_id":"alpha","label":"created","embedding":"[1,0]","neighbors":"[\"t/YWxwaGE/YQ\",\"t/YmV0YQ/Yg\"]"}},"sync_level":"write"}
        ;
        try check(&reader, batch, put, 403, null);
        try check(&writer, batch, "{\"deletes\":[\"t/YmV0YQ/Yg\"]}", 403, null);
        try check(&writer, batch,
            \\{"inserts":{"t/YWxwaGE/Yw":{"tenant_id":"beta","label":"foreign"}}}
        , 403, null);
        try check(&writer, batch, put, 201, "committed");
        try check(&reader, docs ++ "/t%2FYWxwaGE%2FYw", null, 200, "created");
        const indexed =
            \\{"indexed":true,"text":"CREATED","vector":[1,0],"fields":["label"]}
        ;
        try check(&reader, search, indexed, 200, "created");
        const stats =
            \\{"indexed":true,"text":"visible","fields":["label"],"index_stats":true}
        ;
        if (self.adaptive) {
            try check(&reader, search, stats, 200, "\"complete\":false");
            try check(&reader, search, stats, 200, "visible");
        } else try check(&reader, search, stats, 403, null);
        try check(&reader, search, "{\"indexed\":true,\"text\":\"created\",\"fields\":[\"label\"]}", 200, "created");
        try check(&reader, search, "{\"indexed\":true,\"vector\":[1,0],\"fields\":[\"label\"]}", 200, "created");
        try check(&reader, search, "{\"indexed\":true,\"text\":\"created\",\"filter_query\":{}}", 400, null);
        try check(&reader, sql,
            \\{"statement":"SEARCH TENANT DOCUMENTS $1 ON $2","parameters":[{"vector":[0,1],"anchor":"t/YWxwaGE/Yw","max_depth":2},"tenant_docs"]}
        , 200, "visible");
        try check(&reader, sql, poll, 200, "t/YWxwaGE/Yw");
        try check(&writer, batch, "{\"deletes\":[\"t/YWxwaGE/Yw\"]}", 201, "committed");
        try check(&reader, docs ++ "/t%2FYWxwaGE%2FYw", null, 404, null);
        try check(&reader, search, indexed, 200, if (self.adaptive) "visible" else "\"hits\":[]");
        try check(&reader, sql, poll, 200, "invalidate");
        try check(&reader, sql,
            \\{"statement":"POLL TENANT CHANGES $1 ON $2","parameters":[{"after":3},"tenant_docs"]}
        , 409, null);
        const insert =
            \\{"statement":"INSERT INTO tenant_docs (_id,tenant_id,label,embedding) VALUES ($1,$2,$3,$4)","parameters":["t/YWxwaGE/ZA","alpha","new label","[1,0]"]}
        ;
        try check(&reader, sql, insert, 403, null);
        try check(&writer, sql, insert, 200, "\"mutation_outcome\":\"committed\"");
        try check(&writer, sql, insert, 409, null);
        try check(&writer, sql,
            \\{"statement":"UPDATE tenant_docs SET tenant_id = 'beta' WHERE _id = 't/YWxwaGE/ZA'"}
        , 403, null);
        try check(&writer, sql,
            \\{"statement":"UPDATE tenant_docs SET label = $1 WHERE _id = $2","parameters":["updated","t/YWxwaGE/ZA"]}
        , 200, "UPDATE");
        try check(&reader, docs ++ "/t%2FYWxwaGE%2FZA", null, 200, "updated");
        try check(&reader, search, "{\"indexed\":true,\"text\":\"new\"}", 200, "\"hits\":[]");
        try check(&reader, search, "{\"indexed\":true,\"text\":\"updated\",\"fields\":[\"label\"]}", 200, "updated");
        try check(&writer, sql,
            \\{"statement":"DELETE FROM tenant_grants"}
        , 403, null);
        const remove =
            \\{"statement":"DELETE FROM tenant_docs WHERE _id = 't/YWxwaGE/ZA'"}
        ;
        try check(&writer, sql, remove, 200, "DELETE");
        try check(&writer, sql, remove, 200, "\"rows_affected\":0");
        const job =
            \\{"statement":"POLL TENANT CHANGES $1 ON $2","parameters":[{"job":0,"limit":2,"images":true},"tenant_docs"]}
        ;
        var page = try fixture.request(ctx.alloc, ctx.transport, reader.reader_headers, ctx.base, sql, .POST, job);
        defer page.deinit(ctx.alloc);
        try std.testing.expectEqual(@as(u16, 200), page.status);
        const envelope = try std.json.parseFromSliceLeaky(Json, a, page.body, .{});
        const payload = try std.json.parseFromSliceLeaky(Json, a, envelope.object.get("rows").?.array.items[0].array.items[0].string, .{});
        const stamp = payload.object.get("scope").?.string;
        const ack = try std.fmt.allocPrint(a,
            \\{{"statement":"POLL TENANT CHANGES $1 ON $2","parameters":[{{"job":0,"ack":{{"from":0,"through":2,"scope":"{s}"}}}},"tenant_docs"]}}
        , .{stamp});
        try check(&writer, sql, ack, 409, null);
        try check(&reader, sql, ack, 200, "events");
        try check(&reader, sql, ack, 409, null);
        try check(&reader, sql, job, 200, "documents");
        const backfill =
            \\{"statement":"INDEX TENANT DOCUMENTS $1 ON $2","parameters":[{"keys":["t/YWxwaGE/YQ"]},"tenant_docs"]}
        ;
        try check(&reader, sql, backfill, 403, null);
        try check(&writer, sql,
            \\{"statement":"INDEX TENANT DOCUMENTS $1 ON $2","parameters":[{"keys":["t/YmV0YQ/Yg"]},"tenant_docs"]}
        , 403, null);
        try check(&writer, sql, backfill, 200, "\"rows_affected\":1");
        if (self.adaptive) {
            try check(&reader, search, stats, 200, "\"plan\":\"inverted\"");
            try check(&reader, search, "{\"full_text\":\"label:visible\",\"index_stats\":true}", 200, "visible");
            try check(&reader, search, "{\"full_text\":\"label:hidden\",\"index_stats\":true}", 200, "\"candidates\":0");
            try check(&reader, search, "{\"indexed\":true,\"index_stats\":true,\"vector\":[0,1]}", 200, "\"plan\":\"scan\"");
        }
        try check(&reader, search, "{\"indexed\":true,\"text\":\"visible\",\"fields\":[\"label\"]}", 200, "visible");
        try check(&writer, sql,
            \\{"statement":"INSERT INTO tenant_docs (_id,tenant_id,label,embedding) VALUES ('t/YWxwaGE/dA','alpha','project','[1,0]'),('t/YWxwaGE/dQ','alpha','project','[0,1]') RETURNING label"}
        , 200, "\"rows_affected\":2");
        try check(&writer, sql,
            \\{"statement":"UPDATE tenant_docs SET label = upper(label) WHERE label = $1 RETURNING label","parameters":["project"]}
        , 200, "PROJECT");
        try check(&writer, sql,
            \\{"statement":"DELETE FROM tenant_docs WHERE label = 'PROJECT' RETURNING _id"}
        , 200, "\"rows_affected\":2");
        try check(&writer, sql,
            \\{"statement":"UPDATE tenant_docs SET tenant_id='beta' WHERE label = 'visible' RETURNING label"}
        , 403, null);
        var many: std.ArrayList(u8) = .empty;
        try many.appendSlice(a, "INSERT INTO tenant_docs (_id,tenant_id,label,embedding) VALUES ");
        for (0..129) |i| {
            if (i != 0) try many.append(a, ',');
            try many.print(a, "('t/YWxwaGE/many{d}','alpha','many','[1,0]')", .{i});
        }
        try many.appendSlice(a, " RETURNING label");
        try check(&writer, sql, try std.json.Stringify.valueAlloc(a, .{ .statement = many.items }, .{}), 200, "\"rows_affected\":129");
        if (self.adaptive) {
            try check(&reader, search, "{\"text\":\"many\",\"index_stats\":true}", 200, "\"candidates\":129");
            try check(&reader, search, "{\"text\":\"many\",\"index_stats\":true}", 200, "\"dense_read\":true");
            try check(&reader, search, "{\"indexed\":true,\"vector\":[1,0],\"index_stats\":true,\"audit_recall\":true}", 200, "\"recall_at_k\":1");
            try check(&reader, search, "{\"indexed\":true,\"vector\":[1,0],\"index_stats\":true}", 200, "\"plan\":\"angular\"");
        }
        try check(&writer, sql,
            \\{"statement":"UPDATE tenant_docs SET label='changed' WHERE label='many' RETURNING label"}
        , 200, "\"rows_affected\":129");
        try check(&writer, sql,
            \\{"statement":"DELETE FROM tenant_docs WHERE label='changed' RETURNING _id"}
        , 200, "\"rows_affected\":129");
        if (self.adaptive) {
            // After shrink the adaptive planner may switch to exact scan.
            // Check both the visible result and the retired posting pages.
            try check(&reader, search, "{\"text\":\"many\",\"index_stats\":true}", 200, "\"hits\":[]");
            try check(&reader, search, "{\"text\":\"many\",\"indexed\":true,\"index_stats\":true}", 200, "\"candidates\":0");
            try check(&reader, search, stats, 200, "\"documents\":1");
            try check(&reader, search, stats, 200, "\"partitioned_lists\":0");
        }
        // A queued job must compare the same exact NUMERIC parameter as a
        // synchronous statement, even after the worker reloads its record.
        const submit =
            \\{"statement":"SUBMIT TENANT JOB $1 ON $2","parameters":[{"id":"campaign","statement":"UPDATE tenant_docs SET label=upper(label) WHERE label=$1 AND $2::numeric <> '9007199254740993.1200'::numeric","parameters":["visible",9007199254740993.1200]},"tenant_docs"]}
        ;
        try check(&reader, sql, submit, 403, null);
        if (self.adaptive) {
            // Submission and execution share the one maintenance slot.
            const server = if (ctx.data.http_server) |*d| d else return error.MissingDataApi;
            const busy = try server.tenant_maintenance.acquire(server.owner_alloc, "alpha", 1);
            defer busy.release();
            try check(&writer, sql, submit, 429, "tenant capacity unavailable");
        }
        try check(&writer, sql, submit, 200, "pending");
        // The worker may already own that slot. Once admitted, a retry
        // must conflict even if the job has already completed.
        for (0..80) |_| {
            var duplicate = try fixture.request(ctx.alloc, writer.transport, writer.reader_headers, writer.base, sql, .POST, submit);
            defer duplicate.deinit(ctx.alloc);
            if (self.adaptive and duplicate.status == 429) {
                try std.testing.expect(std.mem.indexOf(u8, duplicate.body, "tenant capacity unavailable") != null);
                try ctx.io.sleep(.fromMilliseconds(30), .awake);
                continue;
            }
            try std.testing.expectEqual(@as(u16, 409), duplicate.status);
            break;
        } else return error.TenantJobAdmissionTimedOut;
        const status =
            \\{"statement":"TENANT JOB STATUS $1 ON $2","parameters":[{"id":"campaign"},"tenant_docs"]}
        ;
        for (0..80) |_| {
            var result = try fixture.request(ctx.alloc, writer.transport, writer.reader_headers, writer.base, sql, .POST, status);
            defer result.deinit(ctx.alloc);
            try std.testing.expectEqual(@as(u16, 200), result.status);
            if (std.mem.indexOf(u8, result.body, "completed") != null) break;
            try std.testing.expect(std.mem.indexOf(u8, result.body, "pending") != null);
            try ctx.io.sleep(.fromMilliseconds(30), .awake);
        } else return error.TenantJobTimedOut;
        try check(&reader, docs ++ "/t%2FYWxwaGE%2FYQ", null, 200, "visible");
        const pg_backend = @import("../../../../pgwire/backend.zig");
        var pg: @import("../../transport/pgwire.zig").Adapter = .{ .server = ctx.metadata.server.owned_public_http_server.? };
        const backend = pg.backend();
        const id = try backend.vtable.authenticate(backend.context, a, "tenant-reader", "test-only-password");
        defer id.release(id.context, a);
        const canceled = std.atomic.Value(bool).init(false);
        const request: pg_backend.Request = .{ .statement = "SELECT label FROM tenant_docs", .limit = 8, .io = std.testing.io, .deadline = .{ .clock = .awake, .raw = .{ .nanoseconds = std.math.maxInt(i96) } }, .cancel_requested = &canceled, .capture_cursor_authority = .if_select };
        _ = try backend.vtable.describe(backend.context, a, id, request);
        var rows = try backend.vtable.execute(backend.context, a, id, request);
        defer rows.deinit();
        try std.testing.expectEqual(@as(usize, 1), rows.rowCount());
        const guard = rows.cursor_authority.?;
        try guard.validate(guard.ptr, a, id, request, true);
        var write = request;
        write.statement = "DELETE FROM tenant_docs";
        try std.testing.expectError(error.Forbidden, backend.vtable.execute(backend.context, a, id, write));
        // Exercise withdrawal while the policy still permits the row.
        const key = try GrantCampaign.grants.keyAlloc(a, "alpha", "basic:tenant-reader");
        try GrantCampaign.write(ctx, "tenant_grants", try std.fmt.allocPrint(a, "{{\"deletes\":[\"{s}\"],\"sync_level\":\"write\"}}", .{key}));
        try std.testing.expectError(error.Forbidden, guard.validate(guard.ptr, a, id, request, true));
        try std.testing.expectError(error.Forbidden, backend.vtable.execute(backend.context, a, id, request));
        try check(&reader, sql, poll, 403, null);
        try check(&reader, docs, "{}", 403, null);
        try check(&writer, sql, poll, 200, "invalidate");
        const select = "SELECT tenant_id, label FROM tenant_docs";
        try Campaign.expectPair(&writer, select, "alpha", "visible");
        // Publish two successors while the listener and its minimum
        // generation stay unchanged. Losing the tenant predicate entirely
        // must close both the document and SQL read paths.
        const lifecycle = @import("sql_policy_lifecycle_integration_test.zig");
        const pin = self.base.approved.?;
        try lifecycle.command(ctx, ctx.admin_headers, "CREATE POLICY hide_visible ON tenant_docs AS RESTRICTIVE FOR SELECT TO PUBLIC USING (label = 'other')", null);
        const next = try lifecycle.waitPublication(ctx, pin.table_id, .active, pin.policy_generation.?);
        try check(&writer, search, "{\"indexed\":true,\"text\":\"visible\",\"fields\":[\"label\"]}", 200, "\"hits\":[]");
        try check(&writer, search, stats, 403, null);
        try check(&writer, docs ++ "/t%2FYWxwaGE%2FYQ", null, 404, null);
        try lifecycle.command(ctx, ctx.admin_headers, "DROP POLICY hide_visible ON tenant_docs", null);
        const restored = try lifecycle.waitPublication(ctx, pin.table_id, .active, next);
        try check(&writer, docs ++ "/t%2FYWxwaGE%2FYQ", null, 200, "visible");
        try Campaign.expectPair(&writer, select, "alpha", "visible");
        try lifecycle.command(ctx, ctx.admin_headers, "DROP POLICY tenant_boundary ON tenant_docs", null);
        _ = try lifecycle.waitPublication(ctx, pin.table_id, .active, restored);
        try check(&writer, docs ++ "/t%2FYWxwaGE%2FYQ", null, 403, null);
        var denied = try query(&writer, select, false, &.{});
        defer denied.deinit(ctx.alloc);
        try std.testing.expect(denied.status >= 400 and denied.status < 500);
        try std.testing.expect(std.mem.indexOf(u8, denied.body, "visible") == null);
    }
};

test "mounted SQL original joins tenant tools recheck access after quota release" {
    var config = try local.common_config.Config.parseFromSlice(std.testing.allocator, "{\"enable_auth\":true}");
    defer config.deinit();
    try fixture.runWithState(DocumentsCampaign, .{ .config = &config, .tools_only = true });
}

test "mounted SQL original joins document profile adaptive tenant indexes verify coverage and authorization" {
    var config = try local.common_config.Config.parseFromSlice(std.testing.allocator, "{\"enable_auth\":true}");
    defer config.deinit();
    try fixture.runWithState(DocumentsCampaign, .{ .config = &config, .adaptive = true });
}

test "mounted SQL original joins document profile fences batch query graph cursor and change polling" {
    var config = try local.common_config.Config.parseFromSlice(std.testing.allocator, "{\"enable_auth\":true}");
    defer config.deinit();
    try fixture.runWithState(DocumentsCampaign, .{ .config = &config });
}

const ConcurrentProbe = struct {
    ctx: *fixture.Context,
    worker: usize,
    range: usize,
    skew: bool,
    latencies: [25]u64 = undefined,
    throttles: usize = 0,
    failure: ?anyerror = null,

    fn run(self: *@This()) std.Io.Cancelable!void {
        self.measure() catch |err| {
            self.failure = err;
        };
    }

    fn measure(self: *@This()) !void {
        const time = @import("antfly_platform").time;
        const header = @import("../../../http_server.zig").trusted_principal_header;
        var ctx = self.ctx.*;
        // Exercise both the metadata coordinator and the data-node API.
        // Two hot clients and one quiet client share the same coordinator.
        if (self.worker != 2) ctx.base = ctx.metadata_uri;
        for (&self.latencies, 0..) |*latency, i| {
            const index = if (self.skew and self.worker < 3) 0 else if (self.skew) 1 + ((i * 7919) % (self.range - 1)) else ((i * 4 + self.worker) * 7919 + 17) % self.range;
            const tenant = try std.fmt.allocPrint(ctx.alloc, "t{d}", .{index});
            defer ctx.alloc.free(tenant);
            const token = try fixture.tenantToken(ctx.alloc, tenant, &.{tenant});
            defer ctx.alloc.free(token);
            ctx.headers = &.{.{ .name = header, .value = token }};
            const before = time.monotonicNs();
            while (true) {
                var response = try client.executeParameters(&ctx, "SELECT tenant_id, label FROM tenant_docs ORDER BY cosine_similarity(embedding::jsonb, '[1,0]') DESC LIMIT 2", &.{}, .read);
                defer response.deinit(ctx.alloc);
                if (response.status == 429) {
                    self.throttles += 1;
                    if (time.monotonicNs() - before > 15 * std.time.ns_per_s) return error.TenantStarvation;
                    try ctx.io.sleep(.fromMilliseconds(10), .awake);
                    continue;
                }
                errdefer std.debug.print("concurrent worker {d} status {d}: {s}\n", .{ self.worker, response.status, response.body });
                try std.testing.expectEqual(@as(u16, 200), response.status);
                var result = try std.json.parseFromSlice(wire.SQLResponse, ctx.alloc, response.body, .{});
                defer result.deinit();
                const rows = result.value.rows;
                if (rows.len != 1 or rows[0].len != 2) return error.InvalidTenantResult;
                for (rows[0]) |cell| if (cell != .string or !std.mem.eql(u8, cell.string, tenant)) return error.InvalidTenantResult;
                latency.* = time.monotonicNs() - before;
                break;
            }
        }
    }
};
fn measureConcurrent(ctx: *fixture.Context) !void {
    const time = @import("antfly_platform").time;
    for ([_]usize{ 10, 100, 1000, 10000 }) |count| {
        for ([_]bool{ false, true }) |hot| {
            var group: std.Io.Group = .init;
            defer group.cancel(ctx.io);
            var workers: [4]ConcurrentProbe = undefined;
            const start = time.monotonicNs();
            for (&workers, 0..) |*worker, i| {
                worker.* = .{ .ctx = ctx, .worker = i, .range = count, .skew = hot };
                try group.concurrent(ctx.io, ConcurrentProbe.run, .{worker});
            }
            try group.await(ctx.io);
            const elapsed = time.monotonicNs() - start;
            var samples: [100]u64 = undefined;
            var throttled: usize = 0;
            for (&workers, 0..) |*worker, i| {
                if (worker.failure) |err| return err;
                throttled += worker.throttles;
                @memcpy(samples[25 * i ..][0..25], &worker.latencies);
            }
            std.mem.sort(u64, &samples, {}, std.sort.asc(u64));
            std.mem.sort(u64, &workers[3].latencies, {}, std.sort.asc(u64));
            std.debug.print("tenant_concurrent range={d} hot75={} clients=4 samples=100 ops_s={d} p50_ns={d} p95_ns={d} p99_ns={d} quiet_p95_ns={d} throttled={d}\n", .{ count, hot, samples.len * std.time.ns_per_s / @max(1, elapsed), samples[49], samples[94], samples[98], workers[3].latencies[23], throttled });
        }
    }
}

// Exercise the same conditional writes through a real three-voter group.
// A transfer between admission and release must preserve the lease.
// A second tenant must still be able to make progress.
const TenantQuorumCampaign = struct {
    pub const native_auth = true;
    pub const three_voters = true;
    pub const configureAuth = GrantCampaign.configureAuth;
    pub fn beforeRestart(_: *@This(), _: *fixture.Context) !void {}
    pub fn afterRestart(_: *@This(), ctx: *fixture.Context) !void {
        const hosted = @import("../../../hosted_self_fk_integration_test.zig");
        const quota = @import("../../execution/tenant_quota.zig").Lease;
        const second = try ctx.createDataVoter(10);
        var second_live = true;
        defer if (second_live) second.destroy(ctx.alloc);
        const third = try ctx.createDataVoter(11);
        var third_live = true;
        defer if (third_live) third.destroy(ctx.alloc);
        const peers = [2]*hosted.DataPeer{ second, third };
        var arena = std.heap.ArenaAllocator.init(ctx.alloc);
        defer arena.deinit();
        const a = arena.allocator();
        const schema = try std.json.parseFromSliceLeaky(Json, a,
            \\{"storage_mode":"document","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"enabled":{"type":"boolean"}}}}}}
        , .{});
        try Campaign.seed(ctx, "tenant_grants", schema, &.{.{ .key = "bootstrap", .value = try std.json.parseFromSliceLeaky(Json, a, "{\"enabled\":false}", .{}) }});
        const table_id = (try fixture.waitServingSchema(ctx, "tenant_grants", 0)).table_id;
        var snapshot = try ctx.metadata.server.svc.adminSnapshot();
        defer ctx.metadata.server.svc.freeAdminSnapshot(&snapshot);
        const group = for (snapshot.ranges) |r| {
            if (r.table_id == table_id) break r.group_id;
        } else return error.MissingGrantGroup;
        const leader = try hosted.awaitThreeVoters(ctx.io, ctx.data, peers, group);
        const m = ctx.metadata.server.owned_public_http_server orelse return error.MissingMetadataApi;
        const d = if (ctx.data.http_server) |*server| server else return error.MissingDataApi;
        const limit: local.common_config.TenantProfile.Quota = .{ .concurrent = 1, .lease_ms = 120000 };
        const original = try quota.reserve(a, m, table_id, limit, "alpha", .{});
        try hosted.transferOwnerLeadership(ctx.io, ctx.data, peers, group);
        const next = try hosted.awaitThreeVoters(ctx.io, ctx.data, peers, group);
        try std.testing.expect(leader != next);
        try std.testing.expectError(error.TenantOverloaded, quota.reserve(a, d, table_id, limit, "alpha", .{}));
        const other = try quota.reserve(a, d, table_id, limit, "beta", .{});
        try other.release();
        try original.release();
        const replacement = try quota.reserve(a, d, table_id, limit, "alpha", .{});
        try std.testing.expectError(error.TenantQuotaUnavailable, original.release());
        try replacement.release();

        // Race creation of a brand new ledger on independent API servers.
        // Hold the winner until both attempts have finished.
        const Attempt = struct {
            server: *@import("../../../http_server.zig").ApiHttpServer,
            lease: ?quota = null,
            failure: ?anyerror = null,
            fn run(self: *@This(), alloc: std.mem.Allocator, id: u64) std.Io.Cancelable!void {
                self.lease = quota.reserve(alloc, self.server, id, limit, "new", .{}) catch |err| {
                    self.failure = err;
                    return;
                };
            }
        };
        var ingress = [_]Attempt{ .{ .server = m }, .{ .server = d } };
        var data_arena = std.heap.ArenaAllocator.init(ctx.alloc);
        defer data_arena.deinit();
        var tasks: std.Io.Group = .init;
        defer tasks.cancel(ctx.io);
        try tasks.concurrent(ctx.io, Attempt.run, .{ &ingress[0], a, table_id });
        try tasks.concurrent(ctx.io, Attempt.run, .{ &ingress[1], data_arena.allocator(), table_id });
        try tasks.await(ctx.io);
        try std.testing.expect((ingress[0].lease != null) != (ingress[1].lease != null));
        for (ingress) |attempt| {
            if (attempt.lease) |held| {
                try held.release();
            } else try std.testing.expectEqual(error.TenantOverloaded, attempt.failure.?);
        }

        // Stop the current data leader without handing off first. Keep
        // the two remaining voters running through the election, and
        // exercise both reads and commits with the lost node still down.
        var stage: []const u8 = "reserve before stopping leader";
        errdefer std.debug.print("quota failover stage={s}\n", .{stage});
        const held = try quota.reserve(a, m, table_id, limit, "failover", .{});
        var lost = try hosted.awaitThreeVoters(ctx.io, ctx.data, peers, group);
        const primary = (ctx.data.data_raft.?.raftStatus(group) orelse return error.MissingGrantGroup).id;
        if (lost == primary) {
            try hosted.transferOwnerLeadership(ctx.io, ctx.data, peers, group);
            lost = try hosted.awaitThreeVoters(ctx.io, ctx.data, peers, group);
        }
        try std.testing.expect(lost != primary);
        const survivor = if ((second.server.data_raft.?.raftStatus(group) orelse return error.MissingGrantGroup).id == lost) blk: {
            second_live = false;
            second.destroy(ctx.alloc);
            break :blk third;
        } else blk: {
            try std.testing.expectEqual(lost, (third.server.data_raft.?.raftStatus(group) orelse return error.MissingGrantGroup).id);
            third_live = false;
            third.destroy(ctx.alloc);
            break :blk second;
        };
        const time = @import("antfly_platform").time;
        const deadline = time.monotonicNs() +| 30 * std.time.ns_per_s;
        while (time.monotonicNs() < deadline) {
            try ctx.io.sleep(.fromMilliseconds(25), .awake);
            const left = ctx.data.data_raft.?.raftStatus(group) orelse continue;
            const right = survivor.server.data_raft.?.raftStatus(group) orelse continue;
            const elected = left.soft.leader_id orelse continue;
            if (elected != lost and elected == right.soft.leader_id and
                left.applied_index >= left.hard.commit_index and right.applied_index >= left.hard.commit_index) break;
        } else return error.TenantLeaderRecoveryTimeout;
        // Election and route publication are separate. Each ingress must
        // see the held slot through its own linearizable read before we
        // ask the original API to release it. A successful duplicate
        // reservation is a failure at any point during recovery.
        for ([_]@TypeOf(m){ d, m }) |ingress_api| {
            stage = if (ingress_api == m) "metadata route recovery" else "data route recovery";
            while (time.monotonicNs() < deadline) {
                _ = quota.reserve(a, ingress_api, table_id, limit, "failover", .{ .deadline_ns = deadline }) catch |err| switch (err) {
                    error.TenantOverloaded => break,
                    error.NotLeader, error.LeaderUnavailable, error.GroupLeaderUnavailable, error.StorageReadTemporarilyUnavailable, error.StorageKernelOwnerUnavailable, error.ReadIndexTimeout, error.CatalogRoutingSnapshotTimeout => {
                        try ctx.io.sleep(.fromMilliseconds(50), .awake);
                        continue;
                    },
                    else => return err,
                };
                return error.DuplicateAdmission;
            } else return error.TenantRouteRecoveryTimeout;
        }
        stage = "release held slot";
        try held.release();
        stage = "replace slot";
        const recovered = try quota.reserve(a, d, table_id, limit, "failover", .{});
        stage = "release replacement";
        try recovered.release();
    }
};

test "mounted SQL original joins tenant reservations survive a three-voter leader transfer and leader loss" {
    try fixture.runWithState(TenantQuorumCampaign, .{});
}

const TenantRelationalCampaign = struct {
    pub const native_auth = true;
    pub const cold_catalog = true;
    pub const configureAuth = Campaign.configureAuth;
    config: *local.common_config.Config,
    base: Campaign = .{ .tenant_keys = true },
    grants_id: u64 = 0,

    pub fn nodeConfig(self: *@This()) *const local.common_config.Config {
        return self.config;
    }
    pub fn beforeRestart(self: *@This(), ctx: *fixture.Context) !void {
        var arena = std.heap.ArenaAllocator.init(ctx.alloc);
        defer arena.deinit();
        const a = arena.allocator();
        const grants = try std.json.parseFromSliceLeaky(Json, a,
            \\{"storage_mode":"document","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"enabled":{"type":"boolean"},"audience_id":{"type":"string"},"revision":{"type":"integer"}}}}}}
        , .{});
        const grant = try std.json.parseFromSliceLeaky(Json, a,
            \\{"enabled":true,"revision":1,"audience_id":"red"}
        , .{});
        try Campaign.seed(ctx, "tenant_grants", grants, &.{
            .{ .key = try GrantCampaign.grants.keyAlloc(a, "alpha", "basic:tenant-reader"), .value = grant },
        });
        self.grants_id = (try fixture.waitServingSchema(ctx, "tenant_grants", 0)).table_id;
        const schema = try std.json.parseFromSliceLeaky(Json, a,
            \\{"storage_mode":"relational","default_type":"row","relational_indexes":[{"name":"owner_label","keys":[{"column":"tenant_id"},{"column":"label"}]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"tenant_id":{"type":"keyword"},"label":{"type":"keyword"}},"required":["tenant_id","label"],"additionalProperties":false}}}}
        , .{});
        const rows = try std.json.parseFromSliceLeaky([]Row, a,
            \\[{"key":"t/YWxwaGE/YQ","value":{"tenant_id":"alpha","label":"same"}},{"key":"t/YmV0YQ/Yg","value":{"tenant_id":"beta","label":"same"}},{"key":"t/YWxwaGE/Yw","value":{"tenant_id":"alpha","label":"extra"}}]
        , .{});
        try Campaign.seed(ctx, "tenant_docs", schema, rows);
        try self.base.activatePolicy(ctx, a);
    }
    pub fn afterCatalogDrain(self: *@This()) !void {
        var table = self.base.approved.?;
        table.native_sql_writes = true;
        const a = std.testing.allocator;
        const raw = try std.json.Stringify.valueAlloc(a, .{ .enable_auth = true, .tenant_isolation = .{ .grants_table_id = self.grants_id, .tables = .{table} } }, .{});
        defer a.free(raw);
        const config = try local.common_config.Config.parseFromSlice(a, raw);
        self.config.deinit();
        self.config.* = config;
    }
    pub fn afterRestart(_: *@This(), ctx: *fixture.Context) !void {
        _ = try fixture.waitServingSchema(ctx, "tenant_grants", 0);
        _ = try fixture.waitServingSchema(ctx, "tenant_docs", 0);
        const auth = try fixture.basicAuthorization(ctx.alloc, "tenant-reader", "test-only-password");
        defer ctx.alloc.free(auth);
        var tenant = ctx.*;
        tenant.reader_headers = &.{.{ .name = "authorization", .value = auth }};
        try Campaign.expectPair(&tenant, "SELECT tenant_id,label FROM tenant_docs WHERE label='same'", "alpha", "same");
        try Campaign.expectPair(&tenant, "SELECT a.tenant_id,b.label FROM tenant_docs a JOIN tenant_docs b ON a.label=b.label WHERE a.label='same' AND b.label='same'", "alpha", "same");
        try Campaign.expectPair(&tenant, "SELECT tenant_id,label FROM tenant_docs WHERE label >= 'extra' ORDER BY label DESC LIMIT 1", "alpha", "same");
        var other = try query(&tenant, "SELECT tenant_id,label FROM tenant_docs WHERE tenant_id='beta' AND label='same'", false, &.{});
        defer other.deinit(ctx.alloc);
        try std.testing.expectEqual(200, other.status);
        var parsed = try std.json.parseFromSlice(wire.SQLResponse, ctx.alloc, other.body, .{});
        defer parsed.deinit();
        try std.testing.expectEqual(0, parsed.value.rows.len);
    }
};

test "mounted SQL original joins tenant scratch shares admission and releases its pages" {
    const Access = @import("../../execution/tenant_documents.zig").Access;
    var budget: local.sql_memory_budget = .{ .backing = std.testing.allocator, .limit = 64 << 10 };
    var region = std.heap.ArenaAllocator.init(budget.allocator());
    defer region.deinit();
    var access: Access = undefined;
    access.a = region.allocator();
    _ = try access.a.alloc(u8, 4096);
    const backing = access.scratchAllocator();
    const remaining = local.sql_memory_budget.headroom(backing).?;
    try std.testing.expect(remaining < budget.limit);
    {
        var scratch = std.heap.ArenaAllocator.init(backing);
        defer scratch.deinit();
        _ = try scratch.allocator().alloc(u8, 8192);
        try std.testing.expect(local.sql_memory_budget.headroom(backing).? < remaining);
        try std.testing.expectError(error.OutOfMemory, scratch.allocator().alloc(u8, remaining));
        try std.testing.expect(budget.allocationFailureIsLocal());
    }
    try std.testing.expectEqual(remaining, local.sql_memory_budget.headroom(backing).?);
}

test "mounted SQL original joins keep early tenant bindings live across later projections" {
    const http = @import("../../../http_server.zig");
    const Access = @import("../../execution/tenant_documents.zig").Access;
    const a = std.testing.allocator;
    var permission = try @import("../../../../usermgr/mod.zig").Permission.initOwned(a, .table, "second", .read);
    defer permission.deinit(a);
    var identity = (try http.cloneCatalogIdentity(a, .{ .username = @constCast("reader"), .permissions = (&permission)[0..1] })).?;
    defer identity.deinit(a);
    try http.projectCatalogIdentity(a, &identity, "first", "table:11111111111111111111111111111111");
    // Workers and index hydration retain copies of the first binding across
    // this second projection. Both arrays on the owner are replaced here.
    var first: Access = undefined;
    first.caller = &identity;
    const retained = first;
    const physical = "table:22222222222222222222222222222222";
    try http.projectCatalogIdentity(a, &identity, "second", physical);
    try std.testing.expectEqualStrings("second", retained.caller.logicalTableName(physical));
    try std.testing.expect(try http.tablePermissionCurrentlyAllowed(retained.caller.*, physical, .read));
    try std.testing.expect(!try http.tablePermissionCurrentlyAllowed(retained.caller.*, physical, .write));
}

test "mounted SQL original joins tenant relational index scopes both sides and keeps contradictory predicates" {
    var config = try local.common_config.Config.parseFromSlice(std.testing.allocator, "{\"enable_auth\":true}");
    defer config.deinit();
    try fixture.runWithState(TenantRelationalCampaign, .{ .config = &config });
}
