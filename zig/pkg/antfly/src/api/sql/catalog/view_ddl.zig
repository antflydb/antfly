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

//! Public SQL intent producer for the existing transactional catalog lane.
//! Definition lookup grants no source SELECT authority and never opens rows.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const sources = @import("antfly_local_sources");
const catalog = sources.sql_catalog;
const ast = sources.sql_ast;
const domain = sources.system_catalog_domain;
const definitions = sources.sql_view_definition;
const views = @import("../../../system_catalog/views.zig");
const http = @import("antfly_source_root").antfly_sources.http_server;
const operation = sources.api_operation;
const Path = @import("../../../pgwire/search_path.zig").Path;
const A = std.mem.Allocator;

const namespaceUsage = @import("catalog_auth.zig").namespaceUsage;

pub fn currentOwner(identity: ?http.AuthenticatedIdentity, auth_enabled: bool) !definitions.Owner {
    const actor = identity orelse return if (auth_enabled) error.Forbidden else .auth_disabled;
    if (actor.is_internal_service) return error.RowPolicyAuthenticationRequired;
    const manager = actor.live_user_manager orelse return error.RowPolicyAuthenticationRequired;
    var user = try manager.getUser(actor.username);
    defer user.deinit(manager.alloc);
    if (actor.user_instance_id) |instance| if (!std.mem.eql(u8, &instance, &user.instance_id)) return error.Forbidden;
    return .{ .user = .{ .name = actor.username, .instance_id = user.instance_id } };
}

const Loader = struct {
    server: *http.ApiHttpServer,
    identity: ?http.AuthenticatedIdentity,
    context: operation.RequestContext,
    database: []const u8,
    namespace: []const u8,
    revision: u64,
    path: ?*const Path,
    view_target: ?domain.Target = null,

    fn checkpoint(raw: *anyopaque) !void {
        const self: *Loader = @ptrCast(@alignCast(raw));
        try self.context.ensureActive();
    }
    fn resolve(raw: *anyopaque, a: A, name: ast.Name) !definitions.ResolvedSource {
        const self: *Loader = @ptrCast(@alignCast(raw));
        try self.context.ensureActive();
        var targets: [Path.max_namespaces]domain.Target = undefined;
        var count: usize = 0;
        if (name.namespace == null and name.database == null and self.path != null) {
            for (self.path.?.entries[0..self.path.?.len]) |*entry| {
                const target: domain.Target = .{ .database = self.database, .namespace = entry.slice(), .table = name.table };
                if (!try namespaceUsage(self.identity, a, target)) continue;
                targets[count] = target;
                count += 1;
            }
        } else {
            const target: domain.Target = .{ .database = name.database orelse self.database, .namespace = name.namespace orelse self.namespace, .table = name.table };
            if (!try namespaceUsage(self.identity, a, target)) return error.Forbidden;
            targets[0] = target;
            count = 1;
        }
        if (count == 0) return error.TableNotFound;
        const lookups = try a.alloc(domain.SqlSourceLookup, count);
        for (targets[0..count], lookups) |target, *output| output.* = .{ .name = target };
        const bytes = try self.server.source.systemCatalog(a, self.context, .{ .resolve_many = .{
            .sql_sources = lookups,
            .include_query_definitions = true,
            .expected_revision = self.revision,
        } });
        const snapshot = try record_reader.parseFromSliceLeaky(domain.ResolvedMany, a, bytes, .{ .allocate = .alloc_always });
        if (!snapshot.sql_sources_resolved or snapshot.sql_sources.len != count or snapshot.revision != self.revision) return error.CatalogGenerationChanged;
        const selected = for (snapshot.sql_sources) |source| {
            if (source) |value| break value;
        } else return error.TableNotFound;
        const scope: catalog.Table.Scope = .{
            .database = selected.target.database,
            .namespace = selected.target.namespace,
            .name = selected.target.table,
            .revision = snapshot.revision,
        };
        return switch (selected.value) {
            .table => |value| table: {
                const definition = value.binding.query_definition orelse return error.InvalidSqlBackendResponse;
                if (value.binding.table_id == 0 or definition.table_id != value.binding.table_id) return error.InvalidSqlBackendResponse;
                var table = try self.server.sql_schema_cache.resolve(self.server.sqlPlanCacheIo(), a, definition.schema_json, value.binding.table_id, value.binding.name);
                table.scope = scope;
                if (self.view_target) |target| {
                    table.required_indexes = try sources.schema_mod.sql_view_index_binding.capture(
                        a,
                        definition.schema_json,
                        definition.indexes_json,
                        scope.database,
                        scope.namespace,
                        target.database,
                        target.namespace,
                        target.table,
                    );
                }
                var digest: [32]u8 = undefined;
                std.crypto.hash.Blake3.hash(definition.schema_json, &digest, .{});
                break :table .{ .table = table, .schema_digest = digest };
            },
            .view => |resource| view: {
                const parsed = try views.Record.decode(a, resource.source_json);
                const record = parsed.value;
                if (record.id != resource.id) return error.InvalidSqlViewRecord;
                const columns = try a.alloc(catalog.Column, record.definition.columns.len);
                for (record.definition.columns, columns) |column, *output| output.* = column.asColumn();
                break :view .{
                    .kind = .view,
                    .schema_digest = record.attributes.epoch.digest,
                    .table = .{ .id = record.id, .physical_name = "", .schema_version = record.generation, .scope = scope, .columns = columns, .virtual_columns_override = &.{} },
                };
            },
        };
    }
};

pub fn preparePopulation(server: *http.ApiHttpServer, identity: ?http.AuthenticatedIdentity, context: operation.RequestContext, database: []const u8, namespace: []const u8, a: A, intent: ast.RelationPopulation, revision: u64, path: ?*const Path) !definitions.Owned {
    var loader: Loader = .{ .server = server, .identity = identity, .context = context, .database = database, .namespace = namespace, .revision = revision, .path = path };
    var admitted = identity;
    var adapter: @import("../execution/execution.zig").Adapter = .{ .server = server, .identity = &admitted, .context = context, .database = database, .namespace = namespace, .revision = revision };
    defer adapter.releaseExecutionOwners();
    var settings: ?sources.sql_setting_catalog.View = null;
    defer if (settings) |*value| value.deinit();
    if (identity != null) {
        const capture = adapter.settingCapture().?;
        settings = try sources.sql_setting_catalog.View.capture(a, capture.owner, capture.scope, capture.overlay);
        try settings.?.pinSqlUser(capture.sql_user);
    }
    return definitions.preparePopulation(a, .{ .ptr = &loader, .resolve = Loader.resolve, .checkpoint = Loader.checkpoint }, intent, .{ .routines = if (intent.materialized()) @import("../execution/routine_execution.zig").persistedResolver(&adapter) else null, .owner = try currentOwner(identity, server.cfg.auth_enabled), .settings = if (settings) |*value| value else null });
}

pub fn execute(server: *http.ApiHttpServer, identity: ?http.AuthenticatedIdentity, context: operation.RequestContext, database: []const u8, namespace: []const u8, allocators: catalog.DdlAllocators, ddl: ast.CatalogDdl, path: ?*const Path) !catalog.DdlOutcome {
    try context.ensureActive();
    if (!server.source.supports(.sql_views) or !server.source.supports(.query_definitions)) return error.UnsupportedSqlExecution;
    if (server.cfg.auth_enabled and identity == null) return error.Forbidden;
    var arena = std.heap.ArenaAllocator.init(allocators.scratch);
    defer arena.deinit();
    const a = arena.allocator();
    const target: domain.Target = .{ .database = ddl.name.database orelse database, .namespace = ddl.name.namespace orelse namespace, .table = ddl.name.table };
    try target.validate();
    const logical = try target.resourceNameAlloc(a);
    if (!try http.tablePermissionCurrentlyAllowed(identity, logical, .admin)) return error.Forbidden;
    if (ddl.new_name) |name| {
        var destination = target;
        destination.table = name;
        try destination.validate();
        const resource = try destination.resourceNameAlloc(a);
        if (!try http.tablePermissionCurrentlyAllowed(identity, resource, .admin)) return error.Forbidden;
    }
    const bytes = try server.source.systemCatalog(a, context, .{ .resolve_many = .{
        .sql_sources = &.{.{ .name = target }},
        .include_query_definitions = true,
    } });
    const snapshot = try record_reader.parseFromSliceLeaky(domain.ResolvedMany, a, bytes, .{ .allocate = .alloc_always });
    if (!snapshot.sql_sources_resolved or snapshot.sql_sources.len != 1) return error.UnsupportedSqlExecution;
    const existing = snapshot.sql_sources[0];
    var expected: ?views.Identity = null;
    if (existing) |source| {
        if (source.value != .view) return if (ddl.action == .create and !(if (ddl.view_definition) |intent| intent.replace else false)) error.CatalogAlreadyExists else error.SqlWrongObjectType;
        const parsed = try views.Record.decode(a, source.value.view.source_json);
        if (parsed.value.id != source.value.view.id) return error.InvalidSqlViewRecord;
        if (ddl.action != .create and ddl.materialized != (parsed.value.materialization != null)) return error.SqlWrongObjectType;
        if (parsed.value.materialization != null) try server.requireGenerationAuthority(http.storedDestinationPrincipal(identity), &.{logical}, true);
        expected = .{ .id = parsed.value.id, .generation = parsed.value.generation };
    }
    const change: views.Mutation = switch (ddl.action) {
        .create => create: {
            const intent = ddl.view_definition orelse return error.InvalidSqlSyntax;
            if (existing != null and !intent.replace) return error.CatalogAlreadyExists;
            var loader: Loader = .{ .server = server, .identity = identity, .context = context, .database = database, .namespace = namespace, .revision = snapshot.revision, .path = path, .view_target = if (ddl.materialized) null else target };
            const Adapter = @import("../execution/execution.zig").Adapter;
            var admitted = identity;
            var adapter: Adapter = .{ .server = server, .identity = &admitted, .context = context, .database = database, .namespace = namespace, .revision = snapshot.revision };
            defer adapter.releaseExecutionOwners();
            var settings: ?sources.sql_setting_catalog.View = null;
            defer if (settings) |*value| value.deinit();
            if (identity != null) {
                const capture = adapter.settingCapture().?;
                settings = try sources.sql_setting_catalog.View.capture(a, capture.owner, capture.scope, capture.overlay);
                try settings.?.pinSqlUser(capture.sql_user);
            }
            var definition = try definitions.prepareDdl(a, .{ .ptr = &loader, .resolve = Loader.resolve, .checkpoint = Loader.checkpoint }, ddl, .{ .routines = @import("../execution/routine_execution.zig").persistedResolver(&adapter), .owner = try currentOwner(identity, server.cfg.auth_enabled), .settings = if (settings) |*value| value else null });
            defer definition.deinit();
            // The command owner borrows definition until serialization below.
            // Its owned JSON survives the preparation's arena teardown.
            const encoded = try definition.value.encode(a);
            const retained = try record_reader.parseFromSliceLeaky(definitions.Definition, a, encoded, .{ .allocate = .alloc_always });
            break :create .{ .target = target, .operation = .{ .publish = .{ .definition = retained, .replace = intent.replace, .expected = expected } } };
        },
        .drop => drop: {
            if (existing == null) {
                if (ddl.conditional) return .{};
                return error.CatalogNotFound;
            }
            break :drop .{ .target = target, .operation = .{ .drop = .{ .expected = expected, .if_exists = ddl.conditional, .cascade = ddl.cascade, .materialized = ddl.materialized } } };
        },
        .rename => rename: {
            if (expected == null) {
                if (ddl.conditional) return .{};
                return error.CatalogNotFound;
            }
            break :rename .{ .target = target, .operation = .{ .rename = .{ .expected = expected.?, .name = ddl.new_name orelse return error.InvalidSqlSyntax } } };
        },
        else => return error.UnsupportedSqlShape,
    };
    var private = context;
    private.setting_admin = true;
    var reply = try @import("ordinary_catalog.zig").submitView(server, identity, private, allocators, .{ .expected_revision = snapshot.revision, .mutation = change });
    defer reply.deinit(allocators.result);
    if (reply.unknown) return .{ .mutation_outcome = null, .catalog_receipt = reply.takeReceipt() };
    return .{ .catalog_receipt = reply.takeReceipt() };
}
