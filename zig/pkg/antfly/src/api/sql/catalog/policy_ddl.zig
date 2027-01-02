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

//! Administrator SQL for durable policies. Disabled tables retain drafts;
//! metadata atomically enqueues successor epochs for enabled-table changes.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const ast = @import("antfly_local_sources").sql_ast;
const catalog = @import("antfly_local_sources").sql_catalog;
const scalar = @import("antfly_local_sources").sql_scalar;
const settings = @import("antfly_local_sources").sql_setting_catalog;
const policies = @import("antfly_local_sources").system_catalog_policies;
const domain = @import("antfly_local_sources").system_catalog_domain;
const server_mod = @import("antfly_source_root").antfly_sources.http_server;
const operation = @import("antfly_local_sources").api_operation;

const SettingLoader = struct {
    server: *server_mod.ApiHttpServer,
    context: operation.RequestContext,

    fn load(raw: *anyopaque, alloc: std.mem.Allocator, scope: settings.Scope) !settings.RawSnapshot {
        const self: *@This() = @ptrCast(@alignCast(raw));
        var context = self.context;
        context.setting_read_principal = scope.principal;
        const bytes = try self.server.source.systemCatalog(alloc, context, .{ .setting_snapshot = scope });
        defer alloc.free(bytes);
        const snapshot = try record_reader.parseFromSliceLeaky(settings.RawSnapshot, alloc, bytes, .{ .allocate = .alloc_always });
        return server_mod.authorizeSqlRoleDefaults(self.server, alloc, snapshot);
    }
};

fn bindPredicate(alloc: std.mem.Allocator, expression: *const ast.Scalar, table: catalog.Table, view: *const settings.View) !scalar.Program {
    const columns = try alloc.alloc(scalar.Column, table.columns.len);
    for (table.columns, columns) |column, *out| out.* = .{ .name = column.name, .type = column.type, .nullable = column.nullable, .element_type = column.element_type, .numeric_modifier = column.numeric_modifier };
    return scalar.bindExpectedWithSettings(alloc, expression, columns, &.{}, .boolean, .{}, view);
}

fn commandScope(command: @FieldType(ast.PolicyDdl, "command")) policies.CommandScope {
    return switch (command) {
        .all => .{ .select = true, .insert = true, .update = true, .delete = true },
        .select => .{ .select = true },
        .insert => .{ .insert = true },
        .update => .{ .update = true },
        .delete => .{ .delete = true },
    };
}

fn bindRoles(server: *server_mod.ApiHttpServer, context: operation.RequestContext, a: std.mem.Allocator, ddl: ast.PolicyDdl, revision: u64) ![]const []const u8 {
    if (!server.source.supports(.sql_authorization) or ddl.role_targets.len == 0) return ddl.roles;
    const graph = @import("antfly_local_sources").system_catalog_privileges;
    const authorization = @import("../../../system_catalog/authorization.zig");
    var names: std.ArrayList([]const u8) = .empty;
    for (ddl.role_targets) |target| if (target == .role) try names.append(a, target.role);
    var roles: []const ?authorization.Role = &.{};
    if (names.items.len != 0) {
        const request: authorization.Read = .{ .role_names = names.items, .expected_revision = revision };
        var private = context;
        private.setting_admin = true;
        const bytes = try server.source.systemCatalog(a, private, .{ .sql_authorization_read = request });
        const cut = try record_reader.parseFromSliceLeaky(authorization.Snapshot, a, bytes, .{ .allocate = .alloc_always });
        try cut.validate(a, request);
        roles = cut.roles;
    }
    var result: std.ArrayList([]const u8) = .empty;
    var seen: std.StringHashMapUnmanaged(void) = .empty;
    var role_index: usize = 0;
    for (ddl.role_targets) |target| {
        const role = switch (target) {
            .public => "PUBLIC",
            .role => |name| blk: {
                defer role_index += 1;
                if (roles[role_index]) |found| break :blk try graph.roleAlias(a, found);
                // Existing native users/Casbin roles keep their RLS semantics.
                // A quoted PUBLIC or reserved alias must never become PUBLIC
                // or an unauthenticated SQL-role claim through that fallback.
                if (std.mem.eql(u8, name, "PUBLIC") or graph.reservedRoleAlias(name)) return error.SqlRoleNotFound;
                break :blk name;
            },
        };
        if (!(try seen.getOrPut(a, role)).found_existing) try result.append(a, role);
    }
    return result.toOwnedSlice(a);
}

pub fn execute(server: *server_mod.ApiHttpServer, identity: ?server_mod.AuthenticatedIdentity, context: operation.RequestContext, database: []const u8, namespace: []const u8, alloc: std.mem.Allocator, ddl: ast.PolicyDdl) !catalog.DdlOutcome {
    return executeBound(server, identity, context, database, namespace, alloc, ddl, null);
}

const DdlGuard = @import("ddl_binding.zig").Guard;

pub fn definitionCut(server: *server_mod.ApiHttpServer, a: std.mem.Allocator, context: operation.RequestContext, request: domain.PolicyRead) !domain.State {
    var authorized = context;
    authorized.setting_admin = true;
    const bytes = server.source.systemCatalog(a, authorized, .{ .policy_definition_read = request }) catch |err| switch (err) {
        error.UnsupportedOperation => try server.source.systemCatalog(a, context, .snapshot),
        else => return err,
    };
    return request.select(try record_reader.parseFromSliceLeaky(domain.State, a, bytes, .{ .allocate = .alloc_always }));
}

fn findPolicy(state: domain.State, table_id: u64, name: []const u8) ?policies.Record {
    for (state.policies) |record| {
        if (record.table_id == table_id and std.ascii.eqlIgnoreCase(record.name, name)) return record;
    }
    return null;
}

pub fn policyIdentity(state: domain.State, table_id: u64, name: []const u8) DdlGuard.Policy {
    return if (findPolicy(state, table_id, name)) |p| .{ .id = p.id, .generation = p.generation } else .{ .id = 0, .generation = 0 };
}

pub fn executeBound(server: *server_mod.ApiHttpServer, identity: ?server_mod.AuthenticatedIdentity, context: operation.RequestContext, database: []const u8, namespace: []const u8, alloc: std.mem.Allocator, ddl: ast.PolicyDdl, bound: ?DdlGuard.Objects) !catalog.DdlOutcome {
    const expected_id = if (bound) |objects| (try objects.table(1, 0)).id else null;
    try context.ensureActive();
    const target: domain.Target = .{ .database = ddl.table.database orelse database, .namespace = ddl.table.namespace orelse namespace, .table = ddl.table.table };
    try target.validate();
    const logical = try target.resourceNameAlloc(alloc);
    defer alloc.free(logical);
    if (server.cfg.auth_enabled and identity == null) return error.Forbidden;
    if (ddl.tenant_key != null and (!server.cfg.auth_enabled or !server_mod.ApiHttpServer.tenantOperator(identity orelse return error.Forbidden))) return error.Forbidden;
    if (identity) |authenticated| if (!(try server_mod.tablePermissionCurrentlyAllowed(authenticated, logical, .admin))) return error.Forbidden;
    if (!server.source.supports(.query_definitions)) return error.UnsupportedSqlExecution;
    // Publication is a separate topology-fenced operation; never turn a
    // definition mutation into a serving-generation switch implicitly.
    if (ddl.action == .enable or ddl.action == .disable) {
        try server.beginRowPolicyPublication(alloc, context, target, ddl.action == .enable, expected_id);
        return .{ .mutation_outcome = .committed_pending };
    }

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const resolved_bytes = try server.source.systemCatalog(a, context, .{ .resolve_many = .{ .targets = &.{target}, .include_query_definitions = true, .include_source_epoch = context.bound_catalog_incarnation != null } });
    const resolved = try record_reader.parseFromSliceLeaky(domain.ResolvedMany, a, resolved_bytes, .{ .allocate = .alloc_always });
    try context.checkCatalogIncarnation(resolved.source_epoch);
    if (resolved.tables.len != 1) return error.InvalidSqlBackendResponse;
    if (expected_id) |id| if (id != (if (resolved.tables[0]) |t| t.table_id else 0)) return error.CatalogGenerationChanged;
    const physical = resolved.tables[0] orelse return error.TableNotFound;
    // Bracket the publication read with the two catalog revision checks.
    // A retried SET must never mistake a disabled draft for a serving key.
    const key_status: ?policies.PublicationStamp = if (ddl.tenant_key) |column| blk: {
        if (server.tenantProfile()) |profile| {
            if (physical.table_id == profile.grants_table_id) return error.Forbidden;
            for (profile.tables) |entry| if (entry.table_id == physical.table_id and
                (entry.shared_reference or !std.mem.eql(u8, entry.tenant_column, column))) return error.Forbidden;
        }
        var internal = context;
        internal.row_policy_install_authority = true;
        internal.setting_admin = true;
        const bytes = try server.source.systemCatalog(a, internal, .{ .policy_publication_status = physical.table_id });
        break :blk try record_reader.parseFromSliceLeaky(?policies.PublicationStamp, a, bytes, .{});
    } else null;
    const known = if (bound) |objects| objects.policy else null;
    const state = try definitionCut(server, a, context, .{ .table_id = physical.table_id, .name = ddl.name, .id = if (known) |p| if (p.id != 0) p.id else null else null });
    if (resolved.revision != state.revision) return error.CatalogGenerationChanged;
    const definition = physical.query_definition orelse return error.InvalidSqlBackendResponse;
    if (definition.table_id != physical.table_id) return error.InvalidSqlBackendResponse;
    var parsed_schema = try @import("antfly_local_sources").schema_mod.parseValidatedTableSchema(a, definition.schema_json);
    defer parsed_schema.deinit(a);
    const native = try @import("antfly_local_sources").schema_mod.deriveRuntimeTableSchema(a, parsed_schema);
    if (bound) |objects| if (objects.schema_version) |version| if (version != native.version) return error.CatalogGenerationChanged;
    if (native.storage_mode == .document and parsed_schema.sql_partition != null) return error.RowPolicyUnsupported;
    const layout = try @import("antfly_local_sources").storage_schema.serializeSchema(a, native);
    var schema_digest: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(layout, &schema_digest, .{});
    const table = try server.sql_schema_cache.resolve(server.sqlPlanCacheIo(), a, definition.schema_json, physical.table_id, physical.name);
    if (table.schema_version != native.version) return error.CatalogGenerationChanged;

    const prior = findPolicy(state, physical.table_id, ddl.name);
    if (prior) |record| if (record.tenant_writer_version != 0 and ddl.tenant_key == null) return error.RowPolicyUnsupported;
    if (bound) |objects| if (objects.policy) |expected| {
        if (expected.id != (if (prior) |p| p.id else 0) or expected.generation != (if (prior) |p| p.generation else 0)) return error.CatalogGenerationChanged;
    };
    // The command borrows compiled predicates and setting identities until
    // the authority has serialized/proposed it. Block-local deinit would
    // publish dangling instruction slices, hidden by some arena allocators.
    var predicate_settings: ?settings.View = null;
    defer if (predicate_settings) |*view| view.deinit();
    var using_program: ?scalar.Program = null;
    defer if (using_program) |*program| program.deinit();
    var check_program: ?scalar.Program = null;
    defer if (check_program) |*program| program.deinit();
    var change: policies.Command = switch (ddl.action) {
        .enable, .disable => unreachable,
        .drop => blk: {
            const record = prior orelse {
                if (ddl.if_exists) return .{};
                return error.CatalogNotFound;
            };
            break :blk .{ .expected_revision = state.revision, .change = .{ .drop = .{ .id = record.id, .generation = record.generation, .table_id = physical.table_id } } };
        },
        .create, .alter => blk: {
            if (ddl.action == .create and prior != null and ddl.tenant_key == null) return error.CatalogAlreadyExists;
            if (ddl.action == .alter and prior == null) return error.CatalogNotFound;
            if (prior) |record| if (record.schema_version != table.schema_version or !std.mem.eql(u8, &record.schema_digest, &schema_digest)) return error.RowPolicyCatalogChanged;
            const principal = if (identity) |authenticated| server_mod.transactionPrincipal(authenticated) orelse authenticated.username else "internal_admin";
            var loader: SettingLoader = .{ .server = server, .context = context };
            predicate_settings = try settings.View.capture(a, .{ .ptr = &loader, .load = SettingLoader.load }, .{ .principal = principal, .database = target.database }, &.{});
            const view = &predicate_settings.?;
            if (prior) |record| try record.validate(table, schema_digest, view);
            using_program = if (ddl.using) |expression| try bindPredicate(a, expression, table, view) else null;
            check_program = if (ddl.with_check) |expression| try bindPredicate(a, expression, table, view) else null;
            const commands = if (prior) |record| record.commands else commandScope(ddl.command);
            if (ddl.action == .alter) {
                if (ddl.using_specified and !commands.select and !commands.update and !commands.delete) return error.InvalidSqlSyntax;
                if (ddl.check_specified and !commands.insert and !commands.update) return error.InvalidSqlSyntax;
            }
            const record: policies.Record = .{
                .id = if (prior) |value| value.id else state.next_id,
                .generation = if (prior) |value| try std.math.add(u64, value.generation, 1) else 1,
                .table_id = physical.table_id,
                .schema_version = table.schema_version,
                .schema_digest = schema_digest,
                .name = ddl.name,
                .tenant_writer_version = if (ddl.for_migration) 1 else if (prior) |p| p.tenant_writer_version else 0,
                .commands = commands,
                .document_fields = if (native.storage_mode == .document) try policies.Record.bindDocumentFields(a, table.columns) else null,
                .roles = if (ddl.roles_specified) try bindRoles(server, context, a, ddl, state.revision) else if (prior) |value| value.roles else &.{"PUBLIC"},
                .permissive = if (prior) |value| value.permissive else ddl.permissive,
                .using = if (ddl.using_specified or ddl.action == .create) if (using_program) |program| .{ .instructions = program.instructions, .root = program.root } else null else prior.?.using,
                .with_check = if (ddl.check_specified or ddl.action == .create) if (check_program) |program| .{ .instructions = program.instructions, .root = program.root } else null else if (ddl.using_specified and prior.?.check_uses_using) if (using_program) |program| .{ .instructions = program.instructions, .root = program.root } else null else prior.?.with_check,
                .check_uses_using = if (ddl.action == .create) !ddl.check_specified and commands.update else if (ddl.check_specified) false else prior.?.check_uses_using,
            };
            try record.validate(table, schema_digest, view);
            if (ddl.tenant_key) |column| {
                const ordinal = for (table.columns, 0..) |field, i| {
                    if (field.type == .string and std.mem.eql(u8, field.name, column)) break i;
                } else return error.InvalidRowPolicyRecord;
                const document = table.storage_mode == .document;
                if (!record.isTenantBoundaryOn(ordinal, document, column)) return error.InvalidRowPolicyRecord;
                if (prior) |existing| {
                    if (!existing.isTenantBoundaryOn(ordinal, document, column)) return error.CatalogAlreadyExists;
                    if (key_status) |stamp| switch (stamp.phase) {
                        .active => if (record.tenant_writer_version == existing.tenant_writer_version) return .{},
                        .pending_install, .serving_install => {
                            if (record.tenant_writer_version != existing.tenant_writer_version) return error.RowPolicyCatalogChanged;
                            return .{ .mutation_outcome = .committed_pending };
                        },
                        .disabled => {},
                        else => return error.RowPolicyCatalogChanged,
                    };
                }
            }
            break :blk .{ .expected_revision = state.revision, .change = .{ .put = record } };
        },
    };
    change.expected_incarnation = context.bound_catalog_incarnation;
    if (bound) |objects| change.expected_schema_version = objects.schema_version;
    var internal_context = context;
    internal_context.setting_admin = true;
    if (ddl.tenant_key != null) {
        internal_context.row_policy_install_authority = true;
        change.enable_on_put = true;
        change.expected_schema_version = table.schema_version;
    }
    _ = try server.source.systemCatalog(a, internal_context, .{ .policy_definition_mutate = change });
    if (change.enable_on_put) return .{ .mutation_outcome = .committed_pending };
    for (state.policy_publications) |publication| if (publication.table_id == physical.table_id and publication.phase == .active)
        return .{ .mutation_outcome = .committed_pending };
    return .{};
}

test "SQL policy DDL writes a durable draft only and never publishes it" {
    const Fixture = struct {
        const schema_json =
            \\{"version":7,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
        ;
        mutation_calls: usize = 0,
        publication_calls: usize = 0,
        expected_enable: bool = true,

        fn status(_: *anyopaque) !@import("../../../metadata/api.zig").MetadataStatus {
            return .{ .metadata_group_id = 1, .metrics = .{} };
        }
        fn systemCatalog(ptr: *anyopaque, alloc: std.mem.Allocator, context: operation.RequestContext, call: @import("../../../system_catalog/server_call.zig").Call) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return switch (call) {
                .policy_definition_read => |r| blk: {
                    try std.testing.expect(context.setting_admin);
                    try std.testing.expectEqual(@as(u64, 17), r.table_id);
                    break :blk alloc.dupe(u8, "{\"revision\":7,\"next_id\":42}");
                },
                .resolve_many => |request| blk: {
                    try std.testing.expectEqual(@as(usize, 1), request.targets.len);
                    try std.testing.expectEqualStrings("accounts", request.targets[0].table);
                    break :blk std.json.Stringify.valueAlloc(alloc, domain.ResolvedMany{ .revision = 7, .tables = &.{.{ .table_id = 17, .name = "table:immutable-17", .query_definition = .{ .table_id = 17, .schema_json = schema_json, .read_schema_json = "", .indexes_json = "{}" } }} }, .{});
                },
                .setting_snapshot => |scope| std.json.Stringify.valueAlloc(alloc, settings.RawSnapshot{ .scope = scope, .epoch = 1, .definitions = &.{} }, .{}),
                .policy_definition_mutate => |command| blk: {
                    try std.testing.expect(context.setting_admin);
                    try std.testing.expectEqual(@as(u64, 7), command.expected_revision);
                    try std.testing.expect(command.change == .put);
                    try std.testing.expectEqual(@as(u64, 42), command.change.put.id);
                    try std.testing.expectEqual(@as(u64, 1), command.change.put.generation);
                    try std.testing.expectEqual(@as(u64, 17), command.change.put.table_id);
                    try std.testing.expect(command.change.put.commands.select);
                    try std.testing.expect(command.change.put.using != null);
                    // Inspect the borrowed bytes at the real consumer edge,
                    // not just the optional's presence after plan teardown.
                    var encoded: std.Io.Writer.Allocating = .init(alloc);
                    defer encoded.deinit();
                    var stream: std.json.Stringify = .{ .writer = &encoded.writer, .options = .{} };
                    try @import("antfly_local_sources").storage_db_relational_integrity_json.write(command, &stream);
                    try std.testing.expect(encoded.written().len > 0);
                    self.mutation_calls += 1;
                    break :blk alloc.dupe(u8, "{\"revision\":8}");
                },
                .policy_publication_begin => |begin| blk: {
                    try std.testing.expect(context.setting_admin);
                    try std.testing.expect(context.row_policy_install_authority);
                    try std.testing.expectEqual(@as(u64, 17), begin.table_id);
                    try std.testing.expectEqual(@as(u64, 7), begin.expected_revision);
                    try std.testing.expectEqual(self.expected_enable, begin.enable);
                    self.publication_calls += 1;
                    break :blk alloc.dupe(u8, "{\"revision\":8}");
                },
                else => error.UnexpectedCatalogCall,
            };
        }
    };

    const alloc = std.testing.allocator;
    var fixture: Fixture = .{};
    var server = server_mod.ApiHttpServer.init(alloc, .{}, .{ .ptr = &fixture, .vtable = &.{ .status = Fixture.status, .system_catalog = Fixture.systemCatalog, .supports_query_definitions = true } }, null, null);
    defer server.deinit();
    var create = try @import("antfly_local_sources").sql_compiler.compile(alloc, "CREATE POLICY visible ON accounts FOR SELECT USING (id > 0)", .{});
    defer create.deinit();
    _ = try execute(&server, null, .{}, "default", "public", alloc, create.statement.policy_ddl);
    try std.testing.expectEqual(@as(usize, 1), fixture.mutation_calls);

    var missing_drop = try @import("antfly_local_sources").sql_compiler.compile(alloc, "DROP POLICY IF EXISTS missing ON accounts", .{});
    defer missing_drop.deinit();
    _ = try execute(&server, null, .{}, "default", "public", alloc, missing_drop.statement.policy_ddl);
    try std.testing.expectEqual(@as(usize, 1), fixture.mutation_calls);

    var enable = try @import("antfly_local_sources").sql_compiler.compile(alloc, "ALTER TABLE accounts ENABLE ROW LEVEL SECURITY", .{});
    defer enable.deinit();
    try std.testing.expectEqual(@as(?catalog.MutationOutcome, .committed_pending), (try execute(&server, null, .{}, "default", "public", alloc, enable.statement.policy_ddl)).mutation_outcome);
    try std.testing.expectEqual(@as(usize, 1), fixture.publication_calls);
    try std.testing.expectEqual(@as(usize, 1), fixture.mutation_calls);

    fixture.expected_enable = false;
    var disable = try @import("antfly_local_sources").sql_compiler.compile(alloc, "ALTER TABLE accounts DISABLE ROW LEVEL SECURITY", .{});
    defer disable.deinit();
    try std.testing.expectEqual(@as(?catalog.MutationOutcome, .committed_pending), (try execute(&server, null, .{}, "default", "public", alloc, disable.statement.policy_ddl)).mutation_outcome);
    try std.testing.expectEqual(@as(usize, 2), fixture.publication_calls);
    try std.testing.expectEqual(@as(usize, 1), fixture.mutation_calls);

    // Missing authentication never becomes an implicit table administrator.
    server.cfg.auth_enabled = true;
    try std.testing.expectError(error.Forbidden, execute(&server, null, .{}, "default", "public", alloc, create.statement.policy_ddl));
    const read_only: server_mod.AuthenticatedIdentity = .{ .username = @constCast("reader") };
    try std.testing.expectError(error.Forbidden, execute(&server, read_only, .{}, "default", "public", alloc, enable.statement.policy_ddl));
    try std.testing.expectEqual(@as(usize, 1), fixture.mutation_calls);
    try std.testing.expectEqual(@as(usize, 2), fixture.publication_calls);
}
