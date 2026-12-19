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

//! Inspect a dedicated plain migration source. The SDK stages a single
//! permissive SELECT policy. With RLS active every mutation is default-deny.
//! Reject any other policy, including one that could hide a source row.
const std = @import("std");
const local = @import("antfly_local_sources");
const policies = local.system_catalog_policies;
const http = @import("../../http_server.zig");
const domain = local.system_catalog_domain;
const S = []const u8;

pub fn unconditional(p: ?policies.Predicate) bool {
    const value = p orelse return false;
    if (value.instructions.len != 1 or value.root != 0) return false;
    const op = value.instructions[0].operation;
    return op == .literal and op.literal == .bool and op.literal.bool;
}
fn exact(record: policies.Record) bool {
    return record.permissive and record.commands.select and !record.commands.insert and !record.commands.update and !record.commands.delete and
        std.mem.eql(u8, record.name, "antfly_migration_read_only") and record.roles.len == 1 and std.mem.eql(u8, record.roles[0], "PUBLIC") and unconditional(record.using);
}

pub fn inspect(a: std.mem.Allocator, server: *http.ApiHttpServer, who: http.AuthenticatedIdentity, request: local.api_operation.RequestContext, params: []const std.json.Value) !S {
    if (!http.ApiHttpServer.tenantOperator(who) or params.len != 2 or params[0] != .string) return error.Forbidden;
    const id = try std.fmt.parseInt(u64, params[0].string, 10);
    const table = try @import("tenant_policy.zig").identifier(params[1]);
    if (id == 0 or std.mem.eql(u8, table, "tenant_grants") or !try http.tablePermissionCurrentlyAllowed(who, table, .admin)) return error.Forbidden;
    if (server.tenantProfile()) |profile| {
        if (profile.grants_table_id == id) return error.Forbidden;
        for (profile.tables) |entry| if (entry.table_id == id) return error.Forbidden;
    }
    var ctx = request;
    ctx.setting_admin = true;
    ctx.setting_read_principal = who.username;
    const targets = [_]domain.Target{.{ .database = "default", .namespace = "public", .table = table }};
    const bytes = try server.source.systemCatalog(a, ctx, .{ .resolve_many = .{ .targets = &targets, .include_query_definitions = true } });
    const resolved = try std.json.parseFromSliceLeaky(domain.ResolvedMany, a, bytes, .{});
    if (resolved.tables.len != 1) return error.Forbidden;
    const binding = resolved.tables[0] orelse return error.Forbidden;
    if (binding.table_id != id or binding.native_service != null or binding.sql_persistence != null) return error.Forbidden;
    const definition = binding.query_definition orelse return error.Forbidden;
    const schema = try server.sql_schema_cache.resolve(server.sqlPlanCacheIo(), a, definition.schema_json, id, binding.name);
    if (schema.storage_mode != .document) return error.Forbidden;
    const state = try std.json.parseFromSliceLeaky(domain.State, a, try server.source.systemCatalog(a, ctx, .snapshot), .{});
    if (state.revision != resolved.revision) return error.CatalogGenerationChanged;
    var policy: ?policies.Record = null;
    for (state.policies) |record| {
        if (record.table_id != id) continue;
        if (policy != null or !exact(record)) return error.Forbidden;
        policy = record;
    }
    for (state.policy_publications) |pub_state| {
        if (pub_state.table_id != id) continue;
        const record = policy orelse return error.Forbidden;
        switch (pub_state.phase) {
            .pending_install, .serving_install => return "installing",
            .active => {},
            else => return error.Forbidden,
        }
        const serving = try server.source.systemCatalog(a, ctx, .{ .policy_snapshot = .{ .table_id = id, .principal = who.username, .database = "default" } });
        const snap = try std.json.parseFromSliceLeaky(policies.Snapshot, a, serving, .{});
        if (snap.table_id != id or snap.schema_version != schema.schema_version or snap.policy_generation != pub_state.generation or snap.catalog_epoch != pub_state.catalog_epoch or
            snap.records.len != 1 or snap.records[0].id != record.id or snap.records[0].generation != record.generation or !exact(snap.records[0])) return error.Forbidden;
        return "fenced";
    }
    return if (policy == null) "unprotected" else "staged";
}
