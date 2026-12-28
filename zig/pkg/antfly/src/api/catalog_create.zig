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

//! Ordinary table creation and coordinated initial foreign keys. The
//! ingress layer resolves the target and authenticates the principal.
//! Both protocols receive the same fully prepared catalog command.
const std = @import("std");
const local = @import("antfly_local_sources");
const catalog = local.system_catalog_domain;
const Context = local.api_operation.RequestContext;
const http = @import("http_server.zig");
const Server = http.ApiHttpServer;
const Identity = http.AuthenticatedIdentity;
const tables = @import("tables.zig");
const responses = @import("contextual_operations.zig");
const initial = @import("fk_initial_create_plan_builder.zig");

pub const Kind = enum { ordinary, initial_fk };

/// Called once before admission retries. An initial FK must reserve the
/// hidden child and parent support indexes together. Publishing parent CASes
/// during preparation would change the plan's own preconditions.
pub fn prepare(
    server: *Server,
    alloc: std.mem.Allocator,
    physical_name: []const u8,
    request: *tables.CreateTableRequest,
    context: Context,
) !Kind {
    if (request.storage) |settings| try settings.requireServerPrimaryAvailable();
    try @import("relational_witness_ddl.zig").validateArtifactNames(alloc, request.indexes_json orelse tables.default_indexes_json);
    const schema = tables.effectiveSchemaJson(request.schema_json);
    const has_fk = try @import("../metadata/fk_generation_publication.zig").schemaHasForeignKeys(alloc, schema);
    if (!has_fk) {
        const supported = try server.preparePartialWitnessSchema(alloc, physical_name, schema, "", context);
        if (request.schema_json) |old| alloc.free(old);
        request.schema_json = supported;
    }
    const supported_schema = tables.effectiveSchemaJson(request.schema_json);
    const indexes = tables.expandSchemaDerivedAlgebraicIndexesAlloc(alloc, physical_name, request.indexes_json orelse tables.default_indexes_json, supported_schema) catch return error.InvalidDerivedIndexes;
    if (request.indexes_json) |old| alloc.free(old);
    request.indexes_json = indexes;
    local.api_local_tables.validateLakeIndexCapacity(alloc, supported_schema, indexes) catch return error.LakeIndexCapacityExceeded;
    return if (has_fk) .initial_fk else .ordinary;
}

/// A null target is only used by direct stores without a system catalog.
/// Explicitly scoped requests must reach the catalog even on such a host.
pub fn submit(
    server: *Server,
    alloc: std.mem.Allocator,
    target: ?catalog.Target,
    physical_name: []const u8,
    request: tables.CreateTableRequest,
    identity: ?Identity,
    context: Context,
) !void {
    const scope = target orelse return server.source.createTable(alloc, physical_name, request);
    if (request.tablespace_name) |tablespace| if (identity) |value| {
        if (!http.permissionsAllow(value.permissions, .tablespace, tablespace, .read)) return error.Forbidden;
    };
    alloc.free(try submitScoped(server, alloc, scope, physical_name, request, context));
}

fn submitScoped(server: *Server, alloc: std.mem.Allocator, scope: catalog.Target, physical_name: []const u8, request: tables.CreateTableRequest, context: Context) ![]u8 {
    const body = try tables.encodeStoredCreateTableRequestAlloc(alloc, request);
    defer alloc.free(body);
    return server.source.systemCatalog(alloc, context, .{ .mutate = .{
        .mutation = .{ .action = .create, .kind = .table, .database = scope.database, .namespace = scope.namespace, .name = scope.table, .tablespace = request.tablespace_name },
        .create_table_json = body,
        .physical_name = physical_name,
    } });
}

/// Only the transaction that reserved this name can identify the table that
/// a failed restore may remove. Do not infer that identity from a later read.
pub fn reserveForRestore(server: *Server, physical_name: []const u8, request: tables.CreateTableRequest) !?@import("../metadata/topology_protocol.zig").CreateReceipt {
    const alloc = server.alloc;
    const target = (try catalog.restoreTarget(alloc, physical_name)) orelse
        return server.source.createTableWithReceipt(alloc, physical_name, request);
    defer target.deinit(alloc);
    if (request.storage) |settings| try settings.requireServerPrimaryAvailable();
    if (server.source.vtable.system_catalog == null)
        return server.source.createTableWithReceipt(alloc, physical_name, request);
    const expanded = try tables.expandSchemaDerivedAlgebraicIndexesAlloc(alloc, physical_name, request.indexes_json orelse tables.default_indexes_json, tables.effectiveSchemaJson(request.schema_json));
    defer alloc.free(expanded);
    var prepared = request;
    prepared.indexes_json = expanded;
    const bytes = try submitScoped(server, alloc, target.value, physical_name, prepared, .{});
    defer alloc.free(bytes);
    const result = std.json.parseFromSlice(catalog.MutationResult, alloc, bytes, .{ .ignore_unknown_fields = true }) catch return error.MetadataMutationOutcomeUnknown;
    defer result.deinit();
    const resource = result.value.resource orelse return error.MetadataMutationOutcomeUnknown;
    if (result.value.revision == 0 or resource.kind != .table or resource.id == 0 or
        !std.mem.eql(u8, resource.name, target.value.table) or !std.mem.eql(u8, resource.storage_name, physical_name))
        return error.MetadataMutationOutcomeUnknown;
    return .{ .table_id = resource.id, .fence = .{ .catalog = result.value.revision } };
}

pub fn rollbackRestoreReservation(server: *Server, physical_name: []const u8, creation: ?@import("../metadata/topology_protocol.zig").CreateReceipt) void {
    const committed = creation orelse return;
    var receipt = server.source.dropTableBound(server.alloc, committed.dropTarget(physical_name)) catch |err| {
        switch (err) {
            error.TableNotFound, error.TableGenerationChanged, error.TableDropBindingChanged => {},
            else => std.log.warn("restore reservation cleanup failed table_id={d} err={s}", .{ committed.table_id, @errorName(err) }),
        }
        return;
    };
    receipt.deinit(server.alloc);
}

pub const Stage = enum { prepare, begin };
pub const upgrade_message = "coordinated foreign-key publication requires a metadata cluster upgrade; no schema change was admitted";

pub const Problem = struct {
    kind: enum { json, not_admitted, not_applied } = .json,
    status: u16,
    message: []const u8,
};

/// Only a preparation failure or a proven refusal can authorize a new
/// attempt. Preserve the caller's existing DDL error mapping for other errors.
pub fn problem(stage: Stage, err: anyerror) ?Problem {
    switch (err) {
        error.Forbidden => return .{ .status = 403, .message = "initial foreign key publication requires admin permission on every affected parent" },
        error.CatalogAlreadyExists, error.TableAlreadyExists, error.GenerationPublicationChanged, error.CatalogGenerationChanged, error.TableGenerationChanged => return .{ .status = 409, .message = "table name or owner generation changed; refresh and retry" },
        error.MetadataCapabilityUnavailable, error.UnsupportedOperation => return .{ .status = 409, .message = "coordinated initial foreign key publication is unavailable on this deployment" },
        error.TableTopologyProtocolUpgradeRequired => return .{ .kind = .not_admitted, .status = 503, .message = upgrade_message },
        error.MetadataMutationNotApplied => return .{ .kind = .not_applied, .status = 503, .message = "Initial foreign key publication was superseded before application." },
        else => {},
    }
    if (stage != .prepare) return null;
    if (err == error.ForeignKeyParentSchemaPending)
        return .{ .status = 503, .message = "parent support-index schema migration is still settling; no child CREATE was admitted, retry after parent maintenance completes" };
    if (err == error.DeadlineExceeded)
        return .{ .status = 503, .message = "initial foreign-key preparation timed out; no child CREATE was admitted, retry after parent maintenance completes" };
    if (initial.transientPreparationRead(err))
        return .{ .kind = .not_admitted, .status = 503, .message = "Initial foreign key preparation is temporarily unavailable. No child CREATE was admitted." };
    return null;
}

const Replies = struct {
    pending: []u8,
    uncertain: []u8,

    fn init(a: std.mem.Allocator, id: [16]u8, catalog_id: u64, child_id: u64) !Replies {
        const pending = try encode(a, id, catalog_id, child_id, false);
        errdefer a.free(pending);
        return .{ .pending = pending, .uncertain = try encode(a, id, catalog_id, child_id, true) };
    }

    fn encode(a: std.mem.Allocator, id: [16]u8, catalog_id: u64, child_id: u64, uncertain: bool) ![]u8 {
        const id_hex = std.fmt.bytesToHex(id, .lower);
        var catalog_buf: [20]u8 = undefined;
        var child_buf: [20]u8 = undefined;
        const state: []const u8 = if (uncertain) "admission_unknown" else "pending";
        const message: []const u8 = if (uncertain)
            "Initial foreign key table admission is unresolved. Retain this publication ID, refresh table status, and do not replay CREATE."
        else
            "Initial foreign key table publication is running. Poll for the table; do not replay an uncertain submission.";
        return std.json.Stringify.valueAlloc(a, .{
            .code = "fk_initial_create_publication",
            .publication_id = id_hex[0..],
            .catalog_id = try std.fmt.bufPrint(&catalog_buf, "{d}", .{catalog_id}),
            .table_id = try std.fmt.bufPrint(&child_buf, "{d}", .{child_id}),
            .state = state,
            .message = message,
        }, .{});
    }

    fn take(self: Replies, a: std.mem.Allocator, accepted: Server.FkInitialCreateBegin) responses.OwnedResponse {
        const uncertain = accepted.state == .admission_unknown;
        a.free(if (uncertain) self.pending else self.uncertain);
        return responses.jsonWithStatus(publicationStatus(accepted), if (uncertain) self.uncertain else self.pending, false);
    }
};

pub fn publicationStatus(accepted: Server.FkInitialCreateBegin) u16 {
    return if (accepted.state == .admission_unknown) 409 else 202;
}

pub fn beginInitial(
    server: *Server,
    alloc: std.mem.Allocator,
    context: Context,
    identity: ?Identity,
    target: catalog.Target,
    request: tables.CreateTableRequest,
    stage: *Stage,
) !responses.OwnedResponse {
    stage.* = .prepare;
    if (server.source.vtable.system_catalog == null) return error.MetadataCapabilityUnavailable;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const plan = try initial.buildWithScratch(server, arena.allocator(), alloc, context, identity, target, request, null);
    // No allocation after begin may erase the recovery handle.
    const replies = try Replies.init(alloc, plan.id, plan.catalog_id, plan.child.table_id);
    errdefer {
        alloc.free(replies.pending);
        alloc.free(replies.uncertain);
    }
    stage.* = .begin;
    const accepted = try server.submitFkInitialCreatePlan(alloc, context, plan);
    return replies.take(alloc, accepted);
}

test "catalog creation keeps the same recovery handle for uncertain and accepted publication" {
    const a = std.testing.allocator;
    const id: [16]u8 = @splat(0x4c);
    const child = std.math.maxInt(u64);
    inline for (.{ .pending, .admission_unknown }) |state| {
        const replies = try Replies.init(a, id, 123, child);
        var response = replies.take(a, .{ .plan_id = id, .catalog_id = 123, .child_table_id = child, .state = state });
        defer response.deinit(a);
        try std.testing.expectEqual(@as(u16, if (state == .pending) 202 else 409), response.status);
        var parsed = try std.json.parseFromSlice(std.json.Value, a, response.body, .{});
        defer parsed.deinit();
        const result = parsed.value.object;
        try std.testing.expectEqualStrings(@tagName(state), result.get("state").?.string);
        try std.testing.expectEqualStrings("4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c", result.get("publication_id").?.string);
        try std.testing.expectEqualStrings("123", result.get("catalog_id").?.string);
        try std.testing.expectEqualStrings("18446744073709551615", result.get("table_id").?.string);
    }
    try std.testing.expect(problem(.begin, error.MetadataMutationOutcomeUnknown) == null);
    try std.testing.expect(problem(.begin, error.MetadataSnapshotUnavailable) == null);
    try std.testing.expectEqual(.not_admitted, problem(.prepare, error.MetadataSnapshotUnavailable).?.kind);
    try std.testing.expectEqual(.not_applied, problem(.begin, error.MetadataMutationNotApplied).?.kind);
}
