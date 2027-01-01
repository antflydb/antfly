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
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const catalog = local.system_catalog_domain;
const Context = local.api_operation.RequestContext;
const http = @import("antfly_source_root").antfly_sources.http_server;
const Server = http.ApiHttpServer;
const Identity = http.AuthenticatedIdentity;
const tables = @import("tables.zig");
const responses = @import("contextual_operations.zig");
const initial = @import("fk_initial_create_plan_builder.zig");
const publication = @import("../metadata/fk_generation_publication.zig");
const authority = @import("../metadata/authority.zig");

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
    const result = submitScoped(server, alloc, scope, physical_name, request, context) catch |err| {
        // Both ingresses mint a fresh physical name once per create. Only
        // this attempt can have published that binding. Never replay a DDL
        // whose reply was lost, even if the observation fails or finds null.
        if (err == error.MetadataMutationOutcomeUnknown or err == error.UnexpectedHttpStatus or
            err == error.MetadataProposalApplyTimeout or
            (authority.isRetryableError(err) and !authority.isMutationNotAdmittedError(err)))
        {
            if (observeCreatedBinding(server.source, alloc, server.hotStandbyMutationPolicy(), context, scope, physical_name, null)) return;
            return error.MetadataMutationOutcomeUnknown;
        }
        return err;
    };
    alloc.free(result);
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
    const result = record_reader.parseFromSlice(catalog.MutationResult, alloc, bytes, .{ .ignore_unknown_fields = true }) catch return error.MetadataMutationOutcomeUnknown;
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

/// Admission is identified by the exact plan, even when the child is
/// still hidden. Decode only the proof, without rebuilding the schema or
/// retaining a second copy of every parent and shard receipt.
const InitialAdmission = struct {
    plan: struct { id: [16]u8, catalog_id: u64, child: struct { table_id: u64 } },
    plan_digest: publication.Digest,
    revision: u64,
    phase: publication.InitialPhase,
};

pub fn matchesInitialAdmission(a: std.mem.Allocator, bytes: []const u8, expected: Server.FkInitialCreateBegin, digest: publication.Digest) bool {
    if (bytes.len > publication.max_bytes) return false;
    const parsed = record_reader.parseFromSlice(InitialAdmission, a, bytes, .{ .ignore_unknown_fields = true }) catch return false;
    defer parsed.deinit();
    const proof = parsed.value;
    return proof.revision != 0 and proof.phase != .canceling and proof.phase != .canceled and
        proof.plan.catalog_id == expected.catalog_id and proof.plan.child.table_id == expected.child_table_id and
        std.mem.eql(u8, &proof.plan.id, &expected.plan_id) and std.mem.eql(u8, &proof.plan_digest, &digest);
}

/// Reconciliation is read-only and shares the original request's budget.
fn observationContext(policy: http.HotStandbyMutationPolicySnapshot, request: Context) ?Context {
    // In whole-instance HA the local binding and durable replication outbox
    // commit together, before the required standby acknowledges the record.
    // Even an exact physical name or FK reservation cannot prove that ack.
    if (policy.catalog_create_enabled) return null;
    var read = request.platformDeadline() catch return null;
    read.deadline_ns = @min(read.deadline_ns orelse std.math.maxInt(u64), @import("antfly_platform").time.monotonicNs() +| std.time.ns_per_s);
    read.deadline_io = null;
    read.sql_completion_submission = null;
    read.ensureActive() catch return null;
    return read;
}

/// For server-generated per-attempt physical names only. This proves the
/// create was published, never the receipt needed to roll back a restore.
pub fn observeCreatedBinding(source: anytype, a: std.mem.Allocator, policy: http.HotStandbyMutationPolicySnapshot, request: Context, target: catalog.Target, physical_name: []const u8, service: ?catalog.ServiceOwner) bool {
    const read = observationContext(policy, request) orelse return false;
    const bytes = source.systemCatalog(a, read, .{ .resolve = target }) catch return false;
    defer a.free(bytes);
    const parsed = record_reader.parseFromSlice(?catalog.ResolvedTable, a, bytes, .{ .ignore_unknown_fields = true }) catch return false;
    defer parsed.deinit();
    read.ensureActive() catch return false;
    const bound = parsed.value orelse return false;
    return bound.table_id != 0 and bound.native_service == service and std.mem.eql(u8, bound.name, physical_name);
}

/// A lost BEGIN response permits one consistent observation, never a new
/// reservation. The caller already owns both public response buffers.
pub fn observeInitialAdmission(source: anytype, a: std.mem.Allocator, policy: http.HotStandbyMutationPolicySnapshot, request: Context, expected: Server.FkInitialCreateBegin, digest: publication.Digest) Server.FkInitialCreateBegin {
    var unknown = expected;
    unknown.state = .admission_unknown;
    const read = observationContext(policy, request) orelse return unknown;
    const bytes = source.systemCatalog(a, read, .{ .fk_initial_create_status = expected.child_table_id }) catch return unknown;
    defer a.free(bytes);
    read.ensureActive() catch return unknown;
    return if (matchesInitialAdmission(a, bytes, expected, digest)) expected else unknown;
}

test "catalog creation observes only the exact scoped physical binding after a lost response" {
    const scoped: catalog.Target = .{ .database = "app", .namespace = "media", .table = "docs" };
    const physical = "table:0123456789abcdef0123456789abcdef";
    const Source = struct {
        reads: usize = 0,
        answer: ?catalog.ResolvedTable = .{ .table_id = 27, .name = physical },
        failure: ?anyerror = null,

        pub fn systemCatalog(self: *@This(), a: std.mem.Allocator, context: Context, call: @import("../system_catalog/server_call.zig").Call) ![]u8 {
            self.reads += 1;
            try std.testing.expect(call == .resolve);
            try std.testing.expectEqualDeep(scoped, call.resolve);
            try std.testing.expect(context.deadline_ns != null and context.sql_completion_submission == null);
            if (self.failure) |err| return err;
            return std.json.Stringify.valueAlloc(a, self.answer, .{});
        }
    };
    const a = std.testing.allocator;
    var submitted = true;
    const context: Context = .{ .sql_completion_submission = &submitted };
    var source: Source = .{};
    const synchronous: http.HotStandbyMutationPolicySnapshot = .{
        .failover_safe_mutations_only = true,
        .catalog_create_enabled = true,
        .remote_apply_mutations_enabled = true,
    };
    try std.testing.expect(!observeCreatedBinding(&source, a, synchronous, context, scoped, physical, null));
    try std.testing.expectEqual(@as(usize, 0), source.reads);
    try std.testing.expect(observeCreatedBinding(&source, a, .{}, context, scoped, physical, null));
    try std.testing.expect(!observeCreatedBinding(&source, a, .{}, context, scoped, "table:replacement", null));
    try std.testing.expect(!observeCreatedBinding(&source, a, .{}, context, scoped, physical, .memory));
    source.answer.?.table_id = 0;
    try std.testing.expect(!observeCreatedBinding(&source, a, .{}, context, scoped, physical, null));
    source.answer = null;
    try std.testing.expect(!observeCreatedBinding(&source, a, .{}, context, scoped, physical, null));
    source.failure = error.MetadataLinearizableReadTimeout;
    try std.testing.expect(!observeCreatedBinding(&source, a, .{}, context, scoped, physical, null));
    try std.testing.expect(!observeCreatedBinding(&source, a, .{}, .{ .deadline_ns = 1 }, scoped, physical, null));
    try std.testing.expectEqual(@as(usize, 6), source.reads);
}

test "catalog creation observes only the exact initial FK reservation after a lost response" {
    const Source = struct {
        reads: usize = 0,
        failure: ?anyerror = null,
        proof: InitialAdmission,

        pub fn systemCatalog(self: *@This(), a: std.mem.Allocator, context: Context, call: @import("../system_catalog/server_call.zig").Call) ![]u8 {
            self.reads += 1;
            try std.testing.expect(context.fk_generation_publication_authority and context.deadline_ns != null);
            try std.testing.expect(context.sql_completion_submission == null);
            try std.testing.expect(call == .fk_initial_create_status and call.fk_initial_create_status == 27);
            if (self.failure) |err| return err;
            return std.json.Stringify.valueAlloc(a, self.proof, .{});
        }
    };
    const a = std.testing.allocator;
    const expected: Server.FkInitialCreateBegin = .{ .plan_id = @splat(5), .catalog_id = 3, .child_table_id = 27, .state = .pending };
    const digest: publication.Digest = @splat(8);
    const proof: InitialAdmission = .{
        .plan = .{ .id = expected.plan_id, .catalog_id = 3, .child = .{ .table_id = 27 } },
        .plan_digest = digest,
        .revision = 1,
        .phase = .provisioning_child,
    };
    var submitted = true;
    const context: Context = .{ .fk_generation_publication_authority = true, .sql_completion_submission = &submitted };
    var source: Source = .{ .proof = proof };
    try std.testing.expectEqualDeep(expected, observeInitialAdmission(&source, a, .{}, context, expected, digest));
    var unknown = expected;
    unknown.state = .admission_unknown;
    try std.testing.expectEqualDeep(unknown, observeInitialAdmission(&source, a, .{ .catalog_create_enabled = true }, context, expected, digest));
    try std.testing.expectEqual(@as(usize, 1), source.reads);
    for (0..6) |index| {
        source.proof = proof;
        switch (index) {
            0 => source.proof.plan.id[0] ^= 1,
            1 => source.proof.plan.catalog_id += 1,
            2 => source.proof.plan.child.table_id += 1,
            3 => source.proof.plan_digest[0] ^= 1,
            4 => source.proof.phase = .canceled,
            5 => source.proof.revision = 0,
            else => unreachable,
        }
        try std.testing.expectEqualDeep(unknown, observeInitialAdmission(&source, a, .{}, context, expected, digest));
    }
    source.proof = proof;
    source.failure = error.GenerationPublicationNotFound;
    try std.testing.expectEqualDeep(unknown, observeInitialAdmission(&source, a, .{}, context, expected, digest));
    try std.testing.expectEqualDeep(unknown, observeInitialAdmission(&source, a, .{}, .{ .deadline_ns = 0 }, expected, digest));
    try std.testing.expectEqual(@as(usize, 8), source.reads);
    try std.testing.expect(submitted);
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
