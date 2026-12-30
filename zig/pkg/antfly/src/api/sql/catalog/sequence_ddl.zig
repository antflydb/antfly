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

//! SQL admission to the existing catalog transaction/outcome lane. No table
//! records are manufactured and an uncertain mutation is never re-proposed.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const sources = @import("antfly_local_sources");
const ast = sources.sql_ast;
const catalog = sources.sql_catalog;
const domain = sources.system_catalog_domain;
const seq = @import("../../../system_catalog/sequence_catalog.zig");
const http = @import("../../http_server.zig");
const Path = @import("../../../pgwire/search_path.zig").Path;
const A = std.mem.Allocator;
const Context = sources.api_operation.RequestContext;
const recovery = @import("../recovery/catalog_recovery.zig");
const authorize = @import("catalog_auth.zig").authorizeTarget;

fn snapshot(server: *http.ApiHttpServer, a: A, context: Context, request: seq.SnapshotRequest) !seq.Snapshot {
    try context.ensureActive();
    if (context.sql_sequence_decoder_ready) |ready| ready.* = false;
    const bytes = server.source.systemCatalog(a, context, .{ .sql_sequence_snapshot = request }) catch |err| switch (err) {
        error.ConcurrencyUnavailable => return error.SqlStatementReadUnavailable,
        else => return err,
    };
    const result = record_reader.parseFromSliceLeaky(seq.Snapshot, a, bytes, .{ .allocate = .alloc_always }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidSqlBackendResponse,
    };
    try result.validate(request);
    return result;
}

// Discovery can exhaust executor capacity before delivering this decoder
// check. Keep the retry before nonce creation. Never retry the sequence
// mutation here, or reinterpret an ambiguous preparation as non-admission.
fn prepareDecoder(server: *http.ApiHttpServer, a: A, context: Context) !void {
    const ddl_read = @import("ddl_read.zig");
    var retries: usize = 0;
    while (true) {
        try context.ensureActive();
        const prepared = server.source.systemCatalog(a, context, .sql_sequence_prepare) catch |err| switch (err) {
            error.ConcurrencyUnavailable => {
                try context.ensureActive();
                if (retries == 2) return error.SqlStatementReadUnavailable;
                if (try context.remainingTimeoutMs()) |ms| {
                    if (ms <= ddl_read.pause_ms) return error.SqlStatementReadUnavailable;
                }
                retries += 1;
                try ddl_read.pause(server, context);
                continue;
            },
            else => return err,
        };
        a.free(prepared);
        return;
    }
}

fn integerType(intent: ast.SequenceOptions) !?seq.sequence.Integer {
    const name = intent.data_type orelse return null;
    // Named/custom-type resolution must use the future type catalog, never
    // guess an integer layout from a user schema's spelling.
    if (name.database != null or (name.namespace != null and !std.mem.eql(u8, name.namespace.?, "pg_catalog"))) return error.UnsupportedSqlExecution;
    if (std.mem.eql(u8, name.table, "int2")) return .int16;
    if (std.mem.eql(u8, name.table, "int4")) return .int32;
    if (std.mem.eql(u8, name.table, "int8")) return .int64;
    if (name.namespace == null and !intent.data_type_quoted) {
        if (std.mem.eql(u8, name.table, "smallint")) return .int16;
        if (std.mem.eql(u8, name.table, "integer") or std.mem.eql(u8, name.table, "int")) return .int32;
        if (std.mem.eql(u8, name.table, "bigint")) return .int64;
    }
    for ([_][]const u8{ "smallint", "integer", "int", "bigint" }) |alias|
        if (std.mem.eql(u8, name.table, alias)) return error.SqlTypeNotFound;
    for ([_][]const u8{ "text", "bool", "numeric", "uuid", "jsonb", "float4", "float8" }) |known|
        if (std.mem.eql(u8, name.table, known)) return error.InvalidSequenceDefinition;
    return error.UnsupportedSqlExecution;
}

fn validateOptions(creating: bool, entry: seq.Snapshot.Entry, options: seq.sequence.Options) !void {
    if (creating) {
        _ = try seq.sequence.Record.create(options);
    } else {
        const prior: seq.sequence.Record = .{ .definition = try entry.value.sequence.definition(), .state = entry.counter orelse return error.InvalidSqlBackendResponse };
        _ = try prior.alter(options);
    }
}

fn selected(cut: seq.Snapshot, creating: bool, path_lookup: bool, conditional: bool) !?seq.Snapshot.Entry {
    for (cut.entries) |entry| switch (entry.value) {
        .missing_database => return error.DatabaseNotFound,
        .missing_namespace => if (!path_lookup) {
            if (!creating and conditional) return null;
            return error.NamespaceNotFound;
        },
        .absent => if (creating) return entry,
        .sequence, .other => return entry,
    };
    if (creating) return error.NamespaceNotFound;
    return null;
}

fn knownObject(entry: seq.Snapshot.Entry, creating: bool, conditional: bool) !bool {
    if (creating) {
        if (entry.value != .absent) {
            if (conditional) return true;
            return error.CatalogAlreadyExists;
        }
    } else if (entry.value == .other) return error.SqlWrongObjectType;
    return false;
}

pub fn execute(server: *http.ApiHttpServer, identity: ?http.AuthenticatedIdentity, context: Context, database: []const u8, namespace: []const u8, allocators: catalog.DdlAllocators, ddl: ast.CatalogDdl, path: ?*const Path) !catalog.DdlOutcome {
    try context.ensureActive();
    // Only native metadata owners with portable allocator-state restoration
    // and exact public outcome recovery advertise this capability.
    if (!server.source.supports(.sql_sequences) or !server.source.supports(.query_definitions)) return error.UnsupportedSqlExecution;
    if (ddl.kind != .sequence or (ddl.action != .create and ddl.action != .drop and ddl.action != .alter_sequence and ddl.action != .rename) or ddl.sequence_targets.len > 1) return error.UnsupportedSqlExecution;
    if (server.cfg.auth_enabled and identity == null) return error.Forbidden;
    var arena = std.heap.ArenaAllocator.init(allocators.scratch);
    defer arena.deinit();
    const a = arena.allocator();
    const creating = ddl.action == .create;
    const path_lookup = ddl.name.database == null and ddl.name.namespace == null and path != null;
    const count: usize = if (path_lookup) path.?.len else 1;
    if (count > Path.max_namespaces) return error.InvalidParameter;
    var targets: [Path.max_namespaces]domain.Target = undefined;
    var used: usize = 0;
    for (0..count) |n| {
        const target: domain.Target = .{ .database = ddl.name.database orelse database, .namespace = if (path_lookup) path.?.entries[n].slice() else ddl.name.namespace orelse namespace, .table = ddl.name.table };
        try target.validate();
        if (!path_lookup) try authorize(server, identity, a, target) else if (!try @import("catalog_auth.zig").namespaceUsage(identity, a, target)) continue;
        targets[used] = target;
        used += 1;
    }
    if (used == 0) {
        if (!creating and ddl.conditional) return .{};
        return if (creating) error.NamespaceNotFound else error.SequenceNotFound;
    }
    var private = context;
    private.setting_admin = true;
    var decoder_ready = false;
    private.sql_sequence_decoder_ready = &decoder_ready;
    var cut = try snapshot(server, a, private, .{ .targets = targets[0..used], .include_counters = ddl.action == .alter_sequence });
    var entry = (try selected(cut, creating, path_lookup, ddl.conditional)) orelse {
        if (ddl.conditional) return .{};
        return error.SequenceNotFound;
    };
    try authorize(server, identity, a, entry.target);
    if (try knownObject(entry, creating, ddl.conditional)) return .{};
    if (entry.value == .sequence and entry.value.sequence.internal_identity) {
        if (ddl.action == .drop) return error.SqlDependentObjectsExist;
        if (ddl.action == .alter_sequence and ddl.sequence_options != null and ddl.sequence_options.?.owned_by != .unchanged) return error.SqlIdentitySequenceOwnership;
    }
    const expected: ?seq.Identity = if (entry.value == .sequence) .{ .id = entry.value.sequence.id, .generation = entry.value.sequence.generation } else null;
    var options: seq.sequence.Options = .{};
    var guard: ?domain.RelationMutationGuard = null;
    if (creating or ddl.action == .alter_sequence) {
        const intent = ddl.sequence_options orelse return error.InvalidSqlSyntax;
        var unowned = intent;
        unowned.owned_by = .unchanged;
        options = try unowned.bind(.{ .integer = try integerType(intent) });
        // Parameter errors precede owner-name resolution, with the complete
        // counter/definition cut pinned for ALTER; commit still revalidates it.
        try validateOptions(creating, entry, options);
        if (intent.owned_by == .column) {
            const owner = intent.owned_by.column;
            const target: domain.Target = .{ .database = owner.table.database orelse database, .namespace = owner.table.namespace orelse namespace, .table = owner.table.table };
            try target.validate();
            if (owner.table.database != null or owner.table.namespace != null or path == null) try authorize(server, identity, a, target);
            const captured = (try @import("catalog.zig").captureTableAdmission(server, identity, context, a, target, owner.table.database != null or owner.table.namespace != null, path)) orelse return error.TableNotFound;
            try authorize(server, identity, a, .{ .database = captured.guard.target.database, .namespace = captured.guard.target.namespace, .table = captured.guard.logical_table });
            const fresh = try snapshot(server, a, private, .{ .targets = &.{entry.target}, .include_counters = ddl.action == .alter_sequence, .owner = .{ .guard = captured.guard, .column = owner.column } });
            const next = fresh.entries[0];
            if (!std.meta.eql(cut.incarnation, fresh.incarnation) or entry.namespace_id != next.namespace_id) return error.CatalogGenerationChanged;
            if (!creating and (next.value != .sequence or next.value.sequence.id != expected.?.id or next.value.sequence.generation != expected.?.generation)) return error.CatalogGenerationChanged;
            if (try knownObject(next, creating, ddl.conditional)) return .{};
            const bound = fresh.owner orelse return error.UndefinedColumn;
            if (bound.namespace_id != next.namespace_id or !std.mem.eql(u8, captured.guard.target.database, entry.target.database) or !std.mem.eql(u8, captured.guard.target.namespace, entry.target.namespace)) return error.SqlSequenceOwnershipScope;
            options = try intent.bind(.{ .integer = try integerType(intent), .owner = bound.column });
            guard = captured.guard;
            cut = fresh;
            entry = next;
            try validateOptions(creating, entry, options);
        } else options.owned_by = if (intent.owned_by == .none) .none else .unchanged;
    }
    if (ddl.new_name) |name| {
        var destination = entry.target;
        destination.table = name;
        try destination.validate();
        try authorize(server, identity, a, destination);
    }
    try context.ensureActive();
    try authorize(server, identity, a, entry.target);
    if (guard) |owner| try authorize(server, identity, a, .{ .database = owner.target.database, .namespace = owner.target.namespace, .table = owner.logical_table });
    const io = server.sharedApiIo() orelse return error.UnsupportedSqlExecution;
    // Only the fully validated, authorized mutating request may activate the
    // decoder. Read-only name binding and conditional no-ops stay read-only.
    private.sql_sequence_decoder_ready = null;
    // The snapshot only attests to the ordinary decoder. Fenced commands
    // need a higher floor. Older owners omit the hint altogether.
    if (!decoder_ready or context.sql_command_fence != null) try prepareDecoder(server, a, private);
    try context.ensureActive();
    var nonce: [16]u8 = undefined;
    try io.randomSecure(&nonce);
    const request: seq.Mutation = .{
        .admission = .{ .nonce = nonce, .head = cut.head, .command_fence = if (context.sql_command_fence) |fence| fence.* else null },
        .target = entry.target,
        .namespace_id = entry.namespace_id orelse return error.InvalidSqlBackendResponse,
        .incarnation = cut.incarnation,
        .owner_guard = guard,
        .operation = switch (ddl.action) {
            .create => .{ .create = .{ .options = options, .if_not_exists = ddl.conditional } },
            .alter_sequence => .{ .alter = .{ .expected = expected.?, .options = options } },
            .rename => .{ .rename = .{ .expected = expected.?, .name = ddl.new_name orelse return error.InvalidSqlSyntax } },
            .drop => .{ .drop = .{ .expected = expected, .if_exists = ddl.conditional, .cascade = ddl.cascade } },
            else => unreachable,
        },
    };
    try request.validate();
    try context.ensureActive();
    // Own every recovery string before entering a possibly committed call.
    // Neither completing the receipt nor returning unknown allocates afterward.
    var receipt = try recovery.newReceipt(allocators.result, a, request, cut.revision);
    errdefer receipt.deinit(allocators.result);
    try context.ensureActive();
    if (ddl.action == .drop and ddl.cascade and entry.value == .sequence)
        if (try beginRetirementIfNeeded(server, identity, context, allocators, request, cut.revision, receipt)) |outcome| return outcome;
    const bytes = server.source.systemCatalog(a, private, .{ .sql_sequence_mutate = request }) catch |err| switch (err) {
        error.MetadataMutationNotApplied => return err,
        else => null,
    };
    // A successful transport may still carry an exact known rejection. For
    // an ambiguous outcome, observe the same nonce once within the request
    // budget. The receipt identifies that operation even after a lost reply.
    var outcome = if (bytes) |value| recovery.decodeOutcome(a, value, request, cut.revision) else null;
    if (outcome == null) outcome = recovery.observe(server, identity, context, a, request, cut.revision);
    if (outcome) |known| {
        _ = try known.result();
        recovery.complete(&receipt, known);
        return .{ .catalog_receipt = receipt };
    }
    return .{ .mutation_outcome = null, .catalog_receipt = receipt };
}

fn beginRetirementIfNeeded(server: *http.ApiHttpServer, identity: ?http.AuthenticatedIdentity, context: Context, allocators: catalog.DdlAllocators, request: seq.Mutation, revision: u64, receipt: catalog.CatalogOperationReceipt) !?catalog.DdlOutcome {
    const io = server.sharedApiIo() orelse return error.UnsupportedSqlExecution;
    var private = try context.platformDeadline();
    private.setting_admin = true;
    private.schema_validation_authority = true;
    {
        var preparation_region = std.heap.ArenaAllocator.init(allocators.scratch);
        defer preparation_region.deinit();
        const captured = try snapshot(server, preparation_region.allocator(), private, .{ .targets = &.{request.target}, .sequence_ids = &.{request.operation.drop.expected.?.id}, .incarnation = request.incarnation, .prepare_retirement = true });
        if ((captured.retirement orelse return error.CatalogGenerationChanged).references.count == 0) return null;
        var transport: @import("../../schema_validation/owner_transport.zig").Transport = .{ .server = server, .alloc = allocators.scratch };
        defer transport.deinit();
        var owned = try @import("../../schema_validation/plan_builder.zig").buildSequenceRetirement(&transport, allocators.scratch, io, private, captured, request);
        defer owned.deinit();
        try context.ensureActive();
        const admission = @import("../../schema_validation/admission.zig");
        const attempt: ?admission.BeginAttempt = admission.beginWhenReady(server.source, allocators.scratch, io, private, owned.command) catch |err| switch (err) {
            error.MetadataReplicationPending => return error.CatalogPublicationProofPending,
            error.Forbidden, error.CatalogGenerationChanged, error.GenerationPublicationChanged, error.MetadataIncarnationMismatch, error.TableTopologyProtocolUpgradeRequired, error.CatalogOccupancyNotReady, error.CatalogPublicationProofPending, error.UnsupportedNativeIndexOwner, error.RowPolicyUnsupported => return err,
            else => null,
        };
        if (attempt) |value| switch (value) {
            .reply => |bytes| allocators.scratch.free(bytes),
            .rejected => |err| return err,
        };
    }
    // Only bounded observation remains. Expiry returns the receipt that was
    // allocated before admission, never a misleading retryable DDL failure.
    var poll_context = context.platformDeadline() catch return retainedRetirement(receipt);
    if (allocators.completion == .bounded) poll_context.deadline_ns = @min(poll_context.deadline_ns orelse std.math.maxInt(u64), @import("antfly_platform").time.monotonicNs() +| 2 * std.time.ns_per_s);
    var result = receipt;
    var region = std.heap.ArenaAllocator.init(allocators.scratch);
    defer region.deinit();
    while (true) {
        _ = region.reset(.retain_capacity);
        if (recovery.observe(server, identity, poll_context, region.allocator(), request, revision)) |known| {
            recovery.complete(&result, known);
            if (known != .pending) {
                _ = try known.result();
                return .{ .catalog_receipt = result };
            }
        } else break;
        poll_context.ensureActive() catch break;
        io.sleep(.fromMilliseconds(20), .awake) catch break;
    }
    return retainedRetirement(result);
}
fn retainedRetirement(receipt: catalog.CatalogOperationReceipt) catalog.DdlOutcome {
    return .{ .mutation_outcome = if (receipt.state == .pending) .committed_pending else null, .catalog_receipt = receipt };
}
