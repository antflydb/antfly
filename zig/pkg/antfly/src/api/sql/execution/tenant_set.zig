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

//! The native SQL binder, expression evaluator and cursor owner plan the
//! statement. The only publication callback is the tenant document commit.
//! Pin the stream before the scan so a competing dispatcher write (including
//! an insert into the predicate range) aborts the entire statement.
const std = @import("std");
const local = @import("antfly_local_sources");
const docs = @import("tenant_documents.zig");
const Adapter = @import("execution.zig").Adapter;
const catalog = local.sql_catalog;
const wire = @import("antfly_metadata_openapi").types;
const A = std.mem.Allocator;
const S = []const u8;

pub const State = struct {
    access: docs.Access,
    cuts: *Adapter.TenantPolicies,
    adapter: *Adapter,
    native: catalog.Backend,
    route: docs.Route,
    stream: ?docs.Stream,
    committed: ?docs.Response = null,
    block: ?*@import("tenant_block.zig").Block = null,
    sources: std.AutoArrayHashMapUnmanaged(u64, docs.Stream) = .empty,

    // Prepared transports must check every resolved input against the
    // statement's original binding before the executor can mutate anything.
    binding: ?struct { ptr: *anyopaque, check: *const fn (*anyopaque, catalog.Table) anyerror!void } = null,

    pub fn open(x: docs.Access, cuts: *Adapter.TenantPolicies, adapter: *Adapter, req: docs.Route) !State {
        if (x.table.has_triggers or x.table.has_incoming_foreign_keys or x.table.read_authority != null) return error.Forbidden;
        if (x.entry.native_sql_writes) {
            if (req.attempt != null) return error.Forbidden;
            if (x.table.sql_persistence) |persistence| if (persistence.kind != .permanent) return error.Forbidden;
            try authorizeNative(adapter, x, req.op);
            try checkNativeKeys(x);
            for (x.table.columns) |column| if (column.sequence_default != null) return error.Forbidden;
        }
        return .{ .access = x, .cuts = cuts, .adapter = adapter, .native = adapter.backend(), .route = req, .stream = if (x.entry.native_sql_writes) null else try docs.Stream.open(x) };
    }

    pub fn backend(self: *State) catalog.Backend {
        return .{ .ptr = self, .vtable = &callbacks, .execution_io = self.native.execution_io, .supports_native_relation_lifetimes = self.native.supports_native_relation_lifetimes };
    }

    pub fn run(self: *State, a: A, bound: catalog.Backend, transport: local.sql_runtime.Limits) !local.sql_runtime.Result {
        var limits = transport;
        limits.mutation_rows = docs.sql_mutation_limit;
        limits.result_rows = docs.sql_mutation_limit;
        limits.scan_rows = @min(limits.scan_rows, 65536);
        self.access.rule().limits.tighten(&limits);
        var result = try local.sql_runtime.execute(a, bound, self.route.program.?, self.route.params, limits);
        errdefer result.deinit();
        if ((if (self.committed) |c| c.affected else 0) != result.output.rows_affected) return error.InvalidSqlBackendResponse;
        return result;
    }

    fn admitted(self: *const State, id: u64) bool {
        return id == self.access.table.id or self.sources.contains(id);
    }

    fn from(ptr: *anyopaque) *State {
        return @ptrCast(@alignCast(ptr));
    }
    fn check(ptr: *anyopaque) !void {
        const self = from(ptr);
        try self.native.vtable.checkpoint(self.native.ptr);
    }
    fn resolve(ptr: *anyopaque, _: A, name: local.sql_ast.Name, action: catalog.Action) !catalog.Table {
        const self = from(ptr);
        if (action == .admin or !std.mem.eql(u8, name.database orelse "default", "default") or
            !std.mem.eql(u8, name.namespace orelse "public", "public")) return error.Forbidden;
        if (!std.mem.eql(u8, name.table, self.route.table)) {
            // Pin managed join sources before opening a cursor. Delegated
            // work may use only identities captured at submission.
            if (action != .read) return error.Forbidden;
            if (self.route.attempt) |attempt| try attempt.source(name.table, null);
            const http = @import("../../http_server.zig");
            if (!try http.tablePermissionCurrentlyAllowed(self.access.caller.*, name.table, .read)) return error.Forbidden;
            const a = self.access.a;
            const resolved = try self.adapter.resolveMany(a, &.{.{ .database = "default", .namespace = "public", .table = name.table }}, .read);
            if (resolved.len != 1 or resolved[0].storage_mode != .document or resolved[0].read_authority != null or resolved[0].id == self.access.table.id) return error.Forbidden;
            if (self.route.attempt) |attempt| try attempt.source(name.table, resolved[0].id);
            var src = self.access;
            src.table = resolved[0];
            src.entry = try src.server.tenantProfile().?.lookup(src.table.id);
            if (!src.entry.document_writes or !src.entry.tenant_keys or src.entry.audience_scoped or src.entry.shared_reference) return error.Forbidden;
            try self.adapter.verify(a, src.table);
            if (!self.sources.contains(src.table.id)) {
                if (self.sources.count() >= 8) return error.SqlProgramLimitExceeded;
                try self.sources.put(a, src.table.id, try docs.Stream.open(src));
            }
            if (self.binding) |pin| try pin.check(pin.ptr, src.table);
            return src.table;
        }
        var table = self.access.table;
        if (self.binding) |pin| try pin.check(pin.ptr, table);
        table.sql_select_required = true;
        return table;
    }
    fn scan(_: *anyopaque, _: A, _: catalog.Table, _: catalog.Scan) !catalog.Page {
        return error.SqlStatementSnapshotRequired;
    }
    fn cursor(ptr: *anyopaque, a: A, table: catalog.Table, request: catalog.Scan) !?catalog.Cursor {
        const self = from(ptr);
        if (!self.admitted(table.id)) return error.Forbidden;
        return self.native.vtable.open_scan.?(self.native.ptr, a, table, request);
    }
    fn statement(ptr: *anyopaque, a: A, scans: []const catalog.StatementScan) !catalog.StatementRead {
        const self = from(ptr);
        for (scans) |item| if (!self.admitted(item.table.id)) return error.Forbidden;
        return self.native.vtable.open_statement.?(self.native.ptr, a, scans);
    }
    fn prepare(ptr: *anyopaque, a: A, table: catalog.Table, input: []const catalog.Mutation) ![]const catalog.Mutation {
        const self = from(ptr);
        if (table.id != self.access.table.id) return error.Forbidden;
        if (!self.access.entry.native_sql_writes or self.access.entry.tenant_keys or (self.access.entry.online_rekey and self.route.op == .insert)) {
            for (input) |item| try self.access.key(item.key);
        }
        return self.adapter.prepareTenantMutations(a, table, input);
    }
    fn publish(ptr: *anyopaque, a: A, scratch: A, table: catalog.Table, input: []const catalog.Mutation) !catalog.MutationOutcome {
        const self = from(ptr);
        const x = self.access;
        if (self.committed != null or table.id != x.table.id or input.len > docs.sql_mutation_limit) return error.Forbidden;
        if (self.block) |block| {
            // The SQL session owns the overlay and native row predicates.
            // Never fall through to the one-statement publication path.
            if (self.adapter.active_transaction == null or block.rows + input.len > docs.sql_mutation_limit) return error.SqlProgramLimitExceeded;
            for (input) |item| {
                try x.key(item.key);
                if (item.predicate_only or item.conflict_guard != null or item.trigger_suppressed) return error.Forbidden;
                if (item.row) |row| {
                    if (row != .object) return error.Forbidden;
                    const owner = row.object.get(x.entry.tenant_column) orelse return error.Forbidden;
                    if (owner != .string or !std.mem.eql(u8, x.tenant, owner.string)) return error.Forbidden;
                }
            }
            block.rows += input.len;
            return self.native.vtable.mutate_prepared.?(self.native.ptr, a, scratch, table, input);
        }
        const predicates = try a.alloc(local.storage_db_types.TransactionVersionPredicate, input.len);
        var data: docs.Batch = .{};
        var deletes: std.ArrayList(S) = .empty;
        for (input, predicates) |item, *guard| {
            if (!x.entry.native_sql_writes or x.entry.tenant_keys or (x.entry.online_rekey and self.route.op == .insert)) try x.key(item.key);
            if (item.predicate_only or item.conflict_guard != null or item.trigger_suppressed) return error.Forbidden;
            if (self.route.op == .insert) {
                if (!item.unique_absence or item.expected_version != 0 or item.row == null) return error.Forbidden;
            } else if (item.unique_absence or item.expected_version == 0 or (x.table.storage_mode == .document and item.expected_content_digest == null) or (item.row == null) != (self.route.op == .delete)) return error.Forbidden;
            guard.* = .{ .key = item.key, .unique_absence = item.unique_absence, .expected_version = item.expected_version, .expected_content_digest = item.expected_content_digest, .expected_mutation_revision = item.expected_mutation_revision, .row_policy_requirement = switch (self.route.op) {
                .insert => .insert_select,
                .update => .update_select,
                .delete => .delete_select,
                else => unreachable,
            } };
            if (item.row) |row| {
                if (data.inserts.object.contains(item.key)) return error.VersionConflict;
                try data.inserts.object.put(a, item.key, row);
            } else try deletes.append(a, item.key);
        }
        data.deletes = deletes.items;
        self.route.source_streams = self.sources.values();
        const result = if (x.entry.native_sql_writes)
            try self.publishNative(a, input, data, predicates, null)
        else
            try docs.commitBatch(x, self.cuts, self.adapter, self.route, data, predicates, self.stream.?, input);
        self.committed = result;
        return switch (result.outcome.?) {
            .committed => .committed,
            .committed_pending => .committed_pending,
            .committed_repair_required => .committed_repair_required,
            else => unreachable,
        };
    }
    // Native tables have no managed change stream. Keep the normalized SQL
    // images and their owner predicates together with the live grant predicate.
    pub fn publishNative(self: *State, a: A, input: []const catalog.Mutation, data: docs.Batch, predicates: []const local.storage_db_types.TransactionVersionPredicate, checkpoint: ?docs.Control) !docs.Response {
        const x = self.access;
        const table = x.table;
        var writes: std.ArrayList(local.storage_db_types.BatchWrite) = .empty;
        for (input) |item| if (item.row) |row| {
            if (row != .object) return error.Forbidden;
            const owner = row.object.get(x.entry.tenant_column) orelse return error.Forbidden;
            if (owner != .string or !std.mem.eql(u8, x.tenant, owner.string)) return error.Forbidden;
            try writes.append(a, .{ .key = item.key, .value = try std.json.Stringify.valueAlloc(a, row, .{}), .prepared_domain = item.prepared_domain, .json_null_fields = if (table.storage_mode == .document) &.{} else item.json_null_fields });
        };
        const grants = @import("tenant_grant.zig");
        const control = try grants.controlTable(a, x.server, x.context, x.server.tenantProfile().?.grants_table_id orelse return error.Forbidden);
        var tx = checkpoint orelse try docs.Control.init(x);
        try tx.pinOwners(a, self.cuts, control, null);
        for (self.sources.values()) |source| try tx.pin(a, source);
        const Request = local.api_distributed_txn_contract.TableCommitRequest;
        var target: Request = .{ .table_name = table.physical_name, .schema_version = table.schema_version, .writes = writes.items, .deletes = data.deletes, .predicates = predicates };
        // Resolve relational UNIQUE owner claims through normal integrity
        // preparation. The private grant is a predicate-only participant,
        // never a primary mutation or a table available to the SQL binder.
        var prepared: ?local.api_relational_integrity_commit.Prepared = null;
        defer if (prepared) |*plan| plan.deinit();
        if (table.storage_mode == .relational) {
            prepared = try x.server.preparePublicCommitWithIntegrity(a, (&target)[0..1], x.context);
            const parts = prepared.?.tables;
            if (parts.len != 1 or !std.mem.eql(u8, parts[0].table_name, table.physical_name) or
                parts[0].writes.len != writes.items.len or parts[0].deletes.len != data.deletes.len or
                parts[0].row_policy_principal_proof.len == 0) return error.Forbidden;
            target = parts[0];
        }
        const cut = self.cuts.cuts.get(table.id) orelse return error.Forbidden;
        if (table.storage_mode == .document or cut.writer_version == 1) {
            target.row_policy_principal_proof = try x.server.rowPolicyWriteProofForPurpose(a, x.context, table.id, table.physical_name, "default", table.schema_version, if (cut.writer_version == 1) .tenant_sql_v1 else .sql_write) orelse return error.Forbidden;
            target.row_policy_database = "default";
            target.row_policy_admitted_at_seconds = @intCast(@divFloor(x.server.internalAuthRealtimeNs(), std.time.ns_per_s));
        }
        try authorizeNative(self.adapter, x, self.route.op);
        if (checkpoint != null) try authorizeNative(self.adapter, x, .delete);
        try self.cuts.validate(self.adapter);
        try x.grant.recheck(try grants.capture(a, x.server, x.caller.*, x.context));
        try x.context.ensureActive();
        const writer = x.server.table_writes orelse return error.ReadUnavailable;
        if (table.storage_mode == .document) target.source_producer = .ordinary;
        const tables = [_]Request{
            target,
            .{ .source_producer = target.source_producer, .table_name = control, .predicates = tx.guards.items, .writes = tx.writes.items, .deletes = tx.deletes },
        };
        const mixed = if (table.storage_mode == .relational and x.server.cfg.deployment_mode != .standalone) blk: {
            // Gateway users have no local SQL role. The service may coordinate
            // this one authorized statement only with the signed row proof and
            // the live grant pinned in the same transaction, including deletes.
            const actor: @import("../../../system_catalog/prepared_transactions.zig").Actor = if (x.caller.gateway_policy) |gateway| gateway_actor: {
                if (gateway.admitted_table != table.id or !x.grant.gateway_sql_writes or target.row_policy_principal_proof.len == 0)
                    return error.Forbidden;
                try requireGrantPin(x.grant, tx.guards.items);
                break :gateway_actor .{ .session_user = .bootstrap, .credential = "" };
            } else try @import("../recovery/authorization_recovery.zig").actor(x.server, x.caller.*);
            break :blk try @import("../../mutation_constraints.zig").commitMixedIfNeeded(x.server, a, x.context, actor, &tables);
        } else null;
        const receipt = mixed orelse (try writer.commitTransactionWithCancellation(a, &tables, .write, x.context.cancellation)) orelse
            return error.SqlMutationOutcomeUnknown;
        const commit = switch (receipt) {
            .conflict => return error.VersionConflict,
            .committed => |c| c,
        };
        const pending = commit.propagation_pending or commit.visibility_pending or commit.visibility_repair_required;
        return .{ .affected = input.len, .status = if (pending) 202 else 200, .body = "", .outcome = if (commit.visibility_repair_required) .committed_repair_required else if (pending) .committed_pending else .committed };
    }
    // Logical SQL keys are validated by the ordinary unique constraints.
    // Only the authenticated statement can supply the physical prefix.
    fn generateRowId(ptr: *anyopaque, a: A) !S {
        const self = from(ptr);
        const generate = self.native.vtable.generate_row_id orelse return error.SqlRowIdentityRequired;
        const suffix = try generate(self.native.ptr, a);
        if (!self.access.entry.tenant_keys and !self.access.entry.online_rekey) return suffix;
        defer a.free(suffix);
        const key = try std.mem.concat(a, u8, &.{ self.access.bounds.from, suffix });
        try self.access.key(key);
        return key;
    }

    const callbacks: catalog.Backend.VTable = .{ .resolve = resolve, .generate_row_id = generateRowId, .scan = scan, .open_scan = cursor, .open_statement = statement, .prepare_mutations = prepare, .mutate = publish, .mutate_prepared = publish, .checkpoint = check };
};

pub fn requireGrantPin(grant: @import("tenant_grant.zig").Cut, predicates: []const local.storage_db_types.TransactionVersionPredicate) !void {
    if (grant.version == 0 or grant.grant_key.len == 0 or grant.grant_digest == null) return error.Forbidden;
    for (predicates) |guard| {
        if (!std.mem.eql(u8, guard.key, grant.grant_key)) continue;
        if (guard.unique_absence or guard.expected_version != grant.version or
            !std.meta.eql(guard.expected_content_digest, grant.grant_digest)) return error.Forbidden;
        return;
    }
    return error.Forbidden;
}

test "mounted SQL original prepared transactions require the authorized gateway grant version and digest" {
    const grant: @import("tenant_grant.zig").Cut = .{
        .grant_key = "tenant/grant",
        .grant_digest = @splat(2),
        .version = 4,
        .revision = 1,
        .audience_id = "tenant",
    };
    const valid: local.storage_db_types.TransactionVersionPredicate = .{
        .key = grant.grant_key,
        .expected_version = grant.version,
        .expected_content_digest = grant.grant_digest,
    };
    try requireGrantPin(grant, &.{valid});
    try std.testing.expectError(error.Forbidden, requireGrantPin(grant, &.{}));
    var invalid = valid;
    invalid.expected_version += 1;
    try std.testing.expectError(error.Forbidden, requireGrantPin(grant, &.{invalid}));
    invalid = valid;
    invalid.expected_content_digest = @splat(3);
    try std.testing.expectError(error.Forbidden, requireGrantPin(grant, &.{invalid}));
    invalid = valid;
    invalid.key = "other/grant";
    try std.testing.expectError(error.Forbidden, requireGrantPin(grant, &.{invalid}));
}

// Resolved SQL privilege information also exists on tables where the
// caller holds explicit native permissions. Require both the live native
// grant and the SQL credential's permission for this exact operation.
pub fn authorizeNative(adapter: *Adapter, x: docs.Access, op: docs.Operation) !void {
    const privileges = local.system_catalog_privileges.Access;
    var table = x.table;
    table.sql_required_privileges = privileges.bit(.select) | switch (op) {
        .insert => privileges.bit(.insert),
        .update => privileges.bit(.update),
        .delete => privileges.bit(.delete),
        else => return error.Forbidden,
    };
    if ((table.sql_native_rights & table.sql_required_privileges) != table.sql_required_privileges) return error.Forbidden;
    try @import("authorization_runtime.zig").authorize(adapter, x.a, table);
}

// Read the same pinned schema used to normalize new rows. Index-owned
// declarations can enforce uniqueness too. Only a direct binary owner
// component separates tenants. INCLUDE columns and expressions do not.
fn checkNativeKeys(x: docs.Access) !void {
    if (!x.entry.tenant_keys and !x.entry.online_rekey and !x.entry.allow_global_conflicts) return error.Forbidden;
    if (x.table.storage_mode == .document) return;
    var validator = try x.server.sql_schema_cache.pinValidator(x.server.sqlPlanCacheIo(), x.a, x.table.schema_json);
    defer validator.deinit();
    const schema = validator.validator().schema;
    if (schema.version != x.table.schema_version) return error.CatalogGenerationChanged;
    if (schema.foreign_keys) |refs| if (refs.value.len != 0) return error.Forbidden;
    if (x.entry.allow_global_conflicts) return;
    if (schema.unique_constraints) |defs| for (defs.value) |def| {
        const owner = x.entry.tenant_column;
        if (def.without_overlaps_column) |period| if (std.mem.eql(u8, period, owner)) return error.Forbidden;
        var scoped = false;
        if (def.keys) |keys| {
            for (keys) |key| {
                if (key.expression != null or key.collation != null) continue;
                if (std.mem.eql(u8, key.column orelse "", owner)) scoped = true;
            }
        } else if (def.columns) |columns| {
            for (columns) |column| if (std.mem.eql(u8, column, owner)) {
                scoped = true;
                break;
            };
        }
        if (!scoped) return error.Forbidden;
    };
}

pub fn execute(x: docs.Access, cuts: *Adapter.TenantPolicies, adapter: *Adapter, req: docs.Route) !docs.Response {
    var slot = try x.server.acquireSqlExecution(true);
    defer slot.release();
    defer adapter.releaseExecutionOwners();
    var state = try State.open(x, cuts, adapter, req);
    var result = try state.run(x.a, state.backend(), .{});
    defer result.deinit();
    const out = result.output;
    var response = state.committed orelse docs.Response{ .body = "" };
    if (req.attempt) |attempt| {
        if (state.committed == null) {
            var tx = try docs.Control.init(x);
            try tx.pinOwners(x.a, cuts, state.stream.?.name, null);
            try tx.pin(x.a, state.stream.?);
            for (state.sources.values()) |src| try tx.pin(x.a, src);
            try attempt.done(state.access, &tx, 0);
            try cuts.validate(adapter);
            try tx.commit(state.access, state.stream.?);
        }
        return response;
    }
    const columns = try x.a.alloc(wire.SQLColumn, out.columns.len);
    for (out.columns, columns) |column, *col| col.* = .{
        .name = column.name,
        .type = switch (column.type) {
            inline else => |kind| @field(wire.SQLColumnType, @tagName(kind)),
        },
        .element_type = if (column.element_type) |element| switch (element) {
            inline else => |kind| @field(wire.SQLArrayElementType, @tagName(kind)),
        } else null,
        .numeric_modifier = if (column.numeric_modifier) |m| .{ .precision = m.precision, .scale = m.scale } else null,
        .temporal_kind = if (column.temporal_kind) |t| switch (t) {
            inline else => |kind| @field(wire.SQLTemporalKind, @tagName(kind)),
        } else null,
    };
    response.sql_result = true;
    response.body = try std.json.Stringify.valueAlloc(x.a, wire.SQLResponse{ .columns = columns, .rows = out.rows, .sql_nulls = out.sql_nulls, .rows_affected = @intCast(out.rows_affected), .command_tag = out.command_tag, .transaction_status = .idle, .mutation_outcome = response.outcome }, .{ .emit_null_optional_fields = false });
    return response;
}
