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

//! A bounded set of point statements with a durable, grant-bound receipt.
//! Every key is touched once. No uncommitted image leaves the operation.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const http = @import("../../http_server.zig");
const Adapter = @import("execution.zig").Adapter;
const docs = @import("tenant_documents.zig");
const dml = @import("tenant_dml.zig");
const grants = @import("tenant_grant.zig");
const delivery = @import("tenant_delivery.zig");
const S = []const u8;
const Json = std.json.Value;
const Hash = std.crypto.hash.sha2.Sha256;
const Request = local.api_distributed_txn_contract.TableCommitRequest;
const Statement = struct { statement: S, parameters: []const Json = &.{} };
const Payload = struct { id: S, statements: []const Statement };
const Receipt = @import("tenant_receipt.zig").Receipt;
var receipt_diagnostic_gate: local.api_bounded_diagnostic_gate.Gate = .{};
const Participant = struct {
    name: S,
    x: docs.Access,
    batch: docs.Batch = .{},
    guards: std.ArrayList(docs.Predicate) = .empty,
    deletes: std.ArrayList(S) = .empty,
    keys: std.StringHashMapUnmanaged(void) = .empty,
};

fn authorize(x: docs.Access, name: S) !void {
    if (!x.entry.sql_transactions or !x.grant.sql_transactions or x.caller.gateway_policy != null or x.filter != null or
        x.table.storage_mode != .document or x.table.read_authority != null or x.table.has_triggers or x.table.has_incoming_foreign_keys or
        !try http.tablePermissionCurrentlyAllowed(x.caller.*, name, .read) or !try http.tablePermissionCurrentlyAllowed(x.caller.*, name, .write))
        return error.Forbidden;
}

fn respond(x: docs.Access, id: S, rows: usize, status: S) !docs.Response {
    return .{ .body = try std.json.Stringify.valueAlloc(x.a, .{ .id = id, .rows_affected = rows, .status = status }, .{}) };
}

const ReceiptProbe = struct {
    access: docs.Access,
    control: S,
    key: S,

    pub fn read(self: ReceiptProbe) !?Receipt {
        const prior = (docs.Stream.read(self.access, self.control, self.key) catch |err|
            return local.sql_errors.catalogReadError(err)) orelse return null;
        return try record_reader.parseFromSliceLeaky(Receipt, self.access.a, prior.json, .{});
    }

    pub fn pause(self: ReceiptProbe, delay_ms: u32) !void {
        const remaining = try self.access.context.remainingTimeoutMs();
        if (delay_ms >= (remaining orelse std.math.maxInt(u32))) return error.DeadlineExceeded;
        const io = self.access.server.sharedApiIo() orelse return error.ReadUnavailable;
        try io.sleep(.fromMilliseconds(delay_ms), .awake);
    }
};

pub fn execute(x: docs.Access, cuts: *Adapter.TenantPolicies, adapter: *Adapter, anchor: S, body: S) !docs.Response {
    try authorize(x, anchor);
    const a = x.a;
    const input = record_reader.parseFromSliceLeaky(Payload, a, body, .{ .parse_numbers = false }) catch return error.InvalidQueryRequest;
    const limits = (x.server.tenantProfile() orelse return error.Forbidden).transaction_limits;
    comptime std.debug.assert(@TypeOf(limits).max_statements <= docs.sql_mutation_limit);
    if (input.id.len == 0 or input.id.len > 64 or input.statements.len == 0 or input.statements.len > limits.statements) return error.InvalidQueryRequest;
    for (input.id) |c| if (!std.ascii.isAlphanumeric(c) and c != '_' and c != '-') return error.InvalidQueryRequest;
    var admission = try x.server.acquireSqlExecution(true);
    defer admission.release();
    const plans = try a.alloc(dml.Plan, input.statements.len);
    var parts: std.StringArrayHashMapUnmanaged(Participant) = .empty;
    // Retain only the bound plan, never thousands of compiler arenas.
    var scratch = std.heap.ArenaAllocator.init(x.scratchAllocator());
    defer scratch.deinit();
    // Keep only the previous template. Every row still binds and validates
    // its own parameters, tenant key and table against this request.
    var previous: S = "";
    var compiled: ?local.sql_compiler.Compiled = null;
    defer if (compiled) |*sql| sql.deinit();
    for (input.statements, plans, 0..) |statement, *plan, i| {
        try x.context.ensureActive();
        if (statement.statement.len > 16384 or !dml.candidate(statement.statement)) return error.InvalidQueryRequest;
        if (compiled == null or !std.mem.eql(u8, previous, statement.statement)) {
            if (compiled) |*sql| sql.deinit();
            compiled = null;
            _ = scratch.reset(.{ .retain_with_limit = 256 << 10 });
            compiled = local.sql_compiler.compile(scratch.allocator(), statement.statement, .{}) catch return error.InvalidQueryRequest;
            if (compiled.?.uses_sequences or compiled.?.uses_advisory) return error.Forbidden;
            previous = statement.statement;
        }
        plan.* = try dml.point(a, compiled.?, statement.parameters);
        const name = try @import("../catalog/tenant_policy.zig").identifier(.{ .string = plan.route.table });
        if (i == 0 and !std.mem.eql(u8, name, anchor)) return error.InvalidQueryRequest;
        plan.route.table = try a.dupe(u8, name);
        plan.route.key = try a.dupe(u8, plan.route.key);
        try x.key(plan.route.key);
        const entry = try parts.getOrPut(a, plan.route.table);
        if (!entry.found_existing) entry.value_ptr.* = .{ .x = x, .name = plan.route.table };
        if (parts.count() > limits.tables) return error.SqlProgramLimitExceeded;
        if ((try entry.value_ptr.keys.getOrPut(a, plan.route.key)).found_existing) return error.InvalidQueryRequest;
    }
    // Resolve all targets in one catalog cut before reading any primaries.
    const targets = try a.alloc(local.system_catalog_domain.Target, parts.count());
    for (parts.keys(), targets) |name, *target| {
        if (!try http.tablePermissionCurrentlyAllowed(x.caller.*, name, .read) or !try http.tablePermissionCurrentlyAllowed(x.caller.*, name, .write)) return error.Forbidden;
        target.* = .{ .database = "default", .namespace = "public", .table = name };
    }
    const tables = try adapter.resolveMany(a, targets, .read);
    if (tables.len != parts.count() or tables[0].id != x.table.id) return error.Forbidden;
    const caller = adapter.identity.* orelse return error.Forbidden;
    const scopes = try a.alloc(S, tables.len);
    var seen_ids: std.AutoHashMapUnmanaged(u64, void) = .empty;
    for (tables, parts.values(), 0..) |table, *part, i| {
        if ((try seen_ids.getOrPut(a, table.id)).found_existing) return error.Forbidden;
        try adapter.verify(a, table);
        part.x.table = table;
        part.x.entry = try x.server.tenantProfile().?.lookup(table.id);
        part.x.filter = try http.resolveEffectiveRowFilterJson(a, caller, table.physical_name);
        try authorize(part.x, part.name);
        part.x.proof = try x.server.rowPolicyReadProof(a, &caller, x.context, table.id, table.physical_name, "default", table.schema_version) orelse return error.Forbidden;
        scopes[i] = try delivery.scope(part.x, cuts);
    }
    const receipt = Receipt.init(try std.json.Stringify.valueAlloc(a, input, .{}), scopes, plans.len);
    var principal: [32]u8 = undefined;
    Hash.hash(x.grant.grant_key, &principal, .{});
    const receipt_key = try std.fmt.allocPrint(a, "tr1/{x}/{s}", .{ &principal, input.id });
    const control = try grants.controlTable(a, x.server, x.context, x.server.tenantProfile().?.grants_table_id orelse return error.Forbidden);
    const probe = ReceiptProbe{ .access = parts.values()[0].x, .control = control, .key = receipt_key };
    if (try probe.read()) |saved| {
        try saved.validate(receipt);
        return respond(x, input.id, saved.rows, "recorded");
    }
    var tx = try docs.Control.init(x);
    try tx.observe(a, receipt_key, null);
    try tx.put(a, receipt_key, receipt);
    for (plans) |plan| {
        const part = parts.getPtr(plan.route.table).?;
        var guard: docs.Predicate = undefined;
        const one = (try docs.pointMutation(part.x, plan.route, plan.body, &guard)) orelse return error.VersionConflict;
        guard.row_policy_requirement = switch (plan.route.op) {
            .insert => .insert_select,
            .update => .update_select,
            .delete => .delete_select,
            else => unreachable,
        };
        try part.guards.append(a, guard);
        if (plan.route.op == .delete) {
            try part.deletes.append(a, plan.route.key);
        } else {
            try part.batch.inserts.object.put(a, plan.route.key, one.inserts.object.get(plan.route.key).?);
        }
    }
    const requests = try a.alloc(Request, parts.count() + 1);
    for (parts.values(), requests[0..parts.count()]) |*part, *request| {
        part.batch.deletes = part.deletes.items;
        const stream = try docs.Stream.open(part.x);
        if (!std.mem.eql(u8, stream.name, control)) return error.Forbidden;
        try @import("tenant_replica.zig").admit(part.x, stream, &tx);
        request.* = try docs.prepareParticipant(part.x, cuts, .{ .table = part.name, .op = .transaction }, part.batch, part.guards.items, stream, &.{}, &tx);
    }
    requests[parts.count()] = .{ .table_name = control, .writes = tx.writes.items, .deletes = tx.deletes, .predicates = tx.guards.items };
    var attempt: usize = 0;
    while (true) : (attempt += 1) {
        // The participant predicates, receipt key and stream fragment guards
        // stay fixed across a proven abort. Recheck the original authorization
        // and catalog cut on every attempt, using the same request deadline.
        try x.context.ensureActive();
        for (parts.values()) |part| {
            try authorize(part.x, part.name);
            try adapter.verify(a, part.x.table);
        }
        try cuts.validate(adapter);
        try x.grant.recheck(try grants.capture(a, x.server, caller, x.context));
        try x.context.ensureActive();
        var commit_arena = std.heap.ArenaAllocator.init(x.scratchAllocator());
        defer commit_arena.deinit();
        const commit = commitOnce(x, commit_arena.allocator(), requests) catch |err| {
            const reconciled = receipt.resolveAttempt(probe, err, attempt) catch |resolution| {
                if (resolution == error.SqlMutationOutcomeUnknown and receipt_diagnostic_gate.admit(@import("antfly_platform").time.monotonicNs()))
                    std.log.warn("tenant transaction outcome unresolved attempt={} err={s}", .{ attempt + 1, @errorName(err) });
                return resolution;
            };
            if (reconciled) |rows|
                return respond(x, input.id, rows, "recorded");
            continue;
        };
        return respond(x, input.id, plans.len, if (commit.visibility_repair_required) "committed_repair_required" else if (commit.propagation_pending or commit.visibility_pending) "committed_pending" else "committed");
    }
}

fn commitOnce(x: docs.Access, a: std.mem.Allocator, requests: []const Request) !local.api_distributed_txn_contract.ExecuteResult {
    const writer = x.server.table_writes orelse return error.ReadUnavailable;
    const result = try writer.commitTransactionWithContext(a, requests, .write, x.context);
    return switch (result orelse return error.SqlMutationOutcomeUnknown) {
        .conflict => |conflict| if (conflict.participant_unavailable)
            error.TransactionPrepareAbortedUnavailable
        else
            error.VersionConflict,
        .committed => |c| c,
    };
}
