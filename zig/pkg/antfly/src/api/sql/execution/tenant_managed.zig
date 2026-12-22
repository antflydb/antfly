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

//! Durable maintenance tickets. The queue contains no credentials. Dispatch
//! rebuilds the delegated identity, and each page pins the ticket and grant.
const std = @import("std");
const local = @import("antfly_local_sources");
const http = @import("../../http_server.zig");
const docs = @import("tenant_documents.zig");
const jobs = @import("tenant_jobs.zig");
const scope = @import("../../../usermgr/mod.zig").row_policy_authority.tenant_scope;
const S = []const u8;
const A = std.mem.Allocator;
const Context = local.api_operation.RequestContext;
const Server = http.ApiHttpServer;
const Row = local.api_table_read_source.LookupResponse;
const eq = std.mem.eql;
const Process = local.storage_write_amplification_trace.Process;
const monotonicNs = @import("antfly_platform").time.monotonicNs;

pub const Phase = enum { queued, inspecting, checked, copying, validating, ready, canceled };
pub const Reason = enum { none, authorization, capacity, conflict, unavailable, schema, incompatible };
pub const Stage = enum { none, admission, binding, privilege, grant, policy, schema, scan, rewrite, checkpoint, prepare, publish, replica };
/// Bytes are logical control keys plus canonical JSON, excluding engine overhead.
/// A null byte count denotes a ticket that moved rows before accounting existed.
pub const Retention = struct {
    bytes: ?u64 = null,
    acknowledged_at_ms: u64 = 0,
    retain_until_ms: u64 = 0,
    removed: u64 = 0,
};

pub const max_legacy_key_bytes = 4096;
// A legacy ID can appear in a checkpoint cursor or a bound KEY
// parameter. Account for a six-byte JSON escape for each input byte.
pub const max_encoded_legacy_key_bytes = 6 * max_legacy_key_bytes;
const max_ticket_bytes = max_encoded_legacy_key_bytes + 4096;

pub const Task = struct {
    retention: ?Retention = null,
    stage: Stage = .none,
    root: u64,
    target: u64,
    generation: u64,
    worker: S,
    source: S,
    migration: bool = false,
    writer_version: u8 = 0,
    preflight: bool = false,
    mapped: bool = false,
    logical_pk: bool = false,
    scanned: u64 = 0,
    legacy: u64 = 0,
    phase: Phase = .queued,
    reason: Reason = .none,
    rows: u64 = 0,
    after: S = "",
    instance: S = "",
    grant_version: u64 = 0,
    grant_digest: S = "",
    schema: u32 = 0,
    policy: u64 = 0,
    epoch: u64 = 0,

    pub fn key(self: Task, a: A, prefix: S) !S {
        return ticketKey(a, self.migration, self.root, prefix);
    }

    pub fn active(self: Task) bool {
        return self.phase != .checked and self.phase != .ready and self.phase != .canceled;
    }

    pub fn persist(self: Task, a: A, tx: *docs.Control, id: S) !void {
        try validateTask(self);
        const encoded = try std.json.Stringify.valueAlloc(a, self, .{ .emit_null_optional_fields = false });
        if (encoded.len > max_ticket_bytes) return error.SqlProgramLimitExceeded;
        try tx.writes.append(a, .{ .key = id, .value = encoded });
        Process.record(.ticket_bytes, id.len + encoded.len);
    }

    pub fn store(self: Task, a: A, tx: *docs.Control, id: S, enqueue: bool) !void {
        try self.persist(a, tx, id);
        if (enqueue or !self.active()) {
            const marker = try std.fmt.allocPrint(a, "jq/{s}", .{id});
            if (self.active()) try tx.put(a, marker, .{ .pending = true }) else tx.deletes = try std.mem.concat(a, S, &.{ tx.deletes, &.{marker} });
        }
    }

    pub fn check(self: *Task, x: docs.Access, id: S) !void {
        self.stage = .binding;
        if (!self.active() or self.target != x.table.id or !eq(u8, id, try self.key(x.a, x.bounds.from)) or
            !eq(u8, self.worker, x.caller.credential_principal) or x.caller.gateway_policy != null or x.filter != null) return error.Forbidden;
        const name = (x.table.scope orelse return error.Forbidden).name;
        self.stage = .privilege;
        if (!try http.tablePermissionCurrentlyAllowed(x.caller.*, name, .replicate)) return error.Forbidden;
        self.stage = .grant;
        if (self.migration) {
            if (self.writer_version != 1 or !x.entry.online_rekey or self.root != self.target or !x.grant.rekey or !eq(u8, self.source, name)) return error.Forbidden;
        } else if (!x.grant.replicate or x.entry.replica_source != self.root or
            !try http.tablePermissionCurrentlyAllowed(x.caller.*, self.source, .replicate)) return error.Forbidden;
        const inc = try std.fmt.allocPrint(x.a, "{x}", .{&(x.caller.user_instance_id orelse return error.Forbidden)});
        const digest = try std.fmt.allocPrint(x.a, "{x}", .{&(x.grant.grant_digest orelse return error.Forbidden)});
        if (self.instance.len != 0 and (!eq(u8, self.instance, inc) or self.grant_version != x.grant.version or !eq(u8, self.grant_digest, digest))) return error.Forbidden;
        self.instance = inc;
        self.grant_version = x.grant.version;
        self.grant_digest = digest;
        self.stage = if (self.migration) .policy else .replica;
    }
};

pub const Mapping = struct { old: S, new: S };

/// The grant control table is private. Bound the index key even for long
/// legacy IDs and compare the original bytes again at lookup.
pub fn mappingKey(a: A, root: u64, prefix: S, old: S) !S {
    if (old.len == 0 or old.len > max_legacy_key_bytes or !std.unicode.utf8ValidateSlice(old)) return error.InvalidSqlParameters;
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(old, &digest, .{});
    return std.fmt.allocPrint(a, "rm1/{d}/{s}{x}", .{ root, prefix, &digest });
}

pub fn ticketKey(a: A, migration: bool, root: u64, prefix: S) !S {
    return std.fmt.allocPrint(a, "{s}/{d}/{s}state", .{ if (migration) "r1" else "w1", root, prefix });
}

pub fn managed(id: S) bool {
    return std.mem.startsWith(u8, id, "w1/") or std.mem.startsWith(u8, id, "r1/");
}

pub fn parse(a: A, row: Row) !Task {
    if (row.json.len > max_ticket_bytes) return error.SqlProgramLimitExceeded;
    const task = try std.json.parseFromSliceLeaky(Task, a, row.json, .{});
    try validateTask(task);
    return task;
}

fn validateTask(task: Task) !void {
    if (task.root == 0 or task.target == 0 or task.generation == 0 or task.worker.len > 256 or task.source.len > 63 or
        task.after.len > max_legacy_key_bytes or !std.unicode.utf8ValidateSlice(task.after)) return error.InvalidConfig;
    if (task.retention) |r| {
        if (!task.mapped or r.removed > task.rows or (r.acknowledged_at_ms == 0 and (r.retain_until_ms != 0 or r.removed != 0)) or
            (r.acknowledged_at_ms != 0 and (task.phase != .ready or r.retain_until_ms <= r.acknowledged_at_ms))) return error.InvalidConfig;
    }
}

test "mounted SQL original joins migration checkpoints round-trip escaped legacy cursors" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const legacy: [4097]u8 = @splat(0x1f);
    const cursor = legacy[0..4096];
    const task = Task{
        .root = 17,
        .target = 17,
        .generation = 1,
        .worker = "basic:worker",
        .source = "documents",
        .migration = true,
        .writer_version = 1,
        .mapped = true,
        .phase = .copying,
        .after = cursor,
    };
    var tx = docs.Control{};
    try task.persist(a, &tx, "r1/17/t/YQ/state");
    const encoded = tx.writes.items[0].value;
    const decoded = try parse(a, .{ .version = 1, .json = try a.dupe(u8, encoded) });
    try std.testing.expectEqualStrings(cursor, decoded.after);

    var invalid = task;
    invalid.after = &legacy;
    try std.testing.expectError(error.InvalidConfig, invalid.persist(a, &tx, "r1/17/t/YQ/state"));
    invalid.after = "\xff";
    try std.testing.expectError(error.InvalidConfig, invalid.persist(a, &tx, "r1/17/t/YQ/state"));
    try std.testing.expectEqual(1, tx.writes.items.len);
    try std.testing.expectError(error.SqlProgramLimitExceeded, parse(a, .{ .version = 1, .json = try a.alloc(u8, max_ticket_bytes + 1) }));
}

pub fn perform(a: A, server: *Server, ctx: Context, control: S, id: S, tenant: S, row: Row, budget: *local.sql_memory_budget) !void {
    var task = try parse(a, row);
    if (!task.active()) return;
    const profile = server.tenantProfile() orelse return error.Forbidden;
    if (!eq(u8, id, try task.key(a, (try scope.Range.init(a, tenant, null)).from))) return error.Forbidden;
    const target = try profile.lookup(task.target);
    const name = if (task.migration) blk: {
        if (!target.online_rekey) return error.Forbidden;
        break :blk task.source;
    } else blk: {
        if (!profile.placement.managed_workers or !target.server_jobs) return;
        const entry = profile.partitionFor(task.root, tenant) orelse return error.Forbidden;
        if (entry.table_id != task.target or entry.partition.?.mode != .catalog) return error.Forbidden;
        break :blk entry.partition.?.name;
    };
    const manager = server.cfg.user_manager orelse return error.Forbidden;
    // Account stores can live at different ingress nodes. An ingress with
    // no matching incarnation must leave the owning worker's state alone.
    const owner = manager.jobOwner(a, task.worker) catch |err| switch (err) {
        error.ApiKeyNotFound, error.UserNotFound => return,
        else => return err,
    };
    const instance = try std.fmt.allocPrint(a, "{x}", .{&owner.instance});
    if (task.instance.len != 0 and !eq(u8, task.instance, instance)) return;
    const revision = manager.authorization_revision.load(.acquire);
    var identity = try server.delegatedAgentIdentity(.{ .username = owner.username, .instance = instance, .principal = task.worker });
    defer if (identity) |*who| who.deinit(server.alloc);
    const user = if (identity) |*who| who else return error.Forbidden;
    user.admitted_authorization_revision = revision;
    try user.bindTenantSession(server.alloc);
    const selected = try scope.selected(a, user.metadata_json) orelse return error.Forbidden;
    if (!eq(u8, selected, tenant)) return error.Forbidden;
    var context = ctx;
    context.principal = .{ .kind = .user, .subject = user.username };
    context.row_policy_credential = &identity;
    // Relational integrity preparation re-authorizes the physical participants
    // by logical name. Bind to the live, delegated account for this page.
    const Permissions = struct {
        fn read(ptr: *const anyopaque, table: S) bool {
            const who: *const ?http.AuthenticatedIdentity = @ptrCast(@alignCast(ptr));
            return http.tablePermissionCurrentlyAllowed(who.* orelse return false, table, .read) catch false;
        }
        fn write(ptr: *const anyopaque, table: S) bool {
            const who: *const ?http.AuthenticatedIdentity = @ptrCast(@alignCast(ptr));
            return http.tablePermissionCurrentlyAllowed(who.* orelse return false, table, .write) catch false;
        }
    };
    context.table_read_authorization = .{ .ptr = &identity, .allows = Permissions.read };
    context.table_write_authorization = .{ .ptr = &identity, .allows = Permissions.write };
    const governor = &server.tenant_jobs.governor;
    const turn = governor.begin(id, task.generation, profile.placement.transfers orelse .{}, if (task.migration) 32 else 64, monotonicNs()) orelse return;
    const prior_rows = task.rows;
    var attempt = jobs.Attempt.controller(id, row, &task);
    attempt.page_rows = turn.rows;
    const route = docs.Route{ .table = name, .op = if (task.migration) .native_job else .sync_replica, .attempt = attempt };
    const body = try std.json.Stringify.valueAlloc(a, .{ .source = task.source }, .{});
    task.stage = .admission;
    _ = docs.execute(a, server, &identity, context, route, "", body) catch |err| {
        // Report bounded categories only. CAS on the original ticket keeps a
        // late failure from replacing a newer plan or advancing a cursor.
        const oversized = err == error.SqlProgramLimitExceeded or (err == error.OutOfMemory and budget.allocationFailureIsLocal());
        const reason: Reason = if (oversized) .capacity else switch (err) {
            error.Forbidden, error.RowPolicyDenied, error.TransactionPrepareAbortedRowPolicyDenied => .authorization,
            error.VersionConflict, error.UniqueConstraintViolation, error.IntentConflict => .conflict,
            error.TenantOverloaded, error.Backpressured => .capacity,
            error.CatalogGenerationChanged, error.PreparedGenerationChanged => .schema,
            error.InvalidConfig, error.UnsupportedSqlExecution => .incompatible,
            else => .unavailable,
        };
        Process.record(.retries, 1);
        if (reason == .capacity) {
            Process.record(.throttled, 1);
            governor.finish(turn, monotonicNs(), if (oversized) .oversized else .busy);
        }
        var original = try parse(a, row);
        if (original.reason != reason or original.stage != task.stage) {
            if (comptime @import("builtin").mode == .debug) std.log.warn("tenant maintenance blocked at {s}: {s}", .{ @tagName(task.stage), @errorName(err) });
            original.stage = task.stage;
            original.reason = reason;
            var tx = docs.Control{};
            try tx.observe(a, id, row);
            try original.persist(a, &tx, id);
            try tx.commitControl(a, server, ctx, control);
        }
        return;
    };
    governor.finish(turn, monotonicNs(), .success);
    Process.record(.pages, 1);
    if (turn.rows < turn.ceiling) Process.record(.reduced_pages, 1);
    Process.record(.rows, task.rows -| prior_rows);
}
