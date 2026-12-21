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

//! Standalone operator SQL. A placement command changes catalog intent only.
//! It cannot supply a worker, destination, policy, credential or owner fence.
const std = @import("std");
const local = @import("antfly_local_sources");
const http = @import("../../http_server.zig");
const docs = @import("../execution/tenant_documents.zig");
const grants = @import("../execution/tenant_grant.zig");
const routing = @import("../execution/tenant_routing.zig");
const managed = @import("../execution/tenant_managed.zig");
const controller = @import("../execution/tenant_controller.zig");
const scope = @import("../../../usermgr/mod.zig").row_policy_authority.tenant_scope;
const Profile = local.common_config.TenantProfile;
const placement = Profile.placement_types;
const control = placement.control;
const S = []const u8;
const A = std.mem.Allocator;
const Context = local.api_operation.RequestContext;
const Server = http.ApiHttpServer;

const Mode = struct {
    goal: control.Goal,
    text: bool = false,
    vector: bool = false,

    fn parse(name: S) !Mode {
        if (std.mem.eql(u8, name, "text")) return .{ .goal = .indexes, .text = true };
        if (std.mem.eql(u8, name, "vector")) return .{ .goal = .indexes, .vector = true };
        if (std.mem.eql(u8, name, "indexes")) return .{ .goal = .indexes, .text = true, .vector = true };
        return .{ .goal = std.meta.stringToEnum(control.Goal, name) orelse return error.InvalidSqlParameters };
    }
};

fn authorize(server: *Server, identity: http.AuthenticatedIdentity) !void {
    if (!server.cfg.auth_enabled or !Server.tenantOperator(identity) or
        !(try http.resourcePermissionCurrentlyAllowed(identity, .@"*", "*", .admin))) return error.Forbidden;
}

const Catalog = struct {
    server: *Server,
    context: Context,
    name: S,

    fn read(self: Catalog, a: A, key: S) !?local.api_table_read_source.LookupResponse {
        try self.context.ensureActive();
        return (self.server.table_reads orelse return error.ReadUnavailable).lookup(a, self.name, key, .{
            .include_primary_digest = true,
            .preserve_json_numbers = true,
            .retry_remote_read_index = true,
            .execution_deadline_ns = self.context.deadline_ns,
            .cancellation = self.context.cancellation,
        }, .read_index);
    }

    fn recheck(self: Catalog, a: A, tx: docs.Control) !void {
        for (tx.guards.items) |guard| {
            const row = try self.read(a, guard.key);
            if (row) |doc| {
                if (guard.unique_absence or doc.version != guard.expected_version or
                    !std.meta.eql(doc.expected_content_digest, guard.expected_content_digest)) return error.VersionConflict;
            } else if (!guard.unique_absence) return error.VersionConflict;
        }
    }
};

const Pair = struct {
    entry: Profile.Table,
    key: S,
    current: control.Request,
    owner: placement.Owner,
    task: ?managed.Task,
};

fn less(_: void, x: Pair, y: Pair) bool {
    return x.current.root < y.current.root;
}

// A stale deployment or a partially replaced group must never degrade to
// independent, single-table moves. Membership and worker stay immutable.
fn validateGroup(pairs: []const Pair) !void {
    const first = pairs[0].current;
    const n = if (pairs.len == 1) 0 else pairs.len;
    if (first.members.len != n) return error.VersionConflict;
    for (pairs) |pair| {
        const r = pair.current;
        if (!controller.sameGroup(first, r)) return error.VersionConflict;
    }
    for (first.members, pairs[0..n]) |m, expected| {
        if (m.root != expected.current.root or m.target != expected.current.target) return error.VersionConflict;
    }
}

const Status = struct {
    root: S,
    target: S,
    generation: S,
    mode: control.Goal,
    text: bool,
    vector: bool,
    owner: S,
    epoch: S,
    phase: S,
    blocked_reason: S,
    blocked_at: S,
    rows_moved: S,
};

fn decimal(a: A, number: u64) !S {
    return std.fmt.allocPrint(a, "{d}", .{number});
}

fn migration(a: A, catalog: Catalog, identity: http.AuthenticatedIdentity, command: local.sql_compiler.TenantPlacement, prefix: S) !?S {
    const name = @import("tenant_policy.zig").identifier(.{ .string = command.migration.? }) catch return error.InvalidSqlParameters;
    const domain = local.system_catalog_domain;
    const binding = domain.Target{ .database = "default", .namespace = "public", .table = name };
    const data = try catalog.server.source.systemCatalog(a, catalog.context, .{ .resolve_many = .{ .targets = &.{binding} } });
    const snapshot = try std.json.parseFromSliceLeaky(domain.ResolvedMany, a, data, .{});
    if (snapshot.tables.len != 1) return error.Forbidden;
    const table = snapshot.tables[0] orelse return error.Forbidden;
    const entry = try catalog.server.tenantProfile().?.lookup(table.table_id);
    if (!entry.online_rekey or table.native_service != null) return error.Forbidden;
    const id = try managed.ticketKey(a, true, table.table_id, prefix);
    const prior = try catalog.read(a, id);
    const previous = if (prior) |r| try managed.parse(a, r) else null;
    if (previous) |p| if (!p.migration or p.root != table.table_id or p.target != table.table_id or !std.mem.eql(u8, p.source, name)) return error.VersionConflict;
    const generation = if (previous) |p| p.generation else 0;
    if (command.expected) |expected| if (expected != generation) return error.VersionConflict;
    const goal = command.mode orelse {
        try authorize(catalog.server, identity);
        return try std.json.Stringify.valueAlloc(a, .{
            .table_id = try decimal(a, table.table_id),
            .generation = try decimal(a, generation),
            .phase = if (previous) |p| @tagName(p.phase) else "idle",
            .blocked_at = if (previous) |p| @tagName(p.stage) else "none",
            .blocked_reason = if (previous) |p| @tagName(p.reason) else "none",
            .rows_moved = try decimal(a, if (previous) |p| p.rows else 0),
        }, .{});
    };
    const cancel = std.mem.eql(u8, goal, "canceled");
    if (!cancel and !std.mem.eql(u8, goal, "running")) return error.InvalidSqlParameters;
    if (cancel and command.worker != null) return error.InvalidSqlParameters;
    const worker = command.worker orelse if (previous) |p| p.worker else return error.InvalidSqlParameters;
    if (worker.len > 256 or std.mem.indexOfScalar(u8, worker, 0) != null or
        !((std.mem.startsWith(u8, worker, "basic:") and worker.len > 6) or (std.mem.startsWith(u8, worker, "api-key:") and worker.len > 8))) return error.InvalidSqlParameters;
    if (previous) |p| {
        if (p.phase == .ready and cancel) return error.VersionConflict;
        if (std.mem.eql(u8, worker, p.worker) and ((p.phase == .canceled) == cancel) and p.reason == .none) return null;
        if (p.phase == .ready) return error.VersionConflict;
    }
    var task = previous orelse managed.Task{ .root = table.table_id, .target = table.table_id, .source = name, .worker = worker, .generation = 0, .migration = true };
    task.generation = std.math.add(u64, generation, 1) catch return error.VersionConflict;
    task.phase = if (cancel) .canceled else .queued;
    task.reason = .none;
    task.stage = .none;
    task.worker = worker;
    task.instance = "";
    task.grant_digest = "";
    task.grant_version = 0;
    // A resumed job can use a successor policy or schema. Rescan from
    // the beginning. Already moved rows keep their physical identity.
    task.after = "";
    task.schema = 0;
    task.policy = 0;
    task.epoch = 0;
    var tx = docs.Control{};
    try tx.observe(a, id, prior);
    try task.store(a, &tx, id, true);
    try authorize(catalog.server, identity);
    try tx.commitControl(a, catalog.server, catalog.context, catalog.name);
    return null;
}

fn sources(a: A, catalog: Catalog, pairs: []const Pair) ![]const S {
    const domain = local.system_catalog_domain;
    var view = try catalog.server.source.routingSnapshot(catalog.context.deadline_ns);
    defer catalog.server.source.freeRoutingSnapshot(&view);
    const names = try a.alloc(S, pairs.len);
    for (pairs, names) |pair, *name| {
        name.* = for (view.tables) |t| {
            if (t.table_id == pair.current.root) break t.name;
        } else return error.VersionConflict;
    }
    const data = try catalog.server.source.systemCatalog(a, catalog.context, .{ .resolve_many = .{ .storage_names = names, .include_storage_bindings = true } });
    const snapshot = try std.json.parseFromSliceLeaky(domain.ResolvedMany, a, data, .{});
    if (snapshot.logical_names.len != pairs.len or snapshot.storage_tables.len != pairs.len) return error.VersionConflict;
    for (pairs, names, snapshot.logical_names, snapshot.storage_tables) |pair, *name, logical, storage| {
        const table = storage orelse return error.VersionConflict;
        if (table.table_id != pair.current.root or !std.mem.eql(u8, table.name, name.*)) return error.VersionConflict;
        const binding = try domain.Target.parse(logical orelse return error.VersionConflict);
        if (!std.mem.eql(u8, binding.database, "default") or !std.mem.eql(u8, binding.namespace, "public")) return error.Forbidden;
        name.* = @import("tenant_policy.zig").identifier(.{ .string = binding.table }) catch return error.InvalidSqlParameters;
    }
    return names;
}

fn enqueue(a: A, source: S, tx: *docs.Control, request: control.Request, prefix: S) !void {
    const task = managed.Task{ .root = request.root, .target = request.target, .source = source, .worker = request.worker, .generation = request.generation };
    try task.store(a, tx, try task.key(a, prefix), true);
}

pub fn execute(a: A, server: *Server, identity: http.AuthenticatedIdentity, context: Context, command: local.sql_compiler.TenantPlacement, params: []const std.json.Value) !?S {
    try authorize(server, identity);
    const profile = server.tenantProfile() orelse return error.Forbidden;
    if (command.migration == null and !profile.placement.sql_management and (command.mode != null or !profile.placement.managed_workers)) return error.Forbidden;
    const tenant = switch (command.tenant) {
        .parameter => if (params.len == 1 and params[0] == .string) params[0].string else return error.InvalidSqlParameters,
        .string => |id| if (params.len == 0) id else return error.InvalidSqlParameters,
        else => return error.InvalidSqlParameters,
    };
    if (tenant.len == 0 or tenant.len > 256 or std.mem.indexOfScalar(u8, tenant, 0) != null or !std.unicode.utf8ValidateSlice(tenant)) return error.InvalidSqlParameters;
    const prefix = (try scope.Range.init(a, tenant, null)).from;
    const table = try grants.controlTable(a, server, context, profile.grants_table_id orelse return error.Forbidden);
    const catalog = Catalog{ .server = server, .context = context, .name = table };
    var tx = docs.Control{};
    if (command.migration != null) return migration(a, catalog, identity, command, prefix);
    const mode = if (command.mode) |name| try Mode.parse(name) else null;
    var buffer: [8]Pair = undefined;
    var count: usize = 0;
    for (profile.tables) |entry| {
        const part = entry.partition orelse continue;
        if (part.mode != .catalog or (!part.pooled and !std.mem.eql(u8, part.tenant_id, tenant))) continue;
        const root = entry.replica_source orelse return error.Forbidden;
        if (part.pooled and (profile.partitionFor(root, tenant) orelse return error.Forbidden).table_id != entry.table_id) continue;
        if (count == buffer.len) return error.SqlProgramLimitExceeded;
        const key = try std.fmt.allocPrint(a, "c1/{d}/{s}placement", .{ root, prefix });
        const row = try catalog.read(a, key);
        try tx.observe(a, key, row);
        // Exact slots carry an approved principal in the profile. Pools
        // require explicit per-tenant enrollment by the deployment owner.
        const request = if (row) |doc| try routing.parseRequest(a, doc.json, entry) else control.Request{
            .root = root,
            .target = entry.table_id,
            .generation = 0,
            .mode = .observe,
            .worker = entry.replica_principal orelse return error.Forbidden,
        };
        const fence = try std.fmt.allocPrint(a, "c1/{d}/{s}handoff", .{ root, prefix });
        const sealed = try catalog.read(a, fence);
        try tx.observe(a, fence, sealed);
        const owner = if (sealed) |doc| try std.json.parseFromSliceLeaky(placement.Owner, a, doc.json, .{}) else placement.Owner{ .partition = entry.table_id, .target = root, .epoch = 0, .moved_ms = 0 };
        if (sealed != null and owner.epoch == 0) return error.VersionConflict;
        const dedicated = try owner.dedicated(root, entry.table_id);
        if (mode) |m| if (dedicated and (m.goal == .indexes or m.goal == .retire)) return error.VersionConflict;
        var task: ?managed.Task = null;
        if (profile.placement.managed_workers) {
            const id = try managed.ticketKey(a, false, root, prefix);
            const found = try catalog.read(a, id);
            try tx.observe(a, id, found);
            if (found) |doc| {
                const job = try managed.parse(a, doc);
                if (job.migration or job.root != root or job.target != entry.table_id or job.generation > request.generation) return error.VersionConflict;
                if (job.generation == request.generation and std.mem.eql(u8, job.worker, request.worker)) task = job;
            }
        }
        buffer[count] = .{ .entry = entry, .key = key, .current = request, .owner = owner, .task = task };
        count += 1;
    }
    if (count == 0) return error.Forbidden;
    const pairs = buffer[0..count];
    std.mem.sort(Pair, pairs, {}, less);
    try validateGroup(pairs);
    const first = pairs[0].current;
    if (command.expected) |expected| if (expected != first.generation) return error.VersionConflict;
    if (mode) |m| {
        const missing = profile.placement.managed_workers and for (pairs) |pair| {
            if (pair.task == null or pair.task.?.reason != .none) break true;
        } else false;
        if (missing or first.generation == 0 or first.mode != m.goal or first.text != m.text or first.vector != m.vector) {
            const generation = std.math.add(u64, first.generation, 1) catch return error.VersionConflict;
            // Routing supplies a name hint only. The worker binds both names
            // to the approved immutable table IDs again before every page.
            const names = if (profile.placement.managed_workers) try sources(a, catalog, pairs) else null;
            for (pairs, 0..) |pair, i| {
                var next = pair.current;
                next.generation = @max(generation, pair.entry.partition.?.generation);
                next.mode = m.goal;
                next.text = m.text;
                next.vector = m.vector;
                if (count > 1 and (m.goal == .indexes or m.goal == .retire)) return error.InvalidSqlParameters;
                try tx.put(a, pair.key, next);
                _ = try routing.parseRequest(a, tx.writes.items[tx.writes.items.len - 1].value, pair.entry);
                if (names) |logical| try enqueue(a, logical[i], &tx, next, prefix);
            }
            try authorize(server, identity);
            try tx.commitControl(a, server, context, table);
            return null;
        }
    }
    // SHOW and no-op ALTER have no commit to validate their read set.
    try catalog.recheck(a, tx);
    try authorize(server, identity);
    if (mode != null) return null;
    const status = try a.alloc(Status, count);
    for (pairs, status) |pair, *out| {
        const r = pair.current;
        out.* = .{
            .root = try decimal(a, r.root),
            .target = try decimal(a, r.target),
            .generation = try decimal(a, r.generation),
            .mode = r.mode,
            .text = r.text,
            .vector = r.vector,
            .owner = if (pair.owner.target == r.target) "dedicated" else "shared",
            .epoch = try decimal(a, pair.owner.epoch),
            .phase = if (pair.task) |task| @tagName(task.phase) else if (profile.placement.managed_workers) "idle" else "external",
            .blocked_at = if (pair.task) |p| @tagName(p.stage) else "none",
            .blocked_reason = if (pair.task) |task| if (task.phase == .queued and task.reason == .none) "awaiting_worker" else @tagName(task.reason) else "none",
            .rows_moved = try decimal(a, if (pair.task) |task| task.rows else 0),
        };
    }
    return try std.json.Stringify.valueAlloc(a, status, .{});
}
