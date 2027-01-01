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
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const http = @import("antfly_source_root").antfly_sources.http_server;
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

pub fn requestByteLimit(command: local.sql_compiler.TenantPlacement) usize {
    // Only KEY carries an arbitrary legacy ID. mappingKey checks the
    // decoded limit separately, before addressing the control table.
    const envelope = 8192;
    return if (command.lookup_key) envelope + managed.max_encoded_legacy_key_bytes else envelope;
}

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
        var scratch = std.heap.ArenaAllocator.init(local.sql_memory_budget.reclaimingAllocator(a));
        defer scratch.deinit();
        for (tx.guards.items) |guard| {
            defer _ = scratch.reset(.retain_capacity);
            const row = try self.read(scratch.allocator(), guard.key);
            if (row) |doc| {
                if (guard.expected_version == 0 or doc.version != guard.expected_version or
                    !std.meta.eql(doc.expected_content_digest, guard.expected_content_digest)) return error.VersionConflict;
            } else if (guard.expected_version != 0) return error.VersionConflict;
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

fn logicalPrimaryKey(schema: anytype, owner: S) bool {
    const defs = schema.unique_constraints orelse return false;
    for (defs.value) |def| {
        if (!(def.primary orelse false) or def.where != null or def.without_overlaps_column != null) continue;
        var scoped = false;
        if (def.keys) |keys| {
            for (keys) |key| {
                if (key.expression != null or key.collation != null) return false;
                if (std.mem.eql(u8, key.column orelse return false, owner)) scoped = true;
            }
        } else if (def.columns) |columns| {
            for (columns) |column| if (std.mem.eql(u8, column, owner)) return true;
        }
        return scoped;
    }
    return false;
}

const Writer = struct { schema: u32, generation: u64, epoch: u64, logical_pk: bool };

fn activeWriter(a: A, catalog: Catalog, identity: http.AuthenticatedIdentity, table: local.system_catalog_domain.ResolvedTable, entry: anytype) !Writer {
    var ctx = catalog.context;
    ctx.setting_admin = true;
    ctx.setting_read_principal = identity.username;
    ctx.row_policy_install_authority = true;
    const policies = local.system_catalog_policies;
    const serving = try catalog.server.source.systemCatalog(a, ctx, .{ .policy_snapshot = .{ .table_id = table.table_id, .principal = identity.username, .database = "default" } });
    const snap = try record_reader.parseFromSliceLeaky(policies.Snapshot, a, serving, .{});
    const status = try catalog.server.source.systemCatalog(a, ctx, .{ .policy_publication_status = table.table_id });
    const stamp = try record_reader.parseFromSliceLeaky(?policies.PublicationStamp, a, status, .{}) orelse return error.VersionConflict;
    if (snap.table_id != table.table_id or stamp.phase != .active or stamp.generation != snap.policy_generation or stamp.catalog_epoch != snap.catalog_epoch) return error.VersionConflict;
    try entry.requireServing(snap.policy_generation, snap.catalog_epoch);
    const def = table.query_definition orelse return error.Forbidden;
    const relation = try catalog.server.sql_schema_cache.resolve(catalog.server.sqlPlanCacheIo(), a, def.schema_json, table.table_id, table.name);
    if (relation.schema_version != snap.schema_version) return error.VersionConflict;
    const ordinal = for (relation.columns, 0..) |column, i| {
        if (std.mem.eql(u8, column.name, entry.tenant_column)) break i;
    } else return error.Forbidden;
    for (snap.records) |record| {
        if (record.tenant_writer_version == 1 and record.isTenantBoundaryOn(ordinal, relation.storage_mode == .document, entry.tenant_column)) break;
    } else return error.VersionConflict;
    var validator = try catalog.server.sql_schema_cache.pinValidator(catalog.server.sqlPlanCacheIo(), a, def.schema_json);
    defer validator.deinit();
    const logical_pk = relation.storage_mode == .relational and logicalPrimaryKey(validator.validator().schema, entry.tenant_column);
    return .{ .schema = snap.schema_version, .generation = snap.policy_generation, .epoch = snap.catalog_epoch, .logical_pk = logical_pk };
}

const max_mappings = 32;

const MappingPage = struct {
    ids: [max_mappings]S = undefined,
    items: [max_mappings]managed.Mapping = undefined,
    len: usize = 0,
    bytes: u64 = 0,
    next: S = "",
};

// Completed mappings are immutable. The ready ticket serializes all
// changes to this range, including removal, independent of worker leases.
fn mappingPage(a: A, catalog: Catalog, task: managed.Task, prefix: S, token: S) !MappingPage {
    const lower = try std.fmt.allocPrint(a, "rm1/{d}/{s}", .{ task.root, prefix });
    const upper = try a.dupe(u8, lower);
    upper[upper.len - 1] = '0';
    const tag = try std.fmt.allocPrint(a, "{d}:", .{task.generation});
    var last: S = lower;
    if (token.len != 0) {
        if (!std.mem.startsWith(u8, token, tag)) return error.VersionConflict;
        last = token[tag.len..];
        if (last.len != lower.len + 64 or !std.mem.startsWith(u8, last, lower)) return error.InvalidSqlParameters;
        for (last[lower.len..]) |digit| if (!std.ascii.isHex(digit) or std.ascii.isUpper(digit)) return error.InvalidSqlParameters;
    }
    try catalog.context.ensureActive();
    const transfers = catalog.server.tenantProfile().?.placement.transfers;
    const limit = if (transfers) |b| @min(max_mappings, b.page_rows) else max_mappings;
    const source = catalog.server.table_reads orelse return error.ReadUnavailable;
    const page = (try source.scan(a, catalog.name, last, upper, .{
        .limit = limit,
        // Remote scans request documents through an explicit projection.
        // A scan without fields may return only IDs from the storage owner.
        .include_documents = true,
        .include_all_fields = false,
        .fields = &.{ "old", "new" },
        .inclusive_from = false,
        .exclusive_to = true,
        .execution_deadline_ns = catalog.context.deadline_ns,
        .cancellation = catalog.context.cancellation,
    }, .read_index)) orelse return error.ReadUnavailable;
    var lines = std.mem.tokenizeScalar(u8, page.ndjson, '\n');
    var out = MappingPage{};
    while (lines.next()) |line| {
        if (line.len > 32768 or out.len >= limit) return error.InvalidSqlBackendResponse;
        const row = try record_reader.parseFromSliceLeaky(struct { _id: S, old: S, new: S }, a, line, .{ .ignore_unknown_fields = true });
        if (!std.mem.lessThan(u8, last, row._id) or !scope.Range.accepts(prefix, row.new) or
            !std.mem.eql(u8, row._id, try managed.mappingKey(a, task.root, prefix, row.old))) return error.VersionConflict;
        last = row._id;
        out.ids[out.len] = last;
        out.items[out.len] = .{ .old = row.old, .new = row.new };
        out.bytes += last.len + (try std.json.Stringify.valueAlloc(a, out.items[out.len], .{})).len;
        out.len += 1;
    }
    // A short page can be a shard boundary. Only an empty page is final.
    if (out.len != 0) out.next = try std.mem.concat(a, u8, &.{ tag, last });
    return out;
}

fn mappingLifecycle(a: A, catalog: Catalog, identity: http.AuthenticatedIdentity, command: local.sql_compiler.TenantPlacement, prefix: S, cursor: ?S, id: S, prior: local.api_table_read_source.LookupResponse, previous: managed.Task) !?S {
    var task = previous;
    if (command.physical_id != task.root or command.expected != task.generation or !task.mapped or task.writer_version != 1 or task.phase != .ready) return error.VersionConflict;
    var r = task.retention orelse managed.Retention{ .bytes = if (task.rows == 0) 0 else null };
    var tx = docs.Control{};
    try tx.observe(a, id, prior);
    if (command.mappings) {
        if (r.removed != 0) return error.VersionConflict;
        const page = try mappingPage(a, catalog, task, prefix, cursor orelse return error.InvalidSqlParameters);
        try catalog.recheck(a, tx);
        try authorize(catalog.server, identity);
        return try std.json.Stringify.valueAlloc(a, .{
            .table_id = try decimal(a, task.root),
            .generation = try decimal(a, task.generation),
            .mappings = page.items[0..page.len],
            .page_bytes = try decimal(a, page.bytes),
            .next = page.next,
        }, .{});
    }
    const now: u64 = @intCast(@import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms);
    if (command.retention_seconds) |seconds| {
        if (r.acknowledged_at_ms != 0 or task.rows == 0) return error.VersionConflict;
        const duration = std.math.mul(u64, seconds, 1000) catch return error.InvalidSqlParameters;
        r.acknowledged_at_ms = now;
        r.retain_until_ms = std.math.add(u64, now, duration) catch return error.InvalidSqlParameters;
    } else {
        if (!std.mem.eql(u8, command.mode orelse return error.InvalidSqlParameters, "collect")) return error.InvalidSqlParameters;
        if (r.acknowledged_at_ms == 0 or now < r.retain_until_ms or r.removed == task.rows) return error.VersionConflict;
        const page = try mappingPage(a, catalog, task, prefix, "");
        if (page.len == 0 or page.len > task.rows - r.removed) return error.VersionConflict;
        r.removed += page.len;
        if (r.bytes) |bytes| {
            if (page.bytes > bytes or (r.removed == task.rows) != (page.bytes == bytes)) return error.VersionConflict;
            r.bytes = bytes - page.bytes;
        } else if (r.removed == task.rows) r.bytes = 0;
        tx.deletes = try a.dupe(S, page.ids[0..page.len]);
    }
    task.retention = r;
    task.generation = std.math.add(u64, task.generation, 1) catch return error.VersionConflict;
    // Retain the ready marker for prefix routing, even after the last page.
    try task.persist(a, &tx, id);
    try authorize(catalog.server, identity);
    try tx.commitControl(a, catalog.server, catalog.context, catalog.name);
    return null;
}

fn migration(a: A, catalog: Catalog, identity: http.AuthenticatedIdentity, command: local.sql_compiler.TenantPlacement, prefix: S, old: ?S) !?S {
    const name = @import("tenant_policy.zig").identifier(.{ .string = command.migration.? }) catch return error.InvalidSqlParameters;
    const domain = local.system_catalog_domain;
    const binding = domain.Target{ .database = "default", .namespace = "public", .table = name };
    const data = try catalog.server.source.systemCatalog(a, catalog.context, .{ .resolve_many = .{ .targets = &.{binding}, .include_query_definitions = true } });
    const snapshot = try record_reader.parseFromSliceLeaky(domain.ResolvedMany, a, data, .{});
    if (snapshot.tables.len != 1) return error.Forbidden;
    const table = snapshot.tables[0] orelse return error.Forbidden;
    // Ticket generations are local to a physical table. Check the pin on
    // the same resolution that supplies the ticket key, including no-ops.
    if (command.physical_id) |id| if (id != table.table_id) return error.VersionConflict;
    const entry = try catalog.server.tenantProfile().?.lookup(table.table_id);
    if (table.native_service != null) return error.Forbidden;
    if (command.writer_check) {
        if (!entry.online_rekey and !entry.tenant_keys) return error.Forbidden;
        const live = try activeWriter(a, catalog, identity, table, entry);
        try authorize(catalog.server, identity);
        return try std.json.Stringify.valueAlloc(a, .{ .table_id = try decimal(a, table.table_id), .writer_version = @as(u8, 1), .policy_generation = try decimal(a, live.generation), .catalog_epoch = try decimal(a, live.epoch), .logical_primary_key = live.logical_pk }, .{});
    }
    if (command.lookup_key) {
        const key = old orelse return error.InvalidSqlParameters;
        if (!entry.online_rekey and !entry.tenant_keys) return error.Forbidden;
        const location = try managed.mappingKey(a, table.table_id, prefix, key);
        const found = try catalog.read(a, location);
        const new: ?S = if (found) |row| blk: {
            if (row.json.len > 32768) return error.InvalidConfig;
            const pair = try record_reader.parseFromSliceLeaky(managed.Mapping, a, row.json, .{});
            if (!std.mem.eql(u8, pair.old, key) or !scope.Range.accepts(prefix, pair.new)) return error.VersionConflict;
            break :blk pair.new;
        } else null;
        try authorize(catalog.server, identity);
        return try std.json.Stringify.valueAlloc(a, .{ .table_id = try decimal(a, table.table_id), .new_id = new }, .{});
    }
    const lifecycle = command.mappingLifecycle();
    if (!entry.online_rekey and (!entry.tenant_keys or (command.mode != null and !lifecycle))) return error.Forbidden;
    const id = try managed.ticketKey(a, true, table.table_id, prefix);
    const prior = try catalog.read(a, id);
    const previous = if (prior) |r| try managed.parse(a, r) else null;
    if (previous) |p| if (!p.migration or p.root != table.table_id or p.target != table.table_id or !std.mem.eql(u8, p.source, name)) return error.VersionConflict;
    if (lifecycle) return mappingLifecycle(a, catalog, identity, command, prefix, old, id, prior orelse return error.VersionConflict, previous orelse return error.VersionConflict);
    const generation = if (previous) |p| p.generation else 0;
    if (command.expected) |expected| if (expected != generation) return error.VersionConflict;
    const goal = command.mode orelse {
        const retained = if (previous) |p| p.retention orelse managed.Retention{} else managed.Retention{};
        const count = if (previous) |p| if (p.mapped) p.rows - retained.removed else 0 else 0;
        try authorize(catalog.server, identity);
        return try std.json.Stringify.valueAlloc(a, .{
            .table_id = try decimal(a, table.table_id),
            .generation = try decimal(a, generation),
            .phase = if (previous) |p| @tagName(p.phase) else "idle",
            .blocked_at = if (previous) |p| @tagName(p.stage) else "none",
            .blocked_reason = if (previous) |p| @tagName(p.reason) else "none",
            .rows_moved = try decimal(a, if (previous) |p| p.rows else 0),
            .rows_scanned = try decimal(a, if (previous) |p| p.scanned else 0),
            .legacy_rows = try decimal(a, if (previous) |p| p.legacy else 0),
            .logical_primary_key = if (previous) |p| p.logical_pk else false,
            .mapping_count = try decimal(a, count),
            .mapping_bytes = if (count == 0) @as(?S, "0") else if (retained.bytes) |v| try decimal(a, v) else null,
            .acknowledged_at_ms = try decimal(a, retained.acknowledged_at_ms),
            .retain_until_ms = try decimal(a, retained.retain_until_ms),
            .mappings_removed = try decimal(a, retained.removed),
            .id_mapping = if (previous) |p| p.mapped else false,
            .writer_version = if (previous) |p| p.writer_version else 0,
        }, .{});
    };
    const cancel = std.mem.eql(u8, goal, "canceled");
    const preflight = std.mem.eql(u8, goal, "preflight");
    const mapped = std.mem.eql(u8, goal, "running_mapped");
    if (!cancel and !preflight and !mapped and !std.mem.eql(u8, goal, "running")) return error.InvalidSqlParameters;
    if (cancel and command.worker != null) return error.InvalidSqlParameters;
    const worker = command.worker orelse if (previous) |p| p.worker else return error.InvalidSqlParameters;
    if (worker.len > 256 or std.mem.indexOfScalar(u8, worker, 0) != null or
        !((std.mem.startsWith(u8, worker, "basic:") and worker.len > 6) or (std.mem.startsWith(u8, worker, "api-key:") and worker.len > 8))) return error.InvalidSqlParameters;
    if (previous) |p| {
        if (p.writer_version == 1) {
            if (cancel and p.phase == .canceled) return null;
            if (!cancel and p.phase != .canceled and p.preflight == preflight and p.mapped == mapped and std.mem.eql(u8, worker, p.worker) and p.reason == .none) return null;
            if (p.phase == .ready or (!cancel and p.active() and p.reason == .none)) return error.VersionConflict;
            if (!cancel and p.rows != 0 and (preflight or p.mapped != mapped)) return error.VersionConflict;
        }
    }
    var task = previous orelse managed.Task{ .root = table.table_id, .target = table.table_id, .source = name, .worker = worker, .generation = 0, .migration = true };
    task.generation = std.math.add(u64, generation, 1) catch return error.VersionConflict;
    task.phase = if (cancel) .canceled else .inspecting;
    task.reason = .none;
    task.stage = .none;
    task.worker = worker;
    task.instance = "";
    task.grant_digest = "";
    task.grant_version = 0;
    // A resumed job can use a successor policy or schema. Rescan from
    // the beginning. Already moved rows keep their physical identity.
    task.after = "";
    if (!cancel) {
        const live = try activeWriter(a, catalog, identity, table, entry);
        task.logical_pk = live.logical_pk;

        if (!task.logical_pk and !mapped and !preflight) return error.VersionConflict;
        task.writer_version = 1;
        task.preflight = preflight;
        task.mapped = mapped;
        task.scanned = 0;
        task.legacy = 0;
        task.schema = live.schema;
        task.policy = live.generation;
        task.epoch = live.epoch;
    }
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
    const snapshot = try record_reader.parseFromSliceLeaky(domain.ResolvedMany, a, data, .{});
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
    if (command.maintenance_stats) {
        if (params.len != 0) return error.InvalidSqlParameters;
        return try std.json.Stringify.valueAlloc(a, @import("../../../storage/wal_runtime.zig").processWriteTotals(), .{});
    }
    if (command.migration == null and !profile.placement.sql_management and (command.mode != null or !profile.placement.managed_workers)) return error.Forbidden;
    if (command.writer_check) {
        if (params.len != 0 or command.mode != null or command.migration == null) return error.InvalidSqlParameters;
        return migration(a, .{ .server = server, .context = context, .name = "" }, identity, command, "", null);
    }
    const tenant = switch (command.tenant) {
        .parameter => if (params.len == @as(usize, if (command.lookup_key or command.mappings) 2 else 1) and params[0] == .string) params[0].string else return error.InvalidSqlParameters,
        .string => |id| if (params.len == 0) id else return error.InvalidSqlParameters,
        else => return error.InvalidSqlParameters,
    };
    if (tenant.len == 0 or tenant.len > 256 or std.mem.indexOfScalar(u8, tenant, 0) != null or !std.unicode.utf8ValidateSlice(tenant)) return error.InvalidSqlParameters;
    const prefix = (try scope.Range.init(a, tenant, null)).from;
    const table = try grants.controlTable(a, server, context, profile.grants_table_id orelse return error.Forbidden);
    const catalog = Catalog{ .server = server, .context = context, .name = table };
    var tx = docs.Control{};
    if (command.migration != null) return migration(a, catalog, identity, command, prefix, if (command.lookup_key or command.mappings) if (params[1] == .string) params[1].string else return error.InvalidSqlParameters else null);
    const mode = if (command.mode) |name| try Mode.parse(name) else null;
    // As in partitionFor, an exact slot (even a non-catalog one) shadows
    // the pool for that root. Index the matches once for sparse profiles.
    var exact: std.AutoHashMapUnmanaged(u64, void) = .empty;
    defer exact.deinit(a);
    // A scoped SHOW follows only the requested root and its declared
    // group. It must still validate every member and the complete read set.
    var roots: [8]u64 = undefined;
    var end = profile.tables.len;
    if (command.placement_root) |root| {
        roots[0] = root;
        end = 1;
    } else {
        for (profile.tables) |entry| {
            const part = entry.partition orelse continue;
            if (!part.pooled and std.mem.eql(u8, part.tenant_id, tenant))
                try exact.put(a, entry.replica_source orelse return error.Forbidden, {});
        }
    }
    var scratch = std.heap.ArenaAllocator.init(local.sql_memory_budget.reclaimingAllocator(a));
    defer scratch.deinit();
    var buffer: [8]Pair = undefined;
    var count: usize = 0;
    var index: usize = 0;
    while (index < end) : (index += 1) {
        const entry = if (command.placement_root != null)
            profile.partitionFor(roots[index], tenant) orelse continue
        else
            profile.tables[index];
        const part = entry.partition orelse continue;
        if (part.mode != .catalog or (!part.pooled and !std.mem.eql(u8, part.tenant_id, tenant))) continue;
        const root = entry.replica_source orelse return error.Forbidden;
        if (part.pooled and exact.contains(root)) continue;
        const key = try std.fmt.allocPrint(a, "c1/{d}/{s}placement", .{ root, prefix });
        defer _ = scratch.reset(.retain_capacity);
        const row = try catalog.read(scratch.allocator(), key);
        try tx.observe(a, key, row);
        // Missing pooled rows are templates, not enrollments. Keep their
        // absence in the read set so concurrent provisioning conflicts.
        if (part.pooled and row == null) continue;
        if (count == buffer.len) return error.SqlProgramLimitExceeded;
        const request = if (row) |doc| blk: {
            if (doc.json.len > routing.max_request_bytes) return error.Forbidden;
            break :blk try routing.parseRequest(a, try a.dupe(u8, doc.json), entry);
        } else control.Request{
            .root = root,
            .target = entry.table_id,
            .generation = 0,
            .mode = .observe,
            .worker = entry.replica_principal orelse return error.Forbidden,
        };
        if (command.placement_root != null and index == 0) {
            // parseRequest requires a nonempty membership to contain this
            // pair exactly once and caps the entire group at eight roots.
            for (request.members) |member| {
                if (member.root == root) continue;
                roots[end] = member.root;
                end += 1;
            }
        }
        const fence = try std.fmt.allocPrint(a, "c1/{d}/{s}handoff", .{ root, prefix });
        const sealed = try catalog.read(a, fence);
        try tx.observe(a, fence, sealed);
        const owner = if (sealed) |doc| try record_reader.parseFromSliceLeaky(placement.Owner, a, doc.json, .{}) else placement.Owner{ .partition = entry.table_id, .target = root, .epoch = 0, .moved_ms = 0 };
        if (sealed != null and owner.epoch == 0) return error.VersionConflict;
        const dedicated = try owner.dedicated(root, entry.table_id);
        if (mode) |m| {
            if (dedicated and (m.goal == .indexes or m.goal == .retire)) return error.VersionConflict;
            if (m.goal == .indexes and !(try profile.lookup(root)).adaptive_search) return error.InvalidSqlParameters;
        }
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
    stable_sort.sort(Pair, pairs, {}, less);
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
