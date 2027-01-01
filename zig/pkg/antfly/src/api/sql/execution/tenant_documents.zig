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

//! The public document profile is a separate dispatcher. No rejected or
//! unsupported operation can fall through to an unrestricted route.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const http = @import("antfly_source_root").antfly_sources.http_server;
const helpers = @import("../../http_route_helpers.zig");
const sql = @import("execution.zig");
const jobs = @import("tenant_jobs.zig");
const delivery = @import("tenant_delivery.zig");
const postings = @import("tenant_postings.zig");
const adaptive = @import("tenant_adaptive.zig");
const grants = @import("tenant_grant.zig");
const quota = @import("tenant_quota.zig");
const profile = local.common_config.TenantProfile;
const authority = @import("../../../usermgr/mod.zig").row_policy_authority;
const scope = authority.tenant_scope;
const A = std.mem.Allocator;
const S = []const u8;
const Json = std.json.Value;
const Server = http.ApiHttpServer;
const Context = local.api_operation.RequestContext;
const Table = local.sql_catalog.Table;

pub const sql_mutation_limit = (local.sql_runtime.Limits{}).mutation_rows;
const event_keys = log.event_keys;
pub const Operation = enum { lookup, scan, query, batch, search, changes, export_page, restore, native_job, transaction, raw_changes, insert, update, delete, reindex, transform, submit_job, job_status, cancel_job, sync_replica, cutover };
pub const Route = struct {
    op: Operation,
    tool_grant: ?grants.Cut = null,
    table: S,
    key: S = "",
    program: ?*const local.sql_compiler.Compiled = null,
    point_program: ?*const local.sql_compiler.Compiled = null,
    params: []const Json = &.{},
    attempt: ?jobs.Attempt = null,
    admission: ?*?Server.TenantLease = null,
    // Nested tool calls consume the enclosing lease before revalidating
    // the result. Until then the caller owns cleanup on any early return.
    quota_lease: ?*?quota.Lease = null,
    source_streams: []const Stream = &.{},
    pub fn maintenance(self: Route) bool {
        return switch (self.op) {
            .transaction, .restore, .native_job, .export_page, .raw_changes, .submit_job, .job_status, .cancel_job, .sync_replica, .cutover => true,
            else => false,
        };
    }
    pub fn sqlWrite(self: Route) bool {
        return self.op == .insert or self.op == .update or self.op == .delete;
    }

    /// Set DML and the point fast path both observe the visible preimage.
    /// Only the SQL planner can create these operations.
    pub fn sqlRequirement(self: Route) !authority.MutationRequirement {
        return switch (self.op) {
            .insert => .insert_select,
            .update => .update_select,
            .delete => .delete_select,
            else => error.Forbidden,
        };
    }
};
pub const Response = struct {
    body: S,
    status: u16 = 200,
    version: ?u64 = null,
    affected: usize = 0,
    outcome: ?@import("antfly_metadata_openapi").types.SQLMutationOutcome = null,
    ndjson: bool = false,
    sql_result: bool = false,
    pending_job: ?S = null,
};
fn eq(a: S, b: S) bool {
    return std.mem.eql(u8, a, b);
}

pub fn route(path: S, post: bool) ?Route {
    if (!std.mem.startsWith(u8, path, "/tables/")) return null;
    var parts = std.mem.splitScalar(u8, path["/tables/".len..], '/');
    const table = parts.next() orelse return null;
    const op = parts.next() orelse return null;
    if (table.len == 0) return null;
    if (!post) {
        if (!eq(op, "documents")) return null;
        const key = parts.next() orelse return null;
        if (key.len == 0 or parts.next() != null) return null;
        return .{ .op = .lookup, .table = table, .key = key };
    }
    if (parts.next() != null) return null;
    return .{ .op = if (eq(op, "documents")) .scan else if (eq(op, "query")) .query else if (eq(op, "batch")) .batch else return null, .table = table };
}

pub const Access = struct {
    a: A,
    server: *Server,
    // All accesses in a statement borrow its identity. Projecting another
    // table can replace both the permissions and the catalog alias slices.
    caller: *const http.AuthenticatedIdentity,
    context: Context,
    tenant: S,
    bounds: scope.Range,
    table: Table,
    entry: profile.Table,
    proof: S,
    grant: grants.Cut,
    filter: ?S,
    owner_pin: ?@import("tenant_routing.zig").Pin = null,

    /// Signing can replace the proof captured earlier in the SQL session.
    /// Keep its database and admission time together through prepare and replay.
    pub fn bindWriteProof(self: *const Access, a: A, target: *local.api_distributed_txn_contract.TableCommitRequest, purpose: authority.Purpose) !void {
        const database = "default";
        if (!std.mem.eql(u8, target.table_name, self.table.physical_name)) return error.Forbidden;
        const admission = try self.server.rowPolicyWriteAdmission(a, self.context, self.table.id, self.table.physical_name, database, self.table.schema_version, purpose) orelse return error.Forbidden;
        target.row_policy_principal_proof = admission.proof;
        target.row_policy_database = database;
        target.row_policy_admitted_at_seconds = admission.admitted_at_seconds;
    }

    /// Temporary pages must be reclaimable between reads while sharing
    /// admission with the request's retained rows and commit buffers.
    pub fn scratchAllocator(self: *const Access) A {
        return local.sql_memory_budget.reclaimingAllocator(self.a);
    }

    pub fn rule(self: Access) profile.placement_types.Rule {
        return self.server.tenantProfile().?.placement.forTenant(self.tenant);
    }

    pub fn key(self: Access, id: S) !void {
        if (!scope.Range.accepts(self.bounds.from, id)) return error.Forbidden;
    }

    pub fn lookup(self: Access, id: S, query: S) !Response {
        try self.key(id);
        const opts = try helpers.parseLookupOptions(self.a, query);
        var options = opts.opts;
        options.preserve_json_numbers = true;
        options.row_policy_principal_proof = self.proof;
        options.row_policy_database = "default";
        const row = (try self.server.lookupVisibleDocument(self.a, self.server.table_reads orelse return error.ReadUnavailable, self.table.physical_name, id, options, .read_index, self.context, self.caller.*)) orelse return .{ .body = "{\"error\":\"not found\"}", .status = 404 };
        return .{ .body = row.json, .version = row.version };
    }

    pub fn scan(self: Access, body: S, all: bool) !S {
        var request = try helpers.parseScanKeysRequest(self.a, if (body.len == 0) "{}" else body);
        if (request.opts.isRelational() or request.opts.artifact_view != .descriptive) return error.Forbidden;
        if (request.from.len == 0) {
            request.from = self.bounds.from;
            request.opts.inclusive_from = true;
        } else if (!std.mem.startsWith(u8, request.from, self.bounds.from)) return error.Forbidden;
        if (request.to.len == 0 or eq(request.to, self.bounds.to)) {
            if (request.to.len != 0 and !request.opts.exclusive_to) return error.Forbidden;
            request.to = self.bounds.to;
            request.opts.exclusive_to = true;
        } else if (!std.mem.startsWith(u8, request.to, self.bounds.from)) return error.Forbidden;
        if (request.opts.limit > 4096) return error.SqlProgramLimitExceeded;
        if (request.opts.limit == 0) request.opts.limit = 4096;
        if (all) {
            request.opts.include_documents = true;
            request.opts.include_all_fields = true;
            request.opts.limit = local.sql_runtime.tenant_retrieval.row_limit + 1;
        }
        request.opts.row_policy_principal_proof = self.proof;
        request.opts.row_policy_database = "default";
        request.opts.execution_deadline_ns = self.context.deadline_ns;
        request.opts.cancellation = self.context.cancellation;
        if (self.filter) |value| try http.injectRowFilterIntoScanRequest(self.a, &request, value);
        const source = self.server.table_reads orelse return error.ReadUnavailable;
        const result = (try source.scan(self.a, self.table.physical_name, request.from, request.to, request.opts, .read_index)) orelse return error.ReadUnavailable;
        if (all and std.mem.countScalar(u8, result.ndjson, '\n') > local.sql_runtime.tenant_retrieval.row_limit) return error.SqlProgramLimitExceeded;
        return result.ndjson;
    }
};

pub fn bindAccess(a: A, adapter: *sql.Adapter, req: Route, before: grants.Cut, tenant: S, bounds: scope.Range, name: S) !Access {
    const server = adapter.server;
    const config = server.tenantProfile() orelse return error.Forbidden;
    const active = adapter.context;
    const caller = if (adapter.identity.*) |*value| value else return error.Forbidden;
    const tables = try adapter.resolveMany(a, &.{.{ .database = "default", .namespace = "public", .table = name }}, .read);
    if (tables.len != 1) return error.Forbidden;
    const table = tables[0];
    const entry = try config.lookup(table.id);
    if (entry.native_sql_writes) {
        const migration = req.op == .native_job and req.attempt != null and req.attempt.?.task != null and req.attempt.?.task.?.migration and entry.online_rekey;
        if (!migration and (!req.sqlWrite() or req.attempt != null)) return error.Forbidden;
    } else if (table.storage_mode != .document or !entry.document_api or !entry.tenant_keys or entry.audience_scoped or entry.shared_reference) return error.Forbidden;
    try adapter.verify(a, table);
    const pin = if (adapter.tenant_policies) |cuts| cuts.owners.get(entry.replica_source orelse table.id) else null;
    if (caller.gateway_policy) |*gateway| {
        const logical = if (entry.partition != null) entry.replica_source.? else table.id;
        const source = try config.lookup(logical);
        gateway.admitted_table = null;
        if (req.sqlWrite()) {
            if (!config.gateway_sql_writes or before.version == 0 or !before.gateway_sql_writes or gateway.write_table != logical or req.attempt != null or
                !(entry.sql_set_writes or entry.native_sql_writes) or !(source.sql_set_writes or source.native_sql_writes) or
                (entry.partition != null and (pin == null or pin.?.active != table.id)) or
                !try http.tablePermissionCurrentlyAllowed(caller.*, name, .write)) return error.Forbidden;
            gateway.admitted_table = table.id;
        }
    }
    const proof = try server.rowPolicyReadProof(a, caller, active, table.id, table.physical_name, "default", table.schema_version) orelse return error.Forbidden;
    if (pin != null and (req.sqlWrite() or req.op == .batch) and !try http.tablePermissionCurrentlyAllowed(caller.*, name, .write)) return error.Forbidden;
    return Access{ .a = a, .server = server, .context = active, .caller = caller, .tenant = tenant, .bounds = bounds, .table = table, .entry = entry, .proof = proof, .grant = before, .filter = try http.resolveEffectiveRowFilterJson(a, caller.*, table.physical_name), .owner_pin = pin };
}

pub fn execute(a: A, server: *Server, identity: *?http.AuthenticatedIdentity, context: Context, req: Route, query: S, body: S) !Response {
    // Binding a table may replace the permission array when it adds
    // physical aliases. Keep one owner and observe its updated slice.
    const caller = if (identity.*) |*value| value else return error.Forbidden;
    if (body.len > 2 << 20 or query.len > 8192) return error.SqlProgramLimitExceeded;
    if (req.op != .lookup and query.len > 0) return error.InvalidQueryRequest;
    const config = server.tenantProfile() orelse return error.Forbidden;
    const name = try @import("../catalog/tenant_policy.zig").identifier(.{ .string = req.table });
    if (caller.tenant_session.len == 0 or !try http.tablePermissionCurrentlyAllowed(caller.*, name, .read)) return error.Forbidden;
    const tenant = try scope.selected(a, caller.metadata_json) orelse return error.Forbidden;
    const bounds = try scope.Range.init(a, tenant, null);
    // Reuse only an actual ingress lease. The operation name alone
    // cannot distinguish a nested SQL dispatch from a worker or tool.
    var lease = if (req.admission != null and req.admission.?.* != null) null else if (req.attempt != null and req.attempt.?.task != null) try server.tenant_admission.acquireMaintenance(server.owner_alloc, tenant, config) else try server.tenant_admission.acquireRequest(server.owner_alloc, tenant, config);
    defer if (lease) |slot| slot.release();
    var active = try context.platformDeadline();
    const limits = config.placement.forTenant(tenant).limits;
    if (limits.timeout_ms) |ms| {
        const deadline = @import("antfly_platform").time.monotonicNs() +| @as(u64, ms) * std.time.ns_per_ms;
        active.deadline_ns = @min(active.deadline_ns orelse deadline, deadline);
    }
    const background = switch (req.op) {
        .job_status, .cancel_job => false,
        else => req.maintenance() or req.op == .reindex or req.attempt != null,
    };
    var maintenance = if (limits.maintenance_concurrency != null and background)
        try server.tenant_maintenance.acquire(server.owner_alloc, tenant, limits.maintenance_concurrency.?)
    else
        null;
    defer if (maintenance) |slot| slot.release();
    const before = try grants.capture(a, server, caller.*, active);
    if (req.tool_grant) |cut| {
        try cut.recheck(before);
        if (!config.tenant_tools or !before.tenant_tools) return error.Forbidden;
        switch (req.op) {
            .lookup, .query => {},
            .batch => if (!before.tenant_tool_writes) return error.Forbidden,
            else => return error.Forbidden,
        }
    }
    var local_quota: ?quota.Lease = null;
    defer if (local_quota) |q| q.release() catch {};
    const held = req.quota_lease orelse &local_quota;
    if (held.* == null) held.* = try quota.Lease.acquire(a, server, caller.*, active);
    if (held.*) |q| active.deadline_ns = @min(active.deadline_ns orelse q.deadline, q.deadline);
    var cuts: sql.Adapter.TenantPolicies = .{ .allocator = a };
    var adapter: sql.Adapter = .{ .server = server, .identity = identity, .context = active, .tenant_policies = &cuts };
    const access = try bindAccess(a, &adapter, req, before, tenant, bounds, name);
    const table = access.table;
    const start = @import("antfly_platform").time.monotonicNs();
    // Reserve before execution. This independent gate can shed expensive
    // work without consuming every slot available for point lookups.
    const weighted = config.placement.document_units != null or limits.document_units != null;
    const base_units: u16 = @intCast(1 + (body.len -| 1) / 65536);
    var units = if (weighted and req.op != .query and req.op != .search)
        try server.tenant_document_units.acquireUnits(server.owner_alloc, tenant, limits.document_units, config.placement.document_units, base_units + @as(u16, if (background) 3 else if (req.op == .lookup) 0 else 1))
    else
        null;
    defer if (units) |slot| slot.release();
    var work: profile.placement_types.control.Work = .{};
    const response: Response = switch (req.op) {
        .lookup => try access.lookup(req.key, query),
        .scan => .{ .body = try access.scan(body, false), .ndjson = true },
        .query, .search => blk: {
            const engine = local.sql_runtime.tenant_retrieval.document_search;
            const input = try engine.Input.parse(a, body, req.op == .search, name);
            if (weighted) {
                const extra: u16 = if (input == .query and input.query.vector != null) 3 else 1;
                units = try server.tenant_document_units.acquireUnits(server.owner_alloc, tenant, limits.document_units, config.placement.document_units, base_units + extra);
            }
            if (input == .query) {
                const q = input.query;
                work.text_queries = @intFromBool(q.full_text != null or q.text != null);
                work.vector_queries = @intFromBool(q.vector != null);
                if (q.full_text != null and access.entry.native_text_index == null and !(access.entry.partitioned and access.entry.adaptive_search)) return error.Forbidden;
                if (q.index_stats and (!access.entry.adaptive_search or req.tool_grant != null or !try wholeTenant(access, &cuts))) return error.Forbidden;
                if (access.entry.adaptive_search and (q.indexed or q.index_stats or q.full_text != null or
                    (q.text != null and q.vector == null and q.query == null and q.filter_query == null)))
                    break :blk .{ .body = try adaptive.query(access, input, name, try wholeTenant(access, &cuts), &adapter, &work) };
            }
            const rows = if (input == .query and input.query.indexed)
                try postings.candidates(access, input.query)
            else
                try access.scan(try input.scanBody(a), true);
            break :blk .{ .body = try engine.run(a, rows, input, tenant, bounds.from, access.entry.tenant_column, name, active) };
        },
        .batch, .insert, .update, .delete, .reindex, .transform, .restore, .native_job, .transaction => try mutate(access, &cuts, &adapter, req, body),
        .changes => try changes(access, body),
        .export_page, .raw_changes => try delivery.read(access, &cuts, req.op, body),
        .submit_job, .job_status, .cancel_job, .sync_replica, .cutover => try mutate(access, &cuts, &adapter, req, body),
    };
    if (limits.result_bytes != null and response.body.len > limits.result_bytes.? and (req.op == .query or req.op == .search or req.op == .scan or req.op == .lookup)) return error.SqlProgramLimitExceeded;
    if (config.placement.transfers) |budget| if (budget.meter_reads and req.attempt == null and (req.op == .lookup or req.op == .scan or req.op == .search or req.op == .query)) {
        work.reads = 1;
        work.read_bytes = response.body.len;
        work.service_us = (@import("antfly_platform").time.monotonicNs() -| start) / std.time.ns_per_us;
        @import("tenant_controller.zig").record(access, work) catch {};
    };
    if (held.*) |q| {
        held.* = null;
        q.release() catch |err| return if (req.quota_lease != null) error.TenantQuotaUnavailable else err;
    }
    try adapter.verify(a, table);
    try cuts.validate(&adapter);
    try before.recheck(try grants.capture(a, server, caller.*, active));
    if (req.op == .raw_changes) try delivery.authorizeReplication(access, &cuts);
    if (response.pending_job) |id| {
        if (units) |slot| slot.release();
        units = null;
        // The worker takes its own leases. Let it run even with a per-tenant
        // concurrency limit of one, including on a synchronous runtime.
        if (maintenance) |slot| slot.release();
        maintenance = null;
        if (lease) |slot| slot.release();
        lease = null;
        if (req.admission) |held_slot| {
            if (held_slot.*) |slot| slot.release();
            held_slot.* = null;
        }
        jobs.schedule(access, id) catch |err| {
            std.log.warn("tenant job scheduling deferred err={s}", .{@errorName(err)});
        };
    }
    return response;
}

fn wholeTenant(x: Access, cuts: *sql.Adapter.TenantPolicies) !bool {
    const cut = cuts.cuts.get(x.table.id) orelse return error.Forbidden;
    return cut.whole_tenant and x.filter == null;
}

// Private invalidations never contain payloads. A ring reader that fell
// behind must rescan. Durable streams keep each sequence separately. The
// head CAS serializes the writes for a (physical table, tenant) stream.
const log = local.sql_runtime.tenant_retrieval.document_search.change_log;
pub const Stream = struct {
    name: S,
    prefix: S,
    head: S,
    state: log.Head = .{},
    version: u64 = 0,
    digest: ?[32]u8 = null,
    // Deleted IDs stay in private control storage. Public delivery exposes
    // only invalidate, since a deleted image cannot be reauthorized.
    pub const Event = struct { sequence: u64, keys: []const S, invalidate: bool, deleted: ?[]const S = null };
    const Delivery = struct { sequence: u64, keys: []const S, invalidate: bool, documents: ?Json };
    pub fn open(x: Access) !Stream {
        if (!x.entry.document_writes or x.grant.version == 0) return error.Forbidden;
        const name = try grants.controlTable(x.a, x.server, x.context, x.server.tenantProfile().?.grants_table_id orelse return error.Forbidden);
        const prefix = try std.fmt.allocPrint(x.a, "c1/{d}/{s}", .{ x.table.id, x.bounds.from });
        const key = try std.fmt.allocPrint(x.a, "{s}head", .{prefix});
        var stream: Stream = .{ .name = name, .prefix = prefix, .head = key };
        if (try read(x, name, key)) |doc| {
            if (doc.version == 0) return error.Forbidden;
            stream.state = try record_reader.parseFromSliceLeaky(log.Head, x.a, doc.json, .{});
            if (stream.state.sequence == 0) return error.Forbidden;
            stream.digest = doc.expected_content_digest orelse return error.Forbidden;
            stream.version = doc.version;
        }
        try stream.state.admit(x.entry.durable_changes, x.entry.search_index);
        if (stream.state.search) |state| {
            if (!x.entry.adaptive_search or !stream.state.indexed or !state.valid(stream.state.sequence)) return error.Forbidden;
            if (state.through.len != 0) try x.key(state.through);
        }
        try stream.state.admitRaw(x.entry.raw_changes);
        return stream;
    }
    pub fn read(x: Access, name: S, id: S) !?local.api_table_read_source.LookupResponse {
        try x.context.ensureActive();
        return (x.server.table_reads orelse return error.ReadUnavailable).lookup(x.a, name, id, .{ .include_primary_digest = true, .preserve_json_numbers = true, .retry_remote_read_index = true, .execution_deadline_ns = x.context.deadline_ns, .cancellation = x.context.cancellation }, .read_index);
    }
};

pub const Predicate = local.storage_db_types.TransactionVersionPredicate;
pub const Batch = struct { inserts: Json = .{ .object = .empty }, deletes: []const S = &.{}, sync_level: enum { write } = .write };

pub fn pointMutation(x: Access, req: Route, body: S, guard: *Predicate) !?Batch {
    try x.key(req.key);
    var data: Batch = .{};
    var doc: Json = .{ .object = .empty };
    guard.* = .{ .key = req.key, .expected_version = 0, .unique_absence = req.op == .insert };
    if (req.sqlWrite()) guard.row_policy_requirement = try req.sqlRequirement();
    if (req.op != .insert) {
        const row = (try x.server.lookupVisibleDocument(x.a, x.server.table_reads orelse return error.ReadUnavailable, x.table.physical_name, req.key, .{
            .row_policy_principal_proof = x.proof,
            .row_policy_database = "default",
            .include_primary_digest = true,
            .preserve_json_numbers = true,
        }, .read_index, x.context, x.caller.*)) orelse return null;
        guard.expected_version = row.version;
        guard.expected_content_digest = row.expected_content_digest orelse return error.Forbidden;
        if (req.op == .delete) {
            data.deletes = try x.a.dupe(S, &.{req.key});
            return data;
        }
        doc = try std.json.parseFromSliceLeaky(Json, x.a, row.json, .{ .parse_numbers = false });
        if (doc != .object) return error.InvalidQueryRequest;
        _ = doc.object.orderedRemove("_id");
    }
    const patch = try std.json.parseFromSliceLeaky(Json, x.a, body, .{ .parse_numbers = false });
    if (patch != .object) return error.InvalidQueryRequest;
    for (patch.object.keys(), patch.object.values()) |name, value| try doc.object.put(x.a, name, value);
    try data.inserts.object.put(x.a, req.key, doc);
    return data;
}

pub fn loadGuarded(x: Access, table: S, keys: []const S, observed: []Predicate) !Batch {
    var items: Batch = .{};
    for (keys, observed) |key, *guard| {
        if (items.inserts.object.contains(key)) return error.InvalidQueryRequest;
        const item = (try pointMutation(x, .{ .op = .reindex, .table = table, .key = key }, "{}", guard)) orelse return error.Forbidden;
        try items.inserts.object.put(x.a, key, item.inserts.object.get(key).?);
    }
    return items;
}

fn mutate(x: Access, cuts: *sql.Adapter.TenantPolicies, adapter: *sql.Adapter, req: Route, body: S) !Response {
    const name = (x.table.scope orelse return error.Forbidden).name;
    // Gateway writes always use the set writer, including point statements.
    // That writer checks the grant in the transaction and signs only SQL DML.
    if (x.caller.gateway_policy) |gateway| {
        if (gateway.admitted_table != x.table.id or !req.sqlWrite() or x.filter != null) return error.Forbidden;
        var route_sql = req;
        route_sql.program = req.program orelse req.point_program orelse return error.Forbidden;
        return @import("tenant_set.zig").execute(x, cuts, adapter, route_sql);
    }
    if (x.entry.online_rekey and req.op == .native_job) {
        const attempt = req.attempt orelse return error.Forbidden;
        try attempt.check(x);
        return @import("tenant_rekey.zig").advance(x, cuts, adapter, attempt);
    }
    if (x.entry.native_sql_writes and req.sqlWrite()) {
        if (x.filter != null or !try http.tablePermissionCurrentlyAllowed(x.caller.*, name, .write)) return error.Forbidden;
        var route_sql = req;
        route_sql.program = req.program orelse req.point_program orelse return error.Forbidden;
        return @import("tenant_set.zig").execute(x, cuts, adapter, route_sql);
    }
    if (!x.entry.document_writes or x.filter != null or !try http.tablePermissionCurrentlyAllowed(x.caller.*, name, .write)) return error.Forbidden;
    if (req.attempt) |attempt| try attempt.check(x);
    switch (req.op) {
        .transaction => return @import("tenant_transaction.zig").execute(x, cuts, adapter, req.table, body),
        .restore => return delivery.restore(x, cuts, adapter, req, body),
        .native_job => return delivery.nativeJob(x, cuts, adapter, req, body),
        .submit_job, .job_status, .cancel_job => return jobs.command(x, adapter, req, body),
        .sync_replica, .cutover => return @import("tenant_replica.zig").advance(x, cuts, adapter, req, body),
        else => {},
    }
    if (req.program != null) {
        if (!x.entry.sql_set_writes) return error.Forbidden;
        return @import("tenant_set.zig").execute(x, cuts, adapter, req);
    }
    var guards: []const Predicate = &.{};
    const data = if (req.sqlWrite()) blk: {
        if (!x.entry.sql_writes) return error.Forbidden;
        const guard = try x.a.create(Predicate);
        guards = guard[0..1];
        break :blk (try pointMutation(x, req, body, guard)) orelse return .{ .body = "" };
    } else if (req.op == .reindex or req.op == .transform) blk: {
        const keys = if (req.op == .transform)
            (req.attempt orelse return error.Forbidden).record.input.keys
        else page: {
            if (!x.entry.search_index) return error.Forbidden;
            const page = record_reader.parseFromSliceLeaky(struct { keys: []const S }, x.a, body, .{}) catch return error.InvalidQueryRequest;
            break :page page.keys;
        };
        if (keys.len == 0 or keys.len > 128) return error.InvalidQueryRequest;
        const observed = try x.a.alloc(Predicate, keys.len);
        guards = observed;
        var items = try loadGuarded(x, req.table, keys, observed);
        if (req.op == .transform) try jobs.transform(x, req.attempt.?, &items);
        break :blk items;
    } else record_reader.parseFromSliceLeaky(Batch, x.a, body, .{ .parse_numbers = false }) catch return error.InvalidQueryRequest;
    return commitBatch(x, cuts, adapter, req, data, guards, try Stream.open(x), &.{});
}

// All control records share the private grants table. Extend the transaction
// with a job acknowledgment or replica progress without another commit.
pub const Control = struct {
    writes: std.ArrayList(local.storage_db_types.BatchWrite) = .empty,
    guards: std.ArrayList(Predicate) = .empty,
    deletes: []const S = &.{},

    pub fn init(x: Access) !Control {
        var c = Control{};
        try c.guards.append(x.a, .{ .key = x.grant.grant_key, .expected_version = x.grant.version, .expected_content_digest = x.grant.grant_digest orelse return error.Forbidden });
        return c;
    }
    pub fn pinVersion(self: *Control, a: A, key: S, version: u64, digest: ?[32]u8) !void {
        if ((version == 0) != (digest == null)) return error.Forbidden;
        // Version zero already asserts absence. A concurrent publication
        // invalidates the observation, just like changing an existing head.
        // Only user row inserts should report a SQL unique violation.
        try self.guards.append(a, .{ .key = key, .expected_version = version, .expected_content_digest = digest });
    }
    pub fn pin(self: *Control, a: A, stream: Stream) !void {
        try self.pinVersion(a, stream.head, stream.version, stream.digest);
    }
    // A joined source can switch without changing the old stream head.
    // Include its route in the transaction alongside the source heads.
    pub fn pinOwners(self: *Control, a: A, cuts: *sql.Adapter.TenantPolicies, control: S, already_pinned: ?u64) !void {
        var it = cuts.owners.valueIterator();
        while (it.next()) |owner| {
            if (already_pinned == owner.active) continue;
            if (!std.mem.eql(u8, owner.control, control)) return error.Forbidden;
            try self.pinVersion(a, owner.key, owner.version, owner.digest);
        }
    }
    pub fn observe(self: *Control, a: A, key: S, doc: ?local.api_table_read_source.LookupResponse) !void {
        if (doc) |row| {
            if (row.version == 0) return error.Forbidden;
            return self.pinVersion(a, key, row.version, row.expected_content_digest);
        }
        try self.pinVersion(a, key, 0, null);
    }
    pub fn put(self: *Control, a: A, key: S, value: anytype) !void {
        try self.writes.append(a, .{ .key = key, .value = try std.json.Stringify.valueAlloc(a, value, .{}) });
    }
    pub fn commit(self: Control, x: Access, stream: Stream) !void {
        if (!try self.commitIfCurrent(x, stream)) return error.VersionConflict;
    }
    /// Only an explicit conflict is safe to retry. Preserve ambiguous
    /// transport and publication failures for the caller.
    pub fn commitIfCurrent(self: Control, x: Access, stream: Stream) !bool {
        try x.grant.recheck(try grants.capture(x.a, x.server, x.caller.*, x.context));
        return self.compareAndCommit(x.a, x.server, x.context, stream.name);
    }
    pub fn commitControl(self: Control, a: A, server: *Server, context: Context, name: S) !void {
        if (!try self.compareAndCommit(a, server, context, name)) return error.VersionConflict;
    }
    // This private control table and the authorized document owner
    // participate in one ordinary transaction. Neither is a CDC producer.
    pub fn participant(self: Control, name: S) local.api_distributed_txn_contract.TableCommitRequest {
        return .{ .source_producer = .ordinary, .table_name = name, .writes = self.writes.items, .deletes = self.deletes, .predicates = self.guards.items };
    }
    fn compareAndCommit(self: Control, a: A, server: *Server, context: Context, name: S) !bool {
        try context.ensureActive();
        const writer = server.table_writes orelse return error.ReadUnavailable;
        const result = try writer.commitTransactionWithCancellation(a, &.{self.participant(name)}, .write, context.cancellation) orelse return error.ReadUnavailable;
        return switch (result) {
            .conflict => false,
            .committed => |c| if (c.propagation_pending or c.visibility_pending or c.visibility_repair_required) error.ReadUnavailable else true,
        };
    }
};

pub fn commitBatch(x: Access, cuts: *sql.Adapter.TenantPolicies, adapter: *sql.Adapter, req: Route, data: Batch, guards: []const Predicate, stream: Stream, prepared: []const local.sql_catalog.Mutation) !Response {
    var tx = try Control.init(x);
    try @import("tenant_replica.zig").admit(x, stream, &tx);
    try tx.pinOwners(x.a, cuts, stream.name, x.table.id);
    for (req.source_streams) |src| try tx.pin(x.a, src);
    if (req.attempt) |attempt| try attempt.done(x, &tx, data.inserts.object.count() + data.deletes.len);
    return commitCoordinated(x, cuts, adapter, req, data, guards, stream, prepared, &tx);
}

pub fn commitCoordinated(x: Access, cuts: *sql.Adapter.TenantPolicies, adapter: *sql.Adapter, req: Route, data: Batch, guards: []const Predicate, stream: Stream, prepared: []const local.sql_catalog.Mutation, tx: *Control) !Response {
    const target = try prepareParticipant(x, cuts, req, data, guards, stream, prepared, tx);
    const n = data.inserts.object.count();
    try cuts.validate(adapter);
    try x.grant.recheck(try grants.capture(x.a, x.server, x.caller.*, x.context));
    try x.context.ensureActive();
    const writer = x.server.table_writes orelse return error.ReadUnavailable;
    const result = try writer.commitTransactionWithCancellation(x.a, &.{
        target,
        tx.participant(stream.name),
    }, .write, x.context.cancellation) orelse return error.ReadUnavailable;
    const commit = switch (result) {
        .conflict => |conflict| {
            // A restore can reconcile a transient participant failure via
            // its durable checkpoint. Preserve every real conflict as 409.
            if (req.op == .restore and conflict.participant_unavailable) return error.ReadUnavailable;
            return error.VersionConflict;
        },
        .committed => |c| c,
    };
    const pending = commit.propagation_pending or commit.visibility_pending or commit.visibility_repair_required;
    const outcome: @import("antfly_metadata_openapi").types.SQLMutationOutcome = if (commit.visibility_repair_required) .committed_repair_required else if (pending) .committed_pending else .committed;
    if (req.sqlWrite() or req.op == .reindex) return .{ .affected = n + data.deletes.len, .outcome = outcome, .status = if (pending) 202 else 200, .body = "" };
    const status = @tagName(outcome);
    return .{ .affected = n + data.deletes.len, .status = if (pending) 202 else 201, .body = try std.json.Stringify.valueAlloc(x.a, .{ .status = status, .inserted = n, .deleted = data.deletes.len, .transformed = 0 }, .{}) };
}

// The caller owns publication. Build one guarded data participant and
// append the corresponding private stream, log and posting mutations.
pub fn prepareParticipant(x: Access, cuts: *sql.Adapter.TenantPolicies, req: Route, data: Batch, guards: []const Predicate, stream: Stream, prepared: []const local.sql_catalog.Mutation, tx: *Control) !local.api_distributed_txn_contract.TableCommitRequest {
    const purpose = try writerPurpose(cuts, x.table.id, if (req.sqlWrite() or req.op == .transaction) .sql_dml else .document);
    const writes = try stageChanges(x, cuts, req, data, stream, prepared, tx);
    var target: local.api_distributed_txn_contract.TableCommitRequest = .{
        .source_producer = .ordinary,
        .table_name = x.table.physical_name,
        .schema_version = x.table.schema_version,
        .writes = if (req.op == .reindex) &.{} else writes,
        .deletes = data.deletes,
        .predicates = guards,
    };
    try x.bindWriteProof(x.a, &target, purpose);
    return target;
}

/// The permanent barrier applies to every SQL entry point, even after the
/// migration is complete. Never grant SQL intent to a raw document batch.
pub fn writerPurpose(cuts: *const sql.Adapter.TenantPolicies, id: u64, origin: enum { sql_dml, document }) !authority.Purpose {
    const cut = cuts.cuts.get(id) orelse return error.Forbidden;
    return switch (cut.writer_version) {
        0 => if (origin == .sql_dml) .sql_write else .ordinary,
        1 => if (origin == .sql_dml) .tenant_sql_v1 else error.Forbidden,
        else => error.Forbidden,
    };
}

test "mounted SQL writer barrier uses the recorded policy cut and refuses untyped mutations" {
    const a = std.testing.allocator;
    var cuts: sql.Adapter.TenantPolicies = .{ .allocator = a };
    defer cuts.cuts.deinit(a);
    for ([_]u8{ 0, 1, 2 }) |version| {
        try cuts.record(version, .{ .generation = 4, .epoch = 7, .schema = 3, .writer_version = version });
    }
    try std.testing.expectEqual(.ordinary, try writerPurpose(&cuts, 0, .document));
    try std.testing.expectEqual(.sql_write, try writerPurpose(&cuts, 0, .sql_dml));
    try std.testing.expectEqual(.tenant_sql_v1, try writerPurpose(&cuts, 1, .sql_dml));
    try std.testing.expectError(error.Forbidden, writerPurpose(&cuts, 1, .document));
    try std.testing.expectError(error.Forbidden, writerPurpose(&cuts, 2, .sql_dml));
    try std.testing.expectError(error.Forbidden, writerPurpose(&cuts, 3, .sql_dml));
    for ([_]Operation{ .insert, .update, .delete }, [_]authority.MutationRequirement{ .insert_select, .update_select, .delete_select }) |op, expected| {
        try std.testing.expectEqual(expected, try (Route{ .op = op, .table = "docs" }).sqlRequirement());
    }
    try std.testing.expectError(error.Forbidden, (Route{ .op = .batch, .table = "docs" }).sqlRequirement());
}

/// A block already owns its final row images and predicates. Stage the
/// corresponding private changes without issuing a second unused proof.
pub fn stageChanges(x: Access, cuts: *sql.Adapter.TenantPolicies, req: Route, data: Batch, stream: Stream, prepared: []const local.sql_catalog.Mutation, tx: *Control) ![]const local.storage_db_types.BatchWrite {
    if (data.inserts != .object) return error.InvalidQueryRequest;
    const n = data.inserts.object.count();
    const limit: usize = if (req.program != null or req.op == .transaction) sql_mutation_limit else event_keys;
    if (n + data.deletes.len == 0 or n + data.deletes.len > limit) return error.InvalidQueryRequest;
    const writes = try x.a.alloc(local.storage_db_types.BatchWrite, n);
    var seen: std.StringHashMapUnmanaged(void) = .empty;
    for (data.inserts.object.keys(), data.inserts.object.values(), writes) |key, doc, *out| {
        try x.key(key);
        if (doc != .object) return error.InvalidQueryRequest;
        const owner = doc.object.get(x.entry.tenant_column) orelse return error.Forbidden;
        if (owner != .string or !eq(x.tenant, owner.string)) return error.Forbidden;
        for (doc.object.keys()) |field| if (field.len == 0 or field[0] == '_') return error.InvalidQueryRequest;
        try seen.put(x.a, key, {});
        out.* = .{ .key = key, .value = try std.json.Stringify.valueAlloc(x.a, doc, .{}) };
    }
    for (data.deletes) |key| {
        try x.key(key);
        if ((try seen.getOrPut(x.a, key)).found_existing) return error.InvalidQueryRequest;
    }
    for (prepared, 0..) |item, i| if (item.row != null) {
        if (i >= writes.len or !eq(writes[i].key, item.key)) return error.InvalidSqlBackendResponse;
        writes[i].prepared_domain = item.prepared_domain;
    };
    // Keep one transaction and one head predicate per statement. Consumers
    // and replicas retain the existing bounded event format and can resume
    // between pages. A single SQL commit always fits within the ring.
    comptime {
        std.debug.assert(sql_mutation_limit <= event_keys * log.slots);
    }
    try tx.pin(x.a, stream);
    var seq = stream.state.sequence;
    var start: usize = 0;
    while (start < n + data.deletes.len) : (start += event_keys) {
        seq = std.math.add(u64, seq, 1) catch return error.SqlProgramLimitExceeded;
        const end = @min(start + event_keys, n + data.deletes.len);
        const deletes = data.deletes[start -| n..end -| n];
        const record: Stream.Event = .{ .sequence = seq, .keys = data.inserts.object.keys()[@min(start, n)..@min(end, n)], .invalidate = deletes.len != 0, .deleted = if (x.entry.durable_changes and deletes.len != 0) deletes else null };
        if (x.entry.raw_changes) {
            const first = stream.state.sequence + 1;
            const last = std.math.add(u64, stream.state.sequence, (n + data.deletes.len + event_keys - 1) / event_keys) catch return error.SqlProgramLimitExceeded;
            try delivery.append(x, cuts, stream, tx, req.op, record, first, last, data);
        }
        try tx.writes.append(x.a, .{ .key = try stream.state.slot(x.a, stream.prefix, seq), .value = try std.json.Stringify.valueAlloc(x.a, record, .{ .emit_null_optional_fields = false }) });
    }
    var head = stream.state;
    if (x.server.tenantProfile().?.placement.transfers != null and (x.entry.partitioned or x.entry.partition != null)) {
        var bytes = head.write_bytes orelse 0;
        for (writes) |w| bytes +|= w.key.len + w.value.len;
        for (data.deletes) |key| bytes +|= key.len;
        head.write_bytes = bytes;
    }
    head.sequence = seq;
    head.indexed = x.entry.search_index;
    if (x.entry.adaptive_search) {
        head.search = try adaptive.prepare(x, stream, tx, data, seq, try wholeTenant(x, cuts));
    } else if (x.entry.search_index) try postings.prepare(x, stream, &tx.writes, data.inserts, data.deletes);
    try tx.writes.append(x.a, .{ .key = stream.head, .value = try std.json.Stringify.valueAlloc(x.a, head, .{ .emit_null_optional_fields = false }) });
    return writes;
}

const Poll = struct {
    after: ?u64 = null,
    limit: u8 = 16,
    images: bool = false,
    job: ?u4 = null,
    ack: ?log.Ack = null,
};

// Checkpoints are isolated by stream, principal and exact grant incarnation.
// A job may repeat delivery after a crash. It may never advance the stored
// position of a different consumer or acknowledge under a replaced grant.
fn checkpoint(x: Access, stream: Stream, poll: Poll, stamp: *?S) !u64 {
    if (poll.after != null) return error.InvalidQueryRequest;
    if (!x.entry.durable_changes) return error.Forbidden;
    const grant_digest = x.grant.grant_digest orelse return error.MissingGrantDigest;
    const key = try std.fmt.allocPrint(x.a, "{s}job/{s}/{d}/{x}/{d}", .{ stream.prefix, x.grant.grant_key, x.grant.version, &grant_digest, poll.job.? });
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(key, &digest, .{});
    stamp.* = try std.fmt.allocPrint(x.a, "{x}", .{&digest});
    const prior = Stream.read(x, stream.name, key) catch |err| {
        std.log.warn("tenant checkpoint read failed err={s}", .{@errorName(err)});
        return err;
    };
    const pos = if (prior) |doc| (try record_reader.parseFromSliceLeaky(struct { cursor: u64 }, x.a, doc.json, .{})).cursor else stream.state.durable_from.? - 1;
    const ack = poll.ack orelse return pos;
    try ack.validate(stamp.*.?, pos, stream.state.sequence);
    const writer = x.server.table_writes orelse return error.ReadUnavailable;
    try x.grant.recheck(try grants.capture(x.a, x.server, x.caller.*, x.context));
    const result = try writer.commitTransactionWithCancellation(x.a, &.{.{
        .source_producer = .ordinary,
        .table_name = stream.name,
        .writes = &.{.{ .key = key, .value = try std.json.Stringify.valueAlloc(x.a, .{ .cursor = ack.through }, .{}) }},
        .predicates = &.{
            .{ .key = x.grant.grant_key, .expected_version = x.grant.version, .expected_content_digest = grant_digest },
            .{ .key = key, .expected_version = if (prior) |doc| doc.version else 0, .expected_content_digest = if (prior) |doc| doc.expected_content_digest orelse return error.Forbidden else null },
        },
    }}, .write, x.context.cancellation) orelse return error.ReadUnavailable;
    switch (result) {
        .conflict => return error.VersionConflict,
        .committed => |c| if (c.propagation_pending or c.visibility_pending or c.visibility_repair_required) return error.ReadUnavailable,
    }
    return ack.through;
}

fn changes(x: Access, body: S) !Response {
    const poll = record_reader.parseFromSliceLeaky(Poll, x.a, body, .{}) catch return error.InvalidQueryRequest;
    if (poll.limit == 0 or poll.limit > 32 or (poll.job == null and poll.ack != null)) return error.InvalidQueryRequest;
    const stream = try Stream.open(x);
    var stamp: ?S = null;
    var pos = if (poll.job != null) try checkpoint(x, stream, poll, &stamp) else poll.after orelse stream.state.sequence;
    try stream.state.validate(pos);
    var events: std.ArrayList(Stream.Delivery) = .empty;
    while (poll.ack == null and pos < stream.state.sequence and events.items.len < poll.limit) {
        pos += 1;
        const doc = try Stream.read(x, stream.name, try stream.state.slot(x.a, stream.prefix, pos)) orelse return error.CursorExpired;
        const event = try record_reader.parseFromSliceLeaky(Stream.Event, x.a, doc.json, .{});
        if (event.sequence != pos or event.keys.len + (if (event.deleted) |ids| ids.len else 0) > event_keys) return error.CursorExpired;
        var keys: std.ArrayList(S) = .empty;
        var images: Json = .{ .object = .empty };
        var invalidate = event.invalidate;
        for (event.keys) |key| {
            const current = try x.lookup(key, "");
            if (current.status == 200) {
                try keys.append(x.a, key);
                if (poll.images) try images.object.put(x.a, key, try std.json.parseFromSliceLeaky(Json, x.a, current.body, .{ .parse_numbers = false }));
            } else invalidate = true;
        }
        try events.append(x.a, .{ .sequence = pos, .keys = keys.items, .invalidate = invalidate, .documents = if (poll.images) images else null });
    }
    return .{ .body = try std.json.Stringify.valueAlloc(x.a, .{ .cursor = pos, .scope = stamp, .events = events.items }, .{ .emit_null_optional_fields = false }) };
}
