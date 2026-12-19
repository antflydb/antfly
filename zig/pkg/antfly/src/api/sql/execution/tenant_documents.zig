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
const local = @import("antfly_local_sources");
const http = @import("../../http_server.zig");
const helpers = @import("../../http_route_helpers.zig");
const sql = @import("execution.zig");
const grants = @import("tenant_grant.zig");
const quota = @import("tenant_quota.zig");
const profile = local.common_config.TenantProfile;
const scope = @import("../../../usermgr/mod.zig").row_policy_authority.tenant_scope;
const A = std.mem.Allocator;
const S = []const u8;
const Json = std.json.Value;
const Server = http.ApiHttpServer;
const Context = local.api_operation.RequestContext;
const Table = local.sql_catalog.Table;

pub const Operation = enum { lookup, scan, query, batch, search, changes };
pub const Route = struct { op: Operation, table: S, key: S = "" };
pub const Response = struct { body: S, status: u16 = 200, version: ?u64 = null, ndjson: bool = false };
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

const Access = struct {
    a: A,
    server: *Server,
    caller: http.AuthenticatedIdentity,
    context: Context,
    tenant: S,
    bounds: scope.Range,
    table: Table,
    entry: profile.Table,
    proof: S,
    grant: grants.Cut,
    filter: ?S,

    fn key(self: Access, id: S) !void {
        if (!std.mem.startsWith(u8, id, self.bounds.from) or id.len <= self.bounds.from.len or id.len > 1024) return error.Forbidden;
        for (id[self.bounds.from.len..]) |c| if (!std.ascii.isAlphanumeric(c) and c != '-' and c != '_') return error.Forbidden;
    }

    fn lookup(self: Access, id: S, query: S) !Response {
        try self.key(id);
        const opts = try helpers.parseLookupOptions(self.a, query);
        var options = opts.opts;
        options.row_policy_principal_proof = self.proof;
        options.row_policy_database = "default";
        const row = (try self.server.lookupVisibleDocument(self.a, self.server.table_reads orelse return error.ReadUnavailable, self.table.physical_name, id, options, .read_index, self.context, self.caller)) orelse return .{ .body = "{\"error\":\"not found\"}", .status = 404 };
        return .{ .body = row.json, .version = row.version };
    }

    fn scan(self: Access, body: S, all: bool) !S {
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
    const lease = if (req.op == .search or req.op == .changes) null else try server.tenant_admission.acquire(server.owner_alloc, tenant, config.max_concurrent_requests);
    defer if (lease) |slot| slot.release();
    var active = try context.platformDeadline();
    const before = try grants.capture(a, server, caller.*, active);
    var held = try quota.Lease.acquire(a, server, caller.*, active);
    defer if (held) |q| q.release() catch {};
    if (held) |q| active.deadline_ns = @min(active.deadline_ns orelse q.deadline, q.deadline);
    var cuts: sql.Adapter.TenantPolicies = .{ .allocator = a };
    var adapter: sql.Adapter = .{ .server = server, .identity = identity, .context = active, .tenant_policies = &cuts };
    const tables = try adapter.resolveMany(a, &.{.{ .database = "default", .namespace = "public", .table = name }}, .read);
    if (tables.len != 1 or tables[0].storage_mode != .document) return error.Forbidden;
    const table = tables[0];
    const entry = try config.lookup(table.id);
    if (!entry.document_api or !entry.tenant_keys or entry.audience_scoped or entry.shared_reference) return error.Forbidden;
    try adapter.verify(a, table);
    const proof = try server.rowPolicyReadProof(a, caller, active, table.id, table.physical_name, "default", table.schema_version) orelse return error.Forbidden;
    const access = Access{ .a = a, .server = server, .context = active, .caller = caller.*, .tenant = tenant, .bounds = bounds, .table = table, .entry = entry, .proof = proof, .grant = before, .filter = try http.resolveEffectiveRowFilterJson(a, caller.*, table.physical_name) };
    const response: Response = switch (req.op) {
        .lookup => try access.lookup(req.key, query),
        .scan => .{ .body = try access.scan(body, false), .ndjson = true },
        .query, .search => blk: {
            const engine = local.sql_runtime.tenant_retrieval.document_search;
            const input = try engine.Input.parse(a, body, req.op == .search, name);
            const rows = try access.scan(try input.scanBody(a), true);
            break :blk .{ .body = try engine.run(a, rows, input, tenant, bounds.from, entry.tenant_column, name, active) };
        },
        .batch => try mutate(access, &cuts, &adapter, body),
        .changes => try changes(access, body),
    };
    if (held) |q| {
        held = null;
        try q.release();
    }
    try adapter.verify(a, table);
    try cuts.validate(&adapter);
    try before.recheck(try grants.capture(a, server, caller.*, active));
    return response;
}

// A private ring records invalidations atomically with each document batch.
// It never contains payloads. A reader that fell behind must rescan. The
// head CAS serializes the writes for a (physical table, tenant) stream.
const Stream = struct {
    name: S,
    prefix: S,
    head: S,
    seq: u64 = 0,
    version: u64 = 0,
    digest: ?[32]u8 = null,
    const slots = 256;
    const Event = struct { sequence: u64, keys: []const S, invalidate: bool };
    fn open(x: Access) !Stream {
        if (!x.entry.document_writes or x.grant.version == 0) return error.Forbidden;
        const name = try grants.controlTable(x.a, x.server, x.context, x.server.tenantProfile().?.grants_table_id orelse return error.Forbidden);
        const prefix = try std.fmt.allocPrint(x.a, "c1/{d}/{s}", .{ x.table.id, x.bounds.from });
        const key = try std.fmt.allocPrint(x.a, "{s}head", .{prefix});
        var stream: Stream = .{ .name = name, .prefix = prefix, .head = key };
        if (try read(x, name, key)) |doc| {
            if (doc.version == 0) return error.Forbidden;
            stream.seq = (try std.json.parseFromSliceLeaky(struct { sequence: u64 }, x.a, doc.json, .{})).sequence;
            if (stream.seq == 0) return error.Forbidden;
            stream.digest = doc.expected_content_digest orelse return error.Forbidden;
            stream.version = doc.version;
        }
        return stream;
    }
    fn read(x: Access, name: S, id: S) !?local.api_table_read_source.LookupResponse {
        try x.context.ensureActive();
        return (x.server.table_reads orelse return error.ReadUnavailable).lookup(x.a, name, id, .{ .include_primary_digest = true, .retry_remote_read_index = true, .execution_deadline_ns = x.context.deadline_ns, .cancellation = x.context.cancellation }, .read_index);
    }
    fn slot(self: Stream, a: A, seq: u64) !S {
        return std.fmt.allocPrint(a, "{s}{d}", .{ self.prefix, seq % slots });
    }
};

fn mutate(x: Access, cuts: *sql.Adapter.TenantPolicies, adapter: *sql.Adapter, body: S) !Response {
    const name = (x.table.scope orelse return error.Forbidden).name;
    if (!x.entry.document_writes or x.filter != null or x.caller.gateway_policy != null or !try http.tablePermissionCurrentlyAllowed(x.caller, name, .write)) return error.Forbidden;
    const data = std.json.parseFromSliceLeaky(struct { inserts: Json = .{ .object = .empty }, deletes: []const S = &.{}, sync_level: enum { write } = .write }, x.a, body, .{ .parse_numbers = false }) catch return error.InvalidQueryRequest;
    if (data.inserts != .object) return error.InvalidQueryRequest;
    const n = data.inserts.object.count();
    if (n + data.deletes.len == 0 or n + data.deletes.len > 128) return error.InvalidQueryRequest;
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
    const stream = try Stream.open(x);
    const seq = std.math.add(u64, stream.seq, 1) catch return error.SqlProgramLimitExceeded;
    const record: Stream.Event = .{ .sequence = seq, .keys = data.inserts.object.keys(), .invalidate = data.deletes.len != 0 };
    const proof = try x.server.rowPolicyWriteProof(x.a, x.context, x.table.id, x.table.physical_name, "default", x.table.schema_version) orelse return error.Forbidden;
    try cuts.validate(adapter);
    try x.grant.recheck(try grants.capture(x.a, x.server, x.caller, x.context));
    try x.context.ensureActive();
    const writer = x.server.table_writes orelse return error.ReadUnavailable;
    const result = try writer.commitTransactionWithCancellation(x.a, &.{
        .{ .table_name = x.table.physical_name, .schema_version = x.table.schema_version, .writes = writes, .deletes = data.deletes, .row_policy_principal_proof = proof, .row_policy_database = "default", .row_policy_admitted_at_seconds = @intCast(@divFloor(x.server.internalAuthRealtimeNs(), std.time.ns_per_s)) },
        .{ .table_name = stream.name, .writes = &.{
            .{ .key = stream.head, .value = try std.json.Stringify.valueAlloc(x.a, .{ .sequence = seq }, .{}) },
            .{ .key = try stream.slot(x.a, seq), .value = try std.json.Stringify.valueAlloc(x.a, record, .{}) },
        }, .predicates = &.{
            .{ .key = x.grant.grant_key, .expected_version = x.grant.version, .expected_content_digest = x.grant.grant_digest orelse return error.Forbidden },
            .{ .key = stream.head, .expected_version = stream.version, .expected_content_digest = stream.digest, .unique_absence = stream.version == 0 },
        } },
    }, .write, x.context.cancellation) orelse return error.ReadUnavailable;
    const commit = switch (result) {
        .conflict => return error.VersionConflict,
        .committed => |c| c,
    };
    const pending = commit.propagation_pending or commit.visibility_pending or commit.visibility_repair_required;
    const status: S = if (commit.visibility_repair_required) "committed_repair_required" else if (pending) "committed_pending" else "committed";
    return .{ .status = if (pending) 202 else 201, .body = try std.json.Stringify.valueAlloc(x.a, .{ .status = status, .inserted = n, .deleted = data.deletes.len, .transformed = 0 }, .{}) };
}

fn changes(x: Access, body: S) !Response {
    const poll = std.json.parseFromSliceLeaky(struct { after: ?u64 = null, limit: u8 = 16 }, x.a, body, .{}) catch return error.InvalidQueryRequest;
    if (poll.limit == 0 or poll.limit > 32) return error.InvalidQueryRequest;
    const stream = try Stream.open(x);
    var pos = poll.after orelse stream.seq;
    if (pos > stream.seq or stream.seq - pos > Stream.slots) return error.CursorExpired;
    var events: std.ArrayList(Stream.Event) = .empty;
    while (pos < stream.seq and events.items.len < poll.limit) {
        pos += 1;
        const doc = try Stream.read(x, stream.name, try stream.slot(x.a, pos)) orelse return error.CursorExpired;
        const event = try std.json.parseFromSliceLeaky(Stream.Event, x.a, doc.json, .{});
        if (event.sequence != pos or event.keys.len > 128) return error.CursorExpired;
        var keys: std.ArrayList(S) = .empty;
        var invalidate = event.invalidate;
        for (event.keys) |key| {
            const current = try x.lookup(key, "");
            if (current.status == 200) try keys.append(x.a, key) else invalidate = true;
        }
        try events.append(x.a, .{ .sequence = pos, .keys = keys.items, .invalidate = invalidate });
    }
    return .{ .body = try std.json.Stringify.valueAlloc(x.a, .{ .cursor = pos, .events = events.items }, .{}) };
}
