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

//! Direct authorization of source-backed tenant publications. Only
//! issuer-authored, digest-verified pages select these privileged lookups.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const http = @import("antfly_source_root").antfly_sources.http_server;
const domain = local.system_catalog_domain;
const A = std.mem.Allocator;
const S = []const u8;
const Context = local.api_operation.RequestContext;
const Server = http.ApiHttpServer;
fn eq(a: S, b: S) bool {
    return std.mem.eql(u8, a, b);
}

pub const Policy = struct {
    source_table: S,
    source_table_id: u64,
    catalog_table: S,
    catalog_table_id: u64,
    namespace: S,
    promote: bool,
    fuzzy: bool,
    max_edits: u8 = 0,
    curated: bool = false,
    score_program: S = "",
    similarity_milli: u16 = 0,
    name_weight_milli: u16 = 0,
    authority_id: u32 = 0,
};

pub const Owner = struct {
    source_id: S,
    record_key: S,
    revision: S,
    local_id: S,
    explicit: bool,
    acquisition_id: S,
    publication: S,
    expires: i64,
    targets: []const S = &.{},
    redirect: S = "",
};

const Tables = struct { source: S, catalog: S };
fn resolve(a: A, server: *Server, ctx: Context, p: Policy) !Tables {
    if (!std.mem.startsWith(u8, p.source_table, "knowledge_src_") or p.source_table_id == 0 or p.catalog_table_id == 0 or
        p.source_table_id == p.catalog_table_id or p.catalog_table_id == server.tenantProfile().?.grants_table_id.? or
        p.source_table_id == server.tenantProfile().?.grants_table_id.? or p.catalog_table.len == 0 or
        !std.mem.startsWith(u8, p.namespace, "knowledge/v1/") or p.namespace.len < 80 or p.namespace[p.namespace.len - 1] != '/') return error.Forbidden;
    const targets = [_]domain.Target{
        .{ .database = "default", .namespace = "public", .table = p.source_table },
        .{ .database = "default", .namespace = "public", .table = p.catalog_table },
    };
    const control: Context = .{ .deadline_io = ctx.deadline_io, .deadline_ns = ctx.deadline_ns, .cancellation = ctx.cancellation };
    const raw = try server.source.systemCatalog(a, control, .{ .resolve_many = .{ .targets = &targets } });
    const snap = try record_reader.parseFromSliceLeaky(domain.ResolvedMany, a, raw, .{});
    if (snap.tables.len != 2) return error.Forbidden;
    for (snap.tables, [_]u64{ p.source_table_id, p.catalog_table_id }) |maybe, id| {
        const t = maybe orelse return error.Forbidden;
        if (t.table_id != id or t.native_service != null or t.sql_persistence != null) return error.Forbidden;
    }
    return .{ .source = snap.tables[0].?.name, .catalog = snap.tables[1].?.name };
}

const Doc = struct { version: u64, json: S, digest: [32]u8 };
const grants = @import("tenant_grant.zig");
const Predicate = local.storage_db_types.TransactionVersionPredicate;
fn lookup(a: A, server: *Server, ctx: Context, table: S, key: S) !?Doc {
    try ctx.ensureActive();
    const reader = server.table_reads orelse return error.Forbidden;
    const doc = (try reader.lookup(a, table, key, .{ .include_primary_digest = true, .retry_remote_read_index = true, .execution_deadline_ns = ctx.deadline_ns, .cancellation = ctx.cancellation }, .read_index)) orelse return null;
    if (doc.version == 0 or doc.json.len > 8 << 20) return error.Forbidden;
    return .{ .version = doc.version, .json = doc.json, .digest = doc.expected_content_digest orelse return error.Forbidden };
}

const resolution = local.sql_runtime.tenant_retrieval.resolution;
const RecordCheck = resolution.RecordAccess;
const Permission = resolution.Permission;

const Catalog = struct {
    published_revision: S = "",
    permissions: Permission,
    source: struct {
        id: S,
        table: S,
        status: S,
        row_source_id: S = "",
        acquisition_id: S = "",
        published_revision: S = "",
        valid_until: ?i64 = null,
    },
};
const SourceCheck = struct { version: u64 = 0, expires: i64 = 0, publication: S = "", acquisition: S = "" };
pub const Fence = struct {
    policy: ?Policy = null,
    external: ?@import("tenant_external.zig").Check = null,
    tables: Tables = undefined,
    principal: S = "",
    source_guards: std.ArrayList(Predicate) = .empty,
    record_guards: std.ArrayList(Predicate) = .empty,
    sources: std.StringHashMapUnmanaged(SourceCheck) = .empty,
    records: std.StringHashMapUnmanaged(RecordCheck) = .empty,
    expires: i64 = std.math.maxInt(i64),

    pub fn init(self: *Fence, a: A, server: *Server, ctx: Context, p: Policy, principal: S) !void {
        if (principal.len == 0) return error.Forbidden;
        self.* = .{ .policy = p, .principal = principal, .tables = try resolve(a, server, ctx, p) };
    }

    fn checkSource(self: *Fence, a: A, tmp: A, server: *Server, ctx: Context, owner: Owner) !SourceCheck {
        const doc = (try lookup(tmp, server, ctx, self.tables.catalog, owner.source_id)) orelse return .{};
        try self.source_guards.append(a, .{ .key = try a.dupe(u8, owner.source_id), .expected_version = doc.version, .expected_content_digest = doc.digest });
        const catalog = record_reader.parseFromSliceLeaky(Catalog, tmp, doc.json, .{ .ignore_unknown_fields = true }) catch return error.Forbidden;
        const s = catalog.source;
        const deadline = s.valid_until orelse return .{};
        if (!eq(s.status, "searchable") or !eq(s.id, owner.source_id) or (s.row_source_id.len != 0 and !eq(s.id, s.row_source_id)) or
            !eq(s.table, self.policy.?.source_table) or !eq(s.published_revision, catalog.published_revision) or
            !catalog.permissions.permits(self.principal) or deadline <= now(server)) return .{};
        return .{ .version = doc.version, .expires = deadline, .publication = try a.dupe(u8, s.published_revision), .acquisition = try a.dupe(u8, s.acquisition_id) };
    }

    fn checkRecord(self: *Fence, a: A, tmp: A, server: *Server, ctx: Context, owner: Owner) !RecordCheck {
        const doc = (try lookup(tmp, server, ctx, self.tables.source, owner.record_key)) orelse return .{};
        try self.record_guards.append(a, .{ .key = try a.dupe(u8, owner.record_key), .expected_version = doc.version, .expected_content_digest = doc.digest });
        return RecordCheck.parse(a, tmp, doc.json, doc.version, owner.source_id, self.principal);
    }

    pub fn allows(self: *Fence, a: A, scratch: A, server: *Server, ctx: Context, owner: Owner, entity: S) !bool {
        const ns = self.policy.?.namespace;
        if (owner.source_id.len != 36 or owner.local_id.len == 0 or owner.revision.len == 0 or owner.publication.len == 0 or owner.acquisition_id.len != 64 or
            !std.mem.startsWith(u8, entity, ns) or !recordKey(owner, ns)) return error.Forbidden;
        if (owner.expires <= now(server)) return false;
        var region = std.heap.ArenaAllocator.init(scratch);
        defer region.deinit();
        const tmp = region.allocator();
        const source = try self.sources.getOrPut(a, owner.source_id);
        if (!source.found_existing) {
            source.key_ptr.* = try a.dupe(u8, owner.source_id);
            source.value_ptr.* = try self.checkSource(a, tmp, server, ctx, owner);
        }
        const s = source.value_ptr.*;
        if (s.version == 0 or !eq(s.acquisition, owner.acquisition_id) or !eq(s.publication, owner.publication)) return false;
        const record = try self.records.getOrPut(a, owner.record_key);
        if (!record.found_existing) {
            record.key_ptr.* = try a.dupe(u8, owner.record_key);
            record.value_ptr.* = try self.checkRecord(a, tmp, server, ctx, owner);
        }
        const r = record.value_ptr;
        const allowed = r.allows(owner.revision, owner.local_id, owner.explicit);
        if (allowed) self.expires = @min(self.expires, s.expires, owner.expires);
        return allowed;
    }

    pub fn recheck(self: *Fence, scratch: A, server: *Server, ctx: Context, before: grants.Cut) !void {
        const p = self.policy orelse return;
        var region = std.heap.ArenaAllocator.init(scratch);
        defer region.deinit();
        const tmp = region.allocator();
        // Finish the upstream round trip first so that local changes
        // committed while waiting for it participate in the final check.
        if (self.external) |*check| try check.verify(scratch, server, ctx, true);
        const current = try resolve(tmp, server, ctx, p);
        if (!eq(current.source, self.tables.source) or !eq(current.catalog, self.tables.catalog)) return error.Forbidden;
        // Validate distinct records, catalog entries and the credential
        // in one read-only distributed prepare. No document payload needs
        // to be fetched a second time, even for very broad grants.
        if (self.record_guards.items.len != 0 or self.source_guards.items.len != 0) {
            const writer = server.table_writes orelse return error.Forbidden;
            const control = try grants.controlTable(tmp, server, ctx, server.tenantProfile().?.grants_table_id orelse return error.Forbidden);
            var checks: std.ArrayList(local.api_local_transaction_contract.TableCommitRequest) = .empty;
            try checks.append(tmp, .{ .source_producer = .ordinary, .table_name = control, .predicates = &.{.{ .key = before.grant_key, .expected_version = before.version, .expected_content_digest = before.grant_digest orelse return error.Forbidden }} });
            if (self.record_guards.items.len > 0) try checks.append(tmp, .{ .source_producer = .ordinary, .table_name = current.source, .predicates = self.record_guards.items });
            if (self.source_guards.items.len > 0) try checks.append(tmp, .{ .source_producer = .ordinary, .table_name = current.catalog, .predicates = self.source_guards.items });
            try ctx.ensureActive();
            const result = (writer.commitTransactionWithCancellation(tmp, checks.items, .write, ctx.cancellation) catch {
                try ctx.ensureActive();
                return error.Forbidden;
            }) orelse return error.Forbidden;
            switch (result) {
                .conflict => return error.Forbidden,
                .committed => |commit| if (commit.propagation_pending or commit.visibility_pending or commit.visibility_repair_required) return error.Forbidden,
            }
            try ctx.ensureActive();
        }
        try self.checkTime(server);
    }

    pub fn checkTime(self: *const Fence, server: *Server) !void {
        if (self.policy != null and self.expires <= now(server)) return error.Forbidden;
    }
};

fn now(server: *Server) i64 {
    return @intCast(@divFloor(server.internalAuthRealtimeNs(), std.time.ns_per_s));
}
fn recordKey(o: Owner, ns: S) bool {
    const start = "source://job/";
    const middle = "/records/k1/";
    const first = start.len + 36;
    const second = first + middle.len;
    const k = o.record_key;
    if (k.len != second + 129 or !std.mem.startsWith(u8, k, start) or !eq(k[start.len..first], o.source_id) or
        !eq(k[first..second], middle) or !eq(k[second..][0..65], ns[ns.len - 65 ..])) return false;
    for (k[second + 65 ..]) |c| if (!std.ascii.isDigit(c) and (c < 'a' or c > 'f')) return false;
    return true;
}
