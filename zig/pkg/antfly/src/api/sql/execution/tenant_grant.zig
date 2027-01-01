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

//! An optional distributed release fence. Grants are fetched directly from
//! the private primary document with ReadIndex. Never reuse a SQL snapshot,
//! plan, follower cache or the data statement's read timestamp for this cut.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const domain = local.system_catalog_domain;
const http = @import("antfly_source_root").antfly_sources.http_server;
const authority = @import("../../../usermgr/mod.zig").row_policy_authority;
const Allocator = std.mem.Allocator;
const Publication = local.sql_runtime.tenant_retrieval.Publication;
const Grant = struct {
    grant_epoch: u64 = 0,
    publication: ?Publication = null,
    replicate: bool = false,
    rekey: bool = false,
    export_rows: bool = false,
    raw_changes: bool = false,
    wasm_jobs: bool = false,
    native_jobs: bool = false,
    transforms: []const []const u8 = &.{},
    gateway_sql_writes: bool = false,
    tenant_tools: bool = false,
    tenant_tool_writes: bool = false,
    sql_transactions: bool = false,
    restore_rows: bool = false,
    access_digest: []const u8 = "",
    access_expires: i64 = 0,
    enabled: bool,
    revision: u64,
    audience_id: []const u8,
    withdrawn: []const []const u8 = &.{},
};

pub const Cut = struct {
    grant_key: []const u8 = "",
    grant_digest: ?[32]u8 = null,
    publication: ?Publication = null,
    replicate: bool = false,
    rekey: bool = false,
    export_rows: bool = false,
    raw_changes: bool = false,
    wasm_jobs: bool = false,
    native_jobs: bool = false,
    transforms: []const []const u8 = &.{},
    gateway_sql_writes: bool = false,
    tenant_tools: bool = false,
    tenant_tool_writes: bool = false,
    sql_transactions: bool = false,
    restore_rows: bool = false,
    access_digest: []const u8 = "",
    access_expires: i64 = 0,
    version: u64,
    audience_id: []const u8,
    withdrawn: []const []const u8 = &.{},
    revision: u64,

    pub fn recheck(self: Cut, next: Cut) !void {
        // Also detect disable + re-enable and revoke + restore at the
        // same application revision while a statement was in flight.
        if (!std.meta.eql(self.grant_digest, next.grant_digest)) return error.Forbidden;
        if (self.tenant_tools != next.tenant_tools or self.tenant_tool_writes != next.tenant_tool_writes) return error.Forbidden;
        if (self.gateway_sql_writes != next.gateway_sql_writes or self.sql_transactions != next.sql_transactions or self.restore_rows != next.restore_rows or self.native_jobs != next.native_jobs or self.export_rows != next.export_rows or self.raw_changes != next.raw_changes or self.wasm_jobs != next.wasm_jobs or self.rekey != next.rekey or self.replicate != next.replicate or self.version != next.version or self.revision != next.revision or
            !std.mem.eql(u8, self.audience_id, next.audience_id) or
            self.access_expires != next.access_expires or
            !std.mem.eql(u8, self.access_digest, next.access_digest) or
            !std.mem.eql(u8, self.grant_key, next.grant_key) or
            self.withdrawn.len != next.withdrawn.len) return error.Forbidden;
        if (self.publication) |pub1| {
            if (!pub1.same(next.publication orelse return error.Forbidden)) return error.Forbidden;
        } else if (next.publication != null) return error.Forbidden;
        for (self.withdrawn, next.withdrawn) |before, after| {
            if (!std.mem.eql(u8, before, after)) return error.Forbidden;
        }
    }
};

pub fn keyAlloc(a: Allocator, tenant: []const u8, principal: []const u8) ![]u8 {
    if (tenant.len == 0 or principal.len == 0) return error.Forbidden;
    const codec = std.base64.url_safe_no_pad.Encoder;
    const n = codec.calcSize(tenant.len);
    const m = codec.calcSize(principal.len);
    const bytes = try a.alloc(u8, n + m + 4);
    @memcpy(bytes[0..3], "v1/");
    _ = codec.encode(bytes[3..][0..n], tenant);
    bytes[3 + n] = '/';
    _ = codec.encode(bytes[4 + n ..], principal);
    return bytes;
}

/// This first grant read happens before SQL execution can publish any
/// effects. The post-execution recheck must use capture directly because
/// losing its read lane says nothing about a write's outcome.
pub fn captureForAdmission(a: Allocator, server: *http.ApiHttpServer, identity: http.AuthenticatedIdentity, request: local.api_operation.RequestContext) !Cut {
    return capture(a, server, identity, request) catch |err|
        return @import("execution.zig").statementReadAdmissionError(request, err);
}

pub fn capture(a: Allocator, server: *http.ApiHttpServer, identity: http.AuthenticatedIdentity, request: local.api_operation.RequestContext) !Cut {
    try request.ensureActive();
    try checkCredential(identity, server);
    const result = try readGrant(a, server, identity, request);
    // Expiration or a local policy write may race a remote ReadIndex.
    try checkCredential(identity, server);
    try request.ensureActive();
    return result;
}

fn checkCredential(identity: http.AuthenticatedIdentity, server: *http.ApiHttpServer) !void {
    if (identity.gateway_policy) |gateway| {
        if (gateway.expires <= @divFloor(server.internalAuthRealtimeNs(), std.time.ns_per_s)) return error.Forbidden;
    } else {
        const manager = identity.live_user_manager orelse return error.Forbidden;
        if (identity.user_instance_id == null or
            !try manager.permissionsCurrentlyAllowedWithUserInstance(identity.username, identity.credential_principal, &.{}, identity.user_instance_id) or
            identity.admitted_authorization_revision != manager.authorization_revision.load(.acquire))
            return error.Forbidden;
    }
}

fn readGrant(a: Allocator, server: *http.ApiHttpServer, identity: http.AuthenticatedIdentity, request: local.api_operation.RequestContext) !Cut {
    const id = server.tenantProfile().?.grants_table_id orelse return .{ .version = 0, .revision = 0, .audience_id = "" };
    const tenant = try authority.tenantFromMetadata(a, identity.metadata_json) orelse return error.Forbidden;
    const revision = if (identity.gateway_policy) |gateway| gateway.revision else blk: {
        const local_claims = record_reader.parseFromSliceLeaky(struct { auth_revision: u64 }, a, identity.metadata_json, .{ .ignore_unknown_fields = true }) catch return error.Forbidden;
        break :blk local_claims.auth_revision;
    };
    if (revision == 0) return error.Forbidden;
    const key = try keyAlloc(a, tenant, identity.credential_principal);
    const reader = server.table_reads orelse return error.Forbidden;
    const control = try resolveControl(a, server, request, id);
    const table = control.name;
    const active = try request.platformDeadline();
    const found = (try reader.lookup(a, table, key, .{ .include_primary_digest = true, .retry_remote_read_index = true, .execution_deadline_ns = active.deadline_ns, .cancellation = active.cancellation }, .read_index)) orelse return error.Forbidden;
    // Compare against the published import boundary at both admission
    // and response release. Archived grants never authorize new requests.
    if (found.version <= control.restored_document_version or found.json.len > 2048) return error.Forbidden;
    const grant = record_reader.parseFromSliceLeaky(Grant, a, found.json, .{}) catch return error.Forbidden;
    if (grant.grant_epoch != server.tenantProfile().?.grant_epoch or !grant.enabled or grant.revision != revision or grant.audience_id.len == 0 or grant.audience_id.len > 256 or
        std.mem.indexOfScalar(u8, grant.audience_id, 0) != null) return error.Forbidden;
    try request.ensureActive();
    if (grant.transforms.len > 16 or (grant.transforms.len != 0 and !grant.native_jobs)) return error.Forbidden;
    for (grant.transforms, 0..) |name, i| {
        if (name.len == 0 or name.len > 64) return error.Forbidden;
        for (name) |c| if (!std.ascii.isAlphanumeric(c) and c != '_' and c != '-') return error.Forbidden;
        for (grant.transforms[0..i]) |prior| if (std.mem.eql(u8, prior, name)) return error.Forbidden;
    }
    if (grant.withdrawn.len > 128) return error.Forbidden;
    for (grant.withdrawn) |key_id| if (key_id.len == 0 or key_id.len > 256 or std.mem.indexOfScalar(u8, key_id, 0) != null) return error.Forbidden;
    if (grant.publication) |publication| publication.validate() catch return error.Forbidden;
    if (grant.access_digest.len != 0) {
        if (grant.publication == null or grant.access_digest.len != 64 or
            grant.access_expires <= @divFloor(server.internalAuthRealtimeNs(), std.time.ns_per_s)) return error.Forbidden;
        for (grant.access_digest) |c| if (!std.ascii.isDigit(c) and (c < 'a' or c > 'f')) return error.Forbidden;
    } else if (grant.access_expires != 0) return error.Forbidden;
    return .{ .tenant_tools = grant.tenant_tools, .tenant_tool_writes = grant.tenant_tool_writes, .gateway_sql_writes = grant.gateway_sql_writes, .sql_transactions = grant.sql_transactions, .restore_rows = grant.restore_rows, .native_jobs = grant.native_jobs, .transforms = grant.transforms, .export_rows = grant.export_rows, .raw_changes = grant.raw_changes, .wasm_jobs = grant.wasm_jobs, .replicate = grant.replicate, .rekey = grant.rekey, .grant_key = key, .grant_digest = found.expected_content_digest, .access_digest = grant.access_digest, .access_expires = grant.access_expires, .publication = grant.publication, .withdrawn = grant.withdrawn, .version = found.version, .audience_id = grant.audience_id, .revision = revision };
}

pub fn controlTable(a: Allocator, server: *http.ApiHttpServer, request: local.api_operation.RequestContext, id: u64) ![]const u8 {
    return (try resolveControl(a, server, request, id)).name;
}

fn resolveControl(a: Allocator, server: *http.ApiHttpServer, request: local.api_operation.RequestContext, id: u64) !domain.ResolvedTable {
    // Only the fixed catalog target and derived document key are privileged.
    // No user-controlled physical name, query, fields or consistency option.
    const context: local.api_operation.RequestContext = .{ .deadline_io = request.deadline_io, .deadline_ns = request.deadline_ns, .cancellation = request.cancellation };
    const target: domain.Target = .{ .database = "default", .namespace = "public", .table = "tenant_grants" };
    const bytes = try server.source.systemCatalog(a, context, .{ .resolve_many = .{ .targets = &.{target} } });
    const snapshot = try record_reader.parseFromSliceLeaky(domain.ResolvedMany, a, bytes, .{});
    if (snapshot.tables.len != 1) return error.Forbidden;
    const table = snapshot.tables[0] orelse return error.Forbidden;
    if (table.table_id != id or table.native_service != null or table.sql_persistence != null) return error.Forbidden;
    return table;
}
