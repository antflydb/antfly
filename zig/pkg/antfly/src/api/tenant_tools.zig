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

//! Stateless tenant MCP. Every call binds to the request credential, then
//! delegates to the same document dispatcher as the HTTP API.
const std = @import("std");
const local = @import("antfly_local_sources");
const http = @import("antfly_source_root").antfly_sources.http_server;
const docs = @import("sql/execution/tenant_documents.zig");
const grants = @import("sql/execution/tenant_grant.zig");
const quota = @import("sql/execution/tenant_quota.zig");
const authority = @import("../usermgr/mod.zig").row_policy_authority;

const A = std.mem.Allocator;
const S = []const u8;
const Json = std.json.Value;
const Context = local.api_operation.RequestContext;
pub const version = "2025-06-18";

const Request = struct {
    jsonrpc: S,
    id: ?Json = null,
    method: S,
    params: ?Json = null,
};
const Call = struct {
    name: S,
    arguments: struct { table: S, key: ?S = null, data: ?Json = null },
    _meta: ?Json = null,
};

fn success(a: A, id: Json, result: anytype) !S {
    return std.json.Stringify.valueAlloc(a, .{ .jsonrpc = "2.0", .id = id, .result = result }, .{});
}

fn failure(a: A, id: Json, code: i32, message: S) !S {
    return std.json.Stringify.valueAlloc(a, .{ .jsonrpc = "2.0", .id = id, .@"error" = .{ .code = code, .message = message } }, .{});
}

fn content(a: A, id: Json, failed: bool, text: S) !S {
    return success(a, id, .{ .isError = failed, .content = .{.{ .type = "text", .text = text }} });
}

fn list(a: A, id: Json, writes: bool) !S {
    const text = .{ .type = "string", .minLength = 1 };
    const data = .{ .type = "object", .properties = .{ .table = text, .data = .{ .type = "object" } }, .required = .{ "table", "data" }, .additionalProperties = false };
    const key = .{ .type = "object", .properties = .{ .table = text, .key = text }, .required = .{ "table", "key" }, .additionalProperties = false };
    const lookup = .{ .name = "tenant_lookup", .description = "Read one visible document by its scoped key", .inputSchema = key, .annotations = .{ .readOnlyHint = true } };
    const query = .{ .name = "tenant_query", .description = "Query visible documents using the document query API", .inputSchema = data, .annotations = .{ .readOnlyHint = true } };
    const batch = .{ .name = "tenant_batch", .description = "Apply a document batch of inserts and deletes", .inputSchema = data, .annotations = .{ .readOnlyHint = false, .destructiveHint = true } };
    if (writes) return success(a, id, .{ .tools = .{ lookup, query, batch } });
    return success(a, id, .{ .tools = .{ lookup, query } });
}

fn plan(a: A, params: Json, grant: grants.Cut) !struct { route: docs.Route, body: S } {
    const call = try std.json.parseFromValueLeaky(Call, a, params, .{});
    const args = call.arguments;
    if (std.mem.eql(u8, call.name, "tenant_lookup")) {
        const key = args.key orelse return error.InvalidArgument;
        if (args.data != null or key.len == 0) return error.InvalidArgument;
        return .{ .route = .{ .op = .lookup, .table = args.table, .key = key, .tool_grant = grant }, .body = "" };
    }
    const batch = std.mem.eql(u8, call.name, "tenant_batch");
    if (if (batch) !grant.tenant_tool_writes else !std.mem.eql(u8, call.name, "tenant_query")) return error.InvalidArgument;
    const data = args.data orelse return error.InvalidArgument;
    if (args.key != null or data != .object) return error.InvalidArgument;
    return .{ .route = .{ .op = if (batch) .batch else .query, .table = args.table, .tool_grant = grant }, .body = try std.json.Stringify.valueAlloc(a, data, .{}) };
}

pub fn execute(a: A, server: *http.ApiHttpServer, identity: *?http.AuthenticatedIdentity, read: Context, write: Context, body: S) !?S {
    const caller = identity.* orelse return error.Forbidden;
    if (caller.tenant_session.len == 0) return error.Forbidden;
    const profile = server.tenantProfile() orelse return error.Forbidden;
    const tenant = try authority.tenantFromMetadata(a, caller.metadata_json) orelse return error.Forbidden;
    // Admit the envelope, including discovery and malformed calls, before
    // reading a grant or allocating the JSON tree. A nested document call
    // uses both leases and releases quota before its delivery checks.
    var admission: ?http.ApiHttpServer.TenantLease = try server.tenant_admission.acquireRequest(server.owner_alloc, tenant, profile);
    defer if (admission) |slot| slot.release();
    const grant = try grants.capture(a, server, caller, read);
    if (!grant.tenant_tools) return error.Forbidden;
    var held: ?quota.Lease = if (profile.clusterQuota(tenant)) |limit|
        try quota.Lease.reserve(a, server, profile.grants_table_id orelse return error.Forbidden, limit, tenant, read)
    else
        null;
    defer if (held) |q| q.release() catch {};
    const reply = try dispatch(a, server, identity, read, write, body, grant, &admission, &held);
    if (held) |q| {
        // Discovery and early errors have no document delivery check.
        held = null;
        try q.release();
        var active = try read.platformDeadline();
        active.deadline_ns = @min(active.deadline_ns orelse q.deadline, q.deadline);
        try grant.recheck(try grants.capture(a, server, identity.* orelse return error.Forbidden, active));
    }
    return reply;
}

fn dispatch(a: A, server: *http.ApiHttpServer, identity: *?http.AuthenticatedIdentity, read: Context, write: Context, body: S, grant: grants.Cut, admission: *?http.ApiHttpServer.TenantLease, held: *?quota.Lease) !?S {
    const req = std.json.parseFromSliceLeaky(Request, a, body, .{ .parse_numbers = false }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return try failure(a, .null, -32600, "Invalid request"),
    };
    if (!std.mem.eql(u8, req.jsonrpc, "2.0")) return try failure(a, .null, -32600, "Invalid request");
    const id = req.id orelse {
        if (std.mem.eql(u8, req.method, "notifications/initialized")) return null;
        return try failure(a, .null, -32600, "Missing id");
    };
    if (id != .integer and id != .number_string and id != .string) return try failure(a, .null, -32600, "Invalid id");
    if (std.mem.eql(u8, req.method, "initialize")) return try success(a, id, .{ .protocolVersion = version, .capabilities = .{ .tools = .{ .listChanged = false } }, .serverInfo = .{ .name = "antfly-tenant", .version = "1" } });
    if (std.mem.eql(u8, req.method, "ping")) return try success(a, id, struct {}{});
    if (std.mem.eql(u8, req.method, "tools/list")) return try list(a, id, grant.tenant_tool_writes);
    if (!std.mem.eql(u8, req.method, "tools/call")) return try failure(a, id, -32601, "Method not found");
    var call = plan(a, req.params orelse .null, grant) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return try failure(a, id, -32602, "Invalid tool or arguments"),
    };
    call.route.admission = admission;
    call.route.quota_lease = held;
    const result = docs.execute(a, server, identity, if (call.route.op == .batch) write else read, call.route, "", call.body) catch |err| switch (err) {
        error.TenantOverloaded, error.TenantQuotaUnavailable, error.OutOfMemory => return err,
        else => return try content(a, id, true, "Tenant operation unavailable"),
    };
    if (result.status >= 400) return try content(a, id, true, "Tenant operation unavailable");
    return try content(a, id, false, result.body);
}
