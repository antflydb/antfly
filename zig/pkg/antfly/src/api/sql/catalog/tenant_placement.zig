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
};

fn decimal(a: A, number: u64) !S {
    return std.fmt.allocPrint(a, "{d}", .{number});
}

pub fn execute(a: A, server: *Server, identity: http.AuthenticatedIdentity, context: Context, command: local.sql_compiler.TenantPlacement, params: []const std.json.Value) !?S {
    try authorize(server, identity);
    const profile = server.tenantProfile() orelse return error.Forbidden;
    if (!profile.placement.sql_management) return error.Forbidden;
    const mode = if (command.mode) |name| try Mode.parse(name) else null;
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
        buffer[count] = .{ .entry = entry, .key = key, .current = request, .owner = owner };
        count += 1;
    }
    if (count == 0) return error.Forbidden;
    const pairs = buffer[0..count];
    std.mem.sort(Pair, pairs, {}, less);
    try validateGroup(pairs);
    const first = pairs[0].current;
    if (command.expected) |expected| if (expected != first.generation) return error.VersionConflict;
    if (mode) |m| {
        if (first.generation == 0 or first.mode != m.goal or first.text != m.text or first.vector != m.vector) {
            const generation = std.math.add(u64, first.generation, 1) catch return error.VersionConflict;
            for (pairs) |pair| {
                var next = pair.current;
                next.generation = @max(generation, pair.entry.partition.?.generation);
                next.mode = m.goal;
                next.text = m.text;
                next.vector = m.vector;
                if (count > 1 and (m.goal == .indexes or m.goal == .retire)) return error.InvalidSqlParameters;
                try tx.put(a, pair.key, next);
                _ = try routing.parseRequest(a, tx.writes.items[tx.writes.items.len - 1].value, pair.entry);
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
        };
    }
    return try std.json.Stringify.valueAlloc(a, status, .{});
}
