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

//! Routing changes only after both tables have serving policies. No
//! publication, capability or physical name is supplied by a client.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const http = @import("antfly_source_root").antfly_sources.http_server;
const local = @import("antfly_local_sources");
const Adapter = @import("execution.zig").Adapter;
const grants = @import("tenant_grant.zig");
const authority = @import("../../../usermgr/mod.zig").row_policy_authority;
const Profile = local.common_config.TenantProfile;
const Table = local.sql_catalog.Table;
const S = []const u8;
const A = std.mem.Allocator;
const eq = std.mem.eql;

pub const Pin = struct {
    control: S,
    key: S,
    version: u64,
    digest: ?[32]u8,
    active: u64,
    epoch: u64 = 0,

    pub fn read(a: A, adapter: *Adapter, control: S, key: S) !?local.api_table_read_source.LookupResponse {
        try adapter.context.ensureActive();
        return (adapter.server.table_reads orelse return error.ReadUnavailable).lookup(a, control, key, .{
            .include_primary_digest = true,
            .preserve_json_numbers = true,
            .retry_remote_read_index = true,
            .execution_deadline_ns = adapter.context.deadline_ns,
            .cancellation = adapter.context.cancellation,
        }, .read_index);
    }

    pub fn validate(self: Pin, a: A, adapter: *Adapter) !void {
        const row = try read(a, adapter, self.control, self.key);
        if (row) |doc| {
            if (self.version == 0 or doc.version != self.version or !std.meta.eql(self.digest, doc.expected_content_digest)) return error.VersionConflict;
        } else if (self.version != 0) return error.VersionConflict;
    }
};

pub const Request = Profile.placement_types.control.Request;

pub const max_request_bytes = 4096;

pub fn parseRequest(a: A, raw: S, entry: Profile.Table) !Request {
    if (raw.len > max_request_bytes) return error.Forbidden;
    const request = record_reader.parseFromSliceLeaky(Request, a, raw, .{}) catch return error.Forbidden;
    const part = entry.partition orelse return error.Forbidden;
    try request.validate(entry.replica_source orelse return error.Forbidden, entry.table_id, part.generation);
    if (entry.replica_principal) |principal| if (!eq(u8, principal, request.worker)) return error.Forbidden;
    if ((request.text and entry.native_text_index == null) or (request.vector and entry.native_vector_index == null)) return error.Forbidden;
    return request;
}

fn worker(adapter: *Adapter, a: A, entry: Profile.Table, tenant: S, principal: S) !bool {
    const part = entry.partition orelse return false;
    if (!part.pooled) return eq(u8, tenant, part.tenant_id) and eq(u8, entry.replica_principal orelse return false, principal);
    const config = adapter.server.tenantProfile() orelse return false;
    const root = entry.replica_source orelse return false;
    if ((config.partitionFor(root, tenant) orelse return false).table_id != entry.table_id) return false;
    const control = try grants.controlTable(a, adapter.server, adapter.context, config.grants_table_id orelse return false);
    const bounds = try authority.tenant_scope.Range.init(a, tenant, null);
    const key = try std.fmt.allocPrint(a, "c1/{d}/{s}placement", .{ root, bounds.from });
    const row = try Pin.read(a, adapter, control, key) orelse return false;
    const request = try parseRequest(a, row.json, entry);
    return eq(u8, request.worker, principal);
}

// A retained binding must still have this request's own route. In
// particular, an old prepared plan cannot bypass a subsequent switch.
pub fn verify(adapter: *Adapter, a: A, entry: Profile.Table) !void {
    const cuts = adapter.tenant_policies orelse return error.Forbidden;
    if (entry.partitioned and adapter.copying_root == entry.table_id) return;
    if (entry.partition) |part| {
        const caller = adapter.identity.* orelse return error.Forbidden;
        const tenant = try authority.tenantFromMetadata(a, caller.metadata_json) orelse return error.Forbidden;
        if (!part.pooled and !eq(u8, tenant, part.tenant_id)) return error.Forbidden;
        if (adapter.binding_partition == entry.table_id) return;
        if (cuts.owners.get(entry.replica_source.?)) |pin| if (pin.active == entry.table_id) return;
        if (try worker(adapter, a, entry, tenant, caller.credential_principal)) return;
    }
    const pin = cuts.owners.get(entry.replica_source orelse entry.table_id) orelse return error.Forbidden;
    if (pin.active != entry.table_id) return error.VersionConflict;
}

pub fn destination(adapter: *Adapter, a: A, binding: Table, entry: Profile.Table) anyerror!?Table {
    if (!entry.partitioned and entry.partition == null) return null;
    const config = adapter.server.tenantProfile() orelse return error.Forbidden;
    const cuts = adapter.tenant_policies orelse return error.Forbidden;
    const caller = if (adapter.identity.*) |*value| value else return error.Forbidden;
    const tenant = try authority.tenantFromMetadata(a, caller.metadata_json) orelse return error.Forbidden;
    const scope = binding.scope orelse return error.Forbidden;
    if (!eq(u8, scope.database, "default") or !eq(u8, scope.namespace, "public") or binding.storage_mode != .document or
        binding.partition_family != null or binding.external_base_source != null) return error.Forbidden;
    if (entry.partition) |part| {
        if ((!part.pooled and !eq(u8, tenant, part.tenant_id)) or !eq(u8, scope.name, part.name)) return error.Forbidden;
        // Only the enrolled copy worker can address an inactive partition.
        if (adapter.binding_partition != entry.table_id and !try worker(adapter, a, entry, tenant, caller.credential_principal)) return error.Forbidden;
        return null;
    }
    if (adapter.binding_partition != null) return error.Forbidden;
    if (adapter.copying_root == entry.table_id) return null;
    const ca = cuts.allocator;
    const candidate = config.partitionFor(entry.table_id, tenant);
    const slot = try cuts.owners.getOrPut(ca, entry.table_id);
    if (!slot.found_existing) {
        errdefer _ = cuts.owners.remove(entry.table_id);
        const control = try grants.controlTable(ca, adapter.server, adapter.context, config.grants_table_id orelse return error.Forbidden);
        const bounds = try authority.tenant_scope.Range.init(ca, tenant, null);
        const key = try std.fmt.allocPrint(ca, "c1/{d}/{s}handoff", .{ entry.table_id, bounds.from });
        const row = try Pin.read(ca, adapter, control, key);
        var pin = Pin{ .control = control, .key = key, .version = 0, .digest = null, .active = entry.table_id };
        if (row) |doc| {
            if (doc.version == 0 or doc.json.len > 1024) return error.Forbidden;
            const owner = try record_reader.parseFromSliceLeaky(Profile.placement_types.Owner, a, doc.json, .{});
            if (owner.epoch == 0) return error.Forbidden;
            pin.epoch = owner.epoch;
            if (try owner.dedicated(entry.table_id, if (candidate) |t| t.table_id else owner.partition)) {
                if (candidate == null) return error.Forbidden;
                pin.active = owner.target;
            }
            pin.version = doc.version;
            pin.digest = doc.expected_content_digest orelse return error.Forbidden;
        }
        slot.value_ptr.* = pin;
    }
    if (slot.value_ptr.active == entry.table_id) return null;
    const dest = candidate orelse return error.Forbidden;
    if (!(cuts.cuts.get(entry.table_id) orelse return error.Forbidden).portable or
        try http.resolveEffectiveRowFilterJson(a, caller.*, binding.physical_name) != null) return error.Forbidden;
    // Resolve and authorize the destination exactly like a named relation.
    // Require identical schemas and independently installed tenant policies.
    adapter.binding_partition = dest.table_id;
    defer adapter.binding_partition = null;
    if (caller.gateway_policy != null) adapter.partition_resource = scope.name;
    defer adapter.partition_resource = null;
    const target = (try adapter.resolveMany(a, &.{.{ .database = "default", .namespace = "public", .table = dest.partition.?.name }}, .read))[0];
    if (target.id != dest.table_id or !eq(u8, binding.schema_json, target.schema_json) or
        !(cuts.cuts.get(dest.table_id) orelse return error.Forbidden).portable or
        try http.resolveEffectiveRowFilterJson(a, caller.*, target.physical_name) != null) return error.Forbidden;
    return target;
}
