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

//! Two temporary namespaces with independent SQL command owners.
const std = @import("std");
const local = @import("antfly_local_sources");
const ApplyStore = @import("../../storage/apply_store.zig").ApplyStore;
const domain = local.system_catalog_domain;

pub const owner: local.common_topology_records.RelationPersistence.Owner = .{ .issuer_node_id = 7, .connection_id = @splat('1'), .wire_epoch = @splat(2), .execution_instance = @splat(3), .connection_generation = 1, .principal_digest = @splat(4) };
pub fn install(store: *ApplyStore, a: std.mem.Allocator, group: u64) ![2]domain.Resource {
    const catalog = @import("../../../system_catalog/storage.zig");
    var second = owner;
    // Two independent sources owned by the same issuer, rather than an
    // impossible simultaneous reuse of one live backend after DISCARD.
    second.connection_id = @splat('2');
    second.connection_generation += 1;
    var first_name: [72]u8 = undefined;
    var second_name: [72]u8 = undefined;
    const values: [2]domain.Resource = .{
        .{ .kind = .namespace, .id = 901, .parent_id = 1, .name = try a.dupe(u8, try owner.namespace(&first_name)), .sql_temporary_owner = owner },
        .{ .kind = .namespace, .id = 902, .parent_id = 1, .name = try a.dupe(u8, try second.namespace(&second_name)), .sql_temporary_owner = second },
    };
    var write = try store.store.beginWriteTxn();
    errdefer write.abort();
    const authority = @import("../../../system_catalog/lock_authority.zig");
    const sources = @import("../../../system_catalog/temporary_source_binding.zig");
    const incarnation: [16]u8 = @splat(0x11); // initialized metadata '1111…'
    const source_ns: authority.scopes.ledger.Namespace = .{ .home = .metadata, .group = group, .incarnation = incarnation };
    for (values, 0..) |resource, i| {
        const selected = resource.sql_temporary_owner.?;
        const registration: authority.scopes.Registration = .{ .group = group, .connection = selected.connection_id, .nonce = @splat(@as(u8, @intCast(31 + i))), .standalone = false, .lease = .{
            .backend = .{ .incarnation = incarnation, .id = @splat(@as(u8, @intCast(41 + i))), .fence = 1 },
            .database = resource.parent_id,
            .node = selected.issuer_node_id,
            .principal = try authority.principalDigest(a, .bootstrap),
            .expires_at_ms = 1000,
        } };
        const context: authority.Context = .{ .a = a, .actor = .{ .session_user = .bootstrap, .credential = "" }, .database = resource.parent_id, .standalone = false };
        try authority.scopes.register(a, &write, source_ns, registration, context);
        const command: authority.scopes.Command = .{ .sequence = 1, .nonce = @splat(@as(u8, @intCast(51 + i))), .executor = selected.execution_instance };
        const fence: authority.scopes.CommandFence = .{ .group = group, .backend = registration.lease.backend, .command = command, .database = resource.parent_id, .principal = registration.lease.principal, .standalone = false };
        _ = try authority.scopes.begin(a, &write, source_ns, registration.lease.backend, command, fence);
        try sources.stage(a, &write, try sources.prepare(a, &write, group, resource, fence));
    }
    const meta = try catalog.readMeta(a, &write, group);
    try catalog.applyDelta(a, &write, group, .{ .upserts = @constCast(&values), .removes = &.{}, .next_id = @max(meta.next_id, 903) }, meta, std.fmt.bytesToHex(incarnation, .lower));
    try write.commit();
    return values;
}

pub fn endOwner(store: *ApplyStore, a: std.mem.Allocator, group: u64, resource: domain.Resource) !void {
    const index = @import("../../../system_catalog/temporary_namespace_index.zig");
    const sources = @import("../../../system_catalog/temporary_source_binding.zig");
    const reference = (try index.reference(resource)) orelse return error.InvalidSqlTemporaryNamespace;
    var txn = try store.store.beginWriteTxn();
    errdefer txn.abort();
    try sources.fenceOwner(a, &txn, group, @splat(0x11), reference);
    try txn.commit();
}
