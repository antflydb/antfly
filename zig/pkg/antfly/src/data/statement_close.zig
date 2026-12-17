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

//! Pure admission for background idle closes. Never called by query execution.
const std = @import("std");
const local = @import("antfly_local_sources");
const Fence = local.metadata_catalog_route_contract.CatalogRouteFence;
const Timeline = local.common_topology_records.TableRecord.StatementTimeline;
const Receipt = local.storage_db_apply_receipts.OrderedApplyReceipt;
const visibility = local.storage_db_apply_receipts.visibility;
const Proof = local.storage_read_consistency.ReadSafetyBarrier.FrozenProof;
const Time = @FieldType(visibility.Progress, "closed");

/// Sample under proposal serialization after the storage probe. Use the
/// shared installation/apply cursor, not the raw Raft applied cursor.
pub const Admission = struct {
    group_id: u64,
    local_leader: bool,
    incarnation: u128,
    mount: ?u64,
    term: u64,
    committed: u64,
    completed: u64,
    current_term_barrier: ?Receipt,
    /// From replicated owner activation. Catalog presence alone cannot opt in.
    activation: ?Timeline,
    /// Require stable ownership, no topology/restore fence, compatible
    /// membership and active format. The normal write gate still applies.
    maintenance_allowed: bool,
    /// Accepted close for this group and term, even on a lost reply.
    outstanding_index: ?u64,
};

/// Caller validates the authoritative route and takes a local leader proof
/// with mount before probing Progress.load on the bound DB. Revalidate the
/// route at acceptance. Only the resulting logical time enters the command.
pub fn eligibleThrough(
    fence: *const Fence,
    before: Proof,
    binding: visibility.Binding,
    progress: visibility.Progress,
    now: Admission,
    physical: u64,
) !?Time {
    const timeline = fence.statement_timeline orelse return null;
    try fence.validate();
    if (comptime @hasField(@TypeOf(fence.route), "execution")) {
        if (fence.route.execution != .raft) return null;
    }
    if (!now.maintenance_allowed or now.group_id != fence.route.group_id or
        !std.meta.eql(timeline, now.activation orelse return null)) return null;
    if (before.incarnation == 0 or before.term == 0 or before.local_mount == null or
        before.applied_index == 0 or now.completed != now.committed) return null;
    try before.requireMount(now.mount);
    try before.validate(now.incarnation, now.term, now.local_leader, now.committed);
    const barrier = now.current_term_barrier orelse return null;
    if (barrier.term != now.term or barrier.index == 0 or barrier.index > now.completed) return null;
    if (now.outstanding_index) |index| if (index > now.completed) return null;

    const ns = fence.route.identity_namespace;
    if (!binding.namespace.eql(.{ .table_id = ns.table_id, .shard_id = ns.shard_id, .range_id = ns.range_id }) or
        !std.meta.eql(progress.owner.lineage, timeline.lineage) or
        !std.meta.eql(progress.owner.incarnation, binding.domain() orelse return error.InvalidTimelineOwner))
        return error.InvalidTimelineOwner;
    // A no-op barrier may advance Raft without writing a primary receipt.
    if (progress.position.index == 0 or progress.position.term == 0 or
        progress.position.index > now.completed or progress.position.term > now.term) return error.InvalidTimelinePosition;
    return progress.idleClose(physical);
}

pub fn checkAdmission() !void { // idle close requires a stable activated leader and suppresses outstanding proposals
    const realm: [32]u8 = @splat('a');
    const timeline = try Timeline.derive(realm, 1, 3);
    var fence: Fence = .{
        .metadata_group_id = 1,
        .metadata_incarnation = realm,
        .catalog_revision = 10,
        .table_id = 1,
        .topology_epoch = 7,
        .statement_timeline = timeline,
        .route = .{ .group_id = 2, .range_id = 3, .identity_namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 3 } },
    };
    const binding: visibility.Binding = .{ .root = 4, .namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 3 } };
    const proof: Proof = .{ .incarnation = 5, .term = 6, .applied_index = 12, .local_mount = 7 };
    var progress: visibility.Progress = .{
        .owner = .{ .incarnation = binding.domain().?, .lineage = timeline.lineage },
        .position = .{ .term = 5, .index = 11 },
        .last = Time.tick(8),
        .closed = Time.tick(8),
    };
    var now: Admission = .{
        .group_id = 2,
        .local_leader = true,
        .incarnation = 5,
        .mount = 7,
        .term = 6,
        .committed = 12,
        .completed = 12,
        .current_term_barrier = .{ .term = 6, .index = 12 },
        .activation = timeline,
        .maintenance_allowed = true,
        .outstanding_index = 13,
    };
    try std.testing.expect(try eligibleThrough(&fence, proof, binding, progress, now, 9) == null);
    now.outstanding_index = 12;
    try std.testing.expectEqual(Time.tick(9), (try eligibleThrough(&fence, proof, binding, progress, now, 9)).?);
    try std.testing.expect(try eligibleThrough(&fence, proof, binding, progress, now, 7) == null);
    now.mount = 8;
    try std.testing.expectError(error.NotLeader, eligibleThrough(&fence, proof, binding, progress, now, 9));
    now.mount = 7;
    now.activation = try Timeline.derive(realm, 1, 4);
    try std.testing.expect(try eligibleThrough(&fence, proof, binding, progress, now, 9) == null);
    now.activation = timeline;
    progress.owner.incarnation[0] ^= 1;
    try std.testing.expectError(error.InvalidTimelineOwner, eligibleThrough(&fence, proof, binding, progress, now, 9));
    fence.statement_timeline = null;
    try std.testing.expect(try eligibleThrough(&fence, proof, binding, progress, now, 9) == null);
}
