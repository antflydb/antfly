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

//! One readiness decision for lifecycle observation and replication work.
//! The snapshot owns all placement records referenced by the evidence index.
const std = @import("std");
const Allocator = std.mem.Allocator;
const platform_time = @import("antfly_platform").time;
const metadata_api = @import("api.zig");
const metadata_reconciler = @import("reconciler.zig");
const metadata_table_manager = @import("table_manager.zig");
const metadata_transition_state = @import("transition_state.zig");

pub fn placementEvidence(a: Allocator, snapshot: *const metadata_api.AdminSnapshot) !?metadata_reconciler.StoreEvidenceIndex {
    for (snapshot.placement_intents) |intent| {
        if (intent.record.bootstrap_mode == .quepaxa_genesis) return try indexReports(a, snapshot);
    }
    return null;
}

fn indexReports(a: Allocator, snapshot: *const metadata_api.AdminSnapshot) !metadata_reconciler.StoreEvidenceIndex {
    return metadata_reconciler.StoreEvidenceIndex.init(a, .{
        .placement_intents = snapshot.placement_intents,
        .stores = snapshot.stores,
        .merged_group_statuses = snapshot.merged_group_statuses,
    });
}

/// A local catalog can observe its projection before remote routing is
/// advertised. Backfill also supports embedded fixtures without a status feed.
/// A write barrier requires a placed quorum for every range.
pub const Requirement = enum { local, routed, backfill, write_quorum };

pub fn projected(a: Allocator, snapshot: *const metadata_api.AdminSnapshot, table_id: u64, requirement: Requirement) !bool {
    var placements: ?metadata_reconciler.StoreEvidenceIndex = if (requirement == .write_quorum)
        try indexReports(a, snapshot)
    else
        try placementEvidence(a, snapshot);
    defer if (placements) |*index| index.deinit();
    return tableReady(snapshot, if (placements) |*index| index else null, table_id, requirement);
}

pub fn tableReady(snapshot: *const metadata_api.AdminSnapshot, placements: ?*const metadata_reconciler.StoreEvidenceIndex, table_id: u64, requirement: Requirement) bool {
    if (requirement == .backfill and snapshot.ranges.len == 0 and snapshot.merged_group_statuses.len == 0) return true;
    var found = false;
    const now_ms = if (placements != null) platform_time.realtimeNs() / std.time.ns_per_ms else 0;
    for (snapshot.ranges) |range| {
        if (range.table_id != table_id) continue;
        found = true;
        if (!groupReady(snapshot, placements, range.group_id, requirement, now_ms)) return false;
    }
    return found;
}

fn groupReady(snapshot: *const metadata_api.AdminSnapshot, placements: ?*const metadata_reconciler.StoreEvidenceIndex, group_id: u64, requirement: Requirement, now_ms: u64) bool {
    const quepaxa = if (placements) |index| index.isQuePaxaPlacement(group_id) else false;
    const status = findMergedGroupStatus(snapshot, group_id) orelse
        return requirement == .backfill and !quepaxa and groupReadyForReplicationWithoutHealthStatus(snapshot, group_id);
    if (status.updated_at_millis == 0 or status.joint_consensus or status.transition_pending or status.restore_pending) return false;
    if (status.replay_required and !status.replay_caught_up) return false;
    if (quepaxa) {
        const evidence = placements.?;
        return if (requirement == .write_quorum)
            evidence.hasFreshQuePaxaQuorum(group_id, .{}, now_ms)
        else
            evidence.hasFreshQuePaxaPlacement(group_id, .{}, now_ms);
    }
    if (requirement != .local and !status.leader_known) return false;
    if (requirement == .write_quorum) {
        const evidence = placements orelse return false;
        return evidence.hasFreshRaftQuorum(snapshot.placement_intents, status, .{}, now_ms);
    }
    return groupHasExpectedHealthyPlacement(snapshot, group_id, status);
}

fn findMergedGroupStatus(
    snapshot: *const metadata_api.AdminSnapshot,
    group_id: u64,
) ?metadata_reconciler.MergedGroupStatus {
    for (snapshot.merged_group_statuses) |status| {
        if (status.group_id == group_id) return status;
    }
    return null;
}

fn groupReadyForReplicationWithoutHealthStatus(
    snapshot: *const metadata_api.AdminSnapshot,
    group_id: u64,
) bool {
    const expected = countPlacementIntentsForGroup(snapshot.placement_intents, group_id);
    if (expected == 0) return false;
    const readiness = metadata_transition_state.readinessForGroup(
        group_id,
        snapshot.split_transitions,
        snapshot.merge_transitions,
    );
    if (readiness.transition_pending) return false;
    if (readiness.replay_required and !readiness.replay_caught_up) return false;
    for (snapshot.restore_progresses) |progress| {
        if (progress.group_id == group_id) return false;
    }
    return true;
}

fn groupHasExpectedHealthyPlacement(
    snapshot: *const metadata_api.AdminSnapshot,
    group_id: u64,
    status: metadata_reconciler.MergedGroupStatus,
) bool {
    const expected = countPlacementIntentsForGroup(snapshot.placement_intents, group_id);
    if (status.voter_count_known) {
        if (expected > 0 and status.voter_count != expected) return false;
        return status.healthy_voter_reports >= status.voter_count;
    }
    if (expected == 0) return true;
    return countHealthyStoresReportingGroup(snapshot.stores, group_id) >= expected;
}

fn countPlacementIntentsForGroup(intents: anytype, group_id: u64) u16 {
    var count: u16 = 0;
    for (intents) |intent| {
        if (intent.record.group_id == group_id) count +|= 1;
    }
    return count;
}

fn countHealthyStoresReportingGroup(stores: []const metadata_table_manager.StoreRecord, group_id: u64) usize {
    var count: usize = 0;
    for (stores) |store| {
        if (!store.live) continue;
        if (!std.mem.eql(u8, store.health_class, "healthy")) continue;
        for (store.group_statuses) |group_status| {
            if (group_status.group_id != group_id) continue;
            count += 1;
            break;
        }
    }
    return count;
}

test "catalog convergence checks fresh voter reports and relocation generations on both engines" {
    try checkPlacement(3);
    try checkPlacement(5);
}

fn checkPlacement(comptime count: usize) !void {
    const a = std.testing.allocator;
    const now = platform_time.realtimeNs() / std.time.ns_per_ms;
    var nodes: [count]u64 = undefined;
    for (&nodes, 1..) |*node, id| node.* = id;
    var placements: [count]@import("../raft/reconciler.zig").PlacementIntent = undefined;
    var reports: [count]metadata_table_manager.GroupStatusReport = undefined;
    var stores: [count]metadata_table_manager.StoreRecord = undefined;
    const fingerprint = metadata_table_manager.voterSetFingerprint(&nodes, null);
    for (nodes, &placements, &reports, &stores, 0..) |node, *intent, *report, *store, i| {
        intent.* = .{
            .record = .{ .group_id = 9, .replica_id = node, .local_node_id = node, .bootstrap_mode = .quepaxa_genesis, .metadata_version = 1 },
            .store_id = node,
            .peer_node_ids = &nodes,
        };
        report.* = .{
            .group_id = 9,
            .updated_at_millis = now,
            .local_voter = true,
            .voter_count = count,
            .voter_set_known = true,
            .voter_set_fingerprint = fingerprint,
        };
        store.* = .{ .store_id = node, .node_id = node, .role = "data", .health_class = "healthy", .live = true, .group_statuses = reports[i..][0..1] };
    }
    var ranges = [_]metadata_table_manager.RangeRecord{.{ .group_id = 9, .table_id = 4, .range_id = 6, .start_key = "" }};
    var statuses = [_]metadata_reconciler.MergedGroupStatus{.{ .group_id = 9, .updated_at_millis = now }};
    const snapshot = metadata_api.AdminSnapshot{
        .status = .{ .metadata_group_id = 1, .metrics = .{} },
        .tables = &.{},
        .ranges = &ranges,
        .stores = &stores,
        .placement_intents = &placements,
        .split_transitions = &.{},
        .merge_transitions = &.{},
        .merged_group_statuses = &statuses,
    };
    for ([_]Requirement{ .local, .routed, .backfill, .write_quorum }) |mode| {
        try std.testing.expect(try projected(a, &snapshot, 4, mode));
        statuses[0].restore_pending = true;
        try std.testing.expect(!try projected(a, &snapshot, 4, mode));
        statuses[0].restore_pending = false;
    }
    // The merged status can reflect the first voter to finish replay.
    // A second voter still replaying must not count toward readiness.
    const member = &reports[count / 2];
    member.replay_required = true;
    reports[count - 1].replay_required = true;
    reports[count - 1].replay_caught_up = true;
    statuses[0].replay_required = true;
    statuses[0].replay_caught_up = true;
    for ([_]Requirement{ .local, .routed, .backfill }) |mode| {
        try std.testing.expect(!try projected(a, &snapshot, 4, mode));
    }
    try std.testing.expect(try projected(a, &snapshot, 4, .write_quorum));
    // A majority can accept writes. Convergence and backfill still wait
    // for every member of the new placement to report its matching cut.
    for (reports[0 .. count / 2]) |*report| report.updated_at_millis = 1;
    try std.testing.expect(!try projected(a, &snapshot, 4, .write_quorum));
    member.replay_caught_up = true;
    member.transition_pending = true;
    try std.testing.expect(!try projected(a, &snapshot, 4, .write_quorum));
    member.transition_pending = false;
    member.joint_consensus = true;
    try std.testing.expect(!try projected(a, &snapshot, 4, .write_quorum));
    member.joint_consensus = false;
    try std.testing.expect(try projected(a, &snapshot, 4, .write_quorum));
    try std.testing.expect(!try projected(a, &snapshot, 4, .routed));
    try std.testing.expect(!try projected(a, &snapshot, 4, .backfill));
    member.voter_set_fingerprint[0] ^= 1;
    try std.testing.expect(!try projected(a, &snapshot, 4, .write_quorum));
    member.voter_set_fingerprint = fingerprint;
    member.relocation_generation += 1;
    try std.testing.expect(!try projected(a, &snapshot, 4, .write_quorum));
    member.relocation_generation -= 1;
    member.raft_term = 1;
    try std.testing.expect(!try projected(a, &snapshot, 4, .write_quorum));
    member.raft_term = 0;
    placements[0].serving_state = .draining;
    try std.testing.expect(!try projected(a, &snapshot, 4, .write_quorum));

    // Reuse the same stale minority. The raw store count stays at a
    // majority throughout. The merged leader alone cannot vouch for it.
    for (&placements) |*intent| intent.record.bootstrap_mode = .persisted;
    placements[0].serving_state = .serving;
    const leader = count - 1;
    reports[leader].local_leader = true;
    statuses[0].leader_known = true;
    statuses[0].leader_store_id = stores[leader].store_id;
    statuses[0].healthy_voter_reports = count;
    member.replay_caught_up = false;
    try std.testing.expect(!try projected(a, &snapshot, 4, .write_quorum));
    member.replay_caught_up = true;
    try std.testing.expect(try projected(a, &snapshot, 4, .write_quorum));
    placements[count / 2].relocation_generation += 1;
    try std.testing.expect(!try projected(a, &snapshot, 4, .write_quorum));
    member.relocation_generation += 1;
    try std.testing.expect(try projected(a, &snapshot, 4, .write_quorum));
    member.voter_set_fingerprint[0] ^= 1;
    try std.testing.expect(!try projected(a, &snapshot, 4, .write_quorum));
    member.voter_set_fingerprint = fingerprint;
    stores[count / 2].node_id += count;
    try std.testing.expect(!try projected(a, &snapshot, 4, .write_quorum));
    stores[count / 2].node_id -= count;
    for (&reports) |*report| report.updated_at_millis = now;
    reports[leader].local_leader = false;
    try std.testing.expect(!try projected(a, &snapshot, 4, .write_quorum));
    reports[leader].local_leader = true;
    try std.testing.expect(try projected(a, &snapshot, 4, .write_quorum));
}
