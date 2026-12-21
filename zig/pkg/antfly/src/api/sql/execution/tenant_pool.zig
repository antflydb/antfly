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

//! Verify the full physical roster only at a transition. Ordinary requests
//! use the owner fence and never enumerate the cluster.
const std = @import("std");
const A = std.mem.Allocator;
const S = []const u8;
const Span = struct {
    start: S,
    end: ?S,
    fn less(_: void, l: Span, r: Span) bool {
        return std.mem.lessThan(u8, l.start, r.start);
    }
};
const Group = struct {
    count: u16,
    leader: u64 = 0,
    observed: bool = false,
    quepaxa: ?bool = null,
    fingerprint: ?[32]u8 = null,
    members: std.StaticBitSet(256) = .empty,
    peers: std.StaticBitSet(256) = .empty,
};

pub fn check(a: A, snapshot: anytype, targets: []const u64, pool: []const u64, comptime fingerprint: anytype) !void {
    if (targets.len == 0 or pool.len < 3 or pool.len > 256) return error.ReadUnavailable;
    var groups: std.AutoHashMapUnmanaged(u64, Group) = .empty;
    defer groups.deinit(a);
    var stores: std.AutoHashMapUnmanaged([2]u64, void) = .empty;
    defer stores.deinit(a);
    var spans: std.ArrayList(Span) = .empty;
    defer spans.deinit(a);
    for (targets) |id| {
        const count = for (snapshot.tables) |table| {
            if (table.table_id == id) break table.desired_replica_count;
        } else return error.ReadUnavailable;
        if (count < 3 or count > pool.len) return error.ReadUnavailable;
        spans.clearRetainingCapacity();
        for (snapshot.ranges) |range| {
            if (range.table_id != id) continue;
            if (range.group_id == 0 or groups.contains(range.group_id)) return error.ReadUnavailable;
            try groups.put(a, range.group_id, .{ .count = count });
            try spans.append(a, .{ .start = range.start_key, .end = range.end_key });
        }
        if (spans.items.len == 0) return error.ReadUnavailable;
        std.mem.sort(Span, spans.items, {}, Span.less);
        var cursor: ?S = "";
        for (spans.items) |span| {
            if (!std.mem.eql(u8, span.start, cursor orelse return error.ReadUnavailable)) return error.ReadUnavailable;
            if (span.end) |end| if (!std.mem.lessThan(u8, span.start, end)) return error.ReadUnavailable;
            cursor = span.end;
        }
        if (cursor != null) return error.ReadUnavailable;
    }
    for (snapshot.merged_group_statuses) |g| {
        const state = groups.getPtr(g.group_id) orelse continue;
        if (state.observed or g.leader_known != (g.leader_store_id != 0) or !g.voter_count_known or g.voter_count != state.count or
            g.healthy_voter_reports != state.count or g.joint_consensus or g.transition_pending or g.restore_pending or
            g.replay_required or g.cutover_ready or g.reads_ready_after_cutover)
            return error.ReadUnavailable;
        state.observed = true;
        if (g.voter_set_known) state.fingerprint = g.voter_set_fingerprint;
        state.leader = g.leader_store_id;
    }
    for (snapshot.placement_intents) |intent| {
        const group = intent.record.group_id;
        const index = std.mem.indexOfScalar(u64, pool, intent.record.local_node_id);
        const state = groups.getPtr(group) orelse {
            if (index != null) return error.ReadUnavailable;
            continue;
        };
        const slot = index orelse return error.ReadUnavailable;
        const quepaxa = intent.record.bootstrap_mode == .quepaxa_genesis;
        if (state.quepaxa != null and state.quepaxa.? != quepaxa) return error.ReadUnavailable;
        state.quepaxa = quepaxa;
        if (intent.serving_state != .serving or intent.learner_node_ids.len != 0) return error.ReadUnavailable;
        // QuePaxa has no leader. Only a uniform serving roster with a
        // matching, reported voter set can substitute for leader evidence.
        if (quepaxa and (state.count != 3 or state.leader != 0 or intent.record.metadata_version == 0 or
            state.fingerprint == null)) return error.ReadUnavailable;
        if (intent.store_id == 0 or state.members.isSet(slot) or intent.peer_node_ids.len != state.count or
            (try stores.getOrPut(a, .{ group, intent.store_id })).found_existing) return error.ReadUnavailable;
        var peers: std.StaticBitSet(256) = .empty;
        for (intent.peer_node_ids) |peer| peers.set(std.mem.indexOfScalar(u64, pool, peer) orelse return error.ReadUnavailable);
        if (peers.count() != state.count or (state.members.count() != 0 and !peers.eql(state.peers))) return error.ReadUnavailable;
        if (state.members.count() == 0) if (state.fingerprint) |expected| {
            if (!std.meta.eql(expected, fingerprint(intent.peer_node_ids, null))) return error.ReadUnavailable;
        };
        state.peers = peers;
        state.members.set(slot);
    }
    var it = groups.iterator();
    while (it.next()) |entry| {
        const g = entry.value_ptr;
        if (!g.observed or g.members.count() != g.count or !g.members.eql(g.peers)) return error.ReadUnavailable;
        if (g.quepaxa != true and !stores.contains(.{ entry.key_ptr.*, g.leader })) return error.ReadUnavailable;
    }
}

test "dedicated pool requires all ranges, live matching voters and no foreign work" {
    const Table = struct { table_id: u64 = 7, desired_replica_count: u16 = 3 };
    const Range = struct { table_id: u64 = 7, group_id: u64 = 2, start_key: S = "", end_key: ?S = null };
    const Status = struct {
        group_id: u64 = 2,
        leader_known: bool = true,
        leader_store_id: u64 = 1,
        voter_count_known: bool = true,
        voter_set_known: bool = true,
        voter_set_fingerprint: [32]u8 = @splat(7),
        voter_count: u16 = 3,
        healthy_voter_reports: u16 = 3,
        joint_consensus: bool = false,
        transition_pending: bool = false,
        replay_required: bool = false,
        restore_pending: bool = false,
        cutover_ready: bool = false,
        reads_ready_after_cutover: bool = false,
    };
    const Intent = struct {
        record: struct { group_id: u64 = 2, local_node_id: u64, bootstrap_mode: enum { raft, quepaxa_genesis } = .raft, metadata_version: u64 = 1 },
        store_id: u64,
        peer_node_ids: []const u64 = &.{ 1, 2, 3 },
        learner_node_ids: []const u64 = &.{},
        serving_state: enum { serving, staging } = .serving,
    };
    const Test = struct {
        fn digest(_: []const u64, _: ?u64) [32]u8 {
            return @splat(7);
        }
    };
    const pool = &[_]u64{ 1, 2, 3 };
    var intents: [4]Intent = undefined;
    for (&intents, 1..) |*intent, n| intent.* = .{ .record = .{ .local_node_id = n }, .store_id = n };
    intents[3].record.group_id = 9;
    var ranges = [_]Range{.{}};
    var statuses = [_]Status{.{}};
    const snapshot = .{ .tables = [_]Table{.{}}, .ranges = &ranges, .merged_group_statuses = &statuses, .placement_intents = &intents };
    const a = std.testing.allocator;
    try check(a, snapshot, &.{7}, pool, Test.digest);
    intents[3].record.local_node_id = 3;
    try std.testing.expectError(error.ReadUnavailable, check(a, snapshot, &.{7}, pool, Test.digest));
    intents[3].record.local_node_id = 4;
    snapshot.ranges[0].start_key = "x";
    try std.testing.expectError(error.ReadUnavailable, check(a, snapshot, &.{7}, pool, Test.digest));
    snapshot.ranges[0].start_key = "";
    snapshot.merged_group_statuses[0].transition_pending = true;
    try std.testing.expectError(error.ReadUnavailable, check(a, snapshot, &.{7}, pool, Test.digest));
    snapshot.merged_group_statuses[0].transition_pending = false;
    intents[1].peer_node_ids = &.{ 1, 2, 2 };
    try std.testing.expectError(error.ReadUnavailable, check(a, snapshot, &.{7}, pool, Test.digest));
    intents[1].peer_node_ids = pool;
    statuses[0].leader_known = false;
    statuses[0].leader_store_id = 0;
    try std.testing.expectError(error.ReadUnavailable, check(a, snapshot, &.{7}, pool, Test.digest));
    intents[0].record.bootstrap_mode = .quepaxa_genesis;
    try std.testing.expectError(error.ReadUnavailable, check(a, snapshot, &.{7}, pool, Test.digest));
    for (intents[0..3]) |*intent| intent.record.bootstrap_mode = .quepaxa_genesis;
    try check(a, snapshot, &.{7}, pool, Test.digest);
    statuses[0].voter_set_fingerprint = @splat(9);
    try std.testing.expectError(error.ReadUnavailable, check(a, snapshot, &.{7}, pool, Test.digest));
}
