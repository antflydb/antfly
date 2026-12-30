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
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const A = std.mem.Allocator;
const S = []const u8;
const Span = struct {
    table: u64,
    start: S,
    end: ?S,
    fn less(_: void, l: Span, r: Span) bool {
        if (l.table != r.table) return l.table < r.table;
        return std.mem.lessThan(u8, l.start, r.start);
    }
};
const Group = struct {
    count: u16,
    leader: u64 = 0,
    leader_present: bool = false,
    observed: bool = false,
    genesis: ?*const [3]u64 = null,
    successor: bool = false,
    fingerprint: ?[32]u8 = null,
    members: std.StaticBitSet(256) = .empty,
    peers: std.StaticBitSet(256) = .empty,
};

pub fn check(a: A, snapshot: anytype, targets: []const u64, pool: []const u64, comptime fingerprint: anytype) !void {
    if (targets.len == 0 or pool.len < 3 or pool.len > 256) return error.ReadUnavailable;
    var groups: std.AutoHashMapUnmanaged(u64, Group) = .empty;
    defer groups.deinit(a);
    // A profile may contain thousands of physical tables. Index the one
    // snapshot once, without a full range scan per table or node scan per peer.
    var slots: std.AutoHashMapUnmanaged(u64, u8) = .empty;
    defer slots.deinit(a);
    for (pool, 0..) |node, i| {
        if (node == 0 or slots.contains(node)) return error.ReadUnavailable;
        try slots.put(a, node, @intCast(i));
    }
    const Store = struct { node: u64, eligible: bool };
    var stores: std.AutoHashMapUnmanaged(u64, Store) = .empty;
    defer stores.deinit(a);
    for (snapshot.stores) |store| {
        if (stores.contains(store.store_id)) return error.ReadUnavailable;
        try stores.put(a, store.store_id, .{
            .node = store.node_id,
            .eligible = store.live and !store.drain_requested and std.mem.eql(u8, store.health_class, "healthy"),
        });
    }
    var tables: std.AutoHashMapUnmanaged(u64, u16) = .empty;
    defer tables.deinit(a);
    for (targets) |id| {
        if (id == 0 or tables.contains(id)) return error.ReadUnavailable;
        try tables.put(a, id, 0);
    }
    for (snapshot.tables) |table| {
        const count = tables.getPtr(table.table_id) orelse continue;
        if (count.* != 0 or table.desired_replica_count < 3 or table.desired_replica_count > pool.len) return error.ReadUnavailable;
        count.* = table.desired_replica_count;
    }
    var spans: std.ArrayList(Span) = .empty;
    defer spans.deinit(a);
    for (snapshot.ranges) |range| {
        const count = tables.get(range.table_id) orelse continue;
        if (count == 0 or range.group_id == 0 or groups.contains(range.group_id)) return error.ReadUnavailable;
        try groups.put(a, range.group_id, .{ .count = count });
        try spans.append(a, .{ .table = range.table_id, .start = range.start_key, .end = range.end_key });
    }
    for (snapshot.ranges) |range| {
        if (!tables.contains(range.table_id) and groups.contains(range.group_id)) return error.ReadUnavailable;
    }
    stable_sort.sort(Span, spans.items, {}, Span.less);
    var previous: u64 = 0;
    var covered: usize = 0;
    var cursor: ?S = null;
    for (spans.items) |span| {
        if (previous != span.table) {
            if (cursor != null) return error.ReadUnavailable;
            previous = span.table;
            covered += 1;
            cursor = "";
        }
        if (!std.mem.eql(u8, span.start, cursor orelse return error.ReadUnavailable)) return error.ReadUnavailable;
        if (span.end) |end| if (!std.mem.lessThan(u8, span.start, end)) return error.ReadUnavailable;
        cursor = span.end;
    }
    if (covered != targets.len or cursor != null) return error.ReadUnavailable;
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
    // Replacements can reuse the source replica ID on a different node.
    // Node and store uniqueness alone do not prove distinct replicas.
    var replicas: std.AutoHashMapUnmanaged([2]u64, void) = .empty;
    defer replicas.deinit(a);
    for (snapshot.placement_intents) |intent| {
        const group = intent.record.group_id;
        const index = slots.get(intent.record.local_node_id);
        const bound = stores.get(intent.store_id);
        const state = groups.getPtr(group) orelse {
            if (index != null or (bound != null and slots.contains(bound.?.node))) return error.ReadUnavailable;
            for (intent.peer_node_ids) |peer| if (slots.contains(peer)) return error.ReadUnavailable;
            for (intent.learner_node_ids) |peer| if (slots.contains(peer)) return error.ReadUnavailable;
            continue;
        };
        const slot = index orelse return error.ReadUnavailable;
        const store = bound orelse return error.ReadUnavailable;
        if (!store.eligible or store.node != intent.record.local_node_id) return error.ReadUnavailable;
        const replica = intent.record.replica_id;
        if (intent.store_id == 0 or state.members.isSet(slot) or replica == 0 or intent.peer_node_ids.len != state.count or
            intent.serving_state != .serving or intent.learner_node_ids.len != 0) return error.ReadUnavailable;
        if (intent.record.bootstrap_mode == .quepaxa_genesis) {
            // The fingerprint is order-independent. Mounting requires the
            // same ordered peers and one-based local ordinal on every voter.
            if (state.count != 3 or state.leader != 0 or state.fingerprint == null or
                intent.record.metadata_version == 0 or intent.relocation_generation != 0 or
                replica > 3 or intent.peer_node_ids[@intCast(replica - 1)] != store.node) return error.ReadUnavailable;
            const successor = intent.record.metadata_version > 1;
            if (state.genesis) |expected| {
                if (state.successor != successor or !std.mem.eql(u64, expected, intent.peer_node_ids)) return error.ReadUnavailable;
            } else {
                state.genesis = intent.peer_node_ids[0..3];
                state.successor = successor;
            }
        } else {
            // Raft IDs can remain sparse after a relocation.
            if (state.leader == 0 or (try replicas.getOrPut(a, .{ group, replica })).found_existing) return error.ReadUnavailable;
            if (state.leader == intent.store_id) state.leader_present = true;
        }
        var peers: std.StaticBitSet(256) = .empty;
        for (intent.peer_node_ids) |peer| peers.set(slots.get(peer) orelse return error.ReadUnavailable);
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
        if (g.genesis == null and !g.leader_present) return error.ReadUnavailable;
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
        record: struct { group_id: u64 = 2, local_node_id: u64, replica_id: u64, bootstrap_mode: enum { raft, quepaxa_genesis } = .raft, metadata_version: u64 = 1 },
        store_id: u64,
        peer_node_ids: []const u64 = &.{ 1, 2, 3 },
        learner_node_ids: []const u64 = &.{},
        relocation_generation: u64 = 0,
        serving_state: enum { serving, staging } = .serving,
    };
    const Store = struct {
        node_id: u64,
        store_id: u64,
        live: bool = true,
        drain_requested: bool = false,
        health_class: S = "healthy",
    };
    const Test = struct {
        fn digest(_: []const u64, _: ?u64) [32]u8 {
            return @splat(7);
        }
    };
    const pool = &[_]u64{ 1, 2, 3 };
    var intents: [4]Intent = undefined;
    for (&intents, 1..) |*intent, n| intent.* = .{ .record = .{ .local_node_id = n, .replica_id = n }, .store_id = n };
    intents[3].record.group_id = 9;
    intents[3].peer_node_ids = &.{4};
    var stores: [4]Store = undefined;
    for (&stores, 1..) |*store, n| store.* = .{ .node_id = n, .store_id = n };
    var ranges = [_]Range{.{}};
    var statuses = [_]Status{.{}};
    const snapshot = .{ .stores = &stores, .tables = [_]Table{.{}}, .ranges = &ranges, .merged_group_statuses = &statuses, .placement_intents = &intents };
    const a = std.testing.allocator;
    try check(a, snapshot, &.{7}, pool, Test.digest);
    // During a relocation two live stores can name the same replica.
    // Replacement IDs need not be contiguous after a membership change.
    intents[1].record.replica_id = 1;
    try std.testing.expectError(error.ReadUnavailable, check(a, snapshot, &.{7}, pool, Test.digest));
    intents[1].record.replica_id = 0;
    try std.testing.expectError(error.ReadUnavailable, check(a, snapshot, &.{7}, pool, Test.digest));
    intents[1].record.replica_id = 1000;
    try check(a, snapshot, &.{7}, pool, Test.digest);
    // Even a unanimous merged status cannot qualify a draining voter or
    // a replica bound to another node's physical store.
    stores[1].drain_requested = true;
    try std.testing.expectError(error.ReadUnavailable, check(a, snapshot, &.{7}, pool, Test.digest));
    stores[1].drain_requested = false;
    stores[1].live = false;
    try std.testing.expectError(error.ReadUnavailable, check(a, snapshot, &.{7}, pool, Test.digest));
    stores[1].live = true;
    stores[1].health_class = "unhealthy";
    try std.testing.expectError(error.ReadUnavailable, check(a, snapshot, &.{7}, pool, Test.digest));
    stores[1].health_class = "healthy";
    intents[1].store_id = 4;
    try std.testing.expectError(error.ReadUnavailable, check(a, snapshot, &.{7}, pool, Test.digest));
    intents[1].store_id = 2;
    intents[3].peer_node_ids = &.{ 4, 2 };
    try std.testing.expectError(error.ReadUnavailable, check(a, snapshot, &.{7}, pool, Test.digest));
    intents[3].peer_node_ids = &.{4};
    intents[3].learner_node_ids = &.{2};
    try std.testing.expectError(error.ReadUnavailable, check(a, snapshot, &.{7}, pool, Test.digest));
    intents[3].learner_node_ids = &.{};
    intents[3].store_id = 1;
    try std.testing.expectError(error.ReadUnavailable, check(a, snapshot, &.{7}, pool, Test.digest));
    intents[3].store_id = 4;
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
    // The sparse Raft ID above is not a QuePaxa genesis ordinal.
    try std.testing.expectError(error.ReadUnavailable, check(a, snapshot, &.{7}, pool, Test.digest));
    intents[1].record.replica_id = 2;
    try check(a, snapshot, &.{7}, pool, Test.digest);
    intents[0].peer_node_ids = &.{ 1, 3, 2 };
    try std.testing.expectError(error.ReadUnavailable, check(a, snapshot, &.{7}, pool, Test.digest));
    for (intents[1..3]) |*intent| intent.peer_node_ids = intents[0].peer_node_ids;
    try std.testing.expectError(error.ReadUnavailable, check(a, snapshot, &.{7}, pool, Test.digest));
    intents[1].record.replica_id = 3;
    intents[2].record.replica_id = 2;
    try check(a, snapshot, &.{7}, pool, Test.digest);
    intents[0].record.metadata_version = 2;
    try std.testing.expectError(error.ReadUnavailable, check(a, snapshot, &.{7}, pool, Test.digest));
    for (intents[1..3]) |*intent| intent.record.metadata_version = 4;
    try check(a, snapshot, &.{7}, pool, Test.digest);
    intents[2].relocation_generation = 1;
    try std.testing.expectError(error.ReadUnavailable, check(a, snapshot, &.{7}, pool, Test.digest));
    intents[2].relocation_generation = 0;
    // Tables and ranges may arrive in different orders. One complete
    // member must never stand in for a second with a missing or shared range.
    var pair = [_]Range{ .{ .table_id = 8, .group_id = 3 }, .{} };
    var voters = intents[0..3].* ++ intents[0..3].*;
    for (voters[3..]) |*intent| intent.record.group_id = 3;
    const family = .{
        .stores = &stores,
        .tables = [_]Table{ .{}, .{ .table_id = 8 } },
        .ranges = &pair,
        .merged_group_statuses = [_]Status{ statuses[0], .{ .group_id = 3, .leader_known = false, .leader_store_id = 0 } },
        .placement_intents = &voters,
    };
    try check(a, family, &.{ 7, 8 }, pool, Test.digest);
    pair[1].end_key = "last";
    try std.testing.expectError(error.ReadUnavailable, check(a, family, &.{ 7, 8 }, pool, Test.digest));
    pair[1].end_key = null;
    pair[0].table_id = 9;
    try std.testing.expectError(error.ReadUnavailable, check(a, family, &.{ 7, 8 }, pool, Test.digest));
    pair[0].group_id = 2;
    try std.testing.expectError(error.ReadUnavailable, check(a, family, &.{7}, pool, Test.digest));
    statuses[0].voter_set_fingerprint = @splat(9);
    try std.testing.expectError(error.ReadUnavailable, check(a, snapshot, &.{7}, pool, Test.digest));
}
