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

const std = @import("std");
const state = @import("state.zig");
const placement = @import("placement_planner.zig");
const manager = @import("table_manager.zig");
const storage = @import("storage/mod.zig");
const initial = @import("initial_placement.zig");
const relations = @import("antfly_local_sources").system_catalog_relation_reconciliation;
const relation_command = @import("relation_reconciliation_command.zig");
const PlacementIntent = @import("../raft/reconciler.zig").PlacementIntent;

const Capture = struct {
    a: std.mem.Allocator,
    store: *storage.ApplyStore,
    group: u64,
    previous: ?u64,
    tables: []manager.TableRecord = &.{},
    ranges: []manager.RangeRecord = &.{},
    stores: []manager.StoreRecord = &.{},
    nodes: []manager.NodeRecord = &.{},
    placements: []PlacementIntent = &.{},
    foreign_keys: ?relations.ForeignKeyBackfill = null,

    pub fn open(self: *Capture, index: u64) !void {
        if (index == self.previous) return;
        self.foreign_keys = (try self.store.relationReconciliationWork(self.group)).foreign_key_backfill;
        if (self.foreign_keys != null) return;
        self.tables = try self.store.listTables(self.a, self.group);
        self.ranges = try self.store.listRanges(self.a, self.group);
        self.placements = try self.store.listPlacementIntents(self.a, self.group);
        const fences = try self.store.listPlacementVersionFences(self.a, self.group);
        var used: std.AutoHashMapUnmanaged(u64, void) = .empty;
        for (fences) |fence| try used.put(self.a, fence.group_id, {});
        for (self.placements) |row| try used.put(self.a, row.record.group_id, {});
        var eligible_count: usize = 0;
        for (self.ranges) |range| {
            if (used.contains(range.group_id)) continue;
            const table = for (self.tables) |table| {
                if (table.table_id == range.table_id) break table;
            } else continue;
            if (!initial.eligible(table, range) or (try self.store.getTableTransitionFence(self.group, table.table_id)).active() or
                try self.store.initialGroupReservation(self.group, range.group_id) != null) continue;
            self.ranges[eligible_count] = range;
            eligible_count += 1;
        }
        self.ranges = self.ranges[0..eligible_count];
        if (self.ranges.len == 0) return;
        self.stores = try self.store.listStores(self.a, self.group);
        self.nodes = try self.store.listNodes(self.a, self.group);
    }
};

/// Replicas may compute the same pure plan. Only the proposer whose complete
/// observed prefix remains current may publish. Any loss of authority leaves
/// the next round free to plan from the durable projection.
pub fn run(group: anytype, previous: ?u64, backend: initial.Backend) !?u64 {
    const cfg = group.peer.log.config;
    var arena = std.heap.ArenaAllocator.init(group.peer.alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var capture: Capture = .{ .a = a, .store = group.store, .group = cfg.group, .previous = previous };
    const cut = try group.captureReadCut(&capture);
    if (capture.foreign_keys) |expected| {
        const bytes = try (relation_command.Command{ .foreign_keys = expected }).encodeAlloc(a);
        try publish(group, cut, .{ .apply_relation_reconciliation = bytes });
        return null;
    }
    if (capture.ranges.len == 0) return cut.index;

    var active_nodes: std.AutoHashMapUnmanaged(u64, void) = .empty;
    for (capture.nodes) |node| {
        if (manager.nodeLifecycleActive(node.lifecycle)) try active_nodes.put(a, node.node_id, {});
    }
    var available: std.ArrayListUnmanaged(manager.StoreRecord) = .empty;
    for (capture.stores) |store| {
        if (backend == .quepaxa and (store.replica_root_incarnation == 0 or
            std.mem.allEqual(u8, &store.replica_root_public_key, 0))) continue;
        if (active_nodes.contains(store.node_id) and store.api_url.len != 0 and store.raft_url.len != 0) try available.append(a, store);
    }
    const candidates = try state.deriveStoreCandidateInfo(a, capture.nodes, available.items);
    if (candidates.len == 0) return cut.index;
    const node_ids = try a.alloc(u64, candidates.len);
    const domains = try a.alloc(placement.CandidateDomain, candidates.len);
    for (candidates, node_ids, domains) |candidate, *node_id, *domain| {
        node_id.* = candidate.node_id;
        domain.* = candidate.placementDomain(false);
    }
    var topology = manager.TableManager.init(a);
    try topology.replaceTopology(capture.tables, capture.ranges);
    const planner = placement.PlacementPlanner.init(a);
    const intents = try planner.planAllIntentsWithCurrentAndDomains(&topology, node_ids, capture.placements, domains);
    var start: usize = 0;
    while (start < intents.len) {
        const shard = intents[start].record.group_id;
        var end = start + 1;
        while (end < intents.len and intents[end].record.group_id == shard) : (end += 1) {}
        const owned = intents[start..end];
        start = end;
        const range = for (capture.ranges) |range| {
            if (range.group_id == shard) break range;
        } else continue;
        const table = for (capture.tables) |table| {
            if (table.table_id == range.table_id) break table;
        } else continue;
        // Freeze a full initial voter set. Membership repair handles later
        // changes and can use the persisted per-replica generation.
        if (owned.len != table.desired_replica_count) continue;
        if (backend == .quepaxa) {
            if (owned.len > 255) continue;
            for (owned) |*intent| intent.record.bootstrap_mode = .quepaxa_genesis;
        }
        const command: initial.Command = .{ .table_id = table.table_id, .group_id = shard, .placements = owned };
        const bytes = try std.json.Stringify.valueAlloc(a, command, .{});
        try publish(group, cut, .{ .apply_initial_placements = bytes });
        return null;
    }
    return cut.index;
}

fn publish(group: anytype, cut: anytype, command: storage.TransitionCommand) !void {
    const entropy: std.Random.IoSource = .{ .io = group.peer.io };
    const receipt = try group.proposeAfter(cut, entropy.interface().int(u128) | 1, command);
    _ = try group.waitForApplied(receipt);
}
