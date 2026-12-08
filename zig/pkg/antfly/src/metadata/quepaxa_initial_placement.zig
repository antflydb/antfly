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
const fk = @import("fk_generation_publication.zig");
const relations = @import("antfly_local_sources").system_catalog_relation_reconciliation;
const relation_command = @import("relation_reconciliation_command.zig");
const PlacementIntent = @import("../raft/reconciler.zig").PlacementIntent;

const Capture = struct {
    a: std.mem.Allocator,
    store: *storage.ApplyStore,
    group: u64,
    previous: ?u64,
    backend: initial.Backend,
    hidden: std.AutoHashMapUnmanaged(u64, fk.InitialPlacementProof) = .empty,
    private_tables: []const manager.TableRecord = &.{},
    private_ranges: []const manager.RangeRecord = &.{},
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
        if (self.backend == .quepaxa) try self.captureHiddenOwners(&used);
        if (self.ranges.len == 0 and self.private_ranges.len == 0) return;
        self.stores = try self.store.listStores(self.a, self.group);
        self.nodes = try self.store.listNodes(self.a, self.group);
    }

    fn captureHiddenOwners(self: *Capture, used: *const std.AutoHashMapUnmanaged(u64, void)) !void {
        const work = try self.store.fkInitialCreateWorkJson(self.a, self.group, 0);
        defer self.a.free(work);
        if (std.mem.eql(u8, work, "null")) return;

        // Keep the ordinary topology projection public. These records are
        // local to the planner and must carry the exact hidden reservation.
        const private = try self.store.capturePrivateProvisioningCatalog(self.a, self.group);
        var tables: std.ArrayList(manager.TableRecord) = .empty;
        var ranges: std.ArrayList(manager.RangeRecord) = .empty;
        var collected_tables: std.AutoHashMapUnmanaged(u64, void) = .empty;
        for (private.initial_fk_owners) |owner| {
            if (used.contains(owner.child_group_id)) continue;
            const reservation = (try self.store.initialGroupReservation(self.group, owner.child_group_id)) orelse continue;
            const proof = fk.InitialPlacementProof.fromReservation(reservation);
            if (!proof.activeMatches(reservation) or proof.child_table_id != owner.child_table_id or
                !std.mem.eql(u8, &proof.plan_id, &owner.plan_id) or
                !std.mem.eql(u8, &proof.plan_digest, &owner.plan_digest)) continue;
            const table = for (private.tables) |table| {
                if (table.table_id == owner.child_table_id) break table;
            } else return error.InvalidGenerationPublication;
            const range = for (private.ranges) |range| {
                if (range.group_id == owner.child_group_id and range.table_id == owner.child_table_id and range.range_id == proof.range_id)
                    break range;
            } else return error.InvalidGenerationPublication;
            if (!initial.eligible(table, range) or table.desired_replica_count != 3) continue;
            const decision = self.store.fkInitialChildDecisionJson(self.a, self.group, .{
                .plan_id = proof.plan_id,
                .child_table_id = proof.child_table_id,
                .child_group_id = owner.child_group_id,
                .action = .provision,
            }) catch |err| switch (err) {
                error.GenerationPublicationChanged, error.GenerationPublicationNotFound => continue,
                else => return err,
            };
            self.a.free(decision);
            const collected = try collected_tables.getOrPut(self.a, table.table_id);
            if (!collected.found_existing) try tables.append(self.a, table);
            try ranges.append(self.a, range);
            try self.hidden.put(self.a, range.group_id, proof);
        }
        self.private_tables = tables.items;
        self.private_ranges = ranges.items;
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
    var capture: Capture = .{ .a = a, .store = group.store, .group = cfg.group, .previous = previous, .backend = backend };
    const cut = try group.captureReadCut(&capture);
    if (capture.foreign_keys) |expected| {
        const bytes = try (relation_command.Command{ .foreign_keys = expected }).encodeAlloc(a);
        try publish(group, cut, .{ .apply_relation_reconciliation = bytes });
        return null;
    }
    if (capture.ranges.len == 0 and capture.private_ranges.len == 0) return cut.index;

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
    const intents = try planner.planAllIntentsWithPrivate(
        &topology,
        node_ids,
        capture.placements,
        domains,
        &.{},
        &.{},
        capture.private_tables,
        capture.private_ranges,
    );
    var start: usize = 0;
    while (start < intents.len) {
        const shard = intents[start].record.group_id;
        var end = start + 1;
        while (end < intents.len and intents[end].record.group_id == shard) : (end += 1) {}
        const owned = intents[start..end];
        start = end;
        const proof = capture.hidden.get(shard);
        const ranges = if (proof == null) capture.ranges else capture.private_ranges;
        const tables = if (proof == null) capture.tables else capture.private_tables;
        const range = for (ranges) |range| {
            if (range.group_id == shard) break range;
        } else continue;
        const table = for (tables) |table| {
            if (table.table_id == range.table_id) break table;
        } else continue;
        // Freeze a full initial voter set. Membership repair handles later
        // changes and can use the persisted per-replica generation.
        if (owned.len != table.desired_replica_count) continue;
        if (backend == .quepaxa) {
            if (owned.len != 3) continue;
            for (owned) |*intent| intent.record.bootstrap_mode = .quepaxa_genesis;
        }
        const command: initial.Command = .{ .table_id = table.table_id, .group_id = shard, .placements = owned, .fk_reservation = proof };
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
