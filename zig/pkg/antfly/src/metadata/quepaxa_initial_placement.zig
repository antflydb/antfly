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
const restore_staging = @import("restore_staging.zig");
const PlacementIntent = @import("../raft/reconciler.zig").PlacementIntent;

const RestorePlacement = struct {
    proof: initial.RestoreReservation,
    canceling: bool,
};

fn CaptureFor(comptime Store: type) type {
    return struct {
        const Capture = @This();
        a: std.mem.Allocator,
        store: Store,
        group: u64,
        previous: ?u64,
        backend: initial.Backend,
        hidden: std.AutoHashMapUnmanaged(u64, fk.InitialPlacementProof) = .empty,
        restoring: std.AutoHashMapUnmanaged(u64, RestorePlacement) = .empty,
        splitting: std.AutoHashMapUnmanaged(u64, initial.SplitReservation) = .empty,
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
            try self.captureHiddenOwners(&used);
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
            if (self.ranges.len == 0 and self.private_ranges.len == 0) return;
            self.stores = try self.store.listStores(self.a, self.group);
            self.nodes = try self.store.listNodes(self.a, self.group);
        }

        fn captureHiddenOwners(self: *Capture, used: *const std.AutoHashMapUnmanaged(u64, void)) !void {
            // Keep the ordinary topology projection public. These records are
            // local to the planner and carry the exact hidden reservation.
            const private = try self.store.capturePrivateProvisioningCatalog(self.a, self.group);
            const initial_owners = owners: {
                if (private.initial_fk_owners.len == 0) break :owners private.initial_fk_owners;
                const work = try self.store.fkInitialCreateWorkJson(self.a, self.group, 0);
                defer self.a.free(work);
                if (std.mem.eql(u8, work, "null")) break :owners private.initial_fk_owners[0..0];
                break :owners private.initial_fk_owners;
            };
            var tables: std.ArrayList(manager.TableRecord) = .empty;
            var ranges: std.ArrayList(manager.RangeRecord) = .empty;
            var collected_tables: std.AutoHashMapUnmanaged(u64, void) = .empty;
            for (initial_owners) |owner| {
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
            for (private.jobs_json) |bytes| {
                const job = try std.json.parseFromSliceLeaky(restore_staging.Job, self.a, bytes, .{});
                if (!job.state.allowsInitialRestorePlacement()) continue;
                for (job.plan.targets) |target| {
                    if (!initial.eligibleRestore(target.table, self.backend)) continue;
                    const table = for (private.tables) |table| {
                        if (table.table_id == target.table.table_id) break table;
                    } else return error.InvalidRestoreStaging;
                    for (target.ranges) |reserved| {
                        if (used.contains(reserved.group_id)) continue;
                        const range = for (private.ranges) |range| {
                            if (range.group_id == reserved.group_id and range.table_id == table.table_id) break range;
                        } else return error.InvalidRestoreStaging;
                        const collected = try collected_tables.getOrPut(self.a, table.table_id);
                        if (!collected.found_existing) try tables.append(self.a, table);
                        try ranges.append(self.a, range);
                        try self.restoring.put(self.a, range.group_id, .{
                            .proof = .{ .plan_id = job.plan.id, .plan_digest = job.plan_digest },
                            .canceling = job.state == .canceling,
                        });
                    }
                }
            }
            const splits = if (self.backend == .quepaxa) try self.store.listSplitTransitions(self.a, self.group) else &.{};
            for (splits) |record| {
                if (record.phase != .bootstrap_peer or record.rollback_reason != null or
                    record.table_contract.integrity_protocol != .none or used.contains(record.destination_group_id)) continue;
                const destination = initial.splitDestination(record) orelse continue;
                const source = for (self.ranges) |range| {
                    if (range.group_id == record.source_group_id) break range;
                } else continue;
                if (source.table_id != destination.table_id or source.split_attempt_epoch != record.attempt_epoch) continue;
                const table = for (self.tables) |table| {
                    if (table.table_id == destination.table_id) break table;
                } else continue;
                if (!initial.splitEligible(table, source)) continue;
                const source_is_quepaxa = for (self.placements) |current| {
                    if (current.record.group_id == source.group_id and current.record.bootstrap_mode == .quepaxa_genesis) break true;
                } else false;
                if (!source_is_quepaxa) continue;
                const collected = try collected_tables.getOrPut(self.a, table.table_id);
                if (!collected.found_existing) try tables.append(self.a, table);
                try ranges.append(self.a, destination);
                try self.splitting.put(self.a, destination.group_id, initial.SplitReservation.fromRecord(record));
            }
            self.private_tables = tables.items;
            self.private_ranges = ranges.items;
        }
    };
}

/// Replicas may compute the same pure plan. Only the proposer whose complete
/// observed prefix remains current may publish. Any loss of authority leaves
/// the next round free to plan from the durable projection.
pub fn run(group: anytype, previous: ?u64, backend: initial.Backend) !?u64 {
    const cfg = group.peer.log.config;
    var arena = std.heap.ArenaAllocator.init(group.peer.alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var capture: CaptureFor(@TypeOf(group.store)) = .{ .a = a, .store = group.store, .group = cfg.group, .previous = previous, .backend = backend };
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
    var blocked_hidden = false;
    var start: usize = 0;
    while (start < intents.len) {
        const shard = intents[start].record.group_id;
        var end = start + 1;
        while (end < intents.len and intents[end].record.group_id == shard) : (end += 1) {}
        const owned = intents[start..end];
        start = end;
        const proof = capture.hidden.get(shard);
        const restore = capture.restoring.get(shard);
        const split = capture.splitting.get(shard);
        const is_private = proof != null or restore != null or split != null;
        const ranges = if (is_private) capture.private_ranges else capture.ranges;
        const tables = if (is_private) capture.private_tables else capture.tables;
        const range = for (ranges) |range| {
            if (range.group_id == shard) break range;
        } else continue;
        const table = for (tables) |table| {
            if (table.table_id == range.table_id) break table;
        } else continue;
        // Freeze a full initial voter set. Membership repair handles later
        // changes and can use the persisted per-replica generation.
        var split_voters: [initial.max_hosted_voters]PlacementIntent = undefined;
        const selected = if (split) |reservation| selected: {
            // Split admission verified the source placement. A general pool
            // candidate can still have a live registration after its voter
            // was replaced for failed transport probes.
            const count = table.desired_replica_count;
            if (!initial.supportsHostedVoterCount(count)) continue;
            const roster = split_voters[0..count];
            if (!splitDestinationPlacement(capture.placements, reservation.source_group_id, shard, roster)) continue;
            break :selected roster;
        } else owned;
        if (selected.len != table.desired_replica_count) continue;
        if (backend == .quepaxa) {
            if (selected.len != 3 and
                (selected.len != 5 or proof != null or !group.allow_five_voter_shards)) continue;
            for (selected) |*intent| intent.record.bootstrap_mode = .quepaxa_genesis;
        }
        const command: initial.Command = .{
            .table_id = table.table_id,
            .group_id = shard,
            .placements = selected,
            .fk_reservation = proof,
            .restore_reservation = if (restore) |entry| entry.proof else null,
            .canceling_restore = if (restore) |entry| entry.canceling else false,
            .split_reservation = split,
        };
        if (restore != null and backend == .raft) {
            const enrolled = group.enrollRaftRestorePlacementAt(cut) catch |err| switch (err) {
                error.ApplicationDecoderUnavailable => {
                    blocked_hidden = true;
                    continue;
                },
                else => return err,
            };
            // Enrollment changes the prefix. Rebuild the placement from a fresh cut.
            if (enrolled) return null;
        }
        const bytes = try std.json.Stringify.valueAlloc(a, command, .{});
        publish(group, cut, .{ .apply_initial_placements = bytes }) catch |err| {
            if ((restore == null and split == null) or err != error.ApplicationDecoderUnavailable) return err;
            blocked_hidden = true;
            continue;
        };
        return null;
    }
    return if (blocked_hidden) null else cut.index;
}

fn splitDestinationPlacement(placements: []const PlacementIntent, source: u64, destination: u64, output: []PlacementIntent) bool {
    var occupied: [initial.max_hosted_voters]bool = @splat(false);
    for (placements) |intent| {
        const record = intent.record;
        if (record.group_id != source) continue;
        if (record.bootstrap_mode != .quepaxa_genesis or record.metadata_version == 0 or
            intent.serving_state != .serving or intent.store_id == 0 or intent.learner_node_ids.len != 0 or
            record.replica_id == 0 or record.replica_id > output.len or intent.peer_node_ids.len != output.len)
            return false;
        const slot = record.replica_id - 1;
        if (occupied[slot] or intent.peer_node_ids[slot] != record.local_node_id) return false;
        occupied[slot] = true;
        output[slot] = .{
            .record = .{
                .group_id = destination,
                .replica_id = record.replica_id,
                .local_node_id = record.local_node_id,
                .bootstrap_mode = .quepaxa_genesis,
            },
            .store_id = intent.store_id,
            .peer_node_ids = intent.peer_node_ids,
        };
    }
    if (std.mem.indexOfScalar(bool, occupied[0..output.len], false) != null) return false;
    for (output) |intent| {
        for (intent.peer_node_ids, output) |node, voter| {
            if (node != voter.record.local_node_id) return false;
        }
    }
    return true;
}

fn publish(group: anytype, cut: anytype, command: storage.TransitionCommand) !void {
    const entropy: std.Random.IoSource = .{ .io = group.peer.io };
    const receipt = try group.proposeAfter(cut, entropy.interface().int(u128) | 1, command);
    _ = try group.waitForApplied(receipt);
}
