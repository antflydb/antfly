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
const record_reader = @import("antfly-json").records;
const state = @import("state.zig");
const placement = @import("placement_planner.zig");
const manager = @import("table_manager.zig");
const initial = @import("initial_placement.zig");
const fk = @import("fk_generation_publication.zig");
const relations = @import("antfly_local_sources").system_catalog_relation_reconciliation;
const relation_command = @import("relation_reconciliation_command.zig");
const restore_staging = @import("restore_staging.zig");
const PlacementIntent = @import("../raft/reconciler.zig").PlacementIntent;
const SplitRecord = @import("transition_state.zig").SplitTransitionRecord;

const RestorePlacement = struct {
    proof: initial.RestoreReservation,
    canceling: bool,
};

const SplitPlacement = struct {
    reservation: initial.SplitReservation,
    voters: []const PlacementIntent,
};

const PrivateRanges = struct {
    tables: std.ArrayList(manager.TableRecord) = .empty,
    ranges: std.ArrayList(manager.RangeRecord) = .empty,
    collected: std.AutoHashMapUnmanaged(u64, void) = .empty,

    fn add(self: *@This(), a: std.mem.Allocator, table: manager.TableRecord, range: manager.RangeRecord) !void {
        const entry = try self.collected.getOrPut(a, table.table_id);
        if (!entry.found_existing) try self.tables.append(a, table);
        try self.ranges.append(a, range);
    }
};

fn CaptureFor(comptime Store: type) type {
    return struct {
        const Capture = @This();
        a: std.mem.Allocator,
        store: Store,
        group: u64,
        previous: ?u64,
        backend: ?initial.Backend,
        hidden: std.AutoHashMapUnmanaged(u64, fk.InitialPlacementProof) = .empty,
        restoring: std.AutoHashMapUnmanaged(u64, RestorePlacement) = .empty,
        splitting: std.AutoHashMapUnmanaged(u64, SplitPlacement) = .empty,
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
            if (self.backend != null) {
                self.foreign_keys = (try self.store.relationReconciliationWork(self.group)).foreign_key_backfill;
                if (self.foreign_keys != null) return;
            }
            const check_splits = self.backend == .quepaxa or try self.store.nextActiveSplitTransition(self.a, self.group, 0) != null;
            if (self.backend == null and !check_splits) return;
            self.tables = try self.store.listTables(self.a, self.group);
            self.ranges = try self.store.listRanges(self.a, self.group);
            self.placements = try self.store.listPlacementIntents(self.a, self.group);
            const fences = try self.store.listPlacementVersionFences(self.a, self.group);
            var used: std.AutoHashMapUnmanaged(u64, void) = .empty;
            for (fences) |fence| try used.put(self.a, fence.group_id, {});
            for (self.placements) |row| try used.put(self.a, row.record.group_id, {});
            var pending: PrivateRanges = .{};
            if (self.backend) |backend| try self.captureHiddenOwners(&used, &pending, backend);
            if (check_splits) try self.captureSplits(&used, &pending, try self.store.listSplitTransitions(self.a, self.group));
            self.private_tables = pending.tables.items;
            self.private_ranges = pending.ranges.items;
            // A disabled planner can only finish an already admitted split.
            if (self.backend == null) self.ranges = self.ranges[0..0];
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

        fn captureHiddenOwners(self: *Capture, used: *const std.AutoHashMapUnmanaged(u64, void), pending: *PrivateRanges, backend: initial.Backend) !void {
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
                if (!initial.eligible(table, range)) continue;
                const count = table.desired_replica_count;
                if (backend == .quepaxa) {
                    if (!initial.supportsHostedVoterCount(count)) continue;
                } else if (count != 3) continue;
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
                try pending.add(self.a, table, range);
                try self.hidden.put(self.a, range.group_id, proof);
            }
            for (private.jobs_json) |bytes| {
                const job = try record_reader.parseFromSliceLeaky(restore_staging.Job, self.a, bytes, .{});
                if (!job.state.allowsInitialRestorePlacement()) continue;
                for (job.plan.targets) |target| {
                    if (!initial.eligibleRestore(target.table, backend)) continue;
                    const table = for (private.tables) |table| {
                        if (table.table_id == target.table.table_id) break table;
                    } else return error.InvalidRestoreStaging;
                    for (target.ranges) |reserved| {
                        if (used.contains(reserved.group_id)) continue;
                        const range = for (private.ranges) |range| {
                            if (range.group_id == reserved.group_id and range.table_id == table.table_id) break range;
                        } else return error.InvalidRestoreStaging;
                        try pending.add(self.a, table, range);
                        try self.restoring.put(self.a, range.group_id, .{
                            .proof = .{ .plan_id = job.plan.id, .plan_digest = job.plan_digest },
                            .canceling = job.state == .canceling,
                        });
                    }
                }
            }
        }

        // A committed split inherits its source roster independently of
        // the replacement worker's policy for new tables.
        fn captureSplits(self: *Capture, used: *const std.AutoHashMapUnmanaged(u64, void), pending: *PrivateRanges, splits: []const SplitRecord) !void {
            for (splits) |record| {
                if (record.phase != .bootstrap_peer or record.rollback_reason != null or used.contains(record.destination_group_id)) continue;
                const destination = initial.splitDestination(record) orelse continue;
                const source = for (self.ranges) |range| {
                    if (range.group_id == record.source_group_id) break range;
                } else continue;
                if (source.table_id != destination.table_id or source.split_attempt_epoch != record.attempt_epoch) continue;
                const table = for (self.tables) |table| {
                    if (table.table_id == destination.table_id) break table;
                } else continue;
                if (!initial.splitEligible(table, source)) continue;
                const voters = try self.a.alloc(PlacementIntent, table.desired_replica_count);
                if (!splitDestinationPlacement(self.placements, source.group_id, destination.group_id, voters)) continue;
                try pending.add(self.a, table, destination);
                try self.splitting.put(self.a, destination.group_id, .{
                    .reservation = initial.SplitReservation.fromRecord(record),
                    .voters = voters,
                });
            }
        }

        fn approvedVoters(self: *const Capture, split: ?SplitPlacement, owned: []PlacementIntent, allow_five: bool) ?[]const PlacementIntent {
            if (split) |committed| return committed.voters;
            const backend = self.backend orelse return null;
            if (backend == .quepaxa) {
                if (!initial.supportsHostedVoterCount(owned.len) or
                    (owned.len == initial.max_hosted_voters and !allow_five)) return null;
                for (owned) |*intent| intent.record.bootstrap_mode = .quepaxa_genesis;
            }
            return owned;
        }
    };
}

/// Only a committed voter set admits an immediate successor. A blocked
/// decoder or prerequisite change also invalidates the scan cursor, but
/// must yield to the next scheduled reconciliation.
pub const Progress = union(enum) {
    published,
    deferred,
    idle: u64,

    pub fn cursor(self: Progress) ?u64 {
        return switch (self) {
            .idle => |cut| cut,
            .published, .deferred => null,
        };
    }
};

/// The driver pins the assignment with the work read. It uses that cut for
/// both relation backfill and placement publication.
pub fn run(group: anytype, previous: ?u64, backend: ?initial.Backend, profile: ?@import("antfly_local_sources").common_config.TenantProfile, comptime publish: anytype) !Progress {
    const cfg = group.peer.log.config;
    var arena = std.heap.ArenaAllocator.init(group.peer.alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var capture: CaptureFor(@TypeOf(group.store)) = .{ .a = a, .store = group.store, .group = cfg.group, .previous = previous, .backend = backend };
    const cut = try group.captureReadCut(&capture);
    if (capture.foreign_keys) |expected| {
        const bytes = try (relation_command.Command{ .foreign_keys = expected }).encodeAlloc(a);
        try publish(group, cut, .{ .apply_relation_reconciliation = bytes });
        return .deferred;
    }
    if (capture.ranges.len == 0 and capture.private_ranges.len == 0) return .{ .idle = cut.index };

    var active_nodes: std.AutoHashMapUnmanaged(u64, void) = .empty;
    for (capture.nodes) |node| {
        if (manager.nodeLifecycleActive(node.lifecycle)) try active_nodes.put(a, node.node_id, {});
    }
    var available: std.ArrayListUnmanaged(manager.StoreRecord) = .empty;
    for (capture.stores) |store| {
        if (backend != .raft and (store.replica_root_incarnation == 0 or
            std.mem.allEqual(u8, &store.replica_root_public_key, 0))) continue;
        if (active_nodes.contains(store.node_id) and store.api_url.len != 0 and store.raft_url.len != 0) try available.append(a, store);
    }
    const candidates = try state.deriveStoreCandidateInfo(a, capture.nodes, available.items);
    if (candidates.len == 0) return .{ .idle = cut.index };
    const node_ids = try a.alloc(u64, candidates.len);
    const domains = try a.alloc(placement.CandidateDomain, candidates.len);
    for (candidates, node_ids, domains) |candidate, *node_id, *domain| {
        node_id.* = candidate.node_id;
        domain.* = candidate.placementDomain(false);
    }
    var topology = manager.TableManager.init(a);
    try topology.replaceTopology(capture.tables, capture.ranges);
    var planner = placement.PlacementPlanner.init(a);
    planner.tenant_profile = profile;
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
        const selected = capture.approvedVoters(split, owned, group.allow_five_voter_shards) orelse continue;
        if (selected.len != table.desired_replica_count) continue;
        const command: initial.Command = .{
            .table_id = table.table_id,
            .group_id = shard,
            .placements = selected,
            .fk_reservation = proof,
            .restore_reservation = if (restore) |entry| entry.proof else null,
            .canceling_restore = if (restore) |entry| entry.canceling else false,
            .split_reservation = if (split) |committed| committed.reservation else null,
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
            if (enrolled) return .deferred;
        }
        const bytes = try std.json.Stringify.valueAlloc(a, command, .{});
        publish(group, cut, .{ .apply_initial_placements = bytes }) catch |err| {
            if ((restore == null and split == null) or err != error.ApplicationDecoderUnavailable) return err;
            blocked_hidden = true;
            continue;
        };
        return .published;
    }
    return if (blocked_hidden) .deferred else .{ .idle = cut.index };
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

test "metadata raft apply store statement frontier recovers only admitted QuePaxa split voters after a placement policy change" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tables = [_]manager.TableRecord{.{ .table_id = 9, .name = "rows", .desired_replica_count = 5 }};
    var ranges = [_]manager.RangeRecord{.{ .group_id = 17, .table_id = 9, .start_key = "", .split_attempt_epoch = 3 }};
    const row: SplitRecord = .{
        .transition_id = 5,
        .attempt_epoch = ranges[0].split_attempt_epoch,
        .source_group_id = 17,
        .destination_group_id = 18,
        .phase = .bootstrap_peer,
        .split_key = "m",
        .table_contract = .{ .table_id = 9, .table_name = "rows", .indexes_json = "{}" },
    };
    const nodes = [_]u64{ 3, 6, 1, 8, 4 };
    var source: [nodes.len]PlacementIntent = undefined;
    var pool: [nodes.len]PlacementIntent = undefined;
    for (nodes, 0..) |node, i| {
        // Metadata iteration order may differ from the committed voter order.
        source[nodes.len - i - 1] = .{
            .record = .{ .group_id = 17, .replica_id = i + 1, .local_node_id = node, .metadata_version = 7, .bootstrap_mode = .quepaxa_genesis },
            .store_id = 100 + node,
            .peer_node_ids = &nodes,
        };
        pool[i] = .{ .record = .{ .group_id = 18, .replica_id = i + 1, .local_node_id = node, .bootstrap_mode = .empty }, .store_id = 200 + node, .peer_node_ids = &nodes };
    }
    for ([_]?initial.Backend{ .raft, null, .quepaxa }) |policy| {
        var capture = CaptureFor(void){
            .a = a,
            .store = {},
            .group = 1,
            .previous = null,
            .backend = policy,
            .tables = &tables,
            .ranges = &ranges,
            .placements = source[0..4],
        };
        var pending: PrivateRanges = .{};
        const used: std.AutoHashMapUnmanaged(u64, void) = .empty;
        try capture.captureSplits(&used, &pending, &.{row});
        capture.placements = &source;
        var stale = row;
        stale.attempt_epoch -= 1;
        var rollback = row;
        rollback.rollback_reason = "rollback";
        try capture.captureSplits(&used, &pending, &.{ stale, rollback });
        try std.testing.expectEqual(0, pending.ranges.items.len);
        try std.testing.expectEqual(0, capture.splitting.count());

        try capture.captureSplits(&used, &pending, &.{row});
        try std.testing.expectEqual(1, pending.ranges.items.len);
        const split = capture.splitting.get(18).?;
        const voters = capture.approvedVoters(split, &pool, false).?;
        const command: initial.Command = .{ .table_id = 9, .group_id = 18, .placements = voters, .split_reservation = split.reservation };
        try command.validate();
        try std.testing.expectEqualDeep(initial.SplitReservation.fromRecord(row), split.reservation);
        for (voters, nodes) |voter, node| {
            try std.testing.expectEqual(node, voter.record.local_node_id);
            try std.testing.expectEqual(100 + node, voter.store_id);
            try std.testing.expect(voter.record.bootstrap_mode == .quepaxa_genesis);
        }
        // A fresh five-voter placement cannot borrow the recovery authority.
        const fresh = capture.approvedVoters(null, &pool, false);
        if (policy == .raft) {
            for (fresh.?) |voter| try std.testing.expect(voter.record.bootstrap_mode == .empty);
        } else try std.testing.expect(fresh == null);
    }
}
