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
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const raft_catalog = @import("../raft/storage/catalog.zig");
const raft_reconciler = @import("../raft/reconciler.zig");
const store_observer = @import("store_observer.zig");
const table_manager = @import("table_manager.zig");

const TenantProfile = @import("antfly_local_sources").common_config.TenantProfile;
pub const PlacementPlanner = struct {
    tenant_profile: ?TenantProfile = null,
    alloc: std.mem.Allocator,

    pub fn init(alloc: std.mem.Allocator) PlacementPlanner {
        return .{ .alloc = alloc };
    }

    pub fn planLocalIntents(
        self: *const PlacementPlanner,
        manager: *table_manager.TableManager,
        local_node_id: u64,
        candidate_node_ids: []const u64,
    ) ![]raft_reconciler.PlacementIntent {
        const all = try self.planAllIntents(manager, candidate_node_ids);
        defer self.freeIntents(self.alloc, all);

        var out = std.ArrayListUnmanaged(raft_reconciler.PlacementIntent).empty;
        errdefer {
            for (out.items) |intent| freeIntent(self.alloc, intent);
            out.deinit(self.alloc);
        }
        for (all) |intent| {
            if (intent.record.local_node_id != local_node_id) continue;
            try out.ensureUnusedCapacity(self.alloc, 1);
            out.appendAssumeCapacity(try raft_reconciler.cloneIntentOwned(self.alloc, intent));
        }
        return try out.toOwnedSlice(self.alloc);
    }

    pub fn planAllIntents(
        self: *const PlacementPlanner,
        manager: *table_manager.TableManager,
        candidate_node_ids: []const u64,
    ) ![]raft_reconciler.PlacementIntent {
        return try self.planAllIntentsWithCurrentAndDomains(manager, candidate_node_ids, &.{}, &.{});
    }

    pub fn planAllIntentsWithCurrent(
        self: *const PlacementPlanner,
        manager: *table_manager.TableManager,
        candidate_node_ids: []const u64,
        current_intents: []const raft_reconciler.PlacementIntent,
    ) ![]raft_reconciler.PlacementIntent {
        return try self.planAllIntentsWithCurrentAndDomains(manager, candidate_node_ids, current_intents, &.{});
    }

    pub fn planAllIntentsWithCurrentAndDomains(
        self: *const PlacementPlanner,
        manager: *table_manager.TableManager,
        candidate_node_ids: []const u64,
        current_intents: []const raft_reconciler.PlacementIntent,
        candidate_domains: []const CandidateDomain,
    ) ![]raft_reconciler.PlacementIntent {
        return try self.planAllIntentsWithCurrentAndDomainsAndProvisioningRanges(
            manager,
            candidate_node_ids,
            current_intents,
            candidate_domains,
            &.{},
        );
    }

    pub fn planAllIntentsWithCurrentAndDomainsAndProvisioningRanges(
        self: *const PlacementPlanner,
        manager: *table_manager.TableManager,
        candidate_node_ids: []const u64,
        current_intents: []const raft_reconciler.PlacementIntent,
        candidate_domains: []const CandidateDomain,
        provisioning_ranges: []const table_manager.RangeRecord,
    ) ![]raft_reconciler.PlacementIntent {
        return try self.planAllIntentsWithConstraints(
            manager,
            candidate_node_ids,
            current_intents,
            candidate_domains,
            provisioning_ranges,
            &.{},
        );
    }

    pub fn planAllIntentsWithConstraints(
        self: *const PlacementPlanner,
        manager: *table_manager.TableManager,
        candidate_node_ids: []const u64,
        current_intents: []const raft_reconciler.PlacementIntent,
        candidate_domains: []const CandidateDomain,
        provisioning_ranges: []const table_manager.RangeRecord,
        protected_group_ids: []const u64,
    ) ![]raft_reconciler.PlacementIntent {
        return self.planAllIntentsWithPrivate(manager, candidate_node_ids, current_intents, candidate_domains, provisioning_ranges, protected_group_ids, &.{}, &.{});
    }

    /// Additional private owners share the normal placement capacity and
    /// failure-domain planner, but never enter the public desired catalog.
    pub fn planAllIntentsWithPrivate(
        self: *const PlacementPlanner,
        manager: *table_manager.TableManager,
        all_nodes: []const u64,
        inventory: []const raft_reconciler.PlacementIntent,
        candidate_domains: []const CandidateDomain,
        provisioning_ranges: []const table_manager.RangeRecord,
        protected_group_ids: []const u64,
        private_tables: []const table_manager.TableRecord,
        private_ranges: []const table_manager.RangeRecord,
    ) ![]raft_reconciler.PlacementIntent {
        if (all_nodes.len == 0) return error.MissingCandidateNodes;
        var groups = try IntentGroups.init(self.alloc, inventory);
        defer groups.deinit(self.alloc);
        return self.planGroupedIntents(manager, all_nodes, &groups, candidate_domains, provisioning_ranges, protected_group_ids, private_tables, private_ranges, null);
    }

    /// Reuse the same current roster for planning, voter expansion and
    /// reporting. Reconciliation can omit blocked groups and defer them
    /// in place. Snapshot callers receive owned copies of those groups.
    pub fn planGroupedIntents(
        self: *const PlacementPlanner,
        manager: *table_manager.TableManager,
        all_nodes: []const u64,
        groups: *const IntentGroups,
        candidate_domains: []const CandidateDomain,
        provisioning_ranges: []const table_manager.RangeRecord,
        protected_group_ids: []const u64,
        private_tables: []const table_manager.TableRecord,
        private_ranges: []const table_manager.RangeRecord,
        deferred_groups: ?*DeferredGroups,
    ) ![]raft_reconciler.PlacementIntent {
        if (all_nodes.len == 0) return error.MissingCandidateNodes;
        var placements = try TenantProfile.PlacementIndex.init(self.alloc, self.tenant_profile);
        defer placements.deinit(self.alloc);
        var subset: std.ArrayList(u64) = .empty;
        defer subset.deinit(self.alloc);
        // The catalog is stable for this synchronous pass. Sort borrowed
        // range pointers and keep only the private overlay in scratch space.
        // Neither table schemas nor range keys escape in the output intents.
        var extra_tables = std.AutoHashMapUnmanaged(u64, *const table_manager.TableRecord).empty;
        defer extra_tables.deinit(self.alloc);
        for (private_tables) |*table| {
            if (manager.tables.contains(table.table_id)) continue;
            const slot = try extra_tables.getOrPut(self.alloc, table.table_id);
            if (!slot.found_existing) slot.value_ptr.* = table;
        }
        const Range = *const table_manager.RangeRecord;
        var ranges: std.ArrayList(Range) = .empty;
        defer ranges.deinit(self.alloc);
        try ranges.ensureTotalCapacity(self.alloc, manager.ranges.count());
        var it = manager.ranges.valueIterator();
        while (it.next()) |range| ranges.appendAssumeCapacity(range);
        var extra_groups = std.AutoHashMapUnmanaged(u64, void).empty;
        defer extra_groups.deinit(self.alloc);
        for ([_][]const table_manager.RangeRecord{ provisioning_ranges, private_ranges }) |extra| {
            for (extra) |*range| {
                if (manager.ranges.contains(range.group_id) or
                    (try extra_groups.getOrPut(self.alloc, range.group_id)).found_existing) continue;
                try ranges.append(self.alloc, range);
            }
        }
        stable_sort.sort(Range, ranges.items, groups, struct {
            fn lessThan(current: *const IntentGroups, a: Range, b: Range) bool {
                const a_has_current = current.spans.contains(a.group_id);
                const b_has_current = current.spans.contains(b.group_id);
                if (a_has_current != b_has_current) return a_has_current;
                return a.group_id < b.group_id;
            }
        }.lessThan);

        var out = std.ArrayListUnmanaged(raft_reconciler.PlacementIntent).empty;
        errdefer {
            for (out.items) |intent| freeIntent(self.alloc, intent);
            out.deinit(self.alloc);
        }

        var load_by_node = std.AutoHashMapUnmanaged(u64, usize).empty;
        defer load_by_node.deinit(self.alloc);
        // Initial placement plans only pending ranges and publishes one at
        // a time. Previously placed ranges still occupy these candidates.
        // Planned ranges contribute their selected peers below.
        if (groups.source.len != 0) {
            var planned_groups: std.AutoHashMapUnmanaged(u64, void) = .empty;
            defer planned_groups.deinit(self.alloc);
            for (ranges.items) |range| try planned_groups.put(self.alloc, range.group_id, {});
            for (groups.source) |intent| {
                if (!planned_groups.contains(intent.record.group_id))
                    try addPlacementLoad(self.alloc, &load_by_node, intent.record.local_node_id);
            }
        }
        var pair_by_nodes = std.AutoHashMapUnmanaged(u128, usize).empty;
        defer pair_by_nodes.deinit(self.alloc);
        var placement_load_by_node = std.AutoHashMapUnmanaged(u64, usize).empty;
        defer placement_load_by_node.deinit(self.alloc);
        try seedCurrentPlacementLoads(self.alloc, &placement_load_by_node, groups.source);
        const force_reallocate = forcedReallocationRequested(candidate_domains);

        for (ranges.items) |range| {
            const table: *const table_manager.TableRecord = if (manager.tables.getPtr(range.table_id)) |current|
                current
            else
                extra_tables.get(range.table_id) orelse return error.UnknownTable;
            try table.storage.requireServerPrimaryAvailable();
            // Native-local owners are pinned by the enrolled Boot/descriptor,
            // not members of a DataRaft replica set. A heartbeat or generic
            // balancing policy must never relocate a volatile generation.
            if (table.sql_persistence != null or table.desired_replica_count == 0) continue;

            const current_intents = groups.get(range.group_id);
            // A committed retirement fixes the survivors even if the next
            // candidate snapshot omits one of them or reselects the source.
            // Finish this membership change before planning another one.
            if (publishedFinalPeers(current_intents)) |peers| {
                if (!completeSurvivorSet(current_intents, range.group_id, peers)) {
                    try self.deferGroup(deferred_groups, range.group_id, &out, current_intents);
                    continue;
                }
                try out.ensureUnusedCapacity(self.alloc, peers.len);
                for (peers) |node| {
                    var survivor = findCurrentIntent(current_intents, range.group_id, node).?;
                    survivor.peer_node_ids = peers;
                    out.appendAssumeCapacity(try raft_reconciler.cloneIntentOwned(self.alloc, survivor));
                }
                continue;
            }
            var candidate_node_ids = all_nodes;
            if (placements.plan.reserved.count() != 0) {
                const pool = placements.pool(range.table_id, range.start_key, range.end_key orelse "");
                subset.clearRetainingCapacity();
                for (all_nodes) |node| {
                    if (placements.plan.allows(pool, node)) try subset.append(self.alloc, node);
                }
                // Do not reduce replication to satisfy a pool preference or
                // retarget a partially applied voter change. Keep the last
                // published set until a complete replacement can be formed.
                const protected = std.sort.binarySearch(u64, protected_group_ids, range.group_id, compareNodeId) != null or
                    groupPlacementTransitionInFlight(current_intents, range.group_id);
                const repairing = groupNeedsMembershipRepair(current_intents, range.group_id, table.desired_replica_count, all_nodes, candidate_domains, table.placement_role);
                // When a voter fails during migration, keep every eligible
                // survivor, including peers outside the new pool. Only the
                // replacement needs to come from the destination pool.
                if (repairing) {
                    for (current_intents) |intent| {
                        if (intent.record.group_id != range.group_id) continue;
                        const node = intent.record.local_node_id;
                        if (containsNode(all_nodes, node) and !containsNode(subset.items, node) and
                            candidateSelectable(candidate_domains, node, table.placement_role)) try subset.append(self.alloc, node);
                    }
                }
                const freeze = protected and !repairing and current_intents.len != 0;
                if (freeze) {
                    try retainCurrentIntents(self.alloc, &out, current_intents);
                    continue;
                }
                if (countEligibleCandidates(subset.items, candidate_domains, table.placement_role) < table.desired_replica_count) {
                    try self.deferGroup(deferred_groups, range.group_id, &out, current_intents);
                    continue;
                }
                // Relocate at most one healthy out-of-pool peer at a time.
                var migrating = repairing;
                for (current_intents) |intent| {
                    if (intent.record.group_id != range.group_id) continue;
                    const node = intent.record.local_node_id;
                    if (containsNode(subset.items, node) or !containsNode(all_nodes, node)) continue;
                    if (!migrating) {
                        migrating = true;
                        continue;
                    }
                    try subset.append(self.alloc, node);
                }
                candidate_node_ids = subset.items;
            }
            const replica_count = @min(@as(usize, table.desired_replica_count), countEligibleCandidates(candidate_node_ids, candidate_domains, table.placement_role));
            if (replica_count == 0) {
                try self.deferGroup(deferred_groups, range.group_id, &out, current_intents);
                continue;
            }
            const has_current_group = current_intents.len != 0;

            var selected = std.ArrayListUnmanaged(u64).empty;
            defer selected.deinit(self.alloc);
            const membership_repair = groupNeedsMembershipRepair(
                current_intents,
                range.group_id,
                replica_count,
                candidate_node_ids,
                candidate_domains,
                table.placement_role,
            );
            const protect_current_members =
                std.sort.binarySearch(u64, protected_group_ids, range.group_id, compareNodeId) != null or
                membership_repair;
            const preserved = try collectCurrentPeers(
                self.alloc,
                current_intents,
                range.group_id,
                candidate_node_ids,
                candidate_domains,
                table.placement_role,
                protect_current_members,
                force_reallocate,
            );
            defer self.alloc.free(preserved);
            const forced_move = if (force_reallocate and
                !protect_current_members and
                !groupPlacementTransitionInFlight(current_intents, range.group_id) and
                preserved.len >= replica_count)
                selectBeneficialForcedMove(
                    preserved,
                    candidate_node_ids,
                    candidate_domains,
                    table.placement_role,
                    &placement_load_by_node,
                )
            else
                null;
            var selection_exclusions = std.ArrayListUnmanaged(u64).empty;
            defer selection_exclusions.deinit(self.alloc);
            for (preserved) |node_id| {
                if (forced_move) |move| {
                    if (node_id == move.source_node_id) continue;
                }
                if (selected.items.len >= replica_count) break;
                try selected.append(self.alloc, node_id);
                try selection_exclusions.append(self.alloc, node_id);
            }
            for (current_intents) |intent| {
                if (intent.record.group_id != range.group_id or
                    containsNode(selection_exclusions.items, intent.record.local_node_id))
                    continue;
                if (replicaIdExistsOnSelectedNode(current_intents, range.group_id, intent.record.replica_id, selected.items))
                    try selection_exclusions.append(self.alloc, intent.record.local_node_id);
            }
            if (forced_move) |move| try selected.append(self.alloc, move.target_node_id);

            const start = @as(usize, @intCast(range.group_id % candidate_node_ids.len));
            // Initial placement can plan only the ranges still missing from
            // the catalog. Count persisted assignments outside this pass as
            // well as this pass's choices. Preserve existing repair ordering.
            const loads = if (has_current_group) &load_by_node else &placement_load_by_node;
            const ordered = if (membership_repair)
                try orderRepairCandidates(self.alloc, candidate_node_ids, range.group_id)
            else
                try orderCandidates(self.alloc, candidate_node_ids, candidate_domains, start, loads);
            defer self.alloc.free(ordered);
            while (selected.items.len < replica_count) {
                const node_id = (if (membership_repair)
                    chooseNextRepairCandidate(ordered, selection_exclusions.items, candidate_domains, table.placement_role)
                else
                    chooseNextCandidate(ordered, selection_exclusions.items, &pair_by_nodes, candidate_domains, table.placement_role)) orelse break;
                if (containsNode(selected.items, node_id)) break;
                try selected.append(self.alloc, node_id);
                try selection_exclusions.append(self.alloc, node_id);
            }
            // The initial capacity check counts eligible nodes. A replacement
            // can share a replica ID with a survivor and be excluded later.
            // Never turn a partial selection into a voter contraction.
            if (selected.items.len != replica_count) {
                try self.deferGroup(deferred_groups, range.group_id, &out, current_intents);
                continue;
            }
            try updateProjectedPlacementLoads(
                self.alloc,
                &placement_load_by_node,
                current_intents,
                range.group_id,
                selected.items,
            );

            const dropped_sources = try collectDroppedCurrentPeers(self.alloc, current_intents, range.group_id, selected.items);
            defer self.alloc.free(dropped_sources);
            var dropped_source_index: usize = 0;

            const peers = try self.alloc.dupe(u64, selected.items);
            defer self.alloc.free(peers);
            var assigned_replica_ids = std.ArrayListUnmanaged(u64).empty;
            defer assigned_replica_ids.deinit(self.alloc);
            for (peers) |node_id| try addPlacementLoad(self.alloc, &load_by_node, node_id);
            for (peers, 0..) |left, i| {
                for (peers[i + 1 ..]) |right| {
                    const entry = try pair_by_nodes.getOrPut(self.alloc, pairKey(left, right));
                    if (!entry.found_existing) entry.value_ptr.* = 0;
                    entry.value_ptr.* += 1;
                }
            }

            try out.ensureUnusedCapacity(self.alloc, peers.len);
            for (peers, 0..) |node_id, replica_index| {
                const existing_intent = findCurrentIntent(current_intents, range.group_id, node_id);
                const bootstrap_mode: raft_catalog.ReplicaBootstrapMode = if (existing_intent) |existing|
                    existing.record.bootstrap_mode
                else if (!has_current_group)
                    .empty
                else
                    .persisted;
                var source_intent: ?raft_reconciler.PlacementIntent = null;
                var replacement_source: ?raft_reconciler.PlacementIntent = null;
                if (existing_intent == null and has_current_group) {
                    if (dropped_source_index < dropped_sources.len) {
                        replacement_source = dropped_sources[dropped_source_index];
                        source_intent = replacement_source;
                    } else {
                        source_intent = findRelocationSourceIntent(current_intents, range.group_id);
                    }
                    dropped_source_index += 1;
                }
                const serving_state: raft_reconciler.PlacementServingState = if (existing_intent) |existing|
                    existing.serving_state
                else if (has_current_group)
                    .bootstrapping
                else
                    .serving;
                const preferred_replica_id = if (existing_intent) |existing|
                    existing.record.replica_id
                else if (replacement_source) |source|
                    source.record.replica_id
                else
                    @as(u64, @intCast(replica_index + 1));
                const replica_id = if (!containsNode(assigned_replica_ids.items, preferred_replica_id))
                    preferred_replica_id
                else
                    firstUnusedReplicaId(assigned_replica_ids.items, replica_count);
                try assigned_replica_ids.append(self.alloc, replica_id);
                out.appendAssumeCapacity(.{
                    .record = .{
                        .group_id = range.group_id,
                        .replica_id = replica_id,
                        .local_node_id = node_id,
                        .bootstrap_mode = bootstrap_mode,
                    },
                    .store_id = chooseStoreIdForNode(current_intents, candidate_domains, range.group_id, node_id),
                    .peer_node_ids = if (peers.len == 0) &.{} else try self.alloc.dupe(u64, peers),
                    .serving_state = serving_state,
                    .relocation_generation = if (existing_intent) |existing| existing.relocation_generation else 0,
                    .relocation_source_node_id = if (existing_intent) |existing| existing.relocation_source_node_id else if (source_intent) |source| source.record.local_node_id else 0,
                    .relocation_source_store_id = if (existing_intent) |existing| existing.relocation_source_store_id else if (source_intent) |source| source.store_id else 0,
                    .relocation_doc_count_watermark = if (existing_intent) |existing| existing.relocation_doc_count_watermark else 0,
                    .relocation_disk_bytes_watermark = if (existing_intent) |existing| existing.relocation_disk_bytes_watermark else 0,
                    .relocation_target_sequence = if (existing_intent) |existing| existing.relocation_target_sequence else 0,
                    .relocation_applied_sequence = if (existing_intent) |existing| existing.relocation_applied_sequence else 0,
                });
            }
        }

        return try out.toOwnedSlice(self.alloc);
    }

    fn deferGroup(
        self: *const PlacementPlanner,
        deferred_groups: ?*DeferredGroups,
        group_id: u64,
        out: *std.ArrayListUnmanaged(raft_reconciler.PlacementIntent),
        current: []const raft_reconciler.PlacementIntent,
    ) !void {
        if (deferred_groups) |pending| return pending.put(self.alloc, group_id, {});
        try retainCurrentIntents(self.alloc, out, current);
    }

    pub fn freeIntents(_: *const PlacementPlanner, alloc: std.mem.Allocator, intents: []raft_reconciler.PlacementIntent) void {
        for (intents) |intent| freeIntent(alloc, intent);
        alloc.free(intents);
    }
};

fn publishedFinalPeers(current: []const raft_reconciler.PlacementIntent) ?[]const u64 {
    for (current) |intent| {
        if (intent.serving_state == .retiring) return intent.peer_node_ids;
    }
    return null;
}

fn completeSurvivorSet(current: []const raft_reconciler.PlacementIntent, group_id: u64, peers: []const u64) bool {
    if (peers.len == 0 or peers.len >= current.len) return false;
    for (peers, 0..) |node, i| {
        if (containsNode(peers[0..i], node)) return false;
        const survivor = findCurrentIntent(current, group_id, node) orelse return false;
        if (survivor.serving_state == .retiring) return false;
    }
    return true;
}

fn retainCurrentIntents(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(raft_reconciler.PlacementIntent),
    current: []const raft_reconciler.PlacementIntent,
) !void {
    try out.ensureUnusedCapacity(alloc, current.len);
    for (current) |intent| out.appendAssumeCapacity(try raft_reconciler.cloneIntentOwned(alloc, intent));
}

pub const DeferredGroups = std.AutoHashMapUnmanaged(u64, void);

// Pool planning examines the current voters several times per range.
// Index once, including for the range sort. Borrow grouped snapshots
// directly and preserve input order within interleaved groups.
pub const IntentGroups = struct {
    const Intent = raft_reconciler.PlacementIntent;
    const Span = struct { start: usize, len: usize = 0 };
    spans: std.AutoHashMapUnmanaged(u64, Span) = .empty,
    source: []const Intent,
    owned: ?[]Intent = null,

    pub fn init(a: std.mem.Allocator, source: []const Intent) !IntentGroups {
        var groups = IntentGroups{ .source = source };
        errdefer groups.deinit(a);
        var grouped = true;
        for (source, 0..) |intent, i| {
            const entry = try groups.spans.getOrPut(a, intent.record.group_id);
            if (!entry.found_existing) entry.value_ptr.* = .{ .start = i };
            const span = entry.value_ptr;
            if (span.start + span.len != i) grouped = false;
            span.len += 1;
        }
        if (grouped) return groups;

        const ordered = try a.alloc(Intent, source.len);
        var offset: usize = 0;
        var it = groups.spans.valueIterator();
        while (it.next()) |span| {
            span.start = offset;
            offset += span.len;
            span.len = 0;
        }
        for (source) |intent| {
            const span = groups.spans.getPtr(intent.record.group_id).?;
            ordered[span.start + span.len] = intent;
            span.len += 1;
        }
        groups.owned = ordered;
        groups.source = ordered;
        return groups;
    }

    pub fn get(self: *const IntentGroups, group: u64) []const Intent {
        const span = self.spans.get(group) orelse return &.{};
        return self.source[span.start..][0..span.len];
    }

    pub fn deinit(self: *IntentGroups, a: std.mem.Allocator) void {
        if (self.owned) |items| a.free(items);
        self.spans.deinit(a);
    }
};

pub const CandidateDomain = struct {
    node_id: u64,
    store_id: u64 = 0,
    role: []const u8,
    failure_domain: []const u8,
    priority: u8 = 0,
    status_tag: store_observer.PlacementStatusTag = .preferred,
    available_bytes: u64 = 0,
    lease_pressure: u32 = 0,
    read_load: u32 = 0,
    write_load: u32 = 0,
    retain_current: bool = true,
    force_reallocate: bool = false,
};

fn chooseStoreIdForNode(
    current_intents: []const raft_reconciler.PlacementIntent,
    candidate_domains: []const CandidateDomain,
    group_id: u64,
    node_id: u64,
) u64 {
    if (findCurrentIntent(current_intents, group_id, node_id)) |existing| {
        if (existing.store_id != 0 and nodeHasStoreCandidate(candidate_domains, node_id, existing.store_id)) {
            return existing.store_id;
        }
    }
    for (candidate_domains) |candidate| {
        if (candidate.node_id == node_id and candidate.store_id != 0) return candidate.store_id;
    }
    return 0;
}

fn findRelocationSourceIntent(
    current_intents: []const raft_reconciler.PlacementIntent,
    group_id: u64,
) ?raft_reconciler.PlacementIntent {
    for (current_intents) |intent| {
        if (intent.record.group_id != group_id) continue;
        if (intent.serving_state == .serving) return intent;
    }
    for (current_intents) |intent| {
        if (intent.record.group_id == group_id and intent.serving_state == .draining) return intent;
    }
    for (current_intents) |intent| {
        if (intent.record.group_id == group_id and intent.serving_state == .retiring) return intent;
    }
    for (current_intents) |intent| {
        if (intent.record.group_id == group_id) return intent;
    }
    return null;
}

fn nodeHasStoreCandidate(candidate_domains: []const CandidateDomain, node_id: u64, store_id: u64) bool {
    for (candidate_domains) |candidate| {
        if (candidate.node_id == node_id and candidate.store_id == store_id) return true;
    }
    return false;
}

fn chooseNextCandidate(
    ordered: []const u64,
    selected: []const u64,
    pair_by_nodes: *const std.AutoHashMapUnmanaged(u128, usize),
    candidate_domains: []const CandidateDomain,
    placement_role: []const u8,
) ?u64 {
    var best_node: ?u64 = null;
    var best_domain_score: usize = std.math.maxInt(usize);
    var best_pair_score: usize = std.math.maxInt(usize);
    var best_order_index: usize = std.math.maxInt(usize);
    for (ordered, 0..) |node_id, order_index| {
        if (containsNode(selected, node_id)) continue;
        if (!candidateSelectable(candidate_domains, node_id, placement_role)) continue;
        const domain_score = domainScore(selected, node_id, candidate_domains);
        const pair_score = pairScore(selected, node_id, pair_by_nodes);
        if (best_node == null or
            domain_score < best_domain_score or
            (domain_score == best_domain_score and pair_score < best_pair_score) or
            (domain_score == best_domain_score and pair_score == best_pair_score and order_index < best_order_index))
        {
            best_node = node_id;
            best_domain_score = domain_score;
            best_pair_score = pair_score;
            best_order_index = order_index;
        }
    }
    return best_node;
}

pub fn chooseNextRepairCandidate(
    ordered: []const u64,
    selected: []const u64,
    candidate_domains: []const CandidateDomain,
    placement_role: []const u8,
) ?u64 {
    var best_node: ?u64 = null;
    var best_domain_score: usize = std.math.maxInt(usize);
    var best_order_index: usize = std.math.maxInt(usize);
    for (ordered, 0..) |node_id, order_index| {
        if (containsNode(selected, node_id)) continue;
        if (!candidateSelectable(candidate_domains, node_id, placement_role)) continue;
        const domain_score = domainScore(selected, node_id, candidate_domains);
        if (best_node == null or
            domain_score < best_domain_score or
            (domain_score == best_domain_score and order_index < best_order_index))
        {
            best_node = node_id;
            best_domain_score = domain_score;
            best_order_index = order_index;
        }
    }
    return best_node;
}

fn pairScore(
    selected: []const u64,
    candidate_node_id: u64,
    pair_by_nodes: *const std.AutoHashMapUnmanaged(u128, usize),
) usize {
    var total: usize = 0;
    for (selected) |existing| {
        total += pair_by_nodes.get(pairKey(existing, candidate_node_id)) orelse 0;
    }
    return total;
}

pub fn domainScore(
    selected: []const u64,
    candidate_node_id: u64,
    candidate_domains: []const CandidateDomain,
) usize {
    const candidate_domain = findFailureDomain(candidate_domains, candidate_node_id);
    if (candidate_domain.len == 0) return 0;

    var total: usize = 0;
    for (selected) |existing| {
        if (std.mem.eql(u8, candidate_domain, findFailureDomain(candidate_domains, existing))) total += 1;
    }
    return total;
}

fn findFailureDomain(candidate_domains: []const CandidateDomain, node_id: u64) []const u8 {
    for (candidate_domains) |candidate| {
        if (candidate.node_id == node_id) return candidate.failure_domain;
    }
    return "";
}

fn countEligibleCandidates(
    candidate_node_ids: []const u64,
    candidate_domains: []const CandidateDomain,
    placement_role: []const u8,
) usize {
    var count: usize = 0;
    for (candidate_node_ids) |node_id| {
        if (candidateSelectable(candidate_domains, node_id, placement_role)) count += 1;
    }
    return count;
}

fn candidateSelectable(candidate_domains: []const CandidateDomain, node_id: u64, placement_role: []const u8) bool {
    if (placement_role.len == 0 and candidate_domains.len == 0) return true;
    for (candidate_domains) |candidate| {
        if (candidate.node_id != node_id) continue;
        if (candidate.status_tag == .excluded) return false;
        return table_manager.placementRoleCompatible(placement_role, candidate.role);
    }
    return table_manager.placementRoleCompatible(placement_role, "data");
}

fn candidateRoleMatches(candidate_domains: []const CandidateDomain, node_id: u64, placement_role: []const u8) bool {
    if (placement_role.len == 0) return true;
    for (candidate_domains) |candidate| {
        if (candidate.node_id != node_id) continue;
        return table_manager.placementRoleCompatible(placement_role, candidate.role);
    }
    return table_manager.placementRoleCompatible(placement_role, "data");
}

fn pairKey(a: u64, b: u64) u128 {
    const lo = @min(a, b);
    const hi = @max(a, b);
    return (@as(u128, hi) << 64) | @as(u128, lo);
}

fn orderCandidates(
    alloc: std.mem.Allocator,
    candidate_node_ids: []const u64,
    candidate_domains: []const CandidateDomain,
    start: usize,
    load_by_node: *const std.AutoHashMapUnmanaged(u64, usize),
) ![]u64 {
    const Candidate = struct {
        node_id: u64,
        load: usize,
        priority: u8,
        available_bytes: u64,
        lease_pressure: u32,
        load_pressure: u32,
        rotated_index: usize,
    };

    const ranked = try alloc.alloc(Candidate, candidate_node_ids.len);
    defer alloc.free(ranked);
    for (candidate_node_ids, 0..) |node_id, i| {
        ranked[i] = .{
            .node_id = node_id,
            .load = load_byNode(load_by_node, node_id),
            .priority = candidatePriority(candidate_domains, node_id),
            .available_bytes = candidateAvailableBytes(candidate_domains, node_id),
            .lease_pressure = candidateLeasePressure(candidate_domains, node_id),
            .load_pressure = candidateLoadPressure(candidate_domains, node_id),
            .rotated_index = if (candidate_node_ids.len == 0) 0 else (i + candidate_node_ids.len - start) % candidate_node_ids.len,
        };
    }
    stable_sort.sort(Candidate, ranked, {}, struct {
        fn lessThan(_: void, a: Candidate, b: Candidate) bool {
            if (a.load != b.load) return a.load < b.load;
            if (a.priority != b.priority) return a.priority < b.priority;
            if (a.lease_pressure != b.lease_pressure) return a.lease_pressure < b.lease_pressure;
            if (a.load_pressure != b.load_pressure) return a.load_pressure < b.load_pressure;
            if (a.available_bytes != b.available_bytes) return a.available_bytes > b.available_bytes;
            if (a.rotated_index != b.rotated_index) return a.rotated_index < b.rotated_index;
            return a.node_id < b.node_id;
        }
    }.lessThan);

    const out = try alloc.alloc(u64, candidate_node_ids.len);
    for (ranked, 0..) |candidate, i| out[i] = candidate.node_id;
    return out;
}

fn orderRepairCandidates(
    alloc: std.mem.Allocator,
    candidate_node_ids: []const u64,
    group_id: u64,
) ![]u64 {
    const Candidate = struct {
        node_id: u64,
        repair_order: u64,
    };

    const ranked = try alloc.alloc(Candidate, candidate_node_ids.len);
    defer alloc.free(ranked);
    for (candidate_node_ids, 0..) |node_id, i| {
        ranked[i] = .{
            .node_id = node_id,
            // Membership repair must choose the same replacement from a stale
            // projection retry. Live load and capacity signals are deliberately
            // excluded; they can change between otherwise identical plans.
            .repair_order = (node_id *% 0x9e3779b97f4a7c15) ^ group_id,
        };
    }
    stable_sort.sort(Candidate, ranked, {}, struct {
        fn lessThan(_: void, a: Candidate, b: Candidate) bool {
            if (a.repair_order != b.repair_order) return a.repair_order < b.repair_order;
            return a.node_id < b.node_id;
        }
    }.lessThan);

    const out = try alloc.alloc(u64, candidate_node_ids.len);
    for (ranked, 0..) |candidate, i| out[i] = candidate.node_id;
    return out;
}

fn collectCurrentPeers(
    alloc: std.mem.Allocator,
    current_intents: []const raft_reconciler.PlacementIntent,
    group_id: u64,
    candidate_node_ids: []const u64,
    candidate_domains: []const CandidateDomain,
    placement_role: []const u8,
    protect_current_members: bool,
    force_reallocate: bool,
) ![]u64 {
    const ExistingPeer = struct {
        node_id: u64,
        replica_id: u64,
        relocation_generation: u64,
        serving_state: raft_reconciler.PlacementServingState,
    };

    var peers = std.ArrayListUnmanaged(ExistingPeer).empty;
    errdefer peers.deinit(alloc);
    const transition_in_flight = groupPlacementTransitionInFlight(current_intents, group_id);
    for (current_intents) |intent| {
        if (intent.record.group_id != group_id) continue;
        if (!containsNode(candidate_node_ids, intent.record.local_node_id)) continue;
        if (!candidateRoleMatches(candidate_domains, intent.record.local_node_id, placement_role)) continue;
        // Explicit reallocation makes otherwise healthy candidates non-sticky.
        // Do not retarget a group whose previous placement change has not
        // converged yet: repeated requests would otherwise accumulate a new
        // voter on every reconciliation round. An excluded candidate remains
        // replaceable so node drain and failure repair can still make progress.
        if (!candidateRetentionAllowed(candidate_domains, intent.record.local_node_id, protect_current_members) and
            !((transition_in_flight or force_reallocate) and
                candidateEligibleForInFlightRetention(candidate_domains, intent.record.local_node_id)))
        {
            continue;
        }
        var duplicate = false;
        for (peers.items) |peer| {
            if (peer.node_id == intent.record.local_node_id) {
                duplicate = true;
                break;
            }
        }
        if (duplicate) continue;
        try peers.append(alloc, .{
            .node_id = intent.record.local_node_id,
            .replica_id = intent.record.replica_id,
            .relocation_generation = intent.relocation_generation,
            .serving_state = intent.serving_state,
        });
    }
    stable_sort.sort(ExistingPeer, peers.items, {}, struct {
        fn lessThan(_: void, a: ExistingPeer, b: ExistingPeer) bool {
            if (a.replica_id != b.replica_id) return a.replica_id < b.replica_id;
            const a_rank = placementServingStateRank(a.serving_state);
            const b_rank = placementServingStateRank(b.serving_state);
            if (a_rank != b_rank) return a_rank > b_rank;
            if (a.relocation_generation != b.relocation_generation)
                return a.relocation_generation > b.relocation_generation;
            return a.node_id < b.node_id;
        }
    }.lessThan);

    var unique_count: usize = 0;
    for (peers.items) |peer| {
        if (unique_count > 0 and peers.items[unique_count - 1].replica_id == peer.replica_id) continue;
        peers.items[unique_count] = peer;
        unique_count += 1;
    }
    peers.items.len = unique_count;

    const out = try alloc.alloc(u64, peers.items.len);
    for (peers.items, 0..) |peer, i| out[i] = peer.node_id;
    peers.deinit(alloc);
    return out;
}

fn placementServingStateRank(state: raft_reconciler.PlacementServingState) u8 {
    return switch (state) {
        .serving => 6,
        .cutover_ready => 5,
        .replaying => 4,
        .bootstrapping => 3,
        .planned => 2,
        .draining => 1,
        .retiring => 0,
    };
}

fn collectDroppedCurrentPeers(
    alloc: std.mem.Allocator,
    current_intents: []const raft_reconciler.PlacementIntent,
    group_id: u64,
    selected_nodes: []const u64,
) ![]raft_reconciler.PlacementIntent {
    var dropped = std.ArrayListUnmanaged(raft_reconciler.PlacementIntent).empty;
    errdefer dropped.deinit(alloc);
    for (current_intents) |intent| {
        if (intent.record.group_id != group_id) continue;
        if (containsNode(selected_nodes, intent.record.local_node_id)) continue;
        try dropped.append(alloc, intent);
    }
    stable_sort.sort(raft_reconciler.PlacementIntent, dropped.items, {}, struct {
        fn lessThan(_: void, a: raft_reconciler.PlacementIntent, b: raft_reconciler.PlacementIntent) bool {
            if (a.record.replica_id != b.record.replica_id) return a.record.replica_id < b.record.replica_id;
            return a.record.local_node_id < b.record.local_node_id;
        }
    }.lessThan);
    return try dropped.toOwnedSlice(alloc);
}

fn findCurrentIntent(
    current_intents: []const raft_reconciler.PlacementIntent,
    group_id: u64,
    maybe_node_id: ?u64,
) ?raft_reconciler.PlacementIntent {
    for (current_intents) |intent| {
        if (intent.record.group_id != group_id) continue;
        if (maybe_node_id) |node_id| {
            if (intent.record.local_node_id != node_id) continue;
        }
        return intent;
    }
    return null;
}

fn replicaIdExistsOnSelectedNode(
    current_intents: []const raft_reconciler.PlacementIntent,
    group_id: u64,
    replica_id: u64,
    selected_nodes: []const u64,
) bool {
    for (current_intents) |intent| {
        if (intent.record.group_id == group_id and
            intent.record.replica_id == replica_id and
            containsNode(selected_nodes, intent.record.local_node_id))
            return true;
    }
    return false;
}

fn firstUnusedReplicaId(used_replica_ids: []const u64, replica_count: usize) u64 {
    for (1..replica_count + 1) |candidate| {
        if (!containsNode(used_replica_ids, @intCast(candidate))) return @intCast(candidate);
    }
    unreachable;
}

fn load_byNode(load_by_node: *const std.AutoHashMapUnmanaged(u64, usize), node_id: u64) usize {
    return load_by_node.get(node_id) orelse 0;
}

fn candidatePriority(candidate_domains: []const CandidateDomain, node_id: u64) u8 {
    for (candidate_domains) |candidate| {
        if (candidate.node_id == node_id) return candidate.priority;
    }
    return 0;
}

fn candidateAvailableBytes(candidate_domains: []const CandidateDomain, node_id: u64) u64 {
    for (candidate_domains) |candidate| {
        if (candidate.node_id == node_id) return candidate.available_bytes;
    }
    return 0;
}

fn candidateLeasePressure(candidate_domains: []const CandidateDomain, node_id: u64) u32 {
    for (candidate_domains) |candidate| {
        if (candidate.node_id == node_id) return candidate.lease_pressure;
    }
    return 0;
}

fn candidateLoadPressure(candidate_domains: []const CandidateDomain, node_id: u64) u32 {
    for (candidate_domains) |candidate| {
        if (candidate.node_id == node_id) return candidate.read_load + candidate.write_load;
    }
    return 0;
}

fn compareNodeId(expected: u64, candidate: u64) std.math.Order {
    return std.math.order(expected, candidate);
}

fn candidateRetentionAllowed(candidate_domains: []const CandidateDomain, node_id: u64, protect_current_member: bool) bool {
    for (candidate_domains) |candidate| {
        if (candidate.node_id == node_id) {
            return candidate.status_tag != .excluded and (protect_current_member or candidate.retain_current);
        }
    }
    return true;
}

fn groupNeedsMembershipRepair(
    current_intents: []const raft_reconciler.PlacementIntent,
    group_id: u64,
    replica_count: usize,
    candidate_node_ids: []const u64,
    candidate_domains: []const CandidateDomain,
    placement_role: []const u8,
) bool {
    var current_count: usize = 0;
    for (current_intents, 0..) |intent, i| {
        if (intent.record.group_id != group_id) continue;
        current_count += 1;
        if (!containsNode(candidate_node_ids, intent.record.local_node_id) or
            !candidateSelectable(candidate_domains, intent.record.local_node_id, placement_role))
            return true;
        for (current_intents[i + 1 ..]) |other| {
            if (other.record.group_id == group_id and
                (other.record.replica_id == intent.record.replica_id or
                    other.record.local_node_id == intent.record.local_node_id))
                return true;
        }
    }
    return current_count != 0 and current_count != replica_count;
}

fn candidateEligibleForInFlightRetention(candidate_domains: []const CandidateDomain, node_id: u64) bool {
    for (candidate_domains) |candidate| {
        if (candidate.node_id == node_id) return candidate.status_tag != .excluded;
    }
    return true;
}

fn forcedReallocationRequested(candidate_domains: []const CandidateDomain) bool {
    for (candidate_domains) |candidate| {
        if (candidate.force_reallocate) return true;
    }
    return false;
}

const ForcedMove = struct {
    source_node_id: u64,
    target_node_id: u64,
};

fn selectBeneficialForcedMove(
    current_nodes: []const u64,
    candidate_node_ids: []const u64,
    candidate_domains: []const CandidateDomain,
    placement_role: []const u8,
    placement_load_by_node: *const std.AutoHashMapUnmanaged(u64, usize),
) ?ForcedMove {
    const current_domain_conflicts = placementDomainConflicts(current_nodes, candidate_domains);
    var best: ?ForcedMove = null;
    var best_domain_improvement: usize = 0;
    var best_load_improvement: usize = 0;
    var best_target_priority: u8 = std.math.maxInt(u8);
    var best_target_pressure: u64 = std.math.maxInt(u64);

    for (current_nodes) |source_node_id| {
        const source_load = load_byNode(placement_load_by_node, source_node_id);
        for (candidate_node_ids) |target_node_id| {
            if (containsNode(current_nodes, target_node_id)) continue;
            if (!candidateSelectable(candidate_domains, target_node_id, placement_role)) continue;

            const target_load = load_byNode(placement_load_by_node, target_node_id);
            const load_improvement = if (source_load > target_load and source_load - target_load > 1)
                source_load - target_load - 1
            else
                0;
            const domain_conflicts = placementDomainConflictsAfterMove(
                current_nodes,
                source_node_id,
                target_node_id,
                candidate_domains,
            );
            const domain_improvement = if (current_domain_conflicts > domain_conflicts)
                current_domain_conflicts - domain_conflicts
            else
                0;
            if (domain_improvement == 0 and load_improvement == 0) continue;

            const target_priority = candidatePriority(candidate_domains, target_node_id);
            const target_pressure = @as(u64, candidateLeasePressure(candidate_domains, target_node_id)) +
                @as(u64, candidateLoadPressure(candidate_domains, target_node_id));
            const better = best == null or
                domain_improvement > best_domain_improvement or
                (domain_improvement == best_domain_improvement and load_improvement > best_load_improvement) or
                (domain_improvement == best_domain_improvement and load_improvement == best_load_improvement and target_priority < best_target_priority) or
                (domain_improvement == best_domain_improvement and load_improvement == best_load_improvement and target_priority == best_target_priority and target_pressure < best_target_pressure) or
                (domain_improvement == best_domain_improvement and load_improvement == best_load_improvement and target_priority == best_target_priority and target_pressure == best_target_pressure and
                    (target_node_id < best.?.target_node_id or
                        (target_node_id == best.?.target_node_id and source_node_id > best.?.source_node_id)));
            if (!better) continue;

            best = .{
                .source_node_id = source_node_id,
                .target_node_id = target_node_id,
            };
            best_domain_improvement = domain_improvement;
            best_load_improvement = load_improvement;
            best_target_priority = target_priority;
            best_target_pressure = target_pressure;
        }
    }
    return best;
}

fn placementDomainConflicts(nodes: []const u64, candidate_domains: []const CandidateDomain) usize {
    var conflicts: usize = 0;
    for (nodes, 0..) |left, i| {
        const left_domain = findFailureDomain(candidate_domains, left);
        if (left_domain.len == 0) continue;
        for (nodes[i + 1 ..]) |right| {
            if (std.mem.eql(u8, left_domain, findFailureDomain(candidate_domains, right))) conflicts += 1;
        }
    }
    return conflicts;
}

fn placementDomainConflictsAfterMove(
    nodes: []const u64,
    source_node_id: u64,
    target_node_id: u64,
    candidate_domains: []const CandidateDomain,
) usize {
    var conflicts: usize = 0;
    for (nodes, 0..) |raw_left, i| {
        const left = if (raw_left == source_node_id) target_node_id else raw_left;
        const left_domain = findFailureDomain(candidate_domains, left);
        if (left_domain.len == 0) continue;
        for (nodes[i + 1 ..]) |raw_right| {
            const right = if (raw_right == source_node_id) target_node_id else raw_right;
            if (std.mem.eql(u8, left_domain, findFailureDomain(candidate_domains, right))) conflicts += 1;
        }
    }
    return conflicts;
}

fn addPlacementLoad(alloc: std.mem.Allocator, loads: *std.AutoHashMapUnmanaged(u64, usize), node: u64) !void {
    const entry = try loads.getOrPut(alloc, node);
    if (!entry.found_existing) entry.value_ptr.* = 0;
    entry.value_ptr.* += 1;
}

fn seedCurrentPlacementLoads(
    alloc: std.mem.Allocator,
    placement_load_by_node: *std.AutoHashMapUnmanaged(u64, usize),
    current_intents: []const raft_reconciler.PlacementIntent,
) !void {
    for (current_intents) |intent| try addPlacementLoad(alloc, placement_load_by_node, intent.record.local_node_id);
}

fn updateProjectedPlacementLoads(
    alloc: std.mem.Allocator,
    placement_load_by_node: *std.AutoHashMapUnmanaged(u64, usize),
    current_intents: []const raft_reconciler.PlacementIntent,
    group_id: u64,
    selected_nodes: []const u64,
) !void {
    for (current_intents) |intent| {
        if (intent.record.group_id != group_id) continue;
        if (containsNode(selected_nodes, intent.record.local_node_id)) continue;
        if (placement_load_by_node.getPtr(intent.record.local_node_id)) |load| {
            if (load.* > 0) load.* -= 1;
        }
    }
    for (selected_nodes) |node_id| {
        if (findCurrentIntent(current_intents, group_id, node_id) != null) continue;
        try addPlacementLoad(alloc, placement_load_by_node, node_id);
    }
}

fn groupPlacementTransitionInFlight(
    current_intents: []const raft_reconciler.PlacementIntent,
    group_id: u64,
) bool {
    for (current_intents) |intent| {
        if (intent.record.group_id != group_id) continue;
        if (intent.serving_state != .serving) return true;
    }
    return false;
}

fn containsNode(nodes: []const u64, node_id: u64) bool {
    for (nodes) |existing| {
        if (existing == node_id) return true;
    }
    return false;
}

fn freeIntent(alloc: std.mem.Allocator, intent: raft_reconciler.PlacementIntent) void {
    raft_reconciler.freeIntentOwned(alloc, intent);
}

test "managed primary placement cannot generate ordinary intents or public routes" {
    const a = std.testing.allocator;
    var manager = table_manager.TableManager.init(a);
    defer manager.deinit();
    const settings = @import("antfly_local_sources").common_table_storage;
    var tables = [_]table_manager.TableRecord{.{ .table_id = 7, .name = "protected", .storage = .{ .primary_key_policy_id = try settings.PrimaryKeyPolicyId.parse("00112233445566778899aabbccddeeff") } }};
    var ranges = [_]table_manager.RangeRecord{.{ .table_id = 7, .group_id = 31, .start_key = "" }};
    try manager.upsertTable(tables[0]);
    try manager.upsertRange(ranges[0]);
    var planner = PlacementPlanner.init(a);
    try std.testing.expectError(error.ManagedPrimaryKeyPolicyUnavailable, planner.planLocalIntents(&manager, 4, &.{4}));

    const generation = @import("../api/table_catalog.zig").RoutingGeneration;
    const cut: @import("api.zig").CatalogRoutingSnapshot = .{ .tables = &tables, .ranges = &ranges };
    try std.testing.expectError(error.ManagedPrimaryKeyPolicyUnavailable, generation.createFromFullRecords(a, cut, .{}));
    try std.testing.expectError(error.ManagedPrimaryKeyPolicyUnavailable, generation.create(a, cut, .{}));
}

test "placement planner derives stable local intents from topology" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 7, .name = "docs", .desired_replica_count = 3 });
    try manager.upsertRange(.{
        .group_id = 701,
        .table_id = 7,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    var planner = PlacementPlanner.init(std.testing.allocator);
    const intents = try planner.planLocalIntents(&manager, 2, &.{ 1, 2, 3 });
    defer planner.freeIntents(std.testing.allocator, intents);

    try std.testing.expectEqual(@as(usize, 1), intents.len);
    try std.testing.expectEqual(@as(u64, 701), intents[0].record.group_id);
    try std.testing.expectEqual(@as(u64, 2), intents[0].record.local_node_id);
    try std.testing.expectEqual(@as(usize, 3), intents[0].peer_node_ids.len);
}

test "placement planner spreads multiple ranges across candidate nodes" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 8, .name = "docs", .desired_replica_count = 2 });
    try manager.upsertRange(.{
        .group_id = 801,
        .table_id = 8,
        .start_key = "doc:a",
        .end_key = "doc:m",
    });
    try manager.upsertRange(.{
        .group_id = 802,
        .table_id = 8,
        .start_key = "doc:m",
        .end_key = "doc:z",
    });

    var planner = PlacementPlanner.init(std.testing.allocator);
    const intents = try planner.planAllIntents(&manager, &.{ 1, 2, 3 });
    defer planner.freeIntents(std.testing.allocator, intents);

    var counts = [_]usize{ 0, 0, 0 };
    for (intents) |intent| {
        if (intent.record.local_node_id >= 1 and intent.record.local_node_id <= 3) {
            counts[intent.record.local_node_id - 1] += 1;
        }
    }
    try std.testing.expect(counts[0] > 0);
    try std.testing.expect(counts[1] > 0);
    try std.testing.expect(counts[2] > 0);
}

test "placement planner counts established voters outside an incremental planning pass" {
    const a = std.testing.allocator;
    var manager = table_manager.TableManager.init(a);
    defer manager.deinit();
    try manager.upsertTable(.{ .table_id = 8, .name = "docs", .desired_replica_count = 3 });
    // Initial placement publishes one group per catalog revision. The next
    // pass sees its intents but only the unplaced sibling in the topology.
    try manager.upsertRange(.{ .group_id = 804, .table_id = 8, .start_key = "m" });
    const current = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 803, .replica_id = 1, .local_node_id = 1 }, .peer_node_ids = &.{ 1, 2, 3 } },
        .{ .record = .{ .group_id = 803, .replica_id = 2, .local_node_id = 2 }, .peer_node_ids = &.{ 1, 2, 3 } },
        .{ .record = .{ .group_id = 803, .replica_id = 3, .local_node_id = 3 }, .peer_node_ids = &.{ 1, 2, 3 } },
    };
    const planner = PlacementPlanner.init(a);
    const intents = try planner.planAllIntentsWithCurrent(&manager, &.{ 1, 2, 3, 4, 5, 6 }, &current);
    defer planner.freeIntents(a, intents);
    try std.testing.expectEqual(3, intents.len);
    for (intents) |intent| {
        try std.testing.expectEqual(804, intent.record.group_id);
        try std.testing.expect(intent.record.local_node_id > 3);
    }
}

test "placement planner counts installed ranges outside a pending placement cut" {
    const alloc = std.testing.allocator;
    var manager = table_manager.TableManager.init(alloc);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 9, .name = "docs", .desired_replica_count = 3 });
    try manager.upsertRange(.{ .group_id = 900, .table_id = 9, .start_key = "doc:m", .end_key = "doc:z" });

    const installed = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 899, .replica_id = 1, .local_node_id = 1 }, .peer_node_ids = &.{ 1, 2, 3 } },
        .{ .record = .{ .group_id = 899, .replica_id = 2, .local_node_id = 2 }, .peer_node_ids = &.{ 1, 2, 3 } },
        .{ .record = .{ .group_id = 899, .replica_id = 3, .local_node_id = 3 }, .peer_node_ids = &.{ 1, 2, 3 } },
    };
    const planner = PlacementPlanner.init(alloc);
    const intents = try planner.planAllIntentsWithCurrent(&manager, &.{ 1, 2, 3, 4, 5, 6 }, &installed);
    defer planner.freeIntents(alloc, intents);

    try std.testing.expectEqual(@as(usize, 3), intents.len);
    for (intents, [_]u64{ 4, 5, 6 }) |intent, node| {
        try std.testing.expectEqual(@as(u64, 900), intent.record.group_id);
        try std.testing.expectEqual(node, intent.record.local_node_id);
    }
}

test "placement planner preserves valid current peers before moving replicas" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 9, .name = "docs", .desired_replica_count = 2 });
    try manager.upsertRange(.{
        .group_id = 901,
        .table_id = 9,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    const current = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 901, .replica_id = 1, .local_node_id = 1 }, .peer_node_ids = &.{ 1, 2 } },
        .{ .record = .{ .group_id = 901, .replica_id = 2, .local_node_id = 2 }, .peer_node_ids = &.{ 1, 2 } },
    };

    var planner = PlacementPlanner.init(std.testing.allocator);
    const intents = try planner.planAllIntentsWithCurrent(&manager, &.{ 1, 2, 3 }, current[0..]);
    defer planner.freeIntents(std.testing.allocator, intents);

    try std.testing.expectEqual(@as(usize, 2), intents.len);
    try std.testing.expectEqual(@as(u64, 1), intents[0].record.local_node_id);
    try std.testing.expectEqual(@as(u64, 2), intents[1].record.local_node_id);
}

test "placement planner forced reallocation replaces at most one peer per group" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 91, .name = "docs", .desired_replica_count = 3 });
    try manager.upsertRange(.{
        .group_id = 9101,
        .table_id = 91,
        .start_key = "doc:a",
        .end_key = "doc:m",
    });
    try manager.upsertRange(.{
        .group_id = 9102,
        .table_id = 91,
        .start_key = "doc:m",
        .end_key = "doc:z",
    });

    const current = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 9101, .replica_id = 1, .local_node_id = 1 }, .peer_node_ids = &.{ 1, 2, 3 } },
        .{ .record = .{ .group_id = 9101, .replica_id = 2, .local_node_id = 2 }, .peer_node_ids = &.{ 1, 2, 3 } },
        .{ .record = .{ .group_id = 9101, .replica_id = 3, .local_node_id = 3 }, .peer_node_ids = &.{ 1, 2, 3 } },
        .{ .record = .{ .group_id = 9102, .replica_id = 1, .local_node_id = 1 }, .peer_node_ids = &.{ 1, 2, 3 } },
        .{ .record = .{ .group_id = 9102, .replica_id = 2, .local_node_id = 2 }, .peer_node_ids = &.{ 1, 2, 3 } },
        .{ .record = .{ .group_id = 9102, .replica_id = 3, .local_node_id = 3 }, .peer_node_ids = &.{ 1, 2, 3 } },
    };
    const candidate_domains = [_]CandidateDomain{
        .{ .node_id = 1, .role = "data", .failure_domain = "rack-a", .retain_current = false, .force_reallocate = true },
        .{ .node_id = 2, .role = "data", .failure_domain = "rack-b", .retain_current = false, .force_reallocate = true },
        .{ .node_id = 3, .role = "data", .failure_domain = "rack-c", .retain_current = false, .force_reallocate = true },
        .{ .node_id = 4, .role = "data", .failure_domain = "rack-d", .retain_current = false, .force_reallocate = true },
        .{ .node_id = 5, .role = "data", .failure_domain = "rack-e", .retain_current = false, .force_reallocate = true },
    };

    var planner = PlacementPlanner.init(std.testing.allocator);
    const intents = try planner.planAllIntentsWithCurrentAndDomains(
        &manager,
        &.{ 1, 2, 3, 4, 5 },
        &current,
        &candidate_domains,
    );
    defer planner.freeIntents(std.testing.allocator, intents);

    try std.testing.expectEqual(@as(usize, 6), intents.len);
    var retained: usize = 0;
    var replacements: usize = 0;
    var group_9101_replacements: usize = 0;
    var group_9102_replacements: usize = 0;
    for (intents) |intent| {
        if (intent.record.local_node_id <= 3) {
            retained += 1;
        } else {
            replacements += 1;
            if (intent.record.group_id == 9101) group_9101_replacements += 1;
            if (intent.record.group_id == 9102) group_9102_replacements += 1;
        }
    }
    try std.testing.expectEqual(@as(usize, 4), retained);
    try std.testing.expectEqual(@as(usize, 2), replacements);
    try std.testing.expect(group_9101_replacements <= 1);
    try std.testing.expect(group_9102_replacements <= 1);
}

test "placement planner forced reallocation avoids balanced no-op churn" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 92, .name = "docs", .desired_replica_count = 3 });
    try manager.upsertRange(.{
        .group_id = 9201,
        .table_id = 92,
        .start_key = "",
        .end_key = null,
    });

    const current = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 9201, .replica_id = 1, .local_node_id = 1 }, .peer_node_ids = &.{ 1, 2, 3 } },
        .{ .record = .{ .group_id = 9201, .replica_id = 2, .local_node_id = 2 }, .peer_node_ids = &.{ 1, 2, 3 } },
        .{ .record = .{ .group_id = 9201, .replica_id = 3, .local_node_id = 3 }, .peer_node_ids = &.{ 1, 2, 3 } },
    };
    const candidate_domains = [_]CandidateDomain{
        .{ .node_id = 1, .role = "data", .failure_domain = "rack-a", .retain_current = false, .force_reallocate = true },
        .{ .node_id = 2, .role = "data", .failure_domain = "rack-b", .retain_current = false, .force_reallocate = true },
        .{ .node_id = 3, .role = "data", .failure_domain = "rack-c", .retain_current = false, .force_reallocate = true },
        .{ .node_id = 4, .role = "data", .failure_domain = "rack-d", .retain_current = false, .force_reallocate = true },
        .{ .node_id = 5, .role = "data", .failure_domain = "rack-e", .retain_current = false, .force_reallocate = true },
    };

    var planner = PlacementPlanner.init(std.testing.allocator);
    const intents = try planner.planAllIntentsWithCurrentAndDomains(
        &manager,
        &.{ 1, 2, 3, 4, 5 },
        &current,
        &candidate_domains,
    );
    defer planner.freeIntents(std.testing.allocator, intents);

    try std.testing.expectEqual(@as(usize, 3), intents.len);
    for (intents) |intent| try std.testing.expect(intent.record.local_node_id <= 3);
}

test "placement planner anti-affinity rotates replica pairs across ranges" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 10, .name = "docs", .desired_replica_count = 2 });
    try manager.upsertRange(.{
        .group_id = 1001,
        .table_id = 10,
        .start_key = "doc:a",
        .end_key = "doc:g",
    });
    try manager.upsertRange(.{
        .group_id = 1002,
        .table_id = 10,
        .start_key = "doc:g",
        .end_key = "doc:n",
    });
    try manager.upsertRange(.{
        .group_id = 1003,
        .table_id = 10,
        .start_key = "doc:n",
        .end_key = "doc:z",
    });

    var planner = PlacementPlanner.init(std.testing.allocator);
    const intents = try planner.planAllIntents(&manager, &.{ 1, 2, 3 });
    defer planner.freeIntents(std.testing.allocator, intents);

    var pairs = std.AutoHashMapUnmanaged(u128, usize).empty;
    defer pairs.deinit(std.testing.allocator);
    for ([_]u64{ 1001, 1002, 1003 }) |group_id| {
        var peers = std.ArrayListUnmanaged(u64).empty;
        defer peers.deinit(std.testing.allocator);
        for (intents) |intent| {
            if (intent.record.group_id != group_id) continue;
            try peers.append(std.testing.allocator, intent.record.local_node_id);
        }
        try std.testing.expectEqual(@as(usize, 2), peers.items.len);
        const entry = try pairs.getOrPut(std.testing.allocator, pairKey(peers.items[0], peers.items[1]));
        if (!entry.found_existing) entry.value_ptr.* = 0;
        entry.value_ptr.* += 1;
    }
    try std.testing.expectEqual(@as(usize, 3), pairs.count());
}

test "placement planner prefers cross-domain peers for a range" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 11, .name = "docs", .desired_replica_count = 2 });
    try manager.upsertRange(.{
        .group_id = 1101,
        .table_id = 11,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    const candidate_domains = [_]CandidateDomain{
        .{ .node_id = 1, .role = "data", .failure_domain = "rack-a" },
        .{ .node_id = 2, .role = "data", .failure_domain = "rack-a" },
        .{ .node_id = 3, .role = "data", .failure_domain = "rack-b" },
    };

    var planner = PlacementPlanner.init(std.testing.allocator);
    const intents = try planner.planAllIntentsWithCurrentAndDomains(&manager, &.{ 1, 2, 3 }, &.{}, &candidate_domains);
    defer planner.freeIntents(std.testing.allocator, intents);

    try std.testing.expectEqual(@as(usize, 2), intents.len);
    try std.testing.expect(intents[0].record.local_node_id == 1 or intents[0].record.local_node_id == 2 or intents[1].record.local_node_id == 1 or intents[1].record.local_node_id == 2);
    try std.testing.expect(intents[0].record.local_node_id == 3 or intents[1].record.local_node_id == 3);
}

test "placement planner filters candidates by table placement role" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 12, .name = "hot_docs", .placement_role = "hot", .desired_replica_count = 2 });
    try manager.upsertRange(.{
        .group_id = 1201,
        .table_id = 12,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    const candidate_domains = [_]CandidateDomain{
        .{ .node_id = 1, .role = "hot", .failure_domain = "rack-a" },
        .{ .node_id = 2, .role = "cold", .failure_domain = "rack-b" },
        .{ .node_id = 3, .role = "hot", .failure_domain = "rack-c" },
    };

    var planner = PlacementPlanner.init(std.testing.allocator);
    const intents = try planner.planAllIntentsWithCurrentAndDomains(&manager, &.{ 1, 2, 3 }, &.{}, &candidate_domains);
    defer planner.freeIntents(std.testing.allocator, intents);

    try std.testing.expectEqual(@as(usize, 2), intents.len);
    for (intents) |intent| try std.testing.expect(intent.record.local_node_id != 2);
}

test "placement planner supports explicit serving bulk archive classes" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 13, .name = "serving_docs", .placement_role = "serving", .desired_replica_count = 2 });
    try manager.upsertRange(.{
        .group_id = 1301,
        .table_id = 13,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    const candidate_domains = [_]CandidateDomain{
        .{ .node_id = 1, .role = "serving", .failure_domain = "rack-a" },
        .{ .node_id = 2, .role = "bulk", .failure_domain = "rack-b" },
        .{ .node_id = 3, .role = "serving", .failure_domain = "rack-c" },
        .{ .node_id = 4, .role = "archive", .failure_domain = "rack-d" },
    };

    var planner = PlacementPlanner.init(std.testing.allocator);
    const intents = try planner.planAllIntentsWithCurrentAndDomains(&manager, &.{ 1, 2, 3, 4 }, &.{}, &candidate_domains);
    defer planner.freeIntents(std.testing.allocator, intents);

    try std.testing.expectEqual(@as(usize, 2), intents.len);
    for (intents) |intent| {
        try std.testing.expect(intent.record.local_node_id == 1 or intent.record.local_node_id == 3);
    }
}

test "placement planner rebalances away from overloaded current peers" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 14, .name = "docs", .desired_replica_count = 2 });
    try manager.upsertRange(.{
        .group_id = 1401,
        .table_id = 14,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    const current = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 1401, .replica_id = 1, .local_node_id = 1, .bootstrap_mode = .persisted }, .peer_node_ids = &.{ 1, 2 } },
        .{ .record = .{ .group_id = 1401, .replica_id = 2, .local_node_id = 2, .bootstrap_mode = .persisted }, .peer_node_ids = &.{ 1, 2 } },
    };
    const candidate_domains = [_]CandidateDomain{
        .{ .node_id = 1, .role = "data", .failure_domain = "rack-a", .priority = 2, .status_tag = .overloaded, .available_bytes = 950, .lease_pressure = 95, .read_load = 180, .write_load = 120, .retain_current = false },
        .{ .node_id = 2, .role = "data", .failure_domain = "rack-b", .priority = 0, .available_bytes = 850, .lease_pressure = 10, .read_load = 15, .write_load = 10 },
        .{ .node_id = 3, .role = "data", .failure_domain = "rack-c", .priority = 0, .available_bytes = 800, .lease_pressure = 12, .read_load = 18, .write_load = 10 },
    };

    var planner = PlacementPlanner.init(std.testing.allocator);
    const intents = try planner.planAllIntentsWithCurrentAndDomains(&manager, &.{ 1, 2, 3 }, &current, &candidate_domains);
    defer planner.freeIntents(std.testing.allocator, intents);

    try std.testing.expectEqual(@as(usize, 2), intents.len);
    var has_one = false;
    var has_two = false;
    var has_three = false;
    for (intents) |intent| {
        if (intent.record.local_node_id == 1) has_one = true;
        if (intent.record.local_node_id == 2) has_two = true;
        if (intent.record.local_node_id == 3) has_three = true;
    }
    try std.testing.expect(!has_one);
    try std.testing.expect(has_two);
    try std.testing.expect(has_three);
}

test "placement planner excludes draining stores from replacement selection" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 141, .name = "docs", .desired_replica_count = 1 });
    try manager.upsertRange(.{
        .group_id = 14101,
        .table_id = 141,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    const current = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 14101, .replica_id = 1, .local_node_id = 1, .bootstrap_mode = .persisted }, .store_id = 1, .peer_node_ids = &.{1}, .serving_state = .serving },
    };
    const candidate_domains = [_]CandidateDomain{
        .{ .node_id = 1, .store_id = 1, .role = "data", .failure_domain = "rack-a", .priority = 255, .status_tag = .excluded, .retain_current = false },
        .{ .node_id = 2, .store_id = 2, .role = "data", .failure_domain = "rack-b" },
        .{ .node_id = 3, .store_id = 3, .role = "data", .failure_domain = "rack-c" },
    };

    var planner = PlacementPlanner.init(std.testing.allocator);
    const intents = try planner.planAllIntentsWithCurrentAndDomains(&manager, &.{ 1, 2, 3 }, &current, &candidate_domains);
    defer planner.freeIntents(std.testing.allocator, intents);

    try std.testing.expectEqual(@as(usize, 1), intents.len);
    try std.testing.expect(intents[0].record.local_node_id == 2 or intents[0].record.local_node_id == 3);
    try std.testing.expectEqual(@as(u64, 1), intents[0].relocation_source_node_id);
    try std.testing.expectEqual(@as(u64, 1), intents[0].relocation_source_store_id);
    try std.testing.expectEqual(raft_reconciler.PlacementServingState.bootstrapping, intents[0].serving_state);
}

test "placement planner tags replacement with the dropped current peer as source" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 15, .name = "docs", .desired_replica_count = 3 });
    try manager.upsertRange(.{
        .group_id = 1501,
        .table_id = 15,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    const current = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 1501, .replica_id = 1, .local_node_id = 105, .bootstrap_mode = .persisted }, .store_id = 105, .peer_node_ids = &.{ 105, 101, 102 }, .serving_state = .serving },
        .{ .record = .{ .group_id = 1501, .replica_id = 2, .local_node_id = 101, .bootstrap_mode = .persisted }, .store_id = 101, .peer_node_ids = &.{ 105, 101, 102 }, .serving_state = .serving },
        .{ .record = .{ .group_id = 1501, .replica_id = 3, .local_node_id = 102, .bootstrap_mode = .persisted }, .store_id = 102, .peer_node_ids = &.{ 105, 101, 102 }, .serving_state = .serving },
    };
    const candidate_domains = [_]CandidateDomain{
        .{ .node_id = 101, .store_id = 101, .role = "data", .failure_domain = "rack-a", .status_tag = .excluded, .retain_current = false },
        .{ .node_id = 102, .store_id = 102, .role = "data", .failure_domain = "rack-b" },
        .{ .node_id = 103, .store_id = 103, .role = "data", .failure_domain = "rack-c" },
        .{ .node_id = 104, .store_id = 104, .role = "data", .failure_domain = "rack-d" },
        // A load rebalance request must not move this healthy survivor in the
        // same plan that replaces the excluded member.
        .{ .node_id = 105, .store_id = 105, .role = "data", .failure_domain = "rack-e", .retain_current = false },
    };

    var planner = PlacementPlanner.init(std.testing.allocator);
    const intents = try planner.planAllIntentsWithCurrentAndDomains(&manager, &.{ 101, 102, 103, 104, 105 }, &current, &candidate_domains);
    defer planner.freeIntents(std.testing.allocator, intents);

    var replacement: ?raft_reconciler.PlacementIntent = null;
    for (intents) |intent| {
        if (intent.record.local_node_id == 101) return error.DroppedPeerRetained;
        if (findCurrentIntent(&current, 1501, intent.record.local_node_id) == null) replacement = intent;
    }
    const target = replacement orelse return error.MissingReplacement;
    try std.testing.expectEqual(@as(u64, 2), target.record.replica_id);
    try std.testing.expectEqual(@as(u64, 101), target.relocation_source_node_id);
    try std.testing.expectEqual(@as(u64, 101), target.relocation_source_store_id);
    try std.testing.expectEqual(raft_reconciler.PlacementServingState.bootstrapping, target.serving_state);
    try std.testing.expectEqual(@as(u64, 1), findCurrentIntent(intents, 1501, 105).?.record.replica_id);
    try std.testing.expectEqual(@as(u64, 3), findCurrentIntent(intents, 1501, 102).?.record.replica_id);

    const changed_candidates = [_]CandidateDomain{
        .{ .node_id = 105, .store_id = 105, .role = "data", .failure_domain = "rack-e", .retain_current = false, .read_load = 999 },
        .{ .node_id = 104, .store_id = 104, .role = "data", .failure_domain = "rack-d", .available_bytes = 1 },
        .{ .node_id = 103, .store_id = 103, .role = "data", .failure_domain = "rack-c", .write_load = 999 },
        .{ .node_id = 102, .store_id = 102, .role = "data", .failure_domain = "rack-b", .available_bytes = std.math.maxInt(u64) },
        .{ .node_id = 101, .store_id = 101, .role = "data", .failure_domain = "rack-a", .status_tag = .excluded, .retain_current = false },
    };
    const retried = try planner.planAllIntentsWithCurrentAndDomains(
        &manager,
        &.{ 105, 104, 103, 102, 101 },
        &current,
        &changed_candidates,
    );
    defer planner.freeIntents(std.testing.allocator, retried);
    var retried_target: ?raft_reconciler.PlacementIntent = null;
    for (retried) |intent| {
        if (findCurrentIntent(&current, 1501, intent.record.local_node_id) == null) retried_target = intent;
    }
    try std.testing.expectEqual(target.record.local_node_id, retried_target.?.record.local_node_id);
}

test "placement planner preserves protected unconverged members during forced rebalance" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();
    try manager.upsertTable(.{ .table_id = 151, .name = "docs", .desired_replica_count = 3 });
    try manager.upsertRange(.{
        .group_id = 15101,
        .table_id = 151,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    const current = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 15101, .replica_id = 1, .local_node_id = 101 }, .peer_node_ids = &.{ 101, 102, 105 } },
        .{ .record = .{ .group_id = 15101, .replica_id = 2, .local_node_id = 102 }, .peer_node_ids = &.{ 101, 102, 105 } },
        .{ .record = .{ .group_id = 15101, .replica_id = 3, .local_node_id = 105 }, .peer_node_ids = &.{ 101, 102, 105 } },
    };
    const candidates = [_]CandidateDomain{
        .{ .node_id = 101, .role = "data", .failure_domain = "rack-a", .retain_current = false, .force_reallocate = true },
        .{ .node_id = 102, .role = "data", .failure_domain = "rack-b", .retain_current = false, .force_reallocate = true },
        .{ .node_id = 103, .role = "data", .failure_domain = "rack-c", .retain_current = false, .force_reallocate = true },
        .{ .node_id = 104, .role = "data", .failure_domain = "rack-d", .retain_current = false, .force_reallocate = true },
        .{ .node_id = 105, .role = "data", .failure_domain = "rack-e", .retain_current = false, .force_reallocate = true },
    };

    var planner = PlacementPlanner.init(std.testing.allocator);
    const intents = try planner.planAllIntentsWithConstraints(
        &manager,
        &.{ 101, 102, 103, 104, 105 },
        &current,
        &candidates,
        &.{},
        &.{15101},
    );
    defer planner.freeIntents(std.testing.allocator, intents);
    try std.testing.expectEqual(@as(usize, 3), intents.len);
    try std.testing.expect(findCurrentIntent(intents, 15101, 101) != null);
    try std.testing.expect(findCurrentIntent(intents, 15101, 102) != null);
    try std.testing.expect(findCurrentIntent(intents, 15101, 105) != null);
}

test "placement planner keeps the most advanced duplicate replacement member" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();
    try manager.upsertTable(.{ .table_id = 152, .name = "docs", .desired_replica_count = 3 });
    try manager.upsertRange(.{
        .group_id = 15201,
        .table_id = 152,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    // A prior reconciliation may leave more than one replacement carrying the
    // retired replica id. Protected planning must latch the replacement that
    // made the most progress instead of switching targets by node id.
    const current = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 15201, .replica_id = 1, .local_node_id = 101 }, .peer_node_ids = &.{ 101, 102, 103, 104, 105 }, .serving_state = .serving },
        .{ .record = .{ .group_id = 15201, .replica_id = 2, .local_node_id = 102 }, .peer_node_ids = &.{ 101, 102, 103, 104, 105 }, .serving_state = .serving },
        .{ .record = .{ .group_id = 15201, .replica_id = 3, .local_node_id = 103 }, .peer_node_ids = &.{ 101, 102, 103, 104, 105 }, .serving_state = .draining, .relocation_generation = 10 },
        .{ .record = .{ .group_id = 15201, .replica_id = 3, .local_node_id = 104 }, .peer_node_ids = &.{ 101, 102, 103, 104, 105 }, .serving_state = .serving, .relocation_generation = 11 },
        .{ .record = .{ .group_id = 15201, .replica_id = 3, .local_node_id = 105 }, .peer_node_ids = &.{ 101, 102, 103, 104, 105 }, .serving_state = .draining, .relocation_generation = 1 },
    };
    const candidates = [_]CandidateDomain{
        .{ .node_id = 101, .role = "data", .failure_domain = "", .retain_current = false },
        .{ .node_id = 102, .role = "data", .failure_domain = "", .retain_current = false },
        .{ .node_id = 103, .role = "data", .failure_domain = "", .retain_current = false },
        .{ .node_id = 104, .role = "data", .failure_domain = "", .retain_current = false },
        .{ .node_id = 105, .role = "data", .failure_domain = "", .status_tag = .excluded, .retain_current = false },
    };

    var planner = PlacementPlanner.init(std.testing.allocator);
    const intents = try planner.planAllIntentsWithConstraints(
        &manager,
        &.{ 101, 102, 103, 104, 105 },
        &current,
        &candidates,
        &.{},
        &.{15201},
    );
    defer planner.freeIntents(std.testing.allocator, intents);

    try std.testing.expectEqual(@as(usize, 3), intents.len);
    try std.testing.expect(findCurrentIntent(intents, 15201, 104) != null);
    try std.testing.expect(findCurrentIntent(intents, 15201, 103) == null);
    try std.testing.expect(findCurrentIntent(intents, 15201, 105) == null);
}

test "placement planner repairs quota-full duplicate replica ids" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();
    try manager.upsertTable(.{ .table_id = 153, .name = "docs", .desired_replica_count = 3 });
    try manager.upsertRange(.{
        .group_id = 15301,
        .table_id = 153,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    const current = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 15301, .replica_id = 1, .local_node_id = 101 }, .peer_node_ids = &.{ 101, 102, 103 }, .serving_state = .serving },
        .{ .record = .{ .group_id = 15301, .replica_id = 2, .local_node_id = 102 }, .peer_node_ids = &.{ 101, 102, 103 }, .serving_state = .planned, .relocation_generation = 10 },
        .{ .record = .{ .group_id = 15301, .replica_id = 2, .local_node_id = 103 }, .peer_node_ids = &.{ 101, 102, 103 }, .serving_state = .serving, .relocation_generation = 11 },
    };
    const candidates = [_]CandidateDomain{
        .{ .node_id = 101, .role = "data", .failure_domain = "" },
        .{ .node_id = 102, .role = "data", .failure_domain = "" },
        .{ .node_id = 103, .role = "data", .failure_domain = "" },
        .{ .node_id = 104, .role = "data", .failure_domain = "" },
    };

    var planner = PlacementPlanner.init(std.testing.allocator);
    // Three live nodes only cover two independent replicas. If a
    // reservation removes the sole spare, publishing just those two
    // peers would authorize a contraction before repair is possible.
    planner.tenant_profile = .{
        .tables = &.{},
        .placement = .{ .overrides = &.{.{ .tenant_id = "other", .consensus_groups = .dedicated, .node_ids = &.{ 104, 105, 106 } }} },
    };
    const held = try planner.planAllIntentsWithConstraints(
        &manager,
        &.{ 101, 102, 103, 104 },
        &current,
        &candidates,
        &.{},
        &.{15301},
    );
    defer planner.freeIntents(std.testing.allocator, held);
    try std.testing.expectEqual(current.len, held.len);
    for (current, held) |before, after| try std.testing.expectEqualDeep(before, after);

    // Releasing the spare permits the original repair.
    planner.tenant_profile = null;
    const intents = try planner.planAllIntentsWithConstraints(
        &manager,
        &.{ 101, 102, 103, 104 },
        &current,
        &candidates,
        &.{},
        &.{15301},
    );
    defer planner.freeIntents(std.testing.allocator, intents);

    try std.testing.expectEqual(@as(usize, 3), intents.len);
    try std.testing.expect(findCurrentIntent(intents, 15301, 101) != null);
    try std.testing.expect(findCurrentIntent(intents, 15301, 103) != null);
    try std.testing.expect(findCurrentIntent(intents, 15301, 102) == null);
    var replica_ids: [3]u64 = undefined;
    for (intents, 0..) |intent, i| replica_ids[i] = intent.record.replica_id;
    std.mem.sort(u64, &replica_ids, {}, std.sort.asc(u64));
    try std.testing.expectEqualSlices(u64, &.{ 1, 2, 3 }, &replica_ids);
}

test "placement planner repairs missing replicas with a stable target" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();
    try manager.upsertTable(.{ .table_id = 154, .name = "docs", .desired_replica_count = 3 });
    try manager.upsertRange(.{
        .group_id = 15401,
        .table_id = 154,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    const current = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 15401, .replica_id = 1, .local_node_id = 101 }, .peer_node_ids = &.{ 101, 102 }, .serving_state = .serving },
        .{ .record = .{ .group_id = 15401, .replica_id = 2, .local_node_id = 102 }, .peer_node_ids = &.{ 101, 102 }, .serving_state = .serving },
    };
    const candidates = [_]CandidateDomain{
        .{ .node_id = 101, .role = "data", .failure_domain = "rack-a" },
        .{ .node_id = 102, .role = "data", .failure_domain = "rack-b" },
        .{ .node_id = 103, .role = "data", .failure_domain = "rack-c", .available_bytes = std.math.maxInt(u64) },
        .{ .node_id = 104, .role = "data", .failure_domain = "rack-d", .read_load = 500 },
        .{ .node_id = 105, .role = "data", .failure_domain = "rack-e", .write_load = 500 },
    };

    var planner = PlacementPlanner.init(std.testing.allocator);
    const first = try planner.planAllIntentsWithCurrentAndDomains(
        &manager,
        &.{ 101, 102, 103, 104, 105 },
        &current,
        &candidates,
    );
    defer planner.freeIntents(std.testing.allocator, first);

    const changed_candidates = [_]CandidateDomain{
        .{ .node_id = 105, .role = "data", .failure_domain = "rack-e", .available_bytes = std.math.maxInt(u64) },
        .{ .node_id = 104, .role = "data", .failure_domain = "rack-d", .write_load = 700 },
        .{ .node_id = 103, .role = "data", .failure_domain = "rack-c", .read_load = 700 },
        .{ .node_id = 102, .role = "data", .failure_domain = "rack-b" },
        .{ .node_id = 101, .role = "data", .failure_domain = "rack-a" },
    };
    const retried = try planner.planAllIntentsWithCurrentAndDomains(
        &manager,
        &.{ 105, 104, 103, 102, 101 },
        &current,
        &changed_candidates,
    );
    defer planner.freeIntents(std.testing.allocator, retried);

    var first_target: ?raft_reconciler.PlacementIntent = null;
    var retried_target: ?raft_reconciler.PlacementIntent = null;
    for (first) |intent| {
        if (findCurrentIntent(&current, 15401, intent.record.local_node_id) == null) first_target = intent;
    }
    for (retried) |intent| {
        if (findCurrentIntent(&current, 15401, intent.record.local_node_id) == null) retried_target = intent;
    }
    try std.testing.expectEqual(@as(usize, 3), first.len);
    try std.testing.expectEqual(first_target.?.record.local_node_id, retried_target.?.record.local_node_id);
    try std.testing.expectEqual(@as(u64, 3), first_target.?.record.replica_id);
    try std.testing.expectEqual(raft_reconciler.PlacementServingState.bootstrapping, first_target.?.serving_state);
}

test "membership repair detects under and over replication" {
    const current = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 15501, .replica_id = 1, .local_node_id = 101 } },
        .{ .record = .{ .group_id = 15501, .replica_id = 2, .local_node_id = 102 } },
    };
    const candidates = [_]CandidateDomain{
        .{ .node_id = 101, .role = "data", .failure_domain = "zone-a" },
        .{ .node_id = 102, .role = "data", .failure_domain = "zone-b" },
        .{ .node_id = 103, .role = "data", .failure_domain = "zone-c" },
    };

    try std.testing.expect(!groupNeedsMembershipRepair(&current, 15501, 2, &.{ 101, 102, 103 }, &candidates, "data"));
    try std.testing.expect(groupNeedsMembershipRepair(&current, 15501, 3, &.{ 101, 102, 103 }, &candidates, "data"));
    try std.testing.expect(groupNeedsMembershipRepair(&current, 15501, 1, &.{ 101, 102, 103 }, &candidates, "data"));
}

test "placement planner indexes interleaved voter sets without reordering a group" {
    const a = std.testing.allocator;
    const count = 4096;
    const records = try a.alloc(raft_reconciler.PlacementIntent, count * 3);
    defer a.free(records);
    for (records, 0..) |*item, i| {
        const n = i / count + 1;
        item.* = .{ .record = .{ .group_id = i % count + 1, .replica_id = n, .local_node_id = n, .bootstrap_mode = .persisted } };
    }
    var grouped = try IntentGroups.init(a, records);
    defer grouped.deinit(a);
    try std.testing.expectEqual(0, grouped.get(count + 1).len);
    for (1..count + 1) |g| {
        const voters = grouped.get(g);
        try std.testing.expectEqual(3, voters.len);
        for (voters, 1..) |voter, n| {
            try std.testing.expectEqual(g, voter.record.group_id);
            try std.testing.expectEqual(n, voter.record.replica_id);
        }
    }
    var borrowed = try IntentGroups.init(a, grouped.source);
    defer borrowed.deinit(a);
    try std.testing.expect(borrowed.owned == null);
    try std.testing.expect(borrowed.get(count).ptr == grouped.get(count).ptr);
}

test "placement planner borrows the catalog and resolves overlapping private owners once" {
    // Schema payloads are unrelated to voter selection. Even one large
    // descriptor must not consume the planner's whole scratch budget.
    const schema = try std.testing.allocator.alloc(u8, 128 << 10);
    defer std.testing.allocator.free(schema);
    @memset(schema, ' ');
    @memcpy(schema[0..2], "{}");
    var scratch: [32 << 10]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&scratch);
    const a = fixed.allocator();
    var planner = PlacementPlanner.init(a);
    planner.tenant_profile = .{
        .tables = &.{.{ .table_id = 7, .tenant_keys = true, .policy_generation = 2, .catalog_epoch = 10 }},
        .placement = .{ .overrides = &.{.{ .tenant_id = "a", .consensus_groups = .dedicated, .node_ids = &.{ 3, 4 } }} },
    };
    const intents = blk: {
        var manager = table_manager.TableManager.init(std.testing.allocator);
        defer manager.deinit();
        try manager.upsertTable(.{ .table_id = 7, .name = "docs", .desired_replica_count = 2, .schema_json = schema });
        try manager.upsertRange(.{ .group_id = 701, .table_id = 7, .start_key = "t/YQ/", .end_key = "t/YQ0" });
        const auxiliary = [_]table_manager.TableRecord{
            .{ .table_id = 7, .name = "old", .desired_replica_count = 1 },
            .{ .table_id = 8, .name = "private", .desired_replica_count = 1, .schema_json = schema },
            .{ .table_id = 8, .name = "duplicate", .desired_replica_count = 2 },
        };
        const extra = [_]table_manager.RangeRecord{
            .{ .group_id = 701, .table_id = 8, .start_key = "" },
            .{ .group_id = 801, .table_id = 8, .start_key = "" },
        };
        break :blk try planner.planAllIntentsWithPrivate(&manager, &.{ 1, 2, 3, 4 }, &.{}, &.{}, &extra, &.{}, &auxiliary, &extra);
    };
    defer planner.freeIntents(a, intents);
    try std.testing.expectEqual(3, intents.len);
    for (intents, 0..) |intent, i| {
        try std.testing.expectEqual(@as(u64, if (i < 2) 701 else 801), intent.record.group_id);
        for (intent.peer_node_ids) |peer| try std.testing.expectEqual(i < 2, peer >= 3);
    }
}

test "placement planner reserves tenant pools and never silently reduces replication" {
    const a = std.testing.allocator;
    var manager = table_manager.TableManager.init(a);
    defer manager.deinit();
    try manager.upsertTable(.{ .table_id = 7, .name = "docs", .desired_replica_count = 2 });
    try manager.upsertRange(.{ .group_id = 701, .table_id = 7, .start_key = "t/YQ/", .end_key = "t/YQ0" });
    try manager.upsertRange(.{ .group_id = 702, .table_id = 7, .start_key = "t/YQ0", .end_key = "z" });
    var planner = PlacementPlanner.init(a);
    planner.tenant_profile = .{
        .tables = &.{.{ .table_id = 7, .tenant_keys = true, .policy_generation = 2, .catalog_epoch = 10 }},
        .placement = .{ .overrides = &.{.{ .tenant_id = "a", .consensus_groups = .dedicated, .node_ids = &.{ 3, 4 } }} },
    };
    const intents = try planner.planAllIntents(&manager, &.{ 1, 2, 3, 4 });
    defer planner.freeIntents(a, intents);
    try std.testing.expectEqual(4, intents.len);
    for (intents) |item| try std.testing.expectEqual(item.record.group_id == 701, item.record.local_node_id >= 3);
    const pending = try planner.planAllIntentsWithCurrent(&manager, &.{ 1, 2, 3 }, intents);
    defer planner.freeIntents(a, pending);
    try std.testing.expectEqual(4, pending.len);
    // Deferring a move retains owned learner state even after the
    // reconciler releases its current projection.
    var transitioning = intents[0];
    transitioning.record.group_id = 701;
    var learners = [_]u64{9};
    transitioning.learner_node_ids = &learners;
    const held = try planner.planAllIntentsWithCurrent(&manager, &.{ 1, 2, 3 }, &.{transitioning});
    defer planner.freeIntents(a, held);
    learners[0] = 10;
    for (held) |item| {
        if (item.record.group_id != 701) continue;
        try std.testing.expectEqualSlices(u64, &.{9}, item.learner_node_ids);
        break;
    } else return error.MissingHeldIntent;
    // Two eligible peers outside the pool and one failed peer. The
    // first change must repair the failed replica, even if only one
    // destination is available. Moving a healthy peer would lose quorum.
    try manager.upsertTable(.{ .table_id = 7, .name = "docs", .desired_replica_count = 3 });
    const previous = [_]u64{ 1, 2, 5 };
    var current: [3]raft_reconciler.PlacementIntent = undefined;
    for (&current, previous, 0..) |*item, node, i| {
        item.* = .{
            .record = .{ .group_id = 701, .replica_id = i + 1, .local_node_id = node, .bootstrap_mode = .persisted },
            .store_id = node,
            .peer_node_ids = &previous,
            .serving_state = .serving,
        };
    }
    const repair = try planner.planAllIntentsWithCurrent(&manager, &.{ 1, 2, 3 }, &current);
    defer planner.freeIntents(a, repair);
    try std.testing.expectEqual(3, repair.len);
    for (repair) |item| {
        try std.testing.expectEqual(701, item.record.group_id);
        try std.testing.expect(containsNode(item.peer_node_ids, 1) and containsNode(item.peer_node_ids, 2) and containsNode(item.peer_node_ids, 3));
    }

    // A separately published physical partition owns the entire keyspace,
    // including both unbounded edges and the native engine's auxiliary data.
    try manager.upsertTable(.{ .table_id = 9, .name = "dedicated", .desired_replica_count = 2 });
    try manager.upsertRange(.{ .group_id = 901, .table_id = 9, .start_key = "" });
    planner.tenant_profile.?.tables = &.{.{
        .table_id = 9,
        .partition = .{ .tenant_id = "a", .name = "dedicated", .mode = .dedicated },
    }};
    const isolated = try planner.planAllIntents(&manager, &.{ 1, 2, 3, 4, 5 });
    defer planner.freeIntents(a, isolated);
    var replicas: usize = 0;
    for (isolated) |item| {
        const own = item.record.group_id == 901;
        if (own) replicas += 1;
        try std.testing.expectEqual(own, item.record.local_node_id == 3 or item.record.local_node_id == 4);
    }
    try std.testing.expectEqual(2, replicas);
}
