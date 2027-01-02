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
const RestoreReadiness = @import("restore_readiness.zig");
const group_ids = @import("antfly_local_sources").common_group_ids;
const initial_placement = @import("initial_placement.zig");
const placement_planner = @import("placement_planner.zig");
const raft_reconciler = @import("../raft/reconciler.zig");
const table_manager = @import("table_manager.zig");
const platform_clock = @import("antfly_platform").clock;
const platform_time = @import("antfly_platform").time;
const reallocation_request = @import("reallocation_request.zig");
const transition_controller = @import("transition_controller.zig");
const transition_state = @import("transition_state.zig");

pub const doc_identity_transition_rollback_reason = "doc_identity_namespace_mismatch";
const doc_identity_merge_rollback_reason = doc_identity_transition_rollback_reason;

pub const SplitRuntimeObservation = struct {
    transition_id: u64,
    observation: transition_state.SplitObservation,
};

pub const MergeRuntimeObservation = struct {
    transition_id: u64,
    observation: transition_state.MergeObservation,
};

test "native restore publication waits for every target store capability" {
    const range: table_manager.RangeRecord = .{
        .group_id = 77,
        .table_id = 7,
        .start_key = "",
        .restore_native_manifest_size_bytes = 128,
        .restore_native_manifest_sha256 = "manifest-sha256",
    };
    const placements = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 77, .replica_id = 1, .local_node_id = 11 }, .store_id = 101 },
        .{ .record = .{ .group_id = 77, .replica_id = 2, .local_node_id = 12 }, .store_id = 102 },
    };
    var stores = [_]table_manager.StoreRecord{
        .{ .store_id = 101, .node_id = 11, .native_generation_restore_version = table_manager.native_generation_restore_protocol_version },
        .{ .store_id = 102, .node_id = 12, .native_generation_restore_version = 1 },
    };

    // Historical plans continue to work with v1 readers during rolling upgrades.
    var legacy = try NativeRestoreCapabilityIndex.init(std.testing.allocator, &stores, &.{range}, &placements, &.{});
    defer legacy.deinit();
    try std.testing.expect(legacy.rangeTargetsCapable(range));
    try std.testing.expect(legacy.placementTargetCapable(placements[1]));

    var capabilities = try NativeRestoreCapabilityIndex.init(std.testing.allocator, &stores, &.{range}, &placements, &.{77});
    defer capabilities.deinit();
    try std.testing.expect(!capabilities.rangeTargetsCapable(range));
    try std.testing.expect(!capabilities.placementTargetCapable(placements[1]));
    capabilities.deinit();
    stores[1].native_generation_restore_version = table_manager.native_generation_restore_protocol_version;
    capabilities = try NativeRestoreCapabilityIndex.init(std.testing.allocator, &stores, &.{range}, &placements, &.{77});
    try std.testing.expect(capabilities.rangeTargetsCapable(range));
    try std.testing.expect(capabilities.placementTargetCapable(placements[1]));
}

pub const MedianKeyLookup = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        fetch_median_key: *const fn (ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64) anyerror!?[]u8,
    };

    pub fn fetchMedianKey(self: MedianKeyLookup, alloc: std.mem.Allocator, group_id: u64) !?[]u8 {
        return try self.vtable.fetch_median_key(self.ptr, alloc, group_id);
    }
};

/// Consult the same owner fence used by proposal admission. Only probe a
/// candidate once it qualifies, before consuming a transition slot. Apply
/// still validates the committed cut independently of this planning hint.
pub const TopologyGuard = struct {
    ptr: *anyopaque,
    group: u64,
    check: *const fn (*anyopaque, u64, u64) anyerror!void,

    pub fn init(store: anytype, group: u64) TopologyGuard {
        const StorePtr = @TypeOf(store);
        return .{ .ptr = store, .group = group, .check = struct {
            fn check(ptr: *anyopaque, g: u64, table: u64) !void {
                const source: StorePtr = @ptrCast(@alignCast(ptr));
                try source.requirePolicyTopologyMutationAllowed(g, table);
            }
        }.check };
    }

    fn allows(self: TopologyGuard, table: u64) !bool {
        self.check(self.ptr, self.group, table) catch |err| switch (err) {
            error.RowPolicyUnsupported, error.TableTransitionActive => return false,
            else => return err,
        };
        return true;
    }
};

/// Resolve the current QuePaxa roster before reserving a transition slot.
/// Explicit boundaries need the same admission as median-based splits.
pub const QuePaxaGuard = struct {
    ptr: *anyopaque,
    can_merge: *const fn (*anyopaque, []const raft_reconciler.PlacementIntent) anyerror!bool,
    split_key: *const fn (*anyopaque, std.mem.Allocator, []const raft_reconciler.PlacementIntent, ?[]const u8) anyerror!?[]u8,

    const Roster = [initial_placement.max_hosted_voters]raft_reconciler.PlacementIntent;

    fn members(evidence: *const StoreEvidenceIndex, group: u64, storage: *Roster) ?[]const raft_reconciler.PlacementIntent {
        const topology = evidence.placement_topology_by_group.getPtr(group) orelse return null;
        if (!initial_placement.supportsHostedVoterCount(topology.member_count)) return null;
        const intents = storage[0..topology.member_count];
        for (topology.quepaxa_nodes[0..intents.len], intents) |node, *intent|
            intent.* = evidence.placementForMember(group, node) orelse return null;
        return intents;
    }

    fn canMerge(self: QuePaxaGuard, evidence: *const StoreEvidenceIndex, group: u64) !bool {
        var storage: Roster = undefined;
        const intents = members(evidence, group, &storage) orelse return false;
        return self.can_merge(self.ptr, intents);
    }
};

pub const CurrentMetadataState = struct {
    topology_guard: ?TopologyGuard = null,
    quepaxa_guard: ?QuePaxaGuard = null,
    placement_intents: []const raft_reconciler.PlacementIntent = &.{},
    /// Durable per-placement generations, including keys whose current intent
    /// is absent. This is control-loop-only CAS state and is never serialized
    /// in the public admin snapshot.
    placement_version_fences: []const PlacementVersionFence = &.{},
    tables: []const table_manager.TableRecord = &.{},
    ranges: []const table_manager.RangeRecord = &.{},
    /// Plan-bound hidden initial child groups from the private provisioning
    /// projection. Never upsert these tables/ranges into the public catalog.
    initial_fk_owner_group_ids: []const u64 = &.{},
    admission_reader_group_ids: []const u64 = &.{},
    nodes: []const table_manager.NodeRecord = &.{},
    stores: []const table_manager.StoreRecord = &.{},
    merged_group_statuses: []const MergedGroupStatus = &.{},
    restore_progresses: []const table_manager.RestoreProgressRecord = &.{},
    reallocation_request: ?reallocation_request.ReallocationRequestRecord = null,
    schema_progresses: []const table_manager.SchemaProgressRecord = &.{},
    split_transitions: []const transition_state.SplitTransitionRecord = &.{},
    merge_transitions: []const transition_state.MergeTransitionRecord = &.{},
    split_observations: []const SplitRuntimeObservation = &.{},
    merge_observations: []const MergeRuntimeObservation = &.{},
};

pub const MergedGroupStatus = struct {
    group_id: u64,
    doc_count: u64 = 0,
    disk_bytes: u64 = 0,
    disk_bytes_known: bool = false,
    empty: bool = true,
    created_at_millis: u64 = 0,
    updated_at_millis: u64 = 0,
    leader_known: bool = false,
    leader_store_id: u64 = 0,
    voter_count_known: bool = false,
    voter_count: u16 = 0,
    voter_set_known: bool = false,
    voter_set_fingerprint: table_manager.VoterSetFingerprint = @as([table_manager.voter_set_fingerprint_len]u8, @splat(0)),
    healthy_voter_reports: u16 = 0,
    joint_consensus: bool = false,
    readiness_from_leader: bool = false,
    transition_pending: bool = false,
    replay_required: bool = false,
    replay_caught_up: bool = false,
    cutover_ready: bool = false,
    reads_ready_after_cutover: bool = false,
    doc_identity_reassignment_active: bool = false,
    restore_pending: bool = false,
    doc_identity_lifecycle: []const u8 = doc_identity_lifecycle_unknown,
    doc_identity: table_manager.RuntimeDocIdentityStatusReport = .{},
    doc_identity_namespace_conflict: bool = false,
};

pub const doc_identity_lifecycle_unknown = "unknown";
pub const doc_identity_lifecycle_preserving = "preserving";
pub const doc_identity_lifecycle_reassigning = "reassigning";
pub const doc_identity_lifecycle_rebuild_required = "rebuild_required";
pub const doc_identity_lifecycle_ready = "ready";

pub const PlannedSplitStep = struct {
    record: transition_state.SplitTransitionRecord,
    execution: transition_controller.SplitExecutionState,
};

pub const PlannedMergeStep = struct {
    record: transition_state.MergeTransitionRecord,
    execution: transition_controller.MergeExecutionState,
};

pub const PlacementRemoval = struct {
    group_id: u64,
    local_node_id: u64,
    expected_metadata_version: u64,
};

pub const PlacementUpsertPrecondition = struct {
    expected_metadata_version: ?u64,
    expected_version_fence: u64,
    expected_target_drain_requested: bool,
};

pub const PlacementVersionFence = struct {
    group_id: u64,
    local_node_id: u64,
    version: u64,
};

/// Borrow a single current catalog snapshot for the lifetime of a plan.
/// Desired records already have indexes in TableManager. Index current
/// records once too, so an unchanged round does not scan the whole shared
/// catalog for every table, range and placement.
fn RecordIndex(comptime Record: type, comptime key: []const u8) type {
    return struct {
        records: []const Record,
        positions: std.AutoHashMapUnmanaged(u64, u32) = .empty,

        fn init(alloc: std.mem.Allocator, records: []const Record) !@This() {
            var result: @This() = .{ .records = records };
            try result.positions.ensureTotalCapacity(alloc, @intCast(records.len));
            for (records, 0..) |*record, i| {
                const entry = result.positions.getOrPutAssumeCapacity(@field(record.*, key));
                // Keep the first match, as in the snapshot's linear lookup.
                if (!entry.found_existing) entry.value_ptr.* = @intCast(i);
            }
            return result;
        }

        fn get(self: *const @This(), id: u64) ?Record {
            return self.records[self.positions.get(id) orelse return null];
        }

        fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
            self.positions.deinit(alloc);
        }
    };
}

const PlacementVersionFenceKey = struct {
    group_id: u64,
    local_node_id: u64,
};

const PlacementVersionFenceIndex = struct {
    by_placement: std.AutoHashMapUnmanaged(PlacementVersionFenceKey, u64) = .empty,

    fn init(alloc: std.mem.Allocator, fences: []const PlacementVersionFence) !@This() {
        var index: @This() = .{};
        errdefer index.deinit(alloc);
        try index.by_placement.ensureTotalCapacity(alloc, @intCast(fences.len));
        for (fences) |fence| {
            index.by_placement.putAssumeCapacity(.{
                .group_id = fence.group_id,
                .local_node_id = fence.local_node_id,
            }, fence.version);
        }
        return index;
    }

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        self.by_placement.deinit(alloc);
    }

    pub fn version(
        self: *const @This(),
        group_id: u64,
        local_node_id: u64,
        existing: ?raft_reconciler.PlacementIntent,
    ) u64 {
        return self.by_placement.get(.{
            .group_id = group_id,
            .local_node_id = local_node_id,
        }) orelse if (existing) |intent| intent.record.metadata_version else 0;
    }
};

fn placementVersionFence(
    index: *const PlacementVersionFenceIndex,
    group_id: u64,
    local_node_id: u64,
    existing: ?raft_reconciler.PlacementIntent,
) u64 {
    return index.version(group_id, local_node_id, existing);
}

pub const SplitAdmission = struct {
    expected_source_epoch: u64,
    record: transition_state.SplitTransitionRecord,
};

pub const PlacementChangeKind = enum {
    stable,
    repair_required,
    rebalance,
};

pub const ReconciliationPlan = struct {
    placement_upserts: []raft_reconciler.PlacementIntent,
    placement_upsert_preconditions: []PlacementUpsertPrecondition,
    table_upserts: []table_manager.TableRecord,
    range_upserts: []table_manager.RangeRecord,
    split_admissions: []SplitAdmission,
    split_upserts: []transition_state.SplitTransitionRecord,
    merge_upserts: []transition_state.MergeTransitionRecord,
    placement_removals: []PlacementRemoval,
    table_removals: []u64,
    range_removals: []u64,
    split_removals: []u64,
    merge_removals: []u64,
    split_steps: []PlannedSplitStep,
    merge_steps: []PlannedMergeStep,
    repair_placement_groups: usize = 0,
    rebalance_placement_groups: usize = 0,
    forced_reallocation: bool = false,
    /// Placement may be reconciled by a separate membership driver. It must
    /// also finish this request's range scan before clearing the intent.
    range_reallocation_complete: bool = false,
    clear_reallocation_request: ?u128 = null,

    pub fn empty() ReconciliationPlan {
        return .{
            .placement_upserts = &.{},
            .placement_upsert_preconditions = &.{},
            .table_upserts = &.{},
            .range_upserts = &.{},
            .split_admissions = &.{},
            .split_upserts = &.{},
            .merge_upserts = &.{},
            .placement_removals = &.{},
            .table_removals = &.{},
            .range_removals = &.{},
            .split_removals = &.{},
            .merge_removals = &.{},
            .split_steps = &.{},
            .merge_steps = &.{},
            .repair_placement_groups = 0,
            .rebalance_placement_groups = 0,
            .forced_reallocation = false,
            .clear_reallocation_request = null,
        };
    }

    pub fn deinit(self: *ReconciliationPlan, alloc: std.mem.Allocator) void {
        for (self.placement_upserts) |intent| raft_reconciler.freeIntentOwned(alloc, intent);
        alloc.free(self.placement_upserts);
        alloc.free(self.placement_upsert_preconditions);
        for (self.table_upserts) |record| table_manager.freeTable(alloc, record);
        alloc.free(self.table_upserts);
        for (self.range_upserts) |record| table_manager.freeRange(alloc, record);
        alloc.free(self.range_upserts);
        for (self.split_admissions) |admission| table_manager.freeSplitTransitionRecord(alloc, admission.record);
        alloc.free(self.split_admissions);
        for (self.split_upserts) |record| table_manager.freeSplitTransitionRecord(alloc, record);
        alloc.free(self.split_upserts);
        for (self.merge_upserts) |record| table_manager.freeMergeTransitionRecord(alloc, record);
        alloc.free(self.merge_upserts);
        alloc.free(self.placement_removals);
        alloc.free(self.table_removals);
        alloc.free(self.range_removals);
        alloc.free(self.split_removals);
        alloc.free(self.merge_removals);
        for (self.split_steps) |step| table_manager.freeSplitTransitionRecord(alloc, step.record);
        alloc.free(self.split_steps);
        for (self.merge_steps) |step| table_manager.freeMergeTransitionRecord(alloc, step.record);
        alloc.free(self.merge_steps);
        self.* = undefined;
    }
};

pub const Reconciler = struct {
    alloc: std.mem.Allocator,
    config: Config,
    shard_cooldowns: std.AutoHashMapUnmanaged(u64, u64) = .empty,
    completed_split_attempts: std.AutoHashMapUnmanaged(u64, u64) = .empty,

    pub const Config = struct {
        max_shard_size_bytes: u64 = 0,
        min_shard_size_bytes: u64 = 0,
        min_shards_per_table: u32 = 1,
        max_shards_per_table: u32 = 0,
        disable_shard_alloc: bool = false,
        auto_range_transition_per_table_limit: u32 = 1,
        auto_range_transition_cluster_limit: u32 = 1,
        stats_stale_after_millis: u64 = 60 * std.time.ms_per_s,
        stats_clock_skew_millis: u64 = 30 * std.time.ms_per_s,
        shard_cooldown_millis: u64 = 60 * std.time.ms_per_s,
        min_shard_merge_age_millis: u64 = 5 * 60 * std.time.ms_per_s,
        median_key_lookup: ?MedianKeyLookup = null,
        tenant_isolation: ?@import("antfly_local_sources").common_config.TenantProfile = null,
        automatic_transition_backend: enum { raft, quepaxa } = .raft,
        allow_automatic_merges: bool = true,
        clock: platform_clock.Clock = platform_clock.Clock.real(),
        /// Cooldowns use elapsed time independently of wall-clock corrections.
        /// Borrow the deployment clock when running on an injected runtime.
        monotonic_clock: ?platform_clock.Clock = null,

        /// Skip the admin snapshot and evidence scan for deployments
        /// configured only for request budgets or posting preferences.
        pub fn hasRangeWork(self: Config) bool {
            if (self.max_shard_size_bytes != 0) return true;
            const profile = self.tenant_isolation orelse return false;
            for (profile.placement.overrides) |rule| if (rule.consensus_groups == .dedicated) return true;
            return false;
        }
    };

    pub fn init(alloc: std.mem.Allocator) Reconciler {
        return initWithConfig(alloc, .{});
    }

    pub fn initWithConfig(alloc: std.mem.Allocator, config: Config) Reconciler {
        return .{
            .alloc = alloc,
            .config = config,
        };
    }

    pub fn setClock(self: *Reconciler, clock: platform_clock.Clock) void {
        self.config.clock = clock;
    }

    pub fn deinit(self: *Reconciler) void {
        self.shard_cooldowns.deinit(self.alloc);
        self.completed_split_attempts.deinit(self.alloc);
        self.* = undefined;
    }

    pub fn setMedianKeyLookup(self: *Reconciler, lookup: ?MedianKeyLookup) void {
        self.config.median_key_lookup = lookup;
    }

    pub fn computePlan(
        self: *Reconciler,
        manager: *table_manager.TableManager,
        placement_candidate_node_ids: []const u64,
        placement_candidate_info: []const @import("state.zig").CandidatePlacementInfo,
        current: CurrentMetadataState,
    ) !ReconciliationPlan {
        const now_monotonic_ms = if (self.config.monotonic_clock) |clock| clock.nowRealtimeMs() else monotonicMillis();
        const now_realtime_ms = self.config.clock.nowRealtimeMs();
        self.cleanupExpiredShardCooldowns(now_monotonic_ms);
        try self.recordCompletedTransitionCooldowns(current, now_monotonic_ms);
        var planner = placement_planner.PlacementPlanner.init(self.alloc);
        planner.tenant_profile = self.config.tenant_isolation;
        const desired_tables = try manager.listTables(self.alloc);
        defer manager.freeTables(self.alloc, desired_tables);
        var evidence = try StoreEvidenceIndex.init(self.alloc, current);
        defer evidence.deinit();
        var placement_version_fences = try PlacementVersionFenceIndex.init(
            self.alloc,
            current.placement_version_fences,
        );
        defer placement_version_fences.deinit(self.alloc);
        const automatic_shard_planning_conclusive = try self.syncAutomaticShardIntents(
            manager,
            current,
            &evidence,
            now_monotonic_ms,
            now_realtime_ms,
        );
        const desired_ranges = try manager.listRanges(self.alloc);
        defer manager.freeRanges(self.alloc, desired_ranges);
        var current_tables = try RecordIndex(table_manager.TableRecord, "table_id").init(self.alloc, current.tables);
        defer current_tables.deinit(self.alloc);
        var current_ranges = try RecordIndex(table_manager.RangeRecord, "group_id").init(self.alloc, current.ranges);
        defer current_ranges.deinit(self.alloc);
        var private_initial_group_ids: std.AutoHashMapUnmanaged(u64, void) = .empty;
        defer private_initial_group_ids.deinit(self.alloc);
        for (current.initial_fk_owner_group_ids) |group_id| {
            if (group_id == 0 or private_initial_group_ids.contains(group_id)) return error.InvalidGenerationPublication;
            try private_initial_group_ids.put(self.alloc, group_id, {});
        }
        var private_initial_table_ids: std.AutoHashMapUnmanaged(u64, void) = .empty;
        defer private_initial_table_ids.deinit(self.alloc);
        var private_initial_tables: std.ArrayListUnmanaged(table_manager.TableRecord) = .empty;
        defer private_initial_tables.deinit(self.alloc);
        var private_initial_ranges: std.ArrayListUnmanaged(table_manager.RangeRecord) = .empty;
        defer private_initial_ranges.deinit(self.alloc);
        var observed_private_groups: usize = 0;
        for (current.ranges) |range| {
            if (!private_initial_group_ids.contains(range.group_id)) continue;
            observed_private_groups += 1;
            if (manager.ranges.contains(range.group_id)) continue;
            const table = current_tables.get(range.table_id) orelse return error.InvalidGenerationPublication;
            try private_initial_ranges.append(self.alloc, range);
            if (!manager.tables.contains(table.table_id) and
                !private_initial_table_ids.contains(table.table_id))
            {
                try private_initial_tables.append(self.alloc, table);
                try private_initial_table_ids.put(self.alloc, table.table_id, {});
            }
        }
        if (observed_private_groups != current.initial_fk_owner_group_ids.len) return error.InvalidGenerationPublication;
        const desired_splits = try manager.listDesiredSplitTransitions(self.alloc);
        defer manager.freeSplitTransitions(self.alloc, desired_splits);
        const desired_merges = try manager.listDesiredMergeTransitions(self.alloc);
        defer manager.freeMergeTransitions(self.alloc, desired_merges);
        // Keep deferred intents in the epoch and reallocation checks. Only
        // the ready prefix may provision a destination or enter the batch.
        // An existing split must still be able to finish or roll back.
        var ready_count: usize = 0;
        for (desired_splits, 0..) |*record, i| {
            if (findSplitRecord(current.split_transitions, record.transition_id) == null) {
                const id = record.table_contract.table_id;
                if (current_tables.get(id) orelse manager.tables.get(id)) |table| {
                    if (table.awaitingStatementTimeline()) continue;
                }
                @import("relational_topology_admission.zig").prepare(self.alloc, &record.table_contract, current.stores) catch |err| switch (err) {
                    error.RelationalTopologyProtocolUpgradeRequired, error.RelationalTopologyMigrationUnsupported => record.table_contract.integrity_protocol = .none,
                    else => return err,
                };
            }
            if (i != ready_count) std.mem.swap(transition_state.SplitTransitionRecord, record, &desired_splits[ready_count]);
            ready_count += 1;
        }
        const ready_splits = desired_splits[0..ready_count];
        for (desired_merges) |*record| {
            if (findMergeRecord(current.merge_transitions, record.transition_id) == null) {
                @import("relational_topology_admission.zig").prepare(self.alloc, &record.table_contract, current.stores) catch |err| switch (err) {
                    error.RelationalTopologyProtocolUpgradeRequired, error.RelationalTopologyMigrationUnsupported => record.table_contract.integrity_protocol = .none,
                    else => return err,
                };
            }
        }
        const split_provisioning_ranges = try allocSplitProvisioningRanges(self.alloc, desired_ranges, ready_splits);
        defer self.alloc.free(split_provisioning_ranges);

        // A forced rebalance and a range transition both change Raft
        // membership. Planning them together can expand the source voter set
        // while the transition driver is trying to prepare that same leader.
        // Serialize forced placement movement behind split/merge work. Health-
        // driven exclusion still flows through candidate.retain_current and
        // therefore remains able to repair failed or draining stores.
        const force_placement_reallocation = current.reallocation_request != null and
            desired_splits.len == 0 and
            desired_merges.len == 0 and
            current.split_transitions.len == 0 and
            current.merge_transitions.len == 0;
        const candidate_domains = try self.alloc.alloc(placement_planner.CandidateDomain, placement_candidate_info.len);
        defer self.alloc.free(candidate_domains);
        for (placement_candidate_info, candidate_domains) |candidate, *domain|
            domain.* = candidate.placementDomain(force_placement_reallocation);
        const protected_placement_groups = try allocUnconvergedPlacementGroups(
            self.alloc,
            current,
            ready_splits,
            desired_merges,
            &evidence,
        );
        defer self.alloc.free(protected_placement_groups);
        var current_groups = try placement_planner.IntentGroups.init(self.alloc, if (placement_candidate_node_ids.len == 0) &.{} else current.placement_intents);
        defer current_groups.deinit(self.alloc);
        var deferred_groups = placement_planner.DeferredGroups.empty;
        defer deferred_groups.deinit(self.alloc);
        const desired_placements = if (placement_candidate_node_ids.len > 0)
            try planner.planGroupedIntents(
                manager,
                placement_candidate_node_ids,
                &current_groups,
                candidate_domains,
                split_provisioning_ranges,
                protected_placement_groups,
                private_initial_tables.items,
                private_initial_ranges.items,
                &deferred_groups,
            )
        else
            try self.alloc.alloc(raft_reconciler.PlacementIntent, 0);
        defer planner.freeIntents(self.alloc, desired_placements);
        var native_restore_capabilities = try NativeRestoreCapabilityIndex.init(
            self.alloc,
            current.stores,
            desired_ranges,
            desired_placements,
            current.admission_reader_group_ids,
        );
        defer native_restore_capabilities.deinit();
        var membership_index = try MembershipTransitionIndex.init(self.alloc, current, desired_placements, &evidence);
        defer membership_index.deinit();
        var active_transition_contracts = try ActiveTransitionContractIndex.init(
            self.alloc,
            current,
        );
        defer active_transition_contracts.deinit();
        try active_transition_contracts.fenceAdjacentRangeMutations(
            current.ranges,
        );
        try active_transition_contracts.fenceAdjacentRangeMutations(
            desired_ranges,
        );
        var table_upserts = std.ArrayListUnmanaged(table_manager.TableRecord).empty;
        var placement_upserts = std.ArrayListUnmanaged(raft_reconciler.PlacementIntent).empty;
        var placement_upsert_preconditions = std.ArrayListUnmanaged(PlacementUpsertPrecondition).empty;
        errdefer {
            for (placement_upserts.items) |intent| raft_reconciler.freeIntentOwned(self.alloc, intent);
            placement_upserts.deinit(self.alloc);
        }
        errdefer placement_upsert_preconditions.deinit(self.alloc);
        errdefer {
            for (table_upserts.items) |record| table_manager.freeTable(self.alloc, record);
            table_upserts.deinit(self.alloc);
        }
        var range_upserts = std.ArrayListUnmanaged(table_manager.RangeRecord).empty;
        errdefer {
            for (range_upserts.items) |record| table_manager.freeRange(self.alloc, record);
            range_upserts.deinit(self.alloc);
        }
        var split_upserts = std.ArrayListUnmanaged(transition_state.SplitTransitionRecord).empty;
        errdefer {
            for (split_upserts.items) |record| table_manager.freeSplitTransitionRecord(self.alloc, record);
            split_upserts.deinit(self.alloc);
        }
        var split_admissions = std.ArrayListUnmanaged(SplitAdmission).empty;
        errdefer {
            for (split_admissions.items) |admission| table_manager.freeSplitTransitionRecord(self.alloc, admission.record);
            split_admissions.deinit(self.alloc);
        }
        var merge_upserts = std.ArrayListUnmanaged(transition_state.MergeTransitionRecord).empty;
        errdefer {
            for (merge_upserts.items) |record| table_manager.freeMergeTransitionRecord(self.alloc, record);
            merge_upserts.deinit(self.alloc);
        }
        var table_removals = std.ArrayListUnmanaged(u64).empty;
        var placement_removals = std.ArrayListUnmanaged(PlacementRemoval).empty;
        errdefer placement_removals.deinit(self.alloc);
        errdefer table_removals.deinit(self.alloc);
        var range_removals = std.ArrayListUnmanaged(u64).empty;
        errdefer range_removals.deinit(self.alloc);
        var split_removals = std.ArrayListUnmanaged(u64).empty;
        errdefer split_removals.deinit(self.alloc);
        var merge_removals = std.ArrayListUnmanaged(u64).empty;
        errdefer merge_removals.deinit(self.alloc);
        var split_steps = std.ArrayListUnmanaged(PlannedSplitStep).empty;
        errdefer {
            for (split_steps.items) |step| table_manager.freeSplitTransitionRecord(self.alloc, step.record);
            split_steps.deinit(self.alloc);
        }
        var merge_steps = std.ArrayListUnmanaged(PlannedMergeStep).empty;
        errdefer {
            for (merge_steps.items) |step| table_manager.freeMergeTransitionRecord(self.alloc, step.record);
            merge_steps.deinit(self.alloc);
        }

        var restores = try RestoreReadiness.init(self.alloc, desired_tables, desired_ranges);
        defer restores.deinit();
        try restores.indexProgress(current.restore_progresses);
        for (desired_placements) |desired| {
            {
                if (active_transition_contracts.pinsPlacement(desired.record.group_id, current_ranges.get(desired.record.group_id))) continue;
                if (!native_restore_capabilities.placementTargetCapable(desired)) continue;
                if (membership_index.deferDesiredPlacement(desired.record.group_id, desired.record.local_node_id)) continue;
                const contracting = membership_index.contracting(desired.record.group_id);
                const latched_peers = membership_index.latchedFinalPeers(desired.record.group_id);
                const transition_peers = if (contracting or latched_peers != null)
                    null
                else if (!membership_index.needsExpansion(desired.record.group_id))
                    null
                else
                    try allocExpandedTransitionPeerNodeIds(self.alloc, current_groups.get(desired.record.group_id), desired);
                defer if (transition_peers) |peers| self.alloc.free(peers);
                var transition_intent = desired;
                transition_intent.peer_node_ids = latched_peers orelse transition_peers orelse desired.peer_node_ids;

                var effective = effectivePlacementIntent(&restores, &evidence, transition_intent);
                const existing = membership_index.currentIntent(effective.record.group_id, effective.record.local_node_id);
                if (existing) |prior| {
                    reconcileCompletedRestorePlacement(&effective, prior, current_ranges.get(effective.record.group_id));
                }
                if (existing == null or !placementIntentsEqual(existing.?, effective)) {
                    try placement_upserts.ensureUnusedCapacity(self.alloc, 1);
                    try placement_upsert_preconditions.ensureUnusedCapacity(self.alloc, 1);
                    placement_upserts.appendAssumeCapacity(
                        try clonePlacementIntent(self.alloc, effective),
                    );
                    placement_upsert_preconditions.appendAssumeCapacity(.{
                        .expected_metadata_version = if (existing) |intent| intent.record.metadata_version else null,
                        .expected_version_fence = placementVersionFence(
                            &placement_version_fences,
                            effective.record.group_id,
                            effective.record.local_node_id,
                            existing,
                        ),
                        .expected_target_drain_requested = evidence.placementTargetDrainRequested(effective),
                    });
                }
            }
        }
        var schema_readiness = try SchemaMigrationReadiness.init(self.alloc, current, desired_tables);
        defer schema_readiness.deinit();
        for (desired_tables) |*desired| {
            try maybeFinalizeSchemaMigration(self.alloc, &schema_readiness, desired);
            const existing = current_tables.get(desired.table_id);
            if (existing == null or !tableRecordsEqual(existing.?, desired.*)) {
                if (active_transition_contracts.get(desired.table_id)) |contract| {
                    const current_table = existing orelse
                        return error.TransitionTableContractViolated;
                    if (!contract.matches(current_table))
                        return error.TransitionTableContractViolated;
                    // Schema and index mutation is serialized behind the
                    // active range generation. Non-structural table metadata
                    // can still advance without changing how transition DBs
                    // are opened.
                    if (!contract.matches(desired.*))
                        continue;
                }
                try table_upserts.ensureUnusedCapacity(self.alloc, 1);
                table_upserts.appendAssumeCapacity(
                    try table_manager.cloneTable(self.alloc, desired.*),
                );
            }
        }
        for (desired_ranges) |desired| {
            if (!native_restore_capabilities.rangeTargetsCapable(desired)) continue;
            const existing = current_ranges.get(desired.group_id);
            if (active_transition_contracts.rangeMutationFenced(desired.group_id) or
                (existing != null and
                    active_transition_contracts.rangeMutationFenced(existing.?.group_id)))
            {
                continue;
            }

            switch (splitRangePublication(current, desired_splits, desired)) {
                .publish_epoch => |published_epoch| {
                    var publishable = desired;
                    publishable.split_attempt_epoch = published_epoch;
                    if (existing == null or !rangeRecordsEqual(existing.?, publishable)) {
                        try range_upserts.ensureUnusedCapacity(self.alloc, 1);
                        range_upserts.appendAssumeCapacity(
                            try table_manager.cloneRange(self.alloc, publishable),
                        );
                    }
                    continue;
                },
                .blocked => continue,
                .none => {},
            }

            if (existing == null or !rangeRecordsEqual(existing.?, desired)) {
                try range_upserts.ensureUnusedCapacity(self.alloc, 1);
                range_upserts.appendAssumeCapacity(
                    try table_manager.cloneRange(self.alloc, desired),
                );
            }
        }
        for (ready_splits) |desired| {
            const existing = findSplitRecord(current.split_transitions, desired.transition_id);
            if (existing == null) {
                if (desired.table_contract.integrity_protocol == .none and
                    (try @import("relational_topology_admission.zig").coordinated(self.alloc, desired.table_contract.schema_json) or
                        try @import("relational_topology_admission.zig").coordinated(self.alloc, desired.table_contract.read_schema_json))) continue;
                try desired.table_contract.validateForSplit();
                const current_table = current_tables.get(desired.table_contract.table_id) orelse continue;
                if (!tableMatchesTransitionContract(
                    current_table,
                    desired.table_contract,
                )) continue;
                if (!splitTransitionDocIdentityCompatibleIndexed(current, &evidence, desired)) continue;
                if (splitAdmissionExpectedEpoch(current, desired_ranges, desired)) |expected_source_epoch| {
                    try split_admissions.ensureUnusedCapacity(self.alloc, 1);
                    split_admissions.appendAssumeCapacity(.{
                        .expected_source_epoch = expected_source_epoch,
                        .record = try cloneSplitRecord(self.alloc, desired),
                    });
                }
                continue;
            }

            // Admission fixes the transition identity. Desired state may add a
            // rollback request, but it must never rewrite the epoch or routing
            // coordinates underneath already-applied data-group commands.
            var effective_record = try cloneSplitRecord(self.alloc, existing.?);
            var effective_record_owned = true;
            errdefer if (effective_record_owned) table_manager.freeSplitTransitionRecord(self.alloc, effective_record);
            if (effective_record.rollback_reason == null and splitTransitionCanRollback(existing.?)) {
                if (desired.rollback_reason) |reason| {
                    effective_record.rollback_reason = try self.alloc.dupe(u8, reason);
                } else if (!splitTransitionDocIdentityCompatibleIndexed(current, &evidence, existing.?)) {
                    effective_record.rollback_reason = try self.alloc.dupe(u8, doc_identity_transition_rollback_reason);
                }
            }

            if (!splitRecordsEqual(existing.?, effective_record)) {
                try split_upserts.append(self.alloc, effective_record);
                effective_record_owned = false;
                continue;
            }
            table_manager.freeSplitTransitionRecord(self.alloc, effective_record);
            effective_record_owned = false;

            const observation = findSplitObservation(current.split_observations, desired.transition_id) orelse defaultSplitObservation();
            try split_steps.ensureUnusedCapacity(self.alloc, 1);
            const planned_record = try cloneSplitRecord(self.alloc, existing.?);
            split_steps.appendAssumeCapacity(.{
                .record = planned_record,
                .execution = transition_controller.TransitionController.describeSplit(planned_record, observation),
            });
        }

        for (desired_merges) |desired| {
            const existing = findMergeRecord(current.merge_transitions, desired.transition_id);
            if (existing == null) {
                if (desired.table_contract.integrity_protocol == .none and
                    (try @import("relational_topology_admission.zig").coordinated(self.alloc, desired.table_contract.schema_json) or
                        try @import("relational_topology_admission.zig").coordinated(self.alloc, desired.table_contract.read_schema_json))) continue;
                desired.table_contract.validateForMerge(
                    desired.allow_doc_identity_reassignment,
                ) catch continue;
                const current_table = current_tables.get(desired.table_contract.table_id) orelse continue;
                if (!tableMatchesTransitionContract(
                    current_table,
                    desired.table_contract,
                )) continue;
                if (current_table.awaitingStatementTimeline()) continue;
                if (current_table.statement_timeline != null and
                    (active_transition_contracts.get(current_table.table_id) != null or
                        desired.online != null or desired.phase != .prepare or desired.rollback_reason != null)) continue;
                if (!mergeTransitionDocIdentityCompatibleIndexed(current, &evidence, desired, .disallow_active)) continue;
                try merge_upserts.ensureUnusedCapacity(self.alloc, 1);
                merge_upserts.appendAssumeCapacity(
                    try cloneMergeRecord(self.alloc, desired),
                );
                continue;
            }

            // The signed successor owns every phase after nomination.
            if (current_tables.get(existing.?.table_contract.table_id)) |table| {
                if (usesStatementMerge(table)) continue;
            }
            // As with splits, only rollback intent is mutable after admission.
            var effective_record = try cloneMergeRecord(self.alloc, existing.?);
            var effective_record_owned = true;
            errdefer if (effective_record_owned) table_manager.freeMergeTransitionRecord(self.alloc, effective_record);
            if (effective_record.rollback_reason == null and mergeTransitionCanRollback(existing.?)) {
                if (desired.rollback_reason) |reason| {
                    effective_record.rollback_reason = try self.alloc.dupe(u8, reason);
                } else if (!mergeTransitionDocIdentityCompatibleIndexed(current, &evidence, existing.?, .allow_existing_active)) {
                    effective_record.rollback_reason = try self.alloc.dupe(u8, doc_identity_merge_rollback_reason);
                }
            }

            if (!mergeRecordsEqual(existing.?, effective_record)) {
                try merge_upserts.append(self.alloc, effective_record);
                effective_record_owned = false;
                continue;
            }
            table_manager.freeMergeTransitionRecord(self.alloc, effective_record);
            effective_record_owned = false;

            const observation = findMergeObservation(current.merge_observations, desired.transition_id) orelse defaultMergeObservation(existing.?);
            try merge_steps.ensureUnusedCapacity(self.alloc, 1);
            const planned_record = try cloneMergeRecord(self.alloc, existing.?);
            merge_steps.appendAssumeCapacity(.{
                .record = planned_record,
                .execution = transition_controller.TransitionController.describeMerge(planned_record, observation),
            });
        }

        for (current.placement_intents) |intent| {
            if (!membership_index.hasDesiredMember(intent.record.group_id, intent.record.local_node_id)) {
                // A registration gap can leave no candidates at all. Keep
                // planned owners, including unpublished split destinations.
                const group_id = intent.record.group_id;
                if (placement_candidate_node_ids.len == 0 and
                    (manager.ranges.contains(group_id) or private_initial_group_ids.contains(group_id) or
                        findRangeRecord(split_provisioning_ranges, group_id) != null)) continue;
                // Keep an existing drain's generation and watermarks current
                // without changing the membership or starting a retirement.
                const deferred = deferred_groups.contains(group_id);
                if (deferred and intent.serving_state != .draining) continue;
                if (manager.ranges.get(group_id)) |desired_range| {
                    // Do not contract a healthy generation while its planned
                    // replacement owners are fenced by the restore protocol.
                    if (!native_restore_capabilities.rangeTargetsCapable(desired_range)) continue;
                }
                const current_range = current_ranges.get(group_id);
                if (active_transition_contracts.pinsPlacement(group_id, current_range)) continue;
                const transition_group =
                    active_transition_contracts.tableIdForGroup(
                        intent.record.group_id,
                    ) != null;
                const dropping_active_table = if (current_range) |range|
                    active_transition_contracts.get(range.table_id) != null and
                        !manager.tables.contains(range.table_id)
                else
                    false;
                if (transition_group or dropping_active_table) {
                    // Keep unpublished transition peers and groups removed
                    // from the desired range topology alive until transition
                    // termination. A table drop also retains unrelated ranges
                    // so the table cannot disappear beneath a live contract.
                    // Existing desired ranges may still heal or rebalance.
                    if (current_range == null or !manager.ranges.contains(group_id)) continue;
                }
                if (membership_index.preserveCurrentPlacement(intent.record.group_id, intent.record.local_node_id)) continue;
                if (!deferred and membership_index.placementSafeToRemove(intent)) {
                    try placement_removals.append(self.alloc, .{
                        .group_id = intent.record.group_id,
                        .local_node_id = intent.record.local_node_id,
                        .expected_metadata_version = intent.record.metadata_version,
                    });
                } else {
                    var draining = intent;
                    const contracting = !deferred and membership_index.contracting(intent.record.group_id);
                    draining.serving_state = if (contracting) .retiring else .draining;
                    const desired = membership_index.representativeDesired(intent.record.group_id);
                    const latched_peers = if (deferred) null else membership_index.latchedFinalPeers(intent.record.group_id);
                    const transition_peers = if (!contracting and latched_peers == null and membership_index.needsExpansion(intent.record.group_id))
                        if (desired) |value|
                            try allocExpandedTransitionPeerNodeIds(self.alloc, current_groups.get(intent.record.group_id), value)
                        else
                            null
                    else
                        null;
                    defer if (transition_peers) |peers| self.alloc.free(peers);
                    if (latched_peers) |peers| {
                        draining.peer_node_ids = peers;
                    } else if (desired) |value| {
                        draining.peer_node_ids = transition_peers orelse value.peer_node_ids;
                    }
                    const watermark = evidence.relocationWatermark(intent.record.group_id);
                    if (draining.relocation_generation == 0) draining.relocation_generation = intent.record.metadata_version + 1;
                    applyRelocationWatermark(&draining, watermark);
                    if (!placementIntentsEqual(intent, draining)) {
                        try placement_upserts.ensureUnusedCapacity(self.alloc, 1);
                        try placement_upsert_preconditions.ensureUnusedCapacity(self.alloc, 1);
                        placement_upserts.appendAssumeCapacity(
                            try clonePlacementIntent(self.alloc, draining),
                        );
                        placement_upsert_preconditions.appendAssumeCapacity(.{
                            .expected_metadata_version = intent.record.metadata_version,
                            .expected_version_fence = placementVersionFence(
                                &placement_version_fences,
                                intent.record.group_id,
                                intent.record.local_node_id,
                                intent,
                            ),
                            .expected_target_drain_requested = evidence.placementTargetDrainRequested(intent),
                        });
                    }
                }
            }
        }
        for (current.tables) |record| {
            if (private_initial_table_ids.contains(record.table_id)) continue;
            if (!manager.tables.contains(record.table_id) and
                active_transition_contracts.get(record.table_id) == null)
            {
                try table_removals.append(self.alloc, record.table_id);
            }
        }
        for (current.ranges) |record| {
            if (private_initial_group_ids.contains(record.group_id)) continue;
            if (manager.ranges.contains(record.group_id)) continue;
            if (active_transition_contracts.rangeMutationFenced(record.group_id))
                continue;
            if (active_transition_contracts.get(record.table_id) != null and
                !manager.tables.contains(record.table_id))
            {
                continue;
            }
            try range_removals.append(self.alloc, record.group_id);
        }
        for (current.split_transitions) |record| {
            if (findSplitRecord(desired_splits, record.transition_id) != null) continue;
            const observation = findSplitObservation(current.split_observations, record.transition_id) orelse defaultSplitObservation();
            if (!splitTransitionCanRollback(record)) {
                try split_removals.append(self.alloc, record.transition_id);
            } else if (terminalSplitObservationPhase(observation)) |phase| {
                try split_upserts.ensureUnusedCapacity(self.alloc, 1);
                var terminal_record = try cloneSplitRecord(self.alloc, record);
                terminal_record.phase = phase;
                split_upserts.appendAssumeCapacity(terminal_record);
            } else {
                try split_steps.ensureUnusedCapacity(self.alloc, 1);
                const planned_record = try cloneSplitRecord(self.alloc, record);
                split_steps.appendAssumeCapacity(.{
                    .record = planned_record,
                    .execution = transition_controller.TransitionController.describeSplit(planned_record, observation),
                });
            }
        }
        for (current.merge_transitions) |record| {
            if (findMergeRecord(desired_merges, record.transition_id) != null) continue;
            if (current_tables.get(record.table_contract.table_id)) |table| {
                if (usesStatementMerge(table)) {
                    // The signed decision has already performed all topology
                    // changes. Reclamation removes only the terminal row.
                    if (record.phase == .rolled_back or (record.phase == .finalized and current_ranges.get(record.donor_group_id) == null))
                        try merge_removals.append(self.alloc, record.transition_id);
                    continue;
                }
            }
            const observation = findMergeObservation(current.merge_observations, record.transition_id) orelse defaultMergeObservation(record);
            if (!mergeTransitionCanRollback(record)) {
                try merge_removals.append(self.alloc, record.transition_id);
            } else if (terminalMergeObservationPhase(observation)) |phase| {
                try merge_upserts.ensureUnusedCapacity(self.alloc, 1);
                var terminal_record = try cloneMergeRecord(self.alloc, record);
                terminal_record.phase = phase;
                merge_upserts.appendAssumeCapacity(terminal_record);
            } else {
                try merge_steps.ensureUnusedCapacity(self.alloc, 1);
                const planned_record = try cloneMergeRecord(self.alloc, record);
                merge_steps.appendAssumeCapacity(.{
                    .record = planned_record,
                    .execution = transition_controller.TransitionController.describeMerge(planned_record, observation),
                });
            }
        }

        var repair_placement_groups: usize = 0;
        var rebalance_placement_groups: usize = 0;
        for (desired_ranges) |range| {
            if (placement_candidate_node_ids.len == 0 or deferred_groups.contains(range.group_id)) continue;
            switch (membership_index.classifyPlacementChange(range.group_id, &current_groups, placement_candidate_node_ids, candidate_domains)) {
                .repair_required => repair_placement_groups += 1,
                .rebalance => rebalance_placement_groups += 1,
                .stable => {},
            }
        }

        // Transfer each list independently so an allocation failure while
        // shrinking a later list can release every slice already transferred.
        // `toOwnedSlice` empties its source, keeping the list errdefers from
        // double-freeing records now owned by the partially built plan.
        var plan = ReconciliationPlan.empty();
        errdefer plan.deinit(self.alloc);
        plan.placement_upserts = try placement_upserts.toOwnedSlice(self.alloc);
        plan.placement_upsert_preconditions = try placement_upsert_preconditions.toOwnedSlice(self.alloc);
        plan.table_upserts = try table_upserts.toOwnedSlice(self.alloc);
        plan.range_upserts = try range_upserts.toOwnedSlice(self.alloc);
        plan.split_admissions = try split_admissions.toOwnedSlice(self.alloc);
        plan.split_upserts = try split_upserts.toOwnedSlice(self.alloc);
        plan.merge_upserts = try merge_upserts.toOwnedSlice(self.alloc);
        plan.placement_removals = try placement_removals.toOwnedSlice(self.alloc);
        plan.table_removals = try table_removals.toOwnedSlice(self.alloc);
        plan.range_removals = try range_removals.toOwnedSlice(self.alloc);
        plan.split_removals = try split_removals.toOwnedSlice(self.alloc);
        plan.merge_removals = try merge_removals.toOwnedSlice(self.alloc);
        plan.split_steps = try split_steps.toOwnedSlice(self.alloc);
        plan.merge_steps = try merge_steps.toOwnedSlice(self.alloc);
        plan.repair_placement_groups = repair_placement_groups;
        plan.rebalance_placement_groups = rebalance_placement_groups;
        plan.forced_reallocation = current.reallocation_request != null;
        plan.range_reallocation_complete = plan.forced_reallocation and
            automatic_shard_planning_conclusive and desired_splits.len == 0 and desired_merges.len == 0 and
            activeRangeTransitionCount(current, self.config.automatic_transition_backend == .quepaxa) == 0;
        // Reallocation is a level-triggered replicated intent. Do not consume
        // it unless this round completed both forced placement planning and
        // the forced shard scan with fully converged evidence. Splits, merges,
        // observation gaps, and unconverged groups defer the intent so a
        // single unlucky reconcile round cannot permanently lose the
        // operator's request.
        if (force_placement_reallocation and
            protected_placement_groups.len == 0 and
            deferred_groups.count() == 0 and
            placement_candidate_node_ids.len != 0 and
            placement_candidate_info.len != 0 and
            automatic_shard_planning_conclusive)
        {
            plan.clear_reallocation_request = current.reallocation_request.?.request_id;
        }
        return plan;
    }

    fn syncAutomaticShardIntents(
        self: *Reconciler,
        manager: *table_manager.TableManager,
        current: CurrentMetadataState,
        evidence: *const StoreEvidenceIndex,
        now_monotonic_ms: u64,
        now_realtime_ms: u64,
    ) !bool {
        var auto_transitions = try self.computeAutomaticShardTransitions(
            current,
            evidence,
            now_monotonic_ms,
            now_realtime_ms,
        );
        defer auto_transitions.deinit(self.alloc);
        var planning_conclusive = auto_transitions.planning_conclusive;

        var desired_split_ids = std.ArrayListUnmanaged(u64).empty;
        defer desired_split_ids.deinit(self.alloc);
        for (auto_transitions.splits) |intent| {
            if (managerGroupBusy(manager, intent.source_group_id, intent.destination_group_id, intent.transition_id)) {
                planning_conclusive = false;
                continue;
            }
            try manager.requestSplit(intent);
            try desired_split_ids.append(self.alloc, intent.transition_id);
        }

        var desired_merge_ids = std.ArrayListUnmanaged(u64).empty;
        defer desired_merge_ids.deinit(self.alloc);
        for (auto_transitions.merges) |intent| {
            if (managerGroupBusy(manager, intent.donor_group_id, intent.receiver_group_id, intent.transition_id)) {
                planning_conclusive = false;
                continue;
            }
            try manager.requestMerge(intent);
            try desired_merge_ids.append(self.alloc, intent.transition_id);
        }

        try pruneAutomaticIntents(self.alloc, manager, current, desired_split_ids.items, desired_merge_ids.items);
        return planning_conclusive;
    }

    fn computeAutomaticShardTransitions(
        self: *Reconciler,
        current: CurrentMetadataState,
        evidence: *const StoreEvidenceIndex,
        now_monotonic_ms: u64,
        now_realtime_ms: u64,
    ) !AutomaticTransitions {
        if ((self.config.disable_shard_alloc and current.reallocation_request == null) or !self.config.hasRangeWork()) {
            return .{ .splits = &.{}, .merges = &.{} };
        }

        const Profile = @import("antfly_local_sources").common_config.TenantProfile;
        var placement = try Profile.PlacementIndex.init(self.alloc, self.config.tenant_isolation);
        defer placement.deinit(self.alloc);
        const tenant_plan = placement.plan;
        const min_shard_size_bytes = self.effectiveMinShardSizeBytes();
        const min_shards_per_table = @max(self.config.min_shards_per_table, 1);
        const max_shards_per_table = if (self.config.max_shards_per_table == 0)
            std.math.maxInt(u32)
        else
            self.config.max_shards_per_table;
        const per_table_limit = @max(self.config.auto_range_transition_per_table_limit, 1);
        const cluster_limit = @max(self.config.auto_range_transition_cluster_limit, 1);
        var remaining_cluster_budget = cluster_limit;
        const retain_completed_splits = self.config.automatic_transition_backend == .quepaxa;
        const active_cluster = activeRangeTransitionCount(current, retain_completed_splits);
        if (active_cluster >= remaining_cluster_budget) {
            remaining_cluster_budget = 0;
        } else {
            remaining_cluster_budget -= active_cluster;
        }
        if (remaining_cluster_budget == 0) return .{ .splits = &.{}, .merges = &.{} };

        const sorted_ranges = try self.alloc.dupe(table_manager.RangeRecord, current.ranges);
        defer self.alloc.free(sorted_ranges);
        stable_sort.sort(table_manager.RangeRecord, sorted_ranges, {}, struct {
            fn lessThan(_: void, a: table_manager.RangeRecord, b: table_manager.RangeRecord) bool {
                if (a.table_id != b.table_id) return a.table_id < b.table_id;
                return std.mem.order(u8, a.start_key, b.start_key) == .lt;
            }
        }.lessThan);
        var planning_index = try AutomaticPlanningIndex.init(
            self.alloc,
            current,
            sorted_ranges,
            retain_completed_splits,
        );
        defer planning_index.deinit();

        var split_intents = std.ArrayListUnmanaged(table_manager.SplitIntent).empty;
        errdefer {
            for (split_intents.items) |intent| freeSplitIntentOwned(self.alloc, intent);
            split_intents.deinit(self.alloc);
        }
        var merge_intents = std.ArrayListUnmanaged(table_manager.MergeIntent).empty;
        errdefer {
            for (merge_intents.items) |intent| freeMergeIntentOwned(self.alloc, intent);
            merge_intents.deinit(self.alloc);
        }
        const require_conclusive_scan = current.reallocation_request != null;
        var planning_conclusive = true;

        table_loop: for (current.tables) |table| {
            if (table.sql_persistence != null) continue;
            if (table.awaitingStatementTimeline()) {
                if (require_conclusive_scan) planning_conclusive = false;
                continue;
            }
            if (remaining_cluster_budget == 0) break;
            var guard = current.topology_guard;

            var table_budget = per_table_limit;
            const active = planning_index.active_transitions_by_table.get(table.table_id) orelse AutomaticPlanningIndex.Active{};
            if (active.total >= table_budget) continue;
            table_budget -= active.total;

            const partitioned = placement.usesTenantSpans(table.table_id);
            const table_ranges = planning_index.rangesForTable(table.table_id);
            const visible = std.math.cast(u32, table_ranges.len) orelse {
                if (require_conclusive_scan) planning_conclusive = false;
                continue;
            };

            // Count each direction independently. A merge may roll back or
            // commit after a split, so only published changes can create
            // headroom for the opposite direction.
            var merge_slots = visible -| min_shards_per_table -| active.pending_merges;
            var split_slots = max_shards_per_table -| visible -| active.pending_splits;
            if (self.config.allow_automatic_merges and merge_slots != 0) {
                var i: usize = 0;
                while (i + 1 < table_ranges.len and merge_slots != 0 and table_budget > 0 and remaining_cluster_budget > 0) : (i += 1) {
                    const left = table_ranges[i];
                    const right = table_ranges[i + 1];
                    if (!rangesAdjacent(left, right)) continue;
                    const demote = partitioned and tenant_plan.coalesce(right.start_key);
                    // A merge may not erase either edge of a dedicated span.
                    if (partitioned and tenant_plan.cut(left.start_key, right.end_key orelse "") != null) continue;
                    if (planning_index.groupBusy(left.group_id) or planning_index.groupBusy(right.group_id)) {
                        if (require_conclusive_scan) planning_conclusive = false;
                        continue;
                    }
                    if (self.isShardInCooldown(left.group_id, now_monotonic_ms) or self.isShardInCooldown(right.group_id, now_monotonic_ms)) {
                        if (require_conclusive_scan) planning_conclusive = false;
                        continue;
                    }
                    const left_status = evidence.mergedStatus(current, left.group_id) orelse {
                        if (require_conclusive_scan) planning_conclusive = false;
                        continue;
                    };
                    const right_status = evidence.mergedStatus(current, right.group_id) orelse {
                        if (require_conclusive_scan) planning_conclusive = false;
                        continue;
                    };
                    if (!self.hasAutomaticPlacement(evidence, left_status, now_realtime_ms) or
                        !self.hasAutomaticPlacement(evidence, right_status, now_realtime_ms))
                    {
                        if (require_conclusive_scan) planning_conclusive = false;
                        continue;
                    }
                    if (!groupStatusFresh(self.config, left_status, now_realtime_ms) or !groupStatusFresh(self.config, right_status, now_realtime_ms)) {
                        if (require_conclusive_scan) planning_conclusive = false;
                        continue;
                    }
                    if (require_conclusive_scan and
                        (!evidence.hasFullHealthyPlacementObservedFor(current, left.group_id, current.reallocation_request.?) or
                            !evidence.hasFullHealthyPlacementObservedFor(current, right.group_id, current.reallocation_request.?)))
                    {
                        planning_conclusive = false;
                        continue;
                    }
                    if (!self.statusReadyForAutomaticPlanning(left_status) or !self.statusReadyForAutomaticPlanning(right_status)) {
                        if (require_conclusive_scan) planning_conclusive = false;
                        continue;
                    }
                    if (!groupSizeObservationConclusive(left_status) or !groupSizeObservationConclusive(right_status)) {
                        if (require_conclusive_scan) planning_conclusive = false;
                        continue;
                    }
                    if (!self.groupOldEnoughForMerge(left_status, now_realtime_ms) or !self.groupOldEnoughForMerge(right_status, now_realtime_ms)) {
                        if (require_conclusive_scan) planning_conclusive = false;
                        continue;
                    }
                    if (!docIdentityNamespacesCompatibleForAutomaticMerge(left_status, right_status)) continue;

                    const left_size = left_status.disk_bytes;
                    const right_size = right_status.disk_bytes;
                    if (!demote and !(left_size < min_shard_size_bytes or right_size < min_shard_size_bytes)) continue;
                    const combined = std.math.add(u64, left_size, right_size) catch
                        continue;
                    if (combined >= self.config.max_shard_size_bytes) continue;
                    if (guard) |g| {
                        if (!try g.allows(table.table_id)) continue :table_loop;
                        guard = null;
                    }

                    if (current.quepaxa_guard) |q| {
                        if (!try q.canMerge(evidence, left.group_id) or !try q.canMerge(evidence, right.group_id)) continue;
                    }
                    const transition_id = deriveAutomaticTransitionId("merge", left.group_id, right.group_id, null);
                    const intent: table_manager.MergeIntent = .{
                        .transition_id = transition_id,
                        .table_id = table.table_id,
                        .donor_group_id = right.group_id,
                        .receiver_group_id = left.group_id,
                        // Independently-created adjacent ranges own distinct
                        // doc-identity namespaces and require reassignment.
                        // Split siblings retain one namespace and avoid that
                        // extra transition. Planning reaches this point only
                        // when reassignment is safe; non-empty incompatible
                        // namespaces remain fenced above.
                        .allow_doc_identity_reassignment = table_manager.rangeDocIdentityShardId(left) != table_manager.rangeDocIdentityShardId(right) or
                            table_manager.rangeDocIdentityRangeId(left) != table_manager.rangeDocIdentityRangeId(right),
                        .automatic = true,
                    };
                    try merge_intents.append(self.alloc, intent);
                    try planning_index.markBusy(left.group_id, right.group_id);
                    merge_slots -= 1;
                    table_budget -= 1;
                    remaining_cluster_budget -= 1;
                }
            }

            if (split_slots == 0 or table_budget == 0 or remaining_cluster_budget == 0) continue;

            for (table_ranges) |range| {
                if (split_slots == 0 or table_budget == 0 or remaining_cluster_budget == 0) break;
                if (planning_index.groupBusy(range.group_id)) {
                    if (require_conclusive_scan) planning_conclusive = false;
                    continue;
                }
                if (self.isShardInCooldown(range.group_id, now_monotonic_ms)) {
                    if (require_conclusive_scan) planning_conclusive = false;
                    continue;
                }
                const status = evidence.mergedStatus(current, range.group_id) orelse {
                    if (require_conclusive_scan) planning_conclusive = false;
                    continue;
                };
                if (!self.hasAutomaticPlacement(evidence, status, now_realtime_ms)) {
                    if (require_conclusive_scan) planning_conclusive = false;
                    continue;
                }
                if (!groupStatusFresh(self.config, status, now_realtime_ms)) {
                    if (require_conclusive_scan) planning_conclusive = false;
                    continue;
                }
                if (require_conclusive_scan and
                    !evidence.hasFullHealthyPlacementObservedFor(current, range.group_id, current.reallocation_request.?))
                {
                    planning_conclusive = false;
                    continue;
                }
                if (!self.statusReadyForAutomaticPlanning(status)) {
                    if (require_conclusive_scan) planning_conclusive = false;
                    continue;
                }
                if (!groupSizeObservationConclusive(status)) {
                    if (require_conclusive_scan) planning_conclusive = false;
                    continue;
                }
                if (!docIdentityNamespaceReadyForAutomaticSplit(status)) {
                    if (require_conclusive_scan) planning_conclusive = false;
                    continue;
                }
                // Placement boundaries are independent of size. Both protocols
                // still need fresh placement evidence, admission and cooldown.
                const boundary = if (partitioned) tenant_plan.cut(range.start_key, range.end_key orelse "") else null;
                if (boundary == null and (self.config.max_shard_size_bytes == 0 or status.disk_bytes <= self.config.max_shard_size_bytes)) continue;
                // The shared transition preparation checks the integrity
                // decoder floor and binds a quiescent handoff before admission.
                if (guard) |g| {
                    if (!try g.allows(table.table_id)) continue :table_loop;
                    guard = null;
                }
                var owned_split_key = if (current.quepaxa_guard) |q| key: {
                    var roster: QuePaxaGuard.Roster = undefined;
                    const intents = QuePaxaGuard.members(evidence, range.group_id, &roster) orelse continue;
                    break :key (try q.split_key(q.ptr, self.alloc, intents, boundary)) orelse continue;
                } else if (boundary) |key| try self.alloc.dupe(u8, key) else median: {
                    const lookup = self.config.median_key_lookup orelse {
                        if (require_conclusive_scan) planning_conclusive = false;
                        continue;
                    };
                    break :median (lookup.fetchMedianKey(
                        self.alloc,
                        range.group_id,
                    ) catch |err| switch (err) {
                        error.OutOfMemory => return err,
                        else => {
                            if (require_conclusive_scan) planning_conclusive = false;
                            continue;
                        },
                    }) orelse {
                        if (require_conclusive_scan) planning_conclusive = false;
                        continue;
                    };
                };
                var split_key_consumed = false;
                defer if (!split_key_consumed) self.alloc.free(owned_split_key);
                if (boundary == null and status.doc_count > 0 and status.doc_count < 2) continue;
                if (owned_split_key.len == 0) {
                    if (require_conclusive_scan) planning_conclusive = false;
                    continue;
                }
                if (!keyStrictlyInsideRange(owned_split_key, range.start_key, range.end_key)) {
                    if (require_conclusive_scan) planning_conclusive = false;
                    continue;
                }

                // Choose the cut before deriving durable transition and
                // destination IDs. Both planners must use the same bytes.
                if (boundary == null) if (self.config.tenant_isolation) |profile| {
                    const preferred = profile.splitKey(table.table_id, range.start_key, owned_split_key);
                    if (preferred.len < owned_split_key.len and keyStrictlyInsideRange(preferred, range.start_key, range.end_key)) {
                        const replacement = try self.alloc.dupe(u8, preferred);
                        self.alloc.free(owned_split_key);
                        owned_split_key = replacement;
                    }
                };
                const destination_group_id = deriveAutomaticSplitDestinationId(
                    &planning_index,
                    range.group_id,
                    owned_split_key,
                    range.split_attempt_epoch,
                );
                if (destination_group_id == 0) {
                    if (require_conclusive_scan) planning_conclusive = false;
                    continue;
                }
                const transition_id = deriveAutomaticTransitionId("split", range.group_id, destination_group_id, owned_split_key);
                const intent: table_manager.SplitIntent = .{
                    .transition_id = transition_id,
                    .table_id = table.table_id,
                    .source_group_id = range.group_id,
                    .destination_group_id = destination_group_id,
                    .split_key = owned_split_key,
                    .automatic = true,
                };
                try planning_index.reserveGroup(destination_group_id);
                try planning_index.markBusy(range.group_id, destination_group_id);
                try split_intents.append(self.alloc, intent);
                split_key_consumed = true;
                split_slots -= 1;
                table_budget -= 1;
                remaining_cluster_budget -= 1;
            }
        }

        var transitions = AutomaticTransitions.empty();
        errdefer transitions.deinit(self.alloc);
        transitions.splits = try split_intents.toOwnedSlice(self.alloc);
        transitions.merges = try merge_intents.toOwnedSlice(self.alloc);
        transitions.planning_conclusive = planning_conclusive;
        return transitions;
    }

    fn hasAutomaticPlacement(self: *const Reconciler, evidence: *const StoreEvidenceIndex, status: MergedGroupStatus, now_ms: u64) bool {
        return switch (self.config.automatic_transition_backend) {
            .raft => evidence.hasFullHealthyPlacement(status.group_id, status),
            .quepaxa => evidence.hasFreshQuePaxaPlacement(status.group_id, self.config, now_ms),
        };
    }

    fn statusReadyForAutomaticPlanning(self: *const Reconciler, status: MergedGroupStatus) bool {
        return switch (self.config.automatic_transition_backend) {
            .raft => groupStatusReadyForAutomaticPlanning(status),
            .quepaxa => groupStatusStableForAutomaticPlanning(status),
        };
    }

    fn effectiveMinShardSizeBytes(self: *const Reconciler) u64 {
        if (self.config.min_shard_size_bytes > 0) return self.config.min_shard_size_bytes;
        if (self.config.max_shard_size_bytes == 0) return 0;
        return @max(@divTrunc(self.config.max_shard_size_bytes, 4), 1);
    }

    fn groupOldEnoughForMerge(
        self: *const Reconciler,
        status: MergedGroupStatus,
        now_realtime_ms: u64,
    ) bool {
        if (self.config.min_shard_merge_age_millis == 0) return true;
        if (status.created_at_millis == 0 or now_realtime_ms < status.created_at_millis) return false;
        return now_realtime_ms - status.created_at_millis >= self.config.min_shard_merge_age_millis;
    }

    fn isShardInCooldown(self: *Reconciler, group_id: u64, now_ms: u64) bool {
        if (self.shard_cooldowns.get(group_id)) |cooldown_end_ms| {
            if (now_ms < cooldown_end_ms) return true;
            _ = self.shard_cooldowns.remove(group_id);
        }
        return false;
    }

    fn cleanupExpiredShardCooldowns(self: *Reconciler, now_ms: u64) void {
        var expired = std.ArrayListUnmanaged(u64).empty;
        defer expired.deinit(self.alloc);

        var it = self.shard_cooldowns.iterator();
        while (it.next()) |entry| {
            if (entry.value_ptr.* <= now_ms) expired.append(self.alloc, entry.key_ptr.*) catch continue;
        }
        for (expired.items) |group_id| _ = self.shard_cooldowns.remove(group_id);
    }

    fn recordCompletedTransitionCooldowns(self: *Reconciler, current: CurrentMetadataState, now_ms: u64) !void {
        const cooldown_end_ms = now_ms + self.cooldownDurationMillis();

        for (current.split_transitions) |record| {
            if (self.config.automatic_transition_backend == .quepaxa) {
                if (!splitTerminal(record)) continue;
                const entry = try self.completed_split_attempts.getOrPut(self.alloc, record.source_group_id);
                if (!entry.found_existing) entry.value_ptr.* = 0;
                if (record.attempt_epoch <= entry.value_ptr.*) continue;
                try self.shard_cooldowns.put(self.alloc, record.source_group_id, cooldown_end_ms);
                try self.shard_cooldowns.put(self.alloc, record.destination_group_id, cooldown_end_ms);
                entry.value_ptr.* = record.attempt_epoch;
                continue;
            }
            const observation = findSplitObservation(current.split_observations, record.transition_id) orelse continue;
            switch (observation.status.phase) {
                .finalized, .rolled_back => {
                    try self.shard_cooldowns.put(self.alloc, record.source_group_id, cooldown_end_ms);
                    try self.shard_cooldowns.put(self.alloc, record.destination_group_id, cooldown_end_ms);
                },
                else => {},
            }
        }
        for (current.merge_transitions) |record| {
            if (transitionPhaseTerminal(record.phase)) {
                try self.shard_cooldowns.put(self.alloc, record.donor_group_id, cooldown_end_ms);
                try self.shard_cooldowns.put(self.alloc, record.receiver_group_id, cooldown_end_ms);
                continue;
            }
            if (self.config.automatic_transition_backend == .quepaxa) continue;
            const observation = findMergeObservation(current.merge_observations, record.transition_id) orelse continue;
            switch (observation.receiver.phase) {
                .finalized, .rolled_back => {
                    try self.shard_cooldowns.put(self.alloc, record.donor_group_id, cooldown_end_ms);
                    try self.shard_cooldowns.put(self.alloc, record.receiver_group_id, cooldown_end_ms);
                },
                else => {},
            }
        }
    }

    pub fn recordAutomaticMergeAttempt(self: *Reconciler, record: transition_state.MergeTransitionRecord) !void {
        const now = if (self.config.monotonic_clock) |clock| clock.nowRealtimeMs() else monotonicMillis();
        const until = now +| self.cooldownDurationMillis();
        try self.shard_cooldowns.ensureUnusedCapacity(self.alloc, 2);
        self.shard_cooldowns.putAssumeCapacity(record.donor_group_id, until);
        self.shard_cooldowns.putAssumeCapacity(record.receiver_group_id, until);
    }

    fn cooldownDurationMillis(self: *const Reconciler) u64 {
        return if (self.config.shard_cooldown_millis > 0)
            self.config.shard_cooldown_millis
        else
            60 * std.time.ms_per_s;
    }
};

const AutomaticTransitions = struct {
    splits: []table_manager.SplitIntent,
    merges: []table_manager.MergeIntent,
    /// A forced, level-triggered scan may only be acknowledged after every
    /// relevant range had enough stable evidence to reach a decision.
    planning_conclusive: bool = true,

    fn empty() AutomaticTransitions {
        return .{
            .splits = &.{},
            .merges = &.{},
            .planning_conclusive = true,
        };
    }

    pub fn deinit(self: *AutomaticTransitions, alloc: std.mem.Allocator) void {
        for (self.splits) |intent| freeSplitIntentOwned(alloc, intent);
        if (self.splits.len > 0) alloc.free(self.splits);
        for (self.merges) |intent| freeMergeIntentOwned(alloc, intent);
        if (self.merges.len > 0) alloc.free(self.merges);
        self.* = undefined;
    }
};

fn clonePlacementIntent(alloc: std.mem.Allocator, intent: raft_reconciler.PlacementIntent) !raft_reconciler.PlacementIntent {
    return try raft_reconciler.cloneIntentOwned(alloc, intent);
}

pub fn placementIntentsEqual(a: raft_reconciler.PlacementIntent, b: raft_reconciler.PlacementIntent) bool {
    return a.record.group_id == b.record.group_id and
        a.record.replica_id == b.record.replica_id and
        a.record.local_node_id == b.record.local_node_id and
        a.record.metadata_version == b.record.metadata_version and
        a.record.bootstrap_mode == b.record.bootstrap_mode and
        snapshotBootstrapEqual(a.record.snapshot_bootstrap, b.record.snapshot_bootstrap) and
        backupRestoreBootstrapEqual(a.record.backup_restore_bootstrap, b.record.backup_restore_bootstrap) and
        a.store_id == b.store_id and
        a.serving_state == b.serving_state and
        a.relocation_generation == b.relocation_generation and
        a.relocation_source_node_id == b.relocation_source_node_id and
        a.relocation_source_store_id == b.relocation_source_store_id and
        a.relocation_doc_count_watermark == b.relocation_doc_count_watermark and
        a.relocation_disk_bytes_watermark == b.relocation_disk_bytes_watermark and
        a.relocation_target_sequence == b.relocation_target_sequence and
        a.relocation_applied_sequence == b.relocation_applied_sequence and
        std.mem.eql(u64, a.peer_node_ids, b.peer_node_ids) and
        std.mem.eql(u64, a.learner_node_ids, b.learner_node_ids);
}

test "metadata reconciler keeps serving placement stable as disk usage changes and persists logical progress" {
    const t = std.testing;
    const desired: raft_reconciler.PlacementIntent = .{
        .record = .{ .group_id = 31, .replica_id = 2, .local_node_id = 4 },
        .store_id = 4,
        .peer_node_ids = &.{ 6, 4, 5 },
        .serving_state = .serving,
    };
    var serving = desired;
    serving.record.metadata_version = 2;
    serving.relocation_doc_count_watermark = 1;
    serving.relocation_disk_bytes_watermark = 18790;
    serving.relocation_target_sequence = 5;
    const state = CurrentMetadataState{
        .placement_intents = &.{serving},
        .merged_group_statuses = &.{.{ .group_id = 31, .doc_count = 1, .disk_bytes = 94208, .empty = false }},
    };
    var evidence = try StoreEvidenceIndex.init(t.allocator, state);
    defer evidence.deinit();
    var restores = try RestoreReadiness.init(t.allocator, &.{}, &.{});
    defer restores.deinit();
    // Same logical rows, more physical storage during a split.
    try t.expect(placementIntentsEqual(serving, effectivePlacementIntent(&restores, &evidence, desired)));
    const latest = try evidence.watermarkPtr(31);
    latest.doc_count = 43;
    latest.raft_target_index = 62;
    const updated = effectivePlacementIntent(&restores, &evidence, desired);
    try t.expectEqual(43, updated.relocation_doc_count_watermark);
    try t.expectEqual(18790, updated.relocation_disk_bytes_watermark);
    try t.expectEqual(5, updated.relocation_target_sequence);
    var changed = desired;
    changed.peer_node_ids = &.{ 6, 4, 7 };
    try t.expect(!placementIntentsEqual(serving, effectivePlacementIntent(&restores, &evidence, changed)));
    changed.record.local_node_id = 7;
    changed.record.replica_id = 4;
    changed.store_id = 7;
    const newcomer = effectivePlacementIntent(&restores, &evidence, changed);
    try t.expectEqual(.bootstrapping, newcomer.serving_state);
    try t.expectEqual(43, newcomer.relocation_doc_count_watermark);
    try t.expectEqual(94208, newcomer.relocation_disk_bytes_watermark);
    try t.expectEqual(62, newcomer.relocation_target_sequence);

    // Rebuild after losing every source report. The target must still
    // install all previously observed documents before it can serve.
    const cold = CurrentMetadataState{ .placement_intents = &.{updated} };
    var rebuilt = try StoreEvidenceIndex.init(t.allocator, cold);
    defer rebuilt.deinit();
    const replacement = effectivePlacementIntent(&restores, &rebuilt, changed);
    try t.expectEqual(43, replacement.relocation_doc_count_watermark);
    try t.expectEqual(.bootstrapping, replacement.serving_state);
}

test "metadata reconciler diffs unordered shared catalogs with sparse membership and range changes" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var manager = table_manager.TableManager.initProvisioning(a);
    defer manager.deinit();

    const count = 1024;
    const tables = try a.alloc(table_manager.TableRecord, count);
    const ranges = try a.alloc(table_manager.RangeRecord, count);
    for (tables, 0..) |*table, i| {
        const id = i + 1;
        table.* = .{ .table_id = id, .name = try std.fmt.allocPrint(a, "tenant-{d}", .{id}), .desired_replica_count = 1 };
        const range = &ranges[count - id];
        range.* = .{ .group_id = 10_000 + id, .table_id = id, .start_key = "" };
        try manager.upsertTable(table.*);
        try manager.upsertRange(range.*);
    }
    // One table and range each are new, removed and changed. The rest must
    // remain untouched despite the different orders of all four projections.
    tables[0].table_id = count + 1;
    ranges[count - 1].group_id = 10_000 + count + 1;
    ranges[count - 1].table_id = count + 1;
    tables[17].desired_replica_count = 3;
    ranges[2].start_key = "stale";
    var reconciler = Reconciler.init(a);
    defer reconciler.deinit();
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{ .tables = tables, .ranges = ranges });
    defer plan.deinit(a);
    try std.testing.expectEqualSlices(u64, &.{count + 1}, plan.table_removals);
    try std.testing.expectEqualSlices(u64, &.{10_000 + count + 1}, plan.range_removals);
    try std.testing.expectEqual(2, plan.table_upserts.len);
    try std.testing.expectEqual(2, plan.range_upserts.len);
    try std.testing.expect(findTableRecord(plan.table_upserts, 1) != null);
    try std.testing.expectEqual(1, findTableRecord(plan.table_upserts, 18).?.desired_replica_count);
    try std.testing.expect(findRangeRecord(plan.range_upserts, 10_001) != null);
    try std.testing.expectEqualStrings("", findRangeRecord(plan.range_upserts, ranges[2].group_id).?.start_key);
}

test "metadata reconciler detects learner membership changes" {
    const current: raft_reconciler.PlacementIntent = .{
        .record = .{ .group_id = 31, .replica_id = 1, .local_node_id = 1 },
        .peer_node_ids = &.{ 1, 2 },
        .learner_node_ids = &.{3},
    };
    var desired = current;
    desired.learner_node_ids = &.{4};

    try std.testing.expect(!placementIntentsEqual(current, desired));
}

fn snapshotBootstrapEqual(
    a: ?@import("../raft/storage/catalog.zig").SnapshotBootstrapRecord,
    b: ?@import("../raft/storage/catalog.zig").SnapshotBootstrapRecord,
) bool {
    if (a == null and b == null) return true;
    if (a == null or b == null) return false;
    return a.?.from_node_id == b.?.from_node_id and
        a.?.term == b.?.term and
        a.?.effectiveFormat() == b.?.effectiveFormat() and
        std.mem.eql(u8, a.?.snapshot_id, b.?.snapshot_id) and
        std.mem.eql(u8, a.?.uri, b.?.uri);
}

test "metadata reconciler normalizes versioned snapshot uri without a new wire tag" {
    const legacy_wire: @import("../raft/storage/catalog.zig").SnapshotBootstrapRecord = .{
        .from_node_id = 7,
        .term = 11,
        .snapshot_id = "snap-91",
        .uri = "http://127.0.0.1:7777/raft/v2/snapshot/fetch/snap-91",
    };
    var explicit = legacy_wire;
    explicit.format = .chunked_manifest_v2;
    try std.testing.expect(snapshotBootstrapEqual(legacy_wire, explicit));
}

fn backupRestoreBootstrapEqual(
    a: ?@import("../raft/storage/catalog.zig").BackupRestoreBootstrapRecord,
    b: ?@import("../raft/storage/catalog.zig").BackupRestoreBootstrapRecord,
) bool {
    if (a == null and b == null) return true;
    if (a == null or b == null) return false;
    return std.mem.eql(u8, a.?.backup_id, b.?.backup_id) and
        std.mem.eql(u8, a.?.artifact_backup_id, b.?.artifact_backup_id) and
        std.mem.eql(u8, a.?.location, b.?.location) and
        std.mem.eql(u8, a.?.snapshot_path, b.?.snapshot_path) and
        std.mem.eql(u8, a.?.connection, b.?.connection) and
        std.mem.eql(u8, a.?.destination_table_name, b.?.destination_table_name) and
        a.?.destination_table_id == b.?.destination_table_id and
        a.?.destination_shard_id == b.?.destination_shard_id and
        a.?.destination_range_id == b.?.destination_range_id and
        a.?.artifact_size_bytes == b.?.artifact_size_bytes and
        std.mem.eql(u8, a.?.artifact_sha256, b.?.artifact_sha256) and
        a.?.native_manifest_size_bytes == b.?.native_manifest_size_bytes and
        std.mem.eql(u8, a.?.native_manifest_sha256, b.?.native_manifest_sha256);
}

fn findPlacementIntent(intents: []const raft_reconciler.PlacementIntent, group_id: u64, local_node_id: u64) ?raft_reconciler.PlacementIntent {
    for (intents) |intent| {
        if (intent.record.group_id == group_id and intent.record.local_node_id == local_node_id) return intent;
    }
    return null;
}

fn rangeCarriesNativeRestoreIdentity(range: table_manager.RangeRecord) bool {
    return range.restore_native_manifest_size_bytes != 0 or
        range.restore_native_manifest_sha256.len != 0;
}

const NativeRestoreCapabilityIndex = struct {
    alloc: std.mem.Allocator,
    capable_store_ids: std.AutoHashMapUnmanaged(u64, u16) = .empty,
    capable_node_ids: std.AutoHashMapUnmanaged(u64, u16) = .empty,
    groups: std.AutoHashMapUnmanaged(u64, GroupTargets) = .empty,

    const GroupTargets = struct {
        required_version: u16 = 1,
        count: usize = 0,
        all_capable: bool = true,
    };

    fn init(
        alloc: std.mem.Allocator,
        stores: []const table_manager.StoreRecord,
        ranges: []const table_manager.RangeRecord,
        placements: []const raft_reconciler.PlacementIntent,
        admission_groups: []const u64,
    ) !NativeRestoreCapabilityIndex {
        var index = NativeRestoreCapabilityIndex{ .alloc = alloc };
        errdefer index.deinit();
        for (stores) |store| {
            try index.capable_store_ids.put(alloc, store.store_id, store.native_generation_restore_version);
            const previous = index.capable_node_ids.get(store.node_id) orelse 0;
            try index.capable_node_ids.put(alloc, store.node_id, @max(previous, store.native_generation_restore_version));
        }
        for (ranges) |range| {
            if (rangeCarriesNativeRestoreIdentity(range))
                try index.groups.put(alloc, range.group_id, .{});
        }
        for (admission_groups) |group_id| {
            const group = try index.groups.getOrPut(alloc, group_id);
            if (!group.found_existing) group.value_ptr.* = .{};
            group.value_ptr.required_version = table_manager.native_generation_restore_finalization_version;
        }
        for (placements) |intent| {
            const targets = index.groups.getPtr(intent.record.group_id) orelse continue;
            targets.count += 1;
            targets.all_capable = targets.all_capable and index.targetCapable(intent);
        }
        return index;
    }

    pub fn deinit(self: *NativeRestoreCapabilityIndex) void {
        self.capable_store_ids.deinit(self.alloc);
        self.capable_node_ids.deinit(self.alloc);
        self.groups.deinit(self.alloc);
        self.* = undefined;
    }

    fn targetCapable(self: *const NativeRestoreCapabilityIndex, intent: raft_reconciler.PlacementIntent) bool {
        const required = (self.groups.get(intent.record.group_id) orelse return true).required_version;
        if (intent.store_id != 0) return (self.capable_store_ids.get(intent.store_id) orelse 0) >= required;
        return (self.capable_node_ids.get(intent.record.local_node_id) orelse 0) >= required;
    }

    fn placementTargetCapable(self: *const NativeRestoreCapabilityIndex, intent: raft_reconciler.PlacementIntent) bool {
        if (!self.groups.contains(intent.record.group_id)) return true;
        return self.targetCapable(intent);
    }

    fn rangeTargetsCapable(self: *const NativeRestoreCapabilityIndex, range: table_manager.RangeRecord) bool {
        const targets = self.groups.get(range.group_id) orelse return !rangeCarriesNativeRestoreIdentity(range);
        // Never publish a native identity before an explicit owner generation
        // exists and every owner can consume it.
        return targets.count != 0 and targets.all_capable;
    }
};

/// Placement planning inherits the mode, but the restore owner normally
/// supplies its payload. Completion can retire the range intent before the
/// final voter gets a persisted placement. Preserve real fetches and retire
/// only an unchanged serving slot backed by a completed range restore.
fn reconcileCompletedRestorePlacement(
    desired: *raft_reconciler.PlacementIntent,
    prior: raft_reconciler.PlacementIntent,
    current: ?table_manager.RangeRecord,
) void {
    const previous = prior.record;
    const record = &desired.record;
    if (record.bootstrap_mode != .fetch_snapshot or previous.bootstrap_mode != .fetch_snapshot or
        record.snapshot_bootstrap != null or record.backup_restore_bootstrap != null or
        record.native_return_plan != null or record.initial_fk_root_generation != 0 or
        record.group_id != previous.group_id or record.local_node_id != previous.local_node_id or
        record.replica_id != previous.replica_id or desired.store_id != prior.store_id) return;

    // Keep the original source when a fetch cannot be retired. The planner
    // borrows this data until clonePlacementIntent owns the proposed record.
    record.snapshot_bootstrap = previous.snapshot_bootstrap;
    record.backup_restore_bootstrap = previous.backup_restore_bootstrap;
    if (previous.snapshot_bootstrap != null or previous.native_return_plan != null or previous.initial_fk_root_generation != 0 or
        prior.serving_state != .serving or desired.serving_state != .serving or
        prior.learner_node_ids.len != 0 or desired.learner_node_ids.len != 0 or
        prior.relocation_generation != 0 or desired.relocation_generation != 0 or
        desired.relocation_source_node_id != 0 or desired.relocation_source_store_id != 0 or desired.relocation_applied_sequence != 0 or
        prior.relocation_source_node_id != 0 or prior.relocation_source_store_id != 0 or prior.relocation_applied_sequence != 0 or
        !std.mem.eql(u64, prior.peer_node_ids, desired.peer_node_ids)) return;

    const range = current orelse return;
    if (range.group_id != record.group_id or range.restore_backup_id.len != 0 or range.restore_artifact_backup_id.len != 0 or
        range.restore_location.len != 0 or range.restore_snapshot_path.len != 0 or range.restore_connection.len != 0 or
        range.restore_artifact_size_bytes != 0 or range.restore_artifact_sha256.len != 0 or
        range.restore_native_manifest_size_bytes != 0 or range.restore_native_manifest_sha256.len != 0 or
        std.mem.eql(u8, &range.completed_restore_fingerprint, &table_manager.empty_restore_completion_fingerprint)) return;
    if (previous.backup_restore_bootstrap) |backup| {
        if (!table_manager.rangeRestoreCompletionMatches(range, backup.backup_id, backup.artifact_backup_id, backup.location)) return;
        if (backup.destination_table_id != 0 and (backup.destination_table_id != range.table_id or
            backup.destination_shard_id != table_manager.rangeDocIdentityShardId(range) or
            backup.destination_range_id != table_manager.rangeDocIdentityRangeId(range))) return;
    }
    record.bootstrap_mode = .persisted;
    record.backup_restore_bootstrap = null;
}

test "metadata reconciler retires only completed serving restore fetches" {
    const t = std.testing;
    const slot: raft_reconciler.PlacementIntent = .{
        .record = .{ .group_id = 4901, .replica_id = 1, .local_node_id = 5, .bootstrap_mode = .fetch_snapshot },
        .peer_node_ids = &.{ 4, 5, 6 },
        .store_id = 5,
        .serving_state = .serving,
    };
    var range = table_manager.RangeRecord{ .table_id = 490, .group_id = 4901, .start_key = "", .end_key = null };
    var desired = slot;
    reconcileCompletedRestorePlacement(&desired, slot, range);
    try t.expectEqual(.fetch_snapshot, desired.record.bootstrap_mode);
    range.completed_restore_fingerprint = table_manager.restoreCompletionFingerprint("backup", "artifact", "repo");

    // A prior planning round may have dropped the payload alone.
    reconcileCompletedRestorePlacement(&desired, slot, range);
    try t.expectEqual(.persisted, desired.record.bootstrap_mode);
    var prior = slot;
    prior.record.backup_restore_bootstrap = .{
        .backup_id = "backup",
        .artifact_backup_id = "other",
        .location = "repo",
        .snapshot_path = "range",
        .connection = "local",
        .artifact_size_bytes = 1,
        .artifact_sha256 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    };
    desired = slot;
    reconcileCompletedRestorePlacement(&desired, prior, range);
    try t.expectEqual(.fetch_snapshot, desired.record.bootstrap_mode);
    try t.expectEqualStrings("other", desired.record.backup_restore_bootstrap.?.artifact_backup_id);
    prior.record.backup_restore_bootstrap.?.artifact_backup_id = "artifact";
    desired = slot;
    reconcileCompletedRestorePlacement(&desired, prior, range);
    try t.expectEqual(.persisted, desired.record.bootstrap_mode);
    try t.expect(desired.record.backup_restore_bootstrap == null);

    prior = slot;
    prior.record.snapshot_bootstrap = .{ .from_node_id = 4, .snapshot_id = "learner" };
    desired = slot;
    reconcileCompletedRestorePlacement(&desired, prior, range);
    try t.expectEqual(.fetch_snapshot, desired.record.bootstrap_mode);
    try t.expect(desired.record.snapshot_bootstrap != null);
    prior = slot;
    prior.serving_state = .replaying;
    prior.learner_node_ids = &.{5};
    desired = slot;
    reconcileCompletedRestorePlacement(&desired, prior, range);
    try t.expectEqual(.fetch_snapshot, desired.record.bootstrap_mode);
    range.restore_backup_id = "new";
    desired = slot;
    reconcileCompletedRestorePlacement(&desired, slot, range);
    try t.expectEqual(.fetch_snapshot, desired.record.bootstrap_mode);
}

fn normalizeRestoreBootstrapIntent(
    restores: *const RestoreReadiness,
    intent: raft_reconciler.PlacementIntent,
) raft_reconciler.PlacementIntent {
    const owner = restores.active.getPtr(intent.record.group_id) orelse return intent;
    const range = owner.range;
    var effective = intent;
    effective.record.snapshot_bootstrap = null;
    if (restores.stage(range, intent.record.local_node_id) != .pending) {
        effective.record.bootstrap_mode = .persisted;
        effective.record.backup_restore_bootstrap = null;
    } else {
        effective.record.bootstrap_mode = .fetch_snapshot;
        effective.record.backup_restore_bootstrap = .{
            .destination_table_name = owner.table_name,
            .destination_table_id = range.table_id,
            .destination_shard_id = table_manager.rangeDocIdentityShardId(range.*),
            .destination_range_id = table_manager.rangeDocIdentityRangeId(range.*),
            .backup_id = range.restore_backup_id,
            .artifact_backup_id = range.restore_artifact_backup_id,
            .location = range.restore_location,
            .snapshot_path = range.restore_snapshot_path,
            .connection = range.restore_connection,
            .artifact_size_bytes = range.restore_artifact_size_bytes,
            .artifact_sha256 = range.restore_artifact_sha256,
            .native_manifest_size_bytes = range.restore_native_manifest_size_bytes,
            .native_manifest_sha256 = range.restore_native_manifest_sha256,
        };
    }
    return effective;
}

fn effectivePlacementIntent(
    restores: *const RestoreReadiness,
    evidence: *const StoreEvidenceIndex,
    intent: raft_reconciler.PlacementIntent,
) raft_reconciler.PlacementIntent {
    var effective = normalizeRestoreBootstrapIntent(restores, intent);
    const existing = evidence.placementForMember(effective.record.group_id, effective.record.local_node_id);
    const has_current_group = evidence.placementCount(effective.record.group_id) > 0;
    if (!has_current_group) {
        effective.serving_state = .serving;
        return effective;
    }

    const watermark = evidence.relocationWatermark(effective.record.group_id);
    if (existing) |current_intent| {
        effective.record.metadata_version = current_intent.record.metadata_version;
        effective.relocation_generation = current_intent.relocation_generation;
        if (effective.relocation_generation == 0 and current_intent.serving_state != .serving) {
            effective.relocation_generation = current_intent.record.metadata_version + 1;
        }
        if (effective.relocation_source_node_id == 0) effective.relocation_source_node_id = current_intent.relocation_source_node_id;
        if (effective.relocation_source_store_id == 0) effective.relocation_source_store_id = current_intent.relocation_source_store_id;
        if (current_intent.relocation_doc_count_watermark > effective.relocation_doc_count_watermark) effective.relocation_doc_count_watermark = current_intent.relocation_doc_count_watermark;
        if (current_intent.relocation_disk_bytes_watermark > effective.relocation_disk_bytes_watermark) effective.relocation_disk_bytes_watermark = current_intent.relocation_disk_bytes_watermark;
        effective.relocation_target_sequence = current_intent.relocation_target_sequence;
        effective.relocation_applied_sequence = current_intent.relocation_applied_sequence;
        applyRelocationWatermark(&effective, watermark);

        effective.serving_state = switch (current_intent.serving_state) {
            // A serving replica already passed cutover. Disk size can
            // change on every compaction or split copy. Never bump the
            // signed placement version for capacity telemetry alone.
            // Persist the logical floor even if reports disappear later.
            .serving => blk: {
                effective.relocation_disk_bytes_watermark = current_intent.relocation_disk_bytes_watermark;
                break :blk .serving;
            },
            .draining => .serving,
            // Promotion is monotonic as well. A cutover-ready replica may
            // already be a committed voter by the time a transiently missing
            // or stale status sample is reconciled. Reclassifying it as a
            // learner would request an invalid voter demotion and can stall
            // the relocation indefinitely. Keep it non-serving until stable
            // membership is proved, but never move it backwards.
            .cutover_ready => if (relocationTargetReady(evidence, effective)) .serving else .cutover_ready,
            .planned, .bootstrapping, .replaying, .retiring => relocationTargetServingState(evidence, effective),
        };
        return effective;
    }

    applyRelocationWatermark(&effective, watermark);
    effective.serving_state = relocationTargetServingState(evidence, effective);
    if (effective.serving_state == .serving) return effective;
    if (effective.relocation_generation == 0) effective.relocation_generation = watermark.generation_hint;
    if (effective.relocation_source_node_id == 0) {
        if (evidence.relocationSource(effective.record.group_id)) |source| {
            effective.relocation_source_node_id = source.record.local_node_id;
            effective.relocation_source_store_id = source.store_id;
        }
    }
    return effective;
}

const RelocationWatermark = struct {
    has_base_status: bool = false,
    doc_count: u64 = 0,
    disk_bytes: u64 = 0,
    raft_target_index: u64 = 0,
    generation_hint: u64 = 1,
    has_visible_data: bool = false,
};

fn applyRelocationWatermark(intent: *raft_reconciler.PlacementIntent, watermark: RelocationWatermark) void {
    if (!watermark.has_visible_data) {
        intent.relocation_doc_count_watermark = 0;
        intent.relocation_disk_bytes_watermark = 0;
        return;
    }
    if (intent.relocation_doc_count_watermark < watermark.doc_count) intent.relocation_doc_count_watermark = watermark.doc_count;
    if (intent.relocation_disk_bytes_watermark < watermark.disk_bytes) intent.relocation_disk_bytes_watermark = watermark.disk_bytes;
    // Capture the source's committed apply boundary once. Chasing a moving
    // leader on every reconciliation can starve relocation under sustained
    // writes. Document count remains a logical cross-check; disk bytes are
    // retained for capacity telemetry only because compaction can make an
    // equivalent target generation physically smaller than its source.
    if (intent.relocation_target_sequence == 0) intent.relocation_target_sequence = watermark.raft_target_index;
}

fn relocationStatusHasVisibleDocuments(doc_count: u64) bool {
    return doc_count > 0;
}

fn relocationTargetServingState(
    evidence: *const StoreEvidenceIndex,
    intent: raft_reconciler.PlacementIntent,
) raft_reconciler.PlacementServingState {
    if (relocationTargetReady(evidence, intent)) return .serving;
    if (relocationTargetDataReady(evidence, intent)) return .cutover_ready;
    if (relocationTargetHasDataReport(evidence, intent)) return .replaying;
    return .bootstrapping;
}

fn relocationTargetReady(evidence: *const StoreEvidenceIndex, intent: raft_reconciler.PlacementIntent) bool {
    return relocationTargetCutoverReady(evidence, intent);
}

fn relocationTargetDataReady(evidence: *const StoreEvidenceIndex, intent: raft_reconciler.PlacementIntent) bool {
    if (evidence.placementMemberAmbiguous(intent.record.group_id, intent.record.local_node_id)) return false;
    const store = evidence.storeForIntent(intent) orelse return false;
    if (!store.live or !std.mem.eql(u8, store.health_class, "healthy")) return false;
    const status = evidence.statusForStore(intent.record.group_id, store.store_id) orelse return false;
    if (status.relocation_generation != intent.relocation_generation) return false;
    if (status.transition_pending) return false;
    if (status.replay_required and !status.replay_caught_up) return false;
    if (intent.relocation_target_sequence != 0 and status.raft_applied_index < intent.relocation_target_sequence)
        return false;
    if (status.doc_count >= intent.relocation_doc_count_watermark) return true;

    // Deletes can lower the visible count after the source watermark was
    // sampled. Require an independent placement at the exact same applied
    // prefix. Neither a newer timestamp nor log progress alone proves that
    // the target installed the document generation.
    if (intent.record.bootstrap_mode != .persisted or intent.relocation_source_node_id == 0 or
        intent.relocation_target_sequence == 0 or !status.voter_set_known or status.joint_consensus or
        evidence.isQuePaxaPlacement(intent.record.group_id)) return false;
    var confirmed = false;
    for (intent.peer_node_ids) |node_id| {
        if (node_id == intent.record.local_node_id) continue;
        const peer = evidence.placementForMember(intent.record.group_id, node_id) orelse continue;
        if (peer.serving_state != .serving and peer.serving_state != .draining) continue;
        const peer_store = evidence.storeForIntent(peer) orelse continue;
        if (peer_store.store_id == store.store_id or !healthyStore(peer_store.*)) continue;
        const report = evidence.statusForIntent(peer) orelse continue;
        if (report.relocation_generation != peer.relocation_generation or !report.local_voter or
            report.transition_pending or (report.replay_required and !report.replay_caught_up) or
            report.raft_applied_index != status.raft_applied_index or report.joint_consensus or
            !report.voter_set_known or !std.mem.eql(u8, &report.voter_set_fingerprint, &status.voter_set_fingerprint)) continue;
        if (report.doc_count != status.doc_count or report.empty != status.empty) return false;
        confirmed = true;
    }
    return confirmed;
}

fn relocationTargetCutoverReady(evidence: *const StoreEvidenceIndex, intent: raft_reconciler.PlacementIntent) bool {
    if (!relocationTargetDataReady(evidence, intent)) return false;
    const status = evidence.statusForIntent(intent) orelse return false;
    // Ordinary replica relocation is complete when Raft has promoted the
    // target into a stable voter set and its document generation satisfies
    // the source watermark. Membership alone only proves Raft-log
    // convergence; document storage is installed through a separate
    // generation transition and may still be staging.
    return status.local_voter and
        !status.joint_consensus and
        voterSetMatchesIntent(status.*, intent);
}

fn relocationTargetHasDataReport(evidence: *const StoreEvidenceIndex, intent: raft_reconciler.PlacementIntent) bool {
    const store = evidence.storeForIntent(intent) orelse return false;
    return evidence.hasDataReport(intent.record.group_id, store.store_id);
}

pub const StoreEvidenceIndex = struct {
    const StoreGroupEvidence = struct {
        status: ?*const table_manager.GroupStatusReport = null,
        status_ambiguous: bool = false,
        runtime_reported: bool = false,
    };

    const PlacementTopology = struct {
        // All intents contribute to the count. Retain the first source at
        // the best serving rank, even when membership is ambiguous.
        relocation_source: *const raft_reconciler.PlacementIntent,
        member_count: usize = 0,
        quepaxa: bool = false,
        quepaxa_nodes: [initial_placement.max_hosted_voters]u64 = @splat(0),
        voter_count: usize = 0,
        voter_set_fingerprint: table_manager.VoterSetFingerprint = @as([table_manager.voter_set_fingerprint_len]u8, @splat(0)),
        initialized: bool = false,
        ambiguous: bool = false,
    };

    alloc: std.mem.Allocator,
    draining_nodes: std.AutoHashMapUnmanaged(u64, void) = .empty,
    stores_by_id: std.AutoHashMapUnmanaged(u64, ?*const table_manager.StoreRecord) = .empty,
    stores_by_node: std.AutoHashMapUnmanaged(u64, ?*const table_manager.StoreRecord) = .empty,
    reports_by_store_group: std.AutoHashMapUnmanaged(u128, StoreGroupEvidence) = .empty,
    merged_status_by_group: std.AutoHashMapUnmanaged(u64, *const MergedGroupStatus) = .empty,
    placement_by_member: std.AutoHashMapUnmanaged(u128, ?*const raft_reconciler.PlacementIntent) = .empty,
    placement_topology_by_group: std.AutoHashMapUnmanaged(u64, PlacementTopology) = .empty,
    relocation_watermark_by_group: std.AutoHashMapUnmanaged(u64, RelocationWatermark) = .empty,

    pub fn init(alloc: std.mem.Allocator, current: CurrentMetadataState) !StoreEvidenceIndex {
        var self = StoreEvidenceIndex{ .alloc = alloc };
        errdefer self.deinit();
        try self.merged_status_by_group.ensureTotalCapacity(
            alloc,
            @intCast(current.merged_group_statuses.len),
        );
        for (current.merged_group_statuses) |*status| {
            const entry = self.merged_status_by_group.getOrPutAssumeCapacity(status.group_id);
            if (entry.found_existing) return error.DuplicateMergedGroupStatus;
            entry.value_ptr.* = status;
        }
        for (current.nodes) |node| {
            if (!table_manager.nodeLifecycleActive(node.lifecycle))
                try self.draining_nodes.put(alloc, node.node_id, {});
        }
        for (current.stores) |*store| {
            const by_id = try self.stores_by_id.getOrPut(alloc, store.store_id);
            by_id.value_ptr.* = if (by_id.found_existing) null else store;
            const by_node = try self.stores_by_node.getOrPut(alloc, store.node_id);
            by_node.value_ptr.* = if (by_node.found_existing) null else store;
            for (store.group_statuses) |*status| {
                const entry = try self.reports_by_store_group.getOrPut(alloc, placementStoreKey(status.group_id, store.store_id));
                if (!entry.found_existing) entry.value_ptr.* = .{};
                if (entry.value_ptr.status != null or entry.value_ptr.status_ambiguous) {
                    entry.value_ptr.status = null;
                    entry.value_ptr.status_ambiguous = true;
                } else {
                    entry.value_ptr.status = status;
                }
            }
            for (store.runtime_statuses) |status| {
                const entry = try self.reports_by_store_group.getOrPut(alloc, placementStoreKey(status.group_id, store.store_id));
                if (!entry.found_existing) entry.value_ptr.* = .{};
                entry.value_ptr.runtime_reported = true;
            }
        }
        for (current.placement_intents) |*intent| {
            const member = try self.placement_by_member.getOrPut(alloc, placementNodeKey(intent.record.group_id, intent.record.local_node_id));
            member.value_ptr.* = if (member.found_existing) null else intent;
            const topology_entry = try self.placement_topology_by_group.getOrPut(
                alloc,
                intent.record.group_id,
            );
            const topology = topology_entry.value_ptr;
            if (!topology_entry.found_existing) {
                topology.* = .{ .relocation_source = intent };
            } else if (relocationSourceRank(intent.serving_state) > relocationSourceRank(topology.relocation_source.serving_state)) {
                topology.relocation_source = intent;
            }
            if (intent.record.bootstrap_mode == .quepaxa_genesis) topology.quepaxa = true;
            if (topology.member_count < topology.quepaxa_nodes.len and
                intent.record.bootstrap_mode == .quepaxa_genesis and intent.serving_state == .serving and
                intent.store_id != 0 and intent.record.metadata_version != 0 and intent.learner_node_ids.len == 0)
            {
                topology.quepaxa_nodes[topology.member_count] = intent.record.local_node_id;
            }
            topology.member_count += 1;
            if (member.found_existing) topology.ambiguous = true;
            const voter_count = table_manager.normalizedVoterCount(
                intent.peer_node_ids,
                intent.record.local_node_id,
            );
            const fingerprint = table_manager.voterSetFingerprint(
                intent.peer_node_ids,
                intent.record.local_node_id,
            );
            if (!topology.initialized) {
                topology.initialized = true;
                topology.voter_count = voter_count;
                topology.voter_set_fingerprint = fingerprint;
            } else if (topology.voter_count != voter_count or
                !std.mem.eql(
                    u8,
                    &topology.voter_set_fingerprint,
                    &fingerprint,
                ))
            {
                topology.ambiguous = true;
            }

            const watermark = try self.relocation_watermark_by_group.getOrPut(alloc, intent.record.group_id);
            if (!watermark.found_existing) watermark.value_ptr.* = .{};
            mergePlacementWatermark(watermark.value_ptr, intent.*);
        }
        try self.buildRelocationWatermarks(current);
        return self;
    }

    pub fn deinit(self: *StoreEvidenceIndex) void {
        self.draining_nodes.deinit(self.alloc);
        self.stores_by_id.deinit(self.alloc);
        self.stores_by_node.deinit(self.alloc);
        self.reports_by_store_group.deinit(self.alloc);
        self.merged_status_by_group.deinit(self.alloc);
        self.placement_by_member.deinit(self.alloc);
        self.placement_topology_by_group.deinit(self.alloc);
        self.relocation_watermark_by_group.deinit(self.alloc);
        self.* = undefined;
    }

    // Match placementTargetDrainRequestedTxn. Only a store-bound intent
    // observes its store header. The committed node lifecycle fences both
    // kinds, including legacy replicas with no store status channel.
    fn placementTargetDrainRequested(self: *const StoreEvidenceIndex, intent: raft_reconciler.PlacementIntent) bool {
        if (self.draining_nodes.contains(intent.record.local_node_id)) return true;
        if (intent.store_id == 0) return false;
        const store = self.storeForIntent(intent) orelse return false;
        return store.drain_requested;
    }

    fn storeForIntent(self: *const StoreEvidenceIndex, intent: raft_reconciler.PlacementIntent) ?*const table_manager.StoreRecord {
        const resolved = if (intent.store_id != 0)
            self.stores_by_id.get(intent.store_id) orelse return null
        else
            self.stores_by_node.get(intent.record.local_node_id) orelse return null;
        const store = resolved orelse return null;
        return if (store.node_id == intent.record.local_node_id) store else null;
    }

    fn statusForStore(self: *const StoreEvidenceIndex, group_id: u64, store_id: u64) ?*const table_manager.GroupStatusReport {
        const evidence = self.reports_by_store_group.get(placementStoreKey(group_id, store_id)) orelse return null;
        if (evidence.status_ambiguous) return null;
        return evidence.status;
    }

    fn mergedStatus(self: *const StoreEvidenceIndex, current: CurrentMetadataState, group_id: u64) ?MergedGroupStatus {
        if (current.merged_group_statuses.len == 0) {
            return mergedGroupStatus(current, group_id);
        }
        return (self.merged_status_by_group.get(group_id) orelse return null).*;
    }

    fn statusForIntent(self: *const StoreEvidenceIndex, intent: raft_reconciler.PlacementIntent) ?*const table_manager.GroupStatusReport {
        const store = self.storeForIntent(intent) orelse return null;
        return self.statusForStore(intent.record.group_id, store.store_id);
    }

    fn placementForMember(self: *const StoreEvidenceIndex, group_id: u64, node_id: u64) ?raft_reconciler.PlacementIntent {
        const intent = (self.placement_by_member.get(placementNodeKey(group_id, node_id)) orelse return null) orelse return null;
        return intent.*;
    }

    fn placementMemberAmbiguous(self: *const StoreEvidenceIndex, group_id: u64, node_id: u64) bool {
        const intent = self.placement_by_member.get(placementNodeKey(group_id, node_id)) orelse return false;
        return intent == null;
    }

    fn placementCount(self: *const StoreEvidenceIndex, group_id: u64) usize {
        const topology = self.placement_topology_by_group.getPtr(group_id) orelse return 0;
        return topology.member_count;
    }

    fn hasFullHealthyPlacement(
        self: *const StoreEvidenceIndex,
        group_id: u64,
        status: MergedGroupStatus,
    ) bool {
        const topology = self.placement_topology_by_group.getPtr(group_id) orelse return false;
        if (!topology.initialized or topology.ambiguous or topology.member_count == 0) return false;
        if (topology.voter_count != topology.member_count or
            topology.voter_count > std.math.maxInt(u16))
        {
            return false;
        }
        const expected_count: u16 = @intCast(topology.voter_count);
        return status.leader_known and
            status.readiness_from_leader and
            status.voter_count_known and
            status.voter_set_known and
            status.voter_count == expected_count and
            status.healthy_voter_reports == expected_count and
            std.mem.eql(
                u8,
                &status.voter_set_fingerprint,
                &topology.voter_set_fingerprint,
            );
    }

    pub fn isQuePaxaPlacement(self: *const StoreEvidenceIndex, group_id: u64) bool {
        const topology = self.placement_topology_by_group.getPtr(group_id) orelse return false;
        return topology.quepaxa;
    }

    // Merged readiness can reflect a different voter. A replica that has
    // not finished replay cannot contribute to either engine's ready set.
    fn freshVoterReport(report: *const table_manager.GroupStatusReport, relocation_generation: u64, config: Reconciler.Config, now_ms: u64) bool {
        return report.relocation_generation == relocation_generation and report.local_voter and
            !report.joint_consensus and !report.transition_pending and
            (!report.replay_required or report.replay_caught_up) and
            observationFresh(config, report.updated_at_millis, now_ms);
    }

    /// Count each placed voter once at its current relocation generation.
    /// A merged status alone can outlive a move, including a move back to the
    /// original store. Only the current leader and a fresh majority qualify.
    pub fn hasFreshRaftQuorum(
        self: *const StoreEvidenceIndex,
        intents: []const raft_reconciler.PlacementIntent,
        status: MergedGroupStatus,
        config: Reconciler.Config,
        now_ms: u64,
    ) bool {
        const topology = self.placement_topology_by_group.getPtr(status.group_id) orelse return false;
        if (topology.quepaxa or !topology.initialized or topology.ambiguous or topology.member_count == 0 or
            topology.voter_count != topology.member_count or !status.leader_known or status.leader_store_id == 0)
            return false;
        if ((status.voter_count_known and status.voter_count != topology.voter_count) or
            (status.voter_set_known and !std.meta.eql(status.voter_set_fingerprint, topology.voter_set_fingerprint)))
            return false;
        var leader = false;
        var healthy: usize = 0;
        for (intents) |intent| {
            if (intent.record.group_id != status.group_id) continue;
            if (intent.record.bootstrap_mode == .quepaxa_genesis or intent.serving_state != .serving) return false;
            const store = self.storeForIntent(intent) orelse continue;
            if (!healthyStore(store.*) or store.drain_requested) continue;
            const report = self.statusForStore(status.group_id, store.store_id) orelse continue;
            if (!freshVoterReport(report, intent.relocation_generation, config, now_ms) or
                (report.voter_count != 0 and report.voter_count != topology.voter_count) or
                (report.voter_set_known and !std.meta.eql(report.voter_set_fingerprint, topology.voter_set_fingerprint)))
                continue;
            if (store.store_id == status.leader_store_id and report.local_leader) leader = true;
            healthy += 1;
        }
        return leader and healthy >= topology.voter_count / 2 + 1;
    }

    pub fn hasFreshQuePaxaPlacement(self: *const StoreEvidenceIndex, group_id: u64, config: Reconciler.Config, now_ms: u64) bool {
        return self.freshQuePaxaVoters(group_id, config, now_ms, false);
    }

    pub fn hasFreshQuePaxaQuorum(self: *const StoreEvidenceIndex, group_id: u64, config: Reconciler.Config, now_ms: u64) bool {
        return self.freshQuePaxaVoters(group_id, config, now_ms, true);
    }

    fn freshQuePaxaVoters(self: *const StoreEvidenceIndex, group_id: u64, config: Reconciler.Config, now_ms: u64, quorum_only: bool) bool {
        const topology = self.placement_topology_by_group.getPtr(group_id) orelse return false;
        if (!topology.quepaxa or topology.ambiguous or !initial_placement.supportsHostedVoterCount(topology.member_count) or
            topology.voter_count != topology.member_count) return false;
        const nodes = topology.quepaxa_nodes[0..topology.member_count];
        const fingerprint = table_manager.voterSetFingerprint(nodes, null);
        if (!std.mem.eql(u8, &fingerprint, &topology.voter_set_fingerprint)) return false;
        var healthy: usize = 0;
        for (nodes) |node_id| {
            if (node_id == 0) return false;
            const intent = self.placementForMember(group_id, node_id) orelse return false;
            const store = self.storeForIntent(intent) orelse continue;
            if (!healthyStore(store.*) or store.drain_requested) continue;
            const report = self.statusForStore(group_id, store.store_id) orelse continue;
            if (!freshVoterReport(report, intent.relocation_generation, config, now_ms) or
                report.local_leader or report.raft_term != 0 or !report.voter_set_known or
                report.voter_count != nodes.len or !std.mem.eql(u8, &report.voter_set_fingerprint, &fingerprint))
                continue;
            healthy += 1;
        }
        return healthy >= if (quorum_only) nodes.len / 2 + 1 else nodes.len;
    }

    /// A forced scan may only consume its level-trigger after every placed
    /// voter has published observations at or after the request. Without this
    /// barrier, a reconcile snapshot can acknowledge an under-threshold view
    /// while a newer oversized report is still being projected, permanently
    /// losing the operator's one-shot request when shard allocation is disabled.
    fn hasFullHealthyPlacementObservedFor(
        self: *const StoreEvidenceIndex,
        current: CurrentMetadataState,
        group_id: u64,
        request: reallocation_request.ReallocationRequestRecord,
    ) bool {
        var saw_placement = false;
        for (current.placement_intents) |intent| {
            if (intent.record.group_id != group_id) continue;
            saw_placement = true;
            const store = self.storeForIntent(intent) orelse return false;
            if (!healthyStore(store.*)) return false;
            const evidence = self.reports_by_store_group.get(
                placementStoreKey(group_id, store.store_id),
            ) orelse return false;
            if (evidence.status_ambiguous) return false;
            const status = evidence.status orelse return false;
            // Legacy reporters fail closed. Their timestamps may use a
            // different clock domain from the request, and wall clocks across
            // hosts are not a causal ordering. The durable request remains
            // pending through a rolling upgrade until every placed voter can
            // echo the exact request ID.
            if (status.observed_reallocation_request_id != request.request_id) return false;
        }
        return saw_placement;
    }

    fn relocationSource(self: *const StoreEvidenceIndex, group_id: u64) ?raft_reconciler.PlacementIntent {
        const topology = self.placement_topology_by_group.getPtr(group_id) orelse return null;
        return topology.relocation_source.*;
    }

    fn relocationWatermark(self: *const StoreEvidenceIndex, group_id: u64) RelocationWatermark {
        return self.relocation_watermark_by_group.get(group_id) orelse .{};
    }

    fn hasDataReport(self: *const StoreEvidenceIndex, group_id: u64, store_id: u64) bool {
        const evidence = self.reports_by_store_group.get(placementStoreKey(group_id, store_id)) orelse return false;
        return evidence.status != null or evidence.status_ambiguous or evidence.runtime_reported;
    }

    fn buildRelocationWatermarks(self: *StoreEvidenceIndex, current: CurrentMetadataState) !void {
        if (current.merged_group_statuses.len > 0) {
            for (current.merged_group_statuses) |status| {
                const watermark = try self.watermarkPtr(status.group_id);
                watermark.has_base_status = true;
                mergeObservedWatermark(watermark, status.doc_count, status.disk_bytes, status.updated_at_millis, true);
            }
        } else {
            var latest_by_group = std.AutoHashMapUnmanaged(u64, *const table_manager.GroupStatusReport).empty;
            defer latest_by_group.deinit(self.alloc);
            for (current.stores) |*store| {
                if (!healthyStore(store.*)) continue;
                for (store.group_statuses) |*status| {
                    const entry = try latest_by_group.getOrPut(self.alloc, status.group_id);
                    if (!entry.found_existing or status.updated_at_millis >= entry.value_ptr.*.updated_at_millis) {
                        entry.value_ptr.* = status;
                    }
                }
            }
            var latest_it = latest_by_group.iterator();
            while (latest_it.next()) |entry| {
                const status = entry.value_ptr.*;
                const watermark = try self.watermarkPtr(status.group_id);
                watermark.has_base_status = true;
                mergeObservedWatermark(watermark, status.doc_count, status.disk_bytes, status.updated_at_millis, true);
            }
        }

        for (current.stores) |*store| {
            if (!healthyStore(store.*)) continue;
            for (store.runtime_statuses) |status| {
                // Only a merged or latest group status admits runtime evidence.
                // The maxima commute, so fold directly into that group's entry.
                const watermark = self.relocation_watermark_by_group.getPtr(status.group_id) orelse continue;
                if (!watermark.has_base_status) continue;
                mergeObservedWatermark(
                    watermark,
                    status.doc_count,
                    status.disk_bytes,
                    @divTrunc(status.updated_at_ns, std.time.ns_per_ms),
                    true,
                );
            }
        }

        // Exact placement-owned reports can advance relocation. Reports from a
        // sibling store on the same node, duplicate store identity, or duplicate
        // placement member remain visible for diagnostics but cannot authorize
        // a generation transition.
        for (current.stores) |*store| {
            if (!healthyStore(store.*)) continue;
            for (store.group_statuses) |status| {
                const intent = self.placementForMember(status.group_id, store.node_id) orelse continue;
                const placement_store = self.storeForIntent(intent) orelse continue;
                if (placement_store != store or status.relocation_generation != intent.relocation_generation) continue;
                const watermark = try self.watermarkPtr(status.group_id);
                mergeObservedWatermark(watermark, status.doc_count, status.disk_bytes, status.updated_at_millis, true);
                if ((intent.serving_state == .serving or intent.serving_state == .draining) and
                    status.raft_applied_index > watermark.raft_target_index)
                {
                    watermark.raft_target_index = status.raft_applied_index;
                }
            }
            for (store.runtime_statuses) |status| {
                const intent = self.placementForMember(status.group_id, store.node_id) orelse continue;
                const placement_store = self.storeForIntent(intent) orelse continue;
                if (placement_store != store) continue;
                const watermark = try self.watermarkPtr(status.group_id);
                mergeObservedWatermark(watermark, status.doc_count, status.disk_bytes, 0, false);
            }
        }
    }

    fn watermarkPtr(self: *StoreEvidenceIndex, group_id: u64) !*RelocationWatermark {
        const entry = try self.relocation_watermark_by_group.getOrPut(self.alloc, group_id);
        if (!entry.found_existing) entry.value_ptr.* = .{};
        return entry.value_ptr;
    }
};

fn healthyStore(store: table_manager.StoreRecord) bool {
    return store.live and std.mem.eql(u8, store.health_class, "healthy");
}

fn relocationSourceRank(state: raft_reconciler.PlacementServingState) u8 {
    return switch (state) {
        .serving => 4,
        .draining => 3,
        .retiring => 2,
        else => 1,
    };
}

fn mergePlacementWatermark(watermark: *RelocationWatermark, intent: raft_reconciler.PlacementIntent) void {
    if (intent.relocation_doc_count_watermark > 0) watermark.has_visible_data = true;
    if (intent.relocation_doc_count_watermark > watermark.doc_count) watermark.doc_count = intent.relocation_doc_count_watermark;
    if (intent.relocation_doc_count_watermark > 0 and intent.relocation_disk_bytes_watermark > watermark.disk_bytes)
        watermark.disk_bytes = intent.relocation_disk_bytes_watermark;
    if (intent.relocation_generation >= watermark.generation_hint) watermark.generation_hint = intent.relocation_generation +| 1;
}

fn mergeObservedWatermark(
    watermark: *RelocationWatermark,
    doc_count: u64,
    disk_bytes: u64,
    updated_at_millis: u64,
    include_generation_hint: bool,
) void {
    if (relocationStatusHasVisibleDocuments(doc_count)) watermark.has_visible_data = true;
    if (doc_count > watermark.doc_count) watermark.doc_count = doc_count;
    if (relocationStatusHasVisibleDocuments(doc_count) and disk_bytes > watermark.disk_bytes) watermark.disk_bytes = disk_bytes;
    if (include_generation_hint and updated_at_millis >= watermark.generation_hint) watermark.generation_hint = updated_at_millis +| 1;
}

const MembershipTransitionIndex = struct {
    const GroupState = struct {
        current_count: usize = 0,
        desired_count: usize = 0,
        desired_fingerprint: ?table_manager.VoterSetFingerprint = null,
        desired_voter_count: usize = 0,
        desired_consistent: bool = true,
        desired_ready: bool = true,
        expanded_leader: bool = false,
        representative_desired: ?*const raft_reconciler.PlacementIntent = null,
        needs_expansion: bool = false,
        latched_final_peers: ?[]const u64 = null,
        latched_fingerprint: ?table_manager.VoterSetFingerprint = null,
        latched_voter_count: usize = 0,
        latched_valid: bool = true,
    };

    alloc: std.mem.Allocator,
    groups: std.AutoHashMapUnmanaged(u64, GroupState) = .empty,
    desired_by_member: std.AutoHashMapUnmanaged(u128, *const raft_reconciler.PlacementIntent) = .empty,
    evidence: *const StoreEvidenceIndex,

    fn init(
        alloc: std.mem.Allocator,
        current: CurrentMetadataState,
        desired: []const raft_reconciler.PlacementIntent,
        evidence: *const StoreEvidenceIndex,
    ) !MembershipTransitionIndex {
        var self = MembershipTransitionIndex{
            .alloc = alloc,
            .evidence = evidence,
        };
        errdefer self.deinit();

        for (current.placement_intents) |*intent| {
            const state = try self.groupState(intent.record.group_id);
            state.current_count += 1;
        }
        for (desired) |*intent| {
            try self.desired_by_member.put(alloc, placementNodeKey(intent.record.group_id, intent.record.local_node_id), intent);
            const state = try self.groupState(intent.record.group_id);
            state.desired_count += 1;
            if (state.representative_desired == null) state.representative_desired = intent;
            const fingerprint = table_manager.voterSetFingerprint(intent.peer_node_ids, intent.record.local_node_id);
            const voter_count = table_manager.normalizedVoterCount(intent.peer_node_ids, intent.record.local_node_id);
            if (state.desired_fingerprint) |expected| {
                if (!std.mem.eql(u8, &expected, &fingerprint) or state.desired_voter_count != voter_count)
                    state.desired_consistent = false;
            } else {
                state.desired_fingerprint = fingerprint;
                state.desired_voter_count = voter_count;
            }
        }
        for (current.placement_intents) |*intent| {
            if (!self.desired_by_member.contains(placementNodeKey(intent.record.group_id, intent.record.local_node_id)))
                self.groups.getPtr(intent.record.group_id).?.needs_expansion = true;
            if (intent.serving_state != .retiring) continue;
            const state = self.groups.getPtr(intent.record.group_id).?;
            const fingerprint = table_manager.voterSetFingerprint(intent.peer_node_ids, null);
            const voter_count = table_manager.normalizedVoterCount(intent.peer_node_ids, null);
            if (intent.peer_node_ids.len == 0 or containsU64(intent.peer_node_ids, intent.record.local_node_id))
                state.latched_valid = false;
            if (state.latched_fingerprint) |expected| {
                if (!std.mem.eql(u8, &expected, &fingerprint) or state.latched_voter_count != voter_count)
                    state.latched_valid = false;
            } else {
                state.latched_final_peers = intent.peer_node_ids;
                state.latched_fingerprint = fingerprint;
                state.latched_voter_count = voter_count;
            }
        }

        for (desired) |*intent| {
            const state = self.groups.getPtr(intent.record.group_id).?;
            const current_intent = self.evidence.placementForMember(intent.record.group_id, intent.record.local_node_id) orelse {
                state.desired_ready = false;
                continue;
            };
            // The final set is published only after the expanded configuration
            // is stable. Validate the currently committed survivor intent here;
            // requiring the desired final intent would wait for a configuration
            // that metadata has not authorized yet.
            const member_ready = current_intent.serving_state == .serving and
                self.memberReadyForContraction(current_intent);
            if (!member_ready)
                state.desired_ready = false;
        }
        // The leader that commits contraction may be the member being
        // removed. Requiring a final-set member to lead before contraction
        // deadlocks whenever the expanded configuration's leader is the
        // source. Final-set leadership is proved separately before metadata
        // removes the retired placement.
        for (current.placement_intents) |*intent| {
            if (intent.serving_state != .serving and intent.serving_state != .draining) continue;
            if (!self.memberReadyForContraction(intent.*)) continue;
            const status = self.statusForIntent(intent.*).?;
            if (status.local_leader) self.groups.getPtr(intent.record.group_id).?.expanded_leader = true;
        }
        return self;
    }

    pub fn deinit(self: *MembershipTransitionIndex) void {
        self.groups.deinit(self.alloc);
        self.desired_by_member.deinit(self.alloc);
        self.* = undefined;
    }

    fn groupState(self: *MembershipTransitionIndex, group_id: u64) !*GroupState {
        const entry = try self.groups.getOrPut(self.alloc, group_id);
        if (!entry.found_existing) entry.value_ptr.* = .{};
        return entry.value_ptr;
    }

    fn memberReadyForContraction(self: *const MembershipTransitionIndex, intent: raft_reconciler.PlacementIntent) bool {
        const store = self.storeForIntent(intent) orelse return false;
        if (!store.live or !std.mem.eql(u8, store.health_class, "healthy")) return false;
        const status = self.statusForStore(intent.record.group_id, store.store_id) orelse return false;
        if (!status.local_voter or status.joint_consensus or status.transition_pending) return false;
        if (status.replay_required and !status.replay_caught_up) return false;
        return voterSetMatchesIntent(status.*, intent);
    }

    fn storeForIntent(self: *const MembershipTransitionIndex, intent: raft_reconciler.PlacementIntent) ?*const table_manager.StoreRecord {
        return self.evidence.storeForIntent(intent);
    }

    fn statusForStore(self: *const MembershipTransitionIndex, group_id: u64, store_id: u64) ?*const table_manager.GroupStatusReport {
        return self.evidence.statusForStore(group_id, store_id);
    }

    fn statusForIntent(self: *const MembershipTransitionIndex, intent: raft_reconciler.PlacementIntent) ?*const table_manager.GroupStatusReport {
        const store = self.storeForIntent(intent) orelse return null;
        return self.statusForStore(intent.record.group_id, store.store_id);
    }

    fn currentIntent(self: *const MembershipTransitionIndex, group_id: u64, node_id: u64) ?raft_reconciler.PlacementIntent {
        return self.evidence.placementForMember(group_id, node_id);
    }

    fn hasDesiredMember(self: *const MembershipTransitionIndex, group_id: u64, node_id: u64) bool {
        return self.desired_by_member.contains(placementNodeKey(group_id, node_id));
    }

    fn representativeDesired(self: *const MembershipTransitionIndex, group_id: u64) ?raft_reconciler.PlacementIntent {
        const state = self.groups.get(group_id) orelse return null;
        return if (state.representative_desired) |intent| intent.* else null;
    }

    fn needsExpansion(self: *const MembershipTransitionIndex, group_id: u64) bool {
        const state = self.groups.get(group_id) orelse return false;
        return state.needs_expansion;
    }

    fn classifyPlacementChange(
        self: *const MembershipTransitionIndex,
        group_id: u64,
        current: *const placement_planner.IntentGroups,
        nodes: []const u64,
        domains: []const placement_planner.CandidateDomain,
    ) PlacementChangeKind {
        const state = self.groups.getPtr(group_id) orelse return .stable;
        // With equal counts, every current member must still be desired.
        // The transition pass already checked this for every group.
        if (state.current_count == state.desired_count and !state.needs_expansion) return .stable;
        if (state.current_count < state.desired_count) return .repair_required;
        for (current.get(group_id)) |intent| {
            const node = intent.record.local_node_id;
            // Projected candidates omit failed stores entirely. Explicit
            // candidate sets can instead mark them as excluded.
            if (!containsU64(nodes, node)) return .repair_required;
            for (domains) |candidate| {
                if (candidate.node_id != node) continue;
                if (candidate.status_tag == .excluded) return .repair_required;
                break;
            }
        }
        return .rebalance;
    }

    fn contracting(self: *const MembershipTransitionIndex, group_id: u64) bool {
        const state = self.groups.get(group_id) orelse return false;
        if (state.latched_final_peers != null) return state.latched_valid;
        return state.desired_count > 0 and
            state.desired_count < state.current_count and
            state.desired_consistent and
            state.desired_ready and
            state.expanded_leader;
    }

    fn latchedFinalPeers(self: *const MembershipTransitionIndex, group_id: u64) ?[]const u64 {
        const state = self.groups.get(group_id) orelse return null;
        if (!state.latched_valid) return null;
        return state.latched_final_peers;
    }

    fn deferDesiredPlacement(self: *const MembershipTransitionIndex, group_id: u64, node_id: u64) bool {
        const state = self.groups.get(group_id) orelse return false;
        if (state.latched_final_peers == null) return false;
        if (!state.latched_valid) return true;
        return !containsU64(state.latched_final_peers.?, node_id);
    }

    fn preserveCurrentPlacement(self: *const MembershipTransitionIndex, group_id: u64, node_id: u64) bool {
        const state = self.groups.get(group_id) orelse return false;
        if (state.desired_count == 0) return false;
        if (state.latched_final_peers == null) return false;
        if (!state.latched_valid) return true;
        return containsU64(state.latched_final_peers.?, node_id);
    }

    fn placementSafeToRemove(self: *const MembershipTransitionIndex, source: raft_reconciler.PlacementIntent) bool {
        const state = self.groups.get(source.record.group_id) orelse return false;
        if (state.desired_count == 0) return true;
        if (source.serving_state != .retiring or !state.latched_valid) return false;
        const final_peers = state.latched_final_peers orelse return false;
        if (containsU64(final_peers, source.record.local_node_id)) return false;

        // A removed member is not guaranteed to apply the configuration entry
        // that removes it: the surviving quorum may commit and stop replication
        // first. A surviving follower can likewise lag the committed entry.
        // Neither stale report can veto finalization: applying the exact stable
        // final set on the live leader proves that the removal committed.
        for (final_peers) |node_id| {
            const intent = self.currentIntent(source.record.group_id, node_id) orelse return false;
            const store = self.storeForIntent(intent) orelse continue;
            if (!store.live or !std.mem.eql(u8, store.health_class, "healthy")) continue;
            const status = self.statusForStore(source.record.group_id, store.store_id) orelse continue;
            if (!status.local_leader) continue;
            if (!status.local_voter or status.joint_consensus or status.transition_pending or
                !status.voter_set_known or @as(usize, status.voter_count) != state.latched_voter_count or
                !std.mem.eql(u8, &status.voter_set_fingerprint, &state.latched_fingerprint.?))
            {
                return false;
            }
            return true;
        }
        return false;
    }
};

fn voterSetMatchesIntent(
    status: table_manager.GroupStatusReport,
    intent: raft_reconciler.PlacementIntent,
) bool {
    if (!status.voter_set_known) return false;
    const expected_count = table_manager.normalizedVoterCount(intent.peer_node_ids, intent.record.local_node_id);
    if (@as(usize, status.voter_count) != expected_count) return false;
    const expected = table_manager.voterSetFingerprint(intent.peer_node_ids, intent.record.local_node_id);
    return std.mem.eql(u8, &status.voter_set_fingerprint, &expected);
}

fn allocUnconvergedPlacementGroups(
    alloc: std.mem.Allocator,
    current: CurrentMetadataState,
    desired_splits: []const transition_state.SplitTransitionRecord,
    desired_merges: []const transition_state.MergeTransitionRecord,
    evidence: *const StoreEvidenceIndex,
) ![]u64 {
    const Convergence = struct {
        expected: usize = 0,
        matched: usize = 0,
        invalid_lifecycle: bool = false,
        leader_known: bool = false,
    };

    var convergence = std.AutoHashMapUnmanaged(u64, Convergence).empty;
    defer convergence.deinit(alloc);
    var seen_members = std.AutoHashMapUnmanaged(u128, void).empty;
    defer seen_members.deinit(alloc);
    var busy_groups = std.AutoHashMapUnmanaged(u64, void).empty;
    defer busy_groups.deinit(alloc);
    for (current.split_transitions) |transition| {
        try busy_groups.put(alloc, transition.source_group_id, {});
        try busy_groups.put(alloc, transition.destination_group_id, {});
    }
    for (current.merge_transitions) |transition| {
        try busy_groups.put(alloc, transition.donor_group_id, {});
        try busy_groups.put(alloc, transition.receiver_group_id, {});
    }
    // Desired transitions are admitted later in this same reconciliation
    // plan. Protect their current quorums now so placement planning cannot
    // begin a membership transition in the projection gap before admission.
    for (desired_splits) |transition| {
        try busy_groups.put(alloc, transition.source_group_id, {});
        try busy_groups.put(alloc, transition.destination_group_id, {});
    }
    for (desired_merges) |transition| {
        try busy_groups.put(alloc, transition.donor_group_id, {});
        try busy_groups.put(alloc, transition.receiver_group_id, {});
    }

    for (current.placement_intents) |*intent| {
        const entry = try convergence.getOrPut(alloc, intent.record.group_id);
        if (!entry.found_existing) entry.value_ptr.* = .{};
        entry.value_ptr.expected += 1;
        entry.value_ptr.invalid_lifecycle = entry.value_ptr.invalid_lifecycle or
            intent.serving_state != .serving or
            busy_groups.contains(intent.record.group_id);
        const member = try seen_members.getOrPut(alloc, placementNodeKey(intent.record.group_id, intent.record.local_node_id));
        if (member.found_existing) {
            entry.value_ptr.invalid_lifecycle = true;
            continue;
        }
        member.value_ptr.* = {};
        const store = evidence.storeForIntent(intent.*) orelse continue;
        if (!store.live or !std.mem.eql(u8, store.health_class, "healthy")) continue;
        const status = evidence.statusForStore(intent.record.group_id, store.store_id) orelse continue;
        if (status.relocation_generation != intent.relocation_generation) continue;
        if (!status.local_voter or status.joint_consensus or status.transition_pending) continue;
        if (!voterSetMatchesIntent(status.*, intent.*)) continue;
        entry.value_ptr.matched += 1;
        entry.value_ptr.leader_known = entry.value_ptr.leader_known or status.local_leader;
    }

    var groups = std.ArrayListUnmanaged(u64).empty;
    errdefer groups.deinit(alloc);
    var it = convergence.iterator();
    while (it.next()) |entry| {
        const state = entry.value_ptr.*;
        if (state.invalid_lifecycle or state.matched != state.expected or !state.leader_known) {
            try groups.append(alloc, entry.key_ptr.*);
        }
    }
    stable_sort.sort(u64, groups.items, {}, comptime std.sort.asc(u64));
    return try groups.toOwnedSlice(alloc);
}

fn expectPlacementDeferral(a: std.mem.Allocator, nodes: []const u64, source: raft_reconciler.PlacementServingState) !void {
    var manager = table_manager.TableManager.init(a);
    defer manager.deinit();
    const table: table_manager.TableRecord = .{ .table_id = 7, .name = "docs", .desired_replica_count = 3 };
    const range: table_manager.RangeRecord = .{ .group_id = 701, .table_id = 7, .start_key = "" };
    try manager.upsertTable(table);
    try manager.upsertRange(range);

    // The source at node 1 and successor at node 4 share a replica ID.
    // A registration gap must preserve both the expanded membership
    // during drain and the final membership after retirement.
    var current: [5]raft_reconciler.PlacementIntent = undefined;
    for (current[0..4], 1..) |*intent, node| intent.* = .{
        .record = .{ .group_id = 701, .replica_id = if (node == 4) 1 else node, .local_node_id = node },
        .store_id = node,
        .peer_node_ids = if (source == .retiring) &.{ 2, 3, 4 } else &.{ 1, 2, 3, 4 },
        .serving_state = if (node == 1) source else .serving,
        .relocation_generation = 1,
    };
    // An actually dropped owner must still be collected in the same pass.
    current[4] = .{
        .record = .{ .group_id = 702, .replica_id = 1, .local_node_id = 1 },
        .peer_node_ids = &.{1},
        .serving_state = .serving,
    };
    // Interleave the groups to exercise the owned grouping scratch space.
    std.mem.swap(raft_reconciler.PlacementIntent, &current[4], &current[2]);
    var reconciler = Reconciler.initWithConfig(a, .{ .tenant_isolation = .{
        .tables = &.{},
        .placement = .{ .overrides = &.{.{ .tenant_id = "other", .consensus_groups = .dedicated, .node_ids = &.{ 5, 6, 7 } }} },
    } });
    defer reconciler.deinit();
    var plan = try reconciler.computePlan(&manager, nodes, &.{}, .{
        .tables = &.{table},
        .ranges = &.{range},
        .placement_intents = &current,
    });
    defer plan.deinit(a);
    try std.testing.expectEqual(0, plan.placement_upserts.len);
    try std.testing.expectEqual(1, plan.placement_removals.len);
    try std.testing.expectEqual(702, plan.placement_removals[0].group_id);
}

test "metadata reconciler placement shortage preserves the latched retirement" {
    try expectPlacementDeferral(std.testing.allocator, &.{ 1, 2, 5 }, .retiring);
    try expectPlacementDeferral(std.testing.allocator, &.{ 1, 2, 5 }, .draining);
}

test "metadata reconciler placement shortage after excluding duplicate replica IDs" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, expectPlacementDeferral, .{ @as([]const u64, &.{ 1, 2, 4, 5 }), .draining });
}

test "metadata reconciler placement shortage cannot reselect the retired source as a replacement" {
    // The old source is eligible again while its successor's heartbeat
    // is missing. The published final set still takes precedence.
    try expectPlacementDeferral(std.testing.allocator, &.{ 1, 2, 3, 5 }, .retiring);
}

test "metadata reconciler placement shortage with no candidates preserves live groups" {
    try expectPlacementDeferral(std.testing.allocator, &.{}, .retiring);
}

test "metadata reconciler protects desired split quorum before admission projection" {
    const placements = [_]raft_reconciler.PlacementIntent{.{
        .record = .{ .group_id = 15001, .replica_id = 1, .local_node_id = 101 },
        .peer_node_ids = &.{101},
        .serving_state = .serving,
    }};
    const desired_splits = [_]transition_state.SplitTransitionRecord{.{
        .transition_id = 15003,
        .attempt_epoch = 1,
        .source_group_id = 15001,
        .destination_group_id = 15002,
    }};
    const current: CurrentMetadataState = .{ .placement_intents = &placements };
    var evidence = try StoreEvidenceIndex.init(std.testing.allocator, current);
    defer evidence.deinit();
    const protected = try allocUnconvergedPlacementGroups(
        std.testing.allocator,
        current,
        &desired_splits,
        &.{},
        &evidence,
    );
    defer std.testing.allocator.free(protected);

    try std.testing.expectEqualSlices(u64, &.{15001}, protected);
}

test "metadata reconciler placement convergence requires the exact placement store" {
    const intent: raft_reconciler.PlacementIntent = .{
        .record = .{ .group_id = 15011, .replica_id = 1, .local_node_id = 101 },
        .store_id = 1010,
        .peer_node_ids = &.{101},
        .serving_state = .serving,
        .relocation_generation = 7,
    };
    const status: table_manager.GroupStatusReport = .{
        .group_id = 15011,
        .relocation_generation = 7,
        .local_leader = true,
        .local_voter = true,
        .voter_count = 1,
        .voter_set_known = true,
        .voter_set_fingerprint = table_manager.voterSetFingerprint(&.{101}, 101),
    };
    var stores = [_]table_manager.StoreRecord{
        .{ .store_id = 1010, .node_id = 101 },
        .{
            .store_id = 1011,
            .node_id = 101,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{status})[0..]),
        },
    };

    var current: CurrentMetadataState = .{ .placement_intents = &.{intent}, .stores = &stores };
    var evidence = try StoreEvidenceIndex.init(std.testing.allocator, current);
    const protected = try allocUnconvergedPlacementGroups(
        std.testing.allocator,
        current,
        &.{},
        &.{},
        &evidence,
    );
    defer std.testing.allocator.free(protected);
    try std.testing.expectEqualSlices(u64, &.{15011}, protected);
    evidence.deinit();

    stores[0].group_statuses = @constCast((&[_]table_manager.GroupStatusReport{status})[0..]);
    current.stores = &stores;
    evidence = try StoreEvidenceIndex.init(std.testing.allocator, current);
    defer evidence.deinit();
    const converged = try allocUnconvergedPlacementGroups(
        std.testing.allocator,
        current,
        &.{},
        &.{},
        &evidence,
    );
    defer std.testing.allocator.free(converged);
    try std.testing.expectEqual(@as(usize, 0), converged.len);
}

test "metadata reconciler rejects duplicate exact store identities" {
    const intent: raft_reconciler.PlacementIntent = .{
        .record = .{ .group_id = 15012, .replica_id = 1, .local_node_id = 101 },
        .store_id = 1010,
    };
    const stores = [_]table_manager.StoreRecord{
        .{ .store_id = 1010, .node_id = 101 },
        .{ .store_id = 1010, .node_id = 101 },
    };
    var evidence = try StoreEvidenceIndex.init(std.testing.allocator, .{ .placement_intents = &.{intent}, .stores = &stores });
    defer evidence.deinit();
    try std.testing.expect(evidence.storeForIntent(intent) == null);
}

test "metadata reconciler counts all members and keeps the first highest ranked relocation source" {
    var placements: [4]raft_reconciler.PlacementIntent = undefined;
    for (&placements, 0..) |*intent, i| {
        intent.* = .{
            .record = .{ .group_id = 42, .replica_id = i + 1, .local_node_id = i + 10 },
            .store_id = 100 + i,
            .peer_node_ids = &.{ 10, 11, 12, 13 },
            .serving_state = if (i == 0) .replaying else if (i == 3) .draining else .serving,
        };
    }
    var index = try StoreEvidenceIndex.init(std.testing.allocator, .{ .placement_intents = &placements });
    defer index.deinit();
    try std.testing.expectEqual(4, index.placementCount(42));
    try std.testing.expectEqual(101, index.relocationSource(42).?.store_id);
    try std.testing.expectEqual(0, index.placementCount(43));
    try std.testing.expect(index.relocationSource(43) == null);
}

test "metadata reconciler rejects duplicate placement member evidence" {
    const intent: raft_reconciler.PlacementIntent = .{
        .record = .{ .group_id = 15013, .replica_id = 1, .local_node_id = 101 },
        .store_id = 1010,
        .peer_node_ids = &.{101},
        .serving_state = .replaying,
        .relocation_generation = 7,
    };
    var duplicate = intent;
    duplicate.record.replica_id = 2;
    const placements = [_]raft_reconciler.PlacementIntent{ intent, duplicate };
    const stores = [_]table_manager.StoreRecord{.{
        .store_id = 1010,
        .node_id = 101,
        .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{.{
            .group_id = 15013,
            .relocation_generation = 7,
            .local_voter = true,
            .voter_count = 1,
            .voter_set_known = true,
            .voter_set_fingerprint = table_manager.voterSetFingerprint(&.{101}, 101),
        }})[0..]),
    }};

    var evidence = try StoreEvidenceIndex.init(std.testing.allocator, .{
        .placement_intents = &placements,
        .stores = &stores,
    });
    defer evidence.deinit();
    try std.testing.expectEqual(2, evidence.placementCount(15013));
    try std.testing.expect(evidence.placementForMember(15013, 101) == null);
    try std.testing.expect(!relocationTargetCutoverReady(&evidence, intent));
}

fn placementNodeKey(group_id: u64, node_id: u64) u128 {
    return (@as(u128, group_id) << 64) | @as(u128, node_id);
}

fn placementStoreKey(group_id: u64, store_id: u64) u128 {
    return (@as(u128, group_id) << 64) | @as(u128, store_id);
}

fn findPlacementIntentForGroup(
    intents: []const raft_reconciler.PlacementIntent,
    group_id: u64,
) ?raft_reconciler.PlacementIntent {
    for (intents) |intent| {
        if (intent.record.group_id == group_id) return intent;
    }
    return null;
}

fn allocExpandedTransitionPeerNodeIds(
    alloc: std.mem.Allocator,
    current_intents: []const raft_reconciler.PlacementIntent,
    desired: raft_reconciler.PlacementIntent,
) !?[]u64 {
    var needs_expansion = false;
    for (current_intents) |current_intent| {
        if (current_intent.record.group_id != desired.record.group_id) continue;
        if (!containsU64(desired.peer_node_ids, current_intent.record.local_node_id)) {
            needs_expansion = true;
            break;
        }
    }
    if (!needs_expansion) return null;

    var peers = std.ArrayListUnmanaged(u64).empty;
    errdefer peers.deinit(alloc);
    for (desired.peer_node_ids) |node_id| {
        if (!containsU64(peers.items, node_id)) try peers.append(alloc, node_id);
    }
    if (!containsU64(peers.items, desired.record.local_node_id)) {
        try peers.append(alloc, desired.record.local_node_id);
    }
    for (current_intents) |current_intent| {
        if (current_intent.record.group_id != desired.record.group_id) continue;
        if (!containsU64(peers.items, current_intent.record.local_node_id)) {
            try peers.append(alloc, current_intent.record.local_node_id);
        }
    }
    stable_sort.sort(u64, peers.items, {}, std.sort.asc(u64));
    return try peers.toOwnedSlice(alloc);
}

fn pruneAutomaticIntents(
    alloc: std.mem.Allocator,
    manager: *table_manager.TableManager,
    current: CurrentMetadataState,
    desired_split_ids: []const u64,
    desired_merge_ids: []const u64,
) !void {
    var split_ids = std.ArrayListUnmanaged(u64).empty;
    defer split_ids.deinit(alloc);
    var split_it = manager.split_intents.iterator();
    while (split_it.next()) |entry| {
        if (!entry.value_ptr.automatic) continue;
        if (containsU64(desired_split_ids, entry.key_ptr.*)) continue;
        if (findSplitRecord(current.split_transitions, entry.key_ptr.*) != null) continue;
        if (automaticSplitIntentStillValid(manager, entry.value_ptr.*)) continue;
        try split_ids.append(alloc, entry.key_ptr.*);
    }
    for (split_ids.items) |transition_id| _ = manager.removeSplitIntent(transition_id);

    var merge_ids = std.ArrayListUnmanaged(u64).empty;
    defer merge_ids.deinit(alloc);
    var merge_it = manager.merge_intents.iterator();
    while (merge_it.next()) |entry| {
        if (!entry.value_ptr.automatic) continue;
        if (containsU64(desired_merge_ids, entry.key_ptr.*)) continue;
        if (findMergeRecord(current.merge_transitions, entry.key_ptr.*) != null) continue;
        if (automaticMergeIntentStillValid(manager, entry.value_ptr.*)) continue;
        try merge_ids.append(alloc, entry.key_ptr.*);
    }
    for (merge_ids.items) |transition_id| _ = manager.removeMergeIntent(transition_id);
}

fn automaticSplitIntentStillValid(manager: *table_manager.TableManager, intent: table_manager.SplitIntent) bool {
    const source = manager.ranges.get(intent.source_group_id) orelse return false;
    if (source.table_id != intent.table_id) return false;
    if (manager.ranges.contains(intent.destination_group_id)) return false;
    return keyStrictlyInsideRange(intent.split_key, source.start_key, source.end_key);
}

fn automaticMergeIntentStillValid(manager: *table_manager.TableManager, intent: table_manager.MergeIntent) bool {
    const donor = manager.ranges.get(intent.donor_group_id) orelse return false;
    const receiver = manager.ranges.get(intent.receiver_group_id) orelse return false;
    if (donor.table_id != intent.table_id or receiver.table_id != intent.table_id) return false;
    return rangesAdjacent(donor, receiver);
}

fn splitTerminal(record: transition_state.SplitTransitionRecord) bool {
    return record.phase == .finalized or record.phase == .rolled_back;
}

fn activeRangeTransitionCount(current: CurrentMetadataState, retain_completed_splits: bool) u32 {
    var total = current.merge_transitions.len;
    for (current.split_transitions) |record| {
        if (retain_completed_splits and splitTerminal(record)) continue;
        total +|= 1;
    }
    return std.math.cast(u32, total) orelse std.math.maxInt(u32);
}

const AutomaticPlanningIndex = struct {
    const RangeSpan = struct {
        start: usize,
        len: usize,
    };

    alloc: std.mem.Allocator,
    sorted_ranges: []const table_manager.RangeRecord,
    range_spans_by_table: std.AutoHashMapUnmanaged(u64, RangeSpan) = .empty,
    table_by_group: std.AutoHashMapUnmanaged(u64, u64) = .empty,
    active_transitions_by_table: std.AutoHashMapUnmanaged(u64, Active) = .empty,
    busy_groups: std.AutoHashMapUnmanaged(u64, void) = .empty,
    occupied_group_ids: std.AutoHashMapUnmanaged(u64, void) = .empty,

    fn init(
        alloc: std.mem.Allocator,
        current: CurrentMetadataState,
        sorted_ranges: []const table_manager.RangeRecord,
        retain_completed_splits: bool,
    ) !AutomaticPlanningIndex {
        var self: AutomaticPlanningIndex = .{
            .alloc = alloc,
            .sorted_ranges = sorted_ranges,
        };
        errdefer self.deinit();

        try self.table_by_group.ensureTotalCapacity(alloc, @intCast(sorted_ranges.len));
        try self.occupied_group_ids.ensureTotalCapacity(
            alloc,
            @intCast(sorted_ranges.len +
                current.split_transitions.len * 2 +
                current.merge_transitions.len * 2),
        );
        var start: usize = 0;
        while (start < sorted_ranges.len) {
            const table_id = sorted_ranges[start].table_id;
            var end = start;
            while (end < sorted_ranges.len and sorted_ranges[end].table_id == table_id) : (end += 1) {
                const range = sorted_ranges[end];
                const table_entry = self.table_by_group.getOrPutAssumeCapacity(range.group_id);
                if (table_entry.found_existing) return error.DuplicateRangeGroup;
                table_entry.value_ptr.* = table_id;
                try self.occupied_group_ids.put(alloc, range.group_id, {});
            }
            try self.range_spans_by_table.put(alloc, table_id, .{
                .start = start,
                .len = end - start,
            });
            start = end;
        }

        for (current.split_transitions) |record| {
            if (retain_completed_splits and splitTerminal(record)) {
                // QuePaxa retains terminal records and the destination's
                // genesis reservation even after the work slot is free.
                try self.occupied_group_ids.put(alloc, record.destination_group_id, {});
                continue;
            }
            try self.markExistingTransition(record.source_group_id, record.destination_group_id, .split, record.phase);
        }
        for (current.merge_transitions) |record| {
            try self.markExistingTransition(record.donor_group_id, record.receiver_group_id, .merge, record.phase);
        }
        return self;
    }

    pub fn deinit(self: *AutomaticPlanningIndex) void {
        self.range_spans_by_table.deinit(self.alloc);
        self.table_by_group.deinit(self.alloc);
        self.active_transitions_by_table.deinit(self.alloc);
        self.busy_groups.deinit(self.alloc);
        self.occupied_group_ids.deinit(self.alloc);
        self.* = undefined;
    }

    fn rangesForTable(
        self: *const AutomaticPlanningIndex,
        table_id: u64,
    ) []const table_manager.RangeRecord {
        const span = self.range_spans_by_table.get(table_id) orelse return &.{};
        return self.sorted_ranges[span.start..][0..span.len];
    }

    const Active = struct {
        total: u32 = 0,
        pending_splits: u32 = 0,
        pending_merges: u32 = 0,
    };

    fn groupBusy(self: *const AutomaticPlanningIndex, group_id: u64) bool {
        return self.busy_groups.contains(group_id);
    }

    fn groupExists(self: *const AutomaticPlanningIndex, group_id: u64) bool {
        return !group_ids.isDataGroupId(group_id) or
            self.occupied_group_ids.contains(group_id);
    }

    fn reserveGroup(self: *AutomaticPlanningIndex, group_id: u64) !void {
        if (self.groupExists(group_id)) return error.AutomaticGroupIdCollision;
        try self.occupied_group_ids.put(self.alloc, group_id, {});
    }

    fn markBusy(
        self: *AutomaticPlanningIndex,
        first_group_id: u64,
        second_group_id: u64,
    ) !void {
        try self.busy_groups.put(self.alloc, first_group_id, {});
        try self.busy_groups.put(self.alloc, second_group_id, {});
    }

    fn markExistingTransition(
        self: *AutomaticPlanningIndex,
        first_group_id: u64,
        second_group_id: u64,
        kind: enum { split, merge },
        phase: transition_state.TransitionPhase,
    ) !void {
        try self.markBusy(first_group_id, second_group_id);
        try self.occupied_group_ids.put(self.alloc, first_group_id, {});
        try self.occupied_group_ids.put(self.alloc, second_group_id, {});
        const table_id = self.table_by_group.get(first_group_id) orelse
            self.table_by_group.get(second_group_id) orelse
            return;
        const entry = try self.active_transitions_by_table.getOrPut(self.alloc, table_id);
        const active = entry.value_ptr;
        if (!entry.found_existing) active.* = .{};
        active.total = std.math.add(u32, active.total, 1) catch return error.TooManyActiveRangeTransitions;
        // Reserve only work not yet reflected in the visible range set.
        if (phase == .finalized or phase == .rolled_back) return;
        switch (kind) {
            .split => if (!self.table_by_group.contains(second_group_id)) {
                active.pending_splits += 1;
            },
            .merge => if (self.table_by_group.contains(first_group_id)) {
                active.pending_merges += 1;
            },
        }
    }
};

fn mergedGroupStatus(current: CurrentMetadataState, group_id: u64) ?MergedGroupStatus {
    if (current.merged_group_statuses.len > 0) {
        // Captured state already merges placement-fenced storage and runtime
        // facts. Re-reading stores here would mix snapshots and rescan the
        // entire topology once per planned shard.
        for (current.merged_group_statuses) |status| {
            if (status.group_id == group_id) return status;
        }
        return null;
    }
    const fallback = mergeHealthyGroupStatusFallback(
        current.stores,
        current.placement_intents,
        group_id,
    ) orelse return null;
    return mergeRuntimeGroupFacts(fallback, current.stores, current.placement_intents, current.ranges, group_id);
}

test "metadata reconciler admits runtime maxima only for groups with base status" {
    var reports = [_]table_manager.RuntimeGroupStatusReport{
        .{ .group_id = 7, .doc_count = 9, .disk_bytes = 20, .updated_at_ns = 100 * std.time.ns_per_ms },
        .{ .group_id = 7, .doc_count = 4, .disk_bytes = 80, .updated_at_ns = 50 * std.time.ns_per_ms },
        .{ .group_id = 8, .doc_count = 99, .disk_bytes = 100, .updated_at_ns = 500 * std.time.ns_per_ms },
    };
    const stores = [_]table_manager.StoreRecord{.{
        .store_id = 1,
        .node_id = 1,
        .live = true,
        .health_class = "healthy",
        .runtime_statuses = &reports,
    }};
    var evidence = try StoreEvidenceIndex.init(std.testing.allocator, .{
        .stores = &stores,
        .merged_group_statuses = &.{.{ .group_id = 7, .doc_count = 1 }},
        .placement_intents = &.{.{ .record = .{ .group_id = 8, .replica_id = 1, .local_node_id = 2 }, .store_id = 2, .peer_node_ids = &.{2} }},
    });
    defer evidence.deinit();
    const observed = evidence.relocationWatermark(7);
    try std.testing.expectEqual(9, observed.doc_count);
    try std.testing.expectEqual(80, observed.disk_bytes);
    try std.testing.expectEqual(101, observed.generation_hint);
    try std.testing.expectEqual(0, evidence.relocationWatermark(8).doc_count);
}

test "metadata reconciler trusts captured merged group status" {
    const captured = MergedGroupStatus{
        .group_id = 701,
        .doc_count = 17,
        .disk_bytes = 170,
        .disk_bytes_known = true,
        .updated_at_millis = 100,
    };
    const stores = [_]table_manager.StoreRecord{.{
        .store_id = 1,
        .node_id = 1,
        .live = true,
        .health_class = "healthy",
        .runtime_statuses = @constCast((&[_]table_manager.RuntimeGroupStatusReport{.{
            .group_id = 701,
            .doc_count = 99,
            .disk_bytes = 990,
            .disk_bytes_known = true,
            .updated_at_ns = 200 * std.time.ns_per_ms,
        }})[0..]),
    }};

    const resolved = mergedGroupStatus(.{
        .stores = &stores,
        .merged_group_statuses = &.{captured},
    }, captured.group_id).?;
    try std.testing.expectEqual(captured.doc_count, resolved.doc_count);
    try std.testing.expectEqual(captured.disk_bytes, resolved.disk_bytes);
    try std.testing.expectEqual(captured.updated_at_millis, resolved.updated_at_millis);
}

fn mergeRuntimeGroupFacts(
    base: MergedGroupStatus,
    stores: []const table_manager.StoreRecord,
    placements: []const raft_reconciler.PlacementIntent,
    ranges: []const table_manager.RangeRecord,
    group_id: u64,
) MergedGroupStatus {
    var merged = base;
    var healthy_voter_reports: u16 = 0;
    for (stores) |store| {
        if (!store.live) continue;
        if (!std.mem.eql(u8, store.health_class, "healthy")) continue;
        const placement = currentPlacementForStore(
            placements,
            group_id,
            store,
        );
        if (placements.len > 0 and placement == null) continue;
        var store_reports_voter = false;
        for (store.group_statuses) |status| {
            if (status.group_id != group_id) continue;
            if (placement) |intent| {
                if (status.relocation_generation != intent.relocation_generation)
                    continue;
            }
            store_reports_voter = store_reports_voter or status.local_voter;
        }
        for (store.runtime_statuses) |status| {
            if (status.group_id != group_id) continue;
            if (status.doc_count > merged.doc_count) merged.doc_count = status.doc_count;
            if (status.disk_bytes_known and (!merged.disk_bytes_known or status.disk_bytes > merged.disk_bytes)) {
                merged.disk_bytes = status.disk_bytes;
                merged.disk_bytes_known = true;
            }
            if (status.doc_count > 0) merged.empty = false;
            const updated_at_millis = @divTrunc(status.updated_at_ns, std.time.ns_per_ms);
            if (updated_at_millis > merged.updated_at_millis) merged.updated_at_millis = updated_at_millis;
            mergeRuntimeDocIdentity(&merged, status.doc_identity);
        }
        if (store_reports_voter) healthy_voter_reports +|= 1;
    }
    if (healthy_voter_reports > merged.healthy_voter_reports) merged.healthy_voter_reports = healthy_voter_reports;
    markDocIdentityRebuildRequiredOnNamespaceMismatch(&merged, ranges, group_id);
    refreshDocIdentityLifecycle(&merged);
    return merged;
}

fn mergeRuntimeDocIdentity(
    merged: *MergedGroupStatus,
    incoming: table_manager.RuntimeDocIdentityStatusReport,
) void {
    if (!runtimeDocIdentityHasFacts(incoming)) return;
    if (!runtimeDocIdentityHasFacts(merged.doc_identity)) {
        merged.doc_identity = incoming;
        return;
    }

    if (runtimeDocIdentityHasOrdinalRows(merged.doc_identity) and runtimeDocIdentityHasOrdinalRows(incoming) and
        !runtimeDocIdentitySameNamespace(merged.doc_identity, incoming))
    {
        merged.doc_identity_namespace_conflict = true;
    }

    merged.doc_identity.rebuild_required = merged.doc_identity.rebuild_required or incoming.rebuild_required;
    merged.doc_identity.ordinal_capacity_exhausted = merged.doc_identity.ordinal_capacity_exhausted or incoming.ordinal_capacity_exhausted;
    merged.doc_identity.complete = merged.doc_identity.complete and incoming.complete;
    merged.doc_identity.allocated_ordinals = @max(merged.doc_identity.allocated_ordinals, incoming.allocated_ordinals);
    merged.doc_identity.state_rows = @max(merged.doc_identity.state_rows, incoming.state_rows);
    merged.doc_identity.live_ordinals = @max(merged.doc_identity.live_ordinals, incoming.live_ordinals);
    merged.doc_identity.tombstone_ordinals = @max(merged.doc_identity.tombstone_ordinals, incoming.tombstone_ordinals);
    merged.doc_identity.primary_docs_missing_ordinals = @max(merged.doc_identity.primary_docs_missing_ordinals, incoming.primary_docs_missing_ordinals);
    merged.doc_identity.primary_docs_missing_identity_state = @max(merged.doc_identity.primary_docs_missing_identity_state, incoming.primary_docs_missing_identity_state);
    merged.doc_identity.primary_docs_with_tombstone_ordinals = @max(merged.doc_identity.primary_docs_with_tombstone_ordinals, incoming.primary_docs_with_tombstone_ordinals);
}

fn markDocIdentityRebuildRequiredOnNamespaceMismatch(
    status: *MergedGroupStatus,
    ranges: []const table_manager.RangeRecord,
    group_id: u64,
) void {
    if (!runtimeDocIdentityHasNamespace(status.doc_identity)) return;
    const range = findRangeRecord(ranges, group_id) orelse return;
    if (status.doc_identity.namespace_table_id == range.table_id and
        status.doc_identity.namespace_shard_id == table_manager.rangeDocIdentityShardId(range) and
        status.doc_identity.namespace_range_id == table_manager.rangeDocIdentityRangeId(range)) return;
    status.doc_identity.rebuild_required = true;
}

fn docIdentityNamespacesCompatibleForAutomaticMerge(left: MergedGroupStatus, right: MergedGroupStatus) bool {
    if (left.doc_identity_reassignment_active or right.doc_identity_reassignment_active) return false;
    if (left.doc_identity_namespace_conflict or right.doc_identity_namespace_conflict) return false;
    if (left.doc_identity.rebuild_required or right.doc_identity.rebuild_required) return false;
    if (left.doc_identity.ordinal_capacity_exhausted or right.doc_identity.ordinal_capacity_exhausted) return false;
    if (!runtimeDocIdentityHasOrdinalRows(left.doc_identity) or !runtimeDocIdentityHasOrdinalRows(right.doc_identity)) return true;
    return runtimeDocIdentitySameNamespace(left.doc_identity, right.doc_identity);
}

pub fn docIdentityNamespaceReadyForAutomaticSplit(status: MergedGroupStatus) bool {
    if (status.doc_identity_reassignment_active) return false;
    if (status.doc_identity_namespace_conflict) return false;
    if (status.doc_identity.rebuild_required) return false;
    if (status.doc_identity.ordinal_capacity_exhausted) return false;
    return true;
}

const ReassignmentActivityPolicy = enum { disallow_active, allow_existing_active };

fn mergeTransitionDocIdentityCompatible(
    current: CurrentMetadataState,
    record: transition_state.MergeTransitionRecord,
    activity_policy: ReassignmentActivityPolicy,
) bool {
    const donor = mergedGroupStatus(current, record.donor_group_id) orelse return mergeTransitionMissingDocIdentityStatusCompatible(current, record);
    const receiver = mergedGroupStatus(current, record.receiver_group_id) orelse return mergeTransitionMissingDocIdentityStatusCompatible(current, record);
    if (record.allow_doc_identity_reassignment) return docIdentityNamespacesCanReassign(donor, receiver, activity_policy);
    return docIdentityNamespacesCompatibleForAutomaticMerge(donor, receiver);
}

fn mergeTransitionDocIdentityCompatibleIndexed(
    current: CurrentMetadataState,
    evidence: *const StoreEvidenceIndex,
    record: transition_state.MergeTransitionRecord,
    activity_policy: ReassignmentActivityPolicy,
) bool {
    const donor = evidence.mergedStatus(current, record.donor_group_id) orelse return mergeTransitionMissingDocIdentityStatusCompatible(current, record);
    const receiver = evidence.mergedStatus(current, record.receiver_group_id) orelse return mergeTransitionMissingDocIdentityStatusCompatible(current, record);
    if (record.allow_doc_identity_reassignment) return docIdentityNamespacesCanReassign(donor, receiver, activity_policy);
    return docIdentityNamespacesCompatibleForAutomaticMerge(donor, receiver);
}

fn mergeTransitionMissingDocIdentityStatusCompatible(
    current: CurrentMetadataState,
    record: transition_state.MergeTransitionRecord,
) bool {
    if (record.allow_doc_identity_reassignment) return false;
    return !currentHasDocIdentityTelemetry(current);
}

fn splitTransitionDocIdentityCompatible(current: CurrentMetadataState, record: transition_state.SplitTransitionRecord) bool {
    const source = mergedGroupStatus(current, record.source_group_id) orelse return !currentHasDocIdentityTelemetry(current);
    return docIdentityNamespaceReadyForAutomaticSplit(source);
}

fn splitTransitionDocIdentityCompatibleIndexed(
    current: CurrentMetadataState,
    evidence: *const StoreEvidenceIndex,
    record: transition_state.SplitTransitionRecord,
) bool {
    const source = evidence.mergedStatus(current, record.source_group_id) orelse return !currentHasDocIdentityTelemetry(current);
    return docIdentityNamespaceReadyForAutomaticSplit(source);
}

fn currentHasDocIdentityTelemetry(current: CurrentMetadataState) bool {
    if (current.merged_group_statuses.len > 0) return true;
    for (current.stores) |store| {
        for (store.runtime_statuses) |status| {
            if (runtimeDocIdentityHasFacts(status.doc_identity)) return true;
        }
    }
    return false;
}

fn docIdentityNamespacesCanReassign(left: MergedGroupStatus, right: MergedGroupStatus, activity_policy: ReassignmentActivityPolicy) bool {
    if (activity_policy == .disallow_active and
        (left.doc_identity_reassignment_active or right.doc_identity_reassignment_active)) return false;
    if (left.doc_identity_namespace_conflict or right.doc_identity_namespace_conflict) return false;
    if (left.doc_identity.rebuild_required or right.doc_identity.rebuild_required) return false;
    if (left.doc_identity.ordinal_capacity_exhausted or right.doc_identity.ordinal_capacity_exhausted) return false;
    return true;
}

pub fn refreshDocIdentityLifecycle(status: *MergedGroupStatus) void {
    status.doc_identity_lifecycle = deriveDocIdentityLifecycle(status.*);
}

pub fn deriveDocIdentityLifecycle(status: MergedGroupStatus) []const u8 {
    if (status.doc_identity_namespace_conflict or
        status.doc_identity.rebuild_required or
        status.doc_identity.ordinal_capacity_exhausted)
    {
        return doc_identity_lifecycle_rebuild_required;
    }
    if (status.doc_identity_reassignment_active) return doc_identity_lifecycle_reassigning;
    if (!runtimeDocIdentityHasFacts(status.doc_identity)) return doc_identity_lifecycle_unknown;
    if (status.doc_identity.complete and runtimeDocIdentityRepairCountersClear(status.doc_identity)) {
        return doc_identity_lifecycle_ready;
    }
    return doc_identity_lifecycle_preserving;
}

fn runtimeDocIdentityRepairCountersClear(stats: table_manager.RuntimeDocIdentityStatusReport) bool {
    return stats.primary_docs_missing_ordinals == 0 and
        stats.primary_docs_missing_identity_state == 0 and
        stats.primary_docs_with_tombstone_ordinals == 0;
}

test "metadata reconciler doc identity guards block new planning during active reassignment" {
    var receiver = MergedGroupStatus{
        .group_id = 9001,
        .doc_identity_reassignment_active = true,
        .doc_identity = .{
            .namespace_table_id = 90,
            .namespace_shard_id = 9001,
            .namespace_range_id = 1,
            .next_ordinal = 11,
            .allocated_ordinals = 10,
            .live_ordinals = 10,
        },
    };
    const donor = MergedGroupStatus{
        .group_id = 9002,
        .doc_identity = .{
            .namespace_table_id = 90,
            .namespace_shard_id = 9002,
            .namespace_range_id = 2,
            .next_ordinal = 9,
            .allocated_ordinals = 8,
            .live_ordinals = 8,
        },
    };
    const statuses = [_]MergedGroupStatus{ receiver, donor };
    const current = CurrentMetadataState{ .merged_group_statuses = &statuses };
    const merge = transition_state.MergeTransitionRecord{
        .transition_id = 90001,
        .donor_group_id = 9002,
        .receiver_group_id = 9001,
        .allow_doc_identity_reassignment = true,
    };

    try std.testing.expect(!docIdentityNamespacesCompatibleForAutomaticMerge(receiver, donor));
    try std.testing.expect(!docIdentityNamespaceReadyForAutomaticSplit(receiver));
    try std.testing.expect(!mergeTransitionDocIdentityCompatible(current, merge, .disallow_active));
    try std.testing.expect(mergeTransitionDocIdentityCompatible(current, merge, .allow_existing_active));

    receiver.doc_identity_reassignment_active = false;
    receiver.doc_identity_namespace_conflict = true;
    try std.testing.expect(!docIdentityNamespacesCanReassign(receiver, donor, .disallow_active));
}

fn splitTransitionCanRollback(record: transition_state.SplitTransitionRecord) bool {
    return switch (record.phase) {
        .finalized, .rolled_back => false,
        else => true,
    };
}

fn terminalSplitObservationPhase(observation: transition_state.SplitObservation) ?transition_state.TransitionPhase {
    return switch (observation.status.phase) {
        .finalized => .finalized,
        .rolled_back => .rolled_back,
        else => null,
    };
}

fn mergeTransitionCanRollback(record: transition_state.MergeTransitionRecord) bool {
    return switch (record.phase) {
        .finalized, .rolled_back => false,
        else => true,
    };
}

fn terminalMergeObservationPhase(observation: transition_state.MergeObservation) ?transition_state.TransitionPhase {
    return switch (observation.receiver.phase) {
        .finalized => .finalized,
        .rolled_back => .rolled_back,
        else => null,
    };
}

fn runtimeDocIdentityHasFacts(stats: table_manager.RuntimeDocIdentityStatusReport) bool {
    return stats.namespace_table_id != 0 or
        stats.namespace_shard_id != 0 or
        stats.namespace_range_id != 0 or
        stats.next_ordinal != 1 or
        stats.allocated_ordinals != 0 or
        stats.ordinal_capacity_remaining != 0 or
        stats.ordinal_capacity_exhausted or
        stats.rebuild_required or
        stats.state_rows != 0 or
        stats.live_ordinals != 0 or
        stats.tombstone_ordinals != 0 or
        stats.min_created_generation != 0 or
        stats.max_created_generation != 0 or
        stats.min_deleted_generation != 0 or
        stats.max_deleted_generation != 0 or
        stats.scanned_primary_docs != 0 or
        stats.primary_docs_missing_ordinals != 0 or
        stats.primary_docs_missing_identity_state != 0 or
        stats.primary_docs_with_tombstone_ordinals != 0 or
        stats.complete;
}

fn runtimeDocIdentityHasOrdinalRows(stats: table_manager.RuntimeDocIdentityStatusReport) bool {
    return stats.next_ordinal != 1 or
        stats.allocated_ordinals != 0 or
        stats.state_rows != 0 or
        stats.live_ordinals != 0 or
        stats.tombstone_ordinals != 0;
}

fn runtimeDocIdentityHasNamespace(stats: table_manager.RuntimeDocIdentityStatusReport) bool {
    return stats.namespace_table_id != 0 or
        stats.namespace_shard_id != 0 or
        stats.namespace_range_id != 0;
}

fn runtimeDocIdentitySameNamespace(
    left: table_manager.RuntimeDocIdentityStatusReport,
    right: table_manager.RuntimeDocIdentityStatusReport,
) bool {
    return left.namespace_table_id == right.namespace_table_id and
        left.namespace_shard_id == right.namespace_shard_id and
        left.namespace_range_id == right.namespace_range_id;
}

fn currentPlacementForStore(
    placements: []const raft_reconciler.PlacementIntent,
    group_id: u64,
    store: table_manager.StoreRecord,
) ?raft_reconciler.PlacementIntent {
    var found: ?raft_reconciler.PlacementIntent = null;
    for (placements) |intent| {
        if (intent.record.group_id != group_id or
            intent.record.local_node_id != store.node_id)
        {
            continue;
        }
        if (found != null) return null;
        found = intent;
    }
    const intent = found orelse return null;
    if (intent.store_id != 0 and intent.store_id != store.store_id) return null;
    return intent;
}

fn mergeHealthyGroupStatusFallback(
    stores: []const table_manager.StoreRecord,
    placements: []const raft_reconciler.PlacementIntent,
    group_id: u64,
) ?MergedGroupStatus {
    var latest: ?table_manager.GroupStatusReport = null;
    var creation: table_manager.GroupCreationEvidence = .{};
    var leader_evidence: table_manager.GroupLeaderEvidence = .{};
    var voter_set_evidence: table_manager.VoterSetEvidence = .{};
    var healthy_voter_reports: u16 = 0;
    var transition_pending = false;
    var replay_required = false;
    var replay_caught_up = false;
    var cutover_ready = false;
    var reads_ready_after_cutover = false;
    var joint_consensus = false;

    for (stores) |store| {
        if (!store.live) continue;
        if (!std.mem.eql(u8, store.health_class, "healthy")) continue;
        const placement = currentPlacementForStore(
            placements,
            group_id,
            store,
        );
        if (placements.len > 0 and placement == null) continue;

        var counted_voter_for_store = false;
        for (store.group_statuses) |status| {
            if (status.group_id != group_id) continue;
            if (placement) |intent| {
                if (status.relocation_generation != intent.relocation_generation)
                    continue;
            }
            if (latest == null or status.updated_at_millis >= latest.?.updated_at_millis) {
                latest = status;
            }
            if (status.local_voter and !counted_voter_for_store) {
                healthy_voter_reports +|= 1;
                counted_voter_for_store = true;
            }
            creation.observe(status);
            leader_evidence.observe(store.store_id, status);
            voter_set_evidence.observe(status);
            transition_pending = transition_pending or status.transition_pending;
            replay_required = replay_required or status.replay_required;
            replay_caught_up = replay_caught_up or status.replay_caught_up;
            cutover_ready = cutover_ready or status.cutover_ready;
            reads_ready_after_cutover = reads_ready_after_cutover or status.reads_ready_after_cutover;
            joint_consensus = joint_consensus or status.joint_consensus;
        }
    }

    const base = latest orelse return null;
    const authoritative_leader = leader_evidence.resolve();
    const voter_set = voter_set_evidence.resolve(
        if (authoritative_leader) |candidate| candidate.report else null,
    );
    var merged: MergedGroupStatus = .{
        .group_id = base.group_id,
        .doc_count = base.doc_count,
        .disk_bytes = base.disk_bytes,
        .disk_bytes_known = base.disk_bytes_known,
        .empty = base.empty,
        .created_at_millis = creation.first_seen_millis,
        .updated_at_millis = base.updated_at_millis,
        .leader_known = false,
        .leader_store_id = 0,
        .voter_count_known = voter_set.voter_count_known,
        .voter_count = voter_set.voter_count,
        .voter_set_known = voter_set.voter_set_known,
        .voter_set_fingerprint = voter_set.voter_set_fingerprint,
        .healthy_voter_reports = healthy_voter_reports,
        .joint_consensus = joint_consensus,
        .readiness_from_leader = false,
        .transition_pending = transition_pending,
        .replay_required = replay_required,
        .replay_caught_up = replay_caught_up,
        .cutover_ready = cutover_ready,
        .reads_ready_after_cutover = reads_ready_after_cutover,
    };
    if (authoritative_leader) |leader| {
        merged.leader_known = true;
        merged.leader_store_id = leader.store_id;
        merged.readiness_from_leader = true;
        if (voter_set.from_leader) {
            merged.joint_consensus = leader.report.joint_consensus;
        }
        merged.transition_pending = leader.report.transition_pending;
        merged.replay_required = leader.report.replay_required;
        merged.replay_caught_up = leader.report.replay_caught_up;
        merged.cutover_ready = leader.report.cutover_ready;
        merged.reads_ready_after_cutover = leader.report.reads_ready_after_cutover;
    }
    return merged;
}

test "metadata reconciler requires exact leader voter evidence for placement readiness" {
    const placements = [_]raft_reconciler.PlacementIntent{
        .{
            .record = .{ .group_id = 7001, .replica_id = 1, .local_node_id = 1 },
            .peer_node_ids = &.{ 1, 2 },
        },
        .{
            .record = .{ .group_id = 7001, .replica_id = 2, .local_node_id = 2 },
            .peer_node_ids = &.{ 1, 2 },
        },
    };
    const current = CurrentMetadataState{ .placement_intents = &placements };
    var evidence = try StoreEvidenceIndex.init(std.testing.allocator, current);
    defer evidence.deinit();
    const fingerprint = table_manager.voterSetFingerprint(&.{ 1, 2 }, null);

    try std.testing.expect(!evidence.hasFullHealthyPlacement(
        7001,
        .{
            .group_id = 7001,
            .leader_known = true,
            .readiness_from_leader = true,
            .voter_count_known = true,
            .voter_set_known = true,
            .voter_set_fingerprint = fingerprint,
            .voter_count = 2,
            .healthy_voter_reports = 1,
        },
    ));
    try std.testing.expect(evidence.hasFullHealthyPlacement(
        7001,
        .{
            .group_id = 7001,
            .leader_known = true,
            .readiness_from_leader = true,
            .voter_count_known = true,
            .voter_set_known = true,
            .voter_set_fingerprint = fingerprint,
            .voter_count = 2,
            .healthy_voter_reports = 2,
        },
    ));
    try std.testing.expect(!evidence.hasFullHealthyPlacement(
        7001,
        .{
            .group_id = 7001,
            .leader_known = true,
            .readiness_from_leader = true,
            .voter_count_known = true,
            .voter_set_known = true,
            .voter_set_fingerprint = table_manager.voterSetFingerprint(&.{ 1, 3 }, null),
            .voter_count = 2,
            .healthy_voter_reports = 2,
        },
    ));
}

fn monotonicMillis() u64 {
    return @intCast(@divTrunc(platform_time.monotonicNs(), std.time.ns_per_ms));
}

const TestMedianKeyLookup = struct {
    median_key: []const u8,

    fn iface(self: *@This()) MedianKeyLookup {
        return .{
            .ptr = self,
            .vtable = &.{
                .fetch_median_key = fetchMedianKey,
            },
        };
    }

    fn fetchMedianKey(ptr: *anyopaque, alloc: std.mem.Allocator, _: u64) !?[]u8 {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        return try alloc.dupe(u8, self.median_key);
    }
};

fn groupStatusFresh(
    config: Reconciler.Config,
    status: MergedGroupStatus,
    now_ms: u64,
) bool {
    return observationFresh(config, status.updated_at_millis, now_ms);
}

fn observationFresh(config: Reconciler.Config, updated_at_millis: u64, now_ms: u64) bool {
    if (updated_at_millis == 0) return false;
    if (now_ms < updated_at_millis) {
        return updated_at_millis - now_ms <= config.stats_clock_skew_millis;
    }
    return now_ms - updated_at_millis <= config.stats_stale_after_millis;
}

test "metadata reconciler bounds future-skewed group status freshness" {
    const config: Reconciler.Config = .{
        .stats_stale_after_millis = 60_000,
        .stats_clock_skew_millis = 5_000,
    };
    try std.testing.expect(groupStatusFresh(
        config,
        .{ .group_id = 1, .updated_at_millis = 104_999 },
        100_000,
    ));
    try std.testing.expect(!groupStatusFresh(
        config,
        .{ .group_id = 1, .updated_at_millis = 105_001 },
        100_000,
    ));
    try std.testing.expect(!groupStatusFresh(
        config,
        .{ .group_id = 1, .updated_at_millis = 39_999 },
        100_000,
    ));
}

fn groupStatusReadyForAutomaticPlanning(status: MergedGroupStatus) bool {
    return status.leader_known and
        status.readiness_from_leader and
        status.voter_count_known and
        status.voter_set_known and
        groupStatusStableForAutomaticPlanning(status);
}

fn groupStatusStableForAutomaticPlanning(status: MergedGroupStatus) bool {
    return !status.joint_consensus and
        !status.transition_pending and
        !status.replay_required and
        !status.replay_caught_up and
        !status.cutover_ready and
        !status.reads_ready_after_cutover and
        !status.restore_pending;
}

fn groupSizeObservationConclusive(status: MergedGroupStatus) bool {
    if (!status.disk_bytes_known) return false;
    // A non-empty replica necessarily owns primary storage. A known zero
    // paired with live documents is a transient status-publication boundary,
    // not evidence that the shard is below its split threshold.
    return status.doc_count == 0 or status.disk_bytes != 0;
}

test "metadata reconciler requires explicit coherent disk size evidence" {
    const Case = struct {
        known: bool,
        docs: u64,
        bytes: u64,
        conclusive: bool,
    };
    for ([_]Case{
        .{ .known = false, .docs = 0, .bytes = 0, .conclusive = false },
        .{ .known = false, .docs = 0, .bytes = 180, .conclusive = false },
        .{ .known = false, .docs = 12, .bytes = 0, .conclusive = false },
        .{ .known = false, .docs = 12, .bytes = 180, .conclusive = false },
        .{ .known = true, .docs = 0, .bytes = 0, .conclusive = true },
        .{ .known = true, .docs = 0, .bytes = 180, .conclusive = true },
        .{ .known = true, .docs = 12, .bytes = 0, .conclusive = false },
        .{ .known = true, .docs = 12, .bytes = 180, .conclusive = true },
    }) |case| {
        try std.testing.expectEqual(case.conclusive, groupSizeObservationConclusive(.{
            .group_id = 4511,
            .doc_count = case.docs,
            .disk_bytes = case.bytes,
            .disk_bytes_known = case.known,
        }));
    }
}

fn managerGroupBusy(
    manager: *table_manager.TableManager,
    first_group_id: u64,
    second_group_id: u64,
    transition_id: u64,
) bool {
    var split_it = manager.split_intents.iterator();
    while (split_it.next()) |entry| {
        if (entry.key_ptr.* == transition_id) continue;
        const intent = entry.value_ptr.*;
        if (intent.source_group_id == first_group_id or intent.source_group_id == second_group_id) return true;
        if (intent.destination_group_id == first_group_id or intent.destination_group_id == second_group_id) return true;
    }
    var merge_it = manager.merge_intents.iterator();
    while (merge_it.next()) |entry| {
        if (entry.key_ptr.* == transition_id) continue;
        const intent = entry.value_ptr.*;
        if (intent.donor_group_id == first_group_id or intent.donor_group_id == second_group_id) return true;
        if (intent.receiver_group_id == first_group_id or intent.receiver_group_id == second_group_id) return true;
    }
    return false;
}

fn deriveAutomaticTransitionId(prefix: []const u8, first: u64, second: u64, key: ?[]const u8) u64 {
    var hasher = std.hash.Wyhash.init(0x5a1d_2026_7a11);
    hasher.update(prefix);
    hasher.update(std.mem.asBytes(&first));
    hasher.update(std.mem.asBytes(&second));
    if (key) |bytes| hasher.update(bytes);
    const id = hasher.final();
    return if (id == 0) 1 else id;
}

fn deriveAutomaticSplitDestinationId(
    planning_index: *const AutomaticPlanningIndex,
    source_group_id: u64,
    split_key: []const u8,
    prior_split_epoch: u64,
) u64 {
    // A retired merge donor or rolled-back mounted group stays reserved.
    // Rotate only when admission durably advances the source epoch.
    const seed = if (prior_split_epoch == 0) @as(u64, 0x5a1d_2026_d35a) else std.hash.Wyhash.hash(
        0x5a1d_2026_d35a,
        &std.mem.toBytes(std.mem.nativeToLittle(u64, prior_split_epoch)),
    );
    var attempt: u64 = 0;
    while (attempt < 8) : (attempt += 1) {
        var hasher = std.hash.Wyhash.init(seed +% attempt);
        hasher.update(std.mem.asBytes(&source_group_id));
        hasher.update(split_key);
        const candidate = group_ids.dataGroupIdFromHash(hasher.final());
        if (candidate == 0) continue;
        if (!planning_index.groupExists(candidate)) return candidate;
    }
    return 0;
}

fn containsU64(values: []const u64, needle: u64) bool {
    for (values) |value| {
        if (value == needle) return true;
    }
    return false;
}

fn rangesAdjacent(a: table_manager.RangeRecord, b: table_manager.RangeRecord) bool {
    if (a.end_key) |a_end| {
        if (std.mem.eql(u8, a_end, b.start_key)) return true;
    }
    if (b.end_key) |b_end| {
        if (std.mem.eql(u8, b_end, a.start_key)) return true;
    }
    return false;
}

fn keyStrictlyInsideRange(key: []const u8, start_key: []const u8, end_key: ?[]const u8) bool {
    if (std.mem.order(u8, key, start_key) != .gt) return false;
    if (end_key) |end| {
        if (std.mem.order(u8, key, end) != .lt) return false;
    }
    return true;
}

fn freeSplitIntentOwned(alloc: std.mem.Allocator, intent: table_manager.SplitIntent) void {
    alloc.free(intent.split_key);
    if (intent.rollback_reason) |reason| alloc.free(reason);
}

fn freeMergeIntentOwned(alloc: std.mem.Allocator, intent: table_manager.MergeIntent) void {
    if (intent.rollback_reason) |reason| alloc.free(reason);
}

const ActiveTransitionContractIndex = struct {
    const BoundaryKey = struct {
        table_id: u64,
        key: []const u8,
    };

    const BoundaryKeyContext = struct {
        pub fn hash(_: @This(), boundary: BoundaryKey) u64 {
            var hasher = std.hash.Wyhash.init(0x7472_616e_7369_746e);
            hasher.update(std.mem.asBytes(&boundary.table_id));
            hasher.update(boundary.key);
            return hasher.final();
        }

        pub fn eql(
            _: @This(),
            lhs: BoundaryKey,
            rhs: BoundaryKey,
        ) bool {
            return lhs.table_id == rhs.table_id and
                std.mem.eql(u8, lhs.key, rhs.key);
        }
    };

    const BoundaryMap = std.HashMapUnmanaged(
        BoundaryKey,
        u64,
        BoundaryKeyContext,
        80,
    );

    const TableConfiguration = struct {
        table_id: u64,
        table_name: []const u8,
        schema_json: []const u8,
        read_schema_json: []const u8,
        indexes_json: []const u8,
        placements_pinned: bool = false,

        fn fromContract(
            contract: transition_state.TransitionTableContract,
        ) TableConfiguration {
            return .{
                .table_id = contract.table_id,
                .table_name = contract.table_name,
                .schema_json = contract.schema_json,
                .read_schema_json = contract.read_schema_json,
                .indexes_json = contract.indexes_json,
            };
        }

        fn eql(self: TableConfiguration, other: TableConfiguration) bool {
            return self.table_id == other.table_id and
                std.mem.eql(u8, self.table_name, other.table_name) and
                std.mem.eql(u8, self.schema_json, other.schema_json) and
                std.mem.eql(u8, self.read_schema_json, other.read_schema_json) and
                std.mem.eql(u8, self.indexes_json, other.indexes_json);
        }

        fn matches(
            self: TableConfiguration,
            table: table_manager.TableRecord,
        ) bool {
            return table.table_id == self.table_id and
                std.mem.eql(u8, table.name, self.table_name) and
                std.mem.eql(u8, table.schema_json, self.schema_json) and
                std.mem.eql(u8, table.read_schema_json, self.read_schema_json) and
                std.mem.eql(u8, table.indexes_json, self.indexes_json);
        }
    };

    alloc: std.mem.Allocator,
    by_table: std.AutoHashMapUnmanaged(
        u64,
        TableConfiguration,
    ) = .empty,
    table_by_group: std.AutoHashMapUnmanaged(u64, u64) = .empty,
    range_mutation_fences: std.AutoHashMapUnmanaged(u64, void) = .empty,

    fn init(
        alloc: std.mem.Allocator,
        current: CurrentMetadataState,
    ) !ActiveTransitionContractIndex {
        var self: ActiveTransitionContractIndex = .{ .alloc = alloc };
        errdefer self.deinit();
        var active_transition_count: usize = 0;
        for (current.split_transitions) |record| {
            if (!transitionPhaseTerminal(record.phase))
                active_transition_count = try std.math.add(
                    usize,
                    active_transition_count,
                    1,
                );
        }
        for (current.merge_transitions) |record| {
            if (!transitionPhaseTerminal(record.phase))
                active_transition_count = try std.math.add(
                    usize,
                    active_transition_count,
                    1,
                );
        }
        try self.by_table.ensureTotalCapacity(
            alloc,
            @intCast(active_transition_count),
        );
        for (current.split_transitions) |record| {
            if (transitionPhaseTerminal(record.phase)) continue;
            try record.table_contract.validateForSplit();
            try self.addContract(record.table_contract, record.phase == .cutover_pending);
        }
        for (current.merge_transitions) |record| {
            if (transitionPhaseTerminal(record.phase)) continue;
            try record.table_contract.validateForMerge(
                record.allow_doc_identity_reassignment,
            );
            try self.addContract(record.table_contract, record.phase == .cutover_pending or record.phase == .rolling_back);
        }
        var contract_it = self.by_table.iterator();
        while (contract_it.next()) |entry| {
            const current_table = findTableRecord(
                current.tables,
                entry.key_ptr.*,
            ) orelse return error.TransitionTableContractViolated;
            if (!entry.value_ptr.matches(current_table))
                return error.TransitionTableContractViolated;
            if (!usesStatementMerge(current_table)) entry.value_ptr.placements_pinned = false;
        }

        const group_capacity = try std.math.mul(
            usize,
            active_transition_count,
            2,
        );
        try self.table_by_group.ensureTotalCapacity(alloc, @intCast(group_capacity));
        try self.range_mutation_fences.ensureTotalCapacity(
            alloc,
            @intCast(group_capacity),
        );
        for (current.split_transitions) |record| {
            if (transitionPhaseTerminal(record.phase)) continue;
            try self.addGroup(record.source_group_id, record.table_contract.table_id);
            try self.addGroup(record.destination_group_id, record.table_contract.table_id);
        }
        for (current.merge_transitions) |record| {
            if (transitionPhaseTerminal(record.phase)) continue;
            try self.addGroup(record.donor_group_id, record.table_contract.table_id);
            try self.addGroup(record.receiver_group_id, record.table_contract.table_id);
        }
        return self;
    }

    pub fn deinit(self: *ActiveTransitionContractIndex) void {
        self.by_table.deinit(self.alloc);
        self.table_by_group.deinit(self.alloc);
        self.range_mutation_fences.deinit(self.alloc);
        self.* = undefined;
    }

    fn addContract(
        self: *ActiveTransitionContractIndex,
        contract: transition_state.TransitionTableContract,
        pin_placements: bool,
    ) !void {
        try contract.validate();
        const configuration = TableConfiguration.fromContract(contract);
        const entry = self.by_table.getOrPutAssumeCapacity(contract.table_id);
        if (entry.found_existing) {
            if (!entry.value_ptr.eql(configuration))
                return error.ConflictingTableTransitionContract;
        } else entry.value_ptr.* = configuration;
        if (pin_placements) entry.value_ptr.placements_pinned = true;
    }

    fn addGroup(
        self: *ActiveTransitionContractIndex,
        group_id: u64,
        table_id: u64,
    ) !void {
        if (group_id == 0) return error.InvalidTransitionGroup;
        const entry = self.table_by_group.getOrPutAssumeCapacity(group_id);
        if (entry.found_existing) {
            if (entry.value_ptr.* != table_id)
                return error.ConflictingGroupTransitionContract;
        } else {
            entry.value_ptr.* = table_id;
        }
        self.range_mutation_fences.putAssumeCapacity(group_id, {});
    }

    fn fenceAdjacentRangeMutations(
        self: *ActiveTransitionContractIndex,
        ranges: []const table_manager.RangeRecord,
    ) !void {
        if (self.table_by_group.count() == 0 or ranges.len == 0) return;

        var by_start: BoundaryMap = .empty;
        defer by_start.deinit(self.alloc);
        var by_end: BoundaryMap = .empty;
        defer by_end.deinit(self.alloc);
        try by_start.ensureTotalCapacity(self.alloc, @intCast(ranges.len));
        try by_end.ensureTotalCapacity(self.alloc, @intCast(ranges.len));

        for (ranges) |range| {
            try putRangeBoundary(
                &by_start,
                self.alloc,
                .{ .table_id = range.table_id, .key = range.start_key },
                range.group_id,
            );
            if (range.end_key) |end_key| {
                try putRangeBoundary(
                    &by_end,
                    self.alloc,
                    .{ .table_id = range.table_id, .key = end_key },
                    range.group_id,
                );
            }
        }

        for (ranges) |range| {
            if (!self.table_by_group.contains(range.group_id)) continue;
            if (by_end.get(.{
                .table_id = range.table_id,
                .key = range.start_key,
            })) |predecessor_group_id| {
                try self.range_mutation_fences.put(
                    self.alloc,
                    predecessor_group_id,
                    {},
                );
            }
            if (range.end_key) |end_key| {
                if (by_start.get(.{
                    .table_id = range.table_id,
                    .key = end_key,
                })) |successor_group_id| {
                    try self.range_mutation_fences.put(
                        self.alloc,
                        successor_group_id,
                        {},
                    );
                }
            }
        }
    }

    fn putRangeBoundary(
        map: *BoundaryMap,
        alloc: std.mem.Allocator,
        boundary: BoundaryKey,
        group_id: u64,
    ) !void {
        const entry = try map.getOrPut(alloc, boundary);
        if (entry.found_existing and entry.value_ptr.* != group_id)
            return error.DuplicateRangeBoundary;
        entry.value_ptr.* = group_id;
    }

    fn get(
        self: *const ActiveTransitionContractIndex,
        table_id: u64,
    ) ?TableConfiguration {
        return self.by_table.get(table_id);
    }

    fn pinsPlacement(self: *const ActiveTransitionContractIndex, group_id: u64, range: ?table_manager.RangeRecord) bool {
        // Split destinations have a transition contract before a public range.
        const table_id = if (range) |r| r.table_id else self.tableIdForGroup(group_id) orelse return false;
        return (self.get(table_id) orelse return false).placements_pinned;
    }

    fn tableIdForGroup(
        self: *const ActiveTransitionContractIndex,
        group_id: u64,
    ) ?u64 {
        return self.table_by_group.get(group_id);
    }

    fn rangeMutationFenced(
        self: *const ActiveTransitionContractIndex,
        group_id: u64,
    ) bool {
        return self.range_mutation_fences.contains(group_id);
    }
};

fn transitionPhaseTerminal(phase: transition_state.TransitionPhase) bool {
    return phase == .finalized or phase == .rolled_back;
}

pub fn usesStatementMerge(table: table_manager.TableRecord) bool {
    return table.requires_statement_timeline or table.statement_timeline != null;
}

// Both ordinary drivers can see a plain prepare record. Resolve ownership
// from the physical table before any observation, admission or cleanup.
pub fn allowOrdinaryMerge(alloc: std.mem.Allocator, store: anytype, group: u64, record: transition_state.MergeTransitionRecord) !bool {
    const contract = record.table_contract;
    const table = try store.getTable(alloc, group, contract.table_id) orelse return false;
    defer table_manager.freeTable(alloc, table);
    return !usesStatementMerge(table) and std.mem.eql(u8, table.name, contract.table_name);
}

fn tableMatchesTransitionContract(
    table: table_manager.TableRecord,
    contract: transition_state.TransitionTableContract,
) bool {
    return table.table_id == contract.table_id and
        std.mem.eql(u8, table.name, contract.table_name) and
        std.mem.eql(u8, table.schema_json, contract.schema_json) and
        std.mem.eql(u8, table.read_schema_json, contract.read_schema_json) and
        std.mem.eql(u8, table.indexes_json, contract.indexes_json);
}

fn cloneSplitRecord(alloc: std.mem.Allocator, record: transition_state.SplitTransitionRecord) !transition_state.SplitTransitionRecord {
    const split_key = if (record.split_key) |value|
        try alloc.dupe(u8, value)
    else
        null;
    const source_range_end = if (record.source_range_end) |value|
        alloc.dupe(u8, value) catch |err| {
            if (split_key) |owned| alloc.free(owned);
            return err;
        }
    else
        null;
    const rollback_reason = if (record.rollback_reason) |value|
        alloc.dupe(u8, value) catch |err| {
            if (source_range_end) |owned| alloc.free(owned);
            if (split_key) |owned| alloc.free(owned);
            return err;
        }
    else
        null;
    const table_contract = record.table_contract.clone(alloc) catch |err| {
        if (rollback_reason) |owned| alloc.free(owned);
        if (source_range_end) |owned| alloc.free(owned);
        if (split_key) |owned| alloc.free(owned);
        return err;
    };
    return .{
        .transition_id = record.transition_id,
        .attempt_epoch = record.attempt_epoch,
        .source_group_id = record.source_group_id,
        .destination_group_id = record.destination_group_id,
        .phase = record.phase,
        .split_key = split_key,
        .source_range_end = source_range_end,
        .rollback_reason = rollback_reason,
        .table_contract = table_contract,
    };
}

fn tableRecordsEqual(a: table_manager.TableRecord, b: table_manager.TableRecord) bool {
    return a.storage.engine == b.storage.engine and
        a.object_storage_generation == b.object_storage_generation and
        std.mem.eql(u8, &a.object_storage_identity, &b.object_storage_identity) and
        a.table_id == b.table_id and
        a.desired_replica_count == b.desired_replica_count and
        a.min_ranges == b.min_ranges and
        std.mem.eql(u8, a.description, b.description) and
        std.mem.eql(u8, a.schema_json, b.schema_json) and
        std.mem.eql(u8, a.read_schema_json, b.read_schema_json) and
        std.mem.eql(u8, a.indexes_json, b.indexes_json) and
        std.mem.eql(u8, a.replication_sources_json, b.replication_sources_json) and
        std.mem.eql(u8, a.placement_role, b.placement_role) and
        std.mem.eql(u8, a.name, b.name);
}

/// One immutable readiness view per reconciliation round. Each placement and
/// acknowledgement is visited once, independent of the number of migrations.
pub const SchemaMigrationReadiness = struct {
    arena: std.heap.ArenaAllocator,
    tables: std.AutoHashMapUnmanaged(u64, State) = .empty,
    const State = struct {
        version: u32,
        hosts: usize = 0,
        missing: usize = 0,
        fn ready(self: State) bool {
            return self.hosts != 0 and self.missing == 0;
        }
    };
    pub fn deinit(self: *SchemaMigrationReadiness) void {
        self.arena.deinit();
    }
    pub fn ready(self: *const SchemaMigrationReadiness, table_id: u64) bool {
        const state = self.tables.get(table_id) orelse return false;
        return state.ready();
    }

    pub fn init(alloc: std.mem.Allocator, current: CurrentMetadataState, desired_tables: []const table_manager.TableRecord) !SchemaMigrationReadiness {
        var result: SchemaMigrationReadiness = .{ .arena = std.heap.ArenaAllocator.init(alloc) };
        errdefer result.deinit();
        const a = result.arena.allocator();
        for (desired_tables) |table| {
            if (table.read_schema_json.len == 0) continue;
            try result.tables.put(a, table.table_id, .{ .version = try schemaVersion(a, table.schema_json) });
        }
        if (result.tables.count() == 0) return result;
        var ranges: std.AutoHashMapUnmanaged(u64, u64) = .empty;
        for (current.ranges) |range| try ranges.put(a, range.group_id, range.table_id);
        var progress: std.AutoHashMapUnmanaged(struct { table_id: u64, node_id: u64, version: u32 }, void) = .empty;
        for (current.schema_progresses) |record| try progress.put(a, .{ .table_id = record.table_id, .node_id = record.node_id, .version = record.schema_version }, {});
        const HostKey = struct { table_id: u64, node_id: u64 };
        var hosts: std.AutoHashMapUnmanaged(HostKey, void) = .empty;
        for (current.placement_intents) |intent| {
            const table_id = ranges.get(intent.record.group_id) orelse continue;
            const state = result.tables.getPtr(table_id) orelse continue;
            const key: HostKey = .{ .table_id = table_id, .node_id = intent.record.local_node_id };
            const entry = try hosts.getOrPut(a, key);
            if (entry.found_existing) continue;
            state.hosts += 1;
            if (!progress.contains(.{ .table_id = table_id, .node_id = key.node_id, .version = state.version })) state.missing += 1;
        }
        return result;
    }
};

fn maybeFinalizeSchemaMigration(
    alloc: std.mem.Allocator,
    readiness: *const SchemaMigrationReadiness,
    desired: *table_manager.TableRecord,
) !void {
    if (desired.read_schema_json.len == 0) return;

    if (!readiness.ready(desired.table_id)) return;
    try @import("schema_migration_finalization.zig").apply(alloc, desired);
}

// Retained solely as the workload equality oracle.
fn schemaMigrationReadyReference(
    alloc: std.mem.Allocator,
    current: CurrentMetadataState,
    table_id: u64,
    target_version: u32,
) !bool {
    var hosting_node_ids = std.ArrayListUnmanaged(u64).empty;
    defer hosting_node_ids.deinit(alloc);

    for (current.placement_intents) |intent| {
        if (!rangeBelongsToTable(current.ranges, intent.record.group_id, table_id)) continue;
        if (containsU64(hosting_node_ids.items, intent.record.local_node_id)) continue;
        try hosting_node_ids.append(alloc, intent.record.local_node_id);
    }

    if (hosting_node_ids.items.len == 0) return false;
    for (hosting_node_ids.items) |node_id| {
        if (findSchemaProgress(current.schema_progresses, table_id, node_id, target_version) == null) return false;
    }
    return true;
}

fn schemaVersion(alloc: std.mem.Allocator, schema_json: []const u8) !u32 {
    if (schema_json.len == 0) return 0;
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, schema_json, .{});
    defer parsed.deinit();
    const object = switch (parsed.value) {
        .object => |object| object,
        else => return error.InvalidTableSchema,
    };
    const version_value = object.get("version") orelse return 0;
    return switch (version_value) {
        .integer => |value| blk: {
            if (value < 0) return error.InvalidTableSchema;
            break :blk std.math.cast(u32, value) orelse return error.InvalidTableSchema;
        },
        else => return error.InvalidTableSchema,
    };
}

fn findSchemaProgress(
    records: []const table_manager.SchemaProgressRecord,
    table_id: u64,
    node_id: u64,
    schema_version: u32,
) ?table_manager.SchemaProgressRecord {
    for (records) |record| {
        if (record.table_id == table_id and record.node_id == node_id and record.schema_version == schema_version) return record;
    }
    return null;
}

fn rangeBelongsToTable(records: []const table_manager.RangeRecord, group_id: u64, table_id: u64) bool {
    for (records) |record| {
        if (record.group_id == group_id and record.table_id == table_id) return true;
    }
    return false;
}

fn rangeRecordsEqual(a: table_manager.RangeRecord, b: table_manager.RangeRecord) bool {
    return a.group_id == b.group_id and
        a.table_id == b.table_id and
        std.mem.eql(u8, a.start_key, b.start_key) and
        optionalBytesEqual(a.end_key, b.end_key) and
        std.mem.eql(u8, a.restore_backup_id, b.restore_backup_id) and
        std.mem.eql(u8, a.restore_artifact_backup_id, b.restore_artifact_backup_id) and
        std.mem.eql(u8, a.restore_location, b.restore_location) and
        std.mem.eql(u8, a.restore_snapshot_path, b.restore_snapshot_path) and
        std.mem.eql(u8, a.restore_connection, b.restore_connection) and
        a.restore_artifact_size_bytes == b.restore_artifact_size_bytes and
        std.mem.eql(u8, a.restore_artifact_sha256, b.restore_artifact_sha256) and
        a.restore_native_manifest_size_bytes == b.restore_native_manifest_size_bytes and
        std.mem.eql(u8, a.restore_native_manifest_sha256, b.restore_native_manifest_sha256) and
        std.mem.eql(u8, &a.restore_admission_fingerprint, &b.restore_admission_fingerprint) and
        std.mem.eql(
            u8,
            &a.completed_restore_fingerprint,
            &b.completed_restore_fingerprint,
        ) and
        a.split_attempt_epoch == b.split_attempt_epoch;
}

fn findTableRecord(records: []const table_manager.TableRecord, table_id: u64) ?table_manager.TableRecord {
    for (records) |record| {
        if (record.table_id == table_id) return record;
    }
    return null;
}

fn findRangeRecord(records: []const table_manager.RangeRecord, group_id: u64) ?table_manager.RangeRecord {
    for (records) |record| {
        if (record.group_id == group_id) return record;
    }
    return null;
}

fn splitAdmissionExpectedEpoch(
    current: CurrentMetadataState,
    desired_ranges: []const table_manager.RangeRecord,
    split: transition_state.SplitTransitionRecord,
) ?u64 {
    if (split.phase != .prepare or split.attempt_epoch == 0 or split.split_key == null) return null;
    const source = findRangeRecord(current.ranges, split.source_group_id) orelse return null;
    const desired_source = findRangeRecord(desired_ranges, split.source_group_id) orelse return null;
    if (source.split_attempt_epoch == std.math.maxInt(u64) or
        split.attempt_epoch != source.split_attempt_epoch + 1 or
        !optionalBytesEqual(source.end_key, split.source_range_end))
    {
        return null;
    }
    var publishable_source = desired_source;
    publishable_source.split_attempt_epoch = source.split_attempt_epoch;
    if (!rangeRecordsEqual(source, publishable_source)) return null;
    return source.split_attempt_epoch;
}

const SplitRangePublication = union(enum) {
    none,
    blocked,
    publish_epoch: u64,
};

fn splitRangePublication(
    current: CurrentMetadataState,
    desired_splits: []const transition_state.SplitTransitionRecord,
    desired_range: table_manager.RangeRecord,
) SplitRangePublication {
    for (desired_splits) |split| {
        if (split.source_group_id != desired_range.group_id or
            split.attempt_epoch != desired_range.split_attempt_epoch or
            split.phase != .prepare or
            split.attempt_epoch == 0 or
            findSplitRecord(current.split_transitions, split.transition_id) != null)
        {
            continue;
        }
        const previous_epoch = split.attempt_epoch - 1;
        const current_source = findRangeRecord(current.ranges, split.source_group_id);
        if (current_source == null or current_source.?.split_attempt_epoch == previous_epoch)
            return .{ .publish_epoch = previous_epoch };
        // A stale or consumed epoch must never fall through to the ordinary
        // range upsert path. Only the atomic admission command may advance the
        // durable source epoch for a new split.
        return .blocked;
    }
    return .none;
}

fn allocSplitProvisioningRanges(
    alloc: std.mem.Allocator,
    ranges: []const table_manager.RangeRecord,
    splits: []const transition_state.SplitTransitionRecord,
) ![]table_manager.RangeRecord {
    var out = std.ArrayListUnmanaged(table_manager.RangeRecord).empty;
    errdefer out.deinit(alloc);
    for (splits) |split| {
        if (split.table_contract.integrity_protocol == .none and
            (try @import("relational_topology_admission.zig").coordinated(alloc, split.table_contract.schema_json) or
                try @import("relational_topology_admission.zig").coordinated(alloc, split.table_contract.read_schema_json))) continue;
        if (findRangeRecord(ranges, split.destination_group_id) != null) continue;
        const source = findRangeRecord(ranges, split.source_group_id) orelse continue;
        const split_key = split.split_key orelse continue;
        try out.append(alloc, .{
            .group_id = split.destination_group_id,
            .range_id = split.destination_group_id,
            .table_id = source.table_id,
            .start_key = split_key,
            .end_key = if (split.source_range_end) |end_key| end_key else source.end_key,
            .doc_identity_shard_id = source.doc_identity_shard_id,
            .doc_identity_range_id = source.doc_identity_range_id,
        });
    }
    return try out.toOwnedSlice(alloc);
}

fn cloneMergeRecord(alloc: std.mem.Allocator, record: transition_state.MergeTransitionRecord) !transition_state.MergeTransitionRecord {
    const table_contract = try record.table_contract.clone(alloc);
    errdefer {
        var owned_contract = table_contract;
        owned_contract.deinitOwned(alloc);
    }
    return .{
        .online = record.online,
        .transition_id = record.transition_id,
        .donor_group_id = record.donor_group_id,
        .receiver_group_id = record.receiver_group_id,
        .phase = record.phase,
        .rollback_reason = if (record.rollback_reason) |value| try alloc.dupe(u8, value) else null,
        .allow_doc_identity_reassignment = record.allow_doc_identity_reassignment,
        .table_contract = table_contract,
    };
}

fn splitRecordsEqual(a: transition_state.SplitTransitionRecord, b: transition_state.SplitTransitionRecord) bool {
    return a.transition_id == b.transition_id and
        a.attempt_epoch == b.attempt_epoch and
        a.source_group_id == b.source_group_id and
        a.destination_group_id == b.destination_group_id and
        a.phase == b.phase and
        optionalBytesEqual(a.split_key, b.split_key) and
        optionalBytesEqual(a.source_range_end, b.source_range_end) and
        optionalBytesEqual(a.rollback_reason, b.rollback_reason) and
        a.table_contract.eql(b.table_contract);
}

fn mergeRecordsEqual(a: transition_state.MergeTransitionRecord, b: transition_state.MergeTransitionRecord) bool {
    return std.meta.eql(a.online, b.online) and a.transition_id == b.transition_id and
        a.donor_group_id == b.donor_group_id and
        a.receiver_group_id == b.receiver_group_id and
        a.phase == b.phase and
        a.allow_doc_identity_reassignment == b.allow_doc_identity_reassignment and
        optionalBytesEqual(a.rollback_reason, b.rollback_reason) and
        a.table_contract.eql(b.table_contract);
}

fn optionalBytesEqual(a: ?[]const u8, b: ?[]const u8) bool {
    if (a == null and b == null) return true;
    if (a == null or b == null) return false;
    return std.mem.eql(u8, a.?, b.?);
}

fn findSplitRecord(records: []const transition_state.SplitTransitionRecord, transition_id: u64) ?transition_state.SplitTransitionRecord {
    for (records) |record| {
        if (record.transition_id == transition_id) return record;
    }
    return null;
}

fn findMergeRecord(records: []const transition_state.MergeTransitionRecord, transition_id: u64) ?transition_state.MergeTransitionRecord {
    for (records) |record| {
        if (record.transition_id == transition_id) return record;
    }
    return null;
}

fn findSplitObservation(records: []const SplitRuntimeObservation, transition_id: u64) ?transition_state.SplitObservation {
    for (records) |record| {
        if (record.transition_id == transition_id) return record.observation;
    }
    return null;
}

fn findMergeObservation(records: []const MergeRuntimeObservation, transition_id: u64) ?transition_state.MergeObservation {
    for (records) |record| {
        if (record.transition_id == transition_id) return record.observation;
    }
    return null;
}

fn defaultSplitObservation() transition_state.SplitObservation {
    return transition_state.unpreparedSplitObservation();
}

fn defaultMergeObservation(record: transition_state.MergeTransitionRecord) transition_state.MergeObservation {
    return .{
        .donor = .{
            .phase = .prepare,
            .donor_group_id = record.donor_group_id,
            .receiver_group_id = record.receiver_group_id,
            .receiver_accepts_donor_range = false,
            .bootstrapped = false,
            .replay_required = false,
            .replay_caught_up = false,
            .cutover_ready = false,
            .receiver_ready_for_reads = false,
            .donor_delta_sequence = 0,
            .receiver_delta_sequence = 0,
        },
        .receiver = .{
            .phase = .prepare,
            .donor_group_id = record.donor_group_id,
            .receiver_group_id = record.receiver_group_id,
            .receiver_accepts_donor_range = false,
            .bootstrapped = false,
            .replay_required = false,
            .replay_caught_up = false,
            .cutover_ready = false,
            .receiver_ready_for_reads = false,
            .donor_delta_sequence = 0,
            .receiver_delta_sequence = 0,
        },
    };
}

fn transitionTableContractForTest(
    table_id: u64,
    table_name: []const u8,
    shard_id: u64,
    range_id: u64,
) transition_state.TransitionTableContract {
    return .{
        .table_id = table_id,
        .table_name = table_name,
        .schema_json = "",
        .indexes_json = "{}",
        .source_identity = .{ .shard_id = shard_id, .range_id = range_id },
        .target_identity = .{ .shard_id = shard_id, .range_id = range_id },
    };
}

test "metadata reconciler publishes table contracts before admitting transitions" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 10, .name = "docs" });
    try manager.upsertRange(.{
        .group_id = 101,
        .table_id = 10,
        .start_key = "doc:a",
        .end_key = "doc:m",
        .doc_identity_shard_id = 101,
        .doc_identity_range_id = 101,
    });
    try manager.upsertRange(.{
        .group_id = 102,
        .table_id = 10,
        .start_key = "doc:m",
        .end_key = "doc:z",
        .doc_identity_shard_id = 101,
        .doc_identity_range_id = 101,
    });
    try manager.requestSplit(.{
        .transition_id = 7001,
        .table_id = 10,
        .source_group_id = 101,
        .destination_group_id = 103,
        .split_key = "doc:h",
    });
    try manager.requestMerge(.{
        .transition_id = 7002,
        .table_id = 10,
        .donor_group_id = 102,
        .receiver_group_id = 101,
    });

    var reconciler = Reconciler.init(std.testing.allocator);
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{});
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 1), plan.table_upserts.len);
    try std.testing.expectEqual(@as(usize, 2), plan.range_upserts.len);
    const published_source = findRangeRecord(plan.range_upserts, 101) orelse
        return error.TestExpectedEqual;
    try std.testing.expectEqual(@as(u64, 0), published_source.split_attempt_epoch);
    try std.testing.expectEqual(@as(usize, 0), plan.split_admissions.len);
    try std.testing.expectEqual(@as(usize, 0), plan.split_upserts.len);
    try std.testing.expectEqual(@as(usize, 0), plan.merge_upserts.len);
    try std.testing.expectEqual(@as(usize, 0), plan.split_steps.len);
    try std.testing.expectEqual(@as(usize, 0), plan.merge_steps.len);

    var admission_plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = plan.table_upserts,
        .ranges = plan.range_upserts,
    });
    defer admission_plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), admission_plan.table_upserts.len);
    try std.testing.expectEqual(@as(usize, 0), admission_plan.range_upserts.len);
    try std.testing.expectEqual(@as(usize, 1), admission_plan.split_admissions.len);
    try std.testing.expectEqual(@as(u64, 0), admission_plan.split_admissions[0].expected_source_epoch);
    try std.testing.expectEqual(@as(usize, 0), admission_plan.split_upserts.len);
    try std.testing.expectEqual(@as(usize, 1), admission_plan.merge_upserts.len);
}

test "relational topology admission leaves unavailable transitions pending without blocking catalog work" {
    const alloc = std.testing.allocator;
    var manager = table_manager.TableManager.init(alloc);
    defer manager.deinit();
    const constrained: table_manager.TableRecord = .{ .table_id = 10, .name = "rows", .schema_json = "{\"unique_constraints\":[{\"name\":\"pk\"}]}" };
    const range: table_manager.RangeRecord = .{ .group_id = 101, .table_id = 10, .start_key = "" };
    try manager.upsertTable(constrained);
    try manager.upsertTable(.{ .table_id = 11, .name = "unrelated" });
    try manager.upsertRange(range);
    try manager.requestSplit(.{ .transition_id = 9001, .table_id = 10, .source_group_id = 101, .destination_group_id = 102, .split_key = "m" });
    const requested_splits = try manager.listDesiredSplitTransitions(alloc);
    defer manager.freeSplitTransitions(alloc, requested_splits);
    const blocked_provisioning = try allocSplitProvisioningRanges(alloc, &.{range}, requested_splits);
    defer alloc.free(blocked_provisioning);
    try std.testing.expectEqual(@as(usize, 0), blocked_provisioning.len);
    var reconciler = Reconciler.init(alloc);
    var pending = try reconciler.computePlan(&manager, &.{}, &.{}, .{ .tables = &.{constrained}, .ranges = &.{range} });
    defer pending.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 0), pending.split_admissions.len);
    try std.testing.expectEqual(@as(usize, 1), pending.table_upserts.len);
    const capable: table_manager.StoreRecord = .{ .store_id = 1, .node_id = 1, .reporter_incarnation = 8, .relational_topology_protocol_version = table_manager.relational_topology_protocol_version };
    var ready = try reconciler.computePlan(&manager, &.{}, &.{}, .{ .tables = &.{constrained}, .ranges = &.{range}, .stores = &.{capable} });
    defer ready.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), ready.split_admissions.len);
    try std.testing.expectEqual(.distributed_quiescent_v1, ready.split_admissions[0].record.table_contract.integrity_protocol);
    var migrating = constrained;
    migrating.read_schema_json = "{}";
    try manager.upsertTable(migrating);
    var migration = try reconciler.computePlan(&manager, &.{}, &.{}, .{ .tables = &.{migrating}, .ranges = &.{range}, .stores = &.{capable} });
    defer migration.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 0), migration.split_admissions.len);
}

test "metadata reconciler provisions split destination without publishing overlapping range" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 10, .name = "docs", .desired_replica_count = 1 });
    try manager.upsertRange(.{
        .group_id = 101,
        .table_id = 10,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });
    try manager.requestSplit(.{
        .transition_id = 7003,
        .table_id = 10,
        .source_group_id = 101,
        .destination_group_id = 103,
        .split_key = "doc:m",
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);
    const source_range = findRangeRecord(ranges, 101) orelse
        return error.TestExpectedEqual;
    var projected_source = source_range;
    projected_source.split_attempt_epoch = 0;
    const projected_ranges = [_]table_manager.RangeRecord{projected_source};
    const current_placements = [_]raft_reconciler.PlacementIntent{.{
        .record = .{ .group_id = 101, .replica_id = 1, .local_node_id = 1 },
        .peer_node_ids = &.{1},
    }};
    const candidates = [_]@import("state.zig").CandidatePlacementInfo{.{
        .node_id = 1,
        .role = "data",
        .failure_domain = "",
        .priority = 0,
        .status_tag = .preferred,
        .retain_current = true,
    }};

    var reconciler = Reconciler.init(std.testing.allocator);
    var plan = try reconciler.computePlan(&manager, &.{1}, &candidates, .{
        .tables = tables,
        .ranges = &projected_ranges,
        .placement_intents = &current_placements,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.range_upserts.len);
    try std.testing.expect(findPlacementIntent(plan.placement_upserts, 103, 1) != null);
    try std.testing.expectEqual(@as(usize, 1), plan.split_admissions.len);
    try std.testing.expectEqual(@as(usize, 0), plan.split_upserts.len);
}

test "metadata reconciler keeps primary placement while a requested split awaits statement activation" {
    const a = std.testing.allocator;
    var manager = table_manager.TableManager.init(a);
    defer manager.deinit();
    const table: table_manager.TableRecord = .{ .table_id = 10, .name = "docs", .desired_replica_count = 1, .requires_statement_timeline = true };
    const source: table_manager.RangeRecord = .{ .group_id = 101, .range_id = 101, .table_id = 10, .start_key = "" };
    try manager.upsertTable(table);
    try manager.upsertRange(source);
    try manager.requestSplit(.{ .transition_id = 7003, .table_id = 10, .source_group_id = 101, .destination_group_id = 103, .split_key = "doc:m" });
    const candidates = [_]@import("state.zig").CandidatePlacementInfo{.{
        .node_id = 1,
        .role = "data",
        .failure_domain = "",
        .priority = 0,
        .status_tag = .preferred,
        .retain_current = true,
    }};
    var reconciler = Reconciler.init(a);
    defer reconciler.deinit();
    var plan = try reconciler.computePlan(&manager, &.{1}, &candidates, .{
        .tables = &.{table},
        .ranges = &.{source},
        .reallocation_request = .{ .request_id = 1, .requested_at_ms = 1 },
    });
    defer plan.deinit(a);
    try std.testing.expect(findPlacementIntent(plan.placement_upserts, 101, 1) != null);
    try std.testing.expect(findPlacementIntent(plan.placement_upserts, 103, 1) == null);
    try std.testing.expectEqual(0, plan.range_upserts.len);
    try std.testing.expectEqual(0, plan.split_admissions.len);
    try std.testing.expect(!plan.range_reallocation_complete and plan.clear_reallocation_request == null);

    // The manager retains the requested attempt until the catalog is ready.
    const requested = try manager.listDesiredSplitTransitions(a);
    defer manager.freeSplitTransitions(a, requested);
    try std.testing.expectEqual(1, requested.len);
    const admitted = try manager.listRanges(a);
    defer manager.freeRanges(a, admitted);
    var recovery = try reconciler.computePlan(&manager, &.{1}, &candidates, .{
        .tables = &.{table},
        .ranges = admitted,
        .split_transitions = requested,
    });
    defer recovery.deinit(a);
    try std.testing.expect(findPlacementIntent(recovery.placement_upserts, 103, 1) != null);
    try std.testing.expectEqual(0, recovery.split_admissions.len);
    try std.testing.expectEqual(1, recovery.split_steps.len);
}

test "metadata reconciler never publishes a split epoch without atomic admission" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    const desired_table: table_manager.TableRecord = .{
        .table_id = 10,
        .name = "docs",
        .desired_replica_count = 1,
    };
    try manager.upsertTable(desired_table);
    try manager.upsertRange(.{
        .group_id = 101,
        .range_id = 101,
        .table_id = 10,
        .start_key = "doc:a",
        .end_key = "doc:z",
        .doc_identity_shard_id = 101,
        .doc_identity_range_id = 101,
        .split_attempt_epoch = 2,
    });
    try manager.requestSplit(.{
        .transition_id = 7004,
        .table_id = 10,
        .source_group_id = 101,
        .destination_group_id = 102,
        .split_key = "doc:m",
    });

    const stale_source: table_manager.RangeRecord = .{
        .group_id = 101,
        .range_id = 101,
        .table_id = 10,
        .start_key = "doc:a",
        .end_key = "doc:z",
        .doc_identity_shard_id = 101,
        .doc_identity_range_id = 101,
        .split_attempt_epoch = 1,
    };
    var reconciler = Reconciler.init(std.testing.allocator);
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = &.{desired_table},
        .ranges = &.{stale_source},
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.range_upserts.len);
    try std.testing.expectEqual(@as(usize, 0), plan.split_admissions.len);
    try std.testing.expectEqual(@as(usize, 0), plan.split_upserts.len);
}

test "metadata reconciler resumes projected transition after authority handoff" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 10, .name = "docs" });
    try manager.upsertRange(.{
        .group_id = 101,
        .table_id = 10,
        .start_key = "doc:a",
        .end_key = "doc:m",
        .split_attempt_epoch = 1,
    });
    try manager.upsertRange(.{
        .group_id = 102,
        .table_id = 10,
        .start_key = "doc:m",
        .end_key = "doc:z",
    });
    const projected = [_]transition_state.SplitTransitionRecord{.{
        .transition_id = 7101,
        .attempt_epoch = 1,
        .source_group_id = 101,
        .destination_group_id = 103,
        .split_key = "doc:h",
        .source_range_end = "doc:m",
        .table_contract = transitionTableContractForTest(10, "docs", 101, 101),
    }};
    try manager.syncProjectedSplitTransitions(&projected);

    const desired = try manager.listDesiredSplitTransitions(std.testing.allocator);
    defer manager.freeSplitTransitions(std.testing.allocator, desired);
    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    var reconciler = Reconciler.init(std.testing.allocator);
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .split_transitions = desired,
        .split_observations = &.{
            .{
                .transition_id = 7101,
                .observation = defaultSplitObservation(),
            },
        },
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.table_upserts.len);
    try std.testing.expectEqual(@as(usize, 0), plan.range_upserts.len);
    try std.testing.expectEqual(@as(usize, 0), plan.split_admissions.len);
    try std.testing.expectEqual(@as(usize, 0), plan.split_upserts.len);
    try std.testing.expectEqual(@as(usize, 0), plan.split_removals.len);
    try std.testing.expectEqual(@as(usize, 1), plan.split_steps.len);
    try std.testing.expectEqual(transition_controller.SplitExecutionStateTag.awaiting_source_start, plan.split_steps[0].execution.tag);
    try std.testing.expect(plan.split_steps[0].execution.action == .prepare_split_source);
}

test "metadata reconciler never removes an unterminated durable transition" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();
    try manager.upsertTable(.{ .table_id = 10, .name = "docs" });
    try manager.upsertRange(.{
        .group_id = 101,
        .table_id = 10,
        .start_key = "doc:a",
        .end_key = "doc:m",
        .split_attempt_epoch = 1,
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);
    const durable = [_]transition_state.SplitTransitionRecord{.{
        .transition_id = 7102,
        .attempt_epoch = 1,
        .source_group_id = 101,
        .destination_group_id = 103,
        .split_key = "doc:h",
        .source_range_end = "doc:m",
        .table_contract = transitionTableContractForTest(10, "docs", 101, 101),
    }};

    var reconciler = Reconciler.init(std.testing.allocator);
    defer reconciler.deinit();
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .split_transitions = &durable,
        .split_observations = &.{.{
            .transition_id = 7102,
            .observation = defaultSplitObservation(),
        }},
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.split_removals.len);
    try std.testing.expectEqual(@as(usize, 0), plan.split_admissions.len);
    try std.testing.expectEqual(@as(usize, 1), plan.split_steps.len);
    try std.testing.expectEqual(@as(u64, 1), plan.split_steps[0].record.attempt_epoch);

    var finalized_observation = defaultSplitObservation();
    finalized_observation.status.phase = .finalized;
    var terminal_plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .split_transitions = &durable,
        .split_observations = &.{.{
            .transition_id = 7102,
            .observation = finalized_observation,
        }},
    });
    defer terminal_plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), terminal_plan.split_removals.len);
    try std.testing.expectEqual(@as(usize, 1), terminal_plan.split_upserts.len);
    try std.testing.expectEqual(transition_state.TransitionPhase.finalized, terminal_plan.split_upserts[0].phase);
}

test "metadata reconciler preserves dropped table topology until transitions terminate" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    const tables = [_]table_manager.TableRecord{.{
        .table_id = 10,
        .name = "docs",
    }};
    const ranges = [_]table_manager.RangeRecord{
        .{
            .group_id = 101,
            .table_id = 10,
            .start_key = "doc:a",
            .end_key = "doc:m",
        },
        .{
            .group_id = 102,
            .table_id = 10,
            .start_key = "doc:m",
            .end_key = "doc:z",
        },
    };
    const placements = [_]raft_reconciler.PlacementIntent{
        .{
            .record = .{ .group_id = 101, .replica_id = 1, .local_node_id = 1 },
            .peer_node_ids = &.{1},
        },
        .{
            .record = .{ .group_id = 102, .replica_id = 1, .local_node_id = 1 },
            .peer_node_ids = &.{1},
        },
        .{
            .record = .{ .group_id = 103, .replica_id = 1, .local_node_id = 1 },
            .peer_node_ids = &.{1},
        },
    };
    const transitions = [_]transition_state.SplitTransitionRecord{.{
        .transition_id = 7104,
        .attempt_epoch = 1,
        .source_group_id = 101,
        .destination_group_id = 103,
        .split_key = "doc:h",
        .source_range_end = "doc:m",
        .table_contract = transitionTableContractForTest(10, "docs", 101, 101),
    }};

    var reconciler = Reconciler.init(std.testing.allocator);
    defer reconciler.deinit();
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = &tables,
        .ranges = &ranges,
        .placement_intents = &placements,
        .split_transitions = &transitions,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.table_removals.len);
    try std.testing.expectEqual(@as(usize, 0), plan.range_removals.len);
    try std.testing.expectEqual(@as(usize, 0), plan.placement_removals.len);
    try std.testing.expectEqual(@as(usize, 0), plan.placement_upserts.len);
}

test "metadata reconciler fences transition groups without serializing unrelated ranges" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();
    try manager.upsertTable(.{ .table_id = 10, .name = "docs" });
    try manager.upsertRange(.{
        .group_id = 101,
        .table_id = 10,
        .start_key = "doc:a",
        .end_key = "doc:g",
        .split_attempt_epoch = 2,
    });
    try manager.upsertRange(.{
        .group_id = 102,
        .table_id = 10,
        .start_key = "doc:g",
        .end_key = "doc:m",
        .split_attempt_epoch = 1,
    });
    try manager.upsertRange(.{
        .group_id = 103,
        .table_id = 10,
        .start_key = "doc:m",
        .end_key = "doc:u",
    });
    try manager.upsertRange(.{
        .group_id = 104,
        .table_id = 10,
        .start_key = "doc:u",
        .end_key = null,
    });

    const tables = [_]table_manager.TableRecord{.{
        .table_id = 10,
        .name = "docs",
    }};
    const ranges = [_]table_manager.RangeRecord{
        .{
            .group_id = 101,
            .table_id = 10,
            .start_key = "doc:a",
            .end_key = "doc:g",
            .split_attempt_epoch = 1,
        },
        .{
            .group_id = 102,
            .table_id = 10,
            .start_key = "doc:g",
            .end_key = "doc:m",
        },
        .{
            .group_id = 103,
            .table_id = 10,
            .start_key = "doc:m",
            .end_key = "doc:t",
        },
        .{
            .group_id = 104,
            .table_id = 10,
            .start_key = "doc:t",
            .end_key = null,
        },
    };
    const transitions = [_]transition_state.SplitTransitionRecord{.{
        .transition_id = 7108,
        .attempt_epoch = 1,
        .source_group_id = 101,
        .destination_group_id = 105,
        .split_key = "doc:d",
        .source_range_end = "doc:g",
        .table_contract = transitionTableContractForTest(10, "docs", 101, 101),
    }};

    var reconciler = Reconciler.init(std.testing.allocator);
    defer reconciler.deinit();
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = &tables,
        .ranges = &ranges,
        .split_transitions = &transitions,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 2), plan.range_upserts.len);
    try std.testing.expectEqual(@as(usize, 0), plan.range_removals.len);
    try std.testing.expect(findRangeRecord(plan.range_upserts, 101) == null);
    try std.testing.expect(findRangeRecord(plan.range_upserts, 102) == null);
    try std.testing.expect(findRangeRecord(plan.range_upserts, 103) != null);
    try std.testing.expect(findRangeRecord(plan.range_upserts, 104) != null);
}

test "metadata reconciler serializes structural table mutation behind transitions" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();
    try manager.upsertTable(.{
        .table_id = 10,
        .name = "docs",
        .description = "new description",
        .schema_json = "{\"version\":2}",
    });
    try manager.upsertRange(.{
        .group_id = 101,
        .table_id = 10,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    const current_tables = [_]table_manager.TableRecord{.{
        .table_id = 10,
        .name = "docs",
        .description = "old description",
    }};
    const current_ranges = [_]table_manager.RangeRecord{.{
        .group_id = 101,
        .table_id = 10,
        .start_key = "doc:a",
        .end_key = "doc:z",
    }};
    const transitions = [_]transition_state.SplitTransitionRecord{.{
        .transition_id = 7105,
        .attempt_epoch = 1,
        .source_group_id = 101,
        .destination_group_id = 103,
        .split_key = "doc:m",
        .source_range_end = "doc:z",
        .table_contract = transitionTableContractForTest(10, "docs", 101, 101),
    }};

    var reconciler = Reconciler.init(std.testing.allocator);
    defer reconciler.deinit();
    var structural_plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = &current_tables,
        .ranges = &current_ranges,
        .split_transitions = &transitions,
    });
    defer structural_plan.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 0), structural_plan.table_upserts.len);

    try manager.upsertTable(.{
        .table_id = 10,
        .name = "docs",
        .description = "new description",
    });
    var descriptive_plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = &current_tables,
        .ranges = &current_ranges,
        .split_transitions = &transitions,
    });
    defer descriptive_plan.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 1), descriptive_plan.table_upserts.len);
    try std.testing.expectEqualStrings(
        "new description",
        descriptive_plan.table_upserts[0].description,
    );
}

test "metadata reconciler rejects conflicting active table contracts" {
    const contracts = [_]transition_state.SplitTransitionRecord{
        .{
            .transition_id = 7106,
            .attempt_epoch = 1,
            .source_group_id = 101,
            .destination_group_id = 103,
            .table_contract = transitionTableContractForTest(10, "docs", 101, 101),
        },
        .{
            .transition_id = 7107,
            .attempt_epoch = 1,
            .source_group_id = 102,
            .destination_group_id = 104,
            .table_contract = .{
                .table_id = 10,
                .table_name = "docs",
                .schema_json = "{\"version\":2}",
                .indexes_json = "{}",
                .source_identity = .{ .shard_id = 101, .range_id = 101 },
                .target_identity = .{ .shard_id = 101, .range_id = 101 },
            },
        },
    };
    try std.testing.expectError(
        error.ConflictingTableTransitionContract,
        ActiveTransitionContractIndex.init(std.testing.allocator, .{
            .split_transitions = &contracts,
        }),
    );
}

test "metadata reconciler allows concurrent range contracts for one table" {
    const tables = [_]table_manager.TableRecord{.{
        .table_id = 10,
        .name = "docs",
    }};
    const transitions = [_]transition_state.SplitTransitionRecord{
        .{
            .transition_id = 7110,
            .attempt_epoch = 1,
            .source_group_id = 101,
            .destination_group_id = 103,
            .table_contract = transitionTableContractForTest(
                10,
                "docs",
                101,
                1001,
            ),
        },
        .{
            .transition_id = 7111,
            .attempt_epoch = 1,
            .source_group_id = 102,
            .destination_group_id = 104,
            .table_contract = transitionTableContractForTest(
                10,
                "docs",
                102,
                1002,
            ),
        },
    };
    var index = try ActiveTransitionContractIndex.init(
        std.testing.allocator,
        .{
            .tables = &tables,
            .split_transitions = &transitions,
        },
    );
    defer index.deinit();

    try std.testing.expectEqual(@as(usize, 1), index.by_table.count());
    try std.testing.expectEqual(@as(?u64, 10), index.tableIdForGroup(101));
    try std.testing.expectEqual(@as(?u64, 10), index.tableIdForGroup(104));
}

test "metadata reconciler rejects catalog drift from active table contract" {
    const tables = [_]table_manager.TableRecord{.{
        .table_id = 10,
        .name = "docs",
        .schema_json = "{\"version\":2}",
    }};
    const transitions = [_]transition_state.SplitTransitionRecord{.{
        .transition_id = 7109,
        .attempt_epoch = 1,
        .source_group_id = 101,
        .destination_group_id = 103,
        .table_contract = transitionTableContractForTest(10, "docs", 101, 101),
    }};
    try std.testing.expectError(
        error.TransitionTableContractViolated,
        ActiveTransitionContractIndex.init(std.testing.allocator, .{
            .tables = &tables,
            .split_transitions = &transitions,
        }),
    );
}

test "metadata reconciler preserves admitted split identity" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();
    try manager.upsertTable(.{ .table_id = 10, .name = "docs" });
    try manager.upsertRange(.{
        .group_id = 101,
        .table_id = 10,
        .start_key = "doc:a",
        .end_key = "doc:m",
        .split_attempt_epoch = 2,
    });
    const desired = [_]transition_state.SplitTransitionRecord{.{
        .transition_id = 7103,
        .attempt_epoch = 2,
        .source_group_id = 101,
        .destination_group_id = 103,
        .split_key = "doc:h",
        .source_range_end = "doc:m",
        .table_contract = transitionTableContractForTest(10, "docs", 101, 101),
    }};
    try manager.syncProjectedSplitTransitions(&desired);

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);
    const admitted = [_]transition_state.SplitTransitionRecord{.{
        .transition_id = 7103,
        .attempt_epoch = 1,
        .source_group_id = 101,
        .destination_group_id = 103,
        .split_key = "doc:h",
        .source_range_end = "doc:m",
        .table_contract = transitionTableContractForTest(10, "docs", 101, 101),
    }};

    var reconciler = Reconciler.init(std.testing.allocator);
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .split_transitions = &admitted,
        .split_observations = &.{.{
            .transition_id = 7103,
            .observation = defaultSplitObservation(),
        }},
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.split_upserts.len);
    try std.testing.expectEqual(@as(usize, 0), plan.split_removals.len);
    try std.testing.expectEqual(@as(usize, 1), plan.split_steps.len);
    try std.testing.expectEqual(@as(u64, 1), plan.split_steps[0].record.attempt_epoch);
}

test "metadata reconciler rolls back existing split with stale doc identity namespace" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 11, .name = "docs" });
    try manager.upsertRange(.{
        .group_id = 1101,
        .range_id = 9001,
        .table_id = 11,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });
    try manager.requestSplit(.{
        .transition_id = 7201,
        .table_id = 11,
        .source_group_id = 1101,
        .destination_group_id = 1102,
        .split_key = "doc:m",
    });

    const desired = try manager.listDesiredSplitTransitions(std.testing.allocator);
    defer manager.freeSplitTransitions(std.testing.allocator, desired);
    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    const statuses = [_]MergedGroupStatus{.{
        .group_id = 1101,
        .doc_count = 10,
        .disk_bytes = 10,
        .empty = false,
        .updated_at_millis = monotonicMillis(),
        .doc_identity = .{
            .namespace_table_id = 11,
            .namespace_shard_id = 1101,
            .namespace_range_id = 9001,
            .next_ordinal = 11,
            .allocated_ordinals = 10,
            .live_ordinals = 10,
            .rebuild_required = true,
        },
    }};

    var reconciler = Reconciler.init(std.testing.allocator);
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .merged_group_statuses = &statuses,
        .split_transitions = desired,
        .split_observations = &.{.{
            .transition_id = 7201,
            .observation = defaultSplitObservation(),
        }},
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 1), plan.split_upserts.len);
    try std.testing.expectEqual(@as(usize, 0), plan.split_steps.len);
    try std.testing.expectEqual(@as(u64, 7201), plan.split_upserts[0].transition_id);
    try std.testing.expectEqualStrings(doc_identity_transition_rollback_reason, plan.split_upserts[0].rollback_reason.?);
}

test "metadata reconciler does not upsert desired split with stale doc identity namespace" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 12, .name = "docs" });
    try manager.upsertRange(.{
        .group_id = 1201,
        .range_id = 9101,
        .table_id = 12,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });
    try manager.requestSplit(.{
        .transition_id = 7301,
        .table_id = 12,
        .source_group_id = 1201,
        .destination_group_id = 1202,
        .split_key = "doc:m",
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    const statuses = [_]MergedGroupStatus{.{
        .group_id = 1201,
        .doc_count = 10,
        .disk_bytes = 10,
        .empty = false,
        .updated_at_millis = monotonicMillis(),
        .doc_identity = .{
            .namespace_table_id = 12,
            .namespace_shard_id = 1201,
            .namespace_range_id = 9101,
            .next_ordinal = 11,
            .allocated_ordinals = 10,
            .live_ordinals = 10,
            .rebuild_required = true,
        },
    }};

    var reconciler = Reconciler.init(std.testing.allocator);
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .merged_group_statuses = &statuses,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.split_upserts.len);
    try std.testing.expectEqual(@as(usize, 0), plan.split_steps.len);

    const missing_statuses = [_]MergedGroupStatus{.{
        .group_id = 1299,
        .doc_count = 10,
        .disk_bytes = 10,
        .empty = false,
        .updated_at_millis = monotonicMillis(),
        .doc_identity = .{
            .namespace_table_id = 12,
            .namespace_shard_id = 1299,
            .namespace_range_id = 9199,
            .next_ordinal = 11,
            .allocated_ordinals = 10,
            .live_ordinals = 10,
        },
    }};
    var missing_status_plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .merged_group_statuses = &missing_statuses,
    });
    defer missing_status_plan.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 0), missing_status_plan.split_upserts.len);
    try std.testing.expectEqual(@as(usize, 0), missing_status_plan.split_steps.len);
}

test "metadata reconciler distinguishes repair from rebalance placement changes" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 20, .name = "docs", .desired_replica_count = 2 });
    try manager.upsertRange(.{
        .group_id = 2001,
        .table_id = 20,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    const current_rebalance = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 2001, .replica_id = 1, .local_node_id = 1, .bootstrap_mode = .persisted }, .peer_node_ids = &.{ 1, 2 } },
        .{ .record = .{ .group_id = 2001, .replica_id = 2, .local_node_id = 2, .bootstrap_mode = .persisted }, .peer_node_ids = &.{ 1, 2 } },
    };
    const candidates_rebalance = [_]@import("state.zig").CandidatePlacementInfo{
        .{ .node_id = 1, .role = "data", .failure_domain = "rack-a", .priority = 2, .status_tag = .overloaded, .available_bytes = 950, .lease_pressure = 95, .read_load = 180, .write_load = 120, .retain_current = false },
        .{ .node_id = 2, .role = "data", .failure_domain = "rack-b", .priority = 0, .status_tag = .preferred, .available_bytes = 850, .lease_pressure = 10, .read_load = 15, .write_load = 10, .retain_current = true },
        .{ .node_id = 3, .role = "data", .failure_domain = "rack-c", .priority = 0, .status_tag = .preferred, .available_bytes = 800, .lease_pressure = 12, .read_load = 18, .write_load = 10, .retain_current = true },
    };
    const rebalance_fingerprint = table_manager.voterSetFingerprint(&.{ 1, 2 }, null);
    const rebalance_status_time = monotonicMillis();
    const rebalance_stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 1,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{.{
                .group_id = 2001,
                .local_leader = true,
                .local_voter = true,
                .voter_count = 2,
                .voter_set_known = true,
                .voter_set_fingerprint = rebalance_fingerprint,
                .updated_at_millis = rebalance_status_time,
            }})[0..]),
        },
        .{
            .store_id = 2,
            .node_id = 2,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{.{
                .group_id = 2001,
                .local_voter = true,
                .voter_count = 2,
                .voter_set_known = true,
                .voter_set_fingerprint = rebalance_fingerprint,
                .updated_at_millis = rebalance_status_time,
            }})[0..]),
        },
    };

    var reconciler = Reconciler.init(std.testing.allocator);
    var rebalance_plan = try reconciler.computePlan(&manager, &.{ 1, 2, 3 }, &candidates_rebalance, .{
        .placement_intents = &current_rebalance,
        .stores = &rebalance_stores,
    });
    defer rebalance_plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), rebalance_plan.repair_placement_groups);
    try std.testing.expectEqual(@as(usize, 1), rebalance_plan.rebalance_placement_groups);

    const current_repair = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 2001, .replica_id = 1, .local_node_id = 1, .bootstrap_mode = .persisted }, .peer_node_ids = &.{ 1, 2 } },
    };
    const candidates_repair = [_]@import("state.zig").CandidatePlacementInfo{
        .{ .node_id = 1, .role = "data", .failure_domain = "rack-a", .priority = 255, .status_tag = .excluded, .available_bytes = 0, .lease_pressure = 0, .read_load = 0, .write_load = 0, .retain_current = false },
        .{ .node_id = 2, .role = "data", .failure_domain = "rack-b", .priority = 0, .status_tag = .preferred, .available_bytes = 850, .lease_pressure = 10, .read_load = 15, .write_load = 10, .retain_current = true },
        .{ .node_id = 3, .role = "data", .failure_domain = "rack-c", .priority = 0, .status_tag = .preferred, .available_bytes = 800, .lease_pressure = 12, .read_load = 18, .write_load = 10, .retain_current = true },
    };

    var repair_plan = try reconciler.computePlan(&manager, &.{ 1, 2, 3 }, &candidates_repair, .{
        .placement_intents = &current_repair,
    });
    defer repair_plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 1), repair_plan.repair_placement_groups);
    try std.testing.expectEqual(@as(usize, 0), repair_plan.rebalance_placement_groups);

    // Equal cardinality does not imply rebalancing. The second member
    // can be excluded explicitly or absent from the live candidate list.
    var excluded = candidates_rebalance;
    excluded[1].status_tag = .excluded;
    for ([_][]const u64{ &.{ 1, 2, 3 }, &.{ 1, 3 } }, 0..) |nodes, i| {
        const available = [_]@import("state.zig").CandidatePlacementInfo{ excluded[0], excluded[2] };
        var replaced = try reconciler.computePlan(&manager, nodes, if (i == 0) &excluded else &available, .{
            .placement_intents = &current_rebalance,
            .stores = &rebalance_stores,
        });
        defer replaced.deinit(std.testing.allocator);
        try std.testing.expectEqual(1, replaced.repair_placement_groups);
        try std.testing.expectEqual(0, replaced.rebalance_placement_groups);
    }
}

test "metadata reconciler forced reallocation can place replicas on newly added nodes" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 21, .name = "docs", .desired_replica_count = 3 });
    try manager.upsertRange(.{
        .group_id = 2101,
        .table_id = 21,
        .start_key = "doc:a",
        .end_key = "doc:m",
    });
    try manager.upsertRange(.{
        .group_id = 2102,
        .table_id = 21,
        .start_key = "doc:m",
        .end_key = "doc:z",
    });

    const current = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 2101, .replica_id = 1, .local_node_id = 1, .bootstrap_mode = .persisted }, .peer_node_ids = &.{ 1, 2, 3 } },
        .{ .record = .{ .group_id = 2101, .replica_id = 2, .local_node_id = 2, .bootstrap_mode = .persisted }, .peer_node_ids = &.{ 1, 2, 3 } },
        .{ .record = .{ .group_id = 2101, .replica_id = 3, .local_node_id = 3, .bootstrap_mode = .persisted }, .peer_node_ids = &.{ 1, 2, 3 } },
        .{ .record = .{ .group_id = 2102, .replica_id = 1, .local_node_id = 1, .bootstrap_mode = .persisted }, .peer_node_ids = &.{ 1, 2, 3 } },
        .{ .record = .{ .group_id = 2102, .replica_id = 2, .local_node_id = 2, .bootstrap_mode = .persisted }, .peer_node_ids = &.{ 1, 2, 3 } },
        .{ .record = .{ .group_id = 2102, .replica_id = 3, .local_node_id = 3, .bootstrap_mode = .persisted }, .peer_node_ids = &.{ 1, 2, 3 } },
    };
    const candidates = [_]@import("state.zig").CandidatePlacementInfo{
        .{ .node_id = 1, .role = "data", .failure_domain = "", .priority = 0, .status_tag = .preferred, .retain_current = true },
        .{ .node_id = 2, .role = "data", .failure_domain = "", .priority = 0, .status_tag = .preferred, .retain_current = true },
        .{ .node_id = 3, .role = "data", .failure_domain = "", .priority = 0, .status_tag = .preferred, .retain_current = true },
        .{ .node_id = 4, .role = "data", .failure_domain = "", .priority = 0, .status_tag = .preferred, .retain_current = true },
    };
    const stable_fingerprint = table_manager.voterSetFingerprint(&.{ 1, 2, 3 }, null);
    const stable_status_time = monotonicMillis();
    const stable_stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 1,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{
                .{ .group_id = 2101, .local_leader = true, .local_voter = true, .voter_count = 3, .voter_set_known = true, .voter_set_fingerprint = stable_fingerprint, .updated_at_millis = stable_status_time },
                .{ .group_id = 2102, .local_leader = true, .local_voter = true, .voter_count = 3, .voter_set_known = true, .voter_set_fingerprint = stable_fingerprint, .updated_at_millis = stable_status_time },
            })[0..]),
        },
        .{
            .store_id = 2,
            .node_id = 2,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{
                .{ .group_id = 2101, .local_voter = true, .voter_count = 3, .voter_set_known = true, .voter_set_fingerprint = stable_fingerprint, .updated_at_millis = stable_status_time },
                .{ .group_id = 2102, .local_voter = true, .voter_count = 3, .voter_set_known = true, .voter_set_fingerprint = stable_fingerprint, .updated_at_millis = stable_status_time },
            })[0..]),
        },
        .{
            .store_id = 3,
            .node_id = 3,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{
                .{ .group_id = 2101, .local_voter = true, .voter_count = 3, .voter_set_known = true, .voter_set_fingerprint = stable_fingerprint, .updated_at_millis = stable_status_time },
                .{ .group_id = 2102, .local_voter = true, .voter_count = 3, .voter_set_known = true, .voter_set_fingerprint = stable_fingerprint, .updated_at_millis = stable_status_time },
            })[0..]),
        },
    };

    var reconciler = Reconciler.init(std.testing.allocator);
    var stable_plan = try reconciler.computePlan(&manager, &.{ 1, 2, 3, 4 }, &candidates, .{
        .placement_intents = &current,
        .stores = &stable_stores,
    });
    defer stable_plan.deinit(std.testing.allocator);
    try std.testing.expect(findPlacementIntent(stable_plan.placement_upserts, 2101, 4) == null);
    try std.testing.expect(findPlacementIntent(stable_plan.placement_upserts, 2102, 4) == null);

    var unconverged_forced_plan = try reconciler.computePlan(&manager, &.{ 1, 2, 3, 4 }, &candidates, .{
        .placement_intents = &current,
        .reallocation_request = .{ .request_id = 1, .requested_at_ms = 1 },
    });
    defer unconverged_forced_plan.deinit(std.testing.allocator);
    try std.testing.expect(findPlacementIntent(unconverged_forced_plan.placement_upserts, 2101, 4) == null);
    try std.testing.expect(findPlacementIntent(unconverged_forced_plan.placement_upserts, 2102, 4) == null);
    try std.testing.expect(unconverged_forced_plan.clear_reallocation_request == null);

    var forced_plan = try reconciler.computePlan(&manager, &.{ 1, 2, 3, 4 }, &candidates, .{
        .placement_intents = &current,
        .stores = &stable_stores,
        .reallocation_request = .{ .request_id = 1, .requested_at_ms = 1 },
    });
    defer forced_plan.deinit(std.testing.allocator);
    try std.testing.expect(forced_plan.forced_reallocation);
    try std.testing.expectEqual(@as(?u128, 1), forced_plan.clear_reallocation_request);
    try std.testing.expect(
        findPlacementIntent(forced_plan.placement_upserts, 2101, 4) != null or
            findPlacementIntent(forced_plan.placement_upserts, 2102, 4) != null,
    );
}

test "hidden initial FK owner receives placement without public topology publication" {
    const alloc = std.testing.allocator;
    var manager = table_manager.TableManager.initProvisioning(alloc);
    defer manager.deinit();
    const hidden_table: table_manager.TableRecord = .{ .table_id = 701, .name = "hidden-child", .desired_replica_count = 1 };
    const hidden_range: table_manager.RangeRecord = .{ .group_id = 1701, .table_id = 701, .start_key = "" };
    const candidates = [_]@import("state.zig").CandidatePlacementInfo{.{ .node_id = 9, .store_id = 9, .role = "data", .failure_domain = "rack-a" }};
    var reconciler = Reconciler.init(alloc);
    defer reconciler.deinit();
    var pending = try reconciler.computePlan(&manager, &.{9}, &candidates, .{
        .tables = &.{hidden_table},
        .ranges = &.{hidden_range},
        .initial_fk_owner_group_ids = &.{hidden_range.group_id},
    });
    defer pending.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), pending.placement_upserts.len);
    try std.testing.expectEqual(hidden_range.group_id, pending.placement_upserts[0].record.group_id);
    try std.testing.expectEqual(@as(usize, 0), pending.table_upserts.len);
    try std.testing.expectEqual(@as(usize, 0), pending.range_upserts.len);
    try std.testing.expectEqual(@as(usize, 0), pending.table_removals.len);
    try std.testing.expectEqual(@as(usize, 0), pending.range_removals.len);

    const placed = [_]raft_reconciler.PlacementIntent{.{
        .record = .{ .group_id = hidden_range.group_id, .replica_id = 1, .local_node_id = 9, .metadata_version = 1 },
        .store_id = 9,
        .peer_node_ids = &.{9},
    }};
    var terminal = try reconciler.computePlan(&manager, &.{9}, &candidates, .{
        .placement_intents = &placed,
        .placement_version_fences = &.{.{ .group_id = hidden_range.group_id, .local_node_id = 9, .version = 1 }},
    });
    defer terminal.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), terminal.placement_removals.len);
    try std.testing.expectEqual(hidden_range.group_id, terminal.placement_removals[0].group_id);

    // Publication transfers the same group into public topology. Existing
    // placement remains routable; it must not be retired and reprovisioned.
    try manager.upsertTable(hidden_table);
    try manager.upsertRange(hidden_range);
    var published = try reconciler.computePlan(&manager, &.{9}, &candidates, .{
        .tables = &.{hidden_table},
        .ranges = &.{hidden_range},
        .placement_intents = &placed,
        .placement_version_fences = &.{.{ .group_id = hidden_range.group_id, .local_node_id = 9, .version = 1 }},
    });
    defer published.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 0), published.placement_removals.len);
    try std.testing.expectEqual(@as(usize, 0), published.table_upserts.len);
    try std.testing.expectEqual(@as(usize, 0), published.range_upserts.len);
}

test "metadata reconciler serializes forced placement movement behind split provisioning" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 210, .name = "docs", .desired_replica_count = 3 });
    try manager.upsertRange(.{ .group_id = 2101, .table_id = 210, .start_key = "", .end_key = null });
    try manager.requestSplit(.{
        .transition_id = 21001,
        .table_id = 210,
        .source_group_id = 2101,
        .destination_group_id = 2102,
        .split_key = "doc:m",
    });

    const current = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 2101, .replica_id = 1, .local_node_id = 1, .bootstrap_mode = .persisted }, .store_id = 1, .peer_node_ids = &.{ 1, 2, 3 } },
        .{ .record = .{ .group_id = 2101, .replica_id = 2, .local_node_id = 2, .bootstrap_mode = .persisted }, .store_id = 2, .peer_node_ids = &.{ 1, 2, 3 } },
        .{ .record = .{ .group_id = 2101, .replica_id = 3, .local_node_id = 3, .bootstrap_mode = .persisted }, .store_id = 3, .peer_node_ids = &.{ 1, 2, 3 } },
    };
    const ranges = [_]table_manager.RangeRecord{.{
        .group_id = 2101,
        .range_id = 2101,
        .table_id = 210,
        .start_key = "",
        .end_key = null,
    }};
    const candidates = [_]@import("state.zig").CandidatePlacementInfo{
        .{ .node_id = 1, .store_id = 1, .role = "data", .failure_domain = "rack-a", .retain_current = true },
        .{ .node_id = 2, .store_id = 2, .role = "data", .failure_domain = "rack-b", .retain_current = true },
        .{ .node_id = 3, .store_id = 3, .role = "data", .failure_domain = "rack-c", .retain_current = true },
        .{ .node_id = 4, .store_id = 4, .role = "data", .failure_domain = "rack-d", .retain_current = true },
    };

    var reconciler = Reconciler.init(std.testing.allocator);
    var plan = try reconciler.computePlan(&manager, &.{ 1, 2, 3, 4 }, &candidates, .{
        .placement_intents = &current,
        .ranges = &ranges,
        .reallocation_request = .{ .request_id = 1, .requested_at_ms = 1 },
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expect(plan.forced_reallocation);
    try std.testing.expect(plan.clear_reallocation_request == null);
    try std.testing.expectEqual(@as(usize, 0), plan.placement_removals.len);
    try std.testing.expect(findPlacementIntent(plan.placement_upserts, 2101, 4) == null);
    var destination_placements: usize = 0;
    for (plan.placement_upserts) |intent| {
        if (intent.record.group_id == 2102) destination_placements += 1;
    }
    try std.testing.expectEqual(@as(usize, 3), destination_placements);

    // A prefix may publish the destination placements before the split
    // admission. A registration gap must keep these unpublished voters.
    var retry = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .ranges = &ranges,
        .placement_intents = plan.placement_upserts,
    });
    defer retry.deinit(std.testing.allocator);
    try std.testing.expectEqual(0, retry.placement_removals.len);
}

test "metadata reconciler keeps in-flight group placement sticky across repeated reallocation" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 211, .name = "docs", .desired_replica_count = 1 });
    try manager.upsertRange(.{ .group_id = 2111, .table_id = 211, .start_key = "", .end_key = null });

    const candidates = [_]@import("state.zig").CandidatePlacementInfo{
        .{ .node_id = 101, .store_id = 101, .role = "data", .failure_domain = "rack-a", .retain_current = true },
        .{ .node_id = 102, .store_id = 102, .role = "data", .failure_domain = "rack-b", .retain_current = true },
        .{ .node_id = 103, .store_id = 103, .role = "data", .failure_domain = "rack-c", .retain_current = true },
    };
    const placement_version_fences = [_]PlacementVersionFence{
        .{ .group_id = 2111, .local_node_id = 101, .version = 7 },
        .{ .group_id = 2111, .local_node_id = 102, .version = 7 },
        .{ .group_id = 2111, .local_node_id = 103, .version = 7 },
    };

    var reconciler = Reconciler.init(std.testing.allocator);
    var initial_plan = try reconciler.computePlan(&manager, &.{ 101, 102, 103 }, &candidates, .{
        .placement_version_fences = &placement_version_fences,
        .reallocation_request = .{ .request_id = 1, .requested_at_ms = 1 },
    });
    defer initial_plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 1), initial_plan.placement_upserts.len);
    try std.testing.expectEqual(@as(usize, 1), initial_plan.placement_upsert_preconditions.len);
    try std.testing.expectEqual(@as(u64, 7), initial_plan.placement_upsert_preconditions[0].expected_version_fence);
    const initial = initial_plan.placement_upserts[0];
    try std.testing.expectEqual(raft_reconciler.PlacementServingState.serving, initial.serving_state);

    var unready = initial;
    unready.serving_state = .bootstrapping;
    unready.relocation_doc_count_watermark = 1;
    const current = [_]raft_reconciler.PlacementIntent{unready};
    const merged_statuses = [_]MergedGroupStatus{.{
        .group_id = 2111,
        .doc_count = 1,
        .disk_bytes = 1024,
        .empty = false,
    }};
    var repeated_plan = try reconciler.computePlan(&manager, &.{ 101, 102, 103 }, &candidates, .{
        .placement_intents = &current,
        .merged_group_statuses = &merged_statuses,
        .reallocation_request = .{ .request_id = 1, .requested_at_ms = 1 },
    });
    defer repeated_plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 1), repeated_plan.placement_upserts.len);
    try std.testing.expectEqual(initial.record.local_node_id, repeated_plan.placement_upserts[0].record.local_node_id);
    try std.testing.expectEqual(raft_reconciler.PlacementServingState.bootstrapping, repeated_plan.placement_upserts[0].serving_state);
    try std.testing.expectEqual(@as(usize, 0), repeated_plan.placement_removals.len);
    try std.testing.expect(repeated_plan.clear_reallocation_request == null);
}

test "metadata reconciler matches the apply drain fence for node-only and store-backed placements" {
    const alloc = std.testing.allocator;
    var manager = table_manager.TableManager.init(alloc);
    defer manager.deinit();
    try manager.upsertTable(.{ .table_id = 1, .name = "docs", .desired_replica_count = 1 });
    try manager.upsertRange(.{ .group_id = 11, .table_id = 1, .start_key = "", .end_key = null });
    var reconciler = Reconciler.init(alloc);
    defer reconciler.deinit();
    const Case = struct {
        lifecycle: []const u8 = table_manager.node_lifecycle_active,
        store_id: u64 = 0,
        drain_store: bool = false,
        expect_drain: bool,
    };
    for ([_]Case{
        .{ .lifecycle = table_manager.node_lifecycle_draining, .expect_drain = true },
        .{ .lifecycle = table_manager.node_lifecycle_finalizing, .store_id = 17, .expect_drain = true },
        .{ .store_id = 17, .drain_store = true, .expect_drain = true },
        // A legacy node-only intent has no store header in its CAS.
        .{ .drain_store = true, .expect_drain = false },
        .{ .store_id = 17, .expect_drain = false },
    }) |case| {
        var plan = try reconciler.computePlan(&manager, &.{2}, &.{}, .{
            .placement_intents = &.{.{
                .record = .{ .group_id = 11, .replica_id = 1, .local_node_id = 1 },
                .peer_node_ids = &.{1},
                .store_id = case.store_id,
            }},
            .nodes = &.{ .{ .node_id = 1, .role = "data", .lifecycle = case.lifecycle }, .{ .node_id = 2, .role = "data" } },
            .stores = if (case.store_id == 0 and !case.drain_store) &.{} else &.{.{
                .node_id = 1,
                .store_id = 17,
                .role = "data",
                .live = true,
                .drain_requested = case.drain_store,
            }},
        });
        defer plan.deinit(alloc);
        try std.testing.expectEqual(2, plan.placement_upserts.len);
        try std.testing.expectEqual(0, plan.placement_removals.len);
        for (plan.placement_upserts, plan.placement_upsert_preconditions) |intent, precondition| {
            try std.testing.expectEqual(intent.record.local_node_id == 1 and case.expect_drain, precondition.expected_target_drain_requested);
        }
    }
}

test "metadata reconciler keeps relocation source serving while target bootstraps" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 220, .name = "docs", .desired_replica_count = 1 });
    try manager.upsertRange(.{ .group_id = 2201, .table_id = 220, .start_key = "", .end_key = null });

    const current = [_]raft_reconciler.PlacementIntent{.{
        .record = .{
            .group_id = 2201,
            .replica_id = 1,
            .local_node_id = 1,
        },
        .store_id = 11,
        .peer_node_ids = &.{1},
        .serving_state = .serving,
    }};
    const stores = [_]table_manager.StoreRecord{.{
        .store_id = 11,
        .node_id = 1,
        .role = "data",
        .health_class = "healthy",
        .live = true,
        .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{.{
            .group_id = 2201,
            .doc_count = 5,
            .disk_bytes = 2048,
            .empty = false,
            .local_leader = true,
            .local_voter = true,
            .voter_count = 1,
        }})[0..]),
    }};
    const candidates = [_]@import("state.zig").CandidatePlacementInfo{.{
        .node_id = 2,
        .store_id = 22,
        .role = "data",
        .failure_domain = "rack-b",
        .retain_current = false,
    }};

    var reconciler = Reconciler.init(std.testing.allocator);
    var plan = try reconciler.computePlan(&manager, &.{2}, &candidates, .{
        .placement_intents = &current,
        .stores = &stores,
        .reallocation_request = .{ .request_id = 1, .requested_at_ms = 1 },
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.placement_removals.len);
    const target = findPlacementIntent(plan.placement_upserts, 2201, 2) orelse return error.MissingRelocationTarget;
    try std.testing.expectEqual(raft_reconciler.PlacementServingState.bootstrapping, target.serving_state);
    try std.testing.expectEqual(@as(u64, 1), target.relocation_source_node_id);
    try std.testing.expectEqual(@as(u64, 5), target.relocation_doc_count_watermark);
    const source = findPlacementIntent(plan.placement_upserts, 2201, 1) orelse return error.MissingDrainingSource;
    try std.testing.expectEqual(raft_reconciler.PlacementServingState.draining, source.serving_state);
    try std.testing.expectEqualSlices(u64, &.{ 1, 2 }, source.peer_node_ids);
}

test "metadata reconciler converges overlapping relocation intents on one desired voter set" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 2202, .name = "docs", .desired_replica_count = 3 });
    try manager.upsertRange(.{ .group_id = 2202, .table_id = 2202, .start_key = "", .end_key = null });

    const current = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 2202, .replica_id = 1, .local_node_id = 1 }, .store_id = 1, .peer_node_ids = &.{ 1, 2, 3 }, .serving_state = .draining },
        .{ .record = .{ .group_id = 2202, .replica_id = 2, .local_node_id = 2 }, .store_id = 2, .peer_node_ids = &.{ 2, 3, 4 }, .serving_state = .draining },
        .{ .record = .{ .group_id = 2202, .replica_id = 3, .local_node_id = 3 }, .store_id = 3, .peer_node_ids = &.{ 1, 2, 3 }, .serving_state = .serving },
        .{ .record = .{ .group_id = 2202, .replica_id = 4, .local_node_id = 4 }, .store_id = 4, .peer_node_ids = &.{ 2, 3, 4 }, .serving_state = .serving },
    };
    const stores = [_]table_manager.StoreRecord{.{
        .store_id = 1,
        .node_id = 1,
        .role = "data",
        .health_class = "healthy",
        .live = true,
        .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{.{
            .group_id = 2202,
            .doc_count = 5,
            .disk_bytes = 2048,
            .empty = false,
            .local_voter = true,
            .voter_count = 4,
        }})[0..]),
    }};
    const candidates = [_]@import("state.zig").CandidatePlacementInfo{
        .{ .node_id = 3, .store_id = 3, .role = "data", .failure_domain = "rack-c", .retain_current = true },
        .{ .node_id = 4, .store_id = 4, .role = "data", .failure_domain = "rack-d", .retain_current = true },
        .{ .node_id = 5, .store_id = 5, .role = "data", .failure_domain = "rack-e", .retain_current = true },
    };

    var reconciler = Reconciler.init(std.testing.allocator);
    var plan = try reconciler.computePlan(&manager, &.{ 3, 4, 5 }, &candidates, .{
        .placement_intents = &current,
        .stores = &stores,
        .reallocation_request = .{ .request_id = 1, .requested_at_ms = 1 },
    });
    defer plan.deinit(std.testing.allocator);

    const expected = table_manager.voterSetFingerprint(&.{ 1, 2, 3, 4, 5 }, null);
    for (plan.placement_upserts) |intent| {
        if (intent.record.group_id != 2202) continue;
        const actual = table_manager.voterSetFingerprint(intent.peer_node_ids, null);
        try std.testing.expectEqualSlices(u8, &expected, &actual);
    }
    try std.testing.expectEqual(@as(usize, 0), plan.placement_removals.len);

    const contracted_current = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 2202, .replica_id = 3, .local_node_id = 3 }, .store_id = 3, .peer_node_ids = &.{ 1, 2, 3, 4, 5 }, .serving_state = .serving },
        .{ .record = .{ .group_id = 2202, .replica_id = 4, .local_node_id = 4 }, .store_id = 4, .peer_node_ids = &.{ 1, 2, 3, 4, 5 }, .serving_state = .serving },
        .{ .record = .{ .group_id = 2202, .replica_id = 5, .local_node_id = 5 }, .store_id = 5, .peer_node_ids = &.{ 1, 2, 3, 4, 5 }, .serving_state = .serving },
    };
    var contract_plan = try reconciler.computePlan(&manager, &.{ 3, 4, 5 }, &candidates, .{
        .placement_intents = &contracted_current,
        .reallocation_request = .{ .request_id = 1, .requested_at_ms = 1 },
    });
    defer contract_plan.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 3), contract_plan.placement_upserts.len);
    for (contract_plan.placement_upserts) |intent| {
        try std.testing.expectEqualSlices(u64, &.{ 3, 4, 5 }, intent.peer_node_ids);
    }
}

test "metadata reconciler removes relocation source only after final voter retirement is observed" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 221, .name = "docs", .desired_replica_count = 1 });
    try manager.upsertRange(.{ .group_id = 2211, .table_id = 221, .start_key = "", .end_key = null });

    const current = [_]raft_reconciler.PlacementIntent{
        .{
            .record = .{
                .group_id = 2211,
                .replica_id = 1,
                .local_node_id = 1,
            },
            .store_id = 11,
            .peer_node_ids = &.{2},
            .serving_state = .retiring,
            .relocation_doc_count_watermark = 5,
            .relocation_disk_bytes_watermark = 2048,
        },
        .{
            .record = .{
                .group_id = 2211,
                .replica_id = 1,
                .local_node_id = 2,
                .bootstrap_mode = .persisted,
            },
            .store_id = 22,
            .peer_node_ids = &.{2},
            .serving_state = .serving,
            .relocation_source_node_id = 1,
            .relocation_source_store_id = 11,
            .relocation_doc_count_watermark = 5,
            .relocation_disk_bytes_watermark = 2048,
        },
    };
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 11,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{.{
                .group_id = 2211,
                .doc_count = 5,
                .disk_bytes = 2048,
                .empty = false,
                .local_voter = false,
                .voter_count = 1,
                .voter_set_known = true,
                .voter_set_fingerprint = table_manager.voterSetFingerprint(&.{2}, null),
            }})[0..]),
        },
        .{
            .store_id = 22,
            .node_id = 2,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{.{
                .group_id = 2211,
                .doc_count = 5,
                .disk_bytes = 2048,
                .empty = false,
                .local_leader = true,
                .local_voter = true,
                .voter_count = 1,
                .voter_set_known = true,
                .voter_set_fingerprint = table_manager.voterSetFingerprint(&.{2}, null),
                .replay_required = false,
                .replay_caught_up = true,
                .cutover_ready = true,
                .reads_ready_after_cutover = true,
            }})[0..]),
        },
    };
    const merged_statuses = [_]MergedGroupStatus{.{
        .group_id = 2211,
        .doc_count = 0,
        .disk_bytes = 2190,
        .empty = false,
        .voter_count_known = true,
        .voter_count = 1,
        .healthy_voter_reports = 2,
    }};
    const candidates = [_]@import("state.zig").CandidatePlacementInfo{.{
        .node_id = 2,
        .store_id = 22,
        .role = "data",
        .failure_domain = "rack-b",
        .retain_current = false,
    }};

    var reconciler = Reconciler.init(std.testing.allocator);
    var plan = try reconciler.computePlan(&manager, &.{2}, &candidates, .{
        .placement_intents = &current,
        .stores = &stores,
        .merged_group_statuses = &merged_statuses,
        .reallocation_request = .{ .request_id = 1, .requested_at_ms = 1 },
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 1), plan.placement_removals.len);
    try std.testing.expectEqual(@as(u64, 2211), plan.placement_removals[0].group_id);
    try std.testing.expectEqual(@as(u64, 1), plan.placement_removals[0].local_node_id);
    try std.testing.expect(findPlacementIntent(plan.placement_upserts, 2211, 1) == null);
}

test "metadata reconciler does not gate empty relocation on storage overhead bytes" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 223, .name = "docs", .desired_replica_count = 1 });
    try manager.upsertRange(.{ .group_id = 2231, .table_id = 223, .start_key = "", .end_key = null });

    const current = [_]raft_reconciler.PlacementIntent{
        .{
            .record = .{
                .group_id = 2231,
                .replica_id = 1,
                .local_node_id = 1,
            },
            .store_id = 11,
            .peer_node_ids = &.{ 1, 2 },
            .serving_state = .draining,
            .relocation_disk_bytes_watermark = 2190,
        },
        .{
            .record = .{
                .group_id = 2231,
                .replica_id = 1,
                .local_node_id = 2,
                .bootstrap_mode = .persisted,
            },
            .store_id = 22,
            .peer_node_ids = &.{ 1, 2 },
            .serving_state = .replaying,
            .relocation_generation = 1,
            .relocation_source_node_id = 1,
            .relocation_source_store_id = 11,
            .relocation_disk_bytes_watermark = 2190,
        },
    };
    const empty_source_status = table_manager.GroupStatusReport{
        .group_id = 2231,
        .doc_count = 0,
        .disk_bytes = 0,
        .empty = true,
        .local_voter = true,
        .voter_count = 1,
        .voter_set_known = true,
        .voter_set_fingerprint = table_manager.voterSetFingerprint(&.{1}, null),
    };
    var empty_target_status = empty_source_status;
    empty_target_status.relocation_generation = 1;
    empty_target_status.voter_set_fingerprint = table_manager.voterSetFingerprint(&.{2}, null);
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 11,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{empty_source_status})[0..]),
            .runtime_statuses = @constCast((&[_]table_manager.RuntimeGroupStatusReport{.{
                .table_id = 223,
                .group_id = 2231,
                .store_id = 11,
                .node_id = 1,
                .doc_count = 0,
                .disk_bytes = 2190,
            }})[0..]),
        },
        .{
            .store_id = 22,
            .node_id = 2,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{empty_target_status})[0..]),
            .runtime_statuses = @constCast((&[_]table_manager.RuntimeGroupStatusReport{.{
                .table_id = 223,
                .group_id = 2231,
                .store_id = 22,
                .node_id = 2,
                .doc_count = 0,
                .disk_bytes = 2190,
            }})[0..]),
        },
    };
    const candidates = [_]@import("state.zig").CandidatePlacementInfo{.{
        .node_id = 2,
        .store_id = 22,
        .role = "data",
        .failure_domain = "rack-b",
        .retain_current = true,
    }};

    var reconciler = Reconciler.init(std.testing.allocator);
    var plan = try reconciler.computePlan(&manager, &.{2}, &candidates, .{
        .placement_intents = &current,
        .stores = &stores,
        .reallocation_request = .{ .request_id = 1, .requested_at_ms = 1 },
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.placement_removals.len);
    const target = findPlacementIntent(plan.placement_upserts, 2231, 2) orelse return error.MissingRelocationTarget;
    try std.testing.expectEqual(raft_reconciler.PlacementServingState.cutover_ready, target.serving_state);
    try std.testing.expectEqual(@as(u64, 0), target.relocation_doc_count_watermark);
    try std.testing.expectEqual(@as(u64, 0), target.relocation_disk_bytes_watermark);
    const source = findPlacementIntent(plan.placement_upserts, 2231, 1) orelse return error.MissingDrainingSource;
    try std.testing.expectEqual(raft_reconciler.PlacementServingState.draining, source.serving_state);
    try std.testing.expectEqual(@as(u64, 0), source.relocation_doc_count_watermark);
    try std.testing.expectEqual(@as(u64, 0), source.relocation_disk_bytes_watermark);
}

test "metadata reconciler preserves empty-group source voters until replacement membership is stable" {
    const current = [_]raft_reconciler.PlacementIntent{
        .{
            .record = .{ .group_id = 2232, .replica_id = 1, .local_node_id = 1 },
            .store_id = 11,
            .peer_node_ids = &.{ 1, 2, 3 },
            .serving_state = .draining,
        },
        .{
            .record = .{ .group_id = 2232, .replica_id = 2, .local_node_id = 2 },
            .store_id = 22,
            .peer_node_ids = &.{ 1, 2, 3 },
            .serving_state = .serving,
        },
        .{
            .record = .{ .group_id = 2232, .replica_id = 3, .local_node_id = 3 },
            .store_id = 33,
            .peer_node_ids = &.{ 1, 2, 3 },
            .serving_state = .serving,
            .relocation_generation = 1,
            .relocation_source_node_id = 1,
            .relocation_source_store_id = 11,
        },
    };
    const desired = [_]raft_reconciler.PlacementIntent{
        current[1],
        current[2],
    };

    const state: CurrentMetadataState = .{ .placement_intents = &current };
    var evidence = try StoreEvidenceIndex.init(std.testing.allocator, state);
    defer evidence.deinit();
    var membership_index = try MembershipTransitionIndex.init(
        std.testing.allocator,
        state,
        &desired,
        &evidence,
    );
    defer membership_index.deinit();
    try std.testing.expect(!membership_index.placementSafeToRemove(current[0]));
}

test "metadata reconciler latches final membership across planner churn" {
    const current = [_]raft_reconciler.PlacementIntent{
        .{
            .record = .{ .group_id = 2233, .replica_id = 1, .local_node_id = 101 },
            .store_id = 101,
            .peer_node_ids = &.{ 102, 103 },
            .serving_state = .retiring,
        },
        .{
            .record = .{ .group_id = 2233, .replica_id = 2, .local_node_id = 102 },
            .store_id = 102,
            .peer_node_ids = &.{ 102, 103 },
            .serving_state = .serving,
        },
        .{
            .record = .{ .group_id = 2233, .replica_id = 3, .local_node_id = 103 },
            .store_id = 103,
            .peer_node_ids = &.{ 102, 103 },
            .serving_state = .serving,
        },
    };
    const replanned = [_]raft_reconciler.PlacementIntent{
        .{
            .record = .{ .group_id = 2233, .replica_id = 2, .local_node_id = 102 },
            .store_id = 102,
            .peer_node_ids = &.{ 102, 104 },
            .serving_state = .serving,
        },
        .{
            .record = .{ .group_id = 2233, .replica_id = 4, .local_node_id = 104 },
            .store_id = 104,
            .peer_node_ids = &.{ 102, 104 },
            .serving_state = .planned,
        },
    };

    const state: CurrentMetadataState = .{ .placement_intents = &current };
    var evidence = try StoreEvidenceIndex.init(std.testing.allocator, state);
    defer evidence.deinit();
    var membership_index = try MembershipTransitionIndex.init(
        std.testing.allocator,
        state,
        &replanned,
        &evidence,
    );
    defer membership_index.deinit();

    try std.testing.expect(membership_index.contracting(2233));
    try std.testing.expectEqualSlices(u64, &.{ 102, 103 }, membership_index.latchedFinalPeers(2233).?);
    try std.testing.expect(membership_index.deferDesiredPlacement(2233, 104));
    try std.testing.expect(membership_index.preserveCurrentPlacement(2233, 103));
    try std.testing.expect(!membership_index.preserveCurrentPlacement(2233, 101));

    // A survivor's individual placement CAS can lose a race while the
    // retirement commits. Repair its peer list even when it is absent
    // from the next candidate snapshot. Do not replace its local root.
    var partial = current;
    partial[2].peer_node_ids = &.{ 101, 102, 103 };
    partial[2].record.metadata_version = 8;
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();
    try manager.upsertTable(.{ .table_id = 223, .name = "docs", .desired_replica_count = 2 });
    try manager.upsertRange(.{ .group_id = 2233, .table_id = 223, .start_key = "" });
    var reconciler = Reconciler.init(std.testing.allocator);
    defer reconciler.deinit();
    var plan = try reconciler.computePlan(&manager, &.{ 102, 104 }, &.{}, .{ .placement_intents = &partial });
    defer plan.deinit(std.testing.allocator);
    const survivor = findPlacementIntent(plan.placement_upserts, 2233, 103) orelse return error.MissingSurvivor;
    try std.testing.expectEqualSlices(u64, &.{ 102, 103 }, survivor.peer_node_ids);
    try std.testing.expectEqual(103, survivor.store_id);
    try std.testing.expectEqual(3, survivor.record.replica_id);
    try std.testing.expectEqual(8, survivor.record.metadata_version);
    try std.testing.expect(findPlacementIntent(plan.placement_upserts, 2233, 104) == null);
    try std.testing.expectEqual(0, plan.placement_removals.len);

    // If a final member is missing from metadata itself, its root
    // cannot be inferred from a replacement candidate.
    var incomplete = try reconciler.computePlan(&manager, &.{ 102, 104 }, &.{}, .{ .placement_intents = partial[0..2] });
    defer incomplete.deinit(std.testing.allocator);
    try std.testing.expectEqual(0, incomplete.placement_upserts.len);
    try std.testing.expectEqual(0, incomplete.placement_removals.len);
}

test "metadata reconciler retires after exact final leader proof despite stale follower" {
    const current = [_]raft_reconciler.PlacementIntent{
        .{
            .record = .{ .group_id = 2234, .replica_id = 1, .local_node_id = 101 },
            .store_id = 101,
            .peer_node_ids = &.{ 102, 103 },
            .serving_state = .retiring,
        },
        .{
            .record = .{ .group_id = 2234, .replica_id = 2, .local_node_id = 102 },
            .store_id = 102,
            .peer_node_ids = &.{ 102, 103 },
            .serving_state = .serving,
        },
        .{
            .record = .{ .group_id = 2234, .replica_id = 3, .local_node_id = 103 },
            .store_id = 103,
            .peer_node_ids = &.{ 102, 103 },
            .serving_state = .serving,
        },
    };
    const desired = [_]raft_reconciler.PlacementIntent{ current[1], current[2] };
    const final_fingerprint = table_manager.voterSetFingerprint(&.{ 102, 103 }, null);
    const stale_fingerprint = table_manager.voterSetFingerprint(&.{ 101, 102, 103 }, null);
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 101,
            .node_id = 101,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{.{
                .group_id = 2234,
                .local_voter = true,
                .voter_count = 3,
                .voter_set_known = true,
                .voter_set_fingerprint = stale_fingerprint,
            }})[0..]),
        },
        .{
            .store_id = 102,
            .node_id = 102,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{.{
                .group_id = 2234,
                .local_leader = true,
                .local_voter = true,
                .voter_count = 2,
                .voter_set_known = true,
                .voter_set_fingerprint = final_fingerprint,
            }})[0..]),
        },
        .{
            .store_id = 103,
            .node_id = 103,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{.{
                .group_id = 2234,
                .local_voter = true,
                .voter_count = 3,
                .voter_set_known = true,
                .voter_set_fingerprint = stale_fingerprint,
            }})[0..]),
        },
    };

    const state: CurrentMetadataState = .{ .placement_intents = &current, .stores = &stores };
    var evidence = try StoreEvidenceIndex.init(std.testing.allocator, state);
    defer evidence.deinit();
    var membership_index = try MembershipTransitionIndex.init(
        std.testing.allocator,
        state,
        &desired,
        &evidence,
    );
    defer membership_index.deinit();
    try std.testing.expect(membership_index.placementSafeToRemove(current[0]));
}

test "metadata reconciler requires logical document watermark and tolerates compacted target" {
    const intent: raft_reconciler.PlacementIntent = .{
        .record = .{ .group_id = 2241, .replica_id = 3, .local_node_id = 104 },
        .store_id = 104,
        .peer_node_ids = &.{ 101, 102, 104 },
        .serving_state = .replaying,
        .relocation_source_node_id = 105,
        .relocation_source_store_id = 105,
        .relocation_doc_count_watermark = 12,
        .relocation_disk_bytes_watermark = 10_052,
    };
    const stores = [_]table_manager.StoreRecord{.{
        .store_id = 104,
        .node_id = 104,
        .role = "data",
        .health_class = "healthy",
        .live = true,
        .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{.{
            .group_id = 2241,
            .doc_count = 11,
            .disk_bytes = 8_192,
            .empty = false,
            .local_voter = true,
            .voter_count = 3,
            .voter_set_known = true,
            .voter_set_fingerprint = table_manager.voterSetFingerprint(&.{ 101, 102, 104 }, null),
        }})[0..]),
    }};

    var evidence = try StoreEvidenceIndex.init(std.testing.allocator, .{ .placement_intents = &.{intent}, .stores = &stores });
    try std.testing.expect(!relocationTargetCutoverReady(&evidence, intent));
    evidence.deinit();

    var caught_up_status = stores[0].group_statuses[0];
    caught_up_status.doc_count = intent.relocation_doc_count_watermark;
    var caught_up_store = stores[0];
    caught_up_store.group_statuses = @constCast((&[_]table_manager.GroupStatusReport{caught_up_status})[0..]);
    const caught_up_stores = [_]table_manager.StoreRecord{caught_up_store};
    evidence = try StoreEvidenceIndex.init(std.testing.allocator, .{ .placement_intents = &.{intent}, .stores = &caught_up_stores });
    defer evidence.deinit();
    try std.testing.expect(relocationTargetCutoverReady(&evidence, intent));
}

test "metadata reconciler accepts relocation evidence only from the placement store" {
    const intent: raft_reconciler.PlacementIntent = .{
        .record = .{ .group_id = 2245, .replica_id = 3, .local_node_id = 104 },
        .store_id = 1040,
        .peer_node_ids = &.{ 101, 102, 104 },
        .serving_state = .replaying,
        .relocation_generation = 17,
        .relocation_doc_count_watermark = 12,
        .relocation_target_sequence = 91,
    };
    const fingerprint = table_manager.voterSetFingerprint(&.{ 101, 102, 104 }, null);
    var owner_status: table_manager.GroupStatusReport = .{
        .group_id = 2245,
        .relocation_generation = 17,
        .raft_applied_index = 90,
        .doc_count = 11,
        .local_voter = true,
        .voter_count = 3,
        .voter_set_known = true,
        .voter_set_fingerprint = fingerprint,
    };
    const wrong_store_status: table_manager.GroupStatusReport = .{
        .group_id = 2245,
        .relocation_generation = 17,
        .raft_applied_index = 91,
        .doc_count = 12,
        .local_leader = true,
        .local_voter = true,
        .voter_count = 3,
        .voter_set_known = true,
        .voter_set_fingerprint = fingerprint,
    };
    var stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 1040,
            .node_id = 104,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{owner_status})[0..]),
        },
        .{
            .store_id = 1041,
            .node_id = 104,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{wrong_store_status})[0..]),
        },
    };

    var evidence = try StoreEvidenceIndex.init(std.testing.allocator, .{ .placement_intents = &.{intent}, .stores = &stores });
    try std.testing.expect(!relocationTargetCutoverReady(&evidence, intent));
    evidence.deinit();
    owner_status.raft_applied_index = intent.relocation_target_sequence;
    owner_status.doc_count = intent.relocation_doc_count_watermark;
    stores[0].group_statuses = @constCast((&[_]table_manager.GroupStatusReport{owner_status})[0..]);
    evidence = try StoreEvidenceIndex.init(std.testing.allocator, .{ .placement_intents = &.{intent}, .stores = &stores });
    defer evidence.deinit();
    try std.testing.expect(relocationTargetCutoverReady(&evidence, intent));
}

test "metadata reconciler accepts retirement proof only from each placement store" {
    const current = [_]raft_reconciler.PlacementIntent{
        .{
            .record = .{ .group_id = 2246, .replica_id = 1, .local_node_id = 101 },
            .store_id = 1010,
            .peer_node_ids = &.{102},
            .serving_state = .retiring,
        },
        .{
            .record = .{ .group_id = 2246, .replica_id = 2, .local_node_id = 102 },
            .store_id = 1020,
            .peer_node_ids = &.{102},
            .serving_state = .serving,
        },
    };
    const desired = [_]raft_reconciler.PlacementIntent{current[1]};
    const final_fingerprint = table_manager.voterSetFingerprint(&.{102}, null);
    var owner_status: table_manager.GroupStatusReport = .{
        .group_id = 2246,
        .local_voter = true,
        .voter_count = 1,
        .voter_set_known = true,
        .voter_set_fingerprint = final_fingerprint,
    };
    const wrong_store_status: table_manager.GroupStatusReport = .{
        .group_id = 2246,
        .local_leader = true,
        .local_voter = true,
        .voter_count = 1,
        .voter_set_known = true,
        .voter_set_fingerprint = final_fingerprint,
    };
    var stores = [_]table_manager.StoreRecord{
        .{ .store_id = 1010, .node_id = 101, .group_statuses = &.{} },
        .{
            .store_id = 1020,
            .node_id = 102,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{owner_status})[0..]),
        },
        .{
            .store_id = 1021,
            .node_id = 102,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{wrong_store_status})[0..]),
        },
    };

    {
        const state: CurrentMetadataState = .{ .placement_intents = &current, .stores = &stores };
        var evidence = try StoreEvidenceIndex.init(std.testing.allocator, state);
        defer evidence.deinit();
        var index = try MembershipTransitionIndex.init(
            std.testing.allocator,
            state,
            &desired,
            &evidence,
        );
        defer index.deinit();
        try std.testing.expect(!index.placementSafeToRemove(current[0]));
    }

    owner_status.local_leader = true;
    stores[1].group_statuses = @constCast((&[_]table_manager.GroupStatusReport{owner_status})[0..]);
    const state: CurrentMetadataState = .{ .placement_intents = &current, .stores = &stores };
    var evidence = try StoreEvidenceIndex.init(std.testing.allocator, state);
    defer evidence.deinit();
    var index = try MembershipTransitionIndex.init(
        std.testing.allocator,
        state,
        &desired,
        &evidence,
    );
    defer index.deinit();
    try std.testing.expect(index.placementSafeToRemove(current[0]));
}

test "metadata reconciler requires matching relocation generation and raft apply boundary" {
    const intent: raft_reconciler.PlacementIntent = .{
        .record = .{ .group_id = 2243, .replica_id = 3, .local_node_id = 104 },
        .store_id = 104,
        .peer_node_ids = &.{ 101, 102, 104 },
        .serving_state = .replaying,
        .relocation_generation = 17,
        .relocation_doc_count_watermark = 12,
        .relocation_disk_bytes_watermark = 10_052,
        .relocation_target_sequence = 91,
    };
    var status: table_manager.GroupStatusReport = .{
        .group_id = 2243,
        .relocation_generation = 16,
        .raft_applied_index = 91,
        .doc_count = 12,
        .disk_bytes = 10_052,
        .empty = false,
        .local_voter = true,
        .voter_count = 3,
        .voter_set_known = true,
        .voter_set_fingerprint = table_manager.voterSetFingerprint(&.{ 101, 102, 104 }, null),
    };
    var store: table_manager.StoreRecord = .{
        .store_id = 104,
        .node_id = 104,
        .role = "data",
        .health_class = "healthy",
        .live = true,
        .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{status})[0..]),
    };

    var state: CurrentMetadataState = .{ .placement_intents = &.{intent}, .stores = (&[_]table_manager.StoreRecord{store})[0..] };
    var evidence = try StoreEvidenceIndex.init(std.testing.allocator, state);
    try std.testing.expect(!relocationTargetCutoverReady(&evidence, intent));
    evidence.deinit();

    status.relocation_generation = intent.relocation_generation;
    status.raft_applied_index = intent.relocation_target_sequence - 1;
    store.group_statuses = @constCast((&[_]table_manager.GroupStatusReport{status})[0..]);
    state.stores = (&[_]table_manager.StoreRecord{store})[0..];
    evidence = try StoreEvidenceIndex.init(std.testing.allocator, state);
    try std.testing.expect(!relocationTargetCutoverReady(&evidence, intent));
    evidence.deinit();

    status.raft_applied_index = intent.relocation_target_sequence;
    store.group_statuses = @constCast((&[_]table_manager.GroupStatusReport{status})[0..]);
    state.stores = (&[_]table_manager.StoreRecord{store})[0..];
    evidence = try StoreEvidenceIndex.init(std.testing.allocator, state);
    defer evidence.deinit();
    try std.testing.expect(relocationTargetCutoverReady(&evidence, intent));
}

test "metadata reconciler relocation after deletes requires matching live voter evidence at the same cut" {
    const members = [_]u64{ 101, 102, 104 };
    const target: raft_reconciler.PlacementIntent = .{
        .record = .{ .group_id = 2243, .replica_id = 3, .local_node_id = 104, .bootstrap_mode = .persisted },
        .store_id = 104,
        .peer_node_ids = &members,
        .serving_state = .replaying,
        .relocation_generation = 17,
        .relocation_source_node_id = 103,
        .relocation_doc_count_watermark = 2,
        .relocation_target_sequence = 91,
    };
    const peer: raft_reconciler.PlacementIntent = .{
        .record = .{ .group_id = 2243, .replica_id = 1, .local_node_id = 101 },
        .store_id = 101,
        .peer_node_ids = &members,
    };
    var reports: [2]table_manager.GroupStatusReport = @splat(.{
        .group_id = 2243,
        .raft_applied_index = 94,
        .doc_count = 1,
        .empty = false,
        .local_voter = true,
        .voter_count = 3,
        .voter_set_known = true,
        .voter_set_fingerprint = table_manager.voterSetFingerprint(&members, null),
    });
    reports[0].relocation_generation = 17;
    var stores = [_]table_manager.StoreRecord{
        .{ .store_id = 104, .node_id = 104, .role = "data", .health_class = "healthy", .live = true, .group_statuses = reports[0..1] },
        .{ .store_id = 101, .node_id = 101, .role = "data", .health_class = "healthy", .live = true, .group_statuses = reports[1..2] },
    };
    var evidence = try StoreEvidenceIndex.init(std.testing.allocator, .{ .placement_intents = &.{ target, peer }, .stores = &stores });
    defer evidence.deinit();
    try std.testing.expect(relocationTargetCutoverReady(&evidence, target));
    reports[1].raft_applied_index -= 1;
    try std.testing.expect(!relocationTargetDataReady(&evidence, target));
    reports[1].raft_applied_index += 1;
    reports[1].doc_count = 2;
    try std.testing.expect(!relocationTargetDataReady(&evidence, target));
    reports[1].doc_count = 1;
    reports[1].relocation_generation = 17;
    try std.testing.expect(!relocationTargetDataReady(&evidence, target));
    reports[1].relocation_generation = 0;
    stores[1].live = false;
    try std.testing.expect(!relocationTargetDataReady(&evidence, target));
}

test "metadata reconciler promotes a hydrated relocation learner before serving" {
    const intent: raft_reconciler.PlacementIntent = .{
        .record = .{ .group_id = 2244, .replica_id = 3, .local_node_id = 104 },
        .store_id = 104,
        .peer_node_ids = &.{ 101, 102, 104 },
        .serving_state = .replaying,
        .relocation_generation = 17,
        .relocation_source_node_id = 105,
        .relocation_source_store_id = 105,
        .relocation_doc_count_watermark = 12,
        .relocation_disk_bytes_watermark = 10_052,
        .relocation_target_sequence = 91,
    };
    const store: table_manager.StoreRecord = .{
        .store_id = 104,
        .node_id = 104,
        .role = "data",
        .health_class = "healthy",
        .live = true,
        .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{.{
            .group_id = 2244,
            .relocation_generation = 17,
            .raft_applied_index = 91,
            .doc_count = 12,
            .disk_bytes = 10_052,
            .empty = false,
            .local_voter = false,
        }})[0..]),
    };
    const current: CurrentMetadataState = .{ .placement_intents = &.{intent}, .stores = (&[_]table_manager.StoreRecord{store})[0..] };
    var evidence = try StoreEvidenceIndex.init(std.testing.allocator, current);
    defer evidence.deinit();

    try std.testing.expect(relocationTargetDataReady(&evidence, intent));
    try std.testing.expect(!relocationTargetCutoverReady(&evidence, intent));
    try std.testing.expectEqual(
        raft_reconciler.PlacementServingState.cutover_ready,
        relocationTargetServingState(&evidence, intent),
    );
    var empty_evidence = try StoreEvidenceIndex.init(std.testing.allocator, .{});
    defer empty_evidence.deinit();
    try std.testing.expectEqual(
        raft_reconciler.PlacementServingState.bootstrapping,
        relocationTargetServingState(&empty_evidence, intent),
    );
}

test "metadata reconciler never regresses a promoted relocation voter to learner" {
    const current_intent: raft_reconciler.PlacementIntent = .{
        .record = .{ .group_id = 2245, .replica_id = 3, .local_node_id = 104 },
        .store_id = 104,
        .peer_node_ids = &.{ 101, 102, 104 },
        .serving_state = .cutover_ready,
        .relocation_generation = 17,
        .relocation_source_node_id = 105,
        .relocation_source_store_id = 105,
        .relocation_doc_count_watermark = 12,
        .relocation_target_sequence = 91,
    };
    var desired = current_intent;
    desired.serving_state = .serving;

    const current: CurrentMetadataState = .{ .placement_intents = (&[_]raft_reconciler.PlacementIntent{current_intent})[0..] };
    var evidence = try StoreEvidenceIndex.init(std.testing.allocator, current);
    defer evidence.deinit();
    var restores = try RestoreReadiness.init(std.testing.allocator, &.{}, &.{});
    defer restores.deinit();
    const effective = effectivePlacementIntent(&restores, &evidence, desired);
    try std.testing.expectEqual(
        raft_reconciler.PlacementServingState.cutover_ready,
        effective.serving_state,
    );
}

test "metadata reconciler rejects stable raft membership with the wrong voter set" {
    const intent: raft_reconciler.PlacementIntent = .{
        .record = .{ .group_id = 2242, .replica_id = 3, .local_node_id = 104 },
        .peer_node_ids = &.{ 101, 102, 104 },
        .serving_state = .replaying,
        .relocation_doc_count_watermark = 12,
        .relocation_disk_bytes_watermark = 10_052,
    };
    const stores = [_]table_manager.StoreRecord{.{
        .store_id = 104,
        .node_id = 104,
        .role = "data",
        .health_class = "healthy",
        .live = true,
        .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{.{
            .group_id = 2242,
            .doc_count = 12,
            .disk_bytes = 8_192,
            .empty = false,
            .local_voter = true,
            .voter_count = 3,
            .voter_set_known = true,
            .voter_set_fingerprint = table_manager.voterSetFingerprint(&.{ 101, 103, 104 }, null),
        }})[0..]),
    }};

    var evidence = try StoreEvidenceIndex.init(std.testing.allocator, .{ .placement_intents = &.{intent}, .stores = &stores });
    defer evidence.deinit();
    try std.testing.expect(!relocationTargetCutoverReady(&evidence, intent));
}

test "metadata reconciler retains a compact shrink source until a survivor leads" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 225, .name = "docs", .desired_replica_count = 2 });
    try manager.upsertRange(.{ .group_id = 2251, .table_id = 225, .start_key = "", .end_key = null });

    const current = [_]raft_reconciler.PlacementIntent{
        .{
            .record = .{ .group_id = 2251, .replica_id = 1, .local_node_id = 101 },
            .store_id = 101,
            .peer_node_ids = &.{ 101, 102, 103 },
            .serving_state = .draining,
        },
        .{
            .record = .{ .group_id = 2251, .replica_id = 2, .local_node_id = 102 },
            .store_id = 102,
            .peer_node_ids = &.{ 101, 102, 103 },
            .serving_state = .serving,
        },
        .{
            .record = .{ .group_id = 2251, .replica_id = 3, .local_node_id = 103 },
            .store_id = 103,
            .peer_node_ids = &.{ 101, 102, 103 },
            .serving_state = .serving,
        },
    };
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 101,
            .node_id = 101,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{.{
                .group_id = 2251,
                .doc_count = 18,
                .disk_bytes = 2048,
                .empty = false,
                .local_voter = true,
                .voter_count = 3,
                .voter_set_known = true,
                .voter_set_fingerprint = table_manager.voterSetFingerprint(&.{ 101, 102, 103 }, null),
            }})[0..]),
            .runtime_statuses = @constCast((&[_]table_manager.RuntimeGroupStatusReport{.{
                .table_id = 225,
                .group_id = 2251,
                .store_id = 101,
                .node_id = 101,
                .doc_count = 18,
                .disk_bytes = 2048,
            }})[0..]),
        },
        .{
            .store_id = 102,
            .node_id = 102,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{.{
                .group_id = 2251,
                .doc_count = 10,
                .disk_bytes = 1024,
                .empty = false,
                .local_voter = true,
                .voter_count = 3,
                .voter_set_known = true,
                .voter_set_fingerprint = table_manager.voterSetFingerprint(&.{ 101, 102, 103 }, null),
            }})[0..]),
        },
        .{
            .store_id = 103,
            .node_id = 103,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{.{
                .group_id = 2251,
                .doc_count = 18,
                .disk_bytes = 2048,
                .empty = false,
                .local_voter = true,
                .voter_count = 3,
                .voter_set_known = true,
                .voter_set_fingerprint = table_manager.voterSetFingerprint(&.{ 101, 102, 103 }, null),
            }})[0..]),
        },
    };
    const merged_statuses = [_]MergedGroupStatus{.{
        .group_id = 2251,
        .doc_count = 18,
        .disk_bytes = 2048,
        .empty = false,
        .leader_known = true,
        .leader_store_id = 101,
        .voter_count_known = true,
        .voter_count = 3,
        .healthy_voter_reports = 3,
    }};
    const candidates = [_]@import("state.zig").CandidatePlacementInfo{
        .{ .node_id = 102, .store_id = 102, .role = "data", .failure_domain = "rack-b", .retain_current = true },
        .{ .node_id = 103, .store_id = 103, .role = "data", .failure_domain = "rack-c", .retain_current = true },
    };

    var reconciler = Reconciler.init(std.testing.allocator);
    var plan = try reconciler.computePlan(&manager, &.{ 102, 103 }, &candidates, .{
        .placement_intents = &current,
        .stores = &stores,
        .merged_group_statuses = &merged_statuses,
        .reallocation_request = .{ .request_id = 1, .requested_at_ms = 1 },
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.placement_removals.len);
    const source = findPlacementIntent(plan.placement_upserts, 2251, 101) orelse return error.MissingDrainingSource;
    try std.testing.expectEqual(raft_reconciler.PlacementServingState.draining, source.serving_state);
}

test "metadata reconciler compact shrink enters retirement after stable expanded membership" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 226, .name = "docs", .desired_replica_count = 2 });
    try manager.upsertRange(.{ .group_id = 2261, .table_id = 226, .start_key = "", .end_key = null });

    const current = [_]raft_reconciler.PlacementIntent{
        .{
            .record = .{ .group_id = 2261, .replica_id = 1, .local_node_id = 101 },
            .store_id = 101,
            .peer_node_ids = &.{ 101, 102, 103 },
            .serving_state = .draining,
            .relocation_doc_count_watermark = 18,
            .relocation_disk_bytes_watermark = 2048,
        },
        .{
            .record = .{ .group_id = 2261, .replica_id = 2, .local_node_id = 102 },
            .store_id = 102,
            .peer_node_ids = &.{ 101, 102, 103 },
            .serving_state = .serving,
        },
        .{
            .record = .{ .group_id = 2261, .replica_id = 3, .local_node_id = 103 },
            .store_id = 103,
            .peer_node_ids = &.{ 101, 102, 103 },
            .serving_state = .serving,
        },
    };
    const caught_up = table_manager.GroupStatusReport{
        .group_id = 2261,
        .doc_count = 18,
        .disk_bytes = 2048,
        .empty = false,
        .local_voter = true,
        .voter_count = 3,
        .voter_set_known = true,
        .voter_set_fingerprint = table_manager.voterSetFingerprint(&.{ 101, 102, 103 }, null),
    };
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 101,
            .node_id = 101,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{.{
                .group_id = 2261,
                .doc_count = 18,
                .disk_bytes = 2048,
                .empty = false,
                .local_leader = true,
                .local_voter = true,
                .voter_count = 3,
                .voter_set_known = true,
                .voter_set_fingerprint = table_manager.voterSetFingerprint(&.{ 101, 102, 103 }, null),
            }})[0..]),
        },
        .{
            .store_id = 102,
            .node_id = 102,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            // Unrelated store-level work must not block this group's stable
            // membership handoff.
            .active_backfills = 1,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{.{
                .group_id = 2261,
                // Physical LSM size is replica-local and is not a correctness
                // watermark for a committed Raft membership transition.
                .doc_count = 18,
                .disk_bytes = 1024,
                .empty = false,
                .local_voter = true,
                .voter_count = 3,
                .voter_set_known = true,
                .voter_set_fingerprint = table_manager.voterSetFingerprint(&.{ 101, 102, 103 }, null),
            }})[0..]),
        },
        .{
            .store_id = 103,
            .node_id = 103,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .active_backfills = 1,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{caught_up})[0..]),
        },
    };
    const candidates = [_]@import("state.zig").CandidatePlacementInfo{
        .{ .node_id = 102, .store_id = 102, .role = "data", .failure_domain = "rack-b", .retain_current = true },
        .{ .node_id = 103, .store_id = 103, .role = "data", .failure_domain = "rack-c", .retain_current = true },
    };

    var reconciler = Reconciler.init(std.testing.allocator);
    var plan = try reconciler.computePlan(&manager, &.{ 102, 103 }, &candidates, .{
        .placement_intents = &current,
        .stores = &stores,
        .reallocation_request = .{ .request_id = 1, .requested_at_ms = 1 },
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.placement_removals.len);
    const retiring = findPlacementIntent(plan.placement_upserts, 2261, 101) orelse return error.MissingRetiringSource;
    try std.testing.expectEqual(raft_reconciler.PlacementServingState.retiring, retiring.serving_state);
    try std.testing.expectEqualSlices(u64, &.{ 102, 103 }, retiring.peer_node_ids);
}

test "metadata reconciler requires preserved peers to report stable membership before retirement" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 222, .name = "docs", .desired_replica_count = 2 });
    try manager.upsertRange(.{ .group_id = 2221, .table_id = 222, .start_key = "", .end_key = null });

    const current = [_]raft_reconciler.PlacementIntent{
        .{
            .record = .{
                .group_id = 2221,
                .replica_id = 1,
                .local_node_id = 1,
            },
            .store_id = 11,
            .peer_node_ids = &.{ 1, 2 },
            .serving_state = .draining,
            .relocation_doc_count_watermark = 7,
            .relocation_disk_bytes_watermark = 4096,
        },
        .{
            .record = .{
                .group_id = 2221,
                .replica_id = 2,
                .local_node_id = 2,
            },
            .store_id = 22,
            .peer_node_ids = &.{ 1, 2 },
            .serving_state = .serving,
        },
        .{
            .record = .{
                .group_id = 2221,
                .replica_id = 2,
                .local_node_id = 3,
                .bootstrap_mode = .persisted,
            },
            .store_id = 33,
            .peer_node_ids = &.{ 2, 3 },
            .serving_state = .serving,
            .relocation_source_node_id = 1,
            .relocation_source_store_id = 11,
            .relocation_doc_count_watermark = 7,
            .relocation_disk_bytes_watermark = 4096,
        },
    };
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 11,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{.{
                .group_id = 2221,
                .doc_count = 7,
                .disk_bytes = 4096,
                .empty = false,
                .local_voter = true,
                .voter_count = 2,
            }})[0..]),
        },
        .{
            .store_id = 22,
            .node_id = 2,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{.{
                .group_id = 2221,
                .doc_count = 7,
                .disk_bytes = 4096,
                .empty = false,
                .local_voter = true,
                .voter_count = 2,
            }})[0..]),
        },
        .{
            .store_id = 33,
            .node_id = 3,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{.{
                .group_id = 2221,
                .doc_count = 7,
                .disk_bytes = 4096,
                .empty = false,
                .local_leader = true,
                .local_voter = true,
                .voter_count = 2,
                .voter_set_known = true,
                .voter_set_fingerprint = table_manager.voterSetFingerprint(&.{ 2, 3 }, null),
                .replay_required = false,
                .replay_caught_up = true,
                .cutover_ready = true,
                .reads_ready_after_cutover = true,
            }})[0..]),
        },
    };
    const candidates = [_]@import("state.zig").CandidatePlacementInfo{
        .{
            .node_id = 2,
            .store_id = 22,
            .role = "data",
            .failure_domain = "rack-b",
            .retain_current = true,
        },
        .{
            .node_id = 3,
            .store_id = 33,
            .role = "data",
            .failure_domain = "rack-c",
            .retain_current = true,
        },
    };

    var reconciler = Reconciler.init(std.testing.allocator);
    var plan = try reconciler.computePlan(&manager, &.{ 2, 3 }, &candidates, .{
        .placement_intents = &current,
        .stores = &stores,
        .reallocation_request = .{ .request_id = 1, .requested_at_ms = 1 },
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.placement_removals.len);
    const source = findPlacementIntent(plan.placement_upserts, 2221, 1) orelse return error.MissingDrainingSource;
    try std.testing.expectEqual(raft_reconciler.PlacementServingState.draining, source.serving_state);
}

test "metadata reconciler waits for every final voter despite unrelated relocation identity" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 224, .name = "docs", .desired_replica_count = 3 });
    try manager.upsertRange(.{ .group_id = 2241, .table_id = 224, .start_key = "", .end_key = null });

    const current = [_]raft_reconciler.PlacementIntent{
        .{
            .record = .{ .group_id = 2241, .replica_id = 1, .local_node_id = 101 },
            .store_id = 101,
            .peer_node_ids = &.{ 102, 103, 104 },
            .serving_state = .draining,
            .relocation_doc_count_watermark = 3,
            .relocation_disk_bytes_watermark = 2048,
        },
        .{
            .record = .{ .group_id = 2241, .replica_id = 2, .local_node_id = 102 },
            .store_id = 102,
            .peer_node_ids = &.{ 102, 103, 104 },
            .serving_state = .serving,
        },
        .{
            .record = .{ .group_id = 2241, .replica_id = 3, .local_node_id = 103 },
            .store_id = 103,
            .peer_node_ids = &.{ 102, 103, 104 },
            .serving_state = .serving,
            .relocation_source_node_id = 101,
            .relocation_source_store_id = 101,
            .relocation_doc_count_watermark = 3,
            .relocation_disk_bytes_watermark = 2048,
        },
        .{
            .record = .{ .group_id = 2241, .replica_id = 1, .local_node_id = 104 },
            .store_id = 104,
            .peer_node_ids = &.{ 102, 103, 104 },
            .serving_state = .replaying,
            .relocation_source_node_id = 102,
            .relocation_source_store_id = 102,
            .relocation_doc_count_watermark = 3,
            .relocation_disk_bytes_watermark = 2048,
        },
    };
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 101,
            .node_id = 101,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{.{
                .group_id = 2241,
                .doc_count = 3,
                .disk_bytes = 2048,
                .empty = false,
                .local_voter = true,
                .voter_count = 3,
            }})[0..]),
        },
        .{
            .store_id = 102,
            .node_id = 102,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{.{
                .group_id = 2241,
                .doc_count = 3,
                .disk_bytes = 2048,
                .empty = false,
                .local_voter = true,
                .voter_count = 3,
            }})[0..]),
        },
        .{
            .store_id = 103,
            .node_id = 103,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{.{
                .group_id = 2241,
                .doc_count = 3,
                .disk_bytes = 2048,
                .empty = false,
                .local_leader = true,
                .local_voter = true,
                .voter_count = 3,
                .voter_set_known = true,
                .voter_set_fingerprint = table_manager.voterSetFingerprint(&.{ 102, 103, 104 }, null),
                .replay_required = false,
                .replay_caught_up = true,
                .cutover_ready = true,
                .reads_ready_after_cutover = true,
            }})[0..]),
        },
        .{
            .store_id = 104,
            .node_id = 104,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{.{
                .group_id = 2241,
                .doc_count = 3,
                .disk_bytes = 2048,
                .empty = false,
                .local_voter = true,
                .voter_count = 3,
                .replay_required = true,
                .replay_caught_up = false,
            }})[0..]),
        },
    };
    const candidates = [_]@import("state.zig").CandidatePlacementInfo{
        .{ .node_id = 102, .store_id = 102, .role = "data", .failure_domain = "rack-b", .retain_current = true },
        .{ .node_id = 103, .store_id = 103, .role = "data", .failure_domain = "rack-c", .retain_current = true },
        .{ .node_id = 104, .store_id = 104, .role = "data", .failure_domain = "rack-d", .retain_current = true },
    };

    var reconciler = Reconciler.init(std.testing.allocator);
    var plan = try reconciler.computePlan(&manager, &.{ 102, 103, 104 }, &candidates, .{
        .placement_intents = &current,
        .stores = &stores,
        .reallocation_request = .{ .request_id = 1, .requested_at_ms = 1 },
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.placement_removals.len);
    const source = findPlacementIntent(plan.placement_upserts, 2241, 101) orelse return error.MissingDrainingSource;
    try std.testing.expectEqual(raft_reconciler.PlacementServingState.draining, source.serving_state);
}

test "metadata reconciler finalizes schema migration once every hosting node reports target schema progress" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{
        .table_id = 30,
        .name = "docs",
        .schema_json = "{\"version\":1}",
        .read_schema_json = "{\"version\":0}",
        .indexes_json = "{\"full_text_index_v0\":{\"type\":\"full_text\"},\"full_text_index_v1\":{\"type\":\"full_text\"}}",
    });
    try manager.upsertRange(.{
        .group_id = 3001,
        .table_id = 30,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    const intents = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 3001, .replica_id = 1, .local_node_id = 7, .bootstrap_mode = .persisted }, .peer_node_ids = &.{ 7, 8 } },
        .{ .record = .{ .group_id = 3001, .replica_id = 2, .local_node_id = 8, .bootstrap_mode = .persisted }, .peer_node_ids = &.{ 7, 8 } },
    };
    const progress = [_]table_manager.SchemaProgressRecord{
        .{ .table_id = 30, .node_id = 7, .schema_version = 1 },
        .{ .table_id = 30, .node_id = 8, .schema_version = 1 },
    };

    var reconciler = Reconciler.init(std.testing.allocator);
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .placement_intents = &intents,
        .tables = tables,
        .ranges = ranges,
        .schema_progresses = &progress,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 1), plan.table_upserts.len);
    try std.testing.expectEqualStrings("", plan.table_upserts[0].read_schema_json);
    try std.testing.expect(std.mem.indexOf(u8, plan.table_upserts[0].indexes_json, "\"full_text_index_v1\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, plan.table_upserts[0].indexes_json, "\"full_text_index_v0\"") == null);
}

test "metadata reconciler keeps schema migration open until every hosting node reports target schema progress" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{
        .table_id = 31,
        .name = "docs",
        .schema_json = "{\"version\":1}",
        .read_schema_json = "{\"version\":0}",
        .indexes_json = "{\"full_text_index_v0\":{\"type\":\"full_text\"},\"full_text_index_v1\":{\"type\":\"full_text\"}}",
    });
    try manager.upsertRange(.{
        .group_id = 3101,
        .table_id = 31,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    const intents = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 3101, .replica_id = 1, .local_node_id = 7, .bootstrap_mode = .persisted }, .peer_node_ids = &.{ 7, 8 } },
        .{ .record = .{ .group_id = 3101, .replica_id = 2, .local_node_id = 8, .bootstrap_mode = .persisted }, .peer_node_ids = &.{ 7, 8 } },
    };
    const progress = [_]table_manager.SchemaProgressRecord{
        .{ .table_id = 31, .node_id = 7, .schema_version = 1 },
    };

    var reconciler = Reconciler.init(std.testing.allocator);
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .placement_intents = &intents,
        .tables = tables,
        .ranges = ranges,
        .schema_progresses = &progress,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.table_upserts.len);
}

test "metadata reconciler plans an automatic split from fresh group status" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 40, .name = "docs" });
    try manager.upsertRange(.{
        .group_id = 4001,
        .table_id = 40,
        .start_key = "t/YWxwaGE/",
        .end_key = "t/eg/",
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    const now_ms = platform_clock.Clock.real().nowRealtimeMs();
    const voter_set_fingerprint = table_manager.voterSetFingerprint(&.{1}, null);
    const placements = [_]raft_reconciler.PlacementIntent{.{
        .record = .{
            .group_id = 4001,
            .replica_id = 1,
            .local_node_id = 1,
            .bootstrap_mode = .persisted,
        },
        .store_id = 1,
        .peer_node_ids = &.{1},
    }};
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 1,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .failure_domain = "rack-a",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{
                .{
                    .group_id = 4001,
                    .doc_count = 200,
                    .disk_bytes = 200,
                    .disk_bytes_known = true,
                    .empty = false,
                    .updated_at_millis = now_ms,
                    .observed_reallocation_request_id = 1,
                    .local_leader = true,
                    .local_voter = true,
                    .voter_count = 1,
                    .voter_set_known = true,
                    .voter_set_fingerprint = voter_set_fingerprint,
                },
            })[0..]),
        },
    };

    var lookup = TestMedianKeyLookup{ .median_key = "t/YmV0YQ/eA" };
    var reconciler = Reconciler.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .max_shards_per_table = 8,
        .median_key_lookup = lookup.iface(),
    });
    {
        var pending = tables[0];
        pending.requires_statement_timeline = true;
        var waiting = table_manager.TableManager.init(std.testing.allocator);
        defer waiting.deinit();
        try waiting.upsertTable(pending);
        try waiting.upsertRange(ranges[0]);
        var blocked = try reconciler.computePlan(&waiting, &.{}, &.{}, .{
            .tables = &.{pending},
            .ranges = ranges,
            .placement_intents = &placements,
            .stores = &stores,
            .reallocation_request = .{ .request_id = 1, .requested_at_ms = 1 },
        });
        defer blocked.deinit(std.testing.allocator);
        try std.testing.expectEqual(0, blocked.split_admissions.len);
        try std.testing.expectEqual(0, waiting.split_intents.count());
        try std.testing.expect(!blocked.range_reallocation_complete);
    }
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .placement_intents = &placements,
        .stores = &stores,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 1), plan.split_admissions.len);
    try std.testing.expectEqual(@as(u64, 4001), plan.split_admissions[0].record.source_group_id);
    try std.testing.expect(plan.split_admissions[0].record.destination_group_id != 0);
    try std.testing.expectEqualStrings("t/YmV0YQ/eA", plan.split_admissions[0].record.split_key.?);
    {
        // A merge can leave the same source and median with no active row
        // for its old right child. Raft must allocate a fresh child.
        const previous = plan.split_admissions[0].record;
        var merged = ranges[0];
        merged.split_attempt_epoch = previous.attempt_epoch;
        var after = table_manager.TableManager.init(std.testing.allocator);
        defer after.deinit();
        try after.upsertTable(tables[0]);
        try after.upsertRange(merged);
        var repeated = try reconciler.computePlan(&after, &.{}, &.{}, .{
            .tables = tables,
            .ranges = &.{merged},
            .placement_intents = &placements,
            .stores = &stores,
        });
        defer repeated.deinit(std.testing.allocator);
        try std.testing.expectEqual(1, repeated.split_admissions.len);
        const next = repeated.split_admissions[0].record;
        try std.testing.expectEqualStrings(previous.split_key.?, next.split_key.?);
        try std.testing.expectEqual(previous.attempt_epoch + 1, next.attempt_epoch);
        try std.testing.expect(next.destination_group_id != previous.destination_group_id);
    }
    reconciler.config.tenant_isolation = .{ .tables = &.{.{ .table_id = 40, .tenant_keys = true, .policy_generation = 2, .catalog_epoch = 10 }} };
    // A pending automatic intent is durable and must keep its original key.
    // Compare a new plan with identical inputs and no prior intent.
    var fresh = table_manager.TableManager.init(std.testing.allocator);
    defer fresh.deinit();
    try fresh.upsertTable(tables[0]);
    try fresh.upsertRange(ranges[0]);
    var placed = try reconciler.computePlan(&fresh, &.{}, &.{}, .{ .tables = tables, .ranges = ranges, .placement_intents = &placements, .stores = &stores });
    defer placed.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 1), placed.split_admissions.len);
    try std.testing.expectEqualStrings("t/YmV0YQ/", placed.split_admissions[0].record.split_key.?);
    var small = table_manager.TableManager.init(std.testing.allocator);
    defer small.deinit();
    try small.upsertTable(tables[0]);
    try small.upsertRange(ranges[0]);
    reconciler.config.max_shard_size_bytes = 0;
    reconciler.config.median_key_lookup = null;
    reconciler.config.tenant_isolation.?.placement = .{ .overrides = &.{.{ .tenant_id = "delta", .consensus_groups = .dedicated }} };
    var pinned = struct {
        pub fn requirePolicyTopologyMutationAllowed(_: *@This(), _: u64, table: u64) !void {
            try std.testing.expectEqual(40, table);
            return error.RowPolicyUnsupported;
        }
    }{};
    var deferred = try reconciler.computePlan(&small, &.{}, &.{}, .{ .tables = tables, .ranges = ranges, .placement_intents = &placements, .stores = &stores, .topology_guard = .init(&pinned, 1) });
    defer deferred.deinit(std.testing.allocator);
    try std.testing.expectEqual(0, deferred.split_admissions.len);
    reconciler.config.tenant_isolation.?.tables = &.{};
    reconciler.config.tenant_isolation.?.placement.staging_table_ids = &.{40};
    var isolated = try reconciler.computePlan(&small, &.{}, &.{}, .{ .tables = tables, .ranges = ranges, .placement_intents = &placements, .stores = &stores });
    defer isolated.deinit(std.testing.allocator);
    try std.testing.expectEqual(1, isolated.split_admissions.len);
    try std.testing.expectEqualStrings("t/ZGVsdGE/", isolated.split_admissions[0].record.split_key.?);
}

test "metadata reconciler requires fresh matching QuePaxa voters for automatic splits" {
    try checkQuePaxaSplitPlacementEvidence(3);
    try checkQuePaxaSplitPlacementEvidence(5);
}

fn checkQuePaxaSplitPlacementEvidence(comptime count: usize) !void {
    const a = std.testing.allocator;
    var tables = [_]table_manager.TableRecord{.{ .table_id = 40, .name = "docs" }};
    const ranges = [_]table_manager.RangeRecord{.{ .group_id = 4001, .table_id = 40, .start_key = "doc:a", .end_key = "doc:z" }};
    var nodes: [count]u64 = undefined;
    for (&nodes, 1..) |*node, i| node.* = i;
    var wrong_roster = nodes;
    wrong_roster[count - 1] = count + 1;
    const now_ms = platform_clock.Clock.real().nowRealtimeMs();
    var placements: [nodes.len]raft_reconciler.PlacementIntent = undefined;
    var reports: [nodes.len]table_manager.GroupStatusReport = undefined;
    var voters: [nodes.len]table_manager.StoreRecord = undefined;
    for (nodes, &placements, &reports, &voters, 0..) |node, *intent, *report, *store, index| {
        intent.* = .{
            .record = .{ .group_id = 4001, .replica_id = node, .local_node_id = node, .bootstrap_mode = .quepaxa_genesis, .metadata_version = 1 },
            .store_id = node,
            .peer_node_ids = &nodes,
        };
        report.* = .{
            .group_id = 4001,
            .doc_count = 200,
            .disk_bytes = 200,
            .disk_bytes_known = true,
            .empty = false,
            .updated_at_millis = now_ms,
            .local_voter = true,
            .voter_count = nodes.len,
            .voter_set_known = true,
            .voter_set_fingerprint = table_manager.voterSetFingerprint(&nodes, null),
        };
        store.* = .{ .store_id = node, .node_id = node, .role = "data", .health_class = "healthy", .live = true, .group_statuses = reports[index..][0..1] };
    }

    const original_report = reports[count - 1];
    var lookup = TestMedianKeyLookup{ .median_key = "doc:m" };
    for (&voters) |*store| {
        store.reporter_incarnation = 1;
        store.relational_topology_protocol_version = table_manager.relational_topology_protocol_version;
    }
    const Case = enum { stale, wrong_roster, original, replacement, unversioned, unique, foreign, legacy_decoder };
    for ([_]Case{ .stale, .wrong_roster, .original, .replacement, .unversioned, .unique, .foreign, .legacy_decoder }) |case| {
        const last_voter = &voters[count - 1];
        if (case == .legacy_decoder) last_voter.relational_topology_protocol_version = 0;
        defer last_voter.relational_topology_protocol_version = table_manager.relational_topology_protocol_version;
        defer tables[0].schema_json = "";
        tables[0].schema_json = switch (case) {
            .unique, .legacy_decoder => "{\"unique_constraints\":[{\"name\":\"pk\"}]}",
            .foreign => "{\"foreign_keys\":[{\"name\":\"fk\"}]}",
            else => "",
        };
        reports[count - 1] = original_report;
        for (&placements, 0..) |*intent, index| {
            intent.record.metadata_version = switch (case) {
                // Placement versions are per node and can differ within a roster.
                .replacement => 2 + @as(u64, @intCast(index)),
                .unversioned => if (index == 0) 0 else 1,
                else => 1,
            };
        }
        switch (case) {
            .stale => reports[count - 1].updated_at_millis = now_ms -| 120_000,
            .wrong_roster => reports[count - 1].voter_set_fingerprint = table_manager.voterSetFingerprint(&wrong_roster, null),
            .original, .replacement, .unversioned, .unique, .foreign, .legacy_decoder => {},
        }
        var manager = table_manager.TableManager.init(a);
        defer manager.deinit();
        try manager.upsertTable(tables[0]);
        try manager.upsertRange(ranges[0]);
        var reconciler = Reconciler.initWithConfig(a, .{
            .max_shard_size_bytes = 100,
            .median_key_lookup = lookup.iface(),
            .automatic_transition_backend = .quepaxa,
        });
        defer reconciler.deinit();
        var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
            .tables = &tables,
            .ranges = &ranges,
            .placement_intents = &placements,
            .stores = &voters,
            .split_transitions = &.{.{
                .transition_id = 90,
                .attempt_epoch = 1,
                .source_group_id = 9001,
                .destination_group_id = 9002,
                .phase = .finalized,
            }},
        });
        defer plan.deinit(a);
        const coordinated = case == .unique or case == .foreign;
        const expected = case == .original or case == .replacement or coordinated;
        try std.testing.expectEqual(@as(usize, if (expected) 1 else 0), plan.split_admissions.len);
        if (expected) try std.testing.expectEqualStrings("doc:m", plan.split_admissions[0].record.split_key.?);
        if (coordinated) try std.testing.expectEqual(.distributed_quiescent_v1, plan.split_admissions[0].record.table_contract.integrity_protocol);
    }

    // A forced scan must observe this exact request from every placed voter.
    placements[0].record.metadata_version = 1;
    for (&reports) |*report| report.observed_reallocation_request_id = 73;
    const Scan = enum { stale, oversized, settled };
    for ([_]Scan{ .stale, .oversized, .settled }) |scan| {
        reports[count - 1].observed_reallocation_request_id = if (scan == .stale) 72 else 73;
        var manager = table_manager.TableManager.init(a);
        defer manager.deinit();
        try manager.upsertTable(tables[0]);
        try manager.upsertRange(ranges[0]);
        var reconciler = Reconciler.initWithConfig(a, .{
            .disable_shard_alloc = true,
            .max_shard_size_bytes = if (scan == .settled) 300 else 100,
            .median_key_lookup = lookup.iface(),
            .automatic_transition_backend = .quepaxa,
        });
        defer reconciler.deinit();
        var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
            .tables = &tables,
            .ranges = &ranges,
            .placement_intents = &placements,
            .stores = &voters,
            .reallocation_request = .{ .request_id = 73, .requested_at_ms = 1 },
        });
        defer plan.deinit(a);
        try std.testing.expectEqual(scan == .settled, plan.range_reallocation_complete);
        try std.testing.expectEqual(@as(usize, if (scan == .oversized) 1 else 0), plan.split_admissions.len);
    }

    // Replan at the same median beyond the eight-candidate search bound.
    var history: [12]transition_state.SplitTransitionRecord = undefined;
    var current = ranges;
    for (&history, 0..) |*terminal, epoch| {
        current[0].split_attempt_epoch = epoch;
        var manager = table_manager.TableManager.init(a);
        defer manager.deinit();
        try manager.upsertTable(tables[0]);
        try manager.upsertRange(current[0]);
        var reconciler = Reconciler.initWithConfig(a, .{
            .max_shard_size_bytes = 100,
            .median_key_lookup = lookup.iface(),
            .automatic_transition_backend = .quepaxa,
        });
        defer reconciler.deinit();
        // The cooldown for the last completed attempt has elapsed.
        try reconciler.completed_split_attempts.put(a, 4001, epoch);
        var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
            .tables = &tables,
            .ranges = &current,
            .placement_intents = &placements,
            .stores = &voters,
            .split_transitions = history[0..epoch],
        });
        defer plan.deinit(a);
        try std.testing.expectEqual(@as(usize, 1), plan.split_admissions.len);
        const record = plan.split_admissions[0].record;
        try std.testing.expectEqual(epoch + 1, record.attempt_epoch);
        for (history[0..epoch]) |old| try std.testing.expect(old.destination_group_id != record.destination_group_id);
        terminal.* = .{
            .transition_id = record.transition_id,
            .attempt_epoch = record.attempt_epoch,
            .source_group_id = record.source_group_id,
            .destination_group_id = record.destination_group_id,
            .phase = .rolled_back,
        };
    }
}

test "metadata reconciler requires fresh matching QuePaxa voters and explicit tenant demotion for merges" {
    const a = std.testing.allocator;
    const tables = [_]table_manager.TableRecord{.{ .table_id = 40, .name = "docs" }};
    const ranges = [_]table_manager.RangeRecord{
        .{ .table_id = 40, .group_id = 401, .start_key = "", .end_key = "t/YQ/", .doc_identity_shard_id = 401, .doc_identity_range_id = 401 },
        .{ .table_id = 40, .group_id = 402, .start_key = "t/YQ/", .end_key = "t/YQ0", .doc_identity_shard_id = 401, .doc_identity_range_id = 401 },
    };
    const nodes = [_]u64{ 1, 2, 3 };
    const now = platform_clock.Clock.real().nowRealtimeMs();
    var placements: [6]raft_reconciler.PlacementIntent = undefined;
    var reports: [3][2]table_manager.GroupStatusReport = undefined;
    var voters: [3]table_manager.StoreRecord = undefined;
    for (nodes, 0..) |node, i| {
        for (ranges, 0..) |r, j| {
            placements[2 * i + j] = .{
                .record = .{ .group_id = r.group_id, .replica_id = node, .local_node_id = node, .bootstrap_mode = .quepaxa_genesis, .metadata_version = 1 },
                .store_id = node,
                .peer_node_ids = &nodes,
            };
            reports[i][j] = .{
                .group_id = r.group_id,
                .doc_count = 2,
                .disk_bytes = 30,
                .disk_bytes_known = true,
                .created_at_millis = 1,
                .updated_at_millis = now,
                .local_voter = true,
                .voter_count = nodes.len,
                .voter_set_known = true,
                .voter_set_fingerprint = table_manager.voterSetFingerprint(&nodes, null),
            };
        }
        voters[i] = .{ .store_id = node, .node_id = node, .role = "data", .health_class = "healthy", .live = true, .group_statuses = &reports[i] };
    }
    const Case = enum { shared, stale, dedicated, coalesce };
    for ([_]Case{ .shared, .stale, .dedicated, .coalesce }) |case| {
        reports[2][1].updated_at_millis = if (case == .stale) 1 else now;
        var manager = table_manager.TableManager.init(a);
        defer manager.deinit();
        try manager.replaceTopology(&tables, &ranges);
        var planner = Reconciler.initWithConfig(a, .{
            .max_shard_size_bytes = 100,
            .min_shard_size_bytes = 10,
            .automatic_transition_backend = .quepaxa,
            .tenant_isolation = .{
                .tables = &.{.{ .table_id = 40, .tenant_keys = true, .policy_generation = 1, .catalog_epoch = 1 }},
                .placement = .{ .overrides = &.{.{ .tenant_id = "a", .consensus_groups = switch (case) {
                    .dedicated => .dedicated,
                    .shared => .shared,
                    else => .coalesce,
                } }} },
            },
        });
        defer planner.deinit();
        var plan = try planner.computePlan(&manager, &.{}, &.{}, .{ .tables = &tables, .ranges = &ranges, .placement_intents = &placements, .stores = &voters });
        defer plan.deinit(a);
        try std.testing.expectEqual(@as(usize, @intFromBool(case == .coalesce)), plan.merge_upserts.len);
    }

    const Guard = struct {
        busy: u64,
        fn check(raw: *anyopaque, intents: []const raft_reconciler.PlacementIntent) !bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(3, intents.len);
            for (intents) |intent| try std.testing.expectEqual(intents[0].record.group_id, intent.record.group_id);
            return intents[0].record.group_id != self.busy;
        }

        fn splitKey(raw: *anyopaque, alloc: std.mem.Allocator, intents: []const raft_reconciler.PlacementIntent, boundary: ?[]const u8) !?[]u8 {
            if (!try check(raw, intents)) return null;
            return try alloc.dupe(u8, boundary orelse return error.MissingTenantBoundary);
        }
    };
    // A reserved successor on either side rules out the merge. A blocked
    // boundary must leave the single cluster slot available to its neighbor.
    for ([_]u64{ 401, 402 }) |busy| {
        var guard: Guard = .{ .busy = busy };
        var state: CurrentMetadataState = .{
            .tables = &tables,
            .ranges = &ranges,
            .placement_intents = &placements,
            .stores = &voters,
            .quepaxa_guard = .{ .ptr = &guard, .can_merge = Guard.check, .split_key = Guard.splitKey },
        };
        var manager = table_manager.TableManager.init(a);
        defer manager.deinit();
        try manager.replaceTopology(&tables, &ranges);
        var planner = Reconciler.initWithConfig(a, .{
            .max_shard_size_bytes = 100,
            .automatic_transition_backend = .quepaxa,
            .tenant_isolation = .{
                .tables = &.{.{ .table_id = 40, .tenant_keys = true, .policy_generation = 1, .catalog_epoch = 1 }},
                .placement = .{ .overrides = &.{.{ .tenant_id = "a", .consensus_groups = .coalesce }} },
            },
        });
        defer planner.deinit();
        var blocked = try planner.computePlan(&manager, &.{}, &.{}, state);
        defer blocked.deinit(a);
        try std.testing.expectEqual(0, blocked.merge_upserts.len);

        var adjacent = ranges;
        adjacent[0].end_key = "t/Yg/";
        adjacent[1].start_key = "t/Yg/";
        adjacent[1].end_key = null;
        state.ranges = &adjacent;
        try manager.replaceTopology(&tables, &adjacent);
        planner.config.max_shard_size_bytes = 0;
        planner.config.tenant_isolation.?.placement.overrides = &.{
            .{ .tenant_id = "a", .consensus_groups = .dedicated },
            .{ .tenant_id = "c", .consensus_groups = .dedicated },
        };
        var split = try planner.computePlan(&manager, &.{}, &.{}, state);
        defer split.deinit(a);
        try std.testing.expectEqual(1, split.split_admissions.len);
        try std.testing.expectEqual(@as(u64, if (busy == 401) 402 else 401), split.split_admissions[0].record.source_group_id);
    }
}

test "metadata reconciler reserves shard limits across concurrent tenant splits and demotions" {
    const a = std.testing.allocator;
    const now = platform_clock.Clock.real().nowRealtimeMs();
    const starts = [_][]const u8{ "", "t/YQ/", "t/YQ0", "t/Yg/", "t/Yg0" };
    var ranges: [starts.len]table_manager.RangeRecord = undefined;
    var placements: [starts.len]raft_reconciler.PlacementIntent = undefined;
    var reports: [starts.len]table_manager.GroupStatusReport = undefined;
    for (starts, 0..) |key, i| {
        const group = 401 + i;
        ranges[i] = .{
            .group_id = group,
            .table_id = 40,
            .start_key = key,
            .end_key = if (i + 1 < starts.len) starts[i + 1] else null,
            .doc_identity_shard_id = 401,
            .doc_identity_range_id = 401,
        };
        placements[i] = .{
            .record = .{ .group_id = group, .replica_id = 1, .local_node_id = 1, .bootstrap_mode = .persisted },
            .store_id = 1,
            .peer_node_ids = &.{1},
        };
        reports[i] = .{
            .group_id = group,
            .doc_count = 2,
            .disk_bytes = 30,
            .disk_bytes_known = true,
            .created_at_millis = 1,
            .updated_at_millis = now,
            .local_leader = true,
            .local_voter = true,
            .voter_count = 1,
            .voter_set_known = true,
            .voter_set_fingerprint = table_manager.voterSetFingerprint(&.{1}, null),
        };
    }
    var state = CurrentMetadataState{
        .tables = &.{.{ .table_id = 40, .name = "docs" }},
        .ranges = &ranges,
        .placement_intents = &placements,
        .stores = &.{.{ .store_id = 1, .node_id = 1, .role = "data", .health_class = "healthy", .live = true, .group_statuses = &reports }},
    };
    var planner = Reconciler.initWithConfig(a, .{
        .max_shard_size_bytes = 100,
        .min_shard_size_bytes = 10,
        .min_shards_per_table = 4,
        .max_shards_per_table = 5,
        .auto_range_transition_per_table_limit = 4,
        .auto_range_transition_cluster_limit = 4,
        .tenant_isolation = .{
            .tables = &.{.{ .table_id = 40, .tenant_keys = true, .policy_generation = 1, .catalog_epoch = 1 }},
            .placement = .{ .overrides = &.{
                .{ .tenant_id = "a", .consensus_groups = .coalesce },
                .{ .tenant_id = "b", .consensus_groups = .coalesce },
                .{ .tenant_id = "c", .consensus_groups = .dedicated },
            } },
        },
    });
    defer planner.deinit();
    var evidence = try StoreEvidenceIndex.init(a, state);
    defer evidence.deinit();

    // Both edges qualify for a merge. A merge can still roll back, so
    // no split can use its capacity before the topology changes.
    var first = try planner.computeAutomaticShardTransitions(state, &evidence, now, now);
    defer first.deinit(a);
    try std.testing.expectEqual(1, first.merges.len);
    try std.testing.expectEqual(0, first.splits.len);

    planner.config.max_shards_per_table = 6;
    state.merge_transitions = &.{.{ .transition_id = 90, .donor_group_id = 402, .receiver_group_id = 401 }};
    var moving = try planner.computeAutomaticShardTransitions(state, &evidence, now, now);
    defer moving.deinit(a);
    try std.testing.expectEqual(0, moving.merges.len);
    try std.testing.expectEqual(1, moving.splits.len);

    state.split_transitions = &.{.{ .transition_id = 91, .attempt_epoch = 1, .source_group_id = 403, .destination_group_id = 406 }};
    var full = try planner.computeAutomaticShardTransitions(state, &evidence, now, now);
    defer full.deinit(a);
    try std.testing.expectEqual(0, full.splits.len);

    // Finalizing work still holds the groups. Avoid counting a
    // published range addition or removal twice.
    state.merge_transitions = &.{.{ .transition_id = 90, .donor_group_id = 406, .receiver_group_id = 401, .phase = .finalizing }};
    state.split_transitions = &.{};
    var published = try planner.computeAutomaticShardTransitions(state, &evidence, now, now);
    defer published.deinit(a);
    try std.testing.expectEqual(1, published.merges.len);
    state.split_transitions = &.{.{ .transition_id = 91, .attempt_epoch = 1, .source_group_id = 402, .destination_group_id = 403, .phase = .finalizing }};
    var cleanup = try planner.computeAutomaticShardTransitions(state, &evidence, now, now);
    defer cleanup.deinit(a);
    try std.testing.expectEqual(1, cleanup.splits.len);
}

test "metadata reconciler automatic split planning cleans up every allocation failure" {
    const Runner = struct {
        fn run(alloc: std.mem.Allocator) !void {
            var manager = table_manager.TableManager.init(alloc);
            defer manager.deinit();

            try manager.upsertTable(.{ .table_id = 40, .name = "docs" });
            try manager.upsertRange(.{
                .group_id = 4001,
                .table_id = 40,
                .start_key = "doc:a",
                .end_key = "doc:z",
            });

            const tables = try manager.listTables(alloc);
            defer manager.freeTables(alloc, tables);
            const ranges = try manager.listRanges(alloc);
            defer manager.freeRanges(alloc, ranges);

            const voter_set_fingerprint = table_manager.voterSetFingerprint(
                &.{1},
                null,
            );
            const placements = [_]raft_reconciler.PlacementIntent{.{
                .record = .{
                    .group_id = 4001,
                    .replica_id = 1,
                    .local_node_id = 1,
                    .bootstrap_mode = .persisted,
                },
                .store_id = 1,
                .peer_node_ids = &.{1},
            }};
            const stores = [_]table_manager.StoreRecord{.{
                .store_id = 1,
                .node_id = 1,
                .role = "data",
                .health_class = "healthy",
                .failure_domain = "rack-a",
                .live = true,
                .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{.{
                    .group_id = 4001,
                    .doc_count = 200,
                    .disk_bytes = 200,
                    .empty = false,
                    .updated_at_millis = platform_clock.Clock.real().nowRealtimeMs(),
                    .local_leader = true,
                    .local_voter = true,
                    .voter_count = 1,
                    .voter_set_known = true,
                    .voter_set_fingerprint = voter_set_fingerprint,
                }})[0..]),
            }};

            var lookup = TestMedianKeyLookup{ .median_key = "doc:m" };
            var reconciler = Reconciler.initWithConfig(alloc, .{
                .max_shard_size_bytes = 100,
                .max_shards_per_table = 8,
                .median_key_lookup = lookup.iface(),
            });
            var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
                .tables = tables,
                .ranges = ranges,
                .placement_intents = &placements,
                .stores = &stores,
            });
            defer plan.deinit(alloc);
        }
    };

    try std.testing.checkAllAllocationFailures(
        std.testing.allocator,
        Runner.run,
        .{},
    );
}

test "metadata reconciler waits for placement convergence before automatic split" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 401, .name = "docs" });
    try manager.upsertRange(.{
        .group_id = 4011,
        .table_id = 401,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    const now_ms: u64 = @intCast(@divTrunc(platform_time.monotonicNs(), std.time.ns_per_ms));
    const statuses = @constCast((&[_]table_manager.GroupStatusReport{.{
        .group_id = 4011,
        .doc_count = 200,
        .disk_bytes = 200,
        .empty = false,
        .updated_at_millis = now_ms,
        .observed_reallocation_request_id = 1,
        .local_leader = true,
    }})[0..]);
    const stores = [_]table_manager.StoreRecord{.{
        .store_id = 1,
        .node_id = 1,
        .role = "data",
        .health_class = "healthy",
        .failure_domain = "rack-a",
        .live = true,
        .group_statuses = statuses,
    }};
    const intents = [_]raft_reconciler.PlacementIntent{.{
        .record = .{
            .group_id = 4011,
            .replica_id = 1,
            .local_node_id = 1,
            .bootstrap_mode = .persisted,
        },
        .peer_node_ids = &.{1},
        .serving_state = .bootstrapping,
    }};

    var lookup = TestMedianKeyLookup{ .median_key = "doc:m" };
    var reconciler = Reconciler.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .max_shards_per_table = 8,
        .median_key_lookup = lookup.iface(),
    });
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .placement_intents = &intents,
        .tables = tables,
        .ranges = ranges,
        .stores = &stores,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.split_upserts.len);
}

test "metadata reconciler plans an automatic split from disk size when doc count is stale" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 410, .name = "docs" });
    try manager.upsertRange(.{
        .group_id = 4101,
        .table_id = 410,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    const now_ms = platform_clock.Clock.real().nowRealtimeMs();
    const voter_set_fingerprint = table_manager.voterSetFingerprint(&.{1}, null);
    const placements = [_]raft_reconciler.PlacementIntent{.{
        .record = .{
            .group_id = 4101,
            .replica_id = 1,
            .local_node_id = 1,
            .bootstrap_mode = .persisted,
        },
        .store_id = 1,
        .peer_node_ids = &.{1},
    }};
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 1,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .failure_domain = "rack-a",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{
                .{
                    .group_id = 4101,
                    .doc_count = 0,
                    .disk_bytes = 200,
                    .disk_bytes_known = true,
                    .empty = false,
                    .updated_at_millis = now_ms,
                    .local_leader = true,
                    .local_voter = true,
                    .voter_count = 1,
                    .voter_set_known = true,
                    .voter_set_fingerprint = voter_set_fingerprint,
                },
            })[0..]),
        },
    };

    var lookup = TestMedianKeyLookup{ .median_key = "doc:m" };
    var reconciler = Reconciler.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .max_shards_per_table = 8,
        .median_key_lookup = lookup.iface(),
    });
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .placement_intents = &placements,
        .stores = &stores,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 1), plan.split_admissions.len);
    try std.testing.expectEqual(@as(u64, 4101), plan.split_admissions[0].record.source_group_id);
    try std.testing.expect(plan.split_admissions[0].record.destination_group_id != 0);
    try std.testing.expectEqualStrings("doc:m", plan.split_admissions[0].record.split_key.?);
}

test "metadata reconciler keeps structurally valid automatic split intent across transient recompute miss" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 401, .name = "docs" });
    try manager.upsertRange(.{
        .group_id = 4011,
        .table_id = 401,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });
    try manager.requestSplit(.{
        .transition_id = 40101,
        .table_id = 401,
        .source_group_id = 4011,
        .destination_group_id = 4012,
        .split_key = "doc:m",
        .automatic = true,
    });

    try pruneAutomaticIntents(std.testing.allocator, &manager, .{}, &.{}, &.{});
    try std.testing.expectEqual(@as(u32, 1), manager.split_intents.count());

    try manager.upsertRange(.{
        .group_id = 4011,
        .table_id = 401,
        .start_key = "doc:a",
        .end_key = "doc:b",
    });
    try pruneAutomaticIntents(std.testing.allocator, &manager, .{}, &.{}, &.{});
    try std.testing.expectEqual(@as(u32, 0), manager.split_intents.count());
}

test "metadata reconciler does not automatically split stale doc identity namespace" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 416, .name = "docs" });
    try manager.upsertRange(.{
        .group_id = 4161,
        .range_id = 9001,
        .table_id = 416,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    const now_ms = platform_clock.Clock.real().nowRealtimeMs();
    const updated_at_ns = now_ms * std.time.ns_per_ms;
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 1,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .failure_domain = "rack-a",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{.{
                .group_id = 4161,
                .doc_count = 200,
                .disk_bytes = 200,
                .empty = false,
                .updated_at_millis = now_ms,
                .local_leader = true,
            }})[0..]),
            .runtime_statuses = @constCast((&[_]table_manager.RuntimeGroupStatusReport{.{
                .table_id = 416,
                .table_name = "docs",
                .group_id = 4161,
                .updated_at_ns = updated_at_ns,
                .doc_identity = .{
                    .namespace_table_id = 416,
                    .namespace_shard_id = 4161,
                    .namespace_range_id = 42,
                    .next_ordinal = 201,
                    .allocated_ordinals = 200,
                    .live_ordinals = 200,
                },
            }})[0..]),
        },
    };

    var lookup = TestMedianKeyLookup{ .median_key = "doc:m" };
    var reconciler = Reconciler.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .max_shards_per_table = 8,
        .median_key_lookup = lookup.iface(),
    });
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .stores = &stores,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.split_upserts.len);
}

test "metadata reconciler does not automatically split ordinal exhausted doc identity" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 417, .name = "docs" });
    try manager.upsertRange(.{
        .group_id = 4171,
        .range_id = 9001,
        .table_id = 417,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    const now_ms = platform_clock.Clock.real().nowRealtimeMs();
    const updated_at_ns = now_ms * std.time.ns_per_ms;
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 1,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .failure_domain = "rack-a",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{.{
                .group_id = 4171,
                .doc_count = 200,
                .disk_bytes = 200,
                .empty = false,
                .updated_at_millis = now_ms,
                .local_leader = true,
            }})[0..]),
            .runtime_statuses = @constCast((&[_]table_manager.RuntimeGroupStatusReport{.{
                .table_id = 417,
                .table_name = "docs",
                .group_id = 4171,
                .updated_at_ns = updated_at_ns,
                .doc_identity = .{
                    .namespace_table_id = 417,
                    .namespace_shard_id = 4171,
                    .namespace_range_id = 9001,
                    .next_ordinal = std.math.maxInt(u32),
                    .allocated_ordinals = std.math.maxInt(u32) - 1,
                    .live_ordinals = 200,
                    .ordinal_capacity_exhausted = true,
                },
            }})[0..]),
        },
    };

    var lookup = TestMedianKeyLookup{ .median_key = "doc:m" };
    var reconciler = Reconciler.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .max_shards_per_table = 8,
        .median_key_lookup = lookup.iface(),
    });
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .stores = &stores,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.split_upserts.len);
}

test "metadata reconciler does not split when a replica is missing healthy group status" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 401, .name = "docs" });
    try manager.upsertRange(.{
        .group_id = 4011,
        .table_id = 401,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    const now_ms = platform_clock.Clock.real().nowRealtimeMs();
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 1,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .failure_domain = "rack-a",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{
                .{
                    .group_id = 4011,
                    .doc_count = 200,
                    .disk_bytes = 200,
                    .empty = false,
                    .updated_at_millis = now_ms,
                    .local_leader = true,
                },
            })[0..]),
        },
    };
    const intents = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 4011, .replica_id = 1, .local_node_id = 1, .bootstrap_mode = .persisted }, .store_id = 1, .peer_node_ids = &.{2} },
        .{ .record = .{ .group_id = 4011, .replica_id = 2, .local_node_id = 2, .bootstrap_mode = .persisted }, .store_id = 2, .peer_node_ids = &.{1} },
    };

    var reconciler = Reconciler.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .max_shards_per_table = 8,
    });
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .placement_intents = &intents,
        .tables = tables,
        .ranges = ranges,
        .stores = &stores,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.split_upserts.len);
}

test "metadata reconciler does not split when authoritative voter reports are incomplete" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 402, .name = "docs" });
    try manager.upsertRange(.{
        .group_id = 4021,
        .table_id = 402,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    const now_ms = platform_clock.Clock.real().nowRealtimeMs();
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 1,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .failure_domain = "rack-a",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{
                .{
                    .group_id = 4021,
                    .doc_count = 200,
                    .disk_bytes = 200,
                    .empty = false,
                    .updated_at_millis = now_ms,
                    .local_leader = true,
                    .local_voter = true,
                    .voter_count = 2,
                },
            })[0..]),
        },
    };

    var reconciler = Reconciler.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .max_shards_per_table = 8,
    });
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .stores = &stores,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.split_upserts.len);
}

test "metadata reconciler does not split under-replicated groups when placement intents expect more voters" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 4022, .name = "docs" });
    try manager.upsertRange(.{
        .group_id = 40221,
        .table_id = 4022,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    const now_ms = platform_clock.Clock.real().nowRealtimeMs();
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 1,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .failure_domain = "rack-a",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{
                .{
                    .group_id = 40221,
                    .doc_count = 200,
                    .disk_bytes = 200,
                    .empty = false,
                    .updated_at_millis = now_ms,
                    .local_leader = true,
                    .local_voter = true,
                    .voter_count = 2,
                },
            })[0..]),
        },
        .{
            .store_id = 2,
            .node_id = 2,
            .role = "data",
            .health_class = "healthy",
            .failure_domain = "rack-b",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{
                .{
                    .group_id = 40221,
                    .updated_at_millis = now_ms,
                    .local_voter = true,
                    .voter_count = 2,
                },
            })[0..]),
        },
    };
    const intents = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 40221, .replica_id = 1, .local_node_id = 1, .bootstrap_mode = .persisted }, .store_id = 1, .peer_node_ids = &.{ 2, 3 } },
        .{ .record = .{ .group_id = 40221, .replica_id = 2, .local_node_id = 2, .bootstrap_mode = .persisted }, .store_id = 2, .peer_node_ids = &.{ 1, 3 } },
        .{ .record = .{ .group_id = 40221, .replica_id = 3, .local_node_id = 3, .bootstrap_mode = .persisted }, .store_id = 3, .peer_node_ids = &.{ 1, 2 } },
    };

    var reconciler = Reconciler.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .max_shards_per_table = 8,
    });
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .placement_intents = &intents,
        .tables = tables,
        .ranges = ranges,
        .stores = &stores,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.split_upserts.len);
}

test "metadata reconciler does not split during joint consensus" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 403, .name = "docs" });
    try manager.upsertRange(.{
        .group_id = 4031,
        .table_id = 403,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    const now_ms = platform_clock.Clock.real().nowRealtimeMs();
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 1,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .failure_domain = "rack-a",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{
                .{
                    .group_id = 4031,
                    .doc_count = 200,
                    .disk_bytes = 200,
                    .empty = false,
                    .updated_at_millis = now_ms,
                    .local_leader = true,
                    .local_voter = true,
                    .voter_count = 2,
                    .joint_consensus = true,
                },
                .{
                    .group_id = 4031,
                    .updated_at_millis = now_ms,
                    .local_voter = true,
                    .voter_count = 2,
                    .joint_consensus = true,
                },
            })[0..]),
        },
    };

    var reconciler = Reconciler.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .max_shards_per_table = 8,
    });
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .stores = &stores,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.split_upserts.len);
}

test "metadata reconciler cooldown expiry borrows monotonic time independently of wall time" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();
    var wall: platform_clock.ManualClock = .{};
    var elapsed: platform_clock.ManualClock = .{};
    elapsed.advanceMs(100);
    var reconciler = Reconciler.initWithConfig(std.testing.allocator, .{
        .clock = wall.clock(),
        .monotonic_clock = elapsed.clock(),
    });
    defer reconciler.deinit();
    try reconciler.shard_cooldowns.put(std.testing.allocator, 41, 200);
    wall.advanceMs(24 * 60 * 60 * 1000);
    var before = try reconciler.computePlan(&manager, &.{}, &.{}, .{});
    defer before.deinit(std.testing.allocator);
    try std.testing.expect(reconciler.shard_cooldowns.contains(41));
    elapsed.advanceMs(100);
    var after = try reconciler.computePlan(&manager, &.{}, &.{}, .{});
    defer after.deinit(std.testing.allocator);
    try std.testing.expect(!reconciler.shard_cooldowns.contains(41));
}

test "metadata reconciler plans an automatic merge from adjacent small fresh groups" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 41, .name = "docs", .min_ranges = 1 });
    try manager.upsertRange(.{
        .group_id = 4101,
        .range_id = 4101,
        .table_id = 41,
        .start_key = "doc:a",
        .end_key = "doc:m",
        .doc_identity_shard_id = 4101,
        .doc_identity_range_id = 4101,
    });
    try manager.upsertRange(.{
        .group_id = 4102,
        .range_id = 4102,
        .table_id = 41,
        .start_key = "doc:m",
        .end_key = "doc:z",
        .doc_identity_shard_id = 4101,
        .doc_identity_range_id = 4101,
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    const now_ms = platform_clock.Clock.real().nowRealtimeMs();
    const voter_set_fingerprint = table_manager.voterSetFingerprint(&.{1}, null);
    const placements = [_]raft_reconciler.PlacementIntent{
        .{
            .record = .{
                .group_id = 4101,
                .replica_id = 1,
                .local_node_id = 1,
                .bootstrap_mode = .persisted,
            },
            .store_id = 1,
            .peer_node_ids = &.{1},
        },
        .{
            .record = .{
                .group_id = 4102,
                .replica_id = 1,
                .local_node_id = 1,
                .bootstrap_mode = .persisted,
            },
            .store_id = 1,
            .peer_node_ids = &.{1},
        },
    };
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 1,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .failure_domain = "rack-a",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{
                .{
                    .group_id = 4101,
                    .doc_count = 10,
                    .disk_bytes = 20,
                    .disk_bytes_known = true,
                    .empty = false,
                    .created_at_millis = 1,
                    .updated_at_millis = now_ms,
                    .local_leader = true,
                    .local_voter = true,
                    .voter_count = 1,
                    .voter_set_known = true,
                    .voter_set_fingerprint = voter_set_fingerprint,
                },
                .{
                    .group_id = 4102,
                    .doc_count = 8,
                    .disk_bytes = 15,
                    .disk_bytes_known = true,
                    .empty = false,
                    .created_at_millis = 1,
                    .updated_at_millis = now_ms,
                    .local_leader = true,
                    .local_voter = true,
                    .voter_count = 1,
                    .voter_set_known = true,
                    .voter_set_fingerprint = voter_set_fingerprint,
                },
            })[0..]),
        },
    };

    var reconciler = Reconciler.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .min_shard_size_bytes = 30,
        .min_shards_per_table = 1,
        .max_shards_per_table = 8,
    });
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .placement_intents = &placements,
        .stores = &stores,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 1), plan.merge_upserts.len);
    try std.testing.expectEqual(@as(u64, 4102), plan.merge_upserts[0].donor_group_id);
    try std.testing.expectEqual(@as(u64, 4101), plan.merge_upserts[0].receiver_group_id);
}

test "metadata reconciler keeps structurally valid automatic merge intent across transient recompute miss" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 411, .name = "docs", .min_ranges = 1 });
    try manager.upsertRange(.{
        .group_id = 4111,
        .table_id = 411,
        .start_key = "doc:a",
        .end_key = "doc:m",
    });
    try manager.upsertRange(.{
        .group_id = 4112,
        .table_id = 411,
        .start_key = "doc:m",
        .end_key = "doc:z",
    });
    try manager.requestMerge(.{
        .transition_id = 41101,
        .table_id = 411,
        .donor_group_id = 4112,
        .receiver_group_id = 4111,
        .automatic = true,
    });

    try pruneAutomaticIntents(std.testing.allocator, &manager, .{}, &.{}, &.{});
    try std.testing.expectEqual(@as(u32, 1), manager.merge_intents.count());

    try manager.upsertRange(.{
        .group_id = 4112,
        .table_id = 411,
        .start_key = "doc:n",
        .end_key = "doc:z",
    });
    try pruneAutomaticIntents(std.testing.allocator, &manager, .{}, &.{}, &.{});
    try std.testing.expectEqual(@as(u32, 0), manager.merge_intents.count());
}

test "metadata reconciler does not automatically merge incompatible doc identity namespaces" {
    var compatible_left = MergedGroupStatus{
        .group_id = 4101,
        .doc_identity = .{
            .namespace_table_id = 410,
            .namespace_shard_id = 4101,
            .namespace_range_id = 4101,
            .allocated_ordinals = 1,
        },
    };
    const compatible_right = MergedGroupStatus{
        .group_id = 4102,
        .doc_identity = .{
            .namespace_table_id = 410,
            .namespace_shard_id = 4101,
            .namespace_range_id = 4101,
            .allocated_ordinals = 1,
        },
    };
    try std.testing.expect(docIdentityNamespacesCompatibleForAutomaticMerge(compatible_left, compatible_right));
    compatible_left.doc_identity.ordinal_capacity_exhausted = true;
    try std.testing.expect(!docIdentityNamespacesCompatibleForAutomaticMerge(compatible_left, compatible_right));

    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 411, .name = "docs", .min_ranges = 1 });
    try manager.upsertRange(.{
        .group_id = 4111,
        .range_id = 1001,
        .table_id = 411,
        .start_key = "doc:a",
        .end_key = "doc:m",
    });
    try manager.upsertRange(.{
        .group_id = 4112,
        .range_id = 1002,
        .table_id = 411,
        .start_key = "doc:m",
        .end_key = "doc:z",
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    const now_ms = platform_clock.Clock.real().nowRealtimeMs();
    const updated_at_ns = now_ms * std.time.ns_per_ms;
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 1,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .failure_domain = "rack-a",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{
                .{
                    .group_id = 4111,
                    .doc_count = 10,
                    .disk_bytes = 20,
                    .empty = false,
                    .created_at_millis = 1,
                    .updated_at_millis = now_ms,
                    .local_leader = true,
                },
                .{
                    .group_id = 4112,
                    .doc_count = 8,
                    .disk_bytes = 15,
                    .empty = false,
                    .created_at_millis = 1,
                    .updated_at_millis = now_ms,
                    .local_leader = true,
                },
            })[0..]),
            .runtime_statuses = @constCast((&[_]table_manager.RuntimeGroupStatusReport{
                .{
                    .table_id = 411,
                    .table_name = "docs",
                    .group_id = 4111,
                    .updated_at_ns = updated_at_ns,
                    .doc_identity = .{
                        .namespace_table_id = 411,
                        .namespace_shard_id = 4111,
                        .namespace_range_id = 1001,
                        .next_ordinal = 11,
                        .allocated_ordinals = 10,
                        .live_ordinals = 10,
                    },
                },
                .{
                    .table_id = 411,
                    .table_name = "docs",
                    .group_id = 4112,
                    .updated_at_ns = updated_at_ns,
                    .doc_identity = .{
                        .namespace_table_id = 411,
                        .namespace_shard_id = 4112,
                        .namespace_range_id = 1002,
                        .next_ordinal = 9,
                        .allocated_ordinals = 8,
                        .live_ordinals = 8,
                    },
                },
            })[0..]),
        },
    };

    var reconciler = Reconciler.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .min_shard_size_bytes = 30,
        .min_shards_per_table = 1,
        .max_shards_per_table = 8,
    });
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .stores = &stores,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.merge_upserts.len);
}

test "metadata reconciler does not automatically merge stale doc identity range namespace" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 415, .name = "docs", .min_ranges = 1 });
    try manager.upsertRange(.{
        .group_id = 4151,
        .range_id = 5001,
        .table_id = 415,
        .start_key = "doc:a",
        .end_key = "doc:m",
    });
    try manager.upsertRange(.{
        .group_id = 4152,
        .range_id = 5002,
        .table_id = 415,
        .start_key = "doc:m",
        .end_key = "doc:z",
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    const now_ms = platform_clock.Clock.real().nowRealtimeMs();
    const updated_at_ns = now_ms * std.time.ns_per_ms;
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 1,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .failure_domain = "rack-a",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{
                .{
                    .group_id = 4151,
                    .doc_count = 10,
                    .disk_bytes = 20,
                    .empty = false,
                    .created_at_millis = 1,
                    .updated_at_millis = now_ms,
                    .local_leader = true,
                },
                .{
                    .group_id = 4152,
                    .doc_count = 8,
                    .disk_bytes = 15,
                    .empty = false,
                    .created_at_millis = 1,
                    .updated_at_millis = now_ms,
                    .local_leader = true,
                },
            })[0..]),
            .runtime_statuses = @constCast((&[_]table_manager.RuntimeGroupStatusReport{
                .{
                    .table_id = 415,
                    .table_name = "docs",
                    .group_id = 4151,
                    .updated_at_ns = updated_at_ns,
                    .doc_identity = .{
                        .namespace_table_id = 415,
                        .namespace_shard_id = 4151,
                        .namespace_range_id = 5001,
                        .next_ordinal = 11,
                        .allocated_ordinals = 10,
                        .live_ordinals = 10,
                    },
                },
                .{
                    .table_id = 415,
                    .table_name = "docs",
                    .group_id = 4152,
                    .updated_at_ns = updated_at_ns,
                    .doc_identity = .{
                        .namespace_table_id = 415,
                        .namespace_shard_id = 4151,
                        .namespace_range_id = 5001,
                        .next_ordinal = 9,
                        .allocated_ordinals = 8,
                        .live_ordinals = 8,
                    },
                },
            })[0..]),
        },
    };

    var reconciler = Reconciler.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .min_shard_size_bytes = 30,
        .min_shards_per_table = 1,
        .max_shards_per_table = 8,
    });
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .stores = &stores,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.merge_upserts.len);
}

test "metadata reconciler allows explicit merge with doc identity reassignment opt-in" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 414, .name = "docs", .min_ranges = 1 });
    try manager.upsertRange(.{
        .group_id = 4141,
        .range_id = 3001,
        .table_id = 414,
        .start_key = "doc:a",
        .end_key = "doc:m",
    });
    try manager.upsertRange(.{
        .group_id = 4142,
        .range_id = 3002,
        .table_id = 414,
        .start_key = "doc:m",
        .end_key = "doc:z",
    });
    try manager.requestMerge(.{
        .transition_id = 41401,
        .table_id = 414,
        .donor_group_id = 4142,
        .receiver_group_id = 4141,
        .allow_doc_identity_reassignment = true,
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    const now_ms = platform_clock.Clock.real().nowRealtimeMs();
    const statuses = [_]MergedGroupStatus{
        .{
            .group_id = 4141,
            .doc_count = 10,
            .disk_bytes = 10,
            .empty = false,
            .updated_at_millis = now_ms,
            .doc_identity = .{
                .namespace_table_id = 414,
                .namespace_shard_id = 4141,
                .namespace_range_id = 3001,
                .next_ordinal = 11,
                .allocated_ordinals = 10,
                .live_ordinals = 10,
            },
        },
        .{
            .group_id = 4142,
            .doc_count = 9,
            .disk_bytes = 9,
            .empty = false,
            .updated_at_millis = now_ms,
            .doc_identity = .{
                .namespace_table_id = 414,
                .namespace_shard_id = 4142,
                .namespace_range_id = 3002,
                .next_ordinal = 10,
                .allocated_ordinals = 9,
                .live_ordinals = 9,
            },
        },
    };

    var reconciler = Reconciler.init(std.testing.allocator);
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .merged_group_statuses = &statuses,
        .merge_transitions = &.{},
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 1), plan.merge_upserts.len);
    try std.testing.expectEqual(@as(u64, 41401), plan.merge_upserts[0].transition_id);
    try std.testing.expect(plan.merge_upserts[0].allow_doc_identity_reassignment);

    var missing_status_plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .merged_group_statuses = statuses[0..1],
        .merge_transitions = &.{},
    });
    defer missing_status_plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), missing_status_plan.merge_upserts.len);

    var blocked_statuses = statuses;
    blocked_statuses[1].doc_identity.rebuild_required = true;
    var blocked_plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .merged_group_statuses = &blocked_statuses,
        .merge_transitions = &.{},
    });
    defer blocked_plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), blocked_plan.merge_upserts.len);

    var exhausted_statuses = statuses;
    exhausted_statuses[0].doc_identity.ordinal_capacity_exhausted = true;
    var exhausted_plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .merged_group_statuses = &exhausted_statuses,
        .merge_transitions = &.{},
    });
    defer exhausted_plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), exhausted_plan.merge_upserts.len);
}

test "metadata reconciler nominates a statement merge once and leaves every phase to its owner" {
    const a = std.testing.allocator;
    const table: table_manager.TableRecord = .{
        .table_id = 414,
        .name = "docs",
        .requires_statement_timeline = true,
        .statement_timeline = .{ .activation_epoch = 3, .lineage = @splat(1) },
    };
    const ranges = [_]table_manager.RangeRecord{
        .{ .group_id = 4141, .range_id = 4141, .table_id = 414, .start_key = "", .end_key = "m" },
        .{ .group_id = 4142, .range_id = 4142, .table_id = 414, .start_key = "m" },
    };
    var manager = table_manager.TableManager.init(a);
    defer manager.deinit();
    try manager.replaceTopology(&.{table}, &ranges);
    try manager.requestMerge(.{
        .transition_id = 41401,
        .table_id = 414,
        .donor_group_id = 4142,
        .receiver_group_id = 4141,
        .allow_doc_identity_reassignment = true,
    });
    var reconciler = Reconciler.init(a);
    defer reconciler.deinit();
    var state: CurrentMetadataState = .{
        .tables = &.{table},
        .ranges = &ranges,
        .merged_group_statuses = &.{ .{ .group_id = 4141 }, .{ .group_id = 4142 } },
    };
    var admission = try reconciler.computePlan(&manager, &.{}, &.{}, state);
    defer admission.deinit(a);
    try std.testing.expectEqual(1, admission.merge_upserts.len);
    try std.testing.expectEqual(.prepare, admission.merge_upserts[0].phase);
    try std.testing.expect(admission.merge_upserts[0].online == null);
    state.merge_transitions = admission.merge_upserts;
    // Lost status would normally latch an ordinary rollback. Exercise
    // both a desired record and a handoff with no local merge intent.
    state.merged_group_statuses = state.merged_group_statuses[0..1];
    for ([_]bool{ true, false }) |desired| {
        if (!desired) try std.testing.expect(manager.removeMergeIntent(41401));
        for ([_]transition_state.TransitionPhase{ .prepare, .cutover_pending, .rolling_back, .rolled_back, .finalized }) |phase| {
            admission.merge_upserts[0].phase = phase;
            var contracts = try ActiveTransitionContractIndex.init(a, state);
            defer contracts.deinit();
            try std.testing.expectEqual(phase == .cutover_pending or phase == .rolling_back, contracts.pinsPlacement(4141, ranges[0]));
            try std.testing.expectEqual(phase == .cutover_pending or phase == .rolling_back, contracts.pinsPlacement(4142, null));
            try std.testing.expect(!contracts.pinsPlacement(4143, null));
            var replay = try reconciler.computePlan(&manager, &.{}, &.{}, state);
            defer replay.deinit(a);
            try std.testing.expectEqual(0, replay.merge_upserts.len);
            try std.testing.expectEqual(0, replay.merge_steps.len);
            try std.testing.expectEqual(@as(usize, @intFromBool(!desired and phase == .rolled_back)), replay.merge_removals.len);
        }
    }

    try std.testing.expect(manager.removeRange(4142));
    const merged: table_manager.RangeRecord = .{ .group_id = 4141, .range_id = 4141, .table_id = 414, .start_key = "" };
    try manager.upsertRange(merged);
    state.ranges = &.{merged};
    var retired = try reconciler.computePlan(&manager, &.{}, &.{}, state);
    defer retired.deinit(a);
    try std.testing.expectEqualSlices(u64, &.{41401}, retired.merge_removals);
    try std.testing.expectEqual(0, retired.merge_steps.len);
    try std.testing.expectEqual(0, retired.range_removals.len);
    try std.testing.expectEqual(0, retired.range_upserts.len);
}

test "metadata reconciler blocks merge replay when one side lacks doc identity status" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 416, .name = "docs", .min_ranges = 1 });
    try manager.upsertRange(.{
        .group_id = 4161,
        .range_id = 6001,
        .doc_identity_shard_id = 4161,
        .doc_identity_range_id = 6001,
        .table_id = 416,
        .start_key = "doc:a",
        .end_key = "doc:m",
    });
    try manager.upsertRange(.{
        .group_id = 4162,
        .range_id = 6002,
        .doc_identity_shard_id = 4161,
        .doc_identity_range_id = 6001,
        .table_id = 416,
        .start_key = "doc:m",
        .end_key = "doc:z",
    });
    try manager.requestMerge(.{
        .transition_id = 41601,
        .table_id = 416,
        .donor_group_id = 4162,
        .receiver_group_id = 4161,
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);
    const desired_merges = try manager.listDesiredMergeTransitions(std.testing.allocator);
    defer manager.freeMergeTransitions(std.testing.allocator, desired_merges);

    const statuses = [_]MergedGroupStatus{.{
        .group_id = 4161,
        .doc_count = 10,
        .disk_bytes = 10,
        .empty = false,
        .updated_at_millis = monotonicMillis(),
        .doc_identity = .{
            .namespace_table_id = 416,
            .namespace_shard_id = 4161,
            .namespace_range_id = 6001,
            .next_ordinal = 11,
            .allocated_ordinals = 10,
            .live_ordinals = 10,
        },
    }};

    var reconciler = Reconciler.init(std.testing.allocator);
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .merged_group_statuses = &statuses,
        .merge_transitions = &.{},
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.merge_upserts.len);
    try std.testing.expectEqual(@as(usize, 0), plan.merge_steps.len);

    var replay_plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .merged_group_statuses = &statuses,
        .merge_transitions = desired_merges,
    });
    defer replay_plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 1), replay_plan.merge_upserts.len);
    try std.testing.expectEqual(@as(usize, 0), replay_plan.merge_steps.len);
    try std.testing.expectEqualStrings(doc_identity_merge_rollback_reason, replay_plan.merge_upserts[0].rollback_reason.?);
}

test "metadata reconciler rolls back existing merge with incompatible doc identity namespaces" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 413, .name = "docs", .min_ranges = 1 });
    try manager.upsertRange(.{
        .group_id = 4131,
        .range_id = 2001,
        .doc_identity_shard_id = 4131,
        .doc_identity_range_id = 2001,
        .table_id = 413,
        .start_key = "doc:a",
        .end_key = "doc:m",
    });
    try manager.upsertRange(.{
        .group_id = 4132,
        .range_id = 2002,
        .doc_identity_shard_id = 4131,
        .doc_identity_range_id = 2001,
        .table_id = 413,
        .start_key = "doc:m",
        .end_key = "doc:z",
    });
    try manager.requestMerge(.{
        .transition_id = 41301,
        .table_id = 413,
        .donor_group_id = 4132,
        .receiver_group_id = 4131,
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);
    const desired_merges = try manager.listDesiredMergeTransitions(std.testing.allocator);
    defer manager.freeMergeTransitions(std.testing.allocator, desired_merges);

    const now_ms = platform_clock.Clock.real().nowRealtimeMs();
    const statuses = [_]MergedGroupStatus{
        .{
            .group_id = 4131,
            .doc_count = 10,
            .disk_bytes = 10,
            .empty = false,
            .updated_at_millis = now_ms,
            .doc_identity = .{
                .namespace_table_id = 413,
                .namespace_shard_id = 4131,
                .namespace_range_id = 2001,
                .next_ordinal = 11,
                .allocated_ordinals = 10,
                .live_ordinals = 10,
            },
        },
        .{
            .group_id = 4132,
            .doc_count = 9,
            .disk_bytes = 9,
            .empty = false,
            .updated_at_millis = now_ms,
            .doc_identity = .{
                .namespace_table_id = 413,
                .namespace_shard_id = 4132,
                .namespace_range_id = 2002,
                .next_ordinal = 10,
                .allocated_ordinals = 9,
                .live_ordinals = 9,
            },
        },
    };

    var reconciler = Reconciler.init(std.testing.allocator);
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .merged_group_statuses = &statuses,
        .merge_transitions = desired_merges,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 1), plan.merge_upserts.len);
    try std.testing.expectEqual(@as(usize, 0), plan.merge_steps.len);
    try std.testing.expectEqual(@as(u64, 41301), plan.merge_upserts[0].transition_id);
    try std.testing.expectEqualStrings(doc_identity_merge_rollback_reason, plan.merge_upserts[0].rollback_reason.?);
}

test "metadata reconciler does not merge when a replica is missing healthy group status" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 412, .name = "docs", .min_ranges = 1 });
    try manager.upsertRange(.{
        .group_id = 4121,
        .table_id = 412,
        .start_key = "doc:a",
        .end_key = "doc:m",
    });
    try manager.upsertRange(.{
        .group_id = 4122,
        .table_id = 412,
        .start_key = "doc:m",
        .end_key = "doc:z",
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    const now_ms = platform_clock.Clock.real().nowRealtimeMs();
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 1,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .failure_domain = "rack-a",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{
                .{
                    .group_id = 4121,
                    .doc_count = 10,
                    .disk_bytes = 20,
                    .empty = false,
                    .created_at_millis = 1,
                    .updated_at_millis = now_ms,
                    .local_leader = true,
                },
                .{
                    .group_id = 4122,
                    .doc_count = 8,
                    .disk_bytes = 15,
                    .empty = false,
                    .created_at_millis = 1,
                    .updated_at_millis = now_ms,
                    .local_leader = true,
                },
            })[0..]),
        },
    };
    const intents = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 4121, .replica_id = 1, .local_node_id = 1, .bootstrap_mode = .persisted }, .store_id = 1, .peer_node_ids = &.{2} },
        .{ .record = .{ .group_id = 4121, .replica_id = 2, .local_node_id = 2, .bootstrap_mode = .persisted }, .store_id = 2, .peer_node_ids = &.{1} },
        .{ .record = .{ .group_id = 4122, .replica_id = 1, .local_node_id = 1, .bootstrap_mode = .persisted }, .store_id = 1, .peer_node_ids = &.{2} },
        .{ .record = .{ .group_id = 4122, .replica_id = 2, .local_node_id = 2, .bootstrap_mode = .persisted }, .store_id = 2, .peer_node_ids = &.{1} },
    };

    var reconciler = Reconciler.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .min_shard_size_bytes = 30,
        .min_shards_per_table = 1,
        .max_shards_per_table = 8,
    });
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .placement_intents = &intents,
        .tables = tables,
        .ranges = ranges,
        .stores = &stores,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.merge_upserts.len);
}

test "metadata reconciler does not merge when authoritative voter reports are incomplete" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 413, .name = "docs", .min_ranges = 1 });
    try manager.upsertRange(.{
        .group_id = 4131,
        .table_id = 413,
        .start_key = "doc:a",
        .end_key = "doc:m",
    });
    try manager.upsertRange(.{
        .group_id = 4132,
        .table_id = 413,
        .start_key = "doc:m",
        .end_key = "doc:z",
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    const now_ms = platform_clock.Clock.real().nowRealtimeMs();
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 1,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .failure_domain = "rack-a",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{
                .{
                    .group_id = 4131,
                    .doc_count = 10,
                    .disk_bytes = 20,
                    .empty = false,
                    .created_at_millis = 1,
                    .updated_at_millis = now_ms,
                    .local_leader = true,
                    .local_voter = true,
                    .voter_count = 2,
                },
                .{
                    .group_id = 4132,
                    .doc_count = 8,
                    .disk_bytes = 15,
                    .empty = false,
                    .created_at_millis = 1,
                    .updated_at_millis = now_ms,
                    .local_leader = true,
                    .local_voter = true,
                    .voter_count = 2,
                },
            })[0..]),
        },
    };

    var reconciler = Reconciler.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .min_shard_size_bytes = 30,
        .min_shards_per_table = 1,
        .max_shards_per_table = 8,
    });
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .stores = &stores,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.merge_upserts.len);
}

test "metadata reconciler does not merge under-replicated groups when placement intents expect more voters" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 4133, .name = "docs", .min_ranges = 1 });
    try manager.upsertRange(.{
        .group_id = 41331,
        .table_id = 4133,
        .start_key = "doc:a",
        .end_key = "doc:m",
    });
    try manager.upsertRange(.{
        .group_id = 41332,
        .table_id = 4133,
        .start_key = "doc:m",
        .end_key = "doc:z",
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    const now_ms = platform_clock.Clock.real().nowRealtimeMs();
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 1,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .failure_domain = "rack-a",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{
                .{
                    .group_id = 41331,
                    .doc_count = 10,
                    .disk_bytes = 20,
                    .empty = false,
                    .created_at_millis = 1,
                    .updated_at_millis = now_ms,
                    .local_leader = true,
                    .local_voter = true,
                    .voter_count = 2,
                },
            })[0..]),
        },
        .{
            .store_id = 2,
            .node_id = 2,
            .role = "data",
            .health_class = "healthy",
            .failure_domain = "rack-b",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{
                .{
                    .group_id = 41331,
                    .created_at_millis = 1,
                    .updated_at_millis = now_ms,
                    .local_voter = true,
                    .voter_count = 2,
                },
                .{
                    .group_id = 41332,
                    .doc_count = 8,
                    .disk_bytes = 15,
                    .empty = false,
                    .created_at_millis = 1,
                    .updated_at_millis = now_ms,
                    .local_leader = true,
                    .local_voter = true,
                    .voter_count = 2,
                },
            })[0..]),
        },
        .{
            .store_id = 3,
            .node_id = 3,
            .role = "data",
            .health_class = "healthy",
            .failure_domain = "rack-c",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{
                .{
                    .group_id = 41332,
                    .created_at_millis = 1,
                    .updated_at_millis = now_ms,
                    .local_voter = true,
                    .voter_count = 2,
                },
            })[0..]),
        },
    };
    const intents = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 41331, .replica_id = 1, .local_node_id = 1, .bootstrap_mode = .persisted }, .store_id = 1, .peer_node_ids = &.{ 2, 3 } },
        .{ .record = .{ .group_id = 41331, .replica_id = 2, .local_node_id = 2, .bootstrap_mode = .persisted }, .store_id = 2, .peer_node_ids = &.{ 1, 3 } },
        .{ .record = .{ .group_id = 41331, .replica_id = 3, .local_node_id = 3, .bootstrap_mode = .persisted }, .store_id = 3, .peer_node_ids = &.{ 1, 2 } },
        .{ .record = .{ .group_id = 41332, .replica_id = 1, .local_node_id = 1, .bootstrap_mode = .persisted }, .store_id = 1, .peer_node_ids = &.{ 2, 3 } },
        .{ .record = .{ .group_id = 41332, .replica_id = 2, .local_node_id = 2, .bootstrap_mode = .persisted }, .store_id = 2, .peer_node_ids = &.{ 1, 3 } },
        .{ .record = .{ .group_id = 41332, .replica_id = 3, .local_node_id = 3, .bootstrap_mode = .persisted }, .store_id = 3, .peer_node_ids = &.{ 1, 2 } },
    };

    var reconciler = Reconciler.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .min_shard_size_bytes = 30,
        .min_shards_per_table = 1,
        .max_shards_per_table = 8,
    });
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .placement_intents = &intents,
        .tables = tables,
        .ranges = ranges,
        .stores = &stores,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.merge_upserts.len);
}

test "metadata reconciler requires evidence of the minimum automatic merge age" {
    var planner = Reconciler.initWithConfig(std.testing.allocator, .{ .min_shard_merge_age_millis = 20 });
    defer planner.deinit();
    const unknown = MergedGroupStatus{ .group_id = 4 };
    try std.testing.expect(!planner.groupOldEnoughForMerge(unknown, 100));
    try std.testing.expect(!planner.groupOldEnoughForMerge(.{ .group_id = 4, .created_at_millis = 110 }, 100));
    try std.testing.expect(!planner.groupOldEnoughForMerge(.{ .group_id = 4, .created_at_millis = 81 }, 100));
    try std.testing.expect(planner.groupOldEnoughForMerge(.{ .group_id = 4, .created_at_millis = 80 }, 100));
    planner.config.min_shard_merge_age_millis = 0;
    try std.testing.expect(planner.groupOldEnoughForMerge(unknown, 100));
}

test "metadata reconciler does not merge shards that are younger than the merge age threshold" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 410, .name = "docs", .min_ranges = 1 });
    try manager.upsertRange(.{
        .group_id = 41011,
        .range_id = 41011,
        .table_id = 410,
        .start_key = "doc:a",
        .end_key = "doc:m",
        .doc_identity_shard_id = 41011,
        .doc_identity_range_id = 41011,
    });
    try manager.upsertRange(.{
        .group_id = 41012,
        .range_id = 41012,
        .table_id = 410,
        .start_key = "doc:m",
        .end_key = "doc:z",
        .doc_identity_shard_id = 41011,
        .doc_identity_range_id = 41011,
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    var manual_clock = platform_clock.ManualClock{};
    manual_clock.setRealtimeNs(10 * 60 * std.time.ns_per_s);
    const now_realtime_ms = manual_clock.clock().nowRealtimeMs();
    const voter_set_fingerprint = table_manager.voterSetFingerprint(&.{1}, null);
    const placements = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 41111, .replica_id = 1, .local_node_id = 1 }, .store_id = 1, .peer_node_ids = &.{1} },
        .{ .record = .{ .group_id = 41112, .replica_id = 2, .local_node_id = 1 }, .store_id = 1, .peer_node_ids = &.{1} },
    };
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 1,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .failure_domain = "rack-a",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{
                .{
                    .group_id = 41011,
                    .doc_count = 10,
                    .disk_bytes = 20,
                    .empty = false,
                    .created_at_millis = now_realtime_ms - 30 * std.time.ms_per_s,
                    .updated_at_millis = now_realtime_ms,
                    .local_leader = true,
                    .local_voter = true,
                    .voter_count = 1,
                    .voter_set_known = true,
                    .voter_set_fingerprint = voter_set_fingerprint,
                },
                .{
                    .group_id = 41012,
                    .doc_count = 8,
                    .disk_bytes = 15,
                    .empty = false,
                    .created_at_millis = now_realtime_ms - 30 * std.time.ms_per_s,
                    .updated_at_millis = now_realtime_ms,
                    .local_leader = true,
                    .local_voter = true,
                    .voter_count = 1,
                    .voter_set_known = true,
                    .voter_set_fingerprint = voter_set_fingerprint,
                },
            })[0..]),
        },
    };

    var reconciler = Reconciler.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .min_shard_size_bytes = 30,
        .min_shards_per_table = 1,
        .max_shards_per_table = 8,
        .min_shard_merge_age_millis = 60 * std.time.ms_per_s,
        .clock = manual_clock.clock(),
    });
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .placement_intents = &placements,
        .stores = &stores,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.merge_upserts.len);
}

test "metadata reconciler merges shards once they are older than the merge age threshold" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 411, .name = "docs", .min_ranges = 1 });
    try manager.upsertRange(.{
        .group_id = 41111,
        .range_id = 41111,
        .table_id = 411,
        .start_key = "doc:a",
        .end_key = "doc:m",
        .doc_identity_shard_id = 41111,
        .doc_identity_range_id = 41111,
    });
    try manager.upsertRange(.{
        .group_id = 41112,
        .range_id = 41112,
        .table_id = 411,
        .start_key = "doc:m",
        .end_key = "doc:z",
        .doc_identity_shard_id = 41111,
        .doc_identity_range_id = 41111,
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    var manual_clock = platform_clock.ManualClock{};
    manual_clock.setRealtimeNs(10 * 60 * std.time.ns_per_s);
    const now_realtime_ms = manual_clock.clock().nowRealtimeMs();
    const voter_set_fingerprint = table_manager.voterSetFingerprint(&.{1}, null);
    const placements = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 41111, .replica_id = 1, .local_node_id = 1 }, .store_id = 1, .peer_node_ids = &.{1} },
        .{ .record = .{ .group_id = 41112, .replica_id = 2, .local_node_id = 1 }, .store_id = 1, .peer_node_ids = &.{1} },
    };
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 1,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .failure_domain = "rack-a",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{
                .{
                    .group_id = 41111,
                    .doc_count = 10,
                    .disk_bytes = 20,
                    .disk_bytes_known = true,
                    .empty = false,
                    .created_at_millis = now_realtime_ms - 2 * 60 * std.time.ms_per_s,
                    .updated_at_millis = now_realtime_ms,
                    .local_leader = true,
                    .local_voter = true,
                    .voter_count = 1,
                    .voter_set_known = true,
                    .voter_set_fingerprint = voter_set_fingerprint,
                },
                .{
                    .group_id = 41112,
                    .doc_count = 8,
                    .disk_bytes = 15,
                    .disk_bytes_known = true,
                    .empty = false,
                    .created_at_millis = now_realtime_ms - 2 * 60 * std.time.ms_per_s,
                    .updated_at_millis = now_realtime_ms,
                    .local_leader = true,
                    .local_voter = true,
                    .voter_count = 1,
                    .voter_set_known = true,
                    .voter_set_fingerprint = voter_set_fingerprint,
                },
            })[0..]),
        },
    };

    var reconciler = Reconciler.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .min_shard_size_bytes = 30,
        .min_shards_per_table = 1,
        .max_shards_per_table = 8,
        .min_shard_merge_age_millis = 60 * std.time.ms_per_s,
        .clock = manual_clock.clock(),
    });
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .placement_intents = &placements,
        .stores = &stores,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 1), plan.merge_upserts.len);
    try std.testing.expectEqual(@as(u64, 41112), plan.merge_upserts[0].donor_group_id);
    try std.testing.expectEqual(@as(u64, 41111), plan.merge_upserts[0].receiver_group_id);
}

test "metadata reconciler does not split past max shards per table" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 411, .name = "docs", .min_ranges = 1 });
    try manager.upsertRange(.{
        .group_id = 4111,
        .table_id = 411,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    const now_ms = platform_clock.Clock.real().nowRealtimeMs();
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 1,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .failure_domain = "rack-a",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{
                .{
                    .group_id = 4111,
                    .doc_count = 200,
                    .disk_bytes = 200,
                    .empty = false,
                    .updated_at_millis = now_ms,
                    .local_leader = true,
                },
            })[0..]),
        },
    };

    var reconciler = Reconciler.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .max_shards_per_table = 1,
    });
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .stores = &stores,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.split_upserts.len);
}

test "metadata reconciler does not merge below min shards per table" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 412, .name = "docs", .min_ranges = 1 });
    try manager.upsertRange(.{
        .group_id = 4121,
        .table_id = 412,
        .start_key = "doc:a",
        .end_key = "doc:m",
    });
    try manager.upsertRange(.{
        .group_id = 4122,
        .table_id = 412,
        .start_key = "doc:m",
        .end_key = "doc:z",
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    const now_ms = platform_clock.Clock.real().nowRealtimeMs();
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 1,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .failure_domain = "rack-a",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{
                .{
                    .group_id = 4121,
                    .doc_count = 10,
                    .disk_bytes = 20,
                    .empty = false,
                    .created_at_millis = 1,
                    .updated_at_millis = now_ms,
                    .local_leader = true,
                },
                .{
                    .group_id = 4122,
                    .doc_count = 8,
                    .disk_bytes = 15,
                    .empty = false,
                    .created_at_millis = 1,
                    .updated_at_millis = now_ms,
                    .local_leader = true,
                },
            })[0..]),
        },
    };

    var reconciler = Reconciler.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .min_shard_size_bytes = 30,
        .min_shards_per_table = 2,
        .max_shards_per_table = 8,
    });
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .stores = &stores,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.merge_upserts.len);
}

test "metadata reconciler enforces per-table automatic transition budget" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 413, .name = "docs", .min_ranges = 1 });
    try manager.upsertRange(.{
        .group_id = 4131,
        .table_id = 413,
        .start_key = "doc:a",
        .end_key = "doc:m",
    });
    try manager.upsertRange(.{
        .group_id = 4132,
        .table_id = 413,
        .start_key = "doc:m",
        .end_key = "doc:z",
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    const now_ms = platform_clock.Clock.real().nowRealtimeMs();
    const voter_set_fingerprint = table_manager.voterSetFingerprint(&.{1}, null);
    const placements = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 4131, .replica_id = 1, .local_node_id = 1 }, .store_id = 1, .peer_node_ids = &.{1} },
        .{ .record = .{ .group_id = 4132, .replica_id = 2, .local_node_id = 1 }, .store_id = 1, .peer_node_ids = &.{1} },
    };
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 1,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .failure_domain = "rack-a",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{
                .{
                    .group_id = 4131,
                    .doc_count = 200,
                    .disk_bytes = 200,
                    .disk_bytes_known = true,
                    .empty = false,
                    .updated_at_millis = now_ms,
                    .local_leader = true,
                    .local_voter = true,
                    .voter_count = 1,
                    .voter_set_known = true,
                    .voter_set_fingerprint = voter_set_fingerprint,
                },
                .{
                    .group_id = 4132,
                    .doc_count = 220,
                    .disk_bytes = 220,
                    .disk_bytes_known = true,
                    .empty = false,
                    .updated_at_millis = now_ms,
                    .local_leader = true,
                    .local_voter = true,
                    .voter_count = 1,
                    .voter_set_known = true,
                    .voter_set_fingerprint = voter_set_fingerprint,
                },
            })[0..]),
        },
    };

    var lookup = TestMedianKeyLookup{ .median_key = "doc:g" };
    var reconciler = Reconciler.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .max_shards_per_table = 8,
        .auto_range_transition_per_table_limit = 1,
        .auto_range_transition_cluster_limit = 8,
        .median_key_lookup = lookup.iface(),
    });
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .placement_intents = &placements,
        .stores = &stores,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 1), plan.split_admissions.len);
}

test "metadata reconciler enforces cluster automatic transition budget" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 414, .name = "docs_a", .min_ranges = 1 });
    try manager.upsertRange(.{
        .group_id = 4141,
        .table_id = 414,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });
    try manager.upsertTable(.{ .table_id = 415, .name = "docs_b", .min_ranges = 1 });
    try manager.upsertRange(.{
        .group_id = 4151,
        .table_id = 415,
        .start_key = "row:a",
        .end_key = "row:z",
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    const now_ms = platform_clock.Clock.real().nowRealtimeMs();
    const voter_set_fingerprint = table_manager.voterSetFingerprint(&.{1}, null);
    const placements = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 4141, .replica_id = 1, .local_node_id = 1 }, .store_id = 1, .peer_node_ids = &.{1} },
        .{ .record = .{ .group_id = 4151, .replica_id = 2, .local_node_id = 1 }, .store_id = 1, .peer_node_ids = &.{1} },
    };
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 1,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .failure_domain = "rack-a",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{
                .{
                    .group_id = 4141,
                    .doc_count = 200,
                    .disk_bytes = 200,
                    .disk_bytes_known = true,
                    .empty = false,
                    .updated_at_millis = now_ms,
                    .local_leader = true,
                    .local_voter = true,
                    .voter_count = 1,
                    .voter_set_known = true,
                    .voter_set_fingerprint = voter_set_fingerprint,
                },
                .{
                    .group_id = 4151,
                    .doc_count = 210,
                    .disk_bytes = 210,
                    .disk_bytes_known = true,
                    .empty = false,
                    .updated_at_millis = now_ms,
                    .local_leader = true,
                    .local_voter = true,
                    .voter_count = 1,
                    .voter_set_known = true,
                    .voter_set_fingerprint = voter_set_fingerprint,
                },
            })[0..]),
        },
    };

    var lookup = TestMedianKeyLookup{ .median_key = "doc:m" };
    var reconciler = Reconciler.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .max_shards_per_table = 8,
        .auto_range_transition_per_table_limit = 8,
        .auto_range_transition_cluster_limit = 1,
        .median_key_lookup = lookup.iface(),
    });
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .placement_intents = &placements,
        .stores = &stores,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 1), plan.split_admissions.len);
}

test "metadata reconciler respects disable shard alloc unless reallocation is requested" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 42, .name = "docs" });
    try manager.upsertRange(.{
        .group_id = 4201,
        .table_id = 42,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    const now_ms = platform_clock.Clock.real().nowRealtimeMs();
    const voter_set_fingerprint = table_manager.voterSetFingerprint(&.{1}, null);
    const placements = [_]raft_reconciler.PlacementIntent{.{
        .record = .{ .group_id = 4201, .replica_id = 1, .local_node_id = 1 },
        .store_id = 1,
        .peer_node_ids = &.{1},
    }};
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 1,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .failure_domain = "rack-a",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{
                .{
                    .group_id = 4201,
                    .doc_count = 200,
                    .disk_bytes = 200,
                    .disk_bytes_known = true,
                    .empty = false,
                    .updated_at_millis = now_ms,
                    .local_leader = true,
                    .local_voter = true,
                    .voter_count = 1,
                    .voter_set_known = true,
                    .voter_set_fingerprint = voter_set_fingerprint,
                },
            })[0..]),
        },
    };
    const candidates = [_]@import("state.zig").CandidatePlacementInfo{.{
        .node_id = 1,
        .store_id = 1,
        .role = "data",
        .failure_domain = "rack-a",
        .retain_current = true,
    }};

    var lookup = TestMedianKeyLookup{ .median_key = "doc:m" };
    var reconciler = Reconciler.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .max_shards_per_table = 8,
        .disable_shard_alloc = true,
        .median_key_lookup = lookup.iface(),
    });

    var blocked_plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .placement_intents = &placements,
        .stores = &stores,
        .reallocation_request = null,
    });
    defer blocked_plan.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 0), blocked_plan.split_upserts.len);
    try std.testing.expect(blocked_plan.clear_reallocation_request == null);

    const inconsistent_reports = [_]table_manager.GroupStatusReport{.{
        .group_id = 4201,
        .doc_count = 200,
        .disk_bytes = 0,
        .disk_bytes_known = true,
        .empty = false,
        .updated_at_millis = now_ms,
        .observed_reallocation_request_id = 2,
        .local_leader = true,
        .local_voter = true,
        .voter_count = 1,
        .voter_set_known = true,
        .voter_set_fingerprint = voter_set_fingerprint,
    }};
    var inconsistent_stores = stores;
    inconsistent_stores[0].group_statuses = @constCast(inconsistent_reports[0..]);
    var inconclusive_plan = try reconciler.computePlan(&manager, &.{1}, &candidates, .{
        .tables = tables,
        .ranges = ranges,
        .placement_intents = &placements,
        .stores = &inconsistent_stores,
        .reallocation_request = .{ .request_id = 1, .requested_at_ms = 1 },
    });
    defer inconclusive_plan.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 0), inconclusive_plan.split_admissions.len);
    try std.testing.expect(inconclusive_plan.clear_reallocation_request == null);

    // A request can become visible to the reconcile loop before a store
    // report that another metadata replica already exposed. Do not consume
    // that request (or act on its stale size view) until every placed voter
    // has published a post-request observation.
    var stale_observation_plan = try reconciler.computePlan(&manager, &.{1}, &candidates, .{
        .tables = tables,
        .ranges = ranges,
        .placement_intents = &placements,
        .stores = &stores,
        .reallocation_request = .{ .request_id = 2, .requested_at_ms = now_ms + 1 },
    });
    defer stale_observation_plan.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 0), stale_observation_plan.split_admissions.len);
    try std.testing.expect(stale_observation_plan.clear_reallocation_request == null);

    const under_threshold_reports = [_]table_manager.GroupStatusReport{.{
        .group_id = 4201,
        .doc_count = 50,
        .disk_bytes = 50,
        .disk_bytes_known = true,
        .empty = false,
        .updated_at_millis = now_ms,
        .local_leader = true,
        .local_voter = true,
        .voter_count = 1,
        .voter_set_known = true,
        .voter_set_fingerprint = voter_set_fingerprint,
    }};
    var under_threshold_stores = stores;
    under_threshold_stores[0].group_statuses = @constCast(under_threshold_reports[0..]);
    var stale_under_threshold_plan = try reconciler.computePlan(&manager, &.{1}, &candidates, .{
        .tables = tables,
        .ranges = ranges,
        .placement_intents = &placements,
        .stores = &under_threshold_stores,
        .reallocation_request = .{ .request_id = 3, .requested_at_ms = now_ms + 1 },
    });
    defer stale_under_threshold_plan.deinit(std.testing.allocator);
    try std.testing.expect(stale_under_threshold_plan.clear_reallocation_request == null);

    var fresh_under_threshold_reports = under_threshold_reports;
    fresh_under_threshold_reports[0].observed_reallocation_request_id = 3;
    under_threshold_stores[0].group_statuses = @constCast(fresh_under_threshold_reports[0..]);
    var fresh_under_threshold_plan = try reconciler.computePlan(&manager, &.{1}, &candidates, .{
        .tables = tables,
        .ranges = ranges,
        .placement_intents = &placements,
        .stores = &under_threshold_stores,
        .reallocation_request = .{ .request_id = 3, .requested_at_ms = now_ms + 1 },
    });
    defer fresh_under_threshold_plan.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(?u128, 3), fresh_under_threshold_plan.clear_reallocation_request);

    // Legacy reports used wall-clock status timestamps while origin/main
    // stamped requests with monotonic uptime. Even an apparently much newer
    // timestamp cannot prove that the reporter observed this request.
    var legacy_timestamp_plan = try reconciler.computePlan(&manager, &.{1}, &candidates, .{
        .tables = tables,
        .ranges = ranges,
        .placement_intents = &placements,
        .stores = &stores,
        .reallocation_request = .{ .request_id = 1, .requested_at_ms = 1 },
    });
    defer legacy_timestamp_plan.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 0), legacy_timestamp_plan.split_admissions.len);
    try std.testing.expect(legacy_timestamp_plan.clear_reallocation_request == null);

    var acknowledged_reports = [_]table_manager.GroupStatusReport{stores[0].group_statuses[0]};
    acknowledged_reports[0].observed_reallocation_request_id = 1;
    var acknowledged_stores = stores;
    acknowledged_stores[0].group_statuses = @constCast(acknowledged_reports[0..]);
    var forced_plan = try reconciler.computePlan(&manager, &.{1}, &candidates, .{
        .tables = tables,
        .ranges = ranges,
        .placement_intents = &placements,
        .stores = &acknowledged_stores,
        .reallocation_request = .{ .request_id = 1, .requested_at_ms = 1 },
    });
    defer forced_plan.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 1), forced_plan.split_admissions.len);
    try std.testing.expect(forced_plan.forced_reallocation);
    // The request admitted the split. Keep it durable until that transition
    // completes, then a later round can conclusively scan the new topology.
    try std.testing.expect(forced_plan.clear_reallocation_request == null);
}

test "metadata reconciler places completed split groups into cooldown" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 43, .name = "docs" });
    try manager.upsertRange(.{
        .group_id = 4301,
        .table_id = 43,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    const now_ms = platform_clock.Clock.real().nowRealtimeMs();
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 1,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .failure_domain = "rack-a",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{
                .{
                    .group_id = 4301,
                    .doc_count = 220,
                    .disk_bytes = 220,
                    .empty = false,
                    .updated_at_millis = now_ms,
                },
            })[0..]),
        },
    };

    var reconciler = Reconciler.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .max_shards_per_table = 8,
        .shard_cooldown_millis = 60 * std.time.ms_per_s,
    });
    defer reconciler.deinit();

    var finalize_plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .stores = &stores,
        .split_transitions = &[_]transition_state.SplitTransitionRecord{.{
            .transition_id = 43001,
            .attempt_epoch = 1,
            .source_group_id = 4301,
            .destination_group_id = 4302,
            .phase = .finalized,
            .split_key = "doc:m",
        }},
        .split_observations = &[_]SplitRuntimeObservation{.{
            .transition_id = 43001,
            .observation = .{
                .status = .{
                    .phase = .finalized,
                    .source_split_phase = .none,
                    .bootstrapped = true,
                    .replay_required = false,
                    .replay_caught_up = true,
                    .cutover_ready = true,
                    .destination_ready_for_reads = true,
                    .source_delta_sequence = 1,
                    .dest_delta_sequence = 1,
                },
            },
        }},
    });
    defer finalize_plan.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 1), finalize_plan.split_removals.len);
    try std.testing.expectEqual(@as(usize, 0), finalize_plan.split_upserts.len);

    var blocked_plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .stores = &stores,
    });
    defer blocked_plan.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 0), blocked_plan.split_upserts.len);
}

test "metadata reconciler ignores unhealthy store stats for automatic transitions" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 44, .name = "docs", .min_ranges = 1 });
    try manager.upsertRange(.{
        .group_id = 4401,
        .table_id = 44,
        .start_key = "doc:a",
        .end_key = "doc:m",
    });
    try manager.upsertRange(.{
        .group_id = 4402,
        .table_id = 44,
        .start_key = "doc:m",
        .end_key = "doc:z",
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    const now_ms = platform_clock.Clock.real().nowRealtimeMs();
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 1,
            .node_id = 1,
            .role = "data",
            .health_class = "degraded",
            .failure_domain = "rack-a",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{
                .{
                    .group_id = 4401,
                    .doc_count = 200,
                    .disk_bytes = 200,
                    .empty = false,
                    .updated_at_millis = now_ms,
                },
                .{
                    .group_id = 4402,
                    .doc_count = 10,
                    .disk_bytes = 10,
                    .empty = false,
                    .updated_at_millis = now_ms,
                },
            })[0..]),
        },
    };

    var reconciler = Reconciler.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .min_shard_size_bytes = 30,
        .min_shards_per_table = 1,
        .max_shards_per_table = 8,
    });

    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .stores = &stores,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.split_upserts.len);
    try std.testing.expectEqual(@as(usize, 0), plan.merge_upserts.len);
}

test "metadata reconciler ignores stale store stats for automatic transitions" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 45, .name = "docs", .min_ranges = 1 });
    try manager.upsertRange(.{
        .group_id = 4501,
        .table_id = 45,
        .start_key = "doc:a",
        .end_key = "doc:m",
    });
    try manager.upsertRange(.{
        .group_id = 4502,
        .table_id = 45,
        .start_key = "doc:m",
        .end_key = "doc:z",
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    const now_ms = platform_clock.Clock.real().nowRealtimeMs();
    const stale_ms = now_ms - 5 * std.time.ms_per_s;
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 1,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .failure_domain = "rack-a",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{
                .{
                    .group_id = 4501,
                    .doc_count = 220,
                    .disk_bytes = 220,
                    .empty = false,
                    .updated_at_millis = stale_ms,
                },
                .{
                    .group_id = 4502,
                    .doc_count = 8,
                    .disk_bytes = 10,
                    .empty = false,
                    .updated_at_millis = stale_ms,
                },
            })[0..]),
        },
    };

    var reconciler = Reconciler.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .min_shard_size_bytes = 30,
        .min_shards_per_table = 1,
        .max_shards_per_table = 8,
        .stats_stale_after_millis = 100,
    });

    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .stores = &stores,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.split_upserts.len);
    try std.testing.expectEqual(@as(usize, 0), plan.merge_upserts.len);
}

test "metadata reconciler ignores in-flight transition groups for automatic transitions" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 46, .name = "docs", .min_ranges = 1 });
    try manager.upsertRange(.{
        .group_id = 4601,
        .table_id = 46,
        .start_key = "doc:a",
        .end_key = "doc:m",
    });
    try manager.upsertRange(.{
        .group_id = 4602,
        .table_id = 46,
        .start_key = "doc:m",
        .end_key = "doc:z",
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    const now_ms = platform_clock.Clock.real().nowRealtimeMs();
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 1,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .failure_domain = "rack-a",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{
                .{
                    .group_id = 4601,
                    .doc_count = 220,
                    .disk_bytes = 220,
                    .empty = false,
                    .updated_at_millis = now_ms,
                },
                .{
                    .group_id = 4602,
                    .doc_count = 8,
                    .disk_bytes = 10,
                    .empty = false,
                    .updated_at_millis = now_ms,
                },
            })[0..]),
        },
    };

    var reconciler = Reconciler.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .min_shard_size_bytes = 30,
        .min_shards_per_table = 1,
        .max_shards_per_table = 8,
    });

    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .stores = &stores,
        .split_transitions = &[_]transition_state.SplitTransitionRecord{.{
            .transition_id = 46001,
            .attempt_epoch = 1,
            .source_group_id = 4601,
            .destination_group_id = 4603,
            .phase = .prepare,
            .split_key = "doc:g",
            .table_contract = transitionTableContractForTest(
                46,
                "docs",
                4601,
                4601,
            ),
        }},
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.split_upserts.len);
    try std.testing.expectEqual(@as(usize, 0), plan.merge_upserts.len);
}

test "metadata reconciler ignores transition-marked store status for automatic transitions" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 461, .name = "docs", .min_ranges = 1 });
    try manager.upsertRange(.{
        .group_id = 4611,
        .table_id = 461,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    const now_ms = platform_clock.Clock.real().nowRealtimeMs();
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 1,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .failure_domain = "rack-a",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{
                .{
                    .group_id = 4611,
                    .doc_count = 220,
                    .disk_bytes = 220,
                    .empty = false,
                    .updated_at_millis = now_ms,
                    .transition_pending = true,
                    .replay_required = true,
                },
            })[0..]),
        },
    };

    var reconciler = Reconciler.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .max_shards_per_table = 8,
    });
    defer reconciler.deinit();

    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .stores = &stores,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.split_upserts.len);
}

test "metadata reconciler uses live median key lookup for split planning" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 47, .name = "docs" });
    try manager.upsertRange(.{
        .group_id = 4701,
        .table_id = 47,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    const now_ms = platform_clock.Clock.real().nowRealtimeMs();
    const voter_set_fingerprint = table_manager.voterSetFingerprint(&.{ 1, 2 }, null);
    const placements = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 4701, .replica_id = 1, .local_node_id = 1 }, .store_id = 1, .peer_node_ids = &.{ 1, 2 } },
        .{ .record = .{ .group_id = 4701, .replica_id = 2, .local_node_id = 2 }, .store_id = 2, .peer_node_ids = &.{ 1, 2 } },
    };
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 1,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .failure_domain = "rack-a",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{
                .{
                    .group_id = 4701,
                    .doc_count = 240,
                    .disk_bytes = 240,
                    .disk_bytes_known = true,
                    .empty = false,
                    .updated_at_millis = now_ms - 5,
                    .local_leader = true,
                    .local_voter = true,
                    .voter_count = 2,
                    .voter_set_known = true,
                    .voter_set_fingerprint = voter_set_fingerprint,
                },
            })[0..]),
        },
        .{
            .store_id = 2,
            .node_id = 2,
            .role = "data",
            .health_class = "healthy",
            .failure_domain = "rack-b",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{
                .{
                    .group_id = 4701,
                    .doc_count = 240,
                    .disk_bytes = 240,
                    .disk_bytes_known = true,
                    .empty = false,
                    .updated_at_millis = now_ms,
                    .local_leader = false,
                    .local_voter = true,
                    .voter_count = 2,
                    .voter_set_known = true,
                    .voter_set_fingerprint = voter_set_fingerprint,
                },
            })[0..]),
        },
    };

    var lookup = TestMedianKeyLookup{ .median_key = "doc:t" };
    var reconciler = Reconciler.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .max_shards_per_table = 8,
        .median_key_lookup = lookup.iface(),
    });
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .placement_intents = &placements,
        .stores = &stores,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 1), plan.split_admissions.len);
    try std.testing.expectEqualStrings("doc:t", plan.split_admissions[0].record.split_key.?);
}

test "metadata reconciler requires leader-known group status for automatic planning" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 48, .name = "docs" });
    try manager.upsertRange(.{
        .group_id = 4801,
        .table_id = 48,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    const now_ms = platform_clock.Clock.real().nowRealtimeMs();
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 1,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .failure_domain = "rack-a",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{
                .{
                    .group_id = 4801,
                    .doc_count = 200,
                    .disk_bytes = 200,
                    .empty = false,
                    .updated_at_millis = now_ms,
                    .local_leader = false,
                },
            })[0..]),
        },
    };

    var reconciler = Reconciler.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .max_shards_per_table = 8,
    });
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .stores = &stores,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.split_upserts.len);
}

test "metadata reconciler does not plan automatic split while restore is pending" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 482, .name = "docs" });
    try manager.upsertRange(.{
        .group_id = 4821,
        .table_id = 482,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    const now_ms = platform_clock.Clock.real().nowRealtimeMs();
    const statuses = [_]MergedGroupStatus{
        .{
            .group_id = 4821,
            .doc_count = 200,
            .disk_bytes = 200,
            .empty = false,
            .updated_at_millis = now_ms,
            .leader_known = true,
            .leader_store_id = 1,
            .voter_count_known = true,
            .voter_count = 1,
            .healthy_voter_reports = 1,
            .restore_pending = true,
        },
    };

    var reconciler = Reconciler.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .max_shards_per_table = 8,
    });
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .merged_group_statuses = &statuses,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.split_upserts.len);
}

test "metadata reconciler marks restore-active placements with fetch_snapshot until progress is reported" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{
        .table_id = 490,
        .name = "docs",
    });
    try manager.upsertRange(.{
        .group_id = 4901,
        .table_id = 490,
        .start_key = "",
        .end_key = null,
        .restore_backup_id = "snap1",
        .restore_location = "file:///tmp/backups",
        .restore_snapshot_path = "snap1/groups/4901",
        .restore_connection = "backups",
        .restore_artifact_sha256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    });

    const progress = [_]table_manager.RestoreProgressRecord{
        .{
            .table_id = 490,
            .node_id = 1,
            .group_id = 4901,
            .backup_id = "snap1",
            .location = "file:///tmp/backups",
            .snapshot_path = "snap1/groups/4901",
            .artifact_sha256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            .primary_restored = true,
            .phase = "runtime_repair",
        },
    };

    var reconciler = Reconciler.init(std.testing.allocator);
    var plan = try reconciler.computePlan(&manager, &.{ 1, 2 }, &.{}, .{
        .restore_progresses = &progress,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 2), plan.placement_upserts.len);
    const first = findPlacementIntent(plan.placement_upserts, 4901, 1).?;
    const second = findPlacementIntent(plan.placement_upserts, 4901, 2).?;
    try std.testing.expectEqual(@import("../raft/storage/catalog.zig").ReplicaBootstrapMode.persisted, first.record.bootstrap_mode);
    try std.testing.expectEqual(@import("../raft/storage/catalog.zig").ReplicaBootstrapMode.fetch_snapshot, second.record.bootstrap_mode);
    try std.testing.expect(second.record.backup_restore_bootstrap != null);
    try std.testing.expectEqualStrings("snap1", second.record.backup_restore_bootstrap.?.backup_id);
    try std.testing.expectEqualStrings("file:///tmp/backups", second.record.backup_restore_bootstrap.?.location);

    // Changing only the artifact namespace invalidates even a completed
    // primary restore. The old files cannot bootstrap this attempt.
    var replacement = manager.ranges.get(4901).?;
    replacement.restore_artifact_backup_id = "snap1-retry";
    try manager.upsertRange(replacement);
    var retry = try reconciler.computePlan(&manager, &.{ 1, 2 }, &.{}, .{
        .restore_progresses = &progress,
    });
    defer retry.deinit(std.testing.allocator);
    const retry_first = findPlacementIntent(retry.placement_upserts, 4901, 1).?;
    try std.testing.expectEqual(@import("../raft/storage/catalog.zig").ReplicaBootstrapMode.fetch_snapshot, retry_first.record.bootstrap_mode);
    try std.testing.expectEqualStrings("snap1-retry", retry_first.record.backup_restore_bootstrap.?.artifact_backup_id);
}

test "metadata reconciler prefers live median key lookup for automatic split" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 481, .name = "docs" });
    try manager.upsertRange(.{
        .group_id = 4811,
        .table_id = 481,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    const now_ms = platform_clock.Clock.real().nowRealtimeMs();
    const voter_set_fingerprint = table_manager.voterSetFingerprint(&.{1}, null);
    const placements = [_]raft_reconciler.PlacementIntent{.{
        .record = .{ .group_id = 4811, .replica_id = 1, .local_node_id = 1 },
        .store_id = 1,
        .peer_node_ids = &.{1},
    }};
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 1,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .failure_domain = "rack-a",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{
                .{
                    .group_id = 4811,
                    .doc_count = 200,
                    .disk_bytes = 200,
                    .disk_bytes_known = true,
                    .empty = false,
                    .updated_at_millis = now_ms,
                    .local_leader = true,
                    .local_voter = true,
                    .voter_count = 1,
                    .voter_set_known = true,
                    .voter_set_fingerprint = voter_set_fingerprint,
                },
            })[0..]),
        },
    };

    const FakeLookup = struct {
        median_key: []const u8,

        fn iface(self: *@This()) MedianKeyLookup {
            return .{
                .ptr = self,
                .vtable = &.{
                    .fetch_median_key = fetchMedianKey,
                },
            };
        }

        fn fetchMedianKey(ptr: *anyopaque, alloc: std.mem.Allocator, _: u64) !?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return try alloc.dupe(u8, self.median_key);
        }
    };

    var lookup = FakeLookup{ .median_key = "doc:m" };
    var reconciler = Reconciler.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .max_shards_per_table = 8,
        .median_key_lookup = lookup.iface(),
    });
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .placement_intents = &placements,
        .stores = &stores,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 1), plan.split_admissions.len);
    try std.testing.expectEqualStrings("doc:m", plan.split_admissions[0].record.split_key.?);
}

test "metadata reconciler skips automatic split when live median key lookup fails" {
    var manager = table_manager.TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 482, .name = "docs" });
    try manager.upsertRange(.{
        .group_id = 4821,
        .table_id = 482,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    const tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, tables);
    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);

    const now_ms = platform_clock.Clock.real().nowRealtimeMs();
    const stores = [_]table_manager.StoreRecord{
        .{
            .store_id = 1,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .failure_domain = "rack-a",
            .live = true,
            .group_statuses = @constCast((&[_]table_manager.GroupStatusReport{
                .{
                    .group_id = 4821,
                    .doc_count = 200,
                    .disk_bytes = 200,
                    .empty = false,
                    .updated_at_millis = now_ms,
                    .local_leader = true,
                },
            })[0..]),
        },
    };

    const FailingLookup = struct {
        fn iface() MedianKeyLookup {
            return .{
                .ptr = undefined,
                .vtable = &.{
                    .fetch_median_key = fetchMedianKey,
                },
            };
        }

        fn fetchMedianKey(_: *anyopaque, _: std.mem.Allocator, _: u64) !?[]u8 {
            return error.UnknownGroup;
        }
    };

    var reconciler = Reconciler.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .max_shards_per_table = 8,
        .median_key_lookup = FailingLookup.iface(),
    });
    var plan = try reconciler.computePlan(&manager, &.{}, &.{}, .{
        .tables = tables,
        .ranges = ranges,
        .stores = &stores,
    });
    defer plan.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 0), plan.split_upserts.len);
}

test "system catalog migration finalization matches scan and scales across tenant migrations" {
    const benchmark = std.c.getenv("ANTFLY_CATALOG_REPORT_BENCH") != null;
    const a = if (benchmark) std.heap.c_allocator else std.testing.allocator;
    const table_count: usize = if (benchmark) 100 else 4;
    const group_count: usize = if (benchmark) 1000 else 12;
    const tables = try a.alloc(table_manager.TableRecord, table_count + 1);
    defer a.free(tables);
    for (tables, 0..) |*table, i| table.* = .{ .table_id = i + 1, .name = "tenant", .schema_json = "{\"version\":1}", .read_schema_json = "{\"version\":0}" };
    const ranges = try a.alloc(table_manager.RangeRecord, group_count);
    defer a.free(ranges);
    const placements = try a.alloc(raft_reconciler.PlacementIntent, group_count * 3);
    defer a.free(placements);
    for (ranges, 0..) |*range, i| {
        range.* = .{ .group_id = i + 100, .table_id = i % table_count + 1, .start_key = "" };
        for (0..3) |node| placements[i * 3 + node] = .{ .record = .{ .group_id = range.group_id, .replica_id = node + 1, .local_node_id = node + 1 }, .store_id = node + 1 };
    }
    const progress = try a.alloc(table_manager.SchemaProgressRecord, table_count * 3);
    defer a.free(progress);
    for (progress, 0..) |*record, i| record.* = .{ .table_id = i / 3 + 1, .node_id = i % 3 + 1, .schema_version = 1 };
    var current: CurrentMetadataState = .{ .tables = tables, .ranges = ranges, .placement_intents = placements, .schema_progresses = progress };
    var reference_ns: [5]u64 = undefined;
    var indexed_ns: [5]u64 = undefined;
    for (0..if (benchmark) @as(usize, 6) else 1) |sample| {
        const expected = try a.alloc(bool, tables.len);
        defer a.free(expected);
        const start = platform_time.monotonicNs();
        for (tables, expected) |table, *ready| ready.* = try schemaMigrationReadyReference(a, current, table.table_id, 1);
        const middle = platform_time.monotonicNs();
        var index = try SchemaMigrationReadiness.init(a, current, tables);
        defer index.deinit();
        for (tables, expected) |table, ready| try std.testing.expectEqual(ready, index.tables.get(table.table_id).?.ready());
        const end = platform_time.monotonicNs();
        try std.testing.expect(!index.tables.get(table_count + 1).?.ready());
        if (benchmark and sample > 0) {
            reference_ns[sample - 1] = middle - start;
            indexed_ns[sample - 1] = end - middle;
        }
    }
    // An old-version acknowledgement and an absent node both withhold cutover.
    progress[0].schema_version = 0;
    current.schema_progresses = progress[0 .. progress.len - 1];
    var partial = try SchemaMigrationReadiness.init(a, current, tables);
    defer partial.deinit();
    for (tables) |table| try std.testing.expectEqual(try schemaMigrationReadyReference(a, current, table.table_id, 1), partial.tables.get(table.table_id).?.ready());
    try std.testing.expect(!partial.tables.get(1).?.ready());
    try std.testing.expect(!partial.tables.get(table_count).?.ready());
    if (benchmark) std.debug.print("MIGRATION_FINALIZATION_BENCH tables={d} ranges={d} placements={d} scan_ns={any} indexed_ns={any}\n", .{ tables.len, ranges.len, placements.len, reference_ns, indexed_ns });
}

test "system catalog migration finalization releases partial index allocations" {
    const Case = struct {
        fn run(a: std.mem.Allocator) !void {
            const tables = [_]table_manager.TableRecord{.{ .table_id = 1, .name = "tenant", .schema_json = "{\"version\":1}", .read_schema_json = "{\"version\":0}" }};
            var index = try SchemaMigrationReadiness.init(a, .{ .ranges = &.{.{ .group_id = 100, .table_id = 1, .start_key = "" }}, .placement_intents = &.{.{ .record = .{ .group_id = 100, .replica_id = 1, .local_node_id = 3 }, .store_id = 3 }}, .schema_progresses = &.{.{ .table_id = 1, .node_id = 3, .schema_version = 1 }} }, &tables);
            defer index.deinit();
            try std.testing.expect(index.tables.get(1).?.ready());
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}
