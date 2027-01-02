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
const raft_reconciler = @import("../raft/reconciler.zig");
const metadata_reconciler = @import("reconciler.zig");
const reallocation_request = @import("reallocation_request.zig");
const metadata_store_observer = @import("store_observer.zig");
const metadata_table_manager = @import("table_manager.zig");
const transition_state = @import("transition_state.zig");
const data = @import("../data/domain.zig");

pub const CandidatePlacementInfo = struct {
    node_id: u64,
    store_id: u64 = 0,
    role: []const u8,
    failure_domain: []const u8,
    priority: u8 = 0,
    status_tag: metadata_store_observer.PlacementStatusTag = .preferred,
    available_bytes: u64 = 0,
    lease_pressure: u32 = 0,
    read_load: u32 = 0,
    write_load: u32 = 0,
    retain_current: bool = true,

    pub fn placementDomain(self: CandidatePlacementInfo, force_reallocation: bool) @import("placement_planner.zig").CandidateDomain {
        return .{
            .node_id = self.node_id,
            .store_id = self.store_id,
            .role = self.role,
            .failure_domain = self.failure_domain,
            .priority = self.priority,
            .status_tag = self.status_tag,
            .available_bytes = self.available_bytes,
            .lease_pressure = self.lease_pressure,
            .read_load = self.read_load,
            .write_load = self.write_load,
            .retain_current = !force_reallocation and self.retain_current,
            .force_reallocate = force_reallocation,
        };
    }
};

pub const CapturedCurrentState = struct {
    current: metadata_reconciler.CurrentMetadataState,
    placement_intents: []raft_reconciler.PlacementIntent,
    placement_version_fences: []metadata_reconciler.PlacementVersionFence,
    tables: []metadata_table_manager.TableRecord,
    ranges: []metadata_table_manager.RangeRecord,
    restore_progresses: []metadata_table_manager.RestoreProgressRecord,
    schema_progresses: []metadata_table_manager.SchemaProgressRecord,
    merged_group_statuses: []metadata_reconciler.MergedGroupStatus,
    split_observations: []metadata_reconciler.SplitRuntimeObservation,
    merge_observations: []metadata_reconciler.MergeRuntimeObservation,

    pub fn deinit(self: *CapturedCurrentState, alloc: std.mem.Allocator) void {
        for (self.placement_intents) |intent| raft_reconciler.freeIntentOwned(alloc, intent);
        alloc.free(self.placement_intents);
        alloc.free(self.placement_version_fences);
        for (self.tables) |record| metadata_table_manager.freeTable(alloc, record);
        alloc.free(self.tables);
        for (self.ranges) |record| metadata_table_manager.freeRange(alloc, record);
        alloc.free(self.ranges);
        for (self.restore_progresses) |record| metadata_table_manager.freeRestoreProgress(alloc, record);
        alloc.free(self.restore_progresses);
        alloc.free(self.schema_progresses);
        alloc.free(self.merged_group_statuses);
        alloc.free(self.split_observations);
        alloc.free(self.merge_observations);
        self.* = undefined;
    }
};

pub const MetadataState = struct {
    alloc: std.mem.Allocator,
    desired: metadata_table_manager.TableManager,
    projected: metadata_table_manager.TableManager,
    placement_candidate_node_ids: []u64 = &.{},
    projected_node_ids: []u64 = &.{},
    projected_store_node_ids: []u64 = &.{},
    projected_store_candidates: []CandidatePlacementInfo = &.{},
    /// Exact hidden initial-FK groups from the durable provisioning cut. They
    /// participate in placement without entering the public desired catalog.
    initial_fk_owner_group_ids: []u64 = &.{},
    admission_reader_group_ids: []u64 = &.{},
    projected_store_topology_present: bool = false,
    committed_nodes: std.ArrayListUnmanaged(metadata_table_manager.NodeRecord) = .empty,
    committed_stores: std.ArrayListUnmanaged(metadata_table_manager.StoreRecord) = .empty,
    committed_splits: std.ArrayListUnmanaged(transition_state.SplitTransitionRecord) = .empty,
    committed_merges: std.ArrayListUnmanaged(transition_state.MergeTransitionRecord) = .empty,

    pub fn init(alloc: std.mem.Allocator) MetadataState {
        return .{
            .alloc = alloc,
            .desired = metadata_table_manager.TableManager.initProvisioning(alloc),
            .projected = metadata_table_manager.TableManager.initProvisioning(alloc),
        };
    }

    pub fn deinit(self: *MetadataState) void {
        self.clearCommitted();
        self.committed_splits.deinit(self.alloc);
        self.committed_merges.deinit(self.alloc);
        self.clearCommittedNodes();
        self.committed_nodes.deinit(self.alloc);
        self.clearCommittedStores();
        self.committed_stores.deinit(self.alloc);
        if (self.placement_candidate_node_ids.len > 0) self.alloc.free(self.placement_candidate_node_ids);
        if (self.projected_node_ids.len > 0) self.alloc.free(self.projected_node_ids);
        if (self.projected_store_node_ids.len > 0) self.alloc.free(self.projected_store_node_ids);
        if (self.initial_fk_owner_group_ids.len > 0) self.alloc.free(self.initial_fk_owner_group_ids);
        if (self.admission_reader_group_ids.len > 0) self.alloc.free(self.admission_reader_group_ids);
        if (self.projected_store_candidates.len > 0) {
            for (self.projected_store_candidates) |candidate| {
                self.alloc.free(candidate.role);
                self.alloc.free(candidate.failure_domain);
            }
            self.alloc.free(self.projected_store_candidates);
        }
        self.desired.deinit();
        self.projected.deinit();
        self.* = undefined;
    }

    pub fn tableManager(self: *MetadataState) *metadata_table_manager.TableManager {
        return &self.desired;
    }

    pub fn projectedTableManager(self: *MetadataState) *metadata_table_manager.TableManager {
        return &self.projected;
    }

    pub fn setPlacementCandidates(self: *MetadataState, candidate_node_ids: []const u64) !void {
        const owned = try self.alloc.dupe(u64, candidate_node_ids);
        if (self.placement_candidate_node_ids.len > 0) self.alloc.free(self.placement_candidate_node_ids);
        self.placement_candidate_node_ids = owned;
    }

    pub fn placementCandidates(self: *const MetadataState) []const u64 {
        if (self.placement_candidate_node_ids.len > 0) return self.placement_candidate_node_ids;
        if (self.projected_store_topology_present) return self.projected_store_node_ids;
        return self.projected_node_ids;
    }

    pub fn placementCandidateInfo(self: *const MetadataState) []const CandidatePlacementInfo {
        return self.projected_store_candidates;
    }

    pub fn seedDesiredFromProjected(self: *MetadataState) !void {
        const tables = try self.projected.listTables(self.alloc);
        defer self.projected.freeTables(self.alloc, tables);
        const ranges = try self.projected.listRanges(self.alloc);
        defer self.projected.freeRanges(self.alloc, ranges);
        try self.desired.replaceTopology(tables, ranges);
        try self.desired.syncProjectedSplitTransitions(self.committed_splits.items);
        try self.desired.syncProjectedMergeTransitions(self.committed_merges.items);
        try self.desired.applyProjectedTerminalTransitions(
            self.committed_splits.items,
            self.committed_merges.items,
        );
    }

    pub fn syncProjected(self: *MetadataState, service: anytype) !void {
        const Service = switch (@typeInfo(@TypeOf(service))) {
            .pointer => |ptr| ptr.child,
            else => @TypeOf(service),
        };
        // Hidden restore owners remain placement-only. Capture the ranges
        // and their transition markers together, bypassing component caches
        // that can refresh on opposite sides of an atomic cutover.
        var catalog: ?@import("storage/raft_apply_contract.zig").ReconciliationCatalog = if (comptime @hasDecl(Service, "captureReconciliationCatalog")) try service.captureReconciliationCatalog(self.alloc) else null;
        defer if (catalog) |*projection| projection.deinit(self.alloc);
        const provisioning = if (catalog) |projection| projection.provisioning else null;
        const projected_tables = if (provisioning) |projection| projection.tables else try service.listProjectedTables(self.alloc);
        defer if (provisioning == null) service.freeProjectedTables(self.alloc, projected_tables);
        const projected_ranges = if (provisioning) |projection| projection.ranges else try service.listProjectedRanges(self.alloc);
        defer if (provisioning == null) service.freeProjectedRanges(self.alloc, projected_ranges);
        const initial_fk_groups: []u64 = if (provisioning) |projection| blk: {
            if (projection.initial_fk_owners.len == 0) break :blk &.{};
            const ids = try self.alloc.alloc(u64, projection.initial_fk_owners.len);
            for (projection.initial_fk_owners, ids) |owner, *id| id.* = owner.child_group_id;
            break :blk ids;
        } else &.{};
        var initial_fk_groups_owned = true;
        errdefer if (initial_fk_groups_owned and initial_fk_groups.len > 0) self.alloc.free(initial_fk_groups);
        const admission_groups = if (provisioning) |projection| try @import("restore_staging.zig").admissionReaderGroups(self.alloc, projection) else try self.alloc.alloc(u64, 0);
        var admission_groups_owned = true;
        errdefer if (admission_groups_owned) self.alloc.free(admission_groups);
        const projected_nodes = try listProjectedNodes(self, service);
        defer freeProjectedNodes(self, service, projected_nodes);
        const projected_stores = try listProjectedStores(self, service);
        defer freeProjectedStores(self, service, projected_stores);
        const split_records = if (catalog) |projection| projection.splits else try service.listProjectedSplitTransitions(self.alloc);
        defer if (catalog == null) service.freeProjectedSplitTransitions(self.alloc, split_records);
        const merge_records = if (catalog) |projection| projection.merges else try service.listProjectedMergeTransitions(self.alloc);
        defer if (catalog == null) service.freeProjectedMergeTransitions(self.alloc, merge_records);

        // Reserve before taking ownership of cloned records. No append can
        // fail between cloning and handing the record to the state.
        try self.committed_nodes.ensureTotalCapacity(self.alloc, projected_nodes.len);
        try self.committed_stores.ensureTotalCapacity(self.alloc, projected_stores.len);
        try self.committed_splits.ensureTotalCapacity(self.alloc, split_records.len);
        try self.committed_merges.ensureTotalCapacity(self.alloc, merge_records.len);
        _ = try self.projected.replaceProjectedTopology(projected_tables, projected_ranges);
        if (self.initial_fk_owner_group_ids.len > 0) self.alloc.free(self.initial_fk_owner_group_ids);
        self.initial_fk_owner_group_ids = initial_fk_groups;
        initial_fk_groups_owned = false;
        if (self.admission_reader_group_ids.len > 0) self.alloc.free(self.admission_reader_group_ids);
        self.admission_reader_group_ids = admission_groups;
        admission_groups_owned = false;
        self.clearCommitted();
        self.clearCommittedNodes();
        self.clearCommittedStores();
        if (self.projected_node_ids.len > 0) {
            self.alloc.free(self.projected_node_ids);
            self.projected_node_ids = &.{};
        }
        if (self.projected_store_node_ids.len > 0) {
            self.alloc.free(self.projected_store_node_ids);
            self.projected_store_node_ids = &.{};
        }
        self.projected_store_topology_present = false;
        if (self.projected_store_candidates.len > 0) {
            for (self.projected_store_candidates) |candidate| {
                self.alloc.free(candidate.role);
                self.alloc.free(candidate.failure_domain);
            }
            self.alloc.free(self.projected_store_candidates);
            self.projected_store_candidates = &.{};
        }
        var projected_node_ids = std.ArrayListUnmanaged(u64).empty;
        errdefer {
            projected_node_ids.deinit(self.alloc);
        }
        for (projected_nodes) |record| {
            self.committed_nodes.appendAssumeCapacity(try metadata_table_manager.cloneNode(self.alloc, record));
            if (metadata_table_manager.nodeLifecycleActive(record.lifecycle)) {
                try projected_node_ids.append(self.alloc, record.node_id);
            }
        }
        self.projected_node_ids = try projected_node_ids.toOwnedSlice(self.alloc);
        errdefer {
            if (self.projected_node_ids.len > 0) self.alloc.free(self.projected_node_ids);
            self.projected_node_ids = &.{};
        }
        const derived_store_candidates = try deriveStoreCandidateInfo(self.alloc, projected_nodes, projected_stores);
        errdefer {
            for (derived_store_candidates) |candidate| {
                self.alloc.free(candidate.role);
                self.alloc.free(candidate.failure_domain);
            }
            self.alloc.free(derived_store_candidates);
        }
        const derived_store_node_ids = try self.alloc.alloc(u64, derived_store_candidates.len);
        errdefer {
            self.alloc.free(derived_store_node_ids);
        }
        for (derived_store_candidates, 0..) |candidate, i| derived_store_node_ids[i] = candidate.node_id;
        for (projected_stores) |record| {
            self.committed_stores.appendAssumeCapacity(try metadata_table_manager.cloneStore(self.alloc, record));
        }
        for (split_records) |record| self.committed_splits.appendAssumeCapacity(try cloneSplitRecord(self.alloc, record));
        for (merge_records) |record| self.committed_merges.appendAssumeCapacity(try cloneMergeRecord(self.alloc, record));
        self.projected_store_candidates = derived_store_candidates;
        self.projected_store_node_ids = derived_store_node_ids;
        self.projected_store_topology_present = projected_stores.len > 0;
    }

    pub fn captureCurrent(self: *MetadataState, service: anytype) !CapturedCurrentState {
        const placement_intents = try service.listProjectedPlacementIntents(self.alloc);
        errdefer service.freeProjectedPlacementIntents(self.alloc, placement_intents);
        const placement_version_fences = try listProjectedPlacementVersionFences(self, service);
        errdefer self.alloc.free(placement_version_fences);
        const tables = try self.projected.listTables(self.alloc);
        errdefer self.projected.freeTables(self.alloc, tables);
        const ranges = try self.projected.listRanges(self.alloc);
        errdefer self.projected.freeRanges(self.alloc, ranges);
        const restore_progresses = try listProjectedRestoreProgress(self, service);
        errdefer freeProjectedRestoreProgress(self, service, restore_progresses);
        const schema_progresses = try listProjectedSchemaProgress(self, service);
        errdefer freeProjectedSchemaProgress(self, service, schema_progresses);
        const split_observations = try self.alloc.alloc(metadata_reconciler.SplitRuntimeObservation, self.committed_splits.items.len);
        errdefer self.alloc.free(split_observations);
        const merge_observations = try self.alloc.alloc(metadata_reconciler.MergeRuntimeObservation, self.committed_merges.items.len);
        errdefer self.alloc.free(merge_observations);
        const projected_reallocation_request = try getProjectedReallocationRequest(service);

        for (self.committed_splits.items, 0..) |record, i| {
            split_observations[i] = .{
                .transition_id = record.transition_id,
                .observation = (service.observeSplitTransition(record.transition_id) catch |err| blk: {
                    std.log.warn("split transition observation failed transition_id={d} err={s}", .{ record.transition_id, @errorName(err) });
                    break :blk null;
                }) orelse defaultSplitObservation(),
            };
        }
        for (self.committed_merges.items, 0..) |record, i| {
            const statement = if (self.projected.tables.get(record.table_contract.table_id)) |table|
                metadata_reconciler.usesStatementMerge(table)
            else
                false;
            merge_observations[i] = .{
                .transition_id = record.transition_id,
                // Online merges have their own replicated receipts. Their
                // driver holds the transition lock across bounded I/O; asking
                // the ordinary observer here can recursively acquire it while
                // building an admin/planning snapshot for route discovery.
                .observation = if (statement or record.online != null) defaultMergeObservation(record) else (service.observeMergeTransition(record.transition_id) catch |err| blk: {
                    std.log.warn("merge transition observation failed transition_id={d} err={s}", .{ record.transition_id, @errorName(err) });
                    break :blk null;
                }) orelse defaultMergeObservation(record),
            };
        }
        const merged_group_statuses = try mergeHealthyGroupStatuses(
            self.alloc,
            tables,
            ranges,
            placement_intents,
            restore_progresses,
            self.committed_stores.items,
            self.committed_splits.items,
            self.committed_merges.items,
            split_observations,
            merge_observations,
        );
        errdefer freeMergedGroupStatuses(self.alloc, merged_group_statuses);

        return .{
            .current = .{
                .placement_intents = placement_intents,
                .placement_version_fences = placement_version_fences,
                .tables = tables,
                .ranges = ranges,
                .initial_fk_owner_group_ids = self.initial_fk_owner_group_ids,
                .admission_reader_group_ids = self.admission_reader_group_ids,
                .nodes = self.committed_nodes.items,
                .stores = self.committed_stores.items,
                .merged_group_statuses = merged_group_statuses,
                .restore_progresses = restore_progresses,
                .reallocation_request = projected_reallocation_request,
                .schema_progresses = schema_progresses,
                .split_transitions = self.committed_splits.items,
                .merge_transitions = self.committed_merges.items,
                .split_observations = split_observations,
                .merge_observations = merge_observations,
            },
            .placement_intents = placement_intents,
            .placement_version_fences = placement_version_fences,
            .tables = tables,
            .ranges = ranges,
            .restore_progresses = restore_progresses,
            .schema_progresses = schema_progresses,
            .merged_group_statuses = merged_group_statuses,
            .split_observations = split_observations,
            .merge_observations = merge_observations,
        };
    }

    fn clearCommitted(self: *MetadataState) void {
        for (self.committed_splits.items) |record| metadata_table_manager.freeSplitTransitionRecord(self.alloc, record);
        self.committed_splits.clearRetainingCapacity();
        for (self.committed_merges.items) |record| metadata_table_manager.freeMergeTransitionRecord(self.alloc, record);
        self.committed_merges.clearRetainingCapacity();
    }

    fn clearCommittedNodes(self: *MetadataState) void {
        for (self.committed_nodes.items) |record| metadata_table_manager.freeNode(self.alloc, record);
        self.committed_nodes.clearRetainingCapacity();
    }

    fn clearCommittedStores(self: *MetadataState) void {
        for (self.committed_stores.items) |record| metadata_table_manager.freeStore(self.alloc, record);
        self.committed_stores.clearRetainingCapacity();
    }
};

pub fn listProjectedPlacementVersionFences(
    state: *MetadataState,
    service: anytype,
) ![]metadata_reconciler.PlacementVersionFence {
    const ServiceType = @TypeOf(service);
    const ServiceDeclType = switch (@typeInfo(ServiceType)) {
        .pointer => |pointer| pointer.child,
        else => ServiceType,
    };
    if (@hasDecl(ServiceDeclType, "listProjectedPlacementVersionFences")) {
        return try service.listProjectedPlacementVersionFences(state.alloc);
    }
    return try state.alloc.alloc(metadata_reconciler.PlacementVersionFence, 0);
}

pub fn getProjectedReallocationRequest(service: anytype) !?reallocation_request.ReallocationRequestRecord {
    const ServiceType = @TypeOf(service);
    const ServiceDeclType = switch (@typeInfo(ServiceType)) {
        .pointer => |pointer| pointer.child,
        else => ServiceType,
    };
    if (@hasDecl(ServiceDeclType, "getProjectedReallocationRequest")) {
        return try service.getProjectedReallocationRequest();
    }
    return null;
}

pub fn listProjectedNodes(self: *MetadataState, service: anytype) ![]metadata_table_manager.NodeRecord {
    const ServiceType = @TypeOf(service);
    const ServiceDeclType = switch (@typeInfo(ServiceType)) {
        .pointer => |pointer| pointer.child,
        else => ServiceType,
    };
    if (@hasDecl(ServiceDeclType, "listProjectedNodes")) {
        return try service.listProjectedNodes(self.alloc);
    }
    return try self.alloc.alloc(metadata_table_manager.NodeRecord, 0);
}

pub fn freeProjectedNodes(self: *MetadataState, service: anytype, records: []metadata_table_manager.NodeRecord) void {
    const ServiceType = @TypeOf(service);
    const ServiceDeclType = switch (@typeInfo(ServiceType)) {
        .pointer => |pointer| pointer.child,
        else => ServiceType,
    };
    if (@hasDecl(ServiceDeclType, "freeProjectedNodes")) {
        service.freeProjectedNodes(self.alloc, records);
        return;
    }
    self.alloc.free(records);
}

pub fn listProjectedStores(self: *MetadataState, service: anytype) ![]metadata_table_manager.StoreRecord {
    const ServiceType = @TypeOf(service);
    const ServiceDeclType = switch (@typeInfo(ServiceType)) {
        .pointer => |pointer| pointer.child,
        else => ServiceType,
    };
    if (@hasDecl(ServiceDeclType, "listProjectedStores")) {
        return try service.listProjectedStores(self.alloc);
    }
    return try self.alloc.alloc(metadata_table_manager.StoreRecord, 0);
}

pub fn freeProjectedStores(self: *MetadataState, service: anytype, records: []metadata_table_manager.StoreRecord) void {
    const ServiceType = @TypeOf(service);
    const ServiceDeclType = switch (@typeInfo(ServiceType)) {
        .pointer => |pointer| pointer.child,
        else => ServiceType,
    };
    if (@hasDecl(ServiceDeclType, "freeProjectedStores")) {
        service.freeProjectedStores(self.alloc, records);
        return;
    }
    self.alloc.free(records);
}

pub fn listProjectedRestoreProgress(self: *MetadataState, service: anytype) ![]metadata_table_manager.RestoreProgressRecord {
    const ServiceType = @TypeOf(service);
    const ServiceDeclType = switch (@typeInfo(ServiceType)) {
        .pointer => |pointer| pointer.child,
        else => ServiceType,
    };
    if (@hasDecl(ServiceDeclType, "listProjectedRestoreProgress")) {
        return try service.listProjectedRestoreProgress(self.alloc);
    }
    return try self.alloc.alloc(metadata_table_manager.RestoreProgressRecord, 0);
}

pub fn freeProjectedRestoreProgress(self: *MetadataState, service: anytype, records: []metadata_table_manager.RestoreProgressRecord) void {
    const ServiceType = @TypeOf(service);
    const ServiceDeclType = switch (@typeInfo(ServiceType)) {
        .pointer => |pointer| pointer.child,
        else => ServiceType,
    };
    if (@hasDecl(ServiceDeclType, "freeProjectedRestoreProgress")) {
        service.freeProjectedRestoreProgress(self.alloc, records);
        return;
    }
    self.alloc.free(records);
}

pub fn listProjectedSchemaProgress(self: *MetadataState, service: anytype) ![]metadata_table_manager.SchemaProgressRecord {
    const ServiceType = @TypeOf(service);
    const ServiceDeclType = switch (@typeInfo(ServiceType)) {
        .pointer => |pointer| pointer.child,
        else => ServiceType,
    };
    if (@hasDecl(ServiceDeclType, "listProjectedSchemaProgress")) {
        return try service.listProjectedSchemaProgress(self.alloc);
    }
    return try self.alloc.alloc(metadata_table_manager.SchemaProgressRecord, 0);
}

pub fn freeProjectedSchemaProgress(self: *MetadataState, service: anytype, records: []metadata_table_manager.SchemaProgressRecord) void {
    const ServiceType = @TypeOf(service);
    const ServiceDeclType = switch (@typeInfo(ServiceType)) {
        .pointer => |pointer| pointer.child,
        else => ServiceType,
    };
    if (@hasDecl(ServiceDeclType, "freeProjectedSchemaProgress")) {
        service.freeProjectedSchemaProgress(self.alloc, records);
        return;
    }
    self.alloc.free(records);
}

pub fn deriveStoreCandidateInfo(
    alloc: std.mem.Allocator,
    nodes: []const metadata_table_manager.NodeRecord,
    stores: []const metadata_table_manager.StoreRecord,
) ![]CandidatePlacementInfo {
    // One entry per node. A null index excludes all stores on a draining
    // node. A missing node record retains the legacy store-only behavior.
    var by_node = std.AutoHashMapUnmanaged(u64, ?usize).empty;
    defer by_node.deinit(alloc);
    for (nodes) |node| {
        if (!metadata_table_manager.nodeLifecycleActive(node.lifecycle))
            try by_node.put(alloc, node.node_id, null);
    }

    // Borrow the input while choosing a winner. Replacing a candidate
    // cannot free a string still needed by error cleanup.
    var candidates = std.ArrayListUnmanaged(CandidatePlacementInfo).empty;
    defer candidates.deinit(alloc);
    for (stores) |record| {
        const status = metadata_store_observer.classifyStore(record);
        if (status.tag == .excluded) continue;
        const candidate: CandidatePlacementInfo = .{
            .node_id = record.node_id,
            .store_id = record.store_id,
            .role = record.role,
            .priority = status.priority,
            .available_bytes = record.available_bytes,
            .failure_domain = record.failure_domain,
            .status_tag = status.tag,
            .lease_pressure = record.lease_pressure,
            .read_load = record.read_load,
            .write_load = record.write_load,
            .retain_current = status.retain_current,
        };
        const entry = try by_node.getOrPut(alloc, record.node_id);
        if (entry.found_existing) {
            const index = entry.value_ptr.* orelse continue;
            if (preferCandidate({}, candidate, candidates.items[index]))
                candidates.items[index] = candidate;
        } else {
            entry.value_ptr.* = candidates.items.len;
            try candidates.append(alloc, candidate);
        }
    }

    const out = try candidates.toOwnedSlice(alloc);
    var owned: usize = 0;
    errdefer {
        for (out[0..owned]) |candidate| {
            alloc.free(candidate.role);
            alloc.free(candidate.failure_domain);
        }
        alloc.free(out);
    }
    for (out) |*candidate| {
        const role = try alloc.dupe(u8, candidate.role);
        errdefer alloc.free(role);
        candidate.failure_domain = try alloc.dupe(u8, candidate.failure_domain);
        candidate.role = role;
        owned += 1;
    }
    stable_sort.sort(CandidatePlacementInfo, out, {}, preferCandidate);
    return out;
}

fn preferCandidate(_: void, a: CandidatePlacementInfo, b: CandidatePlacementInfo) bool {
    if (a.priority != b.priority) return a.priority < b.priority;
    const a_pressure = metadata_store_observer.combinedPressure(a.lease_pressure, a.read_load, a.write_load);
    const b_pressure = metadata_store_observer.combinedPressure(b.lease_pressure, b.read_load, b.write_load);
    if (a_pressure != b_pressure) return a_pressure < b_pressure;
    if (a.available_bytes != b.available_bytes) return a.available_bytes > b.available_bytes;
    return a.node_id < b.node_id;
}

const GroupStatusMergeCandidate = struct {
    store_id: u64,
    report: metadata_table_manager.GroupStatusReport,
};

const GroupStatusMergeState = struct {
    group_id: u64,
    latest: ?GroupStatusMergeCandidate = null,
    creation: metadata_table_manager.GroupCreationEvidence = .{},
    leader_evidence: metadata_table_manager.GroupLeaderEvidence = .{},
    voter_set_evidence: metadata_table_manager.VoterSetEvidence = .{},
    healthy_voter_reports: u16 = 0,
    joint_consensus: bool = false,
    transition_pending: bool = false,
    replay_required: bool = false,
    replay_caught_up: bool = false,
    cutover_ready: bool = false,
    reads_ready_after_cutover: bool = false,
    doc_identity_reassignment_active: bool = false,
    doc_identity: metadata_table_manager.RuntimeDocIdentityStatusReport = .{},
    doc_identity_namespace_conflict: bool = false,
};

const PlacementNodeKey = struct {
    group_id: u64,
    node_id: u64,
};

const PlacementMemberEvidence = struct {
    store_id: u64,
    relocation_generation: u64,
    ambiguous: bool = false,
};

pub fn mergeHealthyGroupStatuses(
    alloc: std.mem.Allocator,
    tables: []const metadata_table_manager.TableRecord,
    ranges: []const metadata_table_manager.RangeRecord,
    placement_intents: []const raft_reconciler.PlacementIntent,
    restore_progresses: []const metadata_table_manager.RestoreProgressRecord,
    stores: []const metadata_table_manager.StoreRecord,
    split_transitions: []const transition_state.SplitTransitionRecord,
    merge_transitions: []const transition_state.MergeTransitionRecord,
    split_observations: []const metadata_reconciler.SplitRuntimeObservation,
    merge_observations: []const metadata_reconciler.MergeRuntimeObservation,
) ![]metadata_reconciler.MergedGroupStatus {
    var states = std.ArrayListUnmanaged(GroupStatusMergeState).empty;
    defer states.deinit(alloc);
    var indexes = std.AutoHashMapUnmanaged(u64, usize).empty;
    defer indexes.deinit(alloc);
    var healthy_voter_reports = std.AutoHashMapUnmanaged(u128, void).empty;
    defer healthy_voter_reports.deinit(alloc);
    var placement_members = std.AutoHashMapUnmanaged(
        PlacementNodeKey,
        PlacementMemberEvidence,
    ).empty;
    defer placement_members.deinit(alloc);
    try placement_members.ensureTotalCapacity(alloc, @intCast(placement_intents.len));
    for (placement_intents) |intent| {
        const member = placement_members.getOrPutAssumeCapacity(.{
            .group_id = intent.record.group_id,
            .node_id = intent.record.local_node_id,
        });
        if (member.found_existing) {
            member.value_ptr.ambiguous = true;
        } else {
            member.value_ptr.* = .{
                .store_id = intent.store_id,
                .relocation_generation = intent.relocation_generation,
            };
        }
    }

    for (stores) |store| {
        if (!store.live) continue;
        if (!std.mem.eql(u8, store.health_class, "healthy")) continue;

        for (store.group_statuses) |group_status| {
            if (placement_intents.len > 0) {
                const placement = placement_members.get(.{
                    .group_id = group_status.group_id,
                    .node_id = store.node_id,
                }) orelse continue;
                if (placement.ambiguous or
                    (placement.store_id != 0 and
                        placement.store_id != store.store_id) or
                    placement.relocation_generation !=
                        group_status.relocation_generation)
                {
                    continue;
                }
            }
            const entry = try indexes.getOrPut(alloc, group_status.group_id);
            if (!entry.found_existing) {
                entry.value_ptr.* = states.items.len;
                try states.append(alloc, .{ .group_id = group_status.group_id });
            }
            var state = &states.items[entry.value_ptr.*];
            const candidate: GroupStatusMergeCandidate = .{
                .store_id = store.store_id,
                .report = group_status,
            };
            if (state.latest == null or moreCompleteGroupStatus(group_status, state.latest.?.report)) {
                state.latest = candidate;
            }
            if (group_status.local_voter) {
                const report_key =
                    (@as(u128, group_status.group_id) << 64) |
                    @as(u128, store.store_id);
                const report = try healthy_voter_reports.getOrPut(alloc, report_key);
                if (!report.found_existing) {
                    report.value_ptr.* = {};
                    state.healthy_voter_reports +|= 1;
                }
            }
            state.creation.observe(group_status);
            state.leader_evidence.observe(store.store_id, group_status);
            state.voter_set_evidence.observe(group_status);
            state.joint_consensus = state.joint_consensus or group_status.joint_consensus;
            state.transition_pending = state.transition_pending or group_status.transition_pending;
            state.replay_required = state.replay_required or group_status.replay_required;
            state.replay_caught_up = state.replay_caught_up or group_status.replay_caught_up;
            state.cutover_ready = state.cutover_ready or group_status.cutover_ready;
            state.reads_ready_after_cutover = state.reads_ready_after_cutover or group_status.reads_ready_after_cutover;
        }

        for (store.runtime_statuses) |runtime_status| {
            const placement = placement_members.get(.{
                .group_id = runtime_status.group_id,
                .node_id = store.node_id,
            }) orelse continue;
            if (placement.ambiguous or
                (placement.store_id != 0 and
                    placement.store_id != store.store_id))
            {
                continue;
            }
            if (runtime_status.doc_count == 0 and !runtime_status.disk_bytes_known and !runtimeDocIdentityHasFacts(runtime_status.doc_identity)) continue;
            const entry = try indexes.getOrPut(alloc, runtime_status.group_id);
            if (!entry.found_existing) {
                entry.value_ptr.* = states.items.len;
                try states.append(alloc, .{ .group_id = runtime_status.group_id });
            }
            var state = &states.items[entry.value_ptr.*];
            const updated_at_millis = @divTrunc(runtime_status.updated_at_ns, std.time.ns_per_ms);
            const candidate: GroupStatusMergeCandidate = .{
                .store_id = store.store_id,
                .report = .{
                    .group_id = runtime_status.group_id,
                    .doc_count = runtime_status.doc_count,
                    .disk_bytes = runtime_status.disk_bytes,
                    .disk_bytes_known = runtime_status.disk_bytes_known,
                    .empty = runtime_status.doc_count == 0 and runtime_status.disk_bytes == 0,
                    .created_at_millis = runtime_status.created_at_millis,
                    .updated_at_millis = updated_at_millis,
                },
            };
            if (state.latest == null or moreCompleteGroupStatus(candidate.report, state.latest.?.report)) {
                state.latest = candidate;
            }
            mergeRuntimeDocIdentity(state, runtime_status.doc_identity);
        }
    }

    const merged = try alloc.alloc(metadata_reconciler.MergedGroupStatus, states.items.len);
    errdefer freeMergedGroupStatuses(alloc, merged);
    for (states.items, 0..) |state, i| {
        const latest = state.latest orelse unreachable;
        const base = latest.report;
        const authoritative_leader = state.leader_evidence.resolve();
        const voter_set = state.voter_set_evidence.resolve(
            if (authoritative_leader) |candidate| candidate.report else null,
        );
        merged[i] = .{
            .group_id = base.group_id,
            .doc_count = base.doc_count,
            .disk_bytes = base.disk_bytes,
            .disk_bytes_known = base.disk_bytes_known,
            .empty = base.empty,
            // Runtime telemetry may win the size/freshness comparison with
            // no creation time. Prefer the placement-fenced group evidence.
            .created_at_millis = if (state.creation.first_seen_millis != 0)
                state.creation.first_seen_millis
            else
                base.created_at_millis,
            .updated_at_millis = base.updated_at_millis,
            .leader_known = false,
            .leader_store_id = 0,
            .voter_count_known = voter_set.voter_count_known,
            .voter_count = voter_set.voter_count,
            .voter_set_known = voter_set.voter_set_known,
            .voter_set_fingerprint = voter_set.voter_set_fingerprint,
            .healthy_voter_reports = state.healthy_voter_reports,
            .joint_consensus = state.joint_consensus,
            .readiness_from_leader = false,
            .transition_pending = state.transition_pending,
            .replay_required = state.replay_required,
            .replay_caught_up = state.replay_caught_up,
            .cutover_ready = state.cutover_ready,
            .reads_ready_after_cutover = state.reads_ready_after_cutover,
            .doc_identity_reassignment_active = state.doc_identity_reassignment_active,
            .doc_identity_lifecycle = metadata_reconciler.doc_identity_lifecycle_unknown,
            .doc_identity = state.doc_identity,
            .doc_identity_namespace_conflict = state.doc_identity_namespace_conflict,
        };
        if (authoritative_leader) |leader| {
            merged[i].leader_known = true;
            merged[i].leader_store_id = leader.store_id;
            merged[i].readiness_from_leader = true;
            if (voter_set.from_leader) {
                merged[i].joint_consensus = leader.report.joint_consensus;
            }
            merged[i].transition_pending = leader.report.transition_pending;
            merged[i].replay_required = leader.report.replay_required;
            merged[i].replay_caught_up = leader.report.replay_caught_up;
            merged[i].cutover_ready = leader.report.cutover_ready;
            merged[i].reads_ready_after_cutover = leader.report.reads_ready_after_cutover;
        }
    }
    for (ranges) |*range| {
        const index = indexes.get(range.group_id) orelse continue;
        markDocIdentityRebuildRequiredOnNamespaceMismatch(&merged[index], range.*);
    }
    overlayTransitionObservationReadiness(merged, split_transitions, merge_transitions, split_observations, merge_observations);
    var restores = try RestoreReadiness.init(alloc, tables, ranges);
    defer restores.deinit();
    try restores.indexProgress(restore_progresses);
    restores.observePlacements(placement_intents);
    var active = restores.active.keyIterator();
    while (active.next()) |group_id| {
        const index = indexes.get(group_id.*) orelse continue;
        merged[index].restore_pending = !restores.complete(group_id.*);
    }
    refreshDocIdentityLifecycles(merged);
    return merged;
}

pub fn freeMergedGroupStatuses(alloc: std.mem.Allocator, statuses: []metadata_reconciler.MergedGroupStatus) void {
    alloc.free(statuses);
}

fn mergeRuntimeDocIdentity(
    state: *GroupStatusMergeState,
    incoming: metadata_table_manager.RuntimeDocIdentityStatusReport,
) void {
    if (!runtimeDocIdentityHasFacts(incoming)) return;
    if (!runtimeDocIdentityHasFacts(state.doc_identity)) {
        state.doc_identity = incoming;
        return;
    }
    if (runtimeDocIdentityHasOrdinalRows(state.doc_identity) and runtimeDocIdentityHasOrdinalRows(incoming) and
        !runtimeDocIdentitySameNamespace(state.doc_identity, incoming))
    {
        state.doc_identity_namespace_conflict = true;
    }
    state.doc_identity.rebuild_required = state.doc_identity.rebuild_required or incoming.rebuild_required;
    state.doc_identity.ordinal_capacity_exhausted = state.doc_identity.ordinal_capacity_exhausted or incoming.ordinal_capacity_exhausted;
    state.doc_identity.complete = state.doc_identity.complete and incoming.complete;
    state.doc_identity.allocated_ordinals = @max(state.doc_identity.allocated_ordinals, incoming.allocated_ordinals);
    state.doc_identity.state_rows = @max(state.doc_identity.state_rows, incoming.state_rows);
    state.doc_identity.live_ordinals = @max(state.doc_identity.live_ordinals, incoming.live_ordinals);
    state.doc_identity.tombstone_ordinals = @max(state.doc_identity.tombstone_ordinals, incoming.tombstone_ordinals);
    state.doc_identity.primary_docs_missing_ordinals = @max(state.doc_identity.primary_docs_missing_ordinals, incoming.primary_docs_missing_ordinals);
    state.doc_identity.primary_docs_missing_identity_state = @max(state.doc_identity.primary_docs_missing_identity_state, incoming.primary_docs_missing_identity_state);
    state.doc_identity.primary_docs_with_tombstone_ordinals = @max(state.doc_identity.primary_docs_with_tombstone_ordinals, incoming.primary_docs_with_tombstone_ordinals);
}

fn runtimeDocIdentityHasFacts(stats: metadata_table_manager.RuntimeDocIdentityStatusReport) bool {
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

fn runtimeDocIdentityHasOrdinalRows(stats: metadata_table_manager.RuntimeDocIdentityStatusReport) bool {
    return stats.next_ordinal != 1 or
        stats.allocated_ordinals != 0 or
        stats.state_rows != 0 or
        stats.live_ordinals != 0 or
        stats.tombstone_ordinals != 0;
}

fn runtimeDocIdentityHasNamespace(stats: metadata_table_manager.RuntimeDocIdentityStatusReport) bool {
    return stats.namespace_table_id != 0 or
        stats.namespace_shard_id != 0 or
        stats.namespace_range_id != 0;
}

fn runtimeDocIdentitySameNamespace(
    left: metadata_table_manager.RuntimeDocIdentityStatusReport,
    right: metadata_table_manager.RuntimeDocIdentityStatusReport,
) bool {
    return left.namespace_table_id == right.namespace_table_id and
        left.namespace_shard_id == right.namespace_shard_id and
        left.namespace_range_id == right.namespace_range_id;
}

fn markDocIdentityRebuildRequiredOnNamespaceMismatch(
    status: *metadata_reconciler.MergedGroupStatus,
    range: metadata_table_manager.RangeRecord,
) void {
    if (!runtimeDocIdentityHasNamespace(status.doc_identity)) return;
    if (status.doc_identity.namespace_table_id == range.table_id and
        status.doc_identity.namespace_shard_id == metadata_table_manager.rangeDocIdentityShardId(range) and
        status.doc_identity.namespace_range_id == metadata_table_manager.rangeDocIdentityRangeId(range)) return;
    status.doc_identity.rebuild_required = true;
}

fn refreshDocIdentityLifecycles(merged: []metadata_reconciler.MergedGroupStatus) void {
    for (merged) |*status| metadata_reconciler.refreshDocIdentityLifecycle(status);
}

fn moreCompleteGroupStatus(candidate: metadata_table_manager.GroupStatusReport, current: metadata_table_manager.GroupStatusReport) bool {
    if (candidate.doc_count != current.doc_count) return candidate.doc_count > current.doc_count;
    if (candidate.disk_bytes_known != current.disk_bytes_known) return candidate.disk_bytes_known;
    if (candidate.disk_bytes != current.disk_bytes) return candidate.disk_bytes > current.disk_bytes;
    return candidate.updated_at_millis >= current.updated_at_millis;
}

fn overlayTransitionObservationReadiness(
    merged: []metadata_reconciler.MergedGroupStatus,
    split_transitions: []const transition_state.SplitTransitionRecord,
    merge_transitions: []const transition_state.MergeTransitionRecord,
    split_observations: []const metadata_reconciler.SplitRuntimeObservation,
    merge_observations: []const metadata_reconciler.MergeRuntimeObservation,
) void {
    for (split_transitions) |record| {
        const observation = findSplitObservation(split_observations, record.transition_id) orelse continue;
        if (observation.observation.source_local_leader) {
            if (findMergedGroupStatus(merged, record.source_group_id)) |status| {
                applySplitObservationReadiness(status, observation.observation);
            }
        }
        if (observation.observation.destination_local_leader) {
            if (findMergedGroupStatus(merged, record.destination_group_id)) |status| {
                applySplitObservationReadiness(status, observation.observation);
            }
        }
    }

    for (merge_transitions) |record| {
        const observation = findMergeObservation(merge_observations, record.transition_id) orelse continue;
        if (observation.observation.donor_local_leader) {
            if (findMergedGroupStatus(merged, record.donor_group_id)) |status| {
                applyMergeObservationReadiness(status, observation.observation.donor);
            }
        }
        if (observation.observation.receiver_local_leader) {
            if (findMergedGroupStatus(merged, record.receiver_group_id)) |status| {
                applyMergeObservationReadiness(status, observation.observation.receiver);
            }
        }
    }
}

fn findMergedGroupStatus(
    merged: []metadata_reconciler.MergedGroupStatus,
    group_id: u64,
) ?*metadata_reconciler.MergedGroupStatus {
    for (merged) |*status| {
        if (status.group_id == group_id) return status;
    }
    return null;
}

fn findSplitObservation(
    observations: []const metadata_reconciler.SplitRuntimeObservation,
    transition_id: u64,
) ?metadata_reconciler.SplitRuntimeObservation {
    for (observations) |observation| {
        if (observation.transition_id == transition_id) return observation;
    }
    return null;
}

fn findMergeObservation(
    observations: []const metadata_reconciler.MergeRuntimeObservation,
    transition_id: u64,
) ?metadata_reconciler.MergeRuntimeObservation {
    for (observations) |observation| {
        if (observation.transition_id == transition_id) return observation;
    }
    return null;
}

fn applySplitObservationReadiness(
    status: *metadata_reconciler.MergedGroupStatus,
    observation: transition_state.SplitObservation,
) void {
    status.readiness_from_leader = true;
    status.transition_pending = observation.status.phase != .finalized and observation.status.phase != .rolled_back;
    status.replay_required = observation.status.replay_required;
    status.replay_caught_up = observation.status.replay_caught_up;
    status.cutover_ready = observation.status.cutover_ready;
    status.reads_ready_after_cutover = observation.status.destination_ready_for_reads;
}

fn applyMergeObservationReadiness(
    status: *metadata_reconciler.MergedGroupStatus,
    observation: data.MergeTransitionStatus,
) void {
    status.readiness_from_leader = true;
    status.transition_pending = observation.phase != .finalized and observation.phase != .rolled_back;
    status.replay_required = observation.replay_required;
    status.replay_caught_up = observation.replay_caught_up;
    status.cutover_ready = observation.cutover_ready;
    status.reads_ready_after_cutover = observation.receiver_ready_for_reads;
    status.doc_identity_reassignment_active = status.doc_identity_reassignment_active or observation.allow_doc_identity_reassignment;
}

fn cloneSplitRecord(alloc: std.mem.Allocator, record: transition_state.SplitTransitionRecord) !transition_state.SplitTransitionRecord {
    return try metadata_table_manager.cloneSplitTransitionRecord(alloc, record);
}

fn cloneMergeRecord(alloc: std.mem.Allocator, record: transition_state.MergeTransitionRecord) !transition_state.MergeTransitionRecord {
    return try metadata_table_manager.cloneMergeTransitionRecord(alloc, record);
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

test "metadata state captures committed transitions and observations" {
    const FakeService = struct {
        merge_observation_calls: usize = 0,
        pub fn listProjectedTables(_: *@This(), alloc: std.mem.Allocator) ![]metadata_table_manager.TableRecord {
            const out = try alloc.alloc(metadata_table_manager.TableRecord, 1);
            out[0] = .{
                .table_id = 7,
                .name = try alloc.dupe(u8, "docs"),
                .placement_role = try alloc.dupe(u8, "data"),
            };
            return out;
        }

        pub fn freeProjectedTables(_: *@This(), alloc: std.mem.Allocator, records: []metadata_table_manager.TableRecord) void {
            for (records) |record| {
                alloc.free(record.name);
                alloc.free(record.placement_role);
            }
            alloc.free(records);
        }

        pub fn listProjectedRanges(_: *@This(), alloc: std.mem.Allocator) ![]metadata_table_manager.RangeRecord {
            const out = try alloc.alloc(metadata_table_manager.RangeRecord, 1);
            out[0] = .{ .group_id = 71, .table_id = 7, .start_key = try alloc.dupe(u8, "doc:a"), .end_key = try alloc.dupe(u8, "doc:z") };
            return out;
        }

        pub fn freeProjectedRanges(_: *@This(), alloc: std.mem.Allocator, records: []metadata_table_manager.RangeRecord) void {
            for (records) |record| {
                alloc.free(record.start_key);
                if (record.end_key) |end| alloc.free(end);
            }
            alloc.free(records);
        }

        pub fn listProjectedPlacementIntents(_: *@This(), alloc: std.mem.Allocator) ![]raft_reconciler.PlacementIntent {
            const intents = try alloc.alloc(raft_reconciler.PlacementIntent, 1);
            errdefer alloc.free(intents);
            intents[0] = try raft_reconciler.cloneIntentOwned(alloc, .{
                .record = .{ .group_id = 71, .replica_id = 1, .local_node_id = 1 },
                .peer_node_ids = &.{ 1, 2 },
                .learner_node_ids = &.{3},
            });
            return intents;
        }

        pub fn freeProjectedPlacementIntents(_: *@This(), alloc: std.mem.Allocator, intents: []raft_reconciler.PlacementIntent) void {
            for (intents) |intent| raft_reconciler.freeIntentOwned(alloc, intent);
            alloc.free(intents);
        }

        pub fn listProjectedSplitTransitions(_: *@This(), alloc: std.mem.Allocator) ![]transition_state.SplitTransitionRecord {
            const out = try alloc.alloc(transition_state.SplitTransitionRecord, 1);
            errdefer alloc.free(out);
            out[0] = try metadata_table_manager.cloneSplitTransitionRecord(alloc, .{
                .transition_id = 1,
                .attempt_epoch = 1,
                .source_group_id = 11,
                .destination_group_id = 12,
                .phase = .prepare,
                .split_key = "doc:m",
                .table_contract = .{
                    .table_id = 7,
                    .table_name = "docs",
                    .indexes_json = "{}",
                    .source_identity = .{ .shard_id = 71, .range_id = 71 },
                    .target_identity = .{ .shard_id = 71, .range_id = 71 },
                },
            });
            return out;
        }

        pub fn freeProjectedSplitTransitions(_: *@This(), alloc: std.mem.Allocator, records: []transition_state.SplitTransitionRecord) void {
            for (records) |record| metadata_table_manager.freeSplitTransitionRecord(alloc, record);
            alloc.free(records);
        }

        pub fn listProjectedMergeTransitions(_: *@This(), alloc: std.mem.Allocator) ![]transition_state.MergeTransitionRecord {
            const out = try alloc.alloc(transition_state.MergeTransitionRecord, 1);
            errdefer alloc.free(out);
            out[0] = try metadata_table_manager.cloneMergeTransitionRecord(alloc, .{
                .transition_id = 2,
                .donor_group_id = 12,
                .receiver_group_id = 11,
                .phase = .prepare,
                .table_contract = .{
                    .table_id = 7,
                    .table_name = "docs",
                    .indexes_json = "{}",
                    .source_identity = .{ .shard_id = 71, .range_id = 71 },
                    .target_identity = .{ .shard_id = 71, .range_id = 71 },
                },
            });
            return out;
        }

        pub fn freeProjectedMergeTransitions(_: *@This(), alloc: std.mem.Allocator, records: []transition_state.MergeTransitionRecord) void {
            for (records) |record| metadata_table_manager.freeMergeTransitionRecord(alloc, record);
            alloc.free(records);
        }

        pub fn observeSplitTransition(_: *@This(), transition_id: u64) !?transition_state.SplitObservation {
            _ = transition_id;
            return .{
                .status = .{
                    .phase = .prepare,
                    .source_split_phase = .prepare,
                    .bootstrapped = false,
                    .replay_required = false,
                    .replay_caught_up = false,
                    .cutover_ready = false,
                    .destination_ready_for_reads = false,
                    .source_delta_sequence = 0,
                    .dest_delta_sequence = 0,
                },
            };
        }

        pub fn observeMergeTransition(self: *@This(), transition_id: u64) !?transition_state.MergeObservation {
            self.merge_observation_calls += 1;
            return defaultMergeObservation(.{
                .transition_id = transition_id,
                .donor_group_id = 12,
                .receiver_group_id = 11,
                .phase = .prepare,
            });
        }
    };

    var state = MetadataState.init(std.testing.allocator);
    defer state.deinit();
    var fake = FakeService{};
    try state.syncProjected(&fake);
    var current = try state.captureCurrent(&fake);
    defer current.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 1), current.current.placement_intents.len);
    try std.testing.expectEqualSlices(u64, &.{3}, current.current.placement_intents[0].learner_node_ids);
    try std.testing.expectEqual(@as(usize, 1), current.current.split_transitions.len);
    try std.testing.expectEqual(@as(usize, 1), current.current.merge_transitions.len);
    try std.testing.expectEqual(@as(usize, 1), current.current.split_observations.len);
    try std.testing.expectEqual(@as(usize, 1), current.current.merge_observations.len);
    const tables = try state.projectedTableManager().listTables(std.testing.allocator);
    defer state.projectedTableManager().freeTables(std.testing.allocator, tables);
    const ranges = try state.projectedTableManager().listRanges(std.testing.allocator);
    defer state.projectedTableManager().freeRanges(std.testing.allocator, ranges);
    try std.testing.expectEqual(@as(usize, 1), tables.len);
    try std.testing.expectEqual(@as(usize, 1), ranges.len);
    try std.testing.expectEqual(@as(usize, 1), fake.merge_observation_calls);
    state.committed_merges.items[0].online = .{ .scope = .{
        .fence = .{ .transition_id = 2, .attempt = 1, .admission_epoch = 1, .owner_group_id = 12, .peer_group_id = 11, .role = .merge_source, .namespace = .{ .table_id = 7, .shard_id = 12, .range_id = 12 }, .catalog_digest = @splat(1) },
        .receiver_namespace = .{ .table_id = 7, .shard_id = 11, .range_id = 11 },
        .consumer_epoch = 1,
        .copy_attempt = .{ .donor_term = 1, .sequence = 1 },
    } };
    var online_current = try state.captureCurrent(&fake);
    defer online_current.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 1), fake.merge_observation_calls);
    const online_observations = try @import("api.zig").captureMergeObservations(std.testing.allocator, &fake, state.committed_merges.items);
    defer std.testing.allocator.free(online_observations);
    try std.testing.expectEqual(@as(usize, 0), online_observations.len);
    try std.testing.expectEqual(@as(usize, 1), fake.merge_observation_calls);
}

test "metadata state seeds active projected transitions after authority handoff" {
    var state = MetadataState.init(std.testing.allocator);
    defer state.deinit();

    try state.projected.upsertTable(.{ .table_id = 7, .name = "docs" });
    try state.projected.upsertRange(.{
        .group_id = 71,
        .table_id = 7,
        .start_key = "doc:a",
        .end_key = "doc:z",
        .split_attempt_epoch = 4,
    });
    try state.committed_splits.append(std.testing.allocator, try cloneSplitRecord(std.testing.allocator, .{
        .transition_id = 7001,
        .attempt_epoch = 4,
        .source_group_id = 71,
        .destination_group_id = 72,
        .phase = .replay_deltas,
        .split_key = "doc:m",
        .source_range_end = "doc:z",
        .table_contract = .{
            .table_id = 7,
            .table_name = "docs",
            .indexes_json = "{}",
            .source_identity = .{ .shard_id = 71, .range_id = 71 },
            .target_identity = .{ .shard_id = 71, .range_id = 71 },
        },
    }));

    try state.seedDesiredFromProjected();
    const splits = try state.desired.listDesiredSplitTransitions(std.testing.allocator);
    defer state.desired.freeSplitTransitions(std.testing.allocator, splits);
    try std.testing.expectEqual(@as(usize, 1), splits.len);
    try std.testing.expectEqual(@as(u64, 7001), splits[0].transition_id);
    try std.testing.expectEqual(@as(u64, 4), splits[0].attempt_epoch);
    try std.testing.expectEqualStrings("doc:m", splits[0].split_key.?);
}

test "metadata state folds finalized split before projected topology catches up" {
    var state = MetadataState.init(std.testing.allocator);
    defer state.deinit();

    try state.projected.upsertTable(.{ .table_id = 7, .name = "docs" });
    try state.projected.upsertRange(.{
        .group_id = 71,
        .table_id = 7,
        .start_key = "doc:a",
        .end_key = "doc:z",
        .split_attempt_epoch = 4,
    });
    try state.committed_splits.append(std.testing.allocator, try cloneSplitRecord(std.testing.allocator, .{
        .transition_id = 7001,
        .attempt_epoch = 4,
        .source_group_id = 71,
        .destination_group_id = 72,
        .phase = .finalized,
        .split_key = "doc:m",
        .source_range_end = "doc:z",
        .table_contract = .{
            .table_id = 7,
            .table_name = "docs",
            .indexes_json = "{}",
            .source_identity = .{ .shard_id = 71, .range_id = 71 },
            .target_identity = .{ .shard_id = 71, .range_id = 71 },
        },
    }));

    try state.seedDesiredFromProjected();
    const ranges = try state.desired.listRanges(std.testing.allocator);
    defer state.desired.freeRanges(std.testing.allocator, ranges);
    try std.testing.expectEqual(@as(usize, 2), ranges.len);
    const splits = try state.desired.listDesiredSplitTransitions(std.testing.allocator);
    defer state.desired.freeSplitTransitions(std.testing.allocator, splits);
    try std.testing.expectEqual(@as(usize, 0), splits.len);
}

test "metadata state leaves terminal rows for cleanup after DROP on authority handoff" {
    const alloc = std.testing.allocator;
    var state = MetadataState.init(alloc);
    defer state.deinit();
    const contract: transition_state.TransitionTableContract = .{
        .table_id = 7,
        .table_name = "docs",
        .indexes_json = "{}",
        .source_identity = .{ .shard_id = 71, .range_id = 71 },
        .target_identity = .{ .shard_id = 71, .range_id = 71 },
    };
    try state.committed_splits.append(alloc, try cloneSplitRecord(alloc, .{
        .transition_id = 7001,
        .attempt_epoch = 1,
        .source_group_id = 71,
        .destination_group_id = 72,
        .phase = .finalized,
        .split_key = "doc:m",
        .table_contract = contract,
    }));
    try state.committed_merges.append(alloc, try cloneMergeRecord(alloc, .{
        .transition_id = 7002,
        .donor_group_id = 72,
        .receiver_group_id = 71,
        .phase = .finalized,
        .table_contract = contract,
    }));

    try state.seedDesiredFromProjected();
    try std.testing.expectEqual(0, state.desired.tables.count());
    try std.testing.expectEqual(0, state.desired.ranges.count());
    var reconciler = metadata_reconciler.Reconciler.init(alloc);
    defer reconciler.deinit();
    var plan = try reconciler.computePlan(&state.desired, &.{}, &.{}, .{
        .split_transitions = state.committed_splits.items,
        .merge_transitions = state.committed_merges.items,
    });
    defer plan.deinit(alloc);
    try std.testing.expectEqualSlices(u64, &.{7001}, plan.split_removals);
    try std.testing.expectEqualSlices(u64, &.{7002}, plan.merge_removals);
    try std.testing.expectEqual(0, plan.range_upserts.len);

    state.committed_merges.items[0].table_contract.table_id = 0;
    try std.testing.expectError(error.InvalidTransitionTableContract, state.seedDesiredFromProjected());
    state.committed_merges.items[0].table_contract.table_id = 7;
    try state.projected.upsertTable(.{ .table_id = 8, .name = "events" });
    try state.projected.upsertRange(.{ .group_id = 71, .table_id = 8, .start_key = "" });
    try std.testing.expectError(error.TransitionTableContractViolated, state.seedDesiredFromProjected());

    // A split followed by a merge can leave only the older split marker.
    // Exercise both donor directions and a missing half of the live cover.
    state.projected.clearTopology();
    try state.projected.upsertTable(.{
        .table_id = 7,
        .name = "docs",
        .requires_statement_timeline = true,
        .statement_timeline = .{ .lineage = @splat(4), .activation_epoch = 3 },
    });
    for ([_]bool{ false, true }) |left| {
        const merge = &state.committed_merges.items[0];
        merge.donor_group_id = if (left) 71 else 72;
        merge.receiver_group_id = if (left) 72 else 71;
        var range = metadata_table_manager.RangeRecord{
            .group_id = merge.receiver_group_id,
            .table_id = 7,
            .start_key = "",
            .doc_identity_shard_id = 71,
            .doc_identity_range_id = 71,
            .end_key = "doc:m",
        };
        try state.projected.upsertRange(range);
        try std.testing.expectError(error.TransitionTopologyConflict, state.seedDesiredFromProjected());
        range.end_key = null;
        try state.projected.upsertRange(range);
        try state.seedDesiredFromProjected();
        try std.testing.expectEqual(@as(usize, 1), state.desired.ranges.count());
        try std.testing.expect(state.desired.ranges.contains(merge.receiver_group_id));
        const saved = state.committed_merges.pop().?;
        defer state.committed_merges.appendAssumeCapacity(saved);
        try state.seedDesiredFromProjected();
        try std.testing.expect(!state.desired.ranges.contains(saved.donor_group_id));
        try std.testing.expect(state.projected.removeRange(saved.receiver_group_id));
    }
}

test "metadata state skips orphan projected ranges during projected sync" {
    const FakeService = struct {
        pub fn listProjectedTables(_: *@This(), alloc: std.mem.Allocator) ![]metadata_table_manager.TableRecord {
            const out = try alloc.alloc(metadata_table_manager.TableRecord, 1);
            out[0] = .{
                .table_id = 7,
                .name = try alloc.dupe(u8, "docs"),
                .placement_role = try alloc.dupe(u8, "data"),
            };
            return out;
        }

        pub fn freeProjectedTables(_: *@This(), alloc: std.mem.Allocator, records: []metadata_table_manager.TableRecord) void {
            for (records) |record| {
                alloc.free(record.name);
                alloc.free(record.placement_role);
            }
            alloc.free(records);
        }

        pub fn listProjectedRanges(_: *@This(), alloc: std.mem.Allocator) ![]metadata_table_manager.RangeRecord {
            const out = try alloc.alloc(metadata_table_manager.RangeRecord, 2);
            out[0] = .{ .group_id = 71, .table_id = 7, .start_key = try alloc.dupe(u8, "doc:a"), .end_key = try alloc.dupe(u8, "doc:z") };
            out[1] = .{ .group_id = 99, .table_id = 99, .start_key = try alloc.dupe(u8, "ghost:a"), .end_key = try alloc.dupe(u8, "ghost:z") };
            return out;
        }

        pub fn freeProjectedRanges(_: *@This(), alloc: std.mem.Allocator, records: []metadata_table_manager.RangeRecord) void {
            for (records) |record| {
                alloc.free(record.start_key);
                if (record.end_key) |end| alloc.free(end);
            }
            alloc.free(records);
        }

        pub fn listProjectedPlacementIntents(_: *@This(), alloc: std.mem.Allocator) ![]raft_reconciler.PlacementIntent {
            return try alloc.alloc(raft_reconciler.PlacementIntent, 0);
        }

        pub fn freeProjectedPlacementIntents(_: *@This(), alloc: std.mem.Allocator, intents: []raft_reconciler.PlacementIntent) void {
            alloc.free(intents);
        }

        pub fn listProjectedSplitTransitions(_: *@This(), alloc: std.mem.Allocator) ![]transition_state.SplitTransitionRecord {
            return try alloc.alloc(transition_state.SplitTransitionRecord, 0);
        }

        pub fn freeProjectedSplitTransitions(_: *@This(), alloc: std.mem.Allocator, records: []transition_state.SplitTransitionRecord) void {
            alloc.free(records);
        }

        pub fn listProjectedMergeTransitions(_: *@This(), alloc: std.mem.Allocator) ![]transition_state.MergeTransitionRecord {
            return try alloc.alloc(transition_state.MergeTransitionRecord, 0);
        }

        pub fn freeProjectedMergeTransitions(_: *@This(), alloc: std.mem.Allocator, records: []transition_state.MergeTransitionRecord) void {
            alloc.free(records);
        }
    };

    var state = MetadataState.init(std.testing.allocator);
    defer state.deinit();
    var fake = FakeService{};

    try state.syncProjected(&fake);

    const tables = try state.projectedTableManager().listTables(std.testing.allocator);
    defer state.projectedTableManager().freeTables(std.testing.allocator, tables);
    const ranges = try state.projectedTableManager().listRanges(std.testing.allocator);
    defer state.projectedTableManager().freeRanges(std.testing.allocator, ranges);

    try std.testing.expectEqual(@as(usize, 1), tables.len);
    try std.testing.expectEqual(@as(usize, 1), ranges.len);
    try std.testing.expectEqual(@as(u64, 7), ranges[0].table_id);
    try std.testing.expectEqual(@as(u64, 71), ranges[0].group_id);
}

fn expectOwnedPlacementCandidates(a: std.mem.Allocator) !void {
    var rack = "rack-3".*;
    const stores = [_]metadata_table_manager.StoreRecord{
        .{ .store_id = 1, .node_id = 1, .role = "data", .failure_domain = "rack-1", .health_class = "degraded", .live = true },
        .{ .store_id = 2, .node_id = 1, .role = "cold", .failure_domain = "rack-2", .health_class = "healthy", .live = true, .lease_pressure = 1 },
        .{ .store_id = 3, .node_id = 1, .role = "hot", .failure_domain = &rack, .health_class = "healthy", .live = true },
        .{ .store_id = 4, .node_id = 2, .role = "data", .failure_domain = "rack-4", .health_class = "healthy", .live = true },
    };
    const candidates = try deriveStoreCandidateInfo(a, &.{}, &stores);
    defer {
        for (candidates) |candidate| {
            a.free(candidate.role);
            a.free(candidate.failure_domain);
        }
        a.free(candidates);
    }
    rack[5] = 'x';
    try std.testing.expectEqual(2, candidates.len);
    try std.testing.expectEqual(3, candidates[0].store_id);
    try std.testing.expectEqualStrings("hot", candidates[0].role);
    try std.testing.expectEqualStrings("rack-3", candidates[0].failure_domain);
}

test "metadata state owns winning store candidates across allocation failures" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, expectOwnedPlacementCandidates, .{});
}

test "metadata state prefers healthy stores before degraded stores" {
    const stores = [_]metadata_table_manager.StoreRecord{
        .{ .store_id = 1, .node_id = 1, .role = "data", .health_class = "degraded", .live = true, .capacity_bytes = 1024, .available_bytes = 900 },
        .{ .store_id = 2, .node_id = 2, .role = "data", .health_class = "healthy", .live = true, .capacity_bytes = 1024, .available_bytes = 700 },
        .{ .store_id = 3, .node_id = 3, .role = "data", .health_class = "healthy", .live = true, .capacity_bytes = 1024, .available_bytes = 650 },
        .{ .store_id = 4, .node_id = 4, .role = "data", .health_class = "draining", .live = true, .capacity_bytes = 1024, .available_bytes = 999 },
    };

    const candidates = try deriveStoreCandidateInfo(std.testing.allocator, &.{}, &stores);
    defer {
        for (candidates) |candidate| {
            std.testing.allocator.free(candidate.role);
            std.testing.allocator.free(candidate.failure_domain);
        }
        std.testing.allocator.free(candidates);
    }

    try std.testing.expectEqual(@as(usize, 3), candidates.len);
    try std.testing.expectEqual(@as(u64, 2), candidates[0].node_id);
    try std.testing.expectEqual(@as(u64, 3), candidates[1].node_id);
    try std.testing.expectEqual(@as(u64, 1), candidates[2].node_id);
    try std.testing.expect(candidates[0].retain_current);
    try std.testing.expect(candidates[2].retain_current);
}

test "metadata state prefers lower pressure healthy stores before higher capacity ones" {
    const stores = [_]metadata_table_manager.StoreRecord{
        .{ .store_id = 1, .node_id = 1, .role = "data", .health_class = "healthy", .live = true, .capacity_bytes = 1024, .available_bytes = 950, .lease_pressure = 95, .read_load = 200, .write_load = 120 },
        .{ .store_id = 2, .node_id = 2, .role = "data", .health_class = "healthy", .live = true, .capacity_bytes = 1024, .available_bytes = 800, .lease_pressure = 10, .read_load = 20, .write_load = 12 },
        .{ .store_id = 3, .node_id = 3, .role = "data", .health_class = "healthy", .live = true, .capacity_bytes = 1024, .available_bytes = 780, .lease_pressure = 12, .read_load = 24, .write_load = 15 },
    };

    const candidates = try deriveStoreCandidateInfo(std.testing.allocator, &.{}, &stores);
    defer {
        for (candidates) |candidate| {
            std.testing.allocator.free(candidate.role);
            std.testing.allocator.free(candidate.failure_domain);
        }
        std.testing.allocator.free(candidates);
    }

    try std.testing.expectEqual(@as(usize, 3), candidates.len);
    try std.testing.expectEqual(@as(u64, 2), candidates[0].node_id);
    try std.testing.expectEqual(@as(u64, 3), candidates[1].node_id);
    try std.testing.expectEqual(@as(u64, 1), candidates[2].node_id);
}

test "metadata state excludes stores on draining nodes" {
    const nodes = [_]metadata_table_manager.NodeRecord{
        .{ .node_id = 1, .role = "data", .lifecycle = metadata_table_manager.node_lifecycle_active },
        .{ .node_id = 2, .role = "data", .lifecycle = metadata_table_manager.node_lifecycle_draining },
    };
    const stores = [_]metadata_table_manager.StoreRecord{
        .{ .store_id = 1, .node_id = 1, .role = "data", .health_class = "healthy", .live = true },
        .{ .store_id = 2, .node_id = 2, .role = "data", .health_class = "healthy", .live = true },
    };

    const candidates = try deriveStoreCandidateInfo(std.testing.allocator, &nodes, &stores);
    defer {
        for (candidates) |candidate| {
            std.testing.allocator.free(candidate.role);
            std.testing.allocator.free(candidate.failure_domain);
        }
        std.testing.allocator.free(candidates);
    }

    try std.testing.expectEqual(@as(usize, 1), candidates.len);
    try std.testing.expectEqual(@as(u64, 1), candidates[0].node_id);
}

test "metadata state merges healthy group status and prefers leader readiness" {
    const stores = [_]metadata_table_manager.StoreRecord{
        .{
            .store_id = 11,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]metadata_table_manager.GroupStatusReport{
                .{
                    .group_id = 7001,
                    .doc_count = 30,
                    .disk_bytes = 300,
                    .empty = false,
                    .updated_at_millis = 100,
                    .local_leader = true,
                    .transition_pending = true,
                    .replay_required = true,
                    .replay_caught_up = true,
                    .cutover_ready = true,
                    .reads_ready_after_cutover = true,
                },
            })[0..]),
        },
        .{
            .store_id = 12,
            .node_id = 2,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]metadata_table_manager.GroupStatusReport{
                .{
                    .group_id = 7001,
                    .doc_count = 31,
                    .disk_bytes = 333,
                    .empty = false,
                    .updated_at_millis = 200,
                    .local_leader = false,
                    .transition_pending = false,
                    .replay_required = false,
                    .replay_caught_up = false,
                    .cutover_ready = false,
                    .reads_ready_after_cutover = false,
                },
            })[0..]),
        },
    };

    const merged = try mergeHealthyGroupStatuses(std.testing.allocator, &.{}, &.{}, &.{}, &.{}, &stores, &.{}, &.{}, &.{}, &.{});
    defer freeMergedGroupStatuses(std.testing.allocator, merged);

    try std.testing.expectEqual(@as(usize, 1), merged.len);
    try std.testing.expectEqual(@as(u64, 7001), merged[0].group_id);
    try std.testing.expectEqual(@as(u64, 31), merged[0].doc_count);
    try std.testing.expectEqual(@as(u64, 333), merged[0].disk_bytes);
    try std.testing.expectEqual(@as(u64, 200), merged[0].updated_at_millis);
    try std.testing.expect(merged[0].leader_known);
    try std.testing.expectEqual(@as(u64, 11), merged[0].leader_store_id);
    try std.testing.expect(merged[0].readiness_from_leader);
    try std.testing.expect(merged[0].transition_pending);
    try std.testing.expect(merged[0].replay_required);
    try std.testing.expect(merged[0].replay_caught_up);
    try std.testing.expect(merged[0].cutover_ready);
    try std.testing.expect(merged[0].reads_ready_after_cutover);
}

test "metadata state counts each healthy voter store once" {
    const group_id = 7002;
    const voter_fingerprint = metadata_table_manager.voterSetFingerprint(
        &.{ 1, 2, 3 },
        null,
    );
    const placements = [_]raft_reconciler.PlacementIntent{
        .{
            .record = .{ .group_id = group_id, .replica_id = 1, .local_node_id = 1 },
            .store_id = 11,
            .peer_node_ids = &.{ 1, 2, 3 },
        },
        .{
            .record = .{ .group_id = group_id, .replica_id = 2, .local_node_id = 2 },
            .store_id = 12,
            .peer_node_ids = &.{ 1, 2, 3 },
        },
        .{
            .record = .{ .group_id = group_id, .replica_id = 3, .local_node_id = 3 },
            .store_id = 13,
            .peer_node_ids = &.{ 1, 2, 3 },
        },
    };
    const leader_report = metadata_table_manager.GroupStatusReport{
        .group_id = group_id,
        .local_leader = true,
        .local_voter = true,
        .voter_count = 3,
        .voter_set_known = true,
        .voter_set_fingerprint = voter_fingerprint,
        .raft_membership_index = 1,
    };
    const follower_report = metadata_table_manager.GroupStatusReport{
        .group_id = group_id,
        .local_voter = true,
        .voter_count = 3,
        .voter_set_known = true,
        .voter_set_fingerprint = voter_fingerprint,
        .raft_membership_index = 1,
    };
    const stores = [_]metadata_table_manager.StoreRecord{
        .{
            .store_id = 11,
            .node_id = 1,
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]metadata_table_manager.GroupStatusReport{
                leader_report,
            })[0..]),
        },
        .{
            .store_id = 12,
            .node_id = 2,
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]metadata_table_manager.GroupStatusReport{
                follower_report,
            })[0..]),
        },
        // A repeated snapshot for store 11 must not stand in for the missing
        // report from store 13, even when it is non-adjacent in the input.
        .{
            .store_id = 11,
            .node_id = 1,
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]metadata_table_manager.GroupStatusReport{
                leader_report,
            })[0..]),
        },
    };

    const merged = try mergeHealthyGroupStatuses(
        std.testing.allocator,
        &.{},
        &.{},
        &placements,
        &.{},
        &stores,
        &.{},
        &.{},
        &.{},
        &.{},
    );
    defer freeMergedGroupStatuses(std.testing.allocator, merged);

    try std.testing.expectEqual(@as(usize, 1), merged.len);
    try std.testing.expectEqual(@as(u16, 2), merged[0].healthy_voter_reports);
}

test "metadata state merges runtime document identity facts into group status" {
    const placements = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 7021, .replica_id = 1, .local_node_id = 1, .bootstrap_mode = .persisted }, .store_id = 11 },
    };
    const stores = [_]metadata_table_manager.StoreRecord{
        .{
            .store_id = 11,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .runtime_statuses = @constCast((&[_]metadata_table_manager.RuntimeGroupStatusReport{
                .{
                    .table_id = 70,
                    .table_name = "docs",
                    .group_id = 7021,
                    .doc_identity = .{
                        .namespace_table_id = 70,
                        .namespace_shard_id = 7021,
                        .namespace_range_id = 9001,
                        .next_ordinal = 12,
                        .allocated_ordinals = 11,
                        .live_ordinals = 10,
                        .tombstone_ordinals = 1,
                        .complete = true,
                    },
                },
            })[0..]),
        },
    };

    const merged = try mergeHealthyGroupStatuses(std.testing.allocator, &.{}, &.{}, &placements, &.{}, &stores, &.{}, &.{}, &.{}, &.{});
    defer freeMergedGroupStatuses(std.testing.allocator, merged);

    try std.testing.expectEqual(@as(usize, 1), merged.len);
    try std.testing.expectEqual(@as(u64, 7021), merged[0].group_id);
    try std.testing.expectEqual(@as(u64, 70), merged[0].doc_identity.namespace_table_id);
    try std.testing.expectEqual(@as(u64, 7021), merged[0].doc_identity.namespace_shard_id);
    try std.testing.expectEqual(@as(u64, 9001), merged[0].doc_identity.namespace_range_id);
    try std.testing.expectEqual(@as(u32, 12), merged[0].doc_identity.next_ordinal);
    try std.testing.expectEqual(@as(u64, 11), merged[0].doc_identity.allocated_ordinals);
    try std.testing.expect(!merged[0].doc_identity_namespace_conflict);
    try std.testing.expectEqualStrings(metadata_reconciler.doc_identity_lifecycle_ready, merged[0].doc_identity_lifecycle);
    try std.testing.expect(!merged[0].voter_count_known);
    try std.testing.expectEqual(@as(u16, 0), merged[0].healthy_voter_reports);
}

test "metadata state retains group age when fresher runtime measurements have no creation time" {
    const placements = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 7010, .replica_id = 1, .local_node_id = 1, .bootstrap_mode = .persisted }, .store_id = 11, .relocation_generation = 3 },
        .{ .record = .{ .group_id = 7010, .replica_id = 2, .local_node_id = 2, .bootstrap_mode = .persisted }, .store_id = 12 },
    };
    var first = [_]metadata_table_manager.GroupStatusReport{.{
        .group_id = 7010,
        .relocation_generation = 3,
        .created_at_millis = 100,
        .updated_at_millis = 300,
    }};
    var second = [_]metadata_table_manager.GroupStatusReport{.{
        .group_id = 7010,
        .created_at_millis = 150,
        .updated_at_millis = 300,
    }};
    var runtime = [_]metadata_table_manager.RuntimeGroupStatusReport{.{
        .table_id = 70,
        .table_name = "docs",
        .group_id = 7010,
        .doc_count = 4,
        .disk_bytes_known = true,
        .disk_bytes = 128,
        .updated_at_ns = 400 * std.time.ns_per_ms,
    }};
    const stores = [_]metadata_table_manager.StoreRecord{
        .{ .store_id = 11, .node_id = 1, .role = "data", .health_class = "healthy", .live = true, .group_statuses = &first },
        .{ .store_id = 12, .node_id = 2, .role = "data", .health_class = "healthy", .live = true, .group_statuses = &second, .runtime_statuses = &runtime },
    };
    const alloc = std.testing.allocator;
    for ([_]u64{ 3, 2 }, [_]u64{ 100, 150 }) |generation, expected| {
        first[0].relocation_generation = generation;
        const merged = try mergeHealthyGroupStatuses(alloc, &.{}, &.{}, &placements, &.{}, &stores, &.{}, &.{}, &.{}, &.{});
        defer freeMergedGroupStatuses(alloc, merged);
        try std.testing.expectEqual(1, merged.len);
        try std.testing.expectEqual(expected, merged[0].created_at_millis);
        try std.testing.expectEqual(400, merged[0].updated_at_millis);
        try std.testing.expectEqual(4, merged[0].doc_count);
        try std.testing.expectEqual(128, merged[0].disk_bytes);
    }
}

test "metadata state never promotes learner runtime telemetry to voter evidence" {
    const placements = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 7022, .replica_id = 1, .local_node_id = 1, .bootstrap_mode = .persisted }, .store_id = 11 },
        .{ .record = .{ .group_id = 7022, .replica_id = 2, .local_node_id = 2, .bootstrap_mode = .fetch_snapshot }, .store_id = 12 },
    };
    const stores = [_]metadata_table_manager.StoreRecord{
        .{
            .store_id = 11,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]metadata_table_manager.GroupStatusReport{.{
                .group_id = 7022,
                .local_leader = true,
                .local_voter = true,
                .voter_count = 1,
            }})[0..]),
        },
        .{
            .store_id = 12,
            .node_id = 2,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]metadata_table_manager.GroupStatusReport{.{
                .group_id = 7022,
                .local_voter = false,
                .voter_count = 1,
            }})[0..]),
            .runtime_statuses = @constCast((&[_]metadata_table_manager.RuntimeGroupStatusReport{.{
                .table_id = 70,
                .table_name = "docs",
                .group_id = 7022,
                .doc_count = 10,
                .disk_bytes = 100,
                .disk_bytes_known = true,
            }})[0..]),
        },
    };

    const merged = try mergeHealthyGroupStatuses(std.testing.allocator, &.{}, &.{}, &placements, &.{}, &stores, &.{}, &.{}, &.{}, &.{});
    defer freeMergedGroupStatuses(std.testing.allocator, merged);

    try std.testing.expectEqual(@as(usize, 1), merged.len);
    try std.testing.expectEqual(@as(u16, 1), merged[0].healthy_voter_reports);
    try std.testing.expectEqual(@as(u64, 10), merged[0].doc_count);
}

test "metadata state marks doc identity rebuild required on range namespace mismatch" {
    const ranges = [_]metadata_table_manager.RangeRecord{
        .{
            .group_id = 7031,
            .range_id = 9101,
            .table_id = 70,
            .start_key = "doc:a",
            .end_key = "doc:m",
        },
        .{
            .group_id = 7032,
            .range_id = 9102,
            .table_id = 70,
            .start_key = "doc:m",
            .end_key = "doc:z",
        },
        .{
            .group_id = 7033,
            .range_id = 9103,
            .table_id = 70,
            .start_key = "doc:z",
            .end_key = null,
        },
    };
    const placements = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 7031, .replica_id = 1, .local_node_id = 1, .bootstrap_mode = .persisted }, .store_id = 11 },
        .{ .record = .{ .group_id = 7032, .replica_id = 2, .local_node_id = 1, .bootstrap_mode = .persisted }, .store_id = 11 },
        .{ .record = .{ .group_id = 7033, .replica_id = 3, .local_node_id = 1, .bootstrap_mode = .persisted }, .store_id = 11 },
    };
    const stores = [_]metadata_table_manager.StoreRecord{
        .{
            .store_id = 11,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .runtime_statuses = @constCast((&[_]metadata_table_manager.RuntimeGroupStatusReport{
                .{
                    .table_id = 70,
                    .table_name = "docs",
                    .group_id = 7031,
                    .doc_identity = .{
                        .namespace_table_id = 70,
                        .namespace_shard_id = 7031,
                        .namespace_range_id = 9101,
                        .next_ordinal = 12,
                        .allocated_ordinals = 11,
                    },
                },
                .{
                    .table_id = 70,
                    .table_name = "docs",
                    .group_id = 7032,
                    .doc_identity = .{
                        .namespace_table_id = 70,
                        .namespace_shard_id = 7032,
                        .namespace_range_id = 8001,
                        .next_ordinal = 8,
                        .allocated_ordinals = 7,
                    },
                },
                .{
                    .table_id = 70,
                    .table_name = "docs",
                    .group_id = 7033,
                    .doc_identity = .{
                        .namespace_table_id = 70,
                        .namespace_shard_id = 9999,
                        .namespace_range_id = 9999,
                        .complete = true,
                    },
                },
            })[0..]),
        },
    };

    const merged = try mergeHealthyGroupStatuses(std.testing.allocator, &.{}, &ranges, &placements, &.{}, &stores, &.{}, &.{}, &.{}, &.{});
    defer freeMergedGroupStatuses(std.testing.allocator, merged);

    try std.testing.expectEqual(@as(usize, 3), merged.len);
    const first = findMergedGroupStatus(merged, 7031).?;
    const second = findMergedGroupStatus(merged, 7032).?;
    const third = findMergedGroupStatus(merged, 7033).?;
    try std.testing.expect(!first.doc_identity.rebuild_required);
    try std.testing.expect(second.doc_identity.rebuild_required);
    try std.testing.expect(third.doc_identity.rebuild_required);
    try std.testing.expectEqualStrings(metadata_reconciler.doc_identity_lifecycle_rebuild_required, second.doc_identity_lifecycle);
    try std.testing.expectEqualStrings(metadata_reconciler.doc_identity_lifecycle_rebuild_required, third.doc_identity_lifecycle);

    const preserved_split_ranges = [_]metadata_table_manager.RangeRecord{
        .{
            .group_id = 7031,
            .range_id = 9101,
            .table_id = 70,
            .start_key = "doc:a",
            .end_key = "doc:m",
        },
        .{
            .group_id = 7032,
            .range_id = 9102,
            .table_id = 70,
            .start_key = "doc:m",
            .end_key = "doc:z",
            .doc_identity_shard_id = 7031,
            .doc_identity_range_id = 9101,
        },
    };
    const preserved_split_stores = [_]metadata_table_manager.StoreRecord{
        .{
            .store_id = 11,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .runtime_statuses = @constCast((&[_]metadata_table_manager.RuntimeGroupStatusReport{
                .{
                    .table_id = 70,
                    .table_name = "docs",
                    .group_id = 7032,
                    .doc_identity = .{
                        .namespace_table_id = 70,
                        .namespace_shard_id = 7031,
                        .namespace_range_id = 9101,
                        .next_ordinal = 8,
                        .allocated_ordinals = 7,
                    },
                },
            })[0..]),
        },
    };
    const preserved_split_merged = try mergeHealthyGroupStatuses(std.testing.allocator, &.{}, &preserved_split_ranges, &placements, &.{}, &preserved_split_stores, &.{}, &.{}, &.{}, &.{});
    defer freeMergedGroupStatuses(std.testing.allocator, preserved_split_merged);

    try std.testing.expectEqual(@as(usize, 1), preserved_split_merged.len);
    try std.testing.expect(!preserved_split_merged[0].doc_identity.rebuild_required);
    try std.testing.expectEqualStrings(metadata_reconciler.doc_identity_lifecycle_preserving, preserved_split_merged[0].doc_identity_lifecycle);
}

test "metadata state classifies mixed-version doc identity lifecycle reports" {
    const ranges = [_]metadata_table_manager.RangeRecord{
        .{
            .group_id = 7041,
            .range_id = 9201,
            .table_id = 70,
            .start_key = "doc:a",
            .end_key = "doc:m",
        },
        .{
            .group_id = 7042,
            .range_id = 9202,
            .table_id = 70,
            .start_key = "doc:m",
            .end_key = "doc:t",
            .doc_identity_shard_id = 7041,
            .doc_identity_range_id = 9201,
        },
        .{
            .group_id = 7043,
            .range_id = 9203,
            .table_id = 70,
            .start_key = "doc:t",
            .end_key = null,
        },
    };
    const placements = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 7041, .replica_id = 1, .local_node_id = 1, .bootstrap_mode = .persisted }, .store_id = 11 },
        .{ .record = .{ .group_id = 7042, .replica_id = 2, .local_node_id = 1, .bootstrap_mode = .persisted }, .store_id = 11 },
        .{ .record = .{ .group_id = 7043, .replica_id = 3, .local_node_id = 1, .bootstrap_mode = .persisted }, .store_id = 11 },
    };
    const stores = [_]metadata_table_manager.StoreRecord{
        .{
            .store_id = 11,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]metadata_table_manager.GroupStatusReport{
                .{
                    .group_id = 7041,
                    .updated_at_millis = 10,
                    .local_voter = true,
                    .voter_count = 1,
                },
            })[0..]),
            .runtime_statuses = @constCast((&[_]metadata_table_manager.RuntimeGroupStatusReport{
                .{
                    .table_id = 70,
                    .table_name = "docs",
                    .group_id = 7042,
                    .doc_identity = .{
                        .namespace_table_id = 70,
                        .namespace_shard_id = 7041,
                        .namespace_range_id = 9201,
                    },
                },
                .{
                    .table_id = 70,
                    .table_name = "docs",
                    .group_id = 7043,
                    .doc_identity = .{
                        .namespace_table_id = 70,
                        .namespace_shard_id = 9999,
                        .namespace_range_id = 9999,
                        .complete = true,
                    },
                },
            })[0..]),
        },
    };

    const merged = try mergeHealthyGroupStatuses(std.testing.allocator, &.{}, &ranges, &placements, &.{}, &stores, &.{}, &.{}, &.{}, &.{});
    defer freeMergedGroupStatuses(std.testing.allocator, merged);

    try std.testing.expectEqual(@as(usize, 3), merged.len);
    const old_node = findMergedGroupStatus(merged, 7041).?;
    const preserved_split = findMergedGroupStatus(merged, 7042).?;
    const stale_namespace = findMergedGroupStatus(merged, 7043).?;

    try std.testing.expect(!old_node.doc_identity.rebuild_required);
    try std.testing.expectEqualStrings(metadata_reconciler.doc_identity_lifecycle_unknown, old_node.doc_identity_lifecycle);

    try std.testing.expect(!preserved_split.doc_identity.rebuild_required);
    try std.testing.expectEqualStrings(metadata_reconciler.doc_identity_lifecycle_preserving, preserved_split.doc_identity_lifecycle);

    try std.testing.expect(stale_namespace.doc_identity.rebuild_required);
    try std.testing.expectEqualStrings(metadata_reconciler.doc_identity_lifecycle_rebuild_required, stale_namespace.doc_identity_lifecycle);
}

test "metadata state prefers leader-qualified transition observation over follower heartbeat readiness" {
    const stores = [_]metadata_table_manager.StoreRecord{
        .{
            .store_id = 21,
            .node_id = 2,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]metadata_table_manager.GroupStatusReport{
                .{
                    .group_id = 7102,
                    .doc_count = 20,
                    .disk_bytes = 200,
                    .empty = false,
                    .updated_at_millis = 300,
                    .local_leader = false,
                    .transition_pending = false,
                    .replay_required = false,
                    .replay_caught_up = false,
                    .cutover_ready = false,
                    .reads_ready_after_cutover = false,
                },
            })[0..]),
        },
    };

    const split_transitions = [_]transition_state.SplitTransitionRecord{
        .{
            .transition_id = 9101,
            .attempt_epoch = 1,
            .source_group_id = 7101,
            .destination_group_id = 7102,
            .phase = .bootstrap_peer,
        },
    };
    const split_observations = [_]metadata_reconciler.SplitRuntimeObservation{
        .{
            .transition_id = 9101,
            .observation = .{
                .status = .{
                    .phase = .cutover_ready,
                    .source_split_phase = .splitting,
                    .bootstrapped = true,
                    .replay_required = true,
                    .replay_caught_up = true,
                    .cutover_ready = true,
                    .destination_ready_for_reads = true,
                    .source_delta_sequence = 4,
                    .dest_delta_sequence = 4,
                },
                .destination_local_leader = true,
            },
        },
    };

    const merged = try mergeHealthyGroupStatuses(
        std.testing.allocator,
        &.{},
        &.{},
        &.{},
        &.{},
        &stores,
        &split_transitions,
        &.{},
        &split_observations,
        &.{},
    );
    defer freeMergedGroupStatuses(std.testing.allocator, merged);

    try std.testing.expectEqual(@as(usize, 1), merged.len);
    try std.testing.expect(merged[0].readiness_from_leader);
    try std.testing.expect(merged[0].transition_pending);
    try std.testing.expect(merged[0].replay_required);
    try std.testing.expect(merged[0].replay_caught_up);
    try std.testing.expect(merged[0].cutover_ready);
    try std.testing.expect(merged[0].reads_ready_after_cutover);
}

test "metadata state carries merge doc identity reassignment observation" {
    const stores = [_]metadata_table_manager.StoreRecord{
        .{
            .store_id = 22,
            .node_id = 2,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]metadata_table_manager.GroupStatusReport{
                .{
                    .group_id = 7104,
                    .doc_count = 20,
                    .disk_bytes = 200,
                    .empty = false,
                    .updated_at_millis = 300,
                    .local_leader = false,
                },
            })[0..]),
        },
    };

    const merge_transitions = [_]transition_state.MergeTransitionRecord{
        .{
            .transition_id = 9102,
            .donor_group_id = 7103,
            .receiver_group_id = 7104,
            .phase = .replay_deltas,
            .allow_doc_identity_reassignment = true,
        },
    };
    const receiver_status: data.MergeTransitionStatus = .{
        .phase = .cutover_ready,
        .donor_group_id = 7103,
        .receiver_group_id = 7104,
        .receiver_accepts_donor_range = true,
        .bootstrapped = true,
        .replay_required = true,
        .replay_caught_up = true,
        .cutover_ready = true,
        .receiver_ready_for_reads = true,
        .donor_delta_sequence = 4,
        .receiver_delta_sequence = 4,
        .allow_doc_identity_reassignment = true,
    };
    const merge_observations = [_]metadata_reconciler.MergeRuntimeObservation{
        .{
            .transition_id = 9102,
            .observation = .{
                .donor = receiver_status,
                .receiver = receiver_status,
                .receiver_local_leader = true,
            },
        },
    };

    const merged = try mergeHealthyGroupStatuses(
        std.testing.allocator,
        &.{},
        &.{},
        &.{},
        &.{},
        &stores,
        &.{},
        &merge_transitions,
        &.{},
        &merge_observations,
    );
    defer freeMergedGroupStatuses(std.testing.allocator, merged);

    try std.testing.expectEqual(@as(usize, 1), merged.len);
    try std.testing.expect(merged[0].readiness_from_leader);
    try std.testing.expect(merged[0].doc_identity_reassignment_active);
    try std.testing.expectEqualStrings(metadata_reconciler.doc_identity_lifecycle_reassigning, merged[0].doc_identity_lifecycle);
}

test "metadata state conservatively aggregates readiness across healthy peers without leader truth" {
    const stores = [_]metadata_table_manager.StoreRecord{
        .{
            .store_id = 24,
            .node_id = 2,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]metadata_table_manager.GroupStatusReport{
                .{
                    .group_id = 7103,
                    .doc_count = 20,
                    .disk_bytes = 200,
                    .empty = false,
                    .updated_at_millis = 100,
                    .local_leader = false,
                    .transition_pending = true,
                    .replay_required = true,
                    .replay_caught_up = false,
                    .cutover_ready = false,
                    .reads_ready_after_cutover = false,
                },
            })[0..]),
        },
        .{
            .store_id = 25,
            .node_id = 3,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]metadata_table_manager.GroupStatusReport{
                .{
                    .group_id = 7103,
                    .doc_count = 21,
                    .disk_bytes = 210,
                    .empty = false,
                    .updated_at_millis = 300,
                    .local_leader = false,
                    .transition_pending = false,
                    .replay_required = false,
                    .replay_caught_up = false,
                    .cutover_ready = false,
                    .reads_ready_after_cutover = false,
                },
            })[0..]),
        },
    };

    const merged = try mergeHealthyGroupStatuses(std.testing.allocator, &.{}, &.{}, &.{}, &.{}, &stores, &.{}, &.{}, &.{}, &.{});
    defer freeMergedGroupStatuses(std.testing.allocator, merged);

    try std.testing.expectEqual(@as(usize, 1), merged.len);
    try std.testing.expectEqual(@as(u64, 300), merged[0].updated_at_millis);
    try std.testing.expect(!merged[0].leader_known);
    try std.testing.expect(!merged[0].readiness_from_leader);
    try std.testing.expect(merged[0].transition_pending);
    try std.testing.expect(merged[0].replay_required);
    try std.testing.expect(!merged[0].replay_caught_up);
    try std.testing.expect(!merged[0].cutover_ready);
    try std.testing.expect(!merged[0].reads_ready_after_cutover);
}

test "metadata state tracks authoritative voter count when healthy peers agree" {
    const voter_set_fingerprint = metadata_table_manager.voterSetFingerprint(&.{ 2, 3 }, null);
    const stores = [_]metadata_table_manager.StoreRecord{
        .{
            .store_id = 26,
            .node_id = 2,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]metadata_table_manager.GroupStatusReport{
                .{
                    .group_id = 7104,
                    .updated_at_millis = 100,
                    .local_voter = true,
                    .voter_count = 2,
                    .voter_set_known = true,
                    .voter_set_fingerprint = voter_set_fingerprint,
                },
            })[0..]),
        },
        .{
            .store_id = 27,
            .node_id = 3,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]metadata_table_manager.GroupStatusReport{
                .{
                    .group_id = 7104,
                    .updated_at_millis = 101,
                    .local_voter = true,
                    .voter_count = 2,
                    .voter_set_known = true,
                    .voter_set_fingerprint = voter_set_fingerprint,
                },
            })[0..]),
        },
    };

    const merged = try mergeHealthyGroupStatuses(std.testing.allocator, &.{}, &.{}, &.{}, &.{}, &stores, &.{}, &.{}, &.{}, &.{});
    defer freeMergedGroupStatuses(std.testing.allocator, merged);

    try std.testing.expectEqual(@as(usize, 1), merged.len);
    try std.testing.expect(merged[0].voter_count_known);
    try std.testing.expectEqual(@as(u16, 2), merged[0].voter_count);
    try std.testing.expectEqual(@as(u16, 2), merged[0].healthy_voter_reports);
}

test "metadata state prefers authoritative leader membership over stale peer evidence" {
    const leader_fingerprint = metadata_table_manager.voterSetFingerprint(&.{ 1, 2, 3, 4 }, null);
    const stale_fingerprint = metadata_table_manager.voterSetFingerprint(&.{ 1, 2, 3 }, null);
    const stores = [_]metadata_table_manager.StoreRecord{
        .{
            .store_id = 101,
            .node_id = 1,
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]metadata_table_manager.GroupStatusReport{.{
                .group_id = 7105,
                .updated_at_millis = 300,
                .local_leader = true,
                .local_voter = true,
                .voter_count = 4,
                .voter_set_known = true,
                .voter_set_fingerprint = leader_fingerprint,
            }})[0..]),
        },
        .{
            .store_id = 102,
            .node_id = 2,
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]metadata_table_manager.GroupStatusReport{.{
                .group_id = 7105,
                .updated_at_millis = 200,
                .local_voter = true,
                .voter_count = 3,
                .voter_set_known = false,
                .joint_consensus = true,
            }})[0..]),
        },
        .{
            .store_id = 103,
            .node_id = 3,
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]metadata_table_manager.GroupStatusReport{.{
                .group_id = 7105,
                .updated_at_millis = 100,
                .local_voter = true,
                .voter_count = 3,
                .voter_set_known = true,
                .voter_set_fingerprint = stale_fingerprint,
                .joint_consensus = true,
            }})[0..]),
        },
    };

    const merged = try mergeHealthyGroupStatuses(
        std.testing.allocator,
        &.{},
        &.{},
        &.{},
        &.{},
        &stores,
        &.{},
        &.{},
        &.{},
        &.{},
    );
    defer freeMergedGroupStatuses(std.testing.allocator, merged);

    try std.testing.expectEqual(@as(usize, 1), merged.len);
    try std.testing.expect(merged[0].leader_known);
    try std.testing.expect(merged[0].voter_count_known);
    try std.testing.expectEqual(@as(u16, 4), merged[0].voter_count);
    try std.testing.expect(!merged[0].joint_consensus);
}

test "metadata state rejects conflicting known voter sets without leader truth" {
    const stores = [_]metadata_table_manager.StoreRecord{
        .{
            .store_id = 104,
            .node_id = 4,
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]metadata_table_manager.GroupStatusReport{.{
                .group_id = 7106,
                .local_voter = true,
                .voter_count = 3,
                .voter_set_known = true,
                .voter_set_fingerprint = metadata_table_manager.voterSetFingerprint(&.{ 1, 2, 3 }, null),
            }})[0..]),
        },
        .{
            .store_id = 105,
            .node_id = 5,
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]metadata_table_manager.GroupStatusReport{.{
                .group_id = 7106,
                .local_voter = true,
                .voter_count = 3,
                .voter_set_known = true,
                .voter_set_fingerprint = metadata_table_manager.voterSetFingerprint(&.{ 1, 2, 4 }, null),
            }})[0..]),
        },
    };

    const merged = try mergeHealthyGroupStatuses(
        std.testing.allocator,
        &.{},
        &.{},
        &.{},
        &.{},
        &stores,
        &.{},
        &.{},
        &.{},
        &.{},
    );
    defer freeMergedGroupStatuses(std.testing.allocator, merged);

    try std.testing.expectEqual(@as(usize, 1), merged.len);
    try std.testing.expect(!merged[0].leader_known);
    try std.testing.expect(!merged[0].voter_count_known);
    try std.testing.expectEqual(@as(u16, 3), merged[0].voter_count);
}

test "metadata state ignores group status from stores without current placement" {
    const current_fingerprint = metadata_table_manager.voterSetFingerprint(&.{ 2, 3 }, null);
    const placement_intents = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 7204, .replica_id = 1, .local_node_id = 2, .bootstrap_mode = .persisted }, .store_id = 22, .peer_node_ids = &.{ 2, 3 } },
        .{ .record = .{ .group_id = 7204, .replica_id = 2, .local_node_id = 3, .bootstrap_mode = .persisted }, .store_id = 33, .peer_node_ids = &.{ 2, 3 }, .relocation_generation = 7 },
    };
    const stores = [_]metadata_table_manager.StoreRecord{
        .{
            .store_id = 11,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]metadata_table_manager.GroupStatusReport{
                .{
                    .group_id = 7204,
                    .relocation_generation = 6,
                    .doc_count = 99,
                    .disk_bytes = 990,
                    .empty = false,
                    .updated_at_millis = 300,
                    .local_leader = true,
                    .local_voter = true,
                    .voter_count = 3,
                },
            })[0..]),
        },
        .{
            .store_id = 22,
            .node_id = 2,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]metadata_table_manager.GroupStatusReport{
                .{
                    .group_id = 7204,
                    .doc_count = 10,
                    .disk_bytes = 100,
                    .empty = false,
                    .updated_at_millis = 200,
                    .local_leader = true,
                    .local_voter = true,
                    .voter_count = 2,
                    .voter_set_known = true,
                    .voter_set_fingerprint = current_fingerprint,
                },
            })[0..]),
        },
        .{
            .store_id = 33,
            .node_id = 3,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]metadata_table_manager.GroupStatusReport{
                .{
                    .group_id = 7204,
                    .relocation_generation = 6,
                    .doc_count = 10,
                    .disk_bytes = 100,
                    .empty = false,
                    .updated_at_millis = 199,
                    .local_voter = true,
                    .voter_count = 2,
                },
            })[0..]),
        },
    };

    const merged = try mergeHealthyGroupStatuses(std.testing.allocator, &.{}, &.{}, &placement_intents, &.{}, &stores, &.{}, &.{}, &.{}, &.{});
    defer freeMergedGroupStatuses(std.testing.allocator, merged);

    try std.testing.expectEqual(@as(usize, 1), merged.len);
    try std.testing.expect(merged[0].leader_known);
    try std.testing.expectEqual(@as(u64, 22), merged[0].leader_store_id);
    try std.testing.expectEqual(@as(u64, 10), merged[0].doc_count);
    try std.testing.expect(merged[0].voter_count_known);
    try std.testing.expectEqual(@as(u16, 2), merged[0].voter_count);
    try std.testing.expectEqual(@as(u16, 1), merged[0].healthy_voter_reports);
}

test "metadata state marks restore-pending groups as not yet ready" {
    const tables = [_]metadata_table_manager.TableRecord{
        .{
            .table_id = 88,
            .name = "docs",
            .placement_role = "data",
        },
    };
    const ranges = [_]metadata_table_manager.RangeRecord{
        .{
            .group_id = 8801,
            .table_id = 88,
            .start_key = "",
            .end_key = null,
            .restore_backup_id = "snap1",
            .restore_location = "file:///tmp/backups",
            .restore_snapshot_path = "snap1/groups/8801",
            .restore_artifact_sha256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        },
    };
    const placement_intents = [_]raft_reconciler.PlacementIntent{
        .{ .record = .{ .group_id = 8801, .replica_id = 1, .local_node_id = 1, .bootstrap_mode = .persisted }, .peer_node_ids = &.{2} },
        .{ .record = .{ .group_id = 8801, .replica_id = 2, .local_node_id = 2, .bootstrap_mode = .persisted }, .peer_node_ids = &.{1} },
    };
    const restore_progresses = [_]metadata_table_manager.RestoreProgressRecord{
        .{
            .table_id = 88,
            .node_id = 1,
            .group_id = 8801,
            .backup_id = "snap1",
            .location = "file:///tmp/backups",
            .snapshot_path = "snap1/groups/8801",
            .artifact_sha256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            .runtime_repair_complete = true,
        },
        .{
            .table_id = 88,
            .node_id = 2,
            .group_id = 8801,
            .backup_id = "snap1",
            .location = "file:///tmp/backups",
            .snapshot_path = "snap1/groups/8801",
            .artifact_sha256 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            .runtime_repair_complete = true,
        },
    };
    const stores = [_]metadata_table_manager.StoreRecord{
        .{
            .store_id = 11,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]metadata_table_manager.GroupStatusReport{
                .{ .group_id = 8801, .updated_at_millis = 10, .local_leader = true, .local_voter = true, .voter_count = 2 },
            })[0..]),
        },
        .{
            .store_id = 12,
            .node_id = 2,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]metadata_table_manager.GroupStatusReport{
                .{ .group_id = 8801, .updated_at_millis = 9, .local_voter = true, .voter_count = 2 },
            })[0..]),
        },
    };

    const merged = try mergeHealthyGroupStatuses(
        std.testing.allocator,
        &tables,
        &ranges,
        &placement_intents,
        &restore_progresses,
        &stores,
        &.{},
        &.{},
        &.{},
        &.{},
    );
    defer freeMergedGroupStatuses(std.testing.allocator, merged);

    try std.testing.expectEqual(@as(usize, 1), merged.len);
    try std.testing.expect(merged[0].restore_pending);

    // Reusing a logical backup ID can leave a receipt for an earlier
    // artifact namespace. Both primary restore and repair must finish.
    var reports = restore_progresses;
    for (&reports) |*report| {
        report.primary_restored = true;
        report.artifact_sha256 = ranges[0].restore_artifact_sha256;
    }
    for (0..3) |stage| {
        reports[1].artifact_backup_id = if (stage == 0) "old-artifacts" else "";
        reports[1].primary_restored = stage != 1;
        const statuses = try mergeHealthyGroupStatuses(
            std.testing.allocator,
            &tables,
            &ranges,
            &placement_intents,
            &reports,
            &stores,
            &.{},
            &.{},
            &.{},
            &.{},
        );
        defer freeMergedGroupStatuses(std.testing.allocator, statuses);
        try std.testing.expectEqual(stage != 2, statuses[0].restore_pending);
    }
}

test "metadata state prefers higher-term leader despite a larger stale producer clock" {
    const stores = [_]metadata_table_manager.StoreRecord{
        .{
            .store_id = 31,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]metadata_table_manager.GroupStatusReport{
                .{
                    .group_id = 7201,
                    .doc_count = 40,
                    .disk_bytes = 400,
                    .empty = false,
                    .updated_at_millis = 10_000,
                    .local_leader = true,
                    .raft_term = 7,
                    .raft_membership_index = 70,
                    .transition_pending = true,
                    .replay_required = true,
                },
            })[0..]),
        },
        .{
            .store_id = 32,
            .node_id = 2,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]metadata_table_manager.GroupStatusReport{
                .{
                    .group_id = 7201,
                    .doc_count = 41,
                    .disk_bytes = 410,
                    .empty = false,
                    .updated_at_millis = 100,
                    .local_leader = true,
                    .raft_term = 8,
                    .raft_membership_index = 80,
                    .transition_pending = false,
                    .replay_required = false,
                    .replay_caught_up = false,
                    .cutover_ready = false,
                    .reads_ready_after_cutover = false,
                },
            })[0..]),
        },
    };

    const merged = try mergeHealthyGroupStatuses(std.testing.allocator, &.{}, &.{}, &.{}, &.{}, &stores, &.{}, &.{}, &.{}, &.{});
    defer freeMergedGroupStatuses(std.testing.allocator, merged);

    try std.testing.expectEqual(@as(usize, 1), merged.len);
    try std.testing.expect(merged[0].leader_known);
    try std.testing.expectEqual(@as(u64, 32), merged[0].leader_store_id);
    try std.testing.expectEqual(@as(u64, 100), merged[0].updated_at_millis);
    try std.testing.expect(!merged[0].transition_pending);
    try std.testing.expect(!merged[0].replay_required);
}

test "metadata state keeps leader unknown for same-term claims with different clocks" {
    const stores = [_]metadata_table_manager.StoreRecord{
        .{
            .store_id = 41,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]metadata_table_manager.GroupStatusReport{
                .{
                    .group_id = 7301,
                    .doc_count = 50,
                    .disk_bytes = 500,
                    .empty = false,
                    .updated_at_millis = 30_000,
                    .local_leader = true,
                    .raft_term = 9,
                    .raft_membership_index = 90,
                },
            })[0..]),
        },
        .{
            .store_id = 42,
            .node_id = 2,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast((&[_]metadata_table_manager.GroupStatusReport{
                .{
                    .group_id = 7301,
                    .doc_count = 51,
                    .disk_bytes = 510,
                    .empty = false,
                    .updated_at_millis = 300,
                    .local_leader = true,
                    .raft_term = 9,
                    .raft_membership_index = 90,
                },
            })[0..]),
        },
    };

    const merged = try mergeHealthyGroupStatuses(std.testing.allocator, &.{}, &.{}, &.{}, &.{}, &stores, &.{}, &.{}, &.{}, &.{});
    defer freeMergedGroupStatuses(std.testing.allocator, merged);

    try std.testing.expectEqual(@as(usize, 1), merged.len);
    try std.testing.expect(!merged[0].leader_known);
    try std.testing.expectEqual(@as(u64, 0), merged[0].leader_store_id);
    try std.testing.expect(!merged[0].readiness_from_leader);
}

test "metadata state waits for leader membership catch-up before accepting readiness" {
    var leader_statuses = [_]metadata_table_manager.GroupStatusReport{.{
        .group_id = 7401,
        .updated_at_millis = 500,
        .local_leader = true,
        .raft_term = 10,
        .raft_membership_index = 100,
        .transition_pending = false,
    }};
    const follower_statuses = [_]metadata_table_manager.GroupStatusReport{.{
        .group_id = 7401,
        .updated_at_millis = 400,
        .raft_term = 10,
        .raft_membership_index = 110,
        .transition_pending = true,
    }};
    const stores = [_]metadata_table_manager.StoreRecord{
        .{
            .store_id = 51,
            .node_id = 1,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = leader_statuses[0..],
        },
        .{
            .store_id = 52,
            .node_id = 2,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .group_statuses = @constCast(follower_statuses[0..]),
        },
    };

    {
        const merged = try mergeHealthyGroupStatuses(std.testing.allocator, &.{}, &.{}, &.{}, &.{}, &stores, &.{}, &.{}, &.{}, &.{});
        defer freeMergedGroupStatuses(std.testing.allocator, merged);
        try std.testing.expect(!merged[0].leader_known);
        try std.testing.expect(merged[0].transition_pending);
    }

    leader_statuses[0].raft_membership_index = 110;
    {
        const merged = try mergeHealthyGroupStatuses(std.testing.allocator, &.{}, &.{}, &.{}, &.{}, &stores, &.{}, &.{}, &.{}, &.{});
        defer freeMergedGroupStatuses(std.testing.allocator, merged);
        try std.testing.expect(merged[0].leader_known);
        try std.testing.expectEqual(@as(u64, 51), merged[0].leader_store_id);
        try std.testing.expect(!merged[0].transition_pending);
    }
}
