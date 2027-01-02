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
const api_operation = @import("antfly_local_sources").api_operation;
const control_loop = @import("control_loop.zig");
const metadata_reconciler = @import("reconciler.zig");
const placement_planner = @import("placement_planner.zig");
const raft_reconciler = @import("../raft/reconciler.zig");
const table_manager = @import("table_manager.zig");
const beforeTopologyIntent = @import("authority.zig").beforeTopologyIntent;

pub const PlacementReconcileSummary = struct {
    upserts: usize = 0,
    removals: usize = 0,
};

pub const TableWorkflow = struct {
    loop: control_loop.MetadataControlLoop,

    pub fn init(alloc: std.mem.Allocator) TableWorkflow {
        return .{
            .loop = control_loop.MetadataControlLoop.init(alloc),
        };
    }

    pub fn deinit(self: *TableWorkflow) void {
        self.loop.deinit();
        self.* = undefined;
    }

    pub fn controlLoop(self: *TableWorkflow) *control_loop.MetadataControlLoop {
        return &self.loop;
    }

    pub fn setPlacementCandidates(self: *TableWorkflow, candidate_node_ids: []const u64) !void {
        try self.loop.stateRef().setPlacementCandidates(candidate_node_ids);
    }

    pub fn bootstrapDesiredFromCommitted(self: *TableWorkflow, service: anytype) !void {
        try self.loop.stateRef().syncProjected(service);
        try self.loop.stateRef().seedDesiredFromProjected();
    }

    pub fn createTable(
        self: *TableWorkflow,
        service: anytype,
        table: table_manager.TableRecord,
        initial_range: table_manager.RangeRecord,
    ) !control_loop.ReconcileSummary {
        return try self.createTableWithRanges(service, table, &[_]table_manager.RangeRecord{initial_range});
    }

    pub fn createTableWithRanges(
        self: *TableWorkflow,
        service: anytype,
        table: table_manager.TableRecord,
        initial_ranges: []const table_manager.RangeRecord,
    ) !control_loop.ReconcileSummary {
        const request: api_operation.RequestContext = .{};
        try self.ensureCatalogMutationReadyWithContext(service, request);
        try preflightProjectedPlacementWithContext(service, request);
        try preflightTableRecordWithContext(service, request, table);
        for (initial_ranges) |initial_range|
            try preflightInitialPlacementForGroupWithContext(service, request, initial_range.group_id);
        var catalog_locked = lockCatalogMutation(service);
        defer unlockCatalogMutation(service, catalog_locked);
        return try self.createTableWithRangesCatalogLockedWithContext(
            service,
            request,
            table,
            initial_ranges,
            &catalog_locked,
        );
    }

    /// Atomically publish an explicit table/range topology while the caller
    /// owns the exclusive catalog lane. Restore uses this path because its
    /// durable manifest defines the range identities.
    pub fn createTableWithRangesCatalogLockedWithContext(
        self: *TableWorkflow,
        service: anytype,
        request: api_operation.RequestContext,
        table: table_manager.TableRecord,
        initial_ranges: []const table_manager.RangeRecord,
        held_catalog_gate: *bool,
    ) !control_loop.ReconcileSummary {
        try self.bootstrapDesiredFromCommitted(service);
        try self.loop.stateRef().tableManager().upsertTable(table);
        for (initial_ranges) |initial_range| {
            try self.loop.stateRef().tableManager().upsertRange(initial_range);
        }
        return try self.loop.reconcilePreparedCatalogLockedWithContextAndGate(service, request, held_catalog_gate);
    }

    pub fn ensureCatalogMutationReadyWithContext(
        self: *TableWorkflow,
        service: anytype,
        request: api_operation.RequestContext,
    ) !void {
        _ = self;
        try ensureCatalogWorkflowLeaseWithContext(service, request);
        try ensureReconciliationPlacementReadCutWithContext(service, request);
    }

    pub fn requestSplit(
        self: *TableWorkflow,
        service: anytype,
        intent: table_manager.SplitIntent,
    ) !control_loop.ReconcileSummary {
        return self.requestSplitWithBasis(service, intent, null);
    }

    pub const SplitBasis = struct {
        table: table_manager.TableRecord,
        source: table_manager.RangeRecord,
    };

    pub fn requestSplitWithBasis(
        self: *TableWorkflow,
        service: anytype,
        intent: table_manager.SplitIntent,
        basis: ?SplitBasis,
    ) !control_loop.ReconcileSummary {
        try prepareTopologyIntent(service);
        var catalog_locked = lockCatalogMutation(service);
        defer unlockCatalogMutation(service, catalog_locked);
        self.bootstrapDesiredFromCommitted(service) catch |err| return beforeTopologyIntent(err);
        var current = self.loop.stateRef().captureCurrent(service) catch |err| return beforeTopologyIntent(err);
        defer current.deinit(self.loop.alloc);
        try validateSplitIntentDocIdentity(current.current, intent);
        const manager = self.loop.stateRef().tableManager();
        if (basis) |expected| {
            // Recapture placement evidence only. Never advance a caller to a
            // new source attempt or a different incarnation of the table.
            const table = manager.tables.get(intent.table_id) orelse return error.TableNotFound;
            const source = manager.ranges.get(intent.source_group_id) orelse return error.RangeNotFound;
            if (!table_manager.tableDefinitionsEqual(expected.table, table) or
                !table_manager.rangeRecordsEqual(expected.source, source)) return error.ConflictingSplitTransition;
        }
        try manager.requestSplit(intent);
        if (basis != null) return self.loop.reconcilePreparedCatalogLockedWithContextAndGate(service, .{}, &catalog_locked);
        return try self.loop.reconcilePreparedCatalogLocked(service);
    }

    pub fn requestMerge(
        self: *TableWorkflow,
        service: anytype,
        intent: table_manager.MergeIntent,
    ) !control_loop.ReconcileSummary {
        return self.requestMergeWithBasis(service, intent, null);
    }

    pub fn requestMergeWithBasis(
        self: *TableWorkflow,
        service: anytype,
        intent: table_manager.MergeIntent,
        basis: ?table_manager.TableRecord,
    ) !control_loop.ReconcileSummary {
        try prepareTopologyIntent(service);
        var catalog_locked = lockCatalogMutation(service);
        defer unlockCatalogMutation(service, catalog_locked);
        self.bootstrapDesiredFromCommitted(service) catch |err| return beforeTopologyIntent(err);
        var current = self.loop.stateRef().captureCurrent(service) catch |err| return beforeTopologyIntent(err);
        defer current.deinit(self.loop.alloc);
        const manager = self.loop.stateRef().tableManager();
        if (basis) |expected| {
            const table = manager.tables.get(intent.table_id) orelse return error.TableNotFound;
            if (!table_manager.tableDefinitionsEqual(expected, table)) return error.ConflictingMergeTransition;
        }
        const requires_reassignment = try manager.mergeRequiresDocIdentityReassignment(
            intent.donor_group_id,
            intent.receiver_group_id,
        );
        const normalized_intent = try normalizeMergeIntentDocIdentity(
            current.current,
            intent,
            requires_reassignment,
        );
        try manager.requestMerge(normalized_intent);
        if (basis != null) return self.loop.reconcilePreparedCatalogLockedWithContextAndGate(service, .{}, &catalog_locked);
        return try self.loop.reconcilePreparedCatalogLocked(service);
    }

    pub fn addRange(
        self: *TableWorkflow,
        service: anytype,
        record: table_manager.RangeRecord,
    ) !control_loop.ReconcileSummary {
        try ensureCatalogWorkflowLease(service);
        try ensureReconciliationPlacementReadCut(service);
        const catalog_locked = lockCatalogMutation(service);
        defer unlockCatalogMutation(service, catalog_locked);
        try self.bootstrapDesiredFromCommitted(service);
        try self.loop.stateRef().tableManager().upsertRange(record);
        return try self.loop.reconcilePreparedCatalogLocked(service);
    }

    pub fn dropTable(
        self: *TableWorkflow,
        service: anytype,
        table_id: u64,
    ) !control_loop.ReconcileSummary {
        const request: api_operation.RequestContext = .{};
        try self.ensureCatalogMutationReadyWithContext(service, request);
        try preflightProjectedPlacementWithContext(service, request);
        var catalog_locked = lockCatalogMutation(service);
        defer unlockCatalogMutation(service, catalog_locked);
        return try self.dropTableCatalogLockedWithContext(service, request, table_id, &catalog_locked);
    }

    pub fn dropTableCatalogLockedWithContext(
        self: *TableWorkflow,
        service: anytype,
        request: api_operation.RequestContext,
        table_id: u64,
        held_catalog_gate: *bool,
    ) !control_loop.ReconcileSummary {
        try self.bootstrapDesiredFromCommitted(service);
        _ = self.loop.stateRef().tableManager().removeTableTopology(table_id);
        return try self.loop.reconcilePreparedCatalogLockedWithContextAndGate(service, request, held_catalog_gate);
    }

    pub fn planLocalPlacementIntents(
        self: *TableWorkflow,
        alloc: std.mem.Allocator,
        local_node_id: u64,
        candidate_node_ids: []const u64,
    ) ![]raft_reconciler.PlacementIntent {
        var planner = placement_planner.PlacementPlanner.init(alloc);
        return try planner.planLocalIntents(self.loop.stateRef().tableManager(), local_node_id, candidate_node_ids);
    }

    pub fn reconcileLocalPlacementIntents(
        self: *TableWorkflow,
        service: anytype,
        alloc: std.mem.Allocator,
        local_node_id: u64,
        candidate_node_ids: []const u64,
    ) !PlacementReconcileSummary {
        const desired = try self.planLocalPlacementIntents(alloc, local_node_id, candidate_node_ids);
        defer {
            for (desired) |intent| if (intent.peer_node_ids.len > 0) alloc.free(intent.peer_node_ids);
            alloc.free(desired);
        }

        const current = try service.listProjectedPlacementIntents(alloc);
        defer service.freeProjectedPlacementIntents(alloc, current);
        const version_fences = try listProjectedPlacementVersionFences(alloc, service);
        defer alloc.free(version_fences);
        var version_fence_index = std.AutoHashMapUnmanaged(PlacementVersionFenceKey, u64).empty;
        defer version_fence_index.deinit(alloc);
        try version_fence_index.ensureTotalCapacity(alloc, @intCast(version_fences.len));
        for (version_fences) |fence| {
            version_fence_index.putAssumeCapacity(.{
                .group_id = fence.group_id,
                .local_node_id = fence.local_node_id,
            }, fence.version);
        }

        var summary: PlacementReconcileSummary = .{};
        for (desired) |intent| {
            const existing = findPlacementIntent(current, intent.record.group_id, intent.record.local_node_id);
            var replacement = intent;
            if (existing) |current_intent| replacement.record.metadata_version = current_intent.record.metadata_version;
            if (existing == null or !placementIntentsEqual(existing.?, replacement)) {
                try service.upsertReplicaIntent(
                    replacement,
                    if (existing) |current_intent| current_intent.record.metadata_version else null,
                    version_fence_index.get(.{
                        .group_id = intent.record.group_id,
                        .local_node_id = intent.record.local_node_id,
                    }) orelse if (existing) |current_intent| current_intent.record.metadata_version else 0,
                    false,
                );
                summary.upserts += 1;
            }
        }
        for (current) |intent| {
            if (intent.record.local_node_id != local_node_id) continue;
            if (findPlacementIntent(desired, intent.record.group_id, local_node_id) == null) {
                try service.removeReplicaIntent(intent.record.group_id, local_node_id, intent.record.metadata_version);
                summary.removals += 1;
            }
        }
        return summary;
    }
};

pub fn listProjectedPlacementVersionFences(
    alloc: std.mem.Allocator,
    service: anytype,
) ![]metadata_reconciler.PlacementVersionFence {
    const ServiceType = @TypeOf(service);
    const ServiceDeclType = switch (@typeInfo(ServiceType)) {
        .pointer => |pointer| pointer.child,
        else => ServiceType,
    };
    if (@hasDecl(ServiceDeclType, "listProjectedPlacementVersionFences")) {
        return try service.listProjectedPlacementVersionFences(alloc);
    }
    return try alloc.alloc(metadata_reconciler.PlacementVersionFence, 0);
}

const PlacementVersionFenceKey = struct { group_id: u64, local_node_id: u64 };

fn prepareTopologyIntent(service: anytype) !void {
    ensureCatalogWorkflowLease(service) catch |err| return beforeTopologyIntent(err);
    ensureReconciliationPlacementReadCut(service) catch |err| return beforeTopologyIntent(err);
}

pub fn ensureCatalogWorkflowLease(service: anytype) !void {
    const ServiceType = @TypeOf(service);
    const ServiceDeclType = switch (@typeInfo(ServiceType)) {
        .pointer => |pointer| pointer.child,
        else => ServiceType,
    };
    if (@hasDecl(ServiceDeclType, "ensureCatalogWorkflowLease"))
        try service.ensureCatalogWorkflowLease();
}

pub fn ensureReconciliationPlacementReadCut(service: anytype) !void {
    const ServiceType = @TypeOf(service);
    const ServiceDeclType = switch (@typeInfo(ServiceType)) {
        .pointer => |pointer| pointer.child,
        else => ServiceType,
    };
    if (@hasDecl(ServiceDeclType, "ensureReconciliationPlacementReadCut"))
        try service.ensureReconciliationPlacementReadCut();
}

pub fn ensureReconciliationPlacementReadCutWithContext(service: anytype, request: api_operation.RequestContext) !void {
    const ServiceType = @TypeOf(service);
    const ServiceDeclType = switch (@typeInfo(ServiceType)) {
        .pointer => |pointer| pointer.child,
        else => ServiceType,
    };
    if (@hasDecl(ServiceDeclType, "ensureReconciliationPlacementReadCutWithContext"))
        try service.ensureReconciliationPlacementReadCutWithContext(request);
}

pub fn preflightInitialPlacementForGroupWithContext(service: anytype, request: api_operation.RequestContext, group_id: u64) !void {
    const ServiceType = @TypeOf(service);
    const ServiceDeclType = switch (@typeInfo(ServiceType)) {
        .pointer => |pointer| pointer.child,
        else => ServiceType,
    };
    if (@hasDecl(ServiceDeclType, "preflightInitialPlacementForGroupWithContext"))
        try service.preflightInitialPlacementForGroupWithContext(request, group_id);
}

pub fn preflightProjectedPlacementWithContext(service: anytype, request: api_operation.RequestContext) !void {
    const ServiceType = @TypeOf(service);
    const ServiceDeclType = switch (@typeInfo(ServiceType)) {
        .pointer => |pointer| pointer.child,
        else => ServiceType,
    };
    if (@hasDecl(ServiceDeclType, "preflightProjectedPlacementWithContext"))
        try service.preflightProjectedPlacementWithContext(request);
}

pub fn preflightTableRecordWithContext(service: anytype, request: api_operation.RequestContext, table: table_manager.TableRecord) !void {
    const ServiceType = @TypeOf(service);
    const ServiceDeclType = switch (@typeInfo(ServiceType)) {
        .pointer => |pointer| pointer.child,
        else => ServiceType,
    };
    if (@hasDecl(ServiceDeclType, "preflightTableRecordWithContext"))
        try service.preflightTableRecordWithContext(request, table);
}

pub fn ensureCatalogWorkflowLeaseWithContext(
    service: anytype,
    request: api_operation.RequestContext,
) !void {
    const ServiceType = @TypeOf(service);
    const ServiceDeclType = switch (@typeInfo(ServiceType)) {
        .pointer => |pointer| pointer.child,
        else => ServiceType,
    };
    try request.ensureActive();
    if (@hasDecl(ServiceDeclType, "ensureCatalogWorkflowLeaseWithContext")) {
        try service.ensureCatalogWorkflowLeaseWithContext(request);
    } else if (@hasDecl(ServiceDeclType, "ensureCatalogWorkflowLease")) {
        try service.ensureCatalogWorkflowLease();
    }
}

test "table workflow proves no topology submission on lease and placement read failure" {
    const Service = struct {
        lease: bool = false,
        read_cut: bool = false,
        reads: usize = 0,

        pub fn ensureCatalogWorkflowLease(self: *@This()) !void {
            if (!self.lease) return error.ReconcileLeaseNotHeld;
        }

        pub fn ensureReconciliationPlacementReadCut(self: *@This()) !void {
            self.reads += 1;
            if (!self.read_cut) return error.MetadataLinearizableReadTimeout;
        }
    };
    var service: Service = .{};
    try std.testing.expectError(error.MetadataMutationNotApplied, prepareTopologyIntent(&service));
    try std.testing.expectEqual(0, service.reads);
    service.lease = true;
    try std.testing.expectError(error.MetadataMutationNotApplied, prepareTopologyIntent(&service));
    service.read_cut = true;
    try prepareTopologyIntent(&service);
    try std.testing.expectEqual(2, service.reads);
}

test "table workflow cancellation stops before reconciliation lease work" {
    const FakeService = struct {
        called: bool = false,

        pub fn ensureCatalogWorkflowLeaseWithContext(
            self: *@This(),
            _: api_operation.RequestContext,
        ) !void {
            self.called = true;
        }
    };

    var workflow = TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    var fake: FakeService = .{};
    try std.testing.expectError(
        error.DeadlineExceeded,
        workflow.ensureCatalogMutationReadyWithContext(&fake, .{ .deadline_ns = 0 }),
    );
    try std.testing.expect(!fake.called);
}

pub fn lockCatalogMutation(service: anytype) bool {
    const ServiceType = @TypeOf(service);
    const ServiceDeclType = switch (@typeInfo(ServiceType)) {
        .pointer => |pointer| pointer.child,
        else => ServiceType,
    };
    if (!@hasDecl(ServiceDeclType, "lockCatalogMutation")) return false;
    service.lockCatalogMutation();
    return true;
}

pub fn unlockCatalogMutation(service: anytype, locked: bool) void {
    if (!locked) return;
    const ServiceType = @TypeOf(service);
    const ServiceDeclType = switch (@typeInfo(ServiceType)) {
        .pointer => |pointer| pointer.child,
        else => ServiceType,
    };
    if (@hasDecl(ServiceDeclType, "unlockCatalogMutation"))
        service.unlockCatalogMutation();
}

/// HTTP admission and the locked catalog workflow must use the same identity
/// rules. Routing can be published before a store's first status report.
pub const DocIdentityView = struct {
    table_id: u64,
    ranges: []const table_manager.RangeRecord,
    statuses: []const metadata_reconciler.MergedGroupStatus,

    pub fn init(table_id: u64, snapshot: anytype) DocIdentityView {
        return .{ .table_id = table_id, .ranges = snapshot.ranges, .statuses = snapshot.merged_group_statuses };
    }

    fn checked(self: DocIdentityView, group_id: u64) !?table_manager.RuntimeDocIdentityStatusReport {
        for (self.statuses) |status| {
            if (status.group_id != group_id) continue;
            if (status.doc_identity_reassignment_active or status.doc_identity_namespace_conflict or
                status.doc_identity.rebuild_required or status.doc_identity.ordinal_capacity_exhausted)
                return error.DocIdentityNamespaceMismatch;
            return status.doc_identity;
        }
        // Only a current range of this table can be awaiting its first
        // report. An unrelated or retired group remains a hard conflict.
        for (self.ranges) |range| {
            if (range.table_id == self.table_id and range.group_id == group_id) return null;
        }
        return error.DocIdentityNamespaceMismatch;
    }

    pub fn validateSplit(self: DocIdentityView, source: u64) !void {
        _ = try self.checked(source) orelse return error.MetadataSnapshotUnavailable;
    }

    pub fn validateMerge(self: DocIdentityView, donor: u64, receiver: u64, allow_reassignment: bool) !void {
        // A known conflict on either side takes precedence over waiting
        // for the other side, even when reassignment was requested.
        const left = try self.checked(donor);
        const right = try self.checked(receiver);
        if (left == null or right == null) return error.MetadataSnapshotUnavailable;
        if (allow_reassignment or !runtimeDocIdentityHasOrdinalRows(left.?) or !runtimeDocIdentityHasOrdinalRows(right.?)) return;
        if (!runtimeDocIdentitySameNamespace(left.?, right.?)) return error.DocIdentityNamespaceMismatch;
    }
};

fn validateSplitIntentDocIdentity(current: metadata_reconciler.CurrentMetadataState, intent: table_manager.SplitIntent) !void {
    DocIdentityView.init(intent.table_id, &current).validateSplit(intent.source_group_id) catch |err| return beforeTopologyIntent(err);
}

fn validateMergeIntentDocIdentity(current: metadata_reconciler.CurrentMetadataState, intent: table_manager.MergeIntent) !void {
    DocIdentityView.init(intent.table_id, &current).validateMerge(
        intent.donor_group_id,
        intent.receiver_group_id,
        intent.allow_doc_identity_reassignment,
    ) catch |err| return beforeTopologyIntent(err);
}

pub fn normalizeMergeIntentDocIdentity(
    current: metadata_reconciler.CurrentMetadataState,
    intent: table_manager.MergeIntent,
    requires_reassignment: bool,
) !table_manager.MergeIntent {
    try validateMergeIntentDocIdentity(current, intent);
    if (intent.allow_doc_identity_reassignment or !requires_reassignment) return intent;

    // A merge approved by the runtime guard may still join distinct committed
    // range identities. Record that reassignment so the durable contract
    // explicitly identifies which namespace wins.
    var normalized = intent;
    normalized.allow_doc_identity_reassignment = true;
    return normalized;
}

fn runtimeDocIdentityHasOrdinalRows(stats: table_manager.RuntimeDocIdentityStatusReport) bool {
    return stats.next_ordinal != 1 or
        stats.allocated_ordinals != 0 or
        stats.state_rows != 0 or
        stats.live_ordinals != 0 or
        stats.tombstone_ordinals != 0;
}

fn runtimeDocIdentitySameNamespace(
    left: table_manager.RuntimeDocIdentityStatusReport,
    right: table_manager.RuntimeDocIdentityStatusReport,
) bool {
    return left.namespace_table_id == right.namespace_table_id and
        left.namespace_shard_id == right.namespace_shard_id and
        left.namespace_range_id == right.namespace_range_id;
}

test "table workflow doc identity guards reject active transition intents" {
    var left = metadata_reconciler.MergedGroupStatus{
        .group_id = 91,
        .doc_identity_reassignment_active = true,
        .doc_identity = .{
            .namespace_table_id = 9,
            .namespace_shard_id = 91,
            .namespace_range_id = 9001,
            .next_ordinal = 12,
            .allocated_ordinals = 11,
        },
    };
    const right = metadata_reconciler.MergedGroupStatus{
        .group_id = 92,
        .doc_identity = .{
            .namespace_table_id = 9,
            .namespace_shard_id = 92,
            .namespace_range_id = 9002,
            .next_ordinal = 7,
            .allocated_ordinals = 6,
        },
    };
    var statuses = [_]metadata_reconciler.MergedGroupStatus{ left, right };
    var current = metadata_reconciler.CurrentMetadataState{ .merged_group_statuses = &statuses };

    var pending: metadata_reconciler.CurrentMetadataState = .{
        .ranges = &.{.{ .table_id = 9, .group_id = 93, .range_id = 9003, .start_key = "a", .end_key = "z" }},
        .merged_group_statuses = &.{right},
    };
    const split = table_manager.SplitIntent{
        .table_id = 9,
        .source_group_id = 93,
        .destination_group_id = 94,
        .transition_id = 1,
        .split_key = "doc:m",
    };
    try std.testing.expectError(error.MetadataMutationNotApplied, validateSplitIntentDocIdentity(pending, split));
    try std.testing.expectError(error.MetadataMutationNotApplied, validateMergeIntentDocIdentity(pending, .{
        .transition_id = 2,
        .table_id = 9,
        .donor_group_id = 92,
        .receiver_group_id = 93,
        .allow_doc_identity_reassignment = true,
    }));
    pending.merged_group_statuses = &.{left};
    try std.testing.expectError(error.DocIdentityNamespaceMismatch, validateMergeIntentDocIdentity(pending, .{
        .transition_id = 2,
        .table_id = 9,
        .donor_group_id = 93,
        .receiver_group_id = 91,
        .allow_doc_identity_reassignment = true,
    }));
    pending.ranges = &.{.{ .table_id = 8, .group_id = 93, .range_id = 8003, .start_key = "a", .end_key = "z" }};
    try std.testing.expectError(error.DocIdentityNamespaceMismatch, validateSplitIntentDocIdentity(pending, split));

    try std.testing.expectError(error.DocIdentityNamespaceMismatch, validateSplitIntentDocIdentity(current, .{
        .transition_id = 0,
        .table_id = 9,
        .source_group_id = 93,
        .destination_group_id = 94,
        .split_key = "doc:m",
    }));
    try std.testing.expectError(error.DocIdentityNamespaceMismatch, validateSplitIntentDocIdentity(current, .{
        .transition_id = 1,
        .table_id = 9,
        .source_group_id = 91,
        .destination_group_id = 93,
        .split_key = "doc:m",
    }));
    try std.testing.expectError(error.DocIdentityNamespaceMismatch, validateMergeIntentDocIdentity(current, .{
        .transition_id = 2,
        .table_id = 9,
        .donor_group_id = 92,
        .receiver_group_id = 91,
        .allow_doc_identity_reassignment = true,
    }));

    left.doc_identity_reassignment_active = false;
    statuses = [_]metadata_reconciler.MergedGroupStatus{ left, right };
    current = .{ .merged_group_statuses = &statuses };
    try validateMergeIntentDocIdentity(current, .{
        .transition_id = 3,
        .table_id = 9,
        .donor_group_id = 92,
        .receiver_group_id = 91,
        .allow_doc_identity_reassignment = true,
    });
    try std.testing.expectError(error.DocIdentityNamespaceMismatch, validateMergeIntentDocIdentity(current, .{
        .transition_id = 4,
        .table_id = 9,
        .donor_group_id = 92,
        .receiver_group_id = 91,
    }));
    try std.testing.expectError(error.DocIdentityNamespaceMismatch, validateMergeIntentDocIdentity(current, .{
        .transition_id = 40,
        .table_id = 9,
        .donor_group_id = 92,
        .receiver_group_id = 93,
    }));
    try std.testing.expectError(error.DocIdentityNamespaceMismatch, validateMergeIntentDocIdentity(current, .{
        .transition_id = 41,
        .table_id = 9,
        .donor_group_id = 92,
        .receiver_group_id = 93,
        .allow_doc_identity_reassignment = true,
    }));

    statuses[0].doc_identity.ordinal_capacity_exhausted = true;
    try std.testing.expectError(error.DocIdentityNamespaceMismatch, validateMergeIntentDocIdentity(current, .{
        .transition_id = 42,
        .table_id = 9,
        .donor_group_id = 92,
        .receiver_group_id = 91,
        .allow_doc_identity_reassignment = true,
    }));
    statuses[0].doc_identity.ordinal_capacity_exhausted = false;

    statuses[0].doc_identity.rebuild_required = true;
    try std.testing.expectError(error.DocIdentityNamespaceMismatch, validateSplitIntentDocIdentity(current, .{
        .transition_id = 5,
        .table_id = 9,
        .source_group_id = 91,
        .destination_group_id = 93,
        .split_key = "doc:m",
    }));
    statuses[0].doc_identity.rebuild_required = false;
    statuses[0].doc_identity.ordinal_capacity_exhausted = true;
    try std.testing.expectError(error.DocIdentityNamespaceMismatch, validateSplitIntentDocIdentity(current, .{
        .transition_id = 6,
        .table_id = 9,
        .source_group_id = 91,
        .destination_group_id = 93,
        .split_key = "doc:m",
    }));
}

test "table workflow doc identity lifecycle handles mixed-version transition status" {
    const old_left = metadata_reconciler.MergedGroupStatus{
        .group_id = 101,
        .doc_identity = .{
            .namespace_table_id = 10,
            .namespace_shard_id = 101,
            .namespace_range_id = 1001,
        },
    };
    const old_right = metadata_reconciler.MergedGroupStatus{
        .group_id = 102,
        .doc_identity = .{
            .namespace_table_id = 10,
            .namespace_shard_id = 102,
            .namespace_range_id = 1002,
        },
    };
    var statuses = [_]metadata_reconciler.MergedGroupStatus{ old_left, old_right };
    var current = metadata_reconciler.CurrentMetadataState{ .merged_group_statuses = &statuses };

    try validateSplitIntentDocIdentity(current, .{
        .transition_id = 10,
        .table_id = 10,
        .source_group_id = 101,
        .destination_group_id = 103,
        .split_key = "doc:m",
    });
    try validateMergeIntentDocIdentity(current, .{
        .transition_id = 11,
        .table_id = 10,
        .donor_group_id = 102,
        .receiver_group_id = 101,
    });
    const normalized = try normalizeMergeIntentDocIdentity(current, .{
        .transition_id = 11,
        .table_id = 10,
        .donor_group_id = 102,
        .receiver_group_id = 101,
    }, true);
    try std.testing.expect(normalized.allow_doc_identity_reassignment);

    try std.testing.expectError(error.DocIdentityNamespaceMismatch, validateSplitIntentDocIdentity(.{ .merged_group_statuses = &.{} }, .{
        .transition_id = 12,
        .table_id = 10,
        .source_group_id = 101,
        .destination_group_id = 103,
        .split_key = "doc:m",
    }));
    try std.testing.expectError(error.DocIdentityNamespaceMismatch, validateMergeIntentDocIdentity(.{ .merged_group_statuses = &.{old_left} }, .{
        .transition_id = 13,
        .table_id = 10,
        .donor_group_id = 102,
        .receiver_group_id = 101,
        .allow_doc_identity_reassignment = true,
    }));

    statuses = [_]metadata_reconciler.MergedGroupStatus{
        .{
            .group_id = 101,
            .doc_identity = .{
                .namespace_table_id = 10,
                .namespace_shard_id = 101,
                .namespace_range_id = 1001,
                .allocated_ordinals = 1,
            },
        },
        .{
            .group_id = 102,
            .doc_identity = .{
                .namespace_table_id = 10,
                .namespace_shard_id = 102,
                .namespace_range_id = 1002,
                .allocated_ordinals = 1,
            },
        },
    };
    current = .{ .merged_group_statuses = &statuses };
    try std.testing.expectError(error.DocIdentityNamespaceMismatch, validateMergeIntentDocIdentity(current, .{
        .transition_id = 14,
        .table_id = 10,
        .donor_group_id = 102,
        .receiver_group_id = 101,
    }));
    try validateMergeIntentDocIdentity(current, .{
        .transition_id = 15,
        .table_id = 10,
        .donor_group_id = 102,
        .receiver_group_id = 101,
        .allow_doc_identity_reassignment = true,
    });

    statuses[1].doc_identity.rebuild_required = true;
    try std.testing.expectError(error.DocIdentityNamespaceMismatch, validateMergeIntentDocIdentity(current, .{
        .transition_id = 16,
        .table_id = 10,
        .donor_group_id = 102,
        .receiver_group_id = 101,
        .allow_doc_identity_reassignment = true,
    }));
}

fn findPlacementIntent(
    intents: []const raft_reconciler.PlacementIntent,
    group_id: u64,
    local_node_id: u64,
) ?raft_reconciler.PlacementIntent {
    for (intents) |intent| {
        if (intent.record.group_id == group_id and intent.record.local_node_id == local_node_id) return intent;
    }
    return null;
}

fn placementIntentsEqual(a: raft_reconciler.PlacementIntent, b: raft_reconciler.PlacementIntent) bool {
    return a.record.group_id == b.record.group_id and
        a.record.replica_id == b.record.replica_id and
        a.record.local_node_id == b.record.local_node_id and
        a.record.metadata_version == b.record.metadata_version and
        a.record.bootstrap_mode == b.record.bootstrap_mode and
        optionalBytesEqual(
            if (a.record.snapshot_bootstrap) |record| record.snapshot_id else null,
            if (b.record.snapshot_bootstrap) |record| record.snapshot_id else null,
        ) and
        optionalBytesEqual(
            if (a.record.backup_restore_bootstrap) |record| record.snapshot_path else null,
            if (b.record.backup_restore_bootstrap) |record| record.snapshot_path else null,
        ) and
        std.mem.eql(u64, a.peer_node_ids, b.peer_node_ids);
}

fn optionalBytesEqual(a: ?[]const u8, b: ?[]const u8) bool {
    if (a == null and b == null) return true;
    if (a == null or b == null) return false;
    return std.mem.eql(u8, a.?, b.?);
}

test "table workflow can build desired topology through the control loop seam" {
    const FakeService = struct {
        table_upserts: usize = 0,
        range_upserts: usize = 0,
        batch_applies: usize = 0,
        lease_checks: usize = 0,
        read_cuts: usize = 0,
        read_cut_error: ?anyerror = null,
        catalog_locked: bool = false,

        pub fn ensureCatalogWorkflowLease(self: *@This()) !void {
            std.debug.assert(!self.catalog_locked);
            self.lease_checks += 1;
        }

        pub fn ensureReconciliationPlacementReadCut(self: *@This()) !void {
            if (self.catalog_locked) return error.ReadCutUnderCatalogLock;
            self.read_cuts += 1;
            if (self.read_cut_error) |err| return err;
        }

        pub fn lockCatalogMutation(self: *@This()) void {
            std.debug.assert(!self.catalog_locked);
            self.catalog_locked = true;
        }

        pub fn unlockCatalogMutation(self: *@This()) void {
            std.debug.assert(self.catalog_locked);
            self.catalog_locked = false;
        }

        pub fn listProjectedTables(self: *@This(), alloc: std.mem.Allocator) ![]table_manager.TableRecord {
            std.debug.assert(self.catalog_locked);
            return try alloc.alloc(table_manager.TableRecord, 0);
        }

        pub fn freeProjectedTables(_: *@This(), alloc: std.mem.Allocator, records: []table_manager.TableRecord) void {
            alloc.free(records);
        }

        pub fn listProjectedRanges(self: *@This(), alloc: std.mem.Allocator) ![]table_manager.RangeRecord {
            std.debug.assert(self.catalog_locked);
            return try alloc.alloc(table_manager.RangeRecord, 0);
        }

        pub fn freeProjectedRanges(_: *@This(), alloc: std.mem.Allocator, records: []table_manager.RangeRecord) void {
            alloc.free(records);
        }

        pub fn listProjectedPlacementIntents(_: *@This(), alloc: std.mem.Allocator) ![]raft_reconciler.PlacementIntent {
            return try alloc.alloc(raft_reconciler.PlacementIntent, 0);
        }

        pub fn freeProjectedPlacementIntents(_: *@This(), alloc: std.mem.Allocator, intents: []raft_reconciler.PlacementIntent) void {
            alloc.free(intents);
        }

        pub fn listProjectedSplitTransitions(_: *@This(), alloc: std.mem.Allocator) ![]@import("transition_state.zig").SplitTransitionRecord {
            return try alloc.alloc(@import("transition_state.zig").SplitTransitionRecord, 0);
        }

        pub fn freeProjectedSplitTransitions(_: *@This(), alloc: std.mem.Allocator, records: []@import("transition_state.zig").SplitTransitionRecord) void {
            alloc.free(records);
        }

        pub fn listProjectedMergeTransitions(_: *@This(), alloc: std.mem.Allocator) ![]@import("transition_state.zig").MergeTransitionRecord {
            return try alloc.alloc(@import("transition_state.zig").MergeTransitionRecord, 0);
        }

        pub fn freeProjectedMergeTransitions(_: *@This(), alloc: std.mem.Allocator, records: []@import("transition_state.zig").MergeTransitionRecord) void {
            alloc.free(records);
        }

        pub fn observeSplitTransition(_: *@This(), _: u64) !?@import("transition_state.zig").SplitObservation {
            return null;
        }

        pub fn observeMergeTransition(_: *@This(), _: u64) !?@import("transition_state.zig").MergeObservation {
            return null;
        }

        pub fn applyReconciliationPlanAndWaitAppliedWithContext(
            self: *@This(),
            plan: *const @import("reconciler.zig").ReconciliationPlan,
            request: api_operation.RequestContext,
        ) !void {
            try request.ensureActive();
            try self.applyReconciliationPlan(plan);
            self.batch_applies += 1;
        }

        pub fn applyReconciliationPlan(
            self: *@This(),
            plan: *const @import("reconciler.zig").ReconciliationPlan,
        ) !void {
            std.debug.assert(self.catalog_locked);
            self.table_upserts += plan.table_upserts.len;
            self.range_upserts += plan.range_upserts.len;
        }
    };

    var workflow = TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    var fake = FakeService{};

    const summary = try workflow.createTable(&fake, .{
        .table_id = 55,
        .name = "docs",
        .desired_replica_count = 3,
        .min_ranges = 1,
    }, .{
        .group_id = 5501,
        .table_id = 55,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    try std.testing.expectEqual(@as(usize, 1), summary.table_upserts);
    try std.testing.expectEqual(@as(usize, 1), summary.range_upserts);
    try std.testing.expectEqual(@as(usize, 1), fake.table_upserts);
    try std.testing.expectEqual(@as(usize, 1), fake.range_upserts);
    try std.testing.expectEqual(@as(usize, 1), fake.batch_applies);
    try std.testing.expectEqual(@as(usize, 1), fake.lease_checks);
    try std.testing.expectEqual(@as(usize, 0), fake.read_cuts);
    try std.testing.expect(!fake.catalog_locked);

    fake.read_cut_error = error.InjectedReadCutTimeout;
    try std.testing.expectError(error.InjectedReadCutTimeout, workflow.addRange(&fake, .{
        .group_id = 5502,
        .table_id = 55,
        .start_key = "doc:z",
    }));
    try std.testing.expectError(error.InjectedReadCutTimeout, workflow.requestSplit(&fake, .{
        .transition_id = 1,
        .table_id = 55,
        .source_group_id = 5501,
        .destination_group_id = 5502,
        .split_key = "doc:m",
    }));
    try std.testing.expectError(error.InjectedReadCutTimeout, workflow.requestMerge(&fake, .{
        .transition_id = 2,
        .table_id = 55,
        .donor_group_id = 5501,
        .receiver_group_id = 5502,
    }));
    try std.testing.expectEqual(@as(usize, 3), fake.read_cuts);
    try std.testing.expect(!fake.catalog_locked);
}

test "table workflow create preserves existing projected topology" {
    const FakeService = struct {
        table_upserts: usize = 0,
        range_upserts: usize = 0,
        table_removals: usize = 0,
        range_removals: usize = 0,

        pub fn listProjectedTables(_: *@This(), alloc: std.mem.Allocator) ![]table_manager.TableRecord {
            const records = try alloc.alloc(table_manager.TableRecord, 1);
            records[0] = .{
                .table_id = 7,
                .name = try alloc.dupe(u8, "docs"),
                .description = try alloc.dupe(u8, ""),
                .schema_json = try alloc.dupe(u8, ""),
                .read_schema_json = try alloc.dupe(u8, ""),
                .indexes_json = try alloc.dupe(u8, ""),
                .replication_sources_json = try alloc.dupe(u8, ""),
                .placement_role = try alloc.dupe(u8, "data"),
            };
            return records;
        }

        pub fn freeProjectedTables(_: *@This(), alloc: std.mem.Allocator, records: []table_manager.TableRecord) void {
            for (records) |record| table_manager.freeTable(alloc, record);
            alloc.free(records);
        }

        pub fn listProjectedRanges(_: *@This(), alloc: std.mem.Allocator) ![]table_manager.RangeRecord {
            const records = try alloc.alloc(table_manager.RangeRecord, 1);
            records[0] = .{
                .group_id = 7001,
                .table_id = 7,
                .start_key = try alloc.dupe(u8, ""),
                .end_key = null,
            };
            return records;
        }

        pub fn freeProjectedRanges(_: *@This(), alloc: std.mem.Allocator, records: []table_manager.RangeRecord) void {
            for (records) |record| table_manager.freeRange(alloc, record);
            alloc.free(records);
        }

        pub fn listProjectedPlacementIntents(_: *@This(), alloc: std.mem.Allocator) ![]raft_reconciler.PlacementIntent {
            return try alloc.alloc(raft_reconciler.PlacementIntent, 0);
        }

        pub fn freeProjectedPlacementIntents(_: *@This(), alloc: std.mem.Allocator, intents: []raft_reconciler.PlacementIntent) void {
            alloc.free(intents);
        }

        pub fn listProjectedSplitTransitions(_: *@This(), alloc: std.mem.Allocator) ![]@import("transition_state.zig").SplitTransitionRecord {
            return try alloc.alloc(@import("transition_state.zig").SplitTransitionRecord, 0);
        }

        pub fn freeProjectedSplitTransitions(_: *@This(), alloc: std.mem.Allocator, records: []@import("transition_state.zig").SplitTransitionRecord) void {
            alloc.free(records);
        }

        pub fn listProjectedMergeTransitions(_: *@This(), alloc: std.mem.Allocator) ![]@import("transition_state.zig").MergeTransitionRecord {
            return try alloc.alloc(@import("transition_state.zig").MergeTransitionRecord, 0);
        }

        pub fn freeProjectedMergeTransitions(_: *@This(), alloc: std.mem.Allocator, records: []@import("transition_state.zig").MergeTransitionRecord) void {
            alloc.free(records);
        }

        pub fn observeSplitTransition(_: *@This(), _: u64) !?@import("transition_state.zig").SplitObservation {
            return null;
        }

        pub fn observeMergeTransition(_: *@This(), _: u64) !?@import("transition_state.zig").MergeObservation {
            return null;
        }

        pub fn applyReconciliationPlan(self: *@This(), plan: *const @import("reconciler.zig").ReconciliationPlan) !void {
            self.table_upserts += plan.table_upserts.len;
            self.range_upserts += plan.range_upserts.len;
            self.table_removals += plan.table_removals.len;
            self.range_removals += plan.range_removals.len;
        }
    };

    var workflow = TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    var fake = FakeService{};

    _ = try workflow.createTable(&fake, .{
        .table_id = 8,
        .name = "logs",
        .placement_role = "data",
    }, .{
        .group_id = 8001,
        .table_id = 8,
        .start_key = "",
        .end_key = null,
    });

    try std.testing.expectEqual(@as(usize, 1), fake.table_upserts);
    try std.testing.expectEqual(@as(usize, 1), fake.range_upserts);
    try std.testing.expectEqual(@as(usize, 0), fake.table_removals);
    try std.testing.expectEqual(@as(usize, 0), fake.range_removals);
}

test "table workflow can remove a table topology from desired state" {
    const FakeService = struct {
        table_removals: usize = 0,
        range_removals: usize = 0,

        pub fn listProjectedTables(_: *@This(), alloc: std.mem.Allocator) ![]table_manager.TableRecord {
            const out = try alloc.alloc(table_manager.TableRecord, 1);
            out[0] = .{
                .table_id = 9,
                .name = try alloc.dupe(u8, "docs"),
                .placement_role = try alloc.dupe(u8, "data"),
            };
            return out;
        }

        pub fn freeProjectedTables(_: *@This(), alloc: std.mem.Allocator, records: []table_manager.TableRecord) void {
            for (records) |record| {
                alloc.free(record.name);
                alloc.free(record.placement_role);
            }
            alloc.free(records);
        }

        pub fn listProjectedRanges(_: *@This(), alloc: std.mem.Allocator) ![]table_manager.RangeRecord {
            const out = try alloc.alloc(table_manager.RangeRecord, 2);
            out[0] = .{ .group_id = 901, .table_id = 9, .start_key = try alloc.dupe(u8, "doc:a"), .end_key = try alloc.dupe(u8, "doc:m") };
            out[1] = .{ .group_id = 902, .table_id = 9, .start_key = try alloc.dupe(u8, "doc:m"), .end_key = try alloc.dupe(u8, "doc:z") };
            return out;
        }

        pub fn freeProjectedRanges(_: *@This(), alloc: std.mem.Allocator, records: []table_manager.RangeRecord) void {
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

        pub fn listProjectedSplitTransitions(_: *@This(), alloc: std.mem.Allocator) ![]@import("transition_state.zig").SplitTransitionRecord {
            return try alloc.alloc(@import("transition_state.zig").SplitTransitionRecord, 0);
        }

        pub fn freeProjectedSplitTransitions(_: *@This(), alloc: std.mem.Allocator, records: []@import("transition_state.zig").SplitTransitionRecord) void {
            alloc.free(records);
        }

        pub fn listProjectedMergeTransitions(_: *@This(), alloc: std.mem.Allocator) ![]@import("transition_state.zig").MergeTransitionRecord {
            return try alloc.alloc(@import("transition_state.zig").MergeTransitionRecord, 0);
        }

        pub fn freeProjectedMergeTransitions(_: *@This(), alloc: std.mem.Allocator, records: []@import("transition_state.zig").MergeTransitionRecord) void {
            alloc.free(records);
        }

        pub fn observeSplitTransition(_: *@This(), _: u64) !?@import("transition_state.zig").SplitObservation {
            return null;
        }

        pub fn observeMergeTransition(_: *@This(), _: u64) !?@import("transition_state.zig").MergeObservation {
            return null;
        }

        pub fn applyReconciliationPlan(self: *@This(), plan: *const @import("reconciler.zig").ReconciliationPlan) !void {
            self.table_removals += plan.table_removals.len;
            self.range_removals += plan.range_removals.len;
        }
    };

    var workflow = TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    var fake = FakeService{};
    try workflow.bootstrapDesiredFromCommitted(&fake);
    const summary = try workflow.dropTable(&fake, 9);
    try std.testing.expectEqual(@as(usize, 1), summary.table_removals);
    try std.testing.expectEqual(@as(usize, 2), summary.range_removals);
    try std.testing.expectEqual(@as(usize, 1), fake.table_removals);
    try std.testing.expectEqual(@as(usize, 2), fake.range_removals);
}

test "table workflow can reconcile projected local placement intents" {
    const FakeService = struct {
        alloc: std.mem.Allocator,
        intents: std.ArrayListUnmanaged(raft_reconciler.PlacementIntent) = .empty,
        last_expected_version_fence: ?u64 = null,

        pub fn deinit(self: *@This()) void {
            for (self.intents.items) |intent| if (intent.peer_node_ids.len > 0) self.alloc.free(intent.peer_node_ids);
            self.intents.deinit(self.alloc);
        }

        pub fn listProjectedPlacementIntents(self: *@This(), alloc: std.mem.Allocator) ![]raft_reconciler.PlacementIntent {
            const out = try alloc.alloc(raft_reconciler.PlacementIntent, self.intents.items.len);
            errdefer alloc.free(out);
            for (self.intents.items, 0..) |intent, i| {
                out[i] = .{
                    .record = intent.record,
                    .peer_node_ids = if (intent.peer_node_ids.len == 0) &.{} else try alloc.dupe(u64, intent.peer_node_ids),
                };
            }
            return out;
        }

        pub fn freeProjectedPlacementIntents(_: *@This(), alloc: std.mem.Allocator, intents: []raft_reconciler.PlacementIntent) void {
            for (intents) |intent| if (intent.peer_node_ids.len > 0) alloc.free(intent.peer_node_ids);
            alloc.free(intents);
        }

        pub fn listProjectedPlacementVersionFences(
            _: *@This(),
            alloc: std.mem.Allocator,
        ) ![]metadata_reconciler.PlacementVersionFence {
            const fences = try alloc.alloc(metadata_reconciler.PlacementVersionFence, 1);
            fences[0] = .{ .group_id = 1201, .local_node_id = 2, .version = 7 };
            return fences;
        }

        fn upsertReplicaIntent(
            self: *@This(),
            intent: raft_reconciler.PlacementIntent,
            _: ?u64,
            expected_version_fence: u64,
            _: bool,
        ) !void {
            self.last_expected_version_fence = expected_version_fence;
            for (self.intents.items) |*existing| {
                if (existing.record.group_id != intent.record.group_id or existing.record.local_node_id != intent.record.local_node_id) continue;
                if (existing.peer_node_ids.len > 0) self.alloc.free(existing.peer_node_ids);
                existing.* = .{
                    .record = intent.record,
                    .peer_node_ids = if (intent.peer_node_ids.len == 0) &.{} else try self.alloc.dupe(u64, intent.peer_node_ids),
                };
                return;
            }
            try self.intents.append(self.alloc, .{
                .record = intent.record,
                .peer_node_ids = if (intent.peer_node_ids.len == 0) &.{} else try self.alloc.dupe(u64, intent.peer_node_ids),
            });
        }

        fn removeReplicaIntent(self: *@This(), group_id: u64, local_node_id: u64, _: u64) !void {
            var i: usize = 0;
            while (i < self.intents.items.len) : (i += 1) {
                const intent = self.intents.items[i];
                if (intent.record.group_id != group_id or intent.record.local_node_id != local_node_id) continue;
                if (intent.peer_node_ids.len > 0) self.alloc.free(intent.peer_node_ids);
                _ = self.intents.orderedRemove(i);
                return;
            }
        }
    };

    var workflow = TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    try workflow.controlLoop().stateRef().tableManager().upsertTable(.{
        .table_id = 12,
        .name = "docs",
        .desired_replica_count = 3,
    });
    try workflow.controlLoop().stateRef().tableManager().upsertRange(.{
        .group_id = 1201,
        .table_id = 12,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    var fake = FakeService{ .alloc = std.testing.allocator };
    defer fake.deinit();

    const first = try workflow.reconcileLocalPlacementIntents(&fake, std.testing.allocator, 2, &.{ 1, 2, 3 });
    try std.testing.expectEqual(@as(usize, 1), first.upserts);
    try std.testing.expectEqual(@as(usize, 0), first.removals);
    try std.testing.expectEqual(@as(usize, 1), fake.intents.items.len);
    try std.testing.expectEqual(@as(?u64, 7), fake.last_expected_version_fence);

    const second = try workflow.reconcileLocalPlacementIntents(&fake, std.testing.allocator, 2, &.{ 1, 3 });
    try std.testing.expectEqual(@as(usize, 0), second.upserts);
    try std.testing.expectEqual(@as(usize, 1), second.removals);
    try std.testing.expectEqual(@as(usize, 0), fake.intents.items.len);
}
