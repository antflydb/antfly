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
const api_http_client = @import("../api/http_client.zig");
const api_table_catalog = @import("../api/table_catalog.zig");
const api_table_router = @import("../api/table_router.zig");
const metadata_api = @import("../metadata/api.zig");
const metadata_mod = @import("../metadata/domain.zig");
const metadata_transition_state = @import("../metadata/transition_state.zig");
const http_common = @import("transport/http_common.zig");
const shard_ops = @import("shard_ops.zig");

const PrepareSplitSource = @FieldType(metadata_mod.TransitionAction, "prepare_split_source");
const StartSplitSource = @FieldType(metadata_mod.TransitionAction, "start_split_source");
const BootstrapSplitDestination = @FieldType(metadata_mod.TransitionAction, "bootstrap_split_destination");
const CatchUpSplitDestination = @FieldType(metadata_mod.TransitionAction, "catch_up_split_destination");
const FinalizeSplitSource = @FieldType(metadata_mod.TransitionAction, "finalize_split_source");
const RollbackSplit = @FieldType(metadata_mod.TransitionAction, "rollback_split");
const AcceptMergeReceiver = @FieldType(metadata_mod.TransitionAction, "accept_merge_receiver");
const CatchUpMergeReceiver = @FieldType(metadata_mod.TransitionAction, "catch_up_merge_receiver");
const FinalizeMerge = @FieldType(metadata_mod.TransitionAction, "finalize_merge");
const RollbackMerge = @FieldType(metadata_mod.TransitionAction, "rollback_merge");
const test_transition_table_contract: metadata_mod.TransitionTableContract = .{
    .table_id = 1,
    .table_name = "docs",
    .indexes_json = "{}",
    .source_identity = .{ .shard_id = 1, .range_id = 1 },
    .target_identity = .{ .shard_id = 1, .range_id = 1 },
};

pub const GroupTransitionReadinessSource = struct {
    ptr: *anyopaque,
    readiness: *const fn (
        ptr: *anyopaque,
        group_id: u64,
    ) anyerror!metadata_transition_state.StablePlacementReadiness,

    pub fn get(self: @This(), group_id: u64) !metadata_transition_state.StablePlacementReadiness {
        return try self.readiness(self.ptr, group_id);
    }
};

pub const HostedShardOperationAdapter = struct {
    alloc: std.mem.Allocator,
    catalog: api_table_catalog.CatalogSource,
    router: api_table_router.HostedGroupRouter,
    data_router: api_table_router.HostedGroupRouter,
    executor: http_common.RequestExecutor,
    readiness: GroupTransitionReadinessSource,
    local_ops: ?shard_ops.ShardOperationAdapter = null,
    internal_service_secret: ?[]const u8 = null,
    internal_service_issuer: ?[]const u8 = null,

    pub fn init(
        alloc: std.mem.Allocator,
        catalog: api_table_catalog.CatalogSource,
        router: api_table_router.HostedGroupRouter,
        executor: http_common.RequestExecutor,
        readiness: GroupTransitionReadinessSource,
        local_ops: ?shard_ops.ShardOperationAdapter,
    ) HostedShardOperationAdapter {
        return initWithRouters(alloc, catalog, router, router, executor, readiness, local_ops);
    }

    pub fn withInternalServiceAuth(self: *HostedShardOperationAdapter, secret: ?[]const u8, issuer: ?[]const u8) *HostedShardOperationAdapter {
        self.internal_service_secret = secret;
        self.internal_service_issuer = issuer;
        return self;
    }

    fn httpClient(self: *HostedShardOperationAdapter) api_http_client.ApiHttpClient {
        var client = api_http_client.ApiHttpClient.init(self.alloc, self.executor);
        _ = client.withInternalServiceAuth(self.internal_service_secret, self.internal_service_issuer);
        return client;
    }

    pub fn initWithRouters(
        alloc: std.mem.Allocator,
        catalog: api_table_catalog.CatalogSource,
        placement_router: api_table_router.HostedGroupRouter,
        data_router: api_table_router.HostedGroupRouter,
        executor: http_common.RequestExecutor,
        readiness: GroupTransitionReadinessSource,
        local_ops: ?shard_ops.ShardOperationAdapter,
    ) HostedShardOperationAdapter {
        return .{
            .alloc = alloc,
            .catalog = catalog,
            .router = placement_router,
            .data_router = data_router,
            .executor = executor,
            .readiness = readiness,
            .local_ops = local_ops,
        };
    }

    pub fn adapter(self: *HostedShardOperationAdapter) shard_ops.ShardOperationAdapter {
        return .{
            .ptr = self,
            .vtable = &.{
                .observe_split = observeSplit,
                .observe_merge = observeMerge,
                .prepare_split_source = prepareSplitSource,
                .start_split_source = startSplitSource,
                .bootstrap_split_destination = bootstrapSplitDestination,
                .catch_up_split_destination = catchUpSplitDestination,
                .finalize_split_source = finalizeSplitSource,
                .rollback_split = rollbackSplit,
                .accept_merge_receiver = acceptMergeReceiver,
                .catch_up_merge_receiver = catchUpMergeReceiver,
                .finalize_merge = finalizeMerge,
                .rollback_merge = rollbackMerge,
            },
        };
    }

    fn observeSplit(ptr: *anyopaque, _: u64, record: metadata_transition_state.SplitTransitionRecord) !metadata_transition_state.SplitObservation {
        const self: *HostedShardOperationAdapter = @ptrCast(@alignCast(ptr));
        return try self.observeSplitRouted(record);
    }

    fn observeMerge(ptr: *anyopaque, _: u64, record: metadata_transition_state.MergeTransitionRecord) !metadata_transition_state.MergeObservation {
        const self: *HostedShardOperationAdapter = @ptrCast(@alignCast(ptr));
        return try self.observeMergeRouted(record);
    }

    fn prepareSplitSource(ptr: *anyopaque, _: u64, op: PrepareSplitSource) !void {
        const self: *HostedShardOperationAdapter = @ptrCast(@alignCast(ptr));
        try self.executeRouted(self.data_router, op.source_group_id, .{ .prepare_split_source = op });
    }

    fn startSplitSource(ptr: *anyopaque, _: u64, op: StartSplitSource) !void {
        const self: *HostedShardOperationAdapter = @ptrCast(@alignCast(ptr));
        try self.executeRouted(self.data_router, op.source_group_id, .{ .start_split_source = op });
    }

    fn bootstrapSplitDestination(ptr: *anyopaque, _: u64, op: BootstrapSplitDestination) !void {
        const self: *HostedShardOperationAdapter = @ptrCast(@alignCast(ptr));
        try self.requireGroupReadyForTransition(op.destination_group_id);
        try self.executeRouted(self.data_router, op.source_group_id, .{ .bootstrap_split_destination = op });
    }

    fn catchUpSplitDestination(ptr: *anyopaque, _: u64, op: CatchUpSplitDestination) !void {
        const self: *HostedShardOperationAdapter = @ptrCast(@alignCast(ptr));
        try self.requireGroupReadyForTransition(op.destination_group_id);
        try self.executeRouted(self.data_router, op.source_group_id, .{ .catch_up_split_destination = op });
    }

    fn finalizeSplitSource(ptr: *anyopaque, _: u64, op: FinalizeSplitSource) !void {
        const self: *HostedShardOperationAdapter = @ptrCast(@alignCast(ptr));
        try self.executeRouted(self.data_router, op.source_group_id, .{ .finalize_split_source = op });
    }

    fn rollbackSplit(ptr: *anyopaque, _: u64, op: RollbackSplit) !void {
        const self: *HostedShardOperationAdapter = @ptrCast(@alignCast(ptr));
        try self.executeRouted(self.data_router, op.source_group_id, .{ .rollback_split = op });
    }

    fn acceptMergeReceiver(ptr: *anyopaque, _: u64, op: AcceptMergeReceiver) !void {
        const self: *HostedShardOperationAdapter = @ptrCast(@alignCast(ptr));
        try self.executeRouted(self.data_router, op.donor_group_id, .{ .accept_merge_receiver = op });
    }

    fn catchUpMergeReceiver(ptr: *anyopaque, _: u64, op: CatchUpMergeReceiver) !void {
        const self: *HostedShardOperationAdapter = @ptrCast(@alignCast(ptr));
        try self.executeRouted(self.data_router, op.donor_group_id, .{ .catch_up_merge_receiver = op });
    }

    fn finalizeMerge(ptr: *anyopaque, _: u64, op: FinalizeMerge) !void {
        const self: *HostedShardOperationAdapter = @ptrCast(@alignCast(ptr));
        try self.executeRouted(self.data_router, op.donor_group_id, .{ .finalize_merge = op });
    }

    fn rollbackMerge(ptr: *anyopaque, _: u64, op: RollbackMerge) !void {
        const self: *HostedShardOperationAdapter = @ptrCast(@alignCast(ptr));
        try self.executeRouted(self.data_router, op.donor_group_id, .{ .rollback_merge = op });
    }

    fn observeSplitRouted(self: *HostedShardOperationAdapter, record: metadata_transition_state.SplitTransitionRecord) !metadata_transition_state.SplitObservation {
        var route = (try api_table_router.resolveGroupRoute(self.alloc, self.catalog, self.data_router, record.source_group_id, .prefer_leader)) orelse return error.UnknownGroup;
        defer route.deinit(self.alloc);
        const attempted_node_id = switch (route) {
            .local => self.data_router.localNodeId(),
            .remote => |remote| remote.node_id,
        };
        const preferred_error: anyerror = preferred: switch (route) {
            .local => {
                const local_ops = self.local_ops orelse return error.UnsupportedOperation;
                var observation = local_ops.observeSplit(record) catch |err| {
                    if (!isLeaderRediscoveryError(err)) return err;
                    break :preferred err;
                };
                observation.source_local_leader = true;
                return observation;
            },
            .remote => |remote| {
                var client = self.httpClient();
                return client.fetchGroupShardObserveSplit(remote.base_uri, record.source_group_id, record) catch |err| {
                    if (!isLeaderRediscoveryError(err)) return err;
                    break :preferred err;
                };
            },
        };
        return self.observeSplitFromCandidates(record, attempted_node_id) catch |err| {
            if (isLeaderRediscoveryError(err)) return preferred_error;
            return err;
        };
    }

    fn observeMergeRouted(self: *HostedShardOperationAdapter, record: metadata_transition_state.MergeTransitionRecord) !metadata_transition_state.MergeObservation {
        var route = (try api_table_router.resolveGroupRoute(self.alloc, self.catalog, self.data_router, record.donor_group_id, .prefer_leader)) orelse return error.UnknownGroup;
        defer route.deinit(self.alloc);
        const attempted_node_id = switch (route) {
            .local => self.data_router.localNodeId(),
            .remote => |remote| remote.node_id,
        };
        const preferred_error: anyerror = preferred: switch (route) {
            .local => {
                const local_ops = self.local_ops orelse return error.UnsupportedOperation;
                var observation = local_ops.observeMerge(record) catch |err| {
                    if (!isLeaderRediscoveryError(err)) return err;
                    break :preferred err;
                };
                observation.donor_local_leader = true;
                return observation;
            },
            .remote => |remote| {
                var client = self.httpClient();
                return client.fetchGroupShardObserveMerge(remote.base_uri, record.donor_group_id, record) catch |err| {
                    if (!isLeaderRediscoveryError(err)) return err;
                    break :preferred err;
                };
            },
        };
        return self.observeMergeFromCandidates(record, attempted_node_id) catch |err| {
            if (isLeaderRediscoveryError(err)) return preferred_error;
            return err;
        };
    }

    fn executeRouted(self: *HostedShardOperationAdapter, router: api_table_router.HostedGroupRouter, group_id: u64, action: metadata_mod.TransitionAction) !void {
        var route = (try api_table_router.resolveGroupRoute(self.alloc, self.catalog, router, group_id, .prefer_leader)) orelse return error.UnknownGroup;
        defer route.deinit(self.alloc);
        const attempted_node_id = switch (route) {
            .local => router.localNodeId(),
            .remote => |remote| remote.node_id,
        };
        switch (route) {
            .local => {
                const local_ops = self.local_ops orelse return error.UnsupportedOperation;
                local_ops.execute(action) catch |err| {
                    if (!isLeaderRediscoveryError(err)) return err;
                    logTransitionRouteRetry(group_id, attempted_node_id, action, err);
                    return try self.executeFromCandidates(router, group_id, action, attempted_node_id);
                };
            },
            .remote => |remote| {
                var client = self.httpClient();
                _ = client.fetchGroupShardExecute(remote.base_uri, group_id, action) catch |err| {
                    if (!isLeaderRediscoveryError(err)) return err;
                    logTransitionRouteRetry(group_id, attempted_node_id, action, err);
                    return try self.executeFromCandidates(router, group_id, action, attempted_node_id);
                };
            },
        }
    }

    fn observeSplitFromCandidates(
        self: *HostedShardOperationAdapter,
        record: metadata_transition_state.SplitTransitionRecord,
        attempted_node_id: u64,
    ) !metadata_transition_state.SplitObservation {
        const node_ids = (try self.data_router.groupNodeIds(self.alloc, record.source_group_id)) orelse
            return error.GroupLeaderUnavailable;
        defer self.alloc.free(node_ids);
        for (node_ids) |node_id| {
            if (node_id == attempted_node_id) continue;
            const observation = self.observeSplitAtNode(record, node_id) catch |err| {
                if (isLeaderRediscoveryError(err)) continue;
                return err;
            };
            return observation;
        }
        return error.GroupLeaderUnavailable;
    }

    fn observeSplitAtNode(
        self: *HostedShardOperationAdapter,
        record: metadata_transition_state.SplitTransitionRecord,
        node_id: u64,
    ) !metadata_transition_state.SplitObservation {
        if (node_id == self.data_router.localNodeId()) {
            if (self.data_router.localStatus(record.source_group_id) != .active) return error.UnknownGroup;
            const local_ops = self.local_ops orelse return error.UnsupportedOperation;
            var observation = try local_ops.observeSplit(record);
            observation.source_local_leader = true;
            return observation;
        }
        if (self.data_router.nodeStatus(node_id, record.source_group_id)) |status| {
            if (status != .active) return error.UnknownGroup;
        }
        const base_uri = (try self.data_router.nodeBaseUriForGroup(self.alloc, record.source_group_id, node_id)) orelse
            return error.UnknownGroup;
        defer self.alloc.free(base_uri);
        var client = self.httpClient();
        return try client.fetchGroupShardObserveSplit(base_uri, record.source_group_id, record);
    }

    fn observeMergeFromCandidates(
        self: *HostedShardOperationAdapter,
        record: metadata_transition_state.MergeTransitionRecord,
        attempted_node_id: u64,
    ) !metadata_transition_state.MergeObservation {
        const node_ids = (try self.data_router.groupNodeIds(self.alloc, record.donor_group_id)) orelse
            return error.GroupLeaderUnavailable;
        defer self.alloc.free(node_ids);
        for (node_ids) |node_id| {
            if (node_id == attempted_node_id) continue;
            const observation = self.observeMergeAtNode(record, node_id) catch |err| {
                if (isLeaderRediscoveryError(err)) continue;
                return err;
            };
            return observation;
        }
        return error.GroupLeaderUnavailable;
    }

    fn observeMergeAtNode(
        self: *HostedShardOperationAdapter,
        record: metadata_transition_state.MergeTransitionRecord,
        node_id: u64,
    ) !metadata_transition_state.MergeObservation {
        if (node_id == self.data_router.localNodeId()) {
            if (self.data_router.localStatus(record.donor_group_id) != .active) return error.UnknownGroup;
            const local_ops = self.local_ops orelse return error.UnsupportedOperation;
            var observation = try local_ops.observeMerge(record);
            observation.donor_local_leader = true;
            return observation;
        }
        if (self.data_router.nodeStatus(node_id, record.donor_group_id)) |status| {
            if (status != .active) return error.UnknownGroup;
        }
        const base_uri = (try self.data_router.nodeBaseUriForGroup(self.alloc, record.donor_group_id, node_id)) orelse
            return error.UnknownGroup;
        defer self.alloc.free(base_uri);
        var client = self.httpClient();
        return try client.fetchGroupShardObserveMerge(base_uri, record.donor_group_id, record);
    }

    fn executeFromCandidates(
        self: *HostedShardOperationAdapter,
        router: api_table_router.HostedGroupRouter,
        group_id: u64,
        action: metadata_mod.TransitionAction,
        attempted_node_id: u64,
    ) !void {
        const node_ids = (try router.groupNodeIds(self.alloc, group_id)) orelse return error.GroupLeaderUnavailable;
        defer self.alloc.free(node_ids);
        for (node_ids) |node_id| {
            if (node_id == attempted_node_id) continue;
            self.executeAtNode(router, group_id, action, node_id) catch |err| {
                if (!isLeaderRediscoveryError(err)) return err;
                logTransitionRouteRetry(group_id, node_id, action, err);
                continue;
            };
            return;
        }
        return error.GroupLeaderUnavailable;
    }

    fn executeAtNode(
        self: *HostedShardOperationAdapter,
        router: api_table_router.HostedGroupRouter,
        group_id: u64,
        action: metadata_mod.TransitionAction,
        node_id: u64,
    ) !void {
        if (node_id == router.localNodeId()) {
            if (router.localStatus(group_id) != .active) return error.UnknownGroup;
            const local_ops = self.local_ops orelse return error.UnsupportedOperation;
            return try local_ops.execute(action);
        }
        if (router.nodeStatus(node_id, group_id)) |status| {
            if (status != .active) return error.UnknownGroup;
        }
        const base_uri = (try router.nodeBaseUriForGroup(self.alloc, group_id, node_id)) orelse
            return error.UnknownGroup;
        defer self.alloc.free(base_uri);
        var client = self.httpClient();
        _ = try client.fetchGroupShardExecute(base_uri, group_id, action);
    }

    fn requireGroupReadyForTransition(self: *HostedShardOperationAdapter, group_id: u64) !void {
        const readiness = try self.readiness.get(group_id);
        if (readiness == .ready) return;
        std.log.warn("group transition destination not ready group={} reason={s}", .{
            group_id,
            @tagName(readiness),
        });
        return error.GroupLeaderUnavailable;
    }
};

fn logTransitionRouteRetry(group_id: u64, node_id: u64, action: metadata_mod.TransitionAction, err: anyerror) void {
    std.log.debug("transition route retry group_id={} node_id={} action={s} err={s}", .{
        group_id,
        node_id,
        @tagName(action),
        @errorName(err),
    });
}

fn isLeaderRediscoveryError(err: anyerror) bool {
    return switch (err) {
        error.GroupLeaderUnavailable, error.LeaderUnavailable, error.UnknownGroup => true,
        else => false,
    };
}

test "transition destination requires a stable healthy voter set" {
    const Readiness = struct {
        readiness: metadata_transition_state.StablePlacementReadiness,
        calls: usize = 0,

        fn source(self: *@This()) GroupTransitionReadinessSource {
            return .{ .ptr = self, .readiness = get };
        }

        fn get(
            ptr: *anyopaque,
            group_id: u64,
        ) !metadata_transition_state.StablePlacementReadiness {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(u64, 77), group_id);
            self.calls += 1;
            return self.readiness;
        }
    };

    var readiness = Readiness{ .readiness = .ready };
    var adapter = HostedShardOperationAdapter{
        .alloc = std.testing.allocator,
        .catalog = undefined,
        .router = undefined,
        .data_router = undefined,
        .executor = undefined,
        .readiness = readiness.source(),
    };
    try adapter.requireGroupReadyForTransition(77);
    readiness.readiness = .voter_count_unknown;
    try std.testing.expectError(error.GroupLeaderUnavailable, adapter.requireGroupReadyForTransition(77));
    try std.testing.expectEqual(@as(usize, 2), readiness.calls);
}

pub const HostedShardDbAdapter = struct {
    alloc: std.mem.Allocator,
    catalog: api_table_catalog.CatalogSource,
    router: api_table_router.HostedGroupRouter,
    executor: http_common.RequestExecutor,
    local_db: ?metadata_mod.ShardDbAdapter = null,
    internal_service_secret: ?[]const u8 = null,
    internal_service_issuer: ?[]const u8 = null,

    pub fn init(
        alloc: std.mem.Allocator,
        catalog: api_table_catalog.CatalogSource,
        router: api_table_router.HostedGroupRouter,
        executor: http_common.RequestExecutor,
        local_db: ?metadata_mod.ShardDbAdapter,
    ) HostedShardDbAdapter {
        return .{
            .alloc = alloc,
            .catalog = catalog,
            .router = router,
            .executor = executor,
            .local_db = local_db,
        };
    }

    pub fn withInternalServiceAuth(self: *HostedShardDbAdapter, secret: ?[]const u8, issuer: ?[]const u8) *HostedShardDbAdapter {
        self.internal_service_secret = secret;
        self.internal_service_issuer = issuer;
        return self;
    }

    fn httpClient(self: *HostedShardDbAdapter, alloc: std.mem.Allocator) api_http_client.ApiHttpClient {
        var client = api_http_client.ApiHttpClient.init(alloc, self.executor);
        _ = client.withInternalServiceAuth(self.internal_service_secret, self.internal_service_issuer);
        return client;
    }

    pub fn adapter(self: *HostedShardDbAdapter) metadata_mod.ShardDbAdapter {
        return .{
            .ptr = self,
            .vtable = &.{
                .fetch_median_key = fetchMedianKey,
                .schema_index_ready = schemaIndexReady,
                .activate_index = activateIndex,
            },
        };
    }

    fn fetchMedianKey(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64) !?[]u8 {
        const self: *HostedShardDbAdapter = @ptrCast(@alignCast(ptr));
        var tried_node_ids = std.ArrayListUnmanaged(u64).empty;
        defer tried_node_ids.deinit(self.alloc);

        const preferred_median_key = self.fetchMedianKeyFromResolvedRoute(
            alloc,
            group_id,
            .prefer_leader,
            &tried_node_ids,
        ) catch |err| preferred: {
            if (!isLeaderRediscoveryError(err)) return err;
            break :preferred null;
        };
        if (preferred_median_key) |median_key| {
            return median_key;
        }

        const maybe_node_ids = try self.router.groupNodeIds(self.alloc, group_id);
        const node_ids = maybe_node_ids orelse blk: {
            var snapshot = try self.catalog.adminSnapshot();
            defer self.catalog.freeAdminSnapshot(&snapshot);
            const placements = try metadata_mod.admin.listGroupPlacement(self.alloc, &snapshot, group_id);
            defer metadata_mod.admin.freePlacementRefs(self.alloc, placements);
            var nodes = try std.ArrayListUnmanaged(u64).initCapacity(self.alloc, placements.len);
            errdefer nodes.deinit(self.alloc);
            for (placements) |intent| {
                try nodes.append(self.alloc, intent.record.local_node_id);
            }
            break :blk try nodes.toOwnedSlice(self.alloc);
        };
        defer self.alloc.free(node_ids);

        const local_node_id = self.router.localNodeId();
        if (self.router.localStatus(group_id) == .active and !containsNodeId(tried_node_ids.items, local_node_id)) {
            try tried_node_ids.append(self.alloc, local_node_id);
            if (self.local_db) |local_db| {
                const local_median_key = local_db.fetchMedianKey(alloc, group_id) catch |err| local: {
                    if (!isLeaderRediscoveryError(err)) return err;
                    break :local null;
                };
                if (local_median_key) |median_key| return median_key;
            }
        }

        var saw_candidate = tried_node_ids.items.len > 0;
        for (node_ids) |node_id| {
            if (containsNodeId(tried_node_ids.items, node_id)) continue;
            if (node_id == local_node_id) continue;
            if (self.router.nodeStatus(node_id, group_id)) |status| {
                if (status != .active) continue;
            }
            const base_uri = (try self.router.nodeBaseUriForGroup(self.alloc, group_id, node_id)) orelse continue;
            defer self.alloc.free(base_uri);
            saw_candidate = true;
            var client = self.httpClient(alloc);
            const candidate_median_key = client.fetchGroupDbMedianKey(base_uri, group_id) catch |err| {
                if (isLeaderRediscoveryError(err)) continue;
                return err;
            };
            if (candidate_median_key) |median_key| return median_key;
        }

        return if (saw_candidate) null else error.UnknownGroup;
    }

    fn fetchMedianKeyFromResolvedRoute(
        self: *HostedShardDbAdapter,
        alloc: std.mem.Allocator,
        group_id: u64,
        policy: api_table_router.RoutePolicy,
        tried_node_ids: *std.ArrayListUnmanaged(u64),
    ) !?[]u8 {
        var route = (try api_table_router.resolveGroupRoute(self.alloc, self.catalog, self.router, group_id, policy)) orelse return null;
        defer route.deinit(self.alloc);
        return switch (route) {
            .local => {
                try tried_node_ids.append(self.alloc, self.router.localNodeId());
                const local_db = self.local_db orelse return null;
                return try local_db.fetchMedianKey(alloc, group_id);
            },
            .remote => |remote| {
                try tried_node_ids.append(self.alloc, remote.node_id);
                var client = self.httpClient(alloc);
                return try client.fetchGroupDbMedianKey(remote.base_uri, group_id);
            },
        };
    }

    fn containsNodeId(items: []const u64, node_id: u64) bool {
        for (items) |item| {
            if (item == node_id) return true;
        }
        return false;
    }

    fn schemaIndexReady(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        group_id: u64,
        schema_version: u32,
        read_schema_version: u32,
    ) !bool {
        const self: *HostedShardDbAdapter = @ptrCast(@alignCast(ptr));
        var route = (try api_table_router.resolveGroupRoute(self.alloc, self.catalog, self.router, group_id, .prefer_leader)) orelse return error.UnknownGroup;
        defer route.deinit(self.alloc);
        return switch (route) {
            .local => {
                const local_db = self.local_db orelse return error.UnsupportedOperation;
                return try local_db.schemaIndexReady(alloc, table_name, group_id, schema_version, read_schema_version);
            },
            .remote => return error.UnsupportedOperation,
        };
    }

    fn activateIndex(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        target: metadata_mod.IndexActivationTarget,
    ) !metadata_mod.IndexActivationProgress {
        const self: *HostedShardDbAdapter = @ptrCast(@alignCast(ptr));
        var route = (try api_table_router.resolveGroupRoute(
            self.alloc,
            self.catalog,
            self.router,
            target.group_id,
            .prefer_leader,
        )) orelse return error.UnknownGroup;
        defer route.deinit(self.alloc);
        return switch (route) {
            .local => {
                const local_db = self.local_db orelse return error.UnsupportedOperation;
                return try local_db.activateIndex(alloc, target);
            },
            .remote => |remote| {
                var client = self.httpClient(alloc);
                return try client.activateGroupIndex(remote.base_uri, target);
            },
        };
    }
};

test "hosted shard operation adapter uses local shard ops when preferred leader is local" {
    const metadata_table_manager = @import("../metadata/table_manager.zig");
    const raft_reconciler = @import("reconciler.zig");

    const FakeCatalog = struct {
        fn iface() api_table_catalog.CatalogSource {
            return .{
                .ptr = undefined,
                .vtable = &.{
                    .admin_snapshot = adminSnapshot,
                    .free_admin_snapshot = freeAdminSnapshot,
                },
            };
        }

        fn adminSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
            return .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{
                    .{ .record = .{ .group_id = 77, .replica_id = 1, .local_node_id = 1 } },
                    .{ .record = .{ .group_id = 77, .replica_id = 2, .local_node_id = 2 } },
                })[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };
        }

        fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
    };

    const FakeRouter = struct {
        fn iface(self: *@This()) api_table_router.HostedGroupRouter {
            return .{
                .ptr = self,
                .vtable = &.{
                    .local_node_id = localNodeId,
                    .local_status = localStatus,
                    .group_leader_node_id = groupLeaderNodeId,
                    .node_status = nodeStatus,
                    .node_base_uri = nodeBaseUri,
                },
            };
        }

        fn localNodeId(_: *anyopaque) u64 {
            return 1;
        }

        fn localStatus(_: *anyopaque, group_id: u64) @import("host.zig").HostedReplicaStatus {
            return if (group_id == 77) .active else .absent;
        }

        fn groupLeaderNodeId(_: *anyopaque, group_id: u64, _: api_table_router.RouteBudget) ?u64 {
            return if (group_id == 77) 1 else 2;
        }

        fn nodeStatus(_: *anyopaque, node_id: u64, _: u64, _: api_table_router.RouteBudget) @import("host.zig").HostedReplicaStatus {
            return if (node_id == 1 or node_id == 2) .active else .absent;
        }

        fn nodeBaseUri(_: *anyopaque, _: std.mem.Allocator, _: u64, _: api_table_router.RouteBudget) !?[]u8 {
            return null;
        }
    };

    const FakeShardOps = struct {
        execute_called: bool = false,
        merge_called: bool = false,

        fn adapter(self: *@This()) shard_ops.ShardOperationAdapter {
            return .{
                .ptr = self,
                .vtable = &.{
                    .observe_split = observeSplit,
                    .observe_merge = observeMerge,
                    .prepare_split_source = prepareSplitSource,
                    .start_split_source = noopStartSplitSource,
                    .bootstrap_split_destination = noopBootstrapSplitDestination,
                    .catch_up_split_destination = noopCatchUpSplitDestination,
                    .finalize_split_source = noopFinalizeSplitSource,
                    .rollback_split = noopRollbackSplit,
                    .accept_merge_receiver = acceptMergeReceiver,
                    .catch_up_merge_receiver = noopCatchUpMergeReceiver,
                    .finalize_merge = noopFinalizeMerge,
                    .rollback_merge = noopRollbackMerge,
                },
            };
        }

        fn observeSplit(_: *anyopaque, _: u64, _: metadata_transition_state.SplitTransitionRecord) !metadata_transition_state.SplitObservation {
            return .{
                .status = .{
                    .phase = .cutover_ready,
                    .source_split_phase = .finalizing,
                    .bootstrapped = true,
                    .replay_required = true,
                    .replay_caught_up = true,
                    .cutover_ready = true,
                    .destination_ready_for_reads = true,
                    .source_delta_sequence = 3,
                    .dest_delta_sequence = 3,
                },
            };
        }

        fn observeMerge(_: *anyopaque, _: u64, record: metadata_transition_state.MergeTransitionRecord) !metadata_transition_state.MergeObservation {
            const status = @import("../data/domain.zig").MergeTransitionStatus{
                .phase = .replay_deltas,
                .donor_group_id = record.donor_group_id,
                .receiver_group_id = record.receiver_group_id,
                .receiver_accepts_donor_range = true,
                .bootstrapped = true,
                .replay_required = true,
                .replay_caught_up = false,
                .cutover_ready = false,
                .receiver_ready_for_reads = false,
                .donor_delta_sequence = 0,
                .receiver_delta_sequence = 0,
            };
            return .{ .donor = status, .receiver = status };
        }

        fn prepareSplitSource(ptr: *anyopaque, _: u64, _: PrepareSplitSource) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.execute_called = true;
        }
        fn noopStartSplitSource(_: *anyopaque, _: u64, _: StartSplitSource) !void {}
        fn noopBootstrapSplitDestination(_: *anyopaque, _: u64, _: BootstrapSplitDestination) !void {}
        fn noopCatchUpSplitDestination(_: *anyopaque, _: u64, _: CatchUpSplitDestination) !void {}
        fn noopFinalizeSplitSource(_: *anyopaque, _: u64, _: FinalizeSplitSource) !void {}
        fn noopRollbackSplit(_: *anyopaque, _: u64, _: RollbackSplit) !void {}
        fn acceptMergeReceiver(ptr: *anyopaque, _: u64, _: AcceptMergeReceiver) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.merge_called = true;
        }
        fn noopCatchUpMergeReceiver(_: *anyopaque, _: u64, _: CatchUpMergeReceiver) !void {}
        fn noopFinalizeMerge(_: *anyopaque, _: u64, _: FinalizeMerge) !void {}
        fn noopRollbackMerge(_: *anyopaque, _: u64, _: RollbackMerge) !void {}
    };

    var fake_ops = FakeShardOps{};
    var router = FakeRouter{};
    var hosted = HostedShardOperationAdapter.init(
        std.testing.allocator,
        FakeCatalog.iface(),
        router.iface(),
        undefined,
        undefined,
        fake_ops.adapter(),
    );

    const observation = try hosted.adapter().observeSplit(.{
        .transition_id = 1,
        .attempt_epoch = 1,
        .source_group_id = 77,
        .destination_group_id = 78,
    });
    try std.testing.expect(observation.source_local_leader);
    try std.testing.expectEqual(@as(u64, 3), observation.status.source_delta_sequence);

    try hosted.adapter().execute(.{
        .prepare_split_source = .{
            .transition_id = 1,
            .attempt_epoch = 1,
            .source_group_id = 77,
            .destination_group_id = 78,
            .split_key = "doc:m",
            .table_contract = test_transition_table_contract,
        },
    });
    try std.testing.expect(fake_ops.execute_called);

    const merge_record: metadata_transition_state.MergeTransitionRecord = .{
        .transition_id = 2,
        .donor_group_id = 77,
        .receiver_group_id = 78,
        .table_contract = test_transition_table_contract,
    };
    const merge_observation = try hosted.adapter().observeMerge(merge_record);
    try std.testing.expect(merge_observation.donor_local_leader);
    try hosted.adapter().execute(.{
        .accept_merge_receiver = .{
            .transition_id = 2,
            .donor_group_id = 77,
            .receiver_group_id = 78,
            .table_contract = test_transition_table_contract,
        },
    });
    try std.testing.expect(fake_ops.merge_called);
}

test "hosted shard operation adapter rediscovers leader across placed replicas" {
    const raft_host = @import("host.zig");

    const FakeRouter = struct {
        fn iface(self: *@This()) api_table_router.HostedGroupRouter {
            return .{
                .ptr = self,
                .vtable = &.{
                    .local_node_id = localNodeId,
                    .local_status = localStatus,
                    .group_leader_node_id = groupLeaderNodeId,
                    .group_node_ids = groupNodeIds,
                    .node_status = nodeStatus,
                    .node_base_uri = nodeBaseUri,
                },
            };
        }

        fn localNodeId(_: *anyopaque) u64 {
            return 99;
        }

        fn localStatus(_: *anyopaque, _: u64) raft_host.HostedReplicaStatus {
            return .absent;
        }

        fn groupLeaderNodeId(_: *anyopaque, _: u64, _: api_table_router.RouteBudget) ?u64 {
            return 1;
        }

        fn groupNodeIds(_: *anyopaque, alloc: std.mem.Allocator, _: u64, _: api_table_router.RouteBudget) ![]u64 {
            return try alloc.dupe(u64, &.{ 1, 2, 3 });
        }

        fn nodeStatus(_: *anyopaque, node_id: u64, _: u64, _: api_table_router.RouteBudget) raft_host.HostedReplicaStatus {
            return if (node_id >= 1 and node_id <= 3) .active else .absent;
        }

        fn nodeBaseUri(_: *anyopaque, alloc: std.mem.Allocator, node_id: u64, _: api_table_router.RouteBudget) !?[]u8 {
            return try std.fmt.allocPrint(alloc, "http://node-{d}", .{node_id});
        }
    };

    const FakeExecutor = struct {
        calls: usize = 0,

        fn executor(self: *@This()) http_common.RequestExecutor {
            return .{ .ptr = self, .vtable = &.{ .execute = execute } };
        }

        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(http_common.Method.POST, req.method);
            self.calls += 1;
            if (std.mem.indexOf(u8, req.uri, "node-1") != null) {
                return .{ .status = 503, .body = try alloc.dupe(u8, "group leader unavailable") };
            }
            try std.testing.expect(std.mem.indexOf(u8, req.uri, "node-2") != null);
            return .{ .status = 200, .body = try alloc.dupe(u8, "{}") };
        }
    };

    var router = FakeRouter{};
    var executor = FakeExecutor{};
    var hosted = HostedShardOperationAdapter.init(
        std.testing.allocator,
        api_table_catalog.emptyCatalogSource(),
        router.iface(),
        executor.executor(),
        undefined,
        null,
    );
    try hosted.adapter().execute(.{
        .prepare_split_source = .{
            .transition_id = 10,
            .attempt_epoch = 1,
            .source_group_id = 77,
            .destination_group_id = 78,
            .split_key = "doc:m",
            .table_contract = test_transition_table_contract,
        },
    });
    try std.testing.expectEqual(@as(usize, 2), executor.calls);
}

// The HTTP fixture supplies its own shard adapter. Exercise it with the
// consumer tests that link against the runtime owner.
const consumer_tests = if (@hasDecl(@import("antfly_source_root"), "implementation_tests_only") and
    @import("antfly_source_root").implementation_tests_only) struct {} else struct {
    test "hosted shard adapters route database reads and merge actions through remote HTTP" {
        try qualifyRemoteHostedShardOperations();
    }
};
comptime {
    if (@import("builtin").is_test) _ = consumer_tests;
}

fn qualifyRemoteHostedShardOperations() !void {
    const api_http_server = @import("antfly_source_root").antfly_sources.http_server;
    const http_test_runtime = @import("../api/http_test_runtime.zig");
    const metadata_table_manager = @import("../metadata/table_manager.zig");
    const raft_reconciler = @import("reconciler.zig");
    const std_http_executor = @import("transport/std_http_executor.zig");

    const FakeCatalog = struct {
        fn iface() api_table_catalog.CatalogSource {
            return .{
                .ptr = undefined,
                .vtable = &.{
                    .admin_snapshot = adminSnapshot,
                    .free_admin_snapshot = freeAdminSnapshot,
                },
            };
        }

        fn adminSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
            return .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{
                    .{ .record = .{ .group_id = 88, .replica_id = 1, .local_node_id = 1 } },
                    .{ .record = .{ .group_id = 88, .replica_id = 2, .local_node_id = 2 } },
                })[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };
        }

        fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
    };

    const FakeStatus = struct {
        fn iface() api_http_server.StatusSource {
            return .{
                .ptr = undefined,
                .vtable = &.{
                    .status = status,
                },
            };
        }

        fn status(_: *anyopaque) !metadata_api.MetadataStatus {
            return .{
                .metadata_group_id = 1,
                .metrics = .{},
                .projected_stores = 1,
            };
        }
    };

    const FakeRemoteShardDb = struct {
        fn adapter() metadata_mod.ShardDbAdapter {
            return .{
                .ptr = undefined,
                .vtable = &.{
                    .fetch_median_key = fetchMedianKey,
                    .schema_index_ready = schemaIndexReady,
                },
            };
        }

        fn fetchMedianKey(_: *anyopaque, alloc: std.mem.Allocator, group_id: u64) !?[]u8 {
            return switch (group_id) {
                88 => try alloc.dupe(u8, "doc:m"),
                else => error.UnknownGroup,
            };
        }

        fn schemaIndexReady(_: *anyopaque, _: std.mem.Allocator, _: []const u8, group_id: u64, _: u32, _: u32) !bool {
            return switch (group_id) {
                88 => true,
                else => error.UnknownGroup,
            };
        }
    };

    const internal_service_secret = "hosted-shard-db-test-internal-service-secret-v1";
    const internal_service_issuer = "hosted-shard-db-test";
    const RemoteMergeOps = struct {
        calls: std.atomic.Value(u32) = .init(0),

        fn adapter(self: *@This()) shard_ops.ShardOperationAdapter {
            return .{ .ptr = self, .vtable = &.{
                .observe_split = observeSplit,
                .observe_merge = observeMerge,
                .prepare_split_source = prepareSplit,
                .start_split_source = startSplit,
                .bootstrap_split_destination = bootstrapSplit,
                .catch_up_split_destination = catchUpSplit,
                .finalize_split_source = finalizeSplit,
                .rollback_split = rollbackSplit,
                .accept_merge_receiver = acceptMerge,
                .catch_up_merge_receiver = catchUpMerge,
                .finalize_merge = finalizeMerge,
                .rollback_merge = rollbackMerge,
            } };
        }
        fn observeSplit(_: *anyopaque, _: u64, _: metadata_transition_state.SplitTransitionRecord) !metadata_transition_state.SplitObservation {
            return error.UnsupportedOperation;
        }
        fn observeMerge(_: *anyopaque, _: u64, _: metadata_transition_state.MergeTransitionRecord) !metadata_transition_state.MergeObservation {
            return error.UnsupportedOperation;
        }
        fn prepareSplit(_: *anyopaque, _: u64, _: PrepareSplitSource) !void {
            return error.UnsupportedOperation;
        }
        fn startSplit(_: *anyopaque, _: u64, _: StartSplitSource) !void {
            return error.UnsupportedOperation;
        }
        fn bootstrapSplit(_: *anyopaque, _: u64, _: BootstrapSplitDestination) !void {
            return error.UnsupportedOperation;
        }
        fn catchUpSplit(_: *anyopaque, _: u64, _: CatchUpSplitDestination) !void {
            return error.UnsupportedOperation;
        }
        fn finalizeSplit(_: *anyopaque, _: u64, _: FinalizeSplitSource) !void {
            return error.UnsupportedOperation;
        }
        fn rollbackSplit(_: *anyopaque, _: u64, _: RollbackSplit) !void {
            return error.UnsupportedOperation;
        }
        fn record(ptr: *anyopaque, donor: u64, receiver: u64) !void {
            if (donor != 88 or receiver != 99) return error.UnknownGroup;
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = self.calls.fetchAdd(1, .release);
        }
        fn acceptMerge(ptr: *anyopaque, _: u64, op: AcceptMergeReceiver) !void {
            try record(ptr, op.donor_group_id, op.receiver_group_id);
        }
        fn catchUpMerge(ptr: *anyopaque, _: u64, op: CatchUpMergeReceiver) !void {
            try record(ptr, op.donor_group_id, op.receiver_group_id);
        }
        fn finalizeMerge(ptr: *anyopaque, _: u64, op: FinalizeMerge) !void {
            try record(ptr, op.donor_group_id, op.receiver_group_id);
        }
        fn rollbackMerge(ptr: *anyopaque, _: u64, op: RollbackMerge) !void {
            try record(ptr, op.donor_group_id, op.receiver_group_id);
        }
    };
    var remote_ops: RemoteMergeOps = .{};
    var server = api_http_server.ApiHttpServer.init(std.heap.page_allocator, .{
        .shard_db_adapter = FakeRemoteShardDb.adapter(),
        .shard_ops = remote_ops.adapter(),
        .internal_service_secret = internal_service_secret,
        .internal_service_issuer = internal_service_issuer,
    }, FakeStatus.iface(), null, null);
    defer server.deinit();
    var listener = try http_test_runtime.Runtime.startOwned(std.heap.page_allocator, &server);
    defer listener.deinit();

    const remote_base_uri = try listener.baseUri(std.heap.page_allocator);
    defer std.heap.page_allocator.free(remote_base_uri);

    const FakeRouter = struct {
        remote_base_uri: []const u8,

        fn iface(self: *@This()) api_table_router.HostedGroupRouter {
            return .{
                .ptr = self,
                .vtable = &.{
                    .local_node_id = localNodeId,
                    .local_status = localStatus,
                    .group_leader_node_id = groupLeaderNodeId,
                    .node_status = nodeStatus,
                    .node_base_uri = nodeBaseUri,
                },
            };
        }

        fn localNodeId(_: *anyopaque) u64 {
            return 1;
        }

        fn localStatus(_: *anyopaque, _: u64) @import("host.zig").HostedReplicaStatus {
            return .active;
        }

        fn groupLeaderNodeId(_: *anyopaque, _: u64, _: api_table_router.RouteBudget) ?u64 {
            return 2;
        }

        fn nodeStatus(_: *anyopaque, node_id: u64, _: u64, _: api_table_router.RouteBudget) @import("host.zig").HostedReplicaStatus {
            return if (node_id == 1 or node_id == 2) .active else .absent;
        }

        fn nodeBaseUri(ptr: *anyopaque, alloc: std.mem.Allocator, node_id: u64, _: api_table_router.RouteBudget) !?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (node_id != 2) return null;
            return try alloc.dupe(u8, self.remote_base_uri);
        }
    };

    var router = FakeRouter{ .remote_base_uri = remote_base_uri };
    var executor = std_http_executor.StdHttpExecutor.init(std.heap.page_allocator, .{});
    defer executor.deinit();
    var hosted = HostedShardDbAdapter.init(
        std.testing.allocator,
        FakeCatalog.iface(),
        router.iface(),
        executor.executor(),
        null,
    );
    _ = hosted.withInternalServiceAuth(internal_service_secret, internal_service_issuer);

    const median_key = (try hosted.adapter().fetchMedianKey(std.testing.allocator, 88)) orelse
        return error.TestExpectedMedianKey;
    defer std.testing.allocator.free(median_key);
    try std.testing.expectEqualStrings("doc:m", median_key);
    try std.testing.expectError(error.UnsupportedOperation, hosted.adapter().schemaIndexReady(std.testing.allocator, "docs", 88, 2, 1));
    var merge_hosted = HostedShardOperationAdapter.init(std.testing.allocator, FakeCatalog.iface(), router.iface(), executor.executor(), undefined, null);
    _ = merge_hosted.withInternalServiceAuth(internal_service_secret, internal_service_issuer);
    inline for (.{ "accept_merge_receiver", "catch_up_merge_receiver", "finalize_merge", "rollback_merge" }) |kind| {
        const action = @unionInit(metadata_mod.TransitionAction, kind, .{
            .transition_id = 500,
            .donor_group_id = 88,
            .receiver_group_id = 99,
            .table_contract = test_transition_table_contract,
        });
        try merge_hosted.adapter().execute(action);
        // The endpoint must reject both receiver-addressed and unrelated
        // commands before they can reach the production callback boundary.
        const operations = @import("../api/internal_group_operations.zig").Operations{
            .shard_ops = remote_ops.adapter(),
            .reads = null,
            .shard_db_adapter = null,
        };
        try std.testing.expectError(error.InvalidArgument, operations.executeTransition(.{}, 99, action));
        try std.testing.expectError(error.InvalidArgument, operations.executeTransition(.{}, 100, action));
    }
    try std.testing.expectEqual(@as(u32, 4), remote_ops.calls.load(.acquire));
}

test "hosted shard db adapter rediscovers median key after stale leader route" {
    const raft_host = @import("host.zig");

    const FakeRouter = struct {
        fn iface(self: *@This()) api_table_router.HostedGroupRouter {
            return .{
                .ptr = self,
                .vtable = &.{
                    .local_node_id = localNodeId,
                    .local_status = localStatus,
                    .group_leader_node_id = groupLeaderNodeId,
                    .group_node_ids = groupNodeIds,
                    .node_status = nodeStatus,
                    .node_base_uri = nodeBaseUri,
                },
            };
        }

        fn localNodeId(_: *anyopaque) u64 {
            return 99;
        }

        fn localStatus(_: *anyopaque, _: u64) raft_host.HostedReplicaStatus {
            return .absent;
        }

        fn groupLeaderNodeId(_: *anyopaque, _: u64, _: api_table_router.RouteBudget) ?u64 {
            return 1;
        }

        fn groupNodeIds(_: *anyopaque, alloc: std.mem.Allocator, _: u64, _: api_table_router.RouteBudget) ![]u64 {
            return try alloc.dupe(u64, &.{ 1, 2, 3 });
        }

        fn nodeStatus(_: *anyopaque, node_id: u64, _: u64, _: api_table_router.RouteBudget) raft_host.HostedReplicaStatus {
            return if (node_id >= 1 and node_id <= 3) .active else .absent;
        }

        fn nodeBaseUri(_: *anyopaque, alloc: std.mem.Allocator, node_id: u64, _: api_table_router.RouteBudget) !?[]u8 {
            return try std.fmt.allocPrint(alloc, "http://node-{d}", .{node_id});
        }
    };

    const FakeExecutor = struct {
        stale_status: u16,
        calls: usize = 0,

        fn executor(self: *@This()) http_common.RequestExecutor {
            return .{ .ptr = self, .vtable = &.{ .execute = execute } };
        }

        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(http_common.Method.GET, req.method);
            self.calls += 1;
            if (std.mem.indexOf(u8, req.uri, "node-1") != null) {
                return .{ .status = self.stale_status, .body = try alloc.dupe(u8, "unavailable") };
            }
            try std.testing.expect(std.mem.indexOf(u8, req.uri, "node-2") != null);
            return .{ .status = 200, .body = try alloc.dupe(u8, "{\"median_key\":\"doc:m\"}") };
        }
    };

    for ([_]u16{ 404, 503 }) |stale_status| {
        var router = FakeRouter{};
        var executor = FakeExecutor{ .stale_status = stale_status };
        var hosted = HostedShardDbAdapter.init(
            std.testing.allocator,
            api_table_catalog.emptyCatalogSource(),
            router.iface(),
            executor.executor(),
            null,
        );

        const median_key = (try hosted.adapter().fetchMedianKey(std.testing.allocator, 88)).?;
        defer std.testing.allocator.free(median_key);
        try std.testing.expectEqualStrings("doc:m", median_key);
        try std.testing.expectEqual(@as(usize, 2), executor.calls);
    }
}
