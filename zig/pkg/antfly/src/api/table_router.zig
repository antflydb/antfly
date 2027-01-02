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
const metadata_api = @import("../metadata/api.zig");
const metadata_reconciler = @import("../metadata/reconciler.zig");
const metadata_table_manager = @import("../metadata/table_manager.zig");
const metadata_transition_state = @import("../metadata/transition_state.zig");
const raft_host = @import("../raft/host.zig");
const raft_managed_host = @import("../raft/managed_host.zig");
const raft_reconciler = @import("../raft/reconciler.zig");
const table_catalog = @import("table_catalog.zig");

/// A borrowed request budget, including its clock authority. Routers must keep
/// admission, refresh and endpoint selection within this same budget.
pub const RouteBudget = @import("antfly_local_sources").api_routing_budget.RouteBudget;

// The route can be timed by an executor with a different clock from the
// catalog. Preserve its remaining time and the caller's cancellation token
// through both table and owner discovery, including deadline-only callbacks.
pub fn catalogBudget(catalog: table_catalog.CatalogSource, route: RouteBudget) table_catalog.RoutingBudget {
    var budget = catalog.budget(catalog.deadlineFrom(route.clock));
    budget.cancellation = route.clock.cancellation;
    if (route.cancellation) |token| {
        if (token.ptr != null) budget.cancellation = token;
    }
    return budget;
}

pub fn routingSnapshot(catalog: table_catalog.CatalogSource, budget: RouteBudget) !metadata_api.AdminSnapshot {
    try budget.check();
    var snapshot = try catalog.adminSnapshotWithBudget(catalogBudget(catalog, budget));
    errdefer catalog.freeAdminSnapshot(&snapshot);
    try budget.check();
    return snapshot;
}

pub const HostedGroupRouter = struct {
    ptr: *anyopaque,
    vtable: *const VTable,
    // A mounted server can supply these callbacks to a separately compiled
    // API kernel. Only the owning archive can interpret its Zig error numbers.
    boundary_dispatch: Boundary.Dispatch = Boundary.local_dispatch,
    budget: RouteBudget = .{},

    const Boundary = @import("antfly_local_sources").runtime_callback_abi.Boundary(VTable);

    pub const VTable = struct {
        local_node_id: *const fn (ptr: *anyopaque) u64,
        local_status: *const fn (ptr: *anyopaque, group_id: u64) raft_host.HostedReplicaStatus,
        // Pinned views have synchronous accessors. Discovery that can
        // consult another owner must preserve the request budget and errors.
        lookup_group_leader: ?*const fn (*anyopaque, u64, RouteBudget) anyerror!?u64 = null,
        lookup_node_status: ?*const fn (*anyopaque, u64, u64, RouteBudget) anyerror!raft_host.HostedReplicaStatus = null,
        group_leader_node_id: ?*const fn (ptr: *anyopaque, group_id: u64, budget: RouteBudget) ?u64 = null,
        group_node_ids: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, budget: RouteBudget) anyerror![]u64 = null,
        node_status: ?*const fn (ptr: *anyopaque, node_id: u64, group_id: u64, budget: RouteBudget) raft_host.HostedReplicaStatus = null,
        node_base_uri: *const fn (ptr: *anyopaque, alloc: std.mem.Allocator, node_id: u64, budget: RouteBudget) anyerror!?[]u8,
        node_base_uri_for_group: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, node_id: u64, budget: RouteBudget) anyerror!?[]u8 = null,
        /// Resolve a fanout from one routing snapshot. Metadata-backed routers
        /// use this to avoid copying and rescanning the full catalog once per
        /// shard; generic routers retain the scalar fallback below.
        resolve_group_routes: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_ids: []const u64,
            policy: RoutePolicy,
            budget: RouteBudget,
        ) anyerror!?[]GroupRoute = null,
        /// Whether this mounted voter can obtain the requested quorum proof
        /// locally, without electing or forwarding to a leader.
        local_quorum_read: ?*const fn (ptr: *anyopaque, group_id: u64) bool = null,
        /// Resolve the ordered RPC destination, including eligibility, from
        /// one placement observation. The receiver still validates the fence.
        ordered_endpoint: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, budget: RouteBudget) anyerror!?[]u8 = null,
        /// Prefer the assigned worker for operations that wait for a shard's
        /// derived projections. The destination still validates the request.
        /// A catalog worker without a local replica may use the projection
        /// owner as its preferred endpoint when the group has no leader.
        prefer_projection_worker: bool = false,
        projection_work_route: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, group: u64, budget: RouteBudget) anyerror!?GroupRoute = null,
        observe_read_endpoint_failure: ?*const fn (ptr: *anyopaque, uri: []const u8) void = null,
    };

    pub fn observeReadEndpointFailure(self: HostedGroupRouter, uri: []const u8, err: anyerror) bool {
        if (!@import("read_operational_errors.zig").isReadEndpointFailure(err)) return false;
        const observe = self.vtable.observe_read_endpoint_failure orelse return false;
        observe(self.ptr, uri);
        return true;
    }

    pub fn withBudget(self: HostedGroupRouter, budget: RouteBudget) HostedGroupRouter {
        var result = self;
        result.budget = budget;
        return result;
    }

    pub fn projectionWorkRoute(self: HostedGroupRouter, alloc: std.mem.Allocator, group: u64) !?GroupRoute {
        const route = self.vtable.projection_work_route orelse return null;
        try self.budget.check();
        return Boundary.call("projection_work_route", self.boundary_dispatch, route, .{ self.ptr, alloc, group, self.budget });
    }

    pub fn localNodeId(self: HostedGroupRouter) u64 {
        return self.vtable.local_node_id(self.ptr);
    }

    pub fn localStatus(self: HostedGroupRouter, group_id: u64) raft_host.HostedReplicaStatus {
        return self.vtable.local_status(self.ptr, group_id);
    }

    pub fn groupLeaderNodeId(self: HostedGroupRouter, group_id: u64) ?u64 {
        return self.groupLeaderNodeIdChecked(group_id) catch null;
    }

    pub fn groupLeaderNodeIdChecked(self: HostedGroupRouter, group_id: u64) !?u64 {
        try self.budget.check();
        if (self.vtable.lookup_group_leader) |lookup|
            return Boundary.call("lookup_group_leader", self.boundary_dispatch, lookup, .{ self.ptr, group_id, self.budget });
        const fn_ptr = self.vtable.group_leader_node_id orelse return null;
        return fn_ptr(self.ptr, group_id, self.budget);
    }

    pub fn groupNodeIds(self: HostedGroupRouter, alloc: std.mem.Allocator, group_id: u64) !?[]u64 {
        const fn_ptr = self.vtable.group_node_ids orelse return null;
        try self.budget.check();
        return try Boundary.call("group_node_ids", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, group_id, self.budget });
    }

    pub fn nodeStatus(self: HostedGroupRouter, node_id: u64, group_id: u64) ?raft_host.HostedReplicaStatus {
        return self.nodeStatusChecked(node_id, group_id) catch .absent;
    }

    pub fn nodeStatusChecked(self: HostedGroupRouter, node_id: u64, group_id: u64) !?raft_host.HostedReplicaStatus {
        try self.budget.check();
        if (self.vtable.lookup_node_status) |lookup|
            return try Boundary.call("lookup_node_status", self.boundary_dispatch, lookup, .{ self.ptr, node_id, group_id, self.budget });
        const fn_ptr = self.vtable.node_status orelse return null;
        return fn_ptr(self.ptr, node_id, group_id, self.budget);
    }

    pub fn nodeBaseUri(self: HostedGroupRouter, alloc: std.mem.Allocator, node_id: u64) !?[]u8 {
        try self.budget.check();
        return Boundary.call("node_base_uri", self.boundary_dispatch, self.vtable.node_base_uri, .{ self.ptr, alloc, node_id, self.budget });
    }

    fn snapshotRoutes(self: HostedGroupRouter, alloc: std.mem.Allocator, ids: []const u64, policy: RoutePolicy) !?[]GroupRoute {
        const resolve = self.vtable.resolve_group_routes orelse return null;
        const routes = (try Boundary.call("resolve_group_routes", self.boundary_dispatch, resolve, .{ self.ptr, alloc, ids, policy, self.budget })) orelse return null;
        if (routes.len != ids.len) {
            freeGroupRoutes(alloc, routes);
            return error.InvalidGroupRouteBatch;
        }
        return routes;
    }

    fn nativeOwnerUri(self: HostedGroupRouter, catalog: table_catalog.CatalogSource, alloc: std.mem.Allocator, node_id: u64, store_id: u64) !?[]u8 {
        // Node addresses can identify a metadata issuer or another store.
        // Resolve against the same catalog that supplied the native fence.
        var snapshot = try routingSnapshot(catalog, self.budget);
        defer catalog.freeAdminSnapshot(&snapshot);
        const store = storeForStoreId(snapshot.stores, store_id) orelse return null;
        if (!storeUsableForRemoteWrites(store)) return null;
        return metadata_api.nativeOwnerDataUri(alloc, snapshot.stores, node_id, store_id);
    }

    pub fn nodeBaseUriForGroup(self: HostedGroupRouter, alloc: std.mem.Allocator, group_id: u64, node_id: u64) !?[]u8 {
        try self.budget.check();
        if (self.vtable.node_base_uri_for_group) |fn_ptr|
            return Boundary.call("node_base_uri_for_group", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, group_id, node_id, self.budget });
        return try self.nodeBaseUri(alloc, node_id);
    }

    fn eligible(self: HostedGroupRouter, group: u64, node: u64) !bool {
        if (node == self.localNodeId()) return self.localStatus(group) == .active;
        return if (try self.nodeStatusChecked(node, group)) |status| status == .active else false;
    }

    pub fn orderedEndpoint(self: HostedGroupRouter, alloc: std.mem.Allocator, group: u64) !?[]u8 {
        try self.budget.check();
        const uri = try self.selectOrderedEndpoint(alloc, group);
        errdefer if (uri) |bytes| alloc.free(bytes);
        // A live probe can report no leader or no healthy placement when
        // the request expires while waiting for the catalog projection.
        try self.budget.check();
        return uri;
    }

    fn selectOrderedEndpoint(self: HostedGroupRouter, alloc: std.mem.Allocator, group: u64) !?[]u8 {
        if (self.vtable.ordered_endpoint) |resolve|
            return Boundary.call("ordered_endpoint", self.boundary_dispatch, resolve, .{ self.ptr, alloc, group, self.budget });

        // Live host routers expose mutable individual observations. Recheck
        // after resolving the URI, before sending any part of the command.
        const leader = (try self.groupLeaderNodeIdChecked(group)) orelse return null;
        if (leader == 0 or !(try self.eligible(group, leader))) return null;
        const uri = (try self.nodeBaseUriForGroup(alloc, group, leader)) orelse return null;
        errdefer alloc.free(uri);
        try self.budget.check();
        if (uri.len == 0 or (try self.groupLeaderNodeIdChecked(group)) != leader or !(try self.eligible(group, leader))) {
            alloc.free(uri);
            return null;
        }
        return uri;
    }

    pub fn fromManagedHttpHost(host: *raft_managed_host.ManagedHttpHost) HostedGroupRouter {
        return .{
            .ptr = host,
            .vtable = &.{
                .local_node_id = managedHttpHostLocalNodeId,
                .local_status = managedHttpHostLocalStatus,
                .group_leader_node_id = managedHttpHostGroupLeaderNodeId,
                .node_base_uri = managedHttpHostNodeBaseUri,
                .node_base_uri_for_group = managedHttpHostNodeBaseUriForGroup,
            },
        };
    }
};

pub const GroupRoute = union(enum) {
    local,
    remote: struct {
        node_id: u64,
        base_uri: []u8,
    },

    pub fn deinit(self: *GroupRoute, alloc: std.mem.Allocator) void {
        switch (self.*) {
            .local => {},
            .remote => |remote| alloc.free(remote.base_uri),
        }
        self.* = undefined;
    }
};

pub const CatalogBackedGroupRouter = struct {
    read_endpoint_backoff: @import("../common/read_endpoint_backoff.zig").ReadEndpointBackoff = .{},
    catalog: table_catalog.CatalogSource,
    local_node_id: u64 = 0,

    pub fn init(catalog: table_catalog.CatalogSource, local_node_id: u64) CatalogBackedGroupRouter {
        return .{
            .catalog = catalog,
            .local_node_id = local_node_id,
        };
    }

    // The node attached to this router is a metadata issuer. It never
    // serves a local replica. Choose placement, health and address from
    // one snapshot for the batch. An assigned projection worker keeps
    // precedence and doesn't require a second catalog capture.
    fn discover(self: *CatalogBackedGroupRouter, a: std.mem.Allocator, groups: []const u64, policy: RoutePolicy, budget: RouteBudget, project: @FieldType(HostedGroupRouter.VTable, "projection_work_route")) !?[]GroupRoute {
        var snapshot: ?metadata_api.AdminSnapshot = null;
        defer if (snapshot) |*view| self.catalog.freeAdminSnapshot(view);
        const result = try a.alloc(GroupRoute, groups.len);
        var used: usize = 0;
        var delivered = false;
        defer if (!delivered) {
            for (result[0..used]) |*route| route.deinit(a);
            a.free(result);
        };
        for (groups, result) |group, *slot| {
            try budget.check();
            if (policy == .prefer_leader) {
                if (project) |lookup| {
                    if (try lookup(self, a, group, budget)) |worker| {
                        slot.* = worker;
                        used += 1;
                        continue;
                    }
                }
            }
            if (snapshot == null) snapshot = try routingSnapshot(self.catalog, budget);
            const view = &snapshot.?;
            const candidate = choose: {
                if (policy == .prefer_leader) {
                    if (catalogLeader(view, group)) |store| {
                        if (store.node_id != self.local_node_id) break :choose store;
                    }
                }
                const nodes = try catalogNodes(self, a, group, view, budget);
                defer a.free(nodes);
                for (nodes) |node| {
                    if (node == self.local_node_id) continue;
                    const store = storeForNode(view.stores, node) orelse continue;
                    if (!storeUsableForRemoteWrites(store)) continue;
                    if (!nodeHasReadableGroupPlacement(view.placement_intents, group, node)) continue;
                    break :choose store;
                }
                return null;
            };
            slot.* = .{ .remote = .{ .node_id = candidate.node_id, .base_uri = try a.dupe(u8, candidate.api_url) } };
            used += 1;
        }
        try budget.check();
        delivered = true;
        return result;
    }

    pub fn router(self: *CatalogBackedGroupRouter) HostedGroupRouter {
        return self.routerWithProjectionWork(null);
    }

    pub fn routerWithProjectionWork(self: *CatalogBackedGroupRouter, comptime resolve: @FieldType(HostedGroupRouter.VTable, "projection_work_route")) HostedGroupRouter {
        return self.configuredRouter(catalogBackedRouterNodeBaseUri, resolve);
    }

    /// A metadata issuer uses orchestration addresses for session RPCs.
    /// Group-specific data requests must keep the placement-aware resolver.
    pub fn withNodeResolver(self: *CatalogBackedGroupRouter, comptime resolve: @TypeOf(&catalogBackedRouterNodeBaseUri)) HostedGroupRouter {
        return self.configuredRouter(resolve, null);
    }

    fn configuredRouter(self: *CatalogBackedGroupRouter, comptime node_resolver: @TypeOf(&catalogBackedRouterNodeBaseUri), comptime resolve: @FieldType(HostedGroupRouter.VTable, "projection_work_route")) HostedGroupRouter {
        return .{
            .ptr = self,
            .vtable = &.{
                .local_node_id = catalogBackedRouterLocalNodeId,
                .local_status = catalogBackedRouterLocalStatus,
                .lookup_group_leader = catalogBackedRouterGroupLeaderNodeId,
                .group_node_ids = catalogBackedRouterGroupNodeIds,
                .observe_read_endpoint_failure = catalogBackedReadFailure,
                .lookup_node_status = catalogBackedRouterNodeStatus,
                .node_base_uri = node_resolver,
                .node_base_uri_for_group = catalogBackedRouterNodeBaseUriForGroup,
                .ordered_endpoint = catalogBackedOrderedEndpoint,
                .prefer_projection_worker = resolve != null,
                .projection_work_route = resolve,
                .resolve_group_routes = struct {
                    fn routes(ptr: *anyopaque, a: std.mem.Allocator, groups: []const u64, policy: RoutePolicy, budget: RouteBudget) !?[]GroupRoute {
                        const source: *CatalogBackedGroupRouter = @ptrCast(@alignCast(ptr));
                        return source.discover(a, groups, policy, budget, resolve);
                    }
                }.routes,
            },
        };
    }
};

pub const RoutePolicy = enum {
    any_active,
    prefer_leader,
};

/// A native-local group is not a Raft replica set. Its signed catalog
/// capability selects exactly one physical owner; leader/active-replica
/// fallbacks would permit stale TEMP/UNLOGGED generations to serve requests.
fn nativeGroupRoute(alloc: std.mem.Allocator, catalog: table_catalog.CatalogSource, router: HostedGroupRouter, group_id: u64) !?GroupRoute {
    const read = catalog.vtable.route_fence orelse return null;
    // route_fence is an in-memory lookup on the captured routing session.
    const captured = try read(catalog.ptr, group_id);
    try router.budget.check();
    const fence = captured orelse return null;
    if (fence.route.execution != .native_local) return null;
    try fence.validate();
    const descriptor = fence.route.execution.native_local;
    if (descriptor.owner_node_id == router.localNodeId()) return .local;
    const uri = (try router.nativeOwnerUri(catalog, alloc, descriptor.owner_node_id, descriptor.owner_store_id)) orelse return error.SqlRelationOwnerUnavailable;
    return .{ .remote = .{ .node_id = descriptor.owner_node_id, .base_uri = uri } };
}

pub fn resolveCapturedGroupRoute(alloc: std.mem.Allocator, catalog: table_catalog.CatalogSource, router: HostedGroupRouter, fence: metadata_api.CatalogRouteFence, policy: RoutePolicy) !?GroupRoute {
    try router.budget.check();
    try fence.validate();
    if (fence.route.execution == .native_local) {
        const descriptor = fence.route.execution.native_local;
        if (descriptor.owner_node_id == router.localNodeId()) return .local;
        const uri = (try router.nativeOwnerUri(catalog, alloc, descriptor.owner_node_id, descriptor.owner_store_id)) orelse return error.SqlRelationOwnerUnavailable;
        return .{ .remote = .{ .node_id = descriptor.owner_node_id, .base_uri = uri } };
    }
    return resolveGroupRoute(alloc, catalog, router, fence.route.group_id, policy);
}

/// Private metadata control delivery captures the table's execution kind.
/// This is a hint only: the receiving job handler verifies its own immutable
/// namespace and publication authority before opening or mutating storage.
pub fn resolveTableGroupRoutes(alloc: std.mem.Allocator, catalog: table_catalog.CatalogSource, router: HostedGroupRouter, table: []const u8, groups: []const u64, policy: RoutePolicy) !?[]GroupRoute {
    try router.budget.check();
    var captured = (try table_catalog.captureTableRouting(alloc, catalog, table, catalogBudget(catalog, router.budget), true)) orelse return null;
    defer captured.deinit(alloc);
    if (captured.execution == .replicated) return resolveGroupRoutes(alloc, catalog, router, groups, policy);
    const routes = try alloc.alloc(GroupRoute, groups.len);
    var initialized: usize = 0;
    errdefer {
        for (routes[0..initialized]) |*route| route.deinit(alloc);
        alloc.free(routes);
    }
    for (groups, routes) |group, *out| {
        const range = for (captured.ranges) |candidate| {
            if (candidate.group_id == group) break candidate;
        } else return error.TopologyChanged;
        const manager = @import("../metadata/table_manager.zig");
        const range_id = manager.rangeDocIdentityRangeId(range.*);
        const fence = captured.fenceForRoute(.{ .group_id = group, .range_id = range_id, .identity_namespace = .{ .table_id = captured.table_id, .shard_id = manager.rangeDocIdentityShardId(range.*), .range_id = range_id } });
        out.* = (try resolveCapturedGroupRoute(alloc, catalog, router, fence, policy)) orelse return error.SqlRelationOwnerUnavailable;
        initialized += 1;
    }
    return routes;
}

pub fn resolveTableGroupRoute(alloc: std.mem.Allocator, catalog: table_catalog.CatalogSource, router: HostedGroupRouter, table: []const u8, group: u64, policy: RoutePolicy) !?GroupRoute {
    const routes = (try resolveTableGroupRoutes(alloc, catalog, router, table, &.{group}, policy)) orelse return null;
    defer alloc.free(routes);
    return routes[0];
}

pub fn resolveGroupRoute(
    alloc: std.mem.Allocator,
    catalog: table_catalog.CatalogSource,
    router: HostedGroupRouter,
    group_id: u64,
    policy: RoutePolicy,
) !?GroupRoute {
    try router.budget.check();
    if (try nativeGroupRoute(alloc, catalog, router, group_id)) |route| return route;
    if (router.vtable.resolve_group_routes != null) {
        const routes = (try router.snapshotRoutes(alloc, &.{group_id}, policy)) orelse return null;
        defer alloc.free(routes);
        return routes[0];
    }
    const local_node_id = router.localNodeId();
    const local_status = router.localStatus(group_id);
    if (local_status == .active) {
        if (policy != .prefer_leader) return .local;
        if (router.vtable.local_quorum_read) |local_quorum_read| {
            if (local_quorum_read(router.ptr, group_id)) return .local;
        }
    }
    if (policy == .prefer_leader) {
        // A successful lookup only selects an endpoint. Reads still take
        // their requested barrier and writes still check authority there.
        if (router.vtable.prefer_projection_worker) {
            if (try router.projectionWorkRoute(alloc, group_id)) |worker| return worker;
        }
        if (try router.groupLeaderNodeIdChecked(group_id)) |leader_node_id| {
            if (leader_node_id == local_node_id and local_status == .active) return .local;
            if (leader_node_id != local_node_id) {
                const leader_active = if (try router.nodeStatusChecked(leader_node_id, group_id)) |leader_status|
                    leader_status == .active
                else
                    true;
                if (leader_active) {
                    if (try router.nodeBaseUriForGroup(alloc, group_id, leader_node_id)) |base_uri| {
                        return .{ .remote = .{ .node_id = leader_node_id, .base_uri = base_uri } };
                    }
                }
            }
        }
    }

    return placementRoute(alloc, catalog, router, group_id, null);
}

/// An acknowledged pre-capture rejection invalidates a leader hint for
/// this group only. Walk the current placement starting after that owner.
/// A candidate still has to prove its own prefix under the original fence.
pub fn placementRoute(
    alloc: std.mem.Allocator,
    catalog: table_catalog.CatalogSource,
    router: HostedGroupRouter,
    group_id: u64,
    after: ?u64,
) !?GroupRoute {
    return placementRouteExcluding(alloc, catalog, router, group_id, if (after) |previous| &.{previous} else &.{});
}

/// Membership discovery can reorder the same set between observations.
/// Start after the latest rejection and skip all prior rejections before
/// resolving a URI, even if a voter moved past the previous starting point.
pub fn placementRouteExcluding(
    alloc: std.mem.Allocator,
    catalog: table_catalog.CatalogSource,
    router: HostedGroupRouter,
    group_id: u64,
    rejected: []const u64,
) !?GroupRoute {
    const after: ?u64 = if (rejected.len != 0) rejected[rejected.len - 1] else null;
    try router.budget.check();
    const local_node_id = router.localNodeId();
    const maybe_router_node_ids = try router.groupNodeIds(alloc, group_id);
    const placement_node_ids = maybe_router_node_ids orelse blk: {
        var snapshot = try routingSnapshot(catalog, router.budget);
        defer catalog.freeAdminSnapshot(&snapshot);
        break :blk try catalogNodes(null, alloc, group_id, &snapshot, router.budget);
    };
    defer alloc.free(placement_node_ids);

    const start = if (after) |previous|
        if (std.mem.indexOfScalar(u64, placement_node_ids, previous)) |idx| idx + 1 else 0
    else
        0;
    for (0..placement_node_ids.len) |offset| {
        try router.budget.check();
        const node_id = placement_node_ids[(start + offset) % placement_node_ids.len];
        if (std.mem.indexOfScalar(u64, rejected, node_id) != null) continue;
        if (node_id == local_node_id) {
            if (after != null and router.localStatus(group_id) == .active) return .local;
            continue;
        }
        if (try router.nodeStatusChecked(node_id, group_id)) |status| {
            if (status != .active) continue;
        }
        if (try router.nodeBaseUriForGroup(alloc, group_id, node_id)) |base_uri| {
            return .{ .remote = .{ .node_id = node_id, .base_uri = base_uri } };
        }
    }

    try router.budget.check();
    if (after == null and router.localStatus(group_id) == .active) return .local;
    return null;
}

/// A refused connect happens before the HTTP request can reach an owner.
/// Resolve the same group again using the original placement policy and
/// deadline. A timeout, reset or error response cannot authorize a resend.
pub fn alternateOnRefusedConnect(
    alloc: std.mem.Allocator,
    catalog: table_catalog.CatalogSource,
    router: HostedGroupRouter,
    group_id: u64,
    refused_uri: []const u8,
    err: anyerror,
) !?GroupRoute {
    if (err != error.ConnectionRefused or !router.observeReadEndpointFailure(refused_uri, err)) return null;
    var next = (try resolveGroupRoute(alloc, catalog, router, group_id, .prefer_leader)) orelse return null;
    errdefer next.deinit(alloc);
    try router.budget.check();
    if (next == .remote and std.mem.eql(u8, next.remote.base_uri, refused_uri)) {
        next.deinit(alloc);
        return null;
    }
    return next;
}

pub fn resolveGroupRoutes(
    alloc: std.mem.Allocator,
    catalog: table_catalog.CatalogSource,
    router: HostedGroupRouter,
    group_ids: []const u64,
    policy: RoutePolicy,
) !?[]GroupRoute {
    try router.budget.check();
    // A request-scoped native capability must bypass even a router's bulk
    // Raft optimization. Resolve mixed cohorts through the scalar selector.
    var includes_native = false;
    if (catalog.vtable.route_fence) |read| {
        for (group_ids) |group| {
            try router.budget.check();
            if (try read(catalog.ptr, group)) |fence| {
                if (fence.route.execution == .native_local) {
                    includes_native = true;
                    break;
                }
            }
        }
    }
    try router.budget.check();
    if (!includes_native and router.vtable.resolve_group_routes != null)
        return router.snapshotRoutes(alloc, group_ids, policy);

    const routes = try alloc.alloc(GroupRoute, group_ids.len);
    var initialized: usize = 0;
    errdefer {
        for (routes[0..initialized]) |*route| route.deinit(alloc);
        alloc.free(routes);
    }
    for (group_ids, 0..) |group_id, index| {
        routes[index] = (try resolveGroupRoute(alloc, catalog, router, group_id, policy)) orelse {
            for (routes[0..initialized]) |*route| route.deinit(alloc);
            alloc.free(routes);
            return null;
        };
        initialized += 1;
    }
    return routes;
}

pub fn freeGroupRoutes(alloc: std.mem.Allocator, routes: []GroupRoute) void {
    for (routes) |*route| route.deinit(alloc);
    alloc.free(routes);
}

fn managedHttpHostLocalNodeId(ptr: *anyopaque) u64 {
    const host: *raft_managed_host.ManagedHttpHost = @ptrCast(@alignCast(ptr));
    return host.http_host.host.cfg.local_node_id;
}

fn managedHttpHostLocalStatus(ptr: *anyopaque, group_id: u64) raft_host.HostedReplicaStatus {
    const host: *raft_managed_host.ManagedHttpHost = @ptrCast(@alignCast(ptr));
    return host.http_host.host.status(group_id);
}

fn managedHttpHostGroupLeaderNodeId(ptr: *anyopaque, group_id: u64, _: RouteBudget) ?u64 {
    const host: *raft_managed_host.ManagedHttpHost = @ptrCast(@alignCast(ptr));
    return host.http_host.host.leaderId(group_id);
}

fn managedHttpHostNodeBaseUri(ptr: *anyopaque, alloc: std.mem.Allocator, node_id: u64, budget: RouteBudget) !?[]u8 {
    const host: *raft_managed_host.ManagedHttpHost = @ptrCast(@alignCast(ptr));
    const groups = try host.http_host.host.listGroupIds(alloc);
    defer alloc.free(groups);
    for (groups) |group_id| {
        try budget.check();
        if (try managedHttpHostNodeBaseUriForGroup(ptr, alloc, group_id, node_id, budget)) |base_uri| return base_uri;
    }
    return null;
}

fn managedHttpHostNodeBaseUriForGroup(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, node_id: u64, _: RouteBudget) !?[]u8 {
    const host: *raft_managed_host.ManagedHttpHost = @ptrCast(@alignCast(ptr));
    const endpoints = host.view.peerResolver().resolveGroupPeer(alloc, group_id, node_id) catch |err| switch (err) {
        error.UnknownPeer => return null,
        else => return err,
    };
    defer {
        for (endpoints) |endpoint| {
            alloc.free(endpoint.address);
            alloc.free(endpoint.metadata);
        }
        alloc.free(endpoints);
    }

    for (endpoints) |endpoint| {
        switch (endpoint.protocol) {
            .http, .https, .http2, .http3 => return try alloc.dupe(u8, endpoint.address),
            .quic => {},
        }
    }
    return null;
}

fn catalogBackedRouterLocalNodeId(ptr: *anyopaque) u64 {
    const router: *CatalogBackedGroupRouter = @ptrCast(@alignCast(ptr));
    return router.local_node_id;
}

fn catalogBackedRouterLocalStatus(_: *anyopaque, _: u64) raft_host.HostedReplicaStatus {
    return .absent;
}

fn catalogBackedRouterGroupLeaderNodeId(ptr: *anyopaque, group_id: u64, budget: RouteBudget) !?u64 {
    const router: *CatalogBackedGroupRouter = @ptrCast(@alignCast(ptr));
    var snapshot = try routingSnapshot(router.catalog, budget);
    defer router.catalog.freeAdminSnapshot(&snapshot);
    const leader = catalogLeader(&snapshot, group_id) orelse return null;
    return leader.node_id;
}

fn catalogLeader(snapshot: *const metadata_api.AdminSnapshot, group_id: u64) ?metadata_table_manager.StoreRecord {
    const leader_store_id = groupLeaderStoreId(snapshot.merged_group_statuses, group_id) orelse return null;
    const store = storeForStoreId(snapshot.stores, leader_store_id) orelse return null;
    if (!storeUsableForRemoteWrites(store)) return null;
    if (!nodeHasReadableGroupPlacement(snapshot.placement_intents, group_id, store.node_id)) return null;
    return store;
}

fn catalogBackedReadFailure(ptr: *anyopaque, uri: []const u8) void {
    const router: *CatalogBackedGroupRouter = @ptrCast(@alignCast(ptr));
    router.read_endpoint_backoff.observe(uri, @import("antfly_platform").time.monotonicNs());
}

// A QuePaxa quorum can serve through any admitted voter. Store reports may
// still list a stopped voter as healthy. Prefer reachable endpoints on the
// next resolution without admitting new candidates or replaying an RPC.
fn preferReachable(router: *CatalogBackedGroupRouter, ids: []u64, stores: []const metadata_table_manager.StoreRecord, now: u64) void {
    if (router.read_endpoint_backoff.latest_until_ns.load(.acquire) <= now) return;
    var next: usize = 0;
    for (ids, 0..) |id, index| {
        const store = storeForNode(stores, id) orelse continue;
        if (!storeUsableForRemoteWrites(store) or router.read_endpoint_backoff.coolingDown(store.api_url, now)) continue;
        std.mem.swap(u64, &ids[next], &ids[index]);
        next += 1;
    }
}

fn catalogBackedRouterGroupNodeIds(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, budget: RouteBudget) ![]u64 {
    const router: *CatalogBackedGroupRouter = @ptrCast(@alignCast(ptr));
    var snapshot = try routingSnapshot(router.catalog, budget);
    defer router.catalog.freeAdminSnapshot(&snapshot);

    return catalogNodes(router, alloc, group_id, &snapshot, budget);
}

fn catalogNodes(router: ?*CatalogBackedGroupRouter, alloc: std.mem.Allocator, group_id: u64, snapshot: *const metadata_api.AdminSnapshot, budget: RouteBudget) ![]u64 {
    var node_ids = std.ArrayListUnmanaged(u64).empty;
    errdefer node_ids.deinit(alloc);
    var quepaxa = true;
    for (snapshot.placement_intents, 0..) |intent, i| {
        if (i % 64 == 0) try budget.check();
        if (intent.record.group_id != group_id) continue;
        if (!raft_reconciler.placementReadableWithPeers(snapshot.placement_intents, intent)) continue;
        if (intent.record.bootstrap_mode != .quepaxa_genesis) quepaxa = false;
        if (containsNodeId(node_ids.items, intent.record.local_node_id)) continue;
        try node_ids.append(alloc, intent.record.local_node_id);
    }
    if (router) |source| {
        if (quepaxa and node_ids.items.len > 1)
            preferReachable(source, node_ids.items, snapshot.stores, @import("antfly_platform").time.monotonicNs());
    }
    return try node_ids.toOwnedSlice(alloc);
}

fn catalogBackedRouterNodeStatus(ptr: *anyopaque, node_id: u64, group_id: u64, budget: RouteBudget) !raft_host.HostedReplicaStatus {
    const router: *CatalogBackedGroupRouter = @ptrCast(@alignCast(ptr));
    var snapshot = try routingSnapshot(router.catalog, budget);
    defer router.catalog.freeAdminSnapshot(&snapshot);
    const store = storeForNode(snapshot.stores, node_id) orelse return .absent;
    if (!storeUsableForRemoteWrites(store)) return .absent;
    if (!nodeHasReadableGroupPlacement(snapshot.placement_intents, group_id, node_id)) return .absent;
    return .active;
}

fn catalogBackedRouterNodeBaseUri(ptr: *anyopaque, alloc: std.mem.Allocator, node_id: u64, budget: RouteBudget) !?[]u8 {
    const router: *CatalogBackedGroupRouter = @ptrCast(@alignCast(ptr));
    var snapshot = try routingSnapshot(router.catalog, budget);
    defer router.catalog.freeAdminSnapshot(&snapshot);
    const store = storeForNode(snapshot.stores, node_id) orelse return null;
    if (!storeUsableForRemoteWrites(store)) return null;
    return try alloc.dupe(u8, store.api_url);
}

fn catalogBackedRouterNodeBaseUriForGroup(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, node_id: u64, budget: RouteBudget) !?[]u8 {
    const router: *CatalogBackedGroupRouter = @ptrCast(@alignCast(ptr));
    var snapshot = try routingSnapshot(router.catalog, budget);
    defer router.catalog.freeAdminSnapshot(&snapshot);
    if (!nodeHasReadableGroupPlacement(snapshot.placement_intents, group_id, node_id)) return null;
    const store = storeForNode(snapshot.stores, node_id) orelse return null;
    if (!storeUsableForRemoteWrites(store)) return null;
    return try alloc.dupe(u8, store.api_url);
}

/// Resolve ownership, placement, health and address together. Five independent
/// admin reads can mix placement revisions and turn a read failure into a
/// missing leader. Neither a selected endpoint nor a health hint grants
/// publication authority.
fn catalogBackedOrderedEndpoint(ptr: *anyopaque, a: std.mem.Allocator, group: u64, budget: RouteBudget) !?[]u8 {
    const router: *CatalogBackedGroupRouter = @ptrCast(@alignCast(ptr));
    var snapshot = try routingSnapshot(router.catalog, budget);
    defer router.catalog.freeAdminSnapshot(&snapshot);
    const leader = groupLeaderStoreId(snapshot.merged_group_statuses, group);
    var selected: ?metadata_table_manager.StoreRecord = null;
    var leaderless: ?bool = null;
    for (snapshot.placement_intents, 0..) |intent, index| {
        if (index % 64 == 0) try budget.check();
        if (intent.record.group_id != group or !raft_reconciler.placementReadableWithPeers(snapshot.placement_intents, intent)) continue;
        const quorum = intent.record.bootstrap_mode == .quepaxa_genesis;
        if (leaderless) |prior| if (prior != quorum) return null;
        leaderless = quorum;
        if (quorum) {
            if (intent.serving_state != .serving or intent.record.metadata_version == 0) return null;
        } else if (leader != intent.store_id or intent.record.local_node_id == router.local_node_id) continue;
        const store = storeForStoreId(snapshot.stores, intent.store_id) orelse continue;
        if (store.node_id == 0 or store.node_id != intent.record.local_node_id or !storeUsableForRemoteWrites(store)) continue;
        if (selected == null or store.node_id < selected.?.node_id) selected = store;
    }
    try budget.check();
    return if (selected) |store| try a.dupe(u8, store.api_url) else null;
}

fn groupLeaderStoreId(statuses: []const metadata_reconciler.MergedGroupStatus, group_id: u64) ?u64 {
    for (statuses) |status| {
        if (status.group_id != group_id) continue;
        if (!status.leader_known or status.leader_store_id == 0) return null;
        return status.leader_store_id;
    }
    return null;
}

fn storeForStoreId(stores: []const metadata_table_manager.StoreRecord, store_id: u64) ?metadata_table_manager.StoreRecord {
    for (stores) |store| {
        if (store.store_id == store_id) return store;
    }
    return null;
}

fn storeForNode(stores: []const metadata_table_manager.StoreRecord, node_id: u64) ?metadata_table_manager.StoreRecord {
    for (stores) |store| {
        if (store.node_id == node_id) return store;
    }
    return null;
}

fn storeUsableForRemoteWrites(store: metadata_table_manager.StoreRecord) bool {
    return store.live and
        std.mem.eql(u8, store.health_class, "healthy") and
        store.api_url.len > 0;
}

fn nodeHasReadableGroupPlacement(placements: []const raft_reconciler.PlacementIntent, group_id: u64, node_id: u64) bool {
    for (placements) |intent| {
        if (intent.record.group_id != group_id or intent.record.local_node_id != node_id) continue;
        return raft_reconciler.placementReadableWithPeers(placements, intent);
    }
    return false;
}

fn containsNodeId(node_ids: []const u64, node_id: u64) bool {
    for (node_ids) |existing| {
        if (existing == node_id) return true;
    }
    return false;
}

pub const consumer_tests = consumerTests();
fn consumerTests() type {
    if (!@import("builtin").is_test) return struct {};
    const test_owner_root = @import("antfly_source_root");
    if (@hasDecl(test_owner_root, "implementation_tests_only") and test_owner_root.implementation_tests_only) return struct {};
    const Suite = struct {
        test "SQL relation lifetime native local routing bypasses active raft replicas and bulk leader fallback" {
            const Stub = struct {
                missing: bool = false,
                bounded_reads: usize = 0,
                cancelled: std.atomic.Value(bool) = .init(false),
                fn checkBudget(ptr: *anyopaque, budget: table_catalog.RoutingBudget) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqual(@as(?u64, 65 * std.time.ns_per_s), budget.deadline_ns);
                    self.cancelled.store(true, .release);
                    defer self.cancelled.store(false, .release);
                    try std.testing.expect(budget.cancellation.isCancelled());
                }
                fn tableSnapshot(ptr: *anyopaque, _: []const u8, budget: table_catalog.RoutingBudget, authoritative: bool) !metadata_api.CatalogRoutingSnapshot {
                    try std.testing.expect(authoritative);
                    try checkBudget(ptr, budget);
                    return error.CatalogGenerationChanged;
                }
                fn freeTable(_: *anyopaque, _: *metadata_api.CatalogRoutingSnapshot) void {}
                fn ownerSnapshot(ptr: *anyopaque, budget: table_catalog.RoutingBudget) !metadata_api.AdminSnapshot {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try checkBudget(ptr, budget);
                    self.bounded_reads += 1;
                    return snapshot(ptr);
                }
                fn snapshot(ptr: *anyopaque) !metadata_api.AdminSnapshot {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    return .{
                        .status = .{ .metadata_group_id = 1, .metrics = .{} },
                        .tables = &.{},
                        .ranges = &.{},
                        .stores = if (self.missing) &.{} else @constCast((&[_]metadata_table_manager.StoreRecord{
                            .{ .store_id = 8, .node_id = 7, .role = "data", .api_url = "http://native-owner", .health_class = "healthy", .live = true },
                        })[0..]),
                        .placement_intents = &.{},
                        .split_transitions = &.{},
                        .merge_transitions = &.{},
                        .merged_group_statuses = &.{},
                    };
                }
                fn free(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
                fn fence(_: *anyopaque, group: u64) !?metadata_api.CatalogRouteFence {
                    return .{ .metadata_group_id = 1, .catalog_revision = 2, .table_id = 3, .topology_epoch = 4, .route = .{
                        .group_id = group,
                        .range_id = 6,
                        .identity_namespace = .{ .table_id = 3, .shard_id = group, .range_id = 6 },
                        .execution = .{ .native_local = .{ .kind = .unlogged, .owner_node_id = 7, .owner_store_id = 8, .generation_instance = @splat(9), .data_generation = 10 } },
                    } };
                }
                fn local(_: *anyopaque) u64 {
                    return 1;
                }
                fn status(_: *anyopaque, _: u64) raft_host.HostedReplicaStatus {
                    return .active;
                }
                fn leader(_: *anyopaque, _: u64, _: RouteBudget) ?u64 {
                    return 1;
                }
                fn endpoint(_: *anyopaque, _: std.mem.Allocator, _: u64, _: RouteBudget) !?[]u8 {
                    return error.UnexpectedReplicaFallback;
                }
                fn bulk(_: *anyopaque, _: std.mem.Allocator, _: []const u64, _: RoutePolicy, _: RouteBudget) !?[]GroupRoute {
                    return error.UnexpectedRaftFanout;
                }
            };
            var stub: Stub = .{};
            const catalog: table_catalog.CatalogSource = .{ .ptr = &stub, .vtable = &.{ .admin_snapshot = Stub.snapshot, .free_admin_snapshot = Stub.free, .route_fence = Stub.fence } };
            const router: HostedGroupRouter = .{ .ptr = &stub, .vtable = &.{ .local_node_id = Stub.local, .local_status = Stub.status, .group_leader_node_id = Stub.leader, .node_base_uri = Stub.endpoint, .resolve_group_routes = Stub.bulk } };
            const routes = (try resolveGroupRoutes(std.testing.allocator, catalog, router, &.{ 11, 12 }, .prefer_leader)).?;
            defer freeGroupRoutes(std.testing.allocator, routes);
            for (routes) |route| {
                try std.testing.expect(route == .remote);
                try std.testing.expectEqual(@as(u64, 7), route.remote.node_id);
            }
            stub.missing = true;
            try std.testing.expectError(error.SqlRelationOwnerUnavailable, resolveGroupRoute(std.testing.allocator, catalog, router, 11, .any_active));

            // Both cuts cross the same clock and cancellation boundary.
            const Clock = @import("vopr").vopr_io.VoprIo;
            var caller = try Clock.init(.{ .monotonic_ns = 2 * std.time.ns_per_s });
            defer caller.deinit();
            var source = try Clock.init(.{ .monotonic_ns = 62 * std.time.ns_per_s });
            defer source.deinit();
            var callbacks = catalog.vtable.*;
            callbacks.table_routing_snapshot_with_budget = Stub.tableSnapshot;
            callbacks.free_routing_snapshot = Stub.freeTable;
            callbacks.admin_snapshot_with_budget = Stub.ownerSnapshot;
            const live: table_catalog.CatalogSource = .{ .ptr = &stub, .vtable = &callbacks, .io = table_catalog.RoutingBudget.initIo(null, source.io()).io };
            const bounded = router.withBudget(.{ .clock = .initIo(5 * std.time.ns_per_s, caller.io()), .cancellation = .fromAtomic(&stub.cancelled) });
            try std.testing.expectError(error.CatalogGenerationChanged, resolveTableGroupRoutes(std.testing.allocator, live, bounded, "rows", &.{11}, .prefer_leader));
            try std.testing.expectError(error.SqlRelationOwnerUnavailable, resolveGroupRoute(std.testing.allocator, live, bounded, 11, .any_active));

            // Catalog-backed replica discovery and issuer lookup use the
            // same caller budget as native owner lookup, even on a miss.
            var backed = CatalogBackedGroupRouter.init(live, 0);
            const peers = backed.router().withBudget(bounded.budget);
            const before = stub.bounded_reads;
            try std.testing.expect(peers.groupLeaderNodeId(11) == null);
            try std.testing.expectEqual(.absent, peers.nodeStatus(7, 11).?);
            const ids = (try peers.groupNodeIds(std.testing.allocator, 11)).?;
            defer std.testing.allocator.free(ids);
            try std.testing.expectEqual(0, ids.len);
            try std.testing.expect(try peers.nodeBaseUri(std.testing.allocator, 7) == null);
            try std.testing.expect(try peers.nodeBaseUriForGroup(std.testing.allocator, 11, 7) == null);
            try std.testing.expectEqual(before + 5, stub.bounded_reads);
        }

        test "resolve group route allows stale reads on local active replica" {
            const FakeCatalog = struct {
                fn iface() table_catalog.CatalogSource {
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
                fn iface() HostedGroupRouter {
                    return .{
                        .ptr = undefined,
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

                fn localStatus(_: *anyopaque, _: u64) raft_host.HostedReplicaStatus {
                    return .active;
                }

                fn groupLeaderNodeId(_: *anyopaque, _: u64, _: RouteBudget) ?u64 {
                    return 2;
                }

                fn nodeStatus(_: *anyopaque, node_id: u64, _: u64, _: RouteBudget) raft_host.HostedReplicaStatus {
                    return if (node_id == 1 or node_id == 2) .active else .absent;
                }

                fn nodeBaseUri(_: *anyopaque, alloc: std.mem.Allocator, node_id: u64, _: RouteBudget) !?[]u8 {
                    return try std.fmt.allocPrint(alloc, "http://node-{d}", .{node_id});
                }
            };

            var route = (try resolveGroupRoute(std.testing.allocator, FakeCatalog.iface(), FakeRouter.iface(), 77, .any_active)).?;
            defer route.deinit(std.testing.allocator);
            try std.testing.expect(route == .local);
        }

        test "resolve group route prefers leader for strong reads and writes" {
            const FakeCatalog = struct {
                fn iface() table_catalog.CatalogSource {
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
                fn iface() HostedGroupRouter {
                    return .{
                        .ptr = undefined,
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

                fn localStatus(_: *anyopaque, _: u64) raft_host.HostedReplicaStatus {
                    return .active;
                }

                fn groupLeaderNodeId(_: *anyopaque, _: u64, _: RouteBudget) ?u64 {
                    return 2;
                }

                fn nodeStatus(_: *anyopaque, node_id: u64, _: u64, _: RouteBudget) raft_host.HostedReplicaStatus {
                    return if (node_id == 1 or node_id == 2) .active else .absent;
                }

                fn nodeBaseUri(_: *anyopaque, alloc: std.mem.Allocator, node_id: u64, _: RouteBudget) !?[]u8 {
                    return try std.fmt.allocPrint(alloc, "http://node-{d}", .{node_id});
                }
            };

            var route = (try resolveGroupRoute(std.testing.allocator, FakeCatalog.iface(), FakeRouter.iface(), 77, .prefer_leader)).?;
            defer route.deinit(std.testing.allocator);
            switch (route) {
                .local => return error.TestExpectedRemoteLeaderRoute,
                .remote => |remote| try std.testing.expectEqual(@as(u64, 2), remote.node_id),
            }
        }

        test "resolve group routes uses one router-owned snapshot callback for fanout" {
            const State = struct {
                batch_calls: usize = 0,
                scalar_calls: usize = 0,
                omit_last_route: bool = false,
                failure: ?anyerror = null,

                const abi = @import("antfly_runtime_abi");
                fn foreignDispatch(call: *const abi.native_abi.CallContract, callback: *const anyopaque, args: *const anyopaque, output: ?*anyopaque) callconv(.c) abi.error_abi.Status {
                    return HostedGroupRouter.Boundary.local_dispatch(call, callback, args, output);
                }

                fn unexpectedSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
                    return error.UnexpectedCatalogRead;
                }

                fn freeSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {
                    unreachable;
                }

                fn localNodeId(_: *anyopaque) u64 {
                    return 1;
                }

                fn localStatus(_: *anyopaque, _: u64) raft_host.HostedReplicaStatus {
                    return .absent;
                }

                fn nodeBaseUri(ptr: *anyopaque, alloc: std.mem.Allocator, node_id: u64, _: RouteBudget) !?[]u8 {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.scalar_calls += 1;
                    if (self.failure) |err| return err;
                    return try std.fmt.allocPrint(alloc, "http://scalar-{d}", .{node_id});
                }

                fn resolveRoutes(
                    ptr: *anyopaque,
                    alloc: std.mem.Allocator,
                    group_ids: []const u64,
                    policy: RoutePolicy,
                    _: RouteBudget,
                ) !?[]GroupRoute {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.batch_calls += 1;
                    if (self.failure) |err| return err;
                    try std.testing.expectEqual(RoutePolicy.prefer_leader, policy);
                    const route_count = group_ids.len - @intFromBool(self.omit_last_route and group_ids.len != 0);
                    const routes = try alloc.alloc(GroupRoute, route_count);
                    var initialized: usize = 0;
                    errdefer {
                        for (routes[0..initialized]) |*route| route.deinit(alloc);
                        alloc.free(routes);
                    }
                    for (group_ids[0..route_count], 0..) |group_id, index| {
                        routes[index] = .{ .remote = .{
                            .node_id = group_id + 100,
                            .base_uri = try std.fmt.allocPrint(alloc, "http://group-{d}", .{group_id}),
                        } };
                        initialized += 1;
                    }
                    return routes;
                }
            };

            var state = State{};
            const router: HostedGroupRouter = .{
                .ptr = &state,
                .vtable = &.{
                    .local_node_id = State.localNodeId,
                    .local_status = State.localStatus,
                    .node_base_uri = State.nodeBaseUri,
                    .resolve_group_routes = State.resolveRoutes,
                },
            };
            const catalog: table_catalog.CatalogSource = .{
                .ptr = &state,
                .vtable = &.{ .admin_snapshot = State.unexpectedSnapshot, .free_admin_snapshot = State.freeSnapshot },
            };
            const routes = (try resolveGroupRoutes(
                std.testing.allocator,
                catalog,
                router,
                &.{ 7, 9, 11 },
                .prefer_leader,
            )).?;
            defer freeGroupRoutes(std.testing.allocator, routes);
            try std.testing.expectEqual(@as(usize, 1), state.batch_calls);
            try std.testing.expectEqual(@as(usize, 0), state.scalar_calls);
            try std.testing.expectEqual(@as(u64, 107), routes[0].remote.node_id);
            try std.testing.expectEqualStrings("http://group-11", routes[2].remote.base_uri);

            var single = (try resolveGroupRoute(std.testing.allocator, catalog, router, 11, .prefer_leader)).?;
            defer single.deinit(std.testing.allocator);
            try std.testing.expectEqualStrings("http://group-11", single.remote.base_uri);
            try std.testing.expectEqual(@as(usize, 2), state.batch_calls);
            try std.testing.expectEqual(@as(usize, 0), state.scalar_calls);

            state.omit_last_route = true;
            try std.testing.expectError(
                error.InvalidGroupRouteBatch,
                resolveGroupRoute(std.testing.allocator, catalog, router, 11, .prefer_leader),
            );
            try std.testing.expectError(
                error.InvalidGroupRouteBatch,
                resolveGroupRoutes(std.testing.allocator, catalog, router, &.{ 7, 9, 11 }, .prefer_leader),
            );
            try std.testing.expectEqual(@as(usize, 4), state.batch_calls);
            try std.testing.expectError(error.Timeout, resolveGroupRoutes(std.testing.allocator, catalog, router.withBudget(.{ .clock = .{ .deadline_ns = 0 } }), &.{7}, .prefer_leader));
            var canceled = std.atomic.Value(bool).init(true);
            try std.testing.expectError(error.Cancelled, resolveGroupRoute(std.testing.allocator, catalog, router.withBudget(.{ .cancellation = @import("antfly_cancellation").CancellationToken.fromAtomic(&canceled) }), 7, .prefer_leader));
            try std.testing.expectEqual(@as(usize, 4), state.batch_calls);

            var mounted = router;
            mounted.boundary_dispatch = State.foreignDispatch;
            state.omit_last_route = false;
            const alloc = std.testing.allocator;
            const fanout = (try resolveGroupRoutes(alloc, catalog, mounted, &.{ 7, 9 }, .prefer_leader)).?;
            defer freeGroupRoutes(alloc, fanout);
            try std.testing.expectEqualStrings("http://group-9", fanout[1].remote.base_uri);
            var control = (try resolveGroupRoute(alloc, catalog, mounted, 7, .prefer_leader)).?;
            defer control.deinit(alloc);
            try std.testing.expectEqualStrings("http://group-7", control.remote.base_uri);

            // A deadline reached inside the distributed runtime must still
            // be a deadline when SQL interprets it in the API kernel.
            for ([_]anyerror{ error.Timeout, error.DeadlineExceeded, error.CatalogRoutingSnapshotTimeout, error.Cancelled }) |failure| {
                state.failure = failure;
                try std.testing.expectError(failure, resolveGroupRoute(alloc, catalog, mounted, 7, .prefer_leader));
                try std.testing.expectError(failure, resolveGroupRoutes(alloc, catalog, mounted, &.{ 7, 9 }, .prefer_leader));
            }
            // Only an actual ABI crossing hides an archive-private error.
            state.failure = error.PrivateRouterFailure;
            try std.testing.expectError(error.PrivateRouterFailure, router.nodeBaseUri(alloc, 7));
            @import("antfly_test_error_logs").expectErrorLogs(3);
            try std.testing.expectError(error.RuntimeBoundaryFailure, mounted.nodeBaseUri(alloc, 7));
            try std.testing.expectError(error.RuntimeBoundaryFailure, resolveGroupRoute(alloc, catalog, mounted, 7, .prefer_leader));
            try std.testing.expectError(error.RuntimeBoundaryFailure, resolveGroupRoutes(alloc, catalog, mounted, &.{ 7, 9 }, .prefer_leader));
        }

        test "SQL relation lifetime native routing keeps session issuers separate from exact data stores" {
            const Stub = struct {
                fn issuer(_: *anyopaque, _: std.mem.Allocator, _: u64, _: RouteBudget) !?[]u8 {
                    return error.UnexpectedSessionLookup;
                }
                fn snapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
                    return .{
                        .status = .{ .metadata_group_id = 1, .metrics = .{} },
                        .tables = &.{},
                        .ranges = &.{},
                        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{
                            .{ .store_id = 1, .node_id = 7, .role = "metadata", .api_url = "http://issuer", .health_class = "healthy", .live = true },
                            .{ .store_id = 3, .node_id = 7, .role = "data", .api_url = "http://offline", .health_class = "unhealthy", .live = false },
                            .{ .store_id = 2, .node_id = 7, .role = "data", .api_url = "http://owner", .health_class = "healthy", .live = true },
                        })[0..]),
                        .placement_intents = &.{},
                        .split_transitions = &.{},
                        .merge_transitions = &.{},
                        .merged_group_statuses = &.{},
                    };
                }
                fn release(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
            };
            var stub: Stub = .{};
            const catalog: table_catalog.CatalogSource = .{ .ptr = &stub, .vtable = &.{ .admin_snapshot = Stub.snapshot, .free_admin_snapshot = Stub.release } };
            var backed = CatalogBackedGroupRouter.init(catalog, 1);
            const router = backed.withNodeResolver(Stub.issuer);
            const a = std.testing.allocator;
            const uri = (try router.nativeOwnerUri(catalog, a, 7, 2)).?;
            defer a.free(uri);
            try std.testing.expectEqualStrings("http://owner", uri);
            try std.testing.expect(try router.nativeOwnerUri(catalog, a, 7, 1) == null);
            try std.testing.expect(try router.nativeOwnerUri(catalog, a, 8, 2) == null);
            try std.testing.expect(try router.nativeOwnerUri(catalog, a, 7, 3) == null);
            try std.testing.expectError(error.UnexpectedSessionLookup, router.nodeBaseUri(a, 7));
        }

        test "catalog backed router routes metadata-owned writes to placement leader api url" {
            const FakeCatalog = struct {
                calls: usize = 0,
                frees: usize = 0,
                expected: u64,
                fail: bool = false,

                fn iface(self: *@This()) table_catalog.CatalogSource {
                    return .{
                        .ptr = self,
                        .vtable = &.{
                            .admin_snapshot = unexpected,
                            .admin_snapshot_with_budget = adminSnapshot,
                            .free_admin_snapshot = freeAdminSnapshot,
                        },
                    };
                }

                fn unexpected(_: *anyopaque) !metadata_api.AdminSnapshot {
                    return error.MissingBudget;
                }
                fn adminSnapshot(ptr: *anyopaque, budget: table_catalog.RoutingBudget) !metadata_api.AdminSnapshot {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.calls += 1;
                    try std.testing.expectEqual(self.expected, budget.deadline_ns orelse return error.MissingBudget);
                    if (self.fail) return error.CatalogRoutingSnapshotTimeout;
                    return .{
                        .status = .{ .metadata_group_id = 1, .metrics = .{} },
                        .tables = @constCast((&[_]metadata_table_manager.TableRecord{})[0..]),
                        .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{
                            .{ .store_id = 10, .node_id = 1, .api_url = "http://node-1", .role = "data", .health_class = "healthy", .live = true },
                            .{ .store_id = 20, .node_id = 2, .api_url = "http://node-2", .role = "data", .health_class = "healthy", .live = true },
                        })[0..]),
                        .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{
                            .{ .store_id = 10, .record = .{ .group_id = 77, .replica_id = 1, .local_node_id = 1 } },
                            .{ .store_id = 20, .record = .{ .group_id = 77, .replica_id = 2, .local_node_id = 2 } },
                        })[0..]),
                        .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
                        .merged_group_statuses = @constCast((&[_]metadata_reconciler.MergedGroupStatus{
                            .{ .group_id = 77, .leader_known = true, .leader_store_id = 20 },
                        })[0..]),
                    };
                }

                fn freeAdminSnapshot(ptr: *anyopaque, _: *metadata_api.AdminSnapshot) void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.frees += 1;
                }
            };

            const alloc = std.testing.allocator;
            const budget = RouteBudget.fromTimeoutMs(30_000);
            var fixture = FakeCatalog{ .expected = budget.clock.deadline_ns.? };
            const catalog = fixture.iface();
            var catalog_router = CatalogBackedGroupRouter.init(catalog, 0);
            const router = catalog_router.router().withBudget(budget);
            const active = (try router.orderedEndpoint(std.testing.allocator, 77)) orelse return error.TestExpectedRemoteLeaderRoute;
            defer std.testing.allocator.free(active);
            try std.testing.expectEqualStrings("http://node-2", active);
            try std.testing.expectEqual(1, fixture.calls);
            fixture.fail = true;
            try std.testing.expectError(error.CatalogRoutingSnapshotTimeout, router.orderedEndpoint(std.testing.allocator, 77));
            try std.testing.expectEqual(2, fixture.calls);
            fixture.fail = false;
            var stopped = std.atomic.Value(bool).init(true);
            const canceled = router.withBudget(.{ .cancellation = .fromAtomic(&stopped) });
            try std.testing.expectError(error.Cancelled, canceled.orderedEndpoint(std.testing.allocator, 77));
            try std.testing.expectEqual(2, fixture.calls);
            try std.testing.expectEqual(1, fixture.frees);
            fixture.calls = 0;
            fixture.frees = 0;
            const routes = (try resolveGroupRoutes(alloc, catalog, router, &.{ 77, 77 }, .prefer_leader)) orelse return error.MissingRoutes;
            defer freeGroupRoutes(alloc, routes);
            try std.testing.expectEqual(2, routes.len);
            for (routes) |route| switch (route) {
                .local => return error.TestExpectedRemoteLeaderRoute,
                .remote => |remote| {
                    try std.testing.expectEqual(@as(u64, 2), remote.node_id);
                    try std.testing.expectEqualStrings("http://node-2", remote.base_uri);
                },
            };
            try std.testing.expectEqual(1, fixture.calls);
            try std.testing.expectEqual(1, fixture.frees);
            // No partial batch on failure. The missing group releases the first URI.
            try std.testing.expect((try resolveGroupRoutes(alloc, catalog, router, &.{ 77, 999 }, .prefer_leader)) == null);
            try std.testing.expectEqual(2, fixture.calls);
            try std.testing.expectEqual(2, fixture.frees);
            fixture.fail = true;
            try std.testing.expectError(error.CatalogRoutingSnapshotTimeout, router.groupLeaderNodeIdChecked(77));
            try std.testing.expectError(error.CatalogRoutingSnapshotTimeout, router.nodeStatusChecked(2, 77));
            try std.testing.expectError(error.CatalogRoutingSnapshotTimeout, router.groupNodeIds(alloc, 77));
            try std.testing.expectError(error.CatalogRoutingSnapshotTimeout, router.nodeBaseUriForGroup(alloc, 77, 2));
            try std.testing.expectError(error.CatalogRoutingSnapshotTimeout, resolveGroupRoute(alloc, catalog, router, 77, .prefer_leader));
            try std.testing.expectEqual(7, fixture.calls);
            try std.testing.expectEqual(2, fixture.frees);
        }

        test "catalog backed router defers only failed origins within the admitted roster" {
            var router = CatalogBackedGroupRouter.init(undefined, 0);
            const stores = [_]metadata_table_manager.StoreRecord{
                .{ .store_id = 1, .node_id = 1, .api_url = "http://a:123" },
                .{ .store_id = 2, .node_id = 2, .api_url = "http://a:1234" },
                .{ .store_id = 3, .node_id = 3, .api_url = "http://extra" },
            };
            const routes = router.router();
            try std.testing.expect(!routes.observeReadEndpointFailure("http://a:123/read", error.ReadIndexTimeout));
            try std.testing.expect(routes.observeReadEndpointFailure("http://a:123/read", error.ConnectionRefused));
            const until = router.read_endpoint_backoff.latest_until_ns.load(.acquire);
            var ids = [_]u64{ 1, 2 };
            preferReachable(&router, &ids, &stores, until - 1);
            try std.testing.expectEqualSlices(u64, &.{ 2, 1 }, &ids);
            ids = .{ 1, 2 };
            preferReachable(&router, &ids, &stores, until);
            try std.testing.expectEqualSlices(u64, &.{ 1, 2 }, &ids);
        }

        test "catalog backed router skips non-serving relocation placements" {
            const FakeCatalog = struct {
                quepaxa: bool = false,
                ready: bool = false,

                fn iface(self: *@This()) table_catalog.CatalogSource {
                    return .{
                        .ptr = self,
                        .vtable = &.{
                            .admin_snapshot = adminSnapshot,
                            .free_admin_snapshot = freeAdminSnapshot,
                        },
                    };
                }

                fn placements(comptime quepaxa: bool, comptime ready: bool) []raft_reconciler.PlacementIntent {
                    return @constCast((&[_]raft_reconciler.PlacementIntent{
                        .{ .store_id = 10, .record = .{ .group_id = 77, .replica_id = 1, .local_node_id = 1, .metadata_version = 1, .bootstrap_mode = if (quepaxa) .quepaxa_genesis else .empty }, .serving_state = .serving },
                        .{ .store_id = 20, .record = .{ .group_id = 77, .replica_id = 2, .local_node_id = 2, .metadata_version = 1, .bootstrap_mode = if (quepaxa) .quepaxa_genesis else .empty }, .serving_state = if (ready) .serving else .bootstrapping },
                    })[0..]);
                }

                fn adminSnapshot(raw: *anyopaque) !metadata_api.AdminSnapshot {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    return .{
                        .status = .{ .metadata_group_id = 1, .metrics = .{} },
                        .tables = @constCast((&[_]metadata_table_manager.TableRecord{})[0..]),
                        .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{
                            .{ .store_id = 10, .node_id = 1, .api_url = "http://node-1", .role = "data", .health_class = "healthy", .live = true },
                            .{ .store_id = 20, .node_id = 2, .api_url = "http://node-2", .role = "data", .health_class = "healthy", .live = true },
                        })[0..]),
                        .placement_intents = if (self.ready) placements(true, true) else if (self.quepaxa) placements(true, false) else placements(false, false),
                        .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
                        .merged_group_statuses = if (self.ready) &.{} else @constCast((&[_]metadata_reconciler.MergedGroupStatus{
                            .{ .group_id = 77, .leader_known = true, .leader_store_id = 20 },
                        })[0..]),
                    };
                }

                fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
            };

            var catalog: FakeCatalog = .{};
            var catalog_router = CatalogBackedGroupRouter.init(catalog.iface(), 0);
            try std.testing.expectEqual(raft_host.HostedReplicaStatus.absent, catalog_router.router().nodeStatus(2, 77).?);
            var route = (try resolveGroupRoute(std.testing.allocator, catalog.iface(), catalog_router.router(), 77, .prefer_leader)).?;
            defer route.deinit(std.testing.allocator);
            switch (route) {
                .local => return error.TestExpectedRemoteServingRoute,
                .remote => |remote| {
                    try std.testing.expectEqual(@as(u64, 1), remote.node_id);
                    try std.testing.expectEqualStrings("http://node-1", remote.base_uri);
                },
            }
            try std.testing.expectEqual(null, try catalog_router.router().orderedEndpoint(std.testing.allocator, 77));
            catalog.quepaxa = true;
            const voter = (try catalog_router.router().orderedEndpoint(std.testing.allocator, 77)) orelse return error.TestExpectedRemoteServingRoute;
            defer std.testing.allocator.free(voter);
            try std.testing.expectEqualStrings("http://node-1", voter);
            const a = std.testing.allocator;
            const routes = catalog_router.router();
            try std.testing.expect(try alternateOnRefusedConnect(a, catalog.iface(), routes, 77, voter, error.ConnectionRefused) == null);
            // A routing hint can name a follower while the elected leader's
            // first report is in flight. Never visit a bootstrapping owner.
            try std.testing.expect(try placementRoute(a, catalog.iface(), routes, 77, 1) == null);
            catalog.ready = true;
            for ([_]u64{ 1, 2 }) |previous| {
                var next = (try placementRoute(a, catalog.iface(), routes, 77, previous)) orelse return error.TestExpectedRemoteServingRoute;
                defer next.deinit(a);
                try std.testing.expectEqual(3 - previous, next.remote.node_id);
            }
            for ([_]anyerror{ error.Timeout, error.ConnectionResetByPeer, error.RestoreValidationPending, error.Canceled }) |err|
                try std.testing.expect(try alternateOnRefusedConnect(a, catalog.iface(), routes, 77, voter, err) == null);
            var replacement = (try alternateOnRefusedConnect(a, catalog.iface(), routes, 77, voter, error.ConnectionRefused)).?;
            defer replacement.deinit(a);
            try std.testing.expectEqualStrings("http://node-2", replacement.remote.base_uri);
            try std.testing.expectError(error.Timeout, alternateOnRefusedConnect(a, catalog.iface(), routes.withBudget(.{ .clock = .{ .deadline_ns = 0 } }), 77, voter, error.ConnectionRefused));
        }
    };
    return Suite;
}
comptime {
    if (@import("builtin").is_test) _ = consumer_tests;
}
