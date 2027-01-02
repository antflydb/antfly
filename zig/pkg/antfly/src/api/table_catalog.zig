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

const builtin = @import("builtin");
const std = @import("std");
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const record_reader = @import("antfly-json").records;
const metadata_admin = @import("../metadata/admin.zig");
const metadata_api = @import("../metadata/api.zig");
const metadata_server = @import("../metadata/server.zig");
const metadata_service = @import("../metadata/service.zig");
const metadata_table_manager = @import("../metadata/table_manager.zig");
const metadata_transition_state = @import("../metadata/transition_state.zig");
const metadata_reconciler = @import("../metadata/reconciler.zig");
const platform_clock = @import("antfly_platform").clock;
const platform_time = @import("antfly_platform").time;
const raft_reconciler = @import("../raft/reconciler.zig");
const tables_api = @import("tables.zig");
const runtime_io_abi = @import("antfly_runtime_abi").io_abi;

/// One absolute monotonic budget shared by snapshot capture and all CPU-side
/// routing work that follows it. The periodic checkpoint keeps large catalog
/// scans interruptible without putting a clock read on every range.
pub const RoutingBudget = @import("antfly_local_sources").api_routing_budget.RoutingBudget;

/// Borrowed for a synchronous routing operation. Admission can carry a
/// renewable lease independent of the caller's cancellation signal. Never
/// copy a token referring to this pair into a stored route or pending job.
pub const AdmissionCancellation = @import("antfly_local_sources").api_routing_budget.AdmissionCancellation;

test "retained read client search cohort bounds fallback identity snapshots through pinned routing" {
    const Fixture = struct {
        stop: std.atomic.Value(bool) = .init(false),
        frees: usize = 0,

        fn capture(ptr: *anyopaque, budget: RoutingBudget) !metadata_api.AdminSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(?u64, std.math.maxInt(u64)), budget.deadline_ns);
            self.stop.store(true, .release);
            return emptyAdminSnapshot(ptr);
        }

        fn release(ptr: *anyopaque, _: *metadata_api.AdminSnapshot) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.frees += 1;
        }
    };
    const a = std.testing.allocator;
    var state = Fixture{};
    const base: CatalogSource = .{ .ptr = &state, .vtable = &.{
        .admin_snapshot = emptyAdminSnapshot,
        .admin_snapshot_with_budget = Fixture.capture,
        .free_admin_snapshot = Fixture.release,
    } };
    const generation = try RoutingGeneration.create(a, .{ .tables = &.{}, .ranges = &.{} }, .{});
    var session = generation.session(a, base, true);
    defer session.deinit();
    const budget = RoutingBudget{ .cancellation = .fromAtomic(&state.stop), .deadline_ns = std.math.maxInt(u64) };
    try std.testing.expectError(error.Canceled, validateIdentityWithBudget(a, session.catalog(), "docs", false, budget));
    try std.testing.expectEqual(1, state.frees);
}

test "retained read client search cohort keeps request and admission cancellation independent" {
    const Check = struct {
        count: usize = 0,
        fn renew(raw: *const anyopaque) !void {
            const state: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            state.count += 1;
            if (state.count > 1) return error.LeaseExpired;
        }
    };
    var state = Check{};
    const lease: @FieldType(RoutingBudget, "cancellation") = .{ .ptr = &state, .check_fn = Check.renew };
    const same = AdmissionCancellation{ .request = lease, .admission = lease };
    try same.token().check();
    try std.testing.expectEqual(1, state.count);

    var stop = std.atomic.Value(bool).init(false);
    const both = AdmissionCancellation{ .request = .fromAtomic(&stop), .admission = lease };
    const swapped = AdmissionCancellation{ .request = lease, .admission = .fromAtomic(&stop) };
    try std.testing.expect(!both.token().isCancelled());
    try std.testing.expect(!swapped.token().isCancelled());
    var another = Check{};
    const two_leases = AdmissionCancellation{ .request = lease, .admission = .{ .ptr = &another, .check_fn = Check.renew } };
    try std.testing.expect(two_leases.token().is_cancelled_fn == null);
    try std.testing.expectEqual(1, state.count);
    try std.testing.expectError(error.LeaseExpired, both.token().check());
    stop.store(true, .release);
    try std.testing.expect(both.token().isCancelled());
    try std.testing.expect(swapped.token().isCancelled());
    try std.testing.expectError(error.Canceled, both.token().check());
    try std.testing.expectEqual(2, state.count);
}

/// Narrow a fence in its own clock domain. A timestamp and its clock are one
/// budget; callers must never compare raw timestamps from different clocks.
pub fn narrowRouteFenceBudget(fence: *metadata_api.CatalogRouteFence, source: RoutingBudget) void {
    const target = RoutingBudget{ .io = fence.admission_deadline_io };
    const incoming = target.deadlineFrom(source) orelse return;
    fence.admission_deadline_ns = if (fence.admission_deadline_ns) |current|
        @min(current, incoming)
    else
        incoming;
}

fn cloneGroupIdsUntil(
    alloc: std.mem.Allocator,
    source: []const u64,
    budget: RoutingBudget,
) ![]u64 {
    try budget.checkpoint();
    const ids = try alloc.alloc(u64, source.len);
    errdefer alloc.free(ids);
    for (source, ids, 0..) |group_id, *owned_group_id, index| {
        try budget.checkpointIndex(index);
        owned_group_id.* = group_id;
    }
    try budget.checkpoint();
    return ids;
}

pub const CatalogSource = struct {
    ptr: *anyopaque,
    vtable: *const VTable,
    /// Authority for process-local routing deadlines, propagated through
    /// request-scoped projections as well as remote capture and retries.
    io: ?runtime_io_abi.Borrow = null,

    /// Exact local source identity. Matching metadata group IDs alone
    /// cannot certify equal routing policies or a common cache.
    pub fn sameSource(self: CatalogSource, other: CatalogSource) bool {
        return self.ptr == other.ptr and self.vtable == other.vtable;
    }

    pub fn budget(self: CatalogSource, deadline_ns: ?u64) RoutingBudget {
        return .{ .deadline_ns = deadline_ns, .io = self.io };
    }

    /// Routing deadlines belong to this catalog, not necessarily to the
    /// request executor. Preserve remaining time when crossing clock domains.
    /// In particular, Threaded .awake and native MONOTONIC differ on Darwin.
    pub fn deadlineFrom(self: CatalogSource, source: RoutingBudget) ?u64 {
        return self.budget(null).deadlineFrom(source);
    }

    pub fn translateBudget(self: CatalogSource, source: RoutingBudget) RoutingBudget {
        var translated = self.budget(self.deadlineFrom(source));
        translated.cancellation = source.cancellation;
        return translated;
    }

    pub fn requestBudget(self: CatalogSource, context: @import("antfly_local_sources").api_operation.RequestContext) RoutingBudget {
        return self.translateBudget(.{ .deadline_ns = context.deadline_ns, .io = context.deadline_io, .cancellation = context.cancellation });
    }

    pub fn routeFenceDeadline(self: CatalogSource, fence: metadata_api.CatalogRouteFence) ?u64 {
        return self.deadlineFrom(.{ .deadline_ns = fence.admission_deadline_ns, .io = fence.admission_deadline_io });
    }

    pub fn exportCatalog(self: CatalogSource, alloc: std.mem.Allocator) ![]u8 {
        // A missing capability cannot prove that no logical catalog exists.
        const capture = self.vtable.export_catalog orelse return error.UnsupportedOperation;
        return capture(self.ptr, alloc);
    }

    pub const VTable = struct {
        /// Caller-owned bounded allocation region; the vote must be read before
        /// storage owner fences are acquired. No routing-cache fallback exists.
        graph_preparation_read: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, request: @import("../system_catalog/graph_preparation.zig").Source, deadline_ns: ?u64) anyerror!@import("../system_catalog/graph_preparation.zig").Prepared = null,
        sql_relation_boot: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, query: @import("../metadata/sql/relation_lifecycle/boots.zig").Query, deadline_ns: ?u64) anyerror!@import("../metadata/sql/relation_lifecycle/boots.zig").Observation = null,
        restore_scope_for_group: ?*const fn (ptr: *anyopaque, table_name: []const u8, group_id: u64) anyerror!?[32]u8 = null,
        restore_plan_for_group: ?*const fn (ptr: *anyopaque, table_name: []const u8, group_id: u64) anyerror!?[16]u8 = null,
        /// Snapshot slices and all transitively referenced bytes must remain
        /// valid until the matching `free_admin_snapshot` call returns.
        transaction_snapshot: ?*const fn (ptr: *anyopaque, request: @import("antfly_local_sources").api_operation.RequestContext) anyerror!?metadata_api.AdminSnapshot = null,
        admin_snapshot: *const fn (ptr: *anyopaque) anyerror!metadata_api.AdminSnapshot,
        admin_snapshot_with_budget: ?*const fn (*anyopaque, RoutingBudget) anyerror!metadata_api.AdminSnapshot = null,
        free_admin_snapshot: *const fn (ptr: *anyopaque, snapshot: *metadata_api.AdminSnapshot) void,
        export_catalog: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator) anyerror![]u8 = null,
        catalog_identity: ?*const fn (ptr: *anyopaque) anyerror!metadata_api.CatalogIdentity = null,
        /// First-class table/range routing capability. First-party sources must
        /// override the unsupported defaults; test doubles that never route may
        /// retain them without silently falling back to an admin snapshot.
        routing_snapshot: *const fn (ptr: *anyopaque, deadline_ns: ?u64) anyerror!metadata_api.CatalogRoutingSnapshot = unsupportedRoutingSnapshot,
        /// Retained, immutable snapshot and indexes. The returned reference is
        /// owned by the caller. Authoritative captures must still cross the
        /// source's read barrier; an eventual cache hit never proves absence.
        acquire_routing_generation: ?*const fn (ptr: *anyopaque, budget: RoutingBudget, authoritative: bool) anyerror!*RoutingGeneration = null,
        /// Opportunistic local reference only. Admission can verify the
        /// target table on its metadata cut when the cache is cold or busy.
        cached_routing_generation: ?*const fn (*anyopaque) ?*RoutingGeneration = null,
        /// Authoritative table fence and membership of an optional parked group.
        repair_route: ?*const fn (ptr: *anyopaque, table_name: []const u8, group_id: ?u64, budget: RoutingBudget) anyerror!?RepairRoute = null,
        /// Allocation-efficient point projection used by mutation routing.
        /// It returns the same owned wire type with zero or one table.
        table_routing_snapshot_with_budget: ?*const fn (*anyopaque, []const u8, RoutingBudget, bool) anyerror!metadata_api.CatalogRoutingSnapshot = null,
        table_routing_snapshot: ?*const fn (ptr: *anyopaque, table_name: []const u8, deadline_ns: ?u64) anyerror!metadata_api.CatalogRoutingSnapshot = null,
        /// Retry a stale point read across applied replicas of the same catalog.
        /// Never wait for a quorum while holding structural admission.
        refresh_applied_table: ?*const fn (*anyopaque, []const u8, RoutingBudget, metadata_api.CatalogRoutingChangeToken) anyerror!metadata_api.CatalogRoutingSnapshot = null,
        /// Compact projection captured after a linearizable read barrier. It
        /// is only required to confirm an eventual negative routing result.
        linearizable_routing_snapshot: ?*const fn (ptr: *anyopaque, deadline_ns: ?u64) anyerror!metadata_api.CatalogRoutingSnapshot = null,
        linearizable_table_routing_snapshot: ?*const fn (ptr: *anyopaque, table_name: []const u8, deadline_ns: ?u64) anyerror!metadata_api.CatalogRoutingSnapshot = null,
        validate_identity_snapshot: ?*const fn (*anyopaque, std.mem.Allocator, []const u8, bool, RoutingBudget) anyerror!void = null,
        owner_readiness: ?*const fn (*anyopaque, metadata_api.OwnerReadinessRequest, RoutingBudget) anyerror!metadata_api.OwnerReadiness = null,
        decision_admission: ?*const fn (*anyopaque, metadata_api.DecisionAdmissionRequest, RoutingBudget) anyerror!metadata_api.DecisionAdmission = null,
        privacy_policy_binding: ?*const fn (*anyopaque, []const u8, RoutingBudget) anyerror!metadata_api.PrivacyPolicyBinding = null,
        free_routing_snapshot: *const fn (ptr: *anyopaque, snapshot: *metadata_api.CatalogRoutingSnapshot) void = unsupportedFreeRoutingSnapshot,
        /// Request-scoped route capabilities may pin DB identity through this
        /// callback. When present, consumers must not re-derive identity from
        /// an admin snapshot.
        route_identity: ?*const fn (ptr: *anyopaque, table_name: []const u8, group_id: u64) anyerror!?metadata_api.CatalogIdentityNamespace = null,
        /// Request-scoped sources expose the complete authority capability so
        /// internal HTTP fanout can preserve it without re-reading metadata.
        route_fence: ?*const fn (ptr: *anyopaque, group_id: u64) anyerror!?metadata_api.CatalogRouteFence = null,
        /// Request-scoped projections can resolve directly without cloning
        /// their immutable snapshot through the ownership-oriented capture API.
        resolve_route: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, query: RouteQuery, budget: RoutingBudget) anyerror!RouteResult = null,
        /// Fresh route resolution used only to validate a previously selected
        /// capability after consistency barriers or structural admission.
        validate_route: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, query: RouteQuery, budget: RoutingBudget) anyerror!RouteResult = null,
        wait_for_routing_change: *const fn (ptr: *anyopaque, observed_token: metadata_api.CatalogRoutingChangeToken, deadline_ns: u64, probe_interval_ns: u64) anyerror!CatalogChangeWaitResult = defaultWaitForRoutingChange,
        await_route: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, query: RouteQuery, deadline_ns: u64, probe_interval_ns: u64) anyerror!AwaitRouteResult = null,
        /// Production sources must fail closed when either linearizable
        /// publication validator is unavailable.
        requires_linearizable_publication_fence: bool = false,
        /// Compares a compact contract after a Raft linearizable-read barrier.
        validate_publication: ?*const fn (ptr: *anyopaque, contract: metadata_api.CatalogPublicationContract) anyerror!bool = null,
        validate_table_publication: ?*const fn (ptr: *anyopaque, contract: metadata_api.CatalogTablePublicationContract) anyerror!bool = null,
        validate_group_retirement: ?*const fn (
            ptr: *anyopaque,
            contract: metadata_api.CatalogGroupRetirementContract,
        ) anyerror!metadata_api.CatalogGroupRetirementValidation = null,
    };

    /// Only lifetime operations pay for this compact linearizable boot read.
    pub fn sqlRelationBoot(self: CatalogSource, alloc: std.mem.Allocator, node: u64, deadline_ns: ?u64) !@import("../metadata/sql/relation_lifecycle/boots.zig").Observation {
        return self.sqlRelationBinding(alloc, .{ .node = node }, deadline_ns);
    }

    /// The caller owns all returned Snapshot bytes through its allocation
    /// region. A missing older receiver cannot certify graph-intent votes.
    pub fn graphPreparationRead(self: CatalogSource, alloc: std.mem.Allocator, request: @import("../system_catalog/graph_preparation.zig").Source, deadline_ns: ?u64) !@import("../system_catalog/graph_preparation.zig").Prepared {
        try request.validate();
        const observe = self.vtable.graph_preparation_read orelse return error.TableTopologyProtocolUpgradeRequired;
        try self.budget(deadline_ns).checkpoint();
        const result = try observe(self.ptr, alloc, request, deadline_ns);
        if (result.snapshot.metadata_group_id == 0 or result.snapshot.graph_intent_protocol < metadata_table_manager.graph_transaction_protocol_version) return error.TableTopologyProtocolUpgradeRequired;
        try request.requireSnapshot(alloc, result.snapshot);
        return result;
    }

    /// Translate at the catalog boundary, including when storage has already
    /// normalized the request to the platform monotonic clock.
    pub fn sqlRelationBindingForRequest(self: CatalogSource, alloc: std.mem.Allocator, query: @import("../metadata/sql/relation_lifecycle/boots.zig").Query, context: @import("antfly_local_sources").api_operation.RequestContext) !@import("../metadata/sql/relation_lifecycle/boots.zig").Observation {
        try context.ensureActive();
        return self.sqlRelationBinding(alloc, query, self.requestBudget(context).deadline_ns);
    }

    pub fn sqlRelationBinding(self: CatalogSource, alloc: std.mem.Allocator, query: @import("../metadata/sql/relation_lifecycle/boots.zig").Query, deadline_ns: ?u64) !@import("../metadata/sql/relation_lifecycle/boots.zig").Observation {
        const observe = self.vtable.sql_relation_boot orelse return error.SqlRelationOwnerChanged;
        try self.budget(deadline_ns).checkpoint();
        return observe(self.ptr, alloc, query, deadline_ns);
    }

    /// Capture the initialized physical image before native participation.
    /// Revalidation may refresh metadata cuts, never replace an already pinned
    /// image with a successor under the same logical lock resource.
    pub fn pinNativeParticipant(self: CatalogSource, alloc: std.mem.Allocator, fence: *metadata_api.CatalogRouteFence, deadline_ns: ?u64) !void {
        if (fence.route.execution != .native_local) {
            if (fence.native_participant != null) return error.SqlRelationOwnerChanged;
            return;
        }
        try fence.validate();
        const descriptor = fence.route.execution.native_local;
        const observed = try self.sqlRelationBinding(alloc, .{ .node = descriptor.owner_node_id, .binding_table = fence.table_id }, deadline_ns);
        const boot = try observed.requireReady();
        const proof = observed.initialized orelse return error.SqlRelationRecoveryIncomplete;
        try proof.verify();
        const incarnation = fence.metadata_incarnation orelse return error.SqlRelationOwnerChanged;
        const ns = fence.route.identity_namespace;
        if (boot.identity.node_id != descriptor.owner_node_id or boot.identity.store_id != descriptor.owner_store_id or
            !std.meta.eql(boot.identity, proof.identity) or proof.boot_generation != boot.generation or proof.reporter_incarnation != boot.reporter_incarnation or
            !std.mem.eql(u8, &boot.instance, &proof.binding.native_instance) or
            !proof.binding.descriptor.eql(descriptor) or proof.binding.table_id != fence.table_id or
            proof.binding.shard_id != ns.shard_id or proof.binding.range_id != ns.range_id or
            proof.metadata_group_id != fence.metadata_group_id or !std.mem.eql(u8, &proof.identity.metadata_incarnation, &incarnation)) return error.SqlRelationOwnerChanged;
        const pin = try @import("antfly_local_sources").common_topology_records.RelationPersistence.PhysicalPin.fromBinding(proof.binding);
        if (fence.native_participant) |previous| if (!previous.eql(pin)) return error.SqlRelationOwnerChanged;
        fence.native_participant = pin;
    }

    /// Private restore transactions retain their existing scoped 2PC lane.
    /// This observation can pin only the exact active scope exposed by an
    /// authenticated restore catalog; it cannot admit a public serving read.
    pub fn pinNativeRestoreParticipant(self: CatalogSource, alloc: std.mem.Allocator, table_name: []const u8, fence: *metadata_api.CatalogRouteFence, scope: [32]u8, plan: [16]u8, deadline_ns: ?u64) !void {
        if (fence.route.execution != .native_local) return error.InvalidSqlRelationPersistence;
        const actual_scope = (try self.restoreScopeForGroup(table_name, fence.route.group_id)) orelse return error.RestoreStagingScopeChanged;
        const actual_plan = (try self.restorePlanForGroup(table_name, fence.route.group_id)) orelse return error.RestoreStagingScopeChanged;
        if (!std.mem.eql(u8, &actual_scope, &scope) or !std.mem.eql(u8, &actual_plan, &plan)) return error.RestoreStagingScopeChanged;
        try fence.validate();
        const native = fence.route.execution.native_local;
        const observed = try self.sqlRelationBinding(alloc, .{ .node = native.owner_node_id, .binding_table = fence.table_id }, deadline_ns);
        const boot = observed.record orelse return error.SqlRelationOwnerUnavailable;
        try boot.validate();
        const proof = observed.initialized orelse return error.SqlRelationRecoveryIncomplete;
        try proof.verify();
        const incarnation = fence.metadata_incarnation orelse return error.SqlRelationOwnerChanged;
        const ns = fence.route.identity_namespace;
        const creation = proof.creation_scope orelse return error.RestoreStagingScopeChanged;
        if (!observed.registration_current or !std.mem.eql(u8, &creation.plan_id, &plan) or
            boot.identity.node_id != native.owner_node_id or boot.identity.store_id != native.owner_store_id or
            !std.meta.eql(boot.identity, proof.identity) or proof.boot_generation != boot.generation or proof.reporter_incarnation != boot.reporter_incarnation or
            !std.mem.eql(u8, &boot.instance, &proof.binding.native_instance) or !proof.binding.descriptor.eql(native) or
            proof.binding.table_id != fence.table_id or proof.binding.shard_id != ns.shard_id or proof.binding.range_id != ns.range_id or
            proof.metadata_group_id != fence.metadata_group_id or !std.mem.eql(u8, &proof.identity.metadata_incarnation, &incarnation)) return error.SqlRelationOwnerChanged;
        if (boot.phase == .recovering) {
            const empty = observed.empty_target orelse return error.SqlRelationRecoveryIncomplete;
            try empty.validate();
            if (empty.metadata_group_id != fence.metadata_group_id or !std.mem.eql(u8, &empty.scope_digest, &scope) or !std.meta.eql(empty.creation_scope, creation) or !empty.namespace.eql(.{ .table_id = ns.table_id, .shard_id = ns.shard_id, .range_id = ns.range_id }) or
                !std.mem.eql(u8, &empty.descriptor_fingerprint, &try native.fingerprint()) or observed.attempt == null or
                empty.attempt.number != observed.attempt.?.number or !std.mem.eql(u8, &empty.attempt.digest, &observed.attempt.?.digest)) return error.SqlRelationOwnerChanged;
        } else if (boot.phase != .ready) return error.SqlRelationRecoveryIncomplete;
        const pin = try @import("antfly_local_sources").common_topology_records.RelationPersistence.PhysicalPin.fromBinding(proof.binding);
        if (fence.native_participant) |before| if (!before.eql(pin)) return error.SqlRelationOwnerChanged;
        fence.native_participant = pin;
    }

    pub fn requireArtifactPublicationRouting(self: CatalogSource) !void {
        if (self.vtable.acquire_routing_generation == null and self.vtable.admin_snapshot_with_budget == null)
            return error.CatalogRoutingUnavailable;
    }

    // Epochs bind both range ownership and the activated timeline. A
    // diagnostic cache can still contain the old epoch after the routing
    // owner has begun enforcing the new one. Read the transition records
    // and the ranges together from the metadata authority.
    fn transactionSnapshot(self: CatalogSource, request_budget: RoutingBudget) !metadata_api.AdminSnapshot {
        const owner = decisionCatalog(self);
        try request_budget.checkpoint();
        if (owner.vtable.transaction_snapshot) |capture| {
            var snapshot = (try capture(owner.ptr, .{
                .deadline_ns = request_budget.deadline_ns,
                .deadline_io = request_budget.io,
                .cancellation = request_budget.cancellation,
            })) orelse return error.MetadataLinearizableReadUnavailable;
            errdefer owner.freeAdminSnapshot(&snapshot);
            try request_budget.checkpoint();
            return snapshot;
        }
        if (request_budget.deadline_ns != null or request_budget.cancellation.ptr != null)
            return self.adminSnapshotWithBudget(request_budget);
        return self.adminSnapshot();
    }

    pub fn adminSnapshot(self: CatalogSource) !metadata_api.AdminSnapshot {
        return try self.vtable.admin_snapshot(self.ptr);
    }

    pub fn adminSnapshotWithBudget(self: CatalogSource, routing_budget: RoutingBudget) !metadata_api.AdminSnapshot {
        try routing_budget.checkpoint();
        var snapshot = if (self.vtable.admin_snapshot_with_budget) |capture|
            try capture(self.ptr, routing_budget)
        else
            try self.adminSnapshot();
        errdefer self.freeAdminSnapshot(&snapshot);
        try routing_budget.checkpoint();
        return snapshot;
    }

    pub fn restoreScopeForGroup(self: CatalogSource, table_name: []const u8, group_id: u64) !?[32]u8 {
        return if (self.vtable.restore_scope_for_group) |callback| try callback(self.ptr, table_name, group_id) else null;
    }

    pub fn restorePlanForGroup(self: CatalogSource, table_name: []const u8, group_id: u64) !?[16]u8 {
        return if (self.vtable.restore_plan_for_group) |callback| try callback(self.ptr, table_name, group_id) else null;
    }

    pub fn freeAdminSnapshot(self: CatalogSource, snapshot: *metadata_api.AdminSnapshot) void {
        self.vtable.free_admin_snapshot(self.ptr, snapshot);
    }

    pub fn catalogIdentity(self: CatalogSource) !metadata_api.CatalogIdentity {
        const identity = self.vtable.catalog_identity orelse
            return error.CatalogPublicationFenceUnavailable;
        return try identity(self.ptr);
    }

    /// Resolve all routes from one authoritative cut, including tables
    /// required only for predicates. Only mutations can add authorities.
    pub fn planParticipants(
        self: CatalogSource,
        alloc: std.mem.Allocator,
        tables: []const @import("antfly_local_sources").api_local_transaction_contract.TableCommitRequest,
        routing_budget: RoutingBudget,
    ) !@import("antfly_local_sources").api_local_table_writes.ParticipantPlan {
        var routes = try RoutingSession.initWithBudget(alloc, self, routing_budget);
        defer routes.deinit();
        var plan: @import("antfly_local_sources").api_local_table_writes.ParticipantPlan = .{};
        errdefer plan.deinit(alloc);
        for (tables) |table| {
            const view = try routes.tableRoutingView(table.table_name, routing_budget);
            try plan.include(alloc, table, view, tables.len);
        }
        return plan;
    }

    /// Produce the complete routing capability carried by this catalog. A
    /// partial implementation is never exposed as a routing source: callers
    /// either receive capture, authoritative confirmation, and release as one
    /// capability or fail closed before capturing an eventual snapshot.
    pub fn routingSource(self: CatalogSource) !CatalogRoutingSource {
        const linearizable_snapshot = self.vtable.linearizable_routing_snapshot orelse
            return error.CatalogRoutingUnavailable;
        if (self.vtable.routing_snapshot == unsupportedRoutingSnapshot or
            self.vtable.free_routing_snapshot == unsupportedFreeRoutingSnapshot)
        {
            return error.CatalogRoutingUnavailable;
        }
        return .{
            .projection = .{
                .ptr = self.ptr,
                .snapshot = self.vtable.routing_snapshot,
                .free_snapshot = self.vtable.free_routing_snapshot,
            },
            .authority = .{
                .ptr = self.ptr,
                .linearizable_snapshot = linearizable_snapshot,
                .wait_for_change = self.vtable.wait_for_routing_change,
                .await_route = self.vtable.await_route,
            },
            .io = self.io,
            .acquire_generation = self.vtable.acquire_routing_generation,
        };
    }

    pub fn validatePublication(self: CatalogSource, contract: metadata_api.CatalogPublicationContract) !bool {
        const validate = self.vtable.validate_publication orelse return error.CatalogPublicationFenceUnavailable;
        return try validate(self.ptr, contract);
    }

    pub fn validateTablePublication(self: CatalogSource, contract: metadata_api.CatalogTablePublicationContract) !bool {
        const validate = self.vtable.validate_table_publication orelse return error.CatalogPublicationFenceUnavailable;
        return try validate(self.ptr, contract);
    }

    pub fn validateGroupRetirement(
        self: CatalogSource,
        contract: metadata_api.CatalogGroupRetirementContract,
    ) !metadata_api.CatalogGroupRetirementValidation {
        const validate = self.vtable.validate_group_retirement orelse
            return error.CatalogPublicationFenceUnavailable;
        return try validate(self.ptr, contract);
    }

    pub fn fromMetadataService(svc: *metadata_service.MetadataService) CatalogSource {
        return .{
            .ptr = svc,
            .vtable = &.{
                .sql_relation_boot = metadataServiceSqlRelationBoot,
                .graph_preparation_read = metadataServiceGraphPreparationRead,
                .admin_snapshot = metadataServiceAdminSnapshot,
                .admin_snapshot_with_budget = metadataServiceAdminSnapshotWithBudget,
                .free_admin_snapshot = metadataServiceFreeAdminSnapshot,
                .catalog_identity = metadataServiceCatalogIdentity,
                .acquire_routing_generation = metadataServiceAcquireRoutingGeneration,
                .cached_routing_generation = metadataServiceCachedRoutingGeneration,
                .routing_snapshot = metadataServiceRoutingSnapshot,
                .table_routing_snapshot = metadataServiceTableRoutingSnapshot,
                .table_routing_snapshot_with_budget = metadataServiceTableRoutingWithBudget,
                .linearizable_routing_snapshot = metadataServiceLinearizableRoutingSnapshot,
                .linearizable_table_routing_snapshot = metadataServiceLinearizableTableRoutingSnapshot,
                .owner_readiness = metadataServiceOwnerReadiness,
                .decision_admission = metadataServiceDecisionAdmission,
                .privacy_policy_binding = metadataServicePrivacyPolicyBinding,
                .free_routing_snapshot = metadataServiceFreeRoutingSnapshot,
                .wait_for_routing_change = metadataServiceWaitForRoutingChange,
                .requires_linearizable_publication_fence = true,
                .validate_publication = metadataServiceValidatePublication,
                .validate_table_publication = metadataServiceValidateTablePublication,
                .validate_group_retirement = metadataServiceValidateGroupRetirement,
            },
        };
    }

    pub fn fromMetadataHttpService(svc: *metadata_service.MetadataHttpService) CatalogSource {
        return .{
            .ptr = svc,
            .vtable = &.{
                .sql_relation_boot = metadataHttpServiceSqlRelationBoot,
                .graph_preparation_read = metadataHttpServiceGraphPreparationRead,
                .admin_snapshot = metadataHttpServiceAdminSnapshot,
                .admin_snapshot_with_budget = metadataHttpServiceAdminSnapshotWithBudget,
                .free_admin_snapshot = metadataHttpServiceFreeAdminSnapshot,
                .catalog_identity = metadataHttpServiceCatalogIdentity,
                .acquire_routing_generation = metadataHttpServiceAcquireRoutingGeneration,
                .cached_routing_generation = metadataHttpServiceCachedRoutingGeneration,
                .routing_snapshot = metadataHttpServiceRoutingSnapshot,
                .table_routing_snapshot = metadataHttpServiceTableRoutingSnapshot,
                .table_routing_snapshot_with_budget = metadataHttpServiceTableRoutingWithBudget,
                .linearizable_routing_snapshot = metadataHttpServiceLinearizableRoutingSnapshot,
                .linearizable_table_routing_snapshot = metadataHttpServiceLinearizableTableRoutingSnapshot,
                .owner_readiness = metadataHttpServiceOwnerReadiness,
                .decision_admission = metadataHttpServiceDecisionAdmission,
                .privacy_policy_binding = metadataHttpServicePrivacyPolicyBinding,
                .free_routing_snapshot = metadataHttpServiceFreeRoutingSnapshot,
                .wait_for_routing_change = metadataHttpServiceWaitForRoutingChange,
                .requires_linearizable_publication_fence = true,
                .validate_publication = metadataHttpServiceValidatePublication,
                .validate_table_publication = metadataHttpServiceValidateTablePublication,
                .validate_group_retirement = metadataHttpServiceValidateGroupRetirement,
            },
        };
    }

    pub fn fromMetadataServer(srv: *metadata_server.MetadataServer) CatalogSource {
        return .{
            .ptr = srv,
            .vtable = &.{
                .sql_relation_boot = metadataServerSqlRelationBoot,
                .graph_preparation_read = metadataServerGraphPreparationRead,
                .admin_snapshot = metadataServerAdminSnapshot,
                .admin_snapshot_with_budget = metadataServerAdminSnapshotWithBudget,
                .free_admin_snapshot = metadataServerFreeAdminSnapshot,
                .catalog_identity = metadataServerCatalogIdentity,
                .acquire_routing_generation = metadataServerAcquireRoutingGeneration,
                .cached_routing_generation = metadataServerCachedRoutingGeneration,
                .routing_snapshot = metadataServerRoutingSnapshot,
                .table_routing_snapshot = metadataServerTableRoutingSnapshot,
                .table_routing_snapshot_with_budget = metadataServerTableRoutingWithBudget,
                .linearizable_routing_snapshot = metadataServerLinearizableRoutingSnapshot,
                .linearizable_table_routing_snapshot = metadataServerLinearizableTableRoutingSnapshot,
                .owner_readiness = metadataServerOwnerReadiness,
                .decision_admission = metadataServerDecisionAdmission,
                .privacy_policy_binding = metadataServerPrivacyPolicyBinding,
                .free_routing_snapshot = metadataServerFreeRoutingSnapshot,
                .wait_for_routing_change = metadataServerWaitForRoutingChange,
                .requires_linearizable_publication_fence = true,
                .validate_publication = metadataServerValidatePublication,
                .validate_table_publication = metadataServerValidateTablePublication,
                .validate_group_retirement = metadataServerValidateGroupRetirement,
            },
        };
    }
};

/// A complete table/range routing capability. Unlike `CatalogSource`, which
/// may be used by admin-only code and fixtures, this type cannot represent an
/// eventual reader without its matching authoritative negative-confirmation
/// reader and ownership release operation.
pub const CatalogProjectionSource = struct {
    ptr: *anyopaque,
    snapshot: *const fn (ptr: *anyopaque, deadline_ns: ?u64) anyerror!metadata_api.CatalogRoutingSnapshot,
    free_snapshot: *const fn (ptr: *anyopaque, snapshot: *metadata_api.CatalogRoutingSnapshot) void,

    fn capture(self: @This(), deadline_ns: ?u64) !OwnedRoutingSnapshot {
        return .{ .source = self, .value = try self.snapshot(self.ptr, deadline_ns) };
    }
};

pub const CatalogRouteAuthority = struct {
    ptr: *anyopaque,
    linearizable_snapshot: *const fn (ptr: *anyopaque, deadline_ns: ?u64) anyerror!metadata_api.CatalogRoutingSnapshot,
    wait_for_change: *const fn (ptr: *anyopaque, observed_token: metadata_api.CatalogRoutingChangeToken, deadline_ns: u64, probe_interval_ns: u64) anyerror!CatalogChangeWaitResult = defaultWaitForRoutingChange,
    await_route: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, query: RouteQuery, deadline_ns: u64, probe_interval_ns: u64) anyerror!AwaitRouteResult = null,
};

pub const CatalogRoutingSource = struct {
    acquire_generation: ?*const fn (ptr: *anyopaque, budget: RoutingBudget, authoritative: bool) anyerror!*RoutingGeneration = null,
    io: ?runtime_io_abi.Borrow = null,
    projection: CatalogProjectionSource,
    authority: CatalogRouteAuthority,

    pub fn eventualSnapshot(self: CatalogRoutingSource, deadline_ns: ?u64) !OwnedRoutingSnapshot {
        return try self.projection.capture(deadline_ns);
    }

    pub fn linearizableSnapshot(self: CatalogRoutingSource, deadline_ns: ?u64) !OwnedRoutingSnapshot {
        return .{
            .source = self.projection,
            .value = try self.authority.linearizable_snapshot(self.authority.ptr, deadline_ns),
        };
    }

    pub fn waitForChange(
        self: CatalogRoutingSource,
        observed_token: metadata_api.CatalogRoutingChangeToken,
        deadline_ns: u64,
        probe_interval_ns: u64,
    ) !CatalogChangeWaitResult {
        if (self.authority.wait_for_change == &defaultWaitForRoutingChange) {
            const budget = RoutingBudget{ .io = self.io };
            const now_ns = budget.nowNs();
            if (now_ns < deadline_ns)
                try budget.sleepNs(@min(deadline_ns - now_ns, @max(probe_interval_ns, std.time.ns_per_ms)));
            return .retry;
        }
        return try self.authority.wait_for_change(self.authority.ptr, observed_token, deadline_ns, probe_interval_ns);
    }
};

/// An owned projection tied to the source that allocated it. Keeping the
/// release operation with the value prevents wrapper layers from pairing a
/// snapshot with a missing or different free callback.
pub const OwnedRoutingSnapshot = struct {
    source: CatalogProjectionSource,
    value: metadata_api.CatalogRoutingSnapshot,

    pub fn deinit(self: *@This()) void {
        self.source.free_snapshot(self.source.ptr, &self.value);
        self.* = undefined;
    }
};

/// A published routing generation owns its bytes and indexes independently of
/// its publisher. Readers retain under the publisher's lock, then route without
/// copying the catalog or holding that lock. Retirement only drops the cache's
/// reference; active requests keep their original identity and topology fences.
pub const RoutingGeneration = struct {
    refs: std.atomic.Value(usize) = .init(1),
    alloc: std.mem.Allocator,
    indexed: RoutingSession,
    // One optional immutable physical projection per table in this routing
    // generation. No owner, live root, authorization or query handle is cached.
    descriptor_points: []PointSlot = &.{},
    const PointSlot = std.atomic.Value(?*DescriptorPoint);
    const DescriptorPoint = struct {
        provider: *anyopaque,
        callbacks: *const CatalogSource.VTable,
        snapshot: metadata_api.CatalogRoutingSnapshot,

        fn destroy(point: *@This(), alloc: std.mem.Allocator) void {
            freeClonedRoutingSnapshot(alloc, &point.snapshot);
            alloc.destroy(point);
        }
    };

    pub fn create(alloc: std.mem.Allocator, snapshot: metadata_api.CatalogRoutingSnapshot, budget: RoutingBudget) !*RoutingGeneration {
        return createProjected(alloc, snapshot, budget, .compact);
    }

    /// Only authoritative local metadata captures may derive a binding from
    /// the full record. Compact snapshots may have omitted its input fields.
    pub fn createFromFullRecords(alloc: std.mem.Allocator, snapshot: metadata_api.CatalogRoutingSnapshot, budget: RoutingBudget) !*RoutingGeneration {
        return createProjected(alloc, snapshot, budget, .full);
    }

    fn createProjected(alloc: std.mem.Allocator, snapshot: metadata_api.CatalogRoutingSnapshot, budget: RoutingBudget, comptime records: RoutingRecordSource) !*RoutingGeneration {
        const self = try alloc.create(RoutingGeneration);
        errdefer alloc.destroy(self);
        self.* = .{ .alloc = alloc, .indexed = undefined };
        const owned = OwnedRoutingSnapshot{
            .source = .{ .ptr = self, .snapshot = unsupportedRoutingSnapshot, .free_snapshot = freeSnapshot },
            .value = try cloneRoutingSnapshot(alloc, snapshot, budget, records),
        };
        self.indexed = try RoutingSession.initOwned(alloc, emptyCatalogSource(), owned, false, budget);
        if (snapshot.metadata_incarnation != null and snapshot.catalog_revision != 0) {
            // The routing generation is complete even if optional reuse is unavailable.
            self.descriptor_points = alloc.alloc(PointSlot, snapshot.tables.len) catch return self;
            @memset(self.descriptor_points, .init(null));
        }
        return self;
    }

    fn freeSnapshot(ptr: *anyopaque, snapshot: *metadata_api.CatalogRoutingSnapshot) void {
        const self: *RoutingGeneration = @ptrCast(@alignCast(ptr));
        freeClonedRoutingSnapshot(self.alloc, snapshot);
    }

    pub fn retain(self: *RoutingGeneration) void {
        std.debug.assert(self.refs.fetchAdd(1, .monotonic) > 0);
    }

    pub fn release(self: *RoutingGeneration) void {
        const previous = self.refs.fetchSub(1, .acq_rel);
        std.debug.assert(previous > 0);
        if (previous != 1) return;
        const alloc = self.alloc;
        for (self.descriptor_points) |*slot| {
            if (slot.load(.acquire)) |point| point.destroy(alloc);
        }
        alloc.free(self.descriptor_points);
        self.indexed.deinit();
        alloc.destroy(self);
    }

    fn releaseDescriptor(ptr: *anyopaque, _: *metadata_api.CatalogRoutingSnapshot) void {
        const generation: *RoutingGeneration = @ptrCast(@alignCast(ptr));
        generation.release();
    }

    fn descriptorSlot(self: *RoutingGeneration, table: []const u8, expected: metadata_api.CatalogRouteFence, budget: RoutingBudget) !?*PointSlot {
        if (self.descriptor_points.len == 0) return null;
        const value = self.indexed.snapshot.value;
        const token = metadata_api.CatalogRoutingChangeToken.fromSnapshot(value);
        if (token.revision != expected.catalog_revision or !token.eql(value.change_token) or
            token.metadata_group_id != expected.metadata_group_id or !std.meta.eql(token.metadata_incarnation, expected.metadata_incarnation)) return null;
        const index = self.indexed.table_indexes.get(table) orelse return null;
        if (value.tables[index].table_id != expected.table_id) return null;
        const observed = generationGroupRoute(self, table, expected.route.group_id, budget) catch |err| switch (err) {
            error.TableNotFound, error.TopologyChanged, error.StorageReadTemporarilyUnavailable => return null,
            else => return err,
        };
        if (!routeMatchesFence(observed, expected)) return null;
        return &self.descriptor_points[index];
    }

    fn rememberDescriptor(self: *RoutingGeneration, slot: *PointSlot, catalog: CatalogSource, snapshot: metadata_api.CatalogRoutingSnapshot, budget: RoutingBudget) !void {
        // Only a full, single-table applied capture can fill the slot. Compact
        // routing omits schema, aliases and restore fields. A cache allocation
        // failure must leave the already acquired statement usable.
        if (snapshot.tables.len != 1 or !self.indexed.snapshot.value.change_token.eql(snapshot.change_token) or
            !snapshot.change_token.eql(metadata_api.CatalogRoutingChangeToken.fromSnapshot(snapshot))) return;
        const point = self.alloc.create(DescriptorPoint) catch return;
        point.* = .{
            .provider = catalog.ptr,
            .callbacks = catalog.vtable,
            .snapshot = cloneRoutingSnapshot(self.alloc, snapshot, budget, .descriptor) catch |err| {
                self.alloc.destroy(point);
                if (err == error.OutOfMemory) return;
                return err;
            },
        };
        if (slot.cmpxchgStrong(null, point, .release, .monotonic) != null) point.destroy(self.alloc);
    }

    /// Transfers the caller's reference into a session. Maps and snapshot are
    /// read-only borrowed views; only the original generation frees them.
    pub fn session(self: *RoutingGeneration, alloc: std.mem.Allocator, base: CatalogSource, authoritative: bool) RoutingSession {
        var result = self.indexed;
        result.alloc = alloc;
        result.base = base;
        result.authoritative = authoritative;
        result.generation = self;
        return result;
    }
};

pub const RepairRoute = struct {
    table_id: u64,
    fence: u64,
    group_present: bool = false,
};

pub fn repairFenceDigest(topology_epoch: u64, table_id: u64) std.hash.Wyhash {
    var digest = std.hash.Wyhash.init(topology_epoch);
    digest.update(std.mem.asBytes(&table_id));
    return digest;
}

test "fresh statement timeline keeps owner installation routes but denies pending user admission" {
    const a = std.testing.allocator;
    const realm: [32]u8 = @splat('a');
    var tables = [_]metadata_table_manager.TableRecord{
        .{ .table_id = 7, .name = "docs", .requires_statement_timeline = true },
        .{ .table_id = 8, .name = "materialized", .sql_materialized_view_id = 91 },
    };
    var ranges = [_]metadata_table_manager.RangeRecord{
        .{ .group_id = 7001, .range_id = 11, .table_id = 7, .start_key = "" },
        .{ .group_id = 8001, .range_id = 12, .table_id = 8, .start_key = "" },
    };
    const generation = try RoutingGeneration.create(a, .{ .metadata_group_id = 1, .metadata_incarnation = realm, .catalog_revision = 17, .tables = &tables, .ranges = &ranges }, .{});
    defer generation.release();
    const session = &generation.indexed;
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, session.tableRoutingView("docs", .{}));
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, session.fenceForGroup(7, 7001, .{}));
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, session.documentKeyRoutesWithBudget(a, "docs", &.{"a"}, .{}));
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, session.routePlan(a, "docs", .all_ranges, .{}));
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, generationDecisionRoute(generation, "docs", 7001, .{}));
    generation.retain();
    var pinned = generation.session(a, emptyCatalogSource(), true);
    defer pinned.deinit();
    const source = pinned.catalog();
    var pending = (try authoritativeTableRoutingSnapshot(a, source, "docs", null)) orelse return error.TableNotFound;
    defer pending.deinit(a);
    const left = pending.resolveRouteForKey("a") orelse return error.TopologyChanged;
    const owner = pending.fenceForRoute(left);
    try std.testing.expect(owner.requires_statement_timeline);
    try owner.validate();
    var unmarked = owner;
    unmarked.requires_statement_timeline = false;
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, pending.validateGroupFence(unmarked, .{}));
    const timeline = try metadata_table_manager.TableRecord.StatementTimeline.derive(realm, 7, 2);
    const install = try pending.preparedFence("docs", left, timeline, .{});
    try std.testing.expect(install.requires_statement_timeline);
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, pending.validateGroupFence(install, .{}));
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, tableRoutingSnapshotForWrite(a, source, "docs", null));
    const view = try session.fenceForGroup(8, 8001, .{});
    try view.requireStatementReady();
}

test "retained read client search cohort completion probes preserve each activated shard fence" {
    const incarnation: [32]u8 = @splat('a');
    const timeline = try metadata_table_manager.TableRecord.StatementTimeline.derive(incarnation, 7, 1);
    var tables = [_]metadata_table_manager.TableRecord{.{ .table_id = 7, .name = "docs", .statement_timeline = timeline }};
    var ranges = [_]metadata_table_manager.RangeRecord{
        .{ .group_id = 7001, .range_id = 11, .table_id = 7, .start_key = "", .end_key = "m" },
        .{ .group_id = 7002, .range_id = 12, .table_id = 7, .start_key = "m" },
    };
    const generation = try RoutingGeneration.create(std.testing.allocator, .{ .metadata_group_id = 1, .metadata_incarnation = incarnation, .catalog_revision = 17, .tables = &tables, .ranges = &ranges }, .{});
    defer generation.release();
    for (ranges) |range| {
        const fence = try generation.indexed.fenceForGroup(7, range.group_id, .{});
        try fence.validate();
        try std.testing.expectEqualDeep(timeline, fence.statement_timeline.?);
        try std.testing.expectEqual(range.range_id, fence.route.range_id);
        try std.testing.expectError(error.TopologyChanged, generation.indexed.fenceForGroup(8, range.group_id, .{}));
    }
}

test "retained read client search cohort direct route misses pending projections on both transports" {
    const Fixture = struct {
        pending: *RoutingGeneration,
        current: *RoutingGeneration,
        confirmations: usize = 0,

        fn acquire(ptr: *anyopaque, _: RoutingBudget, authoritative: bool) !*RoutingGeneration {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (authoritative) self.confirmations += 1;
            const gen = if (authoritative) self.current else self.pending;
            gen.retain();
            return gen;
        }
        fn eventual(ptr: *anyopaque, _: ?u64) !metadata_api.CatalogRoutingSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.pending.indexed.snapshot.value;
        }
        fn authoritativeSnapshot(ptr: *anyopaque, _: ?u64) !metadata_api.CatalogRoutingSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.confirmations += 1;
            return self.current.indexed.snapshot.value;
        }
        fn free(_: *anyopaque, _: *metadata_api.CatalogRoutingSnapshot) void {}
    };
    const a = std.testing.allocator;
    const realm: [32]u8 = @splat('a');
    var tables = [_]metadata_table_manager.TableRecord{
        .{ .table_id = 7, .name = "docs", .requires_statement_timeline = true },
        .{ .table_id = 8, .name = "orders", .requires_statement_timeline = true, .statement_timeline = try metadata_table_manager.TableRecord.StatementTimeline.derive(realm, 8, 1) },
    };
    var ranges = [_]metadata_table_manager.RangeRecord{
        .{ .group_id = 7001, .range_id = 11, .table_id = 7, .start_key = "" },
        .{ .group_id = 8001, .range_id = 12, .table_id = 8, .start_key = "" },
    };
    const pending = try RoutingGeneration.create(a, .{ .metadata_group_id = 1, .metadata_incarnation = realm, .catalog_revision = 16, .tables = &tables, .ranges = &ranges }, .{});
    defer pending.release();
    tables[0].statement_timeline = try metadata_table_manager.TableRecord.StatementTimeline.derive(realm, 7, 1);
    const no_graph = try RoutingGeneration.create(a, .{ .metadata_group_id = 1, .metadata_incarnation = realm, .catalog_revision = 17, .tables = &tables, .ranges = &ranges }, .{});
    defer no_graph.release();
    tables[0].routing_has_dag = true;
    const live = try RoutingGeneration.create(a, .{ .metadata_group_id = 1, .metadata_incarnation = realm, .catalog_revision = 18, .tables = &tables, .ranges = &ranges }, .{});
    defer live.release();
    for ([_]bool{ true, false }) |indexed| {
        var fixture = Fixture{ .pending = pending, .current = live };
        var callbacks = CatalogSource.VTable{
            .admin_snapshot = emptyAdminSnapshot,
            .free_admin_snapshot = emptyFreeAdminSnapshot,
            .routing_snapshot = Fixture.eventual,
            .linearizable_routing_snapshot = Fixture.authoritativeSnapshot,
            .free_routing_snapshot = Fixture.free,
        };
        if (indexed) callbacks.acquire_routing_generation = Fixture.acquire;
        const base = CatalogSource{ .ptr = &fixture, .vtable = &callbacks };
        const routing = try base.routingSource();
        var result = try resolveRoute(a, routing, "docs", .all_ranges, null);
        defer result.deinit(a);
        try std.testing.expect(result == .found);
        try std.testing.expect(result.found.requires_statement_timeline);
        try std.testing.expectEqualDeep(tables[0].statement_timeline, result.found.statement_timeline);
        try std.testing.expectEqual(1, fixture.confirmations);
        fixture.current = pending;
        try std.testing.expectError(error.StorageReadTemporarilyUnavailable, resolveRoute(a, routing, "docs", .all_ranges, null));
        try std.testing.expectEqual(2, fixture.confirmations);

        // The cached route for orders is healthy. Only the second table is
        // missing its timeline, and activation also enables graph ownership.
        const batch: []const @import("antfly_local_sources").api_local_transaction_contract.TableCommitRequest = &.{
            .{ .table_name = "orders", .deletes = &.{"key"} }, .{ .table_name = "docs", .deletes = &.{"key"} },
        };
        var pinned = try RoutingSession.initWithBudget(a, base, .{});
        defer pinned.deinit();
        try std.testing.expectError(error.StorageReadTemporarilyUnavailable, base.planParticipants(a, batch, .{}));
        try std.testing.expectEqual(4, fixture.confirmations);
        fixture.current = live;
        try std.testing.expectError(error.StorageReadTemporarilyUnavailable, pinned.catalog().planParticipants(a, batch, .{}));
        try std.testing.expectEqual(4, fixture.confirmations);
        {
            var plan = try base.planParticipants(a, batch, .{});
            defer plan.deinit(a);
            try std.testing.expectEqual(.reserve_graph, plan.intent());
        }
        try std.testing.expectEqual(5, fixture.confirmations);
        // Both cached routes are now active, but the second route still
        // predates the graph declaration. A positive hit is insufficient.
        fixture.pending = no_graph;
        {
            var plan = try base.planParticipants(a, batch, .{});
            defer plan.deinit(a);
            try std.testing.expectEqual(.reserve_graph, plan.intent());
        }
        try std.testing.expectEqual(6, fixture.confirmations);
        fixture.current = no_graph;
        {
            var plan = try base.planParticipants(a, batch, .{});
            defer plan.deinit(a);
            try std.testing.expectEqual(.rows, plan.intent());
        }
        try std.testing.expectEqual(7, fixture.confirmations);
        fixture.current = live;
        var guarded = try base.planParticipants(a, &.{ batch[0], .{
            .table_name = "docs",
            .predicates = &.{.{ .key = "guard", .expected_version = 1 }},
        } }, .{});
        defer guarded.deinit(a);
        try std.testing.expectEqual(.rows, guarded.intent());
        try std.testing.expectEqual(8, fixture.confirmations);
    }
}

test "retained read client search cohort binds only mutation sources to their claimed participants" {
    const a = std.testing.allocator;
    const Participant = @import("../system_catalog/prepared_transactions.zig").Participant;
    const Sample = struct {
        table_name: []const u8 = "docs",
        dag: ?Participant.DagParticipant,
        route: struct { table_id: u64 = 7, route: struct { group_id: u64 } },
    };
    var plan: @import("antfly_local_sources").api_local_table_writes.ParticipantPlan = .{};
    defer plan.deinit(a);
    try plan.include(a, .{ .table_name = "docs", .deletes = &.{"key"} }, .{ .table_id = 7, .has_dag = true }, 4);
    const claim: @import("antfly_local_sources").api_local_table_writes.ParticipantPlan.Claim = .{ .table = 7, .group = 71 };
    const single: Sample = .{ .dag = .{ .role = .source_and_authority }, .route = .{ .route = .{ .group_id = 71 } } };
    const source: Sample = .{ .dag = .{ .role = .source }, .route = single.route };
    const vote: Sample = .{ .dag = .{ .role = .authority }, .route = .{ .route = .{ .group_id = 72 } } };
    const moved: Sample = .{ .dag = source.dag, .route = vote.route };
    const replaced: Sample = .{ .dag = source.dag, .route = .{ .table_id = 8, .route = .{ .group_id = 71 } } };
    const old_vote: Sample = .{ .dag = vote.dag, .route = single.route };
    try plan.validate(&[_]Sample{single}, claim);
    try plan.validate(&[_]Sample{ source, vote }, claim);
    try std.testing.expectError(error.TopologyChanged, plan.validate(&[_]Sample{ old_vote, moved }, claim));
    try std.testing.expectError(error.TopologyChanged, plan.validate(&[_]Sample{ single, moved }, claim));
    try std.testing.expectError(error.TopologyChanged, plan.validate(&[_]Sample{replaced}, claim));
    try std.testing.expectError(error.GraphConstraintNotReady, plan.validate(&[_]Sample{vote}, claim));
    try plan.include(a, .{ .table_name = "more", .deletes = &.{"other"} }, .{ .table_id = 8, .has_dag = true }, 4);
    try std.testing.expectError(error.TopologyChanged, plan.validate(&[_]Sample{single}, null));
    try std.testing.expectError(error.TopologyChanged, plan.validate(&[_]Sample{ single, replaced }, null));
    const more: Sample = .{ .table_name = "more", .dag = source.dag, .route = replaced.route };
    const missing: Sample = .{ .table_name = "more", .dag = null, .route = more.route };
    try std.testing.expectError(error.GraphConstraintNotReady, plan.validate(&[_]Sample{ single, missing }, null));
    try plan.validate(&[_]Sample{ single, more }, null);
    try plan.include(a, .{ .table_name = "audit", .predicates = &.{.{ .key = "old", .expected_version = 3 }} }, .{ .table_id = 9, .has_dag = false }, 4);
    const audit: Sample = .{ .table_name = "audit", .dag = null, .route = .{ .table_id = 9, .route = .{ .group_id = 90 } } };
    try std.testing.expectError(error.TopologyChanged, plan.validate(&[_]Sample{ single, more }, null));
    try plan.validate(&[_]Sample{ single, more, audit }, null);
    try plan.include(a, .{ .table_name = "barrier", .commit_requires = .direct_enrichments }, .{ .table_id = 10, .has_dag = false }, 4);
    const barrier: Sample = .{ .table_name = "barrier", .dag = null, .route = .{ .table_id = 10, .route = .{ .group_id = 100 } } };
    try std.testing.expectError(error.TopologyChanged, plan.validate(&[_]Sample{ single, more, audit }, null));
    try plan.validate(&[_]Sample{ single, more, audit, barrier }, null);
}

test "retained read client search cohort confirms a newer pinned activation against the same authority" {
    const Fixture = struct {
        cached: *RoutingGeneration,
        live: *RoutingGeneration,
        confirmations: usize = 0,

        fn snapshot(_: *anyopaque, _: ?u64) !metadata_api.CatalogRoutingSnapshot {
            return error.UnexpectedSnapshot;
        }

        fn free(_: *anyopaque, _: *metadata_api.CatalogRoutingSnapshot) void {
            unreachable;
        }

        fn acquire(ptr: *anyopaque, _: RoutingBudget, authoritative: bool) !*RoutingGeneration {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (authoritative) self.confirmations += 1;
            const selected = if (authoritative) self.live else self.cached;
            selected.retain();
            return selected;
        }
    };
    const alloc = std.testing.allocator;
    const incarnation: [32]u8 = @splat('a');
    var tables = [_]metadata_table_manager.TableRecord{.{ .table_id = 7, .name = "docs" }};
    var ranges = [_]metadata_table_manager.RangeRecord{.{ .group_id = 7001, .range_id = 11, .table_id = 7, .start_key = "" }};
    const cached = try RoutingGeneration.create(alloc, .{ .metadata_group_id = 1, .metadata_incarnation = incarnation, .catalog_revision = 16, .tables = &tables, .ranges = &ranges }, .{});
    defer cached.release();
    tables[0].statement_timeline = try metadata_table_manager.TableRecord.StatementTimeline.derive(incarnation, 7, 1);
    const live = try RoutingGeneration.create(alloc, .{ .metadata_group_id = 1, .metadata_incarnation = incarnation, .catalog_revision = 17, .tables = &tables, .ranges = &ranges }, .{});
    defer live.release();
    var fixture = Fixture{ .cached = cached, .live = live };
    const base = CatalogSource{ .ptr = &fixture, .vtable = &.{
        .admin_snapshot = emptyAdminSnapshot,
        .free_admin_snapshot = emptyFreeAdminSnapshot,
        .routing_snapshot = Fixture.snapshot,
        .linearizable_routing_snapshot = Fixture.snapshot,
        .free_routing_snapshot = Fixture.free,
        .acquire_routing_generation = Fixture.acquire,
    } };
    {
        var pending_tables = tables;
        pending_tables[0].requires_statement_timeline = true;
        pending_tables[0].statement_timeline = null;
        const pending = try RoutingGeneration.create(alloc, .{ .metadata_group_id = 1, .metadata_incarnation = incarnation, .catalog_revision = 16, .tables = &pending_tables, .ranges = &ranges }, .{});
        defer pending.release();
        fixture.cached = pending;
        defer fixture = .{ .cached = cached, .live = live };
        var refreshed = try RoutingSession.initForRoute(alloc, base, "docs", .all_ranges, null);
        defer refreshed.deinit();
        try std.testing.expect(refreshed.authoritative);
        try std.testing.expect((try refreshed.tableRoutingView("docs", .{})).timeline_installed);
        try std.testing.expectEqual(1, fixture.confirmations);

        fixture.live = pending;
        var blocked = try RoutingSession.initForRoute(alloc, base, "docs", .all_ranges, null);
        defer blocked.deinit();
        try std.testing.expectError(error.StorageReadTemporarilyUnavailable, blocked.tableRoutingView("docs", .{}));
        try std.testing.expectEqual(2, fixture.confirmations);
        fixture.live = live;
        var child = try RoutingSession.initForRoute(alloc, blocked.catalog(), "docs", .all_ranges, null);
        defer child.deinit();
        try std.testing.expectError(error.StorageReadTemporarilyUnavailable, child.tableRoutingView("docs", .{}));
        try std.testing.expectEqual(2, fixture.confirmations);
    }
    const lineage = tables[0].statement_timeline.?.lineage;
    {
        var activated = try RoutingSession.initForStatement(alloc, base, "docs", 7, lineage, null);
        defer activated.deinit();
        try std.testing.expect(activated.authoritative);
        try std.testing.expectEqualDeep(lineage, activated.snapshot.value.tables[0].statement_timeline.?.lineage);
        fixture.cached = live;
        var matching = try RoutingSession.initForStatement(alloc, base, "docs", 7, lineage, null);
        defer matching.deinit();
        try std.testing.expect(!matching.authoritative);
        try std.testing.expectEqual(1, fixture.confirmations);
        var foreign = try RoutingSession.initForStatement(alloc, base, "docs", 8, lineage, null);
        defer foreign.deinit();
        try std.testing.expect(foreign.authoritative);
        try std.testing.expectEqual(7, foreign.snapshot.value.tables[0].table_id);
        var next = lineage;
        next[0] ^= 1;
        var nested = try RoutingSession.initForStatement(alloc, activated.catalog(), "docs", 7, next, null);
        defer nested.deinit();
        try std.testing.expect(nested.authoritative);
        try std.testing.expectEqualDeep(lineage, nested.snapshot.value.tables[0].statement_timeline.?.lineage);
        // Only the owner of an eventual projection may refresh it. A
        // child cannot combine new routes with its parent's older fence.
        try std.testing.expectError(error.CatalogProjectionRefreshRequired, RoutingSession.initForStatement(alloc, matching.catalog(), "docs", 7, next, null));
        try std.testing.expectEqual(2, fixture.confirmations);
    }
    fixture.cached = cached;
    fixture.confirmations = 0;
    live.retain();
    var session = live.session(alloc, base, true);
    defer session.deinit();
    var span = try routedSpanSnapshotUntil(alloc, session.catalog(), "docs", "", "", null);
    defer span.deinit(alloc);
    // Warm and stale-positive probes borrow only an immutable generation.
    // A pinned request session cannot hide changes at its validation source.
    {
        const a = std.testing.failing_allocator;
        const valid = span.fenceAt(0);
        fixture.cached = live;
        try validateCatalogRouteFenceUntil(a, base, "docs", valid, null);
        try validateCatalogRouteFenceUntil(a, session.catalog(), "docs", valid, null);
        var stale = valid;
        stale.route.identity_namespace.shard_id += 1;
        try std.testing.expectError(error.TopologyChanged, validateCatalogRouteFenceUntil(a, session.catalog(), "docs", stale, null));
        stale = valid;
        stale.statement_timeline = try metadata_table_manager.TableRecord.StatementTimeline.derive(incarnation, 7, 2);
        try std.testing.expectError(error.TopologyChanged, validateCatalogRouteFenceUntil(a, session.catalog(), "docs", stale, null));
        try std.testing.expectError(error.CatalogRoutingSnapshotTimeout, validateCatalogRouteFenceUntil(a, base, "docs", valid, 0));
        const stop = std.atomic.Value(bool).init(true);
        var canceled = valid;
        canceled.admission_cancellation = .fromAtomic(&stop);
        try std.testing.expectError(error.Canceled, validateCatalogRouteFenceUntil(a, base, "docs", canceled, null));
        try std.testing.expectEqual(0, fixture.confirmations);
        try std.testing.expectError(error.TopologyChanged, validateCatalogRouteFenceUntil(a, base, "another", valid, null));
        try std.testing.expectEqual(1, fixture.confirmations);
        fixture.confirmations = 0;
        fixture.cached = cached;
    }
    try validatePinnedSpanUntil(std.testing.failing_allocator, session.catalog(), "docs", span, null);
    try std.testing.expectEqual(1, fixture.confirmations);
    fixture.live = cached;
    try std.testing.expectError(error.TopologyChanged, validatePinnedSpanUntil(std.testing.failing_allocator, session.catalog(), "docs", span, null));
    fixture.live = live;
    span.metadata_group_id += 1;
    try std.testing.expectError(error.TopologyChanged, validatePinnedSpanUntil(std.testing.failing_allocator, session.catalog(), "docs", span, null));
    try std.testing.expectEqual(2, fixture.confirmations);
    span.metadata_group_id -= 1;
    span.catalog_revision = 0;
    try validatePinnedSpanUntil(std.testing.failing_allocator, session.catalog(), "docs", span, null);
    try std.testing.expectEqual(3, fixture.confirmations);
    fixture.live = cached;
    try std.testing.expectError(error.TopologyChanged, validatePinnedSpanUntil(std.testing.failing_allocator, session.catalog(), "docs", span, null));
    try std.testing.expectEqual(4, fixture.confirmations);
    span.metadata_group_id += 1;
    try std.testing.expectError(error.TopologyChanged, validatePinnedSpanUntil(std.testing.failing_allocator, session.catalog(), "docs", span, null));
    try std.testing.expectEqual(4, fixture.confirmations);
}

test "retained read client search cohort invalidates the route on timeline activation" {
    const table = metadata_table_manager.TableRecord{ .table_id = 7, .name = "docs" };
    const range = metadata_table_manager.RangeRecord{ .group_id = 7001, .range_id = 11, .table_id = 7, .start_key = "" };
    const before_ranges = [_]*const metadata_table_manager.RangeRecord{&range};
    var activated = table;
    activated.statement_timeline = .{ .activation_epoch = 1, .lineage = @splat(2) };
    const route = CatalogGroupRoute{ .group_id = 7001, .range_id = 11, .identity_namespace = .{ .table_id = 7, .shard_id = 7001, .range_id = 11 } };
    const check = metadata_api.DecisionAdmissionRequest.RouteCheck{ .topology_epoch = 4, .statement_timeline = activated.statement_timeline, .route = route };
    try std.testing.expect(check.matches(4, activated.statement_timeline, route));
    try std.testing.expect(!check.matches(4, null, route));
    try std.testing.expect(!check.matches(4, .{ .activation_epoch = 1, .lineage = @splat(3) }, route));
    const epoch = topologyEpochFromSortedRanges(activated, &before_ranges);
    try std.testing.expect(epoch != topologyEpochFromSortedRanges(table, &before_ranges));
    activated.statement_timeline.?.activation_epoch += 1;
    try std.testing.expect(epoch != topologyEpochFromSortedRanges(activated, &before_ranges));
    activated.statement_timeline.?.activation_epoch = 1;
    activated.statement_timeline.?.lineage = @splat(3);
    try std.testing.expect(epoch != topologyEpochFromSortedRanges(activated, &before_ranges));
}

/// Immutable request-scoped catalog capability. A session captures one
/// projection and uses it for every table touched by the request,
/// including graph targets discovered after the source table was admitted.
/// This prevents nested helpers from silently mixing catalog generations or
/// recovering storage identity from an operational admin snapshot.
pub const RoutingSession = struct {
    const TableRangeIndex = struct {
        ranges: []const *const metadata_table_manager.RangeRecord,
        covers_keyspace: bool,
        repair_fence: u64,
    };
    alloc: std.mem.Allocator,
    base: CatalogSource,
    snapshot: OwnedRoutingSnapshot,
    authoritative: bool,
    generation: ?*RoutingGeneration = null,
    table_indexes: std.StringHashMapUnmanaged(usize) = .empty,
    table_id_indexes: std.AutoHashMapUnmanaged(u64, usize) = .empty,
    group_indexes: std.AutoHashMapUnmanaged(u64, usize) = .empty,
    topology_epochs: std.AutoHashMapUnmanaged(u64, u64) = .empty,
    range_refs: []const *const metadata_table_manager.RangeRecord = &.{},
    table_range_refs: std.AutoHashMapUnmanaged(u64, TableRangeIndex) = .empty,

    pub fn init(alloc: std.mem.Allocator, base: CatalogSource, deadline_ns: ?u64) !RoutingSession {
        return initWithBudget(alloc, base, base.budget(deadline_ns));
    }

    /// The budget is in the catalog clock domain. Check cancellation around
    /// generation acquisition and throughout CPU-side snapshot indexing.
    pub fn initWithBudget(alloc: std.mem.Allocator, base: CatalogSource, budget: RoutingBudget) !RoutingSession {
        try budget.checkpoint();
        if (base.vtable.acquire_routing_generation) |acquire| {
            const generation = try acquire(base.ptr, budget, true);
            errdefer generation.release();
            try budget.checkpoint();
            return generation.session(alloc, base, true);
        }
        const routing = try base.routingSource();
        return try initOwned(alloc, base, try routing.linearizableSnapshot(budget.deadline_ns), true, budget);
    }

    /// Use the cached/eventual projection for positive routes. Misses are
    /// replaced by a linearizable projection before the session is exposed.
    pub fn initForRoute(
        alloc: std.mem.Allocator,
        base: CatalogSource,
        table_name: []const u8,
        query: RouteQuery,
        deadline_ns: ?u64,
    ) !RoutingSession {
        return initForRouteWithBudget(alloc, base, table_name, query, base.budget(deadline_ns));
    }

    pub fn initForRouteWithBudget(
        alloc: std.mem.Allocator,
        base: CatalogSource,
        table_name: []const u8,
        query: RouteQuery,
        budget: RoutingBudget,
    ) !RoutingSession {
        try budget.checkpoint();
        var session = if (base.vtable.acquire_routing_generation) |acquire|
            (try acquire(base.ptr, budget, false)).session(alloc, base, false)
        else blk: {
            const routing = try base.routingSource();
            break :blk try initOwned(alloc, base, try routing.eventualSnapshot(budget.deadline_ns), false, budget);
        };
        const found = session.hasRoute(table_name, query, budget) catch |err| {
            session.deinit();
            return err;
        };
        if (found) return session;
        session.deinit();
        return try initWithBudget(alloc, base, budget);
    }

    /// Activation can change a table's timeline without changing its ranges.
    /// A cached route can establish a match, but cannot reject a newer token.
    /// The statement still validates the token against the final pinned span.
    pub fn initForStatement(
        alloc: std.mem.Allocator,
        base: CatalogSource,
        table_name: []const u8,
        table_id: u64,
        lineage: [16]u8,
        deadline_ns: ?u64,
    ) !RoutingSession {
        return initForStatementWithBudget(alloc, base, table_name, table_id, lineage, base.budget(deadline_ns));
    }

    pub fn initForStatementWithBudget(
        alloc: std.mem.Allocator,
        base: CatalogSource,
        table_name: []const u8,
        table_id: u64,
        lineage: [16]u8,
        budget: RoutingBudget,
    ) !RoutingSession {
        // An authoritative parent already chose the immutable catalog.
        // Clone it once, even when the requested lineage is foreign.
        if (base.vtable == &vtable and cast(base.ptr).authoritative)
            return initWithBudget(alloc, base, budget);
        var session = try initForRouteWithBudget(alloc, base, table_name, .all_ranges, budget);
        if (session.authoritative) return session;
        if (session.table_indexes.get(table_name)) |index| {
            const table = session.snapshot.value.tables[index];
            if (table.table_id == table_id) {
                if (table.statement_timeline) |timeline| {
                    if (std.meta.eql(timeline.lineage, lineage)) return session;
                }
            }
        }
        session.deinit();
        return initWithBudget(alloc, base, budget);
    }

    fn initOwned(
        alloc: std.mem.Allocator,
        base: CatalogSource,
        snapshot_value: OwnedRoutingSnapshot,
        authoritative: bool,
        budget: RoutingBudget,
    ) !RoutingSession {
        var snapshot = snapshot_value;
        errdefer snapshot.deinit();
        try budget.checkpoint();
        var self: RoutingSession = .{
            .alloc = alloc,
            .base = base,
            .snapshot = snapshot,
            .authoritative = authoritative,
        };
        errdefer {
            self.table_indexes.deinit(alloc);
            self.table_id_indexes.deinit(alloc);
            self.group_indexes.deinit(alloc);
            self.topology_epochs.deinit(alloc);
            self.table_range_refs.deinit(alloc);
        }
        try self.table_indexes.ensureTotalCapacity(alloc, @intCast(snapshot.value.tables.len));
        try self.table_id_indexes.ensureTotalCapacity(alloc, @intCast(snapshot.value.tables.len));
        try self.group_indexes.ensureTotalCapacity(alloc, @intCast(snapshot.value.ranges.len));
        try self.topology_epochs.ensureTotalCapacity(alloc, @intCast(snapshot.value.tables.len));
        for (snapshot.value.tables, 0..) |table, index| {
            try budget.checkpointIndex(index);
            try table.storage.requireServerPrimaryAvailable();
            const named = self.table_indexes.getOrPutAssumeCapacity(table.name);
            if (named.found_existing) return error.InvalidCatalogProjection;
            named.value_ptr.* = index;
            const numbered = self.table_id_indexes.getOrPutAssumeCapacity(table.table_id);
            if (numbered.found_existing) return error.InvalidCatalogProjection;
            numbered.value_ptr.* = index;
        }
        for (snapshot.value.ranges, 0..) |range, index| {
            try budget.checkpointIndex(index);
            if (!self.table_id_indexes.contains(range.table_id)) return error.InvalidCatalogProjection;
            const group = self.group_indexes.getOrPutAssumeCapacity(range.group_id);
            if (group.found_existing) return error.InvalidCatalogProjection;
            group.value_ptr.* = index;
        }
        // Build every table epoch in O(R log R + T). Scanning and sorting the
        // complete range set once avoids O(T*R) request setup on large
        // multi-tenant catalogs.
        const range_refs = try alloc.alloc(*const metadata_table_manager.RangeRecord, snapshot.value.ranges.len);
        errdefer alloc.free(range_refs);
        try self.table_range_refs.ensureTotalCapacity(alloc, @intCast(snapshot.value.tables.len));
        for (snapshot.value.ranges, range_refs, 0..) |*range, *ref, index| {
            try budget.checkpointIndex(index);
            ref.* = range;
        }
        std.sort.pdq(*const metadata_table_manager.RangeRecord, range_refs, {}, struct {
            fn lessThan(_: void, a: *const metadata_table_manager.RangeRecord, b: *const metadata_table_manager.RangeRecord) bool {
                if (a.table_id != b.table_id) return a.table_id < b.table_id;
                return switch (std.mem.order(u8, a.start_key, b.start_key)) {
                    .lt => true,
                    .gt => false,
                    // Preserve projection order for equal boundaries so the
                    // epoch exactly matches the established stable insertion
                    // ordering used by route plans and validation.
                    .eq => @intFromPtr(a) < @intFromPtr(b),
                };
            }
        }.lessThan);
        // The standard sort is not fallible, so check immediately afterward
        // and never expose a successfully routed request past its deadline.
        try budget.checkpoint();
        var first: usize = 0;
        while (first < range_refs.len) {
            try budget.checkpointIndex(first);
            var end = first + 1;
            while (end < range_refs.len and range_refs[end].table_id == range_refs[first].table_id) : (end += 1) {}
            const table_id = range_refs[first].table_id;
            const table_index = self.table_id_indexes.get(table_id) orelse return error.InvalidCatalogProjection;
            const epoch = try topologyEpochFromSortedRangesWithBudget(snapshot.value.tables[table_index], range_refs[first..end], budget);
            var digest = repairFenceDigest(epoch, table_id);
            for (range_refs[first..end], 0..) |range, index| {
                try budget.checkpointIndex(index);
                digest.update(std.mem.asBytes(&range.group_id));
            }
            self.table_range_refs.putAssumeCapacity(table_id, .{
                .ranges = range_refs[first..end],
                .covers_keyspace = try completeKeyspace(range_refs[first..end], budget),
                .repair_fence = digest.final(),
            });
            self.topology_epochs.putAssumeCapacity(table_id, epoch);
            first = end;
        }
        for (snapshot.value.tables, 0..) |table, index| {
            try budget.checkpointIndex(index);
            if (self.topology_epochs.contains(table.table_id)) continue;
            self.topology_epochs.putAssumeCapacity(
                table.table_id,
                topologyEpochFromSortedRanges(table, &.{}),
            );
        }
        try budget.checkpoint();
        self.range_refs = range_refs;
        // Ownership moved into self; keep the errdefer from releasing it.
        snapshot = undefined;
        return self;
    }

    pub fn deinit(self: *RoutingSession) void {
        if (self.generation) |generation| {
            generation.release();
            self.* = undefined;
            return;
        }
        self.alloc.free(self.range_refs);
        self.table_range_refs.deinit(self.alloc);
        self.table_indexes.deinit(self.alloc);
        self.table_id_indexes.deinit(self.alloc);
        self.group_indexes.deinit(self.alloc);
        self.topology_epochs.deinit(self.alloc);
        self.snapshot.deinit();
        self.* = undefined;
    }

    pub const DocumentKeyRoutes = struct { span: RoutedSpanSnapshot, key_groups: []u64 };
    pub const TableRoutingView = struct { timeline_installed: bool = false, table_id: u64, topology_epoch: u64, covers_keyspace: bool, has_dag: bool = false };

    /// Borrow only the indexed table contract. No wire snapshot or catalog
    /// bytes are copied; the caller must retain this session through capture.
    pub fn tableRoutingView(self: *const RoutingSession, table_name: []const u8, budget: RoutingBudget) !TableRoutingView {
        try budget.checkpoint();
        const index = self.table_indexes.get(table_name) orelse return error.TableNotFound;
        try requireServingTable(&self.snapshot.value.tables[index]);
        const id = self.snapshot.value.tables[index].table_id;
        return .{ .timeline_installed = self.snapshot.value.tables[index].statement_timeline != null, .table_id = id, .topology_epoch = self.topology_epochs.get(id).?, .covers_keyspace = if (self.table_range_refs.get(id)) |entry| entry.covers_keyspace else false, .has_dag = self.snapshot.value.tables[index].routing_has_dag };
    }

    /// Verify a full-table plan against the pinned generation before fanout.
    /// The compact routes have no key boundaries. The session retained those
    /// boundaries and checked adjacency when it indexed this table.
    pub fn requireFullRoute(self: *const RoutingSession, table_name: []const u8, span: anytype, budget: RoutingBudget) !void {
        const view = try self.tableRoutingView(table_name, budget);
        if (!view.covers_keyspace or view.table_id != span.table_id or view.topology_epoch != span.topology_epoch)
            return error.CatalogGenerationChanged;
        const records = (self.table_range_refs.get(view.table_id) orelse return error.CatalogGenerationChanged).ranges;
        if (records.len != span.routes.len or records.len != span.group_ids.len) return error.CatalogGenerationChanged;
        for (records, span.routes, span.group_ids, 0..) |record, route, group, i| {
            try budget.checkpointIndex(i);
            const range = metadata_table_manager.rangeDocIdentityRangeId(record.*);
            const ns = route.identity_namespace;
            if (group != record.group_id or route.group_id != group or route.range_id != range or
                ns.table_id != view.table_id or ns.range_id != range or ns.shard_id != metadata_table_manager.rangeDocIdentityShardId(record.*))
                return error.CatalogGenerationChanged;
        }
    }

    const RepairRoutingView = struct { table_id: u64, fence: u64 };

    pub fn tableRanges(self: *const RoutingSession, table_id: u64) []const *const metadata_table_manager.RangeRecord {
        return if (self.table_range_refs.get(table_id)) |index| index.ranges else &.{};
    }

    /// Full-span repair fence, calculated once with the same ordered group
    /// IDs as the persisted repair job cursor.
    fn repairRoutingView(self: *const RoutingSession, table_name: []const u8, budget: RoutingBudget) !?RepairRoutingView {
        try budget.checkpoint();
        const index = self.table_indexes.get(table_name) orelse return null;
        const table_id = self.snapshot.value.tables[index].table_id;
        const ranges = self.table_range_refs.get(table_id) orelse return null;
        return .{ .table_id = table_id, .fence = ranges.repair_fence };
    }

    pub fn repairRoute(self: *const RoutingSession, table_name: []const u8, group_id: ?u64, budget: RoutingBudget) !?RepairRoute {
        const view = (try self.repairRoutingView(table_name, budget)) orelse return null;
        const id = group_id orelse return .{ .table_id = view.table_id, .fence = view.fence };
        _ = self.rangeForGroup(view.table_id, id, budget) catch |err| switch (err) {
            error.TopologyChanged => return .{ .table_id = view.table_id, .fence = view.fence },
            else => return err,
        };
        return .{ .table_id = view.table_id, .fence = view.fence, .group_present = true };
    }

    /// A published group identifies exactly one range in a generation; setup
    /// rejects duplicate group IDs. Keep its complete immutable owner range.
    pub fn rangeForGroup(self: *const RoutingSession, table_id: u64, group_id: u64, budget: RoutingBudget) !*const metadata_table_manager.RangeRecord {
        try budget.checkpoint();
        const index = self.group_indexes.get(group_id) orelse return error.TopologyChanged;
        const range = &self.snapshot.value.ranges[index];
        if (range.table_id != table_id) return error.TopologyChanged;
        return range;
    }

    fn completeKeyspace(ranges: []const *const metadata_table_manager.RangeRecord, budget: RoutingBudget) !bool {
        try budget.checkpoint();
        if (ranges.len == 0 or ranges[0].start_key.len != 0) return false;
        for (ranges[0 .. ranges.len - 1], ranges[1..], 0..) |left, right, index| {
            try budget.checkpointIndex(index);
            const end = left.end_key orelse return false;
            if (std.mem.order(u8, left.start_key, end) != .lt or !std.mem.eql(u8, end, right.start_key)) return false;
        }
        return ranges[ranges.len - 1].end_key == null;
    }
    pub fn documentKeyRoutes(self: *RoutingSession, alloc: std.mem.Allocator, table_name: []const u8, keys: []const []const u8, deadline: ?u64) !DocumentKeyRoutes {
        return self.documentKeyRoutesWithBudget(alloc, table_name, keys, self.base.budget(deadline));
    }

    pub fn documentKeyRoutesWithBudget(self: *RoutingSession, alloc: std.mem.Allocator, table_name: []const u8, keys: []const []const u8, budget: RoutingBudget) !DocumentKeyRoutes {
        try budget.checkpoint();
        const table_index = self.table_indexes.get(table_name) orelse return error.TableNotFound;
        const table = self.snapshot.value.tables[table_index];
        try requireServingTable(&table);
        const ranges = (self.table_range_refs.get(table.table_id) orelse return error.TopologyChanged).ranges;
        const key_groups = try alloc.alloc(u64, keys.len);
        errdefer alloc.free(key_groups);
        var routes: std.ArrayListUnmanaged(CatalogGroupRoute) = .empty;
        errdefer routes.deinit(alloc);
        var groups: std.ArrayListUnmanaged(u64) = .empty;
        errdefer groups.deinit(alloc);
        var seen: std.AutoHashMapUnmanaged(u64, void) = .empty;
        defer seen.deinit(alloc);
        for (keys, key_groups) |key, *group| {
            try budget.checkpoint();
            var low: usize = 0;
            var high = ranges.len;
            while (low < high) {
                const mid = low + (high - low) / 2;
                if (std.mem.order(u8, ranges[mid].start_key, key) != .gt) low = mid + 1 else high = mid;
            }
            if (low == 0 or !rangeContainsKey(ranges[low - 1].*, key)) return error.TopologyChanged;
            const range = ranges[low - 1].*;
            group.* = range.group_id;
            if (seen.contains(range.group_id)) continue;
            try seen.put(alloc, range.group_id, {});
            const range_id = metadata_table_manager.rangeDocIdentityRangeId(range);
            try routes.append(alloc, .{ .execution = RouteExecution.fromPersistence(table.sql_persistence), .group_id = range.group_id, .range_id = range_id, .identity_namespace = .{ .table_id = table.table_id, .shard_id = metadata_table_manager.rangeDocIdentityShardId(range), .range_id = range_id } });
            try groups.append(alloc, range.group_id);
        }
        const owned_routes = try routes.toOwnedSlice(alloc);
        errdefer alloc.free(owned_routes);
        return .{ .key_groups = key_groups, .span = .{ .routes = owned_routes, .group_ids = try groups.toOwnedSlice(alloc), .metadata_group_id = self.snapshot.value.metadata_group_id, .requires_statement_timeline = table.requires_statement_timeline, .statement_timeline = table.statement_timeline, .metadata_incarnation = self.snapshot.value.metadata_incarnation, .catalog_revision = self.snapshot.value.catalog_revision, .table_id = table.table_id, .topology_epoch = self.topology_epochs.get(table.table_id).? } };
    }

    pub fn catalog(self: *RoutingSession) CatalogSource {
        return .{ .ptr = self, .vtable = &vtable, .io = self.base.io };
    }

    const vtable: CatalogSource.VTable = .{
        .sql_relation_boot = sqlRelationBoot,
        .graph_preparation_read = graphPreparationRead,
        .restore_scope_for_group = restoreScopeForGroup,
        .restore_plan_for_group = restorePlanForGroup,
        .admin_snapshot = adminSnapshot,
        .admin_snapshot_with_budget = adminSnapshotWithBudget,
        .free_admin_snapshot = freeAdminSnapshot,
        .routing_snapshot = routingSnapshot,
        .linearizable_routing_snapshot = linearizableRoutingSnapshot,
        .free_routing_snapshot = freeRoutingSnapshot,
        .route_identity = routeIdentity,
        .route_fence = routeFence,
        .resolve_route = resolvePinnedRoute,
        .validate_route = resolveObservedRoute,
        .wait_for_routing_change = waitForRoutingChange,
        .requires_linearizable_publication_fence = true,
        .validate_publication = validatePublication,
        .validate_table_publication = validateTablePublication,
    };

    fn graphPreparationRead(ptr: *anyopaque, alloc: std.mem.Allocator, request: @import("../system_catalog/graph_preparation.zig").Source, deadline_ns: ?u64) !@import("../system_catalog/graph_preparation.zig").Prepared {
        return cast(ptr).base.graphPreparationRead(alloc, request, deadline_ns);
    }

    fn sqlRelationBoot(ptr: *anyopaque, alloc: std.mem.Allocator, query: @import("../metadata/sql/relation_lifecycle/boots.zig").Query, deadline_ns: ?u64) !@import("../metadata/sql/relation_lifecycle/boots.zig").Observation {
        return cast(ptr).base.sqlRelationBinding(alloc, query, deadline_ns);
    }

    fn cast(ptr: *anyopaque) *RoutingSession {
        return @ptrCast(@alignCast(ptr));
    }

    fn restoreScopeForGroup(ptr: *anyopaque, table_name: []const u8, group_id: u64) !?[32]u8 {
        return cast(ptr).base.restoreScopeForGroup(table_name, group_id);
    }

    fn restorePlanForGroup(ptr: *anyopaque, table_name: []const u8, group_id: u64) !?[16]u8 {
        return cast(ptr).base.restorePlanForGroup(table_name, group_id);
    }

    fn adminSnapshot(ptr: *anyopaque) !metadata_api.AdminSnapshot {
        return try cast(ptr).base.adminSnapshot();
    }

    fn adminSnapshotWithBudget(ptr: *anyopaque, routing_budget: RoutingBudget) !metadata_api.AdminSnapshot {
        return cast(ptr).base.adminSnapshotWithBudget(routing_budget);
    }

    fn freeAdminSnapshot(ptr: *anyopaque, snapshot: *metadata_api.AdminSnapshot) void {
        cast(ptr).base.freeAdminSnapshot(snapshot);
    }

    fn routingSnapshot(ptr: *anyopaque, deadline_ns: ?u64) !metadata_api.CatalogRoutingSnapshot {
        const self = cast(ptr);
        try self.base.budget(deadline_ns).checkpoint();
        return try cloneRoutingSnapshot(self.alloc, self.snapshot.value, self.base.budget(deadline_ns), .compact);
    }

    fn freeRoutingSnapshot(ptr: *anyopaque, snapshot: *metadata_api.CatalogRoutingSnapshot) void {
        freeClonedRoutingSnapshot(cast(ptr).alloc, snapshot);
    }

    fn linearizableRoutingSnapshot(ptr: *anyopaque, deadline_ns: ?u64) !metadata_api.CatalogRoutingSnapshot {
        const self = cast(ptr);
        if (self.authoritative) return try routingSnapshot(ptr, deadline_ns);
        // A request-scoped catalog is an immutable projection, not a portal
        // back into mutable metadata. Callers that need an authoritative miss
        // must restart planning with `RoutingSession.init`; silently upgrading
        // here could combine a route from revision N with a fence from N+1.
        return error.CatalogProjectionRefreshRequired;
    }

    fn routeIdentity(
        ptr: *anyopaque,
        table_name: []const u8,
        group_id: u64,
    ) !?metadata_api.CatalogIdentityNamespace {
        const self = cast(ptr);
        if (self.table_indexes.get(table_name)) |table_index| {
            if (self.group_indexes.get(group_id)) |range_index| {
                const table = self.snapshot.value.tables[table_index];
                const range = self.snapshot.value.ranges[range_index];
                if (range.table_id == table.table_id) {
                    return .{
                        .table_id = table.table_id,
                        .shard_id = metadata_table_manager.rangeDocIdentityShardId(range),
                        .range_id = metadata_table_manager.rangeDocIdentityRangeId(range),
                    };
                }
            }
        }
        return null;
    }

    // Completion probes and history roots must carry the same timeline
    // and execution identity as the write that selected this routing cut.
    pub fn fenceForGroup(self: *RoutingSession, table_id: u64, group_id: u64, budget: RoutingBudget) !metadata_api.CatalogRouteFence {
        _ = try self.rangeForGroup(table_id, group_id, budget);
        const fence = (try routeFence(self, group_id)) orelse return error.TopologyChanged;
        if (fence.table_id != table_id) return error.TopologyChanged;
        return fence;
    }

    fn routeFence(ptr: *anyopaque, group_id: u64) !?metadata_api.CatalogRouteFence {
        return cast(ptr).groupFence(group_id);
    }

    /// Select a route from the same immutable generation as its table and
    /// range. The mutation destination still validates it under admission.
    pub fn groupFence(self: *const RoutingSession, group_id: u64) !?metadata_api.CatalogRouteFence {
        if (self.group_indexes.get(group_id)) |range_index| {
            const snapshot = self.snapshot.value;
            const range = snapshot.ranges[range_index];
            const table_index = self.table_id_indexes.get(range.table_id) orelse return error.InvalidCatalogProjection;
            const table = snapshot.tables[table_index];
            try requireServingTable(&table);
            const range_id = metadata_table_manager.rangeDocIdentityRangeId(range);
            return .{
                .metadata_group_id = snapshot.metadata_group_id,
                .requires_statement_timeline = table.requires_statement_timeline,
                .statement_timeline = table.statement_timeline,
                .metadata_incarnation = snapshot.metadata_incarnation,
                .catalog_revision = snapshot.catalog_revision,
                .table_id = table.table_id,
                .topology_epoch = self.topology_epochs.get(table.table_id) orelse return error.InvalidCatalogProjection,
                .route = .{
                    .execution = RouteExecution.fromPersistence(table.sql_persistence),
                    .group_id = range.group_id,
                    .range_id = range_id,
                    .identity_namespace = .{
                        .table_id = table.table_id,
                        .shard_id = metadata_table_manager.rangeDocIdentityShardId(range),
                        .range_id = range_id,
                    },
                },
            };
        }
        return null;
    }

    fn rangeForKey(ranges: []const *const metadata_table_manager.RangeRecord, key: []const u8) ?usize {
        var low: usize = 0;
        var high = ranges.len;
        while (low < high) {
            const mid = low + (high - low) / 2;
            if (std.mem.order(u8, ranges[mid].start_key, key) != .gt) low = mid + 1 else high = mid;
        }
        if (low == 0 or !rangeContainsKey(ranges[low - 1].*, key)) return null;
        return low - 1;
    }

    fn hasRoute(self: *const RoutingSession, table_name: []const u8, query: RouteQuery, budget: RoutingBudget) !bool {
        try budget.checkpoint();
        const table_index = self.table_indexes.get(table_name) orelse return false;
        const table = self.snapshot.value.tables[table_index];
        // Activation changes visibility without moving a range. A positive
        // range match in a pre-activation projection is still a cache miss.
        // Only the outer session may replace it. Children keep their parent's
        // generation and the normal fence checks reject pending access.
        if (self.base.vtable != &vtable and table.requires_statement_timeline and
            table.statement_timeline == null) return false;
        const ranges = if (self.table_range_refs.get(table.table_id)) |entry| entry.ranges else &.{};
        return switch (query) {
            .table => true,
            .all_ranges => ranges.len > 0,
            .key => |key| rangeForKey(ranges, key) != null,
            .group => |id| if (self.group_indexes.get(id)) |index| self.snapshot.value.ranges[index].table_id == table.table_id else false,
            .span => |span| blk: {
                for (ranges, 0..) |range, i| {
                    try budget.checkpointIndex(i);
                    if (rangeOverlapsSpan(range.*, span.from_key, span.to_key)) break :blk true;
                }
                break :blk false;
            },
        };
    }

    fn routePlan(self: *const RoutingSession, alloc: std.mem.Allocator, table_name: []const u8, query: RouteQuery, budget: RoutingBudget) !?CatalogRoutePlan {
        try budget.checkpoint();
        const table_index = self.table_indexes.get(table_name) orelse return null;
        const table = &self.snapshot.value.tables[table_index];
        const ranges = if (self.table_range_refs.get(table.table_id)) |entry| entry.ranges else &.{};
        var one: [1]*const metadata_table_manager.RangeRecord = undefined;
        const selected = switch (query) {
            .table => &.{},
            .key => |key| if (rangeForKey(ranges, key)) |index| ranges[index .. index + 1] else return null,
            .group => |id| blk: {
                const index = self.group_indexes.get(id) orelse return null;
                const range = &self.snapshot.value.ranges[index];
                if (range.table_id != table.table_id) return null;
                one[0] = range;
                break :blk &one;
            },
            else => ranges,
        };
        return routePlanFromIndexedRanges(alloc, self.snapshot.value, table, selected, self.topology_epochs.get(table.table_id).?, query, budget);
    }

    fn resolvePinnedRoute(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        query: RouteQuery,
        budget: RoutingBudget,
    ) !RouteResult {
        const self = cast(ptr);
        const resolved = self.routePlan(alloc, table_name, query, budget) catch |err| switch (err) {
            error.CatalogRoutingSnapshotTimeout => return .timed_out,
            else => return err,
        };
        if (resolved) |plan|
            return .{ .found = plan };
        if (self.authoritative) return .not_found;
        return error.CatalogProjectionRefreshRequired;
    }

    fn resolveObservedRoute(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        query: RouteQuery,
        budget: RoutingBudget,
    ) !RouteResult {
        const self = cast(ptr);
        // Route consumption is deliberately eventually consistent. Recheck
        // against the latest compact projection so a receiver that has
        // observed a cutover rejects an older capability, without placing a
        // linearizable metadata barrier on every query. Miss confirmation and
        // publication/structural validation retain their separate authority
        // paths through resolveCatalogRoute and publication contracts.
        return try resolveCatalogRoute(alloc, self.base, table_name, query, budget);
    }

    fn waitForRoutingChange(
        ptr: *anyopaque,
        _: metadata_api.CatalogRoutingChangeToken,
        _: u64,
        _: u64,
    ) !CatalogChangeWaitResult {
        if (cast(ptr).authoritative) return .authoritative_absence;
        return error.CatalogProjectionRefreshRequired;
    }

    fn validatePublication(ptr: *anyopaque, contract: metadata_api.CatalogPublicationContract) !bool {
        return try cast(ptr).base.validatePublication(contract);
    }

    fn validateTablePublication(ptr: *anyopaque, contract: metadata_api.CatalogTablePublicationContract) !bool {
        return try cast(ptr).base.validateTablePublication(contract);
    }
};

const RoutingRecordSource = enum { full, compact, descriptor };

fn cloneRoutingSnapshot(
    alloc: std.mem.Allocator,
    source: metadata_api.CatalogRoutingSnapshot,
    budget: RoutingBudget,
    comptime records: RoutingRecordSource,
) !metadata_api.CatalogRoutingSnapshot {
    try budget.checkpoint();
    const tables = try alloc.alloc(metadata_table_manager.TableRecord, source.tables.len);
    var table_count: usize = 0;
    errdefer {
        for (tables[0..table_count]) |table| metadata_table_manager.freeTable(alloc, table);
        alloc.free(tables);
    }
    for (source.tables, 0..) |table, index| {
        try budget.checkpointIndex(index);
        tables[index] = switch (records) {
            .full => try metadata_table_manager.cloneRoutingTable(alloc, table),
            .compact => try metadata_table_manager.cloneCompactRoutingTable(alloc, table),
            .descriptor => try metadata_table_manager.cloneTable(alloc, table),
        };
        table_count = index + 1;
    }

    const ranges = try alloc.alloc(metadata_table_manager.RangeRecord, source.ranges.len);
    var range_count: usize = 0;
    errdefer {
        for (ranges[0..range_count]) |range| metadata_table_manager.freeRange(alloc, range);
        alloc.free(ranges);
    }
    for (source.ranges, 0..) |range, index| {
        try budget.checkpointIndex(index);
        ranges[index] = if (records == .descriptor)
            try metadata_table_manager.cloneRange(alloc, range)
        else
            try metadata_table_manager.cloneRoutingRange(alloc, range);
        range_count = index + 1;
    }
    try budget.checkpoint();
    return .{
        .metadata_group_id = source.metadata_group_id,
        .metadata_incarnation = source.metadata_incarnation,
        .catalog_revision = source.catalog_revision,
        .change_token = source.change_token,
        .tables = tables,
        .ranges = ranges,
    };
}

fn freeClonedRoutingSnapshot(
    alloc: std.mem.Allocator,
    snapshot: *metadata_api.CatalogRoutingSnapshot,
) void {
    for (snapshot.tables) |table| metadata_table_manager.freeTable(alloc, table);
    if (snapshot.tables.len > 0) alloc.free(snapshot.tables);
    for (snapshot.ranges) |range| metadata_table_manager.freeRange(alloc, range);
    if (snapshot.ranges.len > 0) alloc.free(snapshot.ranges);
    snapshot.* = undefined;
}

pub const CatalogChangeWaitResult = enum {
    changed,
    /// The bounded watch completed without proving that the caller's overall
    /// deadline expired. Re-resolve so replica selection can make progress.
    retry,
    /// The authority completed a linearizable confirmation and the catalog
    /// cursor still matches the snapshot in which the route was absent.
    authoritative_absence,
};

pub fn emptyCatalogSource() CatalogSource {
    return .{
        .ptr = undefined,
        .vtable = &.{
            .admin_snapshot = emptyAdminSnapshot,
            .free_admin_snapshot = emptyFreeAdminSnapshot,
        },
    };
}

fn unsupportedRoutingSnapshot(_: *anyopaque, _: ?u64) !metadata_api.CatalogRoutingSnapshot {
    return error.CatalogRoutingUnavailable;
}

fn unsupportedFreeRoutingSnapshot(_: *anyopaque, _: *metadata_api.CatalogRoutingSnapshot) void {
    unreachable;
}

/// Compatibility path for static fixtures and remote sources that do not yet
/// expose a server-side long poll. It bounds the probe by both the caller's
/// cadence and absolute deadline; first-party local services override this
/// with their catalog publication signal.
fn defaultWaitForRoutingChange(_: *anyopaque, _: metadata_api.CatalogRoutingChangeToken, deadline_ns: u64, probe_interval_ns: u64) !CatalogChangeWaitResult {
    const now_ns = platform_time.monotonicNs();
    if (now_ns >= deadline_ns) return .retry;
    const effective_probe_ns = @max(probe_interval_ns, std.time.ns_per_ms);
    const wait_ns = @min(deadline_ns - now_ns, effective_probe_ns);
    if (wait_ns > 0) {
        const wait_ms = @max(@as(u64, 1), @divTrunc(wait_ns, std.time.ns_per_ms));
        platform_clock.Clock.real().sleepMs(wait_ms);
    }
    return .retry;
}

/// Explicit adapter for static test doubles whose fixture data is authored as
/// an admin snapshot. Wiring both capture functions declares that the fixture
/// itself is authoritative; production constructors must provide compact
/// routing callbacks directly and never use this adapter.
pub fn TestAdminRoutingAdapter(
    comptime admin_snapshot: *const fn (*anyopaque) anyerror!metadata_api.AdminSnapshot,
    comptime free_admin_snapshot: *const fn (*anyopaque, *metadata_api.AdminSnapshot) void,
) type {
    if (!builtin.is_test) @compileError("TestAdminRoutingAdapter is test-only");
    return struct {
        pub fn exportCatalog(ptr: *anyopaque, alloc: std.mem.Allocator) ![]u8 {
            var snapshot = try admin_snapshot(ptr);
            defer free_admin_snapshot(ptr, &snapshot);
            return std.json.Stringify.valueAlloc(alloc, @import("../system_catalog/projection.zig").Export{
                .epoch = snapshot.status.metadata_epoch,
                .tables = snapshot.tables,
                .ranges = snapshot.ranges,
                .extension_packages = snapshot.extension_packages,
                .installed_extensions = snapshot.installed_extensions,
                .extension_members = snapshot.extension_members,
                .extension_dependencies = snapshot.extension_dependencies,
            }, .{});
        }

        pub fn routingSnapshot(ptr: *anyopaque, deadline_ns: ?u64) !metadata_api.CatalogRoutingSnapshot {
            if (deadline_ns) |deadline| {
                if (platform_time.monotonicNs() >= deadline) return error.CatalogRoutingSnapshotTimeout;
            }
            var admin = try admin_snapshot(ptr);
            defer free_admin_snapshot(ptr, &admin);

            const tables = try std.testing.allocator.alloc(metadata_table_manager.TableRecord, admin.tables.len);
            var table_count: usize = 0;
            errdefer {
                for (tables[0..table_count]) |table| metadata_table_manager.freeTable(std.testing.allocator, table);
                std.testing.allocator.free(tables);
            }
            for (admin.tables, 0..) |table, index| {
                tables[index] = try metadata_table_manager.cloneTable(std.testing.allocator, table);
                table_count = index + 1;
            }

            const ranges = try std.testing.allocator.alloc(metadata_table_manager.RangeRecord, admin.ranges.len);
            var range_count: usize = 0;
            errdefer {
                for (ranges[0..range_count]) |range| metadata_table_manager.freeRange(std.testing.allocator, range);
                std.testing.allocator.free(ranges);
            }
            for (admin.ranges, 0..) |range, index| {
                ranges[index] = try metadata_table_manager.cloneRange(std.testing.allocator, range);
                range_count = index + 1;
            }
            return .{
                .metadata_group_id = admin.status.metadata_group_id,
                .metadata_incarnation = admin.status.metadata_incarnation,
                .change_token = .{
                    .metadata_group_id = admin.status.metadata_group_id,
                    .metadata_incarnation = admin.status.metadata_incarnation,
                },
                .tables = tables,
                .ranges = ranges,
            };
        }

        pub fn linearizableSnapshot(ptr: *anyopaque, deadline_ns: ?u64) !metadata_api.CatalogRoutingSnapshot {
            return try routingSnapshot(ptr, deadline_ns);
        }

        pub fn freeRoutingSnapshot(_: *anyopaque, snapshot: *metadata_api.CatalogRoutingSnapshot) void {
            for (snapshot.tables) |table| metadata_table_manager.freeTable(std.testing.allocator, table);
            std.testing.allocator.free(snapshot.tables);
            for (snapshot.ranges) |range| metadata_table_manager.freeRange(std.testing.allocator, range);
            std.testing.allocator.free(snapshot.ranges);
            snapshot.* = undefined;
        }
    };
}

fn emptyAdminSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
    return .{
        .status = .{
            .metadata_group_id = 0,
            .metrics = .{},
        },
        .tables = &.{},
        .ranges = &.{},
        .stores = &.{},
        .placement_intents = &.{},
        .split_transitions = &.{},
        .merge_transitions = &.{},
    };
}

fn emptyFreeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}

pub const TableRangeRef = struct {
    group_id: u64,
    start_key: []const u8,
    end_key: ?[]const u8,
};

pub fn resolveSingleRangeGroup(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
) !?u64 {
    return try resolveSingleRangeGroupUntil(alloc, catalog, table_name, null);
}

pub fn resolveSingleRangeGroupUntil(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    deadline_ns: ?u64,
) !?u64 {
    var result = try resolveCatalogRoute(alloc, catalog, table_name, .all_ranges, catalog.budget(deadline_ns));
    defer result.deinit(alloc);
    return switch (result) {
        .found => |plan| if (plan.groups.len == 1)
            plan.groups[0].group_id
        else
            error.UnsupportedMultiRangeTable,
        .not_found => null,
        .timed_out => error.CatalogRoutingSnapshotTimeout,
    };
}

pub fn resolveGroupForKey(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    key: []const u8,
) !?u64 {
    return try resolveGroupForKeyUntil(alloc, catalog, table_name, key, null);
}

pub fn resolveGroupForKeyUntil(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    key: []const u8,
    deadline_ns: ?u64,
) !?u64 {
    var result = try resolveCatalogRoute(alloc, catalog, table_name, .{ .key = key }, catalog.budget(deadline_ns));
    defer result.deinit(alloc);
    return switch (result) {
        .found => |plan| plan.groups[0].group_id,
        .not_found => null,
        .timed_out => error.CatalogRoutingSnapshotTimeout,
    };
}

pub const RoutedGroupSnapshot = struct {
    route: ?CatalogGroupRoute,
    metadata_group_id: u64,
    metadata_incarnation: ?metadata_api.MetadataClusterIncarnation,
    requires_statement_timeline: bool = false,
    statement_timeline: @FieldType(metadata_api.CatalogRouteFence, "statement_timeline") = null,
    catalog_revision: u64,
    topology_epoch: u64,

    pub fn fence(self: @This()) ?metadata_api.CatalogRouteFence {
        const route = self.route orelse return null;
        return .{
            .metadata_group_id = self.metadata_group_id,
            .requires_statement_timeline = self.requires_statement_timeline,
            .statement_timeline = self.statement_timeline,
            .metadata_incarnation = self.metadata_incarnation,
            .catalog_revision = self.catalog_revision,
            .table_id = route.identity_namespace.table_id,
            .topology_epoch = self.topology_epoch,
            .route = route,
        };
    }
};

/// Resolve a key and compute the routing epoch from one catalog snapshot.
/// Callers can perform an external consistency barrier, acquire structural
/// read admission, and then validate the captured epoch without a torn
/// epoch/route pair.
pub fn routedGroupSnapshot(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    key: []const u8,
) !RoutedGroupSnapshot {
    return try routedGroupSnapshotUntil(alloc, catalog, table_name, key, null);
}

pub fn routedGroupSnapshotUntil(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    key: []const u8,
    deadline_ns: ?u64,
) !RoutedGroupSnapshot {
    return takeGroupSnapshot(alloc, try resolveCatalogRoute(alloc, catalog, table_name, .{ .key = key }, catalog.budget(deadline_ns)));
}

/// Initial discovery for a read. Once a route exists, further work has to
/// validate that fence, including on another voter.
pub fn routedGroupSnapshotForRead(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    key: []const u8,
    request: @import("antfly_local_sources").api_operation.RequestContext,
) !RoutedGroupSnapshot {
    const budget = catalog.requestBudget(request);
    return takeGroupSnapshot(alloc, try resolveReadRoute(alloc, catalog, table_name, .{ .key = key }, budget));
}

fn takeGroupSnapshot(alloc: std.mem.Allocator, owned: RouteResult) !RoutedGroupSnapshot {
    var result = owned;
    defer result.deinit(alloc);
    return switch (result) {
        .found => |plan| .{
            .route = plan.groups[0],
            .metadata_group_id = plan.metadata_group_id,
            .requires_statement_timeline = plan.requires_statement_timeline,
            .statement_timeline = plan.statement_timeline,
            .metadata_incarnation = plan.metadata_incarnation,
            .catalog_revision = plan.catalog_revision,
            .topology_epoch = plan.topology_epoch,
        },
        .not_found => .{ .route = null, .metadata_group_id = 0, .metadata_incarnation = null, .catalog_revision = 0, .topology_epoch = 0 },
        .timed_out => error.CatalogRoutingSnapshotTimeout,
    };
}

/// Resolve an already-selected group from the same compact projection used
/// for key routing. Distributed workers use this to retain the exact catalog
/// identity when their coordinator has selected the group before dispatch.
pub fn routedGroupIdSnapshotUntil(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    group_id: u64,
    deadline_ns: ?u64,
) !RoutedGroupSnapshot {
    return routedGroupIdSnapshotWithBudget(alloc, catalog, table_name, group_id, catalog.budget(deadline_ns));
}

pub fn routedGroupIdSnapshotWithBudget(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    group_id: u64,
    budget: RoutingBudget,
) !RoutedGroupSnapshot {
    return takeGroupSnapshot(alloc, try resolveCatalogRoute(alloc, catalog, table_name, .{ .group = group_id }, budget));
}

/// Capture exact routes for an already-planned fanout. Request-scoped pinned
/// catalogs are preferred so nested phases retain the original decision;
/// ordinary catalogs resolve all requested groups from one compact snapshot.
pub fn routedGroupsSnapshotUntil(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    group_ids: []const u64,
    deadline_ns: ?u64,
) !RoutedSpanSnapshot {
    const budget = catalog.budget(deadline_ns);
    try budget.checkpoint();
    if (catalog.vtable.route_fence) |route_fence| {
        const route_identity = catalog.vtable.route_identity;
        if (group_ids.len != 0 and route_identity == null) return error.CatalogRouteFenceUnsupported;
        const routes = try alloc.alloc(CatalogGroupRoute, group_ids.len);
        errdefer alloc.free(routes);
        var first: ?metadata_api.CatalogRouteFence = null;
        for (group_ids, routes, 0..) |group_id, *route, index| {
            try budget.checkpointIndex(index);
            const fence = (try route_fence(catalog.ptr, group_id)) orelse return error.TopologyChanged;
            try fence.validate();
            try fence.requireStatementReady();
            if (fence.route.group_id != group_id) return error.TopologyChanged;
            const identity = (route_identity.?(catalog.ptr, table_name, group_id) catch |err| switch (err) {
                // A request-scoped catalog can reject a table name that is
                // not bound to its pinned capability. Treat that exactly like
                // any other stale topology observation so callers replan.
                error.RouteIdentityNotPinned => return error.TopologyChanged,
                else => return err,
            }) orelse return error.TopologyChanged;
            if (!std.meta.eql(identity, fence.route.identity_namespace)) return error.TopologyChanged;
            if (first) |expected| {
                if (fence.metadata_group_id != expected.metadata_group_id or
                    fence.requires_statement_timeline != expected.requires_statement_timeline or
                    !std.meta.eql(fence.statement_timeline, expected.statement_timeline) or
                    !std.meta.eql(fence.metadata_incarnation, expected.metadata_incarnation) or
                    fence.catalog_revision != expected.catalog_revision or
                    fence.table_id != expected.table_id or
                    fence.topology_epoch != expected.topology_epoch)
                {
                    return error.TopologyChanged;
                }
            } else {
                first = fence;
            }
            route.* = fence.route;
        }
        const ids = try cloneGroupIdsUntil(alloc, group_ids, budget);
        errdefer alloc.free(ids);
        const authority = first orelse return .{
            .routes = routes,
            .group_ids = ids,
            .metadata_group_id = 0,
            .metadata_incarnation = null,
            .table_id = 0,
            .catalog_revision = 0,
            .topology_epoch = 0,
        };
        try budget.checkpoint();
        return .{
            .routes = routes,
            .group_ids = ids,
            .metadata_group_id = authority.metadata_group_id,
            .requires_statement_timeline = authority.requires_statement_timeline,
            .statement_timeline = authority.statement_timeline,
            .metadata_incarnation = authority.metadata_incarnation,
            .table_id = authority.table_id,
            .catalog_revision = authority.catalog_revision,
            .topology_epoch = authority.topology_epoch,
        };
    }

    var result = try resolveCatalogRoute(alloc, catalog, table_name, .all_ranges, catalog.budget(deadline_ns));
    defer result.deinit(alloc);
    const plan = switch (result) {
        .found => |value| value,
        .not_found => return error.TopologyChanged,
        .timed_out => return error.CatalogRoutingSnapshotTimeout,
    };
    const routes = try plan.selectGroupsUntil(alloc, group_ids, budget);
    errdefer alloc.free(routes);
    const ids = try cloneGroupIdsUntil(alloc, group_ids, budget);
    errdefer alloc.free(ids);
    try budget.checkpoint();
    return .{
        .routes = routes,
        .group_ids = ids,
        .metadata_group_id = plan.metadata_group_id,
        .requires_statement_timeline = plan.requires_statement_timeline,
        .statement_timeline = plan.statement_timeline,
        .metadata_incarnation = plan.metadata_incarnation,
        .table_id = plan.table_id,
        .catalog_revision = plan.catalog_revision,
        .topology_epoch = plan.topology_epoch,
    };
}

pub fn resolveGroupForKeyFromRanges(
    ranges: []const *const metadata_table_manager.RangeRecord,
    key: []const u8,
) ?u64 {
    // Ranges are sorted by start key. The predecessor is the only possible
    // owner, including at an exact split boundary or in a keyspace gap.
    const upper = std.sort.upperBound(*const metadata_table_manager.RangeRecord, ranges, key, struct {
        fn compare(needle: []const u8, range: *const metadata_table_manager.RangeRecord) std.math.Order {
            return std.mem.order(u8, needle, range.start_key);
        }
    }.compare);
    if (upper == 0) return null;
    const range = ranges[upper - 1];
    return if (rangeContainsKey(range.*, key)) range.group_id else null;
}

test "distributed txn routes sorted boundary keys and rejects gaps" {
    const Range = metadata_table_manager.RangeRecord;
    const items = [_]Range{
        .{ .group_id = 1, .table_id = 8, .start_key = "a", .end_key = "c" },
        .{ .group_id = 2, .table_id = 8, .start_key = "d", .end_key = "f" },
        .{ .group_id = 3, .table_id = 8, .start_key = "f", .end_key = null },
    };
    const ranges = [_]*const Range{ &items[0], &items[1], &items[2] };
    for ([_][]const u8{ "", "a", "b", "c", "d", "e", "f", "z" }, [_]?u64{ null, 1, 1, null, 2, 2, 3, 3 }) |key, expected| {
        try std.testing.expectEqual(expected, resolveGroupForKeyFromRanges(&ranges, key));
    }
    try std.testing.expectEqual(@as(?u64, null), resolveGroupForKeyFromRanges(&.{}, "a"));
}

/// One authoritative, compact table projection suitable for write admission.
/// It pins key routing, storage identity, and topology epoch to the same
/// linearizable catalog revision without capturing operational admin state.
pub const AuthoritativeTableRoutingSnapshot = struct {
    snapshot: OwnedRoutingSnapshot,
    descriptor_origin: ?*const CatalogSource.VTable = null,

    requires_statement_timeline: bool = false,
    statement_timeline: @FieldType(metadata_api.CatalogRouteFence, "statement_timeline") = null,
    table_id: u64,
    has_dag: bool = false,
    execution: RouteExecution = .replicated,
    ranges: []const *const metadata_table_manager.RangeRecord,
    topology_epoch: u64,

    /// Only authoritative single-table projections own the complete physical
    /// definition. A compact cut with the same revision cannot open an owner.
    /// Borrow the bytes for the lifetime of this cut and only at its issuer.
    pub fn borrowedDescriptor(self: *const @This()) bool {
        return self.snapshot.source.free_snapshot == RoutingGeneration.releaseDescriptor;
    }

    pub fn authoritativePoint(self: *const @This(), catalog: CatalogSource) ?*const metadata_api.CatalogRoutingSnapshot {
        if (self.descriptor_origin != catalog.vtable or self.snapshot.source.ptr != catalog.ptr) return null;
        return &self.snapshot.value;
    }

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        alloc.free(self.ranges);
        self.snapshot.deinit();
        self.* = undefined;
    }

    pub fn resolveRouteForKey(self: *const @This(), key: []const u8) ?CatalogGroupRoute {
        for (self.ranges) |range| {
            if (!rangeContainsKey(range.*, key)) continue;
            return self.routeForRange(range);
        }
        return null;
    }

    pub fn routeForRange(self: *const @This(), range: *const metadata_table_manager.RangeRecord) CatalogGroupRoute {
        const range_id = metadata_table_manager.rangeDocIdentityRangeId(range.*);
        return .{
            .execution = self.execution,
            .group_id = range.group_id,
            .range_id = range_id,
            .identity_namespace = .{
                .table_id = self.table_id,
                .shard_id = metadata_table_manager.rangeDocIdentityShardId(range.*),
                .range_id = range_id,
            },
        };
    }

    /// Validate the exact group capability against the same cut used to
    /// authorize row effects. A matching epoch alone cannot prove membership.
    pub fn validateGroupFence(self: *const @This(), fence: metadata_api.CatalogRouteFence, budget: RoutingBudget) !void {
        try budget.checkpoint();
        const current = self.fenceForRoute(fence.route);
        try current.validateStatementRoute(fence);
        if (current.metadata_group_id != fence.metadata_group_id or
            !std.meta.eql(current.metadata_incarnation, fence.metadata_incarnation) or
            current.table_id != fence.table_id or current.topology_epoch != fence.topology_epoch)
            return error.TopologyChanged;
        var found = false;
        for (self.ranges, 0..) |range, i| {
            try budget.checkpointIndex(i);
            if (range.group_id != fence.route.group_id) continue;
            if (found or !std.meta.eql(self.routeForRange(range), fence.route)) return error.TopologyChanged;
            found = true;
        }
        if (!found) return error.TopologyChanged;
        try budget.checkpoint();
    }

    pub fn coversKeyspace(self: *const @This()) bool {
        return rangesCoverKeyspace(self.ranges);
    }

    /// Materialize the complete immutable capability selected with a route.
    /// The name of this container is retained for source compatibility, but
    /// callers may obtain it from either the observed or authoritative compact
    /// projection. Safety comes from validating this fence under mutation
    /// admission at the data-Raft leader, not from making every coordinator
    /// perform a metadata quorum read.
    pub fn fenceForRoute(self: *const @This(), route: CatalogGroupRoute) metadata_api.CatalogRouteFence {
        var captured_route = route;
        captured_route.execution = self.execution;
        return .{
            .metadata_group_id = self.snapshot.value.metadata_group_id,
            .requires_statement_timeline = self.requires_statement_timeline,
            .statement_timeline = self.statement_timeline,
            .metadata_incarnation = self.snapshot.value.metadata_incarnation,
            .catalog_revision = self.snapshot.value.catalog_revision,
            .table_id = self.table_id,
            .topology_epoch = self.topology_epoch,
            .route = captured_route,
        };
    }

    /// Installation precedes the metadata CAS. Derive exactly the epoch
    /// ordinary writers will see from the same complete sorted ranges.
    pub fn preparedFence(self: *const @This(), name: []const u8, route: CatalogGroupRoute, timeline: @FieldType(metadata_api.CatalogRouteFence, "statement_timeline"), budget: RoutingBudget) !metadata_api.CatalogRouteFence {
        if (!self.requires_statement_timeline or self.statement_timeline != null or timeline == null or !self.coversKeyspace()) return error.InvalidTableTransitionFence;
        const current = findTableByName(self.snapshot.value.tables, name) orelse return error.TableNotFound;
        if (current.table_id != self.table_id or current.requires_statement_timeline != self.requires_statement_timeline or current.statement_timeline != null) return error.InvalidTableTransitionFence;
        var projected = current.*;
        projected.statement_timeline = timeline;
        var fence = self.fenceForRoute(route);
        fence.statement_timeline = timeline;
        fence.topology_epoch = try topologyEpochFromSortedRangesWithBudget(projected, self.ranges, budget);
        try fence.validate();
        return fence;
    }
};

pub fn rangesCoverKeyspace(ranges: []const *const metadata_table_manager.RangeRecord) bool {
    metadata_table_manager.validateCompleteKeyspaceRanges(ranges) catch return false;
    return true;
}

fn tableRoutingSnapshotFromOwned(
    alloc: std.mem.Allocator,
    snapshot_value: OwnedRoutingSnapshot,
    table_name: []const u8,
    budget: RoutingBudget,
) !?AuthoritativeTableRoutingSnapshot {
    var snapshot = snapshot_value;
    errdefer snapshot.deinit();
    try budget.checkpoint();
    const table = findTableByName(snapshot.value.tables, table_name) orelse {
        snapshot.deinit();
        return null;
    };
    const ranges = try listTableRangesWithBudget(alloc, snapshot.value.ranges, table.table_id, budget);
    errdefer alloc.free(ranges);
    if (ranges.len == 0) {
        alloc.free(ranges);
        snapshot.deinit();
        return null;
    }
    sortRangeRefs(ranges);
    return .{
        .snapshot = snapshot,
        .requires_statement_timeline = table.requires_statement_timeline,
        .statement_timeline = table.statement_timeline,
        .table_id = table.table_id,
        .has_dag = try metadata_table_manager.tableRoutingHasDag(alloc, table.*),
        .execution = RouteExecution.fromPersistence(table.sql_persistence),
        .ranges = ranges,
        .topology_epoch = try topologyEpochFromSortedRangesWithBudget(table.*, ranges, budget),
    };
}

/// Capture the latest locally observed compact projection for positive write
/// routing. A stale capability is harmless because the mutation leader must
/// validate it while holding structural admission before proposing it.
pub fn observedTableRoutingSnapshot(alloc: std.mem.Allocator, catalog: CatalogSource, table_name: []const u8, deadline_ns: ?u64) !?AuthoritativeTableRoutingSnapshot {
    const routing = try catalog.routingSource();
    return tableRoutingSnapshotFromOwned(alloc, try routing.eventualSnapshot(deadline_ns), table_name, catalog.budget(deadline_ns));
}

pub fn tableRoutingSnapshotForWrite(alloc: std.mem.Allocator, catalog: CatalogSource, table_name: []const u8, deadline_ns: ?u64) !?AuthoritativeTableRoutingSnapshot {
    return tableRoutingSnapshotForWriteWithBudget(alloc, catalog, table_name, catalog.budget(deadline_ns));
}

pub fn tableRoutingSnapshotForWriteWithBudget(alloc: std.mem.Allocator, catalog: CatalogSource, table_name: []const u8, budget: RoutingBudget) !?AuthoritativeTableRoutingSnapshot {
    if ((catalog.vtable.table_routing_snapshot == null) != (catalog.vtable.linearizable_table_routing_snapshot == null))
        return error.CatalogRoutingUnavailable;
    if (try captureTableRouting(alloc, catalog, table_name, budget, false)) |value| {
        var observed = value;
        if (observed.coversKeyspace() and !(observed.requires_statement_timeline and observed.statement_timeline == null)) return observed;
        observed.deinit(alloc);
    }
    // An observation made before publication may outlive the baseline install.
    // Refresh it once here. Raw capture remains usable by the installer.
    var current = try captureTableRouting(alloc, catalog, table_name, budget, true) orelse return null;
    errdefer current.deinit(alloc);
    if (current.requires_statement_timeline and current.statement_timeline == null)
        return error.StorageReadTemporarilyUnavailable;
    return current;
}

pub fn authoritativeTableRoutingSnapshot(alloc: std.mem.Allocator, catalog: CatalogSource, table_name: []const u8, deadline_ns: ?u64) !?AuthoritativeTableRoutingSnapshot {
    return captureTableRouting(alloc, catalog, table_name, catalog.budget(deadline_ns), true);
}

/// A published reader may reuse physical metadata for its exact positive
/// routing generation. Never satisfy a write, current-policy check, absent
/// table, or linearizable read from this projection. The generation reference
/// pins the immutable bytes through every concurrent owner admission.
pub fn captureStatementDescriptors(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table: []const u8,
    budget: RoutingBudget,
    anchor: ?*const metadata_api.CatalogRouteFence,
) !?AuthoritativeTableRoutingSnapshot {
    try budget.checkpoint();
    const generation = if (anchor != null and anchor.?.route.execution == .replicated and
        anchor.?.statement_timeline != null and catalog.vtable.cached_routing_generation != null)
        catalog.vtable.cached_routing_generation.?(catalog.ptr)
    else
        null;
    defer if (generation) |held| held.release();
    const slot = if (generation) |held| try held.descriptorSlot(table, anchor.?.*, budget) else null;
    if (slot) |at| if (at.load(.acquire)) |point| {
        if (point.provider == catalog.ptr and point.callbacks == catalog.vtable) {
            const held = generation.?;
            held.retain();
            return tableRoutingSnapshotFromOwned(alloc, .{
                .source = .{ .ptr = held, .snapshot = unsupportedRoutingSnapshot, .free_snapshot = RoutingGeneration.releaseDescriptor },
                .value = point.snapshot,
            }, table, budget);
        }
    };

    var cut = try captureTableRouting(alloc, catalog, table, budget, false) orelse return null;
    errdefer cut.deinit(alloc);
    if (slot) |at| {
        const fence = anchor.?.*;
        if (cut.execution == .replicated and cut.table_id == fence.table_id and cut.topology_epoch == fence.topology_epoch and
            std.meta.eql(cut.statement_timeline, fence.statement_timeline) and cut.requires_statement_timeline == fence.requires_statement_timeline)
        {
            try generation.?.rememberDescriptor(at, catalog, cut.snapshot.value, budget);
        }
    }
    return cut;
}

pub fn captureTableRouting(alloc: std.mem.Allocator, catalog: CatalogSource, table_name: []const u8, budget: RoutingBudget, authoritative: bool) !?AuthoritativeTableRoutingSnapshot {
    try budget.checkpoint();
    const point = if (authoritative) catalog.vtable.linearizable_table_routing_snapshot else catalog.vtable.table_routing_snapshot;
    const single_table = catalog.vtable.table_routing_snapshot_with_budget != null or point != null;
    const snapshot: OwnedRoutingSnapshot = if (single_table) capture: {
        if (catalog.vtable.free_routing_snapshot == unsupportedFreeRoutingSnapshot) return error.CatalogRoutingUnavailable;
        break :capture .{
            .source = .{ .ptr = catalog.ptr, .snapshot = unsupportedRoutingSnapshot, .free_snapshot = catalog.vtable.free_routing_snapshot },
            .value = if (catalog.vtable.table_routing_snapshot_with_budget) |callback|
                try callback(catalog.ptr, table_name, budget, authoritative)
            else
                try point.?(catalog.ptr, table_name, budget.deadline_ns),
        };
    } else legacy: {
        const routing = try catalog.routingSource();
        break :legacy if (authoritative) try routing.linearizableSnapshot(budget.deadline_ns) else try routing.eventualSnapshot(budget.deadline_ns);
    };
    var cut = try tableRoutingSnapshotFromOwned(alloc, snapshot, table_name, budget) orelse return null;
    if (single_table and authoritative) cut.descriptor_origin = catalog.vtable;
    return cut;
}

/// Owns one catalog snapshot and its sorted table-range projection for the
/// lifetime of transaction routing. This keeps every key in a table pinned to
/// the same topology without taking a catalog snapshot for each operation.
pub const TransactionRoutingSnapshot = struct {
    catalog: CatalogSource,
    snapshot: metadata_api.AdminSnapshot,
    ranges: []const *const metadata_table_manager.RangeRecord,
    topology_epoch: u64,

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        metadata_admin.freeRangeRefs(alloc, self.ranges);
        self.catalog.freeAdminSnapshot(&self.snapshot);
        self.* = undefined;
    }

    pub fn resolveGroupForKey(self: *const @This(), key: []const u8) ?u64 {
        return resolveGroupForKeyFromRanges(self.ranges, key);
    }
};

/// Captures and validates the table topology once for a transaction routing
/// pass. The returned range pointers remain valid until `deinit`.
pub fn transactionRoutingSnapshot(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
) !?TransactionRoutingSnapshot {
    return transactionRoutingSnapshotWithBudget(alloc, catalog, table_name, catalog.budget(null));
}

pub fn transactionRoutingSnapshotWithBudget(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    budget: RoutingBudget,
) !?TransactionRoutingSnapshot {
    var snapshot = try catalog.transactionSnapshot(budget);
    var transferred = false;
    defer if (!transferred) catalog.freeAdminSnapshot(&snapshot);
    const table = tables_api.findTableByName(&snapshot, table_name) orelse return null;
    try validateTransactionTopologyStableSnapshot(&snapshot, table.*);

    const ranges = try listTableRangesWithBudget(alloc, snapshot.ranges, table.table_id, budget);
    defer if (!transferred) metadata_admin.freeRangeRefs(alloc, ranges);
    if (ranges.len == 0) return null;
    sortRangeRefs(ranges);
    const epoch = try topologyEpochFromSortedRangesWithBudget(table.*, ranges, budget);

    transferred = true;
    return .{
        .catalog = catalog,
        .snapshot = snapshot,
        .ranges = ranges,
        .topology_epoch = epoch,
    };
}

pub fn sortedTransactionTopologyEpoch(table: metadata_table_manager.TableRecord, ranges: []const *const metadata_table_manager.RangeRecord) u64 {
    sortRangeRefs(ranges);
    return topologyEpochFromSortedRanges(table, ranges);
}

/// Whether a table with this name currently exists in the catalog. Used by
/// cross-table graph hydration to fail closed (skip) rather than error when a
/// node references a dropped table.
pub fn tableExists(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
) !bool {
    return try tableExistsUntil(alloc, catalog, table_name, null);
}

pub fn tableExistsUntil(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    deadline_ns: ?u64,
) !bool {
    return tableExistsWithBudget(alloc, catalog, table_name, catalog.budget(deadline_ns));
}

pub fn tableExistsWithBudget(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    budget: RoutingBudget,
) !bool {
    var result = try resolveCatalogRoute(alloc, catalog, table_name, .table, budget);
    defer result.deinit(alloc);
    try budget.checkpoint();
    return switch (result) {
        .found => true,
        .not_found => false,
        .timed_out => error.CatalogRoutingSnapshotTimeout,
    };
}

pub fn topologyEpoch(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
) !u64 {
    return try topologyEpochUntil(alloc, catalog, table_name, null);
}

pub fn topologyEpochUntil(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    deadline_ns: ?u64,
) !u64 {
    return topologyEpochWithBudget(alloc, catalog, table_name, catalog.budget(deadline_ns));
}

pub fn topologyEpochWithBudget(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    budget: RoutingBudget,
) !u64 {
    var result = try resolveCatalogRoute(alloc, catalog, table_name, .all_ranges, budget);
    defer result.deinit(alloc);
    try budget.checkpoint();
    return switch (result) {
        .found => |plan| plan.topology_epoch,
        .not_found => 0,
        .timed_out => error.CatalogRoutingSnapshotTimeout,
    };
}

fn topologyEpochForValidationUntil(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    deadline_ns: ?u64,
) !u64 {
    var result = try resolveCatalogRouteForValidation(alloc, catalog, table_name, .all_ranges, catalog.budget(deadline_ns));
    defer result.deinit(alloc);
    return switch (result) {
        .found => |plan| plan.topology_epoch,
        .not_found => 0,
        .timed_out => error.CatalogRoutingSnapshotTimeout,
    };
}

fn topologyEpochFromSnapshot(
    alloc: std.mem.Allocator,
    snapshot: *const metadata_api.AdminSnapshot,
    table: metadata_table_manager.TableRecord,
) !u64 {
    const ranges = try metadata_admin.listTableRanges(alloc, snapshot, table.table_id);
    defer metadata_admin.freeRangeRefs(alloc, ranges);

    sortRangeRefs(ranges);
    return topologyEpochFromSortedRanges(table, ranges);
}

fn topologyEpochFromSortedRanges(
    table: metadata_table_manager.TableRecord,
    ranges: []const *const metadata_table_manager.RangeRecord,
) u64 {
    return topologyEpochFromSortedRangesWithBudget(table, ranges, .{}) catch unreachable;
}

fn topologyEpochFromSortedRangesWithBudget(
    table: metadata_table_manager.TableRecord,
    ranges: []const *const metadata_table_manager.RangeRecord,
    budget: RoutingBudget,
) !u64 {
    try budget.checkpoint();
    var epoch = try metadata_table_manager.TopologyEpoch.init(table, ranges.len);
    for (ranges, 0..) |range, index| {
        try budget.checkpointIndex(index);
        epoch.add(range);
    }
    try budget.checkpoint();
    return epoch.finish();
}

pub fn transactionTopologyEpoch(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
) !u64 {
    var snapshot = try catalog.transactionSnapshot(catalog.budget(null));
    defer catalog.freeAdminSnapshot(&snapshot);
    const table = tables_api.findTableByName(&snapshot, table_name) orelse return 0;
    try validateTransactionTopologyStableSnapshot(&snapshot, table.*);
    return try topologyEpochFromSnapshot(alloc, &snapshot, table.*);
}

pub fn validateTransactionTopologyEpoch(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    expected_epoch: u64,
) !void {
    return validateTransactionEpoch(alloc, catalog, table_name, expected_epoch, false);
}

/// Bind the first-pass decision to its catalog and ranges using the existing
/// wire fence. Older owners reject this token when comparing their range epoch.
/// Zero is reserved exclusively for decision recovery.
pub fn transactionDecisionEpoch(snapshot: *const metadata_api.AdminSnapshot, topology_epoch: u64) u64 {
    return decisionEpochForAuthority(snapshot.status.metadata_group_id, snapshot.status.metadata_incarnation, topology_epoch);
}

pub fn decisionEpochForAuthority(metadata_group: u64, incarnation: ?metadata_api.MetadataClusterIncarnation, topology_epoch: u64) u64 {
    var hash = std.hash.Wyhash.init(topology_epoch);
    hash.update("antfly/txn-decision/v1");
    var group: [8]u8 = undefined;
    std.mem.writeInt(u64, &group, metadata_group, .little);
    hash.update(&group);
    if (incarnation) |id| hash.update(&id);
    return @max(1, hash.final());
}

pub fn decisionCatalog(catalog: CatalogSource) CatalogSource {
    if (catalog.vtable == &RoutingSession.vtable) return decisionCatalog(RoutingSession.cast(catalog.ptr).base);
    return catalog;
}

pub fn generationGroupRoute(generation: *RoutingGeneration, table_name: []const u8, group_id: u64, budget: RoutingBudget) !metadata_api.CatalogRouteFence {
    const session = &generation.indexed;
    const view = try session.tableRoutingView(table_name, budget);
    const fence = try session.fenceForGroup(view.table_id, group_id, budget);
    try fence.requireStatementReady();
    try budget.checkpoint();
    return fence;
}

pub fn generationDecisionRoute(generation: *RoutingGeneration, table_name: []const u8, group_id: u64, budget: RoutingBudget) !metadata_api.CatalogRouteFence {
    var fence = try generationGroupRoute(generation, table_name, group_id, budget);
    fence.protocol = metadata_api.CatalogRouteFence.decision_protocol;
    return fence;
}

// Route selection happens outside proposal admission. The transaction has
// already bound the table topology to a metadata incarnation. A matching
// active generation can supply a destination, never authority or absence.
// The receiving leader must still call validateRaftDecision under its
// structural gates, including when this node is the leader.
fn cachedDecisionCandidate(catalog: CatalogSource, table: []const u8, epoch: u64, group: u64, budget: RoutingBudget) !?metadata_api.CatalogRouteFence {
    if (catalog.vtable.decision_admission == null) return null;
    const peek = catalog.vtable.cached_routing_generation orelse return null;
    const generation = peek(catalog.ptr) orelse return null;
    defer generation.release();
    const route = generationDecisionRoute(generation, table, group, budget) catch |err| switch (err) {
        error.TableNotFound, error.TopologyChanged, error.StorageReadTemporarilyUnavailable => return null,
        else => return err,
    };
    // Native-local dispatch goes directly to the owner without this gate.
    if (route.route.execution != .replicated or route.statement_timeline == null or
        route.metadata_incarnation == null or route.catalog_revision == 0 or
        epoch != decisionEpochForAuthority(route.metadata_group_id, route.metadata_incarnation, route.topology_epoch)) return null;
    try budget.checkpoint();
    return route;
}

pub fn raftDecisionRoute(alloc: std.mem.Allocator, source: CatalogSource, table_name: []const u8, epoch: u64, group: u64, budget: RoutingBudget) !metadata_api.CatalogRouteFence {
    const catalog = decisionCatalog(source);
    if (catalog.vtable.acquire_routing_generation) |acquire| {
        try budget.checkpoint();
        if (try cachedDecisionCandidate(catalog, table_name, epoch, group, budget)) |candidate| return candidate;
        const generation = try acquire(catalog.ptr, budget, true);
        defer generation.release();
        const fence = try generationDecisionRoute(generation, table_name, group, budget);
        if (epoch != fence.topology_epoch and epoch != decisionEpochForAuthority(fence.metadata_group_id, fence.metadata_incarnation, fence.topology_epoch)) return error.TopologyChanged;
        return fence;
    }
    // Private immutable catalogs may supply only a bounded snapshot. This
    // selection runs before Raft dispatch and holds no proposal admission.
    var fence = (try checkedTransactionRoute(alloc, catalog, table_name, epoch, true, group)) orelse return error.TopologyChanged;
    fence.protocol = metadata_api.CatalogRouteFence.decision_protocol;
    return fence;
}

pub fn validateRaftDecision(source: CatalogSource, table_name: []const u8, fence: metadata_api.CatalogRouteFence, budget: RoutingBudget) !void {
    _ = try admitRaftDecision(source, table_name, fence, budget);
}

// Only the authoritative check establishes a lower bound on the catalog
// projection. Placement alone does not include the current index definition.
pub fn admitRaftDecision(source: CatalogSource, table_name: []const u8, fence: metadata_api.CatalogRouteFence, budget: RoutingBudget) !u64 {
    const catalog = decisionCatalog(source);
    try fence.requireStatementReady();
    const capture = catalog.vtable.decision_admission orelse return error.CatalogRouteFenceUnsupported;
    try budget.checkpoint();
    const revision: ?u64 = verified: {
        const peek = catalog.vtable.cached_routing_generation orelse break :verified null;
        const generation = peek(catalog.ptr) orelse break :verified null;
        defer generation.release();
        const route = generationDecisionRoute(generation, table_name, fence.route.group_id, budget) catch |err| switch (err) {
            // A pending projection cannot validate an active fence. Send
            // the complete route to the authority without a revision hint.
            error.TableNotFound, error.TopologyChanged, error.StorageReadTemporarilyUnavailable => break :verified null,
            else => return err,
        };
        if (route.catalog_revision != 0 and route.metadata_incarnation != null and route.metadata_group_id == fence.metadata_group_id and std.meta.eql(route.metadata_incarnation, fence.metadata_incarnation) and
            route.table_id == fence.table_id and route.topology_epoch == fence.topology_epoch and route.requires_statement_timeline == fence.requires_statement_timeline and std.meta.eql(route.statement_timeline, fence.statement_timeline) and std.meta.eql(route.route, fence.route)) break :verified route.catalog_revision;
        break :verified null;
    };
    const check = try capture(catalog.ptr, .{ .table_id = fence.table_id, .table_name = table_name, .route_check = .{
        .verified_revision = revision,
        .statement_timeline = fence.statement_timeline,
        .topology_epoch = fence.topology_epoch,
        .route = fence.route,
    } }, budget);
    if (!check.stable or check.metadata_group_id != fence.metadata_group_id or !std.meta.eql(check.metadata_incarnation, fence.metadata_incarnation)) return error.TopologyChanged;
    if (!check.route_checked and revision != check.catalog_revision) return error.CatalogRouteFenceUnsupported;
    try budget.checkpoint();
    return check.catalog_revision;
}

pub const DecisionProjection = struct {
    // Raft already holds the proposal gate. A mounted voter checks the
    // candidate against its authoritative point immediately before use.
    admitted_revision: u64 = 0,
    refresh: bool = false,
    /// Empty on entry. A successful same-attempt capture can transfer its
    /// owned table map for selecting participant routes. This conveys no
    /// leadership, transaction or publication authority.
    peer_routes: ?*?AuthoritativeTableRoutingSnapshot = null,
};

/// Bind placement and physical indexes to the same point. Compact catalog
/// snapshots omit the physical definition. Never consult them on a miss.
pub fn decisionProjection(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table: []const u8,
    fence: *metadata_api.CatalogRouteFence,
    options: DecisionProjection,
    budget: RoutingBudget,
) !TableGroupDescriptorProjection {
    const bounded = catalog.vtable.table_routing_snapshot_with_budget != null;
    for ([_]bool{ false, true }) |authoritative| {
        try budget.checkpoint();
        if (!authoritative and (options.refresh or (!bounded and catalog.vtable.table_routing_snapshot == null))) continue;
        if (authoritative and !bounded and catalog.vtable.linearizable_table_routing_snapshot == null)
            return error.CatalogRoutingUnavailable;
        var point = (try captureTableRouting(alloc, catalog, table, budget, authoritative)) orelse {
            if (!authoritative) continue;
            return error.TopologyChanged;
        };
        var transferred = false;
        defer if (!transferred) point.deinit(alloc);
        const cut = point.snapshot.value;
        var candidate = fence.*;
        if (!try bindDecisionProjection(&candidate, options.admitted_revision, metadata_api.CatalogRoutingChangeToken.fromSnapshot(cut))) {
            if (!authoritative) continue;
            return error.StorageReadTemporarilyUnavailable;
        }
        try point.validateGroupFence(candidate, budget);
        var projection = (try descriptorProjectionFromRoutingSnapshot(alloc, cut, table, candidate.route.group_id)) orelse return error.TopologyChanged;
        errdefer projection.deinit(alloc);
        try budget.checkpoint();
        // Selection can share the linearizable point of this admission.
        // An eventual projection at a *later* revision may supply the
        // descriptor, but the earlier route proof does not cover its peers.
        // A mounted attempt with no admission revision must also recapture.
        const confirmed = authoritative or (options.admitted_revision != 0 and
            candidate.catalog_revision == options.admitted_revision);
        if (options.peer_routes) |out| {
            std.debug.assert(out.* == null);
            if (confirmed and candidate.metadata_incarnation != null and point.coversKeyspace()) {
                out.* = point;
                transferred = true;
            }
        }
        fence.* = candidate;
        return projection;
    }
    unreachable;
}

// Never pair current index bytes with a cached route's earlier revision.
// Returning false requests a complete point projection from the authority.
fn bindDecisionProjection(fence: *metadata_api.CatalogRouteFence, admitted_revision: u64, observation: ?metadata_api.CatalogRoutingChangeToken) !bool {
    const observed = observation orelse return false;
    if (!observed.authorityEql(.{ .metadata_group_id = fence.metadata_group_id, .metadata_incarnation = fence.metadata_incarnation })) return error.TopologyChanged;
    if (observed.revision == 0 or observed.revision < @max(admitted_revision, fence.catalog_revision)) return false;
    fence.catalog_revision = observed.revision;
    return true;
}

/// Only a catalog check before dispatch can certify that a fresh BEGIN
/// created no state. A stale snapshot or a route still waiting for its
/// statement baseline lets the coordinator try another voter in budget.
/// A later phase or a failed delivery cannot supply that evidence.
pub fn catalogAdmissionFailure(is_begin: bool, err: anyerror) anyerror {
    if (!is_begin) return err;
    return switch (err) {
        error.TopologyChanged,
        error.CatalogRoutingSnapshotTimeout,
        error.StorageReadTemporarilyUnavailable,
        => error.GroupLeaderUnavailable,
        else => err,
    };
}

/// The data owner samples the prefix before checking the catalog again.
/// This is still pre-dispatch. Once proposal starts the same errors cannot
/// certify that a fresh transaction left no state.
pub fn validateRaftBegin(source: CatalogSource, table_name: []const u8, fence: metadata_api.CatalogRouteFence, epoch: u64, budget: RoutingBudget) !void {
    budget.checkpoint() catch |err| return catalogAdmissionFailure(true, err);
    if (epoch != fence.topology_epoch) return error.GroupLeaderUnavailable;
    validateRaftDecision(source, table_name, fence, budget) catch |err| return catalogAdmissionFailure(true, err);
}

pub fn localDecisionRoute(alloc: std.mem.Allocator, source: CatalogSource, table_name: []const u8, epoch: u64, group: u64, cancellation: @import("antfly_cancellation").CancellationToken) !metadata_api.CatalogRouteFence {
    const catalog = decisionCatalog(source);
    var budget = catalog.budget(null);
    budget.deadline_ns = budget.nowNs() +| @as(u64, metadata_api.catalog_route_default_deadline_ms) * std.time.ns_per_ms;
    budget.cancellation = cancellation;
    const fence = raftDecisionRoute(alloc, catalog, table_name, epoch, group, budget) catch |err| switch (err) {
        error.TableNotFound, error.TopologyChanged => return error.DecisionNotProposed,
        else => return err,
    };
    if (catalog.vtable.acquire_routing_generation != null) validateRaftDecision(catalog, table_name, fence, budget) catch |err| switch (err) {
        error.TableNotFound, error.TopologyChanged => return error.DecisionNotProposed,
        else => return err,
    };
    return fence;
}

pub fn validateTransactionEpoch(alloc: std.mem.Allocator, catalog: CatalogSource, table_name: []const u8, expected_epoch: u64, decision: bool) !void {
    _ = try checkedTransactionRoute(alloc, catalog, table_name, expected_epoch, decision, null);
}

/// Select the final Raft owner's route from the very snapshot that passed
/// decision admission. The leader rechecks this fence under its proposal gate.
pub fn checkedTransactionRoute(alloc: std.mem.Allocator, catalog: CatalogSource, table_name: []const u8, expected_epoch: u64, decision: bool, group: ?u64) !?metadata_api.CatalogRouteFence {
    var snapshot = try catalog.transactionSnapshot(catalog.budget(null));
    defer catalog.freeAdminSnapshot(&snapshot);
    const table = tables_api.findTableByName(&snapshot, table_name) orelse return error.TableNotFound;
    try validateTransactionTopologyStableSnapshot(&snapshot, table.*);
    if (expected_epoch == 0) return null;
    const topology_epoch = try topologyEpochFromSnapshot(alloc, &snapshot, table.*);
    if (expected_epoch != topology_epoch and (!decision or expected_epoch != transactionDecisionEpoch(&snapshot, topology_epoch))) return error.TopologyChanged;
    const group_id = group orelse return null;
    const range = findRangeForTableGroup(snapshot.ranges, table.table_id, group_id) orelse return error.TopologyChanged;
    const range_id = metadata_table_manager.rangeDocIdentityRangeId(range);
    return .{
        .metadata_group_id = snapshot.status.metadata_group_id,
        .requires_statement_timeline = table.requires_statement_timeline,
        .statement_timeline = table.statement_timeline,
        .metadata_incarnation = snapshot.status.metadata_incarnation,
        .catalog_revision = 0,
        .table_id = table.table_id,
        .topology_epoch = topology_epoch,
        .route = .{ .group_id = group_id, .range_id = range_id, .identity_namespace = .{ .table_id = table.table_id, .shard_id = metadata_table_manager.rangeDocIdentityShardId(range), .range_id = range_id } },
    };
}

pub fn validateTopologyEpoch(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    expected_epoch: u64,
) !void {
    return try validateTopologyEpochUntil(alloc, catalog, table_name, expected_epoch, null);
}

pub fn validateTopologyEpochUntil(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    expected_epoch: u64,
    deadline_ns: ?u64,
) !void {
    if (expected_epoch == 0) return;
    const actual_epoch = try topologyEpochForValidationUntil(alloc, catalog, table_name, deadline_ns);
    if (actual_epoch != expected_epoch) return error.TopologyChanged;
}

/// Validate an internally captured topology epoch, including the zero epoch
/// used while a table is absent. Public graph requests use zero to mean
/// "unstamped", so `validateTopologyEpoch` intentionally skips it; read
/// admission needs an exact comparison to notice a table created after an
/// absent-table snapshot was routed.
pub fn validatePinnedTopologyEpoch(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    expected_epoch: u64,
) !void {
    return try validatePinnedTopologyEpochUntil(alloc, catalog, table_name, expected_epoch, null);
}

/// A timeline installation can reach the statement's pinned catalog
/// before a positive cache entry expires. Validate the captured fence,
/// including the whole table epoch, with the original request budget.
pub fn validatePinnedSpanUntil(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    span: RoutedSpanSnapshot,
    deadline_ns: ?u64,
) !void {
    if (span.requires_statement_timeline and span.statement_timeline == null) return error.StorageReadTemporarilyUnavailable;
    if (span.statement_timeline != null and span.routes.len != 0)
        return validateCatalogRouteFenceUntil(alloc, catalog, table_name, span.fenceAt(0), deadline_ns);
    return validatePinnedTopologyEpochUntil(alloc, catalog, table_name, span.topology_epoch, deadline_ns);
}

pub fn validatePinnedTopologyEpochUntil(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    expected_epoch: u64,
    deadline_ns: ?u64,
) !void {
    const actual_epoch = try topologyEpochForValidationUntil(alloc, catalog, table_name, deadline_ns);
    if (actual_epoch != expected_epoch) return error.TopologyChanged;
}

/// Capture the current table topology epoch only if `group_id` is one of its
/// published ranges. Internal group-local reads use this before a Raft wait so
/// an obsolete group fails fast instead of waiting on a replica that has
/// already left the table.
pub fn groupTopologyEpoch(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    group_id: u64,
) !u64 {
    return try groupTopologyEpochUntil(alloc, catalog, table_name, group_id, null);
}

pub fn groupTopologyEpochUntil(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    group_id: u64,
    deadline_ns: ?u64,
) !u64 {
    return groupTopologyEpochWithBudget(alloc, catalog, table_name, group_id, catalog.budget(deadline_ns));
}

pub fn groupTopologyEpochWithBudget(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    group_id: u64,
    budget: RoutingBudget,
) !u64 {
    var result = try resolveCatalogRoute(alloc, catalog, table_name, .{ .group = group_id }, budget);
    defer result.deinit(alloc);
    try budget.checkpoint();
    return (try result.requireGroup(group_id)).topology_epoch;
}

pub fn validatePinnedGroupTopology(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    group_id: u64,
    expected_epoch: u64,
) !void {
    return try validatePinnedGroupTopologyUntil(alloc, catalog, table_name, group_id, expected_epoch, null);
}

pub fn validatePinnedGroupTopologyUntil(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    group_id: u64,
    expected_epoch: u64,
    deadline_ns: ?u64,
) !void {
    return validatePinnedGroupTopologyWithBudget(alloc, catalog, table_name, group_id, expected_epoch, catalog.budget(deadline_ns));
}

pub fn validatePinnedGroupTopologyWithBudget(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    group_id: u64,
    expected_epoch: u64,
    budget: RoutingBudget,
) !void {
    var result = try resolveCatalogRouteForValidation(alloc, catalog, table_name, .{ .group = group_id }, budget);
    defer result.deinit(alloc);
    try budget.checkpoint();
    if ((try result.requireGroup(group_id)).topology_epoch != expected_epoch) return error.TopologyChanged;
}

/// Ordinary transitions exclude transactions throughout their lifetime. Online
/// merges retain committed effects while copying and close admission only at
/// freeze. Their native fence drains prepared participants before the final
/// tail/cutover, including callers with a stale pre-freeze catalog snapshot.
pub fn validateTransactionTopologyStable(
    catalog: CatalogSource,
    table_name: []const u8,
) !void {
    var snapshot = try catalog.transactionSnapshot(catalog.budget(null));
    defer catalog.freeAdminSnapshot(&snapshot);
    const table = tables_api.findTableByName(&snapshot, table_name) orelse return error.TableNotFound;
    return validateTransactionTopologyStableSnapshot(&snapshot, table.*);
}

pub fn validateTransactionTopologyStableSnapshot(
    snapshot: *const metadata_api.AdminSnapshot,
    table: metadata_table_manager.TableRecord,
) !void {
    try requireServingTable(&table);
    for (snapshot.split_transitions) |transition| {
        if (!blocksTransactionRouting(transition)) continue;
        if (transition.table_contract.table_id == table.table_id or
            std.mem.eql(u8, transition.table_contract.table_name, table.name))
        {
            return error.TopologyChanged;
        }
        if (transition.table_contract.table_id == 0 and
            (rangeGroupBelongsToTable(snapshot.ranges, table.table_id, transition.source_group_id) or
                rangeGroupBelongsToTable(snapshot.ranges, table.table_id, transition.destination_group_id)))
        {
            return error.TopologyChanged;
        }
    }
    for (snapshot.merge_transitions) |transition| {
        if (!blocksTransactionRouting(transition)) continue;
        if (transition.table_contract.table_id == table.table_id or
            std.mem.eql(u8, transition.table_contract.table_name, table.name))
        {
            return error.TopologyChanged;
        }
        if (transition.table_contract.table_id == 0 and
            (rangeGroupBelongsToTable(snapshot.ranges, table.table_id, transition.donor_group_id) or
                rangeGroupBelongsToTable(snapshot.ranges, table.table_id, transition.receiver_group_id)))
        {
            return error.TopologyChanged;
        }
    }
}

pub fn onlineMergeAllowsTransactions(transition: metadata_transition_state.MergeTransitionRecord) bool {
    const online = transition.online orelse return false;
    switch (online.phase) {
        // Entering release atomically publishes the receiver range and removes
        // the donor range. New transactions can use the published epoch while
        // the donor finishes cleanup.
        .admit, .publish, .snapshot, .tail, .release => {},
        else => return false,
    }
    // The exception belongs to an authenticated admitted merge attempt, not
    // merely an online-looking phase on an ordinary or mismatched record.
    online.validateRecord(transition) catch return false;
    return online.scope.authority == .raft and online.scope.fence.role == .merge_source;
}

pub fn blocksTransactionRouting(transition: anytype) bool {
    if (!transitionPhaseActive(transition.phase)) return false;
    if (@TypeOf(transition) == metadata_transition_state.MergeTransitionRecord) return !onlineMergeAllowsTransactions(transition);
    return true;
}

fn transitionPhaseActive(phase: metadata_transition_state.TransitionPhase) bool {
    return phase != .finalized and phase != .rolled_back;
}

fn rangeGroupBelongsToTable(ranges: []const metadata_table_manager.RangeRecord, table_id: u64, group_id: u64) bool {
    for (ranges) |range| if (range.table_id == table_id and range.group_id == group_id) return true;
    return false;
}

/// Foreign adapters retain a selected-owner compatibility check. First-party
/// sources implement the compact capability and never request admin snapshots.
pub fn validateOwnerReadiness(_: std.mem.Allocator, catalog: CatalogSource, request: metadata_api.OwnerReadinessRequest, budget: RoutingBudget) !void {
    try budget.checkpoint();
    if (catalog.vtable.owner_readiness) |capture| {
        switch ((try capture(catalog.ptr, request, budget)).status) {
            .ready => {},
            .topology_changed => return error.TopologyChanged,
            .identity_unavailable => return error.DocIdentityNamespaceMismatch,
        }
    } else {
        var snapshot = try catalog.adminSnapshot();
        defer catalog.freeAdminSnapshot(&snapshot);
        for (request.owners) |owner| {
            try budget.checkpoint();
            const range = findRangeForTableGroup(snapshot.ranges, request.table_id, owner.group_id) orelse return error.TopologyChanged;
            if (metadata_table_manager.rangeDocIdentityShardId(range) != owner.shard_id or metadata_table_manager.rangeDocIdentityRangeId(range) != owner.range_id) return error.TopologyChanged;
            if (findMergedGroupStatus(snapshot.merged_group_statuses, owner.group_id)) |status| {
                if (!ownerIdentityReady(status, range)) return error.DocIdentityNamespaceMismatch;
            }
        }
    }
    try budget.checkpoint();
}

pub fn validateDocIdentityReadyForTable(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
) !void {
    return validateDocIdentityReadyForTableMode(alloc, catalog, table_name, false);
}

pub fn validateDocIdentityReadyForTableStrict(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
) !void {
    return validateDocIdentityReadyForTableMode(alloc, catalog, table_name, true);
}

pub fn validateResolvedDocFilterContextForGroups(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    group_ids: []const u64,
    namespace_table_id: u64,
    namespace_shard_id: u64,
    namespace_range_id: u64,
) !void {
    _ = alloc;
    return validateResolvedDocFilterContextForGroupsWithBudget(catalog, table_name, group_ids, namespace_table_id, namespace_shard_id, namespace_range_id, catalog.budget(null));
}

pub fn validateResolvedDocFilterContextForGroupsWithBudget(
    catalog: CatalogSource,
    table_name: []const u8,
    group_ids: []const u64,
    namespace_table_id: u64,
    namespace_shard_id: u64,
    namespace_range_id: u64,
    budget: RoutingBudget,
) !void {
    if (group_ids.len == 0) return;
    try budget.checkpoint();
    var snapshot = try catalog.adminSnapshotWithBudget(budget);
    defer catalog.freeAdminSnapshot(&snapshot);
    const table = tables_api.findTableByName(&snapshot, table_name) orelse return error.TableNotFound;
    for (group_ids, 0..) |group_id, index| {
        try budget.checkpointIndex(index);
        const range = findRangeForTableGroup(snapshot.ranges, table.table_id, group_id) orelse return error.DocIdentityNamespaceMismatch;
        const status = findMergedGroupStatus(snapshot.merged_group_statuses, group_id) orelse return error.DocIdentityNamespaceMismatch;
        if (status.doc_identity_reassignment_active) return error.DocIdentityNamespaceMismatch;
        if (status.doc_identity_namespace_conflict) return error.DocIdentityNamespaceMismatch;
        if (status.doc_identity.rebuild_required) return error.DocIdentityNamespaceMismatch;
        if (!runtimeDocIdentityCanAcceptNamespace(status.doc_identity, range, namespace_table_id, namespace_shard_id, namespace_range_id)) {
            return error.DocIdentityNamespaceMismatch;
        }
    }
}

fn validateDocIdentityReadyForTableMode(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    require_runtime_status: bool,
) !void {
    return validateIdentityWithBudget(alloc, catalog, table_name, require_runtime_status, catalog.budget(null));
}

pub fn validateIdentityWithBudget(alloc: std.mem.Allocator, catalog: CatalogSource, table_name: []const u8, require_runtime_status: bool, budget: RoutingBudget) !void {
    try budget.checkpoint();
    const base = decisionCatalog(catalog);
    if (base.vtable.validate_identity_snapshot) |validate| {
        try validate(base.ptr, alloc, table_name, require_runtime_status, budget);
        return budget.checkpoint();
    }
    var snapshot = try catalog.adminSnapshotWithBudget(budget);
    defer catalog.freeAdminSnapshot(&snapshot);
    try validateIdentitySnapshot(alloc, snapshot, table_name, require_runtime_status);
    try budget.checkpoint();
}

pub fn validateIdentitySnapshot(alloc: std.mem.Allocator, snapshot: metadata_api.AdminSnapshot, table_name: []const u8, require_runtime_status: bool) !void {
    const table = tables_api.findTableByName(&snapshot, table_name) orelse return;
    const ranges = try metadata_admin.listTableRanges(alloc, &snapshot, table.table_id);
    defer metadata_admin.freeRangeRefs(alloc, ranges);
    for (ranges) |range| {
        const status = findMergedGroupStatus(snapshot.merged_group_statuses, range.group_id) orelse {
            if (require_runtime_status) return error.DocIdentityNamespaceMismatch;
            continue;
        };
        if (status.doc_identity_reassignment_active) return error.DocIdentityNamespaceMismatch;
        if (status.doc_identity_namespace_conflict) return error.DocIdentityNamespaceMismatch;
        if (status.doc_identity.rebuild_required) return error.DocIdentityNamespaceMismatch;
        if (!runtimeDocIdentityMatchesRange(status.doc_identity, range.*)) return error.DocIdentityNamespaceMismatch;
    }
}

pub fn resolveGroupForKeyPinned(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    key: []const u8,
    expected_epoch: u64,
) !?u64 {
    return try resolveGroupForKeyPinnedUntil(alloc, catalog, table_name, key, expected_epoch, null);
}

pub fn resolveGroupForKeyPinnedUntil(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    key: []const u8,
    expected_epoch: u64,
    deadline_ns: ?u64,
) !?u64 {
    return resolveGroupForKeyPinnedWithBudget(alloc, catalog, table_name, key, expected_epoch, catalog.budget(deadline_ns));
}

pub fn resolveGroupForKeyPinnedWithBudget(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    key: []const u8,
    expected_epoch: u64,
    budget: RoutingBudget,
) !?u64 {
    var result = try resolveCatalogRoute(alloc, catalog, table_name, .{ .key = key }, budget);
    defer result.deinit(alloc);
    try budget.checkpoint();
    return switch (result) {
        .found => |plan| blk: {
            if (plan.groups.len != 1 or (expected_epoch != 0 and plan.topology_epoch != expected_epoch)) return error.TopologyChanged;
            break :blk plan.groups[0].group_id;
        },
        .not_found => null,
        .timed_out => error.CatalogRoutingSnapshotTimeout,
    };
}

pub fn findTableByName(
    tables: []const metadata_table_manager.TableRecord,
    table_name: []const u8,
) ?*const metadata_table_manager.TableRecord {
    for (tables) |*table| {
        if (std.mem.eql(u8, table.name, table_name)) return table;
    }
    return null;
}

fn findTableByNameWithBudget(
    tables: []const metadata_table_manager.TableRecord,
    table_name: []const u8,
    budget: RoutingBudget,
) !?*const metadata_table_manager.TableRecord {
    try budget.checkpoint();
    for (tables, 0..) |*table, index| {
        try budget.checkpointIndex(index);
        if (std.mem.eql(u8, table.name, table_name)) {
            try budget.checkpoint();
            return table;
        }
    }
    try budget.checkpoint();
    return null;
}

fn findTableById(
    tables: []const metadata_table_manager.TableRecord,
    table_id: u64,
) ?*const metadata_table_manager.TableRecord {
    for (tables) |*table| {
        if (table.table_id == table_id) return table;
    }
    return null;
}

fn listTableRanges(
    alloc: std.mem.Allocator,
    catalog_ranges: []const metadata_table_manager.RangeRecord,
    table_id: u64,
) ![]const *const metadata_table_manager.RangeRecord {
    return try listTableRangesWithBudget(alloc, catalog_ranges, table_id, .{});
}

fn listTableRangesWithBudget(
    alloc: std.mem.Allocator,
    catalog_ranges: []const metadata_table_manager.RangeRecord,
    table_id: u64,
    budget: RoutingBudget,
) ![]const *const metadata_table_manager.RangeRecord {
    try budget.checkpoint();
    var count: usize = 0;
    for (catalog_ranges, 0..) |range, range_index| {
        try budget.checkpointIndex(range_index);
        if (range.table_id == table_id) count += 1;
    }
    try budget.checkpoint();
    const ranges = try alloc.alloc(*const metadata_table_manager.RangeRecord, count);
    errdefer alloc.free(ranges);
    var index: usize = 0;
    for (catalog_ranges, 0..) |*range, range_index| {
        try budget.checkpointIndex(range_index);
        if (range.table_id != table_id) continue;
        ranges[index] = range;
        index += 1;
    }
    try budget.checkpoint();
    return ranges;
}

pub const TableGroupDescriptorProjection = struct {
    catalog_observation: ?metadata_api.CatalogRoutingChangeToken = null,
    table_id: u64,
    doc_identity_shard_id: u64,
    doc_identity_range_id: u64,
    schema_json: []u8,
    indexes_json: []u8,
    table_storage: ?@import("antfly_local_sources").common_table_storage.Settings,
    sql_persistence: ?@import("antfly_local_sources").common_topology_records.RelationPersistence.Descriptor = null,
    initial_range: ?@import("antfly_local_sources").storage_byte_range.ByteRange = null,
    restore: ?@import("../storage/restore_identity.zig").Identity = null,

    pub fn deinit(self: *TableGroupDescriptorProjection, alloc: std.mem.Allocator) void {
        alloc.free(self.schema_json);
        alloc.free(self.indexes_json);
        @import("../storage/kernel_owner_descriptor.zig").freeInitialRange(alloc, self.initial_range);
        if (self.restore) |*identity| identity.deinit(alloc);
        self.* = undefined;
    }
};

/// Resolve the catalog-owned physical contract for one table group from the
/// atomically paired table/range projection. Storage owner lifecycle must not
/// depend on the much larger administrative status snapshot, whose unrelated
/// runtime projections may legitimately be busy during foreground writes.
pub fn tableGroupDescriptorProjection(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    group_id: u64,
    deadline_ns: ?u64,
) !?TableGroupDescriptorProjection {
    return tableGroupDescriptorProjectionControlled(alloc, catalog, table_name, group_id, catalog.budget(deadline_ns));
}

/// Capture the applied point projection without a quorum barrier or an admin
/// scan. Storage owner admission can already hold a structural read lease.
pub fn appliedTableGroupDescriptor(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    group_id: u64,
    budget: RoutingBudget,
) !?TableGroupDescriptorProjection {
    return appliedTableGroupDescriptorAtLeast(alloc, catalog, table_name, group_id, budget, null);
}

/// A remote source can skip a lagging voter on a stale retry. Local and
/// legacy captures still go through the owner's final admission check.
pub fn appliedTableGroupDescriptorAtLeast(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    group_id: u64,
    budget: RoutingBudget,
    minimum: ?metadata_api.CatalogRoutingChangeToken,
) !?TableGroupDescriptorProjection {
    return pointGroupDescriptor(alloc, catalog, table_name, group_id, budget, false, minimum);
}

fn pointGroupDescriptor(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    group_id: u64,
    budget: RoutingBudget,
    authoritative: bool,
    minimum: ?metadata_api.CatalogRoutingChangeToken,
) !?TableGroupDescriptorProjection {
    try budget.checkpoint();
    if (catalog.vtable.free_routing_snapshot == unsupportedFreeRoutingSnapshot)
        return error.CatalogRoutingUnavailable;
    const legacy = if (authoritative) catalog.vtable.linearizable_table_routing_snapshot else catalog.vtable.table_routing_snapshot;
    var snapshot = if (!authoritative and minimum != null and minimum.?.revision != 0 and catalog.vtable.refresh_applied_table != null)
        try catalog.vtable.refresh_applied_table.?(catalog.ptr, table_name, budget, minimum.?)
    else if (catalog.vtable.table_routing_snapshot_with_budget) |capture|
        try capture(catalog.ptr, table_name, budget, authoritative)
    else if (legacy) |capture|
        try capture(catalog.ptr, table_name, budget.deadline_ns)
    else
        return error.CatalogRoutingUnavailable;
    defer catalog.vtable.free_routing_snapshot(catalog.ptr, &snapshot);
    try budget.checkpoint();
    return descriptorProjectionFromRoutingSnapshot(alloc, snapshot, table_name, group_id);
}

/// One catalog-clock budget covers eventual capture, authoritative miss
/// confirmation, and projection. Cancellation prevents admission after a
/// completed capture and the original deadline bounds capture I/O.
pub fn tableGroupDescriptorProjectionControlled(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    group_id: u64,
    budget: RoutingBudget,
) !?TableGroupDescriptorProjection {
    try budget.checkpoint();
    // Catalog-wide routing intentionally strips schema and index payloads.
    // A first-party point projection is bounded to one table and therefore
    // carries the complete physical definition needed by the storage owner.
    // Sources without that capability (including rolling-upgrade peers and
    // simple fixtures) fall through to the coherent admin projection below;
    // never manufacture an owner descriptor from compact routing fields.
    if (catalog.vtable.table_routing_snapshot_with_budget != null or catalog.vtable.table_routing_snapshot != null) {
        if (try appliedTableGroupDescriptor(alloc, catalog, table_name, group_id, budget)) |projection|
            return projection;
    }
    // A positive route may already be known while the eventual metadata
    // replica serving this descriptor request is still applying it. Confirm a
    // point miss through the read-index capability before consulting broader
    // lifecycle state; this keeps owner creation free of cache-timing races.
    if (catalog.vtable.table_routing_snapshot_with_budget != null or catalog.vtable.linearizable_table_routing_snapshot != null) {
        if (try pointGroupDescriptor(alloc, catalog, table_name, group_id, budget, true, null)) |projection|
            return projection;
    }

    // A budgeted background quantum cannot fall back to an unbounded
    // diagnostic read. Its scheduler keeps the debt until the point projection
    // is ready. Explicit split/restore structural admission retains the full
    // lifecycle fallback below.
    if (budget.deadline_ns != null) return error.CatalogRoutingUnavailable;

    // A split destination does not become an active routing range until
    // cutover, but its immutable descriptor is already captured in the
    // replicated transition contract. Consult the full lifecycle projection
    // only on this compact-routing miss; ordinary owner opens stay independent
    // of the much larger administrative/runtime status snapshot.
    try budget.checkpoint();
    var admin = try catalog.adminSnapshot();
    defer catalog.freeAdminSnapshot(&admin);
    try budget.checkpoint();
    if (findTableByName(admin.tables, table_name)) |table| {
        for (admin.ranges) |range| {
            if (range.table_id != table.table_id or range.group_id != group_id) continue;
            return try descriptorProjectionFromValues(
                alloc,
                table.table_id,
                metadata_table_manager.rangeDocIdentityShardId(range),
                metadata_table_manager.rangeDocIdentityRangeId(range),
                table.schema_json,
                if (table.query_indexes_json.len != 0) table.query_indexes_json else table.indexes_json,
                table.storage,
                table.sql_persistence,
                .{ .start = range.start_key, .end = range.end_key orelse "" },
                restoreIdentityFromRange(range),
            );
        }
    }
    for (admin.split_transitions) |transition| {
        if (transition.phase == .finalized or transition.phase == .rolled_back) continue;
        if ((transition.source_group_id != group_id and transition.destination_group_id != group_id) or
            !std.mem.eql(u8, transition.table_contract.table_name, table_name)) continue;
        try transition.table_contract.validateForSplit();
        const identity = if (transition.destination_group_id == group_id)
            transition.table_contract.target_identity
        else
            transition.table_contract.source_identity;
        return try descriptorProjectionFromValues(
            alloc,
            transition.table_contract.table_id,
            identity.shard_id,
            identity.range_id,
            transition.table_contract.schema_json,
            transition.table_contract.indexes_json,
            null,
            null,
            null, // The replicated split bootstrap owns its initial range.
            null,
        );
    }
    for (admin.merge_transitions) |transition| {
        if (transition.phase == .finalized or transition.phase == .rolled_back) continue;
        if ((transition.donor_group_id != group_id and transition.receiver_group_id != group_id) or
            !std.mem.eql(u8, transition.table_contract.table_name, table_name)) continue;
        try transition.table_contract.validateForMerge(transition.allow_doc_identity_reassignment);
        const identity = if (transition.receiver_group_id == group_id)
            transition.table_contract.target_identity
        else
            transition.table_contract.source_identity;
        return try descriptorProjectionFromValues(
            alloc,
            transition.table_contract.table_id,
            identity.shard_id,
            identity.range_id,
            transition.table_contract.schema_json,
            transition.table_contract.indexes_json,
            null,
            null,
            null, // The replicated merge bootstrap owns its initial range.
            null,
        );
    }
    return null;
}

/// All publishers affected by one catalog update must use the same
/// physical definition. A compact, catalog-wide projection omits it.
pub fn captureOwnerTable(catalog: CatalogSource, table: []const u8, budget: RoutingBudget) !OwnedRoutingSnapshot {
    try budget.checkpoint();
    const capture = catalog.vtable.linearizable_table_routing_snapshot orelse return error.CatalogRoutingUnavailable;
    if (catalog.vtable.free_routing_snapshot == unsupportedFreeRoutingSnapshot) return error.CatalogRoutingUnavailable;
    return .{
        .source = .{ .ptr = catalog.ptr, .snapshot = unsupportedRoutingSnapshot, .free_snapshot = catalog.vtable.free_routing_snapshot },
        .value = if (catalog.vtable.table_routing_snapshot_with_budget) |controlled|
            try controlled(catalog.ptr, table, budget, true)
        else
            try capture(catalog.ptr, table, budget.deadline_ns),
    };
}

pub fn ownerObservation(snapshot: metadata_api.CatalogRoutingSnapshot) metadata_api.CatalogRoutingChangeToken {
    return .{
        .metadata_group_id = snapshot.metadata_group_id,
        .metadata_incarnation = snapshot.metadata_incarnation,
        .revision = snapshot.catalog_revision,
    };
}

pub fn descriptorProjectionFromRoutingSnapshot(
    alloc: std.mem.Allocator,
    snapshot: metadata_api.CatalogRoutingSnapshot,
    table_name: []const u8,
    group_id: u64,
) !?TableGroupDescriptorProjection {
    const table = findTableByName(snapshot.tables, table_name) orelse return null;
    for (snapshot.ranges) |range| {
        if (range.table_id != table.table_id or range.group_id != group_id) continue;
        var projection = try descriptorProjectionFromTableRange(alloc, table.*, range);
        projection.catalog_observation = ownerObservation(snapshot);
        return projection;
    }
    return null;
}

pub fn descriptorIndexes(table: *const metadata_table_manager.TableRecord) []const u8 {
    return if (table.query_indexes_json.len != 0) table.query_indexes_json else table.indexes_json;
}

pub fn descriptorProjectionFromTableRange(alloc: std.mem.Allocator, table: metadata_table_manager.TableRecord, range: metadata_table_manager.RangeRecord) !TableGroupDescriptorProjection {
    if (range.table_id != table.table_id) return error.IdentityNamespaceMismatch;
    return descriptorProjectionFromValues(
        alloc,
        table.table_id,
        metadata_table_manager.rangeDocIdentityShardId(range),
        metadata_table_manager.rangeDocIdentityRangeId(range),
        table.schema_json,
        descriptorIndexes(&table),
        table.storage,
        table.sql_persistence,
        .{ .start = range.start_key, .end = range.end_key orelse "" },
        restoreIdentityFromRange(range),
    );
}

test "owner descriptor projection retains the catalog observation with the physical definition" {
    const tables = [_]metadata_table_manager.TableRecord{.{ .table_id = 7, .name = "docs", .indexes_json = "{\"model_b\":{}}" }};
    const ranges = [_]metadata_table_manager.RangeRecord{.{ .group_id = 7001, .table_id = 7, .range_id = 71, .start_key = "", .end_key = null }};
    const incarnation: metadata_api.MetadataClusterIncarnation = @splat(3);
    var projection = (try descriptorProjectionFromRoutingSnapshot(std.testing.allocator, .{
        .metadata_group_id = 11,
        .metadata_incarnation = incarnation,
        .catalog_revision = 42,
        .tables = @constCast(&tables),
        .ranges = @constCast(&ranges),
    }, "docs", 7001)).?;
    defer projection.deinit(std.testing.allocator);
    const observation = projection.catalog_observation.?;
    try std.testing.expectEqual(@as(u64, 11), observation.metadata_group_id);
    try std.testing.expectEqual(incarnation, observation.metadata_incarnation.?);
    try std.testing.expectEqual(@as(u64, 42), observation.revision);
    try std.testing.expectEqualStrings(tables[0].indexes_json, projection.indexes_json);
}

test "index alias owner descriptors exclude query pointers and receipt history" {
    const a = std.testing.allocator;
    const tables = [_]metadata_table_manager.TableRecord{.{
        .table_id = 7,
        .name = "docs",
        .indexes_json = "unparsed receipt history",
        .query_indexes_json = "{\"model_a\":{\"type\":\"embeddings\"},\"_index_aliases\":{\"live\":{\"index\":\"model_a\"}}}",
    }};
    const ranges = [_]metadata_table_manager.RangeRecord{.{ .table_id = 7, .group_id = 7001, .range_id = 1, .start_key = "" }};
    var projection = (try descriptorProjectionFromRoutingSnapshot(a, .{ .tables = @constCast(&tables), .ranges = @constCast(&ranges) }, "docs", 7001)).?;
    defer projection.deinit(a);
    try std.testing.expectEqualStrings("{\"model_a\":{\"type\":\"embeddings\"}}", projection.indexes_json);
}

fn descriptorProjectionFromValues(
    alloc: std.mem.Allocator,
    table_id: u64,
    doc_identity_shard_id: u64,
    doc_identity_range_id: u64,
    schema_json: []const u8,
    indexes_json: []const u8,
    table_storage: ?@import("antfly_local_sources").common_table_storage.Settings,
    sql_persistence: ?@import("antfly_local_sources").common_topology_records.RelationPersistence.Descriptor,
    initial_range: ?@import("antfly_local_sources").storage_byte_range.ByteRange,
    restore: ?@import("../storage/restore_identity.zig").Identity,
) !TableGroupDescriptorProjection {
    const owned_schema_json = try alloc.dupe(u8, schema_json);
    errdefer alloc.free(owned_schema_json);
    const owned_initial_range = try @import("../storage/kernel_owner_descriptor.zig").cloneInitialRange(alloc, initial_range);
    errdefer @import("../storage/kernel_owner_descriptor.zig").freeInitialRange(alloc, owned_initial_range);
    const owned_indexes_json = try @import("antfly_local_sources").api_index_metadata.aliases.physicalProjection(alloc, indexes_json);
    errdefer alloc.free(owned_indexes_json);
    return .{
        .table_id = table_id,
        .table_storage = table_storage,
        .sql_persistence = sql_persistence,
        .initial_range = owned_initial_range,
        .doc_identity_shard_id = doc_identity_shard_id,
        .doc_identity_range_id = doc_identity_range_id,
        .schema_json = owned_schema_json,
        .indexes_json = owned_indexes_json,
        .restore = if (restore) |identity| try identity.clone(alloc) else null,
    };
}

/// The strings in this view are owned by the pinned metadata snapshot.
pub fn restoreIdentityFromRange(range: metadata_table_manager.RangeRecord) ?@import("../storage/restore_identity.zig").Identity {
    if (range.restore_backup_id.len == 0) return null;
    return .{
        .backup_id = range.restore_backup_id,
        .location = range.restore_location,
        .snapshot_path = range.restore_snapshot_path,
        .artifact_sha256 = range.restore_artifact_sha256,
        .native_manifest_size_bytes = range.restore_native_manifest_size_bytes,
        .native_manifest_sha256 = range.restore_native_manifest_sha256,
    };
}

pub fn resolveGroupsForSpan(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    from_key: []const u8,
    to_key: []const u8,
) ![]u64 {
    return try resolveGroupsForSpanUntil(alloc, catalog, table_name, from_key, to_key, null);
}

pub fn resolveGroupsForSpanUntil(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    from_key: []const u8,
    to_key: []const u8,
    deadline_ns: ?u64,
) ![]u64 {
    return resolveGroupsForSpanWithBudget(alloc, catalog, table_name, from_key, to_key, catalog.budget(deadline_ns));
}

pub fn resolveGroupsForSpanWithBudget(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    from_key: []const u8,
    to_key: []const u8,
    budget: RoutingBudget,
) ![]u64 {
    try budget.checkpoint();
    const result = try resolveRouteWithBudget(alloc, try catalog.routingSource(), table_name, .{ .span = .{
        .from_key = from_key,
        .to_key = to_key,
    } }, budget);
    return switch (result) {
        .found => |plan_value| blk: {
            var plan = plan_value;
            defer plan.deinit(alloc);
            break :blk try plan.groupIdsAllocUntil(alloc, budget);
        },
        .not_found => try cloneGroupIdsUntil(alloc, &.{}, budget),
        .timed_out => error.CatalogRoutingSnapshotTimeout,
    };
}

pub fn resolveGroupsForSpanPinnedUntil(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    from_key: []const u8,
    to_key: []const u8,
    expected_epoch: u64,
    deadline_ns: ?u64,
) ![]u64 {
    return resolveGroupsForSpanPinnedWithBudget(alloc, catalog, table_name, from_key, to_key, expected_epoch, catalog.budget(deadline_ns));
}

pub fn resolveGroupsForSpanPinnedWithBudget(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    from_key: []const u8,
    to_key: []const u8,
    expected_epoch: u64,
    budget: RoutingBudget,
) ![]u64 {
    var result = try resolveCatalogRoute(alloc, catalog, table_name, .{ .span = .{
        .from_key = from_key,
        .to_key = to_key,
    } }, budget);
    defer result.deinit(alloc);
    try budget.checkpoint();
    return switch (result) {
        .found => |plan| blk: {
            if (expected_epoch != 0 and plan.topology_epoch != expected_epoch) return error.TopologyChanged;
            break :blk try plan.groupIdsAllocUntil(alloc, budget);
        },
        .not_found => try cloneGroupIdsUntil(alloc, &.{}, budget),
        .timed_out => error.CatalogRoutingSnapshotTimeout,
    };
}

pub const CatalogIdentityNamespace = metadata_api.CatalogIdentityNamespace;
pub const CatalogGroupRoute = metadata_api.CatalogGroupRoute;
const RouteExecution = @import("antfly_local_sources").metadata_catalog_route_contract.RouteExecution;

/// A complete routing decision derived from one immutable catalog projection.
/// Group selection and database identity must never be looked up separately.
pub const CatalogRoutePlan = struct {
    metadata_group_id: u64,
    metadata_incarnation: ?metadata_api.MetadataClusterIncarnation,
    requires_statement_timeline: bool = false,
    statement_timeline: @FieldType(metadata_api.CatalogRouteFence, "statement_timeline") = null,
    catalog_revision: u64,
    table_id: u64,
    topology_epoch: u64,
    groups: []CatalogGroupRoute,

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        alloc.free(self.groups);
        self.* = undefined;
    }

    pub fn groupIdsAlloc(self: @This(), alloc: std.mem.Allocator) ![]u64 {
        return try self.groupIdsAllocUntil(alloc, .{});
    }

    pub fn groupIdsAllocUntil(
        self: @This(),
        alloc: std.mem.Allocator,
        budget: RoutingBudget,
    ) ![]u64 {
        try budget.checkpoint();
        const ids = try alloc.alloc(u64, self.groups.len);
        errdefer alloc.free(ids);
        for (self.groups, ids, 0..) |route, *id, index| {
            try budget.checkpointIndex(index);
            id.* = route.group_id;
        }
        try budget.checkpoint();
        return ids;
    }

    /// Preserve caller order while avoiding quadratic scans for large
    /// fanouts. Tiny selections stay allocation-free beyond the result.
    pub fn selectGroupsUntil(
        self: @This(),
        alloc: std.mem.Allocator,
        group_ids: []const u64,
        budget: RoutingBudget,
    ) ![]CatalogGroupRoute {
        const linear_lookup_limit = 8;
        try budget.checkpoint();
        const selected = try alloc.alloc(CatalogGroupRoute, group_ids.len);
        errdefer alloc.free(selected);
        if (group_ids.len <= linear_lookup_limit) {
            for (group_ids, selected, 0..) |group_id, *route, requested_index| {
                try budget.checkpointIndex(requested_index);
                var found: ?CatalogGroupRoute = null;
                for (self.groups, 0..) |candidate, route_index| {
                    try budget.checkpointIndex(route_index);
                    if (candidate.group_id == group_id) {
                        found = candidate;
                        break;
                    }
                }
                route.* = found orelse return error.TopologyChanged;
            }
        } else {
            var group_indexes: std.AutoHashMapUnmanaged(u64, usize) = .empty;
            defer group_indexes.deinit(alloc);
            try group_indexes.ensureTotalCapacity(alloc, @intCast(self.groups.len));
            for (self.groups, 0..) |route, index| {
                try budget.checkpointIndex(index);
                if (group_indexes.contains(route.group_id)) return error.InvalidCatalogProjection;
                group_indexes.putAssumeCapacity(route.group_id, index);
            }
            for (group_ids, selected, 0..) |group_id, *route, index| {
                try budget.checkpointIndex(index);
                const route_index = group_indexes.get(group_id) orelse return error.TopologyChanged;
                route.* = self.groups[route_index];
            }
        }
        try budget.checkpoint();
        return selected;
    }

    pub fn group(self: @This(), group_id: u64) ?CatalogGroupRoute {
        for (self.groups) |route| if (route.group_id == group_id) return route;
        return null;
    }
};

pub const RouteQuery = union(enum) {
    /// Table existence only; a table with no published ranges is still found.
    table,
    /// Select every published range and require at least one.
    all_ranges,
    key: []const u8,
    span: struct {
        from_key: []const u8,
        to_key: []const u8,
    },
    group: u64,
};

pub const RouteResult = union(enum) {
    found: CatalogRoutePlan,
    not_found,
    timed_out,

    // A table epoch can describe many groups. A point owner must also
    // match the group that was admitted before crossing an RPC boundary.
    fn requireGroup(self: *const @This(), group_id: u64) !*const CatalogRoutePlan {
        switch (self.*) {
            .found => |*plan| {
                if (plan.groups.len != 1 or plan.groups[0].group_id != group_id) return error.TopologyChanged;
                return plan;
            },
            .not_found => return error.TopologyChanged,
            .timed_out => return error.CatalogRoutingSnapshotTimeout,
        }
    }

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        if (self.* == .found) self.found.deinit(alloc);
        self.* = undefined;
    }
};

pub const ResolveGroupsResult = RouteResult;

/// Result of waiting for a route to be published. A stable authoritative miss
/// at the caller's deadline is distinct from being unable to capture a
/// projection before that deadline.
pub const AwaitRouteResult = union(enum) {
    found: CatalogRoutePlan,
    publication_not_observed,
    timed_out,

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        if (self.* == .found) self.found.deinit(alloc);
        self.* = undefined;
    }
};

fn resolveCatalogRoute(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    query: RouteQuery,
    input: RoutingBudget,
) !RouteResult {
    const budget = catalog.translateBudget(input);
    try budget.checkpoint();
    if (catalog.vtable.resolve_route) |resolve|
        return try resolve(catalog.ptr, alloc, table_name, query, budget);
    return try resolveRouteWithBudget(
        alloc,
        try catalog.routingSource(),
        table_name,
        query,
        budget,
    );
}

// A short catalog probe can end while a bounded read is still live.
// Retry once before choosing a route. Never retry a missing key, a
// changed generation or an authorization error. Preserve cancellation
// inside the provider as well as around the attempt.
fn resolveReadRoute(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    query: RouteQuery,
    budget: RoutingBudget,
) !RouteResult {
    for (0..2) |attempt| {
        var result: RouteResult = resolveCatalogRoute(alloc, catalog, table_name, query, budget) catch |err| switch (err) {
            error.CatalogRoutingSnapshotTimeout => .timed_out,
            else => return err,
        };
        errdefer result.deinit(alloc);
        try budget.checkpoint();
        if (result != .timed_out or budget.deadline_ns == null or attempt != 0) return result;
    }
    unreachable;
}

fn resolveCatalogRouteForValidation(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    query: RouteQuery,
    input: RoutingBudget,
) !RouteResult {
    if (catalog.vtable.validate_route) |resolve| {
        const budget = catalog.translateBudget(input);
        try budget.checkpoint();
        return try resolve(catalog.ptr, alloc, table_name, query, budget);
    }
    return resolveCatalogRoute(alloc, catalog, table_name, query, input);
}

/// Resolve one routing predicate from a compact projection. Eventual
/// projections are sufficient for positive routes. Any miss is evaluated
/// again after a compact linearizable barrier before it becomes authoritative.
pub fn resolveRoute(
    alloc: std.mem.Allocator,
    routing: CatalogRoutingSource,
    table_name: []const u8,
    query: RouteQuery,
    deadline_ns: ?u64,
) !RouteResult {
    return resolveRouteWithBudget(alloc, routing, table_name, query, .{ .deadline_ns = deadline_ns, .io = routing.io });
}

pub fn resolveRouteWithBudget(
    alloc: std.mem.Allocator,
    routing: CatalogRoutingSource,
    table_name: []const u8,
    query: RouteQuery,
    source: RoutingBudget,
) !RouteResult {
    // Adapter and projection clocks can differ. Preserve the request token
    // when moving the deadline into the storage owner's clock domain.
    const clock = RoutingBudget{ .io = routing.io };
    const observed = try resolveRouteObserved(alloc, routing, table_name, query, .{
        .deadline_ns = clock.deadlineFrom(source),
        .io = routing.io,
        .cancellation = source.cancellation,
    });
    return switch (observed) {
        .found => |plan| .{ .found = plan },
        .not_found => .not_found,
        .timed_out => .timed_out,
    };
}

const ObservedRouteResult = union(enum) {
    found: CatalogRoutePlan,
    not_found: metadata_api.CatalogRoutingChangeToken,
    timed_out,
};

fn resolveRouteObserved(
    alloc: std.mem.Allocator,
    routing: CatalogRoutingSource,
    table_name: []const u8,
    query: RouteQuery,
    budget: RoutingBudget,
) !ObservedRouteResult {
    if (routing.acquire_generation) |acquire| {
        for ([_]bool{ false, true }) |authoritative| {
            try budget.cancellation.check();
            const generation = acquire(routing.projection.ptr, budget, authoritative) catch |err| switch (err) {
                error.CatalogRoutingSnapshotTimeout => return .timed_out,
                else => return err,
            };
            var session = generation.session(alloc, emptyCatalogSource(), authoritative);
            defer session.deinit();
            const plan = session.routePlan(alloc, table_name, query, budget) catch |err| switch (err) {
                error.CatalogRoutingSnapshotTimeout => return .timed_out,
                // A pending cached range is not a serving route. Confirm
                // activation once before returning a negative observation.
                error.StorageReadTemporarilyUnavailable => if (!authoritative) continue else return err,
                else => return err,
            };
            if (plan) |value| return .{ .found = value };
            if (authoritative) return .{ .not_found = session.snapshot.value.change_token };
        }
        unreachable;
    }
    try budget.cancellation.check();
    var eventual = routing.eventualSnapshot(budget.deadline_ns) catch |err| switch (err) {
        error.CatalogRoutingSnapshotTimeout => return .timed_out,
        else => return err,
    };
    defer eventual.deinit();
    const eventual_plan = routePlanFromSnapshotWithBudget(alloc, eventual.value, table_name, query, budget) catch |err| switch (err) {
        error.CatalogRoutingSnapshotTimeout => return .timed_out,
        error.StorageReadTemporarilyUnavailable => null,
        else => return err,
    };
    if (eventual_plan) |plan| {
        return .{ .found = plan };
    }

    try budget.cancellation.check();
    var authoritative = routing.linearizableSnapshot(budget.deadline_ns) catch |err| switch (err) {
        error.CatalogRoutingSnapshotTimeout => return .timed_out,
        else => return err,
    };
    defer authoritative.deinit();
    const authoritative_plan = routePlanFromSnapshotWithBudget(alloc, authoritative.value, table_name, query, budget) catch |err| switch (err) {
        error.CatalogRoutingSnapshotTimeout => return .timed_out,
        else => return err,
    };
    if (authoritative_plan) |plan| {
        return .{ .found = plan };
    }
    return .{ .not_found = authoritative.value.change_token };
}

/// Wait until a route is published or the absolute deadline is reached. The
/// authoritative snapshot supplies the change token, so publication between
/// that snapshot and the wait cannot be missed.
pub fn awaitRoute(
    alloc: std.mem.Allocator,
    routing: CatalogRoutingSource,
    table_name: []const u8,
    query: RouteQuery,
    deadline_ns: u64,
    probe_interval_ns: u64,
) !AwaitRouteResult {
    if (routing.authority.await_route) |await_route| {
        return try await_route(
            routing.authority.ptr,
            alloc,
            table_name,
            query,
            deadline_ns,
            probe_interval_ns,
        );
    }
    while (true) {
        if ((RoutingBudget{ .io = routing.io }).nowNs() >= deadline_ns) return .timed_out;
        var resolved = try resolveRouteObserved(alloc, routing, table_name, query, .{ .deadline_ns = deadline_ns, .io = routing.io });
        switch (resolved) {
            .found => |plan| {
                resolved = undefined;
                return .{ .found = plan };
            },
            .timed_out => return .timed_out,
            .not_found => |observed_token| {
                switch (try routing.waitForChange(observed_token, deadline_ns, probe_interval_ns)) {
                    .changed => continue,
                    .retry => continue,
                    .authoritative_absence => return .publication_not_observed,
                }
            },
        }
    }
}

fn resolveGroupsForSpanWithDeadline(
    alloc: std.mem.Allocator,
    routing: CatalogRoutingSource,
    table_name: []const u8,
    from_key: []const u8,
    to_key: []const u8,
    deadline_ns: ?u64,
) !ResolveGroupsResult {
    return try resolveRoute(alloc, routing, table_name, .{ .span = .{
        .from_key = from_key,
        .to_key = to_key,
    } }, deadline_ns);
}

pub fn routePlanFromSnapshot(
    alloc: std.mem.Allocator,
    snapshot: metadata_api.CatalogRoutingSnapshot,
    table_name: []const u8,
    query: RouteQuery,
) !?CatalogRoutePlan {
    return try routePlanFromSnapshotWithBudget(alloc, snapshot, table_name, query, .{});
}

pub fn routePlanFromSnapshotUntil(
    alloc: std.mem.Allocator,
    snapshot: metadata_api.CatalogRoutingSnapshot,
    table_name: []const u8,
    query: RouteQuery,
    deadline_ns: ?u64,
) !?CatalogRoutePlan {
    return try routePlanFromSnapshotWithBudget(
        alloc,
        snapshot,
        table_name,
        query,
        RoutingBudget.init(deadline_ns),
    );
}

pub fn routePlanFromSnapshotWithBudget(
    alloc: std.mem.Allocator,
    snapshot: metadata_api.CatalogRoutingSnapshot,
    table_name: []const u8,
    query: RouteQuery,
    budget: RoutingBudget,
) !?CatalogRoutePlan {
    try budget.checkpoint();
    const table = (try findTableByNameWithBudget(snapshot.tables, table_name, budget)) orelse return null;
    const ranges = try listTableRangesWithBudget(alloc, snapshot.ranges, table.table_id, budget);
    defer metadata_admin.freeRangeRefs(alloc, ranges);

    sortRangeRefs(ranges);
    try budget.checkpoint();
    const epoch = try topologyEpochFromSortedRangesWithBudget(table.*, ranges, budget);
    return routePlanFromIndexedRanges(alloc, snapshot, table, ranges, epoch, query, budget);
}

fn requireServingTable(table: *const metadata_table_manager.TableRecord) !void {
    if (table.awaitingStatementTimeline())
        return error.StorageReadTemporarilyUnavailable;
}

fn routePlanFromIndexedRanges(
    alloc: std.mem.Allocator,
    snapshot: metadata_api.CatalogRoutingSnapshot,
    table: *const metadata_table_manager.TableRecord,
    ranges: []const *const metadata_table_manager.RangeRecord,
    topology_epoch: u64,
    query: RouteQuery,
    budget: RoutingBudget,
) !?CatalogRoutePlan {
    try requireServingTable(table);
    var groups = std.ArrayListUnmanaged(CatalogGroupRoute).empty;
    defer groups.deinit(alloc);
    for (ranges, 0..) |range, index| {
        try budget.checkpointIndex(index);
        const selected = switch (query) {
            .table => false,
            .all_ranges => true,
            .key => |key| rangeContainsKey(range.*, key),
            .span => |span| rangeOverlapsSpan(range.*, span.from_key, span.to_key),
            .group => |group_id| range.group_id == group_id,
        };
        if (!selected) continue;
        const range_id = metadata_table_manager.rangeDocIdentityRangeId(range.*);
        try groups.append(alloc, .{
            .execution = RouteExecution.fromPersistence(table.sql_persistence),
            .group_id = range.group_id,
            .range_id = range_id,
            .identity_namespace = .{
                .table_id = table.table_id,
                .shard_id = metadata_table_manager.rangeDocIdentityShardId(range.*),
                .range_id = range_id,
            },
        });
    }
    const requires_route = switch (query) {
        .table => false,
        else => true,
    };
    if (groups.items.len == 0 and requires_route) {
        try budget.checkpoint();
        return null;
    }
    const owned_groups = try groups.toOwnedSlice(alloc);
    errdefer alloc.free(owned_groups);
    try budget.checkpoint();
    return .{
        .metadata_group_id = snapshot.metadata_group_id,
        .requires_statement_timeline = table.requires_statement_timeline,
        .statement_timeline = table.statement_timeline,
        .metadata_incarnation = snapshot.metadata_incarnation,
        .catalog_revision = snapshot.catalog_revision,
        .table_id = table.table_id,
        .topology_epoch = topology_epoch,
        .groups = owned_groups,
    };
}

pub const RoutedSpanSnapshot = struct {
    routes: []CatalogGroupRoute,
    group_ids: []u64,
    metadata_group_id: u64,
    metadata_incarnation: ?metadata_api.MetadataClusterIncarnation,
    requires_statement_timeline: bool = false,
    statement_timeline: @FieldType(metadata_api.CatalogRouteFence, "statement_timeline") = null,
    table_id: u64,
    catalog_revision: u64,
    topology_epoch: u64,

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        alloc.free(self.routes);
        alloc.free(self.group_ids);
        self.* = undefined;
    }

    pub fn fenceAt(self: @This(), index: usize) metadata_api.CatalogRouteFence {
        return .{
            .metadata_group_id = self.metadata_group_id,
            .requires_statement_timeline = self.requires_statement_timeline,
            .statement_timeline = self.statement_timeline,
            .metadata_incarnation = self.metadata_incarnation,
            .catalog_revision = self.catalog_revision,
            .table_id = self.table_id,
            .topology_epoch = self.topology_epoch,
            .route = self.routes[index],
        };
    }

    /// The plan owns the routes until the final budget check passes.
    /// Transfer the slice once and leave the plan safe to deinitialize.
    fn takePlanUntil(
        alloc: std.mem.Allocator,
        plan: *CatalogRoutePlan,
        budget: RoutingBudget,
    ) !RoutedSpanSnapshot {
        const group_ids = try plan.groupIdsAllocUntil(alloc, budget);
        const routes = plan.groups;
        plan.groups = &.{};
        return .{
            .routes = routes,
            .group_ids = group_ids,
            .metadata_group_id = plan.metadata_group_id,
            .requires_statement_timeline = plan.requires_statement_timeline,
            .statement_timeline = plan.statement_timeline,
            .metadata_incarnation = plan.metadata_incarnation,
            .table_id = plan.table_id,
            .catalog_revision = plan.catalog_revision,
            .topology_epoch = plan.topology_epoch,
        };
    }
};

/// An observed group is a value. Keep no pointer to the catalog and
/// avoid allocating a one-element plan on each native fence check.
fn observeGroupRoute(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    group_id: u64,
    budget: RoutingBudget,
) !metadata_api.CatalogRouteFence {
    // Match resolveObservedRoute: validate through the session's source,
    // not the pinned request projection. Preserve custom route validators.
    const source = if (catalog.vtable == &RoutingSession.vtable) RoutingSession.cast(catalog.ptr).base else catalog;
    if (source.vtable.validate_route == null and source.vtable.resolve_route == null and
        source.vtable.acquire_routing_generation != null)
    {
        const routing = try source.routingSource();
        const acquire = routing.acquire_generation.?;
        // A positive projection is sufficient. As in resolveRouteObserved,
        // confirm missing and pending routes once against the authority.
        for ([_]bool{ false, true }) |authoritative| {
            try budget.checkpoint();
            const generation = try acquire(routing.projection.ptr, budget, authoritative);
            defer generation.release();
            return generationGroupRoute(generation, table_name, group_id, budget) catch |err| switch (err) {
                error.TableNotFound, error.TopologyChanged => if (!authoritative) continue else return error.TopologyChanged,
                error.StorageReadTemporarilyUnavailable => if (!authoritative) continue else return err,
                else => return err,
            };
        }
        unreachable;
    }

    var result = try resolveCatalogRouteForValidation(alloc, catalog, table_name, .{ .group = group_id }, budget);
    defer result.deinit(alloc);
    try budget.checkpoint();
    const plan = try result.requireGroup(group_id);
    return .{
        .metadata_group_id = plan.metadata_group_id,
        .metadata_incarnation = plan.metadata_incarnation,
        .catalog_revision = plan.catalog_revision,
        .table_id = plan.table_id,
        .topology_epoch = plan.topology_epoch,
        .requires_statement_timeline = plan.requires_statement_timeline,
        .statement_timeline = plan.statement_timeline,
        .route = plan.groups[0],
    };
}

pub fn validateCatalogRouteFenceUntil(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    fence: metadata_api.CatalogRouteFence,
    deadline_ns: ?u64,
) !void {
    try fence.validate();
    var budget = catalog.budget(deadline_ns);
    budget.cancellation = fence.admission_cancellation;
    try budget.checkpoint();
    const observed = try observeGroupRoute(alloc, catalog, table_name, fence.route.group_id, budget);
    try observed.requireStatementReady();
    if (routeMatchesFence(observed, fence)) return;

    // A compact fence may carry no revision (zero). Its relative age is
    // unknown. Confirm the exact route against the same authority before
    // rejecting a stale positive cache entry. Never adopt the new route.
    if ((fence.catalog_revision != 0 and observed.catalog_revision >= fence.catalog_revision) or
        observed.metadata_group_id != fence.metadata_group_id or
        !std.meta.eql(observed.metadata_incarnation, fence.metadata_incarnation) or
        observed.table_id != fence.table_id) return error.TopologyChanged;
    const base = decisionCatalog(catalog);
    if (base.vtable.validate_route != null or base.vtable.resolve_route != null)
        return error.TopologyChanged;
    const acquire = base.vtable.acquire_routing_generation orelse return error.TopologyChanged;
    try budget.checkpoint();
    const current = try acquire(base.ptr, budget, true);
    defer current.release();
    const confirmed = generationGroupRoute(current, table_name, fence.route.group_id, budget) catch |err| switch (err) {
        error.TableNotFound => return error.TopologyChanged,
        else => return err,
    };
    if (confirmed.catalog_revision < fence.catalog_revision or !routeMatchesFence(confirmed, fence))
        return error.TopologyChanged;
}

/// Compare placement and visibility authority. The caller separately
/// decides whether an older catalog observation needs confirmation.
pub fn routeMatchesFence(observed: metadata_api.CatalogRouteFence, fence: metadata_api.CatalogRouteFence) bool {
    return observed.metadata_group_id == fence.metadata_group_id and
        std.meta.eql(observed.metadata_incarnation, fence.metadata_incarnation) and
        observed.table_id == fence.table_id and
        observed.requires_statement_timeline == fence.requires_statement_timeline and
        std.meta.eql(observed.statement_timeline, fence.statement_timeline) and
        observed.topology_epoch == fence.topology_epoch and
        std.meta.eql(observed.route, fence.route);
}

/// Resolve a span and compute the routing epoch from one catalog snapshot.
/// Resolve a bounded set of document keys from an already pinned routing
/// session. No per-key metadata RPC is needed. Retain only owning groups, and
/// fail closed if a caller supplies an unpinned source that changes mid-read.
pub fn routedDocumentKeysSnapshotUntil(alloc: std.mem.Allocator, catalog: CatalogSource, table_name: []const u8, keys: []const []const u8, deadline_ns: ?u64) !RoutedSpanSnapshot {
    return routedDocumentKeysSnapshotWithBudget(alloc, catalog, table_name, keys, catalog.budget(deadline_ns));
}

pub fn routedDocumentKeysSnapshotWithBudget(alloc: std.mem.Allocator, catalog: CatalogSource, table_name: []const u8, keys: []const []const u8, budget: RoutingBudget) !RoutedSpanSnapshot {
    try budget.checkpoint();
    if (keys.len == 0) return error.InvalidQueryRequest;
    if (catalog.vtable == &RoutingSession.vtable) {
        const result = try RoutingSession.cast(catalog.ptr).documentKeyRoutesWithBudget(alloc, table_name, keys, budget);
        alloc.free(result.key_groups);
        return result.span;
    }
    var routes: std.ArrayListUnmanaged(CatalogGroupRoute) = .empty;
    errdefer routes.deinit(alloc);
    var groups: std.ArrayListUnmanaged(u64) = .empty;
    errdefer groups.deinit(alloc);
    var seen: std.AutoHashMapUnmanaged(u64, void) = .empty;
    defer seen.deinit(alloc);
    var first: ?metadata_api.CatalogRouteFence = null;
    for (keys) |key| {
        try budget.checkpoint();
        const routed = try routedGroupSnapshotUntil(alloc, catalog, table_name, key, budget.deadline_ns);
        try budget.checkpoint();
        const fence = routed.fence() orelse return error.TopologyChanged;
        if (first) |previous| {
            if (previous.metadata_group_id != fence.metadata_group_id or !std.meta.eql(previous.metadata_incarnation, fence.metadata_incarnation) or previous.catalog_revision != fence.catalog_revision or previous.table_id != fence.table_id or previous.topology_epoch != fence.topology_epoch or previous.requires_statement_timeline != fence.requires_statement_timeline or !std.meta.eql(previous.statement_timeline, fence.statement_timeline)) return error.TopologyChanged;
        } else first = fence;
        if (seen.contains(fence.route.group_id)) continue;
        try seen.put(alloc, fence.route.group_id, {});
        try routes.append(alloc, fence.route);
        try groups.append(alloc, fence.route.group_id);
    }
    const fence = first.?;
    const owned_routes = try routes.toOwnedSlice(alloc);
    errdefer alloc.free(owned_routes);
    return .{ .routes = owned_routes, .group_ids = try groups.toOwnedSlice(alloc), .metadata_group_id = fence.metadata_group_id, .requires_statement_timeline = fence.requires_statement_timeline, .statement_timeline = fence.statement_timeline, .metadata_incarnation = fence.metadata_incarnation, .catalog_revision = fence.catalog_revision, .table_id = fence.table_id, .topology_epoch = fence.topology_epoch };
}

pub fn routedSpanSnapshot(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    from_key: []const u8,
    to_key: []const u8,
) !RoutedSpanSnapshot {
    return try routedSpanSnapshotUntil(alloc, catalog, table_name, from_key, to_key, null);
}

pub fn routedSpanSnapshotUntil(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    from_key: []const u8,
    to_key: []const u8,
    deadline_ns: ?u64,
) !RoutedSpanSnapshot {
    const budget = catalog.budget(deadline_ns);
    const query: RouteQuery = .{ .span = .{ .from_key = from_key, .to_key = to_key } };
    return takeSpanSnapshot(alloc, try resolveCatalogRoute(alloc, catalog, table_name, query, budget), budget);
}

pub fn routedSpanSnapshotForRead(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    from_key: []const u8,
    to_key: []const u8,
    request: @import("antfly_local_sources").api_operation.RequestContext,
) !RoutedSpanSnapshot {
    const budget = catalog.requestBudget(request);
    const query: RouteQuery = .{ .span = .{ .from_key = from_key, .to_key = to_key } };
    return takeSpanSnapshot(alloc, try resolveReadRoute(alloc, catalog, table_name, query, budget), budget);
}

fn takeSpanSnapshot(alloc: std.mem.Allocator, owned: RouteResult, budget: RoutingBudget) !RoutedSpanSnapshot {
    var result = owned;
    defer result.deinit(alloc);
    return switch (result) {
        .found => |*plan| try RoutedSpanSnapshot.takePlanUntil(alloc, plan, budget),
        .not_found => blk: {
            try budget.checkpoint();
            const routes = try alloc.alloc(CatalogGroupRoute, 0);
            errdefer alloc.free(routes);
            const group_ids = try alloc.alloc(u64, 0);
            errdefer alloc.free(group_ids);
            try budget.checkpoint();
            break :blk .{
                .routes = routes,
                .group_ids = group_ids,
                .metadata_group_id = 0,
                .metadata_incarnation = null,
                .table_id = 0,
                .catalog_revision = 0,
                .topology_epoch = 0,
            };
        },
        .timed_out => error.CatalogRoutingSnapshotTimeout,
    };
}

pub fn resolveGroupsForSpanEventually(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    from_key: []const u8,
    to_key: []const u8,
    timeout_ns: u64,
    poll_interval_ms: u64,
) !ResolveGroupsResult {
    const deadline_ns = catalog.budget(null).nowNs() +| timeout_ns;
    return try resolveGroupsForSpanEventuallyUntil(
        alloc,
        catalog,
        table_name,
        from_key,
        to_key,
        deadline_ns,
        poll_interval_ms,
    );
}

pub fn resolveGroupsForSpanEventuallyUntil(
    alloc: std.mem.Allocator,
    catalog: CatalogSource,
    table_name: []const u8,
    from_key: []const u8,
    to_key: []const u8,
    deadline_ns: u64,
    poll_interval_ms: u64,
) !ResolveGroupsResult {
    const routing = try catalog.routingSource();
    var result = try awaitRoute(
        alloc,
        routing,
        table_name,
        .{ .span = .{
            .from_key = from_key,
            .to_key = to_key,
        } },
        deadline_ns,
        poll_interval_ms *| std.time.ns_per_ms,
    );
    return switch (result) {
        .found => |plan| blk: {
            result = undefined;
            break :blk .{ .found = plan };
        },
        .publication_not_observed => .not_found,
        .timed_out => .timed_out,
    };
}

/// Decode into the caller-owned region, not a temporary Parsed arena. Source
/// identity and established native floor are checked even through adapters.
pub fn readGraphPreparation(source: @import("status_source.zig").StatusSource, alloc: std.mem.Allocator, request: @import("../system_catalog/graph_preparation.zig").Source, deadline_ns: ?u64) !@import("../system_catalog/graph_preparation.zig").Prepared {
    try request.validate();
    const bytes = try source.systemCatalog(alloc, .{ .setting_admin = true, .deadline_ns = deadline_ns, .deadline_io = if (source.routing) |route| route.io else null }, .{ .sql_graph_preparation_read = request });
    defer alloc.free(bytes);
    if (bytes.len > @import("../system_catalog/trigger_snapshot.zig").max_snapshot_bytes + 512) return error.SqlProgramLimitExceeded;
    const result = try record_reader.parseFromSliceLeaky(@import("../system_catalog/graph_preparation.zig").Prepared, alloc, bytes, .{ .allocate = .alloc_always });
    if (result.snapshot.metadata_group_id == 0 or result.snapshot.graph_intent_protocol < metadata_table_manager.graph_transaction_protocol_version) return error.TableTopologyProtocolUpgradeRequired;
    try request.requireSnapshot(alloc, result.snapshot);
    return result;
}
fn metadataServiceGraphPreparationRead(ptr: *anyopaque, alloc: std.mem.Allocator, request: @import("../system_catalog/graph_preparation.zig").Source, deadline_ns: ?u64) !@import("../system_catalog/graph_preparation.zig").Prepared {
    const svc: *metadata_service.MetadataService = @ptrCast(@alignCast(ptr));
    return readGraphPreparation(@import("status_source.zig").StatusSource.fromMetadataService(svc), alloc, request, deadline_ns);
}
fn metadataHttpServiceGraphPreparationRead(ptr: *anyopaque, alloc: std.mem.Allocator, request: @import("../system_catalog/graph_preparation.zig").Source, deadline_ns: ?u64) !@import("../system_catalog/graph_preparation.zig").Prepared {
    const svc: *metadata_service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    return readGraphPreparation(@import("status_source.zig").StatusSource.fromMetadataHttpService(svc), alloc, request, deadline_ns);
}
fn metadataServerGraphPreparationRead(ptr: *anyopaque, alloc: std.mem.Allocator, request: @import("../system_catalog/graph_preparation.zig").Source, deadline_ns: ?u64) !@import("../system_catalog/graph_preparation.zig").Prepared {
    const server: *metadata_server.MetadataServer = @ptrCast(@alignCast(ptr));
    return readGraphPreparation(@import("status_source.zig").StatusSource.fromMetadataHttpService(server.svc), alloc, request, deadline_ns);
}

pub fn readSqlRelationBoot(source: @import("status_source.zig").StatusSource, alloc: std.mem.Allocator, query: @import("../metadata/sql/relation_lifecycle/boots.zig").Query, deadline_ns: ?u64) !@import("../metadata/sql/relation_lifecycle/boots.zig").Observation {
    const bytes = try source.systemCatalog(alloc, .{ .setting_admin = true, .deadline_ns = deadline_ns }, .{ .sql_relation_boot_read = query });
    defer alloc.free(bytes);
    var parsed = try record_reader.parseFromSlice(@import("../metadata/sql/relation_lifecycle/boots.zig").Observation, alloc, bytes, .{});
    defer parsed.deinit();
    return parsed.value;
}
fn metadataServiceSqlRelationBoot(ptr: *anyopaque, alloc: std.mem.Allocator, query: @import("../metadata/sql/relation_lifecycle/boots.zig").Query, deadline_ns: ?u64) !@import("../metadata/sql/relation_lifecycle/boots.zig").Observation {
    const svc: *metadata_service.MetadataService = @ptrCast(@alignCast(ptr));
    return readSqlRelationBoot(@import("status_source.zig").StatusSource.fromMetadataService(svc), alloc, query, deadline_ns);
}
fn metadataHttpServiceSqlRelationBoot(ptr: *anyopaque, alloc: std.mem.Allocator, query: @import("../metadata/sql/relation_lifecycle/boots.zig").Query, deadline_ns: ?u64) !@import("../metadata/sql/relation_lifecycle/boots.zig").Observation {
    const svc: *metadata_service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    return readSqlRelationBoot(@import("status_source.zig").StatusSource.fromMetadataHttpService(svc), alloc, query, deadline_ns);
}
fn metadataServerSqlRelationBoot(ptr: *anyopaque, alloc: std.mem.Allocator, query: @import("../metadata/sql/relation_lifecycle/boots.zig").Query, deadline_ns: ?u64) !@import("../metadata/sql/relation_lifecycle/boots.zig").Observation {
    const srv: *metadata_server.MetadataServer = @ptrCast(@alignCast(ptr));
    return readSqlRelationBoot(@import("status_source.zig").StatusSource.fromMetadataHttpService(srv.svc), alloc, query, deadline_ns);
}

fn metadataServiceAdminSnapshotWithBudget(ptr: *anyopaque, budget: RoutingBudget) !metadata_api.AdminSnapshot {
    const owner: *metadata_service.MetadataService = @ptrCast(@alignCast(ptr));
    return metadata_api.captureSnapshotWithBudget(owner.alloc, owner, budget);
}

fn metadataServiceAdminSnapshot(ptr: *anyopaque) !metadata_api.AdminSnapshot {
    const svc: *metadata_service.MetadataService = @ptrCast(@alignCast(ptr));
    return try svc.adminSnapshot();
}

fn metadataServiceCatalogIdentity(ptr: *anyopaque) !metadata_api.CatalogIdentity {
    const svc: *metadata_service.MetadataService = @ptrCast(@alignCast(ptr));
    return try svc.catalogIdentity();
}

fn metadataServiceFreeAdminSnapshot(ptr: *anyopaque, snapshot: *metadata_api.AdminSnapshot) void {
    const svc: *metadata_service.MetadataService = @ptrCast(@alignCast(ptr));
    svc.freeAdminSnapshot(snapshot);
}

fn metadataServiceCachedRoutingGeneration(ptr: *anyopaque) ?*RoutingGeneration {
    const svc: *metadata_service.MetadataService = @ptrCast(@alignCast(ptr));
    return svc.catalog_projection_reader.cachedRoutingGeneration();
}

fn metadataServiceAcquireRoutingGeneration(ptr: *anyopaque, budget: RoutingBudget, authoritative: bool) !*RoutingGeneration {
    const svc: *metadata_service.MetadataService = @ptrCast(@alignCast(ptr));
    if (authoritative) {
        svc.ensureLinearizableReadWithContext(.{ .deadline_ns = budget.deadline_ns, .deadline_io = budget.io, .cancellation = budget.cancellation }) catch |err| switch (err) {
            error.DeadlineExceeded, error.MetadataLinearizableReadTimeout => return error.CatalogRoutingSnapshotTimeout,
            else => return err,
        };
    }
    return try svc.acquireCatalogRoutingGenerationWithBudget(budget);
}

fn metadataServiceRoutingSnapshot(ptr: *anyopaque, deadline_ns: ?u64) !metadata_api.CatalogRoutingSnapshot {
    const svc: *metadata_service.MetadataService = @ptrCast(@alignCast(ptr));
    return try svc.catalogRoutingSnapshot(deadline_ns);
}

fn ensureCatalogRead(svc: anytype, budget: RoutingBudget) !void {
    try budget.checkpoint();
    svc.ensureLinearizableReadWithContext(.{ .deadline_ns = budget.deadline_ns, .deadline_io = budget.io, .cancellation = budget.cancellation }) catch |err| switch (err) {
        error.DeadlineExceeded, error.MetadataLinearizableReadTimeout => return error.CatalogRoutingSnapshotTimeout,
        else => return err,
    };
}

fn serviceTableRoutingWithBudget(svc: anytype, table: []const u8, budget: RoutingBudget, authoritative: bool) !metadata_api.CatalogRoutingSnapshot {
    if (authoritative) try ensureCatalogRead(svc, budget);
    return svc.catalogTableRoutingWithBudget(table, budget);
}

fn metadataServiceTableRoutingWithBudget(ptr: *anyopaque, table: []const u8, budget: RoutingBudget, authoritative: bool) !metadata_api.CatalogRoutingSnapshot {
    const svc: *metadata_service.MetadataService = @ptrCast(@alignCast(ptr));
    return serviceTableRoutingWithBudget(svc, table, budget, authoritative);
}

fn metadataServiceTableRoutingSnapshot(ptr: *anyopaque, table_name: []const u8, deadline_ns: ?u64) !metadata_api.CatalogRoutingSnapshot {
    const svc: *metadata_service.MetadataService = @ptrCast(@alignCast(ptr));
    return try svc.catalogTableRoutingSnapshot(table_name, deadline_ns);
}

fn metadataServiceLinearizableRoutingSnapshot(ptr: *anyopaque, deadline_ns: ?u64) !metadata_api.CatalogRoutingSnapshot {
    const svc: *metadata_service.MetadataService = @ptrCast(@alignCast(ptr));
    return try metadata_service.linearizableCatalogRoutingSnapshot(metadata_service.MetadataService, svc, .{
        .deadline_ns = deadline_ns,
    });
}

fn metadataServiceLinearizableTableRoutingSnapshot(ptr: *anyopaque, table_name: []const u8, deadline_ns: ?u64) !metadata_api.CatalogRoutingSnapshot {
    const svc: *metadata_service.MetadataService = @ptrCast(@alignCast(ptr));
    svc.ensureLinearizableReadWithContext(.{ .deadline_ns = deadline_ns }) catch |err| switch (err) {
        error.DeadlineExceeded,
        error.MetadataLinearizableReadTimeout,
        => return error.CatalogRoutingSnapshotTimeout,
        else => return err,
    };
    return try svc.catalogTableRoutingSnapshot(table_name, deadline_ns);
}

fn metadataServiceOwnerReadiness(ptr: *anyopaque, request: metadata_api.OwnerReadinessRequest, budget: RoutingBudget) !metadata_api.OwnerReadiness {
    const svc: *metadata_service.MetadataService = @ptrCast(@alignCast(ptr));
    return svc.ownerReadiness(request, budget);
}

fn metadataServiceDecisionAdmission(ptr: *anyopaque, request: metadata_api.DecisionAdmissionRequest, budget: RoutingBudget) !metadata_api.DecisionAdmission {
    const svc: *metadata_service.MetadataService = @ptrCast(@alignCast(ptr));
    return svc.decisionAdmission(request, budget);
}

fn metadataServicePrivacyPolicyBinding(ptr: *anyopaque, table_name: []const u8, budget: RoutingBudget) !metadata_api.PrivacyPolicyBinding {
    const svc: *metadata_service.MetadataService = @ptrCast(@alignCast(ptr));
    try ensureCatalogRead(svc, budget);
    return svc.privacyPolicyBindingWithBudget(table_name, budget);
}

fn metadataServiceFreeRoutingSnapshot(ptr: *anyopaque, snapshot: *metadata_api.CatalogRoutingSnapshot) void {
    const svc: *metadata_service.MetadataService = @ptrCast(@alignCast(ptr));
    svc.freeCatalogRoutingSnapshot(snapshot);
}

fn metadataServiceWaitForRoutingChange(ptr: *anyopaque, observed_token: metadata_api.CatalogRoutingChangeToken, deadline_ns: u64, _: u64) !CatalogChangeWaitResult {
    const svc: *metadata_service.MetadataService = @ptrCast(@alignCast(ptr));
    const result = svc.waitForCatalogRoutingChange(observed_token, deadline_ns, true) catch |err| switch (err) {
        error.CatalogRoutingSnapshotTimeout => return .retry,
        else => return err,
    };
    return if (result.effectiveDisposition() == .unchanged) .authoritative_absence else .changed;
}

fn metadataServiceValidatePublication(ptr: *anyopaque, contract: metadata_api.CatalogPublicationContract) !bool {
    const svc: *metadata_service.MetadataService = @ptrCast(@alignCast(ptr));
    return try svc.validatePublication(contract);
}

fn metadataServiceValidateTablePublication(ptr: *anyopaque, contract: metadata_api.CatalogTablePublicationContract) !bool {
    const svc: *metadata_service.MetadataService = @ptrCast(@alignCast(ptr));
    return try svc.validateTablePublication(contract);
}

fn metadataServiceValidateGroupRetirement(
    ptr: *anyopaque,
    contract: metadata_api.CatalogGroupRetirementContract,
) !metadata_api.CatalogGroupRetirementValidation {
    const svc: *metadata_service.MetadataService = @ptrCast(@alignCast(ptr));
    return try svc.validateGroupRetirement(contract);
}

fn metadataHttpServiceAdminSnapshotWithBudget(ptr: *anyopaque, budget: RoutingBudget) !metadata_api.AdminSnapshot {
    const owner: *metadata_service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    return owner.adminSnapshotWithBudget(budget);
}

fn metadataHttpServiceAdminSnapshot(ptr: *anyopaque) !metadata_api.AdminSnapshot {
    const svc: *metadata_service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    return try svc.adminSnapshot();
}

fn metadataHttpServiceCatalogIdentity(ptr: *anyopaque) !metadata_api.CatalogIdentity {
    const svc: *metadata_service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    return try svc.catalogIdentity();
}

fn metadataHttpServiceFreeAdminSnapshot(ptr: *anyopaque, snapshot: *metadata_api.AdminSnapshot) void {
    const svc: *metadata_service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    svc.freeAdminSnapshot(snapshot);
}

fn metadataHttpServiceCachedRoutingGeneration(ptr: *anyopaque) ?*RoutingGeneration {
    const svc: *metadata_service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    return svc.catalog_projection_reader.cachedRoutingGeneration();
}

fn metadataHttpServiceAcquireRoutingGeneration(ptr: *anyopaque, budget: RoutingBudget, authoritative: bool) !*RoutingGeneration {
    const svc: *metadata_service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    if (authoritative) {
        svc.ensureLinearizableReadWithContext(.{ .deadline_ns = budget.deadline_ns, .deadline_io = budget.io, .cancellation = budget.cancellation }) catch |err| switch (err) {
            error.DeadlineExceeded, error.MetadataLinearizableReadTimeout => return error.CatalogRoutingSnapshotTimeout,
            else => return err,
        };
    }
    return try svc.acquireCatalogRoutingGenerationWithBudget(budget);
}

fn metadataHttpServiceRoutingSnapshot(ptr: *anyopaque, deadline_ns: ?u64) !metadata_api.CatalogRoutingSnapshot {
    const svc: *metadata_service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    return try svc.catalogRoutingSnapshot(deadline_ns);
}

fn metadataHttpServiceTableRoutingWithBudget(ptr: *anyopaque, table: []const u8, budget: RoutingBudget, authoritative: bool) !metadata_api.CatalogRoutingSnapshot {
    const svc: *metadata_service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    return serviceTableRoutingWithBudget(svc, table, budget, authoritative);
}

fn metadataHttpServiceTableRoutingSnapshot(ptr: *anyopaque, table_name: []const u8, deadline_ns: ?u64) !metadata_api.CatalogRoutingSnapshot {
    const svc: *metadata_service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    return try svc.catalogTableRoutingSnapshot(table_name, deadline_ns);
}

fn metadataHttpServiceLinearizableRoutingSnapshot(ptr: *anyopaque, deadline_ns: ?u64) !metadata_api.CatalogRoutingSnapshot {
    const svc: *metadata_service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    return try metadata_service.linearizableCatalogRoutingSnapshot(metadata_service.MetadataHttpService, svc, .{
        .deadline_ns = deadline_ns,
    });
}

fn metadataHttpServiceLinearizableTableRoutingSnapshot(ptr: *anyopaque, table_name: []const u8, deadline_ns: ?u64) !metadata_api.CatalogRoutingSnapshot {
    const svc: *metadata_service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    svc.ensureLinearizableReadWithContext(.{ .deadline_ns = deadline_ns }) catch |err| switch (err) {
        error.DeadlineExceeded,
        error.MetadataLinearizableReadTimeout,
        => return error.CatalogRoutingSnapshotTimeout,
        else => return err,
    };
    return try svc.catalogTableRoutingSnapshot(table_name, deadline_ns);
}

fn metadataHttpServiceOwnerReadiness(ptr: *anyopaque, request: metadata_api.OwnerReadinessRequest, budget: RoutingBudget) !metadata_api.OwnerReadiness {
    const svc: *metadata_service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    return svc.ownerReadiness(request, budget);
}

fn metadataHttpServiceDecisionAdmission(ptr: *anyopaque, request: metadata_api.DecisionAdmissionRequest, budget: RoutingBudget) !metadata_api.DecisionAdmission {
    const svc: *metadata_service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    return svc.decisionAdmission(request, budget);
}

fn metadataHttpServicePrivacyPolicyBinding(ptr: *anyopaque, table_name: []const u8, budget: RoutingBudget) !metadata_api.PrivacyPolicyBinding {
    const svc: *metadata_service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    try ensureCatalogRead(svc, budget);
    return svc.privacyPolicyBindingWithBudget(table_name, budget);
}

fn metadataHttpServiceFreeRoutingSnapshot(ptr: *anyopaque, snapshot: *metadata_api.CatalogRoutingSnapshot) void {
    const svc: *metadata_service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    svc.freeCatalogRoutingSnapshot(snapshot);
}

fn metadataHttpServiceWaitForRoutingChange(ptr: *anyopaque, observed_token: metadata_api.CatalogRoutingChangeToken, deadline_ns: u64, _: u64) !CatalogChangeWaitResult {
    const svc: *metadata_service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    const result = svc.waitForCatalogRoutingChange(observed_token, deadline_ns, true) catch |err| switch (err) {
        error.CatalogRoutingSnapshotTimeout => return .retry,
        else => return err,
    };
    return if (result.effectiveDisposition() == .unchanged) .authoritative_absence else .changed;
}

fn metadataHttpServiceValidatePublication(ptr: *anyopaque, contract: metadata_api.CatalogPublicationContract) !bool {
    const svc: *metadata_service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    return try svc.validatePublication(contract);
}

fn metadataHttpServiceValidateTablePublication(ptr: *anyopaque, contract: metadata_api.CatalogTablePublicationContract) !bool {
    const svc: *metadata_service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    return try svc.validateTablePublication(contract);
}

fn metadataHttpServiceValidateGroupRetirement(
    ptr: *anyopaque,
    contract: metadata_api.CatalogGroupRetirementContract,
) !metadata_api.CatalogGroupRetirementValidation {
    const svc: *metadata_service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    return try svc.validateGroupRetirement(contract);
}

fn metadataServerAdminSnapshotWithBudget(ptr: *anyopaque, budget: RoutingBudget) !metadata_api.AdminSnapshot {
    const owner: *metadata_server.MetadataServer = @ptrCast(@alignCast(ptr));
    return owner.svc.adminSnapshotWithBudget(budget);
}

fn metadataServerAdminSnapshot(ptr: *anyopaque) !metadata_api.AdminSnapshot {
    const srv: *metadata_server.MetadataServer = @ptrCast(@alignCast(ptr));
    return try srv.adminSnapshot();
}

fn metadataServerCatalogIdentity(ptr: *anyopaque) !metadata_api.CatalogIdentity {
    const srv: *metadata_server.MetadataServer = @ptrCast(@alignCast(ptr));
    return try srv.catalogIdentity();
}

fn metadataServerFreeAdminSnapshot(ptr: *anyopaque, snapshot: *metadata_api.AdminSnapshot) void {
    const srv: *metadata_server.MetadataServer = @ptrCast(@alignCast(ptr));
    srv.freeAdminSnapshot(snapshot);
}

fn metadataServerCachedRoutingGeneration(ptr: *anyopaque) ?*RoutingGeneration {
    const srv: *metadata_server.MetadataServer = @ptrCast(@alignCast(ptr));
    return srv.svc.catalog_projection_reader.cachedRoutingGeneration();
}

fn metadataServerAcquireRoutingGeneration(ptr: *anyopaque, budget: RoutingBudget, authoritative: bool) !*RoutingGeneration {
    const srv: *metadata_server.MetadataServer = @ptrCast(@alignCast(ptr));
    if (authoritative) {
        srv.svc.ensureLinearizableReadWithContext(.{ .deadline_ns = budget.deadline_ns, .deadline_io = budget.io, .cancellation = budget.cancellation }) catch |err| switch (err) {
            error.DeadlineExceeded, error.MetadataLinearizableReadTimeout => return error.CatalogRoutingSnapshotTimeout,
            else => return err,
        };
    }
    return try srv.svc.acquireCatalogRoutingGenerationWithBudget(budget);
}

fn metadataServerRoutingSnapshot(ptr: *anyopaque, deadline_ns: ?u64) !metadata_api.CatalogRoutingSnapshot {
    const srv: *metadata_server.MetadataServer = @ptrCast(@alignCast(ptr));
    return try srv.svc.catalogRoutingSnapshot(deadline_ns);
}

fn metadataServerTableRoutingWithBudget(ptr: *anyopaque, table: []const u8, budget: RoutingBudget, authoritative: bool) !metadata_api.CatalogRoutingSnapshot {
    const owner: *metadata_server.MetadataServer = @ptrCast(@alignCast(ptr));
    const svc = owner.svc;
    return serviceTableRoutingWithBudget(svc, table, budget, authoritative);
}

fn metadataServerTableRoutingSnapshot(ptr: *anyopaque, table_name: []const u8, deadline_ns: ?u64) !metadata_api.CatalogRoutingSnapshot {
    const srv: *metadata_server.MetadataServer = @ptrCast(@alignCast(ptr));
    return try srv.svc.catalogTableRoutingSnapshot(table_name, deadline_ns);
}

fn metadataServerLinearizableRoutingSnapshot(ptr: *anyopaque, deadline_ns: ?u64) !metadata_api.CatalogRoutingSnapshot {
    const srv: *metadata_server.MetadataServer = @ptrCast(@alignCast(ptr));
    return try metadata_service.linearizableCatalogRoutingSnapshot(metadata_service.MetadataHttpService, srv.svc, .{
        .deadline_ns = deadline_ns,
    });
}

fn metadataServerLinearizableTableRoutingSnapshot(ptr: *anyopaque, table_name: []const u8, deadline_ns: ?u64) !metadata_api.CatalogRoutingSnapshot {
    const srv: *metadata_server.MetadataServer = @ptrCast(@alignCast(ptr));
    srv.svc.ensureLinearizableReadWithContext(.{ .deadline_ns = deadline_ns }) catch |err| switch (err) {
        error.DeadlineExceeded,
        error.MetadataLinearizableReadTimeout,
        => return error.CatalogRoutingSnapshotTimeout,
        else => return err,
    };
    return try srv.svc.catalogTableRoutingSnapshot(table_name, deadline_ns);
}

fn metadataServerOwnerReadiness(ptr: *anyopaque, request: metadata_api.OwnerReadinessRequest, budget: RoutingBudget) !metadata_api.OwnerReadiness {
    const srv: *metadata_server.MetadataServer = @ptrCast(@alignCast(ptr));
    return srv.svc.ownerReadiness(request, budget);
}

fn metadataServerDecisionAdmission(ptr: *anyopaque, request: metadata_api.DecisionAdmissionRequest, budget: RoutingBudget) !metadata_api.DecisionAdmission {
    const srv: *metadata_server.MetadataServer = @ptrCast(@alignCast(ptr));
    return srv.svc.decisionAdmission(request, budget);
}

fn metadataServerPrivacyPolicyBinding(ptr: *anyopaque, table_name: []const u8, budget: RoutingBudget) !metadata_api.PrivacyPolicyBinding {
    const srv: *metadata_server.MetadataServer = @ptrCast(@alignCast(ptr));
    try ensureCatalogRead(srv.svc, budget);
    return srv.svc.privacyPolicyBindingWithBudget(table_name, budget);
}

fn metadataServerFreeRoutingSnapshot(ptr: *anyopaque, snapshot: *metadata_api.CatalogRoutingSnapshot) void {
    const srv: *metadata_server.MetadataServer = @ptrCast(@alignCast(ptr));
    srv.svc.freeCatalogRoutingSnapshot(snapshot);
}

fn metadataServerWaitForRoutingChange(ptr: *anyopaque, observed_token: metadata_api.CatalogRoutingChangeToken, deadline_ns: u64, _: u64) !CatalogChangeWaitResult {
    const srv: *metadata_server.MetadataServer = @ptrCast(@alignCast(ptr));
    const result = srv.svc.waitForCatalogRoutingChange(observed_token, deadline_ns, true) catch |err| switch (err) {
        error.CatalogRoutingSnapshotTimeout => return .retry,
        else => return err,
    };
    return if (result.effectiveDisposition() == .unchanged) .authoritative_absence else .changed;
}

fn metadataServerValidatePublication(ptr: *anyopaque, contract: metadata_api.CatalogPublicationContract) !bool {
    const srv: *metadata_server.MetadataServer = @ptrCast(@alignCast(ptr));
    return try srv.validatePublication(contract);
}

fn metadataServerValidateTablePublication(ptr: *anyopaque, contract: metadata_api.CatalogTablePublicationContract) !bool {
    const srv: *metadata_server.MetadataServer = @ptrCast(@alignCast(ptr));
    return try srv.validateTablePublication(contract);
}

fn metadataServerValidateGroupRetirement(
    ptr: *anyopaque,
    contract: metadata_api.CatalogGroupRetirementContract,
) !metadata_api.CatalogGroupRetirementValidation {
    const srv: *metadata_server.MetadataServer = @ptrCast(@alignCast(ptr));
    return try srv.validateGroupRetirement(contract);
}

fn sortRangeRefs(ranges: []const *const metadata_table_manager.RangeRecord) void {
    stable_sort.sort(*const metadata_table_manager.RangeRecord, @constCast(ranges), {}, struct {
        fn lessThan(_: void, a: *const metadata_table_manager.RangeRecord, b: *const metadata_table_manager.RangeRecord) bool {
            return std.mem.order(u8, a.start_key, b.start_key) == .lt;
        }
    }.lessThan);
}

fn rangeContainsKey(range: metadata_table_manager.RangeRecord, key: []const u8) bool {
    if (range.start_key.len > 0 and std.mem.order(u8, key, range.start_key) == .lt) return false;
    if (range.end_key) |end_key| {
        if (end_key.len > 0 and std.mem.order(u8, key, end_key) != .lt) return false;
    }
    return true;
}

fn rangeOverlapsSpan(range: metadata_table_manager.RangeRecord, from_key: []const u8, to_key: []const u8) bool {
    if (to_key.len > 0 and std.mem.order(u8, range.start_key, to_key) != .lt) return false;
    if (range.end_key) |end_key| {
        if (end_key.len > 0 and from_key.len > 0 and std.mem.order(u8, end_key, from_key) != .gt) return false;
    }
    return true;
}

fn findMergedGroupStatus(statuses: []const metadata_reconciler.MergedGroupStatus, group_id: u64) ?metadata_reconciler.MergedGroupStatus {
    for (statuses) |status| {
        if (status.group_id == group_id) return status;
    }
    return null;
}

fn findRangeForTableGroup(
    ranges: []const metadata_table_manager.RangeRecord,
    table_id: u64,
    group_id: u64,
) ?metadata_table_manager.RangeRecord {
    for (ranges) |range| {
        if (range.table_id == table_id and range.group_id == group_id) return range;
    }
    return null;
}

fn runtimeDocIdentityCanAcceptNamespace(
    stats: metadata_table_manager.RuntimeDocIdentityStatusReport,
    range: metadata_table_manager.RangeRecord,
    namespace_table_id: u64,
    namespace_shard_id: u64,
    namespace_range_id: u64,
) bool {
    if (!runtimeDocIdentityHasOrdinalRows(stats)) return false;
    if (!runtimeDocIdentityMatchesRange(stats, range)) return false;
    return stats.namespace_table_id == namespace_table_id and
        stats.namespace_shard_id == namespace_shard_id and
        stats.namespace_range_id == namespace_range_id;
}

pub fn ownerIdentityReady(status: metadata_reconciler.MergedGroupStatus, range: metadata_table_manager.RangeRecord) bool {
    return !status.doc_identity_reassignment_active and !status.doc_identity_namespace_conflict and !status.doc_identity.rebuild_required and runtimeDocIdentityMatchesRange(status.doc_identity, range);
}

fn runtimeDocIdentityMatchesRange(
    stats: metadata_table_manager.RuntimeDocIdentityStatusReport,
    range: metadata_table_manager.RangeRecord,
) bool {
    if (!runtimeDocIdentityHasNamespace(stats)) return true;
    return stats.namespace_table_id == range.table_id and
        stats.namespace_shard_id == metadata_table_manager.rangeDocIdentityShardId(range) and
        stats.namespace_range_id == metadata_table_manager.rangeDocIdentityRangeId(range);
}

fn runtimeDocIdentityHasNamespace(stats: metadata_table_manager.RuntimeDocIdentityStatusReport) bool {
    return stats.namespace_table_id != 0 or
        stats.namespace_shard_id != 0 or
        stats.namespace_range_id != 0;
}

fn runtimeDocIdentityHasOrdinalRows(stats: metadata_table_manager.RuntimeDocIdentityStatusReport) bool {
    return stats.next_ordinal != 1 or
        stats.allocated_ordinals != 0 or
        stats.state_rows != 0 or
        stats.live_ordinals != 0 or
        stats.tombstone_ordinals != 0;
}

pub const consumer_tests = consumerTests();
fn consumerTests() type {
    if (!@import("builtin").is_test) return struct {};
    const test_owner_root = @import("antfly_source_root");
    if (@hasDecl(test_owner_root, "implementation_tests_only") and test_owner_root.implementation_tests_only) return struct {};
    const Suite = struct {
        test "routing topology epoch fences identity-only changes" {
            const table = metadata_table_manager.TableRecord{ .table_id = 7, .name = "docs" };
            var before = metadata_table_manager.RangeRecord{
                .group_id = 7001,
                .range_id = 11,
                .table_id = 7,
                .start_key = "",
                .doc_identity_shard_id = 7001,
                .doc_identity_range_id = 11,
            };
            var after = before;
            after.doc_identity_shard_id = 9001;
            after.doc_identity_range_id = 12;
            const before_ranges = [_]*const metadata_table_manager.RangeRecord{&before};
            const after_ranges = [_]*const metadata_table_manager.RangeRecord{&after};
            try std.testing.expect(topologyEpochFromSortedRanges(table, &before_ranges) !=
                topologyEpochFromSortedRanges(table, &after_ranges));
        }

        test "decision dispatch uses an epoch-bound candidate only before authoritative admission" {
            const Fixture = struct {
                cached: ?*RoutingGeneration,
                fresh: *RoutingGeneration,
                loads: usize = 0,
                admissions: usize = 0,
                stable: bool = true,

                fn peek(ptr: *anyopaque) ?*RoutingGeneration {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    const hit = self.cached orelse return null;
                    hit.retain();
                    return hit;
                }
                fn load(ptr: *anyopaque, _: RoutingBudget, authoritative: bool) !*RoutingGeneration {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expect(authoritative);
                    self.loads += 1;
                    self.fresh.retain();
                    return self.fresh;
                }
                fn admit(ptr: *anyopaque, request: metadata_api.DecisionAdmissionRequest, _: RoutingBudget) !metadata_api.DecisionAdmission {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.admissions += 1;
                    const check = request.route_check orelse return error.TestUnexpectedResult;
                    try std.testing.expectEqual(7001, check.route.group_id);
                    try std.testing.expect(check.statement_timeline != null);
                    return .{ .stable = self.stable, .metadata_group_id = 1, .metadata_incarnation = @splat('a'), .catalog_revision = 17, .route_checked = true };
                }
            };
            const a = std.testing.allocator;
            const realm: [32]u8 = @splat('a');
            var tables = [_]metadata_table_manager.TableRecord{.{ .table_id = 7, .name = "docs", .requires_statement_timeline = true }};
            var ranges = [_]metadata_table_manager.RangeRecord{.{ .group_id = 7001, .range_id = 11, .table_id = 7, .start_key = "" }};
            const pending = try RoutingGeneration.create(a, .{ .metadata_group_id = 1, .metadata_incarnation = realm, .catalog_revision = 16, .tables = &tables, .ranges = &ranges }, .{});
            defer pending.release();
            tables[0].statement_timeline = try metadata_table_manager.TableRecord.StatementTimeline.derive(realm, 7, 1);
            const live = try RoutingGeneration.create(a, .{ .metadata_group_id = 1, .metadata_incarnation = realm, .catalog_revision = 17, .tables = &tables, .ranges = &ranges }, .{});
            defer live.release();
            var fixture = Fixture{ .cached = live, .fresh = live };
            const source = CatalogSource{ .ptr = &fixture, .vtable = &.{
                .admin_snapshot = emptyAdminSnapshot,
                .free_admin_snapshot = emptyFreeAdminSnapshot,
                .cached_routing_generation = Fixture.peek,
                .acquire_routing_generation = Fixture.load,
                .decision_admission = Fixture.admit,
            } };
            const live_route = try generationDecisionRoute(live, "docs", 7001, .{});
            const epoch = decisionEpochForAuthority(1, realm, live_route.topology_epoch);
            // Index DDL advanced the catalog without changing placement.
            var stamped = live_route;
            var observed = metadata_api.CatalogRoutingChangeToken{ .metadata_group_id = 1, .metadata_incarnation = realm, .revision = 17 };
            try std.testing.expect(!try bindDecisionProjection(&stamped, 18, null));
            try std.testing.expect(!try bindDecisionProjection(&stamped, 18, observed));
            observed.revision = 19;
            try std.testing.expect(try bindDecisionProjection(&stamped, 18, observed));
            try std.testing.expectEqual(19, stamped.catalog_revision);
            try std.testing.expectEqualDeep(live_route.statement_timeline, stamped.statement_timeline);
            observed.metadata_group_id = 2;
            try std.testing.expectError(error.TopologyChanged, bindDecisionProjection(&stamped, 18, observed));
            _ = try localDecisionRoute(a, source, "docs", epoch, 7001, .none);
            fixture.stable = false;
            try std.testing.expectError(error.DecisionNotProposed, localDecisionRoute(a, source, "docs", epoch, 7001, .none));
            try std.testing.expectEqual(0, fixture.loads);
            try std.testing.expectEqual(2, fixture.admissions);

            // The eventual voter stays on 17 even after a retry. A mounted
            // rejection refreshes the point. Raft already has an admission floor.
            const Points = struct {
                tables: []metadata_table_manager.TableRecord,
                ranges: []metadata_table_manager.RangeRecord,
                eventual: usize = 0,
                fresh: usize = 0,
                released: usize = 0,

                fn read(ptr: *anyopaque, name: []const u8, budget: RoutingBudget, authoritative: bool) !metadata_api.CatalogRoutingSnapshot {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try budget.checkpoint();
                    try std.testing.expectEqualStrings("docs", name);
                    if (authoritative) self.fresh += 1 else self.eventual += 1;
                    self.tables[0].indexes_json = if (authoritative) "{\"new\":{}}" else "{\"old\":{}}";
                    return .{ .metadata_group_id = 1, .metadata_incarnation = realm, .catalog_revision = if (authoritative) 18 else 17, .tables = self.tables, .ranges = self.ranges };
                }

                fn free(ptr: *anyopaque, _: *metadata_api.CatalogRoutingSnapshot) void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.released += 1;
                }
            };
            var points = Points{ .tables = &tables, .ranges = &ranges };
            const scoped = CatalogSource{ .ptr = &points, .vtable = &.{
                .admin_snapshot = emptyAdminSnapshot,
                .free_admin_snapshot = emptyFreeAdminSnapshot,
                .table_routing_snapshot_with_budget = Points.read,
                .free_routing_snapshot = Points.free,
            } };
            var candidate = live_route;
            var first = try decisionProjection(a, scoped, "docs", &candidate, .{}, .{});
            defer first.deinit(a);
            try std.testing.expectEqual(17, candidate.catalog_revision);
            var refreshed = try decisionProjection(a, scoped, "docs", &candidate, .{ .refresh = true }, .{});
            defer refreshed.deinit(a);
            try std.testing.expectEqual(18, candidate.catalog_revision);
            try std.testing.expectEqualStrings("{\"old\":{}}", first.indexes_json);
            try std.testing.expectEqualStrings("{\"new\":{}}", refreshed.indexes_json);
            try std.testing.expectEqual(1, points.eventual);
            candidate = live_route;
            var admitted = try decisionProjection(a, scoped, "docs", &candidate, .{ .admitted_revision = 18 }, .{});
            defer admitted.deinit(a);
            try std.testing.expectEqual(18, candidate.catalog_revision);
            try std.testing.expectEqualStrings(refreshed.indexes_json, admitted.indexes_json);
            try std.testing.expectEqual(2, points.fresh);
            try std.testing.expectEqual(4, points.released);

            // A batch of idle closes can share a complete definition. Never
            // upgrade eventual or catalog-wide routing into that capability.
            {
                var observed_cut = (try captureTableRouting(a, scoped, "docs", .{}, false)).?;
                defer observed_cut.deinit(a);
                try std.testing.expect(observed_cut.authoritativePoint(scoped) == null);
            }
            {
                var proof = (try authoritativeTableRoutingSnapshot(a, scoped, "docs", null)).?;
                defer proof.deinit(a);
                const point = proof.authoritativePoint(scoped) orelse return error.TestUnexpectedResult;
                var peer = points;
                try std.testing.expect(proof.authoritativePoint(.{ .ptr = &peer, .vtable = scoped.vtable }) == null);
                try std.testing.expect(proof.authoritativePoint(.{ .ptr = scoped.ptr, .vtable = source.vtable }) == null);
                for (0..2) |_| {
                    var decoded = (try descriptorProjectionFromRoutingSnapshot(a, point.*, "docs", 7001)).?;
                    defer decoded.deinit(a);
                    try std.testing.expectEqualStrings(refreshed.indexes_json, decoded.indexes_json);
                    try std.testing.expectEqual(18, decoded.catalog_observation.?.revision);
                }
                try std.testing.expectEqual(3, points.fresh);
                try std.testing.expectEqual(5, points.released);
            }
            try std.testing.expectEqual(6, points.released);

            // The unconfirmed mounted attempt and an eventual point newer
            // than admission cannot lend a table map. Exact Raft admission,
            // authoritative refresh and admission-floor fallback all can.
            for ([_]u64{ 0, 16, 17, 0, 18 }, [_]bool{ false, false, false, true, false }, [_]bool{ false, false, true, true, true }) |floor, refresh, shared| {
                const before = points.released;
                var selected = live_route;
                var routes: ?AuthoritativeTableRoutingSnapshot = null;
                defer if (routes) |*owned| owned.deinit(a);
                var descriptor = try decisionProjection(a, scoped, "docs", &selected, .{
                    .admitted_revision = floor,
                    .refresh = refresh,
                    .peer_routes = &routes,
                }, .{});
                descriptor.deinit(a);
                try std.testing.expectEqual(shared, routes != null);
                const stale_attempts: usize = @intFromBool(floor == 18);
                try std.testing.expectEqual(before + stale_attempts + @as(usize, @intFromBool(!shared)), points.released);
                if (routes) |*owned| {
                    try owned.validateGroupFence(selected, .{});
                    try std.testing.expectEqual(selected.catalog_revision, owned.snapshot.value.catalog_revision);
                    // A matching eventual point is still not an authoritative
                    // source for index definitions in a later admission.
                    try std.testing.expectEqual(refresh or floor == 18, owned.authoritativePoint(scoped) != null);
                }
            }
            try std.testing.expectEqual(12, points.released);
            try std.testing.expectError(error.CatalogRoutingUnavailable, decisionProjection(a, source, "docs", &candidate, .{ .refresh = true }, .{}));

            // A stale local epoch cannot certify a rejection. Only the
            // authoritative fallback may decide whether the route changed.
            const restored = decisionEpochForAuthority(1, @as([32]u8, @splat('b')), live_route.topology_epoch);
            try std.testing.expectError(error.TopologyChanged, raftDecisionRoute(a, source, "docs", restored, 7001, .{}));
            _ = try raftDecisionRoute(a, source, "docs", live_route.topology_epoch, 7001, .{});
            fixture.cached = pending;
            try std.testing.expectEqualDeep(live_route, try raftDecisionRoute(a, source, "docs", epoch, 7001, .{}));
            fixture.cached = null;
            try std.testing.expectEqualDeep(live_route, try raftDecisionRoute(a, source, "docs", epoch, 7001, .{}));
            try std.testing.expectEqual(4, fixture.loads);
        }

        test "authoritative write routing pins keys and identity in one compact snapshot" {
            const State = struct {
                eventual_calls: usize = 0,
                point_calls: usize = 0,
                linearizable_calls: usize = 0,
                free_calls: usize = 0,

                const tables = [_]metadata_table_manager.TableRecord{.{ .table_id = 7, .name = "docs" }};
                const ranges = [_]metadata_table_manager.RangeRecord{
                    .{ .table_id = 7, .group_id = 7001, .range_id = 71, .start_key = "", .end_key = "m" },
                    .{ .table_id = 7, .group_id = 7002, .range_id = 72, .start_key = "m" },
                };

                fn source(self: *@This()) CatalogSource {
                    return .{ .ptr = self, .vtable = &.{
                        .admin_snapshot = adminSnapshot,
                        .free_admin_snapshot = freeAdminSnapshot,
                        .routing_snapshot = eventualSnapshot,
                        .table_routing_snapshot = tableSnapshot,
                        .linearizable_routing_snapshot = linearizableSnapshot,
                        .linearizable_table_routing_snapshot = linearizableTableSnapshot,
                        .free_routing_snapshot = freeRoutingSnapshot,
                    } };
                }

                fn adminSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
                    return error.AdminSnapshotUsedForWriteRouting;
                }

                fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}

                fn eventualSnapshot(ptr: *anyopaque, _: ?u64) !metadata_api.CatalogRoutingSnapshot {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.eventual_calls += 1;
                    return .{
                        .metadata_group_id = 3,
                        .catalog_revision = 18,
                        .tables = @constCast(tables[0..]),
                        .ranges = @constCast(ranges[0..]),
                    };
                }

                fn tableSnapshot(ptr: *anyopaque, table_name: []const u8, deadline_ns: ?u64) !metadata_api.CatalogRoutingSnapshot {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqualStrings("docs", table_name);
                    self.point_calls += 1;
                    return eventualSnapshot(ptr, deadline_ns);
                }

                fn linearizableSnapshot(_: *anyopaque, _: ?u64) !metadata_api.CatalogRoutingSnapshot {
                    return error.FullSnapshotUsedForPointRouting;
                }

                fn linearizableTableSnapshot(ptr: *anyopaque, name: []const u8, _: ?u64) !metadata_api.CatalogRoutingSnapshot {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqualStrings("docs", name);
                    self.linearizable_calls += 1;
                    return .{
                        .catalog_revision = 19,
                        .tables = @constCast(tables[0..]),
                        .ranges = @constCast(ranges[0..]),
                    };
                }

                fn freeRoutingSnapshot(ptr: *anyopaque, _: *metadata_api.CatalogRoutingSnapshot) void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.free_calls += 1;
                }
            };

            var state = State{};
            {
                var routing = (try authoritativeTableRoutingSnapshot(
                    std.testing.allocator,
                    state.source(),
                    "docs",
                    null,
                )).?;
                defer routing.deinit(std.testing.allocator);

                const left = routing.resolveRouteForKey("a").?;
                const right = routing.resolveRouteForKey("z").?;
                try std.testing.expectEqual(@as(u64, 7001), left.group_id);
                const realm: [32]u8 = @splat('a');
                routing.snapshot.value.metadata_group_id = 3;
                routing.snapshot.value.metadata_incarnation = realm;
                const timeline = try metadata_table_manager.TableRecord.StatementTimeline.derive(realm, 7, 2);
                var pending = routing;
                pending.requires_statement_timeline = true;
                const unmarked = routing.fenceForRoute(left);
                try std.testing.expectError(error.StorageReadTemporarilyUnavailable, pending.validateGroupFence(unmarked, .{}));
                try std.testing.expectError(error.StorageReadTemporarilyUnavailable, pending.validateGroupFence(pending.fenceForRoute(left), .{}));
                try std.testing.expectError(error.InvalidTableTransitionFence, routing.preparedFence("docs", left, timeline, .{}));
                try std.testing.expectError(error.InvalidTableTransitionFence, pending.preparedFence("docs", left, timeline, .{}));
                var reserved = State.tables;
                reserved[0].requires_statement_timeline = true;
                pending.snapshot.value.tables = &reserved;
                const install = try pending.preparedFence("docs", left, timeline, .{});
                try std.testing.expectError(error.StorageReadTemporarilyUnavailable, pending.validateGroupFence(install, .{}));
                var stripped = install;
                stripped.topology_epoch = routing.topology_epoch;
                try std.testing.expectError(error.TopologyChanged, routing.validateGroupFence(stripped, .{}));
                var published = reserved[0];
                published.statement_timeline = timeline;
                try std.testing.expect(install.topology_epoch != routing.topology_epoch);
                try std.testing.expectEqual(topologyEpochFromSortedRanges(published, routing.ranges), install.topology_epoch);
                try std.testing.expect(routing.fenceForRoute(left).statement_timeline == null);
                try std.testing.expectEqual(@as(u64, 71), left.identity_namespace.range_id);
                try std.testing.expectEqual(@as(u64, 7002), right.group_id);
                try std.testing.expectEqual(@as(u64, 72), right.identity_namespace.range_id);
                const budget = state.source().budget(null);
                var fence = routing.fenceForRoute(left);
                fence.catalog_revision -= 1;
                try routing.validateGroupFence(fence, budget);
                fence.route.identity_namespace.range_id += 1;
                try std.testing.expectError(error.TopologyChanged, routing.validateGroupFence(fence, budget));
                fence = routing.fenceForRoute(right);
                fence.topology_epoch ^= 1;
                try std.testing.expectError(error.TopologyChanged, routing.validateGroupFence(fence, budget));
                fence = routing.fenceForRoute(left);
                fence.route.group_id = 7003;
                try std.testing.expectError(error.TopologyChanged, routing.validateGroupFence(fence, budget));
                const duplicate = [_]*const metadata_table_manager.RangeRecord{ routing.ranges[0], routing.ranges[0] };
                var ambiguous = routing;
                ambiguous.ranges = &duplicate;
                try std.testing.expectError(error.TopologyChanged, ambiguous.validateGroupFence(routing.fenceForRoute(left), budget));
            }
            try std.testing.expectEqual(@as(usize, 1), state.linearizable_calls);
            try std.testing.expectEqual(@as(usize, 1), state.free_calls);
            {
                var routing = (try tableRoutingSnapshotForWrite(
                    std.testing.allocator,
                    state.source(),
                    "docs",
                    null,
                )).?;
                defer routing.deinit(std.testing.allocator);
                const route = routing.resolveRouteForKey("a").?;
                const fence = routing.fenceForRoute(route);
                try std.testing.expectEqual(@as(u64, 3), fence.metadata_group_id);
                try std.testing.expectEqual(@as(u64, 18), fence.catalog_revision);
                try std.testing.expectEqual(@as(u64, 7001), fence.route.group_id);
            }
            try std.testing.expectEqual(@as(usize, 1), state.eventual_calls);
            try std.testing.expectEqual(@as(usize, 1), state.point_calls);
            try std.testing.expectEqual(@as(usize, 1), state.linearizable_calls);
            try std.testing.expectEqual(@as(usize, 2), state.free_calls);
        }

        test "route planning never succeeds after its absolute deadline" {
            var tables = [_]metadata_table_manager.TableRecord{.{ .table_id = 7, .name = "docs" }};
            var ranges = [_]metadata_table_manager.RangeRecord{.{
                .table_id = 7,
                .group_id = 7001,
                .range_id = 71,
                .start_key = "",
            }};
            const snapshot = metadata_api.CatalogRoutingSnapshot{
                .metadata_group_id = 3,
                .catalog_revision = 18,
                .tables = tables[0..],
                .ranges = ranges[0..],
            };
            try std.testing.expectError(
                error.CatalogRoutingSnapshotTimeout,
                routePlanFromSnapshotUntil(
                    std.testing.allocator,
                    snapshot,
                    "docs",
                    .all_ranges,
                    1,
                ),
            );
        }

        test "route projection preserves order and remains bounded after capture" {
            var groups: [12]CatalogGroupRoute = undefined;
            for (&groups, 0..) |*group, index| {
                const group_id: u64 = @intCast(index + 1);
                group.* = .{
                    .group_id = group_id,
                    .range_id = group_id + 100,
                    .identity_namespace = .{
                        .table_id = 7,
                        .shard_id = group_id,
                        .range_id = group_id + 100,
                    },
                };
            }
            const plan = CatalogRoutePlan{
                .metadata_group_id = 3,
                .metadata_incarnation = null,
                .catalog_revision = 18,
                .table_id = 7,
                .topology_epoch = 19,
                .groups = groups[0..],
            };
            const requested = [_]u64{ 12, 1, 7, 2, 9, 4, 6, 3, 12 };
            const budget = RoutingBudget.init(platform_time.monotonicNs() + std.time.ns_per_s);
            const selected = try plan.selectGroupsUntil(std.testing.allocator, &requested, budget);
            defer std.testing.allocator.free(selected);
            try std.testing.expectEqual(requested.len, selected.len);
            for (requested, selected) |group_id, route| {
                try std.testing.expectEqual(group_id, route.group_id);
            }

            try std.testing.expectError(
                error.CatalogRoutingSnapshotTimeout,
                plan.groupIdsAllocUntil(std.testing.allocator, RoutingBudget.init(1)),
            );
            var owned = plan;
            owned.groups = try std.testing.allocator.dupe(CatalogGroupRoute, plan.groups);
            defer owned.deinit(std.testing.allocator);
            const original = owned.groups.ptr;
            try std.testing.expectError(
                error.CatalogRoutingSnapshotTimeout,
                RoutedSpanSnapshot.takePlanUntil(std.testing.allocator, &owned, RoutingBudget.init(1)),
            );
            try std.testing.expectEqual(groups.len, owned.groups.len);
            try std.testing.expectError(error.OutOfMemory, RoutedSpanSnapshot.takePlanUntil(std.testing.failing_allocator, &owned, .{}));
            try std.testing.expectEqual(groups.len, owned.groups.len);
            var span = try RoutedSpanSnapshot.takePlanUntil(std.testing.allocator, &owned, .{});
            defer span.deinit(std.testing.allocator);
            try std.testing.expectEqual(0, owned.groups.len);
            try std.testing.expectEqual(original, span.routes.ptr);
            for (groups, span.group_ids) |group, id| try std.testing.expectEqual(group.group_id, id);
        }

        test "pinned fanout rejects mismatched fence identity" {
            const Source = struct {
                mode: enum { valid, wrong_group, wrong_identity, unbound_table },

                fn catalog(self: *@This()) CatalogSource {
                    return .{ .ptr = self, .vtable = &.{
                        .admin_snapshot = adminSnapshot,
                        .free_admin_snapshot = freeAdminSnapshot,
                        .route_identity = routeIdentity,
                        .route_fence = routeFence,
                    } };
                }

                fn adminSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
                    return error.TestUnexpectedResult;
                }

                fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}

                fn routeIdentity(
                    ptr: *anyopaque,
                    table_name: []const u8,
                    group_id: u64,
                ) !?metadata_api.CatalogIdentityNamespace {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    if (self.mode == .unbound_table) return error.RouteIdentityNotPinned;
                    if (!std.mem.eql(u8, table_name, "docs") or group_id != 7001) return null;
                    return .{
                        .table_id = 7,
                        .shard_id = 7001,
                        .range_id = if (self.mode == .wrong_identity) 72 else 71,
                    };
                }

                fn routeFence(ptr: *anyopaque, _: u64) !?metadata_api.CatalogRouteFence {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    return .{
                        .metadata_group_id = 3,
                        .catalog_revision = 18,
                        .table_id = 7,
                        .topology_epoch = 19,
                        .route = .{
                            .group_id = if (self.mode == .wrong_group) 7002 else 7001,
                            .range_id = 71,
                            .identity_namespace = .{
                                .table_id = 7,
                                .shard_id = 7001,
                                .range_id = 71,
                            },
                        },
                    };
                }
            };

            var wrong_group = Source{ .mode = .wrong_group };
            try std.testing.expectError(
                error.TopologyChanged,
                routedGroupsSnapshotUntil(
                    std.testing.allocator,
                    wrong_group.catalog(),
                    "docs",
                    &.{7001},
                    platform_time.monotonicNs() + std.time.ns_per_s,
                ),
            );

            var wrong_identity = Source{ .mode = .wrong_identity };
            try std.testing.expectError(
                error.TopologyChanged,
                routedGroupsSnapshotUntil(
                    std.testing.allocator,
                    wrong_identity.catalog(),
                    "docs",
                    &.{7001},
                    platform_time.monotonicNs() + std.time.ns_per_s,
                ),
            );

            var unbound_table = Source{ .mode = .unbound_table };
            try std.testing.expectError(
                error.TopologyChanged,
                routedGroupsSnapshotUntil(
                    std.testing.allocator,
                    unbound_table.catalog(),
                    "docs",
                    &.{7001},
                    platform_time.monotonicNs() + std.time.ns_per_s,
                ),
            );

            var valid = Source{ .mode = .valid };
            var snapshot = try routedGroupsSnapshotUntil(
                std.testing.allocator,
                valid.catalog(),
                "docs",
                &.{7001},
                platform_time.monotonicNs() + std.time.ns_per_s,
            );
            defer snapshot.deinit(std.testing.allocator);
            try std.testing.expectEqual(@as(u64, 7001), snapshot.group_ids[0]);
            try std.testing.expectEqual(@as(u64, 7001), snapshot.routes[0].group_id);
            try std.testing.expect(std.meta.eql(snapshot.routes[0].identity_namespace, .{
                .table_id = 7,
                .shard_id = 7001,
                .range_id = 71,
            }));
        }

        test "metadata service constructors provide compact routing snapshots" {
            var svc: metadata_service.MetadataService = undefined;
            _ = try CatalogSource.fromMetadataService(&svc).routingSource();

            var http_svc: metadata_service.MetadataHttpService = undefined;
            _ = try CatalogSource.fromMetadataHttpService(&http_svc).routingSource();

            var server: metadata_server.MetadataServer = undefined;
            _ = try CatalogSource.fromMetadataServer(&server).routingSource();
        }

        test "catalog sources without compact routing fail closed" {
            const source = emptyCatalogSource();
            try std.testing.expectError(error.CatalogRoutingUnavailable, source.routingSource());

            const Partial = struct {
                fn routingSnapshot(_: *anyopaque, _: ?u64) !metadata_api.CatalogRoutingSnapshot {
                    return error.TestUnexpectedResult;
                }

                fn freeRoutingSnapshot(_: *anyopaque, _: *metadata_api.CatalogRoutingSnapshot) void {}
            };
            const partial: CatalogSource = .{
                .ptr = undefined,
                .vtable = &.{
                    .admin_snapshot = emptyAdminSnapshot,
                    .free_admin_snapshot = emptyFreeAdminSnapshot,
                    .routing_snapshot = Partial.routingSnapshot,
                    .free_routing_snapshot = Partial.freeRoutingSnapshot,
                },
            };
            try std.testing.expectError(error.CatalogRoutingUnavailable, partial.routingSource());
        }

        test "transaction topology fence rejects active split transitions" {
            const Source = struct {
                fn snapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
                    return .{
                        .status = .{ .metadata_group_id = 1, .metrics = .{} },
                        .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                            .table_id = 7,
                            .name = "docs",
                            .placement_role = "data",
                        }})[0..]),
                        .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{.{
                            .group_id = 7001,
                            .table_id = 7,
                            .start_key = "",
                            .end_key = null,
                        }})[0..]),
                        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                        .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                        .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{.{
                            .transition_id = 9,
                            .attempt_epoch = 1,
                            .source_group_id = 7001,
                            .destination_group_id = 7002,
                            .table_contract = .{ .table_id = 7, .table_name = "docs" },
                        }})[0..]),
                        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
                    };
                }
                fn free(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
            };
            const source: CatalogSource = .{ .ptr = undefined, .vtable = &.{
                .admin_snapshot = Source.snapshot,
                .free_admin_snapshot = Source.free,
            } };
            try std.testing.expectError(error.TopologyChanged, validateTransactionTopologyStable(source, "docs"));
        }

        test "distributed txn topology admits online copy but fences freeze cancellation and stale epochs" {
            const Source = struct {
                fn snapshot(ptr: *anyopaque) !metadata_api.AdminSnapshot {
                    return @as(*metadata_api.AdminSnapshot, @ptrCast(@alignCast(ptr))).*;
                }
                fn validateRoute(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, query: RouteQuery, budget: RoutingBudget) !RouteResult {
                    const cut = try snapshot(ptr);
                    const plan = try routePlanFromSnapshotWithBudget(a, .{
                        .metadata_group_id = cut.status.metadata_group_id,
                        .metadata_incarnation = cut.status.metadata_incarnation,
                        .tables = cut.tables,
                        .ranges = cut.ranges,
                    }, table, query, budget);
                    return if (plan) |found| .{ .found = found } else .not_found;
                }
                fn acquire(ptr: *anyopaque, budget: RoutingBudget, _: bool) !*RoutingGeneration {
                    const cut = try snapshot(ptr);
                    return RoutingGeneration.create(std.testing.allocator, .{ .metadata_group_id = cut.status.metadata_group_id, .metadata_incarnation = cut.status.metadata_incarnation, .tables = cut.tables, .ranges = cut.ranges }, budget);
                }
                fn admit(ptr: *anyopaque, req: metadata_api.DecisionAdmissionRequest, budget: RoutingBudget) !metadata_api.DecisionAdmission {
                    try budget.checkpoint();
                    const cut = try snapshot(ptr);
                    const table = tables_api.findTableByName(&cut, req.table_name) orelse return error.TableNotFound;
                    var stable = if (validateTransactionTopologyStableSnapshot(&cut, table.*)) true else |_| false;
                    if (stable) if (req.route_check) |check| {
                        const gen = try acquire(ptr, budget, false);
                        defer gen.release();
                        const current = try generationDecisionRoute(gen, req.table_name, check.route.group_id, budget);
                        stable = current.table_id == req.table_id and check.matches(current.topology_epoch, current.statement_timeline, current.route);
                    };
                    return .{ .stable = stable, .route_checked = req.route_check != null, .metadata_group_id = cut.status.metadata_group_id, .metadata_incarnation = cut.status.metadata_incarnation, .catalog_revision = 1 };
                }
                fn free(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
            };
            var tables = [_]metadata_table_manager.TableRecord{.{ .table_id = 1, .name = "rows" }};
            var ranges = [_]metadata_table_manager.RangeRecord{
                .{ .table_id = 1, .group_id = 2, .range_id = 4, .start_key = "", .end_key = "m" },
                .{ .table_id = 1, .group_id = 3, .range_id = 5, .start_key = "m", .end_key = null },
            };
            const initial: metadata_transition_state.MergeTransitionRecord = .{
                .transition_id = 9,
                .donor_group_id = 2,
                .receiver_group_id = 3,
                .table_contract = .{ .table_id = 1, .table_name = "rows", .source_identity = .{ .shard_id = 2, .range_id = 4 }, .target_identity = .{ .shard_id = 3, .range_id = 5 } },
                .online = .{ .scope = .{
                    .fence = .{ .transition_id = 9, .attempt = 1, .peer_group_id = 3, .owner_group_id = 2, .role = .merge_source, .namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 4 }, .catalog_digest = @splat(7) },
                    .receiver_namespace = .{ .table_id = 1, .shard_id = 3, .range_id = 5 },
                    .consumer_epoch = 6,
                    .copy_attempt = .{ .donor_term = 8, .sequence = 1 },
                } },
            };
            var merges = [_]metadata_transition_state.MergeTransitionRecord{initial};
            var snapshot: metadata_api.AdminSnapshot = .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = &tables,
                .ranges = &ranges,
                .stores = &.{},
                .placement_intents = &.{},
                .split_transitions = &.{},
                .merge_transitions = &merges,
            };
            const source: CatalogSource = .{ .ptr = &snapshot, .vtable = &.{ .decision_admission = Source.admit, .validate_route = Source.validateRoute, .acquire_routing_generation = Source.acquire, .admin_snapshot = Source.snapshot, .free_admin_snapshot = Source.free } };
            const epoch = try transactionTopologyEpoch(std.testing.allocator, source, "rows");
            const decision = transactionDecisionEpoch(&snapshot, epoch);
            const fence = (try checkedTransactionRoute(std.testing.allocator, source, "rows", decision, true, 2)).?;
            try std.testing.expectEqual(epoch, fence.topology_epoch);
            try std.testing.expectEqual(@as(u64, 4), fence.route.range_id);
            try std.testing.expectEqual(@as(u64, 1), fence.metadata_group_id);
            try std.testing.expectError(error.TopologyChanged, checkedTransactionRoute(std.testing.allocator, source, "rows", decision, true, 7));
            // Exercise both ends of the routed batch dispatch. Replace the
            // leader catalog after the caller issues its fence, before proposal.
            const writes = test_owner_root.antfly_sources.table_writes;
            const types = @import("antfly_local_sources").storage_db_types;
            const Probe = struct {
                source: *writes.ProvisionedTableWriteSource,
                catalog: *metadata_api.AdminSnapshot,
                replace: bool = false,
                accepted: usize = 0,
                fn unbound(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: types.BatchRequest) !void {
                    return error.UnexpectedUnfencedDecision;
                }
                fn routed(raw: *anyopaque, a: std.mem.Allocator, route: metadata_api.CatalogRouteFence, table: []const u8, req: types.BatchRequest, cancel: types.CancellationToken) !void {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    try std.testing.expectEqual(@as(u64, 2), route.route.group_id);
                    try std.testing.expect(req.transaction.? == .resolve);
                    try std.testing.expectEqual(metadata_api.CatalogRouteFence.decision_protocol, route.protocol);
                    const bytes = try std.json.Stringify.valueAlloc(a, route, .{});
                    defer a.free(bytes);
                    const wire = try std.json.parseFromSlice(metadata_api.CatalogRouteFence, a, bytes, .{});
                    defer wire.deinit();
                    try std.testing.expect(wire.value.protocol != metadata_api.catalog_route_fence_protocol_current);
                    if (self.replace) self.catalog.status.metadata_incarnation = @splat(7);
                    var admitted = try self.source.acquireProposalAdmission(a, table, route, std.math.maxInt(u64), cancel, .decision);
                    defer admitted.deinit();
                    self.accepted += 1;
                }
            };
            var owner = writes.ProvisionedTableWriteSource.init("unused", source);
            defer owner.deinit();
            var probe: Probe = .{ .source = &owner, .catalog = &snapshot };
            _ = owner.withReplicatedBatcher(.{ .ptr = &probe, .vtable = &.{ .batch_group = Probe.unbound, .batch_group_local = Probe.unbound, .batch_group_routed_with_cancellation = Probe.routed } });
            try std.testing.expect((try owner.source().txnResolveGroupLocalWithCancellation(std.testing.allocator, 2, "rows", @splat(1), .committed, 1, decision, .write, .none)) != null);
            probe.replace = true;
            try std.testing.expectError(error.DecisionNotProposed, owner.source().txnResolveGroupLocalWithCancellation(std.testing.allocator, 2, "rows", @splat(1), .committed, 1, decision, .write, .none));
            try std.testing.expectEqual(@as(usize, 1), probe.accepted);
            // The stale route can be retried for a fresh BEGIN. Ordinary
            // mutations must retain the original topology error.
            try std.testing.expectError(error.TopologyChanged, validateRaftDecision(source, "rows", fence, source.budget(null)));
            try std.testing.expectError(error.GroupLeaderUnavailable, validateRaftBegin(source, "rows", fence, epoch, source.budget(null)));
            try std.testing.expectError(error.GroupLeaderUnavailable, validateRaftBegin(source, "rows", fence, epoch +% 1, source.budget(null)));
            try std.testing.expectError(error.GroupLeaderUnavailable, validateRaftBegin(source, "rows", fence, epoch, source.budget(0)));
            try std.testing.expectError(error.CatalogRoutingSnapshotTimeout, validateRaftDecision(source, "rows", fence, source.budget(0)));
            try std.testing.expectError(error.GroupLeaderUnavailable, owner.acquireProposalAdmission(std.testing.allocator, "rows", fence, std.math.maxInt(u64), .none, .begin));
            try std.testing.expectError(error.TopologyChanged, owner.acquireProposalAdmission(std.testing.allocator, "rows", fence, std.math.maxInt(u64), .none, .ordinary));
            // The kernel owner validates under its writer lease. The changed
            // outer catalog catches a redundant check before this handoff.
            const Local = struct {
                epoch: u64,
                calls: usize = 0,

                fn resolve(raw: *anyopaque, _: std.mem.Allocator, group: u64, _: []const u8, _: types.TxnId, _: types.TxnStatus, _: u64, observed: u64, _: types.SyncLevel, cancellation: types.CancellationToken) !?void {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    try std.testing.expectEqual(self.epoch, observed);
                    try std.testing.expectEqual(@as(u64, 2), group);
                    try std.testing.expect(cancellation.ptr == raw);
                    self.calls += 1;
                    return {};
                }
            };
            var local: Local = .{ .epoch = decision };
            var delegated = writes.ProvisionedTableWriteSource.init("unused", source);
            defer delegated.deinit();
            const token: types.CancellationToken = .{ .ptr = &local };
            _ = delegated.withLocalWriteSource(.{ .ptr = &local, .validates_local_decision_route = true, .vtable = &.{ .batch = undefined, .txn_resolve_group_local_with_cancellation = Local.resolve } });
            try std.testing.expect((try delegated.source().txnResolveGroupLocalWithCancellation(std.testing.allocator, 2, "rows", @splat(1), .aborted, 0, decision, .write, token)) != null);
            delegated.local_write_source.?.validates_local_decision_route = false;
            try std.testing.expectError(error.DecisionNotProposed, delegated.source().txnResolveGroupLocalWithCancellation(std.testing.allocator, 2, "rows", @splat(1), .aborted, 0, decision, .write, token));
            try std.testing.expectEqual(@as(usize, 1), local.calls);
            const CancelWait = struct {
                calls: usize = 0,
                fn check(ptr: *const anyopaque) !void {
                    const self: *@This() = @ptrCast(@alignCast(@constCast(ptr)));
                    self.calls += 1;
                    if (self.calls > 1) return error.Canceled;
                }
            };
            var waiting: CancelWait = .{};
            delegated.testingMarkGroupOperationActive("rows", 2);
            try std.testing.expectError(error.Canceled, delegated.source().txnResolveGroupLocalWithCancellation(std.testing.allocator, 2, "rows", @splat(1), .aborted, 0, decision, .write, .{ .ptr = &waiting, .check_fn = CancelWait.check }));
            try std.testing.expectEqual(@as(usize, 0), delegated.testingGroupOperationWaiterCount("rows", 2));
            try std.testing.expectEqual(@as(usize, 1), local.calls);
            try std.testing.expectError(error.TopologyChanged, validateTransactionEpoch(std.testing.allocator, source, "rows", decision, true));
            try validateTransactionTopologyEpoch(std.testing.allocator, source, "rows", epoch);
            snapshot.status.metadata_incarnation = null;
            inline for (std.meta.tags(@import("../metadata/online_merge.zig").Phase)) |phase| {
                merges[0] = initial;
                merges[0].online.?.phase = phase;
                if (phase != .admit and phase != .publish) {
                    merges[0].online.?.certificate = .{ .cut = .{ .namespace = initial.online.?.scope.fence.namespace, .applied_index = 19, .retained_start = 11 }, .objects = 1, .content_bytes = 100, .schema_manifest_digest = @splat(2), .ordered_content_digest = @splat(3) };
                    merges[0].online.?.acknowledged = 11;
                }
                if (phase == .final_tail or phase == .cutover or phase == .release or phase == .complete) {
                    merges[0].online.?.final_sequence = 11;
                    merges[0].online.?.final_applied_index = 25;
                    merges[0].online.?.final_cut_digest = @splat(9);
                }
                if (phase == .complete) merges[0].phase = .finalized;
                if (phase == .cancelled) merges[0].phase = .rolled_back;
                try merges[0].online.?.validateRecord(merges[0]);
                switch (phase) {
                    .release => {
                        var published = [_]metadata_table_manager.RangeRecord{ranges[1]};
                        published[0].start_key = ranges[0].start_key;
                        snapshot.ranges = &published;
                        defer snapshot.ranges = &ranges;

                        try std.testing.expectError(error.TopologyChanged, validateTransactionTopologyEpoch(std.testing.allocator, source, "rows", epoch));
                        var routing = (try transactionRoutingSnapshot(std.testing.allocator, source, "rows")).?;
                        defer routing.deinit(std.testing.allocator);
                        try validateTransactionTopologyEpoch(std.testing.allocator, source, "rows", routing.topology_epoch);
                        try std.testing.expectEqual(@as(?u64, 3), routing.resolveGroupForKey("a"));
                        try std.testing.expectEqual(@as(?u64, 3), routing.resolveGroupForKey("z"));
                    },
                    .admit, .publish, .snapshot, .tail, .complete, .cancelled => {
                        try validateTransactionTopologyStable(source, "rows");
                        try validateTransactionTopologyEpoch(std.testing.allocator, source, "rows", epoch);
                        var routing = (try transactionRoutingSnapshot(std.testing.allocator, source, "rows")).?;
                        defer routing.deinit(std.testing.allocator);
                        try std.testing.expectEqual(epoch, routing.topology_epoch);
                        try std.testing.expectEqual(@as(?u64, 2), routing.resolveGroupForKey("a"));
                        try std.testing.expectEqual(@as(?u64, 3), routing.resolveGroupForKey("z"));
                    },
                    else => {
                        try std.testing.expectError(error.TopologyChanged, validateTransactionTopologyStable(source, "rows"));
                        try std.testing.expectError(error.TopologyChanged, transactionTopologyEpoch(std.testing.allocator, source, "rows"));
                        try std.testing.expectError(error.TopologyChanged, validateTransactionTopologyEpoch(std.testing.allocator, source, "rows", epoch));
                        try std.testing.expectError(error.TopologyChanged, transactionRoutingSnapshot(std.testing.allocator, source, "rows"));
                    },
                }
            }
            merges[0] = initial;
            merges[0].online = null;
            try std.testing.expectError(error.TopologyChanged, validateTransactionTopologyStable(source, "rows"));
            merges[0] = initial;
            merges[0].online.?.scope.fence.transition_id += 1;
            try std.testing.expectError(error.TopologyChanged, validateTransactionTopologyStable(source, "rows"));
            merges[0] = initial;
            merges[0].online.?.phase = .snapshot; // No immutable certificate.
            try std.testing.expectError(error.TopologyChanged, validateTransactionTopologyStable(source, "rows"));
            merges[0] = initial;
            ranges[0].end_key = "n";
            ranges[1].start_key = "n";
            try std.testing.expectError(error.TopologyChanged, validateTransactionTopologyEpoch(std.testing.allocator, source, "rows", epoch));
            var splits = [_]metadata_transition_state.SplitTransitionRecord{.{ .transition_id = 10, .attempt_epoch = 1, .source_group_id = 2, .destination_group_id = 4, .table_contract = .{ .table_id = 1, .table_name = "rows" } }};
            snapshot.split_transitions = &splits;
            try std.testing.expectError(error.TopologyChanged, validateTransactionTopologyStable(source, "rows"));
        }

        test "catalog source resolves a single-range table group" {
            const FakeCatalog = struct {
                fn iface() CatalogSource {
                    return .{
                        .ptr = undefined,
                        .vtable = &.{
                            .admin_snapshot = adminSnapshot,
                            .free_admin_snapshot = freeAdminSnapshot,
                            .routing_snapshot = TestAdminRoutingAdapter(adminSnapshot, freeAdminSnapshot).routingSnapshot,
                            .linearizable_routing_snapshot = TestAdminRoutingAdapter(adminSnapshot, freeAdminSnapshot).linearizableSnapshot,
                            .free_routing_snapshot = TestAdminRoutingAdapter(adminSnapshot, freeAdminSnapshot).freeRoutingSnapshot,
                        },
                    };
                }

                fn adminSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
                    return .{
                        .status = .{ .metadata_group_id = 1, .metrics = .{} },
                        .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{ .table_id = 7, .name = "docs", .placement_role = "data" }})[0..]),
                        .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{.{ .group_id = 7001, .table_id = 7, .start_key = "", .end_key = null }})[0..]),
                        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                        .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                        .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
                    };
                }

                fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
            };

            const group_id = (try resolveSingleRangeGroup(std.testing.allocator, FakeCatalog.iface(), "docs")).?;
            try std.testing.expectEqual(@as(u64, 7001), group_id);
        }

        test "catalog source resolves groups by key and span" {
            const FakeCatalog = struct {
                fn iface() CatalogSource {
                    return .{
                        .ptr = undefined,
                        .vtable = &.{
                            .admin_snapshot = adminSnapshot,
                            .free_admin_snapshot = freeAdminSnapshot,
                            .routing_snapshot = TestAdminRoutingAdapter(adminSnapshot, freeAdminSnapshot).routingSnapshot,
                            .linearizable_routing_snapshot = TestAdminRoutingAdapter(adminSnapshot, freeAdminSnapshot).linearizableSnapshot,
                            .free_routing_snapshot = TestAdminRoutingAdapter(adminSnapshot, freeAdminSnapshot).freeRoutingSnapshot,
                        },
                    };
                }

                fn adminSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
                    return .{
                        .status = .{ .metadata_group_id = 1, .metrics = .{} },
                        .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{ .table_id = 7, .name = "docs", .placement_role = "data" }})[0..]),
                        .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{
                            .{ .group_id = 7001, .table_id = 7, .start_key = "", .end_key = "doc:m" },
                            .{ .group_id = 7002, .table_id = 7, .start_key = "doc:m", .end_key = null },
                        })[0..]),
                        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                        .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                        .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
                    };
                }

                fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
            };

            try std.testing.expectEqual(@as(u64, 7001), (try resolveGroupForKey(std.testing.allocator, FakeCatalog.iface(), "docs", "doc:a")).?);
            try std.testing.expectEqual(@as(u64, 7002), (try resolveGroupForKey(std.testing.allocator, FakeCatalog.iface(), "docs", "doc:z")).?);

            const groups = try resolveGroupsForSpan(std.testing.allocator, FakeCatalog.iface(), "docs", "doc:b", "doc:z");
            defer std.testing.allocator.free(groups);
            try std.testing.expectEqual(@as(usize, 2), groups.len);
            try std.testing.expectEqual(@as(u64, 7001), groups[0]);
            try std.testing.expectEqual(@as(u64, 7002), groups[1]);
        }

        test "span routing uses compact catalog snapshot when available" {
            const TestState = struct {
                freed: bool = false,
                routing_calls: usize = 0,
            };
            const FakeCatalog = struct {
                const tables = [_]metadata_table_manager.TableRecord{
                    .{ .table_id = 7, .name = "docs", .placement_role = "data" },
                };
                const ranges = [_]metadata_table_manager.RangeRecord{
                    .{ .group_id = 7001, .table_id = 7, .start_key = "", .end_key = null },
                };

                fn iface(state: *TestState) CatalogSource {
                    return .{
                        .ptr = state,
                        .vtable = &.{
                            .admin_snapshot = adminSnapshot,
                            .free_admin_snapshot = freeAdminSnapshot,
                            .routing_snapshot = routingSnapshot,
                            .linearizable_routing_snapshot = routingSnapshot,
                            .free_routing_snapshot = freeRoutingSnapshot,
                        },
                    };
                }

                fn adminSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
                    return error.AdminSnapshotUsedForRouting;
                }

                fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}

                fn routingSnapshot(ptr: *anyopaque, _: ?u64) !metadata_api.CatalogRoutingSnapshot {
                    const state: *TestState = @ptrCast(@alignCast(ptr));
                    state.routing_calls += 1;
                    return .{
                        .tables = @constCast(tables[0..]),
                        .ranges = @constCast(ranges[0..]),
                    };
                }

                fn freeRoutingSnapshot(ptr: *anyopaque, _: *metadata_api.CatalogRoutingSnapshot) void {
                    const state: *TestState = @ptrCast(@alignCast(ptr));
                    state.freed = true;
                }
            };

            var state = TestState{};
            var found = try resolveGroupsForSpanWithDeadline(
                std.testing.allocator,
                try FakeCatalog.iface(&state).routingSource(),
                "docs",
                "",
                "",
                null,
            );
            defer found.deinit(std.testing.allocator);
            switch (found) {
                .found => |plan| {
                    try std.testing.expectEqual(@as(u64, 7), plan.table_id);
                    try std.testing.expectEqual(@as(usize, 1), plan.groups.len);
                    try std.testing.expectEqual(@as(u64, 7001), plan.groups[0].group_id);
                    try std.testing.expectEqual(CatalogIdentityNamespace{
                        .table_id = 7,
                        .shard_id = 7001,
                        .range_id = 7001,
                    }, plan.groups[0].identity_namespace);
                },
                else => return error.TestUnexpectedResult,
            }
            try std.testing.expect(state.freed);
            try std.testing.expectEqual(@as(usize, 1), state.routing_calls);

            const not_found = try resolveGroupsForSpanWithDeadline(
                std.testing.allocator,
                try FakeCatalog.iface(&state).routingSource(),
                "missing",
                "",
                "",
                null,
            );
            try std.testing.expectEqual(ResolveGroupsResult.not_found, not_found);
        }

        test "descriptor projection never sources physical config from compact routing records" {
            const State = struct { admin_calls: usize = 0, routing_calls: usize = 0 };
            const FakeCatalog = struct {
                const full_tables = [_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "docs",
                    .schema_json = "{\"type\":\"object\"}",
                    .indexes_json = "{\"full_text_index_v0\":{\"type\":\"full_text\"}}",
                    .placement_role = "data",
                    .storage = .{ .dense_embeddings = .vector_store },
                }};
                const compact_tables = [_]metadata_table_manager.TableRecord{.{ .table_id = 7, .name = "docs" }};
                const ranges = [_]metadata_table_manager.RangeRecord{.{
                    .group_id = 7001,
                    .table_id = 7,
                    .range_id = 71,
                    .start_key = "",
                    .end_key = null,
                    .doc_identity_shard_id = 17,
                    .doc_identity_range_id = 71,
                }};

                fn iface(state: *State) CatalogSource {
                    return .{ .ptr = state, .vtable = &.{
                        .admin_snapshot = adminSnapshot,
                        .free_admin_snapshot = freeAdminSnapshot,
                        .routing_snapshot = routingSnapshot,
                        .linearizable_routing_snapshot = routingSnapshot,
                        .free_routing_snapshot = freeRoutingSnapshot,
                    } };
                }

                fn routingSnapshot(ptr: *anyopaque, _: ?u64) !metadata_api.CatalogRoutingSnapshot {
                    const state: *State = @ptrCast(@alignCast(ptr));
                    state.routing_calls += 1;
                    return .{
                        .tables = @constCast(compact_tables[0..]),
                        .ranges = @constCast(ranges[0..]),
                    };
                }

                fn freeRoutingSnapshot(_: *anyopaque, _: *metadata_api.CatalogRoutingSnapshot) void {}

                fn adminSnapshot(ptr: *anyopaque) !metadata_api.AdminSnapshot {
                    const state: *State = @ptrCast(@alignCast(ptr));
                    state.admin_calls += 1;
                    return .{
                        .status = .{ .metadata_group_id = 1, .metrics = .{} },
                        .tables = @constCast(full_tables[0..]),
                        .ranges = @constCast(ranges[0..]),
                        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                        .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                        .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
                    };
                }

                fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
            };

            var state: State = .{};
            var projection = (try tableGroupDescriptorProjection(
                std.testing.allocator,
                FakeCatalog.iface(&state),
                "docs",
                7001,
                null,
            )).?;
            defer projection.deinit(std.testing.allocator);
            try std.testing.expectEqual(@as(usize, 1), state.admin_calls);
            try std.testing.expectEqual(@as(usize, 0), state.routing_calls);
            try std.testing.expectEqualStrings("{\"type\":\"object\"}", projection.schema_json);
            try std.testing.expectEqualStrings(
                "{\"full_text_index_v0\":{\"type\":\"full_text\"}}",
                projection.indexes_json,
            );
            try std.testing.expectEqual(.vector_store, projection.table_storage.?.dense_embeddings);
            try std.testing.expectEqual(@as(u64, 17), projection.doc_identity_shard_id);
            try std.testing.expectEqual(@as(u64, 71), projection.doc_identity_range_id);
        }

        test "descriptor projection resolves a staged split destination from its transition contract" {
            const FakeCatalog = struct {
                const tables = [_]metadata_table_manager.TableRecord{
                    .{ .table_id = 7, .name = "docs", .schema_json = "{\"type\":\"object\"}", .indexes_json = "{}", .placement_role = "data" },
                };
                const ranges = [_]metadata_table_manager.RangeRecord{
                    .{ .group_id = 7001, .table_id = 7, .start_key = "", .end_key = null },
                };
                const split_transitions = [_]metadata_transition_state.SplitTransitionRecord{.{
                    .transition_id = 99,
                    .attempt_epoch = 1,
                    .source_group_id = 7001,
                    .destination_group_id = 7002,
                    .table_contract = .{
                        .table_id = 7,
                        .table_name = "docs",
                        .schema_json = "{\"type\":\"object\"}",
                        .indexes_json = "{}",
                        .source_identity = .{ .shard_id = 71, .range_id = 72 },
                        .target_identity = .{ .shard_id = 71, .range_id = 72 },
                    },
                }};

                fn iface() CatalogSource {
                    return .{
                        .ptr = undefined,
                        .vtable = &.{
                            .admin_snapshot = adminSnapshot,
                            .free_admin_snapshot = freeAdminSnapshot,
                            .routing_snapshot = routingSnapshot,
                            .linearizable_routing_snapshot = routingSnapshot,
                            .free_routing_snapshot = freeRoutingSnapshot,
                        },
                    };
                }

                fn routingSnapshot(_: *anyopaque, _: ?u64) !metadata_api.CatalogRoutingSnapshot {
                    return .{
                        .tables = @constCast(tables[0..]),
                        .ranges = @constCast(ranges[0..]),
                    };
                }

                fn freeRoutingSnapshot(_: *anyopaque, _: *metadata_api.CatalogRoutingSnapshot) void {}

                fn adminSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
                    return .{
                        .status = .{ .metadata_group_id = 1, .metrics = .{} },
                        .tables = @constCast(tables[0..]),
                        .ranges = @constCast(ranges[0..]),
                        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                        .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                        .split_transitions = @constCast(split_transitions[0..]),
                        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
                    };
                }

                fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
            };

            var projection = (try tableGroupDescriptorProjection(
                std.testing.allocator,
                FakeCatalog.iface(),
                "docs",
                7002,
                null,
            )).?;
            defer projection.deinit(std.testing.allocator);
            try std.testing.expectEqual(@as(u64, 7), projection.table_id);
            try std.testing.expectEqual(@as(u64, 71), projection.doc_identity_shard_id);
            try std.testing.expectEqual(@as(u64, 72), projection.doc_identity_range_id);
            try std.testing.expectEqualStrings("{\"type\":\"object\"}", projection.schema_json);
            try std.testing.expectEqualStrings("{}", projection.indexes_json);
        }

        test "routing session pins every table without consulting admin state" {
            const TestState = struct {
                admin_calls: usize = 0,
                linearizable_calls: usize = 0,
                frees: usize = 0,
            };
            const FakeCatalog = struct {
                const tables = [_]metadata_table_manager.TableRecord{
                    .{ .table_id = 7, .name = "docs" },
                    .{ .table_id = 8, .name = "authors" },
                };
                const ranges = [_]metadata_table_manager.RangeRecord{
                    .{ .group_id = 7001, .range_id = 71, .table_id = 7, .start_key = "", .end_key = "m", .doc_identity_shard_id = 17, .doc_identity_range_id = 71 },
                    .{ .group_id = 7002, .range_id = 72, .table_id = 7, .start_key = "m", .end_key = "t", .doc_identity_shard_id = 17, .doc_identity_range_id = 72 },
                    .{ .group_id = 7003, .range_id = 73, .table_id = 7, .start_key = "t", .doc_identity_shard_id = 17, .doc_identity_range_id = 73 },
                    .{ .group_id = 8001, .range_id = 81, .table_id = 8, .start_key = "", .doc_identity_shard_id = 18, .doc_identity_range_id = 81 },
                };

                fn iface(state: *TestState) CatalogSource {
                    return .{ .ptr = state, .vtable = &.{
                        .admin_snapshot = adminSnapshot,
                        .free_admin_snapshot = freeAdminSnapshot,
                        .routing_snapshot = linearizableRoutingSnapshot,
                        .linearizable_routing_snapshot = linearizableRoutingSnapshot,
                        .free_routing_snapshot = freeRoutingSnapshot,
                    } };
                }

                fn adminSnapshot(ptr: *anyopaque) !metadata_api.AdminSnapshot {
                    const state: *TestState = @ptrCast(@alignCast(ptr));
                    state.admin_calls += 1;
                    return error.AdminSnapshotUsedForRouting;
                }

                fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}

                fn linearizableRoutingSnapshot(ptr: *anyopaque, _: ?u64) !metadata_api.CatalogRoutingSnapshot {
                    const state: *TestState = @ptrCast(@alignCast(ptr));
                    state.linearizable_calls += 1;
                    return .{
                        .metadata_group_id = 1,
                        .catalog_revision = 9,
                        .tables = @constCast(tables[0..]),
                        .ranges = @constCast(ranges[0..]),
                    };
                }

                fn freeRoutingSnapshot(ptr: *anyopaque, _: *metadata_api.CatalogRoutingSnapshot) void {
                    const state: *TestState = @ptrCast(@alignCast(ptr));
                    state.frees += 1;
                }
            };

            var state = TestState{};
            var session = try RoutingSession.init(std.testing.allocator, FakeCatalog.iface(&state), null);
            defer session.deinit();
            const source = session.catalog();
            const identity = (try source.vtable.route_identity.?(source.ptr, "authors", 8001)).?;
            try std.testing.expectEqual(@as(u64, 8), identity.table_id);
            try std.testing.expectEqual(@as(u64, 18), identity.shard_id);
            const fence = (try source.vtable.route_fence.?(source.ptr, 8001)).?;
            try std.testing.expectEqual(@as(u64, 8), fence.table_id);
            try std.testing.expectEqual(@as(u64, 81), fence.route.identity_namespace.range_id);
            var selected = try session.documentKeyRoutes(std.testing.allocator, "docs", &.{ "a", "z", "a" }, null);
            defer selected.span.deinit(std.testing.allocator);
            defer std.testing.allocator.free(selected.key_groups);
            try std.testing.expectEqualSlices(u64, &.{ 7001, 7003 }, selected.span.group_ids);
            try std.testing.expectEqualSlices(u64, &.{ 7001, 7003, 7001 }, selected.key_groups);
            try std.testing.expectEqual(@as(u64, 9), selected.span.catalog_revision);
            var boundaries = try session.documentKeyRoutes(std.testing.allocator, "docs", &.{ "m", "t" }, null);
            defer boundaries.span.deinit(std.testing.allocator);
            defer std.testing.allocator.free(boundaries.key_groups);
            try std.testing.expectEqualSlices(u64, &.{ 7002, 7003 }, boundaries.key_groups);
            try std.testing.expectEqual(@as(usize, 0), state.admin_calls);
            try std.testing.expectEqual(@as(usize, 1), state.linearizable_calls);
        }

        test "routing session validates a pinned selection against current topology" {
            const TestState = struct {
                eventual_calls: usize = 0,
                linearizable_calls: usize = 0,
                publish_current: bool = false,
            };
            const FakeCatalog = struct {
                const tables = [_]metadata_table_manager.TableRecord{.{ .table_id = 7, .name = "docs" }};
                const eventual_ranges = [_]metadata_table_manager.RangeRecord{.{ .group_id = 7001, .range_id = 71, .table_id = 7, .start_key = "" }};
                const current_ranges = [_]metadata_table_manager.RangeRecord{.{ .group_id = 7002, .range_id = 72, .table_id = 7, .start_key = "" }};

                fn iface(state: *TestState) CatalogSource {
                    return .{ .ptr = state, .vtable = &.{
                        .admin_snapshot = adminSnapshot,
                        .free_admin_snapshot = freeAdminSnapshot,
                        .routing_snapshot = eventualSnapshot,
                        .linearizable_routing_snapshot = linearizableSnapshot,
                        .free_routing_snapshot = freeRoutingSnapshot,
                    } };
                }

                fn adminSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
                    return error.AdminSnapshotUsedForRouting;
                }

                fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}

                fn eventualSnapshot(ptr: *anyopaque, _: ?u64) !metadata_api.CatalogRoutingSnapshot {
                    const state: *TestState = @ptrCast(@alignCast(ptr));
                    state.eventual_calls += 1;
                    return .{
                        .metadata_group_id = 1,
                        .catalog_revision = if (state.publish_current) 10 else 9,
                        .tables = @constCast(tables[0..]),
                        .ranges = if (state.publish_current)
                            @constCast(current_ranges[0..])
                        else
                            @constCast(eventual_ranges[0..]),
                    };
                }

                fn linearizableSnapshot(ptr: *anyopaque, _: ?u64) !metadata_api.CatalogRoutingSnapshot {
                    const state: *TestState = @ptrCast(@alignCast(ptr));
                    state.linearizable_calls += 1;
                    return .{
                        .metadata_group_id = 1,
                        .catalog_revision = 10,
                        .tables = @constCast(tables[0..]),
                        .ranges = @constCast(current_ranges[0..]),
                    };
                }

                fn freeRoutingSnapshot(_: *anyopaque, _: *metadata_api.CatalogRoutingSnapshot) void {}
            };

            var state = TestState{};
            var session = try RoutingSession.initForRoute(
                std.testing.allocator,
                FakeCatalog.iface(&state),
                "docs",
                .all_ranges,
                null,
            );
            defer session.deinit();
            const source = session.catalog();
            var pinned = try routedSpanSnapshot(std.testing.allocator, source, "docs", "", "");
            defer pinned.deinit(std.testing.allocator);
            try std.testing.expectEqualSlices(u64, &.{7001}, pinned.group_ids);
            try std.testing.expect((try source.vtable.route_identity.?(source.ptr, "docs", 7002)) == null);
            try std.testing.expect((try source.vtable.route_fence.?(source.ptr, 7002)) == null);
            try std.testing.expectError(
                error.CatalogProjectionRefreshRequired,
                resolveCatalogRoute(std.testing.allocator, source, "docs", .{ .group = 7002 }, source.budget(null)),
            );
            try std.testing.expectEqual(@as(usize, 0), state.linearizable_calls);
            state.publish_current = true;
            try std.testing.expectError(
                error.TopologyChanged,
                validatePinnedTopologyEpoch(std.testing.allocator, source, "docs", pinned.topology_epoch),
            );
            try std.testing.expectEqual(@as(usize, 2), state.eventual_calls);
            try std.testing.expectEqual(@as(usize, 0), state.linearizable_calls);
        }

        test "span routing confirms eventual misses with a linearizable compact snapshot" {
            const TestState = struct {
                eventual_calls: usize = 0,
                linearizable_calls: usize = 0,
                frees: usize = 0,
            };
            const FakeCatalog = struct {
                const tables = [_]metadata_table_manager.TableRecord{
                    .{ .table_id = 11, .name = "new-table", .placement_role = "data" },
                };
                const ranges = [_]metadata_table_manager.RangeRecord{
                    .{ .group_id = 11001, .table_id = 11, .range_id = 17, .start_key = "", .end_key = null },
                };

                fn iface(state: *TestState) CatalogSource {
                    return .{ .ptr = state, .vtable = &.{
                        .admin_snapshot = adminSnapshot,
                        .free_admin_snapshot = freeAdminSnapshot,
                        .routing_snapshot = routingSnapshot,
                        .linearizable_routing_snapshot = linearizableRoutingSnapshot,
                        .free_routing_snapshot = freeRoutingSnapshot,
                    } };
                }

                fn adminSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
                    return error.AdminSnapshotUsedForRouting;
                }

                fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}

                fn routingSnapshot(ptr: *anyopaque, _: ?u64) !metadata_api.CatalogRoutingSnapshot {
                    const state: *TestState = @ptrCast(@alignCast(ptr));
                    state.eventual_calls += 1;
                    return .{ .catalog_revision = 4, .tables = &.{}, .ranges = &.{} };
                }

                fn linearizableRoutingSnapshot(ptr: *anyopaque, _: ?u64) !metadata_api.CatalogRoutingSnapshot {
                    const state: *TestState = @ptrCast(@alignCast(ptr));
                    state.linearizable_calls += 1;
                    return .{
                        .catalog_revision = 5,
                        .tables = @constCast(tables[0..]),
                        .ranges = @constCast(ranges[0..]),
                    };
                }

                fn freeRoutingSnapshot(ptr: *anyopaque, _: *metadata_api.CatalogRoutingSnapshot) void {
                    const state: *TestState = @ptrCast(@alignCast(ptr));
                    state.frees += 1;
                }
            };

            var state = TestState{};
            var result = try resolveGroupsForSpanWithDeadline(
                std.testing.allocator,
                try FakeCatalog.iface(&state).routingSource(),
                "new-table",
                "",
                "",
                null,
            );
            defer result.deinit(std.testing.allocator);
            switch (result) {
                .found => |plan| {
                    try std.testing.expectEqual(@as(u64, 5), plan.catalog_revision);
                    try std.testing.expectEqual(@as(u64, 11001), plan.groups[0].group_id);
                    try std.testing.expectEqual(@as(u64, 17), plan.groups[0].identity_namespace.range_id);
                },
                else => return error.TestUnexpectedResult,
            }
            try std.testing.expectEqual(@as(usize, 1), state.eventual_calls);
            try std.testing.expectEqual(@as(usize, 1), state.linearizable_calls);
            try std.testing.expectEqual(@as(usize, 2), state.frees);
        }

        test "route resolver confirms a table-present range miss linearly" {
            const TestState = struct {
                eventual_calls: usize = 0,
                linearizable_calls: usize = 0,
                frees: usize = 0,
            };
            const FakeCatalog = struct {
                const tables = [_]metadata_table_manager.TableRecord{
                    .{ .table_id = 12, .name = "docs", .placement_role = "data" },
                };
                const eventual_ranges = [_]metadata_table_manager.RangeRecord{
                    .{ .group_id = 12001, .table_id = 12, .start_key = "", .end_key = "doc:m" },
                };
                const authoritative_ranges = [_]metadata_table_manager.RangeRecord{
                    .{ .group_id = 12001, .table_id = 12, .start_key = "", .end_key = "doc:m" },
                    .{ .group_id = 12002, .table_id = 12, .range_id = 22, .start_key = "doc:m", .end_key = null },
                };

                fn iface(state: *TestState) CatalogSource {
                    return .{ .ptr = state, .vtable = &.{
                        .admin_snapshot = adminSnapshot,
                        .free_admin_snapshot = freeAdminSnapshot,
                        .routing_snapshot = routingSnapshot,
                        .linearizable_routing_snapshot = linearizableRoutingSnapshot,
                        .free_routing_snapshot = freeRoutingSnapshot,
                    } };
                }

                fn adminSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
                    return error.AdminSnapshotUsedForRouting;
                }

                fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}

                fn routingSnapshot(ptr: *anyopaque, _: ?u64) !metadata_api.CatalogRoutingSnapshot {
                    const state: *TestState = @ptrCast(@alignCast(ptr));
                    state.eventual_calls += 1;
                    return .{
                        .catalog_revision = 8,
                        .tables = @constCast(tables[0..]),
                        .ranges = @constCast(eventual_ranges[0..]),
                    };
                }

                fn linearizableRoutingSnapshot(ptr: *anyopaque, _: ?u64) !metadata_api.CatalogRoutingSnapshot {
                    const state: *TestState = @ptrCast(@alignCast(ptr));
                    state.linearizable_calls += 1;
                    return .{
                        .catalog_revision = 9,
                        .tables = @constCast(tables[0..]),
                        .ranges = @constCast(authoritative_ranges[0..]),
                    };
                }

                fn freeRoutingSnapshot(ptr: *anyopaque, _: *metadata_api.CatalogRoutingSnapshot) void {
                    const state: *TestState = @ptrCast(@alignCast(ptr));
                    state.frees += 1;
                }
            };

            var state = TestState{};
            try std.testing.expectEqual(
                @as(?u64, 12002),
                try resolveGroupForKeyUntil(
                    std.testing.allocator,
                    FakeCatalog.iface(&state),
                    "docs",
                    "doc:z",
                    platform_time.monotonicNs() + std.time.ns_per_s,
                ),
            );
            try std.testing.expectEqual(@as(usize, 1), state.eventual_calls);
            try std.testing.expectEqual(@as(usize, 1), state.linearizable_calls);
            try std.testing.expectEqual(@as(usize, 2), state.frees);
        }

        test "eventual span routing distinguishes snapshot timeout" {
            const FakeCatalog = struct {
                fn iface() CatalogSource {
                    return .{
                        .ptr = undefined,
                        .vtable = &.{
                            .admin_snapshot = adminSnapshot,
                            .free_admin_snapshot = freeAdminSnapshot,
                            .routing_snapshot = routingSnapshot,
                            .linearizable_routing_snapshot = routingSnapshot,
                            .free_routing_snapshot = freeRoutingSnapshot,
                        },
                    };
                }

                fn adminSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
                    return error.AdminSnapshotUsedForRouting;
                }

                fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}

                fn routingSnapshot(_: *anyopaque, deadline_ns: ?u64) !metadata_api.CatalogRoutingSnapshot {
                    try std.testing.expect(deadline_ns != null);
                    return error.CatalogRoutingSnapshotTimeout;
                }

                fn freeRoutingSnapshot(_: *anyopaque, _: *metadata_api.CatalogRoutingSnapshot) void {}
            };

            const result = try resolveGroupsForSpanEventually(
                std.testing.allocator,
                FakeCatalog.iface(),
                "docs",
                "",
                "",
                std.time.ns_per_s,
                1,
            );
            try std.testing.expectEqual(ResolveGroupsResult.timed_out, result);
        }

        test "await route observes delayed publication without a polling sleep" {
            const State = struct {
                published: bool = false,
                token: u64 = 1,
                waits: usize = 0,
                frees: usize = 0,
            };
            const FakeCatalog = struct {
                const tables = [_]metadata_table_manager.TableRecord{
                    .{ .table_id = 21, .name = "docs", .placement_role = "data" },
                };
                const ranges = [_]metadata_table_manager.RangeRecord{
                    .{ .group_id = 21001, .table_id = 21, .start_key = "", .end_key = null },
                };

                fn iface(state: *State) CatalogSource {
                    return .{ .ptr = state, .vtable = &.{
                        .admin_snapshot = adminSnapshot,
                        .free_admin_snapshot = freeAdminSnapshot,
                        .routing_snapshot = routingSnapshot,
                        .linearizable_routing_snapshot = routingSnapshot,
                        .free_routing_snapshot = freeRoutingSnapshot,
                        .wait_for_routing_change = waitForChange,
                    } };
                }

                fn adminSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
                    return error.AdminSnapshotUsedForRouting;
                }

                fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}

                fn routingSnapshot(ptr: *anyopaque, _: ?u64) !metadata_api.CatalogRoutingSnapshot {
                    const state: *State = @ptrCast(@alignCast(ptr));
                    return .{
                        .catalog_revision = state.token,
                        .change_token = .{ .revision = state.token },
                        .tables = if (state.published) @constCast(tables[0..]) else &.{},
                        .ranges = if (state.published) @constCast(ranges[0..]) else &.{},
                    };
                }

                fn freeRoutingSnapshot(ptr: *anyopaque, _: *metadata_api.CatalogRoutingSnapshot) void {
                    const state: *State = @ptrCast(@alignCast(ptr));
                    state.frees += 1;
                }

                fn waitForChange(ptr: *anyopaque, observed: metadata_api.CatalogRoutingChangeToken, _: u64, _: u64) !CatalogChangeWaitResult {
                    const state: *State = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqual(state.token, observed.revision);
                    state.waits += 1;
                    state.published = true;
                    state.token += 1;
                    return .changed;
                }
            };

            var state = State{};
            var result = try awaitRoute(
                std.testing.allocator,
                try FakeCatalog.iface(&state).routingSource(),
                "docs",
                .all_ranges,
                platform_time.monotonicNs() + std.time.ns_per_s,
                50 * std.time.ns_per_ms,
            );
            defer result.deinit(std.testing.allocator);
            switch (result) {
                .found => |plan| try std.testing.expectEqual(@as(u64, 21001), plan.groups[0].group_id),
                else => return error.TestUnexpectedResult,
            }
            try std.testing.expectEqual(@as(usize, 1), state.waits);
            try std.testing.expectEqual(@as(usize, 3), state.frees);
        }

        test "await route distinguishes persistent absence from capture timeout" {
            const State = struct { waits: usize = 0 };
            const FakeCatalog = struct {
                fn iface(state: *State) CatalogSource {
                    return .{ .ptr = state, .vtable = &.{
                        .admin_snapshot = adminSnapshot,
                        .free_admin_snapshot = freeAdminSnapshot,
                        .routing_snapshot = routingSnapshot,
                        .linearizable_routing_snapshot = routingSnapshot,
                        .free_routing_snapshot = freeRoutingSnapshot,
                        .wait_for_routing_change = waitForChange,
                    } };
                }

                fn adminSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
                    return error.AdminSnapshotUsedForRouting;
                }

                fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}

                fn routingSnapshot(_: *anyopaque, _: ?u64) !metadata_api.CatalogRoutingSnapshot {
                    return .{ .tables = &.{}, .ranges = &.{} };
                }

                fn freeRoutingSnapshot(_: *anyopaque, _: *metadata_api.CatalogRoutingSnapshot) void {}

                fn waitForChange(ptr: *anyopaque, _: metadata_api.CatalogRoutingChangeToken, _: u64, _: u64) !CatalogChangeWaitResult {
                    const state: *State = @ptrCast(@alignCast(ptr));
                    state.waits += 1;
                    return .authoritative_absence;
                }
            };

            var state = State{};
            const result = try awaitRoute(
                std.testing.allocator,
                try FakeCatalog.iface(&state).routingSource(),
                "missing",
                .all_ranges,
                platform_time.monotonicNs() + std.time.ns_per_s,
                std.time.ns_per_ms,
            );
            try std.testing.expectEqual(AwaitRouteResult.publication_not_observed, result);
            try std.testing.expectEqual(@as(usize, 1), state.waits);
        }

        test "await route reports an expired pre-capture deadline as timed out" {
            const State = struct { snapshots: usize = 0 };
            const FakeCatalog = struct {
                fn iface(state: *State) CatalogSource {
                    return .{ .ptr = state, .vtable = &.{
                        .admin_snapshot = adminSnapshot,
                        .free_admin_snapshot = freeAdminSnapshot,
                        .routing_snapshot = routingSnapshot,
                        .linearizable_routing_snapshot = routingSnapshot,
                        .free_routing_snapshot = freeRoutingSnapshot,
                    } };
                }

                fn adminSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
                    return error.AdminSnapshotUsedForRouting;
                }

                fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}

                fn routingSnapshot(ptr: *anyopaque, _: ?u64) !metadata_api.CatalogRoutingSnapshot {
                    const state: *State = @ptrCast(@alignCast(ptr));
                    state.snapshots += 1;
                    return .{ .tables = &.{}, .ranges = &.{} };
                }

                fn freeRoutingSnapshot(_: *anyopaque, _: *metadata_api.CatalogRoutingSnapshot) void {}
            };

            var state = State{};
            const result = try awaitRoute(
                std.testing.allocator,
                try FakeCatalog.iface(&state).routingSource(),
                "missing",
                .all_ranges,
                platform_time.monotonicNs() -| 1,
                std.time.ns_per_ms,
            );
            try std.testing.expectEqual(AwaitRouteResult.timed_out, result);
            try std.testing.expectEqual(@as(usize, 0), state.snapshots);
        }

        test "catalog doc identity readiness checks table range health" {
            const alloc = std.testing.allocator;

            const TestState = struct {
                statuses: []const metadata_reconciler.MergedGroupStatus = &.{},
            };

            const FakeCatalog = struct {
                const tables = [_]metadata_table_manager.TableRecord{
                    .{ .table_id = 7, .name = "docs", .placement_role = "data" },
                    .{ .table_id = 8, .name = "other", .placement_role = "data" },
                };
                const ranges = [_]metadata_table_manager.RangeRecord{
                    .{ .group_id = 7001, .table_id = 7, .start_key = "", .end_key = "doc:m" },
                    .{ .group_id = 7002, .table_id = 7, .start_key = "doc:m", .end_key = null },
                    .{ .group_id = 8001, .table_id = 8, .start_key = "", .end_key = null },
                };

                fn iface(state: *TestState) CatalogSource {
                    return .{
                        .ptr = state,
                        .vtable = &.{
                            .admin_snapshot = adminSnapshot,
                            .free_admin_snapshot = freeAdminSnapshot,
                        },
                    };
                }

                fn adminSnapshot(ptr: *anyopaque) !metadata_api.AdminSnapshot {
                    const state: *TestState = @ptrCast(@alignCast(ptr));
                    return .{
                        .status = .{ .metadata_group_id = 1, .metrics = .{} },
                        .tables = @constCast(tables[0..]),
                        .ranges = @constCast(ranges[0..]),
                        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                        .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                        .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
                        .merged_group_statuses = @constCast(state.statuses),
                    };
                }

                fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
            };

            var missing_statuses = TestState{};
            try validateDocIdentityReadyForTable(alloc, FakeCatalog.iface(&missing_statuses), "docs");
            try std.testing.expectError(error.DocIdentityNamespaceMismatch, validateDocIdentityReadyForTableStrict(alloc, FakeCatalog.iface(&missing_statuses), "docs"));

            const healthy = [_]metadata_reconciler.MergedGroupStatus{
                .{ .group_id = 7001, .doc_identity = .{ .namespace_table_id = 7, .namespace_shard_id = 7001, .namespace_range_id = 7001, .allocated_ordinals = 1 } },
                .{ .group_id = 7002, .doc_identity = .{ .namespace_table_id = 7, .namespace_shard_id = 7002, .namespace_range_id = 7002, .allocated_ordinals = 1 } },
                .{ .group_id = 8001, .doc_identity = .{ .rebuild_required = true } },
            };
            var healthy_state = TestState{ .statuses = healthy[0..] };
            try validateDocIdentityReadyForTable(alloc, FakeCatalog.iface(&healthy_state), "docs");
            try validateDocIdentityReadyForTableStrict(alloc, FakeCatalog.iface(&healthy_state), "docs");
            try validateResolvedDocFilterContextForGroups(alloc, FakeCatalog.iface(&healthy_state), "docs", &.{7001}, 7, 7001, 7001);
            try std.testing.expectError(error.DocIdentityNamespaceMismatch, validateResolvedDocFilterContextForGroups(alloc, FakeCatalog.iface(&healthy_state), "docs", &.{ 7001, 7002 }, 7, 7001, 7001));

            const mixed_version = [_]metadata_reconciler.MergedGroupStatus{
                .{ .group_id = 7001, .doc_identity = .{ .namespace_table_id = 7, .namespace_shard_id = 7001, .namespace_range_id = 7001 } },
                .{ .group_id = 7002, .doc_identity = .{ .namespace_table_id = 7, .namespace_shard_id = 7002, .namespace_range_id = 7002, .allocated_ordinals = 1 } },
            };
            var mixed_state = TestState{ .statuses = mixed_version[0..] };
            try validateDocIdentityReadyForTable(alloc, FakeCatalog.iface(&mixed_state), "docs");
            try validateDocIdentityReadyForTableStrict(alloc, FakeCatalog.iface(&mixed_state), "docs");
            try std.testing.expectError(error.DocIdentityNamespaceMismatch, validateResolvedDocFilterContextForGroups(alloc, FakeCatalog.iface(&mixed_state), "docs", &.{7001}, 7, 7001, 7001));

            const rebuild_required = [_]metadata_reconciler.MergedGroupStatus{
                .{ .group_id = 7001 },
                .{ .group_id = 7002, .doc_identity = .{ .rebuild_required = true } },
            };
            var rebuild_state = TestState{ .statuses = rebuild_required[0..] };
            try std.testing.expectError(error.DocIdentityNamespaceMismatch, validateDocIdentityReadyForTable(alloc, FakeCatalog.iface(&rebuild_state), "docs"));

            const namespace_conflict = [_]metadata_reconciler.MergedGroupStatus{
                .{ .group_id = 7001, .doc_identity_namespace_conflict = true },
                .{ .group_id = 7002 },
            };
            var conflict_state = TestState{ .statuses = namespace_conflict[0..] };
            try std.testing.expectError(error.DocIdentityNamespaceMismatch, validateDocIdentityReadyForTable(alloc, FakeCatalog.iface(&conflict_state), "docs"));

            const reassignment_active = [_]metadata_reconciler.MergedGroupStatus{
                .{ .group_id = 7001, .doc_identity_reassignment_active = true },
                .{ .group_id = 7002 },
            };
            var reassignment_state = TestState{ .statuses = reassignment_active[0..] };
            try std.testing.expectError(error.DocIdentityNamespaceMismatch, validateDocIdentityReadyForTable(alloc, FakeCatalog.iface(&reassignment_state), "docs"));

            const stale_namespace = [_]metadata_reconciler.MergedGroupStatus{
                .{ .group_id = 7001, .doc_identity = .{ .namespace_table_id = 7, .namespace_shard_id = 7001, .namespace_range_id = 7001, .allocated_ordinals = 1 } },
                .{ .group_id = 7002, .doc_identity = .{ .namespace_table_id = 7, .namespace_shard_id = 7001, .namespace_range_id = 7001, .allocated_ordinals = 1 } },
            };
            var stale_state = TestState{ .statuses = stale_namespace[0..] };
            try std.testing.expectError(error.DocIdentityNamespaceMismatch, validateDocIdentityReadyForTable(alloc, FakeCatalog.iface(&stale_state), "docs"));
            try std.testing.expectError(error.DocIdentityNamespaceMismatch, validateResolvedDocFilterContextForGroups(alloc, FakeCatalog.iface(&stale_state), "docs", &.{7002}, 7, 7001, 7001));

            const empty_stale_namespace = [_]metadata_reconciler.MergedGroupStatus{
                .{ .group_id = 7001, .doc_identity = .{ .namespace_table_id = 7, .namespace_shard_id = 7001, .namespace_range_id = 7001 } },
                .{ .group_id = 7002, .doc_identity = .{ .namespace_table_id = 7, .namespace_shard_id = 7001, .namespace_range_id = 7001 } },
            };
            var empty_stale_state = TestState{ .statuses = empty_stale_namespace[0..] };
            try std.testing.expectError(error.DocIdentityNamespaceMismatch, validateDocIdentityReadyForTable(alloc, FakeCatalog.iface(&empty_stale_state), "docs"));
        }

        test "catalog resolved filter validation accepts preserved split identity domains" {
            const TestState = struct {
                statuses: []const metadata_reconciler.MergedGroupStatus = &.{},
            };

            const FakeCatalog = struct {
                const tables = [_]metadata_table_manager.TableRecord{
                    .{ .table_id = 7, .name = "docs", .placement_role = "data" },
                };
                const ranges = [_]metadata_table_manager.RangeRecord{
                    .{ .group_id = 7001, .range_id = 7001, .table_id = 7, .start_key = "", .end_key = "doc:m" },
                    .{
                        .group_id = 7002,
                        .range_id = 7002,
                        .table_id = 7,
                        .start_key = "doc:m",
                        .end_key = null,
                        .doc_identity_shard_id = 7001,
                        .doc_identity_range_id = 7001,
                    },
                };

                fn iface(state: *TestState) CatalogSource {
                    return .{
                        .ptr = state,
                        .vtable = &.{
                            .admin_snapshot = adminSnapshot,
                            .free_admin_snapshot = freeAdminSnapshot,
                        },
                    };
                }

                fn adminSnapshot(ptr: *anyopaque) !metadata_api.AdminSnapshot {
                    const state: *TestState = @ptrCast(@alignCast(ptr));
                    return .{
                        .status = .{ .metadata_group_id = 1, .metrics = .{} },
                        .tables = @constCast(tables[0..]),
                        .ranges = @constCast(ranges[0..]),
                        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                        .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                        .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
                        .merged_group_statuses = @constCast(state.statuses),
                    };
                }

                fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
            };

            var missing_state = TestState{};
            try validateDocIdentityReadyForTable(std.testing.allocator, FakeCatalog.iface(&missing_state), "docs");
            try std.testing.expectError(error.DocIdentityNamespaceMismatch, validateDocIdentityReadyForTableStrict(std.testing.allocator, FakeCatalog.iface(&missing_state), "docs"));
            try std.testing.expectError(error.DocIdentityNamespaceMismatch, validateResolvedDocFilterContextForGroups(std.testing.allocator, FakeCatalog.iface(&missing_state), "docs", &.{7002}, 7, 7001, 7001));

            const old_statuses = [_]metadata_reconciler.MergedGroupStatus{
                .{ .group_id = 7001, .doc_identity = .{ .namespace_table_id = 7, .namespace_shard_id = 7001, .namespace_range_id = 7001 } },
                .{ .group_id = 7002, .doc_identity = .{ .namespace_table_id = 7, .namespace_shard_id = 7001, .namespace_range_id = 7001 } },
            };
            var old_state = TestState{ .statuses = old_statuses[0..] };
            try validateDocIdentityReadyForTableStrict(std.testing.allocator, FakeCatalog.iface(&old_state), "docs");
            try std.testing.expectError(error.DocIdentityNamespaceMismatch, validateResolvedDocFilterContextForGroups(std.testing.allocator, FakeCatalog.iface(&old_state), "docs", &.{ 7001, 7002 }, 7, 7001, 7001));

            const stale_statuses = [_]metadata_reconciler.MergedGroupStatus{
                .{ .group_id = 7001, .doc_identity = .{ .namespace_table_id = 7, .namespace_shard_id = 7001, .namespace_range_id = 7001, .allocated_ordinals = 1 } },
                .{ .group_id = 7002, .doc_identity = .{ .namespace_table_id = 7, .namespace_shard_id = 7002, .namespace_range_id = 7002, .allocated_ordinals = 1 } },
            };
            var stale_state = TestState{ .statuses = stale_statuses[0..] };
            try std.testing.expectError(error.DocIdentityNamespaceMismatch, validateDocIdentityReadyForTable(std.testing.allocator, FakeCatalog.iface(&stale_state), "docs"));
            try std.testing.expectError(error.DocIdentityNamespaceMismatch, validateResolvedDocFilterContextForGroups(std.testing.allocator, FakeCatalog.iface(&stale_state), "docs", &.{7002}, 7, 7001, 7001));

            const statuses = [_]metadata_reconciler.MergedGroupStatus{
                .{ .group_id = 7001, .doc_identity = .{ .namespace_table_id = 7, .namespace_shard_id = 7001, .namespace_range_id = 7001, .allocated_ordinals = 1 } },
                .{ .group_id = 7002, .doc_identity = .{ .namespace_table_id = 7, .namespace_shard_id = 7001, .namespace_range_id = 7001, .allocated_ordinals = 1 } },
            };
            var state = TestState{ .statuses = statuses[0..] };
            try validateDocIdentityReadyForTableStrict(std.testing.allocator, FakeCatalog.iface(&state), "docs");
            try validateResolvedDocFilterContextForGroups(std.testing.allocator, FakeCatalog.iface(&state), "docs", &.{ 7001, 7002 }, 7, 7001, 7001);
        }
    };
    return Suite;
}
comptime {
    if (@import("builtin").is_test) _ = consumer_tests;
}

test "system catalog routing generation survives retirement and bounds request allocation" {
    const alloc = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const tables = try a.alloc(metadata_table_manager.TableRecord, 10000);
    const ranges = try a.alloc(metadata_table_manager.RangeRecord, tables.len);
    for (tables, ranges, 0..) |*table, *range, i| {
        table.* = .{ .table_id = i + 1, .name = try std.fmt.allocPrint(a, "table-{d}", .{i}) };
        range.* = .{ .table_id = i + 1, .group_id = i + 7001, .start_key = "" };
    }
    const generation = try RoutingGeneration.create(alloc, .{ .metadata_group_id = 1, .catalog_revision = 17, .tables = tables, .ranges = ranges }, .{});
    generation.retain();
    // Only the request's reference survives publisher retirement.
    generation.release();
    var buffer: [4096]u8 = undefined;
    var bounded = std.heap.FixedBufferAllocator.init(&buffer);
    var session = generation.session(bounded.allocator(), emptyCatalogSource(), true);
    defer session.deinit();
    var result = try session.routePlan(bounded.allocator(), "table-9999", .all_ranges, .{});
    defer if (result) |*plan| plan.deinit(bounded.allocator());
    try std.testing.expectEqual(@as(u64, 17), result.?.catalog_revision);
    try std.testing.expectEqual(@as(u64, 10000), result.?.table_id);
    try std.testing.expectEqual(@as(usize, 1), result.?.groups.len);
    try std.testing.expectError(error.CatalogRoutingSnapshotTimeout, session.routePlan(bounded.allocator(), "table-9999", .table, .{ .deadline_ns = 1 }));
}

test "catalog graph preparation vote requires native capability without an admin snapshot fallback" {
    const graph = @import("../system_catalog/graph_preparation.zig");
    const Fake = struct {
        snapshots: usize = 0,
        votes: usize = 0,
        fn snapshot(raw: *anyopaque) !metadata_api.AdminSnapshot {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.snapshots += 1;
            return error.TestUnexpectedResult;
        }
        fn free(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
        fn vote(raw: *anyopaque, _: std.mem.Allocator, request: graph.Source, deadline_ns: ?u64) !graph.Prepared {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.votes += 1;
            try std.testing.expectEqual(@as(u64, 7), request.table_id);
            try std.testing.expectEqual(@as(?u64, null), deadline_ns);
            return error.CatalogGenerationChanged;
        }
    };
    var fake: Fake = .{};
    const request: graph.Source = .{ .table_id = 7, .epoch = .{ .incarnation = @splat(1), .revision = 2 }, .schema_digest = @splat(2), .indexes = &.{.{ .name = "g", .digest = @splat(3) }} };
    var source: CatalogSource = .{ .ptr = &fake, .vtable = &.{ .admin_snapshot = Fake.snapshot, .free_admin_snapshot = Fake.free } };
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, source.graphPreparationRead(std.testing.allocator, request, null));
    try std.testing.expectEqual(@as(usize, 0), fake.snapshots);
    source.vtable = &.{ .admin_snapshot = Fake.snapshot, .free_admin_snapshot = Fake.free, .graph_preparation_read = Fake.vote };
    try std.testing.expectError(error.CatalogGenerationChanged, source.graphPreparationRead(std.testing.allocator, request, null));
    try std.testing.expectEqual(@as(usize, 1), fake.votes);
    try std.testing.expectEqual(@as(usize, 0), fake.snapshots);
}
