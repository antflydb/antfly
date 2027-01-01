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
const ProjectionBudget = @import("antfly_local_sources").api_routing_budget.RoutingBudget;
const platform_clock = @import("antfly_platform").clock;
const platform_time = @import("antfly_platform").time;
const metadata_api = @import("api.zig");
const metadata_table_manager = @import("table_manager.zig");
const metadata_storage = @import("storage/apply_store.zig");

pub const CatalogProjectionReader = struct {
    mutex: std.Io.Mutex = .init,
    cache: Cache = .{},
    build_flight: ?*BuildFlight = null,
    cache_hits: std.atomic.Value(u64) = .init(0),
    refresh_builds: std.atomic.Value(u64) = .init(0),
    coalesced_waits: std.atomic.Value(u64) = .init(0),
    deadline_timeouts: std.atomic.Value(u64) = .init(0),
    unstable_captures: std.atomic.Value(u64) = .init(0),

    pub const Diagnostics = struct {
        cache_hits: u64 = 0,
        refresh_builds: u64 = 0,
        coalesced_waits: u64 = 0,
        deadline_timeouts: u64 = 0,
        unstable_captures: u64 = 0,
    };

    pub const Source = struct {
        ptr: *anyopaque,
        vtable: *const VTable,

        pub const VTable = struct {
            ensure_listener_registered: *const fn (ptr: *anyopaque) anyerror!void,
            catalog_epoch: *const fn (ptr: *anyopaque) u64,
            capture_projection: *const fn (
                ptr: *anyopaque,
                alloc: std.mem.Allocator,
                metadata_group_id: u64,
                budget: ProjectionBudget,
            ) anyerror!metadata_storage.CatalogProjectionSnapshot,
            execution_indexes: ?*const fn (*anyopaque, std.mem.Allocator, u64, []const u8, u64) anyerror![]u8 = null,
        };

        fn ensureListenerRegistered(self: Source) !void {
            try self.vtable.ensure_listener_registered(self.ptr);
        }

        fn catalogEpoch(self: Source) u64 {
            return self.vtable.catalog_epoch(self.ptr);
        }

        fn captureProjection(
            self: Source,
            alloc: std.mem.Allocator,
            metadata_group_id: u64,
            budget: ProjectionBudget,
        ) !metadata_storage.CatalogProjectionSnapshot {
            return self.vtable.capture_projection(self.ptr, alloc, metadata_group_id, budget);
        }
    };

    pub const Snapshot = struct {
        const RangeSpan = struct { start: usize, len: usize };

        metadata_incarnation: ?metadata_api.MetadataClusterIncarnation = null,
        catalog_revision: u64 = 0,
        tables: []metadata_table_manager.TableRecord = &.{},
        ranges: []metadata_table_manager.RangeRecord = &.{},
        index: metadata_api.CatalogProjectionIndex = .{},
        table_name_indexes: std.StringHashMapUnmanaged(usize) = .empty,
        privacy_policy_versions: []?[64]u8 = &.{},
        execution_indexes_required: []bool = &.{},
        table_range_spans: std.AutoHashMapUnmanaged(u64, RangeSpan) = .empty,

        pub fn deinit(self: *Snapshot, alloc: std.mem.Allocator) void {
            self.table_name_indexes.deinit(alloc);
            alloc.free(self.privacy_policy_versions);
            alloc.free(self.execution_indexes_required);
            self.table_range_spans.deinit(alloc);
            self.index.deinit(alloc);
            freeTables(alloc, self.tables);
            freeRanges(alloc, self.ranges);
            self.* = .{};
        }
    };

    /// Immutable projection ownership shared by the cache and active readers.
    /// Retaining under the reader mutex closes the load/retire race. Routing
    /// indexes and advisory planning data are built once per publication;
    /// acquisitions retain them without cloning under the publication mutex.
    const SharedSnapshot = struct {
        alloc: std.mem.Allocator,
        refs: std.atomic.Value(usize) = .init(1),
        value: Snapshot,
        routing: *@import("../api/table_catalog.zig").RoutingGeneration,
        planning: *@import("../api/join_planning.zig").Generation,

        fn create(alloc: std.mem.Allocator, value: Snapshot, metadata_group_id: u64, deadline_ns: ?u64) !*SharedSnapshot {
            return createWithBudget(alloc, value, metadata_group_id, .{ .deadline_ns = deadline_ns });
        }

        fn createWithBudget(alloc: std.mem.Allocator, value: Snapshot, metadata_group_id: u64, budget: @import("../api/table_catalog.zig").RoutingBudget) !*SharedSnapshot {
            try budget.checkpoint();
            const shared = try alloc.create(SharedSnapshot);
            errdefer alloc.destroy(shared);
            const routing = try @import("../api/table_catalog.zig").RoutingGeneration.createFromFullRecords(alloc, .{
                .metadata_group_id = metadata_group_id,
                .metadata_incarnation = value.metadata_incarnation,
                .catalog_revision = value.catalog_revision,
                .change_token = .{ .metadata_group_id = metadata_group_id, .metadata_incarnation = value.metadata_incarnation, .revision = value.catalog_revision },
                .tables = value.tables,
                .ranges = value.ranges,
            }, budget);
            errdefer routing.release();
            const planning = @import("../api/join_planning.zig").Generation.create(alloc, .{
                .tables = value.tables,
                .ranges = value.ranges,
                .merged_group_statuses = @as([]const @import("reconciler.zig").MergedGroupStatus, &.{}),
            }, .{ .clock = budget, .cancellation = budget.cancellation }) catch |err| switch (err) {
                // Planning uses RouteBudget. Publish the same cancellation and
                // timeout signals as the rest of the projection builder.
                error.Cancelled => return error.Canceled,
                error.Timeout => return error.CatalogRoutingSnapshotTimeout,
                else => return err,
            };
            shared.* = .{ .alloc = alloc, .value = value, .routing = routing, .planning = planning };
            return shared;
        }

        fn retain(self: *SharedSnapshot) void {
            const previous = self.refs.fetchAdd(1, .acq_rel);
            std.debug.assert(previous != 0 and previous != std.math.maxInt(usize));
        }

        fn release(self: *SharedSnapshot) void {
            const previous = self.refs.fetchSub(1, .acq_rel);
            std.debug.assert(previous != 0);
            if (previous != 1) return;
            self.routing.release();
            self.planning.release();
            var value = self.value;
            value.deinit(self.alloc);
            self.alloc.destroy(self);
        }
    };

    pub const SnapshotLease = struct {
        shared: *SharedSnapshot,

        pub fn snapshot(self: @This()) *const Snapshot {
            return &self.shared.value;
        }

        pub fn deinit(self: *@This()) void {
            self.shared.release();
            self.* = undefined;
        }
    };

    const BuildFlight = struct {
        alloc: std.mem.Allocator,
        refs: std.atomic.Value(usize) = .init(1),
        ready: std.Io.Event = .unset,
        failure: ?anyerror = null,

        fn retain(self: *BuildFlight) void {
            const previous = self.refs.fetchAdd(1, .acq_rel);
            std.debug.assert(previous != 0 and previous != std.math.maxInt(usize));
        }

        fn release(self: *BuildFlight) void {
            const previous = self.refs.fetchSub(1, .acq_rel);
            std.debug.assert(previous != 0);
            if (previous == 1) self.alloc.destroy(self);
        }
    };

    const Cache = struct {
        catalog_epoch: u64 = 0,
        reusable: bool = false,
        snapshot: ?*SharedSnapshot = null,

        pub fn deinit(self: *Cache) void {
            if (self.snapshot) |snapshot| snapshot.release();
            self.* = .{};
        }
    };

    pub fn deinit(self: *CatalogProjectionReader, alloc: std.mem.Allocator) void {
        _ = alloc;
        std.debug.assert(self.build_flight == null);
        self.cache.deinit();
        self.* = .{};
    }

    pub fn diagnostics(self: *const CatalogProjectionReader) Diagnostics {
        return .{
            .cache_hits = self.cache_hits.load(.monotonic),
            .refresh_builds = self.refresh_builds.load(.monotonic),
            .coalesced_waits = self.coalesced_waits.load(.monotonic),
            .deadline_timeouts = self.deadline_timeouts.load(.monotonic),
            .unstable_captures = self.unstable_captures.load(.monotonic),
        };
    }

    pub fn lock(self: *CatalogProjectionReader) void {
        self.mutex.lockUncancelable(std.Options.debug_io);
    }

    pub fn unlock(self: *CatalogProjectionReader) void {
        self.mutex.unlock(std.Options.debug_io);
    }

    pub fn lockUntil(self: *CatalogProjectionReader, deadline_ns: ?u64) bool {
        const deadline = deadline_ns orelse {
            self.lock();
            return true;
        };
        while (true) {
            if (platform_time.monotonicNs() >= deadline) return false;
            if (self.mutex.tryLock()) return true;
            platform_clock.Clock.real().sleepMs(1);
        }
    }

    /// Caller holds the reader mutex. Retain the exact coherent generation
    /// returned by validation, including a non-reusable capture during churn.
    pub fn validationLeaseLocked(self: *CatalogProjectionReader, alloc: std.mem.Allocator, metadata_group_id: u64, source: Source) !SnapshotLease {
        _ = try self.validationSnapshotLocked(alloc, metadata_group_id, source, null);
        const shared = self.cache.snapshot.?;
        shared.retain();
        return .{ .shared = shared };
    }

    pub fn validationSnapshotLocked(
        self: *CatalogProjectionReader,
        alloc: std.mem.Allocator,
        metadata_group_id: u64,
        source: Source,
        deadline_ns: ?u64,
    ) !*const Snapshot {
        try ensureBeforeDeadline(deadline_ns);
        try source.ensureListenerRegistered();
        try ensureBeforeDeadline(deadline_ns);

        const current_epoch = source.catalogEpoch();
        if (self.cache.reusable and self.cache.snapshot != null and self.cache.catalog_epoch == current_epoch) {
            return &(self.cache.snapshot orelse unreachable).value;
        }

        // The apply store captures both namespaces from one point-in-time read
        // transaction, so concurrent publication does not make the captured
        // value internally inconsistent. If the listener epoch changes while
        // cloning, return this coherent point-in-time value to the current
        // caller but mark it non-reusable; the next caller refreshes instead
        // of turning ordinary catalog churn into an internal error.
        try ensureBeforeDeadline(deadline_ns);
        const before = source.catalogEpoch();
        var fresh = try capture(alloc, metadata_group_id, source, .{ .deadline_ns = deadline_ns });
        errdefer fresh.deinit(alloc);
        const after = source.catalogEpoch();
        try ensureBeforeDeadline(deadline_ns);
        if (self.cache.snapshot) |cached| {
            if (std.meta.eql(cached.value.metadata_incarnation, fresh.metadata_incarnation) and
                fresh.catalog_revision < cached.value.catalog_revision)
            {
                return error.CatalogProjectionRevisionRegressed;
            }
        }
        const shared = try SharedSnapshot.create(alloc, fresh, metadata_group_id, deadline_ns);
        fresh = .{};
        if (self.cache.snapshot) |snapshot| snapshot.release();
        self.cache = .{
            .catalog_epoch = after,
            .reusable = before == after,
            .snapshot = shared,
        };
        return &shared.value;
    }

    /// Retain a coherent projection while doing all allocation-heavy cloning
    /// outside the publication mutex. Cache misses are single-flight: one
    /// caller captures and indexes while peers wait on a deadline-aware event.
    fn snapshotLease(self: *CatalogProjectionReader, alloc: std.mem.Allocator, metadata_group_id: u64, source: Source, deadline_ns: ?u64) !SnapshotLease {
        return self.snapshotLeaseWithBudget(alloc, metadata_group_id, source, .{ .deadline_ns = deadline_ns });
    }

    fn lockWithRoutingBudget(self: *CatalogProjectionReader, budget: @import("../api/table_catalog.zig").RoutingBudget) !void {
        while (true) {
            try budget.checkpoint();
            if (self.mutex.tryLock()) return;
            try budget.sleepNs(std.time.ns_per_ms);
        }
    }

    fn snapshotLeaseWithBudget(self: *CatalogProjectionReader, alloc: std.mem.Allocator, metadata_group_id: u64, source: Source, budget: @import("../api/table_catalog.zig").RoutingBudget) !SnapshotLease {
        try budget.checkpoint();
        try source.ensureListenerRegistered();
        try budget.checkpoint();

        while (true) {
            const current_epoch = source.catalogEpoch();
            try self.lockWithRoutingBudget(budget);
            if (self.cache.reusable and self.cache.catalog_epoch == current_epoch) {
                if (self.cache.snapshot) |snapshot| {
                    snapshot.retain();
                    _ = self.cache_hits.fetchAdd(1, .monotonic);
                    self.unlock();
                    return .{ .shared = snapshot };
                }
            }
            if (self.build_flight) |flight| {
                flight.retain();
                _ = self.coalesced_waits.fetchAdd(1, .monotonic);
                self.unlock();
                waitForBuildFlightWithBudget(flight, budget) catch |err| {
                    if (err == error.CatalogRoutingSnapshotTimeout) _ = self.deadline_timeouts.fetchAdd(1, .monotonic);
                    flight.release();
                    return err;
                };
                const failure = flight.failure;
                flight.release();
                if (failure) |err| switch (err) {
                    // A coalesced builder may have had a shorter deadline than
                    // this waiter. Retry under the waiter's own budget instead
                    // of leaking another request's timeout semantics.
                    error.CatalogRoutingSnapshotTimeout, error.DeadlineExceeded, error.Canceled => {
                        try budget.checkpoint();
                        continue;
                    },
                    else => return err,
                };
                continue;
            }

            const flight = alloc.create(BuildFlight) catch |err| {
                self.unlock();
                return err;
            };
            flight.* = .{ .alloc = alloc };
            self.build_flight = flight;
            _ = self.refresh_builds.fetchAdd(1, .monotonic);
            self.unlock();
            return try self.buildSnapshotLease(alloc, metadata_group_id, source, budget, flight);
        }
    }

    fn buildSnapshotLease(
        self: *CatalogProjectionReader,
        alloc: std.mem.Allocator,
        metadata_group_id: u64,
        source: Source,
        budget: @import("../api/table_catalog.zig").RoutingBudget,
        flight: *BuildFlight,
    ) !SnapshotLease {
        // The projection source and the publication check use native monotonic time.
        const deadline_ns = (@import("../api/table_catalog.zig").RoutingBudget{}).deadlineFrom(budget);
        const before = source.catalogEpoch();
        var fresh = capture(alloc, metadata_group_id, source, .{ .deadline_ns = deadline_ns, .cancellation = budget.cancellation }) catch |err| {
            if (err == error.CatalogRoutingSnapshotTimeout) _ = self.deadline_timeouts.fetchAdd(1, .monotonic);
            self.finishBuildFlight(flight, err);
            return err;
        };
        errdefer fresh.deinit(alloc);
        const after = source.catalogEpoch();
        budget.checkpoint() catch |err| {
            if (err == error.CatalogRoutingSnapshotTimeout) _ = self.deadline_timeouts.fetchAdd(1, .monotonic);
            self.finishBuildFlight(flight, err);
            return err;
        };
        const shared = SharedSnapshot.createWithBudget(alloc, fresh, metadata_group_id, budget) catch |err| {
            self.finishBuildFlight(flight, err);
            return err;
        };
        fresh = .{};

        // Semantic checkpoints may perform I/O. Evaluate them before taking
        // the publication mutex; cleanup must still finish this shared flight.
        var completion_failure: ?anyerror = null;
        budget.checkpoint() catch |err| {
            completion_failure = err;
        };
        self.lock();
        var old: ?*SharedSnapshot = null;
        var failure: ?anyerror = completion_failure;
        if (failure != null) {
            if (failure.? == error.CatalogRoutingSnapshotTimeout) _ = self.deadline_timeouts.fetchAdd(1, .monotonic);
        } else if (deadlineExpired(deadline_ns)) {
            failure = error.CatalogRoutingSnapshotTimeout;
            _ = self.deadline_timeouts.fetchAdd(1, .monotonic);
        } else if (self.cache.snapshot) |cached| {
            if (std.meta.eql(cached.value.metadata_incarnation, shared.value.metadata_incarnation) and
                shared.value.catalog_revision < cached.value.catalog_revision)
            {
                failure = error.CatalogProjectionRevisionRegressed;
            }
        }
        if (failure == null and before == after) {
            shared.retain(); // Cache ownership; the original reference is the caller's lease.
            old = self.cache.snapshot;
            self.cache = .{
                .catalog_epoch = after,
                .reusable = true,
                .snapshot = shared,
            };
        } else if (failure == null) {
            _ = self.unstable_captures.fetchAdd(1, .monotonic);
        }
        std.debug.assert(self.build_flight == flight);
        self.build_flight = null;
        flight.failure = failure;
        flight.ready.set(std.Options.debug_io);
        self.unlock();

        if (old) |snapshot| snapshot.release();
        flight.release();
        if (failure) |err| {
            shared.release();
            return err;
        }
        return .{ .shared = shared };
    }

    fn finishBuildFlight(self: *CatalogProjectionReader, flight: *BuildFlight, failure: anyerror) void {
        self.lock();
        std.debug.assert(self.build_flight == flight);
        self.build_flight = null;
        flight.failure = failure;
        flight.ready.set(std.Options.debug_io);
        self.unlock();
        flight.release();
    }

    pub fn cachedRoutingGeneration(self: *CatalogProjectionReader) ?*@import("../api/table_catalog.zig").RoutingGeneration {
        if (!self.mutex.tryLock()) return null;
        defer self.unlock();
        const cached = self.cache.snapshot orelse return null;
        cached.routing.retain();
        return cached.routing;
    }

    pub fn acquireRoutingGeneration(self: *CatalogProjectionReader, alloc: std.mem.Allocator, metadata_group_id: u64, source: Source, deadline_ns: ?u64) !*@import("../api/table_catalog.zig").RoutingGeneration {
        var lease = try self.snapshotLease(alloc, metadata_group_id, source, deadline_ns);
        defer lease.deinit();
        try ensureBeforeDeadline(deadline_ns);
        lease.shared.routing.retain();
        return lease.shared.routing;
    }

    pub fn acquireRoutingGenerationWithBudget(self: *CatalogProjectionReader, alloc: std.mem.Allocator, metadata_group_id: u64, source: Source, input: @import("../api/table_catalog.zig").RoutingBudget) !*@import("../api/table_catalog.zig").RoutingGeneration {
        var budget: @import("../api/table_catalog.zig").RoutingBudget = .{ .cancellation = input.cancellation };
        budget.deadline_ns = budget.deadlineFrom(input);
        var lease = try self.snapshotLeaseWithBudget(alloc, metadata_group_id, source, budget);
        defer lease.deinit();
        try budget.checkpoint();
        lease.shared.routing.retain();
        return lease.shared.routing;
    }

    pub fn acquireJoinPlanning(self: *CatalogProjectionReader, alloc: std.mem.Allocator, metadata_group_id: u64, source: Source, budget: @import("../api/table_router.zig").RouteBudget) !*@import("../api/join_planning.zig").Generation {
        try budget.check();
        const deadline_ns = (@import("../api/table_catalog.zig").RoutingBudget{}).deadlineFrom(budget.clock);
        var lease = try self.snapshotLease(alloc, metadata_group_id, source, deadline_ns);
        defer lease.deinit();
        try budget.check();
        return lease.shared.planning.retain();
    }

    pub fn routingSnapshot(
        self: *CatalogProjectionReader,
        alloc: std.mem.Allocator,
        metadata_group_id: u64,
        source: Source,
        deadline_ns: ?u64,
    ) !metadata_api.CatalogRoutingSnapshot {
        var lease = try self.snapshotLease(alloc, metadata_group_id, source, deadline_ns);
        defer lease.deinit();
        const snapshot = lease.snapshot();
        const tables = try cloneTables(alloc, snapshot.tables, deadline_ns);
        errdefer freeTables(alloc, tables);
        return .{
            .metadata_group_id = metadata_group_id,
            .metadata_incarnation = snapshot.metadata_incarnation,
            .catalog_revision = snapshot.catalog_revision,
            .change_token = .{
                .metadata_group_id = metadata_group_id,
                .metadata_incarnation = snapshot.metadata_incarnation,
                .revision = snapshot.catalog_revision,
            },
            .tables = tables,
            .ranges = try cloneRanges(alloc, snapshot.ranges, deadline_ns),
        };
    }

    pub fn privacyPolicyBinding(self: *CatalogProjectionReader, alloc: std.mem.Allocator, metadata_group_id: u64, source: Source, table_name: []const u8, deadline_ns: ?u64) !metadata_api.PrivacyPolicyBinding {
        return self.privacyPolicyBindingWithBudget(alloc, metadata_group_id, source, table_name, .{ .deadline_ns = deadline_ns });
    }

    /// Copy only the binding while its immutable projection is retained.
    pub fn privacyPolicyBindingWithBudget(self: *CatalogProjectionReader, alloc: std.mem.Allocator, metadata_group_id: u64, source: Source, table_name: []const u8, budget: @import("../api/table_catalog.zig").RoutingBudget) !metadata_api.PrivacyPolicyBinding {
        var lease = try self.snapshotLeaseWithBudget(alloc, metadata_group_id, source, budget);
        defer lease.deinit();
        const snapshot = lease.snapshot();
        const version = if (snapshot.table_name_indexes.get(table_name)) |index|
            snapshot.privacy_policy_versions[index] orelse return error.InvalidPrivacyCatalog
        else
            @as([64]u8, @splat(0));
        try budget.checkpoint();
        return .{ .metadata_group_id = metadata_group_id, .metadata_incarnation = snapshot.metadata_incarnation, .catalog_revision = snapshot.catalog_revision, .policy_version = version };
    }

    /// Clone only one table and its ranges from the shared immutable cache.
    /// Indexed lookup is constant-time and allocation/copy cost scales with
    /// the selected table rather than total tenant count.
    pub fn tableRoutingSnapshot(
        self: *CatalogProjectionReader,
        alloc: std.mem.Allocator,
        metadata_group_id: u64,
        source: Source,
        table_name: []const u8,
        deadline_ns: ?u64,
    ) !metadata_api.CatalogRoutingSnapshot {
        return self.tableRoutingSnapshotWithBudget(alloc, metadata_group_id, source, table_name, .{ .deadline_ns = deadline_ns });
    }

    pub fn tableRoutingSnapshotWithBudget(
        self: *CatalogProjectionReader,
        alloc: std.mem.Allocator,
        metadata_group_id: u64,
        source: Source,
        table_name: []const u8,
        budget: @import("../api/table_catalog.zig").RoutingBudget,
    ) !metadata_api.CatalogRoutingSnapshot {
        var lease = try self.snapshotLeaseWithBudget(alloc, metadata_group_id, source, budget);
        defer lease.deinit();
        const snapshot = lease.snapshot();
        const table_index = snapshot.table_name_indexes.get(table_name) orelse return .{
            .metadata_group_id = metadata_group_id,
            .metadata_incarnation = snapshot.metadata_incarnation,
            .catalog_revision = snapshot.catalog_revision,
            .change_token = .{
                .metadata_group_id = metadata_group_id,
                .metadata_incarnation = snapshot.metadata_incarnation,
                .revision = snapshot.catalog_revision,
            },
            .tables = &.{},
            .ranges = &.{},
        };
        const table = snapshot.tables[table_index];

        const tables = try alloc.alloc(metadata_table_manager.TableRecord, 1);
        errdefer alloc.free(tables);
        // The point projection is also the physical-owner descriptor source.
        // Unlike the catalog-wide routing snapshot, its cost is bounded to one
        // table, so retain the complete schema/index definition. Blanking
        // these fields here caused production data-Raft entries to persist an
        // empty storage-owner configuration while test adapters (which cloned
        // full admin records) continued to pass.
        tables[0] = try clonePointRoutingTable(alloc, table);
        errdefer metadata_table_manager.freeTable(alloc, tables[0]);
        if (snapshot.execution_indexes_required[table_index]) {
            const materialize = source.vtable.execution_indexes orelse return error.CatalogRoutingUnavailable;
            const indexes = try materialize(source.ptr, alloc, metadata_group_id, table.name, snapshot.catalog_revision);
            alloc.free(tables[0].indexes_json);
            tables[0].indexes_json = indexes;
        }
        const span = snapshot.table_range_spans.get(table.table_id) orelse Snapshot.RangeSpan{ .start = 0, .len = 0 };
        const table_ranges = snapshot.ranges[span.start..][0..span.len];
        const ranges = try alloc.alloc(metadata_table_manager.RangeRecord, table_ranges.len);
        var cloned: usize = 0;
        errdefer {
            for (ranges[0..cloned]) |range| metadata_table_manager.freeRange(alloc, range);
            alloc.free(ranges);
        }
        for (table_ranges) |range| {
            try budget.checkpoint();
            // A point projection also supplies physical-owner admission.
            // Restore proof bindings must survive alongside schema/indexes;
            // compact catalog-wide routing deliberately strips them.
            ranges[cloned] = try metadata_table_manager.cloneRange(alloc, range);
            cloned += 1;
        }
        try budget.checkpoint();
        return .{
            .metadata_group_id = metadata_group_id,
            .metadata_incarnation = snapshot.metadata_incarnation,
            .catalog_revision = snapshot.catalog_revision,
            .change_token = .{
                .metadata_group_id = metadata_group_id,
                .metadata_incarnation = snapshot.metadata_incarnation,
                .revision = snapshot.catalog_revision,
            },
            .tables = tables,
            .ranges = ranges,
        };
    }

    /// Validate a publication contract against an immutable retained
    /// projection. Linearizability remains the caller's responsibility; this
    /// method ensures the potentially expensive refresh never holds the cache
    /// publication mutex.
    pub fn matchesPublication(
        self: *CatalogProjectionReader,
        alloc: std.mem.Allocator,
        metadata_group_id: u64,
        source: Source,
        incarnation: ?metadata_api.MetadataClusterIncarnation,
        contract: metadata_api.CatalogPublicationContract,
    ) !bool {
        var lease = try self.snapshotLease(alloc, metadata_group_id, source, null);
        defer lease.deinit();
        const snapshot = lease.snapshot();
        return snapshot.index.matchesPublication(
            contract,
            metadata_group_id,
            incarnation,
            snapshot.tables,
            snapshot.ranges,
        );
    }

    pub fn matchesTablePublication(
        self: *CatalogProjectionReader,
        alloc: std.mem.Allocator,
        metadata_group_id: u64,
        source: Source,
        incarnation: ?metadata_api.MetadataClusterIncarnation,
        contract: metadata_api.CatalogTablePublicationContract,
    ) !bool {
        var lease = try self.snapshotLease(alloc, metadata_group_id, source, null);
        defer lease.deinit();
        const snapshot = lease.snapshot();
        return snapshot.index.matchesTablePublication(
            contract,
            metadata_group_id,
            incarnation,
            snapshot.tables,
        );
    }

    /// Validate retirement against the same retained, point-in-time catalog
    /// projection used by routing and publication fences. Linearizability is
    /// established by the caller before entering this allocation-free check.
    pub fn validateGroupRetirement(
        self: *CatalogProjectionReader,
        alloc: std.mem.Allocator,
        metadata_group_id: u64,
        source: Source,
        incarnation: ?metadata_api.MetadataClusterIncarnation,
        contract: metadata_api.CatalogGroupRetirementContract,
    ) !metadata_api.CatalogGroupRetirementValidation {
        var lease = try self.snapshotLease(alloc, metadata_group_id, source, null);
        defer lease.deinit();
        return lease.snapshot().index.validateGroupRetirement(
            contract,
            metadata_group_id,
            incarnation,
        );
    }

    pub fn freeRoutingSnapshot(
        _: *CatalogProjectionReader,
        alloc: std.mem.Allocator,
        snapshot: *metadata_api.CatalogRoutingSnapshot,
    ) void {
        freeTables(alloc, snapshot.tables);
        freeRanges(alloc, snapshot.ranges);
        snapshot.* = undefined;
    }

    pub fn cachedSnapshotLocked(self: *const CatalogProjectionReader) ?*const Snapshot {
        if (self.cache.snapshot) |snapshot| return &snapshot.value;
        return null;
    }

    pub fn cachedEpochLocked(self: *const CatalogProjectionReader) u64 {
        return self.cache.catalog_epoch;
    }

    fn capture(
        alloc: std.mem.Allocator,
        metadata_group_id: u64,
        source: Source,
        budget: ProjectionBudget,
    ) !Snapshot {
        try budget.checkpoint();
        var snapshot: Snapshot = .{};
        errdefer snapshot.deinit(alloc);
        const projected = try source.captureProjection(alloc, metadata_group_id, budget);
        snapshot.metadata_incarnation = projected.metadata_incarnation;
        snapshot.catalog_revision = projected.catalog_revision;
        snapshot.tables = projected.tables;
        snapshot.ranges = projected.ranges;
        try budget.checkpoint();
        std.sort.pdq(metadata_table_manager.RangeRecord, snapshot.ranges, {}, rangeLessThan);
        // std.sort is not fallible, so stop immediately afterward rather than
        // performing another complete indexing pass for an expired caller.
        try budget.checkpoint();
        snapshot.index = try metadata_api.CatalogProjectionIndex.initWithBudget(
            alloc,
            snapshot.tables,
            snapshot.ranges,
            budget,
        );
        try snapshot.table_name_indexes.ensureTotalCapacity(alloc, @intCast(snapshot.tables.len));
        try snapshot.table_range_spans.ensureTotalCapacity(alloc, @intCast(snapshot.tables.len));
        snapshot.privacy_policy_versions = try alloc.alloc(?[64]u8, snapshot.tables.len);
        snapshot.execution_indexes_required = try alloc.alloc(bool, snapshot.tables.len);
        for (snapshot.tables, 0..) |table, index| {
            try budget.checkpointIndex(index);
            // This reader publishes the replicated metadata service's catalog.
            // Check the full record once, before compact point routes can
            // lose the distinction between SQL and implicit document schemas.
            if (!table.requires_statement_timeline and
                (table.statement_timeline != null or try metadata_table_manager.documentTimelineRequired(alloc, table)))
                return error.InvalidCatalogProjection;
            snapshot.tables[index].routing_has_dag = try metadata_table_manager.tableRoutingHasDag(alloc, table);
            snapshot.execution_indexes_required[index] = try requiresExecutionIndexes(alloc, table);
            snapshot.privacy_policy_versions[index] = @import("antfly_local_sources").privacy_catalog.policyBinding(alloc, table.indexes_json) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => null, // A malformed policy fails only this table's fence.
            };
            if (snapshot.table_name_indexes.contains(table.name)) return error.InvalidCatalogProjection;
            snapshot.table_name_indexes.putAssumeCapacity(table.name, index);
        }
        var first: usize = 0;
        while (first < snapshot.ranges.len) {
            try budget.checkpointIndex(first);
            var end = first + 1;
            while (end < snapshot.ranges.len and snapshot.ranges[end].table_id == snapshot.ranges[first].table_id) : (end += 1) {
                try budget.checkpointIndex(end);
            }
            const table_id = snapshot.ranges[first].table_id;
            if (!snapshot.index.table_indexes.contains(table_id)) return error.InvalidCatalogProjection;
            snapshot.table_range_spans.putAssumeCapacity(table_id, .{ .start = first, .len = end - first });
            first = end;
        }
        try budget.checkpoint();
        return snapshot;
    }
};

fn rangeLessThan(_: void, a: metadata_table_manager.RangeRecord, b: metadata_table_manager.RangeRecord) bool {
    if (a.table_id != b.table_id) return a.table_id < b.table_id;
    return switch (std.mem.order(u8, a.start_key, b.start_key)) {
        .lt => true,
        .gt => false,
        .eq => a.group_id < b.group_id,
    };
}

fn ensureBeforeDeadline(deadline_ns: ?u64) !void {
    if (deadlineExpired(deadline_ns)) return error.CatalogRoutingSnapshotTimeout;
}

fn deadlineExpired(deadline_ns: ?u64) bool {
    return if (deadline_ns) |deadline| platform_time.monotonicNs() >= deadline else false;
}

fn waitForBuildFlightWithBudget(flight: *CatalogProjectionReader.BuildFlight, budget: @import("../api/table_catalog.zig").RoutingBudget) !void {
    const cancellable = budget.cancellation.ptr != null and (budget.cancellation.is_cancelled_fn != null or budget.cancellation.check_fn != null);
    if (!cancellable and budget.deadline_ns == null) {
        flight.ready.waitUncancelable(std.Options.debug_io);
        return;
    }
    while (!flight.ready.isSet()) {
        try budget.checkpoint();
        const remaining = if (budget.deadline_ns) |deadline| deadline -| budget.nowNs() else std.math.maxInt(u64);
        flight.ready.waitTimeout(std.Options.debug_io, .{ .duration = .{ .raw = std.Io.Duration.fromNanoseconds(@intCast(if (cancellable) @min(remaining, 10 * std.time.ns_per_ms) else remaining)), .clock = .awake } }) catch |err| switch (err) {
            error.Timeout => continue,
            error.Canceled => return error.Canceled,
        };
    }
    try budget.checkpoint();
}

// Compute once per immutable publication. Inspect only the typed materialized
// resolver metadata, not alias names, readiness evidence or receipt contents.
fn requiresExecutionIndexes(alloc: std.mem.Allocator, table: metadata_table_manager.TableRecord) !bool {
    const bytes = if (table.query_indexes_json.len != 0) table.query_indexes_json else table.indexes_json;
    if (std.mem.indexOf(u8, bytes, "\"projection_only\"") == null and std.mem.indexOfScalar(u8, bytes, '\\') == null) return false;
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, bytes, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidCatalogProjection;
    // Retain the legacy root marker used by older projection providers.
    if (parsed.value.object.get("projection_only")) |marker|
        if (marker == .bool and marker.bool) return true;
    const metadata = parsed.value.object.get("_resolver_curation") orelse return false;
    if (metadata != .object) return error.InvalidCatalogProjection;
    const identities = metadata.object.get("identities") orelse return false;
    if (identities != .array) return error.InvalidCatalogProjection;
    for (identities.array.items) |identity| {
        if (identity != .object) return error.InvalidCatalogProjection;
        if (identity.object.get("projection_only")) |marker| {
            if (marker != .bool) return error.InvalidCatalogProjection;
            if (marker.bool) return true;
        }
    }
    return false;
}

test "index alias catalog projection materialization ignores names and receipt evidence" {
    const a = std.testing.allocator;
    for ([_][]const u8{
        "{\"projection_only\":{},\"_index_aliases\":{\"projection_only\":{\"index\":\"a\"}}}",
        "{\"_index_alias_receipts\":{\"live\":[{\"projection_only\":true}]}}",
        "{\"_resolver_curation\":{\"identities\":[{\"projection_only\":false}]}}",
    }) |bytes| try std.testing.expect(!try requiresExecutionIndexes(a, .{ .table_id = 1, .name = "docs", .indexes_json = bytes }));
    try std.testing.expect(try requiresExecutionIndexes(a, .{ .table_id = 1, .name = "docs", .indexes_json = "{\"_resolver_curation\":{\"identities\":[{\"projection_only\":true}]}}" }));
    try std.testing.expect(!try requiresExecutionIndexes(a, .{ .table_id = 1, .name = "docs", .indexes_json = "unparsed receipt history", .query_indexes_json = "{}" }));
}

// Point routing and physical-owner opens need index definitions and alias
// pointers, but never readiness evidence, lifecycle epochs or retry receipts.
// Reuse the projection built at publication so request allocation stays
// independent of alias receipt history. Legacy rows retain the full fallback.
fn clonePointRoutingTable(alloc: std.mem.Allocator, table: metadata_table_manager.TableRecord) !metadata_table_manager.TableRecord {
    var point = table;
    if (point.query_indexes_json.len != 0) {
        point.indexes_json = point.query_indexes_json;
        point.query_indexes_json = "";
    }
    return metadata_table_manager.cloneTable(alloc, point);
}

test "index alias catalog projection omits receipt copies on point routing" {
    const a = std.testing.allocator;
    const table: metadata_table_manager.TableRecord = .{
        .table_id = 7,
        .name = "docs",
        .schema_json = "schema",
        .indexes_json = "unparsed receipt history",
        .query_indexes_json = "{\"a\":{},\"_index_aliases\":{\"live\":{\"index\":\"a\"}}}",
    };
    const point = try clonePointRoutingTable(a, table);
    defer metadata_table_manager.freeTable(a, point);
    try std.testing.expectEqualStrings(table.query_indexes_json, point.indexes_json);
    try std.testing.expectEqualStrings("", point.query_indexes_json);
    try std.testing.expectEqualStrings(table.schema_json, point.schema_json);
    try std.testing.expectEqualStrings("unparsed receipt history", table.indexes_json);
}

fn cloneTables(
    alloc: std.mem.Allocator,
    records: []const metadata_table_manager.TableRecord,
    deadline_ns: ?u64,
) ![]metadata_table_manager.TableRecord {
    try ensureBeforeDeadline(deadline_ns);
    const out = try alloc.alloc(metadata_table_manager.TableRecord, records.len);
    var cloned: usize = 0;
    errdefer {
        for (out[0..cloned]) |record| metadata_table_manager.freeTable(alloc, record);
        alloc.free(out);
    }
    for (records, 0..) |record, i| {
        try ensureBeforeDeadline(deadline_ns);
        out[i] = try metadata_table_manager.cloneRoutingTable(alloc, record);
        cloned = i + 1;
    }
    try ensureBeforeDeadline(deadline_ns);
    return out;
}

fn cloneRanges(
    alloc: std.mem.Allocator,
    records: []const metadata_table_manager.RangeRecord,
    deadline_ns: ?u64,
) ![]metadata_table_manager.RangeRecord {
    try ensureBeforeDeadline(deadline_ns);
    const out = try alloc.alloc(metadata_table_manager.RangeRecord, records.len);
    var cloned: usize = 0;
    errdefer {
        for (out[0..cloned]) |record| metadata_table_manager.freeRange(alloc, record);
        alloc.free(out);
    }
    for (records, 0..) |record, i| {
        try ensureBeforeDeadline(deadline_ns);
        out[i] = try metadata_table_manager.cloneRoutingRange(alloc, record);
        cloned = i + 1;
    }
    try ensureBeforeDeadline(deadline_ns);
    return out;
}

fn freeTables(alloc: std.mem.Allocator, records: []metadata_table_manager.TableRecord) void {
    for (records) |record| metadata_table_manager.freeTable(alloc, record);
    if (records.len > 0) alloc.free(records);
}

fn freeRanges(alloc: std.mem.Allocator, records: []metadata_table_manager.RangeRecord) void {
    for (records) |record| metadata_table_manager.freeRange(alloc, record);
    if (records.len > 0) alloc.free(records);
}

test "catalog projection point reads materialize namespace execution at the routing revision" {
    const Fixture = struct {
        calls: usize = 0,
        changed: bool = false,
        marked: bool = false,
        fn listen(_: *anyopaque) !void {}
        fn epoch(_: *anyopaque) u64 {
            return 1;
        }
        fn capture(ptr: *anyopaque, a: std.mem.Allocator, _: u64, _: ProjectionBudget) !metadata_storage.CatalogProjectionSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const tables = try a.alloc(metadata_table_manager.TableRecord, 1);
            errdefer a.free(tables);
            tables[0] = try metadata_table_manager.cloneTable(a, .{ .table_id = 7, .requires_statement_timeline = self.marked, .name = "docs", .indexes_json = "{\"projection_only\":true}", .restore_backup_id = "backup-7", .restore_location = "object://private/backup-7" });
            return .{ .metadata_incarnation = null, .catalog_revision = 9, .tables = tables, .ranges = &.{} };
        }
        fn execution(ptr: *anyopaque, a: std.mem.Allocator, group: u64, name: []const u8, revision: u64) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expectEqual(@as(u64, 1), group);
            try std.testing.expectEqualStrings("docs", name);
            try std.testing.expectEqual(@as(u64, 9), revision);
            if (self.changed) return error.CatalogGenerationChanged;
            return a.dupe(u8, "{\"projection_only\":false}");
        }
    };
    const a = std.testing.allocator;
    var fixture: Fixture = .{};
    var reader: CatalogProjectionReader = .{};
    defer reader.deinit(a);
    const source: CatalogProjectionReader.Source = .{ .ptr = &fixture, .vtable = &.{ .ensure_listener_registered = Fixture.listen, .catalog_epoch = Fixture.epoch, .capture_projection = Fixture.capture, .execution_indexes = Fixture.execution } };
    try std.testing.expectError(error.InvalidCatalogProjection, reader.tableRoutingSnapshot(a, 1, source, "docs", null));
    try std.testing.expectEqual(0, fixture.calls);
    fixture.marked = true;
    var point = try reader.tableRoutingSnapshot(a, 1, source, "docs", null);
    defer reader.freeRoutingSnapshot(a, &point);
    try std.testing.expectEqualStrings("{\"projection_only\":false}", point.tables[0].indexes_json);
    fixture.changed = true;
    try std.testing.expectError(error.CatalogGenerationChanged, reader.tableRoutingSnapshot(a, 1, source, "docs", null));
    // The cached routing view stays compact. Hydration is a point-read cost,
    // and a failed refresh must not mutate a previously returned definition.
    var compact = try reader.routingSnapshot(a, 1, source, null);
    defer reader.freeRoutingSnapshot(a, &compact);
    try std.testing.expectEqual(@as(usize, 2), fixture.calls);
    try std.testing.expectEqualStrings("", compact.tables[0].indexes_json);
    const generation = try reader.acquireRoutingGeneration(a, 1, source, null);
    defer generation.release();
    const projected = generation.indexed.snapshot.value.tables[0];
    try std.testing.expectEqual(compact.tables[0].routing_storage_binding.?, projected.routing_storage_binding.?);
    try std.testing.expectEqualStrings("", projected.restore_location);
    try std.testing.expectEqualStrings("{\"projection_only\":false}", point.tables[0].indexes_json);
}

test "catalog projection point reads retain restore admission identity" {
    const Source = struct {
        fn ensureListener(_: *anyopaque) !void {}
        fn epoch(_: *anyopaque) u64 {
            return 1;
        }
        fn capture(_: *anyopaque, alloc: std.mem.Allocator, _: u64, _: ProjectionBudget) !metadata_storage.CatalogProjectionSnapshot {
            const tables = try alloc.alloc(metadata_table_manager.TableRecord, 1);
            errdefer alloc.free(tables);
            tables[0] = try metadata_table_manager.cloneTable(alloc, .{ .table_id = 7, .requires_statement_timeline = true, .name = "docs", .indexes_json = "{}" });
            errdefer metadata_table_manager.freeTable(alloc, tables[0]);
            const ranges = try alloc.alloc(metadata_table_manager.RangeRecord, 1);
            errdefer alloc.free(ranges);
            ranges[0] = try metadata_table_manager.cloneRange(alloc, .{
                .group_id = 7001,
                .table_id = 7,
                .start_key = "",
                .end_key = null,
                .restore_backup_id = "backup",
                .restore_location = "file:///backup",
                .restore_snapshot_path = "groups/1.afb",
                .restore_artifact_sha256 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                .restore_native_manifest_size_bytes = 123,
                .restore_native_manifest_sha256 = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789",
            });
            return .{ .metadata_incarnation = null, .catalog_revision = 1, .tables = tables, .ranges = ranges };
        }
    };
    const alloc = std.testing.allocator;
    var reader: CatalogProjectionReader = .{};
    defer reader.deinit(alloc);
    const source: CatalogProjectionReader.Source = .{ .ptr = undefined, .vtable = &.{ .ensure_listener_registered = Source.ensureListener, .catalog_epoch = Source.epoch, .capture_projection = Source.capture } };
    const FakeClock = struct {
        fn now(_: ?*anyopaque, _: std.Io.Clock) std.Io.Timestamp {
            return .{ .nanoseconds = 1 };
        }
    };
    var vtable = std.testing.io.vtable.*;
    vtable.now = FakeClock.now;
    const clock: std.Io = .{ .userdata = null, .vtable = &vtable };
    var point = try reader.tableRoutingSnapshotWithBudget(alloc, 1, source, "docs", .{
        .io = @import("antfly_runtime_abi").io_abi.Borrow.init(&clock),
        .deadline_ns = std.time.ns_per_s,
    });
    defer reader.freeRoutingSnapshot(alloc, &point);
    try std.testing.expectEqualStrings("backup", point.ranges[0].restore_backup_id);
    try std.testing.expectEqualStrings("file:///backup", point.ranges[0].restore_location);
    try std.testing.expectEqualStrings("groups/1.afb", point.ranges[0].restore_snapshot_path);
    try std.testing.expectEqual(@as(u64, 123), point.ranges[0].restore_native_manifest_size_bytes);
    try std.testing.expectEqual(@as(usize, 64), point.ranges[0].restore_artifact_sha256.len);
    try std.testing.expectEqual(@as(usize, 64), point.ranges[0].restore_native_manifest_sha256.len);
    var compact = try reader.routingSnapshot(alloc, 1, source, null);
    defer reader.freeRoutingSnapshot(alloc, &compact);
    try std.testing.expectEqualStrings("", compact.ranges[0].restore_backup_id);
}

test "catalog projection churn returns coherent snapshots and only caches stable captures" {
    const FakeSource = struct {
        epoch: u64 = 0,
        revision: u64 = 0,
        captures: usize = 0,
        advance_epoch_during_capture: bool = true,

        fn source(self: *@This()) CatalogProjectionReader.Source {
            return .{ .ptr = self, .vtable = &.{
                .ensure_listener_registered = ensureListenerRegistered,
                .catalog_epoch = catalogEpoch,
                .capture_projection = captureProjection,
            } };
        }

        fn ensureListenerRegistered(_: *anyopaque) !void {}

        fn catalogEpoch(ptr: *anyopaque) u64 {
            return cast(ptr).epoch;
        }

        fn captureProjection(
            ptr: *anyopaque,
            _: std.mem.Allocator,
            _: u64,
            input: ProjectionBudget,
        ) !metadata_storage.CatalogProjectionSnapshot {
            try input.checkpoint();
            const self = cast(ptr);
            self.captures += 1;
            self.revision += 1;
            if (self.advance_epoch_during_capture) self.epoch += 1;
            return .{
                .metadata_incarnation = null,
                .catalog_revision = self.revision,
                .tables = &.{},
                .ranges = &.{},
            };
        }

        fn cast(ptr: *anyopaque) *@This() {
            return @ptrCast(@alignCast(ptr));
        }
    };

    var fake = FakeSource{};
    var reader: CatalogProjectionReader = .{};
    defer reader.deinit(std.testing.allocator);

    var first = try reader.routingSnapshot(std.testing.allocator, 91, fake.source(), null);
    reader.freeRoutingSnapshot(std.testing.allocator, &first);
    try std.testing.expectEqual(@as(usize, 1), fake.captures);
    try std.testing.expect(!reader.cache.reusable);

    var second = try reader.routingSnapshot(std.testing.allocator, 91, fake.source(), null);
    reader.freeRoutingSnapshot(std.testing.allocator, &second);
    try std.testing.expectEqual(@as(usize, 2), fake.captures);
    try std.testing.expect(!reader.cache.reusable);

    fake.advance_epoch_during_capture = false;
    var stable = try reader.routingSnapshot(std.testing.allocator, 91, fake.source(), null);
    reader.freeRoutingSnapshot(std.testing.allocator, &stable);
    try std.testing.expectEqual(@as(usize, 3), fake.captures);
    try std.testing.expect(reader.cache.reusable);

    var cached = try reader.routingSnapshot(std.testing.allocator, 91, fake.source(), null);
    reader.freeRoutingSnapshot(std.testing.allocator, &cached);
    try std.testing.expectEqual(@as(usize, 3), fake.captures);

    const routing = try reader.acquireRoutingGeneration(std.testing.allocator, 91, fake.source(), null);
    defer routing.release();
    const again = try reader.acquireRoutingGeneration(std.testing.allocator, 91, fake.source(), null);
    defer again.release();
    try std.testing.expect(routing == again);
    const planning = try reader.acquireJoinPlanning(std.testing.allocator, 91, fake.source(), .{});
    defer planning.release();
    const planning_again = try reader.acquireJoinPlanning(std.testing.allocator, 91, fake.source(), .{});
    defer planning_again.release();
    try std.testing.expect(planning == planning_again);
    try std.testing.expectEqual(@as(usize, 3), fake.captures);
    fake.epoch += 1;
    const replaced = try reader.acquireRoutingGeneration(std.testing.allocator, 91, fake.source(), null);
    defer replaced.release();
    try std.testing.expect(routing != replaced);
    try std.testing.expectEqual(@as(u64, 3), routing.indexed.snapshot.value.catalog_revision);
    try std.testing.expectEqual(@as(u64, 4), replaced.indexed.snapshot.value.catalog_revision);
}

test "catalog projection cache rejects revision regression within one authority" {
    const FakeSource = struct {
        epoch: u64 = 1,
        revision: u64 = 7,

        fn source(self: *@This()) CatalogProjectionReader.Source {
            return .{ .ptr = self, .vtable = &.{
                .ensure_listener_registered = ensureListenerRegistered,
                .catalog_epoch = catalogEpoch,
                .capture_projection = captureProjection,
            } };
        }

        fn ensureListenerRegistered(_: *anyopaque) !void {}

        fn catalogEpoch(ptr: *anyopaque) u64 {
            return cast(ptr).epoch;
        }

        fn captureProjection(
            ptr: *anyopaque,
            _: std.mem.Allocator,
            _: u64,
            _: ProjectionBudget,
        ) !metadata_storage.CatalogProjectionSnapshot {
            const self = cast(ptr);
            return .{
                .metadata_incarnation = null,
                .catalog_revision = self.revision,
                .tables = &.{},
                .ranges = &.{},
            };
        }

        fn cast(ptr: *anyopaque) *@This() {
            return @ptrCast(@alignCast(ptr));
        }
    };

    var fake = FakeSource{};
    var reader: CatalogProjectionReader = .{};
    defer reader.deinit(std.testing.allocator);

    var initial = try reader.routingSnapshot(std.testing.allocator, 91, fake.source(), null);
    reader.freeRoutingSnapshot(std.testing.allocator, &initial);
    fake.epoch += 1;
    fake.revision -= 1;
    try std.testing.expectError(
        error.CatalogProjectionRevisionRegressed,
        reader.routingSnapshot(std.testing.allocator, 91, fake.source(), null),
    );
    try std.testing.expectEqual(@as(u64, 7), reader.cache.snapshot.?.value.catalog_revision);
}

test "catalog projection cache coalesces concurrent refreshes outside its mutex" {
    const FakeSource = struct {
        captures: std.atomic.Value(u64) = .init(0),
        entered: std.Io.Event = .unset,
        proceed: std.Io.Event = .unset,

        fn source(self: *@This()) CatalogProjectionReader.Source {
            return .{ .ptr = self, .vtable = &.{
                .ensure_listener_registered = ensureListenerRegistered,
                .catalog_epoch = catalogEpoch,
                .capture_projection = captureProjection,
            } };
        }

        fn ensureListenerRegistered(_: *anyopaque) !void {}
        fn catalogEpoch(_: *anyopaque) u64 {
            return 1;
        }
        fn captureProjection(
            ptr: *anyopaque,
            _: std.mem.Allocator,
            _: u64,
            _: ProjectionBudget,
        ) !metadata_storage.CatalogProjectionSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = self.captures.fetchAdd(1, .acq_rel);
            self.entered.set(std.Options.debug_io);
            self.proceed.waitUncancelable(std.Options.debug_io);
            return .{ .metadata_incarnation = null, .catalog_revision = 1, .tables = &.{}, .ranges = &.{} };
        }
    };
    const Worker = struct {
        reader: *CatalogProjectionReader,
        source: CatalogProjectionReader.Source,
        failure: ?anyerror = null,

        fn run(self: *@This()) void {
            var snapshot = self.reader.routingSnapshot(std.testing.allocator, 91, self.source, null) catch |err| {
                self.failure = err;
                return;
            };
            self.reader.freeRoutingSnapshot(std.testing.allocator, &snapshot);
        }
    };

    var fake: FakeSource = .{};
    var reader: CatalogProjectionReader = .{};
    defer reader.deinit(std.testing.allocator);
    var first = Worker{ .reader = &reader, .source = fake.source() };
    var second = Worker{ .reader = &reader, .source = fake.source() };
    var first_thread = try std.testing.io.concurrent(Worker.run, .{&first});
    defer {
        fake.proceed.set(std.Options.debug_io);
        first_thread.await(std.testing.io);
    }
    fake.entered.waitUncancelable(std.Options.debug_io);
    var second_thread = try std.testing.io.concurrent(Worker.run, .{&second});
    defer {
        fake.proceed.set(std.Options.debug_io);
        second_thread.await(std.testing.io);
    }

    const waiter_deadline = platform_time.monotonicNs() + 5 * std.time.ns_per_s;
    while (true) {
        reader.lock();
        const waiter_joined = if (reader.build_flight) |flight| flight.refs.load(.acquire) >= 2 else false;
        reader.unlock();
        if (waiter_joined) break;
        if (platform_time.monotonicNs() >= waiter_deadline) return error.TestUnexpectedResult;
        platform_clock.Clock.real().sleepMs(1);
    }
    fake.proceed.set(std.Options.debug_io);
    first_thread.await(std.testing.io);
    second_thread.await(std.testing.io);

    try std.testing.expect(first.failure == null);
    try std.testing.expect(second.failure == null);
    try std.testing.expectEqual(@as(u64, 1), fake.captures.load(.acquire));
    const diagnostics = reader.diagnostics();
    try std.testing.expectEqual(@as(u64, 1), diagnostics.refresh_builds);
    try std.testing.expectEqual(@as(u64, 1), diagnostics.coalesced_waits);
}

test "catalog projection waiter retries a shorter builder timeout" {
    try checkProjectionWaiter(false);
}

test "catalog projection waiter recovers a canceled policy builder" {
    try checkProjectionWaiter(true);
}

fn checkProjectionWaiter(cancel: bool) !void {
    const FakeSource = struct {
        captures: std.atomic.Value(u64) = .init(0),
        first_entered: std.Io.Event = .unset,
        release_first: std.Io.Event = .unset,

        fn source(self: *@This()) CatalogProjectionReader.Source {
            return .{ .ptr = self, .vtable = &.{
                .ensure_listener_registered = ensureListenerRegistered,
                .catalog_epoch = catalogEpoch,
                .capture_projection = captureProjection,
            } };
        }

        fn ensureListenerRegistered(_: *anyopaque) !void {}
        fn catalogEpoch(_: *anyopaque) u64 {
            return 1;
        }
        fn captureProjection(
            ptr: *anyopaque,
            _: std.mem.Allocator,
            _: u64,
            _: ProjectionBudget,
        ) !metadata_storage.CatalogProjectionSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const ordinal = self.captures.fetchAdd(1, .acq_rel);
            if (ordinal == 0) {
                self.first_entered.set(std.Options.debug_io);
                self.release_first.waitUncancelable(std.Options.debug_io);
            }
            return .{ .metadata_incarnation = null, .catalog_revision = 1, .tables = &.{}, .ranges = &.{} };
        }
    };
    const Worker = struct {
        reader: *CatalogProjectionReader,
        source: CatalogProjectionReader.Source,
        timeout_ns: u64,
        deadline_ns: u64 = 0,
        failure: ?anyerror = null,
        stop: ?*const std.atomic.Value(bool) = null,

        fn run(self: *@This()) void {
            self.deadline_ns = platform_time.monotonicNs() + self.timeout_ns;
            if (self.stop) |signal| {
                _ = self.reader.privacyPolicyBindingWithBudget(std.testing.allocator, 91, self.source, "docs", .{
                    .deadline_ns = self.deadline_ns,
                    .cancellation = .fromAtomic(signal),
                }) catch |err| {
                    self.failure = err;
                    return;
                };
                return;
            }
            var snapshot = self.reader.routingSnapshot(std.testing.allocator, 91, self.source, self.deadline_ns) catch |err| {
                self.failure = err;
                return;
            };
            self.reader.freeRoutingSnapshot(std.testing.allocator, &snapshot);
        }
    };

    var fake: FakeSource = .{};
    var reader: CatalogProjectionReader = .{};
    defer reader.deinit(std.testing.allocator);
    var stop = std.atomic.Value(bool).init(false);
    var short = Worker{
        .reader = &reader,
        .source = fake.source(),
        .timeout_ns = if (cancel) 5 * std.time.ns_per_s else std.time.ns_per_s,
        .stop = if (cancel) &stop else null,
    };
    var short_thread = try std.testing.io.concurrent(Worker.run, .{&short});
    defer {
        fake.release_first.set(std.Options.debug_io);
        short_thread.await(std.testing.io);
    }
    try fake.first_entered.waitTimeout(std.Options.debug_io, .{
        .duration = .{ .raw = .fromSeconds(5), .clock = .awake },
    });
    var patient = Worker{
        .reader = &reader,
        .source = fake.source(),
        .timeout_ns = 5 * std.time.ns_per_s,
    };
    var patient_thread = try std.testing.io.concurrent(Worker.run, .{&patient});
    defer {
        fake.release_first.set(std.Options.debug_io);
        patient_thread.await(std.testing.io);
    }

    const waiter_deadline = platform_time.monotonicNs() + 5 * std.time.ns_per_s;
    while (true) {
        reader.lock();
        const waiter_joined = if (reader.build_flight) |flight| flight.refs.load(.acquire) >= 2 else false;
        reader.unlock();
        if (waiter_joined) break;
        if (platform_time.monotonicNs() >= waiter_deadline) return error.TestUnexpectedResult;
        platform_clock.Clock.real().sleepMs(1);
    }
    if (cancel) {
        stop.store(true, .release);
    } else {
        while (platform_time.monotonicNs() < short.deadline_ns) {
            platform_clock.Clock.real().sleepMs(1);
        }
    }
    fake.release_first.set(std.Options.debug_io);
    short_thread.await(std.testing.io);
    patient_thread.await(std.testing.io);

    try std.testing.expectEqualStrings(if (cancel) "Canceled" else "CatalogRoutingSnapshotTimeout", @errorName(short.failure orelse return error.ExpectedBuilderFailure));
    try std.testing.expect(patient.failure == null);
    try std.testing.expectEqual(@as(u64, 2), fake.captures.load(.acquire));
    const diagnostics = reader.diagnostics();
    try std.testing.expectEqual(@as(u64, 2), diagnostics.refresh_builds);
    try std.testing.expectEqual(@as(u64, 1), diagnostics.coalesced_waits);
}

test "catalog projection timeout does not publish a late build" {
    const FakeSource = struct {
        entered: std.Io.Event = .unset,
        proceed: std.Io.Event = .unset,

        fn source(self: *@This()) CatalogProjectionReader.Source {
            return .{ .ptr = self, .vtable = &.{
                .ensure_listener_registered = ensureListenerRegistered,
                .catalog_epoch = catalogEpoch,
                .capture_projection = captureProjection,
            } };
        }

        fn ensureListenerRegistered(_: *anyopaque) !void {}
        fn catalogEpoch(_: *anyopaque) u64 {
            return 1;
        }
        fn captureProjection(
            ptr: *anyopaque,
            _: std.mem.Allocator,
            _: u64,
            _: ProjectionBudget,
        ) !metadata_storage.CatalogProjectionSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.entered.set(std.Options.debug_io);
            self.proceed.waitUncancelable(std.Options.debug_io);
            return .{ .metadata_incarnation = null, .catalog_revision = 1, .tables = &.{}, .ranges = &.{} };
        }
    };
    const Worker = struct {
        reader: *CatalogProjectionReader,
        source: CatalogProjectionReader.Source,
        deadline_ns: u64 = 0,
        failure: ?anyerror = null,

        fn run(self: *@This()) void {
            // Start the budget on the worker, not before scheduling it. The
            // parent releases capture only after this deadline expires.
            self.deadline_ns = platform_time.monotonicNs() + std.time.ns_per_s;
            var snapshot = self.reader.routingSnapshot(std.testing.allocator, 91, self.source, self.deadline_ns) catch |err| {
                self.failure = err;
                return;
            };
            self.reader.freeRoutingSnapshot(std.testing.allocator, &snapshot);
        }
    };

    var fake: FakeSource = .{};
    var reader: CatalogProjectionReader = .{};
    defer reader.deinit(std.testing.allocator);
    var worker = Worker{
        .reader = &reader,
        .source = fake.source(),
    };
    var thread = try std.testing.io.concurrent(Worker.run, .{&worker});
    defer {
        fake.proceed.set(std.Options.debug_io);
        thread.await(std.testing.io);
    }
    // A worker that exits before capture must fail the test instead of
    // leaving the harness blocked on an event that can never be signaled.
    try fake.entered.waitTimeout(std.Options.debug_io, .{
        .duration = .{ .raw = .fromSeconds(5), .clock = .awake },
    });
    while (platform_time.monotonicNs() < worker.deadline_ns) {
        platform_clock.Clock.real().sleepMs(1);
    }
    fake.proceed.set(std.Options.debug_io);
    thread.await(std.testing.io);

    try std.testing.expect(worker.failure != null);
    try std.testing.expectEqualStrings("CatalogRoutingSnapshotTimeout", @errorName(worker.failure.?));
    reader.lock();
    defer reader.unlock();
    try std.testing.expect(reader.cachedSnapshotLocked() == null);
}

test "catalog retained WAL replay preserves durable metadata while applied watermark catches up" {
    const raft = @import("raft_engine");
    const raft_storage = @import("../raft/storage/mod.zig");
    const state_machine = @import("../raft/state_machine/mod.zig");
    const metadata_machine = @import("../raft/state_machine/metadata.zig");
    const group_id: u64 = 9223372036854775809;
    const alloc = std.testing.allocator;
    const Source = struct {
        store: *metadata_storage.RaftApplyStore,
        epoch: std.atomic.Value(u64) = .init(1),
        registered: bool = false,

        fn source(self: *@This()) CatalogProjectionReader.Source {
            return .{ .ptr = self, .vtable = &.{
                .ensure_listener_registered = ensureListenerRegistered,
                .catalog_epoch = catalogEpoch,
                .capture_projection = captureProjection,
            } };
        }

        fn ensureListenerRegistered(ptr: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.registered) return;
            try self.store.addProjectionListener(.{
                .ptr = self,
                .vtable = &.{ .on_projection_signal = onProjection },
            });
            self.registered = true;
        }

        fn onProjection(ptr: *anyopaque, signal: metadata_storage.ProjectionSignal) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            switch (signal.kind) {
                .metadata_incarnation, .table, .range => _ = self.epoch.fetchAdd(1, .release),
                else => {},
            }
        }

        fn catalogEpoch(ptr: *anyopaque) u64 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.epoch.load(.acquire);
        }

        fn captureProjection(ptr: *anyopaque, allocator: std.mem.Allocator, group: u64, input: ProjectionBudget) !metadata_storage.CatalogProjectionSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.store.captureCatalogProjectionWithBudget(allocator, group, input);
        }
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/retained-catalog", .{tmp.sub_path});
    defer alloc.free(root);
    const wal_root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/retained-wal", .{tmp.sub_path});
    defer alloc.free(wal_root);
    var layout = try raft_storage.ReplicaPathLayout.initForReplica(alloc, wal_root, group_id, 2);
    defer layout.deinit(alloc);
    const initialize = try metadata_storage.encodeTransitionCommand(alloc, .{
        .initialize_metadata_incarnation = "11111111111111111111111111111111".*,
    });
    defer alloc.free(initialize);
    const old_table = try metadata_storage.encodeTransitionCommand(alloc, .{
        .upsert_table = .{ .table_id = 7, .requires_statement_timeline = true, .name = "retained-old", .schema_json = "{}", .indexes_json = "{}" },
    });
    defer alloc.free(old_table);
    const new_table = try metadata_storage.encodeTransitionCommand(alloc, .{
        .upsert_table = .{ .table_id = 7, .requires_statement_timeline = true, .name = "retained-new", .schema_json = "{}", .indexes_json = "{}" },
    });
    defer alloc.free(new_table);
    const entries = [_]raft.core.Entry{
        .{ .index = 1, .term = 1, .data = initialize },
        .{ .index = 2, .term = 1, .data = old_table },
        .{ .index = 3, .term = 1 },
        .{ .index = 4, .term = 1, .data = new_table },
        .{ .index = 5, .term = 1 },
    };
    {
        var initial_wal = try raft_storage.WalReplicaState.init(alloc, layout, .{ .applied_watermark_persist_interval = 1 });
        defer initial_wal.deinit();
        try initial_wal.seedConfStateIfEmpty(&.{ 1, 2, 3 });
        try initial_wal.groupStorage().persistReady(group_id, .{
            .entries = &entries,
            .hard_state = .{ .current_term = 1, .commit_index = 5 },
        });
        try initial_wal.setAppliedIndex(1);
        try initial_wal.flushForShutdown();
        var initial_store = try metadata_storage.RaftApplyStore.init(alloc, .{ .root_dir = root });
        defer initial_store.deinit();
        for ([_][]const raft.core.Entry{ entries[0..4], entries[4..] }) |batch| {
            const encoded = try state_machine.encodeCommittedEntries(alloc, batch);
            defer alloc.free(encoded);
            try initial_store.snapshotBuilder().applyBatch(.{
                .group_id = group_id,
                .commit_index = batch[batch.len - 1].index,
                .entries_bytes = encoded,
            });
        }
    }
    var store = try metadata_storage.RaftApplyStore.init(alloc, .{ .root_dir = root });
    defer store.deinit();
    var wal = try raft_storage.WalReplicaState.init(alloc, layout, .{ .applied_watermark_persist_interval = 1 });
    defer wal.deinit();
    try std.testing.expectEqual(@as(u64, 1), wal.appliedIndex());
    try std.testing.expectEqual(@as(u64, 5), (try store.latestCheckpoint(group_id)).?.commit_index);
    var source = Source{ .store = &store };
    var reader: CatalogProjectionReader = .{};
    defer reader.deinit(alloc);
    var before = try reader.routingSnapshot(alloc, group_id, source.source(), null);
    defer reader.freeRoutingSnapshot(alloc, &before);
    try std.testing.expectEqual(@as(u64, 4), before.catalog_revision);
    try std.testing.expectEqual(@as(usize, 1), before.tables.len);
    try std.testing.expectEqualStrings("retained-new", before.tables[0].name);
    try std.testing.expectEqual("11111111111111111111111111111111".*, (try store.captureCatalogCursor(group_id)).metadata_incarnation.?);
    const epoch = source.epoch.load(.acquire);
    var node = try raft.core.RawNode.init(alloc, .{
        .id = 2,
        .group_id = group_id,
        .peers = &.{ 1, 2, 3 },
        .applied = wal.appliedIndex(),
        .max_committed_size_per_ready = 1,
        .election_tick = 10,
        .heartbeat_tick = 1,
    }, wal.storage());
    defer node.deinit();
    const Sink = struct {
        fn set(ptr: *anyopaque, group: u64, index: u64) !void {
            try std.testing.expectEqual(group_id, group);
            const state: *raft_storage.WalReplicaState = @ptrCast(@alignCast(ptr));
            try state.setAppliedIndex(index);
        }
    };
    var machine = metadata_machine.MetadataStateMachine{
        .alloc = alloc,
        .snapshot_builder = store.snapshotBuilder(),
        .applied_sink = .{ .ptr = &wal, .vtable = &.{ .set_applied_index = Sink.set } },
    };
    for (2..6) |expected_index| {
        const ready = node.ready();
        try std.testing.expect(ready.snapshot == null);
        try std.testing.expectEqual(@as(usize, 1), ready.committed_entries.len);
        try std.testing.expectEqual(@as(u64, @intCast(expected_index)), ready.committed_entries[0].index);
        try wal.groupStorage().persistReady(group_id, ready);
        try machine.stateMachine().applyReady(group_id, ready.snapshot, ready.committed_entries, ready.read_states);
        node.advance(ready);
        try std.testing.expectEqual(@as(u64, @intCast(expected_index)), node.status().applied_index);
        try std.testing.expectEqual(@as(u64, @intCast(expected_index)), wal.appliedIndex());
        std.debug.print("retained-wal-probe replayed={d} durable_before=5 durable_now={d} revision_before={d} revision_now={d}\n", .{
            expected_index, (try store.latestCheckpoint(group_id)).?.commit_index, before.catalog_revision, (try store.captureCatalogCursor(group_id)).revision,
        });
        var current = try reader.routingSnapshot(alloc, group_id, source.source(), null);
        defer reader.freeRoutingSnapshot(alloc, &current);
        try std.testing.expectEqualDeep(before.tables, current.tables);
        try std.testing.expectEqual(before.catalog_revision, current.catalog_revision);
        try std.testing.expectEqual(@as(u64, 5), (try store.latestCheckpoint(group_id)).?.commit_index);
        try std.testing.expectEqual(epoch, source.epoch.load(.acquire));
    }
    try std.testing.expectEqual(@as(u64, 5), wal.appliedIndex());
    try std.testing.expectEqual(@as(u64, 5), node.status().applied_index);
}

test "privacy compact bindings exclude retained job bytes and refresh at semantic publication" {
    const a = std.testing.allocator;
    var fixtures = std.heap.ArenaAllocator.init(a);
    defer fixtures.deinit();
    const f = fixtures.allocator();
    const catalog = @import("antfly_local_sources").privacy_catalog;
    var resource = try catalog.next(f, null, .{ .mode = .redact_for_search_and_ai, .fields = &.{"body"} }, null);
    const key = try f.alloc(u8, 900 * 1024);
    @memset(key, 'k');
    const raw = try std.json.Stringify.valueAlloc(f, .{ .key = key, .error_code = "Failed" }, .{});
    const failure = try std.json.parseFromSliceLeaky(std.json.Value, f, raw, .{});
    var details: std.json.Value = .{ .array = std.array_list.Managed(std.json.Value).init(f) };
    try details.array.append(failure);
    for (0..16) |_| _ = try catalog.startScan(f, &resource, "", "", 100);
    for (@constCast(resource.scans)) |*scan| {
        scan.phase = .failed;
        scan.failures = details;
        scan.failed = 1;
    }
    const Fixture = struct {
        indexes: []const u8,
        epoch_value: u64 = 1,
        captures: usize = 0,
        fn listen(_: *anyopaque) !void {}
        fn epoch(ptr: *anyopaque) u64 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.epoch_value;
        }
        fn capture(ptr: *anyopaque, alloc: std.mem.Allocator, _: u64, _: ProjectionBudget) !metadata_storage.CatalogProjectionSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.captures += 1;
            const tables = try alloc.alloc(metadata_table_manager.TableRecord, 2);
            errdefer alloc.free(tables);
            tables[0] = try metadata_table_manager.cloneTable(alloc, .{ .table_id = 7, .requires_statement_timeline = true, .name = "docs", .schema_json = "{}", .indexes_json = self.indexes });
            errdefer metadata_table_manager.freeTable(alloc, tables[0]);
            tables[1] = try metadata_table_manager.cloneTable(alloc, .{ .table_id = 8, .requires_statement_timeline = true, .name = "bad", .schema_json = "{}", .indexes_json = "{\"_privacy\":{}}" });
            return .{ .metadata_incarnation = @splat('1'), .catalog_revision = self.epoch_value, .tables = tables, .ranges = &.{} };
        }
    };
    var fixture = Fixture{ .indexes = try catalog.install(f, "{}", resource) };
    const source: CatalogProjectionReader.Source = .{ .ptr = &fixture, .vtable = &.{ .ensure_listener_registered = Fixture.listen, .catalog_epoch = Fixture.epoch, .capture_projection = Fixture.capture } };
    var reader: CatalogProjectionReader = .{};
    defer reader.deinit(a);
    const first = try reader.privacyPolicyBinding(a, 9, source, "docs", null);
    try std.testing.expectEqual(resource.policy_version, first.policy_version);
    try std.testing.expectEqual(@as(u64, 1), first.catalog_revision);

    // Cancel only after the warm lease is retained. It must be released
    // without delivering the result or disturbing later policy checks.
    const AfterPin = struct {
        reader: *const CatalogProjectionReader,
        hits: u64,

        fn canceled(ptr: *const anyopaque) bool {
            const self: *const @This() = @ptrCast(@alignCast(ptr));
            return self.reader.cache_hits.load(.monotonic) != self.hits;
        }
    };
    const stop = AfterPin{ .reader = &reader, .hits = reader.cache_hits.load(.monotonic) };
    try std.testing.expectError(error.Canceled, reader.privacyPolicyBindingWithBudget(a, 9, source, "docs", .{
        .cancellation = .{ .ptr = &stop, .is_cancelled_fn = AfterPin.canceled },
    }));
    try std.testing.expectEqual(@as(usize, 1), reader.cache.snapshot.?.refs.load(.acquire));

    var budget = @import("antfly_inference_work").BoundedInvocationAllocator.init(a, 0);
    for (0..100) |_| {
        const result = try reader.privacyPolicyBinding(budget.allocator(), 9, source, "docs", null);
        try std.testing.expectEqual(first.policy_version, result.policy_version);
    }
    try std.testing.expectEqual(@as(usize, 0), budget.peak_live_bytes);
    try std.testing.expectEqual(@as(usize, 1), fixture.captures);
    try std.testing.expectError(error.InvalidPrivacyCatalog, reader.privacyPolicyBinding(a, 9, source, "bad", null));
    const missing = try reader.privacyPolicyBinding(budget.allocator(), 9, source, "missing", null);
    try std.testing.expect(std.mem.allEqual(u8, &missing.policy_version, 0));
    std.debug.print("\nPrivacy compact binding catalog_bytes={} warm_capture_peak_bytes={} reads=100\n", .{ fixture.indexes.len, budget.peak_live_bytes });
    // A semantic replacement must invalidate the cached binding, while a bad
    // neighbor table cannot poison the healthy table's metadata generation.
    const monitor = try catalog.next(f, resource, .{ .mode = .monitor, .fields = &.{"body"} }, try catalog.etag(f, resource));
    fixture.indexes = try catalog.install(f, fixture.indexes, monitor);
    fixture.epoch_value += 1;
    const replaced = try reader.privacyPolicyBinding(a, 9, source, "docs", null);
    try std.testing.expect(std.mem.allEqual(u8, &replaced.policy_version, 0));
    try std.testing.expectEqual(@as(u64, 2), replaced.catalog_revision);
    try std.testing.expectEqual(@as(usize, 2), fixture.captures);
    try std.testing.expectError(error.CatalogRoutingSnapshotTimeout, reader.privacyPolicyBinding(a, 9, source, "docs", 1));
}

test "catalog projection routing generation cancellation preserves shared flights and recovers builders" {
    const a = std.testing.allocator;
    const Cancel = struct {
        calls: usize = 0,
        limit: usize = 4,
        canceled: bool = false,
        fn check(raw: *const anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            self.calls += 1;
            return self.canceled or self.calls >= self.limit;
        }
    };
    const Fake = struct {
        token: *Cancel,
        cancel_capture: bool = false,
        captures: usize = 0,
        fn listen(_: *anyopaque) !void {}
        fn epoch(_: *anyopaque) u64 {
            return 1;
        }
        fn captureProjection(raw: *anyopaque, _: std.mem.Allocator, _: u64, input: ProjectionBudget) !metadata_storage.CatalogProjectionSnapshot {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.captures += 1;
            if (self.cancel_capture) {
                self.token.canceled = true;
                if (!input.cancellation.isCancelled()) return error.MissingProjectionCancellation;
            }
            try input.checkpoint();
            return .{ .metadata_incarnation = null, .catalog_revision = 1, .tables = &.{}, .ranges = &.{} };
        }
        fn source(self: *@This()) CatalogProjectionReader.Source {
            return .{ .ptr = self, .vtable = &.{ .ensure_listener_registered = listen, .catalog_epoch = epoch, .capture_projection = captureProjection } };
        }
    };
    var token: Cancel = .{};
    var fake: Fake = .{ .token = &token };
    var reader: CatalogProjectionReader = .{};
    defer reader.deinit(a);
    const budget: @import("../api/table_catalog.zig").RoutingBudget = .{ .cancellation = .{ .ptr = &token, .is_cancelled_fn = Cancel.check } };
    const flight = try a.create(CatalogProjectionReader.BuildFlight);
    flight.* = .{ .alloc = a };
    reader.build_flight = flight;
    try std.testing.expectError(error.Canceled, reader.acquireRoutingGenerationWithBudget(a, 91, fake.source(), budget));
    try std.testing.expectEqual(@as(usize, 1), flight.refs.load(.acquire));
    const OnJoin = struct {
        fn canceled(raw: *const anyopaque) bool {
            const joined: *const CatalogProjectionReader.BuildFlight = @ptrCast(@alignCast(raw));
            return joined.refs.load(.acquire) > 1;
        }
    };
    try std.testing.expectError(error.Canceled, reader.privacyPolicyBindingWithBudget(a, 91, fake.source(), "docs", .{
        .deadline_ns = platform_time.monotonicNs() +| std.time.ns_per_s,
        .cancellation = .{ .ptr = flight, .is_cancelled_fn = OnJoin.canceled },
    }));
    try std.testing.expectEqual(@as(usize, 1), flight.refs.load(.acquire));
    try std.testing.expect(flight.failure == null and !flight.ready.isSet());
    reader.build_flight = null;
    flight.release();
    token = .{ .limit = 3 };
    try std.testing.expect(reader.mutex.tryLock());
    const held_result = reader.acquireRoutingGenerationWithBudget(a, 91, fake.source(), budget);
    reader.unlock();
    try std.testing.expectError(error.Canceled, held_result);
    try std.testing.expectEqual(@as(usize, 0), fake.captures);
    token = .{ .limit = std.math.maxInt(usize) };
    fake.cancel_capture = true;
    try std.testing.expectError(error.Canceled, reader.acquireRoutingGenerationWithBudget(a, 91, fake.source(), budget));
    try std.testing.expect(reader.build_flight == null);
    token.canceled = false;
    fake.cancel_capture = false;
    const generation = try reader.acquireRoutingGenerationWithBudget(a, 91, fake.source(), budget);
    generation.release();
    try std.testing.expectEqual(@as(usize, 2), fake.captures);
}
