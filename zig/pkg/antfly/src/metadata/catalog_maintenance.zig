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

//! Catalog maintenance runs under a captured group assignment. A queued
//! operation keeps the same token across admission, all reads, and every
//! publication. A later term on the same node is a different assignment.
//! Drivers supply the clock, cancellation and a catalog session. The plan,
//! progression, retry and cancellation rules live here.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const platform_time = @import("antfly_platform").time;
const api_operation = @import("antfly_local_sources").api_operation;
const Context = api_operation.RequestContext;
const Token = api_operation.GroupWorkToken;
const PlacementProgress = @import("quepaxa_initial_placement.zig").Progress;
const PlacementStep = *const fn (*anyopaque, ?u64, Context) anyerror!PlacementProgress;
const session = @import("catalog_session.zig");
const lifecycle = @import("catalog_lifecycle.zig");
const topology = @import("topology_protocol.zig");
const Sweep = @import("managed_table_coordinator.zig").Sweep;
const notification = @import("../api/sql/notifications/maintenance.zig");
const temporary = @import("../api/sql/recovery/abandoned_temporary.zig");
const retirement = @import("../api/scope_retirement_coordinator.zig");
const Call = @import("../system_catalog/server_call.zig").Call;
const feed = @import("changefeed_control.zig");
const hosted = @import("../api/catalog_recovery.zig");
const Stop = std.atomic.Value(bool);

pub const Lane = enum {
    control,
    sql,
    provisioning,
    pressure,
    reconciliation,
    certification,
    publication,
    subscriptions,
    backups,

    /// A mixed queue can still run its local jobs without transport.
    fn needsTransport(comptime self: Lane) bool {
        var populated = false;
        for (@typeInfo(Workflow).@"enum".field_names) |name| {
            const requirements = @field(Workflow, name).policy();
            if (requirements.lane != self) continue;
            populated = true;
            if (!requirements.requires_transport) return false;
        }
        if (!populated) @compileError("maintenance queue is missing its workflow");
        return true;
    }

    fn needsPrefix(self: Lane) bool {
        return self == .certification or self == .reconciliation;
    }

    fn needsApi(self: Lane) bool {
        return switch (self) {
            .control, .sql, .provisioning, .pressure, .reconciliation, .certification => false,
            .publication, .subscriptions, .backups => true,
        };
    }
};
pub const Workflow = enum {
    canceled_restore,
    changefeed_expiry,
    changefeed_pressure,
    sql_notifications,
    abandoned_namespace,
    scope_retirement,
    managed_enrollment,
    relation_catalog,
    initial_placement,
    prepared_source,
    publication_decoders,
    resolver_namespace,
    schema_migration,
    logical_publication,
    subscription_apply,
    backup_cohort,

    const Policy = struct {
        lane: Lane,
        timeout_ms: u64,
        requires_transport: bool = false,
        interval_ms: u64 = 0,
    };

    fn policy(self: Workflow) Policy {
        return switch (self) {
            .canceled_restore => .{ .lane = .control, .timeout_ms = 2000, .requires_transport = true },
            .changefeed_expiry => .{ .lane = .control, .timeout_ms = 250 },
            .changefeed_pressure => .{ .lane = .pressure, .timeout_ms = 5000, .requires_transport = true, .interval_ms = 1000 },
            .sql_notifications, .abandoned_namespace => .{ .lane = .sql, .timeout_ms = 250 },
            .scope_retirement => .{ .lane = .sql, .timeout_ms = 1000 },
            .managed_enrollment => .{ .lane = .provisioning, .timeout_ms = 15000, .requires_transport = true },
            .logical_publication => .{ .lane = .publication, .timeout_ms = 5000 },
            .subscription_apply => .{ .lane = .subscriptions, .timeout_ms = 5000, .interval_ms = 1000 },
            .backup_cohort => .{ .lane = .backups, .timeout_ms = 5000, .interval_ms = 1000 },
            .relation_catalog => .{ .lane = .reconciliation, .timeout_ms = 2000 },
            .initial_placement => .{ .lane = .reconciliation, .timeout_ms = 2000, .interval_ms = 1000 },
            .prepared_source => .{ .lane = .certification, .timeout_ms = 1000, .interval_ms = 2000, .requires_transport = true },
            .publication_decoders => .{ .lane = .certification, .timeout_ms = 1000, .interval_ms = 5000 },
            .resolver_namespace, .schema_migration => .{ .lane = .certification, .timeout_ms = 2000, .interval_ms = 1000 },
        };
    }

    fn context(self: Workflow, owner: Token, cancel: api_operation.CancellationToken) Context {
        var request: Context = .{
            .metadata_work = owner,
            .cancellation = cancel,
            .deadline_ns = platform_time.monotonicNs() +| self.policy().timeout_ms * std.time.ns_per_ms,
        };
        switch (self) {
            .canceled_restore => {
                request.setting_admin = true;
                request.principal = .{ .kind = .internal, .subject = "canceled-native-restore-cleanup" };
            },
            .changefeed_expiry, .changefeed_pressure => request.principal = .{ .kind = .internal, .subject = "changefeed-maintenance" },
            .managed_enrollment, .sql_notifications, .logical_publication, .subscription_apply, .backup_cohort => request.setting_admin = true,
            .relation_catalog, .initial_placement, .prepared_source, .publication_decoders, .resolver_namespace, .schema_migration => {
                request.principal = .{ .kind = .internal, .subject = "catalog-recovery" };
            },
            .abandoned_namespace, .scope_retirement => {
                request.setting_admin = true;
                request.schema_validation_authority = true;
                request.fk_generation_publication_authority = true;
            },
        }
        return request;
    }

    fn deferred(self: Workflow, err: anyerror) bool {
        if (self == .managed_enrollment and lifecycle.enrollmentDeferred(err)) return true;
        if (self == .changefeed_pressure) switch (err) {
            error.PrefixChanged, error.QuorumUnavailable, error.ReadSlotUnavailable, error.GroupLeaderUnavailable, error.ReadUnavailable, error.StorageReadTemporarilyUnavailable => return true,
            else => {},
        };
        if (self.policy().lane.needsApi()) switch (err) {
            error.LogicalCaptureControlChanged, error.LogicalCaptureControlMissing, error.GroupLeaderUnavailable, error.TableNotFound, error.ExternalTransactionDecisionChanged, error.QuorumUnavailable, error.PrefixChanged => return true,
            else => {},
        };
        if (self.policy().lane == .reconciliation) switch (err) {
            error.CatalogPublicationProofPending, error.ApplyBudgetExhausted, error.ResourceTemporarilyUnavailable, error.ApplicationDecoderUnavailable => return true,
            else => {},
        };
        if (self.policy().lane.needsPrefix()) switch (err) {
            error.PrefixChanged, error.QuorumUnavailable, error.ReadSlotUnavailable, error.PayloadUnavailable, error.ProposalBudgetExhausted, error.ReadApplyBudgetExhausted => return true,
            else => {},
        };
        if (self == .scope_retirement and @import("schema_validation/coordinator.zig").isDeferred(err)) return true;
        return switch (err) {
            error.NotLeader,
            error.DeadlineExceeded,
            error.Canceled,
            error.Cancelled,
            error.MetadataMutationOutcomeUnknown,
            error.MetadataMutationNotApplied,
            error.MetadataUnavailable,
            error.MetadataSnapshotUnavailable,
            error.ReadUnavailable,
            error.StorageOwnerAdmissionPending,
            error.StoreRootEnrollmentChanged,
            error.CatalogGenerationChanged,
            error.TableTopologyProtocolUpgradeRequired,
            => true,
            else => false,
        };
    }
};

pub const CanceledNativeRestoreCleanup = struct {
    const Scope = @import("native_primary_birth.zig").CanceledRestoreRange;

    after: ?Scope.WorkCursor = null,
    continue_scan: bool = false,

    /// One scheduler owns the cursor. Select work locally, then re-read
    /// the durable intent under the original assignment before draining.
    fn run(self: *CanceledNativeRestoreCleanup, svc: anytype, context: Context) !void {
        const store = svc.projectedStore() orelse return;
        const candidate = try store.nextCanceledRestoreWork(svc.alloc, svc.metadata_group_id, self.after);
        const work = candidate orelse {
            self.after = null;
            return;
        };
        // Advance the cursor even when a reserved voter is down so pending
        // ranges elsewhere in the repository can finish.
        self.after = work.cursor;
        const bytes = try @import("catalog_provisioning.zig").advanceNativeCanceledRestoreRange(svc, svc.alloc, context, work.data_group);
        defer svc.alloc.free(bytes);
        const Status = struct { pending_store_ids: []const u64 };
        const result = try record_reader.parseFromSlice(?Status, svc.alloc, bytes, .{ .ignore_unknown_fields = true });
        defer result.deinit();
        if (result.value) |state| {
            self.continue_scan = state.pending_store_ids.len == 0;
        }
    }
};

pub const ControlState = struct {
    cleanup: CanceledNativeRestoreCleanup = .{},
    expiry_after: ?feed.Id = null,
};

pub const SqlState = struct {
    notifications: notification.Cursor = .{},
    temporary_after: u64 = 0,
    scope_after: u64 = 0,
};

/// A prefix-conditional catalog must certify pending work after recovery.
/// A log-based catalog advances these projections in its normal control,
/// replication-source and reconciliation rounds. Only one driver may do so.
pub const PrefixRecovery = struct {
    relations: *const fn (*anyopaque, *bool, Context) anyerror!@import("relation_reconciliation_worker.zig").Progress,
    placement: PlacementStep,
    prepare_source: *const fn (*anyopaque, Token, *u96, Context) anyerror!void,
    activate_decoders: *const fn (*anyopaque, Token, Context) anyerror!void,
    resolver_page: *const fn (*anyopaque, Token, Context) anyerror!bool,
    finalize_migration: *const fn (*anyopaque, Token, Context) anyerror!void,
};

pub const ReconciliationState = struct {
    const placement_limit = 8;

    prefer_gc: bool = false,
    next_relation_ns: u64 = 0,
    placement_cursor: ?u64 = null,

    // Keep the assignment and deadline for the entire turn. Each committed
    // voter set invalidates the old cut, so read a new one before publishing
    // another group. Ambiguous errors and blocked prerequisites always yield.
    fn place(self: *ReconciliationState, ptr: *anyopaque, step: PlacementStep, request: Context) !void {
        for (0..placement_limit) |_| {
            try request.ensureActive();
            const previous = self.placement_cursor;
            self.placement_cursor = null;
            const progress = try step(ptr, previous, request);
            self.placement_cursor = progress.cursor();
            if (progress != .published) return;
        }
    }

    fn run(self: *ReconciliationState, comptime job: Workflow, ptr: *anyopaque, prefix: PrefixRecovery, request: Context) !void {
        switch (job) {
            .relation_catalog => {
                if (platform_time.monotonicNs() < self.next_relation_ns) return;
                // Bound a run of immediate successors by one assignment, one
                // deadline and a page budget. Leave time for placement.
                for (0..8) |_| {
                    try request.ensureActive();
                    switch (try prefix.relations(ptr, &self.prefer_gc, request)) {
                        .advanced => continue,
                        .scanning => break,
                        .idle => {
                            self.next_relation_ns = platform_time.monotonicNs() +| std.time.ns_per_s;
                            break;
                        },
                    }
                }
            },
            .initial_placement => try self.place(ptr, prefix.placement, request),
            else => unreachable,
        }
    }
};

/// A failed WAL can be recovered by the mounted checkpoint worker. Reports
/// and peer catch-up must stay available while that recovery is in progress.
pub fn deferStorageFailure(err: anyerror) bool {
    return switch (err) {
        error.NoSpaceLeft, error.DiskQuota, error.RecoveryRequired, error.ApplicationRecoveryRequired => true,
        else => false,
    };
}

pub const CertificationState = struct { source_after: u96 = 0 };

fn State(comptime lane: Lane) type {
    return switch (lane) {
        .control => ControlState,
        .sql => SqlState,
        .provisioning => Sweep,
        .pressure => @import("catalog_pressure.zig").Scan,
        .publication, .subscriptions, .backups => struct {},
        .reconciliation => ReconciliationState,
        .certification => CertificationState,
    };
}

/// Worker code uses the same operation definitions and decoder admission
/// as SQL, REST and internal catalog RPCs. The caller cannot replace the
/// assignment and the backend still verifies it at the commit boundary.
pub fn callAssigned(svc: anytype, owner: Token, a: std.mem.Allocator, context: Context, input: Call) anyerror![]u8 {
    switch (input.policy().worker) {
        .none => return error.Forbidden,
        .maintenance => {},
        .index => if (!context.index_publication_authority) return error.Forbidden,
        .publication => if (!context.setting_admin) return error.Forbidden,
    }
    const owned = try session.assignedContext(context, owner);
    try session.validateWorkAuthority(svc, owned);
    return @import("../system_catalog/operations.zig").call(svc, a, owned, input);
}

fn Source(comptime Ptr: type) type {
    return struct {
        svc: Ptr,
        owner: Token,

        pub fn systemCatalog(self: *@This(), a: std.mem.Allocator, request: Context, input: Call) ![]u8 {
            return callAssigned(self.svc, self.owner, a, request, input);
        }

        fn dispatch(ptr: *anyopaque, a: std.mem.Allocator, request: Context, input: Call) anyerror![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.systemCatalog(a, request, input);
        }
    };
}

pub fn expireChangefeeds(svc: anytype, now: u64, after: ?feed.Id, request: Context) !?feed.Id {
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const page = try store.scanChangefeedMaintenance(svc.alloc, svc.metadata_group_id, now, after);
    for (page.items()) |id| {
        try request.ensureActive();
        feed.expireOnService(svc, store, svc.alloc, id, now, request) catch |err| switch (err) {
            error.ChangefeedConflict => continue,
            else => return err,
        };
    }
    return page.next;
}

pub fn Host(comptime Session: type) type {
    return struct {
        const Self = @This();
        const Public = session.PublicCall(Session);
        ptr: *anyopaque,
        io: std.Io,
        transport: bool,
        prefix: ?PrefixRecovery = null,
        failure: ?*std.atomic.Value(u16) = null,
        recovery: ?hosted.Driver = null,
        stop: ?*Stop = null,

        fn cancellation(self: Self) api_operation.CancellationToken {
            return if (self.stop) |stop| .fromAtomic(stop) else .none;
        }

        pub fn acquire(self: Self, comptime lane: Lane) !Token {
            const request: Context = .{
                .cancellation = self.cancellation(),
                .deadline_ns = platform_time.monotonicNs() +| 250 * std.time.ns_per_ms,
            };
            try request.ensureActive();
            var call = Public.init(self.ptr, request);
            const svc = call.servicePtr();
            if (comptime lane == .control and @hasDecl(Session, "tryAcquireCatalogWork")) return svc.tryAcquireCatalogWork(request);
            return svc.acquireCatalogWork(request);
        }

        pub fn execute(self: Self, comptime job: Workflow, progress: *State(job.policy().lane), owner: Token) !void {
            const request = job.context(owner, self.cancellation());
            try request.ensureActive();
            var public = Public.init(self.ptr, request);
            const svc = public.servicePtr();
            // Never refresh stale queued work with a new local assignment.
            if (comptime job.policy().lane == .control and @hasDecl(Session, "tryAcquireCatalogWork")) {
                if (!std.meta.eql(owner, try svc.tryAcquireCatalogWork(request))) return error.NotLeader;
            } else try session.validateWorkAuthority(svc, request);
            const group = svc.metadata_group_id;
            if (group != owner.group) return error.NotLeader;
            switch (job) {
                .canceled_restore => {
                    progress.cleanup.continue_scan = false;
                    try progress.cleanup.run(svc, request);
                },
                .changefeed_pressure => {
                    try progress.step(svc, platform_time.realtimeNs() / std.time.ns_per_s, platform_time.monotonicNs(), request);
                },
                .changefeed_expiry => {
                    const now = platform_time.realtimeNs() / std.time.ns_per_s;
                    if (now == 0) return;
                    // A conditional session needs a certified cut before it
                    // reads the expiry page. A local scan only selects work,
                    // each destination then checks its revision and owner.
                    if (@hasDecl(Session, "prepareMaintenanceScan")) try svc.prepareMaintenanceScan(request);
                    progress.expiry_after = try expireChangefeeds(svc, now, progress.expiry_after, request);
                },
                .logical_publication, .subscription_apply, .backup_cohort => {
                    const driver = self.recovery orelse return error.MissingCatalogRecovery;
                    try driver.run(driver.ptr, .{ .kind = @field(hosted.Kind, @tagName(job)), .context = request });
                },
                .relation_catalog, .initial_placement => {
                    const prefix = self.prefix orelse return error.MissingCatalogRecovery;
                    progress.run(job, self.ptr, prefix, request) catch |err| {
                        if (!job.deferred(err) and !deferStorageFailure(err)) {
                            if (self.failure) |failure| _ = failure.cmpxchgStrong(0, @intFromError(err), .acq_rel, .acquire);
                        }
                        return err;
                    };
                },
                .prepared_source, .publication_decoders, .resolver_namespace, .schema_migration => {
                    const prefix = self.prefix orelse return error.MissingCatalogRecovery;
                    switch (job) {
                        .prepared_source => try prefix.prepare_source(self.ptr, owner, &progress.source_after, request),
                        .publication_decoders => try prefix.activate_decoders(self.ptr, owner, request),
                        .resolver_namespace => {
                            // Bound a long bootstrap by both page count and time.
                            for (0..8) |_| {
                                try request.ensureActive();
                                if (!try prefix.resolver_page(self.ptr, owner, request)) break;
                            }
                        },
                        .schema_migration => try prefix.finalize_migration(self.ptr, owner, request),
                        else => unreachable,
                    }
                },
                .managed_enrollment => {
                    progress.assign(owner);
                    try lifecycle.enrollNext(svc, svc.alloc, progress, request);
                },
                .sql_notifications, .abandoned_namespace, .scope_retirement => {
                    const SqlSource = Source(@TypeOf(svc));
                    var source = SqlSource{ .svc = svc, .owner = owner };
                    switch (job) {
                        .sql_notifications, .abandoned_namespace => {
                            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
                            const activation = (try store.topologyActivation(group)) orelse return;
                            if (job == .sql_notifications) {
                                if (activation.version < topology.sql_notifications_version) return;
                                while (try notification.advanceCatalog(svc.alloc, self.io, &source, request, group, false, &progress.notifications))
                                    try request.ensureActive();
                            } else {
                                if (activation.version < topology.sql_relation_persistence_version) return;
                                try temporary.stepCatalog(svc.alloc, &source, group, &progress.temporary_after, request);
                            }
                        },
                        .scope_retirement => {
                            const driver = retirement.CatalogDriver{
                                .alloc = svc.alloc,
                                .io = self.io,
                                .source = &source,
                                .call = SqlSource.dispatch,
                                .group = group,
                            };
                            progress.scope_after = try driver.step(progress.scope_after, request);
                        },
                        else => unreachable,
                    }
                },
            }
        }
    };
}

/// Every workflow is scheduled from this single exhaustive registry. A
/// cycle has one driver. An error leaves the durable intent to be observed
/// on the next cycle, never replayed using an uncertain result.
pub fn Cycle(comptime lane: Lane) type {
    return struct {
        const Self = @This();
        const count = @typeInfo(Workflow).@"enum".field_names.len;
        owner: ?Token = null,
        progress: State(lane) = .{},
        last_errors: [count]?anyerror = @splat(null),
        next_ns: [count]u64 = @splat(0),

        pub fn run(self: *Self, host: anytype, owner: Token) void {
            if (self.owner == null or !std.meta.eql(self.owner.?, owner)) {
                self.* = .{ .owner = owner };
            }
            inline for (@typeInfo(Workflow).@"enum".field_names, 0..) |name, i| {
                const job = @field(Workflow, name);
                if (comptime job.policy().lane != lane) continue;
                if (!job.policy().requires_transport or host.transport) due: {
                    if (comptime job.policy().interval_ms != 0) {
                        const now = platform_time.monotonicNs();
                        if (now < self.next_ns[i]) break :due;
                        self.next_ns[i] = now +| job.policy().interval_ms * std.time.ns_per_ms;
                    }
                    if (host.execute(job, &self.progress, owner)) {
                        self.last_errors[i] = null;
                    } else |err| {
                        if (err == error.NotLeader or err == error.Canceled or err == error.Cancelled) return;
                        if (!job.deferred(err) and (self.last_errors[i] == null or self.last_errors[i].? != err))
                            std.log.warn("catalog maintenance deferred operation={s} err={s}", .{ name, @errorName(err) });
                        self.last_errors[i] = err;
                    }
                }
            }
        }
    };
}

pub const Control = struct {
    lane: std.Io.Mutex = .init,
    next_scan_ns: u64 = 0,
    cycle: Cycle(.control) = .{},

    pub fn tick(self: *Control, host: anytype) void {
        if (!self.lane.tryLock()) return;
        defer self.lane.unlock(std.Options.debug_io);
        const now = platform_time.monotonicNs();
        if (now < self.next_scan_ns) {
            if (!self.cycle.progress.cleanup.continue_scan or !host.transport) return;
            // A completed range unlocks one more drain candidate without
            // accelerating the independent changefeed poll.
            const owner = self.cycle.owner orelse return;
            self.cycle.progress.cleanup.continue_scan = false;
            host.execute(.canceled_restore, &self.cycle.progress, owner) catch return;
            return;
        }
        const token = host.acquire(.control) catch return;
        self.next_scan_ns = now +| std.time.ns_per_s;
        self.cycle.run(host, token);
    }
};

/// All background jobs admitted in one pass belong to one assignment.
/// A busy queue needs no new observation. A failed observation ends this
/// pass, bounding time spent taking the runtime lock during a handoff.
const Admission = struct {
    observed: bool = false,
    owner: ?Token = null,

    fn capture(self: *Admission, host: anytype, comptime lane: Lane) !?Token {
        if (!self.observed) {
            self.observed = true;
            self.owner = try host.acquire(lane);
        }
        return self.owner;
    }
};

/// A job lane can hold this reservation while a different node takes
/// ownership. Keep its original assignment until completion or cancellation.
pub fn Scheduled(comptime lane: Lane) type {
    return struct {
        const Self = @This();
        busy: std.atomic.Value(bool) = .init(false),
        token: Token = undefined,
        cycle: Cycle(lane) = .{},

        fn reserve(self: *Self, host: anytype, admission: *Admission) !bool {
            if (self.busy.swap(true, .acq_rel)) return false;
            errdefer self.finish();
            self.token = (try admission.capture(host, lane)) orelse {
                self.finish();
                return false;
            };
            return true;
        }

        pub fn run(self: *Self, host: anytype) void {
            self.cycle.run(host, self.token);
        }

        pub fn finish(self: *Self) void {
            self.busy.store(false, .release);
        }
    };
}

/// Both hosted engines use the backend job lane for work that can block
/// on remote storage or SQL recovery. Control, ownership renewal and restore
/// dispatch never execute a provisioning sweep inline. The host closes the
/// job owner before destroying these stable callback addresses.
pub fn Background(comptime Driver: type) type {
    return struct {
        const Self = @This();
        const interval_ns = 500 * std.time.ns_per_ms;

        next_ns: u64 = 0,
        sql: Queue(.sql) = .{},
        provisioning: Queue(.provisioning) = .{},
        pressure: Queue(.pressure) = .{},
        publication: Queue(.publication) = .{},
        subscriptions: Queue(.subscriptions) = .{},
        backups: Queue(.backups) = .{},
        reconciliation: Queue(.reconciliation) = .{},
        certification: Queue(.certification) = .{},

        fn Queue(comptime lane: Lane) type {
            return struct {
                driver: Driver = undefined,
                scheduled: Scheduled(lane) = .{},

                fn submit(self: *@This(), driver: Driver, jobs: anytype, owner_id: u64, admission: *Admission) !void {
                    if ((comptime lane.needsTransport()) and !driver.transport) return;
                    if (lane.needsApi() and driver.recovery == null) return;
                    if (lane.needsPrefix() and driver.prefix == null) return;
                    if (!try self.scheduled.reserve(driver, admission)) return;
                    errdefer self.scheduled.finish();
                    self.driver = driver;
                    try jobs.submit(.{
                        .owner_id = owner_id,
                        .class = .maintenance,
                        .ptr = self,
                        .run = run,
                        .deinit = release,
                    });
                }

                fn run(ptr: *anyopaque) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.scheduled.run(self.driver);
                }

                fn release(ptr: *anyopaque) void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.scheduled.finish();
                }
            };
        }

        pub fn tick(self: *Self, driver: Driver, jobs: anytype, owner_id: u64, now_ns: u64) void {
            if (now_ns < self.next_ns) return;
            self.next_ns = now_ns +| interval_ns;
            var admission: Admission = .{};
            inline for (@typeInfo(Lane).@"enum".field_names) |name| {
                if (comptime @field(Lane, name) == .control) continue;
                @field(self, name).submit(driver, jobs, owner_id, &admission) catch |err| {
                    if (err != error.Canceled and err != error.Cancelled and !@import("authority.zig").isRetryableError(err))
                        std.log.warn("catalog maintenance scheduling deferred lane={s} err={s}", .{ name, @errorName(err) });
                };
            }
        }
    };
}

/// Local session leases can be renewed without catalog ownership. Once
/// fenced dispatch is ready, schedule the owner-only work as well.
pub fn scheduleSessions(api: anytype) void {
    api.scheduleSessionMaintenance() catch |err| {
        if (!@import("authority.zig").isRetryableError(err) and err != error.Canceled and err != error.Cancelled)
            std.log.warn("catalog session maintenance deferred err={s}", .{@errorName(err)});
    };
}

test "catalog maintenance bounds reconciliation, yields to placement and clears cursors on handback" {
    const Fixture = struct {
        transport: bool = true,
        stopping: Stop = .init(false),
        relations_seen: usize = 0,
        placements_seen: usize = 0,
        cut: ?u64 = null,
        generation: u64 = 0,
        reject: bool = false,
        cancel_at: ?usize = null,

        pub fn execute(self: *@This(), comptime job: Workflow, state: *ReconciliationState, owner: Token) !void {
            const request = job.context(owner, .fromAtomic(&self.stopping));
            try request.ensureActive();
            try state.run(job, self, .{
                .relations = relations,
                .placement = placement,
                .prepare_source = noSource,
                .activate_decoders = noActivation,
                .resolver_page = noPage,
                .finalize_migration = noActivation,
            }, request);
        }

        fn relations(raw: *anyopaque, prefer_gc: *bool, request: Context) !@import("relation_reconciliation_worker.zig").Progress {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.relations_seen += 1;
            self.generation = request.metadata_work.?.generation;
            if (self.cancel_at == self.relations_seen) self.stopping.store(true, .release);
            if (self.reject) return error.PrefixChanged;
            prefer_gc.* = true;
            return .advanced;
        }

        fn placement(raw: *anyopaque, cursor: ?u64, request: Context) !PlacementProgress {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.placements_seen += 1;
            self.cut = cursor;
            if (request.metadata_work.?.generation != self.generation) return error.NotLeader;
            return .{ .idle = self.generation };
        }

        fn noSource(_: *anyopaque, _: Token, _: *u96, _: Context) !void {
            return error.UnexpectedWorkflow;
        }

        fn noActivation(_: *anyopaque, _: Token, _: Context) !void {
            return error.UnexpectedWorkflow;
        }

        fn noPage(_: *anyopaque, _: Token, _: Context) !bool {
            return error.UnexpectedWorkflow;
        }
    };
    var fixture: Fixture = .{};
    var cycle: Cycle(.reconciliation) = .{};
    var assignment = Token{ .engine = .quepaxa, .group = 2, .node = 5, .generation = 1, .incarnation = @splat(7) };
    cycle.run(&fixture, assignment);
    try std.testing.expectEqual(8, fixture.relations_seen);
    try std.testing.expectEqual(1, fixture.placements_seen);
    try std.testing.expectEqual(assignment.generation, cycle.progress.placement_cursor.?);
    try std.testing.expect(cycle.progress.prefer_gc);

    // The same owner can see a competing proposal before placing its page.
    // Resume from its cut, with no blind resubmission of the first command.
    cycle.next_ns = @splat(0);
    fixture.reject = true;
    cycle.run(&fixture, assignment);
    try std.testing.expectEqual(9, fixture.relations_seen);
    try std.testing.expectEqual(assignment.generation, fixture.cut.?);
    assignment.generation += 2;
    cycle.run(&fixture, assignment);
    try std.testing.expectEqual(3, fixture.placements_seen);
    try std.testing.expect(fixture.cut == null);
    try std.testing.expect(!cycle.progress.prefer_gc);
    try std.testing.expectEqual(assignment.generation, cycle.progress.placement_cursor.?);

    fixture.reject = false;
    fixture.cancel_at = fixture.relations_seen + 1;
    cycle.next_ns = @splat(0);
    cycle.run(&fixture, assignment);
    try std.testing.expectEqual(fixture.cancel_at.?, fixture.relations_seen);
    try std.testing.expectEqual(3, fixture.placements_seen);
}

test "catalog maintenance bounds reconciliation to committed initial placements under one assignment and deadline" {
    const Fixture = struct {
        stopping: Stop = .init(false),
        seen: usize = 0,
        first_cut: ?u64 = null,
        deadline: ?u64 = null,
        next: PlacementProgress = .published,
        cancel: bool = false,
        reject: bool = false,

        fn step(raw: *anyopaque, cursor: ?u64, request: Context) !PlacementProgress {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(self.deadline, request.deadline_ns);
            try std.testing.expectEqual(7, request.metadata_work.?.generation);
            try std.testing.expectEqual(if (self.seen == 0) self.first_cut else null, cursor);
            self.seen += 1;
            if (self.cancel) self.stopping.store(true, .release);
            if (self.reject) return error.PrefixChanged;
            return self.next;
        }
    };
    const owner = Token{ .engine = .quepaxa, .group = 2, .node = 5, .generation = 7, .incarnation = @splat(7) };
    var fixture = Fixture{ .first_cut = 11 };
    const request = Workflow.initial_placement.context(owner, .fromAtomic(&fixture.stopping));
    fixture.deadline = request.deadline_ns;
    var state = ReconciliationState{ .placement_cursor = fixture.first_cut };
    try state.place(&fixture, Fixture.step, request);
    try std.testing.expectEqual(ReconciliationState.placement_limit, fixture.seen);
    try std.testing.expectEqual(null, state.placement_cursor);

    fixture.seen = 0;
    fixture.first_cut = null;
    fixture.next = .{ .idle = 28 };
    try state.place(&fixture, Fixture.step, request);
    try std.testing.expectEqual(1, fixture.seen);
    try std.testing.expectEqual(@as(?u64, 28), state.placement_cursor);

    fixture.seen = 0;
    fixture.first_cut = 28;
    fixture.next = .deferred;
    try state.place(&fixture, Fixture.step, request);
    try std.testing.expectEqual(1, fixture.seen);
    try std.testing.expectEqual(null, state.placement_cursor);

    fixture.seen = 0;
    fixture.first_cut = null;
    fixture.next = .published;
    fixture.reject = true;
    try std.testing.expectError(error.PrefixChanged, state.place(&fixture, Fixture.step, request));
    try std.testing.expectEqual(1, fixture.seen);
    fixture.seen = 0;
    fixture.reject = false;
    var expired = request;
    expired.deadline_ns = 0;
    try std.testing.expectError(error.DeadlineExceeded, state.place(&fixture, Fixture.step, expired));
    try std.testing.expectEqual(0, fixture.seen);
    fixture.cancel = true;
    try std.testing.expectError(error.Canceled, state.place(&fixture, Fixture.step, request));
    try std.testing.expectEqual(1, fixture.seen);
}

test "catalog maintenance schedules every applicable workflow under its initial assignment" {
    const Fixture = struct {
        const count = @typeInfo(Workflow).@"enum".field_names.len;
        current: Token,
        transport: bool = true,
        recovery: ?void = {},
        prefix: ?void = null,
        stop: Stop = .init(false),
        calls: [count]u8 = @splat(0),
        attempts: usize = 0,
        captures: usize = 0,
        transient: bool = false,

        pub fn acquire(self: *@This(), comptime _: Lane) !Token {
            self.captures += 1;
            if (self.stop.load(.acquire)) return error.Canceled;
            return self.current;
        }

        pub fn acquireCatalogWork(self: *@This(), request: Context) !Token {
            try request.ensureActive();
            return self.current;
        }

        pub fn execute(self: *@This(), comptime job: Workflow, _: *State(job.policy().lane), owner: Token) !void {
            self.attempts += 1;
            const request = job.context(owner, .fromAtomic(&self.stop));
            try std.testing.expect(request.deadline_ns != null);
            try session.validateWorkAuthority(self, request);
            self.calls[@backingInt(job)] += 1;
            if (self.transient and job == .sql_notifications) return error.MetadataMutationOutcomeUnknown;
        }

        fn exercise(self: *@This(), comptime lane: Lane) !void {
            var task: Scheduled(lane) = .{};
            var admission: Admission = .{};
            try std.testing.expect(try task.reserve(self, &admission));
            try std.testing.expect(!try task.reserve(self, &admission));
            task.run(self);
            task.finish();
        }
    };

    const Jobs = struct {
        const Job = @import("antfly_local_sources").storage_background_runtime.Job;
        pending: [@typeInfo(Lane).@"enum".field_names.len - 1]?Job = @splat(null),
        submissions: usize = 0,
        refuse: bool = false,

        pub fn submit(self: *@This(), job: Job) !void {
            if (self.refuse) return error.Canceled;
            for (&self.pending) |*entry| if (entry.* == null) {
                self.submissions += 1;
                entry.* = job;
                return;
            };
            return error.TestUnexpectedResult;
        }

        fn drain(self: *@This(), run: bool) !void {
            for (&self.pending) |*entry| {
                const job = entry.* orelse continue;
                entry.* = null;
                defer job.deinit(job.ptr);
                try std.testing.expectEqual(@as(u64, 9), job.owner_id);
                try std.testing.expectEqual(.maintenance, job.class);
                if (run) try job.execute();
            }
        }
    };

    inline for (@typeInfo(hosted.Kind).@"enum".field_names) |name| {
        const job = @field(Workflow, name);
        try std.testing.expect(job.policy().lane.needsApi());
    }
    inline for (.{ .raft, .quepaxa }) |engine| {
        var fixture: Fixture = .{ .current = .{
            .engine = engine,
            .group = 2,
            .node = 5,
            .generation = 1,
            .incarnation = @splat(7),
        } };
        const certifies = engine == .quepaxa;
        if (certifies) fixture.prefix = {};
        // An indeterminate step cannot replay within the same tick or
        // starve independent cleanup that follows it.
        fixture.transient = true;
        inline for (@typeInfo(Lane).@"enum".field_names) |name| {
            const lane = @field(Lane, name);
            if (!lane.needsPrefix() or certifies) try fixture.exercise(lane);
        }
        inline for (@typeInfo(Workflow).@"enum".field_names, 0..) |name, i| {
            const job = @field(Workflow, name);
            try std.testing.expectEqual(@as(u8, if (!certifies and job.policy().lane.needsPrefix()) 0 else 1), fixture.calls[i]);
        }
        fixture.transient = false;
        fixture.transport = false;
        inline for (@typeInfo(Lane).@"enum".field_names) |name| {
            const lane = @field(Lane, name);
            if (!lane.needsPrefix() or certifies) try fixture.exercise(lane);
        }
        inline for (@typeInfo(Workflow).@"enum".field_names, 0..) |name, i| {
            const job = @field(Workflow, name);
            try std.testing.expectEqual(@as(u8, if (!certifies and job.policy().lane.needsPrefix()) 0 else if (job.policy().requires_transport) 1 else 2), fixture.calls[i]);
        }
        fixture.transport = true;
        fixture.calls = @splat(0);
        var task: Scheduled(.provisioning) = .{};
        var admission: Admission = .{};
        try std.testing.expect(try task.reserve(&fixture, &admission));
        const stale = task.token;
        fixture.current.node = 8;
        fixture.current.generation += 1;
        task.run(&fixture);
        fixture.current.node = stale.node;
        fixture.current.generation += 1;
        task.run(&fixture);
        fixture.current = stale;
        fixture.current.incarnation = @splat(4);
        task.run(&fixture);
        fixture.current = stale;
        fixture.stop.store(true, .release);
        task.run(&fixture);
        task.finish();
        admission = .{};
        try std.testing.expectError(error.Canceled, task.reserve(&fixture, &admission));
        for (fixture.calls) |n| try std.testing.expectEqual(@as(u8, 0), n);
        fixture.stop.store(false, .release);
        admission = .{};
        try std.testing.expect(try task.reserve(&fixture, &admission));
        task.run(&fixture);
        task.finish();
        try std.testing.expectEqual(@as(u8, 1), fixture.calls[@backingInt(Workflow.managed_enrollment)]);

        var jobs: Jobs = .{ .refuse = true };
        var tasks: Background(*Fixture) = .{};
        fixture.calls = @splat(0);
        fixture.transient = false;
        fixture.captures = 0;
        fixture.stop.store(true, .release);
        tasks.tick(&fixture, &jobs, 9, 0);
        try std.testing.expectEqual(@as(usize, 1), fixture.captures);
        try std.testing.expectEqual(@as(usize, 0), jobs.submissions);
        fixture.stop.store(false, .release);
        tasks.tick(&fixture, &jobs, 9, std.time.ns_per_s / 2);
        try std.testing.expectEqual(@as(usize, 2), fixture.captures);
        try std.testing.expect(!tasks.provisioning.scheduled.busy.load(.acquire));
        try std.testing.expect(!tasks.sql.scheduled.busy.load(.acquire));
        jobs.refuse = false;
        tasks.tick(&fixture, &jobs, 9, std.time.ns_per_s);
        try std.testing.expectEqual(@as(usize, 3), fixture.captures);
        tasks.tick(&fixture, &jobs, 9, 2 * std.time.ns_per_s);
        try std.testing.expectEqual(@as(usize, 3), fixture.captures);
        var expected_jobs: usize = 0;
        inline for (@typeInfo(Lane).@"enum".field_names) |name| {
            const lane = @field(Lane, name);
            if (lane != .control and (!lane.needsPrefix() or certifies)) expected_jobs += 1;
        }
        try std.testing.expectEqual(expected_jobs, jobs.submissions);
        fixture.current.generation += 2;
        try jobs.drain(true);
        for (fixture.calls) |n| try std.testing.expectEqual(@as(u8, 0), n);
        tasks.tick(&fixture, &jobs, 9, 3 * std.time.ns_per_s);
        try jobs.drain(false);
        try std.testing.expect(!tasks.provisioning.scheduled.busy.load(.acquire));
        try std.testing.expect(!tasks.sql.scheduled.busy.load(.acquire));
        tasks.tick(&fixture, &jobs, 9, 4 * std.time.ns_per_s);
        try jobs.drain(true);
        inline for (@typeInfo(Workflow).@"enum".field_names, 0..) |name, i| {
            const job = @field(Workflow, name);
            try std.testing.expectEqual(@as(u8, if (job.policy().lane == .control or (!certifies and job.policy().lane.needsPrefix())) 0 else 1), fixture.calls[i]);
        }
        // The API can be absent on a control-only replica. Suppress its
        // work at admission without disturbing SQL or storage maintenance.
        fixture.recovery = null;
        jobs.submissions = 0;
        tasks.tick(&fixture, &jobs, 9, 5 * std.time.ns_per_s);
        inline for (@typeInfo(Lane).@"enum".field_names) |name| {
            const lane = @field(Lane, name);
            if (comptime lane == .control) continue;
            const expected = !lane.needsApi() and (!lane.needsPrefix() or certifies);
            try std.testing.expectEqual(expected, @field(tasks, name).scheduled.busy.load(.acquire));
        }
        try jobs.drain(false);
        fixture.transport = false;
        tasks.tick(&fixture, &jobs, 9, 6 * std.time.ns_per_s);
        try std.testing.expect(!tasks.provisioning.scheduled.busy.load(.acquire));
        try std.testing.expect(!tasks.pressure.scheduled.busy.load(.acquire));
        try std.testing.expect(tasks.sql.scheduled.busy.load(.acquire));
        try std.testing.expectEqual(certifies, tasks.certification.scheduled.busy.load(.acquire));
        try std.testing.expectEqual(certifies, tasks.reconciliation.scheduled.busy.load(.acquire));
        try jobs.drain(false);
    }
}
