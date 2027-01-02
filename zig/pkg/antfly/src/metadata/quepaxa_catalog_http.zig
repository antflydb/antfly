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

//! Metadata routing and table lifecycle backed by the hosted QuePaxa catalog.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const ProofPolicy = @import("hybrid_proof.zig").Policy;
const proof_decoder = @import("catalog_proof_decoder.zig");
const platform_time = @import("antfly_platform").time;
const api = @import("api.zig");
const extension_operations = @import("extension_operations.zig");
const compact_snapshot = @import("compact_snapshot.zig");
const AdminSnapshotSource = @import("admin_snapshot_source.zig");
const http = @import("http_server.zig");
const statement_routes = @import("http_routes.zig");
const operation = @import("antfly_local_sources").api_operation;
const RoutingBudget = @import("../api/table_catalog.zig").RoutingBudget;
const topology = @import("table_topology_mutations.zig");
const topology_protocol = @import("topology_protocol.zig");
const topology_projection = @import("table_topology_projection.zig");
const Catalog = @import("quepaxa_catalog.zig");
const initial_placement = @import("initial_placement.zig");
const restore_staging = @import("restore_staging.zig");
const WorkToken = @import("job_state.zig").WorkToken;
const tables = @import("../api/tables.zig");
const manager = @import("table_manager.zig");
const storage = @import("storage/mod.zig");
const service = @import("service.zig");
const node_operations = @import("node_operations.zig");
const report_baseline = @import("store_report_baseline.zig");
const report_update = @import("store_report_update.zig");
const runtime_status_protocol = @import("runtime_status_protocol.zig");
const transition_commit = @import("transition_commit.zig");
const changefeed_metadata = @import("../api/changefeed_metadata.zig");
const changefeed_control = @import("changefeed_control.zig");
const pg_publication = @import("pg_publication.zig");
const changefeed_pressure = @import("../api/changefeed_pressure.zig");
const AppliedCommand = @import("../common/replicated_write.zig").AppliedCommand;
const maintenance = @import("catalog_maintenance.zig");
const transaction_sessions = @import("transaction_session_wire.zig");
const source_scopes = @import("../api/source_scope_metadata.zig");

/// Retry the same immutable command after a lost prefix race. Each attempt
/// recaptures the projection and reruns the operation's own validation.
fn retryUnapplied(
    session: anytype,
    request: operation.RequestContext,
    comptime submit: anytype,
    args: anytype,
) anyerror!@typeInfo(@TypeOf(@call(.auto, submit, .{session} ++ args))).error_union.payload {
    return retryAtCut(session, request, submit, args, null);
}

// Catalog commands and store reports compete with maintenance on the same
// replicated prefix. Retry only the immutable step that lost admission.
// Never restart a SQL statement or a connection handshake.
fn retryAtCut(
    session: anytype,
    request: operation.RequestContext,
    comptime submit: anytype,
    args: anytype,
    contention_io: ?std.Io,
) anyerror!@typeInfo(@TypeOf(@call(.auto, submit, .{session} ++ args))).error_union.payload {
    const previously_submitted = if (request.sql_completion_submission) |observed| observed.* else false;
    const immediate = 4;
    const delays_ms = [_]u32{ 1, 2, 4, 8 };
    const max_attempts: usize = immediate + delays_ms.len;
    for (0..max_attempts) |attempt| {
        try request.ensureActive();
        return @call(.auto, submit, .{session} ++ args) catch |err| {
            if (err != error.MetadataMutationNotApplied) return err;
            if (request.sql_completion_submission) |observed| observed.* = previously_submitted;
            if (attempt + 1 == max_attempts) return err;
            // A burst of store reports can win several consecutive slots.
            // Only spend additional time when the caller has a bounded
            // deadline. Stagger contenders before recapturing the prefix.
            if (attempt + 1 >= immediate and contention_io == null) {
                const remaining = (try request.remainingTimeoutMs()) orelse return err;
                const window_ms = @as(u64, 2) << @intCast(attempt + 1 - immediate);
                const delay_ms = 1 + platform_time.monotonicNs() % window_ms;
                if (remaining <= delay_ms) return err;
                platform_time.sleepNs(delay_ms * std.time.ns_per_ms);
            }
            session.discardReadCut();
            if (attempt + 1 >= immediate and contention_io != null) {
                const delay = delays_ms[attempt + 1 - immediate];
                if (try request.remainingTimeoutMs()) |remaining| {
                    if (remaining <= delay) return err;
                }
                try contention_io.?.sleep(.fromMilliseconds(delay), .awake);
            }
            continue;
        };
    }
    unreachable;
}

// One administrative step owns one retry budget. Only a lost conditional
// slot can be retried. In particular a quorum timeout or a failed projection
// must leave outcome recovery to the caller with the original plan.
fn successorChange(
    comptime Result: type,
    session: anytype,
    request: operation.RequestContext,
    comptime submit: anytype,
    input: anytype,
) anyerror!Result {
    if (!request.setting_admin) return error.Forbidden;
    const Attempt = struct {
        fn run(current: @TypeOf(session), context: operation.RequestContext, command: @TypeOf(input)) !Result {
            const group = current.group;
            return AdapterFor(@TypeOf(group.*)).runRequest(Result, group, context, submit, .{ group, command }) catch |err| switch (err) {
                error.PrefixChanged => error.MetadataMutationNotApplied,
                error.ApplicationDecoderUnavailable => error.TableTopologyProtocolUpgradeRequired,
                else => err,
            };
        }
    };
    return retryAtCut(session, request, Attempt.run, .{ request, input }, session.group.peer.io);
}

pub const TestDriver = if (@import("builtin").is_test) struct {
    pub const CheckpointCommand = @import("managed_checkpoint_change.zig").Command;
    pub fn readQuorum(group: anytype, request: operation.RequestContext, required: u64) !u64 {
        return AdapterFor(@TypeOf(group.*)).observe(group, request, .quorum, required);
    }

    pub const enrollmentSweep = @import("managed_table_coordinator.zig").Sweep;
    pub const retry = retryUnapplied;
    pub const retryAtPrefix = retryAtCut;
    pub const changeSuccessor = successorChange;

    pub fn definitionAt(group: anytype, name: []const u8, cut: *Catalog.ReadCut) !api.AdminSnapshot {
        var mutation = AdapterFor(@TypeOf(group.*)).CatalogMutation.init(group, .{});
        const result = try mutation.tableDefinitionSnapshot(name);
        cut.* = mutation.cut.?;
        return result;
    }

    pub fn transitionAt(group: anytype, request: operation.RequestContext, cut: Catalog.ReadCut, command: storage.TransitionCommand) !Catalog.CommittedReceipt {
        var mutation = AdapterFor(@TypeOf(group.*)).CatalogMutation.init(group, request);
        mutation.cut = cut;
        return mutation.proposeTransitionCommandWithReceiptObserved(command, request.sql_completion_submission);
    }

    pub fn journaledAt(group: anytype, request: operation.RequestContext, cut: Catalog.ReadCut, command: storage.TransitionCommand) !Catalog.CommittedReceipt {
        var mutation = AdapterFor(@TypeOf(group.*)).CatalogMutation.init(group, request);
        mutation.cut = cut;
        return mutation.proposeJournaledCatalogWithReceipt(command, request.sql_completion_submission);
    }

    pub const retirement = @import("relational_retirement.zig");
    pub const sessionRecord = @import("transaction_session_record.zig");
    pub const sessionWire = transaction_sessions;
    pub const notifications = @import("../system_catalog/sql_notifications.zig");
    pub const SqlState = maintenance.SqlState;
    pub const ControlState = maintenance.ControlState;
    pub const CertificationState = maintenance.CertificationState;
    pub const sqlLocks = @import("../system_catalog/lock_authority.zig");
    pub const workerSource = catalogWorkerSource;
    pub const indexPublication = @import("relational_index/publication.zig");
    pub const publicationScheduler = @import("catalog_publication.zig").Scheduler;
    pub const indexWorker = makeIndexWorker;
    pub const indexAuth = @import("../api/internal_service_auth.zig").Config;
    pub const catalogCall = @import("../system_catalog/server_call.zig").Call;
    pub const catalogJournal = @import("../system_catalog/catalog_mutations.zig");
    pub const publicationInstallation = @import("../system_catalog/replication/installation.zig");
    pub const publicationJournal = @import("../system_catalog/replication/decision_journal.zig");
    pub const publicationWorker = @import("../api/logical_replication_capture_worker.zig");
    pub const logicalReplication = @import("../system_catalog/replication/logical_replication.zig");
    pub const resolverSchemaFingerprint = @import("resolver_authority.zig").schemaFingerprint;
    pub const abandonedNamespaceStep = @import("../api/sql/recovery/abandoned_temporary.zig").stepCatalog;
    pub const temporaryNamespace = @import("retirement/scope/temporary_namespace_fixture.zig");
    pub const scopeRetirement = @import("retirement/scope/ledger.zig");
    pub const relationBootWire = @import("sql/relation_lifecycle/boot_wire.zig");
    pub const relationBoot = @import("sql/relation_lifecycle/boots.zig");
} else struct {};

fn AdapterFor(comptime Group: type) type {
    return struct {
        const Adapter = @This();

        fn runRequest(comptime T: type, self: *Group, request: operation.RequestContext, comptime call: anytype, args: anytype) !T {
            try request.ensureActive();
            const io = self.peer.io;
            const remaining = try request.remainingTimeoutMs();
            if (remaining == null and request.cancellation.ptr == null) {
                return @call(.auto, call, args);
            }
            const Task = struct {
                fn run(task_io: std.Io, arguments: @TypeOf(args), done: *std.Io.Event) anyerror!T {
                    defer done.set(task_io);
                    return @call(.auto, call, arguments);
                }
            };
            const end = if (remaining) |ms| std.Io.Clock.Timestamp.fromNow(io, .{ .clock = .awake, .raw = .fromMilliseconds(ms) }) else null;
            var done: std.Io.Event = .unset;
            var task = io.concurrent(Task.run, .{ io, args, &done }) catch return error.MetadataSnapshotUnavailable;
            defer _ = task.cancel(io) catch {};
            while (!done.isSet()) {
                try request.ensureActive();
                const limit = if (request.cancellation.ptr != null) blk: {
                    const next_poll = std.Io.Clock.Timestamp.fromNow(io, .{ .clock = .awake, .raw = .fromMilliseconds(10) });
                    break :blk if (end) |deadline| (if (deadline.compare(.lt, next_poll)) deadline else next_poll) else next_poll;
                } else end.?;
                done.waitTimeout(io, .{ .deadline = limit }) catch |err| switch (err) {
                    error.Timeout => continue,
                    else => return err,
                };
            }
            try request.ensureActive();
            return task.await(io);
        }

        // Only repeat observations without an application callback. A new
        // barrier needs fresh probes, the same capabilities and the original
        // caller deadline. A failed projection, capture or mutation may have
        // already published an effect and must never enter this loop.
        const Observation = enum {
            quorum,
            ranked,
            catalog_cut,
            worker_cut,
            owner,

            fn Input(comptime kind: Observation) type {
                return switch (kind) {
                    .quorum => u64,
                    .worker_cut => WorkToken,
                    else => void,
                };
            }

            fn Result(comptime kind: Observation) type {
                return switch (kind) {
                    .quorum, .ranked => u64,
                    .catalog_cut, .worker_cut => Catalog.ReadCut,
                    .owner => WorkToken,
                };
            }
        };

        fn observe(self: *Group, request: operation.RequestContext, comptime kind: Observation, input: kind.Input()) !kind.Result() {
            const pauses_ms = [_]u32{ 5, 15 };
            var attempt: usize = 0;
            while (true) : (attempt += 1) {
                const result = switch (kind) {
                    .quorum => runRequest(u64, self, request, Group.readBarrierWithCapabilities, .{ self, input }),
                    .ranked => runRequest(u64, self, request, rankedQuorum, .{self}),
                    .catalog_cut => runRequest(Catalog.ReadCut, self, request, Group.readCut, .{self}),
                    .worker_cut => runRequest(Catalog.ReadCut, self, request, Group.readWorkCut, .{ self, input }),
                    .owner => runRequest(WorkToken, self, request, Group.acquireWork, .{self}),
                };
                const value = result catch |err| {
                    try request.ensureActive();
                    // Classify the cause before projecting it onto public
                    // errors. Sealed configurations, storage faults and stale
                    // ownership can also map to a temporarily unavailable view.
                    switch (err) {
                        error.ReadSlotUnavailable, error.QuorumUnavailable, error.PayloadUnavailable, error.ProposalBudgetExhausted, error.ReadApplyBudgetExhausted => {},
                        // readCut already drives pending publication proofs.
                        error.CatalogPublicationProofPending => if (kind == .catalog_cut) return readAvailabilityError(err),
                        else => return readAvailabilityError(err),
                    }
                    if (attempt == pauses_ms.len) return readAvailabilityError(err);
                    const pause = pauses_ms[attempt];
                    if (try request.remainingTimeoutMs()) |left| {
                        if (left <= pause) return readAvailabilityError(err);
                    }
                    try self.peer.io.sleep(.fromMilliseconds(pause), .awake);
                    continue;
                };
                try request.ensureActive();
                return value;
            }
        }

        fn read(self: *Group, request: operation.RequestContext) !void {
            _ = try observe(self, request, .quorum, 0);
        }

        fn rankedQuorum(self: *Group) !u64 {
            return self.ranked_sql.?.barrier(self);
        }

        fn snapshot(self: *Group, name: ?[]const u8, request: operation.RequestContext, comptime with_definition: bool) !api.CatalogRoutingSnapshot {
            try read(self, request);
            return projectedRouting(self, name, request, with_definition);
        }

        fn projectedRouting(self: *Group, name: ?[]const u8, request: operation.RequestContext, comptime with_definition: bool) !api.CatalogRoutingSnapshot {
            try request.ensureActive();
            const deadline = (try request.platformDeadline()).deadline_ns;
            const cfg = self.peer.log.config;
            const point = (if (name) |table|
                if (with_definition)
                    self.store.captureCatalogTableDefinition(self.peer.alloc, cfg.group, table, deadline)
                else
                    self.store.captureCatalogTableProjection(self.peer.alloc, cfg.group, table, deadline)
            else
                self.store.captureCatalogProjection(self.peer.alloc, cfg.group, deadline)) catch |err| switch (err) {
                error.InvalidDerivedCatalogIndex => return error.MetadataSnapshotUnavailable,
                else => return err,
            };
            var result: api.CatalogRoutingSnapshot = .{
                .metadata_group_id = cfg.group,
                .metadata_incarnation = point.metadata_incarnation,
                .catalog_revision = point.catalog_revision,
                .tables = point.tables,
                .ranges = point.ranges,
            };
            errdefer freeSnapshot(self, &result);
            if (!std.meta.eql(result.metadata_incarnation, cfg.incarnation)) return error.MetadataSnapshotUnavailable;
            // Full table records come directly from the durable projection.
            // Attach their storage identity before routing can retain an
            // ordered destination plan across a fresh catalog read.
            if (name == null or with_definition) {
                const clock = try budget(request);
                for (result.tables, 0..) |*table, index| {
                    try clock.checkpointIndex(index);
                    table.routing_storage_binding = changefeed_control.tableBinding(table.*);
                }
            }
            result.change_token = .fromSnapshot(result);
            try request.ensureActive();
            return result;
        }

        fn observedRoutingSnapshot(raw: *anyopaque, deadline: ?u64) !api.CatalogRoutingSnapshot {
            return projectedRouting(@ptrCast(@alignCast(raw)), null, .{ .deadline_ns = deadline }, false);
        }

        fn routingSnapshot(raw: *anyopaque, request: operation.RequestContext) !api.CatalogRoutingSnapshot {
            return snapshot(@ptrCast(@alignCast(raw)), null, request, false);
        }

        fn tableSnapshot(raw: *anyopaque, name: []const u8, request: operation.RequestContext) !api.CatalogRoutingSnapshot {
            return snapshot(@ptrCast(@alignCast(raw)), name, request, true);
        }

        fn tableProjection(raw: *anyopaque, name: []const u8, request: operation.RequestContext) !api.CatalogRoutingSnapshot {
            return snapshot(@ptrCast(@alignCast(raw)), name, request, false);
        }

        fn matchesPublication(raw: *anyopaque, contract: anytype) !bool {
            const self: *Group = @ptrCast(@alignCast(raw));
            // Publication compares authored definitions and exact ranges. The
            // compact table routing projection carries only identity and bounds.
            var view = try snapshot(self, null, .{}, false);
            defer freeSnapshot(self, &view);
            return contract.matchesProjection(view.metadata_group_id, view.metadata_incarnation, view.tables, view.ranges);
        }

        fn validatePublication(raw: *anyopaque, contract: api.CatalogPublicationContract) !bool {
            return matchesPublication(raw, contract);
        }

        fn validateTablePublication(raw: *anyopaque, contract: api.CatalogTablePublicationContract) !bool {
            return matchesPublication(raw, contract);
        }

        fn validateGroupRetirement(raw: *anyopaque, contract: api.CatalogGroupRetirementContract) !api.CatalogGroupRetirementValidation {
            const self: *Group = @ptrCast(@alignCast(raw));
            var view = try snapshot(self, null, .{}, false);
            defer freeSnapshot(self, &view);
            var index = try api.CatalogProjectionIndex.init(self.peer.alloc, view.tables, view.ranges);
            defer index.deinit(self.peer.alloc);
            return index.validateGroupRetirement(contract, view.metadata_group_id, view.metadata_incarnation);
        }

        fn observedTableSnapshot(raw: *anyopaque, name: []const u8, deadline_ns: ?u64) !api.CatalogRoutingSnapshot {
            return tableSnapshot(raw, name, .{ .deadline_ns = deadline_ns });
        }

        const PrivacyCapture = struct {
            group: *Group,
            name: []const u8,
            binding: api.PrivacyPolicyBinding = undefined,

            pub fn open(self: *@This(), _: u64) !void {
                const group = self.group.peer.log.config.group;
                const cursor = try self.group.store.captureCatalogCursor(group);
                const a = self.group.peer.alloc;
                const table = try self.group.store.tableByName(a, group, self.name);
                defer if (table) |record| manager.freeTable(a, record);
                self.binding = .{
                    .metadata_group_id = group,
                    .metadata_incarnation = cursor.metadata_incarnation,
                    .catalog_revision = cursor.revision,
                    .policy_version = if (table) |record|
                        @import("antfly_local_sources").privacy_catalog.policyBinding(a, record.indexes_json) catch |err| switch (err) {
                            error.OutOfMemory => return err,
                            else => return error.InvalidPrivacyCatalog,
                        }
                    else
                        @splat(0),
                };
            }
        };

        fn readPrivacy(self: *Group, capture: *PrivacyCapture) !void {
            _ = self.captureReadCut(capture) catch |err| return readAvailabilityError(err);
        }

        fn privacyPolicyBinding(raw: *anyopaque, name: []const u8, request: operation.RequestContext) !api.PrivacyPolicyBinding {
            const self: *Group = @ptrCast(@alignCast(raw));
            var capture: PrivacyCapture = .{ .group = self, .name = name };
            try runRequest(void, self, request, readPrivacy, .{ self, &capture });
            return capture.binding;
        }

        fn freeSnapshot(raw: *anyopaque, result: *api.CatalogRoutingSnapshot) void {
            const self: *Group = @ptrCast(@alignCast(raw));
            self.store.freeTables(self.peer.alloc, result.tables);
            self.store.freeRanges(self.peer.alloc, result.ranges);
            result.* = undefined;
        }

        fn token(raw: *anyopaque, request: operation.RequestContext) !api.CatalogRoutingChangeToken {
            const self: *Group = @ptrCast(@alignCast(raw));
            try read(self, request);
            return localRoutingToken(self);
        }

        fn waitForRoutingChange(raw: *anyopaque, observed: api.CatalogRoutingChangeToken, deadline_ns: u64, confirm_absence: bool) !api.CatalogRoutingChangeResult {
            const self: *Group = @ptrCast(@alignCast(raw));
            const watch = self.routing_watch orelse return error.MetadataSnapshotUnavailable;
            var session = CatalogMutation.init(self, .{ .deadline_ns = deadline_ns });
            return watch.wait(&session, observed, deadline_ns, confirm_absence);
        }

        fn localRoutingToken(self: *Group) !api.CatalogRoutingChangeToken {
            const cfg = self.peer.log.config;
            const point = try @import("catalog_watch.zig").routingToken(cfg.group, self.store);
            if (!std.meta.eql(point.metadata_incarnation, cfg.incarnation)) return error.MetadataSnapshotUnavailable;
            return point;
        }

        fn budget(request: operation.RequestContext) !RoutingBudget {
            return .{ .deadline_ns = (try request.platformDeadline()).deadline_ns, .cancellation = request.cancellation };
        }

        fn ownerReadiness(raw: *anyopaque, input: api.OwnerReadinessRequest, request: operation.RequestContext) !api.OwnerReadiness {
            const self: *Group = @ptrCast(@alignCast(raw));
            try read(self, request);
            const cfg = self.peer.log.config;
            const result = try self.store.ownerReadiness(self.peer.alloc, cfg.group, input, try budget(request));
            if (!std.meta.eql(result.metadata_incarnation, cfg.incarnation)) return error.MetadataSnapshotUnavailable;
            return result;
        }

        fn decisionAdmission(raw: *anyopaque, input: api.DecisionAdmissionRequest, request: operation.RequestContext) !api.DecisionAdmission {
            const self: *Group = @ptrCast(@alignCast(raw));
            try read(self, request);
            return self.store.decisionAdmission(self.peer.alloc, self.peer.log.config.group, input, try budget(request));
        }

        const CatalogMutation = struct {
            group: *Group,
            request: operation.RequestContext,
            alloc: std.mem.Allocator,
            metadata_group_id: u64,
            cut: ?Catalog.ReadCut = null,
            drop_table_id: ?u64 = null,
            restore_control: bool = false,
            catalog_worker: ?WorkToken = null,
            pressure_guard: ?PressureGuard = null,

            fn discardReadCut(self: *@This()) void {
                self.cut = null;
            }

            const PressureGuard = struct {
                state: changefeed_control.State,
                observation: changefeed_pressure.Observation,
            };

            fn init(group: *Group, request: operation.RequestContext) @This() {
                return .{ .group = group, .request = request, .alloc = group.peer.alloc, .metadata_group_id = group.peer.log.config.group };
            }

            pub const Host = Group;

            /// Adapter methods here supply protocol-specific projections
            /// and ownership proofs. The public operation list is shared.
            pub const PublicProjection = struct {
                pub const status = Adapter.status;
                pub const adminSnapshot = Adapter.adminSnapshot;
                pub const controlSnapshot = Adapter.controlSnapshot;
                pub const nativeOwnerDataUri = Adapter.nativeOwnerDataUri;
                pub const linearizableSnapshot = Adapter.optionalAdminSnapshot;
                pub const freeAdminSnapshot = Adapter.freeAdminSnapshot;
                pub const routingSnapshot = Adapter.observedRoutingSnapshot;
                pub const linearizableRoutingSnapshot = Adapter.deadlineRoutingSnapshot;
                pub const freeRoutingSnapshot = Adapter.freeSnapshot;
                pub const getRestoreStagingAuthority = Adapter.getRestoreStagingAuthority;
                pub const privacyAuthority = Adapter.privacyAuthority;
                pub const nextPrivacyWork = Adapter.nextPrivacyWork;
                pub const replacePrivacyDefinition = Adapter.replacePrivacyDefinition;

                pub fn acquireJoinPlanning(raw: *anyopaque, route: @import("../api/table_router.zig").RouteBudget) !?*@import("../api/join_planning.zig").Generation {
                    const self: *Group = @ptrCast(@alignCast(raw));
                    try route.check();
                    var clock = route.clock;
                    if (route.cancellation) |cancellation| clock.cancellation = cancellation;
                    var view = try Adapter.adminSnapshotWithBudget(raw, clock);
                    defer Adapter.freeAdminSnapshot(raw, &view);
                    return try @import("../api/join_planning.zig").Generation.create(self.peer.alloc, view, route);
                }
            };

            pub fn openPublicSession(ptr: *anyopaque, request: operation.RequestContext) @This() {
                var session = init(@ptrCast(@alignCast(ptr)), request);
                session.catalog_worker = request.metadata_work;
                return session;
            }

            pub fn executePublicRequest(self: *@This(), request: operation.RequestContext, comptime handler: anytype, args: anytype) anyerror!@typeInfo(@TypeOf(@call(.auto, handler, .{self} ++ args))).error_union.payload {
                if (self.catalog_worker) |owner| {
                    if (!request.setting_admin or owner.group != self.metadata_group_id) return error.Forbidden;
                }
                return retryUnapplied(self, request, handler, args);
            }

            pub fn prepareRestoreChange(self: *@This(), request: operation.RequestContext) !void {
                self.restore_control = true;
                try self.ensureCatalogMutationReadWithContext(request);
            }

            pub fn captureTableRestoreAdmission(self: *@This(), a: std.mem.Allocator, expected: manager.TableRecord) !storage.raft_apply_store.TableRestoreAdmission {
                return topology_projection.captureRestore(self.group.store, a, self.metadata_group_id, expected);
            }

            // The apply receipt already includes the durable local projection.
            // Reconciliation has its own assigned worker.
            pub fn runControlRoundOnly(_: *@This()) !void {}

            pub fn runRound(self: *@This()) !void {
                return self.ensureLinearizableReadWithContext(self.request);
            }

            pub fn waitForCatalog(self: *@This(), input: @import("catalog_convergence.zig").Request) !void {
                return @import("catalog_convergence.zig").waitLocal(self, input);
            }

            pub fn retryContendedCatalogMutation(self: *@This(), context: operation.RequestContext, comptime handler: anytype, args: anytype) anyerror![]u8 {
                return retryAtCut(self, context, handler, args, self.group.peer.io);
            }

            pub fn catalogPopulationJobs(self: *@This()) ?@import("query_population_job.zig").Port {
                return self.group.query_population_jobs;
            }

            pub fn nativeReturnDecoder(_: *@This()) u16 {
                return topology_protocol.lake_index_catalog_version;
            }

            pub fn projectCatalogRead(session: *@This(), a: std.mem.Allocator, request: operation.RequestContext, input: @import("../system_catalog/server_call.zig").Call) ![]u8 {
                const reads = @import("../system_catalog/replicated_reads.zig");
                const self = session.group;
                if (input.requiresSqlSnapshotCapability()) {
                    if (self.ranked_sql) |gate| {
                        if (!gate.readers.tryLockShared(self.peer.io)) return error.MetadataSnapshotUnavailable;
                        defer gate.readers.unlockShared(self.peer.io);
                        const index = try observe(self, request, .ranked, {});
                        return gate.project(self, a, request, input, index);
                    }
                }
                const required: u64 = if (input.requiresSqlSnapshotCapability()) Catalog.sql_cast_and_routine_reads else 0;
                const admission = operation.CatalogTiming.begin(request.catalog_timing, "barrier_ns");
                if (session.catalog_worker != null) {
                    try session.ensureLinearizableReadWithContext(request);
                } else {
                    _ = try observe(self, request, .quorum, required);
                }
                admission.stop();
                const cfg = self.peer.log.config;
                // Check before projecting. A later activation cannot certify a
                // route built without live grant confirmation. Ordinary tables
                // still return null without requiring a managed decoder.
                const require_grants = input == .managed_table_point_route or input == .managed_table_range_plan;
                const grants_ready = if (require_grants) blk: {
                    const active = (try self.store.topologyActivation(cfg.group)) orelse break :blk false;
                    break :blk active.satisfies(self.topologyActivation(topology_protocol.managed_document_confirmation_version));
                } else true;
                const result = try reads.project(self.store, a, cfg.group, cfg.incarnation, request, input);
                errdefer a.free(result);
                if (!grants_ready and !std.mem.eql(u8, result, "null")) return error.TableTopologyProtocolUpgradeRequired;
                return result;
            }

            /// These commands address the voter configuration, a signed
            /// worker assignment, or the replicated transaction journal.
            pub fn protocolCommand(session: *@This(), a: std.mem.Allocator, request: operation.RequestContext, input: @import("../system_catalog/server_call.zig").Call) ![]u8 {
                const self = session.group;
                switch (input) {
                    .transaction_session_read => |query| {
                        if (!request.setting_admin) return error.Forbidden;
                        // The first read establishes the quorum cut. A continuation
                        // can serve only the same incarnation and session epoch
                        // from its pinned local projection.
                        if (query.cut == null) try Adapter.read(self, request);
                        try request.ensureActive();
                        const config = self.peer.log.config;
                        var txn = try self.store.openSessionRead(a, config.group);
                        defer txn.abort();
                        return transaction_sessions.read(a, &txn, .{ .group = config.group, .incarnation = config.incarnation.? }, query);
                    },
                    .transaction_session_compare => |compare| {
                        if (!request.setting_admin or request.metadata_work != null) return error.Forbidden;
                        return retryUnapplied(session, request, compareTransactionSession, .{ a, request, compare });
                    },
                    .reserve_quepaxa_successor => |plan| {
                        const digest = try successorChange([32]u8, session, request, Group.reserveSuccessor, plan);
                        return std.json.Stringify.valueAlloc(a, .{ .digest = digest }, .{});
                    },
                    .quepaxa_replacement_candidate => |shard| {
                        if (!request.setting_admin) return error.Forbidden;
                        if (!@import("antfly_local_sources").common_group_ids.isDataGroupId(shard)) return error.InvalidSuccessorPlan;
                        try read(self, request);
                        var scratch = std.heap.ArenaAllocator.init(a);
                        defer scratch.deinit();
                        var query: @import("quepaxa_successor_plan.zig").RepairQuery = .{};
                        if (self.tenant_profile) |profile| try query.attach(scratch.allocator(), profile);
                        return self.store.quepaxaReplacementCandidateJson(a, self.peer.log.config.group, shard, query);
                    },
                    .quepaxa_successor_plan => |query| {
                        if (!request.setting_admin) return error.Forbidden;
                        if (query.required_native_return != null and !query.check_native_return_decoder) return error.InvalidSuccessorPlan;
                        if (!@import("antfly_local_sources").common_group_ids.isDataGroupId(query.group) or query.predecessor_epoch == 0)
                            return error.InvalidSuccessorPlan;
                        try read(self, request);
                        if (query.check_native_return_decoder) {
                            const result = Catalog.nativeReturnPreflight(a, self.peer, self.store, query.group, query.predecessor_epoch, query.required_native_return) catch |err| switch (err) {
                                error.ApplicationDecoderUnavailable => return error.TableTopologyProtocolUpgradeRequired,
                                else => return err,
                            };
                            return std.json.Stringify.valueAlloc(a, result, .{});
                        }
                        var found = (try self.store.getQuePaxaSuccessorPlan(a, self.peer.log.config.group, query.group, query.predecessor_epoch)) orelse
                            return a.dupe(u8, "null");
                        defer found.deinit();
                        return std.json.Stringify.valueAlloc(a, found.value, .{});
                    },
                    .record_quepaxa_successor_readiness => |evidence| {
                        const ready = try successorChange(@import("quepaxa_successor_plan.zig").ReadyCut, session, request, Group.recordSuccessorReadiness, evidence);
                        return std.json.Stringify.valueAlloc(a, ready, .{});
                    },
                    .quepaxa_successor_ready_cut => |query| {
                        if (!request.setting_admin) return error.Forbidden;
                        if (!@import("antfly_local_sources").common_group_ids.isDataGroupId(query.group) or query.predecessor_epoch == 0)
                            return error.InvalidSuccessorReadiness;
                        try read(self, request);
                        const group = self.peer.log.config.group;
                        const cut = if (query.active)
                            try self.store.quepaxaSuccessorActiveCut(group, query.group, query.predecessor_epoch)
                        else
                            try self.store.quepaxaSuccessorReadyCut(group, query.group, query.predecessor_epoch);
                        // An exact activation receipt is already durable. Only
                        // probing a cut that could still seal checks decoder support.
                        if (query.check_activation_decoder and (!query.active or cut == null)) {
                            self.requireSuccessorDecoder() catch |err| switch (err) {
                                error.ApplicationDecoderUnavailable => return error.TableTopologyProtocolUpgradeRequired,
                                else => return err,
                            };
                        }
                        return std.json.Stringify.valueAlloc(a, cut, .{});
                    },
                    .activate_quepaxa_successor => |ready| {
                        const active = try successorChange(@import("quepaxa_successor_plan.zig").ReadyCut, session, request, Group.activateSuccessor, ready);
                        return std.json.Stringify.valueAlloc(a, active, .{});
                    },

                    else => unreachable,
                }
            }

            pub fn initialFkTransition(self: *@This(), a: std.mem.Allocator, context: operation.RequestContext, command: @import("fk_generation_publication.zig").InitialCommand) ![]u8 {
                return Adapter.mutateFkInitialCreate(self, a, context, command);
            }

            pub fn prepareMaintenanceScan(self: *@This(), request: operation.RequestContext) !void {
                try self.ensureLinearizableReadWithContext(request);
            }

            pub fn acquireCatalogWork(self: *@This(), request: operation.RequestContext) !WorkToken {
                try request.ensureActive();
                return self.group.localWork() orelse error.NotLeader;
            }

            pub fn lifecycleProgress(self: *@This()) ?*@import("catalog_watch.zig").Signal {
                const watch = self.group.routing_watch orelse return null;
                return &watch.notifications.visibility;
            }

            pub fn catalogRoutingChangeToken(self: *@This()) !api.CatalogRoutingChangeToken {
                return localRoutingToken(self.group);
            }

            pub fn catalogReplicaTransport(self: *@This()) !@import("managed_cohort_coordinator.zig").ReplicaTransport {
                return self.group.replica_transport orelse error.MetadataSnapshotUnavailable;
            }

            pub fn catalogSnapshot(self: *@This(), request: operation.RequestContext) !api.AdminSnapshot {
                return adminSnapshotAtCut(self.group, request, &self.cut);
            }

            pub fn retryCatalogMutation(self: *@This(), request: operation.RequestContext, comptime handler: anytype, args: anytype) anyerror![]u8 {
                return retryUnapplied(self, request, handler, args);
            }

            fn lane(self: *@This(), name: []const u8) *std.Io.Mutex {
                const index = std.hash.Wyhash.hash(0, name) % self.group.table_mutation_lanes.len;
                return &self.group.table_mutation_lanes[index];
            }

            pub fn lockTableCatalogMutation(self: *@This(), name: []const u8) void {
                self.lane(name).lockUncancelable(self.group.peer.io);
            }

            pub fn unlockTableCatalogMutation(self: *@This(), name: []const u8) void {
                self.lane(name).unlock(self.group.peer.io);
            }

            pub fn lockCatalogMutation(self: *@This()) void {
                self.group.catalog_mutation_mutex.lockUncancelable(self.group.peer.io);
            }

            pub fn unlockCatalogMutation(self: *@This()) void {
                self.group.catalog_mutation_mutex.unlock(self.group.peer.io);
            }

            pub fn ensureTableTopologyProtocolReadyWithContext(self: *@This(), request: operation.RequestContext, required: u16) !u16 {
                try self.validateTableTopologyProtocolReadinessWithContext(request, required);
                return required;
            }

            pub fn validateTableTopologyProtocolReadinessWithContext(self: *@This(), request: operation.RequestContext, ready: u16) !void {
                try request.ensureActive();
                if (Catalog.isStatementDecoder(ready)) {
                    // Numeric activation alone does not prove statement
                    // support for this incarnation and voting membership.
                    if (!try self.group.mountedSuccessorReadyFor(ready)) return error.TableTopologyProtocolUpgradeRequired;
                    return;
                }
                if (ready <= Catalog.table_topology_version) return;
                if (ready == ProofPolicy.native_initial_child.version() or ready == topology_protocol.lost_initial_child_version or ready == topology_protocol.remote_parent_loss_version or ready == topology_protocol.parent_boot_loss_version) {
                    const active = (try self.group.store.topologyActivation(self.metadata_group_id)) orelse return error.TableTopologyProtocolUpgradeRequired;
                    if (!active.satisfies(self.group.topologyActivation(@max(ready, ProofPolicy.native_initial_child.version())))) return error.TableTopologyProtocolUpgradeRequired;
                    return;
                }
                // Hybrid root enrollment requires the full SQL proof decoder.
                // Neither a restore nor a lower intermediate floor enables it.
                const proof = ready == topology_protocol.pq_store_root_version or ready == ProofPolicy.sql_binding.version() or
                    ready == ProofPolicy.initial_fk_retirement.version() or
                    (self.restore_control and ready == ProofPolicy.native_restore.version());
                if (ready == topology_protocol.sql_external_completion_version) {
                    // The graph registry decoder includes SQL history plans.
                    // Require its membership-bound activation for this floor.
                    const active = (try self.group.store.topologyActivation(self.metadata_group_id)) orelse return error.TableTopologyProtocolUpgradeRequired;
                    if (!active.satisfies(self.group.topologyActivation(Catalog.graph_topology_version))) return error.TableTopologyProtocolUpgradeRequired;
                    return;
                }
                if (!proof and Catalog.catalogDecoderVersion(ready) == null) return error.TableTopologyProtocolUpgradeRequired;
                if (!proof and self.restore_control and ready <= Catalog.restore_topology_version) return;
                // Some ordinary operations inherit the stored decoder floor.
                // They may retain it without enabling new catalog commands.
                const active = (try self.group.store.topologyActivation(self.metadata_group_id)) orelse return error.TableTopologyProtocolUpgradeRequired;
                if (!active.satisfies(self.group.topologyActivation(if (proof) ProofPolicy.sql_binding.version() else ready))) return error.TableTopologyProtocolUpgradeRequired;
            }

            pub fn ensureLinearizableReadWithContext(self: *@This(), request: operation.RequestContext) !void {
                const observed = if (self.catalog_worker) |owner|
                    try observe(self.group, request, .worker_cut, owner)
                else
                    try observe(self.group, request, .catalog_cut, {});
                if (self.pressure_guard) |guard| {
                    // The work read has applied the prefix used for conditional
                    // submission. If the projection advances after this read,
                    // publishWorkAfter will reject that prefix and retry.
                    const source = @import("../api/table_catalog.zig").CatalogSource{
                        .ptr = self.group,
                        .vtable = &.{
                            .admin_snapshot = Adapter.adminSnapshot,
                            .free_admin_snapshot = Adapter.freeAdminSnapshot,
                            .routing_snapshot = Adapter.observedRoutingSnapshot,
                            .linearizable_routing_snapshot = Adapter.observedRoutingSnapshot,
                            .free_routing_snapshot = Adapter.freeSnapshot,
                        },
                    };
                    try guard.observation.validate(source, self.alloc, guard.state, request);
                }
                self.cut = observed;
            }

            pub fn ensureCatalogMutationReadWithContext(self: *@This(), request: operation.RequestContext) !void {
                try request.ensureActive();
                // Refreshing here would detach earlier validation from the
                // prefix that the conditional proposal checks.
                if (self.cut == null) try self.ensureLinearizableReadWithContext(request);
            }

            pub const lifecycle_activation = Catalog.lifecycle_activation;

            pub fn ensureCatalogDecoderActivation(self: *@This(), request: operation.RequestContext, required: u16) !void {
                if (Catalog.isStatementDecoder(required)) {
                    // The first multi-group write can precede any split. An
                    // activation may append, so acquire the mutation cut only
                    // afterwards. Never refresh an already validated cut.
                    Catalog.prepareStatementActivation(self.group, request, required) catch |err| switch (err) {
                        error.ApplicationDecoderUnavailable => return error.TableTopologyProtocolUpgradeRequired,
                        error.PrefixChanged => return error.MetadataMutationNotApplied,
                        else => return err,
                    };
                    try self.ensureCatalogMutationReadWithContext(request);
                    return self.validateTableTopologyProtocolReadinessWithContext(request, required);
                }
                try self.ensureCatalogMutationReadWithContext(request);
                _ = try self.ensureDecoderActivation(if (required == topology_protocol.sql_external_completion_version) Catalog.graph_topology_version else required);
            }

            pub fn bindCatalogWork(self: *@This(), assignment: WorkToken) !void {
                if (self.catalog_worker) |held| {
                    if (!std.meta.eql(held, assignment)) return error.NotLeader;
                    return;
                }
                // An ordinary read cannot be retroactively certified as a
                // read of the worker assignment at that same prefix.
                if (self.cut != null) return error.NotLeader;
                self.catalog_worker = assignment;
            }

            pub fn requirePublicationAssignment(self: *@This(), request: operation.RequestContext) !void {
                const owner = self.catalog_worker orelse return error.Forbidden;
                if (!std.meta.eql(owner, request.metadata_work orelse return error.Forbidden))
                    return error.Forbidden;
                try @import("catalog_session.zig").validateWorkAuthority(self, request);
            }

            pub fn requirePopulationDecoder(self: *@This(), request: operation.RequestContext, required: u16) !void {
                try self.validateTableTopologyProtocolReadinessWithContext(request, required);
                const cut = self.cut orelse return error.MetadataSnapshotUnavailable;
                const active = (try self.group.store.topologyActivation(cut.group)) orelse return error.TableTopologyProtocolUpgradeRequired;
                if (Catalog.catalogDecoderVersion(active.version) == null or !active.satisfies(self.group.topologyActivation(required)))
                    return error.TableTopologyProtocolUpgradeRequired;
            }

            pub fn ensureSubmissionDecoder(self: *@This(), request: operation.RequestContext, required: u16) !void {
                self.ensureCatalogDecoderActivation(request, required) catch |err| switch (err) {
                    // Only protocol activation may have been proposed yet.
                    error.MetadataMutationOutcomeUnknown => return error.MetadataMutationNotApplied,
                    else => return err,
                };
            }

            pub fn preflightTableRecordWithContext(self: *@This(), request: operation.RequestContext, table: manager.TableRecord) !void {
                if (Catalog.isGuardedDocumentViewTable(table))
                    try self.ensureSubmissionDecoder(request, topology_protocol.sql_document_view_indexes_version);
            }

            fn activatedDecoderVersion(self: *@This(), required: u16) !?u16 {
                const active = (try self.group.store.topologyActivation(self.metadata_group_id)) orelse return null;
                if (Catalog.catalogDecoderVersion(active.version) == null or !active.satisfies(self.group.topologyActivation(required))) return null;
                return active.version;
            }

            pub fn sqlSequenceDecoderActive(self: *@This(), request: operation.RequestContext) !bool {
                try request.ensureActive();
                return try self.activatedDecoderVersion(topology_protocol.sql_sequence_catalog_version) != null;
            }

            pub fn ensureSqlSequenceDecoderReadyWithContext(self: *@This(), request: operation.RequestContext) !void {
                try request.ensureActive();
                const version = if (request.sql_command_fence == null) topology_protocol.sql_sequence_catalog_version else topology_protocol.sql_command_fence_version;
                // A durable activation proves decoder readiness for this
                // membership. Mutations still acquire a fresh applied cut
                // before previewing and proposing the user's command.
                if (try self.activatedDecoderVersion(version) != null) return request.ensureActive();
                return self.ensureCatalogDecoderActivation(request, version);
            }

            pub fn projectedStore(self: *@This()) ?*storage.ApplyStore {
                return self.group.store;
            }

            pub fn metadataIncarnation(self: *@This()) !?api.MetadataClusterIncarnation {
                return self.group.peer.log.config.incarnation;
            }

            pub fn tableDefinitionApplyPosition(self: *@This(), receipt: Catalog.CommittedReceipt) service.MetadataProposalReceipt {
                // The store's replay position uses the QuePaxa configuration
                // in the same field that carries the Raft term.
                return .{ .term = self.group.peer.log.config.epoch, .index = receipt.index };
            }

            pub fn tableRecord(self: *@This(), a: std.mem.Allocator, name: []const u8) !?manager.TableRecord {
                try self.ensureCatalogMutationReadWithContext(self.request);
                return self.group.store.tableByName(a, self.metadata_group_id, name);
            }

            /// Capture the full physical definition and its ownership evidence at
            /// one applied prefix. Do not spend its lifetime finishing an admin
            /// snapshot while store reports compete for the next catalog slot.
            pub fn tableDefinitionSnapshot(self: *@This(), name: []const u8) !api.AdminSnapshot {
                return captureSnapshot(self.group, self.request, &self.cut, .{ .definition = name }, null);
            }

            pub fn adminSnapshotWithBudget(self: *@This(), limit: RoutingBudget) !api.AdminSnapshot {
                var request = try self.request.platformDeadline();
                if (limit.deadline_ns) |end| request.deadline_ns = @min(request.deadline_ns orelse end, end);
                return adminSnapshotAtCut(self.group, request, &self.cut);
            }

            pub fn adminSnapshot(self: *@This()) !api.AdminSnapshot {
                return adminSnapshotAtCut(self.group, self.request, &self.cut);
            }

            pub fn freeAdminSnapshot(self: *@This(), owned: *api.AdminSnapshot) void {
                Adapter.freeAdminSnapshot(self.group, owned);
            }

            const relations = @import("antfly_local_sources").system_catalog_domain;

            pub fn replaceRelationTableDefinitionStampedWithContext(self: *@This(), request: operation.RequestContext, expected: manager.TableRecord, replacement: manager.TableRecord, guard: relations.RelationMutationGuard) !api.CatalogMutationStamp {
                return service.replaceBoundTableDefinition(self, request, expected, replacement, guard);
            }

            pub fn commentObjectWithContext(self: *@This(), request: operation.RequestContext, annotation: relations.ObjectAnnotationRead, description: ?[]const u8) !api.CatalogMutationStamp {
                return service.commentObjectWithContextReceipt(self, request, annotation, description);
            }

            pub fn commentColumnWithContext(self: *@This(), request: operation.RequestContext, guard: relations.RelationMutationGuard, column: @import("antfly_local_sources").system_catalog_column_identities.Description) !api.CatalogMutationStamp {
                return service.commentColumnWithContextReceipt(self, request, guard, column);
            }

            pub fn replaceTableDefinitionStamped(self: *@This(), expected: manager.TableRecord, replacement: manager.TableRecord) !api.CatalogMutationStamp {
                return service.replaceTableDefinitionGuardedWithContextReceipt(self, expected, replacement, null, self.request);
            }

            pub fn replaceTableDefinition(self: *@This(), expected: manager.TableRecord, replacement: manager.TableRecord) !void {
                _ = try self.replaceTableDefinitionStamped(expected, replacement);
            }

            pub fn resolveTableCreateIdentity(self: *@This(), initial: u64) !u64 {
                return self.group.store.resolveTableCreateIdentity(self.group.peer.log.config.group, initial);
            }

            pub fn captureTableCreateGeneration(self: *@This(), a: std.mem.Allocator, table_id: u64) !u64 {
                return topology_projection.captureCreateGeneration(self.group.store, a, self.group.peer.log.config.group, table_id);
            }

            pub fn captureTableDropAdmission(self: *@This(), a: std.mem.Allocator, name: []const u8) !topology_projection.DropAdmission {
                var admission = try topology_projection.captureDrop(self.group.store, a, self.group.peer.log.config.group, name);
                errdefer admission.deinit(a);
                // A refreshed catalog cut still authorizes only the first table identity.
                if (self.drop_table_id) |table_id| {
                    if (table_id != admission.table_id) return error.TableGenerationChanged;
                }
                self.drop_table_id = admission.table_id;
                return admission;
            }

            pub fn verifyTableCreateProjection(self: *@This(), a: std.mem.Allocator, table: manager.TableRecord, ranges: []const manager.RangeRecord) !void {
                return topology_projection.verifyCreate(self.group.store, a, self.group.peer.log.config.group, table, ranges);
            }

            pub fn verifyTableDropProjection(self: *@This(), a: std.mem.Allocator, table_id: u64) !void {
                return topology_projection.verifyDrop(self.group.store, a, self.group.peer.log.config.group, table_id);
            }

            fn ensureDecoderActivation(self: *@This(), required_version: u16) !u16 {
                try self.request.ensureActive();
                const source_payload = self.catalog_worker != null and isSourcePayloadDecoder(required_version);
                // A restore may be the first operation to bind its source and
                // target tables. Requiring the binding floor before proposing
                // its activation would leave a fresh catalog unable to advance.
                const restore_binding = self.restore_control and
                    (required_version == topology_protocol.restore_audience_bindings_version or
                        required_version == topology_protocol.restore_single_audience_binding_version);
                // Graph and schema admission may activate their own decoder.
                // The voter rechecks the live membership before publishing it.
                if (!restore_binding and !@import("catalog_lifecycle.zig").supportsDecoder(required_version) and !Catalog.isProofDecoder(required_version) and !source_payload and required_version != topology_protocol.graph_definition_version and
                    required_version != topology_protocol.constraint_occupancy_decoder_version and
                    required_version != topology_protocol.split_vector_bootstrap_version and
                    required_version != Catalog.graph_topology_version and required_version != Catalog.graph_receipt_topology_version and
                    required_version != topology_protocol.graph_publication_journal_version and
                    required_version != topology_protocol.graph_unadmitted_abort_version and
                    required_version != topology_protocol.graph_history_completion_version and
                    required_version != topology_protocol.relational_retirement_retry_version and
                    required_version != topology_protocol.transaction_sessions_version and
                    required_version != topology_protocol.sql_catalog_progress_version and
                    required_version != topology_protocol.source_restore_guard_version and
                    required_version != topology_protocol.index_delivery_version and
                    required_version != topology_protocol.quepaxa_index_receipt_version and
                    required_version != topology_protocol.quepaxa_index_delivery_version and
                    required_version != topology_protocol.index_command_fence_version and
                    required_version != topology_protocol.lost_native_settlement_version and
                    required_version != topology_protocol.fenced_initial_create_version and
                    required_version != topology_protocol.fenced_fk_generation_version and
                    !Catalog.isNativeRelationDecoder(required_version) and
                    required_version != topology_protocol.store_root_replacement_version and
                    required_version != topology_protocol.sql_collation_catalog_version and
                    required_version != topology_protocol.sql_security_labels_version and
                    required_version != topology_protocol.sql_selinux_approval_version and
                    required_version != topology_protocol.sql_replication_catalog_version and
                    required_version != topology_protocol.sql_publication_capture_version and
                    required_version != topology_protocol.sql_publication_terminal_version and
                    required_version != topology_protocol.sql_publication_slot_version and
                    required_version != topology_protocol.sql_publication_abort_fence_version and
                    required_version != topology_protocol.quepaxa_logical_publication_version and
                    required_version != topology_protocol.sql_publication_collection_version and
                    required_version != topology_protocol.sql_publication_slot_control_version and
                    required_version != topology_protocol.sql_subscription_apply_version and
                    required_version != topology_protocol.replicated_subscription_version and
                    required_version != topology_protocol.subscription_credential_issuer_version and
                    required_version != topology_protocol.sql_document_view_indexes_version and
                    required_version != topology_protocol.sql_partition_membership_version and
                    required_version != topology_protocol.quepaxa_schema_prefix_version and
                    required_version != topology_protocol.quepaxa_schema_replay_version)
                    _ = try self.ensureTableTopologyProtocolReadyWithContext(self.request, required_version);
                const cut = self.cut orelse return error.MetadataSnapshotUnavailable;
                const current = try self.group.store.topologyActivation(cut.group);
                const required = self.group.topologyActivation(if (current) |activation| @max(activation.version, required_version) else required_version);
                if (Catalog.catalogDecoderVersion(required.version) == null) return error.TableTopologyProtocolUpgradeRequired;
                if (current) |activation| if (activation.satisfies(required)) return activation.version;
                const a = self.group.peer.alloc;
                const bytes = try std.json.Stringify.valueAlloc(a, required, .{});
                defer a.free(bytes);
                _ = try transition_commit.apply(self, self.request, .{ .activate_topology_protocol = bytes });
                const activated = (self.group.store.topologyActivation(cut.group) catch |err|
                    return transition_commit.outcomeUnknown(err)) orelse return error.MetadataMutationOutcomeUnknown;
                if (!activated.satisfies(required)) return error.MetadataMutationOutcomeUnknown;
                return activated.version;
            }

            fn admittedCut(self: *@This(), command: storage.TransitionCommand) !Catalog.ReadCut {
                try self.request.ensureActive();
                const cut = self.cut orelse return error.MetadataSnapshotUnavailable;
                try storage.raft_apply_store.validateTransitionCommandSchemaReaderRequirements(command);
                try storage.raft_apply_store.validateRetirementProposal(self.group.peer.alloc, command);
                const required = if (command == .apply_native_return_cutover or command == .publish_quepaxa_split)
                    topology_protocol.lake_index_catalog_version
                else
                    try service.transitionRequiredCoordinatedDecoderVersion(self.group.peer.alloc, command);
                const activation = try self.group.store.topologyActivation(cut.group);
                const publication = command == .apply_sql_prepared_transaction and switch (required) {
                    topology_protocol.sql_publication_capture_version,
                    topology_protocol.sql_publication_terminal_version,
                    topology_protocol.sql_publication_slot_version,
                    topology_protocol.sql_publication_abort_fence_version,
                    => true,
                    else => false,
                };
                // Private SQL generations use the existing restore authority.
                // Match the operation and its exact decoder independently of
                // the ordinary DDL ceiling. Recheck the active membership at
                // the same prefix as the conditional proposal.
                const private_relation = switch (command) {
                    .reserve_sql_catalog_restore => required == topology_protocol.sql_catalog_reservation_version,
                    .accept_sql_catalog_progress => required == topology_protocol.sql_catalog_progress_version,
                    .apply_sql_prepared_transaction => required == topology_protocol.sql_catalog_atomic_admission_version or required == topology_protocol.sql_catalog_completion_version,
                    else => false,
                };
                const limit = Catalog.table_topology_version;
                // A matching command family still needs a live proof for
                // this exact voter set. An ordinary catalog admission or a
                // prepared command cannot bypass a missing activation.
                if (proof_decoder.membershipFloor(command, required)) |floor| {
                    try proof_decoder.requireActivation(activation, self.group.topologyActivation(floor));
                    if (Catalog.catalogDecoderVersion(activation.?.version) == null) return error.TableTopologyProtocolUpgradeRequired;
                    return cut;
                }
                const supported = if (Catalog.splitVectorRegistration(command) and required == topology_protocol.split_vector_bootstrap_version)
                    activation != null and activation.?.satisfies(self.group.topologyActivation(required))
                else if (required == topology_protocol.lost_native_settlement_version and
                    (Catalog.lostNativeSettlement(command) or (self.restore_control and command == .apply_restore_staging and try @import("catalog_lifecycle.zig").hasNativeDropReservation(self.group.peer.alloc, command))))
                    activation != null and activation.?.satisfies(self.group.topologyActivation(required))
                else if (required == topology_protocol.index_command_fence_version and Catalog.indexCommandFenceDecoder(command) == required)
                    activation != null and activation.?.satisfies(self.group.topologyActivation(required))
                else if (private_relation)
                    activation != null and activation.?.satisfies(self.group.topologyActivation(Catalog.restore_topology_version))
                else if (publication)
                    // Capture, voting and terminal delivery share the publisher
                    // floor. Check the current membership again at submission.
                    activation != null and activation.?.satisfies(self.group.topologyActivation(topology_protocol.sql_publication_slot_version))
                else if ((command == .apply_sql_relation_boot or command == .apply_store_root_enrollment) and (required == ProofPolicy.sql_binding.version() or required == topology_protocol.pq_store_root_version))
                    activation != null and activation.?.satisfies(self.group.topologyActivation(required))
                else if (self.restore_control and command == .apply_restore_staging and required == ProofPolicy.native_restore.version())
                    // A hybrid receipt may use the enrolled SQL proof decoder.
                    // Never activate a separate restore floor or admit other
                    // commands just because a prior membership enrolled.
                    activation != null and activation.?.satisfies(self.group.topologyActivation(ProofPolicy.sql_binding.version()))
                else if (self.restore_control and command == .apply_restore_staging)
                    Catalog.restoreTopologyDecoderVersion(required) != null
                        // The application decoder floor is checked across voters
                        // at the proposal cut, independent of topology activation.
                else if (command == .apply_sql_policies and required == topology_protocol.tenant_writer_version)
                    true
                else
                    required <= limit;
                const graph_receipt_admission = command == .apply_sql_prepared_transaction and
                    (required == Catalog.graph_receipt_topology_version or required == topology_protocol.graph_unadmitted_abort_version);
                const graph_definition = command == .apply_system_catalog and required == topology_protocol.graph_definition_version;
                const prepared_catalog = required > limit and (try Catalog.preparedCatalogDecoder(self.group.peer.alloc, command)) == required;
                const partition_membership = (command == .apply_fk_initial_create or command == .apply_schema_validation) and
                    required == topology_protocol.sql_partition_membership_version;
                const schema_prefix = command == .apply_schema_validation and
                    (required == topology_protocol.quepaxa_schema_prefix_version or required == topology_protocol.quepaxa_schema_replay_version);
                const index_delivery = Catalog.isRelationalIndexDelivery(command) and
                    (required == topology_protocol.index_delivery_version or required == topology_protocol.quepaxa_index_delivery_version);
                const index_receipt = command == .ack_relational_index_publication and required == topology_protocol.quepaxa_index_receipt_version;
                const fenced_fk_publication = (command == .apply_fk_generation_publication and
                    (required == topology_protocol.fenced_fk_generation_version or required == topology_protocol.native_fk_loss_version)) or
                    (command == .apply_fk_initial_create and
                        (required == topology_protocol.fenced_initial_create_version or required == topology_protocol.native_initial_fk_receipt_version or required == topology_protocol.native_initial_fk_cancel_version or required == topology_protocol.native_initial_fk_adoption_version or required == topology_protocol.native_initial_fk_provision_recovery_version or required == topology_protocol.native_initial_fk_forward_recovery_version or required == topology_protocol.native_initial_fk_image_replacement_version or required == topology_protocol.native_fk_lifetime_version or required == topology_protocol.store_root_replacement_version));
                const root_replacement = command == .apply_store_root_enrollment and required == topology_protocol.store_root_replacement_version;
                const source_payload = self.catalog_worker != null and command == .apply_source_control and isSourcePayloadDecoder(required) and
                    activation != null and activation.?.satisfies(self.group.topologyActivation(required));
                if ((!supported and !graph_receipt_admission and !graph_definition and !prepared_catalog and !partition_membership and !schema_prefix and !index_delivery and !index_receipt and !fenced_fk_publication and !root_replacement and !source_payload) or
                    (activation != null and Catalog.catalogDecoderVersion(activation.?.version) == null)) return error.TableTopologyProtocolUpgradeRequired;
                return cut;
            }

            /// Read off-lock, then validate the grant's physical route at the
            /// exact certified prefix used by each conditional submission.
            pub fn resetChangefeedPressure(self: *@This(), state: changefeed_control.State, write: changefeed_control.Write, now: u64, request: operation.RequestContext) !void {
                const observation = try @import("catalog_pressure.zig").observe(self, catalogSource(self.group), try self.catalogReplicaTransport(), self.alloc, state, now, request) orelse return;
                self.pressure_guard = .{ .state = state, .observation = observation };
                defer self.pressure_guard = null;
                try retryUnapplied(self, request, changefeed_control.mutateOnService, .{ self.alloc, write, request });
            }

            pub fn proposeChangefeedControl(self: *@This(), _: std.mem.Allocator, state: changefeed_control.State, mutation: changefeed_control.Mutation, command: []const u8, _: operation.RequestContext) !Catalog.CommittedReceipt {
                // Only the catalog worker can turn observed pressure into a
                // reset. An RPC reporting stale pressure carries no proof.
                if (state.requiresPressureProof(mutation) and (self.pressure_guard == null or self.catalog_worker == null))
                    return error.ChangefeedConflict;
                return self.proposeTransitionCommandWithReceipt(.{ .apply_changefeed_control = command });
            }

            pub fn proposeTransitionCommandWithReceipt(self: *@This(), command: storage.TransitionCommand) !Catalog.CommittedReceipt {
                // A failed quorum compare is safe to rediscover. Once the
                // matching session change reaches proposal, a lost reply is
                // ambiguous unless the slot proves another command won.
                const submitted = if (command == .apply_transaction_sessions) self.request.sql_completion_submission else null;
                return self.proposeTransitionCommandWithReceiptObserved(command, submitted);
            }

            pub fn proposeTransitionCommandWithReceiptObserved(self: *@This(), command: storage.TransitionCommand, submitted: ?*bool) !Catalog.CommittedReceipt {
                return self.submitCatalog(command, submitted);
            }

            const ApplyCompare = @import("catalog_session.zig").ApplyCompare;

            pub fn proposeComparedAtApply(self: *@This(), comparison: ApplyCompare, submitted: ?*bool) !Catalog.CommittedReceipt {
                return self.submitCatalog(comparison, submitted);
            }

            // The proposal gate uses the peer's awake clock. Keep the
            // original absolute deadline across encoding and lock waits.
            fn proposalDeadline(self: *@This()) ?u64 {
                const peer_clock = RoutingBudget.initIo(null, self.group.peer.io);
                return peer_clock.deadlineFrom(.{ .deadline_ns = self.request.deadline_ns, .io = self.request.deadline_io });
            }

            fn submitCatalog(self: *@This(), input: anytype, submitted: ?*bool) !Catalog.CommittedReceipt {
                const compared = @TypeOf(input) == ApplyCompare;
                const command = if (compared) input.command() else input;
                const cut = try self.admittedCut(command);
                const entropy: std.Random.IoSource = .{ .io = self.group.peer.io };
                const id = entropy.interface().int(u128) | 1;
                // runRequest joins the task even on timeout. Publish its
                // witness only after the join, preserving any earlier submit.
                var dispatched = false;
                defer if (dispatched) {
                    if (submitted) |observed| observed.* = true;
                };
                const result = if (compared)
                    runRequest(Catalog.CommittedReceipt, self.group, self.request, Group.proposeComparedAtApply, .{ self.group, self.catalog_worker, cut, id, input, &dispatched })
                else
                    runRequest(Catalog.CommittedReceipt, self.group, self.request, Group.proposeFreshAfterObserved, .{ self.group, self.catalog_worker, cut, id, input, &dispatched, self.proposalDeadline() });
                return result catch |err| {
                    // A proposal allowed to follow other commands cannot
                    // infer non-admission from a competing slot after send.
                    if (compared and dispatched) return error.MetadataMutationOutcomeUnknown;
                    // An unreachable voter can prevent the all-member decoder
                    // check during encoding. Only a pre-dispatch failure proves
                    // this activation was not proposed. A later quorum loss
                    // can hide a committed change and remains ambiguous.
                    if (command == .activate_topology_protocol and !dispatched and err == error.QuorumUnavailable)
                        return error.MetadataMutationNotApplied;
                    const mapped = observedProposalError(err, dispatched);
                    if (command == .apply_system_catalog and mapped == error.MetadataMutationOutcomeUnknown) {
                        std.log.warn("QuePaxa catalog proposal interrupted prefix={} err={s}", .{ cut.index, @errorName(err) });
                    }
                    if (command == .apply_transaction_sessions and mapped == error.MetadataMutationOutcomeUnknown) {
                        std.log.debug("transaction session proposal outcome unknown at catalog prefix={} err={s}", .{ cut.index, @errorName(err) });
                    }
                    return mapped;
                };
            }

            pub fn proposeJournaledCatalogWithReceipt(self: *@This(), command: storage.TransitionCommand, submitted: ?*bool) !Catalog.CommittedReceipt {
                if (self.catalog_worker != null) return self.proposeTransitionCommandWithReceiptObserved(command, submitted);
                const counters = switch (command) {
                    .apply_system_catalog => &self.group.system_catalog_proposals,
                    .apply_sql_sequence_counter => &self.group.sequence_counter_proposals,
                    else => &self.group.other_journaled_proposals,
                };
                // Record one terminal observation per attempt, including
                // internal retries that never reach the public client.
                var event: Catalog.JournalCounters.Event = .admission_error;
                defer counters.record(event);
                // A competing writer can win between preflight and the catalog
                // gate. Recapture before decoder validation, encoding or dispatch.
                try self.request.ensureActive();
                if (self.cut) |prior| {
                    if (self.group.journaledCutSuperseded(prior)) {
                        event = .superseded;
                        return error.MetadataMutationNotApplied;
                    }
                }
                const cut = try self.admittedCut(command);
                var dispatched = false;
                defer if (dispatched) {
                    if (submitted) |observed| observed.* = true;
                };
                const receipt = runRequest(Catalog.CommittedReceipt, self.group, self.request, Group.proposeJournaledAfterUntil, .{ self.group, cut, command, &dispatched, self.proposalDeadline() }) catch |err| {
                    event = if (err == error.PrefixChanged) .prefix_changed else if (dispatched) .proposal_error else .admission_error;
                    return observedProposalError(err, dispatched);
                };
                event = .committed;
                return receipt;
            }

            fn observedProposalError(err: anyerror, dispatched: bool) anyerror {
                if (!dispatched and err == error.ProposalNotStarted) return error.MetadataMutationNotApplied;
                const mapped = proposalError(err);
                if (!dispatched and mapped == error.MetadataMutationOutcomeUnknown) return err;
                return mapped;
            }

            fn proposalError(err: anyerror) anyerror {
                return switch (err) {
                    error.NotLeader => error.NotLeader,
                    error.PrefixChanged => error.MetadataMutationNotApplied,
                    error.ApplicationDecoderUnavailable => error.TableTopologyProtocolUpgradeRequired,
                    error.FrameTooLarge, error.MetadataTopologyCommandTooLarge => error.MetadataTopologyCommandTooLarge,
                    else => error.MetadataMutationOutcomeUnknown,
                };
            }

            pub fn waitForTransitionAppliedWithContext(self: *@This(), receipt: Catalog.CommittedReceipt, request: operation.RequestContext) !void {
                _ = try runRequest(AppliedCommand, self.group, request, Group.waitForApplied, .{ self.group, receipt });
                self.cut = .{
                    .group = receipt.group,
                    .incarnation = receipt.incarnation,
                    .index = receipt.index,
                    .prefix = receipt.prefix,
                };
            }

            pub fn activateNativeSourceDecoder(self: *@This(), request: operation.RequestContext, version: u16) !void {
                if (self.catalog_worker == null) return error.NotLeader;
                try self.ensureLinearizableReadWithContext(request);
                _ = try self.ensureDecoderActivation(version);
            }

            pub fn commitNativeSourceWorkerTransition(self: *@This(), command: storage.TransitionCommand, request: operation.RequestContext) !void {
                const owner = self.catalog_worker orelse return error.NotLeader;
                const cut = try self.admittedCut(command);
                runRequest(void, self.group, request, Group.applyObservedWork, .{ self.group, owner, cut, command }) catch |err|
                    return proposalError(err);
            }

            fn applyProgress(self: *@This(), request: operation.RequestContext, command: storage.TransitionCommand) !void {
                try self.ensureCatalogMutationReadWithContext(request);
                _ = try transition_commit.apply(self, request, command);
            }

            pub fn applyRestoreProgressCommands(self: *@This(), request: operation.RequestContext, commands: []const storage.TransitionCommand) !void {
                // A receipt supplies the next conditional prefix. Reacquire
                // it only for a proven conflict. Never replay a completed
                // prefix or report the whole batch as rejected afterwards.
                for (commands, 0..) |command, i| {
                    retryUnapplied(self, request, applyProgress, .{ request, command }) catch |err| {
                        if (i != 0) return error.MetadataMutationOutcomeUnknown;
                        return err;
                    };
                }
            }

            pub fn commitExtensionMutation(self: *@This(), command: storage.TransitionCommand) !void {
                // Install, update and drop captured the cut while planning.
                // Restore can enter without a preceding catalog snapshot.
                try self.ensureCatalogMutationReadWithContext(self.request);
                _ = try transition_commit.apply(self, self.request, command);
            }

            pub fn verifyExtensionLifecycleProjection(self: *@This(), delta: storage.ExtensionLifecycleDelta) !bool {
                return self.group.store.extensionLifecycleDeltaApplied(self.alloc, self.metadata_group_id, delta);
            }

            pub fn commitSourceControlWithContext(self: *@This(), encoded: []const u8, request: operation.RequestContext) !void {
                const command: storage.TransitionCommand = .{ .apply_source_control = encoded };
                // The source actor's revision and projected state are its
                // receipt. Fence worker attempts at the observed cut.
                if (self.catalog_worker != null) return self.commitNativeSourceWorkerTransition(command, request);
                const receipt = try self.proposeTransitionCommandWithReceipt(command);
                self.waitForTransitionAppliedWithContext(receipt, request) catch return error.MetadataMutationOutcomeUnknown;
            }
        };

        const IndexWorker = struct {
            const worker = @import("relational_index/worker.zig");
            const execution = @import("../api/relational_index/owner_execution.zig");
            const router_api = @import("../api/table_router.zig");
            const shard_work = @import("quepaxa_shard_work.zig");

            source: CatalogWorkerSource,
            client: @import("../api/http_client.zig").ApiHttpClient,

            pub fn currentAuthority(self: *const @This()) !?worker.Authority {
                const expected = self.source.session.catalog_worker orelse return null;
                const current = self.source.session.group.localWork() orelse return null;
                if (!std.meta.eql(expected, current)) return null;
                return worker.Authority.metadataQuePaxa(current);
            }

            pub fn workJson(self: *@This(), a: std.mem.Allocator, query: @import("relational_index/work.zig").Query) ![]u8 {
                const session = &self.source.session;
                const request = session.request;
                try session.ensureLinearizableReadWithContext(request);
                return session.group.store.relationalIndexWorkJson(a, session.metadata_group_id, query);
            }

            pub fn systemCatalog(self: *@This(), a: std.mem.Allocator, request: operation.RequestContext, call: @import("../system_catalog/server_call.zig").Call) ![]u8 {
                if (call.policy().worker != .index) return error.UnsupportedOperation;
                if ((try self.currentAuthority()) == null) return error.NotLeader;
                const held = self.source.session;
                var session = CatalogMutation.init(held.group, request);
                session.catalog_worker = held.catalog_worker;
                return maintenance.callAssigned(&session, held.catalog_worker orelse return error.NotLeader, a, request, call);
            }

            fn route(self: *@This(), a: std.mem.Allocator, table: []const u8, table_id: u64, group: u64, request: operation.RequestContext) ![]const u8 {
                if ((try self.currentAuthority()) == null) return error.NotLeader;
                const catalog = self.source.session.group;
                var observed = try Adapter.adminSnapshotAtCut(catalog, request, null);
                defer Adapter.freeAdminSnapshot(catalog, &observed);
                for (observed.ranges) |range| {
                    if (range.group_id == group and range.table_id == table_id) break;
                } else return error.TopologyChanged;
                if (try shard_work.resolvePublicOwner(a, &observed, table_id, group, &self.client, request)) |owner| return owner.uri;

                const source = catalogSource(catalog);
                var router = router_api.CatalogBackedGroupRouter.init(source, 0);
                const routes = router.router().withBudget(.{ .clock = .{ .deadline_ns = request.deadline_ns, .cancellation = request.cancellation } });
                const selected = (try router_api.resolveTableGroupRoute(a, source, routes, table, group, .prefer_leader)) orelse return error.NoAvailableReplica;
                return switch (selected) {
                    .remote => |remote| remote.base_uri,
                    .local => error.NoAvailableReplica,
                };
            }

            pub fn control(self: *@This(), a: std.mem.Allocator, table: []const u8, request: execution.Request, context: operation.RequestContext) !std.json.Parsed(execution.ControlResponse) {
                const uri = try self.route(a, table, request.table_id, request.group_id, try context.platformDeadline());
                defer a.free(uri);
                var client = self.client;
                client.alloc = a;
                return client.fetchRelationalIndexControl(uri, request.group_id, table, request, context);
            }

            pub fn claims(self: *@This(), a: std.mem.Allocator, table: []const u8, request: execution.ClaimRequest, context: operation.RequestContext) !std.json.Parsed(execution.ClaimResponse) {
                const uri = try self.route(a, table, request.table_id, request.group_id, try context.platformDeadline());
                defer a.free(uri);
                var client = self.client;
                client.alloc = a;
                return client.fetchRelationalIndexClaims(uri, request.group_id, table, request, context);
            }
        };

        fn isSourcePayloadDecoder(version: u16) bool {
            const control = @import("source_control.zig");
            return version == control.qualified_completion_stall_protocol_version or
                version == control.retained_payload_protocol_version or
                version == control.checkpoint_authority.successor_protocol_version or
                version == topology_protocol.source_successor_retirement_guard_version or
                version == control.payload_prewrite_protocol_version or
                version == control.epoch_attempt_progress_protocol_version or
                version == control.stream_progress_protocol_version;
        }

        const ReplicationSourceWorker = @import("quepaxa_replication_source_worker.zig").Worker(CatalogMutation);

        const CatalogWorkerSource = struct {
            session: CatalogMutation,

            const SchemaScope = struct { metadata_incarnation: [32]u8 };

            pub fn currentAuthority(self: *const @This()) !?SchemaScope {
                const owner = self.session.catalog_worker.?;
                // A restored catalog can reuse a generation. Compare the
                // entire captured assignment even for this scheduling hint.
                const current = self.session.group.localWork() orelse return null;
                if (!std.meta.eql(current, owner)) return null;
                return .{ .metadata_incarnation = owner.incarnation };
            }

            pub fn systemCatalog(self: *@This(), a: std.mem.Allocator, request: operation.RequestContext, call: @import("../system_catalog/server_call.zig").Call) ![]u8 {
                if (call.policy().worker != .maintenance) return error.UnsupportedOperation;
                const owner = self.session.catalog_worker orelse return error.NotLeader;
                return maintenance.callAssigned(&self.session, owner, a, request, call);
            }
        };

        const StoreReportMutation = struct {
            mutation: CatalogMutation,
            alloc: std.mem.Allocator,
            metadata_group_id: u64,

            fn discardReadCut(self: *@This()) void {
                self.mutation.discardReadCut();
            }

            fn init(group: *Group, a: std.mem.Allocator, request: operation.RequestContext) @This() {
                return .{
                    .mutation = CatalogMutation.init(group, request),
                    .alloc = a,
                    .metadata_group_id = group.peer.log.config.group,
                };
            }

            pub fn projectedStore(self: *@This()) ?*storage.ApplyStore {
                return self.mutation.group.store;
            }

            pub fn storeReportGroup(self: *@This()) u64 {
                return self.metadata_group_id;
            }

            pub fn storeReportIo(self: *@This()) std.Io {
                return self.mutation.group.peer.io;
            }

            pub fn storeReportLane(self: *@This(), store_id: u64) *std.Io.Mutex {
                const lanes = &self.mutation.group.store_report_lanes;
                return &lanes[store_id % lanes.len];
            }

            pub fn reportFragmentMutex(self: *@This()) *std.atomic.Mutex {
                return &self.mutation.group.report_fragment_mutex;
            }

            // Prepare reports outside the catalog gate. commitStoreReportAfter
            // holds shared admission only through the prefix check and proposal,
            // so neither telemetry-only reports nor apply waits block writers.
            pub fn lockReportProjection(_: *@This()) void {}
            pub fn unlockReportProjection(_: *@This()) void {}
            pub fn lockCatalogMutation(_: *@This()) void {}
            pub fn unlockCatalogMutation(_: *@This()) void {}

            pub fn ensureLinearizableReadWithContext(self: *@This(), request: operation.RequestContext) !void {
                try self.mutation.ensureLinearizableReadWithContext(request);
            }

            pub fn ensureTableTopologyProtocolReadyWithContext(self: *@This(), request: operation.RequestContext, required: u16) !u16 {
                return self.mutation.ensureTableTopologyProtocolReadyWithContext(request, required);
            }

            pub fn validateTableTopologyProtocolReadinessWithContext(self: *@This(), request: operation.RequestContext, ready: u16) !void {
                return self.mutation.validateTableTopologyProtocolReadinessWithContext(request, ready);
            }

            pub fn runtimeStatusProtocolReady(_: *@This(), version: u16) bool {
                return runtime_status_protocol.isSupported(version);
            }

            pub fn proposeTransitionCommandWithReceipt(self: *@This(), command: storage.TransitionCommand) !Catalog.ReadCut {
                const cut = try self.mutation.admittedCut(command);
                const group = self.mutation.group;
                return runRequest(Catalog.ReadCut, group, self.mutation.request, Group.commitStoreReportAfter, .{
                    group, cut, command,
                }) catch |err| return CatalogMutation.proposalError(err);
            }

            pub fn waitForTransitionAppliedWithContext(self: *@This(), cut: Catalog.ReadCut, request: operation.RequestContext) !void {
                const group = self.mutation.group;
                try runRequest(void, group, request, Group.applyStoreReportThrough, .{ group, cut });
                self.mutation.cut = cut;
            }

            pub fn proposeTransitionCommand(self: *@This(), command: storage.TransitionCommand) !void {
                _ = try transition_commit.apply(self, self.mutation.request, command);
            }

            pub fn upsertStore(self: *@This(), record: manager.StoreRecord) !void {
                var source: RegistrationSource = .{
                    .store = self.projectedStore().?,
                    .alloc = self.alloc,
                    .metadata_group_id = self.metadata_group_id,
                };
                try service.validateObservedStoreAdmission(&source, record);
                try self.proposeTransitionCommand(.{ .upsert_store = record });
            }

            pub fn ensureStoreTelemetryAuthority(self: *@This()) !void {
                const group = self.mutation.group;
                try group.store.requireMetadataIncarnation(group.peer.log.config.group, group.peer.log.config.incarnation);
            }

            pub fn observeSparseReportActivity(self: *@This(), alloc: std.mem.Allocator, update: report_update.Update) !void {
                if (update.activity.len == 0) return;
                const group = self.mutation.group;
                const targets = try alloc.alloc(manager.RuntimeGroupStatusReport, update.activity.len);
                defer alloc.free(targets);
                for (update.activity, targets) |sample, *target| target.* = .{ .group_id = sample.group_id };
                var selection = update;
                selection.report.group_statuses = &.{};
                selection.report.runtime_statuses = targets;
                selection.removed_groups = &.{};

                // These are volatile observations scoped to the applied local
                // projection. Only the addressed report pages are needed.
                if (selection.base == null) selection.base = (try group.store.reportCursor(self.metadata_group_id, update.report.store_id)) orelse return;
                const store = (try group.store.readStoreReportTargets(alloc, self.metadata_group_id, selection)) orelse return;
                defer manager.freeStore(alloc, store);
                try group.embedding_activity_cache.observeSparse(group.peer.alloc, alloc, store, update, platform_time.monotonicNs());
            }
        };

        fn reportStoreStatus(raw: *anyopaque, a: std.mem.Allocator, report: manager.StoreStatusReport) !void {
            defer node_operations.freeStoreStatusReport(a, report);
            var session = StoreReportMutation.init(@ptrCast(@alignCast(raw)), a, .{});
            const lane = session.storeReportLane(report.store_id);
            lane.lockUncancelable(session.storeReportIo());
            defer lane.unlock(session.storeReportIo());
            try session.ensureLinearizableReadWithContext(.{});
            if (report.runtime_reference) return service.reportReferencedStoreStatus(&session, report);
            const store = session.projectedStore().?;
            const stores = try store.listStores(a, session.metadata_group_id);
            defer store.freeStores(a, stores);
            _ = try service.reportStoreStatusesWithProjected(&session, stores, &.{report});
        }

        fn reportStoreBaseline(raw: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, bytes: []const u8) !report_baseline.Progress {
            var session = StoreReportMutation.init(@ptrCast(@alignCast(raw)), a, request);
            // Reopen the report lane and validate the original incarnation,
            // digest and chunk sequence against the new projection each time.
            return retryAtCut(&session, request, service.applyStoreReportBaseline, .{ a, request, bytes }, session.storeReportIo());
        }

        fn reportStoreUpdate(raw: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, bytes: []const u8) !report_update.Cursor {
            var session = StoreReportMutation.init(@ptrCast(@alignCast(raw)), a, request);
            return retryAtCut(&session, request, service.applyStoreReportUpdate, .{ a, request, bytes }, session.storeReportIo());
        }

        fn catalogIdentity(raw: *anyopaque) !api.CatalogIdentity {
            const self: *Group = @ptrCast(@alignCast(raw));
            const cfg = self.peer.log.config;
            return .{ .metadata_group_id = cfg.group, .metadata_incarnation = cfg.incarnation orelse return error.MetadataSnapshotUnavailable };
        }

        fn readSourceScope(raw: *anyopaque, a: std.mem.Allocator, request: source_scopes.wire.Request, context: operation.RequestContext) !source_scopes.wire.capture.Snapshot {
            var session = CatalogMutation.init(@ptrCast(@alignCast(raw)), context);
            return source_scopes.wire.capture.readOnService(&session, a, request.query, context);
        }

        fn mutateFkInitialCreate(session: *CatalogMutation, a: std.mem.Allocator, request: operation.RequestContext, command: @import("fk_generation_publication.zig").InitialCommand) ![]u8 {
            if (!request.fk_generation_publication_authority) return error.Forbidden;
            try command.validateShape();
            if (command.plan) |plan| {
                if (plan.retirement_scope != .hosted_store) return error.UnsupportedOperation;
            }
            const bytes = try std.json.Stringify.valueAlloc(a, command, .{});
            defer a.free(bytes);
            if (bytes.len > @import("fk_generation_publication.zig").max_bytes) return error.CatalogCommandTooLarge;
            const command_decoder = try service.transitionRequiredCoordinatedDecoderVersion(a, .{ .apply_fk_initial_create = bytes });
            const parent_version: u16 = if (session.group.initial_placement_backend == .quepaxa) topology_protocol.consensus_proof_version else 0;
            const required = @max(command_decoder, command.recoveryDecoderVersion(parent_version));
            // Enrollment and preflight compete with store reports for the
            // same prefix. Retry the immutable step here, never the enclosing
            // SQL statement or a workflow whose submission is uncertain.
            session.cut = null;
            return session.retryContendedCatalogMutation(request, mutateFkInitialCreateAtCut, .{ a, request, command, required });
        }

        fn mutateFkInitialCreateAtCut(
            session: *CatalogMutation,
            a: std.mem.Allocator,
            request: operation.RequestContext,
            command: @import("fk_generation_publication.zig").InitialCommand,
            required: u16,
        ) ![]u8 {
            const operations = @import("../system_catalog/operations.zig");
            try session.ensureCatalogDecoderActivation(request, required);
            if (command.action == .begin and session.group.initial_placement_backend != null) {
                runRequest(void, session.group, request, Group.ensureHiddenFkPlacementReady, .{session.group}) catch |err| switch (err) {
                    error.ApplicationDecoderUnavailable => return error.TableTopologyProtocolUpgradeRequired,
                    // Enrollment alone can commit here. The child reservation
                    // has not reached proposal.
                    error.PrefixChanged, error.QuorumUnavailable => return error.MetadataMutationNotApplied,
                    else => return err,
                };
                session.cut = null;
            }
            var effective = command;
            if (command.isPlainCancel()) {
                try session.ensureCatalogMutationReadWithContext(request);
                effective = try operations.selectNativeInitialFkCancel(session.group.store, a, session.metadata_group_id, command);
                if (effective.action == .cancel_native_unpublished)
                    try session.ensureCatalogDecoderActivation(request, topology_protocol.native_initial_fk_cancel_version);
            }
            if (effective.action == .begin or effective.isPlainCancel()) {
                const ready = ready: {
                    runRequest(void, session.group, request, Group.ensureUnpublishedFkCancelReady, .{session.group}) catch |err| switch (err) {
                        error.ApplicationDecoderUnavailable => break :ready false,
                        error.PrefixChanged, error.QuorumUnavailable => return error.MetadataMutationNotApplied,
                        else => return err,
                    };
                    break :ready true;
                };
                // Capability enrollment may advance the catalog prefix.
                session.cut = null;
                if (ready and effective.isPlainCancel()) {
                    try session.ensureCatalogMutationReadWithContext(request);
                    const publication = @import("fk_generation_publication.zig");
                    const state = try session.group.store.fkInitialCreateStatusJson(a, session.metadata_group_id, command.child_table_id);
                    defer a.free(state);
                    const observed = try record_reader.parseFromSlice(publication.InitialPublication, a, state, .{});
                    defer observed.deinit();
                    if (observed.value.canCancelUnpublished()) effective.action = .cancel_unpublished;
                }
            }
            return operations.mutateFkInitialCreate(session, a, request, effective, true);
        }

        fn readPgPublication(raw: *anyopaque, a: std.mem.Allocator, database: changefeed_control.Digest, name: []const u8, request: operation.RequestContext) !?std.json.Parsed(pg_publication.Record) {
            var session = CatalogMutation.init(@ptrCast(@alignCast(raw)), request);
            return pg_publication.readOnService(&session, a, database, name, request);
        }

        fn mutatePgPublication(raw: *anyopaque, a: std.mem.Allocator, write: pg_publication.Write, request: operation.RequestContext) !void {
            var session = CatalogMutation.init(@ptrCast(@alignCast(raw)), request);
            return retryUnapplied(&session, request, pg_publication.mutateOnService, .{ a, write, request });
        }

        fn readChangefeed(raw: *anyopaque, a: std.mem.Allocator, id: changefeed_control.Id, request: operation.RequestContext) ![]u8 {
            var session = CatalogMutation.init(@ptrCast(@alignCast(raw)), request);
            return changefeed_metadata.Port.fromService(&session).read(a, id, request);
        }

        fn changefeedAuthority(raw: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext) !?changefeed_control.Stamp {
            var session = CatalogMutation.init(@ptrCast(@alignCast(raw)), request);
            return changefeed_metadata.Port.fromService(&session).authority(a, request);
        }

        fn mutateChangefeed(raw: *anyopaque, a: std.mem.Allocator, write: changefeed_control.Write, request: operation.RequestContext) !void {
            var session = CatalogMutation.init(@ptrCast(@alignCast(raw)), request);
            return retryUnapplied(&session, request, changefeed_control.mutateOnService, .{ a, write, request });
        }

        fn scanChangefeeds(raw: *anyopaque, a: std.mem.Allocator, query: changefeed_metadata.ScanRequest, request: operation.RequestContext) !changefeed_control.MaintenanceScan {
            var session = CatalogMutation.init(@ptrCast(@alignCast(raw)), request);
            return changefeed_metadata.ScanPort.fromService(&session).scan(a, query, request);
        }

        const ExtensionPublisher = struct {
            const extensions = @import("../extensions/mod.zig");
            group: *Group,

            fn session(self: @This()) CatalogMutation {
                const now = @import("antfly_platform").time.monotonicNs();
                return CatalogMutation.init(self.group, .{ .deadline_ns = now +| 5 * std.time.ns_per_s });
            }

            pub fn upsertExtensionPackage(self: @This(), record: extensions.PackageManifest) !void {
                var mutation = self.session();
                return retryUnapplied(&mutation, mutation.request, register, .{record});
            }

            fn packageMatches(mutation: *CatalogMutation, arena: std.mem.Allocator, record: extensions.PackageManifest) !bool {
                const store = mutation.group.store;
                const packages = try store.listExtensionPackages(arena, mutation.metadata_group_id);
                for (packages) |package| {
                    if (!std.mem.eql(u8, package.name, record.name) or !std.mem.eql(u8, package.version, record.version)) continue;
                    return std.mem.eql(u8, try std.json.Stringify.valueAlloc(arena, package, .{}), try std.json.Stringify.valueAlloc(arena, record, .{}));
                }
                return false;
            }

            fn register(mutation: *CatalogMutation, record: extensions.PackageManifest) !void {
                try mutation.ensureLinearizableReadWithContext(mutation.request);
                var arena = std.heap.ArenaAllocator.init(mutation.alloc);
                defer arena.deinit();
                const a = arena.allocator();
                if (try packageMatches(mutation, a, record)) return;
                try mutation.group.store.prepareExtensionPackageRegistration(a, mutation.metadata_group_id, record);
                if (record.sql != null) try mutation.ensureSubmissionDecoder(mutation.request, topology_protocol.sql_extension_version);
                _ = try transition_commit.apply(mutation, mutation.request, .{ .upsert_extension_package = record });
                if (!try packageMatches(mutation, a, record)) return error.MetadataMutationOutcomeUnknown;
            }

            pub fn promoteSqlExtensionDefault(self: @This(), a: std.mem.Allocator, request: extensions.sql_package.Promotion) !extensions.sql_package.PromotionReceipt {
                var mutation = self.session();
                return retryUnapplied(&mutation, mutation.request, promote, .{ a, request });
            }

            fn promotionReceipt(mutation: *CatalogMutation, a: std.mem.Allocator, scratch: std.mem.Allocator, request: extensions.sql_package.Promotion) !?extensions.sql_package.PromotionReceipt {
                const control = (try mutation.group.store.getSqlExtensionControl(scratch, mutation.metadata_group_id, request.name)) orelse return null;
                for (control.promotions) |receipt| {
                    if (!std.mem.eql(u8, &receipt.nonce, &request.nonce)) continue;
                    if (!std.mem.eql(u8, &receipt.request_digest, &(try request.digest(scratch)))) return error.SqlExtensionPromotionNonceConflict;
                    var owned = receipt;
                    owned.version = try a.dupe(u8, receipt.version);
                    return owned;
                }
                return null;
            }

            fn promote(mutation: *CatalogMutation, a: std.mem.Allocator, request: extensions.sql_package.Promotion) !extensions.sql_package.PromotionReceipt {
                try mutation.ensureLinearizableReadWithContext(mutation.request);
                var arena = std.heap.ArenaAllocator.init(mutation.alloc);
                defer arena.deinit();
                const scratch = arena.allocator();
                if (try promotionReceipt(mutation, a, scratch, request)) |receipt| return receipt;
                _ = try mutation.group.store.prepareSqlExtensionDefault(scratch, mutation.metadata_group_id, request);
                try mutation.ensureSubmissionDecoder(mutation.request, topology_protocol.sql_extension_version);
                _ = try transition_commit.apply(mutation, mutation.request, .{ .promote_sql_extension_default = request });
                return (try promotionReceipt(mutation, a, scratch, request)) orelse error.MetadataMutationOutcomeUnknown;
            }
        };

        fn compareTransactionSession(session: *CatalogMutation, a: std.mem.Allocator, request: operation.RequestContext, input: transaction_sessions.Compare) ![]u8 {
            const record = @import("transaction_session_record.zig");
            const config = session.group.peer.log.config;
            if (input.identity.group != config.group or !std.meta.eql(config.incarnation, @as(?[32]u8, input.identity.incarnation)))
                return error.CatalogGenerationChanged;
            const frame = try transaction_sessions.decodeBytes(a, input.frame, transaction_sessions.max_compare_bytes);
            defer a.free(frame);
            const change = try record.decode(a, frame);
            defer a.free(change.changes);
            const command: storage.TransitionCommand = .{ .apply_transaction_sessions = frame };
            try session.ensureSubmissionDecoder(request, topology_protocol.transaction_sessions_version);
            var matched = false;
            session.cut = runRequest(Catalog.ReadCut, session.group, request, Group.captureSessionCompare, .{ session.group, a, change, &matched }) catch |err|
                return readAvailabilityError(err);
            if (!matched) return a.dupe(u8, "false");
            const result = try a.dupe(u8, "true");
            errdefer a.free(result);
            _ = try transition_commit.apply(session, request, command);
            return result;
        }

        fn reseedReplicationSource(raw: *anyopaque, a: std.mem.Allocator, name: []const u8, ordinal: u32) !http.ReseedExactCutoverResult {
            const group: *Group = @ptrCast(@alignCast(raw));
            // A mounted worker is required to finish destination retirement.
            const authorizer = group.source_reseed_authorizer orelse return error.SourcePayloadStorageUnavailable;
            const request: operation.RequestContext = .{ .deadline_ns = platform_time.monotonicNs() +| 24 * std.time.ns_per_s };
            var session = CatalogMutation.init(group, request);
            const table = (try session.tableRecord(a, name)) orelse return error.TableNotFound;
            defer manager.freeTable(a, table);
            const updated = try http.prepareReseededTable(a, table, ordinal, authorizer);
            defer a.free(updated.table.replication_sources_json);
            errdefer {
                a.free(updated.slot_name);
                a.free(updated.publication_name);
            }
            try @import("native_source_stream.zig").awaitReseedRetirement(&session, a, table, ordinal, request);
            try retryUnapplied(&session, request, CatalogMutation.replaceTableDefinition, .{ table, updated.table });
            return .{ .slot_name = updated.slot_name, .publication_name = updated.publication_name };
        }

        fn requestSplit(raw: *anyopaque, a: std.mem.Allocator, name: []const u8, req: http.SplitRequest) !void {
            const group: *Group = @ptrCast(@alignCast(raw));
            const request: operation.RequestContext = .{ .deadline_ns = platform_time.monotonicNs() + 2 * std.time.ns_per_s };
            var session = CatalogMutation.init(group, request);
            return retryUnapplied(&session, request, queueSplit, .{ a, name, req });
        }

        fn queueSplit(session: *CatalogMutation, a: std.mem.Allocator, name: []const u8, req: http.SplitRequest) !void {
            var admin_view = session.adminSnapshot() catch |err| return @import("authority.zig").beforeTopologyIntent(err);
            defer session.freeAdminSnapshot(&admin_view);
            const intent = (try http.prepareSplitIntent(&admin_view, name, req)) orelse return;
            // An exact retry above may observe its durable reservation after
            // a policy change. Only new reservations need placement authority.
            if (session.group.initial_placement_backend != .quepaxa) return error.UnsupportedOperation;
            const store = session.group.store;
            if (try store.quepaxaPlacementReserved(session.metadata_group_id, intent.destination_group_id))
                return error.DestinationRangeAlreadyExists;
            if (try store.tableHasPendingQuePaxaSuccessor(session.metadata_group_id, intent.table_id)) return error.TableTransitionActive;
            const split_reconciliation = @import("quepaxa_split_reconciliation.zig");
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const source = (try split_reconciliation.admittedAssignment(arena.allocator(), store, session.metadata_group_id, intent.source_group_id, null, admin_view.placement_intents)) orelse return error.MetadataSnapshotUnavailable;
            // Automatic planning probes the enrolled voters before choosing
            // a split key. A caller-supplied key must not bypass enrollment
            // and leave a hidden destination waiting for impossible receipts.
            // The live readiness and signed quorum checks still run at cutover.
            const incarnation = (try session.metadataIncarnation()) orelse return error.MetadataSnapshotUnavailable;
            if (!try store.consensusQuorumEnrolled(session.metadata_group_id, incarnation, source.genesis.members))
                return error.SplitQuorumEnrollmentRequired;

            var planner = manager.TableManager.init(a);
            defer planner.deinit();
            try planner.replaceTopology(admin_view.tables, admin_view.ranges);
            try planner.requestSplit(intent);
            const table = planner.tables.get(intent.table_id) orelse return error.TableNotFound;
            const source_range = planner.ranges.get(intent.source_group_id) orelse return error.UnknownSourceRange;
            if (source.genesis.table_id != intent.table_id) return error.TableRangeMismatch;
            const voters = source.genesis.members.len;
            if (!initial_placement.splitEligible(table, source_range) or table.desired_replica_count != voters or
                (voters == initial_placement.max_hosted_voters and !session.group.allow_five_voter_shards)) return error.UnsupportedOperation;
            const desired = try planner.listDesiredSplitTransitions(a);
            defer store.freeSplitTransitions(a, desired);
            var queued = desired[0];
            try @import("relational_topology_admission.zig").prepare(a, &queued.table_contract, admin_view.stores);
            try queued.table_contract.validateForSplit();
            session.group.ensureSplitCutoverReady(source.source_epoch, voters) catch |err| switch (err) {
                error.ApplicationDecoderUnavailable => return error.TableTopologyProtocolUpgradeRequired,
                // Enrollment raced a catalog append before split admission.
                // Retry the split from a fresh catalog cut.
                error.PrefixChanged => return error.MetadataMutationNotApplied,
                else => return err,
            };
            const command = session.group.planSplitReservation(arena.allocator(), queued, queued.attempt_epoch - 1, session.request) catch |err| switch (err) {
                error.ApplicationDecoderUnavailable => return error.TableTopologyProtocolUpgradeRequired,
                error.PrefixChanged => return error.MetadataMutationNotApplied,
                else => return err,
            };
            _ = try transition_commit.apply(session, session.request, command);
            const applied = store.listSplitTransitions(a, session.metadata_group_id) catch return error.MetadataMutationOutcomeUnknown;
            defer store.freeSplitTransitions(a, applied);
            for (applied) |record| {
                if (record.transition_id == queued.transition_id and record.attempt_epoch == queued.attempt_epoch and record.source_group_id == intent.source_group_id and record.destination_group_id == intent.destination_group_id) return;
            }
            return error.MetadataMutationOutcomeUnknown;
        }

        fn requestMerge(raw: *anyopaque, a: std.mem.Allocator, name: []const u8, req: http.MergeRequest) !void {
            const group: *Group = @ptrCast(@alignCast(raw));
            const request: operation.RequestContext = .{ .deadline_ns = @import("antfly_platform").time.monotonicNs() + 2 * std.time.ns_per_s };
            var session = CatalogMutation.init(group, request);
            return retryUnapplied(&session, request, queueMerge, .{ a, name, req });
        }

        fn queueMerge(session: *CatalogMutation, a: std.mem.Allocator, name: []const u8, req: http.MergeRequest) !void {
            var admin_view = session.adminSnapshot() catch |err| return @import("authority.zig").beforeTopologyIntent(err);
            defer session.freeAdminSnapshot(&admin_view);
            const table = for (admin_view.tables) |table| {
                if (std.mem.eql(u8, table.name, name)) break table;
            } else return error.TableNotFound;
            const merge = try http.RequestedMerge.init(&table, req);
            const store = session.projectedStore().?;
            if (try merge.observed(&admin_view)) return merge.confirm(a, store, session.metadata_group_id);
            const cut = session.cut orelse return error.MetadataSnapshotUnavailable;
            if ((try store.getTableTransitionFence(cut.group, table.table_id)).active() or
                try store.tableHasPendingQuePaxaSuccessor(cut.group, table.table_id)) return error.TableTransitionActive;
            for ([_]u64{ req.donor_group_id, req.receiver_group_id }) |group_id| {
                if (!try @import("quepaxa_split_reconciliation.zig").canMergeSource(session.group, cut, &.{table}, group_id, admin_view.placement_intents))
                    return error.UnsupportedOperation;
            }

            var planner = manager.TableManager.init(a);
            defer planner.deinit();
            try planner.replaceTopology(admin_view.tables, admin_view.ranges);
            const reassign = try planner.mergeRequiresDocIdentityReassignment(req.donor_group_id, req.receiver_group_id);
            const normalized = try @import("table_workflow.zig").normalizeMergeIntentDocIdentity(
                .{ .ranges = admin_view.ranges, .merged_group_statuses = admin_view.merged_group_statuses },
                merge.intent,
                reassign,
            );
            try planner.requestMerge(normalized);
            const desired = try planner.listDesiredMergeTransitions(a);
            defer planner.freeMergeTransitions(a, desired);
            var queued = desired[0];
            try @import("relational_topology_admission.zig").prepare(a, &queued.table_contract, admin_view.stores);
            try queued.table_contract.validateForMerge(queued.allow_doc_identity_reassignment);
            // Just like a split, a merge must be resumable by the current
            // decoder cohort before we install the table fence. Enrollment
            // can advance the catalog, so still compare the original cut.
            if (table.statement_timeline != null) {
                session.group.ensureMountedSuccessorActivation(session.request) catch |err| switch (err) {
                    error.ApplicationDecoderUnavailable => return error.TableTopologyProtocolUpgradeRequired,
                    error.PrefixChanged => return error.MetadataMutationNotApplied,
                    else => return err,
                };
            }
            _ = try transition_commit.apply(session, session.request, .{ .upsert_merge_transition = queued });
            try merge.confirm(a, store, session.metadata_group_id);
        }

        fn privacyAuthority(raw: *anyopaque) !?manager.PrivacyAuthority {
            const group: *Group = @ptrCast(@alignCast(raw));
            const owner = group.acquireWork() catch |err| switch (err) {
                error.NotLeader => return null,
                else => return err,
            };
            return .{ .replicated = owner };
        }

        fn nextPrivacyWork(raw: *anyopaque, a: std.mem.Allocator, now: i64) !?manager.PrivacyWork {
            const authority = (try privacyAuthority(raw)) orelse return null;
            const group: *Group = @ptrCast(@alignCast(raw));
            const id = group.peer.log.config.group;
            const table = (group.store.nextPrivacyTable(a, id, now) catch |err| blk: {
                if (err != error.InvalidDerivedCatalogIndex) return err;
                try group.store.rebuildDerivedCatalogIndexes(id);
                break :blk try group.store.nextPrivacyTable(a, id, now);
            }) orelse return null;
            return .{ .table = table, .authority = authority };
        }

        fn replacePrivacyDefinition(raw: *anyopaque, authority: manager.PrivacyAuthority, expected: manager.TableRecord, replacement: manager.TableRecord) !void {
            const group: *Group = @ptrCast(@alignCast(raw));
            const owner = try group.acquireWork();
            if (authority != .replicated or !std.meta.eql(owner, authority.replicated)) return error.NotLeader;
            var session = CatalogMutation.init(group, .{});
            // Keep the original fence through cut retries and conditional publication.
            session.catalog_worker = authority.replicated;
            _ = try retryUnapplied(&session, .{}, @import("table_definition_mutations.zig").replaceStamped, .{ expected, replacement });
        }

        fn upsertSchemaProgressBatch(raw: *anyopaque, request: operation.RequestContext, records: []const manager.SchemaProgressRecord) !void {
            var session = CatalogMutation.init(@ptrCast(@alignCast(raw)), request);
            try session.ensureCatalogMutationReadWithContext(request);
            try service.applySchemaProgressBatch(&session, request, records);
        }

        fn upsertSchemaProgress(raw: *anyopaque, _: std.mem.Allocator, record: manager.SchemaProgressRecord) !void {
            return upsertSchemaProgressBatch(raw, .{}, &.{record});
        }

        fn storeDecoderReadiness(comptime required_version: u16) *const fn (*anyopaque, operation.RequestContext) anyerror!api.StoreDecoderReadiness {
            return decoderReadiness(required_version, api.StoreDecoderReadiness);
        }

        fn decoderReadiness(comptime required_version: u16, comptime Result: type) *const fn (*anyopaque, operation.RequestContext) anyerror!Result {
            return struct {
                fn call(raw: *anyopaque, request: operation.RequestContext) !Result {
                    const self: *Group = @ptrCast(@alignCast(raw));
                    var session = CatalogMutation.init(self, request);
                    try session.ensureLinearizableReadWithContext(request);
                    // Only a definite incompatibility allows enrolling an
                    // older floor. A lost peer may block an upgrade without
                    // invalidating a floor already committed for this roster.
                    const activated = if (comptime required_version == topology_protocol.privacy_version)
                        session.ensureDecoderActivation(topology_protocol.split_vector_bootstrap_version) catch |err| switch (err) {
                            error.TableTopologyProtocolUpgradeRequired => try session.ensureDecoderActivation(required_version),
                            error.MetadataMutationNotApplied => existing: {
                                try session.ensureLinearizableReadWithContext(request);
                                break :existing (try session.activatedDecoderVersion(required_version)) orelse return err;
                            },
                            else => return err,
                        }
                    else
                        try session.ensureDecoderActivation(required_version);
                    const cfg = self.peer.log.config;
                    return api.decoderReadinessResult(Result, activated, cfg.group, cfg.incarnation orelse return error.MetadataIncarnationUnavailable);
                }
            }.call;
        }

        const RegistrationSource = struct {
            store: *storage.ApplyStore,
            alloc: std.mem.Allocator,
            metadata_group_id: u64,

            pub fn projectedStore(self: *@This()) ?*storage.ApplyStore {
                return self.store;
            }

            pub fn listProjectedTables(self: *@This(), a: std.mem.Allocator) ![]manager.TableRecord {
                return self.store.listTables(a, self.metadata_group_id);
            }

            pub fn freeProjectedTables(self: *@This(), a: std.mem.Allocator, records: []manager.TableRecord) void {
                self.store.freeTables(a, records);
            }
        };

        fn applyNodeLifecycle(raw: *anyopaque, command: storage.TransitionCommand) !void {
            const self: *Group = @ptrCast(@alignCast(raw));
            var session = CatalogMutation.init(self, .{});
            try retryUnapplied(&session, .{}, applyNodeLifecycleAtCut, .{command});
        }

        fn applyNodeLifecycleAtCut(session: *CatalogMutation, command: storage.TransitionCommand) !void {
            try session.ensureLinearizableReadWithContext(.{});
            _ = try transition_commit.apply(session, .{}, command);
        }

        fn requestNodeShutdown(raw: *anyopaque, node_id: u64) !void {
            try applyNodeLifecycle(raw, .{ .request_node_shutdown = .{ .node_id = node_id } });
        }

        fn triggerReallocate(raw: *anyopaque) !void {
            const self: *Group = @ptrCast(@alignCast(raw));
            const now: u64 = @intCast(@max(0, @divFloor(@import("antfly_platform").time.realtimeNs(), std.time.ns_per_ms)));
            try self.requestReallocation(now);
        }

        fn cancelNodeShutdown(raw: *anyopaque, node_id: u64) !void {
            try applyNodeLifecycle(raw, .{ .cancel_node_shutdown = .{ .node_id = node_id } });
        }

        fn finalizeNodeShutdown(raw: *anyopaque, node_id: u64) !void {
            try applyNodeLifecycle(raw, .{ .finalize_node_shutdown = .{ .node_id = node_id } });
        }

        fn registerNode(raw: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, registration: *node_operations.Registration) !void {
            const self: *Group = @ptrCast(@alignCast(raw));
            var session = CatalogMutation.init(self, request);
            const node_id = registration.node.?.node_id;
            session.ensureLinearizableReadWithContext(request) catch |err|
                return @import("authority.zig").beforeTopologyIntent(err);
            const cut = session.cut.?;
            var source: RegistrationSource = .{ .store = self.store, .alloc = a, .metadata_group_id = cut.group };
            const nodes = try self.store.listNodes(a, cut.group);
            defer self.store.freeNodes(a, nodes);
            const stores: []manager.StoreRecord = if (registration.store != null) try self.store.listStores(a, cut.group) else &.{};
            defer self.store.freeStores(a, stores);
            try node_operations.preserveLifecycleAndDrainIntent(a, nodes, stores, registration);
            if (registration.store) |record| {
                const command_version = try service.transitionRequiredCoordinatedDecoderVersion(a, .{ .register_store = record });
                if (command_version > Catalog.table_topology_version) {
                    if (command_version != topology_protocol.split_vector_bootstrap_version or
                        !Catalog.splitVectorRegistration(.{ .register_store = record })) return error.TableTopologyProtocolUpgradeRequired;
                    try session.requirePopulationDecoder(request, command_version);
                }
                const version = try service.requiredStoreRegistrationDecoderVersion(&source, record);
                try service.validateStoreRegistrationAdmission(&source, stores, record);
                for (stores) |prior| {
                    if (prior.store_id != node_id) continue;
                    if (prior.replica_root_incarnation == record.replica_root_incarnation and
                        !std.mem.allEqual(u8, &prior.replica_root_public_key, 0) and
                        !std.mem.eql(u8, &prior.replica_root_public_key, &record.replica_root_public_key))
                        return error.StoreIdentityMismatch;
                    break;
                }
                if (version != 0) _ = try session.ensureDecoderActivation(version);
            }

            _ = try transition_commit.apply(&session, request, .{ .register_node = registration.node.? });
            if (registration.store) |record| {
                // The store command follows the exact committed node prefix.
                // A competing mutation can leave the node registration durable.
                _ = transition_commit.apply(&session, request, .{ .register_store = record }) catch |err| return transition_commit.outcomeUnknown(err);
                const applied = (self.store.readStore(a, cut.group, record.store_id, false) catch |err|
                    return transition_commit.outcomeUnknown(err)) orelse return error.MetadataMutationOutcomeUnknown;
                defer manager.freeStore(a, applied);
                if (applied.reporter_incarnation != record.reporter_incarnation or
                    !manager.storeRegistrationVisible(&.{applied}, record) or
                    !std.mem.eql(u8, applied.failure_domain, record.failure_domain) or
                    applied.live != record.live)
                    return error.MetadataMutationOutcomeUnknown;
            }
        }

        fn head(raw: *anyopaque) !api.MetadataHead {
            const self: *Group = @ptrCast(@alignCast(raw));
            const point = try localRoutingToken(self);
            return .{
                .metadata_group_id = point.metadata_group_id,
                .metadata_incarnation = point.metadata_incarnation,
                .metadata_epoch = point.revision,
            };
        }

        const ProvisioningCapture = struct {
            group: *Group,
            alloc: std.mem.Allocator,
            node_id: u64,
            result: ?restore_staging.ProvisioningSnapshot = null,

            pub fn open(self: *@This(), _: u64) !void {
                // The peer opens this view while local application is
                // pinned, so the head and the placement grants describe
                // exactly the same projection as the private catalog.
                const point = try head(self.group);
                const incarnation = point.metadata_incarnation orelse return error.MetadataIncarnationUnavailable;
                const store = self.group.store;
                var unscoped = try store.capturePrivateProvisioningCatalog(self.alloc, point.metadata_group_id);
                defer unscoped.deinit(self.alloc);
                const catalog: restore_staging.ProvisioningProjection = blk: {
                    if (unscoped.ranges.len == 0) break :blk .{ .tables = &.{}, .ranges = &.{} };
                    const placements = try store.listLocalPlacementIntents(self.alloc, point.metadata_group_id, self.node_id);
                    defer store.freePlacementIntents(self.alloc, placements);
                    break :blk try restore_staging.scopeProvisioningForNode(self.alloc, unscoped, self.node_id, placements);
                };
                self.result = .{
                    .node_id = self.node_id,
                    .metadata_group_id = point.metadata_group_id,
                    .metadata_incarnation = incarnation,
                    .metadata_epoch = point.metadata_epoch,
                    .catalog = catalog,
                };
            }
        };

        fn provisioningSnapshot(raw: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, node_id: u64) !restore_staging.ProvisioningSnapshot {
            if (node_id == 0) return error.InvalidArgument;
            const self: *Group = @ptrCast(@alignCast(raw));
            var capture: ProvisioningCapture = .{ .group = self, .alloc = a, .node_id = node_id };
            errdefer if (capture.result) |*result| result.catalog.deinit(a);
            _ = try runRequest(Catalog.ReadCut, self, request, captureCatalog, .{ self, &capture });
            return capture.result.?;
        }

        fn restoreAuthorityScope(session: *CatalogMutation) !http.AdminSource.RestoreAuthorityScope {
            const config = session.group.peer.log.config;
            return .{ .group = config.group, .incarnation = config.incarnation, .generation = config.epoch };
        }

        fn restoreAuthorityHead(session: *CatalogMutation) !api.MetadataHead {
            return head(session.group);
        }

        fn statementPreparation(raw: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, input: statement_routes.StatementPreparationRequest) !statement_routes.StatementPreparationReply {
            const self: *Group = @ptrCast(@alignCast(raw));
            try read(self, request);
            return http.AdminSource.readStatementPreparation(self.store, self.peer.log.config.group, a, request, input);
        }

        // Grant requests are read-only. Borrow the current local assignment
        // and let its work cut fence the request without claiming ownership.
        const StatementOwner = @import("quepaxa_catalog_runtime.zig").StatementOwner(Group);

        fn statementReader(raw: *anyopaque, request: operation.RequestContext) !StatementOwner {
            try request.ensureActive();
            const group: *Group = @ptrCast(@alignCast(raw));
            return StatementOwner.reader(group);
        }

        fn statementBarrier(raw: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, input: statement_routes.StatementPreparationRequest) !statement_routes.StatementBarrierGrant {
            var owner = try statementReader(raw, request);
            return http.AdminSource.readStatementBarrier(&owner, a, request, input);
        }

        fn statementSource(raw: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, input: statement_routes.StatementPreparationRequest) !statement_routes.StatementSourceGrant {
            var owner = try statementReader(raw, request);
            return http.AdminSource.readStatementSource(&owner, a, request, input);
        }

        fn statementParent(raw: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, input: statement_routes.StatementPreparationRequest) !statement_routes.StatementParentReply {
            var owner = try statementReader(raw, request);
            return http.AdminSource.readStatementParent(&owner, a, request, input);
        }

        fn statementSplitDelivery(raw: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, input: statement_routes.StatementPreparationRequest) !statement_routes.StatementSplitReply {
            var owner = try statementReader(raw, request);
            return http.AdminSource.readStatementSplitDelivery(&owner, a, request, input);
        }

        fn restoreStagingAuthority(raw: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, input: @import("restore_staging.zig").AuthorityRequest) !@import("restore_staging.zig").AuthorityResponse {
            const self: *Group = @ptrCast(@alignCast(raw));
            if (input.rewrite_donor != null)
                return runRequest(restore_staging.AuthorityResponse, self, request, Group.rewriteDonorAuthority, .{ self, a, input }) catch |err| return readAvailabilityError(err);
            var session = CatalogMutation.init(self, request);
            return http.AdminSource.captureRestoreStagingAuthorityFenced(&session, a, request, input, restoreAuthorityScope, restoreAuthorityHead);
        }

        fn getRestoreStagingAuthority(raw: *anyopaque, a: std.mem.Allocator, input: restore_staging.AuthorityRequest, request: operation.RequestContext) !restore_staging.AuthorityResponse {
            return restoreStagingAuthority(raw, a, request, input);
        }

        fn deadlineRoutingSnapshot(raw: *anyopaque, deadline: ?u64) !api.CatalogRoutingSnapshot {
            return routingSnapshot(raw, .{ .deadline_ns = deadline });
        }

        fn nativeOwnerDataUri(raw: *anyopaque, a: std.mem.Allocator, node: u64, store: u64, request: operation.RequestContext) !?[]u8 {
            var view = try linearizableAdminSnapshot(raw, request);
            defer freeAdminSnapshot(raw, &view);
            return api.nativeOwnerDataUri(a, view.stores, node, store);
        }

        fn optionalAdminSnapshot(raw: *anyopaque, request: operation.RequestContext) !?api.AdminSnapshot {
            return try linearizableAdminSnapshot(raw, request);
        }

        fn linearizableHead(raw: *anyopaque, request: operation.RequestContext) !api.MetadataHead {
            const self: *Group = @ptrCast(@alignCast(raw));
            try read(self, request);
            return head(raw);
        }

        fn status(raw: *anyopaque) !api.MetadataStatus {
            const self: *Group = @ptrCast(@alignCast(raw));
            const cfg = self.peer.log.config;
            try self.peer.mutex.lock(self.peer.io);
            defer self.peer.mutex.unlock(self.peer.io);
            const index = try self.appliedIndex(cfg.group);
            try self.store.requireMetadataIncarnation(cfg.group, cfg.incarnation);
            return (try activatedSnapshotSource(self, index)).snapshot_status;
        }

        fn runtimeTopology(raw: *anyopaque) !api.MetadataRuntimeTopology {
            const self: *Group = @ptrCast(@alignCast(raw));
            const cfg = self.peer.log.config;
            return .{ .metadata_group_id = cfg.group, .metadata_incarnation = cfg.incarnation, .catalog_endpoint = .command };
        }
        fn snapshotSource(self: *Group, index: u64) AdminSnapshotSource {
            const cfg = self.peer.log.config;
            return .{
                .store = self.store,
                .io = self.peer.io,
                .snapshot_status = .{
                    .metadata_group_id = cfg.group,
                    .metadata_incarnation = cfg.incarnation,
                    .metadata_epoch = index,
                    .table_topology_protocol_version = Catalog.table_topology_version,
                    .runtime_status_protocol_ready_version = runtime_status_protocol.current_record_version,
                    .runtime_status_graph_relation_drops_supported = true,
                    .managed_iceberg_sources = self.managed_iceberg_sources,
                    .runtime_status_index_capacity_supported = true,
                    .metrics = .{},
                },
            };
        }

        fn activatedSnapshotSource(self: *Group, index: u64) !AdminSnapshotSource {
            var source = snapshotSource(self, index);
            // Do not trigger repeated registration probes before enrollment.
            if (try self.store.topologyActivation(self.peer.log.config.group)) |active|
                source.snapshot_status.store_registration_protocol_version = self.storeRegistrationVersion(active);
            return source;
        }

        const AdminCapture = struct {
            const View = union(enum) {
                full,
                control,
                compact: compact_snapshot.View,
                definition: []const u8,
            };

            group: *Group,
            budget: RoutingBudget,
            view: View,
            inputs: ?compact_snapshot.Inputs = null,
            result: ?api.AdminSnapshot = null,

            pub fn open(self: *@This(), index: u64) !void {
                const cfg = self.group.peer.log.config;
                try self.group.store.requireMetadataIncarnation(cfg.group, cfg.incarnation);
                // The outer request waiter polls cancellation. Under the
                // replica mutex enforce the deadline without calling worker
                // cancellation hooks that may acquire other storage locks.
                var capture_budget = self.budget;
                capture_budget.cancellation = .none;
                const source = try activatedSnapshotSource(self.group, index);
                const a = self.group.peer.alloc;
                if (self.view == .definition) {
                    try capture_budget.checkpoint();
                    const table = (try source.store.tableByName(a, cfg.group, self.view.definition)) orelse return error.TableNotFound;
                    errdefer manager.freeTable(a, table);
                    const owned_tables = try a.alloc(manager.TableRecord, 1);
                    errdefer a.free(owned_tables);
                    owned_tables[0] = table;
                    try capture_budget.checkpoint();
                    self.result = .{
                        .status = source.snapshot_status,
                        .tables = owned_tables,
                        .extension_members = try source.listProjectedExtensionMembers(a),
                        .ranges = &.{},
                        .stores = &.{},
                        .placement_intents = &.{},
                        .split_transitions = &.{},
                        .merge_transitions = &.{},
                    };
                    return;
                }
                if (self.view == .full or self.view == .control) {
                    self.result = if (self.view == .full)
                        try api.captureSnapshotProjection(a, source, capture_budget, .full)
                    else
                        try api.captureSnapshotProjection(a, source, capture_budget, .control);
                    return;
                }
                const view = self.view.compact;
                try capture_budget.checkpoint();
                self.result = compact_snapshot.init(view, try source.status());
                const intents = try source.listProjectedPlacementIntents(a);
                self.inputs = compact_snapshot.Inputs.capture(a, source.store, cfg.group, intents) catch |err| {
                    source.freeProjectedPlacementIntents(a, intents);
                    return err;
                };
                if (view == .planning) {
                    try capture_budget.checkpoint();
                    self.result.?.tables = try source.store.listPlanningTables(a, cfg.group);
                    try capture_budget.checkpoint();
                    self.result.?.ranges = try source.listProjectedRanges(a);
                }
            }
        };

        fn captureCatalog(self: *Group, capture: anytype) !Catalog.ReadCut {
            return self.captureReadCut(capture) catch |err| return readAvailabilityError(err);
        }

        fn linearizableAdminSnapshot(raw: *anyopaque, request: operation.RequestContext) !api.AdminSnapshot {
            const self: *Group = @ptrCast(@alignCast(raw));
            return adminSnapshotAtCut(self, request, null);
        }

        fn adminSnapshotWithBudget(raw: *anyopaque, clock: RoutingBudget) !api.AdminSnapshot {
            return linearizableAdminSnapshot(raw, .{
                .deadline_ns = clock.deadline_ns,
                .deadline_io = clock.io,
                .cancellation = clock.cancellation,
            });
        }

        fn adminSnapshotAtCut(self: *Group, request: operation.RequestContext, cut: ?*?Catalog.ReadCut) !api.AdminSnapshot {
            return captureSnapshot(self, request, cut, .full, null);
        }

        fn controlSnapshot(raw: *anyopaque) !api.AdminSnapshot {
            const self: *Group = @ptrCast(@alignCast(raw));
            return captureSnapshot(self, .{}, null, .control, null);
        }

        fn compactSnapshot(raw: *anyopaque, request: operation.RequestContext, view: compact_snapshot.View) !api.AdminSnapshot {
            const self: *Group = @ptrCast(@alignCast(raw));
            return captureSnapshot(self, request, null, .{ .compact = view }, null);
        }

        fn captureSnapshot(self: *Group, request: operation.RequestContext, cut: ?*?Catalog.ReadCut, view: AdminCapture.View, assignment: ?WorkToken) !api.AdminSnapshot {
            var capture: AdminCapture = .{ .group = self, .budget = try budget(request), .view = view };
            defer if (capture.inputs) |*inputs| inputs.deinit(self.peer.alloc);
            errdefer if (capture.result) |*owned| freeAdminSnapshot(self, owned);
            const observed = if (assignment) |scheduled|
                runRequest(Catalog.ReadCut, self, request, Group.captureWorkCut, .{ self, scheduled, &capture }) catch |err| return readAvailabilityError(err)
            else
                try runRequest(Catalog.ReadCut, self, request, captureCatalog, .{ self, &capture });
            const result = &capture.result.?;
            if (view == .definition) {
                // The point read has no deferred projections. Check the
                // original cancellation hook now that the mutex is free.
                try capture.budget.checkpoint();
            } else if (capture.inputs) |*inputs| {
                try capture.budget.checkpoint();
                try inputs.finish(self.peer.alloc, result);
                try capture.budget.checkpoint();
            } else {
                if (view == .full) self.embedding_activity_cache.overlay(self.peer.alloc, result.stores, platform_time.monotonicNs());
                try api.finishSnapshot(self.peer.alloc, result, capture.budget);
            }
            if (cut) |out| out.* = observed;
            return result.*;
        }

        fn sqlRelationBoot(raw: *anyopaque, a: std.mem.Allocator, query: @import("sql/relation_lifecycle/boots.zig").Query, deadline_ns: ?u64) !@import("sql/relation_lifecycle/boots.zig").Observation {
            const group: *Group = @ptrCast(@alignCast(raw));
            return @import("../api/table_catalog.zig").readSqlRelationBoot(catalogStatusSource(group).forHostedSessions(false), a, query, deadline_ns);
        }

        fn adminSnapshot(raw: *anyopaque) !api.AdminSnapshot {
            return linearizableAdminSnapshot(raw, .{});
        }

        fn freeAdminSnapshot(raw: *anyopaque, owned: *api.AdminSnapshot) void {
            const self: *Group = @ptrCast(@alignCast(raw));
            api.freeSnapshot(self.peer.alloc, snapshotSource(self, 0), owned);
        }
    };
}

pub fn readAvailabilityError(err: anyerror) anyerror {
    return switch (err) {
        error.QuorumUnavailable,
        error.ReadSlotUnavailable,
        error.PayloadUnavailable,
        error.ProposalBudgetExhausted,
        error.ReadApplyBudgetExhausted,
        error.ConfigurationSealed,
        error.CatalogGenerationChanged,
        error.CatalogPublicationProofPending,
        error.RecoveryRequired,
        error.ApplicationRecoveryRequired,
        error.NoSpaceLeft,
        error.DiskQuota,
        => error.MetadataSnapshotUnavailable,
        error.ReadCapabilityUnavailable => error.TableTopologyProtocolUpgradeRequired,
        else => err,
    };
}

pub fn nodeRegistrationBackend(group: anytype) node_operations.RegistrationBackend {
    return .{ .ptr = group, .call = AdapterFor(@TypeOf(group.*)).registerNode };
}

pub fn adminSource(group: anytype) http.AdminSource {
    const Adapter = AdapterFor(@TypeOf(group.*));
    const Dispatch = struct {
        const methods = http.AdminSource.withCatalogSession(Adapter.CatalogMutation, .{
            .head = Adapter.head,
            .linearizable_head = Adapter.linearizableHead,
            .status = Adapter.status,
            .runtime_topology = Adapter.runtimeTopology,
            .report_store_status = Adapter.reportStoreStatus,
            .request_node_shutdown = Adapter.requestNodeShutdown,
            .cancel_node_shutdown = Adapter.cancelNodeShutdown,
            .finalize_node_shutdown = Adapter.finalizeNodeShutdown,
            .report_store_update = Adapter.reportStoreUpdate,
            .trigger_reallocate = Adapter.triggerReallocate,
            .upsert_schema_progress_batch = Adapter.upsertSchemaProgressBatch,
            .upsert_schema_progress = Adapter.upsertSchemaProgress,
            .report_store_baseline = Adapter.reportStoreBaseline,
            .catalog_identity = Adapter.catalogIdentity,
            .provisioning_snapshot = Adapter.provisioningSnapshot,
            .statement_preparation = Adapter.statementPreparation,
            .statement_barrier = Adapter.statementBarrier,
            .statement_source = Adapter.statementSource,
            .statement_parent = Adapter.statementParent,
            .statement_split_delivery = Adapter.statementSplitDelivery,
            .restore_staging_authority = Adapter.restoreStagingAuthority,
            .admin_snapshot = Adapter.adminSnapshot,
            .compact_snapshot = Adapter.compactSnapshot,
            .control_snapshot = Adapter.controlSnapshot,
            .linearizable_snapshot = Adapter.linearizableAdminSnapshot,
            .ensure_store_root_readiness = Adapter.storeDecoderReadiness(topology_protocol.privacy_version),
            .ensure_store_root_signing_readiness = Adapter.storeDecoderReadiness(topology_protocol.store_root_signing_decoder_version),
            .ensure_schema_reader_readiness = Adapter.storeDecoderReadiness(topology_protocol.clock_defaults_reader_version),
            .ensure_graph_publication_journal_readiness = Adapter.decoderReadiness(topology_protocol.graph_publication_journal_version, api.GraphPublicationJournalReadiness),
            .free_admin_snapshot = Adapter.freeAdminSnapshot,
            .table_routing_snapshot = Adapter.observedTableSnapshot,
            .privacy_policy_binding = Adapter.privacyPolicyBinding,
            .routing_snapshot = Adapter.observedRoutingSnapshot,
            .linearizable_routing_snapshot = Adapter.routingSnapshot,
            .linearizable_table_routing_snapshot = Adapter.tableSnapshot,
            .linearizable_table_projection = Adapter.tableProjection,
            .linearizable_routing_token = Adapter.token,
            .wait_for_routing_change = Adapter.waitForRoutingChange,
            .validate_group_retirement = Adapter.validateGroupRetirement,
            .free_routing_snapshot = Adapter.freeSnapshot,
            .owner_readiness = Adapter.ownerReadiness,
            .decision_admission = Adapter.decisionAdmission,
            .validate_publication = Adapter.validatePublication,
            .validate_table_publication = Adapter.validateTablePublication,
            .request_split = Adapter.requestSplit,
            .request_merge = Adapter.requestMerge,
            .reseed_replication_source_exact_cutover = Adapter.reseedReplicationSource,
        });
    };
    return .{
        .ptr = group,
        .vtable = &Dispatch.methods,
        .quorum_ranked_sql = group.ranked_sql != null,
        .reconciles_drains = group.allow_reallocation,
        .source_scopes = .{ .ptr = group, .read_fn = Adapter.readSourceScope },
        .changefeeds = .{
            .ptr = group,
            .read_fn = Adapter.readChangefeed,
            .mutate_fn = Adapter.mutateChangefeed,
            .authority_fn = Adapter.changefeedAuthority,
        },
    };
}

pub fn maintenanceHost(group: anytype, stop: ?*std.atomic.Value(bool)) maintenance.Host(AdapterFor(@TypeOf(group.*)).CatalogMutation) {
    const Recovery = struct {
        fn catalog(raw: *anyopaque) @TypeOf(group) {
            return @ptrCast(@alignCast(raw));
        }

        fn relations(raw: *anyopaque, prefer_gc: *bool, request: operation.RequestContext) !@import("relation_reconciliation_worker.zig").Progress {
            return catalog(raw).reconcileRelations(prefer_gc, @import("antfly_platform").time.monotonicNs(), request);
        }

        fn placement(raw: *anyopaque, cursor: ?u64, request: operation.RequestContext) !@import("quepaxa_initial_placement.zig").Progress {
            const mounted = catalog(raw);
            return mounted.reconcileInitialPlacementStep(cursor, mounted.initial_placement_backend, request);
        }

        fn prepareSource(raw: *anyopaque, owner: WorkToken, after: *u96, request: operation.RequestContext) !void {
            const transport = catalog(raw).replica_transport orelse return error.MetadataSnapshotUnavailable;
            try reconcilePreparedReplicationSource(catalog(raw), owner, .{
                .secret = transport.secret orelse return error.MissingInternalServiceAuth,
                .issuer = transport.issuer orelse return error.MissingInternalServiceAuth,
            }, after, request);
        }

        fn activateDecoders(raw: *anyopaque, owner: WorkToken, request: operation.RequestContext) !void {
            try activateSchemaPublicationDecoders(catalog(raw), owner, request);
        }

        fn resolverPage(raw: *anyopaque, owner: WorkToken, request: operation.RequestContext) !bool {
            return catalog(raw).reconcileResolverNamespacesWithContext(owner, request);
        }

        fn finalizeMigration(raw: *anyopaque, owner: WorkToken, request: operation.RequestContext) !void {
            try catalog(raw).finalizeOneSchemaMigrationWithContext(owner, request);
        }
    };
    return .{
        .ptr = group,
        .io = group.peer.io,
        .stop = stop,
        .transport = if (group.replica_transport) |replica|
            @import("catalog_capabilities.zig").peerMaintenanceReady(replica.secret, replica.issuer)
        else
            false,
        .prefix = .{
            .relations = Recovery.relations,
            .placement = Recovery.placement,
            .prepare_source = Recovery.prepareSource,
            .activate_decoders = Recovery.activateDecoders,
            .resolver_page = Recovery.resolverPage,
            .finalize_migration = Recovery.finalizeMigration,
        },
    };
}

fn catalogWorkerSource(group: anytype, owner: WorkToken, request: operation.RequestContext) AdapterFor(@TypeOf(group.*)).CatalogWorkerSource {
    const Adapter = AdapterFor(@TypeOf(group.*));
    var session = Adapter.CatalogMutation.init(group, request);
    session.catalog_worker = owner;
    return .{ .session = session };
}

const source_schedule = @import("replication_source_schedule.zig");

pub fn prepareNativeSourceCheckpointTransfer(
    group: anytype,
    owner: WorkToken,
    a: std.mem.Allocator,
    merge: @import("transition_state.zig").MergeTransitionRecord,
    secret: ?[]const u8,
    issuer: ?[]const u8,
    action: @import("native_source_stream.zig").MergeCheckpointAction,
    request: operation.RequestContext,
) !bool {
    if (action == .transfer and (try group.store.sourceCheckpointActorsFiltered(owner.group, merge.donor_group_id, null, true)).len == 0)
        return true;
    const Mutation = AdapterFor(@TypeOf(group.*)).CatalogMutation;
    var session = Mutation.init(group, request);
    session.catalog_worker = owner;
    const catalog = catalogSource(group);
    var router = @import("../api/table_router.zig").CatalogBackedGroupRouter.init(catalog, 0);
    var delivery: @import("../api/hosted_completion.zig").Hosted = .{
        .catalog = catalog,
        .router = router.router(),
        .executor = group.peer.transport,
        .secret = secret,
        .issuer = issuer,
        .provision_policy = true,
        .policy_guard = .{ .ptr = &session, .check_fn = struct {
            fn check(raw: *anyopaque, context: operation.RequestContext) anyerror!void {
                const current: *Mutation = @ptrCast(@alignCast(raw));
                try current.ensureLinearizableReadWithContext(context);
            }
        }.check },
    };
    return @import("native_source_stream.zig").prepareOnlineMergeSourceCheckpoints(&session, a, merge, catalog, &delivery, action, request);
}

pub fn runReplicationSourceRound(
    group: anytype,
    hosted: *@import("../api/hosted_completion.zig").Hosted,
    runner: @import("replication_backfill.zig").SnapshotBackfillRunner,
    retained: ?@import("../api/source_payload_retention.zig").Store,
    lake_resolver: ?@import("quepaxa_replication_source_worker.zig").LakeResolver,
    phase: source_schedule.Phase,
    cursor: *@import("replication_backfill.zig").SourceRoundCursor,
    request: operation.RequestContext,
) !void {
    const owner = request.metadata_work orelse return error.NotLeader;
    const Adapter = AdapterFor(@TypeOf(group.*));
    var session = Adapter.CatalogMutation.init(group, request);
    session.catalog_worker = owner;
    var guarded_hosted = hosted.*;
    var worker: Adapter.ReplicationSourceWorker = .{
        .session = &session,
        .metadata_group_id = owner.group,
        .alloc = runner.alloc,
        .authorizer = runner.destination_authorizer,
        .hosted = &guarded_hosted,
        .retained = retained,
        .lake_resolver = lake_resolver,
        .request = request,
    };
    guarded_hosted.provision_policy = true;
    guarded_hosted.policy_guard = worker.policyGuard();
    var lake_owner = worker.lakeOwner();
    var guarded_runner = runner;
    guarded_runner.external_destination = if (lake_resolver != null) lake_owner.port() else null;
    guarded_runner.work_permit = worker.permit();
    guarded_runner.native_bootstrap_admission = Adapter.ReplicationSourceWorker.native_bootstrap_admission;
    return source_schedule.runPhase(&worker, guarded_runner, phase, cursor, request);
}

/// Finish installing the actor for a snapshot whose last page and cleanup
/// have already been published. The scan is a wakeup hint. Both the current
/// source state and destination root are qualified before any publication.
pub fn reconcilePreparedReplicationSource(
    group: anytype,
    owner: WorkToken,
    credentials: @import("../api/internal_service_auth.zig").Config,
    after: *u96,
    request: operation.RequestContext,
) !void {
    const control = @import("source_control.zig");
    const native = @import("native_source_delivery.zig");
    const a = group.peer.alloc;
    const statuses = try group.store.listReplicationSourceStatuses(a, owner.group);
    defer group.store.freeReplicationSourceStatuses(a, statuses);
    var candidate: ?manager.ReplicationSourceStatusRecord = null;
    var selected: u96 = std.math.maxInt(u96);
    for (statuses) |status| {
        const ordinal = (@as(u96, status.table_id) << 32) | status.source_ordinal;
        if (ordinal <= after.* or (candidate != null and ordinal >= selected) or status.pending_snapshot_page != null or
            status.snapshot_cleanup_job.len != 0 or !std.mem.eql(u8, status.phase, control.native_bootstrap_prepared_phase)) continue;
        candidate = status;
        selected = ordinal;
    }
    const status = candidate orelse {
        after.* = 0;
        return;
    };
    after.* = selected;

    var worker = catalogWorkerSource(group, owner, request);
    const session = &worker.session;
    try session.ensureLinearizableReadWithContext(request);
    const current = (try group.store.getTable(a, owner.group, status.table_id)) orelse return error.ReplicationSourceConfigChanged;
    defer manager.freeTable(a, current);
    try native.requireBootstrapStatus(a, group.store, owner.group, current, status);

    const catalog = catalogSource(group);
    var router = @import("../api/table_router.zig").CatalogBackedGroupRouter.init(catalog, 0);
    var hosted: @import("../api/hosted_completion.zig").Hosted = .{
        .catalog = catalog,
        .router = router.router(),
        .executor = group.peer.transport,
        .secret = credentials.secret,
        .issuer = credentials.issuer,
    };
    const write = (try native.prepareActorWrite(session, a, current, status, null, &hosted, request)) orelse prepared: {
        const definition = try control.definitionDigest(a, current.replication_sources_json, status.source_ordinal);
        const id = control.nativeBootstrapSourceId(current.table_id, status.source_ordinal, definition);
        const bytes = try control.readOnService(session, a, current.table_id, id, request);
        defer a.free(bytes);
        var actor = try control.parse(a, bytes);
        defer actor.deinit();
        break :prepared (try native.bootstrapCertification(current, status, actor.value)) orelse return;
    };
    const guard = struct {
        table: manager.TableRecord,
        status: manager.ReplicationSourceStatusRecord,

        pub fn check(self: @This(), alloc: std.mem.Allocator, store: anytype, group_id: u64) !void {
            try native.requireBootstrapStatus(alloc, store, group_id, self.table, self.status);
        }
    }{ .table = current, .status = status };
    try control.mutateOnServiceGuarded(session, a, write, request, guard);
}

/// Establish the FK decoder floor while the whole catalog membership can
/// attest it. A later first FK ALTER can use that durable activation with
/// only a serving quorum.
pub fn activateFencedFkGeneration(group: anytype, owner: WorkToken, request: operation.RequestContext) !void {
    try activateMaintenanceDecoder(group, owner, request, topology_protocol.fenced_fk_generation_version);
}

pub fn activateNativeSchemaMigration(group: anytype, owner: WorkToken, request: operation.RequestContext) !void {
    try activateMaintenanceDecoder(group, owner, request, topology_protocol.native_schema_migration_version);
}

pub fn activateSchemaPublicationDecoders(group: anytype, owner: WorkToken, request: operation.RequestContext) !void {
    try activateFencedFkGeneration(group, owner, request);
    try activateNativeSchemaMigration(group, owner, request);
    try activateMaintenanceDecoder(group, owner, request, topology_protocol.native_fk_loss_version);
}

pub fn activateMaintenanceDecoder(group: anytype, owner: WorkToken, request: operation.RequestContext, version: u16) !void {
    const group_id = group.peer.log.config.group;
    const activation = try group.store.topologyActivation(group_id);
    if (activation) |current| if (current.satisfies(group.topologyActivation(version))) return;
    var source = catalogWorkerSource(group, owner, request);
    try source.session.ensureSubmissionDecoder(request, version);
}

fn makeIndexWorker(group: anytype, owner: WorkToken, credentials: @import("../api/internal_service_auth.zig").Config, request: operation.RequestContext) AdapterFor(@TypeOf(group.*)).IndexWorker {
    var client = @import("../api/http_client.zig").ApiHttpClient.init(group.peer.alloc, group.peer.transport);
    _ = client.withInternalServiceAuth(credentials.secret, credentials.issuer);
    return .{ .source = catalogWorkerSource(group, owner, request), .client = client };
}

pub fn reconcilePublication(
    group: anytype,
    owner: WorkToken,
    scheduler: *@import("catalog_publication.zig").Scheduler,
    credentials: @import("../api/internal_service_auth.zig").Config,
    resources: ?*@import("antfly_local_sources").storage_resource_manager.ResourceManager,
    cancellation: operation.CancellationToken,
) !bool {
    const deadline = platform_time.monotonicNs() +| std.time.ns_per_s;
    var worker = makeIndexWorker(group, owner, credentials, .{ .deadline_ns = deadline, .cancellation = cancellation, .index_publication_authority = true });
    var schema_host = catalogWorkerSource(group, owner, .{ .deadline_ns = deadline, .cancellation = cancellation, .schema_validation_authority = true });
    return scheduler.step(group.peer.io, group.peer.alloc, owner.group, resources, &schema_host, &worker, &worker);
}

pub fn syncExtensionPackageStore(group: anytype, io: std.Io, root_path: []const u8) !usize {
    const Publisher = AdapterFor(@TypeOf(group.*)).ExtensionPublisher;
    return service.syncExtensionPackageStoreWith(Publisher{ .group = group }, group.peer.alloc, io, root_path);
}

pub fn pgPublicationPort(group: anytype) pg_publication.Port {
    const Adapter = AdapterFor(@TypeOf(group.*));
    return .{ .ptr = group, .read = Adapter.readPgPublication, .mutate = Adapter.mutatePgPublication };
}

pub fn changefeedScan(group: anytype) changefeed_metadata.ScanPort {
    return .{ .ptr = group, .scan_fn = AdapterFor(@TypeOf(group.*)).scanChangefeeds };
}

/// Execute a catalog operation within the caller's deadline and join its task
/// before returning borrowed arguments to the caller.
pub fn runCatalogRequest(comptime T: type, group: anytype, request: operation.RequestContext, comptime call: anytype, args: anytype) !T {
    return AdapterFor(@TypeOf(group.*)).runRequest(T, group, request, call, args);
}

/// Only the ownership read crosses this deadline. Repair of a missing read
/// slot can interrupt a session, restore or catalog worker before submission.
/// Preserve the proposal path's separate proof of any subsequent submission.
pub fn readWorkOwner(group: anytype, request: operation.RequestContext) !WorkToken {
    return AdapterFor(@TypeOf(group.*)).observe(group, request, .owner, {});
}

/// Planning can finish outside the peer lock. Both the routing inputs and
/// assignment were observed at the returned cut. Publication rechecks it.
pub fn captureWorkSnapshot(group: anytype, assignment: WorkToken, request: operation.RequestContext, cut: ?*?Catalog.ReadCut) !api.AdminSnapshot {
    return AdapterFor(@TypeOf(group.*)).captureSnapshot(group, request, cut, .full, assignment);
}

pub fn catalogSource(group: anytype) @import("../api/table_catalog.zig").CatalogSource {
    const Adapter = AdapterFor(@TypeOf(group.*));
    return .{ .ptr = group, .vtable = &.{
        .admin_snapshot = Adapter.adminSnapshot,
        .admin_snapshot_with_budget = Adapter.adminSnapshotWithBudget,
        .free_admin_snapshot = Adapter.freeAdminSnapshot,
        .catalog_identity = Adapter.catalogIdentity,
        .sql_relation_boot = Adapter.sqlRelationBoot,
        .routing_snapshot = Adapter.observedRoutingSnapshot,
        .linearizable_routing_snapshot = Adapter.deadlineRoutingSnapshot,
        .table_routing_snapshot = Adapter.observedTableSnapshot,
        .linearizable_table_routing_snapshot = Adapter.observedTableSnapshot,
        .free_routing_snapshot = Adapter.freeSnapshot,
        .requires_linearizable_publication_fence = true,
        .validate_publication = Adapter.validatePublication,
        .validate_table_publication = Adapter.validateTablePublication,
    } };
}

pub fn ensureRestoreAdmissionReady(group: anytype) !void {
    const Adapter = AdapterFor(@TypeOf(group.*));
    var session = Adapter.CatalogMutation.init(group, .{});
    session.restore_control = true;
    try session.ensureCatalogDecoderActivation(.{}, Catalog.restore_topology_version);
    try group.ensureRestorePlacementReady();
}

pub fn catalogStatusSource(group: anytype) @import("../api/status_source.zig").StatusSource {
    const Adapter = AdapterFor(@TypeOf(group.*));
    return @import("../api/status_source.zig").StatusSource.fromCatalogSession(
        Adapter.CatalogMutation,
        group,
        catalogSource(group),
        .{
            .ptr = group,
            .read_fn = Adapter.readChangefeed,
            .mutate_fn = Adapter.mutateChangefeed,
            .authority_fn = Adapter.changefeedAuthority,
        },
        pgPublicationPort(group),
    );
}
