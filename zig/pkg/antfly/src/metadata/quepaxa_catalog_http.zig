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
const ProofPolicy = @import("hybrid_proof.zig").Policy;
const GroupFloor = @import("hybrid_proof.zig").GroupFloor;
const platform_time = @import("antfly_platform").time;
const api = @import("api.zig");
const compact_snapshot = @import("compact_snapshot.zig");
const AdminSnapshotSource = @import("admin_snapshot_source.zig");
const http = @import("http_server.zig");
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
const notification_maintenance = @import("../api/sql/notifications/maintenance.zig");
const abandoned_temporary = @import("../api/sql/recovery/abandoned_temporary.zig");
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

// SQL command ownership competes with maintenance on the same replicated
// prefix. Preserve the fast path, then spread a bounded number of retries
// across that work. Never restart a SQL statement or a connection handshake.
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
            session.cut = null;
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

pub const TestDriver = if (@import("builtin").is_test) struct {
    pub const enrollmentSweep = @import("managed_table_coordinator.zig").Sweep;
    pub const retry = retryUnapplied;
    pub const retryAtPrefix = retryAtCut;

    pub fn journaledAt(group: anytype, request: operation.RequestContext, cut: Catalog.ReadCut, command: storage.TransitionCommand) !Catalog.CommittedReceipt {
        var mutation = AdapterFor(@TypeOf(group.*)).CatalogMutation.init(group, request);
        mutation.cut = cut;
        return mutation.proposeJournaledCatalogWithReceipt(command, request.sql_completion_submission);
    }

    pub const retirement = @import("relational_retirement.zig");
    pub const sessionRecord = @import("transaction_session_record.zig");
    pub const sessionWire = transaction_sessions;
    pub const notifications = @import("../system_catalog/sql_notifications.zig");
    pub const notificationCursor = notification_maintenance.Cursor;
    pub const sqlLocks = @import("../system_catalog/lock_authority.zig");
    pub const workerSource = catalogWorkerSource;
    pub const indexPublication = @import("relational_index/publication.zig");
    pub const indexCoordinator = @import("relational_index/worker.zig").Coordinator;
    pub const indexWorker = makeIndexWorker;
    pub const indexAuth = @import("../api/internal_service_auth.zig").Config;
    pub const catalogCall = @import("../system_catalog/server_call.zig").Call;
    pub const catalogJournal = @import("../system_catalog/catalog_mutations.zig");
    pub const publicationInstallation = @import("../system_catalog/replication/installation.zig");
    pub const publicationJournal = @import("../system_catalog/replication/decision_journal.zig");
    pub const publicationWorker = @import("../api/logical_replication_capture_worker.zig");
    pub const logicalReplication = @import("../system_catalog/replication/logical_replication.zig");
    pub const resolverSchemaFingerprint = @import("resolver_authority.zig").schemaFingerprint;
    pub const abandonedNamespaceStep = abandoned_temporary.stepCatalog;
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

        fn read(self: *Group, request: operation.RequestContext) !void {
            return runRequest(void, self, request, quorum, .{ self, 0 });
        }

        fn rankedQuorum(self: *Group) !u64 {
            return self.ranked_sql.?.barrier(self) catch |err| return readAvailabilityError(err);
        }

        fn quorum(self: *Group, required: u64) !void {
            _ = self.readBarrierWithCapabilities(required) catch |err| return readAvailabilityError(err);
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
            _ = try self.captureReadCut(capture);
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
            const point = try self.store.captureCatalogCursor(cfg.group);
            if (!std.meta.eql(point.metadata_incarnation, cfg.incarnation)) return error.MetadataSnapshotUnavailable;
            return .{ .metadata_group_id = cfg.group, .metadata_incarnation = point.metadata_incarnation, .revision = point.revision };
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
            restore_worker: ?WorkToken = null,
            catalog_worker: ?WorkToken = null,
            pressure_guard: ?PressureGuard = null,

            const PressureGuard = struct {
                state: changefeed_control.State,
                observation: changefeed_pressure.Observation,
            };

            fn init(group: *Group, request: operation.RequestContext) @This() {
                return .{ .group = group, .request = request, .alloc = group.peer.alloc, .metadata_group_id = group.peer.log.config.group };
            }

            pub fn acquireCatalogWork(self: *@This(), request: operation.RequestContext) !WorkToken {
                try request.ensureActive();
                return self.group.localWork() orelse error.NotLeader;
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
                if (ready <= Catalog.table_topology_version) return;
                if (ready == ProofPolicy.native_initial_child.version() or ready == topology_protocol.lost_initial_child_version or ready == topology_protocol.remote_parent_loss_version or ready == topology_protocol.parent_boot_loss_version or ready == ProofPolicy.fk_generation.version()) {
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
                const read_cut = if (self.catalog_worker orelse self.restore_worker) |owner|
                    runRequest(Catalog.ReadCut, self.group, request, Group.readWorkCut, .{ self.group, owner })
                else
                    runRequest(Catalog.ReadCut, self.group, request, Group.readCut, .{self.group});
                const observed = read_cut catch |err| return readAvailabilityError(err);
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

            pub fn ensureCatalogDecoderActivation(self: *@This(), request: operation.RequestContext, required: u16) !void {
                try self.ensureCatalogMutationReadWithContext(request);
                _ = try self.ensureDecoderActivation(if (required == topology_protocol.sql_external_completion_version) Catalog.graph_topology_version else required);
            }

            pub fn requirePopulationDecoder(self: *@This(), request: operation.RequestContext, required: u16) !void {
                try self.validateTableTopologyProtocolReadinessWithContext(request, required);
                const cut = self.cut orelse return error.MetadataSnapshotUnavailable;
                const active = (try self.group.store.topologyActivation(cut.group)) orelse return error.TableTopologyProtocolUpgradeRequired;
                if (Catalog.catalogDecoderVersion(active.version) == null or !active.satisfies(self.group.topologyActivation(required)))
                    return error.TableTopologyProtocolUpgradeRequired;
            }

            fn ensureSubmissionDecoder(self: *@This(), request: operation.RequestContext, required: u16) !void {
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

            fn sequenceDecoderActive(self: *@This(), version: u16) !bool {
                const active = (try self.group.store.topologyActivation(self.metadata_group_id)) orelse return false;
                return Catalog.catalogDecoderVersion(active.version) != null and active.satisfies(self.group.topologyActivation(version));
            }

            pub fn sqlSequenceDecoderActive(self: *@This(), request: operation.RequestContext) !bool {
                try request.ensureActive();
                return self.sequenceDecoderActive(topology_protocol.sql_sequence_catalog_version);
            }

            pub fn ensureSqlSequenceDecoderReadyWithContext(self: *@This(), request: operation.RequestContext) !void {
                try request.ensureActive();
                const version = if (request.sql_command_fence == null) topology_protocol.sql_sequence_catalog_version else topology_protocol.sql_command_fence_version;
                // A durable activation proves decoder readiness for this
                // membership. Mutations still acquire a fresh applied cut
                // before previewing and proposing the user's command.
                if (try self.sequenceDecoderActive(version)) return request.ensureActive();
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
                    required_version != topology_protocol.fenced_initial_create_version and
                    required_version != topology_protocol.fenced_fk_generation_version and
                    required_version != topology_protocol.native_schema_migration_version and
                    required_version != topology_protocol.native_fk_loss_version and
                    required_version != topology_protocol.native_initial_fk_receipt_version and
                    required_version != topology_protocol.native_initial_fk_cancel_version and
                    required_version != topology_protocol.native_initial_fk_adoption_version and
                    required_version != topology_protocol.native_initial_fk_provision_recovery_version and
                    required_version != topology_protocol.native_initial_fk_forward_recovery_version and
                    required_version != topology_protocol.native_initial_fk_image_replacement_version and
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
                const floor = Catalog.activationFloor(required_version);
                const required = self.group.topologyActivation(if (current) |activation| @max(activation.version, floor) else floor);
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
                // Proof enrollment raises a membership-bound floor only for
                // commands in that proof family. It never widens DDL support.
                const proof_command = switch (command) {
                    .ack_initial_fk_retirement => required == ProofPolicy.initial_fk_retirement.version(),
                    .ack_relational_index_publication, .complete_relational_index_source, .accept_relational_index_delivery => required == ProofPolicy.index_publication.version(),
                    .apply_schema_validation => required == ProofPolicy.schema_validation.version() or required == topology_protocol.fenced_schema_validation_version,
                    .apply_fk_initial_create => required == GroupFloor.initial_child.version(),
                    .apply_fk_generation_publication => required == ProofPolicy.fk_generation.version(),
                    .apply_sql_prepared_transaction => required == ProofPolicy.logical_capture.version() or required == GroupFloor.replication_bootstrap.version() or required == GroupFloor.replication_receipts.version(),
                    .apply_system_catalog => required == ProofPolicy.logical_collection.version(),
                    else => false,
                };
                const supported = if (proof_command)
                    activation != null and activation.?.satisfies(self.group.topologyActivation(required))
                else if (private_relation)
                    activation != null and activation.?.satisfies(self.group.topologyActivation(Catalog.restore_topology_version))
                else if (publication)
                    // Capture, voting and terminal delivery share the publisher
                    // floor. Check the current membership again at submission.
                    activation != null and activation.?.satisfies(self.group.topologyActivation(topology_protocol.sql_publication_slot_version))
                else if (command == .apply_fk_initial_create and
                    (required == ProofPolicy.native_initial_child.version() or required == topology_protocol.lost_initial_child_version or required == topology_protocol.remote_parent_loss_version or required == topology_protocol.parent_boot_loss_version or required == ProofPolicy.fk_generation.version()))
                    activation != null and activation.?.satisfies(self.group.topologyActivation(@max(required, ProofPolicy.native_initial_child.version())))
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
                        (required == topology_protocol.fenced_initial_create_version or required == topology_protocol.native_initial_fk_receipt_version or required == topology_protocol.native_initial_fk_cancel_version or required == topology_protocol.native_initial_fk_adoption_version or required == topology_protocol.native_initial_fk_provision_recovery_version or required == topology_protocol.native_initial_fk_forward_recovery_version or required == topology_protocol.native_initial_fk_image_replacement_version or required == topology_protocol.store_root_replacement_version));
                const root_replacement = command == .apply_store_root_enrollment and required == topology_protocol.store_root_replacement_version;
                const source_payload = self.catalog_worker != null and command == .apply_source_control and isSourcePayloadDecoder(required) and
                    activation != null and activation.?.satisfies(self.group.topologyActivation(required));
                if ((!supported and !graph_receipt_admission and !graph_definition and !prepared_catalog and !partition_membership and !schema_prefix and !index_delivery and !index_receipt and !fenced_fk_publication and !root_replacement and !source_payload) or
                    (activation != null and Catalog.catalogDecoderVersion(activation.?.version) == null)) return error.TableTopologyProtocolUpgradeRequired;
                return cut;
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
                const cut = try self.admittedCut(command);
                const entropy: std.Random.IoSource = .{ .io = self.group.peer.io };
                const id = entropy.interface().int(u128) | 1;
                // runRequest joins the task even on timeout. Publish its
                // witness only after the join, preserving any earlier submit.
                var dispatched = false;
                defer if (dispatched) {
                    if (submitted) |observed| observed.* = true;
                };
                return runRequest(Catalog.CommittedReceipt, self.group, self.request, Group.proposeAfterObserved, .{ self.group, self.catalog_worker, cut, id, command, &dispatched }) catch |err| {
                    const mapped = observedProposalError(err, dispatched);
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
                const receipt = runRequest(Catalog.CommittedReceipt, self.group, self.request, Group.proposeJournaledAfterObserved, .{ self.group, cut, command, &dispatched }) catch |err| {
                    event = if (err == error.PrefixChanged) .prefix_changed else if (dispatched) .proposal_error else .admission_error;
                    return observedProposalError(err, dispatched);
                };
                event = .committed;
                return receipt;
            }

            fn observedProposalError(err: anyerror, dispatched: bool) anyerror {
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
                const operations = @import("../system_catalog/operations.zig");
                if (!request.index_publication_authority) return error.Forbidden;
                if ((try self.currentAuthority()) == null) return error.NotLeader;
                const held = self.source.session;
                var session = CatalogMutation.init(held.group, request);
                session.catalog_worker = held.catalog_worker;
                return switch (call) {
                    .relational_index_owner_ack_status,
                    .relational_index_publish_status,
                    .relational_index_cancel_status,
                    .relational_index_owner_decision,
                    .relational_index_source_accept_status,
                    => operations.callRelationalIndex(&session, a, request, call),
                    .relational_index_owner_ack,
                    .relational_index_publish_decide,
                    .relational_index_cancel,
                    .relational_index_source_accept,
                    .relational_index_source_complete,
                    => retryUnapplied(&session, request, Adapter.submitRelationalIndex, .{ a, request, call }),
                    else => error.UnsupportedOperation,
                };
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
                version == control.epoch_attempt_progress_protocol_version;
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
                const operations = @import("../system_catalog/operations.zig");
                return switch (call) {
                    .schema_validation_work => |query| operations.schemaValidationWork(&self.session, a, request, query),
                    .schema_validation_submit => |command| retryUnapplied(&self.session, request, Adapter.submitSchemaValidation, .{ a, request, command }),
                    .sql_lock_read, .sql_lock_mutate => blk: {
                        var owned = request;
                        owned.metadata_work = self.session.catalog_worker orelse return error.NotLeader;
                        break :blk operations.callSqlLockAuthority(&self.session, a, owned, call);
                    },
                    .sql_relation_boot_read => operations.callSqlRelationLifecycle(&self.session, a, request, call),
                    .scope_retirement_prepare, .scope_retirement_work, .scope_retirement_manifest, .scope_retirement_observation => operations.callScopeRetirement(&self.session, a, request, call),
                    .scope_retirement_submit => |submission| retryUnapplied(&self.session, request, Adapter.submitScopeRetirement, .{ a, request, submission }),
                    .table_retirement_receipt, .table_retirement_owner_work => operations.callTableRetirement(&self.session, a, request, call),
                    .table_retirement_submit => |submission| retryUnapplied(&self.session, request, Adapter.submitTableRetirement, .{ a, request, submission }),
                    else => error.UnsupportedOperation,
                };
            }

            fn dispatch(raw: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, input: @import("../system_catalog/server_call.zig").Call) anyerror![]u8 {
                const self: *@This() = @ptrCast(@alignCast(raw));
                return self.systemCatalog(a, request, input);
            }
        };

        const StoreReportMutation = struct {
            mutation: CatalogMutation,
            alloc: std.mem.Allocator,
            metadata_group_id: u64,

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

            // Every proposal compares the complete catalog prefix used to
            // prepare it, including changes committed by another proposer.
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
            return service.applyStoreReportBaseline(&session, a, request, bytes);
        }

        fn reportStoreUpdate(raw: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, bytes: []const u8) !report_update.Cursor {
            var session = StoreReportMutation.init(@ptrCast(@alignCast(raw)), a, request);
            return service.applyStoreReportUpdate(&session, a, request, bytes);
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

        fn supportsOrdinaryCatalogMutation(mutation: @import("antfly_local_sources").system_catalog_domain.Mutation) bool {
            return switch (mutation.kind) {
                .table => switch (mutation.action) {
                    .create, .rename, .drop, .set_tablespace => true,
                    else => false,
                },
                .database => switch (mutation.action) {
                    // HTTP DELETE uses the ordinary restricted drop. The
                    // shared catalog admission checks contents and live owners.
                    .create, .rename, .comment, .drop, .set_tablespace => true,
                    else => false,
                },
                .namespace => switch (mutation.action) {
                    .create, .rename, .comment, .drop, .set_tablespace => true,
                    else => false,
                },
                .tablespace => switch (mutation.action) {
                    .create, .rename, .drop => true,
                    else => false,
                },
                .graph => switch (mutation.action) {
                    .create, .rename, .set_definition, .drop => true,
                    else => false,
                },
                .query_source => switch (mutation.action) {
                    .create, .rename, .drop => true,
                    else => false,
                },
                else => false,
            };
        }

        fn mutateOrdinaryCatalog(session: *CatalogMutation, a: std.mem.Allocator, request: operation.RequestContext, mutation: @import("antfly_local_sources").system_catalog_domain.Request) ![]u8 {
            if (mutation.mutation.kind == .graph)
                try session.ensureSubmissionDecoder(request, topology_protocol.graph_definition_version);
            return @import("../system_catalog/operations.zig").mutate(session, a, request, mutation);
        }

        fn mutateView(session: *CatalogMutation, a: std.mem.Allocator, context: operation.RequestContext, request: @import("../system_catalog/views.zig").Request) ![]u8 {
            if (!context.setting_admin) return error.Forbidden;
            try request.mutation.validate();
            const view = request.mutation.operation;
            if (view == .publish and view.publish.definition.requiredFormat() >= 3)
                try session.ensureSubmissionDecoder(context, topology_protocol.sql_document_view_indexes_version);
            return @import("../system_catalog/operations.zig").mutateSqlView(session, a, context, request);
        }

        fn supportsPreparedCatalogMutation(
            mutation: @import("antfly_local_sources").system_catalog_domain.Mutation,
            view: ?@import("../system_catalog/views.zig").Mutation,
            relation_action: ?@import("antfly_local_sources").system_catalog_domain.Action,
        ) bool {
            if (relation_action) |action| return view == null and mutation.kind == .table and mutation.action == action;
            // SQL DROP DATABASE must use coordinated scope retirement,
            // including its durable admission and owner-drain receipts.
            if (mutation.kind == .database and mutation.action == .drop) return false;
            if (mutation.kind == .graph) return false;
            if (mutation.kind == .query_source) return view == null and supportsOrdinaryCatalogMutation(mutation);
            if (mutation.kind == .subscription) return view == null and switch (mutation.action) {
                .create, .alter, .drop => true,
                else => false,
            };
            if (mutation.kind == .collation) return view == null and switch (mutation.action) {
                .create, .rename, .drop => true,
                else => false,
            };
            if (mutation.kind != .view) return supportsOrdinaryCatalogMutation(mutation);
            return view != null;
        }

        fn submitPreparedSqlCatalog(session: *CatalogMutation, a: std.mem.Allocator, request: operation.RequestContext, command: storage.raft_apply_store.SystemCatalogCommand) ![]u8 {
            if (!request.setting_admin) return error.Forbidden;
            if (command.sql_view) |view| {
                if (view.operation == .publish and view.operation.publish.definition.requiredFormat() >= 3)
                    try session.ensureSubmissionDecoder(request, topology_protocol.sql_document_view_indexes_version);
            }
            return @import("../system_catalog/operations.zig").mutateSqlCatalog(session, a, request, command);
        }

        fn submitRelationalIndex(session: *CatalogMutation, a: std.mem.Allocator, request: operation.RequestContext, input: @import("../system_catalog/server_call.zig").Call) ![]u8 {
            if (!request.index_publication_authority) return error.Forbidden;
            if ((input == .relational_index_prepare or input == .relational_index_begin) and !request.setting_admin) return error.Forbidden;
            const required = switch (input) {
                .relational_index_source_accept => |value| value.decoderVersion(),
                .relational_index_source_complete => |value| value.decoderVersion(),
                .relational_index_publish_decide => topology_protocol.index_publication_decision_version,
                .relational_index_owner_ack => |ack| if (ack.signed.mldsa87 != null or ack.owner_mldsa87 != null) ProofPolicy.index_publication.version() else if (ack.signed.quepaxa != null) topology_protocol.quepaxa_index_receipt_version else topology_protocol.index_publication_head_version,
                .relational_index_prepare => |prepare| tbl: {
                    try session.ensureLinearizableReadWithContext(request);
                    break :tbl try session.group.store.relationalIndexPlacementDecoder(session.metadata_group_id, prepare.guard.owner.table_id);
                },
                .relational_index_begin => |begin| tbl: {
                    try session.ensureLinearizableReadWithContext(request);
                    break :tbl try session.group.store.relationalIndexPlacementDecoder(session.metadata_group_id, begin.begin.plan.before.table_id);
                },
                .relational_index_cancel => topology_protocol.index_publication_head_version,
                else => unreachable,
            };
            try session.ensureSubmissionDecoder(request, required);
            return @import("../system_catalog/operations.zig").callRelationalIndex(session, a, request, input);
        }

        fn submitTableRetirement(session: *CatalogMutation, a: std.mem.Allocator, request: operation.RequestContext, command: []const u8) ![]u8 {
            const operations = @import("../system_catalog/operations.zig");
            if (!request.setting_admin or !request.schema_validation_authority) return error.Forbidden;
            const required = try service.transitionRequiredCoordinatedDecoderVersion(a, .{ .apply_table_retirement = command });
            // A document source also needs the scope-retirement decoder
            // when the manifest has no explicit mode marker.
            try session.ensureSubmissionDecoder(request, @max(required, topology_protocol.sql_scope_retirement_version));
            return operations.submitTableRetirement(session, a, request, command);
        }

        fn submitScopeRetirement(session: *CatalogMutation, a: std.mem.Allocator, request: operation.RequestContext, command: @import("retirement/scope/wire.zig").Request) ![]u8 {
            if (!request.setting_admin or !request.schema_validation_authority) return error.Forbidden;
            try command.validate(a);
            const bytes = try command.encodeAlloc(a);
            defer a.free(bytes);
            const required = try service.transitionRequiredCoordinatedDecoderVersion(a, .{ .apply_scope_retirement = bytes });
            try session.ensureSubmissionDecoder(request, required);
            return @import("../system_catalog/operations.zig").submitScopeRetirementEncoded(session, a, request, bytes);
        }

        fn submitSchemaValidation(session: *CatalogMutation, a: std.mem.Allocator, request: operation.RequestContext, command: []const u8) ![]u8 {
            const ledger = @import("schema_validation/ledger.zig");
            if (!request.schema_validation_authority or (ledger.requiresAdmissionAuthority(command) and !request.setting_admin)) return error.Forbidden;
            if (command.len == 0 or command.len > ledger.max_command_bytes) return error.InvalidGenerationPublication;
            if (session.catalog_worker == null and try ledger.requiresCoordinatorAuthority(a, command)) return error.Forbidden;
            const required = try service.transitionRequiredCoordinatedDecoderVersion(a, .{ .apply_schema_validation = command });
            try session.ensureSubmissionDecoder(request, required);
            return @import("../system_catalog/operations.zig").submitSchemaValidation(session, a, request, command);
        }

        fn callSqlLockAuthority(session: *CatalogMutation, a: std.mem.Allocator, request: operation.RequestContext, input: @import("../system_catalog/server_call.zig").Call) ![]u8 {
            if (!request.setting_admin) return error.Forbidden;
            const required = switch (input) {
                .sql_lock_read => |query| blk: {
                    try query.validate();
                    if (query.standalone) return error.InvalidCatalogMutation;
                    break :blk query.requiredDecoderVersion();
                },
                .sql_lock_mutate => |command| blk: {
                    try command.validate();
                    if (command.standalone) return error.InvalidCatalogMutation;
                    break :blk command.requiredDecoderVersion();
                },
                .sql_lock_outcome => unreachable,
                else => unreachable,
            };
            try session.ensureSubmissionDecoder(request, required);
            return @import("../system_catalog/operations.zig").callSqlLockAuthority(session, a, request, input);
        }

        fn callSqlPublicationCompletion(session: *CatalogMutation, a: std.mem.Allocator, request: operation.RequestContext, input: @import("../system_catalog/server_call.zig").Call) ![]u8 {
            if (!request.fk_generation_publication_authority) return error.Forbidden;
            const required = @import("../system_catalog/operations.zig").sqlPublicationCompletionDecoder(input);
            if (required != 0) try session.ensureSubmissionDecoder(request, required);
            return @import("../system_catalog/operations.zig").callSqlPublicationCompletion(session, a, request, input);
        }

        fn callSqlRelationLifecycle(session: *CatalogMutation, a: std.mem.Allocator, request: operation.RequestContext, input: @import("../system_catalog/server_call.zig").Call) ![]u8 {
            if (!request.setting_admin) return error.Forbidden;
            if (input == .sql_relation_boot_submit and request.sql_command_fence != null) return error.Forbidden;
            try session.ensureSubmissionDecoder(request, topology_protocol.sql_relation_persistence_version);
            return @import("../system_catalog/operations.zig").callSqlRelationLifecycle(session, a, request, input);
        }

        fn submitStoreRootEnrollment(session: *CatalogMutation, a: std.mem.Allocator, request: operation.RequestContext, input: @import("../system_catalog/server_call.zig").Call) ![]u8 {
            try session.ensureSubmissionDecoder(request, ProofPolicy.sql_binding.version());
            return @import("../system_catalog/operations.zig").storeRootMutation(session, a, request, input);
        }

        fn prepareFkInitialCreate(session: *CatalogMutation, a: std.mem.Allocator, request: operation.RequestContext, prepare: @import("fk_generation_publication.zig").InitialCreatePrepareRequest) ![]u8 {
            if (!request.fk_generation_publication_authority) return error.Forbidden;
            if (prepare.partition_by != null or prepare.partition_of != null)
                try session.ensureSubmissionDecoder(request, topology_protocol.sql_partition_membership_version);
            return @import("../system_catalog/operations.zig").prepareFkInitialCreate(session, a, request, prepare);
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
            // Partition birth can outlive the current catalog quorum. Enable
            // its parent owner's prefix receipts before accepting a plan that
            // will need them during recovery.
            const native_begin = command.action == .begin and command.plan.?.child.sql_persistence != null;
            const requires_quepaxa_prefix = session.group.initial_placement_backend == .quepaxa and
                command.action == .begin and command.plan.?.partition_birth != null;
            const required = if (native_begin)
                // Enroll the decoder for recovery before reserving a root.
                // A clean successor can then recover on a surviving quorum.
                @max(command_decoder, topology_protocol.native_initial_fk_provision_recovery_version)
            else if (requires_quepaxa_prefix)
                @max(command_decoder, topology_protocol.quepaxa_schema_replay_version)
            else
                command_decoder;
            const operations = @import("../system_catalog/operations.zig");
            const previously_submitted = if (request.sql_completion_submission) |observed| observed.* else false;
            // Store reports and other catalog commands can advance the prefix
            // between preflight and submission. Revalidate the original plan
            // against a fresh cut only after a proven non-application.
            const max_attempts = 4;
            for (0..max_attempts) |attempt| {
                session.cut = null;
                session.ensureCatalogDecoderActivation(request, required) catch |err| {
                    if (err != error.MetadataMutationNotApplied or attempt + 1 == max_attempts) return err;
                    continue;
                };
                if (command.action == .begin and session.group.initial_placement_backend != null) {
                    runRequest(void, session.group, request, Group.ensureHiddenFkPlacementReady, .{session.group}) catch |err| switch (err) {
                        error.ApplicationDecoderUnavailable => return error.TableTopologyProtocolUpgradeRequired,
                        error.PrefixChanged => {
                            if (attempt + 1 < max_attempts) continue;
                            return error.MetadataMutationNotApplied;
                        },
                        else => return err,
                    };
                    session.cut = null;
                }
                var effective = command;
                if (command.action == .cancel) {
                    try session.ensureCatalogMutationReadWithContext(request);
                    effective = try operations.selectNativeInitialFkCancel(session.group.store, a, session.metadata_group_id, command);
                    if (effective.action == .cancel_native_unpublished) {
                        session.ensureCatalogDecoderActivation(request, topology_protocol.native_initial_fk_cancel_version) catch |err| {
                            if (err != error.MetadataMutationNotApplied or attempt + 1 == max_attempts) return err;
                            continue;
                        };
                    }
                }
                if (effective.action == .begin or effective.action == .cancel) {
                    const ready = ready: {
                        runRequest(void, session.group, request, Group.ensureUnpublishedFkCancelReady, .{session.group}) catch |err| switch (err) {
                            error.ApplicationDecoderUnavailable => break :ready false,
                            error.PrefixChanged => {
                                if (attempt + 1 < max_attempts) continue;
                                break :ready false;
                            },
                            else => return err,
                        };
                        break :ready true;
                    };
                    // Capability enrollment may advance the catalog prefix.
                    session.cut = null;
                    if (ready and command.action == .cancel) {
                        try session.ensureCatalogMutationReadWithContext(request);
                        const publication = @import("fk_generation_publication.zig");
                        const state = try session.group.store.fkInitialCreateStatusJson(a, session.metadata_group_id, command.child_table_id);
                        defer a.free(state);
                        const observed = try std.json.parseFromSlice(publication.InitialPublication, a, state, .{});
                        defer observed.deinit();
                        if (observed.value.canCancelUnpublished()) effective.action = .cancel_unpublished;
                    }
                }
                return operations.mutateFkInitialCreate(session, a, request, effective, true) catch |err| {
                    if (err != error.MetadataMutationNotApplied or attempt + 1 == max_attempts) return err;
                    if (request.sql_completion_submission) |observed| observed.* = previously_submitted;
                    continue;
                };
            }
            unreachable;
        }

        fn submitFkGenerationPublication(session: *CatalogMutation, a: std.mem.Allocator, request: operation.RequestContext, command: @import("fk_generation_publication.zig").Command) ![]u8 {
            if (!request.fk_generation_publication_authority) return error.Forbidden;
            if (command.action == .begin) {
                const plan = command.plan orelse return error.InvalidGenerationPublication;
                try plan.requireAdmissionCoverage();
                const bytes = try std.json.Stringify.valueAlloc(a, command, .{});
                defer a.free(bytes);
                if (bytes.len > @import("fk_generation_publication.zig").max_bytes) return error.CatalogCommandTooLarge;
                const required = try service.transitionRequiredCoordinatedDecoderVersion(a, .{ .apply_fk_generation_publication = bytes });
                const floor = if (plan.isDocumentSource() or plan.table_retirement != null)
                    topology_protocol.sql_scope_retirement_version
                else if (plan.sql_drop != null)
                    topology_protocol.sql_drop_generation_version
                else
                    topology_protocol.fk_generation_column_addition_version;
                try session.ensureSubmissionDecoder(request, @max(floor, required));
            }
            return @import("../system_catalog/operations.zig").mutateFkGenerationPublication(session, a, request, command);
        }

        fn submitBackupRestore(session: *CatalogMutation, a: std.mem.Allocator, request: operation.RequestContext, input: @import("../system_catalog/server_call.zig").Call) ![]u8 {
            if (!request.setting_admin) return error.Forbidden;
            session.restore_control = input == .restore_coordinator_apply or input == .restore_coordinator_ack;
            // Mutations condition their proposal on a current catalog prefix.
            try session.ensureCatalogMutationReadWithContext(request);
            return @import("../system_catalog/operations.zig").callBackupRestore(session, a, request, input);
        }

        fn submitRestoreWorker(session: *CatalogMutation, a: std.mem.Allocator, request: operation.RequestContext, input: @import("../system_catalog/server_call.zig").RestoreWorkerMutation) ![]u8 {
            if (!request.setting_admin) return error.Forbidden;
            session.restore_control = true;
            session.restore_worker = input.owner;
            try session.ensureCatalogMutationReadWithContext(request);
            return @import("restore_coordinator_control.zig").apply(session, a, input.command_json, request, input.progress_only);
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

        fn probePressureForFeed(session: *CatalogMutation, credentials: @import("../api/internal_service_auth.zig").Config, id: changefeed_control.Id, now: u64) !void {
            const a = session.alloc;
            const request = session.request;
            const bytes = try session.group.store.getChangefeedControl(a, session.metadata_group_id, id);
            defer a.free(bytes);
            var parsed = try changefeed_control.parse(a, bytes);
            defer parsed.deinit();
            const state = parsed.value;
            if (!state.needsPressureProbe(now)) return;
            if (!std.mem.eql(u8, &id, &state.id)) return error.ChangefeedCorrupt;

            const source = catalogSource(session.group);
            var admin_view = try adminSnapshotAtCut(session.group, request, null);
            defer source.freeAdminSnapshot(&admin_view);
            var peers: changefeed_pressure.PeerSource = .{ .snapshot = &admin_view, .credentials = credentials, .transport = session.group.peer.transport };
            const observation = try changefeed_pressure.probe(source, .{ .ptr = &peers, .read_fn = changefeed_pressure.PeerSource.read }, &peers, a, state, now, request) orelse return;
            session.pressure_guard = .{ .state = state, .observation = observation };
            defer session.pressure_guard = null;
            const definition = state.definition.?;
            const write: changefeed_control.Write = .{
                .id = id,
                .authority = state.authority,
                .owner = definition.owner,
                .authorization = definition.authorization,
                .expected_revision = state.revision,
                .expected_epoch = state.epoch,
                .mutation = .{ .reset = .quota },
            };
            try retryUnapplied(session, request, changefeed_control.mutateOnService, .{ a, write, request });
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

        fn systemCatalog(raw: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, unbound: @import("../system_catalog/server_call.zig").Call) ![]u8 {
            const reads = @import("../system_catalog/replicated_reads.zig");
            const operations = @import("../system_catalog/operations.zig");
            const self: *Group = @ptrCast(@alignCast(raw));
            const input = try unbound.requireCommandFence(request.sql_command_fence);
            var session = CatalogMutation.init(self, request);
            if (request.metadata_work) |owner| {
                if (!request.setting_admin or owner.group != session.metadata_group_id) return error.Forbidden;
                session.catalog_worker = owner;
            }
            switch (input) {
                .snapshot => return operations.snapshotJson(&session, a, request),
                .transaction_session_read => |query| {
                    if (!request.setting_admin) return error.Forbidden;
                    // The first read establishes the quorum cut. A continuation
                    // can serve only the same incarnation and session epoch
                    // from its pinned local projection.
                    if (query.cut == null) try read(self, request);
                    try request.ensureActive();
                    const config = self.peer.log.config;
                    var txn = try self.store.openSessionRead(a, config.group);
                    defer txn.abort();
                    return transaction_sessions.read(a, &txn, .{ .group = config.group, .incarnation = config.incarnation.? }, query);
                },
                .transaction_session_compare => |compare| {
                    if (!request.setting_admin or request.metadata_work != null) return error.Forbidden;
                    return retryUnapplied(&session, request, compareTransactionSession, .{ a, request, compare });
                },
                .restore_worker_apply => |command| return retryUnapplied(&session, request, submitRestoreWorker, .{ a, request, command }),
                .sql_lock_read, .sql_lock_mutate => return retryAtCut(&session, request, callSqlLockAuthority, .{ a, request, input }, self.peer.io),
                .sql_lock_outcome => return operations.callSqlLockAuthority(&session, a, request, input),
                .sql_restore_progress, .sql_restore_reserve => return retryUnapplied(&session, request, operations.callSqlRestoreControl, .{ a, request, input }),
                .sql_view_mutate => |view| return retryUnapplied(&session, request, mutateView, .{ a, request, view }),
                .sql_completion_ready, .sql_completion_reference, .sql_completion_reference_mutate, .fk_publication_completion => return retryUnapplied(&session, request, callSqlPublicationCompletion, .{ a, request, input }),
                .sql_relation_boot_read, .sql_relation_lifetime_page, .sql_relation_boot_submit => return retryUnapplied(&session, request, callSqlRelationLifecycle, .{ a, request, input }),
                .sql_prepared_mutate => return retryUnapplied(&session, request, operations.callSqlPrepared, .{ a, request, input }),
                .sql_prepared_read, .sql_prepared_outcome => return operations.callSqlPrepared(&session, a, request, input),
                .sql_graph_preparation_read, .sql_graph_preparation_outcome => return operations.callGraphPreparation(&session, a, request, input),
                .sql_graph_preparation_admit => return retryUnapplied(&session, request, operations.callGraphPreparation, .{ a, request, input }),
                .sql_snapshot_cohort => |scope| return operations.sqlSnapshotCohort(&session, a, request, scope),
                .sql_publication_capture_work => return operations.callSqlPublication(&session, a, request, input),
                .sql_publication_slot_control => return retryUnapplied(&session, request, operations.callSqlPublication, .{ a, request, input }),
                .sql_publication_collection_ack, .sql_publication_advance => return error.Forbidden,
                .query_population_job => |job| return operations.callQueryPopulationJob(&session, a, request, job, self.query_population_jobs) catch |err| {
                    std.log.debug("QuePaxa SQL population job operation={s} error={s}", .{ @tagName(job), @errorName(err) });
                    return err;
                },
                .query_population_prepare => |population| return operations.prepareQueryPopulation(&session, a, request, population, .require_active) catch |err| {
                    std.log.debug("QuePaxa SQL population prepare error={s}", .{@errorName(err)});
                    return err;
                },
                .setting_snapshot => |scope| return operations.settingSnapshotJson(&session, a, request, scope),
                .setting_mutate => |change| return retryUnapplied(&session, request, operations.mutateSetting, .{ a, request, change }),
                .resolver_catalog_read => |query| return operations.readResolverCatalog(&session, a, request, query),
                .resolver_authority_mutate => |write| return retryUnapplied(&session, request, @import("resolver_authority.zig").mutateOnService, .{ a, write, request }),
                .lake_source_owner_read => |table_id| return @import("lake_source_owner_view.zig").readOnService(&session, a, table_id, request),
                .lake_index_lifecycle_read => |table_id| return @import("lake_index_lifecycle.zig").readOnService(&session, a, table_id, request),
                .lake_index_lifecycle_work => |after| return @import("lake_index_lifecycle.zig").workOnService(&session, a, after, request),
                .lake_index_lifecycle_mutate => |write| return retryUnapplied(&session, request, operations.mutateLakeIndexLifecycle, .{ a, request, write }),
                .policy_definition_read => |query| return operations.policyDefinitionReadJson(&session, a, request, query),
                .policy_snapshot => |query| return operations.policySnapshotJson(&session, a, request, query),
                .policy_install_snapshot => |query| return operations.policyInstallSnapshotJson(&session, a, request, query),
                .policy_publication_work => |cursor| return operations.policyPublicationWorkJson(&session, a, request, cursor),
                .policy_definition_mutate, .policy_publication_begin, .policy_publication_mutate => {
                    if (!request.setting_admin or (input != .policy_definition_mutate and !request.row_policy_install_authority)) return error.Forbidden;
                    try session.ensureSubmissionDecoder(request, topology_protocol.sql_row_policy_intent_version);
                    // A conflicting prefix is retried only before application.
                    // The shared operations also check the schema, revision,
                    // immutable owner set and receipt of the committed command.
                    return switch (input) {
                        .policy_definition_mutate => |command| retryUnapplied(&session, request, operations.mutatePolicyDefinition, .{ a, request, command }),
                        .policy_publication_begin => |begin| retryUnapplied(&session, request, operations.beginPolicyPublication, .{ a, request, begin }),
                        .policy_publication_mutate => |command| retryUnapplied(&session, request, operations.mutatePolicyPublication, .{ a, request, command }),
                        else => unreachable,
                    };
                },
                .backup_cohort_read,
                .backup_cohort_first,
                .restore_coordinator_read,
                .restore_coordinator_progress,
                .restore_coordinator_receipt,
                => return operations.callBackupRestore(&session, a, request, input),
                .backup_cohort_write,
                .restore_coordinator_apply,
                .restore_coordinator_ack,
                => return retryUnapplied(&session, request, submitBackupRestore, .{ a, request, input }),
                .native_memory_create => |create| return retryUnapplied(&session, request, operations.createNativeMemory, .{ a, request, create }),
                .native_memory_drop => |drop| return retryUnapplied(&session, request, operations.dropNativeMemory, .{ a, request, drop }),
                .mutate => |mutation| {
                    if (!supportsOrdinaryCatalogMutation(mutation.mutation)) return error.UnsupportedOperation;
                    return retryUnapplied(&session, request, mutateOrdinaryCatalog, .{ a, request, mutation });
                },
                .relational_index_status,
                .relational_index_admission_status,
                .relational_index_owner_decision,
                .relational_index_owner_ack_status,
                .relational_index_publish_status,
                .relational_index_cancel_status,
                .relational_index_source_accept_status,
                => return operations.callRelationalIndex(&session, a, request, input),
                .relational_index_prepare,
                .relational_index_begin,
                .relational_index_owner_ack,
                .relational_index_publish_decide,
                .relational_index_cancel,
                .relational_index_source_accept,
                .relational_index_source_complete,
                => return retryUnapplied(&session, request, submitRelationalIndex, .{ a, request, input }),
                .constraint_name_prepare, .constraint_name_check => return operations.readConstraintNames(&session, a, request, input),
                .relation_schema_mutate, .relation_description_mutate, .relation_replace => return retryUnapplied(&session, request, operations.callRelationMutation, .{ a, request, input }),
                .sql_catalog_prepare => |prepare| {
                    if (prepare.security_label == null and
                        !supportsPreparedCatalogMutation(prepare.request.mutation, if (prepare.view) |view| view.mutation else null, if (prepare.relation) |relation| relation.action() else null)) return error.UnsupportedOperation;
                    return retryUnapplied(&session, request, operations.prepareSqlCatalog, .{ a, request, prepare });
                },
                .sql_catalog_mutate => |command| {
                    if (command.sql_publication_ddl == null and command.sql_security_label == null and
                        !supportsPreparedCatalogMutation(command.mutation, command.sql_view, if (command.sql_relation) |relation| relation.action() else null)) return error.UnsupportedOperation;
                    return retryUnapplied(&session, request, submitPreparedSqlCatalog, .{ a, request, command });
                },
                .sql_extension_mutate,
                .sql_extension_snapshot,
                => return retryUnapplied(&session, request, operations.callSqlExtension, .{ a, request, input }),
                .sql_extension_outcome => return operations.callSqlExtension(&session, a, request, input),
                .sql_native_index_mutate => return retryUnapplied(&session, request, operations.callSqlNativeIndex, .{ a, request, input }),
                .sql_native_index_prepare, .sql_native_index_outcome => return operations.callSqlNativeIndex(&session, a, request, input),
                .sql_authorization_mutate => return retryUnapplied(&session, request, operations.callSqlAuthorization, .{ a, request, input }),
                .sql_authorization_read, .sql_authorization_outcome => return operations.callSqlAuthorization(&session, a, request, input),
                .sql_type_mutate,
                .sql_cast_mutate,
                .sql_routine_mutate,
                => return retryUnapplied(&session, request, operations.callSqlTypeCatalog, .{ a, request, input }),
                .sql_type_snapshot,
                .sql_type_bindings,
                .sql_type_outcome,
                .sql_collation_snapshot,
                // Cast and routine snapshots must reach the authorized ranked read below.
                .sql_cast_outcome,
                .sql_routine_outcome,
                => return operations.callSqlTypeCatalog(&session, a, request, input),
                .sql_sequence_prepare,
                .sql_sequence_mutate,
                .sql_sequence_counter_mutate,
                => return retryUnapplied(&session, request, operations.callSqlSequence, .{ a, request, input }),
                .sql_column_sequence_handoffs,
                .sql_sequence_snapshot,
                .sql_sequence_admission_head,
                .sql_sequence_outcome,
                .sql_sequence_counter_outcome,
                => return operations.callSqlSequence(&session, a, request, input),
                .table_retirement_prepare,
                .table_retirement_receipt,
                .table_retirement_queue,
                .table_retirement_effects,
                .table_retirement_owner_work,
                => return operations.callTableRetirement(&session, a, request, input),
                .table_retirement_submit => |command| return retryUnapplied(&session, request, submitTableRetirement, .{ a, request, command }),
                .scope_retirement_prepare,
                .scope_retirement_work,
                .scope_retirement_manifest,
                .scope_retirement_observation,
                => return operations.callScopeRetirement(&session, a, request, input),
                .scope_retirement_submit => |command| return retryUnapplied(&session, request, submitScopeRetirement, .{ a, request, command }),
                .schema_validation_owner_read,
                .schema_validation_discover,
                .schema_validation_work,
                .schema_validation_status,
                .schema_validation_prepare,
                .schema_validation_receipt_read,
                => return operations.callSchemaValidation(&session, a, request, input),
                .schema_validation_submit => |command| return retryUnapplied(&session, request, submitSchemaValidation, .{ a, request, command }),
                .store_root_enroll => {
                    if (!request.setting_admin) return error.Forbidden;
                    if (input.store_root_enroll.mldsa87 == null) return error.InvalidStoreRootEnrollment;
                    try input.store_root_enroll.validate();
                    return retryUnapplied(&session, request, submitStoreRootEnrollment, .{ a, request, input });
                },
                .store_root_pq_pins => |identities| {
                    if (!request.setting_admin) return error.Forbidden;
                    for (identities) |identity| try identity.validate();
                    try request.ensureActive();
                    try read(self, request);
                    return self.store.storeRootControlJson(a, self.peer.log.config.group, .{ .pq_pins = identities });
                },
                .published_table_listing => |listing| {
                    try read(self, request);
                    const result = try self.store.listPublishedSystemCatalogTables(a, self.peer.log.config.group, listing);
                    errdefer a.free(result);
                    try request.ensureActive();
                    return result;
                },
                .store_root_enrollment_status => |identity| return operations.storeRootEnrollmentStatus(&session, a, request, identity),
                .fk_initial_retirement_signed_page => |page| return operations.storeRootPage(&session, a, request, page),
                .fk_initial_retirement_ack => return retryUnapplied(&session, request, operations.storeRootMutation, .{ a, request, input }),
                .native_raft_return_cutover => |command| {
                    if (!request.setting_admin) return error.Forbidden;
                    try session.ensureSubmissionDecoder(request, topology_protocol.lake_index_catalog_version);
                    return retryUnapplied(&session, request, operations.commitNativeRaftReturn, .{ a, request, command, topology_protocol.lake_index_catalog_version });
                },
                .reserve_quepaxa_successor => |plan| {
                    if (!request.setting_admin) return error.Forbidden;
                    const digest = runRequest([32]u8, self, request, Group.reserveSuccessor, .{ self, plan }) catch |err| switch (err) {
                        error.ApplicationDecoderUnavailable => return error.TableTopologyProtocolUpgradeRequired,
                        else => return err,
                    };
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
                    if (!@import("antfly_local_sources").common_group_ids.isDataGroupId(query.group) or query.predecessor_epoch == 0)
                        return error.InvalidSuccessorPlan;
                    try read(self, request);
                    var found = (try self.store.getQuePaxaSuccessorPlan(a, self.peer.log.config.group, query.group, query.predecessor_epoch)) orelse
                        return a.dupe(u8, "null");
                    defer found.deinit();
                    return std.json.Stringify.valueAlloc(a, found.value, .{});
                },
                .record_quepaxa_successor_readiness => |evidence| {
                    if (!request.setting_admin) return error.Forbidden;
                    const ready = runRequest(@import("quepaxa_successor_plan.zig").ReadyCut, self, request, Group.recordSuccessorReadiness, .{ self, evidence }) catch |err| switch (err) {
                        error.ApplicationDecoderUnavailable => return error.TableTopologyProtocolUpgradeRequired,
                        else => return err,
                    };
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
                    if (!request.setting_admin) return error.Forbidden;
                    const active = runRequest(@import("quepaxa_successor_plan.zig").ReadyCut, self, request, Group.activateSuccessor, .{ self, ready }) catch |err| switch (err) {
                        error.ApplicationDecoderUnavailable => return error.TableTopologyProtocolUpgradeRequired,
                        else => return err,
                    };
                    return std.json.Stringify.valueAlloc(a, active, .{});
                },
                .fk_initial_create_prepare => |prepare| return retryUnapplied(&session, request, prepareFkInitialCreate, .{ a, request, prepare }),
                .fk_initial_create_begin => |plan| return mutateFkInitialCreate(&session, a, request, .{
                    .catalog_coverage = plan.catalog_coverage,
                    .plan_id = plan.id,
                    .child_table_id = plan.child.table_id,
                    .expected_revision = 0,
                    .action = .begin,
                    .plan = plan,
                }),
                .fk_initial_create_mutate => |command| {
                    if (command.action == .begin or command.action == .cancel_unpublished) return error.UnsupportedOperation;
                    return mutateFkInitialCreate(&session, a, request, command.*);
                },
                .fk_generation_publication_begin => |plan| return retryUnapplied(&session, request, submitFkGenerationPublication, .{ a, request, @import("fk_generation_publication.zig").Command{
                    .plan_id = plan.id,
                    .child_table_id = plan.child_before.table_id,
                    .expected_revision = 0,
                    .action = .begin,
                    .plan = plan,
                    .catalog_coverage = plan.catalog_coverage,
                } }),
                .fk_generation_publication_mutate => |command| {
                    if (command.action == .begin) return error.UnsupportedOperation;
                    return retryUnapplied(&session, request, submitFkGenerationPublication, .{ a, request, command });
                },
                // A node grant cannot authorize enumeration of a physical
                // store's tickets. Only the signed page route binds the store.
                .fk_initial_retirement_page => return error.InitialFkRetirementNotActivated,
                // Keep this switch exhaustive. A new command must choose its
                // submission or read path before the server can expose it.
                .native_primary_point_route,
                .native_primary_backup_route,
                .native_primary_backup_plan,
                .native_primary_restore_route,
                .native_primary_drop_target,
                .native_primary_retirement_route,
                .native_primary_reclaim_cut,
                .native_primary_canceled_restore_reclaim_cut,
                .native_primary_drain_scope,
                .verify_native_primary_retirement_support,
                .native_primary_canceled_restore_range,
                .native_primary_canceled_restore_mount,
                .native_primary_preparation_cut,
                .native_primary_writer_cut,
                .native_primary_writer_resume_cut,
                .observe_native_restore_publication,
                .managed_table_point_route,
                .managed_table_range_plan,
                .managed_table_enrollment_status,
                .managed_table_readiness,
                .managed_file_offer_assignment,
                .managed_cohort_attestation_scope,
                .managed_file_provision_ticket,
                .managed_file_work_page,
                .managed_checkpoint_authority,
                .managed_raft_bootstrap_ticket,
                .store_report_basis,
                .write_validation_revision,
                .write_validation,
                .query_definition,
                .table_record_read,
                .resolve,
                .resolve_many,
                .sql_cast_snapshot,
                .sql_routine_snapshot,
                .sql_trigger_snapshot,
                .sql_index_annotations,
                .sql_catalog_outcome,
                .sql_population_lineage,
                .policy_publication_status,
                .quepaxa_replica_admission,
                .table_status,
                .list_tables,
                .fk_initial_child_decision,
                .fk_initial_create_status,
                .fk_generation_table_locked,
                .fk_initial_create_work,
                .fk_initial_parent_decision,
                .fk_generation_publication_status,
                .fk_generation_publication_work,
                .fk_generation_publication_decision,
                .fk_generation_publication_source_decision,
                .export_snapshot,
                .graph_authority,
                .read,
                => {},
                inline else => |payload, tag| return @import("catalog_lifecycle.zig").dispatch(&session, a, request, tag, payload),
            }
            try reads.authorize(request, input);
            if (input.requiresSqlSnapshotCapability()) {
                if (self.ranked_sql) |gate| {
                    if (!gate.readers.tryLockShared(self.peer.io)) return error.MetadataSnapshotUnavailable;
                    defer gate.readers.unlockShared(self.peer.io);
                    const index = try runRequest(u64, self, request, rankedQuorum, .{self});
                    return gate.project(self, a, request, input, index);
                }
            }
            const required: u64 = if (input.requiresSqlSnapshotCapability()) Catalog.sql_cast_and_routine_reads else 0;
            if (session.catalog_worker != null) try session.ensureLinearizableReadWithContext(request) else try runRequest(void, self, request, quorum, .{ self, required });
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

        fn createTable(raw: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, name: []const u8, definition: tables.CreateTableRequest) !void {
            var session = CatalogMutation.init(@ptrCast(@alignCast(raw)), request);
            return retryUnapplied(&session, request, topology.create, .{ a, request, name, definition });
        }

        fn dropTable(raw: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, name: []const u8) !topology.DropResult {
            var session = CatalogMutation.init(@ptrCast(@alignCast(raw)), request);
            return retryUnapplied(&session, request, topology.drop, .{ a, request, name });
        }

        fn requestSplit(raw: *anyopaque, a: std.mem.Allocator, name: []const u8, req: http.SplitRequest) !void {
            const group: *Group = @ptrCast(@alignCast(raw));
            const request: operation.RequestContext = .{ .deadline_ns = platform_time.monotonicNs() + 2 * std.time.ns_per_s };
            var session = CatalogMutation.init(group, request);
            return retryUnapplied(&session, request, queueSplit, .{ a, name, req });
        }

        fn queueSplit(session: *CatalogMutation, a: std.mem.Allocator, name: []const u8, req: http.SplitRequest) !void {
            var admin_view = try session.adminSnapshot();
            defer session.freeAdminSnapshot(&admin_view);
            const intent = (try http.prepareSplitIntentWithPolicy(&admin_view, name, req, .per_attempt)) orelse return;
            const store = session.group.store;
            if (try store.quepaxaPlacementReserved(session.metadata_group_id, intent.destination_group_id))
                return error.DestinationRangeAlreadyExists;
            if (try store.tableHasPendingQuePaxaSuccessor(session.metadata_group_id, intent.table_id)) return error.TableTransitionActive;
            const split_reconciliation = @import("quepaxa_split_reconciliation.zig");
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const source = (try split_reconciliation.admittedAssignment(arena.allocator(), store, session.metadata_group_id, intent.source_group_id, null, admin_view.placement_intents)) orelse return error.MetadataSnapshotUnavailable;

            var planner = manager.TableManager.init(a);
            defer planner.deinit();
            try planner.replaceTopology(admin_view.tables, admin_view.ranges);
            try planner.requestSplit(intent);
            const desired = try planner.listDesiredSplitTransitions(a);
            defer store.freeSplitTransitions(a, desired);
            var queued = desired[0];
            try @import("relational_topology_admission.zig").prepare(a, &queued.table_contract, admin_view.stores);
            try queued.table_contract.validateForSplit();
            session.group.ensureSplitCutoverReady(source.source_epoch, source.genesis.members.len) catch |err| switch (err) {
                error.ApplicationDecoderUnavailable => return error.TableTopologyProtocolUpgradeRequired,
                // Enrollment raced a catalog append before split admission.
                // Retry the split from a fresh catalog cut.
                error.PrefixChanged => return error.MetadataMutationNotApplied,
                else => return err,
            };
            _ = try transition_commit.apply(session, session.request, .{ .admit_split_transition = .{
                .expected_source_epoch = queued.attempt_epoch - 1,
                .record = queued,
            } });
            const applied = store.listSplitTransitions(a, session.metadata_group_id) catch return error.MetadataMutationOutcomeUnknown;
            defer store.freeSplitTransitions(a, applied);
            for (applied) |record| {
                if (record.transition_id == queued.transition_id and record.attempt_epoch == queued.attempt_epoch and record.source_group_id == intent.source_group_id and record.destination_group_id == intent.destination_group_id) return;
            }
            return error.MetadataMutationOutcomeUnknown;
        }

        fn requestMerge(raw: *anyopaque, a: std.mem.Allocator, name: []const u8, req: http.MergeRequest) !void {
            const group: *Group = @ptrCast(@alignCast(raw));
            if (!group.allow_online_merge_admissions) return error.UnsupportedOperation;
            const request: operation.RequestContext = .{ .deadline_ns = @import("antfly_platform").time.monotonicNs() + 2 * std.time.ns_per_s };
            var session = CatalogMutation.init(group, request);
            return retryUnapplied(&session, request, queueMerge, .{ a, name, req });
        }

        fn queueMerge(session: *CatalogMutation, a: std.mem.Allocator, name: []const u8, req: http.MergeRequest) !void {
            var admin_view = try session.adminSnapshot();
            defer session.freeAdminSnapshot(&admin_view);
            const table = for (admin_view.tables) |table| {
                if (std.mem.eql(u8, table.name, name)) break table;
            } else return error.TableNotFound;
            const transition = req.transition_id orelse http.defaultMergeTransitionId(name);
            if (transition == 0) return error.InvalidArgument;
            for (admin_view.merge_transitions) |record| {
                if (record.transition_id != transition) continue;
                if (record.table_contract.table_id == table.table_id and record.donor_group_id == req.donor_group_id and
                    record.receiver_group_id == req.receiver_group_id and record.phase != .rolled_back) return;
                return error.ConflictingMergeTransition;
            }
            const store = session.projectedStore().?;
            if ((try store.getTableTransitionFence(session.metadata_group_id, table.table_id)).active() or
                try store.tableHasPendingQuePaxaSuccessor(session.metadata_group_id, table.table_id)) return error.TableTransitionActive;
            for ([_]u64{ req.donor_group_id, req.receiver_group_id }) |group_id| {
                for (admin_view.placement_intents) |intent| {
                    if (intent.record.group_id == group_id and intent.record.bootstrap_mode == .quepaxa_genesis and
                        intent.serving_state == .serving and initial_placement.supportsHostedVoterCount(intent.peer_node_ids.len)) break;
                } else return error.UnsupportedOperation;
                if (try store.hasPendingQuePaxaSuccessor(session.metadata_group_id, group_id)) return error.TableTransitionActive;
            }

            var planner = manager.TableManager.init(a);
            defer planner.deinit();
            try planner.replaceTopology(admin_view.tables, admin_view.ranges);
            const reassign = try planner.mergeRequiresDocIdentityReassignment(req.donor_group_id, req.receiver_group_id);
            const normalized = try @import("table_workflow.zig").normalizeMergeIntentDocIdentity(
                .{ .merged_group_statuses = admin_view.merged_group_statuses },
                .{
                    .transition_id = transition,
                    .table_id = table.table_id,
                    .donor_group_id = req.donor_group_id,
                    .receiver_group_id = req.receiver_group_id,
                    .allow_doc_identity_reassignment = req.allow_doc_identity_reassignment,
                },
                reassign,
            );
            try planner.requestMerge(normalized);
            const desired = try planner.listDesiredMergeTransitions(a);
            defer planner.freeMergeTransitions(a, desired);
            var queued = desired[0];
            try @import("relational_topology_admission.zig").prepare(a, &queued.table_contract, admin_view.stores);
            try queued.table_contract.validateForMerge(queued.allow_doc_identity_reassignment);
            _ = try transition_commit.apply(session, session.request, .{ .upsert_merge_transition = queued });
            const stored = (try store.getMergeTransition(a, session.metadata_group_id, transition)) orelse
                return error.MetadataMutationNotApplied;
            defer manager.freeMergeTransitionRecord(a, stored);
            if (stored.table_contract.table_id != queued.table_contract.table_id or stored.donor_group_id != queued.donor_group_id or
                stored.receiver_group_id != queued.receiver_group_id) return error.ConflictingMergeTransition;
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
            _ = try retryUnapplied(&session, .{}, http.AdminSource.replaceTableDefinitionOnServiceStamped, .{ expected, replacement });
        }

        fn replaceTableDefinition(raw: *anyopaque, request: operation.RequestContext, expected: manager.TableRecord, replacement: manager.TableRecord) !api.CatalogMutationStamp {
            var session = CatalogMutation.init(@ptrCast(@alignCast(raw)), request);
            // An unrelated catalog slot can invalidate the cut. Revalidate
            // the original compare-and-replace pair, including its expected
            // generation, only when the proposal provably did not apply.
            return retryUnapplied(&session, request, http.AdminSource.replaceTableDefinitionOnServiceStamped, .{ expected, replacement });
        }

        fn mutateSchema(raw: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, name: []const u8, mode: tables.SchemaMutationMode, body: []const u8, expected_version: ?u32) !tables.SchemaMutationResult {
            var session = CatalogMutation.init(@ptrCast(@alignCast(raw)), request);
            return http.AdminSource.mutateSchemaOnService(&session, a, name, mode, body, expected_version);
        }

        fn upsertSchemaProgressBatch(raw: *anyopaque, request: operation.RequestContext, records: []const manager.SchemaProgressRecord) !void {
            var session = CatalogMutation.init(@ptrCast(@alignCast(raw)), request);
            try session.ensureCatalogMutationReadWithContext(request);
            try service.applySchemaProgressBatch(&session, request, records);
        }

        fn upsertSchemaProgress(raw: *anyopaque, _: std.mem.Allocator, record: manager.SchemaProgressRecord) !void {
            return upsertSchemaProgressBatch(raw, .{}, &.{record});
        }

        fn updateSchema(raw: *anyopaque, a: std.mem.Allocator, name: []const u8, body: []const u8) !void {
            var result = try mutateSchema(raw, a, .{}, name, .replace, body, null);
            result.deinit(a);
        }

        fn mutateIndex(raw: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, table_name: []const u8, index_name: []const u8, definition: ?[]const u8) !void {
            var session = CatalogMutation.init(@ptrCast(@alignCast(raw)), request);
            return retryUnapplied(&session, request, http.AdminSource.mutateIndexOnService, .{ a, table_name, index_name, definition });
        }

        fn putArtifactEnrichment(raw: *anyopaque, a: std.mem.Allocator, table_name: []const u8, name: []const u8, definition: []const u8) !void {
            var session = CatalogMutation.init(@ptrCast(@alignCast(raw)), .{});
            return retryUnapplied(&session, session.request, http.AdminSource.mutateArtifactEnrichmentOnService, .{ a, table_name, name, @as(?[]const u8, definition) });
        }

        fn deleteArtifactEnrichment(raw: *anyopaque, a: std.mem.Allocator, table_name: []const u8, name: []const u8) !void {
            var session = CatalogMutation.init(@ptrCast(@alignCast(raw)), .{});
            return retryUnapplied(&session, session.request, http.AdminSource.mutateArtifactEnrichmentOnService, .{ a, table_name, name, @as(?[]const u8, null) });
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
                    const activated = try session.ensureDecoderActivation(required_version);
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
            try session.ensureLinearizableReadWithContext(request);
            const cut = session.cut.?;
            var source: RegistrationSource = .{ .store = self.store, .alloc = a, .metadata_group_id = cut.group };
            const nodes = try self.store.listNodes(a, cut.group);
            defer self.store.freeNodes(a, nodes);
            const stores: []manager.StoreRecord = if (registration.store != null) try self.store.listStores(a, cut.group) else &.{};
            defer self.store.freeStores(a, stores);
            try node_operations.preserveLifecycleAndDrainIntent(a, nodes, stores, registration);
            if (registration.store) |record| {
                const command_version = try service.transitionRequiredCoordinatedDecoderVersion(a, .{ .register_store = record });
                if (command_version > Catalog.table_topology_version) return error.TableTopologyProtocolUpgradeRequired;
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
            const cfg = self.peer.log.config;
            const point = try self.store.captureCatalogCursor(cfg.group);
            if (!std.meta.eql(point.metadata_incarnation, cfg.incarnation)) return error.MetadataSnapshotUnavailable;
            return .{
                .metadata_group_id = cfg.group,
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

        fn getRestoreStaging(raw: *anyopaque, a: std.mem.Allocator, id: restore_staging.Id, request: operation.RequestContext) !?[]u8 {
            const self: *Group = @ptrCast(@alignCast(raw));
            try read(self, request);
            return @import("restore_coordinator_control.zig").read(self.store, a, self.peer.log.config.group, id);
        }

        fn getRestoreStagingProgress(raw: *anyopaque, _: std.mem.Allocator, id: restore_staging.Id, request: operation.RequestContext) !?restore_staging.Progress {
            const self: *Group = @ptrCast(@alignCast(raw));
            try read(self, request);
            return self.store.loadRestoreStagingProgress(self.peer.alloc, self.peer.log.config.group, id);
        }

        fn getRestoreStagingReceipt(raw: *anyopaque, a: std.mem.Allocator, id: restore_staging.Id, phase: restore_staging.State, owner: u64, request: operation.RequestContext) !?[]u8 {
            const self: *Group = @ptrCast(@alignCast(raw));
            try read(self, request);
            return self.store.loadRestoreStagingReceipt(a, self.peer.log.config.group, id, phase, owner);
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
            return .{ .metadata_group_id = cfg.group, .metadata_incarnation = cfg.incarnation };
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
            if (try self.store.topologyActivation(self.peer.log.config.group)) |active| {
                const version = if (active.satisfies(self.topologyActivation(ProofPolicy.native_initial_child.version())))
                    ProofPolicy.native_initial_child.version()
                else
                    ProofPolicy.sql_binding.version();
                if (active.satisfies(self.topologyActivation(version)))
                    source.snapshot_status.store_registration_protocol_version = version;
            }
            return source;
        }

        const AdminCapture = struct {
            group: *Group,
            budget: RoutingBudget,
            compact: ?compact_snapshot.View = null,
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
                const view = self.compact orelse {
                    self.result = try api.captureSnapshotProjection(a, source, capture_budget);
                    return;
                };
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
            return captureSnapshot(self, request, cut, null);
        }

        fn compactSnapshot(raw: *anyopaque, request: operation.RequestContext, view: compact_snapshot.View) !api.AdminSnapshot {
            const self: *Group = @ptrCast(@alignCast(raw));
            return captureSnapshot(self, request, null, view);
        }

        fn captureSnapshot(self: *Group, request: operation.RequestContext, cut: ?*?Catalog.ReadCut, compact: ?compact_snapshot.View) !api.AdminSnapshot {
            var capture: AdminCapture = .{ .group = self, .budget = try budget(request), .compact = compact };
            defer if (capture.inputs) |*inputs| inputs.deinit(self.peer.alloc);
            errdefer if (capture.result) |*owned| freeAdminSnapshot(self, owned);
            const observed = try runRequest(Catalog.ReadCut, self, request, captureCatalog, .{ self, &capture });
            const result = &capture.result.?;
            if (capture.inputs) |*inputs| {
                try capture.budget.checkpoint();
                try inputs.finish(self.peer.alloc, result);
                try capture.budget.checkpoint();
            } else {
                self.embedding_activity_cache.overlay(self.peer.alloc, result.stores, platform_time.monotonicNs());
                try api.finishSnapshot(self.peer.alloc, result, capture.budget);
            }
            if (cut) |out| out.* = observed;
            return result.*;
        }

        fn sqlRelationBoot(raw: *anyopaque, a: std.mem.Allocator, query: @import("sql/relation_lifecycle/boots.zig").Query, deadline_ns: ?u64) !@import("sql/relation_lifecycle/boots.zig").Observation {
            const group: *Group = @ptrCast(@alignCast(raw));
            return @import("../api/table_catalog.zig").readSqlRelationBoot(restoreStatusSource(group), a, query, deadline_ns);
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
        const methods: http.AdminSource.VTable = .{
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
            .system_catalog = Adapter.systemCatalog,
            .provisioning_snapshot = Adapter.provisioningSnapshot,
            .restore_staging_authority = Adapter.restoreStagingAuthority,
            .admin_snapshot = Adapter.adminSnapshot,
            .compact_snapshot = Adapter.compactSnapshot,
            .control_snapshot = Adapter.adminSnapshot,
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
            .create_table_with_context = Adapter.createTable,
            .request_split = Adapter.requestSplit,
            .request_merge = Adapter.requestMerge,
            .drop_table_exact_with_context = Adapter.dropTable,
            .replace_table_definition_stamped_with_context = Adapter.replaceTableDefinition,
            .update_schema = Adapter.updateSchema,
            .mutate_schema_with_context = Adapter.mutateSchema,
            .mutate_index_with_context = Adapter.mutateIndex,
            .reseed_replication_source_exact_cutover = Adapter.reseedReplicationSource,
            .put_artifact_enrichment = Adapter.putArtifactEnrichment,
            .delete_artifact_enrichment = Adapter.deleteArtifactEnrichment,
        };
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

pub fn expireChangefeeds(group: anytype, owner: WorkToken, now: u64, after: ?changefeed_control.Id, request: operation.RequestContext) !?changefeed_control.Id {
    const Mutation = AdapterFor(@TypeOf(group.*)).CatalogMutation;
    var session = Mutation.init(group, request);
    session.catalog_worker = owner;
    try session.ensureLinearizableReadWithContext(request);
    const page = try group.store.scanChangefeedMaintenance(session.alloc, owner.group, now, after);
    for (page.items()) |id| {
        changefeed_control.expireOnService(&session, group.store, session.alloc, id, now, request) catch |err| switch (err) {
            error.ChangefeedConflict => continue,
            else => return err,
        };
    }
    return page.next;
}

fn catalogWorkerSource(group: anytype, owner: WorkToken, request: operation.RequestContext) AdapterFor(@TypeOf(group.*)).CatalogWorkerSource {
    const Adapter = AdapterFor(@TypeOf(group.*));
    var session = Adapter.CatalogMutation.init(group, request);
    session.catalog_worker = owner;
    return .{ .session = session };
}

pub const ReplicationSourceRound = enum { snapshot, streaming };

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
    owner: WorkToken,
    hosted: *@import("../api/hosted_completion.zig").Hosted,
    runner: @import("replication_backfill.zig").SnapshotBackfillRunner,
    retained: ?@import("../api/source_payload_retention.zig").Store,
    lake_resolver: ?@import("quepaxa_replication_source_worker.zig").LakeResolver,
    phase: ReplicationSourceRound,
    cursor: *@import("replication_backfill.zig").SourceRoundCursor,
    request: operation.RequestContext,
) !void {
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
    const backfill = @import("replication_backfill.zig");
    switch (phase) {
        .snapshot => _ = try backfill.runSnapshotRound(runner.alloc, &worker, guarded_runner, backfill.default_runtime_quantum_ns, cursor),
        .streaming => _ = try backfill.runStreamingRound(runner.alloc, &worker, .{
            .alloc = runner.alloc,
            .io = runner.io,
            .registry = runner.registry,
            .write_source = runner.write_source,
            .external_destination = guarded_runner.external_destination,
            .secret_store = runner.secret_store,
            .destination_authorizer = runner.destination_authorizer,
            .work_permit = guarded_runner.work_permit,
        }, backfill.default_runtime_quantum_ns, cursor),
    }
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

fn activateMaintenanceDecoder(group: anytype, owner: WorkToken, request: operation.RequestContext, version: u16) !void {
    const group_id = group.peer.log.config.group;
    const activation = try group.store.topologyActivation(group_id);
    if (activation) |current| if (current.satisfies(group.topologyActivation(version))) return;
    var source = catalogWorkerSource(group, owner, request);
    try source.session.ensureSubmissionDecoder(request, version);
}

pub fn reclaimSqlNotifications(group: anytype, owner: WorkToken, cursor: *notification_maintenance.Cursor, request: operation.RequestContext) !void {
    const id = group.peer.log.config.group;
    const activation = (try group.store.topologyActivation(id)) orelse return;
    if (activation.version < topology_protocol.sql_notifications_version) return;
    var source = catalogWorkerSource(group, owner, request);
    // Share the maintenance deadline across a productive round. Leave the
    // cursor at the last applied page when the runtime's slice expires.
    while (try notification_maintenance.advanceCatalog(group.peer.alloc, group.peer.io, &source, request, id, false, cursor)) {
        try request.ensureActive();
    }
}

pub fn retireAbandonedTemporaryNamespace(group: anytype, owner: WorkToken, after: *u64, request: operation.RequestContext) !void {
    const id = group.peer.log.config.group;
    const activation = (try group.store.topologyActivation(id)) orelse return;
    if (activation.version < topology_protocol.sql_relation_persistence_version) return;
    var source = catalogWorkerSource(group, owner, request);
    try abandoned_temporary.stepCatalog(group.peer.alloc, &source, id, after, request);
}

fn makeIndexWorker(group: anytype, owner: WorkToken, credentials: @import("../api/internal_service_auth.zig").Config, request: operation.RequestContext) AdapterFor(@TypeOf(group.*)).IndexWorker {
    var client = @import("../api/http_client.zig").ApiHttpClient.init(group.peer.alloc, group.peer.transport);
    _ = client.withInternalServiceAuth(credentials.secret, credentials.issuer);
    return .{ .source = catalogWorkerSource(group, owner, request), .client = client };
}

pub fn reconcileManagedEnrollment(group: anytype, sweep: *@import("managed_table_coordinator.zig").Sweep, request: operation.RequestContext) !void {
    var session = AdapterFor(@TypeOf(group.*)).CatalogMutation.init(group, request);
    session.catalog_worker = request.metadata_work orelse return error.NotLeader;
    return @import("catalog_lifecycle.zig").enrollNext(&session, group.peer.alloc, sweep, request);
}

pub fn reconcileRelationalIndex(group: anytype, owner: WorkToken, coordinator: *@import("relational_index/worker.zig").Coordinator, credentials: @import("../api/internal_service_auth.zig").Config) !bool {
    const now_ns = platform_time.monotonicNs();
    const request: operation.RequestContext = .{ .deadline_ns = now_ns +| std.time.ns_per_s, .index_publication_authority = true };
    var worker = makeIndexWorker(group, owner, credentials, request);
    return coordinator.step(group.peer.io, group.peer.alloc, null, &worker, &worker, now_ns);
}

pub fn reconcileSchema(group: anytype, owner: WorkToken, coordinator: *@import("schema_validation/coordinator.zig").Coordinator, now_ns: u64) !void {
    const request: operation.RequestContext = .{ .deadline_ns = now_ns +| std.time.ns_per_s, .schema_validation_authority = true };
    var source = catalogWorkerSource(group, owner, request);
    _ = try coordinator.step(group.peer.alloc, owner.group, &source, now_ns);
}

pub fn advanceScopeRetirement(group: anytype, owner: WorkToken, after: u64, request: operation.RequestContext) !u64 {
    const Source = AdapterFor(@TypeOf(group.*)).CatalogWorkerSource;
    var source = catalogWorkerSource(group, owner, request);
    const driver: @import("../api/scope_retirement_coordinator.zig").CatalogDriver = .{
        .alloc = group.peer.alloc,
        .io = group.peer.io,
        .source = &source,
        .call = Source.dispatch,
        .group = group.peer.log.config.group,
    };
    return driver.step(after, request);
}

/// Poll one page of candidates. Recheck the observed physical route at the
/// fenced catalog prefix used to publish a pressure reset.
pub fn probeChangefeedPressure(
    group: anytype,
    owner: WorkToken,
    credentials: @import("../api/internal_service_auth.zig").Config,
    now: u64,
    after: ?changefeed_control.Id,
    request: operation.RequestContext,
) !?changefeed_control.Id {
    const Adapter = AdapterFor(@TypeOf(group.*));
    var session = Adapter.CatalogMutation.init(group, request);
    session.catalog_worker = owner;
    try session.ensureLinearizableReadWithContext(request);
    const page = try group.store.scanChangefeedCandidates(session.alloc, session.metadata_group_id, now, after, true);
    var visited = after;
    for (page.items()) |id| {
        request.ensureActive() catch |err| switch (err) {
            error.DeadlineExceeded => return visited,
            else => return err,
        };
        Adapter.probePressureForFeed(&session, credentials, id, now) catch |err| switch (err) {
            error.ChangefeedConflict,
            error.ChangefeedResynchronizationRequired,
            error.HistoryResynchronizationRequired,
            error.HistoryConsumerConflict,
            error.MetadataMutationNotApplied,
            error.TopologyChanged,
            => {},
            error.DeadlineExceeded => return visited,
            else => return err,
        };
        visited = id;
    }
    return page.next;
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

pub fn captureAdminSnapshot(group: anytype, request: operation.RequestContext, cut: *?Catalog.ReadCut) !api.AdminSnapshot {
    return AdapterFor(@TypeOf(group.*)).adminSnapshotAtCut(group, request, cut);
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

fn PublicationWorkerSource(comptime Group: type) type {
    return struct {
        group: *Group,
        owner: @import("job_state.zig").WorkToken,

        pub fn systemCatalog(self: @This(), a: std.mem.Allocator, request: operation.RequestContext, input: @import("../system_catalog/server_call.zig").Call) ![]u8 {
            const Adapter = AdapterFor(Group);
            const operations = @import("../system_catalog/operations.zig");
            var session = Adapter.CatalogMutation.init(self.group, request);
            session.catalog_worker = self.owner;
            return switch (input) {
                .sql_publication_capture_work => operations.callSqlPublication(&session, a, request, input),
                .sql_publication_collection_ack, .sql_publication_advance => retryUnapplied(&session, request, operations.callSqlPublication, .{ a, request, input }),
                else => error.Forbidden,
            };
        }
    };
}

pub fn publicationWorkerSource(group: anytype, owner: @import("job_state.zig").WorkToken) PublicationWorkerSource(@TypeOf(group.*)) {
    return .{ .group = group, .owner = owner };
}

pub fn restoreStatusSource(group: anytype) @import("../api/http_server.zig").StatusSource {
    return catalogStatusSource(group, false);
}

pub fn catalogStatusSource(group: anytype, comptime replicated_sessions: bool) @import("../api/http_server.zig").StatusSource {
    const Adapter = AdapterFor(@TypeOf(group.*));
    return .{ .ptr = group, .vtable = &.{
        .status = Adapter.status,
        .system_catalog = Adapter.systemCatalog,
        .tracks_sql_submission = true,
        .supports_sql_command_ownership = replicated_sessions,
        .supports_query_definitions = true,
        .supports_sql_types = true,
        .admin_snapshot = Adapter.adminSnapshot,
        .control_snapshot = Adapter.adminSnapshot,
        .linearizable_snapshot = Adapter.optionalAdminSnapshot,
        .free_admin_snapshot = Adapter.freeAdminSnapshot,
        .native_owner_data_uri = Adapter.nativeOwnerDataUri,
        .routing_snapshot = Adapter.observedRoutingSnapshot,
        .linearizable_routing_snapshot = Adapter.deadlineRoutingSnapshot,
        .free_routing_snapshot = Adapter.freeSnapshot,
        .privacy_authority = Adapter.privacyAuthority,
        .privacy_work = Adapter.nextPrivacyWork,
        .replace_privacy_definition = Adapter.replacePrivacyDefinition,
        .get_restore_staging = Adapter.getRestoreStaging,
        .get_restore_staging_progress = Adapter.getRestoreStagingProgress,
        .get_restore_staging_receipt = Adapter.getRestoreStagingReceipt,
        .get_restore_staging_authority = Adapter.getRestoreStagingAuthority,
    } };
}
