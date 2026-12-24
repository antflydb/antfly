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
const api = @import("api.zig");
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
    const max_attempts: usize = if (contention_io != null) immediate + delays_ms.len else immediate;
    for (0..max_attempts) |attempt| {
        try request.ensureActive();
        return @call(.auto, submit, .{session} ++ args) catch |err| {
            if (err != error.MetadataMutationNotApplied) return err;
            if (request.sql_completion_submission) |observed| observed.* = previously_submitted;
            if (attempt + 1 == max_attempts) return err;
            session.cut = null;
            if (attempt + 1 >= immediate) {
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
    pub const retry = retryUnapplied;
    pub const retryAtPrefix = retryAtCut;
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

        fn readAvailabilityError(err: anyerror) anyerror {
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
                => error.MetadataSnapshotUnavailable,
                error.ReadCapabilityUnavailable => error.TableTopologyProtocolUpgradeRequired,
                else => err,
            };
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
            return self.store.ownerReadiness(self.peer.alloc, self.peer.log.config.group, input, try budget(request));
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
            changefeed_worker: ?WorkToken = null,
            pressure_guard: ?PressureGuard = null,

            const PressureGuard = struct {
                state: changefeed_control.State,
                observation: changefeed_pressure.Observation,
            };

            fn init(group: *Group, request: operation.RequestContext) @This() {
                return .{ .group = group, .request = request, .alloc = group.peer.alloc, .metadata_group_id = group.peer.log.config.group };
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
                    (self.restore_control and ready == ProofPolicy.native_restore.version());
                if (ready == topology_protocol.sql_external_completion_version) {
                    // The graph registry decoder includes SQL history plans.
                    // Require its membership-bound activation for this floor.
                    const active = (try self.group.store.topologyActivation(self.metadata_group_id)) orelse return error.TableTopologyProtocolUpgradeRequired;
                    if (!active.satisfies(self.group.topologyActivation(Catalog.graph_topology_version))) return error.TableTopologyProtocolUpgradeRequired;
                    return;
                }
                if (!proof and Catalog.restoreTopologyDecoderVersion(ready) == null) return error.TableTopologyProtocolUpgradeRequired;
                if (!proof and self.restore_control and ready != Catalog.graph_topology_version) return;
                // Some ordinary operations inherit the stored decoder floor.
                // They may retain it without enabling new catalog commands.
                const active = (try self.group.store.topologyActivation(self.metadata_group_id)) orelse return error.TableTopologyProtocolUpgradeRequired;
                if (!active.satisfies(self.group.topologyActivation(if (proof) ProofPolicy.sql_binding.version() else ready))) return error.TableTopologyProtocolUpgradeRequired;
            }

            pub fn ensureLinearizableReadWithContext(self: *@This(), request: operation.RequestContext) !void {
                const read_cut = if (self.changefeed_worker orelse self.restore_worker) |owner|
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

            pub fn ensureTableDefinitionReadWithContext(self: *@This(), request: operation.RequestContext) !void {
                try request.ensureActive();
                // Refreshing here would detach earlier validation from the
                // prefix that the conditional proposal checks.
                if (self.cut == null) try self.ensureLinearizableReadWithContext(request);
            }

            pub fn ensureCatalogDecoderActivation(self: *@This(), request: operation.RequestContext, required: u16) !void {
                try self.ensureTableDefinitionReadWithContext(request);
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

            pub fn ensureSqlSequenceDecoderReadyWithContext(self: *@This(), request: operation.RequestContext) !void {
                const version = if (request.sql_command_fence == null) topology_protocol.sql_sequence_catalog_version else topology_protocol.sql_command_fence_version;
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
                try self.ensureTableDefinitionReadWithContext(self.request);
                return self.group.store.tableByName(a, self.metadata_group_id, name);
            }

            pub fn adminSnapshot(self: *@This()) !api.AdminSnapshot {
                return adminSnapshotAtCut(self.group, self.request, &self.cut);
            }

            pub fn freeAdminSnapshot(self: *@This(), owned: *api.AdminSnapshot) void {
                Adapter.freeAdminSnapshot(self.group, owned);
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
                // The registration floor can include the catalog's active
                // proof decoder. Validate the command itself against the
                // ordinary topology ceiling separately in registerNode.
                if (required_version != Catalog.graph_topology_version and !Catalog.isProofDecoder(required_version))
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

            pub fn proposeTransitionCommandWithReceipt(self: *@This(), command: storage.TransitionCommand) !Catalog.CommittedReceipt {
                try self.request.ensureActive();
                const cut = self.cut orelse return error.MetadataSnapshotUnavailable;
                try storage.raft_apply_store.validateTransitionCommandSchemaReaderRequirements(command);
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
                const supported = if (private_relation)
                    activation != null and activation.?.satisfies(self.group.topologyActivation(Catalog.restore_topology_version))
                else if (publication)
                    // Capture, voting and terminal delivery share the publisher
                    // floor. Check the current membership again at submission.
                    activation != null and activation.?.satisfies(self.group.topologyActivation(topology_protocol.sql_publication_slot_version))
                else if (command == .apply_fk_initial_create and
                    (required == ProofPolicy.native_initial_child.version() or required == topology_protocol.lost_initial_child_version or required == topology_protocol.remote_parent_loss_version or required == topology_protocol.parent_boot_loss_version or required == ProofPolicy.fk_generation.version()))
                    activation != null and activation.?.satisfies(self.group.topologyActivation(@max(required, ProofPolicy.native_initial_child.version())))
                else if (command == .apply_sql_relation_boot and required == ProofPolicy.sql_binding.version())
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
                    required <= Catalog.table_topology_version;
                if (!supported) return error.TableTopologyProtocolUpgradeRequired;
                if (activation) |active| if (Catalog.catalogDecoderVersion(active.version) == null)
                    return error.TableTopologyProtocolUpgradeRequired;
                const entropy: std.Random.IoSource = .{ .io = self.group.peer.io };
                const id = entropy.interface().int(u128) | 1;
                const proposed = if (self.changefeed_worker) |owner|
                    runRequest(Catalog.CommittedReceipt, self.group, self.request, Group.publishWorkAfter, .{ self.group, owner, cut, id, command })
                else
                    runRequest(Catalog.CommittedReceipt, self.group, self.request, Group.proposeAfter, .{ self.group, cut, id, command });
                return proposed catch |err| switch (err) {
                    error.NotLeader => return error.NotLeader,
                    error.PrefixChanged => return error.MetadataMutationNotApplied,
                    error.ApplicationDecoderUnavailable => return error.TableTopologyProtocolUpgradeRequired,
                    error.FrameTooLarge, error.MetadataTopologyCommandTooLarge => return error.MetadataTopologyCommandTooLarge,
                    else => return error.MetadataMutationOutcomeUnknown,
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

            pub fn proposeTransitionCommandWithReceipt(self: *@This(), command: storage.TransitionCommand) !Catalog.CommittedReceipt {
                return self.mutation.proposeTransitionCommandWithReceipt(command);
            }

            pub fn waitForTransitionAppliedWithContext(self: *@This(), receipt: Catalog.CommittedReceipt, request: operation.RequestContext) !void {
                try self.mutation.waitForTransitionAppliedWithContext(receipt, request);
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

            pub fn ensureStoreTelemetryAuthority(_: *@This()) !void {
                return error.UnsupportedOperation;
            }

            pub fn observeSparseReportActivity(_: *@This(), _: std.mem.Allocator, _: report_update.Update) !void {}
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

        fn supportsOrdinaryCatalogMutation(mutation: @import("antfly_local_sources").system_catalog_domain.Mutation) bool {
            return switch (mutation.kind) {
                .table => switch (mutation.action) {
                    .create, .rename, .drop => true,
                    else => false,
                },
                .database => switch (mutation.action) {
                    .create, .rename, .comment => true,
                    // Database retirement drains active owners through the
                    // coordinated scope-retirement path.
                    else => false,
                },
                .namespace => switch (mutation.action) {
                    .create, .rename, .comment, .drop => true,
                    else => false,
                },
                .tablespace => switch (mutation.action) {
                    .create, .rename, .drop => true,
                    else => false,
                },
                else => false,
            };
        }

        fn supportsPreparedCatalogMutation(
            mutation: @import("antfly_local_sources").system_catalog_domain.Mutation,
            view: ?@import("../system_catalog/views.zig").Mutation,
            relation_action: ?@import("antfly_local_sources").system_catalog_domain.Action,
        ) bool {
            if (relation_action) |action| return view == null and mutation.kind == .table and mutation.action == action;
            if (mutation.kind != .view) return supportsOrdinaryCatalogMutation(mutation);
            const change = (view orelse return false).operation;
            return switch (change) {
                .publish => |publish| publish.definition.requiredFormat() < 3 or
                    Catalog.table_topology_version >= topology_protocol.sql_document_view_indexes_version,
                .rename => true,
                // Cascading drops can retire a dependent materialized view's
                // physical backing, which needs shard retirement.
                .drop => |drop| !drop.materialized and !drop.cascade,
            };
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

        fn mutateSqlCompletion(session: *CatalogMutation, a: std.mem.Allocator, request: operation.RequestContext, input: @import("../system_catalog/server_call.zig").Call) ![]u8 {
            if (!request.fk_generation_publication_authority) return error.Forbidden;
            try session.ensureSubmissionDecoder(request, topology_protocol.sql_completion_admission_version);
            return @import("../system_catalog/operations.zig").callSqlCompletion(session, a, request, input);
        }

        fn mutateFkInitialCreate(session: *CatalogMutation, a: std.mem.Allocator, request: operation.RequestContext, command: @import("fk_generation_publication.zig").InitialCommand) ![]u8 {
            if (!request.fk_generation_publication_authority) return error.Forbidden;
            try command.validateShape();
            if (command.plan) |plan| {
                // Native unlogged children use the same boot-pinned private
                // publication as Raft. The common preflight verifies the
                // registered owner and descriptor before reserving the name.
                if (plan.child.sql_persistence) |descriptor| {
                    if (descriptor.kind != .unlogged or plan.child_ranges.len != 1) return error.UnsupportedOperation;
                }
                if (plan.retirement_scope != .hosted_store or
                    plan.partition_parent or plan.partition_birth != null or plan.creation_copy != null or
                    plan.counter_effects != null or plan.support_pending or plan.historical_reference_coverage)
                    return error.UnsupportedOperation;
            }
            const bytes = try std.json.Stringify.valueAlloc(a, command, .{});
            defer a.free(bytes);
            if (bytes.len > @import("fk_generation_publication.zig").max_bytes) return error.CatalogCommandTooLarge;
            const required = try service.transitionRequiredCoordinatedDecoderVersion(a, .{ .apply_fk_initial_create = bytes });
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
                return operations.mutateFkInitialCreate(session, a, request, command) catch |err| {
                    if (err != error.MetadataMutationNotApplied or attempt + 1 == max_attempts) return err;
                    if (request.sql_completion_submission) |observed| observed.* = previously_submitted;
                    continue;
                };
            }
            unreachable;
        }

        fn submitBackupRestore(session: *CatalogMutation, a: std.mem.Allocator, request: operation.RequestContext, input: @import("../system_catalog/server_call.zig").Call) ![]u8 {
            if (!request.setting_admin) return error.Forbidden;
            session.restore_control = input == .restore_coordinator_apply or input == .restore_coordinator_ack;
            // Mutations condition their proposal on a current catalog prefix.
            try session.ensureTableDefinitionReadWithContext(request);
            return @import("../system_catalog/operations.zig").callBackupRestore(session, a, request, input);
        }

        fn submitRestoreWorker(session: *CatalogMutation, a: std.mem.Allocator, request: operation.RequestContext, input: @import("../system_catalog/server_call.zig").RestoreWorkerMutation) ![]u8 {
            if (!request.setting_admin) return error.Forbidden;
            session.restore_control = true;
            session.restore_worker = input.owner;
            try session.ensureTableDefinitionReadWithContext(request);
            return @import("restore_coordinator_control.zig").apply(session, a, input.command_json, request, input.progress_only);
        }

        fn readPublication(raw: *anyopaque, a: std.mem.Allocator, database: changefeed_control.Digest, name: []const u8, request: operation.RequestContext) !?std.json.Parsed(pg_publication.Record) {
            var session = CatalogMutation.init(@ptrCast(@alignCast(raw)), request);
            return pg_publication.readOnService(&session, a, database, name, request);
        }

        fn mutatePublication(raw: *anyopaque, a: std.mem.Allocator, write: pg_publication.Write, request: operation.RequestContext) !void {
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
            var peers: PressurePeerSource = .{ .snapshot = &admin_view, .credentials = credentials, .transport = session.group.peer.transport };
            const observation = try changefeed_pressure.probe(source, .{ .ptr = &peers, .read_fn = PressurePeerSource.read }, &peers, a, state, now, request) orelse return;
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

        fn systemCatalog(raw: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, unbound: @import("../system_catalog/server_call.zig").Call) ![]u8 {
            const reads = @import("../system_catalog/replicated_reads.zig");
            const operations = @import("../system_catalog/operations.zig");
            const self: *Group = @ptrCast(@alignCast(raw));
            const input = try unbound.requireCommandFence(request.sql_command_fence);
            var session = CatalogMutation.init(self, request);
            switch (input) {
                .snapshot => return operations.snapshotJson(&session, a, request),
                .lake_source_owner_read, .lake_index_lifecycle_read, .lake_index_lifecycle_work => return operations.callLakeIndex(&session, a, request, input),
                .lake_index_lifecycle_mutate => return retryUnapplied(&session, request, operations.callLakeIndex, .{ a, request, input }),
                .restore_worker_apply => |command| return retryUnapplied(&session, request, submitRestoreWorker, .{ a, request, command }),
                .sql_lock_read, .sql_lock_mutate => return retryAtCut(&session, request, callSqlLockAuthority, .{ a, request, input }, self.peer.io),
                .sql_lock_outcome => return operations.callSqlLockAuthority(&session, a, request, input),
                .sql_completion_ready, .sql_completion_reference => return operations.callSqlCompletion(&session, a, request, input),
                // A prefix mismatch proves this proposal was never applied.
                // Preserve unknown outcomes for the issuer's durable outbox.
                .sql_completion_reference_mutate => return retryUnapplied(&session, request, mutateSqlCompletion, .{ a, request, input }),
                .fk_publication_completion => |query| return operations.fkPublicationCompletionJson(&session, a, request, query),
                .sql_restore_progress, .sql_restore_reserve => return retryUnapplied(&session, request, operations.callSqlRestore, .{ a, request, input }),
                .sql_prepared_mutate => return retryUnapplied(&session, request, operations.callSqlPrepared, .{ a, request, input }) catch |err| {
                    if (comptime @import("builtin").mode == .debug) {
                        const Diagnostics = struct {
                            var reported: std.atomic.Value(bool) = .init(false);
                        };
                        if (!Diagnostics.reported.swap(true, .monotonic))
                            std.debug.print("QuePaxa SQL prepared mutation failed operation={s} err={s}\n", .{ @tagName(input.sql_prepared_mutate.operation), @errorName(err) });
                    }
                    return err;
                },
                .sql_prepared_read, .sql_prepared_outcome => return operations.callSqlPrepared(&session, a, request, input),
                .query_population_prepare => |prepare| return operations.prepareQueryPopulation(&session, a, request, prepare, .require_active),
                .sql_population_lineage => |scope| return operations.sqlPopulationLineage(&session, a, request, scope),
                .sql_snapshot_cohort => |scope| return operations.sqlSnapshotCohort(&session, a, request, scope),
                .sql_publication_capture_work => |work| return operations.sqlPublicationCaptureWork(&session, a, request, work),
                .setting_snapshot => |scope| return operations.settingSnapshotJson(&session, a, request, scope),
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
                .mutate => |mutation| {
                    if (!supportsOrdinaryCatalogMutation(mutation.mutation)) return error.UnsupportedOperation;
                    return retryUnapplied(&session, request, operations.mutate, .{ a, request, mutation });
                },
                .sql_catalog_prepare => |prepare| {
                    if (!supportsPreparedCatalogMutation(prepare.request.mutation, if (prepare.view) |view| view.mutation else null, if (prepare.relation) |relation| relation.action() else null)) return error.UnsupportedOperation;
                    return operations.prepareSqlCatalog(&session, a, request, prepare);
                },
                .sql_catalog_mutate => |command| {
                    if (!supportsPreparedCatalogMutation(command.mutation, command.sql_view, if (command.sql_relation) |relation| relation.action() else null)) return error.UnsupportedOperation;
                    return retryUnapplied(&session, request, operations.mutateSqlCatalog, .{ a, request, command });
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
                .sql_relation_boot_read, .sql_relation_lifetime_page => return operations.readSqlRelationBoot(&session, a, request, input),
                .sql_relation_boot_submit => |bytes| return retryUnapplied(&session, request, @import("sql/relation_lifecycle/boot_service.zig").submit, .{ a, request, bytes }),
                .store_root_enroll => {
                    if (!request.setting_admin) return error.Forbidden;
                    try input.store_root_enroll.validate();
                    try session.ensureCatalogDecoderActivation(request, topology_protocol.store_root_enrollment_version);
                    return retryUnapplied(&session, request, operations.storeRootMutation, .{ a, request, input });
                },
                .store_root_enrollment_status => |identity| return operations.storeRootEnrollmentStatus(&session, a, request, identity),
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
                .fk_initial_create_prepare => |prepare| return operations.prepareFkInitialCreate(&session, a, request, prepare),
                .fk_initial_create_begin => |plan| return mutateFkInitialCreate(&session, a, request, .{
                    .catalog_coverage = plan.catalog_coverage,
                    .plan_id = plan.id,
                    .child_table_id = plan.child.table_id,
                    .expected_revision = 0,
                    .action = .begin,
                    .plan = plan,
                }),
                .fk_initial_create_mutate => |command| {
                    if (command.action == .begin) return error.UnsupportedOperation;
                    return mutateFkInitialCreate(&session, a, request, command.*);
                },
                .fk_generation_publication_begin => |plan| {
                    if (!request.fk_generation_publication_authority) return error.Forbidden;
                    // This profile implements the relational shard source controls.
                    if (plan.sql_drop == null or plan.table_retirement != null or plan.isDocumentSource()) return error.UnsupportedOperation;
                    try session.ensureCatalogDecoderActivation(request, topology_protocol.sql_drop_generation_version);
                    return operations.mutateFkGenerationPublication(&session, a, request, .{
                        .plan_id = plan.id,
                        .child_table_id = plan.child_before.table_id,
                        .expected_revision = 0,
                        .action = .begin,
                        .plan = plan,
                        .catalog_coverage = plan.catalog_coverage,
                    });
                },
                .fk_generation_publication_mutate => |command| {
                    if (command.action == .begin) return error.UnsupportedOperation;
                    return operations.mutateFkGenerationPublication(&session, a, request, command);
                },
                else => {},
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
            try runRequest(void, self, request, quorum, .{ self, required });
            const cfg = self.peer.log.config;
            return reads.project(self.store, a, cfg.group, cfg.incarnation, request, input);
        }

        fn createTable(raw: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, name: []const u8, definition: tables.CreateTableRequest) !void {
            var session = CatalogMutation.init(@ptrCast(@alignCast(raw)), request);
            return retryUnapplied(&session, request, topology.create, .{ a, request, name, definition });
        }

        fn dropTable(raw: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, name: []const u8) !topology.DropResult {
            var session = CatalogMutation.init(@ptrCast(@alignCast(raw)), request);
            return retryUnapplied(&session, request, topology.drop, .{ a, request, name });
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
            if ((try store.getTableTransitionFence(session.metadata_group_id, table.table_id)).active()) return error.TableTransitionActive;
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

        fn replaceTableDefinition(raw: *anyopaque, request: operation.RequestContext, expected: manager.TableRecord, replacement: manager.TableRecord) !api.CatalogMutationStamp {
            var session = CatalogMutation.init(@ptrCast(@alignCast(raw)), request);
            return http.AdminSource.replaceTableDefinitionOnServiceStamped(&session, expected, replacement);
        }

        fn mutateSchema(raw: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, name: []const u8, mode: tables.SchemaMutationMode, body: []const u8, expected_version: ?u32) !tables.SchemaMutationResult {
            var session = CatalogMutation.init(@ptrCast(@alignCast(raw)), request);
            return http.AdminSource.mutateSchemaOnService(&session, a, name, mode, body, expected_version);
        }

        fn upsertSchemaProgressBatch(raw: *anyopaque, request: operation.RequestContext, records: []const manager.SchemaProgressRecord) !void {
            var session = CatalogMutation.init(@ptrCast(@alignCast(raw)), request);
            try session.ensureTableDefinitionReadWithContext(request);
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
            return http.AdminSource.mutateIndexOnService(&session, a, table_name, index_name, definition);
        }

        fn storeDecoderReadiness(comptime required_version: u16) *const fn (*anyopaque, operation.RequestContext) anyerror!api.StoreDecoderReadiness {
            return struct {
                fn call(raw: *anyopaque, request: operation.RequestContext) !api.StoreDecoderReadiness {
                    const self: *Group = @ptrCast(@alignCast(raw));
                    var session = CatalogMutation.init(self, request);
                    try session.ensureLinearizableReadWithContext(request);
                    return .{ .activated_version = try session.ensureDecoderActivation(required_version) };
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
            result: ?api.AdminSnapshot = null,

            pub fn open(self: *@This(), index: u64) !void {
                const cfg = self.group.peer.log.config;
                try self.group.store.requireMetadataIncarnation(cfg.group, cfg.incarnation);
                // The outer request waiter polls cancellation. Under the
                // replica mutex enforce the deadline without calling worker
                // cancellation hooks that may acquire other storage locks.
                var capture_budget = self.budget;
                capture_budget.cancellation = .none;
                self.result = try api.captureSnapshotProjection(self.group.peer.alloc, try activatedSnapshotSource(self.group, index), capture_budget);
            }
        };

        fn captureCatalog(self: *Group, capture: anytype) !Catalog.ReadCut {
            return self.captureReadCut(capture) catch |err| return readAvailabilityError(err);
        }

        fn linearizableAdminSnapshot(raw: *anyopaque, request: operation.RequestContext) !api.AdminSnapshot {
            const self: *Group = @ptrCast(@alignCast(raw));
            return adminSnapshotAtCut(self, request, null);
        }

        fn adminSnapshotAtCut(self: *Group, request: operation.RequestContext, cut: ?*?Catalog.ReadCut) !api.AdminSnapshot {
            var capture: AdminCapture = .{ .group = self, .budget = try budget(request) };
            errdefer if (capture.result) |*owned| freeAdminSnapshot(self, owned);
            const observed = try runRequest(Catalog.ReadCut, self, request, captureCatalog, .{ self, &capture });
            const result = &capture.result.?;
            try api.finishSnapshot(self.peer.alloc, result, capture.budget);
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
            .control_snapshot = Adapter.adminSnapshot,
            .linearizable_snapshot = Adapter.linearizableAdminSnapshot,
            .ensure_store_root_readiness = Adapter.storeDecoderReadiness(topology_protocol.privacy_version),
            .ensure_store_root_signing_readiness = Adapter.storeDecoderReadiness(topology_protocol.store_root_signing_decoder_version),
            .ensure_schema_reader_readiness = Adapter.storeDecoderReadiness(topology_protocol.clock_defaults_reader_version),
            .free_admin_snapshot = Adapter.freeAdminSnapshot,
            .table_routing_snapshot = Adapter.observedTableSnapshot,
            .privacy_policy_binding = Adapter.privacyPolicyBinding,
            .routing_snapshot = Adapter.observedRoutingSnapshot,
            .linearizable_routing_snapshot = Adapter.routingSnapshot,
            .linearizable_table_routing_snapshot = Adapter.tableSnapshot,
            .linearizable_table_projection = Adapter.tableProjection,
            .linearizable_routing_token = Adapter.token,
            .free_routing_snapshot = Adapter.freeSnapshot,
            .owner_readiness = Adapter.ownerReadiness,
            .decision_admission = Adapter.decisionAdmission,
            .validate_publication = Adapter.validatePublication,
            .validate_table_publication = Adapter.validateTablePublication,
            .create_table_with_context = Adapter.createTable,
            .request_merge = Adapter.requestMerge,
            .drop_table_exact_with_context = Adapter.dropTable,
            .replace_table_definition_stamped_with_context = Adapter.replaceTableDefinition,
            .update_schema = Adapter.updateSchema,
            .mutate_schema_with_context = Adapter.mutateSchema,
            .mutate_index_with_context = Adapter.mutateIndex,
        };
    };
    return .{ .ptr = group, .vtable = &Dispatch.methods, .quorum_ranked_sql = group.ranked_sql != null, .changefeeds = .{
        .ptr = group,
        .read_fn = Adapter.readChangefeed,
        .mutate_fn = Adapter.mutateChangefeed,
        .authority_fn = Adapter.changefeedAuthority,
    } };
}

pub fn expireChangefeeds(group: anytype, owner: WorkToken, now: u64, after: ?changefeed_control.Id, request: operation.RequestContext) !?changefeed_control.Id {
    const Mutation = AdapterFor(@TypeOf(group.*)).CatalogMutation;
    var session = Mutation.init(group, request);
    session.changefeed_worker = owner;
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

const PressurePeerSource = struct {
    const grant = @import("../api/history_grant_operations.zig");
    const Observation = @import("antfly_local_sources").api_local_table_writes.table_write_source.history_consumer.GrantObservation;

    snapshot: *const api.AdminSnapshot,
    credentials: @import("../api/internal_service_auth.zig").Config,
    transport: @import("../common/http/mod.zig").RequestExecutor,

    pub fn probeGroup(self: *const @This(), group_id: u64) bool {
        for (self.snapshot.placement_intents) |placement| {
            if (servingPlacement(placement, group_id)) return true;
        }
        return false;
    }

    fn servingPlacement(intent: @import("../raft/reconciler.zig").PlacementIntent, group: u64) bool {
        return intent.record.group_id == group and intent.record.bootstrap_mode == .quepaxa_genesis and
            intent.serving_state == .serving and intent.record.metadata_version != 0;
    }

    fn read(raw: *anyopaque, a: std.mem.Allocator, fence: api.CatalogRouteFence, name: []const u8, input: grant.Request, request: operation.RequestContext) !Observation {
        const self: *@This() = @ptrCast(@alignCast(raw));
        var client = @import("../api/http_client.zig").ApiHttpClient.init(a, self.transport);
        _ = client.withInternalServiceAuth(self.credentials.secret, self.credentials.issuer);
        const group = fence.route.group_id;
        for (self.snapshot.placement_intents) |placement| {
            if (!servingPlacement(placement, group)) continue;
            for (self.snapshot.stores) |store| {
                if (store.store_id != placement.store_id or store.node_id != placement.record.local_node_id) continue;
                if (!store.live or store.api_url.len == 0) break;
                try request.ensureActive();
                const attempt = try request.platformDeadline();
                var bounded = attempt;
                const now = @import("antfly_platform").time.monotonicNs();
                // Leave room for the other voters and the fenced reset when
                // one data server is busy appending or compacting history.
                bounded.deadline_ns = @min(attempt.deadline_ns orelse std.math.maxInt(u64), now +| std.time.ns_per_s);
                return client.fetchGroupHistoryGrant(store.api_url, group, name, input, fence, bounded) catch |err| switch (err) {
                    error.ReadUnavailable, error.DeadlineExceeded => break,
                    else => return err,
                };
            }
        }
        return error.NoPressureReadTarget;
    }
};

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
    session.changefeed_worker = owner;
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

pub fn pgPublications(group: anytype) pg_publication.Port {
    const Adapter = AdapterFor(@TypeOf(group.*));
    return .{ .ptr = group, .read = Adapter.readPublication, .mutate = Adapter.mutatePublication };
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
        .free_admin_snapshot = Adapter.freeAdminSnapshot,
        .catalog_identity = Adapter.catalogIdentity,
        .routing_snapshot = Adapter.observedRoutingSnapshot,
        .linearizable_routing_snapshot = Adapter.deadlineRoutingSnapshot,
        .table_routing_snapshot = Adapter.observedTableSnapshot,
        .linearizable_table_routing_snapshot = Adapter.observedTableSnapshot,
        .free_routing_snapshot = Adapter.freeSnapshot,
        .sql_relation_boot = Adapter.sqlRelationBoot,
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
        .admin_snapshot = Adapter.adminSnapshot,
        .control_snapshot = Adapter.adminSnapshot,
        .linearizable_snapshot = Adapter.optionalAdminSnapshot,
        .free_admin_snapshot = Adapter.freeAdminSnapshot,
        .native_owner_data_uri = Adapter.nativeOwnerDataUri,
        .routing_snapshot = Adapter.observedRoutingSnapshot,
        .linearizable_routing_snapshot = Adapter.deadlineRoutingSnapshot,
        .free_routing_snapshot = Adapter.freeSnapshot,
        .get_restore_staging = Adapter.getRestoreStaging,
        .get_restore_staging_progress = Adapter.getRestoreStagingProgress,
        .get_restore_staging_receipt = Adapter.getRestoreStagingReceipt,
        .get_restore_staging_authority = Adapter.getRestoreStagingAuthority,
    } };
}
