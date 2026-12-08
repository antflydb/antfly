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
const api = @import("api.zig");
const AdminSnapshotSource = @import("admin_snapshot_source.zig");
const http = @import("http_server.zig");
const operation = @import("antfly_local_sources").api_operation;
const RoutingBudget = @import("../api/table_catalog.zig").RoutingBudget;
const topology = @import("table_topology_mutations.zig");
const topology_projection = @import("table_topology_projection.zig");
const Catalog = @import("quepaxa_catalog.zig");
const tables = @import("../api/tables.zig");
const manager = @import("table_manager.zig");
const storage = @import("storage/mod.zig");
const service = @import("service.zig");
const AppliedCommand = @import("../common/replicated_write.zig").AppliedCommand;

pub fn adminSource(group: anytype) http.AdminSource {
    const Group = @TypeOf(group.*);
    const Adapter = struct {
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
            return runRequest(void, self, request, quorum, .{self});
        }

        fn quorum(self: *Group) !void {
            _ = self.readBarrier() catch |err| switch (err) {
                error.QuorumUnavailable, error.ReadSlotUnavailable, error.PayloadUnavailable, error.ProposalBudgetExhausted, error.ReadApplyBudgetExhausted, error.ConfigurationSealed, error.CatalogGenerationChanged => return error.MetadataSnapshotUnavailable,
                else => return err,
            };
        }

        fn snapshot(self: *Group, name: ?[]const u8, request: operation.RequestContext) !api.CatalogRoutingSnapshot {
            try read(self, request);
            const deadline = (try request.platformDeadline()).deadline_ns;
            const cfg = self.peer.log.config;
            const point = (if (name) |table|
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

        fn routingSnapshot(raw: *anyopaque, request: operation.RequestContext) !api.CatalogRoutingSnapshot {
            return snapshot(@ptrCast(@alignCast(raw)), null, request);
        }

        fn tableSnapshot(raw: *anyopaque, name: []const u8, request: operation.RequestContext) !api.CatalogRoutingSnapshot {
            return snapshot(@ptrCast(@alignCast(raw)), name, request);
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

        const TopologyRequest = struct {
            group: *Group,
            request: operation.RequestContext,
            cut: ?Catalog.ReadCut = null,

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

            pub fn ensureTableTopologyProtocolReadyWithContext(_: *@This(), request: operation.RequestContext, required: u16) !u16 {
                try request.ensureActive();
                if (required > Catalog.table_topology_version) return error.TableTopologyProtocolUpgradeRequired;
                return required;
            }

            pub fn validateTableTopologyProtocolReadinessWithContext(_: *@This(), request: operation.RequestContext, ready: u16) !void {
                try request.ensureActive();
                if (ready > Catalog.table_topology_version) return error.TableTopologyProtocolUpgradeRequired;
            }

            pub fn ensureLinearizableReadWithContext(self: *@This(), request: operation.RequestContext) !void {
                self.cut = runRequest(Catalog.ReadCut, self.group, request, Group.readCut, .{self.group}) catch |err| switch (err) {
                    error.QuorumUnavailable, error.ReadSlotUnavailable, error.PayloadUnavailable, error.ProposalBudgetExhausted, error.ReadApplyBudgetExhausted, error.ConfigurationSealed, error.CatalogGenerationChanged => return error.MetadataSnapshotUnavailable,
                    else => return err,
                };
            }

            pub fn resolveTableCreateIdentity(self: *@This(), initial: u64) !u64 {
                return self.group.store.resolveTableCreateIdentity(self.group.peer.log.config.group, initial);
            }

            pub fn captureTableCreateGeneration(self: *@This(), a: std.mem.Allocator, table_id: u64) !u64 {
                return topology_projection.captureCreateGeneration(self.group.store, a, self.group.peer.log.config.group, table_id);
            }

            pub fn captureTableDropAdmission(self: *@This(), a: std.mem.Allocator, name: []const u8) !topology_projection.DropAdmission {
                return topology_projection.captureDrop(self.group.store, a, self.group.peer.log.config.group, name);
            }

            pub fn verifyTableCreateProjection(self: *@This(), a: std.mem.Allocator, table: manager.TableRecord, ranges: []const manager.RangeRecord) !void {
                return topology_projection.verifyCreate(self.group.store, a, self.group.peer.log.config.group, table, ranges);
            }

            pub fn verifyTableDropProjection(self: *@This(), a: std.mem.Allocator, table_id: u64) !void {
                return topology_projection.verifyDrop(self.group.store, a, self.group.peer.log.config.group, table_id);
            }

            pub fn proposeTransitionCommandWithReceipt(self: *@This(), command: storage.TransitionCommand) !Catalog.CommittedReceipt {
                try self.request.ensureActive();
                const cut = self.cut orelse return error.MetadataSnapshotUnavailable;
                try storage.raft_apply_store.validateTransitionCommandSchemaReaderRequirements(command);
                const required = try service.transitionRequiredCoordinatedDecoderVersion(self.group.peer.alloc, command);
                const activation = try self.group.store.topologyActivation(cut.group);
                if (required > Catalog.table_topology_version or
                    (activation != null and activation.?.version > Catalog.table_topology_version)) return error.TableTopologyProtocolUpgradeRequired;
                const entropy: std.Random.IoSource = .{ .io = self.group.peer.io };
                const id = entropy.interface().int(u128) | 1;
                return runRequest(Catalog.CommittedReceipt, self.group, self.request, Group.proposeAfter, .{ self.group, cut, id, command }) catch |err| switch (err) {
                    error.PrefixChanged => return error.MetadataMutationNotApplied,
                    error.FrameTooLarge, error.MetadataTopologyCommandTooLarge => return error.MetadataTopologyCommandTooLarge,
                    else => return error.MetadataMutationOutcomeUnknown,
                };
            }

            pub fn waitForTransitionAppliedWithContext(self: *@This(), receipt: Catalog.CommittedReceipt, request: operation.RequestContext) !void {
                _ = try runRequest(AppliedCommand, self.group, request, Group.waitForApplied, .{ self.group, receipt });
            }
        };

        fn createTable(raw: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, name: []const u8, definition: tables.CreateTableRequest) !void {
            var session: TopologyRequest = .{ .group = @ptrCast(@alignCast(raw)), .request = request };
            return topology.create(&session, a, request, name, definition);
        }

        fn dropTable(raw: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, name: []const u8) !topology.DropResult {
            var session: TopologyRequest = .{ .group = @ptrCast(@alignCast(raw)), .request = request };
            return topology.drop(&session, a, request, name);
        }

        fn status(_: *anyopaque) !api.MetadataStatus {
            return error.UnsupportedOperation;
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
                    .metrics = .{},
                },
            };
        }

        const AdminCapture = struct {
            group: *Group,
            budget: RoutingBudget,
            result: ?api.AdminSnapshot = null,

            pub fn open(self: *@This(), index: u64) !void {
                const cfg = self.group.peer.log.config;
                try self.group.store.requireMetadataIncarnation(cfg.group, cfg.incarnation);
                self.result = try api.captureSnapshotProjection(self.group.peer.alloc, snapshotSource(self.group, index), self.budget);
            }
        };

        fn captureAdmin(self: *Group, capture: *AdminCapture) !void {
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            _ = self.peer.readSnapshot(self, entropy.interface(), self.max_entries, self.max_rounds, capture) catch |err| switch (err) {
                error.QuorumUnavailable, error.ReadSlotUnavailable, error.PayloadUnavailable, error.ProposalBudgetExhausted, error.ReadApplyBudgetExhausted, error.ConfigurationSealed, error.CatalogGenerationChanged => return error.MetadataSnapshotUnavailable,
                else => return err,
            };
        }

        fn linearizableAdminSnapshot(raw: *anyopaque, request: operation.RequestContext) !api.AdminSnapshot {
            const self: *Group = @ptrCast(@alignCast(raw));
            var capture: AdminCapture = .{ .group = self, .budget = try budget(request) };
            errdefer if (capture.result) |*owned| freeAdminSnapshot(raw, owned);
            try runRequest(void, self, request, captureAdmin, .{ self, &capture });
            const result = &capture.result.?;
            try api.finishSnapshot(self.peer.alloc, result, capture.budget);
            return result.*;
        }

        fn adminSnapshot(raw: *anyopaque) !api.AdminSnapshot {
            return linearizableAdminSnapshot(raw, .{});
        }

        fn freeAdminSnapshot(raw: *anyopaque, owned: *api.AdminSnapshot) void {
            const self: *Group = @ptrCast(@alignCast(raw));
            api.freeSnapshot(self.peer.alloc, snapshotSource(self, 0), owned);
        }
    };
    return .{ .ptr = group, .vtable = &.{
        .status = Adapter.status,
        .admin_snapshot = Adapter.adminSnapshot,
        .linearizable_snapshot = Adapter.linearizableAdminSnapshot,
        .free_admin_snapshot = Adapter.freeAdminSnapshot,
        .linearizable_routing_snapshot = Adapter.routingSnapshot,
        .linearizable_table_routing_snapshot = Adapter.tableSnapshot,
        .linearizable_table_projection = Adapter.tableSnapshot,
        .linearizable_routing_token = Adapter.token,
        .free_routing_snapshot = Adapter.freeSnapshot,
        .owner_readiness = Adapter.ownerReadiness,
        .decision_admission = Adapter.decisionAdmission,
        .create_table_with_context = Adapter.createTable,
        .drop_table_exact_with_context = Adapter.dropTable,
    } };
}
