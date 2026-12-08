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
const http = @import("http_server.zig");
const operation = @import("antfly_local_sources").api_operation;
const RoutingBudget = @import("../api/table_catalog.zig").RoutingBudget;
const topology = @import("table_topology_mutations.zig");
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
                return self.group.store.captureTableCreateGeneration(a, self.group.peer.log.config.group, table_id);
            }

            pub fn captureTableDropAdmission(self: *@This(), a: std.mem.Allocator, name: []const u8) !service.TableDropAdmission {
                var projected = (try self.group.store.captureTableDropProjection(a, self.group.peer.log.config.group, name)) orelse return error.TableNotFound;
                defer projected.deinit(a);
                if (projected.fence.active()) return error.TableTransitionActive;
                if (projected.extension_owned) return error.ExtensionOwnedObject;
                const expected_name = try a.dupe(u8, projected.table.name);
                const range_group_ids = projected.range_group_ids;
                projected.range_group_ids = &.{};
                return .{
                    .table_id = projected.table.table_id,
                    .expected_name = expected_name,
                    .expected_transition_generation = projected.fence.generation,
                    .range_membership = projected.fence.membership(projected.table.table_id),
                    .range_group_ids = range_group_ids,
                };
            }

            pub fn verifyTableCreateProjection(self: *@This(), a: std.mem.Allocator, table: manager.TableRecord, ranges: []const manager.RangeRecord) !void {
                return self.group.store.verifyTableCreateProjectionExact(a, self.group.peer.log.config.group, table, ranges);
            }

            pub fn verifyTableDropProjection(self: *@This(), a: std.mem.Allocator, table_id: u64) !void {
                if (try self.group.store.getTable(a, self.group.peer.log.config.group, table_id)) |row| {
                    manager.freeTable(a, row);
                    return error.TableTransitionActive;
                }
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
        fn adminSnapshot(_: *anyopaque) !api.AdminSnapshot {
            return error.UnsupportedOperation;
        }
        fn freeAdminSnapshot(_: *anyopaque, _: *api.AdminSnapshot) void {}
    };
    return .{ .ptr = group, .vtable = &.{
        .status = Adapter.status,
        .admin_snapshot = Adapter.adminSnapshot,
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
