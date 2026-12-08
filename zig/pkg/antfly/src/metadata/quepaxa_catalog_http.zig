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

//! Authoritative routing reads backed by the hosted QuePaxa catalog.
const std = @import("std");
const api = @import("api.zig");
const http = @import("http_server.zig");
const operation = @import("antfly_local_sources").api_operation;
const RoutingBudget = @import("../api/table_catalog.zig").RoutingBudget;

pub fn routingSource(group: anytype) http.AdminSource {
    const Group = @TypeOf(group.*);
    const Adapter = struct {
        fn read(self: *Group, request: operation.RequestContext) !void {
            try request.ensureActive();
            const io = self.peer.io;
            const remaining = try request.remainingTimeoutMs();
            if (remaining == null and request.cancellation.ptr == null) {
                try quorum(self);
                return;
            }
            const end = if (remaining) |ms| std.Io.Clock.Timestamp.fromNow(io, .{ .clock = .awake, .raw = .fromMilliseconds(ms) }) else null;
            var done: std.Io.Event = .unset;
            var task = try io.concurrent(readTask, .{ self, &done });
            defer task.cancel(io) catch {};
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

        fn readTask(self: *Group, done: *std.Io.Event) anyerror!void {
            defer done.set(self.peer.io);
            return quorum(self);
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
    } };
}
