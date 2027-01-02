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

//! Publication capture, prepared receipts and subscriber delivery all
//! resolve the same shard worker. Routing never substitutes for the
//! destination's assignment, namespace or publication checks.
const std = @import("std");
const api_operation = @import("antfly_local_sources").api_operation;
const ApiHttpServer = @import("antfly_source_root").antfly_sources.http_server.ApiHttpServer;
const metadata_api = @import("../metadata/api.zig");
const http_common = @import("../raft/transport/http_common.zig");
const table_router = @import("table_router.zig");
const wire = @import("logical_replication_capture_worker.zig");
const ReplicationReceipts = @import("replication_source_apply_attestation.zig");

pub fn coordinator(server: *ApiHttpServer) wire.Driver {
    return .{ .ptr = server, .methods = .{ .execute = routedPublicationCapture, .collect = routedPublicationCollection } };
}

fn routedPublicationCapture(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, request: wire.Capture.Request, input: api_operation.RequestContext) !wire.Receipt {
    const self: *ApiHttpServer = @ptrCast(@alignCast(ptr));
    return routedPublicationOwnerControl(self, a, table, .capture, request, input);
}

fn routedPublicationCollection(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, request: wire.Publisher.GcPermission, input: api_operation.RequestContext) !wire.Proofs.CollectionReceipt {
    const self: *ApiHttpServer = @ptrCast(@alignCast(ptr));
    return routedPublicationOwnerControl(self, a, table, .collection, request, input);
}

pub fn routedPublicationOutboxPage(self: *ApiHttpServer, a: std.mem.Allocator, request: wire.OutboxPageRequest, input: api_operation.RequestContext) ![]u8 {
    if (!input.setting_admin) return error.Forbidden;
    try request.access.validate();
    try wire.OutboxPage.validatePageWireBudget(request.max_bytes);
    return routedPublicationOwnerControl(self, a, request.access.table_name, .outbox_page, request, input);
}

fn routedPublicationOwnerControl(self: *ApiHttpServer, a: std.mem.Allocator, table: []const u8, comptime kind: wire.OwnerOperation, request: kind.Input(), input: api_operation.RequestContext) !kind.Result() {
    const context = try wire.receiptContext(input);
    try context.ensureActive();
    const group = switch (kind) {
        .capture => try wire.ownerGroup(request),
        .collection => request.debt.reference.group_id,
        .outbox_page => request.access.reference.group_id,
    };
    if (self.cfg.deployment_mode == .standalone) {
        if (kind != .capture) return error.UnsupportedOperation;
        const driver = self.cfg.publication_capture_driver orelse return error.GroupLeaderUnavailable;
        return driver.control(.capture, a, table, request, context);
    }
    var fallback = table_router.CatalogBackedGroupRouter.init(self.catalogSource(), self.localSessionNodeId());
    const selected: table_router.HostedGroupRouter = self.cfg.catalog_worker_router orelse (self.cfg.session_router orelse fallback.router());
    const router = selected.withBudget(.{
        .clock = .{ .deadline_ns = context.deadline_ns, .cancellation = context.cancellation },
        .cancellation = context.cancellation,
    });
    var route = (try table_router.resolveGroupRoute(a, self.catalogSource(), router, group, .prefer_leader)) orelse return error.GroupLeaderUnavailable;
    defer route.deinit(a);
    switch (route) {
        .local => {
            const driver = self.cfg.publication_capture_driver orelse return error.GroupLeaderUnavailable;
            return driver.control(kind, a, table, request, context);
        },
        .remote => |remote| {
            const owner: wire.RemoteOwner = .{
                .executor = self.cfg.session_executor orelse return error.HttpExecutorUnavailable,
                .secret = self.cfg.internal_service_secret,
                .issuer = self.cfg.internal_service_issuer,
            };
            return owner.call(a, remote.base_uri, group, table, kind, request, context);
        },
    }
}

/// Resolve the current assignment using the exact route captured by the
/// transaction. Store the deadline before any discovery call. The caller
/// owns the remote URI and releases it with GroupRoute.deinit.
pub fn participant(self: *ApiHttpServer, a: std.mem.Allocator, fence: metadata_api.CatalogRouteFence, context: api_operation.RequestContext) !table_router.GroupRoute {
    try context.ensureActive();
    try fence.validate();
    if (self.cfg.session_executor != null and fence.route.execution == .replicated) {
        if (try self.source.linearizableSnapshot(context)) |observed| {
            var snapshot = observed;
            defer self.source.freeAdminSnapshot(&snapshot);
            var client = try self.internalDataClient(a);
            if (try @import("../metadata/quepaxa_shard_work.zig").resolvePublicOwner(a, &snapshot, fence.table_id, fence.route.group_id, &client, context)) |owner| {
                return .{ .remote = .{ .node_id = owner.work.placement.node, .base_uri = @constCast(owner.uri) } };
            }
        }
    }
    const catalog = self.catalogSource();
    var fallback = table_router.CatalogBackedGroupRouter.init(catalog, self.localSessionNodeId());
    const selected = self.cfg.catalog_worker_router orelse self.cfg.session_router orelse fallback.router();
    const router = selected.withBudget(.{ .clock = .{ .deadline_ns = context.deadline_ns, .io = context.deadline_io, .cancellation = context.cancellation }, .cancellation = context.cancellation });
    return try table_router.resolveCapturedGroupRoute(a, catalog, router, fence, .prefer_leader) orelse error.GroupLeaderUnavailable;
}

pub fn routedPreparedPublicationReceipt(self: *ApiHttpServer, a: std.mem.Allocator, table: []const u8, fence: metadata_api.CatalogRouteFence, comptime kind: wire.ReceiptKind, request: anytype, input: api_operation.RequestContext) !kind.Result() {
    const capacity = kind == .capacity;
    const demand = if (capacity) request.demand else request;
    if (demand.owner_group_id != fence.route.group_id) return error.IdentityNamespaceMismatch;
    const context = try wire.receiptContext(input);
    try context.ensureActive();
    var route = try participant(self, a, fence, context);
    defer route.deinit(a);
    switch (route) {
        .local => {
            const driver = self.cfg.publication_capture_driver orelse return error.GroupLeaderUnavailable;
            return driver.observe(kind, a, table, request, context);
        },
        .remote => |remote| return fetchPreparedPublicationReceipt(self, a, remote.base_uri, table, kind, request, context),
    }
}

pub fn routedReplicationReceipt(self: *ApiHttpServer, a: std.mem.Allocator, table: []const u8, fence: metadata_api.CatalogRouteFence, request: ReplicationReceipts.Request, input: api_operation.RequestContext) !?ReplicationReceipts.Observation {
    if (!input.setting_admin) return error.Forbidden;
    try request.validate();
    const permit = request.permit();
    const namespace = fence.route.identity_namespace;
    if (fence.route.execution != .replicated or permit.owner_group_id != fence.route.group_id or
        permit.semantic.metadata_group != fence.metadata_group_id or permit.topology_epoch != fence.topology_epoch or
        fence.metadata_incarnation == null or !std.mem.eql(u8, &permit.semantic.metadata_incarnation, &fence.metadata_incarnation.?) or
        !permit.namespace.eql(.{ .table_id = namespace.table_id, .shard_id = namespace.shard_id, .range_id = namespace.range_id }))
        return error.IdentityNamespaceMismatch;
    const context = try wire.receiptContext(input);
    var route = try participant(self, a, fence, context);
    defer route.deinit(a);
    const observed = switch (route) {
        .local => blk: {
            const driver = self.cfg.replication_receipt_driver orelse return error.GroupLeaderUnavailable;
            break :blk try driver.observation(a, table, request, context);
        },
        .remote => |remote| try fetchRemoteReplicationReceipt(self, a, remote.base_uri, table, request, context),
    };
    if (observed) |receipt| try receipt.requireRequest(request);
    return observed;
}

fn fetchPreparedPublicationReceipt(self: *ApiHttpServer, a: std.mem.Allocator, uri: []const u8, table: []const u8, comptime kind: wire.ReceiptKind, request: anytype, context: api_operation.RequestContext) !kind.Result() {
    const capacity = kind == .capacity;
    const group = if (capacity) request.demand.owner_group_id else request.owner_group_id;
    var client = try self.internalDataClient(a);
    var cancellation = http_common.RequestCancellation.fromToken(context.cancellation);
    const timeout = @min(wire.max_budget_ms, (try context.remainingTimeoutMs()) orelse wire.max_budget_ms);
    if (timeout == 0) return error.DeadlineExceeded;
    const result = try client.fetchGroupControlReceipt(kind.Result(), uri, group, table, kind.suffix(), if (capacity) wire.max_capacity_request_bytes else wire.max_outbox_request_bytes, request, timeout, &cancellation);
    try kind.requireLiveEncoding(result);
    return result;
}

fn fetchRemoteReplicationReceipt(self: *ApiHttpServer, a: std.mem.Allocator, uri: []const u8, table: []const u8, request: ReplicationReceipts.Request, context: api_operation.RequestContext) !?ReplicationReceipts.Observation {
    var client = try self.internalDataClient(a);
    var cancellation = http_common.RequestCancellation.fromToken(context.cancellation);
    const timeout = @min(wire.max_budget_ms, (try context.remainingTimeoutMs()) orelse wire.max_budget_ms);
    if (timeout == 0) return error.DeadlineExceeded;
    return client.fetchGroupControlReceipt(?ReplicationReceipts.Observation, uri, request.permit().owner_group_id, table, ReplicationReceipts.route_suffix, ReplicationReceipts.max_request_bytes, request, timeout, &cancellation) catch |err| switch (err) {
        error.InvalidLogicalCaptureControl => error.InvalidReplicationCutoverIntent,
        error.LogicalCaptureControlChanged => error.ReplicationCutoverAuthorityLost,
        else => err,
    };
}
