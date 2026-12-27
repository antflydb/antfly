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

// SPDX-License-Identifier: Apache-2.0

//! Binds a certified catalog and its assignment to the shared public
//! application. The application drains before its routes and executor close.
const std = @import("std");
const catalog_http = @import("quepaxa_catalog_http.zig");
const catalog_runtime = @import("quepaxa_catalog_runtime.zig");
const restore_jobs = @import("quepaxa_restore_jobs.zig");
const restore_dispatch = @import("restore_dispatch.zig");
const WorkToken = @import("job_state.zig").WorkToken;
const backend = @import("antfly_local_sources").storage_background_runtime;
const hosted_catalog = @import("hosted_catalog.zig");
const Executor = @import("../common/http/std_http_executor.zig").StdHttpExecutor;
const router_mod = @import("../api/table_router.zig");
const http_api = @import("../api/http_server.zig");

pub fn Runtime(comptime Group: type) type {
    return struct {
        const Self = @This();
        const Jobs = restore_jobs.Store(Group);
        const Peer = @import("runtime.zig").MetadataClusterPeer;

        alloc: std.mem.Allocator,
        group: *Group,
        executor: Executor,
        backend_runtime: backend.BackendRuntimeHandle,
        router: router_mod.CatalogBackedGroupRouter,
        issuers: router_mod.CatalogBackedGroupRouter,
        peers: []const Peer,
        app: *hosted_catalog.Application,
        dispatch: restore_jobs.Dispatch = .{},
        catalog_owner: restore_dispatch.Assignment = .{},
        poller: restore_dispatch.Poller = .{},
        attached: bool = false,
        progress: restore_jobs.Progress = .{},

        pub fn open(alloc: std.mem.Allocator, group: *Group, root: []const u8, base: http_api.ApiHttpServerConfig, peers: []const Peer, payloads: *const @import("cdc_payload_store.zig").Binding) !*Self {
            const self = try alloc.create(Self);
            errdefer alloc.destroy(self);
            const catalog = catalog_http.catalogSource(group);
            self.* = .{
                .alloc = alloc,
                .group = group,
                .executor = undefined,
                .backend_runtime = try backend.BackendRuntimeHandle.init(alloc, .{}),
                // This process reaches every storage owner through its data endpoint.
                .router = router_mod.CatalogBackedGroupRouter.init(catalog, 0),
                .issuers = router_mod.CatalogBackedGroupRouter.init(catalog, group.peer.log.config.node),
                .peers = peers,
                .app = undefined,
            };
            errdefer self.backend_runtime.deinit();
            try self.executor.initInPlaceFallible(alloc, hosted_catalog.dataTransport(.{}, false));
            errdefer self.executor.deinit();

            const runtime = self.backend_runtime.runtime;
            const router = self.router.routerWithProjectionWork(projectionWorkRoute);
            const executor = self.executor.executor();
            var cfg = base;
            cfg.deployment_mode = .distributed;
            try self.progress.attach(group.store);
            errdefer self.progress.detach(group.store);
            cfg.stage_independent_table_restores = true;
            self.app = try hosted_catalog.Application.create(alloc, cfg, .{
                .group = group.peer.log.config.group,
                .root = root,
                .storage = .routed,
                .services = .{ .transport = self.executor.cfg, .payloads = payloads },
                .workers = hosted_catalog.Workers.bind(self, .{
                    .owns = ownsCatalogWork,
                    .capture = captureCatalogWork,
                    .restore_current = isCurrent,
                    .restore_capture = capture,
                }, &self.progress.generation, &self.dispatch.ready),
                .catalog = catalog,
                .data_router = router,
                .session_router = self.issuers.withNodeResolver(issuerUri),
                .executor = executor,
                .runtime = runtime,
                .session_host = @import("quepaxa_sessions.zig").host(group),
                .status = catalog_http.catalogStatusSource(group),
            });
            group.query_population_jobs = .{ .ptr = self, .execute = executeQueryPopulationJob };
            return self;
        }

        fn issuerUri(ptr: *anyopaque, a: std.mem.Allocator, node: u64) !?[]u8 {
            const issuers: *router_mod.CatalogBackedGroupRouter = @ptrCast(@alignCast(ptr));
            const self: *Self = @alignCast(@fieldParentPtr("issuers", issuers));
            return hosted_catalog.issuerEndpoint(a, node, self.peers, &self.group.peer.log.config.members, self.router.router());
        }

        pub fn close(self: *Self) void {
            self.catalog_owner.set(null);
            self.dispatch.suspendWork();
            self.group.query_population_jobs = null;
            self.app.drain();
            self.progress.detach(self.group.store);
            self.executor.deinit();
            self.backend_runtime.deinit();
            self.app.destroy();
            self.alloc.destroy(self);
        }

        // A catalog voter has no local shard mount. Resolve the committed
        // projection worker just as a gateway outside the shard roster does.
        fn projectionWorkRoute(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, budget: router_mod.RouteBudget) !?router_mod.GroupRoute {
            const router: *router_mod.CatalogBackedGroupRouter = @ptrCast(@alignCast(ptr));
            const self: *Self = @alignCast(@fieldParentPtr("router", router));
            try budget.check();
            var clock = budget.clock;
            if (budget.cancellation) |token| clock.cancellation = token;
            var snapshot = try router.catalog.adminSnapshotWithBudget(clock);
            defer router.catalog.freeAdminSnapshot(&snapshot);
            const table_id = for (snapshot.ranges) |range| {
                if (range.group_id == group_id) break range.table_id;
            } else return null;
            var client = @import("../api/http_client.zig").ApiHttpClient.init(alloc, self.executor.executor());
            _ = client.withInternalServiceAuth(self.app.writes.internal_service_secret, self.app.writes.internal_service_issuer);
            const owner = (try @import("quepaxa_shard_work.zig").resolvePublicOwner(alloc, &snapshot, table_id, group_id, &client, .{
                .deadline_ns = clock.deadline_ns,
                .deadline_io = clock.io,
                .cancellation = clock.cancellation,
            })) orelse return null;
            return .{ .remote = .{ .node_id = owner.work.placement.node, .base_uri = @constCast(owner.uri) } };
        }

        pub fn lakeResolver(self: *Self) @import("quepaxa_replication_source_worker.zig").LakeResolver {
            return .{ .ptr = self, .resolve = resolveLake };
        }

        fn resolveLake(raw: *anyopaque, a: std.mem.Allocator, request: @import("replication_backfill.zig").ExternalStreamDestination.Request) !@import("../api/lake_source_owner.zig").Options {
            const self: *Self = @ptrCast(@alignCast(raw));
            return self.app.server.lakeStreamOwnerOptions(.{ .allocator = a, .table = request.table, .request = .{ .deadline_ns = request.deadline_ns } });
        }

        pub fn port(self: *Self) catalog_runtime.HostedPort {
            return .{
                .ptr = self,
                .recovery = self.app.recovery(),
                .catalog_features = self.app.features,
                .secret_store = self.app.writes.secret_store,
                .register = register,
                .update = update,
                .available = available,
                .require_current = requireCurrent,
                .native_recovery = .{ .ptr = self, .execute = recoverNative },
            };
        }

        fn recoverNative(ptr: *anyopaque, a: std.mem.Allocator, context: @import("antfly_local_sources").api_operation.RequestContext, request: @import("query_population_job.zig").Request) ![]u8 {
            if (!context.setting_admin) return error.Forbidden;
            if (!request.isNativeRecovery()) return error.UnsupportedOperation;
            try context.ensureActive();
            const self: *Self = @ptrCast(@alignCast(ptr));
            // A cached scheduler assignment may outlive a quorum change.
            // Prove ownership before planning. Publication fences it again.
            _ = capture(ptr, self.dispatch.ready.load(.acquire)) catch |err| switch (err) {
                error.NotLeader => return error.MetadataMutationNotApplied,
                else => return err,
            };
            return self.app.server.executeQueryPopulationJob(a, context, request);
        }

        fn register(ptr: *anyopaque, server: *@import("httpx").Server) !void {
            const self: *Self = @ptrCast(@alignCast(ptr));
            try self.app.register(server, .{ .service_auth = .listener, .probes = false, .agent_mcp = true });
        }

        fn update(ptr: *anyopaque, token: ?WorkToken, stop: *const std.atomic.Value(bool)) void {
            const self: *Self = @ptrCast(@alignCast(ptr));
            if (token == null) self.dispatch.suspendWork();
            self.catalog_owner.set(token);
            self.poller.tick(&self.app.server, stop, prepare, .{ self, token });
        }

        fn prepare(self: *Self, token: ?WorkToken) !bool {
            const current = token orelse return false;
            if (self.dispatch.readyFor(current)) return true;
            self.dispatch.suspendWork();
            try catalog_http.ensureRestoreAdmissionReady(self.group);
            if (!self.attached) {
                try self.app.server.attachReplicatedRestoreJobStore(Jobs.persistence(self.group));
                self.attached = true;
            }
            if (!std.meta.eql(current, try self.group.acquireWork())) return error.NotLeader;
            try self.dispatch.prepare(&self.app.server, current);
            return true;
        }

        fn executeQueryPopulationJob(ptr: *anyopaque, alloc: std.mem.Allocator, context: @import("antfly_local_sources").api_operation.RequestContext, request: @import("query_population_job.zig").Request) ![]u8 {
            const self: *Self = @ptrCast(@alignCast(ptr));
            if (!available(ptr)) return error.NotLeader;
            return self.app.server.executeQueryPopulationJob(alloc, context, request);
        }

        fn isCurrent(ptr: *anyopaque, generation: u64) bool {
            const self: *Self = @ptrCast(@alignCast(ptr));
            // Catalog snapshots can poll cancellation under the replica
            // mutex. Consult the scheduler's generation without reentering it.
            return self.dispatch.current(generation);
        }

        // Cancellation can be polled while a certified read holds the
        // peer lock. Use the scheduler's local assignment for this hint.
        fn ownsCatalogWork(ptr: *anyopaque, group: u64) bool {
            const self: *Self = @ptrCast(@alignCast(ptr));
            const scheduled = self.catalog_owner.get() orelse return false;
            return scheduled.group == group;
        }

        fn captureCatalogWork(ptr: *anyopaque, group: u64, request: @import("antfly_local_sources").api_operation.RequestContext) !WorkToken {
            const self: *Self = @ptrCast(@alignCast(ptr));
            try request.ensureActive();
            const expected = self.catalog_owner.get() orelse return error.NotLeader;
            if (group != expected.group) return error.NotLeader;
            if (request.metadata_work) |scheduled| if (!std.meta.eql(scheduled, expected)) return error.NotLeader;
            const owner = try self.group.acquireWork();
            try request.ensureActive();
            if (!std.meta.eql(owner, expected) or !self.catalog_owner.matches(owner)) return error.NotLeader;
            return owner;
        }

        fn capture(ptr: *anyopaque, generation: u64) !WorkToken {
            const self: *Self = @ptrCast(@alignCast(ptr));
            if (!isCurrent(ptr, generation)) return error.NotLeader;
            const token = try self.group.acquireWork();
            if (token.generation != generation or !isCurrent(ptr, generation) or !self.dispatch.owner.matches(token)) return error.NotLeader;
            return token;
        }

        fn requireCurrent(ptr: *anyopaque) !void {
            const self: *Self = @ptrCast(@alignCast(ptr));
            _ = try capture(ptr, self.dispatch.ready.load(.acquire));
        }

        fn available(ptr: *anyopaque) bool {
            const self: *Self = @ptrCast(@alignCast(ptr));
            return self.dispatch.available();
        }
    };
}
