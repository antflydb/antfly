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

const std = @import("std");
const catalog_http = @import("quepaxa_catalog_http.zig");
const catalog_runtime = @import("quepaxa_catalog_runtime.zig");
const restore_jobs = @import("quepaxa_restore_jobs.zig");
const WorkToken = @import("job_state.zig").WorkToken;
const backend = @import("antfly_local_sources").storage_background_runtime;
const kernel = @import("../api/kernel_bridge.zig");
const Executor = @import("../raft/transport/std_http_executor.zig").StdHttpExecutor;
const router_mod = @import("../api/table_router.zig");
const http_api = @import("../api/http_server.zig");
const ReadSource = @import("../api/table_reads.zig").HostedProvisionedTableReadSource;
const WriteSource = @import("../api/table_writes.zig").HostedProvisionedTableWriteSource;

pub fn Runtime(comptime Group: type) type {
    return struct {
        const Self = @This();
        const Jobs = restore_jobs.Store(Group);

        alloc: std.mem.Allocator,
        group: *Group,
        executor: Executor,
        backend_runtime: backend.BackendRuntimeHandle,
        router: router_mod.CatalogBackedGroupRouter,
        reads: ReadSource,
        writes: WriteSource,
        api: kernel.ApiHttpServer,
        handler: kernel.HttpxHandler,
        active_generation: std.atomic.Value(u64) = .init(0),
        ready_generation: std.atomic.Value(u64) = .init(0),
        prepared_generation: u64 = 0,
        subscription_generation: std.atomic.Value(u64) = .init(0),
        attached: bool = false,
        progress: restore_jobs.Progress = .{},

        pub fn open(alloc: std.mem.Allocator, group: *Group, root: []const u8, base: http_api.ApiHttpServerConfig) !*Self {
            const self = try alloc.create(Self);
            errdefer alloc.destroy(self);
            const catalog = catalog_http.catalogSource(group);
            const status = catalog_http.restoreStatusSource(group);
            self.* = .{
                .alloc = alloc,
                .group = group,
                .executor = undefined,
                .backend_runtime = try backend.BackendRuntimeHandle.init(alloc, .{}),
                // This process reaches every storage owner through its data endpoint.
                .router = router_mod.CatalogBackedGroupRouter.init(catalog, 0),
                .reads = undefined,
                .writes = undefined,
                .api = undefined,
                .handler = undefined,
            };
            errdefer self.backend_runtime.deinit();
            try self.executor.initInPlaceFallible(alloc, .{});
            errdefer self.executor.deinit();

            const runtime = self.backend_runtime.runtime;
            const router = self.router.routerWithProjectionWork(projectionWorkRoute);
            const executor = self.executor.executor();
            self.reads = ReadSource.init(root, catalog, @import("../raft/read_gate.zig").alreadyReadSafeBarrier(), router, executor);
            self.writes = WriteSource.init(root, catalog, router, executor);
            _ = self.reads.withBackendRuntime(runtime);
            _ = self.writes.withBackendRuntime(runtime);
            _ = self.reads.withInternalServiceAuth(base.internal_service_secret, base.internal_service_issuer);
            _ = self.writes.withInternalServiceAuth(base.internal_service_secret, base.internal_service_issuer);
            _ = self.reads.withSecretStore(base.secret_store);
            _ = self.writes.withSecretStore(base.secret_store);
            _ = self.reads.withRemoteContent(base.remote_content);
            _ = self.writes.withRemoteContent(base.remote_content);
            _ = self.writes.withDestinationAuthorization(.{ .manager = base.user_manager, .auth_enabled = base.auth_enabled });

            var cfg = base;
            cfg.deployment_mode = .distributed;
            cfg.privacy_scan_coordinator = true;
            cfg.session_maintenance_local_only = true;
            cfg.prepared_transaction_group_id = group.peer.log.config.group;
            cfg.session_store_path_only = true;
            cfg.session_router = router;
            cfg.session_executor = executor;
            cfg.backend_runtime = runtime;
            cfg.subscription_work = .{ .ptr = self, .capture = captureSubscriptionWork };
            try self.progress.attach(group.store);
            errdefer self.progress.detach(group.store);
            cfg.restore_owner_progress_generation = &self.progress.generation;
            cfg.restore_execution_guard = .{ .ptr = self, .is_current = isCurrent, .capture = capture };
            cfg.restore_validation = .{
                .status = status,
                .factory = @import("../api/restore_catalog.zig").ValidationPort.SourceFactory.hosted(&self.reads, &self.writes),
            };
            self.api = try kernel.ApiHttpServer.initWithConfig(alloc, cfg, status, self.reads.source(), self.writes.source());
            errdefer self.api.deinit();
            self.handler = try kernel.createHandler(&self.api);
            errdefer kernel.deinitHandler(&self.handler);
            try self.handler.initRuntime(alloc);
            group.query_population_jobs = .{ .ptr = self, .execute = executeQueryPopulationJob };
            return self;
        }

        pub fn close(self: *Self) void {
            self.subscription_generation.store(0, .release);
            self.ready_generation.store(0, .release);
            self.active_generation.store(0, .release);
            kernel.deinitHandler(&self.handler);
            self.api.deinit();
            self.progress.detach(self.group.store);
            self.group.query_population_jobs = null;
            self.executor.deinit();
            self.backend_runtime.deinit();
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
            _ = client.withInternalServiceAuth(self.writes.internal_service_secret, self.writes.internal_service_issuer);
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
            return self.api.lakeStreamOwnerOptions(.{ .allocator = a, .table = request.table, .request = .{ .deadline_ns = request.deadline_ns } });
        }

        pub fn port(self: *Self) catalog_runtime.RestorePort {
            return .{ .ptr = self, .register = register, .update = update, .available = available };
        }

        fn register(ptr: *anyopaque, server: *@import("httpx").Server) !void {
            const self: *Self = @ptrCast(@alignCast(ptr));
            try kernel.registerRestoreRoutes(&self.handler, server);
        }

        fn update(ptr: *anyopaque, token: ?WorkToken) !void {
            const self: *Self = @ptrCast(@alignCast(ptr));
            self.subscription_generation.store(if (token) |owner| owner.generation else 0, .release);
            self.api.scheduleSessionMaintenance() catch |err| switch (err) {
                error.Canceled, error.Cancelled => return err,
                else => std.log.debug("QuePaxa subscription scheduling deferred err={s}", .{@errorName(err)}),
            };
            const owner = token orelse {
                self.ready_generation.store(0, .release);
                self.active_generation.store(0, .release);
                return;
            };
            if (self.prepared_generation != owner.generation or self.active_generation.load(.acquire) == 0) {
                try catalog_http.ensureRestoreAdmissionReady(self.group);
            }
            if (!self.attached) {
                try self.api.attachReplicatedRestoreJobStore(Jobs.persistence(self.group));
                self.attached = true;
            }
            if (self.prepared_generation != owner.generation) {
                self.ready_generation.store(0, .release);
                self.active_generation.store(owner.generation, .release);
                errdefer self.active_generation.store(0, .release);
                try self.api.prepareRestoreLeadership(owner.generation);
                self.prepared_generation = owner.generation;
            }
            self.active_generation.store(owner.generation, .release);
            self.ready_generation.store(owner.generation, .release);
            try self.api.pollRestoreJobsOnce();
        }

        fn executeQueryPopulationJob(ptr: *anyopaque, alloc: std.mem.Allocator, context: @import("antfly_local_sources").api_operation.RequestContext, request: @import("query_population_job.zig").Request) ![]u8 {
            const self: *Self = @ptrCast(@alignCast(ptr));
            if (!available(ptr)) return error.NotLeader;
            return self.api.executeQueryPopulationJob(alloc, context, request);
        }

        fn isCurrent(ptr: *anyopaque, generation: u64) bool {
            const self: *Self = @ptrCast(@alignCast(ptr));
            // Catalog snapshots can poll cancellation under the replica
            // mutex. Consult the scheduler's generation without reentering it.
            return generation != 0 and self.active_generation.load(.acquire) == generation;
        }

        fn captureSubscriptionWork(ptr: *anyopaque) !?WorkToken {
            const self: *Self = @ptrCast(@alignCast(ptr));
            const generation = self.subscription_generation.load(.acquire);
            if (generation == 0) return null;
            const owner = self.group.acquireWork() catch |err| switch (err) {
                error.NotLeader => return null,
                else => return err,
            };
            if (owner.generation != generation or self.subscription_generation.load(.acquire) != generation) return null;
            return owner;
        }

        fn capture(ptr: *anyopaque, generation: u64) !WorkToken {
            const self: *Self = @ptrCast(@alignCast(ptr));
            if (!isCurrent(ptr, generation)) return error.NotLeader;
            const token = try self.group.acquireWork();
            if (token.generation != generation or !isCurrent(ptr, generation)) return error.NotLeader;
            return token;
        }

        fn available(ptr: *anyopaque) bool {
            const self: *Self = @ptrCast(@alignCast(ptr));
            return isCurrent(ptr, self.ready_generation.load(.acquire));
        }
    };
}
