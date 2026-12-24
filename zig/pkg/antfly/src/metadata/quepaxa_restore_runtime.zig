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
const ReadSource = @import("antfly_source_root").antfly_sources.table_reads.HostedProvisionedTableReadSource;
const WriteSource = @import("antfly_source_root").antfly_sources.table_writes.HostedProvisionedTableWriteSource;

pub fn Runtime(comptime Group: type) type {
    return struct {
        const Self = @This();
        const Jobs = restore_jobs.Store(Group);
        const Sessions = @import("catalog_sessions.zig").Owned;
        const Peer = @import("runtime.zig").MetadataClusterPeer;

        alloc: std.mem.Allocator,
        group: *Group,
        executor: Executor,
        backend_runtime: backend.BackendRuntimeHandle,
        router: router_mod.CatalogBackedGroupRouter,
        issuers: router_mod.CatalogBackedGroupRouter,
        peers: []const Peer,
        sessions: ?*Sessions = null,
        reads: ReadSource,
        writes: WriteSource,
        api: kernel.ApiHttpServer,
        handler: kernel.HttpxHandler,
        active_generation: std.atomic.Value(u64) = .init(0),
        ready_generation: std.atomic.Value(u64) = .init(0),
        prepared_generation: u64 = 0,
        attached: bool = false,

        pub fn open(alloc: std.mem.Allocator, group: *Group, root: []const u8, base: http_api.ApiHttpServerConfig, peers: []const Peer) !*Self {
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
                .reads = undefined,
                .writes = undefined,
                .api = undefined,
                .handler = undefined,
            };
            errdefer self.backend_runtime.deinit();
            try self.executor.initInPlaceFallible(alloc, .{});
            errdefer self.executor.deinit();

            const runtime = self.backend_runtime.runtime;
            const router = self.router.router();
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
            _ = self.writes.withDestinationAuthorization(base.destinationAuthorizer());

            var cfg = base;
            cfg.deployment_mode = .distributed;
            cfg.session_maintenance_local_only = true;
            cfg.session_store_path_only = true;
            // The catalog can verify a command fence only when it owns
            // both the session journal and the reserved relation generation.
            if (cfg.session_store == null and cfg.session_store_path == null) {
                self.sessions = try Sessions.create(alloc, group.peer.log.config.group, @import("quepaxa_sessions.zig").host(group));
                self.sessions.?.attach(&cfg);
                cfg.sql_catalog_session_authority = true;
                cfg.session_cleanup_generation = &self.ready_generation;
            }
            errdefer if (self.sessions) |sessions| sessions.destroy(alloc);
            cfg.session_router = self.issuers.withNodeResolver(issuerUri);
            cfg.session_executor = executor;
            cfg.backend_runtime = runtime;
            cfg.restore_execution_guard = .{ .ptr = self, .is_current = isCurrent, .capture = capture };
            cfg.stage_independent_table_restores = true;
            const status = if (self.sessions != null)
                catalog_http.catalogStatusSource(group, true)
            else
                catalog_http.restoreStatusSource(group);
            cfg.restore_validation = .{
                .status = status,
                .factory = @import("../api/restore_catalog.zig").ValidationPort.SourceFactory.hosted(&self.reads, &self.writes),
            };
            self.api = try kernel.ApiHttpServer.initWithConfig(alloc, cfg, status, self.reads.source(), self.writes.source());
            errdefer self.api.deinit();
            self.handler = try kernel.createHandler(&self.api);
            errdefer kernel.deinitHandler(&self.handler);
            try self.handler.initRuntime(alloc);
            return self;
        }

        fn issuerUri(ptr: *anyopaque, a: std.mem.Allocator, node: u64) !?[]u8 {
            const issuers: *router_mod.CatalogBackedGroupRouter = @ptrCast(@alignCast(ptr));
            const self: *Self = @alignCast(@fieldParentPtr("issuers", issuers));
            if (std.mem.indexOfScalar(u64, &self.group.peer.log.config.members, node) == null) return null;
            for (self.peers) |peer| {
                if (peer.node_id != node) continue;
                const uri = peer.orchestration_url orelse return null;
                return if (uri.len == 0) null else try a.dupe(u8, uri);
            }
            return null;
        }

        pub fn close(self: *Self) void {
            self.ready_generation.store(0, .release);
            self.active_generation.store(0, .release);
            kernel.deinitHandler(&self.handler);
            self.api.deinit();
            if (self.sessions) |sessions| sessions.destroy(self.alloc);
            self.executor.deinit();
            self.backend_runtime.deinit();
            self.alloc.destroy(self);
        }

        pub fn port(self: *Self) catalog_runtime.RestorePort {
            return .{ .ptr = self, .register = register, .update = update, .available = available, .native_recovery = .{ .ptr = self, .execute = recoverNative } };
        }

        fn recoverNative(ptr: *anyopaque, a: std.mem.Allocator, context: @import("antfly_local_sources").api_operation.RequestContext, request: @import("query_population_job.zig").Request) ![]u8 {
            if (!context.setting_admin) return error.Forbidden;
            switch (request) {
                .recover_native_entry, .cancel_lost_native => {},
                else => return error.UnsupportedOperation,
            }
            try context.ensureActive();
            const self: *Self = @ptrCast(@alignCast(ptr));
            // A cached scheduler assignment may outlive a quorum change.
            // Prove ownership before planning. Publication fences it again.
            _ = capture(ptr, self.ready_generation.load(.acquire)) catch |err| switch (err) {
                error.NotLeader => return error.MetadataMutationNotApplied,
                else => return err,
            };
            return self.api.executeQueryPopulationJob(a, context, request);
        }

        fn register(ptr: *anyopaque, server: *@import("httpx").Server) !void {
            const self: *Self = @ptrCast(@alignCast(ptr));
            try kernel.registerRestoreRoutes(&self.handler, server);
        }

        fn update(ptr: *anyopaque, token: ?WorkToken) !void {
            const self: *Self = @ptrCast(@alignCast(ptr));
            const owner = token orelse {
                self.ready_generation.store(0, .release);
                self.active_generation.store(0, .release);
                return;
            };
            // Losing quorum can stop a restore worker without advancing the
            // catalog's ownership generation. The recovered worker must drain
            // the old dispatch owner and rebuild the queue from durable rows
            // even when the catalog assigns the same generation again.
            const prepare = self.prepared_generation != owner.generation or self.active_generation.load(.acquire) == 0;
            if (prepare) {
                try catalog_http.ensureRestoreAdmissionReady(self.group);
            }
            if (!self.attached) {
                try self.api.attachReplicatedRestoreJobStore(Jobs.persistence(self.group));
                self.attached = true;
            }
            if (prepare) {
                self.ready_generation.store(0, .release);
                self.active_generation.store(owner.generation, .release);
                errdefer self.active_generation.store(0, .release);
                try self.api.prepareRestoreLeadership(owner.generation);
                self.prepared_generation = owner.generation;
            }
            self.active_generation.store(owner.generation, .release);
            self.ready_generation.store(owner.generation, .release);
            if (self.sessions != null) self.api.scheduleSessionMaintenance() catch |err| {
                std.log.warn("QuePaxa session cleanup deferred err={s}", .{@errorName(err)});
            };
            try self.api.pollRestoreJobsOnce();
        }

        fn isCurrent(ptr: *anyopaque, generation: u64) bool {
            const self: *Self = @ptrCast(@alignCast(ptr));
            // Catalog snapshots can poll cancellation under the replica
            // mutex. Consult the scheduler's generation without reentering it.
            return generation != 0 and self.active_generation.load(.acquire) == generation;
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
