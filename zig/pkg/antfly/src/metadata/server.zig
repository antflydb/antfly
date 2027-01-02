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

const restore_persistence = @import("restore_job_persistence.zig");
const std = @import("std");
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const catalog_maintenance = @import("catalog_maintenance.zig");
const restore_dispatch = @import("restore_dispatch.zig");
const httpx = @import("httpx");
const platform_sync = @import("antfly_platform").sync;
const storage_source_options = @import("storage_source_options");
const control_only_storage_sources = storage_source_options.control_only;
const metadata_mod = @import("domain.zig");
const metadata_authority = @import("authority.zig");
const catalog_admission = @import("catalog_admission.zig");
const service = @import("service.zig");
const transition_state = @import("transition_state.zig");
const metadata_storage = @import("storage/mod.zig");
const metadata_http_server = @import("http_server.zig");
const public_api_http_server = @import("antfly_source_root").antfly_sources.http_server;
const public_api_kernel = @import("../api/kernel_bridge.zig");
const api_table_catalog = @import("../api/table_catalog.zig");
const api_table_reads = @import("antfly_source_root").antfly_sources.table_reads;
const api_table_router = @import("../api/table_router.zig");
const api_table_writes = @import("antfly_source_root").antfly_sources.table_writes;
const hosted_catalog = @import("hosted_catalog.zig");
const restore_jobs = @import("../api/restore_jobs.zig");
const index_worker = @import("relational_index/worker.zig");
const publication = @import("catalog_publication.zig");
const index_execution = @import("../api/relational_index/owner_execution.zig");
const api_operation = @import("antfly_local_sources").api_operation;
const raft = @import("../raft/mod.zig");
const raft_host = @import("../raft/host.zig");
const raft_managed_host = @import("../raft/managed_host.zig");
const raft_hosted_shard_ops = @import("../raft/hosted_shard_ops.zig");
const raft_reconciler = @import("../raft/reconciler.zig");
const raft_shard_ops = @import("../raft/shard_ops.zig");
const raft_transport = @import("../raft/transport/mod.zig");
const runtime_lifecycle = @import("../common/runtime_lifecycle.zig");
const health_server = @import("../common/health_server.zig");

pub const MetadataServerConfig = struct {
    /// Prefer online copying for eligible merges. Unsupported deployments keep
    /// ordinary merging; false disables new admission, not in-flight recovery.
    online_merge_enabled: bool = true,
    http: raft_managed_host.ManagedHttpHostConfig,
    service: service.MetadataServiceConfig = .{},
    admin_listener: ?raft_transport.StdHttpListenerConfig = null,
    api_server_cfg: public_api_http_server.ApiHttpServerConfig = .{},
    reconciler_config: metadata_mod.Reconciler.Config = .{},
};

pub const MetadataServerDeps = struct {
    /// Optional, separately provisioned group for a fresh agent job namespace.
    /// The caller mounts all voting peers and outlives the public server.
    agent_job_group: ?@import("agent_placement.zig").Mount = null,
    /// When online merge is available, an injected request executor
    /// must honor the private online-I/O 32MiB response limit. The owned shared
    /// executor is configured automatically by MetadataServer.init.
    http: service.MetadataHttpServiceDeps = .{},
};

fn onlineMergeCapabilities(cfg: MetadataServerConfig) !?@import("online_merge.zig").Capabilities {
    // Default-on is a preference, never permission to bypass authentication or
    // install a partial protocol bundle. Ineligible nodes retain ordinary merge.
    if (!control_only_storage_sources) return null;
    if (cfg.api_server_cfg.deployment_mode == .serverless) return null;
    if (cfg.api_server_cfg.node_config) |node| if (node.deployment_mode == .serverless) return null;
    const secret = cfg.api_server_cfg.internal_service_secret orelse return null;
    if (secret.len == 0) return null;
    return .{ .replicated_source_pins = true, .native_retained_snapshots = true, .transferable_artifacts = true, .receiver_receipts = true, .transactional_headroom = true };
}

fn listMetadataRaftQuarantinesForAdmin(
    ptr: *anyopaque,
    alloc: std.mem.Allocator,
) ![]raft_host.GroupQuarantineStatus {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    return try svc.listRaftQuarantinesForAdmin(alloc);
}

fn resumeMetadataRaftQuarantineForAdmin(
    ptr: *anyopaque,
    group_id: u64,
    options: raft_host.ResumeQuarantineOptions,
) !void {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    try svc.resumeRaftQuarantineForAdmin(group_id, options);
}

const RaftSessions = struct {
    fn host(svc: *service.MetadataHttpService) @import("transaction_session_store.zig").Host {
        return .{ .ptr = svc, .read = read, .controlled_read = readControlled, .term = term, .propose = propose };
    }
    fn read(ptr: *anyopaque, alloc: std.mem.Allocator) !@import("antfly_local_sources").storage_backend_erased.ReadTxn {
        return readControlled(ptr, alloc, .{});
    }
    fn readControlled(ptr: *anyopaque, alloc: std.mem.Allocator, context: @import("antfly_local_sources").api_operation.RequestContext) !@import("antfly_local_sources").storage_backend_erased.ReadTxn {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        const request = try context.platformDeadline();
        try svc.ensureSessionLinearizableRead(request);
        try request.ensureActive();
        const projected = svc.projectedStore() orelse return error.MissingMetadataStore;
        return projected.openSessionRead(alloc, svc.metadata_group_id);
    }
    fn term(ptr: *anyopaque, context: @import("antfly_local_sources").api_operation.RequestContext) !?u64 {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        return svc.localSessionLeadershipTerm(context);
    }
    fn propose(ptr: *anyopaque, bytes: []const u8, expected_term: u64, submitted: *bool, context: @import("antfly_local_sources").api_operation.RequestContext) !bool {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        return svc.proposeSessionCommandObserved(bytes, expected_term, submitted, context);
    }
};

const CdcPayloadStore = @import("cdc_payload_store.zig").Binding;

pub const MetadataServer = struct {
    alloc: std.mem.Allocator,
    svc: *service.MetadataHttpService,
    control_loop: metadata_mod.MetadataControlLoop,
    transition_ops_registration: ?raft_shard_ops.OwnedShardOperationAdapter.Registration = null,
    owned_hosted_shard_ops: ?*raft_hosted_shard_ops.HostedShardOperationAdapter = null,
    owned_hosted_shard_db: ?*raft_hosted_shard_ops.HostedShardDbAdapter = null,
    owned_admin_http_server: ?*metadata_http_server.MetadataHttpServer = null,
    application: ?*hosted_catalog.Application = null,
    // Borrowed views for lifecycle supervisors and mounted fixtures.
    owned_public_read_source: ?*api_table_reads.HostedProvisionedTableReadSource = null,
    owned_public_http_server: ?*public_api_kernel.ApiHttpServer = null,
    cdc_payload_store: CdcPayloadStore = .{},
    owned_admin_mux: ?*MetadataAdminMux = null,
    http_observer_lease: ?@import("antfly_local_sources").storage_background_runtime.BackendRuntime.WorkerLease = null,
    owned_http_runtime: ?*httpx.HttpRuntime = null,
    owned_admin_listener: ?*MetadataAdminHttpRuntime = null,
    statement_parent_after: u64 = 0,
    statement_split_after: u64 = 0,
    statement_pending_after: service.MetadataHttpService.ActivationCursor = .{},
    statement_pending_busy: std.atomic.Value(bool) = .init(false),
    statement_pending_retry: std.atomic.Value(u64) = .init(0),
    restore_supervisor_owner_id: u64 = 0,
    restore_supervisor_stop: std.atomic.Value(bool) = .init(false),
    maintenance: catalog_maintenance.Background(catalog_maintenance.Host(service.MetadataHttpService)) = .{},
    publication_scheduler: publication.Scheduler = .{},
    index_supervisor_owner_id: u64 = 0,
    index_supervisor_stop: std.atomic.Value(bool) = .init(false),
    index_service_secret: ?[]const u8 = null,
    index_service_issuer: ?[]const u8 = null,

    fn resolveCdcLakeOptions(raw: *anyopaque, a: std.mem.Allocator, request: @import("replication_backfill.zig").ExternalStreamDestination.Request) !@import("../serverless/configured_object_store_support.zig").BindingObjectStoreOpenOptions {
        const api: *public_api_kernel.ApiHttpServer = @ptrCast(@alignCast(raw));
        return api.lakeStreamOwnerOptions(.{ .allocator = a, .table = request.table, .request = .{ .deadline_ns = request.deadline_ns } });
    }

    pub fn init(
        alloc: std.mem.Allocator,
        cfg: MetadataServerConfig,
        deps: MetadataServerDeps,
    ) !MetadataServer {
        const online_capabilities = try onlineMergeCapabilities(cfg);
        const host = cfg.http.http.host;
        const metadata_group = host.metadata_group_id orelse return error.MissingMetadataGroupId;
        if (host.replica_root_dir) |root| {
            var startup_io = std.Io.Threaded.init(alloc, .{});
            defer startup_io.deinit();
            try @import("agent_placement.zig").open(alloc, startup_io.io(), .{
                .root = root,
                .catalog = host.replica_catalog_path,
                .snapshots = cfg.http.http.transport.snapshot.root_dir,
            }, metadata_group, if (deps.agent_job_group) |group| try group.scope() else null, if (deps.agent_job_group) |group| group.mode else .recover);
        } else if (deps.agent_job_group != null) return error.MissingAgentPlacement;
        const svc = try alloc.create(service.MetadataHttpService);
        errdefer alloc.destroy(svc);
        var service_cfg = cfg.service;
        var cdc_payload_store = try CdcPayloadStore.open(alloc, cfg.api_server_cfg, service_cfg.cdc_payload_store);
        errdefer cdc_payload_store.deinit(alloc);
        service_cfg.cdc_payload_store = cdc_payload_store.store;
        service_cfg.internal_service_secret = cfg.api_server_cfg.internal_service_secret;
        service_cfg.internal_service_issuer = cfg.api_server_cfg.internal_service_issuer;
        const setting_authority = cfg.api_server_cfg.effectiveSettingAuthority();
        service_cfg.setting_authority_secret = if (setting_authority) |authority| authority.secret else null;
        service_cfg.setting_authority_issuer = if (setting_authority) |authority| authority.issuer else null;
        service_cfg.destination_authorizer = cfg.api_server_cfg.destinationAuthorizer();
        var http_config = cfg.http;
        http_config.http.executor = try hosted_catalog.dataTransport(http_config.http.executor, online_capabilities != null);
        var application: ?*hosted_catalog.Application = null;
        errdefer if (application) |app| app.destroy();
        svc.* = try service.MetadataHttpService.init(alloc, http_config, deps.http, service_cfg);
        errdefer svc.deinit();
        svc.agent_job_mount = deps.agent_job_group;
        // This is deliberately a runtime conditional so the production build
        // typechecks the complete adapter even for unsupported deployments.
        // The service has its final heap address, and its Raft host owns the
        // borrowed shared executor until after driver teardown.
        if (online_capabilities) |capabilities| try service.installOnlineMergeDriverWithAdmission(svc, svc.raft.host.http_host.request_executor, capabilities, cfg.online_merge_enabled);

        var owned_hosted_shard_ops: ?*raft_hosted_shard_ops.HostedShardOperationAdapter = null;
        errdefer if (owned_hosted_shard_ops) |ops| alloc.destroy(ops);
        var owned_hosted_shard_db: ?*raft_hosted_shard_ops.HostedShardDbAdapter = null;
        errdefer if (owned_hosted_shard_db) |adapter| alloc.destroy(adapter);
        var transition_ops_registration: ?raft_shard_ops.OwnedShardOperationAdapter.Registration = null;
        errdefer if (transition_ops_registration) |*registration| registration.deinit();

        if (deps.http.raft.transition_ops == null) {
            const local_ops = metadataLocalShardOperationAdapter(svc);
            const hosted_ops = try alloc.create(raft_hosted_shard_ops.HostedShardOperationAdapter);
            hosted_ops.* = raft_hosted_shard_ops.HostedShardOperationAdapter.initWithRouters(
                alloc,
                api_table_catalog.CatalogSource.fromMetadataHttpService(svc),
                metadataStoreGroupRouter(svc),
                metadataDataBearingStoreGroupRouter(svc),
                svc.raft.host.http_host.request_executor,
                .{
                    .ptr = svc,
                    .readiness = metadataGroupTransitionReadiness,
                },
                local_ops,
            );
            _ = hosted_ops.withInternalServiceAuth(
                cfg.api_server_cfg.internal_service_secret,
                cfg.api_server_cfg.internal_service_issuer,
            );
            transition_ops_registration = try svc.raft.replaceTransitionOps(hosted_ops.adapter());
            owned_hosted_shard_ops = hosted_ops;
        }
        {
            const local_db = metadataLocalShardDbAdapter(svc);
            const hosted_db = try alloc.create(raft_hosted_shard_ops.HostedShardDbAdapter);
            hosted_db.* = raft_hosted_shard_ops.HostedShardDbAdapter.init(
                alloc,
                api_table_catalog.CatalogSource.fromMetadataHttpService(svc),
                metadataDataBearingStoreGroupRouter(svc),
                svc.raft.host.http_host.request_executor,
                local_db,
            );
            _ = hosted_db.withInternalServiceAuth(
                cfg.api_server_cfg.internal_service_secret,
                cfg.api_server_cfg.internal_service_issuer,
            );
            svc.setRoutedShardDbAdapter(hosted_db.adapter());
            owned_hosted_shard_db = hosted_db;
        }

        var owned_admin_http_server: ?*metadata_http_server.MetadataHttpServer = null;
        errdefer if (owned_admin_http_server) |admin_http_server| admin_http_server.destroyHosted();
        errdefer if (application) |app| app.drain();
        var owned_admin_mux: ?*MetadataAdminMux = null;
        errdefer if (owned_admin_mux) |mux| {
            svc.query_population_jobs = null;
            alloc.destroy(mux);
        };
        var http_observer_lease: ?@import("antfly_local_sources").storage_background_runtime.BackendRuntime.WorkerLease = null;
        errdefer if (http_observer_lease) |*lease| lease.release();
        var owned_http_runtime: ?*httpx.HttpRuntime = null;
        errdefer if (owned_http_runtime) |http_runtime| {
            http_runtime.deinit();
            alloc.destroy(http_runtime);
        };
        var owned_admin_listener: ?*MetadataAdminHttpRuntime = null;
        errdefer if (owned_admin_listener) |listener| {
            listener.deinit();
        };

        if (cfg.admin_listener) |listener_cfg| {
            const catalog = api_table_catalog.CatalogSource.fromMetadataHttpService(svc);
            const data_router = metadataDataBearingStoreGroupRouter(svc);
            const replica_root_dir = svc.replica_root_dir orelse "";

            const backend_runtime = try svc.ensureBackendRuntime();
            var api_server_cfg = cfg.api_server_cfg;
            api_server_cfg.shard_ops = if (owned_hosted_shard_ops) |ops| ops.adapter() else null;
            api_server_cfg.shard_db_adapter = owned_hosted_shard_db.?.adapter();
            api_server_cfg.raft_quarantine_admin = .{
                .ptr = svc,
                .list_fn = listMetadataRaftQuarantinesForAdmin,
                .resume_fn = resumeMetadataRaftQuarantineForAdmin,
            };
            const protection = @import("../storage/replica_protection.zig");
            var projection_owner: protection.OwnerBuffer = undefined;
            var projection: metadata_storage.ApplyStoreConfig = .{ .root_dir = replica_root_dir };
            try protection.MetadataProjection.inheritCatalog(&projection, &projection_owner, &cfg.http.wal_replica_state.wal);
            const app = try hosted_catalog.Application.create(alloc, api_server_cfg, .{
                .group = svc.metadata_group_id,
                .projection_key = projection.directory_keyring,
                .root = replica_root_dir,
                .storage = .colocated,
                .services = .{
                    .transport = if (svc.raft.host.http_host.executor) |executor| executor.cfg else null,
                    .payloads = &cdc_payload_store,
                },
                .workers = hosted_catalog.Workers.bind(svc, .{
                    .owns = ownsCatalogWork,
                    .capture = captureCatalogWork,
                    .restore_current = metadataRestoreLeadershipIsCurrent,
                    .restore_capture = captureRestoreWork,
                }, &svc.restore_progress.generation, null),
                .catalog = catalog,
                .data_router = data_router,
                .session_router = metadataSessionRouter(svc),
                .executor = svc.raft.host.http_host.request_executor,
                .runtime = backend_runtime,
                .session_host = if (replica_root_dir.len != 0) RaftSessions.host(svc) else null,
                .status = public_api_http_server.StatusSource.fromMetadataHttpService(svc),
            });
            application = app;
            const admin_http_server = try metadata_http_server.MetadataHttpServer.createHosted(
                alloc,
                .{
                    .internal_service_auth_capability = cfg.api_server_cfg.internal_service_auth_capability,
                    .setting_authority_secret = if (setting_authority) |authority| authority.secret else null,
                    .setting_authority_issuer = if (setting_authority) |authority| authority.issuer else null,
                    .secret_store = cfg.api_server_cfg.secret_store,
                },
                metadata_http_server.AdminSource.fromMetadataHttpService(svc),
                .{
                    .catalog_features = app.features,
                    .changefeed_scan = @import("../api/changefeed_metadata.zig").ScanPort.fromService(svc),
                    .pg_publications = @import("pg_publication.zig").Port.fromService(svc),
                },
            );
            owned_admin_http_server = admin_http_server;
            const public_http_server = &app.server;
            if (api_server_cfg.node_config) |node| {
                const storage = node.storage.artifacts;
                if (storage.connection != null and storage.bucket != null)
                    svc.installCdcLakeOwner(.{ .ptr = public_http_server, .resolve = resolveCdcLakeOptions });
            }
            if (deps.agent_job_group != null) try public_http_server.attachAgentJobGroup(ConfirmedAgentGroup.binding(svc));
            try public_http_server.attachReplicatedRestoreJobStore(metadataRestoreJobPersistence(svc));

            const mux = try alloc.create(MetadataAdminMux);
            mux.* = .{
                .admin = admin_http_server,
                .app = app,
                .svc = svc,
            };
            owned_admin_mux = mux;
            svc.query_population_jobs = restore_dispatch.populationPort(mux, MetadataAdminMux.acquirePopulationWork);

            const listener_server_config = metadataAdminHttpxConfig(listener_cfg, null);
            http_observer_lease = try (try svc.ensureBackendRuntime()).acquireWorkers(.{});
            const http_runtime = try alloc.create(httpx.HttpRuntime);
            http_runtime.* = httpx.HttpRuntime.init(alloc, .{
                .observer_io = http_observer_lease.?.io(),
                .handler_thread_stack_size = listener_server_config.handler_thread_stack_size,
                .max_active_h1_requests = listener_server_config.max_connections,
                .max_active_connections = @as(usize, listener_server_config.max_connections) +| health_server.max_connections,
                .max_active_requests = @as(usize, listener_server_config.max_request_tasks) +| health_server.max_connections,
            });
            owned_http_runtime = http_runtime;

            owned_admin_listener = try MetadataAdminHttpRuntime.init(
                alloc,
                try svc.ensureBackendRuntime(),
                http_runtime,
                listener_cfg,
                mux,
                app,
            );
        }

        return .{
            .alloc = alloc,
            .svc = svc,
            .control_loop = metadata_mod.MetadataControlLoop.initWithConfig(alloc, cfg.reconciler_config),
            .transition_ops_registration = transition_ops_registration,
            .owned_hosted_shard_ops = owned_hosted_shard_ops,
            .owned_hosted_shard_db = owned_hosted_shard_db,
            .owned_admin_http_server = owned_admin_http_server,
            .application = application,
            .owned_public_read_source = if (application) |app| &app.reads else null,
            .owned_public_http_server = if (application) |app| &app.server else null,
            .cdc_payload_store = cdc_payload_store,
            .owned_admin_mux = owned_admin_mux,
            .http_observer_lease = http_observer_lease,
            .owned_http_runtime = owned_http_runtime,
            .owned_admin_listener = owned_admin_listener,
            .index_service_secret = cfg.api_server_cfg.internal_service_secret,
            .index_service_issuer = cfg.api_server_cfg.internal_service_issuer,
        };
    }

    fn metadataGroupTransitionReadiness(
        ptr: *anyopaque,
        group_id: u64,
    ) !transition_state.StablePlacementReadiness {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        return try svc.groupTransitionReadiness(group_id);
    }

    pub fn deinit(self: *MetadataServer) void {
        self.deinitWithDeadline(runtime_lifecycle.ShutdownDeadline.afterMilliseconds(30_000));
    }

    pub fn deinitWithDeadline(self: *MetadataServer, deadline: runtime_lifecycle.ShutdownDeadline) void {
        // Join ingress before detaching its callbacks. After the SQL drain,
        // maintenance must not keep starting ReadIndex waits on a lost quorum.
        self.stopIngressAndMaintenance(deadline);

        if (self.svc.backend_runtime) |runtime| if (runtime.io()) |io| self.publication_scheduler.deinit(io);
        self.svc.drainCdcJobs();
        if (self.transition_ops_registration) |*registration| registration.deinit();
        self.transition_ops_registration = null;
        if (self.owned_admin_listener) |listener| {
            listener.deinitStopped();
        }
        if (self.owned_http_runtime) |http_runtime| {
            http_runtime.deinit();
            self.alloc.destroy(http_runtime);
        }
        if (self.http_observer_lease) |*lease| lease.release();
        self.http_observer_lease = null;
        self.svc.query_population_jobs = null;
        if (self.owned_admin_mux) |mux| {
            self.alloc.destroy(mux);
        }
        if (self.application) |app| app.drain();
        if (self.owned_admin_http_server) |admin_http_server| {
            admin_http_server.destroyHosted();
        }
        self.control_loop.deinit();
        self.svc.deinit();
        if (self.application) |app| app.destroy();
        self.alloc.destroy(self.svc);
        self.cdc_payload_store.deinit(self.alloc);
        if (self.owned_hosted_shard_db) |hosted_db| self.alloc.destroy(hosted_db);
        if (self.owned_hosted_shard_ops) |hosted_ops| self.alloc.destroy(hosted_ops);
        self.* = undefined;
    }

    pub fn start(self: *MetadataServer) !void {
        self.svc.setLifecycleReconcileHook(self.lifecycleReconcileHook());
        self.svc.start() catch |err| {
            std.log.err("metadata server start failed step=service_start err={}", .{err});
            return err;
        };
        errdefer self.svc.stop();
        if (self.owned_admin_listener) |listener| {
            listener.start() catch |err| {
                std.log.err("metadata server start failed step=admin_listener_start err={}", .{err});
                return err;
            };
        }
        // Keep rollback installed through both owner registrations and job
        // submissions, including a rejected submission after registration.
        errdefer self.stopIngressAndMaintenance(runtime_lifecycle.ShutdownDeadline.afterMilliseconds(30_000));
        if (self.index_service_secret) |secret| if (secret.len != 0) {
            const runtime = try self.svc.ensureBackendRuntime();
            if (runtime.threaded_jobs != null and runtime.io() != null) {
                self.index_supervisor_stop.store(false, .release);
                self.publication_scheduler.indices.closing.store(false, .release);
                self.index_supervisor_owner_id = try runtime.allocOwnerId();
                try runtime.durable_jobs.submit(.{
                    .owner_id = self.index_supervisor_owner_id,
                    .class = .maintenance,
                    .ptr = self,
                    .run = indexSupervisorRun,
                    .deinit = restoreSupervisorDeinit,
                });
            }
        };
        if (self.owned_admin_mux != null or self.peerMaintenanceEnabled()) {
            const runtime = try self.svc.ensureBackendRuntime();
            if (runtime.threaded_jobs != null and runtime.io() != null) {
                self.restore_supervisor_stop.store(false, .release);
                self.restore_supervisor_owner_id = try runtime.allocOwnerId();
                try runtime.durable_jobs.submit(.{
                    .owner_id = self.restore_supervisor_owner_id,
                    .class = .maintenance,
                    .ptr = self,
                    .run = restoreSupervisorRun,
                    .deinit = restoreSupervisorDeinit,
                });
            }
        }
    }

    pub fn stop(self: *MetadataServer) void {
        self.stopWithDeadline(runtime_lifecycle.ShutdownDeadline.afterMilliseconds(30_000));
    }

    pub fn stopWithDeadline(self: *MetadataServer, deadline: runtime_lifecycle.ShutdownDeadline) void {
        self.stopIngressAndMaintenance(deadline);
        self.svc.stop();
    }

    fn stopIngressAndMaintenance(self: *MetadataServer, deadline: runtime_lifecycle.ShutdownDeadline) void {
        if (self.owned_admin_listener) |listener| listener.stopWithDeadline(deadline);
        self.restore_supervisor_stop.store(true, .release);
        self.svc.stopLinearizableReads();
        self.stopRestoreSupervisor();
        self.stopIndexSupervisor();
    }

    pub fn drainSqlConnections(self: *MetadataServer, deadline: runtime_lifecycle.ShutdownDeadline) void {
        const api = self.owned_public_http_server orelse return;
        // HTTP SQL sessions also run recovery. Once peers start exiting,
        // starting another sequence of ReadIndex calls can consume the
        // entire shutdown deadline even on a server without pgwire.
        if (self.owned_admin_listener) |listener| listener.stopWithDeadline(deadline);
        // This supervisor can submit session work. Join it before the API
        // closes that job owner, keeping read barriers open for the actual
        // SQL drain while the Raft progress driver is still running.
        self.stopRestoreSupervisor();
        api.drainSqlConnections(deadline) catch |err| {
            std.log.warn("metadata SQL shutdown incomplete err={s}", .{@errorName(err)});
        };
    }

    pub fn adminListenerFailure(self: *const MetadataServer) ?anyerror {
        return if (self.owned_admin_listener) |listener| listener.listener_task.runtimeFailure() else null;
    }

    pub fn adminListenerHealthy(self: *const MetadataServer) bool {
        const listener = self.owned_admin_listener orelse return false;
        return listener.server.httpRuntimeStats().healthy;
    }

    pub fn httpRuntime(self: *MetadataServer) ?*httpx.HttpRuntime {
        return self.owned_http_runtime;
    }

    const IndexWorkHost = struct {
        server: *MetadataServer,
        incarnation: [32]u8,
        expected: ?index_worker.Authority = null,

        pub fn currentAuthority(self: *const @This()) !?index_worker.Authority {
            const server = self.server;
            if (server.index_supervisor_stop.load(.acquire)) return null;
            const svc = server.svc;
            const term = svc.localMetadataLeadershipTerm();
            svc.reconcile_lease_mutex.lockUncancelable(std.Options.debug_io);
            defer svc.reconcile_lease_mutex.unlock(std.Options.debug_io);
            return index_worker.Authority.metadataLease(self.incarnation, svc.metadata_group_id, svc.raft.host.http_host.host.cfg.local_node_id, term, svc.reconcile_lease.stats(), svc.reconcile_lease.nowMs());
        }

        fn requireCurrent(self: *const @This()) !void {
            const actual = try self.currentAuthority();
            if (actual == null or !std.meta.eql(actual, self.expected)) return error.NotLeader;
        }

        fn canceled(ptr: *const anyopaque) bool {
            const self: *const @This() = @ptrCast(@alignCast(ptr));
            self.requireCurrent() catch return true;
            return false;
        }

        pub fn workJson(self: *@This(), alloc: std.mem.Allocator, query: @import("relational_index/work.zig").Query) ![]u8 {
            try self.requireCurrent();
            return self.server.svc.relationalIndexWorkJson(alloc, .{
                .deadline_ns = @import("antfly_platform").time.monotonicNs() +| 30 * std.time.ns_per_s,
                .cancellation = .{ .ptr = self, .is_cancelled_fn = canceled },
                .index_publication_authority = true,
            }, query);
        }

        pub fn systemCatalog(self: *@This(), alloc: std.mem.Allocator, context: api_operation.RequestContext, call: @import("../system_catalog/server_call.zig").Call) ![]u8 {
            try self.requireCurrent();
            // A leadership check is only a scheduling hint. Carry the
            // original term and incarnation into proposal admission.
            const expected = self.expected orelse return error.NotLeader;
            const svc = self.server.svc;
            const owner = api_operation.GroupWorkToken{
                .engine = .raft,
                .group = svc.metadata_group_id,
                .node = svc.raft.host.http_host.host.cfg.local_node_id,
                .generation = expected.writer_generation,
                .incarnation = expected.metadata_incarnation,
            };
            return catalog_maintenance.callAssigned(svc, owner, alloc, context, call);
        }
    };

    const IndexTransport = struct {
        host: *IndexWorkHost,
        client: @import("../api/http_client.zig").ApiHttpClient,

        fn route(self: *@This(), alloc: std.mem.Allocator, table: []const u8, group: u64, input: api_operation.RequestContext) !api_table_router.GroupRoute {
            try self.host.requireCurrent();
            const context = try input.platformDeadline();
            try context.ensureActive();
            return (try api_table_router.resolveTableGroupRoute(alloc, api_table_catalog.CatalogSource.fromMetadataHttpService(self.host.server.svc), metadataDataBearingStoreGroupRouter(self.host.server.svc).withBudget(.{
                .clock = .{ .deadline_ns = context.deadline_ns, .cancellation = context.cancellation },
            }), table, group, .prefer_leader)) orelse error.NoAvailableReplica;
        }

        pub fn control(self: *@This(), alloc: std.mem.Allocator, table: []const u8, request: index_execution.Request, context: api_operation.RequestContext) !std.json.Parsed(index_execution.ControlResponse) {
            var selected = try self.route(alloc, table, request.group_id, context);
            defer selected.deinit(alloc);
            if (selected != .remote) return error.NoAvailableReplica;
            var client = self.client;
            client.alloc = alloc;
            return client.fetchRelationalIndexControl(selected.remote.base_uri, request.group_id, table, request, context);
        }

        pub fn claims(self: *@This(), alloc: std.mem.Allocator, table: []const u8, request: index_execution.ClaimRequest, context: api_operation.RequestContext) !std.json.Parsed(index_execution.ClaimResponse) {
            var selected = try self.route(alloc, table, request.group_id, context);
            defer selected.deinit(alloc);
            if (selected != .remote) return error.NoAvailableReplica;
            var client = self.client;
            client.alloc = alloc;
            return client.fetchRelationalIndexClaims(selected.remote.base_uri, request.group_id, table, request, context);
        }
    };

    fn indexSupervisorRun(ptr: *anyopaque) !void {
        const self: *MetadataServer = @ptrCast(@alignCast(ptr));
        const io = (try self.svc.ensureBackendRuntime()).io() orelse return error.MissingBackendRuntimeIo;
        self.publication_scheduler.run(io, &self.index_supervisor_stop, self, reconcileIndexQuantum);
    }

    fn reconcileIndexQuantum(self: *MetadataServer, scheduler: *publication.Scheduler, io: std.Io) !bool {
        // Incarnation reads can touch storage; never perform them while the
        // coordinator holds its short scheduling lane.
        const incarnation = try self.svc.metadataIncarnation() orelse return scheduler.suspendAssignment(io);
        var host: IndexWorkHost = .{ .server = self, .incarnation = incarnation };
        host.expected = try host.currentAuthority();
        var transport: IndexTransport = .{ .host = &host, .client = @import("../api/http_client.zig").ApiHttpClient.init(self.alloc, self.svc.raft.host.http_host.request_executor) };
        _ = transport.client.withInternalServiceAuth(self.index_service_secret, self.index_service_issuer);
        const manager = if (self.owned_public_http_server) |api| api.cfg.resource_manager else null;
        return scheduler.step(io, self.alloc, self.svc.metadata_group_id, manager, &host, &host, &transport);
    }

    fn stopIndexSupervisor(self: *MetadataServer) void {
        self.index_supervisor_stop.store(true, .release);
        self.publication_scheduler.indices.closing.store(true, .release);
        if (self.index_supervisor_owner_id != 0) {
            if (self.svc.backend_runtime) |runtime| runtime.durable_jobs.closeOwner(self.index_supervisor_owner_id);
        }
        self.index_supervisor_owner_id = 0;
    }

    // Reuse the supervisor shutdown domain, never its polling thread.
    fn schedulePreparedStatement(self: *MetadataServer) !void {
        if (self.restore_supervisor_stop.load(.acquire)) return;
        const runtime = self.svc.backend_runtime orelse return;
        if (runtime.durable_jobs.executesInline() or @import("antfly_platform").time.monotonicNs() < self.statement_pending_retry.load(.acquire) or
            self.statement_pending_busy.swap(true, .acq_rel)) return;
        errdefer self.statement_pending_busy.store(false, .release);
        try runtime.durable_jobs.submit(.{
            .owner_id = self.restore_supervisor_owner_id,
            .class = .maintenance,
            .ptr = self,
            .run = runPreparedStatement,
            .deinit = finishPreparedStatement,
        });
    }

    fn runPreparedStatement(ptr: *anyopaque) !void {
        const self: *MetadataServer = @ptrCast(@alignCast(ptr));
        if (self.restore_supervisor_stop.load(.acquire)) return;
        // Standalone metadata owners have no local data replica. Use the
        // same recovery scans as co-located owners with remote delivery.
        const remote = service.MetadataHttpService.StatementInstaller{ .ptr = self.svc, .deliver = service.MetadataHttpService.deliverRemoteStatement };
        if (self.statement_pending_after.siblingRecoveryDue(@import("antfly_platform").time.monotonicNs())) {
            self.svc.resumeStatementParents(&self.statement_parent_after, null, remote, .fromAtomic(&self.restore_supervisor_stop)) catch |err|
                std.log.warn("statement parent recovery deferred err={s}", .{@errorName(err)});
            if (self.restore_supervisor_stop.load(.acquire)) return;
            self.svc.resumeStatementSplit(&self.statement_split_after, null, .fromAtomic(&self.restore_supervisor_stop)) catch |err|
                std.log.warn("statement split delivery deferred err={s}", .{@errorName(err)});
            if (self.restore_supervisor_stop.load(.acquire)) return;
        }
        self.svc.resumePreparedStatement(&self.statement_pending_after, remote, .fromAtomic(&self.restore_supervisor_stop)) catch |err| {
            if (!self.restore_supervisor_stop.load(.acquire))
                std.log.warn("statement activation deferred err={s}", .{@errorName(err)});
            return err;
        };
    }

    fn finishPreparedStatement(ptr: *anyopaque) void {
        const self: *MetadataServer = @ptrCast(@alignCast(ptr));
        self.statement_pending_retry.store(@import("antfly_platform").time.monotonicNs() +| self.statement_pending_after.takeRetryDelayNs(), .release);
        self.statement_pending_busy.store(false, .release);
    }

    // Share the supervisor's authority probe. Recovery itself runs on the
    // bounded job executor and revalidates ownership before publishing.
    fn prepareSupervisorWork(self: *MetadataServer, mux: *MetadataAdminMux) !bool {
        if (!try mux.ensureRestoreLeadershipIfLocalLeader()) return false;
        self.schedulePreparedStatement() catch |err| {
            std.log.warn("statement activation scheduling deferred err={s}", .{@errorName(err)});
        };
        return true;
    }

    fn restoreSupervisorRun(ptr: *anyopaque) !void {
        const self: *MetadataServer = @ptrCast(@alignCast(ptr));
        const runtime = try self.svc.ensureBackendRuntime();
        const io = runtime.io() orelse return error.AsyncRestoreUnavailable;
        var poller: restore_dispatch.Poller = .{};
        while (!self.restore_supervisor_stop.load(.acquire)) {
            const observed_progress = self.svc.restore_progress.generation.load(.acquire);
            const now = @import("antfly_platform").time.monotonicNs();
            self.maintenance.tick(self.catalogMaintenanceHost(), runtime.durable_jobs, self.restore_supervisor_owner_id, now);
            if (self.owned_admin_mux) |mux| {
                poller.tick(&mux.app.server, &self.restore_supervisor_stop, prepareSupervisorWork, .{ self, mux });
            } else if (self.owned_public_http_server) |api| {
                catalog_maintenance.scheduleSessions(api);
            }
            if (self.restore_supervisor_stop.load(.acquire)) return;
            if (self.svc.restore_progress.wait(io, &self.restore_supervisor_stop, observed_progress, 250 * std.time.ns_per_ms) == .stopped)
                return;
        }
    }

    fn peerMaintenanceEnabled(self: *MetadataServer) bool {
        return @import("catalog_capabilities.zig").peerMaintenanceReady(self.svc.internal_service_secret, self.svc.internal_service_issuer);
    }

    fn catalogMaintenanceHost(self: *MetadataServer) catalog_maintenance.Host(service.MetadataHttpService) {
        return .{
            .ptr = self.svc,
            .io = self.svc.raft.host.http_host.host.deps.io,
            .recovery = if (self.application) |app| app.recovery() else null,
            .transport = self.peerMaintenanceEnabled(),
            .stop = &self.restore_supervisor_stop,
        };
    }

    fn restoreSupervisorDeinit(_: *anyopaque) void {}

    fn stopRestoreSupervisor(self: *MetadataServer) void {
        self.restore_supervisor_stop.store(true, .release);
        if (self.restore_supervisor_owner_id != 0) {
            self.svc.restore_progress.interrupt(self.svc.raft.host.http_host.host.deps.io);
            if (self.svc.backend_runtime) |runtime| runtime.durable_jobs.closeOwner(self.restore_supervisor_owner_id);
        }
        self.restore_supervisor_owner_id = 0;
    }

    pub fn baseUri(self: *MetadataServer, alloc: std.mem.Allocator) ![]u8 {
        return try self.svc.baseUri(alloc);
    }

    pub fn adminBaseUri(self: *MetadataServer, alloc: std.mem.Allocator) ![]u8 {
        const listener = self.owned_admin_listener orelse return error.MissingAdminListener;
        return try listener.baseUri(alloc);
    }

    pub fn campaignMetadataGroup(self: *MetadataServer) !void {
        try self.svc.campaignMetadataGroup();
    }

    pub fn runRound(self: *MetadataServer) !void {
        try self.svc.runRound();
    }

    pub fn runRaftRoundOnly(self: *MetadataServer) !void {
        try self.svc.runRaftRoundOnly();
    }

    pub fn runControlRoundOnly(self: *MetadataServer) !void {
        try self.svc.runControlRoundOnly();
    }

    pub fn runCdcRound(self: *MetadataServer) !void {
        try self.svc.runCdcRound();
    }

    pub fn setCdcWriteSource(self: *MetadataServer, source: api_table_writes.TableWriteSource) void {
        self.svc.setCdcWriteSource(source);
    }

    pub fn setLocalReplicaRootReconcileHook(self: *MetadataServer, hook: ?service.LocalReplicaRootReconcileHook) void {
        self.svc.setLocalReplicaRootReconcileHook(hook);
    }

    pub fn setLocalReplicaRootReconcilePermitHook(self: *MetadataServer, hook: ?service.LocalReplicaRootReconcilePermitHook) void {
        self.svc.setLocalReplicaRootReconcilePermitHook(hook);
    }

    pub fn proposeTransitionCommand(self: *MetadataServer, command: metadata_storage.TransitionCommand) !void {
        try self.svc.proposeTransitionCommand(command);
    }

    pub fn upsertSplitTransition(self: *MetadataServer, record: transition_state.SplitTransitionRecord) !void {
        try self.svc.upsertSplitTransition(record);
    }

    pub fn upsertMergeTransition(self: *MetadataServer, record: transition_state.MergeTransitionRecord) !void {
        try self.svc.upsertMergeTransition(record);
    }

    pub fn status(self: *MetadataServer) !service.MetadataStatus {
        return try self.svc.status();
    }

    pub fn adminSnapshot(self: *MetadataServer) !@import("api.zig").AdminSnapshot {
        return try self.svc.adminSnapshot();
    }

    pub fn catalogIdentity(self: *MetadataServer) !@import("api.zig").CatalogIdentity {
        return try self.svc.catalogIdentity();
    }

    pub fn validatePublication(self: *MetadataServer, contract: @import("api.zig").CatalogPublicationContract) !bool {
        return try self.svc.validatePublication(contract);
    }

    pub fn validateTablePublication(self: *MetadataServer, contract: @import("api.zig").CatalogTablePublicationContract) !bool {
        return try self.svc.validateTablePublication(contract);
    }

    pub fn validateGroupRetirement(
        self: *MetadataServer,
        contract: @import("api.zig").CatalogGroupRetirementContract,
    ) !@import("api.zig").CatalogGroupRetirementValidation {
        return try self.svc.validateGroupRetirement(contract);
    }

    pub fn freeAdminSnapshot(self: *MetadataServer, snapshot: *@import("api.zig").AdminSnapshot) void {
        self.svc.freeAdminSnapshot(snapshot);
    }

    fn lifecycleReconcileHook(self: *MetadataServer) service.LifecycleReconcileHook {
        return .{
            .ptr = self,
            .vtable = &.{
                .run = runLifecycleReconcile,
            },
        };
    }

    fn runLifecycleReconcile(ptr: *anyopaque) !void {
        const self: *MetadataServer = @ptrCast(@alignCast(ptr));
        _ = try self.svc.reconcileSeededFromProjectedIfLeaseHeld(&self.control_loop);
    }
};

fn metadataAdminHttpxConfig(
    cfg: raft_transport.StdHttpListenerConfig,
    http_runtime: ?*httpx.HttpRuntime,
) httpx.ServerConfig {
    const max_connections: u32 = if (cfg.max_connection_threads == 0) 256 else cfg.max_connection_threads;
    const max_request_tasks: u32 = if (cfg.max_active_requests == 0) @min(max_connections, 32) else cfg.max_active_requests;
    return (httpx.ServerConfig{
        .host = cfg.bind_host,
        .port = cfg.bind_port,
        .max_body_size = cfg.max_request_bytes,
        .max_route_body_size = @max(cfg.max_request_bytes, @import("antfly_public_limits").max_route_body_bytes),
        .header_read_timeout_ms = cfg.header_read_timeout_ms,
        .body_read_timeout_ms = cfg.body_read_timeout_ms,
        .response_write_timeout_ms = cfg.header_read_timeout_ms,
        .request_body_buffer_budget_bytes = cfg.max_request_bytes * @as(usize, max_request_tasks),
        .max_h1_inflight_bodies = max_request_tasks,
        .max_connections = max_connections,
        .max_request_tasks = max_request_tasks,
        .accept_error_backoff_initial_ms = cfg.accept_error_backoff_initial_ms,
        .accept_error_backoff_max_ms = cfg.accept_error_backoff_max_ms,
        .reuse_address = cfg.reuse_address,
        .http_runtime = http_runtime,
        .handler_thread_stack_size = metadata_http_server.catalog_handler_stack_size,
    }).normalized();
}

test "metadata listener resolves connection and request capacities once" {
    const config = metadataAdminHttpxConfig(.{
        .max_connection_threads = 0,
        .max_active_requests = 0,
    }, null);
    try std.testing.expectEqual(metadata_http_server.catalog_handler_stack_size, config.handler_thread_stack_size);
    try std.testing.expectEqual(@as(u32, 256), config.max_connections);
    try std.testing.expectEqual(@as(u32, 32), config.max_request_tasks);
    try std.testing.expectEqual(@as(u32, 32), config.max_h1_inflight_bodies);
}

const MetadataAdminHttpRuntime = struct {
    alloc: std.mem.Allocator,
    cfg: raft_transport.StdHttpListenerConfig,
    mux: *MetadataAdminMux,
    server: httpx.Server,
    listener_task: httpx.ListenerTask,
    api_lane_lease: @import("antfly_local_sources").storage_background_runtime.BackendRuntime.ApiLaneLease,

    fn init(
        alloc: std.mem.Allocator,
        backend_runtime: *@import("antfly_local_sources").storage_background_runtime.BackendRuntime,
        http_runtime: *httpx.HttpRuntime,
        cfg: raft_transport.StdHttpListenerConfig,
        mux: *MetadataAdminMux,
        app: *hosted_catalog.Application,
    ) !*MetadataAdminHttpRuntime {
        var api_lane_lease = try backend_runtime.acquireApiLane();
        errdefer api_lane_lease.release();
        const runtime = try alloc.create(MetadataAdminHttpRuntime);
        errdefer alloc.destroy(runtime);
        runtime.* = .{
            .alloc = alloc,
            .cfg = cfg,
            .mux = mux,
            .server = httpx.Server.initWithConfig(alloc, api_lane_lease.io(), metadataAdminHttpxConfig(cfg, http_runtime)),
            .listener_task = undefined,
            .api_lane_lease = api_lane_lease,
        };
        errdefer runtime.server.deinit();
        runtime.listener_task = httpx.ListenerTask.init(&runtime.server);
        try app.register(&runtime.server, .{
            .service_auth = .{ .kernel = catalog_admission.middleware(runtime, .kernel) },
            .probes = true,
            .agent_mcp = runtime.mux.svc.agent_job_mount != null,
        });
        try runtime.mux.admin.registerRoutes(&runtime.server);
        return runtime;
    }

    fn start(self: *MetadataAdminHttpRuntime) !void {
        try self.listener_task.start();
    }

    fn stop(self: *MetadataAdminHttpRuntime) void {
        self.stopWithDeadline(runtime_lifecycle.ShutdownDeadline.afterMilliseconds(30_000));
    }

    fn stopWithDeadline(self: *MetadataAdminHttpRuntime, deadline: runtime_lifecycle.ShutdownDeadline) void {
        self.listener_task.shutdown(deadline.remainingMilliseconds());
        self.listener_task.join() catch |err| {
            std.log.err("metadata admin listener failed during shutdown err={s}", .{@errorName(err)});
        };
    }

    pub fn deinit(self: *MetadataAdminHttpRuntime) void {
        self.stop();
        self.deinitStopped();
    }

    fn deinitStopped(self: *MetadataAdminHttpRuntime) void {
        const alloc = self.alloc;
        self.server.deinit();
        self.api_lane_lease.release();
        alloc.destroy(self);
    }

    fn baseUri(self: *MetadataAdminHttpRuntime, alloc: std.mem.Allocator) ![]u8 {
        const address = self.server.boundAddress() orelse return error.MissingAdminListener;
        return try std.fmt.allocPrint(alloc, "http://{f}", .{address});
    }

    pub fn readError(_: *MetadataAdminHttpRuntime, err: anyerror) anyerror {
        return err;
    }

    pub fn admitWorker(self: *MetadataAdminHttpRuntime, worker: catalog_admission.Worker) !catalog_admission.Handling {
        switch (worker) {
            .rewrite, .privacy, .transaction_status, .agent => return .routed,
            .restore => {
                const term = self.mux.svc.localMetadataLeadershipTerm() orelse return .unavailable;
                if (!try self.mux.ensureRestoreLeadershipIfLocalLeader()) return .unavailable;
                // Recheck even when the local store was loaded in this term.
                // An isolated voter can retain the same cached term.
                try self.mux.svc.ensureLinearizableRead();
                if (self.mux.svc.localMetadataLeadershipTerm() != term) return .unavailable;
                return .local;
            },
        }
    }
};

const MetadataAdminMux = struct {
    admin: *metadata_http_server.MetadataHttpServer,
    app: *hosted_catalog.Application,
    svc: *service.MetadataHttpService,
    restore_leadership_mutex: std.atomic.Mutex = .unlocked,
    dispatch: restore_dispatch.Dispatch = .{},

    fn ensureRestoreLeadershipIfLocalLeader(self: *MetadataAdminMux) !bool {
        _ = self.acquirePopulationWork(.{}) catch |err| return if (err == error.NotLeader) false else err;
        return true;
    }

    fn acquirePopulationWork(self: *MetadataAdminMux, context: api_operation.RequestContext) !api_operation.GroupWorkToken {
        // Serialize both the supervisor wake and request-triggered admission.
        // A term may be reused by a restored catalog with a new incarnation.
        platform_sync.lockYielding(&self.restore_leadership_mutex);
        defer self.restore_leadership_mutex.unlock();
        try context.ensureActive();
        const token = self.svc.acquireCatalogWork(context) catch |err| {
            // A cancelled request cannot take down an active dispatcher.
            if (err == error.NotLeader) self.dispatch.suspendWork();
            return err;
        };
        if (self.dispatch.readyFor(token)) return token;
        self.dispatch.suspendWork();
        try self.svc.ensureLinearizableReadWithContext(context);
        const session = @import("catalog_session.zig");
        try session.validateWorkAuthority(self.svc, try session.assignedContext(context, token));
        try self.dispatch.prepare(&self.app.server, token);
        return token;
    }
};

fn ownsCatalogWork(ptr: *anyopaque, group: u64) bool {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    return group == svc.metadata_group_id and svc.localMetadataLeadershipTerm() != null;
}

fn captureCatalogWork(ptr: *anyopaque, group: u64, request: api_operation.RequestContext) !api_operation.GroupWorkToken {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    if (group != svc.metadata_group_id) return error.NotLeader;
    return svc.acquireCatalogWork(request);
}

fn captureRestoreWork(ptr: *anyopaque, generation: u64, request: api_operation.RequestContext) !api_operation.GroupWorkToken {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    const current = try svc.acquireCatalogWork(request);
    if (current.generation != generation) return error.NotLeader;
    return current;
}

const RaftRestoreSession = struct {
    svc: *service.MetadataHttpService,
    store: *metadata_storage.ApplyStore,
    alloc: std.mem.Allocator,
    group_id: u64,
    owner: api_operation.GroupWorkToken,
    locked: bool,

    pub fn begin(ptr: *anyopaque, term: u64, command: metadata_storage.TransitionCommand, admission: restore_persistence.Admission) !@This() {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        const owner = try captureRestoreWork(ptr, term, .{});
        const request: api_operation.RequestContext = .{ .metadata_work = owner };
        if (command == .create_restore_job_with_staging)
            try service.ensureQueryPopulationDecoderWithContext(svc, command.create_restore_job_with_staging.plan_json, request);
        const store = svc.projectedStore() orelse return error.MissingMetadataStore;
        if (admission.version) |version| {
            if (admission.durable) try service.ensureDurableDecoderActivation(svc, request, version);
            const ready = try svc.ensureTableTopologyProtocolReadyWithContext(request, version);
            svc.lockCatalogMutation();
            errdefer svc.unlockCatalogMutation();
            try svc.validateTableTopologyProtocolReadinessWithContext(request, ready);
            try @import("catalog_session.zig").validateWorkAuthority(svc, request);
        }
        return .{
            .svc = svc,
            .store = store,
            .alloc = svc.alloc,
            .group_id = svc.metadata_group_id,
            .owner = owner,
            .locked = admission.version != null,
        };
    }

    pub fn commit(self: *@This(), command: metadata_storage.TransitionCommand) !void {
        const request: api_operation.RequestContext = .{ .metadata_work = self.owner };
        const receipt = try @import("catalog_session.zig").commitConditional(self.svc, request, command);
        try @import("transition_commit.zig").awaitReceipt(self.svc, request, receipt, .workflow);
    }

    pub fn end(self: *@This()) void {
        if (self.locked) self.svc.unlockCatalogMutation();
    }
};

fn metadataRestoreJobPersistence(svc: *service.MetadataHttpService) restore_jobs.ReplicatedPersistence {
    const mutations = restore_persistence.Mutations(RaftRestoreSession);
    return restore_jobs.ReplicatedPersistence.fromLocal(svc, .{
        .work_authority = .{ .acquire = metadataJobAcquire, .publish = metadataJobPublish },
        .job_state = .{ .get = metadataJobStateGet, .scan = metadataJobStateScan, .cas = metadataJobStateCas },
        .delete_matching = mutations.deleteMatching,
        .create = mutations.create,
        .create_with_staging = mutations.createWithStaging,
        .load = metadataRestoreJobLoad,
        .get = metadataRestoreJobGet,
        .put = mutations.put,
        .delete = mutations.delete,
        .delete_many = mutations.deleteMany,
    });
}

fn metadataRestoreJobGet(ptr: *anyopaque, alloc: std.mem.Allocator, key: []const u8) !?[]u8 {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    if (svc.localMetadataLeadershipTerm() == null) return error.NotLeader;
    try svc.ensureLinearizableRead();
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return try store.getRestoreJobRecord(alloc, svc.metadata_group_id, key);
}

fn metadataRestoreJobLoad(ptr: *anyopaque, alloc: std.mem.Allocator) ![]restore_jobs.ReplicatedPersistence.OwnedRow {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return restore_persistence.load(store, svc.metadata_group_id, alloc);
}

fn metadataRestoreLeadershipIsCurrent(ptr: *anyopaque, leadership_term: u64) bool {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    return svc.localMetadataLeadershipTerm() == leadership_term;
}

fn metadataStoreGroupRouter(svc: *service.MetadataHttpService) api_table_router.HostedGroupRouter {
    return .{
        .ptr = svc,
        .vtable = &.{
            .local_node_id = metadataStoreRouterLocalNodeId,
            .local_status = metadataStoreRouterLocalStatus,
            .group_node_ids = metadataStoreRouterGroupNodeIds,
            .node_status = metadataStoreRouterNodeStatus,
            .node_base_uri = metadataStoreRouterNodeBaseUri,
            .node_base_uri_for_group = metadataStoreRouterNodeBaseUriForGroup,
        },
    };
}

fn observeReadEndpointFailure(ptr: *anyopaque, uri: []const u8) void {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    svc.read_endpoint_backoff.observe(uri, @import("antfly_platform").time.monotonicNs());
}

fn metadataDataBearingStoreGroupRouter(svc: *service.MetadataHttpService) api_table_router.HostedGroupRouter {
    return .{
        .ptr = svc,
        .vtable = &.{
            .local_node_id = metadataStoreRouterLocalNodeId,
            .local_status = metadataStoreRouterLocalStatus,
            .group_leader_node_id = metadataDataBearingStoreRouterGroupLeaderNodeId,
            .group_node_ids = metadataDataBearingStoreRouterGroupNodeIds,
            .node_status = metadataDataBearingStoreRouterNodeStatus,
            .node_base_uri = metadataStoreRouterNodeBaseUri,
            .node_base_uri_for_group = metadataStoreRouterNodeBaseUriForGroup,
            .resolve_group_routes = metadataDataBearingStoreRouterGroupRoutes,
            .observe_read_endpoint_failure = observeReadEndpointFailure,
        },
    };
}

// SQL sessions belong to the public metadata API cohort. Data routing keeps
// its no-local-replica identity, while session/proof routing names the actual
// metadata issuer and uses its orchestration endpoint across public API pods.
fn metadataSessionRouter(svc: *service.MetadataHttpService) api_table_router.HostedGroupRouter {
    return .{ .ptr = svc, .vtable = &.{
        .local_node_id = metadataSessionLocalNodeId,
        .local_status = metadataStoreRouterLocalStatus,
        .group_leader_node_id = metadataDataBearingStoreRouterGroupLeaderNodeId,
        .group_node_ids = metadataDataBearingStoreRouterGroupNodeIds,
        .node_status = metadataDataBearingStoreRouterNodeStatus,
        .node_base_uri = metadataSessionNodeBaseUri,
        .node_base_uri_for_group = metadataStoreRouterNodeBaseUriForGroup,
        .resolve_group_routes = metadataDataBearingStoreRouterGroupRoutes,
    } };
}
fn metadataSessionLocalNodeId(ptr: *anyopaque) u64 {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    return svc.raft.host.http_host.host.cfg.local_node_id;
}
fn metadataSessionNodeBaseUri(ptr: *anyopaque, alloc: std.mem.Allocator, node_id: u64, budget: api_table_router.RouteBudget) !?[]u8 {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    return hosted_catalog.issuerEndpoint(alloc, node_id, svc.reallocation_protocol_peers, null, metadataDataBearingStoreGroupRouter(svc).withBudget(budget));
}
fn metadataStoreRouterLocalNodeId(ptr: *anyopaque) u64 {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    if (!svc.local_data_owner) return 0;
    return svc.raft.host.http_host.host.cfg.local_node_id;
}

fn metadataStoreRouterLocalStatus(_: *anyopaque, _: u64) raft_host.HostedReplicaStatus {
    return .absent;
}

fn metadataStoreRouterNodeStatus(ptr: *anyopaque, node_id: u64, group_id: u64, budget: api_table_router.RouteBudget) raft_host.HostedReplicaStatus {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    var snapshot = loadMetadataRoutingSnapshot(svc, svc.alloc, budget) catch return .absent;
    defer snapshot.deinit(svc, svc.alloc);
    const store = storeForNode(snapshot.stores, node_id) orelse return .absent;
    if (!store.live or !std.mem.eql(u8, store.health_class, "healthy")) return .absent;
    if (!nodeHasGroupPlacement(snapshot.placements, group_id, node_id)) return .absent;
    return .active;
}

fn metadataDataBearingStoreRouterNodeStatus(ptr: *anyopaque, node_id: u64, group_id: u64, budget: api_table_router.RouteBudget) raft_host.HostedReplicaStatus {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    var snapshot = loadMetadataRoutingSnapshot(svc, svc.alloc, budget) catch return .absent;
    defer snapshot.deinit(svc, svc.alloc);
    const store = storeForNode(snapshot.stores, node_id) orelse return .absent;
    if (!store.live or !std.mem.eql(u8, store.health_class, "healthy")) return .absent;
    if (!nodeHasReadableGroupPlacement(snapshot.placements, group_id, node_id)) return .absent;
    if (!storeHasGroupData(store, group_id)) return .absent;
    return .active;
}

fn metadataDataBearingStoreRouterGroupLeaderNodeId(ptr: *anyopaque, group_id: u64, budget: api_table_router.RouteBudget) ?u64 {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    var snapshot = loadMetadataRoutingSnapshot(svc, svc.alloc, budget) catch return null;
    defer snapshot.deinit(svc, svc.alloc);
    const candidate = bestDataBearingStoreCandidate(snapshot.stores, snapshot.placements, group_id) orelse return null;
    if (!candidate.local_leader) return null;
    return candidate.node_id;
}

fn metadataDataBearingStoreRouterGroupNodeIds(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, budget: api_table_router.RouteBudget) ![]u64 {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    var snapshot = try loadMetadataRoutingSnapshot(svc, svc.alloc, budget);
    defer snapshot.deinit(svc, svc.alloc);

    var candidates = std.ArrayListUnmanaged(DataBearingStoreCandidate).empty;
    defer candidates.deinit(alloc);
    for (snapshot.stores) |store| {
        const candidate = dataBearingStoreCandidate(store, snapshot.placements, group_id) orelse continue;
        try candidates.append(alloc, candidate);
    }
    stable_sort.sort(DataBearingStoreCandidate, candidates.items, {}, struct {
        fn lessThan(_: void, a: DataBearingStoreCandidate, b: DataBearingStoreCandidate) bool {
            return dataBearingStoreCandidateLessThan(a, b);
        }
    }.lessThan);

    const out = try alloc.alloc(u64, candidates.items.len);
    errdefer alloc.free(out);
    for (candidates.items, 0..) |candidate, i| out[i] = candidate.node_id;
    return out;
}

fn metadataDataBearingStoreRouterGroupRoutes(ptr: *anyopaque, alloc: std.mem.Allocator, group_ids: []const u64, policy: api_table_router.RoutePolicy, budget: api_table_router.RouteBudget) !?[]api_table_router.GroupRoute {
    try budget.check();
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    // Metadata nodes never own data replicas, so both policies use the same
    // remote ordering: the comparator prefers a leader and otherwise returns
    // the strongest healthy data-bearing replica.
    _ = policy;
    var snapshot = try loadMetadataRoutingSnapshot(svc, svc.alloc, budget);
    defer snapshot.deinit(svc, svc.alloc);
    try budget.check();
    const local_node_id = svc.raft.host.http_host.host.cfg.local_node_id;

    const GroupNodeKey = struct { group_id: u64, node_id: u64 };
    const ServingSummary = struct { first_node_id: u64, has_other_node: bool = false };
    const CandidateState = struct {
        candidate: DataBearingStoreCandidate,
        api_url: []const u8,
        has_data: bool = false,
    };

    var requested_groups = std.AutoHashMapUnmanaged(u64, void).empty;
    defer requested_groups.deinit(alloc);
    try requested_groups.ensureTotalCapacity(alloc, @intCast(group_ids.len));
    for (group_ids, 0..) |group_id, i| {
        if (i % 64 == 0) try budget.check();
        requested_groups.putAssumeCapacity(group_id, {});
    }

    // Build readability once. In particular, a draining source remains
    // readable only until another serving replica exists for that group.
    var serving_by_group = std.AutoHashMapUnmanaged(u64, ServingSummary).empty;
    defer serving_by_group.deinit(alloc);
    try serving_by_group.ensureTotalCapacity(alloc, @intCast(group_ids.len));
    for (snapshot.placements, 0..) |intent, i| {
        if (i % 64 == 0) try budget.check();
        if (intent.serving_state != .serving or !requested_groups.contains(intent.record.group_id)) continue;
        const entry = serving_by_group.getOrPutAssumeCapacity(intent.record.group_id);
        if (!entry.found_existing) {
            entry.value_ptr.* = .{ .first_node_id = intent.record.local_node_id };
        } else if (entry.value_ptr.first_node_id != intent.record.local_node_id) {
            entry.value_ptr.has_other_node = true;
        }
    }

    var readable_replicas = std.AutoHashMapUnmanaged(GroupNodeKey, void).empty;
    defer readable_replicas.deinit(alloc);
    try readable_replicas.ensureTotalCapacity(alloc, @intCast(snapshot.placements.len));
    for (snapshot.placements, 0..) |intent, i| {
        if (i % 64 == 0) try budget.check();
        if (!requested_groups.contains(intent.record.group_id)) continue;
        const readable = switch (intent.serving_state) {
            .serving => true,
            .draining => if (serving_by_group.get(intent.record.group_id)) |summary|
                summary.first_node_id == intent.record.local_node_id and !summary.has_other_node
            else
                true,
            .planned, .bootstrapping, .replaying, .cutover_ready, .retiring => false,
        };
        if (readable) readable_replicas.putAssumeCapacity(.{
            .group_id = intent.record.group_id,
            .node_id = intent.record.local_node_id,
        }, {});
    }

    // Aggregate all requested store/group observations in one pass. Candidate
    // count cannot exceed readable placement count, so this stays bounded by
    // the routing snapshot rather than by groups × stores × placements.
    var candidates = std.AutoHashMapUnmanaged(GroupNodeKey, CandidateState).empty;
    defer candidates.deinit(alloc);
    try candidates.ensureTotalCapacity(alloc, @intCast(snapshot.placements.len));
    for (snapshot.stores, 0..) |store, i| {
        if (i % 64 == 0) try budget.check();
        if ((svc.local_data_owner and store.node_id == local_node_id) or store.api_url.len == 0 or
            !store.live or !std.mem.eql(u8, store.health_class, "healthy")) continue;

        for (store.group_statuses, 0..) |status, j| {
            if (j % 64 == 0) try budget.check();
            const key = GroupNodeKey{ .group_id = status.group_id, .node_id = store.node_id };
            if (!requested_groups.contains(status.group_id) or !readable_replicas.contains(key)) continue;
            const entry = candidates.getOrPutAssumeCapacity(key);
            if (!entry.found_existing) entry.value_ptr.* = .{
                .candidate = .{ .node_id = store.node_id, .store_id = store.store_id },
                .api_url = store.api_url,
            };
            const state = entry.value_ptr;
            state.candidate.observeLeadership(status.raft_term, status.local_leader);
            state.has_data = state.has_data or !status.empty or status.doc_count > 0 or status.disk_bytes > 1024;
            state.candidate.doc_count = @max(state.candidate.doc_count, status.doc_count);
            state.candidate.disk_bytes = @max(state.candidate.disk_bytes, status.disk_bytes);
            state.candidate.updated_at_millis = @max(state.candidate.updated_at_millis, status.updated_at_millis);
        }
        for (store.runtime_statuses, 0..) |status, j| {
            if (j % 64 == 0) try budget.check();
            const key = GroupNodeKey{ .group_id = status.group_id, .node_id = store.node_id };
            if (!requested_groups.contains(status.group_id) or !readable_replicas.contains(key)) continue;
            const entry = candidates.getOrPutAssumeCapacity(key);
            if (!entry.found_existing) entry.value_ptr.* = .{
                .candidate = .{ .node_id = store.node_id, .store_id = store.store_id },
                .api_url = store.api_url,
            };
            const state = entry.value_ptr;
            state.has_data = state.has_data or status.doc_count > 0 or status.disk_bytes > 1024;
            state.candidate.doc_count = @max(state.candidate.doc_count, status.doc_count);
            state.candidate.disk_bytes = @max(state.candidate.disk_bytes, status.disk_bytes);
            state.candidate.updated_at_millis = @max(
                state.candidate.updated_at_millis,
                @divTrunc(status.updated_at_ns, std.time.ns_per_ms),
            );
        }
    }

    var best_by_group = std.AutoHashMapUnmanaged(u64, CandidateState).empty;
    defer best_by_group.deinit(alloc);
    try best_by_group.ensureTotalCapacity(alloc, @intCast(group_ids.len));
    const now_ns = @import("antfly_platform").time.monotonicNs();
    var candidate_iterator = candidates.iterator();
    var candidate_visits: usize = 0;
    while (candidate_iterator.next()) |entry| {
        if (candidate_visits % 64 == 0) try budget.check();
        candidate_visits += 1;
        var candidate = entry.value_ptr.*;
        if (!candidate.has_data and !candidate.candidate.local_leader) continue;
        // Only rank already readable placements. A stale leader report can
        // outlive its endpoint, but a sole candidate must still be probed.
        candidate.candidate.cooling_down = svc.read_endpoint_backoff.coolingDown(candidate.api_url, now_ns);
        const best = best_by_group.getOrPutAssumeCapacity(entry.key_ptr.group_id);
        if (!best.found_existing or dataBearingStoreCandidateLessThan(candidate.candidate, best.value_ptr.candidate))
            best.value_ptr.* = candidate;
    }

    const routes = try alloc.alloc(api_table_router.GroupRoute, group_ids.len);
    var initialized: usize = 0;
    errdefer {
        for (routes[0..initialized]) |*route| route.deinit(alloc);
        alloc.free(routes);
    }
    for (group_ids, 0..) |group_id, index| {
        if (index % 64 == 0) try budget.check();
        const best = best_by_group.get(group_id) orelse {
            for (routes[0..initialized]) |*route| route.deinit(alloc);
            alloc.free(routes);
            return null;
        };
        routes[index] = .{ .remote = .{
            .node_id = best.candidate.node_id,
            .base_uri = try alloc.dupe(u8, best.api_url),
        } };
        initialized += 1;
    }
    return routes;
}

fn metadataStoreRouterGroupNodeIds(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, budget: api_table_router.RouteBudget) ![]u64 {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    const placements = try svc.listProjectedPlacementIntentsWithBudget(svc.alloc, budget.routing());
    defer svc.freeProjectedPlacementIntents(svc.alloc, placements);
    var node_ids = std.ArrayListUnmanaged(u64).empty;
    errdefer node_ids.deinit(alloc);
    for (placements) |intent| {
        if (intent.record.group_id != group_id) continue;
        try node_ids.append(alloc, intent.record.local_node_id);
    }
    return try node_ids.toOwnedSlice(alloc);
}

fn metadataStoreRouterNodeBaseUri(ptr: *anyopaque, alloc: std.mem.Allocator, node_id: u64, budget: api_table_router.RouteBudget) !?[]u8 {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    return svc.projectedStoreEndpointWithBudget(alloc, node_id, budget.routing());
}

fn metadataStoreRouterNodeBaseUriForGroup(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, node_id: u64, budget: api_table_router.RouteBudget) !?[]u8 {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    var snapshot = try loadMetadataRoutingSnapshot(svc, svc.alloc, budget);
    defer snapshot.deinit(svc, svc.alloc);
    if (!nodeHasReadableGroupPlacement(snapshot.placements, group_id, node_id)) return null;
    const store = storeForNode(snapshot.stores, node_id) orelse return null;
    if (store.api_url.len == 0) return null;
    return try alloc.dupe(u8, store.api_url);
}

const MetadataRoutingSnapshot = struct {
    stores: []metadata_mod.StoreRecord,
    placements: []raft_reconciler.PlacementIntent,

    pub fn deinit(self: *MetadataRoutingSnapshot, svc: *service.MetadataHttpService, alloc: std.mem.Allocator) void {
        svc.freeProjectedPlacementIntents(alloc, self.placements);
        svc.freeProjectedStores(alloc, self.stores);
        self.* = undefined;
    }
};

fn loadMetadataRoutingSnapshot(svc: *service.MetadataHttpService, alloc: std.mem.Allocator, budget: api_table_router.RouteBudget) !MetadataRoutingSnapshot {
    var snapshot = MetadataRoutingSnapshot{
        .stores = &.{},
        .placements = &.{},
    };
    errdefer snapshot.deinit(svc, alloc);
    snapshot.stores = try svc.listProjectedStoresWithBudget(alloc, budget.routing());
    snapshot.placements = try svc.listProjectedPlacementIntentsWithBudget(alloc, budget.routing());
    try budget.check();
    return snapshot;
}

fn storeForNode(stores: []const metadata_mod.StoreRecord, node_id: u64) ?metadata_mod.StoreRecord {
    for (stores) |store| {
        if (store.node_id == node_id) return store;
    }
    return null;
}

fn storeHasGroupData(store: metadata_mod.StoreRecord, group_id: u64) bool {
    for (store.group_statuses) |status| {
        if (status.group_id != group_id) continue;
        if (status.local_leader) return true;
        if (!status.empty or status.doc_count > 0 or status.disk_bytes > 1024) return true;
    }
    for (store.runtime_statuses) |status| {
        if (status.group_id != group_id) continue;
        if (status.doc_count > 0 or status.disk_bytes > 1024) return true;
    }
    return false;
}

const DataBearingStoreCandidate = struct {
    cooling_down: bool = false,
    node_id: u64,
    store_id: u64,
    local_leader: bool = false,
    doc_count: u64 = 0,
    disk_bytes: u64 = 0,
    updated_at_millis: u64 = 0,
    raft_term: u64 = 0,

    fn observeLeadership(self: *DataBearingStoreCandidate, term: u64, leader: bool) void {
        if (term < self.raft_term) return;
        if (term > self.raft_term) self.local_leader = false;
        self.raft_term = term;
        self.local_leader = self.local_leader or leader;
    }
};

fn bestDataBearingStoreCandidate(
    stores: []const metadata_mod.StoreRecord,
    placements: []const raft_reconciler.PlacementIntent,
    group_id: u64,
) ?DataBearingStoreCandidate {
    var best: ?DataBearingStoreCandidate = null;
    for (stores) |store| {
        const candidate = dataBearingStoreCandidate(store, placements, group_id) orelse continue;
        if (best == null or dataBearingStoreCandidateLessThan(candidate, best.?)) {
            best = candidate;
        }
    }
    return best;
}

fn dataBearingStoreCandidate(
    store: metadata_mod.StoreRecord,
    placements: []const raft_reconciler.PlacementIntent,
    group_id: u64,
) ?DataBearingStoreCandidate {
    if (!store.live or !std.mem.eql(u8, store.health_class, "healthy")) return null;
    if (!nodeHasReadableGroupPlacement(placements, group_id, store.node_id)) return null;

    var candidate = DataBearingStoreCandidate{
        .node_id = store.node_id,
        .store_id = store.store_id,
    };
    var has_data = false;
    for (store.group_statuses) |status| {
        if (status.group_id != group_id) continue;
        candidate.observeLeadership(status.raft_term, status.local_leader);
        if (!status.empty or status.doc_count > 0 or status.disk_bytes > 1024) has_data = true;
        if (status.doc_count > candidate.doc_count) candidate.doc_count = status.doc_count;
        if (status.disk_bytes > candidate.disk_bytes) candidate.disk_bytes = status.disk_bytes;
        if (status.updated_at_millis > candidate.updated_at_millis) candidate.updated_at_millis = status.updated_at_millis;
    }
    for (store.runtime_statuses) |status| {
        if (status.group_id != group_id) continue;
        if (status.doc_count > 0 or status.disk_bytes > 1024) has_data = true;
        if (status.doc_count > candidate.doc_count) candidate.doc_count = status.doc_count;
        if (status.disk_bytes > candidate.disk_bytes) candidate.disk_bytes = status.disk_bytes;
        const updated_at_millis = @divTrunc(status.updated_at_ns, std.time.ns_per_ms);
        if (updated_at_millis > candidate.updated_at_millis) candidate.updated_at_millis = updated_at_millis;
    }
    return if (has_data or candidate.local_leader) candidate else null;
}

fn dataBearingStoreCandidateLessThan(a: DataBearingStoreCandidate, b: DataBearingStoreCandidate) bool {
    if (a.cooling_down != b.cooling_down) return !a.cooling_down;
    if (a.local_leader != b.local_leader) return a.local_leader;
    // A stopped leader can remain healthy in the projected store list
    // until its lease expires. Prefer the new leader's Raft term over
    // size estimates and timestamps from unrelated clocks. This only
    // selects a route. Admission still requires the owner's ReadIndex.
    if (a.local_leader and a.raft_term != b.raft_term) return a.raft_term > b.raft_term;
    if (a.doc_count != b.doc_count) return a.doc_count > b.doc_count;
    if (a.disk_bytes != b.disk_bytes) return a.disk_bytes > b.disk_bytes;
    if (a.updated_at_millis != b.updated_at_millis) return a.updated_at_millis > b.updated_at_millis;
    return a.store_id < b.store_id;
}

test "metadata read routing prefers a new leader over a larger obsolete leader" {
    var old = DataBearingStoreCandidate{ .node_id = 4, .store_id = 4, .doc_count = 100, .disk_bytes = 8192, .updated_at_millis = 900 };
    var current = DataBearingStoreCandidate{ .node_id = 5, .store_id = 5, .doc_count = 3, .disk_bytes = 4096, .updated_at_millis = 200 };
    old.observeLeadership(5, true);
    current.observeLeadership(6, true);
    try std.testing.expect(dataBearingStoreCandidateLessThan(current, old));
    try std.testing.expect(!dataBearingStoreCandidateLessThan(old, current));
    current.observeLeadership(7, false);
    current.observeLeadership(6, true);
    try std.testing.expect(!current.local_leader);
    // Equal or unknown terms keep the previous size tie break.
    old.observeLeadership(7, true);
    current.observeLeadership(7, true);
    try std.testing.expect(dataBearingStoreCandidateLessThan(old, current));
}

fn nodeHasGroupPlacement(placements: []const raft_reconciler.PlacementIntent, group_id: u64, node_id: u64) bool {
    for (placements) |intent| {
        if (intent.record.group_id == group_id and intent.record.local_node_id == node_id) return true;
    }
    return false;
}

fn nodeHasReadableGroupPlacement(placements: []const raft_reconciler.PlacementIntent, group_id: u64, node_id: u64) bool {
    for (placements) |intent| {
        if (intent.record.group_id != group_id or intent.record.local_node_id != node_id) continue;
        return raft_reconciler.placementReadableWithPeers(placements, intent);
    }
    return false;
}

fn metadataLocalShardOperationAdapter(svc: *service.MetadataHttpService) ?raft_shard_ops.ShardOperationAdapter {
    if (svc.raft.local_transition_runtime == null) return null;
    return .{
        .ptr = svc,
        .vtable = &.{
            .observe_split = observeSplit,
            .observe_merge = observeMerge,
            .prepare_split_source = prepareSplitSource,
            .start_split_source = startSplitSource,
            .bootstrap_split_destination = bootstrapSplitDestination,
            .catch_up_split_destination = catchUpSplitDestination,
            .finalize_split_source = finalizeSplitSource,
            .rollback_split = rollbackSplit,
            .accept_merge_receiver = acceptMergeReceiver,
            .catch_up_merge_receiver = catchUpMergeReceiver,
            .finalize_merge = finalizeMerge,
            .rollback_merge = rollbackMerge,
        },
    };
}

fn metadataLocalShardDbAdapter(svc: *service.MetadataHttpService) metadata_mod.ShardDbAdapter {
    return .{
        .ptr = svc,
        .vtable = &.{
            .fetch_median_key = fetchMedianKey,
            .schema_index_ready = schemaIndexReady,
            .activate_index = activateIndex,
        },
    };
}

fn activateIndex(
    ptr: *anyopaque,
    alloc: std.mem.Allocator,
    target: metadata_mod.IndexActivationTarget,
) !metadata_mod.IndexActivationProgress {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    const adapter = svc.local_shard_db_adapter orelse return error.GroupLeaderUnavailable;
    return try adapter.activateIndex(alloc, target);
}

fn fetchMedianKey(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64) !?[]u8 {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    if (svc.local_shard_db_adapter) |adapter| return try adapter.fetchMedianKey(alloc, group_id);
    if (comptime control_only_storage_sources) return error.StorageKernelOwnerUnavailable;
    const replica_root_dir = svc.replica_root_dir orelse return error.UnsupportedOperation;
    var shard_db = metadata_mod.FallbackLocalShardDbAdapter{
        .replica_root_dir = replica_root_dir,
        .backend_runtime = try svc.ensureBackendRuntime(),
    };
    return try shard_db.adapter().fetchMedianKey(alloc, group_id);
}

fn schemaIndexReady(
    ptr: *anyopaque,
    alloc: std.mem.Allocator,
    table_name: []const u8,
    group_id: u64,
    schema_version: u32,
    read_schema_version: u32,
) !bool {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    if (svc.local_shard_db_adapter) |adapter| {
        return try adapter.schemaIndexReady(alloc, table_name, group_id, schema_version, read_schema_version);
    }
    if (comptime control_only_storage_sources) return error.StorageKernelOwnerUnavailable;
    const replica_root_dir = svc.replica_root_dir orelse return error.UnsupportedOperation;
    var shard_db = metadata_mod.FallbackLocalShardDbAdapter{
        .replica_root_dir = replica_root_dir,
        .backend_runtime = try svc.ensureBackendRuntime(),
    };
    return try shard_db.adapter().schemaIndexReady(alloc, table_name, group_id, schema_version, read_schema_version);
}

fn observeSplit(ptr: *anyopaque, _: u64, record: transition_state.SplitTransitionRecord) !transition_state.SplitObservation {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    const runtime = svc.raft.local_transition_runtime orelse return error.UnsupportedOperation;
    return try runtime.shardOperationAdapter().observeSplit(record);
}

fn observeMerge(ptr: *anyopaque, _: u64, record: transition_state.MergeTransitionRecord) !transition_state.MergeObservation {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    const runtime = svc.raft.local_transition_runtime orelse return error.UnsupportedOperation;
    return try runtime.shardOperationAdapter().observeMerge(record);
}

fn prepareSplitSource(ptr: *anyopaque, _: u64, op: @FieldType(metadata_mod.TransitionAction, "prepare_split_source")) !void {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    const runtime = svc.raft.local_transition_runtime orelse return error.UnsupportedOperation;
    try runtime.shardOperationAdapter().execute(.{ .prepare_split_source = op });
}

fn startSplitSource(ptr: *anyopaque, _: u64, op: @FieldType(metadata_mod.TransitionAction, "start_split_source")) !void {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    const runtime = svc.raft.local_transition_runtime orelse return error.UnsupportedOperation;
    try runtime.shardOperationAdapter().execute(.{ .start_split_source = op });
}

fn bootstrapSplitDestination(ptr: *anyopaque, _: u64, op: @FieldType(metadata_mod.TransitionAction, "bootstrap_split_destination")) !void {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    const runtime = svc.raft.local_transition_runtime orelse return error.UnsupportedOperation;
    try runtime.shardOperationAdapter().execute(.{ .bootstrap_split_destination = op });
}

fn catchUpSplitDestination(ptr: *anyopaque, _: u64, op: @FieldType(metadata_mod.TransitionAction, "catch_up_split_destination")) !void {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    const runtime = svc.raft.local_transition_runtime orelse return error.UnsupportedOperation;
    try runtime.shardOperationAdapter().execute(.{ .catch_up_split_destination = op });
}

fn finalizeSplitSource(ptr: *anyopaque, _: u64, op: @FieldType(metadata_mod.TransitionAction, "finalize_split_source")) !void {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    const runtime = svc.raft.local_transition_runtime orelse return error.UnsupportedOperation;
    try runtime.shardOperationAdapter().execute(.{ .finalize_split_source = op });
}

fn rollbackSplit(ptr: *anyopaque, _: u64, op: @FieldType(metadata_mod.TransitionAction, "rollback_split")) !void {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    const runtime = svc.raft.local_transition_runtime orelse return error.UnsupportedOperation;
    try runtime.shardOperationAdapter().execute(.{ .rollback_split = op });
}

fn acceptMergeReceiver(ptr: *anyopaque, _: u64, op: @FieldType(metadata_mod.TransitionAction, "accept_merge_receiver")) !void {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    const runtime = svc.raft.local_transition_runtime orelse return error.UnsupportedOperation;
    try runtime.shardOperationAdapter().execute(.{ .accept_merge_receiver = op });
}

fn catchUpMergeReceiver(ptr: *anyopaque, _: u64, op: @FieldType(metadata_mod.TransitionAction, "catch_up_merge_receiver")) !void {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    const runtime = svc.raft.local_transition_runtime orelse return error.UnsupportedOperation;
    try runtime.shardOperationAdapter().execute(.{ .catch_up_merge_receiver = op });
}

fn finalizeMerge(ptr: *anyopaque, _: u64, op: @FieldType(metadata_mod.TransitionAction, "finalize_merge")) !void {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    const runtime = svc.raft.local_transition_runtime orelse return error.UnsupportedOperation;
    try runtime.shardOperationAdapter().execute(.{ .finalize_merge = op });
}

fn rollbackMerge(ptr: *anyopaque, _: u64, op: @FieldType(metadata_mod.TransitionAction, "rollback_merge")) !void {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    const runtime = svc.raft.local_transition_runtime orelse return error.UnsupportedOperation;
    try runtime.shardOperationAdapter().execute(.{ .rollback_merge = op });
}

test "metadata server module compiles" {
    _ = MetadataServerConfig;
    _ = MetadataServerDeps;
    _ = MetadataServer;
}

test "metadata server wires hosted shard adapters by default" {
    const raft_engine = @import("raft_engine");

    const Factory = struct {
        alloc: std.mem.Allocator,
        store: *raft_engine.core.MemoryStorage,

        fn iface(self: *@This()) raft_host.ReplicaDescriptorFactory {
            return .{
                .ptr = self,
                .vtable = &.{
                    .build_descriptor = buildDescriptor,
                    .free_descriptor = freeDescriptor,
                },
            };
        }

        fn buildDescriptor(ptr: *anyopaque, record: raft_host.catalog.ReplicaRecord) !raft_engine.runtime.ReplicaDescriptor {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const peers = try self.alloc.dupe(raft_engine.core.types.NodeId, &[_]raft_engine.core.types.NodeId{record.local_node_id});
            return .{
                .group = .{
                    .group_id = record.group_id,
                    .local_node_id = record.local_node_id,
                    .raft_config = .{
                        .id = record.local_node_id,
                        .group_id = record.group_id,
                        .peers = peers,
                        .election_tick = 5,
                        .heartbeat_tick = 1,
                        .pre_vote = false,
                        .check_quorum = true,
                    },
                    .storage = self.store.storage(),
                },
                .bootstrap = .persisted,
            };
        }

        fn freeDescriptor(ptr: *anyopaque, alloc: std.mem.Allocator, desc: *raft_engine.runtime.ReplicaDescriptor) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = alloc;
            self.alloc.free(desc.group.raft_config.peers);
        }
    };

    var store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();
    var factory = Factory{ .alloc = std.testing.allocator, .store = &store };

    var server = try MetadataServer.init(std.testing.allocator, .{
        .http = .{
            .http = .{
                .host = .{
                    .local_node_id = 1,
                    .metadata_group_id = 1991,
                },
                .transport = .{
                    .snapshot = .{ .root_dir = ".zig-cache/tmp/metadata-server-hosted-shard-ops" },
                },
            },
        },
    }, .{
        .http = .{
            .http = .{
                .http = .{
                    .host = .{
                        .descriptor_factory = factory.iface(),
                    },
                },
            },
        },
    });
    defer server.deinit();

    try std.testing.expect(server.owned_hosted_shard_ops != null);
    try std.testing.expect(server.owned_hosted_shard_db != null);
    try std.testing.expect(server.svc.routed_shard_db_adapter != null);
    try std.testing.expect(server.svc.raft.transition_svc != null);
    try std.testing.expect(server.svc.online_merge_runtime == null);
    try std.testing.expect(server.svc.raft.transition_svc.?.online_driver == null);
}

test "metadata server online merge defaults on only for authenticated native deployments" {
    var cfg: MetadataServerConfig = .{ .http = .{ .http = .{ .host = .{ .local_node_id = 1 }, .transport = .{ .snapshot = .{ .root_dir = "unused-online-config" } } } } };
    try std.testing.expect(cfg.online_merge_enabled);
    try std.testing.expect((try onlineMergeCapabilities(cfg)) == null);
    cfg.api_server_cfg.internal_service_secret = "";
    try std.testing.expect((try onlineMergeCapabilities(cfg)) == null);
    cfg.api_server_cfg.internal_service_secret = "online-config-test-secret";
    if (control_only_storage_sources) {
        try (try onlineMergeCapabilities(cfg)).?.require();
    } else try std.testing.expect((try onlineMergeCapabilities(cfg)) == null);
    cfg.api_server_cfg.deployment_mode = .serverless;
    try std.testing.expect((try onlineMergeCapabilities(cfg)) == null);
    cfg.api_server_cfg.deployment_mode = .distributed;
    var node = try @import("antfly_local_sources").common_config.Config.parseFromSlice(std.testing.allocator, "{}");
    defer node.deinit();
    node.deployment_mode = .serverless;
    cfg.api_server_cfg.node_config = &node;
    try std.testing.expect((try onlineMergeCapabilities(cfg)) == null);
    cfg.api_server_cfg.node_config = null;
    cfg.online_merge_enabled = false;
    // Existing transitions still need the fully capable recovery driver.
    if (control_only_storage_sources) {
        try (try onlineMergeCapabilities(cfg)).?.require();
    } else try std.testing.expect((try onlineMergeCapabilities(cfg)) == null);
    try std.testing.expect(@import("antfly_local_sources").storage_db_online_merge_io_contract.max_response_bytes >= 32 * 1024 * 1024);
}

test "metadata server can expose admin listener endpoints" {
    try exerciseMetadataAdminListener(false);
}

test "metadata server joins the admin listener and retires its owner if supervisor startup fails" {
    try exerciseMetadataAdminListener(true);
}

fn exerciseMetadataAdminListener(reject_supervisor: bool) !void {
    const raft_engine = @import("raft_engine");
    const metadata_http_client = @import("http_client.zig");
    const std_http_executor = @import("../raft/transport/std_http_executor.zig");

    const Factory = struct {
        alloc: std.mem.Allocator,
        store: *raft_engine.core.MemoryStorage,

        fn iface(self: *@This()) raft_host.ReplicaDescriptorFactory {
            return .{
                .ptr = self,
                .vtable = &.{
                    .build_descriptor = buildDescriptor,
                    .free_descriptor = freeDescriptor,
                },
            };
        }

        fn buildDescriptor(ptr: *anyopaque, record: raft_host.catalog.ReplicaRecord) !raft_engine.runtime.ReplicaDescriptor {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const peers = try self.alloc.dupe(raft_engine.core.types.NodeId, &[_]raft_engine.core.types.NodeId{record.local_node_id});
            return .{
                .group = .{
                    .group_id = record.group_id,
                    .local_node_id = record.local_node_id,
                    .raft_config = .{
                        .id = record.local_node_id,
                        .group_id = record.group_id,
                        .peers = peers,
                        .election_tick = 5,
                        .heartbeat_tick = 1,
                        .pre_vote = false,
                        .check_quorum = true,
                    },
                    .storage = self.store.storage(),
                },
                .bootstrap = switch (record.bootstrap_mode) {
                    .quepaxa_genesis => unreachable,
                    .empty => .empty,
                    .persisted => .persisted,
                    .native_raft_return => return error.ReplicaAdmissionRejected,
                    .fetch_snapshot => .persisted,
                },
            };
        }

        fn freeDescriptor(ptr: *anyopaque, alloc: std.mem.Allocator, desc: *raft_engine.runtime.ReplicaDescriptor) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = alloc;
            self.alloc.free(desc.group.raft_config.peers);
        }
    };

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const replica_root = try std.fmt.allocPrint(std.heap.page_allocator, ".zig-cache/tmp/{s}/metadata-server-root", .{tmp.sub_path});
    defer std.heap.page_allocator.free(replica_root);
    const replica_catalog_path = try std.fmt.allocPrint(std.heap.page_allocator, ".zig-cache/tmp/{s}/metadata-server-catalog.txt", .{tmp.sub_path});
    defer std.heap.page_allocator.free(replica_catalog_path);
    const snapshot_root = try std.fmt.allocPrint(std.heap.page_allocator, ".zig-cache/tmp/{s}/metadata-server-snapshots", .{tmp.sub_path});
    defer std.heap.page_allocator.free(snapshot_root);

    var store = raft_engine.core.MemoryStorage.init(std.heap.page_allocator);
    defer store.deinit();
    var factory = Factory{ .alloc = std.heap.page_allocator, .store = &store };

    var server = try MetadataServer.init(std.heap.page_allocator, .{
        .http = .{
            .http = .{
                .host = .{
                    .local_node_id = 1,
                    .metadata_group_id = 1990,
                    .replica_root_dir = replica_root,
                    .replica_catalog_path = replica_catalog_path,
                },
                .transport = .{
                    .snapshot = .{ .root_dir = snapshot_root },
                },
            },
        },
        .admin_listener = .{},
        .api_server_cfg = .{
            .internal_service_secret = "metadata-service-secret-0123456789abcdef",
            .internal_service_issuer = "metadata-node",
            .trusted_principal_secret = "metadata-setting-secret-0123456789abcdef",
            .trusted_principal_issuer = "metadata-gateway",
        },
    }, .{
        .http = .{
            .http = .{
                .http = .{
                    .host = .{
                        .descriptor_factory = factory.iface(),
                    },
                },
            },
        },
    });
    defer server.deinit();
    // The actual production constructor, not an injected restore fixture,
    // supplies the transport used by executeRestoreOwner's remote branch.
    const public_cfg = server.owned_public_http_server.?.cfg;
    try std.testing.expect(public_cfg.session_store != null);
    try std.testing.expectEqual(@as(u64, 1), public_cfg.session_router.?.localNodeId());
    try std.testing.expect(public_cfg.session_store_path == null);
    try std.testing.expect(public_cfg.session_maintenance_local_only);
    try std.testing.expect(public_cfg.session_store_scope == .cluster_shared);
    try std.testing.expect(public_cfg.session_executor != null);
    try std.testing.expect(public_cfg.session_executor.?.ptr == server.svc.raft.host.http_host.request_executor.ptr);
    try std.testing.expect(public_cfg.session_router != null);
    try std.testing.expect(public_cfg.session_router.?.ptr == @as(*anyopaque, @ptrCast(server.svc)));
    if (reject_supervisor) {
        // Exercise the same hosted owner with an accounting allocator.
        // Leave an incomplete transfer on each lane, including on each
        // intermediate allocation failure during startup and publication.
        const Probe = struct {
            fn run(a: std.mem.Allocator, mounted: *metadata_http_server.MetadataHttpServer) !void {
                const admin = try metadata_http_server.MetadataHttpServer.createHosted(a, .{}, mounted.source, .{
                    .catalog_features = mounted.catalog_features,
                    .changefeed_scan = mounted.changefeed_scan.?,
                    .pg_publications = mounted.pg_publications.?,
                });
                defer admin.destroyHosted();
                for ([_]bool{ true, false }) |control| {
                    const lane = admin.transfers.lane(.{ .control = control });
                    const token = try lane.reserve(a, 1);
                    const page = try a.dupe(u8, "retained page");
                    errdefer a.free(page);
                    try lane.publish(page, token, 2);
                }
            }
        };
        try std.testing.checkAllAllocationFailures(std.testing.allocator, Probe.run, .{server.owned_admin_http_server.?});
        // Decline the restore coordinator after both HTTP listeners bound.
        // Its owner has been registered, but the lane never took the job.
        server.index_service_secret = null;
        const runtime = try server.svc.ensureBackendRuntime();
        const lane = runtime.threaded_jobs.?;
        lane.accepting.store(false, .release);
        defer lane.accepting.store(true, .release);
        const owner_id = runtime.next_owner_id.load(.acquire);
        try std.testing.expectError(error.BackendRuntimeShuttingDown, server.start());
        try std.testing.expectEqual(owner_id + 1, runtime.next_owner_id.load(.acquire));
        try std.testing.expectEqual(.joined, server.owned_admin_listener.?.listener_task.state);
        try std.testing.expectEqual(0, server.restore_supervisor_owner_id);
        try std.testing.expectError(error.BackgroundOwnerClosed, runtime.durable_jobs.pauseOwner(owner_id));
        return;
    }
    try server.start();

    var stage: []const u8 = "metadata bootstrap";
    errdefer std.debug.print("metadata admin listener test failed during {s}\n", .{stage});
    _ = try server.svc.ensureMetadataReplica(.{
        .group_id = 1990,
        .replica_id = 1,
        .local_node_id = 1,
        .bootstrap_mode = .empty,
    });
    try server.svc.campaignMetadataGroup();
    for (0..32) |_| {
        if (try server.svc.metadataIncarnation() != null) break;
        try server.runRound();
    } else return error.MetadataIncarnationUnavailable;

    // The incarnation alone does not pin the decoder floor. Maintenance
    // can activate a higher floor between session admission and Raft append.
    // Await this voter's durable activation before exercising the journal.
    stage = "decoder activation";
    const setup: api_operation.RequestContext = .{ .deadline_ns = @import("antfly_platform").time.monotonicNs() +| 30 * std.time.ns_per_s };
    try service.ensureDurableDecoderActivation(server.svc, setup, @import("topology_protocol.zig").current_version);
    stage = "session creation";
    const api = server.owned_public_http_server.?;
    const durable_session = try api.txn_sessions.begin(std.heap.page_allocator, .{}, public_cfg.session_router.?.localNodeId());
    var persisted = (try api.txn_sessions.durable.?.load(durable_session.txn_id)).?;
    persisted.deinit(std.heap.page_allocator);
    // Retire the fixture record after proving the default store is durable.
    stage = "session retirement";
    const guard = try api.txn_sessions.mutation(std.heap.page_allocator, durable_session.txn_id, public_cfg.session_router.?.localNodeId());
    try std.testing.expect(try api.txn_sessions.retireBeforeExecution(std.heap.page_allocator, guard, durable_session.version, false));

    stage = "table publication";
    const table_receipt = try service.proposeCatalogWithContext(server.svc, setup, .{ .upsert_table = .{
        .table_id = 77,
        .requires_statement_timeline = true,
        .name = "docs",
    } });
    try server.svc.waitForTransitionAppliedWithContext(table_receipt, setup);

    stage = "admin HTTP";
    const admin_base_uri = try server.adminBaseUri(std.heap.page_allocator);
    defer std.heap.page_allocator.free(admin_base_uri);

    var executor = std_http_executor.StdHttpExecutor.init(std.heap.page_allocator, .{});
    defer executor.deinit();
    var client = metadata_http_client.MetadataHttpClient.init(std.heap.page_allocator, executor.executor());

    // Exercise the real host router: a correctly signed setting grant cannot
    // substitute for the independently authenticated internal-service token.
    const setting_call = @import("../system_catalog/server_call.zig").Call{ .setting_snapshot = .{ .principal = "alice", .database = "main" } };
    const setting_body = try std.json.Stringify.valueAlloc(std.heap.page_allocator, setting_call, .{});
    defer std.heap.page_allocator.free(setting_body);
    const now_seconds: i64 = @intCast(@divFloor(@import("antfly_platform").time.realtimeNs(), std.time.ns_per_s));
    const grant = try @import("../system_catalog/setting_authority.zig").sign(std.heap.page_allocator, "metadata-setting-secret-0123456789abcdef", "metadata-gateway", .read, setting_body, now_seconds);
    defer std.heap.page_allocator.free(grant);
    const wrong_service_token = try @import("../api/internal_service_auth.zig").tokenAlloc(std.heap.page_allocator, .{ .secret = "different-service-secret-0123456789abcdef", .issuer = "metadata-node" }, now_seconds);
    defer std.heap.page_allocator.free(wrong_service_token);
    const setting_uri = try std.fmt.allocPrint(std.heap.page_allocator, "{s}/internal/v1/system-catalog", .{admin_base_uri});
    defer std.heap.page_allocator.free(setting_uri);
    var rejected_setting = try executor.executor().execute(std.heap.page_allocator, .{
        .method = .POST,
        .uri = setting_uri,
        .headers = &.{
            .{ .name = @import("../api/internal_service_auth.zig").header_name, .value = wrong_service_token },
            .{ .name = @import("../system_catalog/setting_authority.zig").header_name, .value = grant },
            .{ .name = "X-Antfly-Raft-Mutation-Remaining-Ms", .value = "5000" },
            .{ .name = "X-Antfly-Raft-Mutation-Forwards-Remaining", .value = "0" },
            .{ .name = "X-Antfly-Raft-Mutation-Campaign-Allowed", .value = "false" },
        },
        .body = setting_body,
        .content_type = "application/json",
    });
    defer rejected_setting.deinit(std.heap.page_allocator);
    try std.testing.expectEqual(@as(u16, 401), rejected_setting.status);

    // A policy-status read does not need the separate setting grant, but the
    // real host must reject missing and forged service credentials before the
    // contextual catalog handler can grant its narrow read capability.
    const policy_status_body = try std.json.Stringify.valueAlloc(std.heap.page_allocator, @import("../system_catalog/server_call.zig").Call{ .policy_publication_status = 77 }, .{});
    defer std.heap.page_allocator.free(policy_status_body);
    var missing_policy_service = try executor.executor().execute(std.heap.page_allocator, .{
        .method = .POST,
        .uri = setting_uri,
        .headers = &.{},
        .body = policy_status_body,
        .content_type = "application/json",
    });
    defer missing_policy_service.deinit(std.heap.page_allocator);
    try std.testing.expectEqual(@as(u16, 401), missing_policy_service.status);
    var forged_policy_service = try executor.executor().execute(std.heap.page_allocator, .{
        .method = .POST,
        .uri = setting_uri,
        .headers = &.{.{ .name = @import("../api/internal_service_auth.zig").header_name, .value = wrong_service_token }},
        .body = policy_status_body,
        .content_type = "application/json",
    });
    defer forged_policy_service.deinit(std.heap.page_allocator);
    try std.testing.expectEqual(@as(u16, 401), forged_policy_service.status);
    const valid_service_token = try @import("../api/internal_service_auth.zig").tokenAlloc(std.heap.page_allocator, .{ .secret = "metadata-service-secret-0123456789abcdef", .issuer = "metadata-node" }, now_seconds);
    defer std.heap.page_allocator.free(valid_service_token);
    var authenticated_policy_status = try executor.executor().execute(std.heap.page_allocator, .{
        .method = .POST,
        .uri = setting_uri,
        .headers = &.{
            .{ .name = @import("../api/internal_service_auth.zig").header_name, .value = valid_service_token },
            .{ .name = "X-Antfly-Raft-Mutation-Remaining-Ms", .value = "5000" },
            .{ .name = "X-Antfly-Raft-Mutation-Forwards-Remaining", .value = "0" },
            .{ .name = "X-Antfly-Raft-Mutation-Campaign-Allowed", .value = "false" },
        },
        .body = policy_status_body,
        .content_type = "application/json",
    });
    defer authenticated_policy_status.deinit(std.heap.page_allocator);
    // Authenticated status reads distinguish an absent policy from errors.
    try std.testing.expectEqual(@as(u16, 200), authenticated_policy_status.status);
    try std.testing.expectEqualStrings("null", authenticated_policy_status.body);

    // A forged service header must not reach the decoder-activation probe.
    // This exercises the real host authentication middleware, not just the
    // contextual route's additional header-presence check.
    const readiness_routes = @import("http_routes.zig").Routes;
    for ([_][]const u8{
        readiness_routes.internal_store_root_readiness,
        readiness_routes.internal_store_root_signing_readiness,
        readiness_routes.internal_graph_publication_journal_readiness,
    }) |route| {
        const readiness_uri = try std.fmt.allocPrint(std.heap.page_allocator, "{s}{s}", .{ admin_base_uri, route });
        defer std.heap.page_allocator.free(readiness_uri);
        var rejected_readiness = try executor.executor().execute(std.heap.page_allocator, .{
            .method = .POST,
            .uri = readiness_uri,
            .headers = &.{.{ .name = @import("../api/internal_service_auth.zig").header_name, .value = wrong_service_token }},
            .body = "",
            .content_type = "application/json",
        });
        defer rejected_readiness.deinit(std.heap.page_allocator);
        try std.testing.expectEqual(@as(u16, 401), rejected_readiness.status);
    }

    const healthz_uri = try std.fmt.allocPrint(std.heap.page_allocator, "{s}/healthz", .{admin_base_uri});
    defer std.heap.page_allocator.free(healthz_uri);
    var healthz = try executor.executor().execute(std.heap.page_allocator, .{ .method = .GET, .uri = healthz_uri });
    defer healthz.deinit(std.heap.page_allocator);
    try std.testing.expectEqual(@as(u16, 200), healthz.status);

    const readyz_uri = try std.fmt.allocPrint(std.heap.page_allocator, "{s}/readyz", .{admin_base_uri});
    defer std.heap.page_allocator.free(readyz_uri);
    var readyz = try executor.executor().execute(std.heap.page_allocator, .{ .method = .GET, .uri = readyz_uri });
    defer readyz.deinit(std.heap.page_allocator);
    try std.testing.expectEqual(@as(u16, 200), readyz.status);

    const mcp_uri = try std.fmt.allocPrint(std.heap.page_allocator, "{s}/mcp/v1", .{admin_base_uri});
    defer std.heap.page_allocator.free(mcp_uri);
    var mcp = try executor.executor().execute(std.heap.page_allocator, .{ .method = .GET, .uri = mcp_uri });
    defer mcp.deinit(std.heap.page_allocator);
    try std.testing.expectEqual(@as(u16, 404), mcp.status);

    const status = try client.fetchStatus(admin_base_uri);
    try std.testing.expectEqual(@as(u64, 1990), status.metadata_group_id);

    var snapshot = try client.fetchSnapshot(admin_base_uri);
    defer snapshot.deinit();
    try std.testing.expectEqual(@as(usize, 1), snapshot.value.tables.len);
    try std.testing.expectEqualStrings("docs", snapshot.value.tables[0].name);
    const scope_uri = try std.fmt.allocPrint(std.heap.page_allocator, "{s}{s}", .{ admin_base_uri, @import("../api/source_scope_metadata.zig").path });
    defer std.heap.page_allocator.free(scope_uri);
    var forged_scope = try executor.executor().execute(std.heap.page_allocator, .{ .method = .POST, .uri = scope_uri, .headers = &.{.{ .name = @import("../api/internal_service_auth.zig").header_name, .value = wrong_service_token }}, .body = "{}", .content_type = "application/json" });
    defer forged_scope.deinit(std.heap.page_allocator);
    try std.testing.expectEqual(@as(u16, 401), forged_scope.status);
    var scope_client = metadata_http_client.MetadataHttpClient.init(std.heap.page_allocator, executor.executor());
    _ = scope_client.withInternalServiceAuth("metadata-service-secret-0123456789abcdef", "metadata-node");
    stage = "source scope";
    try @import("source_scope_http_native_test.zig").verify(std.heap.page_allocator, server.svc, &scope_client, admin_base_uri);
}

test "metadata admin maps retryable authority loss to service unavailable" {
    const FakeSource = struct {
        fn iface(self: *@This()) metadata_http_server.AdminSource {
            return .{
                .ptr = self,
                .vtable = &.{
                    .status = status,
                    .admin_snapshot = adminSnapshot,
                    .free_admin_snapshot = freeAdminSnapshot,
                    .trigger_reallocate = triggerReallocate,
                },
            };
        }

        fn status(_: *anyopaque) !metadata_mod.MetadataStatus {
            return .{ .metadata_group_id = 77, .metrics = .{} };
        }

        fn adminSnapshot(_: *anyopaque) !metadata_mod.AdminSnapshot {
            return .{
                .status = .{ .metadata_group_id = 77, .metrics = .{} },
                .tables = &.{},
                .ranges = &.{},
                .stores = &.{},
                .placement_intents = &.{},
                .split_transitions = &.{},
                .merge_transitions = &.{},
            };
        }

        fn freeAdminSnapshot(_: *anyopaque, snapshot: *metadata_mod.AdminSnapshot) void {
            snapshot.* = undefined;
        }

        fn triggerReallocate(_: *anyopaque) !void {
            return error.NotLeader;
        }
    };

    var source = FakeSource{};
    var admin = metadata_http_server.MetadataHttpServer.init(std.testing.allocator, .{}, source.iface());
    var server_io = std.Io.Threaded.init(std.testing.allocator, .{});
    defer server_io.deinit();
    var http_server = httpx.Server.initWithConfig(std.testing.allocator, server_io.io(), .{
        .host = "127.0.0.1",
        .port = 0,
    });
    defer http_server.deinit();
    try admin.registerRoutes(&http_server);
    var listener_task = httpx.ListenerTask.init(&http_server);
    try listener_task.start();
    defer {
        listener_task.shutdown(30_000);
        listener_task.join() catch unreachable;
    }

    const address = http_server.boundAddress() orelse return error.MissingAdminListener;
    const uri = try std.fmt.allocPrint(std.testing.allocator, "http://127.0.0.1:{d}/internal/v1/reallocate", .{address.ip4.port});
    defer std.testing.allocator.free(uri);
    var executor = raft_transport.StdHttpExecutor.init(std.testing.allocator, .{});
    defer executor.deinit();
    var response = try executor.executor().execute(std.testing.allocator, .{
        .method = .POST,
        .uri = uri,
    });
    defer response.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(u16, 503), response.status);
    try std.testing.expect(std.mem.indexOf(u8, response.body, "metadata authority unavailable") != null);
}

test "metadata public api server carries auth and restore configuration" {
    const raft_engine = @import("raft_engine");

    const Factory = struct {
        alloc: std.mem.Allocator,
        store: *raft_engine.core.MemoryStorage,

        fn iface(self: *@This()) raft_host.ReplicaDescriptorFactory {
            return .{
                .ptr = self,
                .vtable = &.{
                    .build_descriptor = buildDescriptor,
                    .free_descriptor = freeDescriptor,
                },
            };
        }

        fn buildDescriptor(ptr: *anyopaque, record: raft_host.catalog.ReplicaRecord) !raft_engine.runtime.ReplicaDescriptor {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const peers = try self.alloc.dupe(raft_engine.core.types.NodeId, &[_]raft_engine.core.types.NodeId{record.local_node_id});
            return .{
                .group = .{
                    .group_id = record.group_id,
                    .local_node_id = record.local_node_id,
                    .raft_config = .{
                        .id = record.local_node_id,
                        .group_id = record.group_id,
                        .peers = peers,
                        .election_tick = 5,
                        .heartbeat_tick = 1,
                        .pre_vote = false,
                        .check_quorum = true,
                    },
                    .storage = self.store.storage(),
                },
                .bootstrap = .persisted,
            };
        }

        fn freeDescriptor(ptr: *anyopaque, alloc: std.mem.Allocator, desc: *raft_engine.runtime.ReplicaDescriptor) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = alloc;
            self.alloc.free(desc.group.raft_config.peers);
        }
    };

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const replica_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-mux-root", .{tmp.sub_path});
    defer std.testing.allocator.free(replica_root);
    const replica_catalog_path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-mux-catalog.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(replica_catalog_path);
    const snapshot_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-mux-snapshots", .{tmp.sub_path});
    defer std.testing.allocator.free(snapshot_root);

    var store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();
    var factory = Factory{ .alloc = std.testing.allocator, .store = &store };

    var server = try MetadataServer.init(std.testing.allocator, .{
        .http = .{
            .http = .{
                .host = .{
                    .local_node_id = 1,
                    .metadata_group_id = 1992,
                    .replica_root_dir = replica_root,
                    .replica_catalog_path = replica_catalog_path,
                },
                .transport = .{
                    .snapshot = .{ .root_dir = snapshot_root },
                },
            },
        },
        .admin_listener = .{},
        .api_server_cfg = .{
            .auth_enabled = true,
            .trusted_principal_secret = "shared-secret",
        },
    }, .{
        .http = .{
            .http = .{
                .http = .{
                    .host = .{
                        .descriptor_factory = factory.iface(),
                    },
                },
            },
        },
    });
    defer server.deinit();

    const capabilities = @import("catalog_capabilities.zig");
    try std.testing.expectEqual(capabilities.forPeerMaintenance(capabilities.hosted(true), false), server.application.?.features);
    try std.testing.expectEqual(server.application.?.features, capabilities.advertised(server.owned_public_http_server.?.source));
    const external = server.owned_public_http_server.?.source.forHostedSessions(false);
    try std.testing.expectEqual(capabilities.forPeerMaintenance(capabilities.hosted(false), false), capabilities.advertised(external));
    try std.testing.expectEqual(capabilities.forPeerMaintenance(capabilities.hosted(false), false), capabilities.advertised(external.forHostedSessions(true)));
    try std.testing.expect(server.owned_public_http_server.?.source.supports(.sql_command_ownership));
    // This follower may route ordinary calls. It has no authority to
    // delegate the paused worker's publication or to refresh its token.
    const paused = api_operation.RequestContext{
        .setting_admin = true,
        .metadata_work = .{ .engine = .raft, .node = 1, .group = server.svc.metadata_group_id, .generation = 6, .incarnation = @splat(7) },
    };
    try std.testing.expectError(error.NotLeader, server.owned_public_http_server.?.source.systemCatalog(
        std.testing.allocator,
        paused,
        .write_validation_revision,
    ));
    try std.testing.expectError(error.NotLeader, server.owned_public_http_server.?.source.compareAndSetBackupCohort(
        std.testing.allocator,
        .{ .job_id = 1, .expected_revision = 3, .value = "{}" },
        paused,
    ));
    const restore_guard = server.owned_public_http_server.?.cfg.restore_execution_guard.?;
    try std.testing.expectError(error.NotLeader, restore_guard.capture.?(restore_guard.ptr, paused.metadata_work.?.generation, .{}));
    try std.testing.expectError(error.NotLeader, server.owned_public_http_server.?.source.applyRestoreStaging(
        std.testing.allocator,
        "{\"action\":\"imported\"}",
        .{ .setting_admin = true, .restore_work = paused.metadata_work },
    ));
    const recovery = server.application.?.recovery();
    inline for (@typeInfo(@import("../api/catalog_recovery.zig").Kind).@"enum".field_names) |name| {
        try std.testing.expectError(error.NotLeader, recovery.run(recovery.ptr, .{ .kind = @field(@import("../api/catalog_recovery.zig").Kind, name), .context = paused }));
    }
    try std.testing.expect(server.owned_public_http_server != null);
    try std.testing.expect(server.owned_admin_mux != null);
    try std.testing.expect(server.owned_public_http_server.?.cfg.auth_enabled);
    try std.testing.expectEqualStrings("shared-secret", server.owned_public_http_server.?.cfg.trusted_principal_secret.?);

    try std.testing.expectError(
        error.NotLeader,
        metadataRestoreJobGet(server.svc, std.testing.allocator, "\x00\x00__api_restore_jobs__:0000000000000001"),
    );

    // The old coordinator can retain a queued/running row after the new
    // leader finishes the job. Presence is not a freshness proof: both absent
    // and present follower observations must route back to the leader.
    const job_root = try std.fmt.allocPrint(std.testing.allocator, "{s}-job-state", .{replica_root});
    defer std.testing.allocator.free(job_root);
    var follower_store = try metadata_storage.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = job_root });
    defer follower_store.deinit();
    const previous_store = server.svc.raft.host.owned_metadata_store;
    server.svc.raft.host.owned_metadata_store = &follower_store;
    defer server.svc.raft.host.owned_metadata_store = previous_store;
    const logical_key = "\x00\x00__api_restore_jobs__:0000000000000001";
    var prefix_buf: [256]u8 = undefined;
    const prefix = try metadata_storage.raft_apply_store.restoreJobPrefixForGroup(&prefix_buf, server.svc.metadata_group_id);
    const storage_key = try std.mem.concat(std.testing.allocator, u8, &.{ prefix, logical_key });
    defer std.testing.allocator.free(storage_key);
    try follower_store.store.put(storage_key, "{\"phase\":\"running\"}");
    const persisted = (try follower_store.getRestoreJobValue(std.testing.allocator, server.svc.metadata_group_id, logical_key)).?;
    defer std.testing.allocator.free(persisted);
    try std.testing.expectEqualStrings("{\"phase\":\"running\"}", persisted);
    try std.testing.expectError(error.NotLeader, metadataRestoreJobGet(server.svc, std.testing.allocator, logical_key));
}

// Check the source metadata decision before dispatching through the native
// API boundary. Workers still present their original destination token.
const ConfirmedAgentGroup = struct {
    const jobs = @import("job_state.zig");
    fn binding(svc: *service.MetadataHttpService) jobs.FencedAgentGroup {
        return .{
            .persistence = jobs.Persistence.fromLocal(svc, .{ .get = get, .scan = scan, .cas = cas }),
            .work_methods = jobs.GroupWorkAuthority.adapt(.{ .acquire = acquire, .publish = publish }),
            .worker_node = jobs.FencedAgentGroup.workerLookup(assignedWorker),
        };
    }

    fn resolve(raw: *anyopaque) !jobs.FencedAgentGroup {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(raw));
        // Keep the precise placement error for provisioning and recovery.
        // Public job operations have no usable store until both histories
        // agree. Never fall back to the metadata group's job namespace.
        return svc.confirmedAgentGroup() catch |err| switch (err) {
            error.MissingAgentPlacement,
            error.MissingMetadataIncarnation,
            error.MissingAgentSource,
            error.AgentPlacementMismatch,
            => error.RestoreJobPersistenceUnavailable,
            else => err,
        };
    }
    fn assignedWorker(raw: *anyopaque) !?u64 {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(raw));
        const node = (try (try resolve(raw)).assignedWorker()) orelse return null;
        if (node == metadataSessionLocalNodeId(raw)) return node;
        // Only the operator-configured API cohort can receive a forwarded
        // public credential. A data-store registration cannot supply this URL.
        for (svc.reallocation_protocol_peers) |peer| {
            if (peer.node_id == node and peer.orchestration_url != null and peer.orchestration_url.?.len != 0) return node;
        }
        return error.RestoreJobPersistenceUnavailable;
    }

    fn get(raw: *anyopaque, a: std.mem.Allocator, key: []const u8) !?[]u8 {
        return (try resolve(raw)).persistence.get(a, key);
    }
    fn scan(raw: *anyopaque, a: std.mem.Allocator, after: ?[]const u8) ![]u8 {
        return (try resolve(raw)).persistence.scan(a, after);
    }
    fn cas(raw: *anyopaque, key: []const u8, expected: ?[]const u8, value: []const u8, term: u64) !bool {
        return (try resolve(raw)).persistence.compareExchange(key, expected, value, term);
    }
    fn acquire(raw: *anyopaque) !jobs.WorkToken {
        return (try resolve(raw)).workAuthority().acquire();
    }
    fn publish(raw: *anyopaque, token: jobs.WorkToken, key: []const u8, expected: ?[]const u8, value: []const u8) !bool {
        return (try resolve(raw)).workAuthority().publish(token, key, expected, value);
    }
};

fn metadataJobStateGet(ptr: *anyopaque, a: std.mem.Allocator, key: []const u8) !?[]u8 {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    if (svc.localMetadataLeadershipTerm() == null) return error.NotLeader;
    try svc.ensureLinearizableRead();
    if (@import("job_state.zig").isAgentStateKey(key)) try svc.requireRaftAgentNamespace();
    return (svc.projectedStore() orelse return error.MissingMetadataStore).getJobState(a, svc.metadata_group_id, key);
}
fn metadataJobStateScan(ptr: *anyopaque, a: std.mem.Allocator, after: ?[]const u8) ![]u8 {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    if (svc.localMetadataLeadershipTerm() == null) return error.NotLeader;
    try svc.ensureLinearizableRead();
    return (svc.projectedStore() orelse return error.MissingMetadataStore).scanJobState(a, svc.metadata_group_id, after);
}
fn metadataJobStateCas(ptr: *anyopaque, key: []const u8, expected: ?[]const u8, value: []const u8, term: u64) !bool {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    if (@import("job_state.zig").isAgentStateKey(key) or std.mem.startsWith(u8, key, "privacy/")) return error.NotLeader;
    return metadataJobCas(svc, key, expected, value, term, null);
}

fn metadataJobAcquire(ptr: *anyopaque) !@import("job_state.zig").WorkToken {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    return svc.acquireJobWork();
}

fn metadataJobPublish(ptr: *anyopaque, token: @import("job_state.zig").WorkToken, key: []const u8, expected: ?[]const u8, value: []const u8) !bool {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    return metadataJobCas(svc, key, expected, value, token.generation, token);
}

fn metadataJobCas(svc: *service.MetadataHttpService, key: []const u8, expected: ?[]const u8, value: []const u8, term: u64, token: ?@import("job_state.zig").WorkToken) !bool {
    const deletion = @import("job_state.zig").isDeletion(key, value);
    if (deletion and expected == null) return false;
    if (expected == null and std.mem.startsWith(u8, key, "documents/")) {
        var scratch = std.heap.ArenaAllocator.init(svc.alloc);
        defer scratch.deinit();
        const state = try @import("job_state.zig").ownerState(scratch.allocator(), value);
        const current = svc.projectedStore() orelse return error.MissingMetadataStore;
        const existing = try current.getJobState(svc.alloc, svc.metadata_group_id, key);
        defer if (existing) |bytes| svc.alloc.free(bytes);
        if (existing == null and @import("job_state.zig").active(state) and try current.getJobOwnerCount(svc.alloc, svc.metadata_group_id, state.owner) >= @import("job_state.zig").max_active_per_owner) return error.TooManyActiveJobs;
    }
    const command: metadata_storage.TransitionCommand = if (deletion)
        .{ .remove_job_state_if_matches = .{ .key = key, .expected_hash = expected.? } }
    else
        .{ .compare_and_set_job_state = .{ .key = key, .expected_hash = expected orelse "", .value = value } };
    if (std.mem.startsWith(u8, key, "privacy/")) {
        // Privacy belongs to the catalog even if agent jobs moved elsewhere.
        const receipt = try service.proposeCatalogWithContext(svc, .{ .metadata_work = token orelse return error.NotLeader }, command);
        try @import("transition_commit.zig").awaitReceipt(svc, .{}, receipt, .workflow);
    } else {
        _ = if (token) |grant| try svc.publishJobCommand(command, grant) else try svc.proposeTransitionCommandAndWaitAppliedInTerm(command, term);
    }
    const observation = if (svc.projectedStore()) |store| store.getJobState(svc.alloc, svc.metadata_group_id, key) else error.MissingMetadataStore;
    return @import("job_state.zig").confirmPublication(svc.alloc, key, value, observation);
}

test "metadata SQL session routing uses issuer IDs and orchestration endpoints" {
    var host: raft_host.Host = undefined;
    host.cfg.local_node_id = 2;
    var http_host: raft_host.HttpHost = undefined;
    http_host.host = &host;
    var svc: service.MetadataHttpService = undefined;
    svc.raft.host.http_host = &http_host;
    svc.local_data_owner = false;
    svc.reallocation_protocol_peers = &.{ .{ .node_id = 1, .orchestration_url = "http://metadata-0:12377" }, .{ .node_id = 2, .orchestration_url = "http://metadata-1:12377" } };
    const session_router = metadataSessionRouter(&svc);
    try std.testing.expectEqual(@as(u64, 2), session_router.localNodeId());
    try std.testing.expectEqual(@as(u64, 0), metadataDataBearingStoreGroupRouter(&svc).localNodeId());
    const uri = (try session_router.nodeBaseUri(std.testing.allocator, 1)).?;
    defer std.testing.allocator.free(uri);
    try std.testing.expectEqualStrings("http://metadata-0:12377", uri);
}

test "metadata SQL session routing deprioritizes a failed read origin without replaying an RPC" {
    var svc: service.MetadataHttpService = undefined;
    svc.read_endpoint_backoff = .{};
    const router = metadataDataBearingStoreGroupRouter(&svc);
    const uri = "https://a:1234/internal/retained";
    try std.testing.expect(!router.observeReadEndpointFailure(uri, error.Canceled));
    try std.testing.expect(!router.observeReadEndpointFailure(uri, error.ReadIndexTimeout));
    try std.testing.expect(!svc.read_endpoint_backoff.coolingDown(uri, 0));
    try std.testing.expect(router.observeReadEndpointFailure(uri, error.ConnectionRefused));
    const until = svc.read_endpoint_backoff.latest_until_ns.load(.acquire);
    var leader: DataBearingStoreCandidate = .{ .node_id = 4, .store_id = 4, .local_leader = true };
    const follower: DataBearingStoreCandidate = .{ .node_id = 5, .store_id = 5, .doc_count = 2 };
    leader.cooling_down = svc.read_endpoint_backoff.coolingDown("https://a:1234", until - 1);
    try std.testing.expect(dataBearingStoreCandidateLessThan(follower, leader));
    try std.testing.expect(!svc.read_endpoint_backoff.coolingDown("https://a:1235", until - 1));
    leader.cooling_down = svc.read_endpoint_backoff.coolingDown(uri, until);
    try std.testing.expect(dataBearingStoreCandidateLessThan(leader, follower));
}
