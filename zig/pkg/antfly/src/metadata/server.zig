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

const std = @import("std");
const httpx = @import("httpx");
const platform_sync = @import("antfly_platform").sync;
const storage_source_options = @import("storage_source_options");
const control_only_storage_sources = storage_source_options.control_only;
const metadata_mod = @import("domain.zig");
const metadata_authority = @import("authority.zig");
const service = @import("service.zig");
const transition_state = @import("transition_state.zig");
const metadata_storage = @import("storage/mod.zig");
const metadata_http_server = @import("http_server.zig");
const public_api_http_server = @import("../api/http_server.zig");
const public_api_kernel = @import("../api/kernel_bridge.zig");
const api_table_catalog = @import("../api/table_catalog.zig");
const api_kernel_owner_source = @import("../api/kernel_owner_source.zig");
const api_table_reads = @import("antfly_source_root").antfly_sources.table_reads;
const api_table_router = @import("../api/table_router.zig");
const api_table_writes = @import("antfly_source_root").antfly_sources.table_writes;
const reranking = @import("../reranking/mod.zig");
const restore_jobs = @import("../api/restore_jobs.zig");
const index_worker = @import("relational_index/worker.zig");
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

const MetadataKernelOwnerSource = if (control_only_storage_sources)
    api_kernel_owner_source.ProvisionedKernelOwnerSource
else
    void;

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

const MetadataSessions = struct {
    adapter: @import("transaction_session_store.zig").Store,
    store: @import("antfly_local_sources").storage_backend_erased.Store,
    durable: @import("../api/transactions.zig").DurableSessionStore,

    fn create(alloc: std.mem.Allocator, svc: *service.MetadataHttpService) !*@This() {
        const self = try alloc.create(@This());
        errdefer alloc.destroy(self);
        self.adapter = .{ .host = .{ .ptr = svc, .read = read, .controlled_read = readControlled, .term = term, .propose = propose }, .group = svc.metadata_group_id };
        self.store = self.adapter.runtime(alloc);
        self.durable = @import("../api/transactions.zig").DurableSessionStore.initRuntime(alloc, &self.store);
        const Adapter = @import("transaction_session_store.zig").Store;
        self.durable.routing_access = .{ .ptr = &self.adapter, .vtable = &.{ .read = Adapter.readControlled, .write = Adapter.writeControlled } };
        return self;
    }
    fn destroy(self: *@This(), alloc: std.mem.Allocator) void {
        self.store.deinit();
        alloc.destroy(self);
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

const CdcPayloadFiles = @import("../serverless/artifacts/fs_store.zig").FsStore;

pub const MetadataServer = struct {
    alloc: std.mem.Allocator,
    svc: *service.MetadataHttpService,
    control_loop: metadata_mod.MetadataControlLoop,
    transition_ops_registration: ?raft_shard_ops.OwnedShardOperationAdapter.Registration = null,
    owned_hosted_shard_ops: ?*raft_hosted_shard_ops.HostedShardOperationAdapter = null,
    owned_hosted_shard_db: ?*raft_hosted_shard_ops.HostedShardDbAdapter = null,
    owned_admin_http_server: ?*metadata_http_server.MetadataHttpServer = null,
    owned_public_read_source: ?*api_table_reads.HostedProvisionedTableReadSource = null,
    owned_reranker_runtime: ?*reranking.Runtime = null,
    owned_public_write_source: ?*api_table_writes.HostedProvisionedTableWriteSource = null,
    owned_kernel_owner_source: ?*MetadataKernelOwnerSource = null,
    owned_public_http_server: ?*public_api_kernel.ApiHttpServer = null,
    owned_sessions: ?*MetadataSessions = null,
    owned_cdc_payload_files: ?*CdcPayloadFiles = null,
    owned_admin_mux: ?*MetadataAdminMux = null,
    http_observer_lease: ?@import("antfly_local_sources").storage_background_runtime.BackendRuntime.WorkerLease = null,
    owned_http_runtime: ?*httpx.HttpRuntime = null,
    owned_admin_listener: ?*MetadataAdminHttpRuntime = null,
    restore_supervisor_owner_id: u64 = 0,
    restore_supervisor_stop: std.atomic.Value(bool) = .init(false),
    index_reconciliation: index_worker.Coordinator = .{},
    schema_reconciliation: @import("schema_validation/coordinator.zig").Coordinator = .{},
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
        var owned_cdc_payload_files: ?*CdcPayloadFiles = null;
        errdefer if (owned_cdc_payload_files) |files| {
            files.deinit();
            alloc.destroy(files);
        };
        if (service_cfg.cdc_payload_store == null) {
            const retention = @import("../api/source_payload_retention.zig");
            for ([_]?retention.Store{ cfg.api_server_cfg.pgwire_spool_store, cfg.api_server_cfg.document_artifact_store }) |candidate| {
                if (candidate) |store| {
                    if (retention.supportsRetention(store)) {
                        service_cfg.cdc_payload_store = store;
                        break;
                    }
                }
            }
            if (service_cfg.cdc_payload_store == null) {
                const wire = if (cfg.api_server_cfg.node_config) |node| node.pgwire else null;
                if (wire) |pgwire| if (pgwire.replication_spool) |spool| {
                    const files = try alloc.create(CdcPayloadFiles);
                    files.* = CdcPayloadFiles.initExisting(alloc, spool.directory) catch |err| {
                        alloc.destroy(files);
                        return err;
                    };
                    owned_cdc_payload_files = files;
                    service_cfg.cdc_payload_store = try files.sharedSpoolArtifactStore(spool.namespace, .{});
                };
            }
        }
        service_cfg.internal_service_secret = cfg.api_server_cfg.internal_service_secret;
        service_cfg.internal_service_issuer = cfg.api_server_cfg.internal_service_issuer;
        const setting_authority = cfg.api_server_cfg.effectiveSettingAuthority();
        service_cfg.setting_authority_secret = if (setting_authority) |authority| authority.secret else null;
        service_cfg.setting_authority_issuer = if (setting_authority) |authority| authority.issuer else null;
        service_cfg.destination_authorizer = .{
            .manager = cfg.api_server_cfg.user_manager,
            .auth_enabled = cfg.api_server_cfg.auth_enabled,
        };
        var http_config = cfg.http;
        http_config.http.executor.max_response_bytes = @max(http_config.http.executor.max_response_bytes, @import("antfly_local_sources").storage_db_relational_index_owner_control.SourceWire.max_wire_bytes + 4096);
        if (online_capabilities != null) {
            http_config.http.executor.max_response_bytes = @max(http_config.http.executor.max_response_bytes, @import("antfly_local_sources").storage_db_online_merge_io_contract.max_response_bytes);
        }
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
        errdefer if (owned_admin_http_server) |admin_http_server| alloc.destroy(admin_http_server);
        var owned_public_read_source: ?*api_table_reads.HostedProvisionedTableReadSource = null;
        errdefer if (owned_public_read_source) |read_source| alloc.destroy(read_source);
        var owned_reranker_runtime: ?*reranking.Runtime = null;
        errdefer if (owned_reranker_runtime) |runtime| {
            runtime.deinit();
            alloc.destroy(runtime);
        };
        var owned_public_write_source: ?*api_table_writes.HostedProvisionedTableWriteSource = null;
        var owned_kernel_owner_source: ?*MetadataKernelOwnerSource = null;
        errdefer if (comptime control_only_storage_sources) {
            if (owned_kernel_owner_source) |owner_source| {
                owner_source.deinit();
                alloc.destroy(owner_source);
            }
        };
        errdefer if (owned_public_write_source) |write_source| alloc.destroy(write_source);
        var owned_sessions: ?*MetadataSessions = null;
        errdefer if (owned_sessions) |sessions| sessions.destroy(alloc);

        var owned_public_http_server: ?*public_api_kernel.ApiHttpServer = null;
        errdefer if (owned_public_http_server) |public_http_server| {
            public_http_server.deinit();
            alloc.destroy(public_http_server);
        };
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
            // The request allocator must share identity with the process
            // allocator used by DB internals (c_allocator when libc is
            // linked): request-scoped results adopt buffers allocated by
            // DB-owned components (index metadata, table record clones), so a
            // distinct allocator identity here turns those adoptions into
            // cross-allocator frees that corrupt the heap.
            const admin_http_server = try alloc.create(metadata_http_server.MetadataHttpServer);
            admin_http_server.* = metadata_http_server.MetadataHttpServer.init(
                alloc,
                .{
                    .internal_service_auth_capability = cfg.api_server_cfg.internal_service_auth_capability,
                    .setting_authority_secret = if (setting_authority) |authority| authority.secret else null,
                    .setting_authority_issuer = if (setting_authority) |authority| authority.issuer else null,
                    .secret_store = cfg.api_server_cfg.secret_store,
                },
                metadata_http_server.AdminSource.fromMetadataHttpService(svc),
            );
            admin_http_server.changefeed_scan = @import("../api/changefeed_metadata.zig").ScanPort.fromService(svc);
            admin_http_server.pg_publications = @import("pg_publication.zig").Port.fromService(svc);
            owned_admin_http_server = admin_http_server;

            const catalog = api_table_catalog.CatalogSource.fromMetadataHttpService(svc);
            const data_router = metadataDataBearingStoreGroupRouter(svc);
            const replica_root_dir = svc.replica_root_dir orelse "";

            const public_read_source = try alloc.create(api_table_reads.HostedProvisionedTableReadSource);
            public_read_source.* = api_table_reads.HostedProvisionedTableReadSource.init(
                replica_root_dir,
                catalog,
                raft.read_gate.alreadyReadSafeBarrier(),
                data_router,
                svc.raft.host.http_host.request_executor,
            );
            _ = public_read_source.withInternalServiceAuth(
                cfg.api_server_cfg.internal_service_secret,
                cfg.api_server_cfg.internal_service_issuer,
            );
            owned_public_read_source = public_read_source;

            const public_write_source = try alloc.create(api_table_writes.HostedProvisionedTableWriteSource);
            public_write_source.* = api_table_writes.HostedProvisionedTableWriteSource.init(
                replica_root_dir,
                catalog,
                data_router,
                svc.raft.host.http_host.request_executor,
            );
            const backend_runtime = try svc.ensureBackendRuntime();
            const reranker_io = backend_runtime.io() orelse return error.QueryRuntimeUnavailable;
            // Retained distributed reads need a stable server-owned clock for
            // connection nonces and lease deadlines, including executor
            // facades which do not export their own clock capability.
            _ = public_read_source.withIoInterface(reranker_io, .limited(8));
            const reranker_runtime = try alloc.create(reranking.Runtime);
            reranker_runtime.* = reranking.Runtime.init(alloc, reranker_io);
            _ = public_read_source.withRerankerRuntime(reranker_runtime);
            _ = public_read_source.withSecretStore(cfg.api_server_cfg.secret_store);
            owned_reranker_runtime = reranker_runtime;
            if (comptime control_only_storage_sources) {
                const owner_source = try alloc.create(api_kernel_owner_source.ProvisionedKernelOwnerSource);
                owner_source.* = api_kernel_owner_source.ProvisionedKernelOwnerSource.init(
                    alloc,
                    replica_root_dir,
                    catalog,
                    raft.read_gate.alreadyReadSafeBarrier(),
                );
                owner_source.row_policy_authority_secret = cfg.api_server_cfg.trusted_principal_secret;
                owner_source.row_policy_authority_issuer = cfg.api_server_cfg.trusted_principal_issuer;
                _ = owner_source.withRemoteContent(cfg.api_server_cfg.remote_content);
                owned_kernel_owner_source = owner_source;
                _ = public_read_source.withLocalReadSource(owner_source.readSource());
                _ = public_write_source.withLocalWriteSource(owner_source.pairedWriteSource());
                _ = owner_source.withDocumentChildRangeDispatchSource(public_write_source.source());
            }
            // The hosted cleanup owner also needs the process scheduler when
            // physical storage is behind the compiled kernel. Without it,
            // source publication synchronously waits for metadata reads before
            // the restarted node has started its Raft transport.
            _ = public_write_source.withBackendRuntime(backend_runtime);
            _ = public_write_source.withInferenceAPIURL(if (cfg.api_server_cfg.node_config) |node_config| node_config.inference.api_url else null);
            _ = public_write_source.withInferenceConnections(if (cfg.api_server_cfg.node_config) |node| &node.connections else null);
            _ = public_write_source.withInferenceAPIKey(cfg.api_server_cfg.inference_api_key);
            _ = public_write_source.withSecretStore(cfg.api_server_cfg.secret_store);
            _ = public_write_source.withRemoteContent(cfg.api_server_cfg.remote_content);
            public_read_source.decision_registry = if (cfg.api_server_cfg.node_config) |node_config| &node_config.registry else null;
            _ = public_read_source.withBackendRuntime(backend_runtime);
            _ = public_read_source.withInferenceAPIURL(if (cfg.api_server_cfg.node_config) |node_config| node_config.inference.api_url else null);
            _ = public_read_source.withInferenceAPIKey(cfg.api_server_cfg.inference_api_key);
            _ = public_read_source.withSecretStore(cfg.api_server_cfg.secret_store);
            _ = public_read_source.withRemoteContent(cfg.api_server_cfg.remote_content);
            _ = public_read_source.withRemoteCapabilityCache(try public_write_source.remoteCapabilityCache());
            _ = public_write_source.withInternalServiceAuth(
                cfg.api_server_cfg.internal_service_secret,
                cfg.api_server_cfg.internal_service_issuer,
            );
            _ = public_write_source.withIndexActivationAdapter(owned_hosted_shard_db.?.adapter());
            _ = public_write_source.withDestinationAuthorization(.{
                .manager = cfg.api_server_cfg.user_manager,
                .auth_enabled = cfg.api_server_cfg.auth_enabled,
            });
            owned_public_write_source = public_write_source;

            var api_server_cfg = cfg.api_server_cfg;
            api_server_cfg.session_maintenance_local_only = true;
            api_server_cfg.session_store_path_only = true;
            // Graph request IDs need one durable authority across issuers. The
            // completion store namespaces producer outboxes by issuer; shared
            // session mutations are serialized by the metadata transaction store.
            if (api_server_cfg.session_store == null and api_server_cfg.session_store_path == null and replica_root_dir.len != 0) {
                owned_sessions = try MetadataSessions.create(alloc, svc);
                api_server_cfg.session_store = &owned_sessions.?.durable;
                api_server_cfg.session_store_scope = .cluster_shared;
                api_server_cfg.sql_catalog_session_authority = true;
                if (api_server_cfg.session_owner_lease_ttl_ns == null) api_server_cfg.session_owner_lease_ttl_ns = 15 * std.time.ns_per_s;
            }
            api_server_cfg.restore_owner_progress_generation = &svc.restore_owner_progress_generation;
            api_server_cfg.privacy_scan_coordinator = true;
            api_server_cfg.configureRemoteCatalogPublicationAuthority();
            // Restore-owner and durable-session RPCs share the same owned
            // data-bearing routes and transport as ordinary hosted reads and
            // writes. An API caller need not inject a test-only executor to
            // make remote restore work. Explicit host overrides stay intact.
            if (api_server_cfg.session_router == null) api_server_cfg.session_router = metadataSessionRouter(svc);
            if (api_server_cfg.session_executor == null) {
                api_server_cfg.session_executor = svc.raft.host.http_host.request_executor;
                if (svc.raft.host.http_host.executor) |executor| api_server_cfg.configureDefaultSqlPeerTransport(executor.cfg);
            }
            api_server_cfg.prepared_transaction_group_id = svc.metadata_group_id;
            api_server_cfg.prepared_transaction_leadership = .{
                .ptr = svc,
                .vtable = &.{ .is_local_leader = struct {
                    fn owns(raw: *anyopaque, group: u64) bool {
                        const owner: *service.MetadataHttpService = @ptrCast(@alignCast(raw));
                        return group == owner.metadata_group_id and owner.localMetadataLeadershipTerm() != null;
                    }
                }.owns },
            };
            api_server_cfg.restore_validation = .{ .status = public_api_http_server.StatusSource.fromMetadataHttpService(svc), .factory = @import("../api/restore_catalog.zig").ValidationPort.SourceFactory.hosted(public_read_source, public_write_source) };
            api_server_cfg.shard_ops = if (owned_hosted_shard_ops) |ops| ops.adapter() else null;
            api_server_cfg.shard_db_adapter = owned_hosted_shard_db.?.adapter();
            api_server_cfg.raft_quarantine_admin = .{
                .ptr = svc,
                .list_fn = listMetadataRaftQuarantinesForAdmin,
                .resume_fn = resumeMetadataRaftQuarantineForAdmin,
            };
            api_server_cfg.backend_runtime = backend_runtime;
            api_server_cfg.restore_execution_guard = .{
                .ptr = svc,
                .is_current = metadataRestoreLeadershipIsCurrent,
            };

            const public_http_server = try alloc.create(public_api_kernel.ApiHttpServer);
            public_http_server.* = public_api_kernel.ApiHttpServer.initWithConfig(
                alloc,
                api_server_cfg,
                public_api_http_server.StatusSource.fromMetadataHttpService(svc),
                public_read_source.source(),
                public_write_source.source(),
            ) catch |err| {
                alloc.destroy(public_http_server);
                return err;
            };
            owned_public_http_server = public_http_server;
            if (api_server_cfg.node_config) |node| {
                const storage = node.storage.artifacts;
                if (storage.connection != null and storage.bucket != null)
                    svc.installCdcLakeOwner(.{ .ptr = public_http_server, .resolve = resolveCdcLakeOptions });
            }
            if (deps.agent_job_group != null) try public_http_server.attachAgentJobGroup(ConfirmedAgentGroup.binding(svc));
            try public_http_server.attachReplicatedRestoreJobStore(metadataRestoreJobPersistence(svc));
            public_http_server.bindIncomingGraphRoutes(public_read_source.source());

            const mux = try alloc.create(MetadataAdminMux);
            mux.* = .{
                .admin = admin_http_server,
                .public_api = public_http_server,
                .svc = svc,
            };
            owned_admin_mux = mux;
            svc.query_population_jobs = .{ .ptr = mux, .execute = MetadataAdminMux.queryPopulationJob };

            const listener_server_config = metadataAdminHttpxConfig(listener_cfg, null);
            http_observer_lease = try (try svc.ensureBackendRuntime()).acquireWorkers(.{});
            const http_runtime = try alloc.create(httpx.HttpRuntime);
            http_runtime.* = httpx.HttpRuntime.init(alloc, .{
                .observer_io = http_observer_lease.?.io(),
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
                public_http_server,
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
            .owned_public_read_source = owned_public_read_source,
            .owned_reranker_runtime = owned_reranker_runtime,
            .owned_public_write_source = owned_public_write_source,
            .owned_kernel_owner_source = owned_kernel_owner_source,
            .owned_public_http_server = owned_public_http_server,
            .owned_sessions = owned_sessions,
            .owned_cdc_payload_files = owned_cdc_payload_files,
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
        self.stopIndexSupervisor();
        if (self.svc.backend_runtime) |runtime| if (runtime.io()) |io| self.index_reconciliation.deinit(io);
        self.stopRestoreSupervisor();
        self.svc.drainCdcJobs();
        if (self.transition_ops_registration) |*registration| registration.deinit();
        self.transition_ops_registration = null;
        if (self.owned_admin_listener) |listener| {
            listener.deinitWithDeadline(deadline);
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
        if (self.owned_public_http_server) |public_http_server| {
            public_http_server.deinit();
            self.alloc.destroy(public_http_server);
        }
        if (self.owned_sessions) |sessions| sessions.destroy(self.alloc);
        if (self.owned_public_write_source) |write_source| {
            self.alloc.destroy(write_source);
        }
        if (self.owned_public_read_source) |read_source| {
            self.alloc.destroy(read_source);
        }
        if (comptime control_only_storage_sources) {
            if (self.owned_kernel_owner_source) |owner_source| {
                owner_source.deinit();
                self.alloc.destroy(owner_source);
            }
        }
        if (self.owned_reranker_runtime) |runtime| {
            runtime.deinit();
            self.alloc.destroy(runtime);
        }
        if (self.owned_admin_http_server) |admin_http_server| {
            self.alloc.destroy(admin_http_server);
        }
        self.control_loop.deinit();
        self.svc.deinit();
        self.alloc.destroy(self.svc);
        if (self.owned_cdc_payload_files) |files| {
            files.deinit();
            self.alloc.destroy(files);
        }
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
        errdefer self.stopIndexSupervisor();
        if (self.owned_admin_listener) |listener| {
            listener.start() catch |err| {
                std.log.err("metadata server start failed step=admin_listener_start err={}", .{err});
                return err;
            };
            errdefer listener.stop();
        }
        if (self.index_service_secret) |secret| if (secret.len != 0) {
            const runtime = try self.svc.ensureBackendRuntime();
            if (runtime.threaded_jobs != null and runtime.io() != null) {
                self.index_supervisor_stop.store(false, .release);
                self.index_reconciliation.closing.store(false, .release);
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
        if (self.owned_admin_mux != null) {
            const runtime = try self.svc.ensureBackendRuntime();
            if (runtime.threaded_jobs != null and runtime.io() != null) {
                self.restore_supervisor_stop.store(false, .release);
                self.restore_supervisor_owner_id = try runtime.allocOwnerId();
                errdefer self.restore_supervisor_owner_id = 0;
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
        if (self.owned_admin_listener) |listener| listener.stopWithDeadline(deadline);
        self.stopIndexSupervisor();
        self.stopRestoreSupervisor();
        self.svc.stop();
    }

    pub fn drainSqlConnections(self: *MetadataServer, deadline: runtime_lifecycle.ShutdownDeadline) void {
        const api = self.owned_public_http_server orelse return;
        if (api.pgwireStats() == null) return;
        if (self.owned_admin_listener) |listener| listener.stopWithDeadline(deadline);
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
            return public_api_http_server.StatusSource.fromMetadataHttpService(self.server.svc).systemCatalog(alloc, context, call);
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
        var last_error: ?anyerror = null;
        while (!self.index_supervisor_stop.load(.acquire)) {
            const advanced = self.reconcileIndexQuantum(io) catch |err| blk: {
                const retryable = metadata_authority.isRetryableError(err) or switch (err) {
                    error.UnsupportedNativeIndexOwner,
                    error.GenerationPublicationChanged,
                    error.GenerationAdmissionPending,
                    // Startup/election and rolling-upgrade readiness leave
                    // the job pending. No owner mutation has been admitted.
                    error.TableTopologyProtocolUpgradeRequired,
                    error.IndexOwnerReceiptChanged,
                    error.PrivateIndexRootRecoveryRequired,
                    error.ConnectionRefused,
                    error.ConnectionResetByPeer,
                    error.Canceled,
                    error.Cancelled,
                    error.DeadlineExceeded,
                    error.Timeout,
                    => true,
                    else => false,
                };
                if (!retryable) {
                    if (last_error == null or last_error.? != err) std.log.err("metadata index reconciliation retry failed err={s}", .{@errorName(err)});
                    last_error = err;
                }
                break :blk false;
            };
            if (advanced) {
                continue;
            }
            io.sleep(.fromMilliseconds(250), .awake) catch |err| switch (err) {
                error.Canceled => return,
            };
        }
    }

    fn reconcileIndexQuantum(self: *MetadataServer, io: std.Io) !bool {
        // Incarnation reads can touch storage; never perform them while the
        // coordinator holds its short scheduling lane.
        const incarnation = try self.svc.metadataIncarnation() orelse return false;
        var host: IndexWorkHost = .{ .server = self, .incarnation = incarnation };
        host.expected = try host.currentAuthority();
        var schema_error: ?anyerror = null;
        const schema_advanced = self.schema_reconciliation.step(self.alloc, self.svc.metadata_group_id, &host, @import("antfly_platform").time.monotonicNs()) catch |err| blk: {
            schema_error = err;
            break :blk false;
        };
        var transport: IndexTransport = .{ .host = &host, .client = @import("../api/http_client.zig").ApiHttpClient.init(self.alloc, self.svc.raft.host.http_host.request_executor) };
        _ = transport.client.withInternalServiceAuth(self.index_service_secret, self.index_service_issuer);
        const manager = if (self.owned_public_http_server) |api| api.cfg.resource_manager else null;
        const index_advanced = try self.index_reconciliation.step(io, self.alloc, manager, &host, &transport, @import("antfly_platform").time.monotonicNs());
        // A pending or damaged schema job cannot starve unrelated index
        // maintenance. Unexpected failures still reach supervisor diagnostics.
        if (schema_error) |err| if (!@import("schema_validation/coordinator.zig").isDeferred(err)) return err;
        return index_advanced or schema_advanced;
    }

    fn stopIndexSupervisor(self: *MetadataServer) void {
        self.index_supervisor_stop.store(true, .release);
        self.index_reconciliation.closing.store(true, .release);
        if (self.index_supervisor_owner_id != 0) {
            if (self.svc.backend_runtime) |runtime| runtime.durable_jobs.closeOwner(self.index_supervisor_owner_id);
        }
        self.index_supervisor_owner_id = 0;
    }

    fn restoreSupervisorRun(ptr: *anyopaque) !void {
        const self: *MetadataServer = @ptrCast(@alignCast(ptr));
        const io = (try self.svc.ensureBackendRuntime()).io() orelse return error.AsyncRestoreUnavailable;
        var last_unexpected_error: ?anyerror = null;
        while (!self.restore_supervisor_stop.load(.acquire)) {
            const observed_progress = self.svc.restore_owner_progress_generation.load(.acquire);
            if (self.owned_public_http_server) |api| api.scheduleSessionMaintenance() catch |err| {
                if (!metadata_authority.isRetryableError(err)) std.log.warn("metadata local session maintenance deferred err={s}", .{@errorName(err)});
            };
            if (self.owned_admin_mux) |mux| {
                if (mux.ensureRestoreLeadershipIfLocalLeader()) |local_leader| {
                    if (local_leader) {
                        // Metadata owns the replicated API session keyspace.
                        // Its independent supervisor must renew leases and
                        // recover sealed writes even when no data runtime is
                        // hosted here and no client sends another request.
                        mux.public_api.scheduleSessionMaintenance() catch |err| {
                            if (!metadata_authority.isRetryableError(err))
                                std.log.warn("metadata session maintenance schedule deferred err={s}", .{@errorName(err)});
                        };
                        if (mux.public_api.pollRestoreJobsOnce()) |_| {
                            last_unexpected_error = null;
                        } else |err| {
                            if (last_unexpected_error == null or last_unexpected_error.? != err)
                                std.log.err("metadata restore dispatch retry failed err={s}", .{@errorName(err)});
                            last_unexpected_error = err;
                        }
                    } else {
                        last_unexpected_error = null;
                    }
                } else |err| {
                    if (metadata_authority.isRetryableError(err)) {
                        last_unexpected_error = null;
                    } else {
                        if (last_unexpected_error == null or last_unexpected_error.? != err)
                            std.log.err("metadata restore supervisor failed err={s}", .{@errorName(err)});
                        last_unexpected_error = err;
                    }
                }
            }
            // Register before checking the generation, so a receipt racing
            // reset cannot be lost. Periodic reconciliation covers restarts
            // and notifications that never reached this metadata replica.
            self.svc.restore_owner_progress_event.reset();
            if (self.svc.restore_owner_progress_generation.load(.acquire) != observed_progress) continue;
            self.svc.restore_owner_progress_event.waitTimeout(io, .{ .duration = .{ .raw = .fromMilliseconds(250), .clock = .awake } }) catch |err| switch (err) {
                error.Timeout => {},
                error.Canceled => return,
            };
        }
    }

    fn restoreSupervisorDeinit(_: *anyopaque) void {}

    fn stopRestoreSupervisor(self: *MetadataServer) void {
        self.restore_supervisor_stop.store(true, .release);
        if (self.restore_supervisor_owner_id != 0) {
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
    }).normalized();
}

test "metadata listener resolves connection and request capacities once" {
    const config = metadataAdminHttpxConfig(.{
        .max_connection_threads = 0,
        .max_active_requests = 0,
    }, null);
    try std.testing.expectEqual(@as(u32, 256), config.max_connections);
    try std.testing.expectEqual(@as(u32, 32), config.max_request_tasks);
    try std.testing.expectEqual(@as(u32, 32), config.max_h1_inflight_bodies);
}

const MetadataAdminHttpRuntime = struct {
    alloc: std.mem.Allocator,
    cfg: raft_transport.StdHttpListenerConfig,
    mux: *MetadataAdminMux,
    handler: public_api_kernel.HttpxHandler,
    server: httpx.Server,
    listener_task: httpx.ListenerTask,
    api_lane_lease: @import("antfly_local_sources").storage_background_runtime.BackendRuntime.ApiLaneLease,

    fn init(
        alloc: std.mem.Allocator,
        backend_runtime: *@import("antfly_local_sources").storage_background_runtime.BackendRuntime,
        http_runtime: *httpx.HttpRuntime,
        cfg: raft_transport.StdHttpListenerConfig,
        mux: *MetadataAdminMux,
        public_api: *public_api_kernel.ApiHttpServer,
    ) !*MetadataAdminHttpRuntime {
        var api_lane_lease = try backend_runtime.acquireApiLane();
        errdefer api_lane_lease.release();
        const runtime = try alloc.create(MetadataAdminHttpRuntime);
        errdefer alloc.destroy(runtime);
        runtime.* = .{
            .alloc = alloc,
            .cfg = cfg,
            .mux = mux,
            .handler = try public_api_kernel.createHandler(public_api),
            .server = httpx.Server.initWithConfig(alloc, api_lane_lease.io(), metadataAdminHttpxConfig(cfg, http_runtime)),
            .listener_task = undefined,
            .api_lane_lease = api_lane_lease,
        };
        errdefer public_api_kernel.deinitHandler(&runtime.handler);
        errdefer runtime.server.deinit();
        try runtime.handler.initRuntime(alloc);
        runtime.listener_task = httpx.ListenerTask.init(&runtime.server);
        try runtime.server.use(httpx.Middleware.bind("metadata-authority", runtime, authorityMiddleware));
        // Metadata owns contextual `/internal/v1` handlers that are registered
        // outside the generated API-kernel manifest. Production uses an opaque
        // kernel archive, so install its service-principal policy explicitly on
        // the host server before either route set becomes reachable.
        try public_api_kernel.installHostInternalServiceAuth(&runtime.handler, &runtime.server);
        try runtime.handler.registerGeneratedRoutesWithProbes(&runtime.server);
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
        self.deinitWithDeadline(runtime_lifecycle.ShutdownDeadline.afterMilliseconds(30_000));
    }

    fn deinitWithDeadline(self: *MetadataAdminHttpRuntime, deadline: runtime_lifecycle.ShutdownDeadline) void {
        const alloc = self.alloc;
        self.stopWithDeadline(deadline);
        self.server.deinit();
        public_api_kernel.deinitHandler(&self.handler);
        self.api_lane_lease.release();
        alloc.destroy(self);
    }

    fn baseUri(self: *MetadataAdminHttpRuntime, alloc: std.mem.Allocator) ![]u8 {
        const address = self.server.boundAddress() orelse return error.MissingAdminListener;
        return try std.fmt.allocPrint(alloc, "http://{f}", .{address});
    }

    fn authorityMiddleware(
        self: *MetadataAdminHttpRuntime,
        ctx: *httpx.Context,
        next: *httpx.Next,
    ) anyerror!httpx.Response {
        if (!MetadataAdminMux.isRestoreApiRequest(ctx.request.uri.raw)) return next.call(ctx);
        const local_leader = self.mux.ensureRestoreLeadershipIfLocalLeader() catch |err| {
            if (!metadata_authority.isRetryableLeadershipPreparationError(err)) return err;
            return self.metadataNotLeader(ctx);
        };
        // A present follower row can be arbitrarily stale after leadership
        // handoff. Job detail polls need the same authority as list/mutations.
        if (!local_leader) return self.metadataNotLeader(ctx);
        return next.call(ctx);
    }

    fn metadataNotLeader(_: *MetadataAdminHttpRuntime, ctx: *httpx.Context) !httpx.Response {
        _ = ctx.status(503);
        try ctx.setHeader("content-type", "application/json");
        try ctx.setHeader("Retry-After", "1");
        try ctx.setHeader(
            raft_transport.http_common.metadata_not_leader_header,
            raft_transport.http_common.metadata_not_leader_value,
        );
        _ = ctx.response.body("{\"error\":\"metadata leader unavailable\"}");
        return ctx.response.build();
    }
};

const MetadataAdminMux = struct {
    admin: *metadata_http_server.MetadataHttpServer,
    public_api: *public_api_kernel.ApiHttpServer,
    svc: *service.MetadataHttpService,
    restore_leadership_mutex: std.atomic.Mutex = .unlocked,
    restore_leadership_term: u64 = 0,

    fn queryPopulationJob(ptr: *anyopaque, alloc: std.mem.Allocator, context: @import("antfly_local_sources").api_operation.RequestContext, request: @import("query_population_job.zig").Request) ![]u8 {
        const self: *MetadataAdminMux = @ptrCast(@alignCast(ptr));
        if (!try self.ensureRestoreLeadershipIfLocalLeader()) return error.NotLeader;
        return self.public_api.executeQueryPopulationJob(alloc, context, request);
    }

    fn ensureRestoreLeadershipIfLocalLeader(self: *MetadataAdminMux) !bool {
        const term = self.svc.localMetadataLeadershipTerm() orelse {
            platform_sync.lockYielding(&self.restore_leadership_mutex);
            self.restore_leadership_term = 0;
            self.restore_leadership_mutex.unlock();
            return false;
        };
        platform_sync.lockYielding(&self.restore_leadership_mutex);
        defer self.restore_leadership_mutex.unlock();
        if (self.restore_leadership_term == term) return true;
        try self.svc.ensureLinearizableRead();
        try self.public_api.prepareRestoreLeadership(term);
        self.restore_leadership_term = term;
        return true;
    }

    fn isRestoreApiRequest(uri: []const u8) bool {
        const path = if (std.mem.indexOfScalar(u8, uri, '?')) |query| uri[0..query] else uri;
        if (std.mem.eql(u8, path, "/db/v1/restore") or
            std.mem.eql(u8, path, "/db/v1/restore/jobs") or
            std.mem.startsWith(u8, path, "/db/v1/restore/jobs/")) return true;
        return std.mem.startsWith(u8, path, "/db/v1/tables/") and std.mem.endsWith(u8, path, "/restore");
    }
};

fn metadataRestoreJobPersistence(svc: *service.MetadataHttpService) restore_jobs.ReplicatedPersistence {
    return restore_jobs.ReplicatedPersistence.fromLocal(svc, .{
        .work_authority = .{ .acquire = metadataJobAcquire, .publish = metadataJobPublish },
        .job_state = .{ .get = metadataJobStateGet, .scan = metadataJobStateScan, .cas = metadataJobStateCas },
        .delete_matching = metadataRestoreJobDeleteMatching,
        .create = metadataRestoreJobCreate,
        .create_with_staging = metadataRestoreJobCreateWithStaging,
        .load = metadataRestoreJobLoad,
        .get = metadataRestoreJobGet,
        .put = metadataRestoreJobPut,
        .delete = metadataRestoreJobDelete,
        .delete_many = metadataRestoreJobDeleteMany,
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
    const rows = try store.listRestoreJobRows(alloc, svc.metadata_group_id);
    defer store.freeRestoreJobRows(alloc, rows);
    const out = try alloc.alloc(restore_jobs.ReplicatedPersistence.OwnedRow, rows.len);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |row| {
            alloc.free(row.key);
            alloc.free(row.value);
        }
        alloc.free(out);
    }
    for (rows, 0..) |row, i| {
        out[i] = .{ .key = try alloc.dupe(u8, row.key), .value = try alloc.dupe(u8, row.value) };
        initialized += 1;
    }
    return out;
}

fn metadataRestoreJobPut(ptr: *anyopaque, key: []const u8, value: []const u8, leadership_term: u64) !void {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    _ = try svc.proposeTransitionCommandAndWaitAppliedInTerm(
        .{ .upsert_restore_job = .{ .key = key, .value = value } },
        leadership_term,
    );
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const committed = (try store.getRestoreJobRecord(svc.alloc, svc.metadata_group_id, key)) orelse
        return error.RestoreJobCommitNotApplied;
    defer svc.alloc.free(committed);
    if (!std.mem.eql(u8, committed, value)) return error.RestoreJobCommitNotApplied;
}

fn metadataRestoreJobCreate(ptr: *anyopaque, alloc: std.mem.Allocator, key: []const u8, value: []const u8, leadership_term: u64) ![]u8 {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    const protocol = @import("topology_protocol.zig");
    const required_version = if (try restore_jobs.requiresPinnedRestoreWorker(alloc, value)) protocol.pinned_restore_job_version else protocol.restore_job_admission_version;
    const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(.{}, required_version);
    svc.lockCatalogMutation();
    defer svc.unlockCatalogMutation();
    try svc.validateTableTopologyProtocolReadinessWithContext(.{}, readiness);
    // Absence is not an admission proof: an earlier proposal can still apply.
    // Both proposals use the same key and the Raft transaction claims it once.
    _ = try svc.proposeTransitionCommandAndWaitAppliedInTerm(
        .{ .create_restore_job = .{ .key = key, .value = value } },
        leadership_term,
    );
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return (try store.getRestoreJobRecord(alloc, svc.metadata_group_id, key)) orelse error.RestoreJobCommitNotApplied;
}

fn metadataRestoreJobCreateWithStaging(ptr: *anyopaque, alloc: std.mem.Allocator, key: []const u8, value: []const u8, plan_json: []const u8, leadership_term: u64) ![]u8 {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    try service.ensureQueryPopulationDecoderWithContext(svc, plan_json, .{});
    const protocol = @import("topology_protocol.zig");
    const guard = try @import("restore_staging.zig").PlanGuard.read(alloc, plan_json);
    const required_version = if (guard.expected_incarnation != null) protocol.guarded_generation_admission_version else if (try restore_jobs.requiresPinnedRestoreWorker(alloc, value)) protocol.pinned_restore_job_version else protocol.coordinated_lifecycle_version;
    const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(.{}, required_version);
    svc.lockCatalogMutation();
    defer svc.unlockCatalogMutation();
    try svc.validateTableTopologyProtocolReadinessWithContext(.{}, readiness);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    try store.requireMetadataIncarnation(svc.metadata_group_id, guard.expected_incarnation);
    _ = try svc.proposeTransitionCommandAndWaitAppliedInTerm(.{ .create_restore_job_with_staging = .{ .key = key, .value = value, .plan_json = plan_json } }, leadership_term);
    return (try store.getRestoreJobRecord(alloc, svc.metadata_group_id, key)) orelse error.RestoreJobCommitNotApplied;
}

fn metadataRestoreJobDeleteMatching(ptr: *anyopaque, key: []const u8, value_hash: []const u8, leadership_term: u64) !bool {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(.{}, @import("topology_protocol.zig").restore_job_expiry_version);
    svc.lockCatalogMutation();
    defer svc.unlockCatalogMutation();
    try svc.validateTableTopologyProtocolReadinessWithContext(.{}, readiness);
    _ = try svc.proposeTransitionCommandAndWaitAppliedInTerm(
        .{ .remove_restore_job_if_matches = .{ .key = key, .value_hash = value_hash } },
        leadership_term,
    );
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const current = (try store.getRestoreJobValue(svc.alloc, svc.metadata_group_id, key)) orelse return true;
    defer svc.alloc.free(current);
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(current, &digest, .{});
    if (std.mem.eql(u8, &digest, value_hash)) return error.RestoreJobCommitNotApplied;
    return false;
}

fn metadataRestoreJobDelete(ptr: *anyopaque, key: []const u8, leadership_term: u64) !void {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    _ = try svc.proposeTransitionCommandAndWaitAppliedInTerm(
        .{ .remove_restore_job = .{ .key = key } },
        leadership_term,
    );
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    if (try store.getRestoreJobValue(svc.alloc, svc.metadata_group_id, key)) |committed| {
        svc.alloc.free(committed);
        return error.RestoreJobCommitNotApplied;
    }
}

fn metadataRestoreJobDeleteMany(ptr: *anyopaque, keys: []const []const u8, leadership_term: u64) !void {
    if (keys.len == 0) return;
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    _ = try svc.proposeTransitionCommandAndWaitAppliedInTerm(
        .{ .remove_restore_jobs = .{ .keys = keys } },
        leadership_term,
    );
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    for (keys) |key| {
        if (try store.getRestoreJobValue(svc.alloc, svc.metadata_group_id, key)) |committed| {
            svc.alloc.free(committed);
            return error.RestoreJobCommitNotApplied;
        }
    }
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
fn metadataSessionNodeBaseUri(ptr: *anyopaque, alloc: std.mem.Allocator, node_id: u64) !?[]u8 {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    for (svc.reallocation_protocol_peers) |peer| {
        if (peer.node_id != node_id) continue;
        if (peer.orchestration_url) |uri| if (uri.len != 0) return try alloc.dupe(u8, uri);
        return null;
    }
    return metadataStoreRouterNodeBaseUri(ptr, alloc, node_id);
}
fn metadataStoreRouterLocalNodeId(ptr: *anyopaque) u64 {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    if (!svc.local_data_owner) return 0;
    return svc.raft.host.http_host.host.cfg.local_node_id;
}

fn metadataStoreRouterLocalStatus(_: *anyopaque, _: u64) raft_host.HostedReplicaStatus {
    return .absent;
}

fn metadataStoreRouterNodeStatus(ptr: *anyopaque, node_id: u64, group_id: u64) raft_host.HostedReplicaStatus {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    var snapshot = loadMetadataRoutingSnapshot(svc, svc.alloc) catch return .absent;
    defer snapshot.deinit(svc, svc.alloc);
    const store = storeForNode(snapshot.stores, node_id) orelse return .absent;
    if (!store.live or !std.mem.eql(u8, store.health_class, "healthy")) return .absent;
    if (!nodeHasGroupPlacement(snapshot.placements, group_id, node_id)) return .absent;
    return .active;
}

fn metadataDataBearingStoreRouterNodeStatus(ptr: *anyopaque, node_id: u64, group_id: u64) raft_host.HostedReplicaStatus {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    var snapshot = loadMetadataRoutingSnapshot(svc, svc.alloc) catch return .absent;
    defer snapshot.deinit(svc, svc.alloc);
    const store = storeForNode(snapshot.stores, node_id) orelse return .absent;
    if (!store.live or !std.mem.eql(u8, store.health_class, "healthy")) return .absent;
    if (!nodeHasReadableGroupPlacement(snapshot.placements, group_id, node_id)) return .absent;
    if (!storeHasGroupData(store, group_id)) return .absent;
    return .active;
}

fn metadataDataBearingStoreRouterGroupLeaderNodeId(ptr: *anyopaque, group_id: u64) ?u64 {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    var snapshot = loadMetadataRoutingSnapshot(svc, svc.alloc) catch return null;
    defer snapshot.deinit(svc, svc.alloc);
    const candidate = bestDataBearingStoreCandidate(snapshot.stores, snapshot.placements, group_id) orelse return null;
    if (!candidate.local_leader) return null;
    return candidate.node_id;
}

fn metadataDataBearingStoreRouterGroupNodeIds(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, _: api_table_router.RouteBudget) ![]u64 {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    var snapshot = try loadMetadataRoutingSnapshot(svc, svc.alloc);
    defer snapshot.deinit(svc, svc.alloc);

    var candidates = std.ArrayListUnmanaged(DataBearingStoreCandidate).empty;
    defer candidates.deinit(alloc);
    for (snapshot.stores) |store| {
        const candidate = dataBearingStoreCandidate(store, snapshot.placements, group_id) orelse continue;
        try candidates.append(alloc, candidate);
    }
    std.mem.sort(DataBearingStoreCandidate, candidates.items, {}, struct {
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
    var snapshot = try loadMetadataRoutingSnapshot(svc, svc.alloc);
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
            state.candidate.local_leader = state.candidate.local_leader or status.local_leader;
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
    var candidate_iterator = candidates.iterator();
    var candidate_visits: usize = 0;
    while (candidate_iterator.next()) |entry| {
        if (candidate_visits % 64 == 0) try budget.check();
        candidate_visits += 1;
        const candidate = entry.value_ptr.*;
        if (!candidate.has_data and !candidate.candidate.local_leader) continue;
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

fn metadataStoreRouterGroupNodeIds(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, _: api_table_router.RouteBudget) ![]u64 {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    const placements = try svc.listProjectedPlacementIntents(svc.alloc);
    defer svc.freeProjectedPlacementIntents(svc.alloc, placements);
    var node_ids = std.ArrayListUnmanaged(u64).empty;
    errdefer node_ids.deinit(alloc);
    for (placements) |intent| {
        if (intent.record.group_id != group_id) continue;
        try node_ids.append(alloc, intent.record.local_node_id);
    }
    return try node_ids.toOwnedSlice(alloc);
}

fn metadataStoreRouterNodeBaseUri(ptr: *anyopaque, alloc: std.mem.Allocator, node_id: u64) !?[]u8 {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    return svc.projectedStoreEndpoint(alloc, node_id);
}

fn metadataStoreRouterNodeBaseUriForGroup(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, node_id: u64, _: api_table_router.RouteBudget) !?[]u8 {
    const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
    var snapshot = try loadMetadataRoutingSnapshot(svc, svc.alloc);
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

fn loadMetadataRoutingSnapshot(svc: *service.MetadataHttpService, alloc: std.mem.Allocator) !MetadataRoutingSnapshot {
    var snapshot = MetadataRoutingSnapshot{
        .stores = &.{},
        .placements = &.{},
    };
    errdefer snapshot.deinit(svc, alloc);
    snapshot.stores = try svc.listProjectedStores(alloc);
    snapshot.placements = try svc.listProjectedPlacementIntents(alloc);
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
    node_id: u64,
    store_id: u64,
    local_leader: bool = false,
    doc_count: u64 = 0,
    disk_bytes: u64 = 0,
    updated_at_millis: u64 = 0,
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
        candidate.local_leader = candidate.local_leader or status.local_leader;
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
    if (a.local_leader != b.local_leader) return a.local_leader;
    if (a.doc_count != b.doc_count) return a.doc_count > b.doc_count;
    if (a.disk_bytes != b.disk_bytes) return a.disk_bytes > b.disk_bytes;
    if (a.updated_at_millis != b.updated_at_millis) return a.updated_at_millis > b.updated_at_millis;
    return a.store_id < b.store_id;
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
    try server.start();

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
    const api = server.owned_public_http_server.?;
    const durable_session = try api.txn_sessions.begin(std.heap.page_allocator, .{}, public_cfg.session_router.?.localNodeId());
    var persisted = (try api.txn_sessions.durable.?.load(durable_session.txn_id)).?;
    persisted.deinit(std.heap.page_allocator);
    // Retire the fixture record after proving the default store is durable.
    const guard = try api.txn_sessions.mutation(std.heap.page_allocator, durable_session.txn_id, public_cfg.session_router.?.localNodeId());
    try std.testing.expect(try api.txn_sessions.retireBeforeExecution(std.heap.page_allocator, guard, durable_session.version, false));

    try server.svc.upsertTable(.{ .table_id = 77, .name = "docs" });

    var rounds: usize = 0;
    while (rounds < 8) : (rounds += 1) try server.runRound();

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
    const readiness_uri = try std.fmt.allocPrint(std.heap.page_allocator, "{s}{s}", .{ admin_base_uri, @import("http_routes.zig").Routes.internal_store_root_readiness });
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

    const signing_readiness_uri = try std.fmt.allocPrint(std.heap.page_allocator, "{s}{s}", .{ admin_base_uri, @import("http_routes.zig").Routes.internal_store_root_signing_readiness });
    defer std.heap.page_allocator.free(signing_readiness_uri);
    var rejected_signing_readiness = try executor.executor().execute(std.heap.page_allocator, .{
        .method = .POST,
        .uri = signing_readiness_uri,
        .headers = &.{.{ .name = @import("../api/internal_service_auth.zig").header_name, .value = wrong_service_token }},
        .body = "",
        .content_type = "application/json",
    });
    defer rejected_signing_readiness.deinit(std.heap.page_allocator);
    try std.testing.expectEqual(@as(u16, 401), rejected_signing_readiness.status);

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
        };
    }

    fn resolve(raw: *anyopaque) !jobs.FencedAgentGroup {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(raw));
        return svc.confirmedAgentGroup();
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
    if (@import("job_state.zig").isAgentStateKey(key)) return error.NotLeader;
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
    _ = if (token) |grant| try svc.publishJobCommand(command, grant) else try svc.proposeTransitionCommandAndWaitAppliedInTerm(command, term);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const current = (try store.getJobState(svc.alloc, svc.metadata_group_id, key)) orelse return deletion or std.mem.startsWith(u8, key, "privacy/") and std.mem.eql(u8, value, "\x00");
    defer svc.alloc.free(current);
    return !deletion and std.mem.eql(u8, current, value);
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

test "Raft metadata agent job rejects a paused worker after leadership returns" {
    try exerciseRaftAgentAuthority(.worker_handoff);
}

test "Raft metadata commits one external agent placement across leader transfer and snapshot" {
    try exerciseRaftAgentAuthority(.external_placement);
}

test "QuePaxa HTTP public metadata server co-locates three voters on the Raft peer listeners" {
    try exerciseRaftAgentAuthority(.hosted_agents);
}

fn exerciseRaftAgentAuthority(scenario: enum { worker_handoff, external_placement, hosted_agents }) !void {
    const runtime = @import("runtime.zig");
    const research = @import("../api/research_jobs.zig");
    const progress = @import("../raft/runtime_loop.zig").ManagedProgressDriver;
    const clock = @import("antfly_platform").clock.Clock.real();
    const group = @import("antfly_local_sources").common_group_ids.main_metadata_group_id;
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var endpoints: [3]runtime.MetadataClusterPeer = undefined;
    var reservations: [3]?std.Io.net.Server = @splat(null);
    defer for (&reservations) |*entry| if (entry.*) |*listener| listener.deinit(std.testing.io);
    // Reserve all admin addresses until the corresponding real server binds.
    for (&endpoints, &reservations, 1..) |*peer, *entry, node| {
        entry.* = try (std.Io.net.IpAddress{ .ip4 = .loopback(0) }).listen(std.testing.io, .{});
        peer.* = .{ .node_id = node, .raft_url = "", .orchestration_url = try std.fmt.allocPrint(a, "http://127.0.0.1:{d}", .{entry.*.?.socket.address.getPort()}) };
    }
    var peer_ports: [3]?std.Io.net.Server = @splat(null);
    defer for (&peer_ports) |*entry| if (entry.*) |*listener| listener.deinit(std.testing.io);
    if (scenario == .hosted_agents) for (&endpoints, &peer_ports) |*peer, *entry| {
        entry.* = try (std.Io.net.IpAddress{ .ip4 = .loopback(0) }).listen(std.testing.io, .{});
        peer.raft_url = try std.fmt.allocPrint(a, "http://127.0.0.1:{d}", .{entry.*.?.socket.address.getPort()});
    };
    var servers: [3]runtime.Server = undefined;
    var opened: usize = 0;
    defer for (servers[0..opened]) |*server| server.deinit();
    for (&servers, &endpoints, &reservations) |*server, *peer, *entry| {
        const admin_port = entry.*.?.socket.address.getPort();
        entry.*.?.deinit(std.testing.io);
        entry.* = null;
        const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/authority-{d}", .{ tmp.sub_path, peer.node_id });
        const bind_port = if (peer_ports[opened]) |*listener| blk: {
            const port = listener.socket.address.getPort();
            listener.deinit(std.testing.io);
            peer_ports[opened] = null;
            break :blk port;
        } else 0;
        server.* = try runtime.Server.init(alloc, .{
            .bind_port = bind_port,
            .agent_voter = if (scenario == .hosted_agents) .{
                .io = std.testing.io,
                .profile = .{ .group = 901, .incarnation = @splat('2'), .mode = .provision, .claim_from_generation = if (peer.node_id == 2) 0 else null },
                .key = @splat(37),
            } else null,
            .local_node_id = peer.node_id,
            .metadata_group_id = group,
            .metadata_cluster_peers = &endpoints,
            .replica_root_dir = root,
            .replica_catalog_path = try std.fmt.allocPrint(a, "{s}/catalog", .{root}),
            .snapshot_root_dir = try std.fmt.allocPrint(a, "{s}/snapshots", .{root}),
            .admin_bind_port = admin_port,
            .observe_local_replica_root = false,
        });
        opened += 1;
        try server.start();
        peer.raft_url = try server.baseUri(a);
    }
    var drivers: [3]progress = undefined;
    var active: usize = 0;
    defer for (drivers[0..active]) |*driver| driver.deinit();
    for (&servers, &drivers, endpoints) |*server, *driver, peer| {
        try server.bootstrapCluster(group, peer.node_id, &endpoints);
        driver.* = progress.init(std.testing.io, server.raftProgressSource(), 20 * std.time.ns_per_ms);
        try driver.start();
        active += 1;
    }
    const Election = struct {
        fn wait(svc: *service.MetadataHttpService, after: u64) !u64 {
            for (0..1000) |_| {
                if (svc.localMetadataLeadershipTerm()) |term| if (term > after) return term;
                @import("antfly_platform").clock.Clock.real().sleepMs(10);
            }
            return error.ElectionTimedOut;
        }
        fn transfer(svc: *service.MetadataHttpService, target: u64) !void {
            svc.runtime_mutex.lockUncancelable(std.Options.debug_io);
            defer svc.runtime_mutex.unlock(std.Options.debug_io);
            try svc.raft.host.http_host.transferLeader(svc.metadata_group_id, target);
        }
    };
    const first = servers[0].server.svc;
    const other = servers[1].server.svc;
    try first.campaignMetadataGroup();
    const first_term = try Election.wait(first, 0);
    _ = try first.proposeTransitionCommandAndWaitAppliedInTerm(.{ .initialize_metadata_incarnation = "0123456789abcdef0123456789abcdef".* }, first_term);
    for (&servers) |*server| {
        for (0..500) |_| {
            if (try server.server.svc.metadataIncarnation() != null) break;
            clock.sleepMs(10);
        } else return error.MissingMetadataIncarnation;
    }
    if (scenario == .hosted_agents) {
        // A follower cannot dedicate an empty group, even with explicit
        // permission to provision its disk and claim the first generation.
        const worker = servers[1].agent_host.?;
        try std.testing.expectError(error.MissingAgentPlacement, worker.activate(other));
        try servers[0].agent_host.?.activate(first);
        for (0..500) |_| {
            worker.activate(other) catch |err| switch (err) {
                error.MissingAgentPlacement => {
                    clock.sleepMs(10);
                    continue;
                },
                else => return err,
            };
            break;
        } else return error.MissingAgentPlacement;
        const api = servers[1].server.owned_public_http_server.?;
        try std.testing.expect(api.agentJobDriverPermitted());
        try std.testing.expect(!servers[0].server.owned_public_http_server.?.agentJobDriverPermitted());
        const key = "rsj_0123456789abcdef0123456789abcdef";
        _ = try api.research_job_store.create(a, key, "", "shared listener", "{}");
        const started = (try api.research_job_store.begin(a, key, "", std.time.ms_per_day)).?.started;
        const binding = try other.confirmedAgentGroup();
        try std.testing.expectEqual(try binding.workAuthority().acquire(), started.lease_token.?);
        const endpoint = try std.fmt.allocPrint(a, "{s}/db/v1/agents/research/jobs/{s}", .{ try servers[0].adminBaseUri(a), key });
        var http = raft_transport.StdHttpExecutor.init(alloc, .{});
        defer http.deinit();
        var response = try http.executor().execute(alloc, .{ .method = .GET, .uri = endpoint });
        defer response.deinit(alloc);
        try std.testing.expectEqual(200, response.status);
        const successor = servers[2].agent_host.?;
        _ = try successor.voter.jobs.claim(started.lease_token.?.generation);
        try std.testing.expectError(error.JobOwnerChanged, worker.activate(other));
        try std.testing.expectError(error.NotLeader, binding.workAuthority().publish(started.lease_token.?, "documents/agents:research:late", null, "{}"));
        return;
    }
    if (scenario == .external_placement) {
        const Grant = @import("agent_placement_record.zig").Grant;
        const source = try first.metadataIncarnation() orelse return error.MissingMetadataIncarnation;
        const grant: Grant = .{ .metadata_group = group, .metadata_incarnation = source, .agent_group = 901, .agent_incarnation = @splat('2') };
        var different = grant;
        different.agent_group += 1;
        const old = try first.acquireJobWork();
        _ = try first.ensureTableTopologyProtocolReadyWithContext(.{}, @import("topology_protocol.zig").agent_placement_version);
        const initial_snapshot = try first.projectedStore().?.snapshotBuilder().buildSnapshot(a, group);
        const key = "documents/agents:research:occupied";
        const value = "{\"owner\":\"alice\",\"state\":\"succeeded\"}";
        const job: metadata_storage.TransitionCommand = .{ .compare_and_set_job_state = .{ .key = key, .expected_hash = "", .value = value } };
        _ = try first.publishJobCommand(job, old);
        _ = try first.proposeTransitionCommandAndWaitApplied(.{ .reserve_agent_placement = grant });
        const store = first.projectedStore().?;
        try std.testing.expectEqual(null, try store.getJobState(a, group, Grant.key));
        try std.testing.expectEqualStrings(value, (try store.getJobState(a, group, key)).?);
        _ = try first.publishJobCommand(.{ .remove_job_state_if_matches = .{ .key = key, .expected_hash = &@import("job_state.zig").digest(value) } }, old);
        var stale = grant;
        stale.metadata_incarnation = @splat('3');
        _ = try first.proposeTransitionCommandAndWaitApplied(.{ .reserve_agent_placement = stale });
        try std.testing.expectEqual(null, try store.getJobState(a, group, Grant.key));
        _ = try first.proposeTransitionCommandAndWaitApplied(.{ .reserve_agent_placement = grant });
        try Election.transfer(first, 2);
        const term = try Election.wait(other, first_term);
        _ = try other.proposeTransitionCommandAndWaitApplied(.{ .reserve_agent_placement = different });
        const encoded = try grant.encode();
        for (&servers) |*server| {
            const projection = server.server.svc.projectedStore().?;
            for (0..500) |_| {
                if (try projection.getJobState(a, group, Grant.key)) |record| {
                    try std.testing.expectEqualSlices(u8, &encoded, record);
                    break;
                }
                clock.sleepMs(10);
            } else return error.MissingAgentPlacement;
        }
        try std.testing.expectError(error.NotLeader, other.acquireJobWork());
        const api = servers[1].server.owned_public_http_server.?;
        try api.prepareRestoreLeadership(term);
        try std.testing.expect(!api.agentJobDriverPermitted());
        const replayed = try other.proposeTransitionCommandAndWaitApplied(job);
        try std.testing.expectEqual(null, try other.projectedStore().?.getJobState(a, group, key));
        const snapshot = try other.projectedStore().?.snapshotBuilder().buildSnapshot(a, group);
        var restored = try metadata_storage.ApplyStore.init(alloc, .{ .root_dir = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/agent-placement-restored", .{tmp.sub_path}) });
        defer restored.deinit();
        try std.testing.expectEqual(@as(u8, 1), initial_snapshot["AFMS".len]);
        try std.testing.expectEqual(@as(u8, 2), snapshot["AFMS".len]);
        const downgraded = try a.dupe(u8, snapshot);
        downgraded["AFMS".len] = 1;
        try std.testing.expectError(error.InvalidMetadataSnapshot, restored.snapshotBuilder().installSnapshot(a, group, replayed.index, downgraded));
        try std.testing.expect(try restored.snapshotBuilder().installSnapshot(a, group, replayed.index, snapshot));
        try std.testing.expectEqualSlices(u8, &encoded, (try restored.getJobState(a, group, Grant.key)).?);
        try std.testing.expectError(error.InvalidMetadataSnapshot, restored.snapshotBuilder().installSnapshot(a, group, replayed.index + 1, initial_snapshot));
        try restored.applyStandaloneCommand(group, job);
        try std.testing.expectEqual(null, try restored.getJobState(a, group, key));
        return;
    }
    _ = try first.ensureTableTopologyProtocolReadyWithContext(.{}, @import("topology_protocol.zig").job_state_delete_version);
    const binding = metadataRestoreJobPersistence(first);
    const authority = (try binding.workAuthority()).?;
    const public_server = servers[0].server.owned_public_http_server orelse return error.MissingPublicApiServer;
    const worker = &public_server.research_job_store;
    try std.testing.expect(worker.work_authority != null);
    try std.testing.expect(public_server.retrieval_job_store.work_authority != null);
    try worker.prepareReplicatedLeadership(first_term);
    const id = "paused-raft";
    alloc.free(try worker.createDelegated(alloc, id, "alice", "question", "{}", null, .{ .principal = "api-key:1", .username = "alice", .instance = "00", .tables = &.{"docs"} }));
    const claimed = (try worker.begin(a, id, "alice", std.time.ms_per_day)).?.started;
    const token = claimed.lease_token orelse return error.MissingWorkToken;
    try std.testing.expectEqual(try authority.acquire(), token);
    const value = "{\"owner\":\"alice\",\"state\":\"queued\"}";
    const key = "documents/agents:research:late";
    try std.testing.expectError(error.NotLeader, binding.job_state.compareExchange(key, null, value, first_term));
    try Election.transfer(first, 2);
    const other_term = try Election.wait(other, first_term);
    const next = (try metadataRestoreJobPersistence(other).workAuthority()).?;
    try std.testing.expectEqual(other_term, (try next.acquire()).generation);
    try std.testing.expectError(error.NotLeader, next.publish(token, key, null, value));
    try Election.transfer(other, 1);
    const returned = try Election.wait(first, other_term);
    try worker.prepareReplicatedLeadership(returned);
    const current = try authority.acquire();
    try std.testing.expect(current.node == token.node and current.generation > token.generation);
    const outcome: research.Outcome = .{ .state = .succeeded, .phase = "done", .request = claimed.request, .result = "\"stale\"" };
    try std.testing.expectError(error.NotLeader, worker.finish(a, claimed, outcome));
    try std.testing.expectError(error.NotLeader, authority.publish(token, key, null, value));
    var wrong = current;
    wrong.incarnation = "00000000000000000000000000000002".*;
    try std.testing.expectError(error.NotLeader, authority.publish(wrong, key, null, value));
    wrong = current;
    wrong.engine = .quepaxa;
    try std.testing.expectError(error.NotLeader, authority.publish(wrong, key, null, value));
    try std.testing.expectEqual(null, try binding.job_state.get(a, key));
    const stored = (try worker.load(a, id, "alice")).?;
    try std.testing.expect(stored.state == .running and stored.result == null);
    const renewed = (try worker.begin(a, id, "alice", std.time.ms_per_day)).?.started;
    try std.testing.expectEqual(current, renewed.lease_token.?);
    _ = try worker.finish(a, renewed, .{ .state = .succeeded, .phase = "done", .request = renewed.request, .result = "\"current\"" });
    try std.testing.expectEqualStrings("\"current\"", (try worker.load(a, id, "alice")).?.result.?);
}

test "QuePaxa HTTP public metadata server requires committed placement before independent agent work" {
    const a = std.testing.allocator;
    const qp = @import("quepaxa");
    const wal = @import("../storage/wal_runtime.zig");
    const transport = raft_transport;
    const Log = qp.ReplicaLog(1, wal.WAL);
    const Voter = @import("quepaxa_jobs.zig").Voter(transport.QuePaxaPeer(Log));
    const cfg = Log.Config{ .group = 901, .node = 11, .members = .{11}, .epoch = 1, .ordered_membership = true, .application = @import("quepaxa_jobs.zig").bound_application_id, .incarnation = "0123456789abcdef0123456789abcdef".* };
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const root = try std.fmt.allocPrint(scratch, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    var genesis = try Voter.openDirectory(io, tmp.dir, "agents", cfg, .provision);
    defer genesis.deinit();
    var journal = try wal.WAL.open((try std.fmt.allocPrintSentinel(scratch, "{s}/agents/wal", .{root}, 0)).ptr, .{ .backend = .lsm });
    defer journal.close();
    var log = try genesis.openLog(a, &journal);
    defer log.deinit();
    var projection = try metadata_storage.ApplyStore.init(a, .{ .root_dir = try std.fmt.allocPrint(scratch, "{s}/agents/metadata", .{root}) });
    defer projection.deinit();
    var http = transport.StdHttpExecutor.init(a, .{});
    defer http.deinit();
    var voter: Voter = undefined;
    try voter.init(a, &genesis, &log, &projection, http.executor(), .{ .key = @splat(37), .max_frame_bytes = 1 << 20, .request_timeout_ms = 2000 });
    var router = transport.QuePaxaRouter(qp.wire){ .io = io, .alloc = a };
    defer router.deinit();
    const mount = try voter.mount(&genesis, &router);
    defer mount.unmount() catch unreachable;
    try std.testing.expectError(error.AgentSourceBindingRequired, voter.jobs.provisionIncarnation(cfg.incarnation.?));

    const runtime = @import("runtime.zig");
    var host_cfg: runtime.ServerConfig = .{
        .replica_root_dir = try std.fmt.allocPrint(scratch, "{s}/raft", .{root}),
        .replica_catalog_path = try std.fmt.allocPrint(scratch, "{s}/catalog", .{root}),
        .snapshot_root_dir = try std.fmt.allocPrint(scratch, "{s}/snapshots", .{root}),
        .api_server_cfg = .{ .deployment_mode = .distributed },
        .agent_job_group = voter.metadataHostMount(.provision),
        .observe_local_replica_root = false,
    };
    {
        var server = try runtime.Server.init(a, host_cfg);
        defer server.deinit();
        try server.start();
        const api = server.server.owned_public_http_server.?;
        try std.testing.expectEqual(null, server.server.svc.localMetadataLeadershipTerm());
        try std.testing.expect(!api.agentJobDriverPermitted());
        try std.testing.expectError(error.AgentSourceBindingRequired, voter.agentJobGroup());
        const job_id = "rsj_0123456789abcdef0123456789abcdef";
        const uri = try std.fmt.allocPrint(scratch, "{s}/db/v1/agents/research/jobs/{s}", .{ try server.adminBaseUri(scratch), job_id });
        try std.testing.expectError(error.MissingMetadataIncarnation, voter.jobs.claim(0));
        try std.testing.expect(!api.agentJobDriverPermitted());
        var unavailable = try http.executor().execute(a, .{ .method = .GET, .uri = uri });
        defer unavailable.deinit(a);
        try std.testing.expectEqual(503, unavailable.status);
        try server.bootstrapLocal(server.server.svc.metadata_group_id, 1);
        var driver = @import("../raft/runtime_loop.zig").ManagedProgressDriver.init(io, server.raftProgressSource(), 20 * std.time.ns_per_ms);
        try driver.start();
        defer driver.deinit();
        _ = try server.server.svc.proposeTransitionCommandAndWaitApplied(.{ .initialize_metadata_incarnation = "123456789abcdef0123456789abcdef0".* });
        const owner = try server.server.svc.requestedAgentPlacement();
        try std.testing.expectError(error.MissingAgentSource, server.server.svc.reserveAgentPlacement());
        const retired = try server.server.svc.acquireJobWork();
        try voter.jobs.provisionSource(owner);
        const prior_key = "documents/agents:research:existing";
        const prior_value = "{\"owner\":\"prior\",\"state\":\"succeeded\"}";
        _ = try server.server.svc.publishJobCommand(.{ .compare_and_set_job_state = .{ .key = prior_key, .expected_hash = "", .value = prior_value } }, retired);
        try std.testing.expectError(error.AgentPlacementRejected, server.server.svc.reserveAgentPlacement());
        _ = try server.server.svc.publishJobCommand(.{ .remove_job_state_if_matches = .{ .key = prior_key, .expected_hash = &@import("job_state.zig").digest(prior_value) } }, retired);
        try std.testing.expectError(error.Conflict, api.attachAgentJobGroup(try voter.metadataHostMount(.recover).resolve(owner)));
        _ = try voter.jobs.claim(0);
        try std.testing.expect(!api.agentJobDriverPermitted());
        try server.server.svc.reserveAgentPlacement();
        try server.server.svc.reserveAgentPlacement();
        try std.testing.expectError(error.NotLeader, server.server.svc.acquireJobWork());
        const late: metadata_storage.TransitionCommand = .{ .compare_and_set_job_state = .{ .key = "documents/agents:research:late", .expected_hash = "", .value = "{\"owner\":\"prior\",\"state\":\"queued\"}" } };
        try std.testing.expectError(error.NotLeader, server.server.svc.publishJobCommand(late, retired));
        // Model a publication admitted before the reservation but applied after it.
        _ = try server.server.svc.proposeTransitionCommandAndWaitApplied(late);
        const projected = server.server.svc.projectedStore().?;
        try std.testing.expectEqual(null, try projected.getJobState(scratch, server.server.svc.metadata_group_id, late.compare_and_set_job_state.key));
        var absent = try http.executor().execute(a, .{ .method = .GET, .uri = uri });
        defer absent.deinit(a);
        try std.testing.expectEqual(404, absent.status);
        try std.testing.expect(api.agentJobDriverPermitted());
        _ = try api.research_job_store.create(scratch, job_id, "", "question", "{}");
        _ = try api.retrieval_job_store.create(scratch, job_id, "", "retrieve", "{}");
        const started = (try api.research_job_store.begin(scratch, job_id, "", std.time.ms_per_day)).?.started;
        try std.testing.expectEqual(try voter.jobs.workAuthority().acquire(), started.lease_token.?);
        // A restore transition on this node must not change the agent's generation.
        const raft_term = server.server.svc.localMetadataLeadershipTerm() orelse return error.ElectionTimedOut;
        try api.prepareRestoreLeadership(raft_term);
        try std.testing.expectEqual(raft_term, api.restore_leadership_term.load(.acquire));
        try std.testing.expect(try api.research_job_store.hasActiveLease(started, 0));
        _ = try api.research_job_store.finish(scratch, started, .{ .state = .succeeded, .phase = "done", .request = started.request, .result = "{}" });
        var response = try http.executor().execute(a, .{ .method = .GET, .uri = uri });
        defer response.deinit(a);
        try std.testing.expectEqual(200, response.status);
        const row = try std.json.parseFromSliceLeaky(std.json.Value, scratch, response.body, .{});
        try std.testing.expectEqualStrings("succeeded", row.object.get("state").?.string);
        const retrieval = (try api.loadAgentJob(.retrieval, scratch, job_id, null)).?;
        try std.testing.expectEqualStrings("retrieve", retrieval.query);
        try std.testing.expectEqual(.queued, retrieval.state);
        const restore_store = server.server.svc.projectedStore() orelse return error.MissingMetadataStore;
        for ([_][]const u8{ "documents/agents:research:" ++ job_id, "documents/agents:retrieval:" ++ job_id }) |key| {
            try std.testing.expect((try projection.getJobState(scratch, cfg.group, key)) != null);
            try std.testing.expectEqual(null, try restore_store.getJobState(scratch, server.server.svc.metadata_group_id, key));
        }
    }

    // The public server is fully drained. Reopening without the assignment
    // must fail before the ordinary Raft job namespace can serve requests.
    host_cfg.agent_job_group = null;
    try std.testing.expectError(error.AgentPlacementMismatch, runtime.Server.init(a, host_cfg));
    host_cfg.agent_job_group = voter.metadataHostMount(.recover);
    host_cfg.metadata_group_id += 1;
    try std.testing.expectError(error.AgentPlacementMismatch, runtime.Server.init(a, host_cfg));
    host_cfg.metadata_group_id -= 1;
    var reopened = try runtime.Server.init(a, host_cfg);
    defer reopened.deinit();
    try reopened.start();
    try std.testing.expectEqual(null, reopened.server.svc.localMetadataLeadershipTerm());
    const resumed = (try reopened.server.owned_public_http_server.?.loadAgentJob(.research, scratch, "rsj_0123456789abcdef0123456789abcdef", null)).?;
    try std.testing.expectEqual(.succeeded, resumed.state);

    // A different metadata host has a valid local binding to this serving
    // voter, but its metadata quorum has a different source incarnation.
    // Even a terminal row present on the mounted voter must be inaccessible.
    var mistaken_cfg = host_cfg;
    mistaken_cfg.agent_job_group = voter.metadataHostMount(.provision);
    mistaken_cfg.replica_root_dir = try std.fmt.allocPrint(scratch, "{s}/other/raft", .{root});
    mistaken_cfg.replica_catalog_path = try std.fmt.allocPrint(scratch, "{s}/other/catalog", .{root});
    mistaken_cfg.snapshot_root_dir = try std.fmt.allocPrint(scratch, "{s}/other/snapshots", .{root});
    var mistaken = try runtime.Server.init(a, mistaken_cfg);
    defer mistaken.deinit();
    try mistaken.start();
    const source = mistaken.server.svc;
    try mistaken.bootstrapLocal(source.metadata_group_id, 1);
    var progress = @import("../raft/runtime_loop.zig").ManagedProgressDriver.init(io, mistaken.raftProgressSource(), 20 * std.time.ns_per_ms);
    try progress.start();
    defer progress.deinit();
    _ = try source.proposeTransitionCommandAndWaitApplied(.{ .initialize_metadata_incarnation = @splat('4') });
    // The ordinary provisioning API must preserve this cluster's Raft jobs
    // when the destination already belongs to the original metadata history.
    try std.testing.expectError(error.AgentPlacementMismatch, source.reserveAgentPlacement());
    _ = try source.acquireJobWork();
    _ = try source.ensureTableTopologyProtocolReadyWithContext(.{}, @import("topology_protocol.zig").agent_placement_version);
    _ = try source.proposeTransitionCommandAndWaitApplied(.{ .reserve_agent_placement = .{
        .metadata_group = source.metadata_group_id,
        .metadata_incarnation = (try source.metadataIncarnation()).?,
        .agent_group = cfg.group,
        .agent_incarnation = cfg.incarnation.?,
    } });
    try std.testing.expectError(error.AgentPlacementMismatch, source.reserveAgentPlacement());
    try std.testing.expect(!mistaken.server.owned_public_http_server.?.agentJobDriverPermitted());
    const wrong_uri = try std.fmt.allocPrint(scratch, "{s}/db/v1/agents/research/jobs/rsj_0123456789abcdef0123456789abcdef", .{try mistaken.adminBaseUri(scratch)});
    var rejected = try http.executor().execute(a, .{ .method = .GET, .uri = wrong_uri });
    defer rejected.deinit(a);
    try std.testing.expectEqual(503, rejected.status);
}
