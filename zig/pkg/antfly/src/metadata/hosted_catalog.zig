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

//! Shared ownership of the public metadata application. The consensus
//! host supplies routes, a catalog, and the authority for durable sessions.
//! All callbacks point into this stable allocation until the listener and
//! its workers have drained.
const std = @import("std");
const httpx = @import("httpx");
const kernel = @import("../api/kernel_bridge.zig");
const api = @import("antfly_source_root").antfly_sources.http_server;
const router = @import("../api/table_router.zig");
const tables = @import("../api/table_catalog.zig");
const sources = @import("antfly_source_root").antfly_sources;
const local = @import("antfly_local_sources");
const sessions = @import("catalog_sessions.zig");
const capabilities = @import("catalog_capabilities.zig");
const reranking = @import("../reranking/mod.zig");
const read_gate = @import("../raft/read_gate.zig");
const control_only = @import("storage_source_options").control_only;
const StorageOwner = if (control_only) @import("../api/kernel_owner_source.zig").ProvisionedKernelOwnerSource else void;

/// Hosted issuers always provide both scheduling hints and destination
/// fences. A boolean-only leadership source is valid for other deployments,
/// but cannot authorize catalog or restore publication here.
const Operation = local.api_operation;
const Work = @import("../api/group_work_ownership.zig").Source;
const Generation = std.atomic.Value(u64);
pub const Workers = struct {
    catalog: Work,
    restore: api.RestoreExecutionGuard,
    progress: *const Generation,
    cleanup: ?*const Generation,

    const Methods = struct {
        owns: *const fn (*anyopaque, u64) bool,
        capture: *const fn (*anyopaque, u64, Operation.RequestContext) anyerror!Operation.GroupWorkToken,
        restore_current: *const fn (*anyopaque, u64) bool,
        restore_capture: *const fn (*anyopaque, u64, Operation.RequestContext) anyerror!Operation.GroupWorkToken,
    };

    pub fn bind(ptr: *anyopaque, comptime methods: Methods, progress: *const Generation, cleanup: ?*const Generation) Workers {
        return .{
            .catalog = .{ .ptr = ptr, .vtable = &.{ .is_local_leader = methods.owns, .capture_metadata = methods.capture } },
            .restore = .{ .ptr = ptr, .is_current = methods.restore_current, .capture = methods.restore_capture },
            .progress = progress,
            .cleanup = cleanup,
        };
    }

    fn install(self: Workers, cfg: *api.ApiHttpServerConfig, attached_sessions: bool) !void {
        if (self.catalog.vtable.capture_metadata == null or self.restore.capture == null)
            return error.MissingCatalogWorkAuthority;
        cfg.prepared_transaction_leadership = self.catalog;
        cfg.restore_execution_guard = self.restore;
        cfg.restore_owner_progress_generation = self.progress;
        cfg.sql_catalog_session_authority = attached_sessions;
        if (attached_sessions) cfg.session_cleanup_generation = self.cleanup;
    }
};

/// A session or retained credential may have been issued by a metadata
/// API or by a data gateway. Preserve the metadata namespace, including
/// members that currently have no route, before consulting live stores.
pub fn issuerEndpoint(
    a: std.mem.Allocator,
    node: u64,
    peers: anytype,
    members: ?[]const u64,
    data: router.HostedGroupRouter,
) !?[]u8 {
    if (node == 0) return null;
    const member = if (members) |voters| std.mem.indexOfScalar(u64, voters, node) != null else null;
    for (peers) |peer| {
        if (peer.node_id != node) continue;
        if (member == false) return null;
        const uri = peer.orchestration_url orelse return null;
        return if (uri.len == 0) null else try a.dupe(u8, uri);
    }
    if (member == true) return null;
    return data.nodeBaseUri(a, node);
}

const Transport = @import("../common/http/std_http_executor.zig").StdHttpExecutorConfig;

/// The executor caps even requests with an explicit upper bound. Size it
/// for the largest response this application can legitimately request.
/// The merge driver may borrow this executor on a colocated mount.
/// Routed catalogs open a separate data client. Resolve the deployment
/// TLS policy here as well as at consensus peer startup so every internal
/// data call uses the same minimum policy and trust roots.
pub fn dataTransport(base: Transport, serves_merge: bool) !Transport {
    var result = try @import("../replication/transport/mod.zig").peerHttpExecutorConfig(base);
    result.max_response_bytes = @max(result.max_response_bytes, @import("../api/relational_index/owner_execution.zig").SourceResponse.max_wire_bytes);
    if (serves_merge) {
        result.max_response_bytes = @max(result.max_response_bytes, local.storage_db_online_merge_io_contract.max_response_bytes);
    }
    return result;
}

/// These values are borrowed from the mounted host. The catalog API and
/// its source worker must use the same replication spool. Only a dedicated
/// spool opened by the host overrides the operator's API store selection.
pub const Services = struct {
    transport: ?Transport,
    payloads: *const @import("cdc_payload_store.zig").Binding,

    fn install(self: Services, cfg: *api.ApiHttpServerConfig, executor: local.common_http_http_common.RequestExecutor) void {
        if (self.payloads.files != null) cfg.pgwire_spool_store = self.payloads.store;
        cfg.installSessionTransport(executor, self.transport);
    }
};

const ProjectionKey = @FieldType(@import("storage/mod.zig").ApplyStoreConfig, "directory_keyring");
const WorkflowMount = local.common_directory_key_mount.Mount;

pub const Bindings = struct {
    group: u64,
    projection_key: ProjectionKey,
    workers: Workers,
    services: Services,
    root: []const u8,
    storage: enum { colocated, routed },
    catalog: tables.CatalogSource,
    data_router: router.HostedGroupRouter,
    session_router: router.HostedGroupRouter,
    executor: local.common_http_http_common.RequestExecutor,
    runtime: *local.storage_background_runtime.BackendRuntime,
    session_host: ?@import("transaction_session_store.zig").Host,
    status: api.StatusSource,
};

pub fn useCatalogSessions(cfg: *const api.ApiHttpServerConfig) bool {
    return cfg.session_store == null and cfg.session_store_path == null;
}

pub const Application = struct {
    alloc: std.mem.Allocator,
    reads: sources.table_reads.HostedProvisionedTableReadSource,
    writes: sources.table_writes.HostedProvisionedTableWriteSource,
    reranker: reranking.Runtime,
    storage_owner: ?*StorageOwner = null,
    workflow_mount: ?*WorkflowMount = null,
    session_store: ?*sessions.Owned = null,
    server: kernel.ApiHttpServer,
    handler: kernel.HttpxHandler,
    features: u32,
    // Colocated services own this cache for the lifetime of their shard
    // jobs. A routed-only host must release its own root, even on open errors.
    routed_cache_root: ?[]const u8,

    pub fn create(a: std.mem.Allocator, base: api.ApiHttpServerConfig, options: Bindings) !*Application {
        const self = try a.create(Application);
        errdefer a.destroy(self);
        const io = options.runtime.io() orelse return error.QueryRuntimeUnavailable;
        const Writes = sources.table_writes.HostedProvisionedTableWriteSource;
        const barrier = read_gate.alreadyReadSafeBarrier();
        self.* = .{
            .alloc = a,
            .reads = .init(options.root, options.catalog, barrier, options.data_router, options.executor),
            .writes = switch (options.storage) {
                .colocated => Writes.init(options.root, options.catalog, options.data_router, options.executor),
                .routed => Writes.initRoutedOnly(options.root, options.catalog, options.data_router, options.executor),
            },
            .reranker = reranking.Runtime.init(a, io),
            .server = undefined,
            .handler = undefined,
            .features = 0,
            .routed_cache_root = if (options.storage == .routed) options.root else null,
        };
        errdefer self.reranker.deinit();
        errdefer self.releaseStorage();
        errdefer self.closeRoutedCache();
        const reads = &self.reads;
        const writes = &self.writes;
        if (comptime control_only) {
            if (options.storage == .colocated) {
                const owner = try a.create(StorageOwner);
                owner.* = StorageOwner.init(a, options.root, options.catalog, barrier);
                self.storage_owner = owner;
                owner.row_policy_authority_secret = base.trusted_principal_secret;
                owner.row_policy_authority_issuer = base.trusted_principal_issuer;
                _ = owner.withRemoteContent(base.remote_content);
                _ = reads.withLocalReadSource(owner.readSource());
                _ = writes.withLocalWriteSource(owner.pairedWriteSource());
            }
        }
        // Install the scheduler before opening any source that might issue
        // an RPC during startup or leave a durable cleanup job behind.
        inline for (.{ reads, writes }) |source| {
            _ = source.withBackendRuntime(options.runtime);
            _ = source.withInternalServiceAuth(base.internal_service_secret, base.internal_service_issuer);
            _ = source.withSecretStore(base.secret_store);
            _ = source.withRemoteContent(base.remote_content);
            _ = source.withInferenceAPIURL(if (base.node_config) |node| node.inference.api_url else null);
            _ = source.withInferenceAPIKey(base.inference_api_key);
        }
        _ = reads.withIoInterface(io, .limited(8));
        _ = reads.withRerankerRuntime(&self.reranker);
        reads.decision_registry = if (base.node_config) |node| &node.registry else null;
        _ = writes.withInferenceConnections(if (base.node_config) |node| &node.connections else null);
        _ = writes.withDestinationAuthorization(base.destinationAuthorizer());
        _ = reads.withRemoteCapabilityCache(try writes.remoteCapabilityCache());
        if (base.shard_db_adapter) |adapter| _ = writes.withIndexActivationAdapter(adapter);
        if (comptime control_only) {
            if (self.storage_owner) |owner| _ = owner.withDocumentChildRangeDispatchSource(writes.source());
        }

        var cfg = base;
        options.services.install(&cfg, options.executor);
        self.workflow_mount = try inheritWorkflowMount(a, &cfg, options.projection_key);
        errdefer if (self.workflow_mount) |mount| mount.deinit();
        // Reprocess cursors belong to the accepting API issuer. Both
        // colocated and routed catalogs can serve these public requests.
        if (cfg.artifact_reprocess_job_directory == null and cfg.deployment_mode == .distributed and options.root.len != 0)
            cfg.artifact_reprocess_job_directory = .{ .root = options.root, .issuer = .metadata };
        cfg.backend_runtime = options.runtime;
        cfg.privacy_scan_coordinator = true;
        cfg.session_maintenance_local_only = true;
        cfg.catalog_worker_router = options.data_router;
        cfg.session_store_path_only = true;
        cfg.prepared_transaction_group_id = options.group;
        cfg.configureRemoteCatalogPublicationAuthority();
        if (cfg.session_router == null) cfg.session_router = options.session_router;
        if (options.session_host) |host| {
            if (useCatalogSessions(&cfg)) {
                self.session_store = try sessions.Owned.create(a, options.group, host, options.status, options.workers.catalog);
                self.session_store.?.attach(&cfg);
            }
        }
        errdefer if (self.session_store) |store| store.destroy(a);
        try options.workers.install(&cfg, self.session_store != null);
        var status = options.status.forHostedSessions(cfg.sql_catalog_session_authority);
        status.enabled_catalog_features = capabilities.forPeerMaintenance(
            status.enabled_catalog_features,
            capabilities.peerMaintenanceReady(cfg.internal_service_secret, cfg.internal_service_issuer),
        );
        self.features = capabilities.advertised(status);
        cfg.restore_validation = .{
            .status = status,
            .factory = @import("../api/restore_catalog.zig").ValidationPort.SourceFactory.hosted(reads, writes),
        };
        self.server = try kernel.ApiHttpServer.initWithConfig(a, cfg, status, reads.source(), writes.source());
        errdefer self.server.deinit();
        self.server.bindIncomingGraphRoutes(reads.source());
        self.handler = try kernel.createHandler(&self.server);
        errdefer kernel.deinitHandler(&self.handler);
        try self.handler.initRuntime(a);
        return self;
    }

    pub fn recovery(self: *Application) @import("../api/catalog_recovery.zig").Driver {
        return .init(&self.server);
    }

    pub fn register(self: *Application, server: *httpx.Server, profile: struct {
        service_auth: union(enum) { kernel: httpx.Middleware, listener },
        probes: bool,
        agent_mcp: bool,
    }) !void {
        // The opaque kernel and the host's contextual internal RPCs
        // must be protected before either route set is registered.
        switch (profile.service_auth) {
            .kernel => |admission| {
                try kernel.installHostInternalServiceAuth(&self.handler, server);
                try server.use(admission);
            },
            .listener => {}, // Already installed for the control routes.
        }
        if (profile.probes) {
            try self.handler.registerGeneratedRoutesWithProbes(server, profile.agent_mcp);
        } else {
            try self.handler.registerGeneratedRoutesWithoutProbes(server, profile.agent_mcp);
        }
    }

    /// The calling listener has stopped. Its HTTP callbacks may no longer
    /// borrow these services. Keep storage alive for durable cleanup.
    pub fn drain(self: *Application) void {
        kernel.deinitHandler(&self.handler);
        self.server.deinit();
        if (self.workflow_mount) |mount| mount.deinit();
        if (self.session_store) |store| store.destroy(self.alloc);
        self.closeRoutedCache();
        self.reranker.deinit();
    }

    fn closeRoutedCache(self: *Application) void {
        if (self.routed_cache_root) |root| sources.table_writes.closeHostedManagedDbCacheForRoot(root);
    }

    fn releaseStorage(self: *Application) void {
        if (comptime control_only) {
            if (self.storage_owner) |owner| {
                owner.deinit();
                self.alloc.destroy(owner);
            }
        }
    }

    /// The backend has finished its last job borrowing storage.
    pub fn destroy(self: *Application) void {
        self.releaseStorage();
        self.alloc.destroy(self);
    }
};

/// Catalog sessions are replicated. Local workflow directories instead
/// inherit the projection's provider and derive a distinct per-role owner.
/// Own the copied binding until the server drains all lazy issuers.
fn inheritWorkflowMount(a: std.mem.Allocator, cfg: *api.ApiHttpServerConfig, projection: ProjectionKey) !?*WorkflowMount {
    if (cfg.session_directory_key != null) return null;
    const binding = projection orelse return null;
    const mount = try WorkflowMount.initReplica(a, binding);
    cfg.session_directory_key = mount.root();
    return mount;
}

test "hosted catalog workflows inherit the local projection binding and retain explicit mounts" {
    const a = std.testing.allocator;
    var cfg: api.ApiHttpServerConfig = .{};
    try std.testing.expect(try inheritWorkflowMount(a, &cfg, null) == null);
    try std.testing.expect(cfg.session_directory_key == null);
    var owner = "antfly/metadata-raft/apply/v1/42/3".*;
    const key: ProjectionKey = .{ .owner = &owner, .keyring_path = "metadata-keys", .wrapping_key_id = "pinned", .create_if_missing = false };
    const mount = (try inheritWorkflowMount(a, &cfg, key)) orelse return error.TestUnexpectedResult;
    defer mount.deinit();
    @memset(&owner, 0);
    try std.testing.expectEqualStrings("antfly/metadata-raft/apply/v1/42/3", cfg.session_directory_key.?.owner);
    try std.testing.expectEqualStrings("pinned", mount.keyring.wrapping_key_id.?);
    try std.testing.expect(try inheritWorkflowMount(a, &cfg, key) == null);
    try std.testing.expectEqualStrings("antfly/metadata-raft/apply/v1/42/3", cfg.session_directory_key.?.owner);
}

test "hosted catalog rejects scheduling hints without publication fences and binds cleanup to its own sessions" {
    const Worker = struct {
        fn local(_: *anyopaque, id: u64) bool {
            return id == 7;
        }
        fn capture(_: *anyopaque, _: u64, _: Operation.RequestContext) !Operation.GroupWorkToken {
            return error.NotLeader;
        }
        fn restore(_: *anyopaque, _: u64, _: Operation.RequestContext) !Operation.GroupWorkToken {
            return error.NotLeader;
        }
    };
    var progress: Generation = .init(3);
    var cleanup: Generation = .init(4);
    var cfg: api.ApiHttpServerConfig = .{};
    const workers = Workers.bind(&progress, .{ .owns = Worker.local, .capture = Worker.capture, .restore_current = Worker.local, .restore_capture = Worker.restore }, &progress, &cleanup);
    var incomplete = workers;
    incomplete.catalog.vtable = &.{ .is_local_leader = Worker.local };
    try std.testing.expectError(error.MissingCatalogWorkAuthority, incomplete.install(&cfg, true));
    incomplete = workers;
    incomplete.restore.capture = null;
    try std.testing.expectError(error.MissingCatalogWorkAuthority, incomplete.install(&cfg, true));
    try std.testing.expect(cfg.prepared_transaction_leadership == null and cfg.restore_execution_guard == null);
    // A copied base configuration cannot confer ownership of a session
    // journal that is absent from this mount.
    cfg.sql_catalog_session_authority = true;
    try workers.install(&cfg, false);
    try std.testing.expect(!cfg.sql_catalog_session_authority);
    try std.testing.expect(cfg.session_cleanup_generation == null);
    try workers.install(&cfg, true);
    try std.testing.expect(cfg.sql_catalog_session_authority);
    try std.testing.expect(cfg.session_cleanup_generation.? == &cleanup);
    try std.testing.expect(cfg.restore_owner_progress_generation.? == &progress);
    const owner = cfg.prepared_transaction_leadership.?;
    try std.testing.expect(owner.isLocalLeader(7));
    var context: Operation.RequestContext = .{};
    try std.testing.expect(!try owner.bindMetadataWork(7, &context));
    try std.testing.expect(context.metadata_work == null);
    try std.testing.expectError(error.NotLeader, cfg.restore_execution_guard.?.acquire(7));
}

test "hosted catalog sizes routed and colocated data transports for actual source replies" {
    const size = @import("../api/relational_index/owner_execution.zig").SourceResponse.max_wire_bytes;
    const routed = try dataTransport(.{ .max_response_bytes = 1024, .connect_timeout_ms = 123 }, false);
    try std.testing.expectEqual(size, routed.max_response_bytes);
    try std.testing.expectEqual(123, routed.connect_timeout_ms);
    const merged = try dataTransport(routed, true);
    try std.testing.expect(merged.max_response_bytes >= local.storage_db_online_merge_io_contract.max_response_bytes);
    try std.testing.expect(merged.max_response_bytes >= routed.max_response_bytes);
    const configured = merged.max_response_bytes + 1;
    try std.testing.expectEqual(configured, (try dataTransport(.{ .max_response_bytes = configured }, true)).max_response_bytes);
}

test "hosted catalog propagates peer TLS requirements to routed data and SQL forwarding" {
    const io_http = @import("../common/http/io_http_executor.zig");
    const path = "/var/lib/antfly/test-ca.pem";
    for ([_]bool{ false, true }) |serves_merge| {
        const transport = try dataTransport(.{
            .tls_key_exchange = .require_mlkem1024_mldsa87,
            .tls_ca_file = path,
        }, serves_merge);
        try std.testing.expectEqual(.require_mlkem1024_mldsa87, transport.tls_key_exchange);
        try std.testing.expectEqualStrings(path, transport.tls_ca_file.?);
        const services: Services = .{ .transport = transport, .payloads = &.{} };
        var cfg: api.ApiHttpServerConfig = .{};
        var session_client = io_http.IoHttpExecutor.init(std.testing.allocator, std.testing.io, @import("../replication/transport/mod.zig").forwardingConfig(transport));
        defer session_client.deinit();
        services.install(&cfg, session_client.executor());
        try std.testing.expectEqual(session_client.executor().ptr, cfg.session_executor.?.ptr);
        try std.testing.expectEqual(transport.tls_key_exchange, session_client.client.config.tls_key_exchange);
        try std.testing.expectEqualStrings(path, session_client.client.config.tls_ca_file.?);
        var client = io_http.IoHttpExecutor.init(std.testing.allocator, std.testing.io, cfg.sql_peer_transport_config.?);
        defer client.deinit();
        try std.testing.expectEqual(transport.tls_key_exchange, client.client.config.tls_key_exchange);
        try std.testing.expectEqualStrings(path, client.client.config.tls_ca_file.?);
    }
}

test "hosted catalog derives SQL peer deadlines from transport and honors explicit overrides" {
    const inputs = Services{
        .transport = .{ .connect_timeout_ms = 3210, .cache_resolved_addresses = false },
        .payloads = &.{},
    };
    var cfg: api.ApiHttpServerConfig = .{};
    const io_http = @import("../common/http/io_http_executor.zig");
    var first = io_http.IoHttpExecutor.init(std.testing.allocator, std.testing.io, .{});
    defer first.deinit();
    var second = io_http.IoHttpExecutor.init(std.testing.allocator, std.testing.io, .{});
    defer second.deinit();
    inputs.install(&cfg, first.executor());
    try std.testing.expectEqual(3210, cfg.sql_peer_transport_config.?.connect_timeout_ms);
    try std.testing.expect(!cfg.sql_peer_transport_config.?.cache_resolved_addresses);
    try std.testing.expect(cfg.sql_peer_transport_config.?.keep_alive);
    cfg = .{ .sql_peer_transport_config = .{ .connect_timeout_ms = 670 } };
    inputs.install(&cfg, first.executor());
    try std.testing.expectEqual(670, cfg.sql_peer_transport_config.?.connect_timeout_ms);
    inputs.install(&cfg, second.executor());
    try std.testing.expectEqual(first.executor().ptr, cfg.session_executor.?.ptr);
    cfg = .{ .admitted_sql_peer_executor = first.executor() };
    inputs.install(&cfg, second.executor());
    try std.testing.expectEqual(first.executor().ptr, cfg.admitted_sql_peer_executor.?.ptr);
    try std.testing.expectEqual(second.executor().ptr, cfg.session_executor.?.ptr);
    try std.testing.expect(cfg.sql_peer_transport_config == null);
    cfg = .{ .session_executor = first.executor() };
    inputs.install(&cfg, second.executor());
    try std.testing.expectEqual(first.executor().ptr, cfg.session_executor.?.ptr);
    try std.testing.expect(cfg.sql_peer_transport_config == null);
}

test "hosted catalog routes retained credentials to their data gateway without aliasing metadata issuers" {
    const Fixture = struct {
        calls: usize = 0,

        fn nodeUri(ptr: *anyopaque, a: std.mem.Allocator, node: u64, _: router.RouteBudget) !?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expectEqual(@as(u64, 4), node);
            return try a.dupe(u8, "http://data-4");
        }

        fn localId(_: *anyopaque) u64 {
            return 0;
        }

        fn absent(_: *anyopaque, _: u64) @import("../raft/host.zig").HostedReplicaStatus {
            return .absent;
        }
    };
    const a = std.testing.allocator;
    const Peer = struct { node_id: u64, orchestration_url: ?[]const u8 = null };
    const peers = [_]Peer{
        .{ .node_id = 1, .orchestration_url = "http://metadata-1" },
        .{ .node_id = 2 },
        .{ .node_id = 5, .orchestration_url = "" },
    };
    var fixture: Fixture = .{};
    const data = router.HostedGroupRouter{ .ptr = &fixture, .vtable = &.{
        .local_node_id = Fixture.localId,
        .local_status = Fixture.absent,
        .node_base_uri = Fixture.nodeUri,
    } };
    for ([_]?[]const u64{ null, &.{ 1, 2, 3 } }) |members| {
        const metadata_uri = (try issuerEndpoint(a, 1, &peers, members, data)).?;
        defer a.free(metadata_uri);
        try std.testing.expectEqualStrings("http://metadata-1", metadata_uri);
        const gateway_uri = (try issuerEndpoint(a, 4, &peers, members, data)).?;
        defer a.free(gateway_uri);
        try std.testing.expectEqualStrings("http://data-4", gateway_uri);
        for ([_]u64{ 0, 2, 5 }) |node|
            try std.testing.expect(try issuerEndpoint(a, node, &peers, members, data) == null);
    }
    try std.testing.expect(try issuerEndpoint(a, 3, &peers, &.{ 1, 2, 3 }, data) == null);
    try std.testing.expect(try issuerEndpoint(a, 1, &peers, &.{ 2, 3, 5 }, data) == null);
    try std.testing.expectEqual(@as(usize, 2), fixture.calls);
}
