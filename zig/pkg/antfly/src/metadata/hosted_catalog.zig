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
const api = @import("../api/http_server.zig");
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

pub const Bindings = struct {
    group: u64,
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
        cfg.backend_runtime = options.runtime;
        cfg.privacy_scan_coordinator = true;
        cfg.session_maintenance_local_only = true;
        cfg.catalog_worker_router = options.data_router;
        cfg.session_store_path_only = true;
        cfg.prepared_transaction_group_id = options.group;
        cfg.configureRemoteCatalogPublicationAuthority();
        if (cfg.session_router == null) cfg.session_router = options.session_router;
        if (cfg.session_executor == null) cfg.session_executor = options.executor;
        if (options.session_host) |host| {
            if (useCatalogSessions(&cfg)) {
                self.session_store = try sessions.Owned.create(a, options.group, host);
                self.session_store.?.attach(&cfg);
                cfg.sql_catalog_session_authority = true;
            }
        }
        errdefer if (self.session_store) |store| store.destroy(a);
        const status = options.status.forHostedSessions(cfg.sql_catalog_session_authority);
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
        service_auth: enum { kernel, listener },
        probes: bool,
        agent_mcp: bool,
    }) !void {
        // The opaque kernel and the host's contextual internal RPCs
        // must be protected before either route set is registered.
        if (profile.service_auth == .kernel) try kernel.installHostInternalServiceAuth(&self.handler, server);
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
